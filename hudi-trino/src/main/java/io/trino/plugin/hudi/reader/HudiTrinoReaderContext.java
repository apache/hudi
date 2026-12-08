/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hudi.reader;

import com.google.common.collect.ImmutableSet;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hudi.HudiUtil;
import io.trino.plugin.hudi.util.HoodieSchemaAvroSerializer;
import io.trino.plugin.hudi.util.TrinoTypeMapper;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hudi.common.avro.AvroRecordContext;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieAvroRecordMerger;
import org.apache.hudi.common.model.HoodieRecordMerger;
import org.apache.hudi.common.model.OverwriteWithLatestMerger;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.HoodieRecordUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.storage.inline.InLineFSUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

import static io.trino.plugin.hudi.HudiErrorCode.HUDI_SCHEMA_ERROR;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.apache.hudi.common.config.HoodieReaderConfig.RECORD_MERGE_IMPL_CLASSES_WRITE_CONFIG_KEY;

public class HudiTrinoReaderContext
        extends HoodieReaderContext<IndexedRecord>
{
    private final ConnectorPageSource pageSource;
    private final List<HiveColumnHandle> columnHandles;
    private final LogFileParquetPageSourceFactory logPageSourceFactory;
    private final Map<String, HiveColumnHandle> colNameToHandle;
    private final Set<String> baseProjectionNames;
    // Types the handles synthesized from schema fields the way the planner typed the projection
    private final TrinoTypeMapper typeMapper;
    // The log files of a file slice are read with the same few required schemas, so each one's projection and
    // serializer are built once and not again for every log file
    private final Map<HoodieSchema, LogRead> logReads = new HashMap<>();

    private record LogRead(List<HiveColumnHandle> projection, HoodieSchemaAvroSerializer serializer) {}

    /**
     * Factory for building a Trino parquet page source over a native (RFC-103) delta-log file on demand.
     * Kept as an injected interface so this reader context stays free of Trino-parquet/session types.
     */
    @FunctionalInterface
    public interface LogFileParquetPageSourceFactory
    {
        ConnectorPageSource create(String path, long start, long length, List<HiveColumnHandle> projection);
    }

    public HudiTrinoReaderContext(
            StorageConfiguration storageConfiguration,
            HoodieTableConfig tableConfig,
            ConnectorPageSource pageSource,
            List<HiveColumnHandle> columnHandles,
            LogFileParquetPageSourceFactory logPageSourceFactory,
            TypedProperties props,
            TrinoTypeMapper typeMapper)
    {
        super(storageConfiguration, tableConfig, Option.empty(), Option.empty(),
                new AvroRecordContext(tableConfig, tableConfig.getPayloadClass(), ConfigUtils.getMergeProps(props, tableConfig)));
        this.pageSource = pageSource;
        this.columnHandles = columnHandles;
        this.logPageSourceFactory = logPageSourceFactory;
        this.typeMapper = requireNonNull(typeMapper, "typeMapper is null");
        this.colNameToHandle = new HashMap<>();
        for (HiveColumnHandle handle : columnHandles) {
            colNameToHandle.put(handle.getBaseColumnName().toLowerCase(Locale.ROOT), handle);
        }
        // Immutable snapshot of the read projection for the base-read guard in getFileRecordIterator;
        // colNameToHandle cannot serve that purpose because buildRequiredColumnHandles adds log-side
        // handles to it on demand.
        this.baseProjectionNames = ImmutableSet.copyOf(colNameToHandle.keySet());
    }

    @Override
    public void setSchemaHandler(FileGroupReaderSchemaHandler<IndexedRecord> schemaHandler)
    {
        super.setSchemaHandler(schemaHandler);
        List<String> orderingFieldNames = HoodieRecordUtils.getOrderingFieldNames(getMergeMode(), tableConfig);
        ((AvroRecordContext) recordContext).initOrderingValueConverter(schemaHandler.getTableSchema(), orderingFieldNames);
    }

    @Override
    public ClosableIterator<IndexedRecord> getFileRecordIterator(
            StoragePath storagePath,
            long start,
            long length,
            HoodieSchema dataSchema,
            HoodieSchema requiredSchema,
            HoodieStorage storage)
    {
        return getFileRecordIterator(storagePath, start, length, requiredSchema);
    }

    @Override
    public ClosableIterator<IndexedRecord> getFileRecordIterator(
            StoragePathInfo storagePathInfo,
            long start,
            long length,
            HoodieSchema dataSchema,
            HoodieSchema requiredSchema,
            HoodieStorage storage)
    {
        return getFileRecordIterator(storagePathInfo.getPath(), start, length, requiredSchema);
    }

    /**
     * Reads the given file and projects {@code requiredSchema}. For a native (RFC-103) delta-log parquet file a
     * fresh page source is built on demand with predicate pushdown disabled so every log record is read and
     * merged; for the base file the pre-built base page source is reused. Classic Avro log blocks never reach
     * here (they deserialize inline).
     * <p>
     * Both paths emit records that CARRY {@code requiredSchema}: the file-group reader tracks that schema for
     * every buffered record, and payload-based merging round-trips records through Avro binary with it
     * ({@code BaseAvroPayload}), so a record whose own schema differs (in field order or nullability) would
     * decode into garbage values there.
     */
    private ClosableIterator<IndexedRecord> getFileRecordIterator(
            StoragePath path,
            long start,
            long length,
            HoodieSchema requiredSchema)
    {
        if (FSUtils.isLogFile(path)) {
            // Inline parquet log blocks (inlinefs:// scheme) need a separate inline-aware reader; out of scope here.
            if (InLineFSUtils.SCHEME.equals(path.toUri().getScheme())) {
                throw new UnsupportedOperationException("Inline log blocks are not supported by the Hudi Trino connector: " + path);
            }
            LogRead logRead = logReads.get(requiredSchema);
            if (logRead == null) {
                List<HiveColumnHandle> logProjection = List.copyOf(buildRequiredColumnHandles(requiredSchema));
                logRead = new LogRead(logProjection, recordSerializer(logProjection, requiredSchema));
                logReads.put(requiredSchema, logRead);
            }
            ConnectorPageSource logSource = logPageSourceFactory.create(path.toString(), start, length, logRead.projection());
            return createRecordIterator(logSource, logRead.serializer(), false);
        }
        // The base read reuses the pre-built page source, so it can only satisfy requiredSchema fields the
        // read projection carries. The connector predicts the file-group reader's demands up front
        // (HudiUtil.getMergeRequiredColumnHandles, HudiPageSourceProvider.requiresFullSchemaRead); if the
        // two ever drift, fail loudly here instead of silently merging with null column values. A field that can only
        // hold null has no column to read; the serializer leaves it null, which is its only value.
        List<String> missingColumns = requiredSchema.getFields().stream()
                .filter(field -> !HudiUtil.isNullOnly(field))
                .map(HoodieSchemaField::name)
                .filter(name -> !baseProjectionNames.contains(name.toLowerCase(Locale.ROOT)))
                .toList();
        if (!missingColumns.isEmpty()) {
            throw new TrinoException(HUDI_SCHEMA_ERROR, format(
                    "The file-group reader requires columns %s for merging, but the base-file read projection "
                            + "does not carry them. The connector's merge projection is out of sync with "
                            + "FileGroupReaderSchemaHandler.generateRequiredSchema.",
                    missingColumns));
        }
        // Every requiredSchema field but the null-only ones is in the base projection (checked above) and every projected column is
        // a requiredSchema field (the file-group reader's required schema always contains the full requested
        // schema), so the by-name channel mapping resolves in both directions.
        return createRecordIterator(pageSource, recordSerializer(columnHandles, requiredSchema), true);
    }

    // Only ever asked to serialize(), which keeps no state between records, so one instance serves every file read
    // with its projection and schema
    private HoodieSchemaAvroSerializer recordSerializer(List<HiveColumnHandle> projection, HoodieSchema requiredSchema)
    {
        return new HoodieSchemaAvroSerializer(projection, requiredSchema.toAvroSchema());
    }

    /**
     * Resolves the {@link HiveColumnHandle} for each field of {@code requiredSchema} so the on-demand log
     * page source reads exactly the columns the file-group reader needs to merge. Fields the connector
     * projection carries resolve to their projection handles (planner-authoritative types); the file-group
     * reader can also require fields the projection does not carry (e.g. {@code _hoodie_commit_time} or a
     * delete-marker column on a narrow query) -- every such field originates from the table schema and
     * carries its real Avro type, so its handle is typed directly from the field and cached.
     */
    private List<HiveColumnHandle> buildRequiredColumnHandles(HoodieSchema requiredSchema)
    {
        List<HiveColumnHandle> handles = new ArrayList<>();
        for (HoodieSchemaField field : requiredSchema.getFields()) {
            if (HudiUtil.isNullOnly(field)) {
                // No column to read and no Trino type; the serializer leaves the field null
                continue;
            }
            // A projection handle may carry the lowercased metastore column name (e.g. 'op' for the
            // DMS delete key 'Op'); that is fine on this path: parquet columns resolve
            // case-insensitively, the serializer maps channels into requiredSchema positions
            // case-insensitively, and hudi-common reads merge fields off the record's own schema,
            // which serialize() stamps with the table casing.
            handles.add(colNameToHandle.computeIfAbsent(
                    field.name().toLowerCase(Locale.ROOT),
                    _ -> HudiUtil.toSchemaTypedColumnHandle(field, typeMapper)));
        }
        return handles;
    }

    /**
     * @param sourceMemoryChargedElsewhere whether the memory {@code source} reports is already charged to the task by
     * whoever owns that page source, so that the iterator must not report it a second time.
     */
    private ClosableIterator<IndexedRecord> createRecordIterator(
            ConnectorPageSource source,
            HoodieSchemaAvroSerializer serializer,
            boolean sourceMemoryChargedElsewhere)
    {
        return new ClosableIterator<>()
        {
            private Page currentPage;
            private int currentPosition;

            @Override
            public void close()
            {
                try {
                    source.close();
                }
                catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }

            @Override
            public boolean hasNext()
            {
                // If all records in the current page are consume, try to get next page
                if (currentPage == null || currentPosition >= currentPage.getPositionCount()) {
                    if (source.isFinished()) {
                        return false;
                    }

                    // Get next page and reset currentPosition. Unwrap the SourcePage to the
                    // underlying Page so the serializer's Block accessors keep working.
                    SourcePage nextSourcePage = source.getNextSourcePage();
                    currentPage = nextSourcePage == null ? null : nextSourcePage.getPage();
                    currentPosition = 0;

                    // If no more pages are available
                    return currentPage != null;
                }

                return true;
            }

            @Override
            public IndexedRecord next()
            {
                if (!hasNext()) {
                    throw new NoSuchElementException("No more records in the iterator");
                }

                IndexedRecord record = serializer.serialize(currentPage, currentPosition);
                currentPosition++;
                return record;
            }

            @Override
            @SuppressWarnings("deprecation")
            public long getRetainedSizeInBytes()
            {
                // The page the page source handed over is held here until the records of the next page are read;
                // the memory of the page source itself is reported here only when nobody else charges it.
                return (sourceMemoryChargedElsewhere ? 0L : source.getMemoryUsage())
                        + (currentPage == null ? 0L : currentPage.getRetainedSizeInBytes());
            }
        };
    }

    @Override
    protected Option<HoodieRecordMerger> getRecordMerger(RecordMergeMode mergeMode, String mergeStrategyId, String mergeImplClasses)
    {
        // Dispatch on the table's merge mode, mirroring HoodieAvroReaderContext. The Trino reader
        // operates on IndexedRecord, so the Avro mergers apply directly. The CUSTOM arm's return
        // value drives merging (combineAndGetUpdateValue at read time, covered end-to-end by
        // TestHudiMorPayloadSemantics; apache/hudi#18898). The ordering arms' mergers are reached
        // through partialMerge when a log block carries IS_PARTIAL (BufferedRecordMergerFactory),
        // which these suites do not cover; TestHudiMorMergeModeSemantics pins the mode semantics
        // themselves. TODO(apache/hudi#19413): cover the ordering arms' partialMerge path
        // (IS_PARTIAL log blocks) once the Avro mergers implement it.
        switch (mergeMode) {
            case EVENT_TIME_ORDERING:
                return Option.of(new HoodieAvroRecordMerger());
            case COMMIT_TIME_ORDERING:
                return Option.of(new OverwriteWithLatestMerger());
            case CUSTOM:
            default:
                // createValidRecordMerger dereferences the strategy id on its first line, so a table that
                // resolved to CUSTOM without persisting one must be rejected before it reaches hudi-common.
                HudiUtil.validateCustomMergeStrategyId(mergeStrategyId);
                Option<HoodieRecordMerger> recordMerger = HoodieRecordUtils.createValidRecordMerger(EngineType.JAVA, mergeImplClasses, mergeStrategyId);
                if (recordMerger.isEmpty()) {
                    throw new IllegalArgumentException("No valid merger implementation set for `" + RECORD_MERGE_IMPL_CLASSES_WRITE_CONFIG_KEY + "`");
                }
                return recordMerger;
        }
    }

    @Override
    public ClosableIterator<IndexedRecord> mergeBootstrapReaders(ClosableIterator<IndexedRecord> skeletonFileIterator, HoodieSchema skeletonRequiredSchema, ClosableIterator<IndexedRecord> dataFileIterator, HoodieSchema dataRequiredSchema, List<Pair<String, Object>> requiredPartitionFieldAndValues)
    {
        // Bootstrap merge is not exercised by the Trino connector; reads of bootstrap tables go
        // through the regular page-source path. Throwing surfaces accidental use loudly.
        throw new UnsupportedOperationException("HudiTrinoReaderContext does not support bootstrap merge");
    }
}
