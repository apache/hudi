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
package io.trino.plugin.hudi;

import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.metastore.HiveType;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hudi.file.HudiBaseFile;
import io.trino.plugin.hudi.reader.HudiTrinoReaderContext;
import io.trino.plugin.hudi.storage.HudiTrinoStorage;
import io.trino.plugin.hudi.storage.TrinoStorageConfiguration;
import io.trino.plugin.hudi.util.PrefilledColumnValues;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.HoodieLogFormatWriter;
import org.apache.hudi.common.table.log.block.HoodieAvroDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.apache.hudi.common.config.RecordMergeMode.COMMIT_TIME_ORDERING;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers how the merge path hands a file group downstream: a file group is larger than one page, so the page source
 * has to return a page as soon as the page builder is full and continue with the records that are left on the next
 * call (apache/hudi#20635).
 * <p>
 * The split is built by hand over a single Avro log block, without a base file: the connector rejects log-only
 * splits, but the file group reader supports them, and a base file would only add rows of its own to the counts
 * asserted here.
 */
class TestHudiPageSourcePages
{
    private static final String TABLE_PATH = "memory:///table";
    private static final String PARTITION = "partition";
    private static final String FILE_ID = "test-fileid1";
    private static final String INSTANT = "20240101000000000";
    /** Rows of a file group that is several times larger than the page builder's size limit. */
    private static final int RECORD_COUNT = 2_000;
    /** Wide enough that a page holds a few hundred rows rather than the whole file group. */
    private static final int VALUE_LENGTH = 4_000;

    @Test
    void testFileGroupLargerThanOnePageIsEmittedAsSeveralPages()
            throws Exception
    {
        try (HudiPageSource pageSource = openPageSource()) {
            List<Page> pages = new ArrayList<>();
            while (!pageSource.isFinished()) {
                SourcePage sourcePage = pageSource.getNextSourcePage();
                if (sourcePage == null) {
                    break;
                }
                pages.add(sourcePage.getPage());
            }

            assertThat(pages)
                    .as("pages of a file group that does not fit into one page")
                    .hasSizeGreaterThan(1);
            assertThat(pages.stream().mapToInt(Page::getPositionCount).sum())
                    .as("rows emitted across all pages")
                    .isEqualTo(RECORD_COUNT);
            // The first page is bounded by the page builder, so the rows of the file group flow downstream while the
            // rest is still being merged
            assertThat(pages.getFirst().getPositionCount()).isLessThan(RECORD_COUNT);
            for (Page page : pages) {
                assertThat(page.getPositionCount()).isPositive();
            }
        }
    }

    private static HudiPageSource openPageSource()
            throws Exception
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        HoodieStorage storage = new HudiTrinoStorage(fileSystem, new TrinoStorageConfiguration());
        StoragePath tablePath = new StoragePath(TABLE_PATH);
        StoragePath partitionPath = new StoragePath(tablePath, PARTITION);
        HoodieSchema schema = HoodieSchema.fromAvroSchema(recordSchema());

        HoodieLogFormat.Writer writer = HoodieLogFormatWriter.builder()
                .withParentPath(partitionPath)
                .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
                .withLogFileId(FILE_ID)
                .withInstantTime(INSTANT)
                .withStorage(storage)
                .build();
        writer.appendBlock(new HoodieAvroDataBlock(
                logRecords(schema),
                Map.of(
                        HoodieLogBlock.HeaderMetadataType.INSTANT_TIME, INSTANT,
                        HoodieLogBlock.HeaderMetadataType.SCHEMA, schema.toString()),
                HoodieRecord.RECORD_KEY_METADATA_FIELD));
        writer.close();
        HoodieLogFile logFile = writer.getLogFile();
        long logFileSize = storage.getPathInfo(logFile.getPath()).getLength();

        List<HiveColumnHandle> columnHandles = List.of(
                createBaseColumn(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0, HiveType.HIVE_STRING, VARCHAR, HiveColumnHandle.ColumnType.REGULAR, Optional.empty()),
                createBaseColumn("value", 1, HiveType.HIVE_STRING, VARCHAR, HiveColumnHandle.ColumnType.REGULAR, Optional.empty()));
        HoodieTableConfig tableConfig = new HoodieTableConfig();
        tableConfig.setValue(HoodieTableConfig.VERSION, "9");
        tableConfig.setValue(HoodieTableConfig.RECORD_MERGE_MODE, COMMIT_TIME_ORDERING.name());
        TypedProperties props = new TypedProperties();
        HudiSplit split = new HudiSplit(
                new HudiBaseFile(logFile.getPath().toString(), logFile.getFileName(), logFileSize, 0, 0, logFileSize),
                List.of(),
                INSTANT,
                TupleDomain.all(),
                List.of(),
                SplitWeight.standard());
        HudiTrinoReaderContext readerContext = new HudiTrinoReaderContext(
                new TrinoStorageConfiguration(),
                tableConfig,
                new EmptyPageSource(),
                columnHandles,
                PrefilledColumnValues.create(split),
                (path, start, length, projection) -> {
                    throw new AssertionError("A classic Avro log block is not read through a parquet page source");
                },
                props);
        HoodieFileGroupReader<IndexedRecord> fileGroupReader = HoodieFileGroupReader.<IndexedRecord>builder()
                .withReaderContext(readerContext)
                .withTableState(TableState.of(tablePath, tableConfig, Option.empty(), Option.empty()))
                .withStorage(storage)
                .withBaseFileOption(Option.empty())
                .withLogFiles(Stream.of(logFile))
                .withPartitionPath(PARTITION)
                .withDataSchema(schema)
                .withRequestedSchema(schema)
                .withLatestCommitTime(INSTANT)
                .withProps(props)
                .withShouldUseRecordPosition(false)
                .withStart(0L)
                .withLength(Long.MAX_VALUE)
                .build();

        return new HudiPageSource(new EmptyPageSource(), fileGroupReader, columnHandles, PrefilledColumnValues.create(split));
    }

    private static Schema recordSchema()
    {
        SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record("test_record").fields();
        for (String metaColumn : HoodieRecord.HOODIE_META_COLUMNS) {
            fields = fields.name(metaColumn).type(Schema.create(Schema.Type.STRING)).noDefault();
        }
        return fields.name("value").type(Schema.create(Schema.Type.STRING)).noDefault().endRecord();
    }

    private static List<HoodieRecord> logRecords(HoodieSchema schema)
    {
        List<HoodieRecord> records = new ArrayList<>(RECORD_COUNT);
        for (int i = 0; i < RECORD_COUNT; i++) {
            GenericData.Record record = new GenericData.Record(schema.toAvroSchema());
            for (String metaColumn : HoodieRecord.HOODIE_META_COLUMNS) {
                record.put(metaColumn, metaColumn + "-" + i);
            }
            record.put(HoodieRecord.RECORD_KEY_METADATA_FIELD, "key-" + i);
            record.put("value", "v".repeat(VALUE_LENGTH) + i);
            records.add(new HoodieAvroIndexedRecord(new HoodieKey("key-" + i, PARTITION), record));
        }
        return records;
    }
}
