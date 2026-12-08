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
import io.trino.plugin.hudi.util.TrinoTypeMapper;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.SplitWeight;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.TypeOperators;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.hudi.common.config.RecordMergeMode.COMMIT_TIME_ORDERING;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers what a split that merges log files into a base file costs outside the base page source: the merge buffer and
 * the output page builder are memory of the task, and the log scan reads bytes the base page source never sees
 * (apache/hudi#20636).
 * <p>
 * The split is built by hand over a single Avro log block, without a base file: the connector rejects log-only
 * splits, but the file group reader supports them, and a base file would only add bytes and memory of its own to the
 * numbers asserted here. The base page source is therefore an {@link EmptyPageSource}, which reports no bytes, no
 * read time and no memory, so everything the page source reports comes from the log side. The one test that reads a
 * base file hands out a page of its own, to cover the page the base file read holds.
 */
class TestHudiPageSourceAccounting
{
    private static final String TABLE_PATH = "memory:///table";
    private static final String PARTITION = "partition";
    private static final String FILE_ID = "test-fileid1";
    private static final String INSTANT = "20240101000000000";

    @Test
    void testMemoryUsageGrowsWithBufferedLogRecords()
            throws Exception
    {
        try (Fixture oneRecord = openPageSource(1);
                Fixture manyRecords = openPageSource(1_000)) {
            long oneRecordUsage = oneRecord.pageSource().getMemoryUsage();
            long manyRecordsUsage = manyRecords.pageSource().getMemoryUsage();

            // Without the merge buffer the page source would report the memory of the base page source alone, which is
            // an empty page source here, plus the empty page builder: a constant that does not grow with the log
            // records of the split.
            assertThat(oneRecordUsage).isPositive();
            assertThat(manyRecordsUsage).isGreaterThan(oneRecordUsage);
        }
    }

    @Test
    void testCompletedBytesIncludeLogFileBytes()
            throws Exception
    {
        try (Fixture fewRecords = openPageSource(10);
                Fixture manyRecords = openPageSource(1_000)) {
            assertThat(fewRecords.pageSource().getCompletedBytes())
                    .as("the scanned content of the log block, the only input of this split")
                    .isPositive()
                    .isLessThanOrEqualTo(fewRecords.logFileSize());
            assertThat(manyRecords.pageSource().getCompletedBytes())
                    .as("a bigger log block is read as more bytes")
                    .isGreaterThan(fewRecords.pageSource().getCompletedBytes())
                    .isLessThanOrEqualTo(manyRecords.logFileSize());
        }
    }

    @Test
    void testReadTimeIncludesLogScan()
            throws Exception
    {
        try (Fixture fixture = openPageSource(1_000)) {
            // The base page source reads nothing here, so the read time of the split is the time the file group reader
            // measured for the log scan, which it reports in millis
            long logReadTimeMs = fixture.fileGroupReader().getReadStats().getTotalLogReadTimeMs();
            assertThat(logReadTimeMs).as("the log scan of this split is measured").isPositive();
            assertThat(fixture.pageSource().getReadTimeNanos()).isEqualTo(MILLISECONDS.toNanos(logReadTimeMs));
        }
    }

    /**
     * In skip-merge mode nothing is merged into the records map, which stays empty: the memory of the read is the
     * content of the log block the buffer is reading, which it holds through the iterator of that block. The blocks of
     * a log file are read lazily, so the buffer holds no content until it reads one.
     */
    @Test
    void testMemoryUsageIncludesUnmergedLogBlock()
            throws Exception
    {
        try (Fixture fixture = openPageSource(1_000, HoodieReaderConfig.REALTIME_SKIP_MERGE)) {
            fixture.pageSource().getNextSourcePage();

            assertThat(fixture.fileGroupReader().getRecordBufferMemoryUsageInBytes())
                    .as("the content of the log block the buffer is reading")
                    .isPositive();
            assertThat(fixture.pageSource().getMemoryUsage()).isPositive();
        }
    }

    /**
     * In skip-merge mode the blocks of the log files are only queued while the log files are scanned: their records
     * are read afterwards, one block at a time, and that read is part of the read time of the split.
     */
    @Test
    void testReadTimeIncludesLogBlockReadsWhenMergingIsSkipped()
            throws Exception
    {
        try (Fixture fixture = openPageSource(10_000, HoodieReaderConfig.REALTIME_SKIP_MERGE)) {
            long afterScan = fixture.pageSource().getReadTimeNanos();

            fixture.pageSource().getNextSourcePage();

            assertThat(fixture.pageSource().getReadTimeNanos())
                    .as("reading the records of the log block after the log files were scanned")
                    .isGreaterThan(afterScan);
            assertThat(fixture.pageSource().getReadTimeNanos())
                    .isEqualTo(MILLISECONDS.toNanos(fixture.fileGroupReader().getReadStats().getTotalLogReadTimeMs()));
        }
    }

    /**
     * A base page source reports the memory of the buffers it reads with, not of the page it hands over: that page is
     * held by the iterator over the base file until it reads the next one, so it is charged here. The page source of
     * this test reports no memory of its own, and reading the first record of the base file leaves the merge buffer
     * and the page builder as they were, so the whole growth of the reported memory is the page the base file read
     * handed over.
     */
    @Test
    void testMemoryUsageIncludesThePageTheBaseFileIteratorHolds()
            throws Exception
    {
        Page basePage = basePage(columnHandles(), 10);
        try (Fixture fixture = openPageSource(
                1,
                HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE,
                basePageSource(basePage, 0L),
                Option.of(baseFile()))) {
            long beforeTheBaseFileIsRead = fixture.pageSource().getMemoryUsage();
            long bufferMemoryBeforeTheBaseFileIsRead = fixture.fileGroupReader().getRecordBufferMemoryUsageInBytes();

            // Reads the first record of the base file, which materializes the page the base page source handed over
            assertThat(fixture.pageSource().isFinished()).isFalse();

            assertThat(fixture.fileGroupReader().getBaseFileIteratorRetainedSizeInBytes())
                    .isEqualTo(basePage.getRetainedSizeInBytes());
            // The base page source reports no memory of its own and the page builder is still empty, so the growth is
            // the page the base file read handed over plus the record the merge buffer took out of its map
            assertThat(fixture.pageSource().getMemoryUsage() - beforeTheBaseFileIsRead)
                    .isEqualTo(basePage.getRetainedSizeInBytes()
                            + fixture.fileGroupReader().getRecordBufferMemoryUsageInBytes()
                            - bufferMemoryBeforeTheBaseFileIsRead);
        }
    }

    private static Fixture openPageSource(int logRecordCount)
            throws Exception
    {
        return openPageSource(logRecordCount, HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE);
    }

    private static Fixture openPageSource(int logRecordCount, String mergeType)
            throws Exception
    {
        return openPageSource(logRecordCount, mergeType, new EmptyPageSource(), Option.empty());
    }

    private static Fixture openPageSource(int logRecordCount, String mergeType, ConnectorPageSource basePageSource, Option<HoodieBaseFile> baseFileOption)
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
                logRecords(schema, logRecordCount),
                Map.of(
                        HoodieLogBlock.HeaderMetadataType.INSTANT_TIME, INSTANT,
                        HoodieLogBlock.HeaderMetadataType.SCHEMA, schema.toString()),
                HoodieRecord.RECORD_KEY_METADATA_FIELD));
        writer.close();
        HoodieLogFile logFile = writer.getLogFile();
        long logFileSize = storage.getPathInfo(logFile.getPath()).getLength();

        List<HiveColumnHandle> columnHandles = columnHandles();
        HoodieTableConfig tableConfig = tableConfig();
        TypedProperties props = new TypedProperties();
        props.put(HoodieReaderConfig.MERGE_TYPE.key(), mergeType);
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
                basePageSource,
                columnHandles,
                (path, start, length, projection) -> {
                    throw new AssertionError("A classic Avro log block is not read through a parquet page source");
                },
                props,
                new TrinoTypeMapper(new TypeOperators()));
        HoodieFileGroupReader<IndexedRecord> fileGroupReader = HoodieFileGroupReader.<IndexedRecord>builder()
                .withReaderContext(readerContext)
                .withTableState(TableState.of(tablePath, tableConfig, Option.empty(), Option.empty()))
                .withStorage(storage)
                .withBaseFileOption(baseFileOption)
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

        return new Fixture(
                new HudiPageSource(basePageSource, fileGroupReader, columnHandles, PrefilledColumnValues.create(split)),
                fileGroupReader,
                storage,
                logFile.getPath());
    }

    /**
     * The base file of the split. Its path is never opened: the reader context reads the base file through the page
     * source of the split, exactly as the connector does.
     */
    private static HoodieBaseFile baseFile()
    {
        return new HoodieBaseFile(TABLE_PATH + "/" + PARTITION + "/" + FILE_ID + "_" + INSTANT + ".parquet");
    }

    /**
     * A page of base file records whose keys no log record of the split carries, so that reading one of them leaves
     * the merge buffer as it was.
     */
    private static Page basePage(List<HiveColumnHandle> columnHandles, int rowCount)
    {
        PageBuilder pageBuilder = new PageBuilder(columnHandles.stream().map(HiveColumnHandle::getType).toList());
        for (int row = 0; row < rowCount; row++) {
            pageBuilder.declarePosition();
            for (int channel = 0; channel < columnHandles.size(); channel++) {
                VARCHAR.writeString(pageBuilder.getBlockBuilder(channel), "base-" + columnHandles.get(channel).getName() + "-" + row);
            }
        }
        return pageBuilder.build();
    }

    private static ConnectorPageSource basePageSource(Page page, long memoryUsage)
    {
        return new ConnectorPageSource()
        {
            private boolean finished;

            @Override
            public long getCompletedBytes()
            {
                return 0;
            }

            @Override
            public long getReadTimeNanos()
            {
                return 0;
            }

            @Override
            public boolean isFinished()
            {
                return finished;
            }

            @Override
            public SourcePage getNextSourcePage()
            {
                finished = true;
                return SourcePage.create(page);
            }

            @Override
            public long getMemoryUsage()
            {
                return memoryUsage;
            }

            @Override
            public void close()
            {
            }
        };
    }

    private static List<HiveColumnHandle> columnHandles()
    {
        List<HiveColumnHandle> columnHandles = new ArrayList<>();
        List<String> columnNames = new ArrayList<>(HoodieRecord.HOODIE_META_COLUMNS);
        columnNames.add("value");
        for (int index = 0; index < columnNames.size(); index++) {
            columnHandles.add(createBaseColumn(
                    columnNames.get(index),
                    index,
                    HiveType.HIVE_STRING,
                    VARCHAR,
                    HiveColumnHandle.ColumnType.REGULAR,
                    Optional.empty()));
        }
        return columnHandles;
    }

    private static HoodieTableConfig tableConfig()
    {
        HoodieTableConfig tableConfig = new HoodieTableConfig();
        tableConfig.setValue(HoodieTableConfig.VERSION, "9");
        tableConfig.setValue(HoodieTableConfig.RECORD_MERGE_MODE, COMMIT_TIME_ORDERING.name());
        // The meta fields are populated by default, so the record key of a record is _hoodie_record_key
        return tableConfig;
    }

    private static Schema recordSchema()
    {
        SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record("test_record").fields();
        for (String metaColumn : HoodieRecord.HOODIE_META_COLUMNS) {
            fields = fields.name(metaColumn).type(Schema.create(Schema.Type.STRING)).noDefault();
        }
        return fields.name("value").type(Schema.create(Schema.Type.STRING)).noDefault().endRecord();
    }

    private static List<HoodieRecord> logRecords(HoodieSchema schema, int count)
    {
        List<HoodieRecord> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            GenericData.Record record = new GenericData.Record(schema.toAvroSchema());
            for (String metaColumn : HoodieRecord.HOODIE_META_COLUMNS) {
                record.put(metaColumn, metaColumn + "-" + i);
            }
            record.put(HoodieRecord.RECORD_KEY_METADATA_FIELD, "key-" + i);
            record.put("value", "value-" + i);
            records.add(new HoodieAvroIndexedRecord(new HoodieKey("key-" + i, PARTITION), record));
        }
        return records;
    }

    private record Fixture(
            HudiPageSource pageSource,
            HoodieFileGroupReader<IndexedRecord> fileGroupReader,
            HoodieStorage storage,
            StoragePath logFile)
            implements Closeable
    {
        long logFileSize()
                throws IOException
        {
            return storage.getPathInfo(logFile).getLength();
        }

        @Override
        public void close()
                throws IOException
        {
            pageSource.close();
        }
    }
}
