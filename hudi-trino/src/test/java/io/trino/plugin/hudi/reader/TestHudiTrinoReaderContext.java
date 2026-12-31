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

import io.trino.metastore.HiveType;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hudi.storage.TrinoStorageConfiguration;
import io.trino.plugin.hudi.util.TrinoTypeMapper;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.TypeOperators;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.DeleteRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.BufferedRecordMerger;
import org.apache.hudi.common.table.read.BufferedRecordMergerFactory;
import org.apache.hudi.common.table.read.BufferedRecords;
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.storage.StoragePath;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.apache.hudi.common.config.RecordMergeMode.EVENT_TIME_ORDERING;
import static org.apache.hudi.common.table.HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX;
import static org.apache.hudi.keygen.constant.KeyGeneratorOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;

class TestHudiTrinoReaderContext
{
    @ParameterizedTest
    @CsvSource({"9, false", "11, true"})
    void testDateOrderingWithSerializedDelete(int deleteEpochDay, boolean expectDeleted)
            throws IOException
    {
        HoodieSchema schema = schemaWithOrdering(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)));
        TypedProperties props = new TypedProperties();
        HudiTrinoReaderContext readerContext = createReaderContext(schema, tableConfig(), props);
        GenericRecord record = new GenericData.Record(schema.toAvroSchema());
        record.put("id", "key");
        record.put("ordering", 10);
        BufferedRecord<IndexedRecord> data = BufferedRecords.fromEngineRecord(
                record, "key", schema, readerContext.getRecordContext(), List.of("ordering"), null);
        BufferedRecord<IndexedRecord> delete = readDelete(readerContext, deleteEpochDay);
        BufferedRecordMerger<IndexedRecord> merger = BufferedRecordMergerFactory.create(
                readerContext, EVENT_TIME_ORDERING, false, Option.empty(), schema, Option.empty(), props, Option.empty());

        assertThat(merger.finalMerge(data, delete)).isSameAs(expectDeleted ? delete : data);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void testTimestampOrderingConfiguration(boolean consistentTimestamp, boolean persistedProperty)
            throws IOException
    {
        HoodieSchema schema = schemaWithOrdering(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)));
        HoodieTableConfig tableConfig = tableConfig();
        TypedProperties props = new TypedProperties();
        String key = KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key();
        if (persistedProperty) {
            tableConfig.setValue(RECORD_MERGE_PROPERTY_PREFIX + key, Boolean.toString(consistentTimestamp));
            // Persisted merge properties take precedence over the reader's value.
            props.setProperty(key, Boolean.toString(!consistentTimestamp));
        }
        else {
            props.setProperty(key, Boolean.toString(consistentTimestamp));
        }
        HudiTrinoReaderContext readerContext = createReaderContext(schema, tableConfig, props);
        GenericRecord record = new GenericData.Record(schema.toAvroSchema());
        record.put("id", "key");
        record.put("ordering", 1_234_567L);
        Object expected = consistentTimestamp ? new Timestamp(1234) : 1_234_567L;

        assertThat(readerContext.getRecordContext().getOrderingValue(record, schema, List.of("ordering"))).isEqualTo(expected);
        assertThat(readDelete(readerContext, 1_234_567L).getOrderingValue()).isEqualTo(expected);
    }

    /**
     * The records of a native log block are read through a Trino page source built on demand, which nothing else
     * accounts for: the iterator over them reports the memory of that page source and of the page it holds.
     */
    @Test
    void testLogRecordIteratorReportsTheMemoryItRetains()
    {
        HoodieSchema schema = schemaWithOrdering(Schema.create(Schema.Type.LONG));
        Page page = new Page(1, new IntArrayBlock(1, Optional.empty(), new int[] {1}));
        long pageSourceMemory = 512L;
        HudiTrinoReaderContext readerContext = new HudiTrinoReaderContext(
                new TrinoStorageConfiguration(),
                tableConfig(),
                new EmptyPageSource(),
                List.of(),
                (path, start, length, projection) -> singlePageSource(page, pageSourceMemory),
                new TypedProperties(),
                new TrinoTypeMapper(new TypeOperators()));

        try (ClosableIterator<IndexedRecord> iterator = readerContext.getFileRecordIterator(
                new StoragePath("memory:///table/partition/.test-fileid1_20240101000000000.log.1_1-0-1"),
                0,
                100,
                schema,
                schema,
                null)) {
            // Before the first page is read, the iterator holds only the page source
            assertThat(iterator.getRetainedSizeInBytes()).isEqualTo(pageSourceMemory);

            assertThat(iterator.hasNext()).isTrue();

            // The page the log page source handed over is held here until the records of the next page are read
            assertThat(iterator.getRetainedSizeInBytes()).isEqualTo(pageSourceMemory + page.getRetainedSizeInBytes());
        }
    }

    /**
     * The page source of the base file is charged by the page source of the split, so the iterator over its records
     * reports only the page it holds.
     */
    @Test
    void testBaseRecordIteratorReportsOnlyThePageItHolds()
    {
        HoodieSchema schema = schemaWithOrdering(Schema.create(Schema.Type.LONG));
        List<HiveColumnHandle> columnHandles = List.of(
                createBaseColumn("id", 0, HiveType.HIVE_STRING, VARCHAR, HiveColumnHandle.ColumnType.REGULAR, Optional.empty()),
                createBaseColumn("ordering", 1, HiveType.HIVE_LONG, BIGINT, HiveColumnHandle.ColumnType.REGULAR, Optional.empty()));
        PageBuilder pageBuilder = new PageBuilder(List.of(VARCHAR, BIGINT));
        pageBuilder.declarePosition();
        VARCHAR.writeString(pageBuilder.getBlockBuilder(0), "key");
        BIGINT.writeLong(pageBuilder.getBlockBuilder(1), 1L);
        Page page = pageBuilder.build();
        HudiTrinoReaderContext readerContext = new HudiTrinoReaderContext(
                new TrinoStorageConfiguration(),
                tableConfig(),
                singlePageSource(page, 512L),
                columnHandles,
                (path, start, length, projection) -> {
                    throw new AssertionError("Unexpected parquet read of a log file");
                },
                new TypedProperties(),
                new TrinoTypeMapper(new TypeOperators()));

        try (ClosableIterator<IndexedRecord> iterator = readerContext.getFileRecordIterator(
                new StoragePath("memory:///table/partition/test-fileid1_20240101000000000.parquet"),
                0,
                100,
                schema,
                schema,
                null)) {
            // Nothing is held before the first page is read
            assertThat(iterator.getRetainedSizeInBytes()).isZero();

            assertThat(iterator.hasNext()).isTrue();

            // The page the base page source handed over is held here; the memory of that page source itself is
            // charged by the page source of the split
            assertThat(iterator.getRetainedSizeInBytes()).isEqualTo(page.getRetainedSizeInBytes());
        }
    }

    private static ConnectorPageSource singlePageSource(Page page, long memoryUsage)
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

    private static HoodieSchema schemaWithOrdering(Schema orderingSchema)
    {
        return HoodieSchema.fromAvroSchema(SchemaBuilder.record("test_record").fields()
                .requiredString("id")
                .name("ordering").type(orderingSchema).noDefault()
                .endRecord());
    }

    private static HoodieTableConfig tableConfig()
    {
        HoodieTableConfig tableConfig = new HoodieTableConfig();
        tableConfig.setValue(HoodieTableConfig.VERSION, "9");
        tableConfig.setValue(HoodieTableConfig.RECORD_MERGE_MODE, EVENT_TIME_ORDERING.name());
        tableConfig.setValue(HoodieTableConfig.ORDERING_FIELDS, "ordering");
        return tableConfig;
    }

    private static HudiTrinoReaderContext createReaderContext(HoodieSchema schema, HoodieTableConfig tableConfig, TypedProperties props)
    {
        // These tests consume classic log records directly; no page source is read.
        HudiTrinoReaderContext readerContext = new HudiTrinoReaderContext(
                new TrinoStorageConfiguration(), tableConfig, new EmptyPageSource(), List.of(),
                (path, start, length, projection) -> {
                    throw new AssertionError("Unexpected parquet read");
                }, props, new TrinoTypeMapper(new TypeOperators()));
        TypedProperties mergeProps = ConfigUtils.getMergeProps(props, tableConfig);
        readerContext.initRecordMerger(mergeProps);
        readerContext.setHasLogFiles(false);
        readerContext.setHasBootstrapBaseFile(false);
        HoodieSchema projectedSchema = HoodieSchema.fromAvroSchema(SchemaBuilder.record("test_record").fields().requiredString("id").endRecord());
        // The ordering field can be absent from the projection, so initialization must use the table schema.
        readerContext.setSchemaHandler(new FileGroupReaderSchemaHandler<>(
                readerContext, schema, projectedSchema, Option.empty(), mergeProps,
                TableState.of(new StoragePath("/test-table"), tableConfig, Option.empty(), Option.empty())));
        return readerContext;
    }

    private static BufferedRecord<IndexedRecord> readDelete(HudiTrinoReaderContext readerContext, Comparable<?> orderingValue)
            throws IOException
    {
        HoodieDeleteBlock written = new HoodieDeleteBlock(List.of(Pair.of(DeleteRecord.create("key", "", orderingValue), -1L)), Map.of());
        HoodieDeleteBlock read = new HoodieDeleteBlock(Option.of(written.getContentBytes(null).toByteArray()),
                null, false, Option.empty(), Map.of(), Map.of());
        return read.getRecordsToDelete(readerContext).getFirst();
    }
}
