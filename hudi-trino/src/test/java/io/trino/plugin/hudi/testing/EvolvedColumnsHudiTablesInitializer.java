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
package io.trino.plugin.hudi.testing;

import com.google.common.collect.ImmutableList;
import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.table.HoodieTableVersion;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

/**
 * Creates a non-partitioned Merge-On-Read table whose schema evolves while its file slice already has a base file and a
 * log file, so the snapshot read merges records written under both schemas into the evolved one. Columns are widened,
 * at the top level and inside a record, and columns are added:
 * <pre>
 * column          before                         after
 * c_int_long      int                            long
 * c_float_double  float                          double
 * c_int_string    int                            string
 * c_decimal       decimal(10, 2)                 decimal(12, 4)
 * c_long_ts       long                           timestamp-millis
 * c_record        a int, d decimal(10, 2), id    a long, d decimal(12, 4), id
 * c_added_uuid    (absent)                       uuid
 * c_added_ts      (absent)                       timestamp-millis
 * </pre>
 * {@code c_record.id} is a uuid in both, so a record with a widened field also needs a read conversion. The added
 * columns are of types the read converts, and are null for every record written before the evolution.
 * Rows are filled from a seed. The first commit writes k1, k2 and k3 with seeds 1, 2 and 3 into the base file, and the
 * second rewrites k1 with seed 11 into a log file, both under the schema before the evolution. The third rewrites k2
 * with seed 22 into a second log file under the evolved schema, which becomes the table schema:
 * <pre>
 * k1: old base row, old log record (seed 11)
 * k2: old base row, new log record (seed 22)
 * k3: old base row (seed 3)
 * </pre>
 * Written at table version 9 the log files hold Avro data blocks, and at version 10 native parquet logs: the two go
 * through different readers, see {@code TestHudiSchemaTypedColumns}.
 */
public class EvolvedColumnsHudiTablesInitializer
        extends AbstractMergerHudiTablesInitializer
{
    public static final String AVRO_LOG_TABLE_NAME = "evolved_columns_avro_log_mor";
    public static final String AVRO_LOG_RT_TABLE_NAME = AVRO_LOG_TABLE_NAME + "_rt";
    public static final String PARQUET_LOG_TABLE_NAME = "evolved_columns_parquet_log_mor";
    public static final String PARQUET_LOG_RT_TABLE_NAME = PARQUET_LOG_TABLE_NAME + "_rt";

    // 1_700_000_000_123 ms is 2023-11-14 22:13:20.123 UTC; each seed adds a day
    private static final long FIRST_EPOCH_MILLIS = 1_700_000_000_123L;
    private static final long MILLIS_PER_DAY = 86_400_000L;

    private static final Schema SCHEMA_BEFORE = schema(
            HoodieSchema.create(HoodieSchemaType.INT),
            HoodieSchema.create(HoodieSchemaType.FLOAT),
            HoodieSchema.create(HoodieSchemaType.INT),
            HoodieSchema.createDecimal(10, 2),
            HoodieSchema.create(HoodieSchemaType.LONG),
            ImmutableList.of());
    private static final Schema SCHEMA_AFTER = schema(
            HoodieSchema.create(HoodieSchemaType.LONG),
            HoodieSchema.create(HoodieSchemaType.DOUBLE),
            HoodieSchema.create(HoodieSchemaType.STRING),
            HoodieSchema.createDecimal(12, 4),
            HoodieSchema.createTimestampMillis(),
            ImmutableList.of(
                    nullableField("c_added_uuid", HoodieSchema.createUUID()),
                    nullableField("c_added_ts", HoodieSchema.createTimestampMillis())));
    private static final Conversions.DecimalConversion DECIMAL_CONVERSION = new Conversions.DecimalConversion();

    private final HoodieTableVersion tableVersion;

    private EvolvedColumnsHudiTablesInitializer(String tableName, HoodieTableVersion tableVersion)
    {
        super(tableName);
        this.tableVersion = tableVersion;
    }

    /** The table at version 9, whose log files hold Avro data blocks. */
    public static EvolvedColumnsHudiTablesInitializer withAvroLogBlocks()
    {
        return new EvolvedColumnsHudiTablesInitializer(AVRO_LOG_TABLE_NAME, HoodieTableVersion.NINE);
    }

    /** The table at version 10, whose log files are native parquet. */
    public static EvolvedColumnsHudiTablesInitializer withParquetLogFiles()
    {
        return new EvolvedColumnsHudiTablesInitializer(PARQUET_LOG_TABLE_NAME, HoodieTableVersion.TEN);
    }

    private static Schema schema(
            HoodieSchema intLong,
            HoodieSchema floatDouble,
            HoodieSchema intString,
            HoodieSchema decimal,
            HoodieSchema longTimestamp,
            List<HoodieSchemaField> addedFields)
    {
        HoodieSchema record = HoodieSchema.createRecord("c_record", null, null, ImmutableList.of(
                HoodieSchemaField.of("a", intLong),
                HoodieSchemaField.of("d", decimal),
                HoodieSchemaField.of("id", HoodieSchema.createUUID())));
        return HoodieSchema.createRecord("evolved_columns", null, null, ImmutableList.<HoodieSchemaField>builder()
                .add(HoodieSchemaField.of(RECORD_KEY_FIELD, HoodieSchema.create(HoodieSchemaType.STRING)))
                .add(HoodieSchemaField.of(ORDERING_FIELD, HoodieSchema.create(HoodieSchemaType.LONG)))
                .add(HoodieSchemaField.of("c_int_long", intLong))
                .add(HoodieSchemaField.of("c_float_double", floatDouble))
                .add(HoodieSchemaField.of("c_int_string", intString))
                .add(HoodieSchemaField.of("c_decimal", decimal))
                .add(HoodieSchemaField.of("c_long_ts", longTimestamp))
                .add(HoodieSchemaField.of("c_record", record))
                .addAll(addedFields)
                .build()).toAvroSchema();
    }

    private static HoodieSchemaField nullableField(String name, HoodieSchema schema)
    {
        return HoodieSchemaField.of(name, HoodieSchema.createNullable(schema), null, HoodieSchema.NULL_VALUE);
    }

    @Override
    protected Schema avroSchema()
    {
        return SCHEMA_AFTER;
    }

    @Override
    protected Optional<HoodieTableVersion> tableVersion()
    {
        return Optional.of(tableVersion);
    }

    @Override
    protected void writeInitialCommits(HoodieJavaWriteClient<HoodieAvroPayload> client)
    {
        try (HoodieJavaWriteClient<HoodieAvroPayload> clientBefore = createWriteClient(SCHEMA_BEFORE)) {
            String baseCommit = clientBefore.startCommit();
            clientBefore.commit(baseCommit, clientBefore.bulkInsert(ImmutableList.of(
                    before("k1", 100L, 1),
                    before("k2", 100L, 2),
                    before("k3", 100L, 3)), baseCommit));
            String logCommit = clientBefore.startCommit();
            clientBefore.commit(logCommit, clientBefore.upsert(ImmutableList.of(before("k1", 200L, 11)), logCommit));
        }
        String evolvedCommit = client.startCommit();
        client.commit(evolvedCommit, client.upsert(ImmutableList.of(after("k2", 200L, 22)), evolvedCommit));
    }

    private static HoodieRecord<HoodieAvroPayload> before(String key, long ts, int seed)
    {
        GenericRecord record = new GenericData.Record(SCHEMA_BEFORE);
        record.put(RECORD_KEY_FIELD, key);
        record.put(ORDERING_FIELD, ts);
        record.put("c_int_long", seed);
        record.put("c_float_double", seed + 0.5f);
        record.put("c_int_string", seed);
        record.put("c_decimal", decimal(SCHEMA_BEFORE.getField("c_decimal").schema(), seed));
        record.put("c_long_ts", FIRST_EPOCH_MILLIS + seed * MILLIS_PER_DAY);
        GenericRecord nested = new GenericData.Record(SCHEMA_BEFORE.getField("c_record").schema());
        nested.put("a", seed);
        nested.put("d", decimal(nested.getSchema().getField("d").schema(), seed));
        nested.put("id", uuid(seed, 0));
        record.put("c_record", nested);
        return avroRecord(record, key);
    }

    private static HoodieRecord<HoodieAvroPayload> after(String key, long ts, int seed)
    {
        GenericRecord record = new GenericData.Record(SCHEMA_AFTER);
        record.put(RECORD_KEY_FIELD, key);
        record.put(ORDERING_FIELD, ts);
        record.put("c_int_long", (long) seed);
        record.put("c_float_double", seed + 0.5d);
        record.put("c_int_string", String.valueOf(seed));
        record.put("c_decimal", decimal(SCHEMA_AFTER.getField("c_decimal").schema(), seed));
        record.put("c_long_ts", FIRST_EPOCH_MILLIS + seed * MILLIS_PER_DAY);
        GenericRecord nested = new GenericData.Record(SCHEMA_AFTER.getField("c_record").schema());
        nested.put("a", (long) seed);
        nested.put("d", decimal(nested.getSchema().getField("d").schema(), seed));
        nested.put("id", uuid(seed, 0));
        record.put("c_record", nested);
        record.put("c_added_uuid", uuid(seed, 1));
        record.put("c_added_ts", FIRST_EPOCH_MILLIS + seed * MILLIS_PER_DAY);
        return avroRecord(record, key);
    }

    /** The text of the uuid the rows hold for {@code seed}, one per {@code discriminator} so the uuid columns differ. */
    public static String uuid(int seed, int discriminator)
    {
        return "%08x-%04x-4000-8000-%012x".formatted(seed, discriminator, seed);
    }

    /** {@code <seed>.25} at the scale of {@code decimalSchema}, so the unscaled value differs between the two schemas. */
    private static Object decimal(Schema decimalSchema, int seed)
    {
        int scale = ((org.apache.avro.LogicalTypes.Decimal) decimalSchema.getLogicalType()).getScale();
        return DECIMAL_CONVERSION.toBytes(BigDecimal.valueOf(seed * 100L + 25, 2).setScale(scale), decimalSchema, decimalSchema.getLogicalType());
    }
}
