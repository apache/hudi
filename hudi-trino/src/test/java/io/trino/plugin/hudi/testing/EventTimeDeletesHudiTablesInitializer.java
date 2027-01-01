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
import org.apache.avro.JsonProperties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.config.HoodieWriteConfig;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.apache.hudi.common.model.HoodieRecord.HOODIE_IS_DELETED_FIELD;

/**
 * Creates a non-partitioned Merge-On-Read table in {@link RecordMergeMode#EVENT_TIME_ORDERING} that
 * exercises the read-side merge-mode dispatch with deletes (issue apache/hudi#18898). ONLY a record merge
 * mode is set (no payload class), so table creation persists the mode as-is, which is exactly the dispatch
 * input {@code HudiTrinoReaderContext.getRecordMerger} switches on.
 * <p>
 * A base commit is followed by a log commit carrying an update, a soft delete
 * ({@code _hoodie_is_deleted=true}), an OBSOLETE soft delete and an OBSOLETE update (both with an ordering
 * value LOWER than the base row's, so event-time merging must keep the base row), and then a hard-delete
 * commit ({@code writeClient.delete}) that produces a native delete log file read back through the
 * connector's {@code getFileRecordIterator}.
 * <p>
 * Records are wrapped in {@link HoodieAvroPayload}, which implements {@code HoodieRecordPayload} directly
 * (NOT {@code BaseAvroPayload}), so rows with {@code _hoodie_is_deleted=true} are written as DATA records
 * and delete semantics are evaluated at READ time. See {@code TestHudiMorMergeModeSemantics}.
 * <p>
 * The ordering field is a long by default. {@link OrderingType} also writes it as a decimal or a timestamp-millis
 * holding the same order, so the merge compares ordering values the base file's read converts (a decimal's bytes, a
 * timestamp's long) against the ones decoded from the log and delete blocks. {@link #withAvroLogBlocks} writes the
 * same commits at table version 9, where those blocks are Avro data and delete blocks in a log file rather than native
 * parquet and delete log files, so the ordering values the base read converts meet ones decoded from Avro.
 */
public class EventTimeDeletesHudiTablesInitializer
        extends AbstractMergerHudiTablesInitializer
{
    public static final String TABLE_NAME = OrderingType.LONG.tableName();
    public static final String RT_TABLE_NAME = OrderingType.LONG.rtTableName();

    // 1_700_000_000_000 ms is 2023-11-14 22:13:20 UTC
    private static final long TIMESTAMP_ORDERING_EPOCH_MILLIS = 1_700_000_000_000L;
    private static final Conversions.DecimalConversion DECIMAL_CONVERSION = new Conversions.DecimalConversion();

    public enum OrderingType
    {
        LONG("deletes_mor", Schema.create(Schema.Type.LONG)),
        DECIMAL("deletes_decimal_ordering_mor", HoodieSchema.createDecimal(12, 2).toAvroSchema()),
        TIMESTAMP_MILLIS("deletes_timestamp_ordering_mor", HoodieSchema.createTimestampMillis().toAvroSchema());

        private final String tableName;
        private final Schema schema;

        OrderingType(String tableName, Schema schema)
        {
            this.tableName = tableName;
            this.schema = schema;
        }

        public String tableName()
        {
            return tableName;
        }

        public String rtTableName()
        {
            return tableName + "_rt";
        }

        /** The snapshot table of {@link EventTimeDeletesHudiTablesInitializer#withAvroLogBlocks} for this type. */
        public String avroLogRtTableName()
        {
            return avroLogTableName() + "_rt";
        }

        private String avroLogTableName()
        {
            return "avro_log_" + tableName;
        }

        /** The ordering value of this type that sorts where {@code ts} does among the longs. */
        private Object orderingValue(long ts)
        {
            return switch (this) {
                case LONG -> ts;
                case DECIMAL -> DECIMAL_CONVERSION.toBytes(decimalOrderingValue(ts), schema, schema.getLogicalType());
                case TIMESTAMP_MILLIS -> TIMESTAMP_ORDERING_EPOCH_MILLIS + ts;
            };
        }
    }

    /**
     * The decimal ordering value for {@code ts}, chosen so that comparing the stored bytes instead of the numbers gets
     * the order wrong: the base value 0.02 is the single byte 0x02, the higher update 2.56 the two bytes 0x01 0x00, which
     * sort below it as bytes. A merge that skipped the decimal conversion would keep the base row over k1's update.
     */
    private static BigDecimal decimalOrderingValue(long ts)
    {
        return switch ((int) ts) {
            case 50 -> new BigDecimal("0.01");
            case 100 -> new BigDecimal("0.02");
            case 200 -> new BigDecimal("2.56");
            default -> throw new IllegalArgumentException("No decimal ordering value for ts " + ts);
        };
    }

    private final OrderingType orderingType;
    private final Optional<HoodieTableVersion> tableVersion;

    public EventTimeDeletesHudiTablesInitializer()
    {
        this(OrderingType.LONG);
    }

    public EventTimeDeletesHudiTablesInitializer(OrderingType orderingType)
    {
        this(orderingType.tableName(), orderingType, Optional.empty());
    }

    private EventTimeDeletesHudiTablesInitializer(String tableName, OrderingType orderingType, Optional<HoodieTableVersion> tableVersion)
    {
        super(tableName);
        this.orderingType = orderingType;
        this.tableVersion = tableVersion;
    }

    /** The table written at version 9, whose log and delete records sit in Avro blocks of a log file. */
    public static EventTimeDeletesHudiTablesInitializer withAvroLogBlocks(OrderingType orderingType)
    {
        return new EventTimeDeletesHudiTablesInitializer(orderingType.avroLogTableName(), orderingType, Optional.of(HoodieTableVersion.NINE));
    }

    @Override
    protected Optional<HoodieTableVersion> tableVersion()
    {
        return tableVersion;
    }

    @Override
    protected Schema avroSchema()
    {
        List<Schema.Field> fields = ImmutableList.of(
                new Schema.Field(RECORD_KEY_FIELD, Schema.create(Schema.Type.STRING)),
                new Schema.Field("name", Schema.create(Schema.Type.STRING)),
                new Schema.Field("value", Schema.create(Schema.Type.LONG)),
                new Schema.Field(ORDERING_FIELD, orderingType.schema),
                new Schema.Field(
                        HOODIE_IS_DELETED_FIELD,
                        Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.BOOLEAN)),
                        null,
                        JsonProperties.NULL_VALUE));
        return Schema.createRecord(orderingType.tableName(), null, null, false, new ArrayList<>(fields));
    }

    @Override
    protected void configureTableConfig(HoodieTableMetaClient.TableBuilder tableBuilder)
    {
        tableBuilder.setRecordMergeMode(RecordMergeMode.EVENT_TIME_ORDERING);
    }

    @Override
    protected void configureWriteConfig(HoodieWriteConfig.Builder writeConfigBuilder)
    {
        writeConfigBuilder.withRecordMergeMode(RecordMergeMode.EVENT_TIME_ORDERING);
    }

    @Override
    protected void writeInitialCommits(HoodieJavaWriteClient<HoodieAvroPayload> client)
    {
        Schema schema = avroSchema();
        // First commit: base parquet file with 6 keys, all at ordering value (ts) 100.
        String firstCommit = client.startCommit();
        List<WriteStatus> firstStatuses = client.bulkInsert(ImmutableList.of(
                record(schema, "k1", "k1_base", 10L, 100L, false),
                record(schema, "k2", "k2_base", 20L, 100L, false),
                record(schema, "k3", "k3_base", 30L, 100L, false),
                record(schema, "k4", "k4_base", 40L, 100L, false),
                record(schema, "k5", "k5_base", 50L, 100L, false),
                record(schema, "k6", "k6_base", 60L, 100L, false)), firstCommit);
        client.commit(firstCommit, firstStatuses);

        // Second commit (log file). Event-time merging must resolve each key by ordering value:
        //  - k1: update with HIGHER ts (200) -> update wins
        //  - k3: soft delete with HIGHER ts (200) -> row deleted at read time
        //  - k4: soft delete with LOWER ts (50) -> OBSOLETE delete, base row survives
        //  - k6: update with LOWER ts (50) -> OBSOLETE update, base row survives
        String secondCommit = client.startCommit();
        List<WriteStatus> secondStatuses = client.upsert(ImmutableList.of(
                record(schema, "k1", "k1_updated", 11L, 200L, false),
                record(schema, "k3", "k3_deleted", 33L, 200L, true),
                record(schema, "k4", "k4_deleted", 44L, 50L, true),
                record(schema, "k6", "k6_updated", 66L, 50L, false)), secondCommit);
        client.commit(secondCommit, secondStatuses);

        // Third commit: HARD delete of k2. At the current table version this produces a native
        // delete log file, which the file-group reader reads back through the connector's
        // getFileRecordIterator with the synthetic delete-log schema (record key + ordering).
        // Hard deletes carry the sentinel ordering value and win regardless of merge mode.
        String deleteCommit = client.startCommit();
        List<WriteStatus> deleteStatuses = client.delete(
                ImmutableList.of(hoodieKey("k2")), deleteCommit);
        client.commit(deleteCommit, deleteStatuses);
    }

    private HoodieRecord<HoodieAvroPayload> record(Schema schema, String key, String name, long value, long ts, boolean deleted)
    {
        GenericRecord record = new GenericData.Record(schema);
        record.put(RECORD_KEY_FIELD, key);
        record.put("name", name);
        record.put("value", value);
        record.put(ORDERING_FIELD, orderingType.orderingValue(ts));
        record.put(HOODIE_IS_DELETED_FIELD, deleted);
        // HoodieAvroPayload passes the record through untouched (it is not a BaseAvroPayload), so a row
        // with _hoodie_is_deleted=true is WRITTEN as a data record and only deleted at merge/read time.
        return avroRecord(record, key);
    }
}
