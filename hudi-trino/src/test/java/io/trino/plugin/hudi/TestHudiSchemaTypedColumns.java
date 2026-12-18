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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.plugin.hudi.testing.CompositeHudiTablesInitializer;
import io.trino.plugin.hudi.testing.HoodieSchemaTypesHudiTablesInitializer;
import io.trino.plugin.hudi.testing.MislabeledTimestampHudiTablesInitializer;
import io.trino.plugin.hudi.testing.PassThroughTestPayload;
import io.trino.plugin.hudi.util.TrinoTypeMapper;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.type.TypeOperators;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.hudi.testing.HoodieSchemaTypesHudiTablesInitializer.ENUM_SYMBOLS;
import static io.trino.plugin.hudi.testing.HoodieSchemaTypesHudiTablesInitializer.TABLE_SCHEMA;
import static io.trino.plugin.hudi.testing.HoodieSchemaTypesHudiTablesInitializer.uuid;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static java.lang.String.join;
import static java.time.format.DateTimeFormatter.ofPattern;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Columns typed from the Hudi table schema, end to end over Merge-On-Read tables:
 * <ul>
 *   <li>{@link HoodieSchemaTypesHudiTablesInitializer} holds one column per HoodieSchema type, read from the base files
 *       and through the merge, both by the commit-time merger and by a payload</li>
 *   <li>{@link MislabeledTimestampHudiTablesInitializer} holds files whose timestamps carry the wrong logical type, and
 *       files that look the same but hold the unit they are labelled with</li>
 * </ul>
 */
public class TestHudiSchemaTypedColumns
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HudiQueryRunner.builder()
                .setDataLoader(new CompositeHudiTablesInitializer(
                        new HoodieSchemaTypesHudiTablesInitializer(),
                        HoodieSchemaTypesHudiTablesInitializer.withPayloadMerge(),
                        new MislabeledTimestampHudiTablesInitializer(),
                        MislabeledTimestampHudiTablesInitializer.withRealMicros()))
                .build();
    }

    @Test
    public void testColumnTypesFollowTheTypeMapper()
    {
        TrinoTypeMapper typeMapper = new TrinoTypeMapper(new TypeOperators());
        Map<String, String> expectedTypes = TABLE_SCHEMA.getFields().stream()
                .collect(toImmutableMap(HoodieSchemaField::name, field -> typeMapper.toTypeSystem(field.schema()).getDisplayName()));
        for (String table : List.of(HoodieSchemaTypesHudiTablesInitializer.TABLE_NAME, HoodieSchemaTypesHudiTablesInitializer.RT_TABLE_NAME)) {
            Map<String, String> describedTypes = columnTypes(computeActual("DESCRIBE " + table));
            assertThat(describedTypes).containsAllEntriesOf(expectedTypes);
            // The metastore declares these the way Hive sync does (binary, int, bigint); the schema types replace them
            assertThat(describedTypes).containsAllEntriesOf(ImmutableMap.of(
                    "c_uuid", "uuid",
                    "c_time_millis", "time(3)",
                    "c_timestamp_micros", "timestamp(6) with time zone",
                    "c_local_timestamp_micros", "timestamp(6)",
                    "c_vector_float", "array(real)"));
        }
    }

    @Test
    public void testUtcAdjustedTimestampIsAnInstantInEverySessionZone()
    {
        // A UTC-adjusted timestamp reads as an instant, as Spark writes it. Flink stores its wall-clock TIMESTAMP(p)
        // UTC-adjusted too, so a Flink table's values read as that wall-clock time at UTC: a plain timestamp literal is
        // taken at the session zone and matches only in a UTC session
        Session losAngeles = Session.builder(getSession())
                .setTimeZoneKey(getTimeZoneKey("America/Los_Angeles"))
                .build();
        Session utc = Session.builder(getSession())
                .setTimeZoneKey(UTC_KEY)
                .build();
        String rtTable = HoodieSchemaTypesHudiTablesInitializer.RT_TABLE_NAME;
        String instant = "TIMESTAMP '" + timestampText(3) + ".123 UTC'";
        String wallClock = "TIMESTAMP '" + timestampText(3) + ".123'";
        assertThat(query(losAngeles, "SELECT key FROM " + rtTable + " WHERE c_timestamp_millis = " + instant))
                .matches("VALUES VARCHAR 'k3'");
        assertQueryReturnsEmptyResult(losAngeles, "SELECT key FROM " + rtTable + " WHERE c_timestamp_millis = " + wallClock);
        assertThat(query(utc, "SELECT key FROM " + rtTable + " WHERE c_timestamp_millis = " + wallClock))
                .matches("VALUES VARCHAR 'k3'");
        // The value keeps its zone whatever the session's
        assertThat(query(losAngeles, "SELECT c_timestamp_millis FROM " + rtTable + " WHERE key = 'k3'"))
                .matches("VALUES " + instant);
    }

    @Test
    public void testMislabeledTimestampsReadAsTheTableSchemaSays()
    {
        // k1's base and log files label c_ts micros and c_local_ts a plain long, both holding millis; k2's file is
        // written as the table schema says. All read as the table schema's millis, as Spark's readers repair them: the
        // read-optimized table from the base files, the snapshot through the merge of k1's base row and log record
        String roTable = MislabeledTimestampHudiTablesInitializer.TABLE_NAME;
        String rtTable = MislabeledTimestampHudiTablesInitializer.RT_TABLE_NAME;
        String k2 = " (VARCHAR 'k2', TIMESTAMP '2023-11-15 22:13:20.123 UTC', TIMESTAMP '2023-11-15 22:13:20.123')";
        assertThat(query("SELECT key, c_ts, c_local_ts FROM " + roTable))
                .matches("VALUES (VARCHAR 'k1', TIMESTAMP '2023-11-14 22:13:20.123 UTC', TIMESTAMP '2023-11-14 22:13:20.123')," + k2);
        assertThat(query("SELECT key, c_ts, c_local_ts FROM " + rtTable))
                .matches("VALUES (VARCHAR 'k1', TIMESTAMP '2023-11-14 23:13:20.123 UTC', TIMESTAMP '2023-11-14 23:13:20.123')," + k2);

        // The mislabeled base file's statistics read a thousand times small, so a predicate pushed into them would drop
        // k1's row group; a timestamp with time zone is not. A split with log files never pushes down, so only the
        // read-optimized table can show it
        assertThat(query("SELECT key FROM " + roTable + " WHERE c_ts = TIMESTAMP '2023-11-14 22:13:20.123 UTC'"))
                .matches("VALUES VARCHAR 'k1'");
    }

    @ParameterizedTest
    @ValueSource(strings = {MislabeledTimestampHudiTablesInitializer.REAL_MICROS_TABLE_NAME, MislabeledTimestampHudiTablesInitializer.REAL_MICROS_RT_TABLE_NAME})
    public void testRealMicrosUnderAMillisFieldFailTheRead(String table)
    {
        // Same schemas as the mislabeled files, but read as millis these values are tens of thousands of years off: the
        // read fails rather than return them (#21132). A query that does not read the column is not affected
        assertQueryFails("SELECT c_ts FROM " + table, ".*c_ts.*");
        assertQuery("SELECT key FROM " + table, "VALUES 'k1', 'k2'");
    }

    @ParameterizedTest
    @ValueSource(strings = {HoodieSchemaTypesHudiTablesInitializer.RT_TABLE_NAME, HoodieSchemaTypesHudiTablesInitializer.PAYLOAD_RT_TABLE_NAME})
    public void testSnapshotReadMergesEveryHoodieSchemaType(String rtTable)
    {
        // k1 is rewritten with seed 8 and k2 nulled in the log file; k3 comes from the base file alone, through
        // serialize() and back. The payload table merges through the payload, which serializes the base record the
        // read built for every type, and merges as commit time does
        assertThat(query("SELECT " + schemaColumnList() + " FROM " + rtTable))
                .matches("VALUES " + join(", ",
                        populatedRow("k1", 200, 8),
                        nullRow("k2", 200),
                        populatedRow("k3", 100, 3)));
    }

    @Test
    public void testPayloadTableMergesThroughThePayload()
    {
        // Hudi translates the payloads it deprecates into merge modes; this one must stay a CUSTOM payload merge, or
        // the payload case above would read through the commit-time merger and prove nothing about the payload path
        String schemaName = getSession().getSchema().orElseThrow();
        String tableName = HoodieSchemaTypesHudiTablesInitializer.PAYLOAD_TABLE_NAME;
        HudiConnector connector = (HudiConnector) getQueryRunner().getCoordinator().getConnector("hudi");
        String basePath = connector.getInjector().getInstance(HiveMetastoreFactory.class).createMetastore(Optional.empty())
                .getTable(schemaName, tableName).orElseThrow()
                .getStorage().getLocation();
        TrinoFileSystem fileSystem = connector.getInjector().getInstance(TrinoFileSystemFactory.class).create(ConnectorIdentity.ofUser("test"));
        HoodieTableConfig tableConfig = HudiUtil.buildTableMetaClient(fileSystem, schemaName + "." + tableName, basePath).getTableConfig();
        assertThat(tableConfig.getRecordMergeMode()).isEqualTo(RecordMergeMode.CUSTOM);
        assertThat(tableConfig.getPayloadClass()).isEqualTo(PassThroughTestPayload.class.getName());
    }

    @Test
    public void testReadOptimizedReadsEveryHoodieSchemaType()
    {
        assertThat(query("SELECT " + schemaColumnList() + " FROM " + HoodieSchemaTypesHudiTablesInitializer.TABLE_NAME))
                .matches("VALUES " + join(", ",
                        populatedRow("k1", 100, 1),
                        populatedRow("k2", 100, 2),
                        populatedRow("k3", 100, 3)));
    }

    @Test
    public void testPredicatesOnHoodieSchemaTypes()
    {
        Session session = getSession();
        String rtTable = HoodieSchemaTypesHudiTablesInitializer.RT_TABLE_NAME;
        String roTable = HoodieSchemaTypesHudiTablesInitializer.TABLE_NAME;

        assertThat(query(session, "SELECT key FROM " + rtTable + " WHERE c_timestamp_micros = TIMESTAMP '" + timestampText(8) + ".123456 UTC'"))
                .matches("VALUES VARCHAR 'k1'");
        // k1's base value was replaced in the log file: only the read-optimized table still holds it
        assertQueryReturnsEmptyResult(session, "SELECT key FROM " + rtTable + " WHERE c_timestamp_micros = TIMESTAMP '" + timestampText(1) + ".123456 UTC'");
        assertThat(query(session, "SELECT key FROM " + roTable + " WHERE c_timestamp_micros = TIMESTAMP '" + timestampText(1) + ".123456 UTC'"))
                .matches("VALUES VARCHAR 'k1'");
        // A range over timestamp(3) with time zone; k2 is null in the snapshot
        assertThat(query(session, "SELECT key FROM " + rtTable + " WHERE c_timestamp_millis > TIMESTAMP '" + timestampText(2) + ".123 UTC'"))
                .matches("VALUES VARCHAR 'k1', VARCHAR 'k3'");
        assertThat(query(session, "SELECT key FROM " + roTable + " WHERE c_timestamp_millis > TIMESTAMP '" + timestampText(2) + ".123 UTC'"))
                .matches("VALUES VARCHAR 'k3'");

        // The uuid column is stored as its text form; the read converts it, so the predicate compares uuid values
        assertThat(query(session, "SELECT key FROM " + rtTable + " WHERE c_uuid = UUID '" + uuid(3, 0) + "'"))
                .matches("VALUES VARCHAR 'k3'");
        assertQueryReturnsEmptyResult(session, "SELECT key FROM " + rtTable + " WHERE c_uuid = UUID '" + uuid(1, 0) + "'");
        assertThat(query(session, "SELECT key FROM " + roTable + " WHERE c_uuid = UUID '" + uuid(1, 0) + "'"))
                .matches("VALUES VARCHAR 'k1'");
        assertThat(query(session, "SELECT key FROM " + rtTable + " WHERE c_record.id = UUID '" + uuid(8, 1) + "'"))
                .matches("VALUES VARCHAR 'k1'");
    }

    private static Map<String, String> columnTypes(MaterializedResult result)
    {
        return result.getMaterializedRows().stream()
                .collect(toImmutableMap(row -> (String) row.getField(0), row -> (String) row.getField(1)));
    }

    private static String schemaColumnList()
    {
        return TABLE_SCHEMA.getFields().stream()
                .map(HoodieSchemaField::name)
                .collect(joining(", "));
    }

    /**
     * The SQL literals for the values HoodieSchemaTypesHudiTablesInitializer writes from {@code seed}, in
     * {@link #schemaColumnList()} order, each typed exactly as its column so the result types are compared too.
     */
    private static String populatedRow(String key, long ts, int seed)
    {
        String timestamp = timestampText(seed);
        String blob = seed % 2 == 1
                ? "ROW(VARCHAR 'INLINE', X'B10B%02X', NULL)".formatted(seed)
                : "ROW(VARCHAR 'OUT_OF_LINE', NULL, ROW(VARCHAR 'file:///blobs/blob-%s.bin', BIGINT '%s', NULL, true))".formatted(seed, 16 * seed);
        return "(" + join(", ",
                "VARCHAR '%s'".formatted(key),
                "BIGINT '%s'".formatted(ts),
                String.valueOf(seed % 2 == 0),
                "INTEGER '%s'".formatted(100 * seed),
                "BIGINT '%s'".formatted(10_000_000_000L * seed),
                "REAL '%s'".formatted(seed + 0.5f),
                "DOUBLE '%s'".formatted(seed + 0.25),
                "VARCHAR 'string-%s'".formatted(seed),
                "X'CAFE%02X'".formatted(seed),
                "VARCHAR '%s'".formatted(ENUM_SYMBOLS.get(seed % ENUM_SYMBOLS.size())),
                "X'DEADBE%02X'".formatted(seed),
                "UUID '%s'".formatted(uuid(seed, 0)),
                "CAST(DECIMAL '-%s.25' AS decimal(10, 2))".formatted(seed),
                "CAST(DECIMAL '1234567890123456.789%s' AS decimal(20, 4))".formatted(seed),
                "DATE '%s'".formatted(LocalDate.ofEpochDay(19_000 + seed)),
                "TIME '%02d:02:03.456'".formatted(seed),
                "TIME '%02d:02:03.456789'".formatted(seed),
                "TIMESTAMP '%s.123 UTC'".formatted(timestamp),
                "TIMESTAMP '%s.123456 UTC'".formatted(timestamp),
                "TIMESTAMP '%s.123'".formatted(timestamp),
                "TIMESTAMP '%s.123456'".formatted(timestamp),
                "ARRAY[BIGINT '%s', BIGINT '%s']".formatted(seed, seed + 1),
                "MAP(ARRAY[VARCHAR 'a', VARCHAR 'b'], ARRAY[BIGINT '%s', BIGINT '%s'])".formatted(seed, 10 * seed),
                "ARRAY[UUID '%s', UUID '%s']".formatted(uuid(seed, 2), uuid(seed, 3)),
                "MAP(ARRAY[VARCHAR 'a'], ARRAY[UUID '%s'])".formatted(uuid(seed, 4)),
                "CAST(ROW(VARCHAR 'record-%s', UUID '%s') AS ROW(\"name\" VARCHAR, \"id\" UUID))".formatted(seed, uuid(seed, 1)),
                "ARRAY[REAL '%s', REAL '%s', REAL '%s']".formatted((float) seed, seed + 0.5f, (float) -seed),
                "ARRAY[DOUBLE '%s', DOUBLE '%s']".formatted(seed + 0.25, -(seed + 0.25)),
                "ARRAY[TINYINT '%s', TINYINT '%s', TINYINT '127', TINYINT '-128']".formatted(seed, -seed),
                ("CAST(%s AS ROW(\"type\" VARCHAR, \"data\" VARBINARY,"
                        + " \"reference\" ROW(\"external_path\" VARCHAR, \"offset\" BIGINT, \"length\" BIGINT, \"managed\" BOOLEAN)))").formatted(blob),
                "CAST(ROW(X'010000', X'0C%02X') AS ROW(\"metadata\" VARBINARY, \"value\" VARBINARY))".formatted(seed)) + ")";
    }

    private static String nullRow(String key, long ts)
    {
        // Every column but the record key and the ordering field
        int typedColumns = TABLE_SCHEMA.getFields().size() - 2;
        return "(VARCHAR '%s', BIGINT '%s', %s)".formatted(key, ts, join(", ", Collections.nCopies(typedColumns, "NULL")));
    }

    /**
     * Seed 0 is 2023-11-14 22:13:20 UTC, epoch second 1_700_000_000; each seed adds a day.
     */
    private static LocalDateTime timestampOf(int seed)
    {
        return LocalDateTime.of(2023, 11, 14, 22, 13, 20).plusDays(seed);
    }

    private static String timestampText(int seed)
    {
        return timestampOf(seed).format(ofPattern("yyyy-MM-dd HH:mm:ss"));
    }
}
