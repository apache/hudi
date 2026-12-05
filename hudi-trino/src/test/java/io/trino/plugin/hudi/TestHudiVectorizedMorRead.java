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

import io.trino.Session;
import io.trino.execution.QueryStats;
import io.trino.plugin.hudi.reader.HudiVectorizedMorPageSource;
import io.trino.plugin.hudi.testing.CommitTimeOrderingHudiTablesInitializer;
import io.trino.plugin.hudi.testing.CompositeHudiTablesInitializer;
import io.trino.plugin.hudi.testing.OrderingTypeHudiTablesInitializer;
import io.trino.plugin.hudi.testing.PositionalMergeHudiTablesInitializer;
import io.trino.spi.QueryId;
import io.trino.spi.metrics.Count;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.apache.hudi.common.config.RecordMergeMode;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

import static io.trino.plugin.hudi.testing.PositionalMergeHudiTablesInitializer.COMMIT_TIME_TABLE_NAME;
import static io.trino.plugin.hudi.testing.PositionalMergeHudiTablesInitializer.EVENT_TIME_TABLE_NAME;
import static io.trino.plugin.hudi.testing.PositionalMergeHudiTablesInitializer.PAGED_COMMIT_TIME_TABLE_NAME;
import static io.trino.plugin.hudi.testing.PositionalMergeHudiTablesInitializer.ROWS;
import static io.trino.plugin.hudi.testing.PositionalMergeHudiTablesInitializer.expectedValues;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The vectorized MOR read on tables whose log blocks carry record positions
 * ({@link PositionalMergeHudiTablesInitializer}), on a table whose log blocks do not
 * ({@link CommitTimeOrderingHudiTablesInitializer}, keyed by record key), and on an event time table ordered by a
 * string ({@link OrderingTypeHudiTablesInitializer}). Results are checked against the snapshot the fixture computes
 * from its own commits, and the split's path against the connector metrics.
 */
public class TestHudiVectorizedMorRead
        extends AbstractTestQueryFramework
{
    private static final String COMMIT_TIME_RT = COMMIT_TIME_TABLE_NAME + "_rt";
    private static final String EVENT_TIME_RT = EVENT_TIME_TABLE_NAME + "_rt";
    private static final String STRING_ORDERING_TABLE_NAME = "string_ordering_mor";

    enum Mode
    {
        MERGE_READ,
        VECTORIZED,
        VECTORIZED_NO_PUSHDOWN,
        VECTORIZED_NO_PREFETCH,
        VECTORIZED_NO_EARLY_BASE_OPEN,
        VECTORIZED_SYNCHRONOUS_LOAD,
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HudiQueryRunner.builder()
                .setDataLoader(new CompositeHudiTablesInitializer(
                        PositionalMergeHudiTablesInitializer.commitTimeOrdering(),
                        PositionalMergeHudiTablesInitializer.eventTimeOrdering(),
                        PositionalMergeHudiTablesInitializer.pagedCommitTimeOrdering(),
                        new CommitTimeOrderingHudiTablesInitializer(),
                        new OrderingTypeHudiTablesInitializer(STRING_ORDERING_TABLE_NAME)))
                .build();
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void testSnapshotMatchesTheCommits(Mode mode)
    {
        for (RecordMergeMode mergeMode : new RecordMergeMode[] {RecordMergeMode.COMMIT_TIME_ORDERING, RecordMergeMode.EVENT_TIME_ORDERING}) {
            String table = rtTable(mergeMode);
            Map<String, Long> expected = expectedValues(mergeMode);
            assertQuery(session(mode), "SELECT key, value FROM " + table, values(expected, _ -> true));
            assertQuery(session(mode), "SELECT count(*) FROM " + table, "VALUES " + expected.size());
            // The other columns of a merged row come from its log record
            assertQuery(session(mode), "SELECT name FROM " + table + " WHERE key IN ('k0010', 'k0505')",
                    "VALUES 'name_k0010_5000', 'name_k0505_10505'");
        }
    }

    @Test
    void testSplitsTakeThePositionalMerge()
    {
        for (String table : new String[] {COMMIT_TIME_RT, EVENT_TIME_RT}) {
            assertThat(metric(session(Mode.VECTORIZED), "SELECT key, value FROM " + table, HudiVectorizedMorPageSource.POSITION_MERGE_SPLITS))
                    .as(table).isPositive();
            assertThat(metric(session(Mode.MERGE_READ), "SELECT key, value FROM " + table, HudiVectorizedMorPageSource.VECTORIZED_MOR_SPLITS))
                    .as(table).isZero();
        }
        // Log blocks without positions are matched by record key
        String keyed = CommitTimeOrderingHudiTablesInitializer.RT_TABLE_NAME;
        assertThat(metric(session(Mode.VECTORIZED), "SELECT key, value FROM " + keyed, HudiVectorizedMorPageSource.VECTORIZED_MOR_SPLITS)).isPositive();
        assertThat(metric(session(Mode.VECTORIZED), "SELECT key, value FROM " + keyed, HudiVectorizedMorPageSource.POSITION_MERGE_SPLITS)).isZero();
        assertQuery(session(Mode.VECTORIZED), "SELECT key, name, value FROM " + keyed,
                "VALUES ('k1', 'k1_updated', CAST(11 AS BIGINT)), ('k3', 'k3_base', 30)");
    }

    @Test
    void testEarlyBaseOpenIsReadOnlyWhenLogRecordsMatchByPosition()
    {
        String query = "SELECT key, value FROM ";
        // Commit time ordering with positions: the base file opened while the log records loaded is read
        assertThat(metric(session(Mode.VECTORIZED), query + COMMIT_TIME_RT, HudiVectorizedMorPageSource.EARLY_BASE_OPEN_SPLITS)).isPositive();
        assertThat(metric(session(Mode.VECTORIZED), query + COMMIT_TIME_RT, HudiVectorizedMorPageSource.EARLY_BASE_DISCARDED_SPLITS)).isZero();
        assertThat(metric(session(Mode.VECTORIZED_NO_EARLY_BASE_OPEN), query + COMMIT_TIME_RT, HudiVectorizedMorPageSource.EARLY_BASE_OPEN_SPLITS)).isZero();
        // Event time ordering reads the ordering fields as well: no early open
        assertThat(metric(session(Mode.VECTORIZED), query + EVENT_TIME_RT, HudiVectorizedMorPageSource.EARLY_BASE_OPEN_SPLITS)).isZero();
        assertThat(metric(session(Mode.VECTORIZED), query + EVENT_TIME_RT, HudiVectorizedMorPageSource.EARLY_BASE_DISCARDED_SPLITS)).isZero();
        // Log blocks without positions match by key: the early open is dropped and the base file opened with the key
        String keyed = CommitTimeOrderingHudiTablesInitializer.RT_TABLE_NAME;
        assertThat(metric(session(Mode.VECTORIZED), query + keyed, HudiVectorizedMorPageSource.EARLY_BASE_DISCARDED_SPLITS)).isPositive();
        assertThat(metric(session(Mode.VECTORIZED), query + keyed, HudiVectorizedMorPageSource.EARLY_BASE_OPEN_SPLITS)).isZero();
        assertQuery(session(Mode.VECTORIZED), "SELECT key, name, value FROM " + keyed,
                "VALUES ('k1', 'k1_updated', CAST(11 AS BIGINT)), ('k3', 'k3_base', 30)");
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void testStringOrderingComparesAsStrings(Mode mode)
    {
        // "10" < "9" as strings: k1's base row (9) beats its update (10) and k2's update (9) beats its base row (10).
        // Comparing the base row's ordering value as a number, or as anything the log record's is not, keeps the other row.
        String table = STRING_ORDERING_TABLE_NAME + "_rt";
        assertQuery(session(mode), "SELECT key, name FROM " + table, "VALUES ('k1', 'k1_base'), ('k2', 'k2_updated'), ('k3', 'k3_base')");
        long vectorizedSplits = metric(session(mode), "SELECT key, name FROM " + table, HudiVectorizedMorPageSource.VECTORIZED_MOR_SPLITS);
        if (mode == Mode.MERGE_READ) {
            assertThat(vectorizedSplits).isZero();
        }
        else {
            assertThat(vectorizedSplits).isPositive();
            assertThat(metric(session(mode), "SELECT key, name FROM " + table, HudiVectorizedMorPageSource.POSITION_MERGE_SPLITS)).isPositive();
        }
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void testPredicateOnAColumnTheLogRecordsChange(Mode mode)
    {
        // k0010 moves from 10 to 5000, out of the range, and k0900 from 900 to 1, into it. With pushdown the base row
        // group holding k0900 is pruned, so its log record comes back as a leftover; the engine filters the output.
        for (RecordMergeMode mergeMode : new RecordMergeMode[] {RecordMergeMode.COMMIT_TIME_ORDERING, RecordMergeMode.EVENT_TIME_ORDERING}) {
            String table = rtTable(mergeMode);
            Map<String, Long> expected = expectedValues(mergeMode);
            assertQuery(session(mode), "SELECT key, value FROM " + table + " WHERE value < 50", values(expected, value -> value < 50));
            assertQuery(session(mode), "SELECT key, value FROM " + table + " WHERE value > 4000", values(expected, value -> value > 4000));
        }
        assertThat(values(expectedValues(RecordMergeMode.COMMIT_TIME_ORDERING), value -> value < 50)).contains("'k0900'").doesNotContain("'k0010'");
    }

    @Test
    void testPushdownPrunesOnlyCommitTimePositionalReads()
    {
        String query = "SELECT key, value FROM %s WHERE value < 50";
        // Row groups of about a hundred rows: the predicate keeps the first one
        assertThat(physicalInputPositions(session(Mode.VECTORIZED), query.formatted(COMMIT_TIME_RT))).isLessThan(ROWS / 2);
        assertThat(physicalInputPositions(session(Mode.VECTORIZED_NO_PUSHDOWN), query.formatted(COMMIT_TIME_RT))).isEqualTo(ROWS);
        // A pruned base row may still beat its log record on event time
        assertThat(physicalInputPositions(session(Mode.VECTORIZED), query.formatted(EVENT_TIME_RT))).isEqualTo(ROWS);
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void testColumnIndexSkipsPagesInTheMiddleOfARowGroup(Mode mode)
    {
        // One row group of five pages of value, of 200 rows each. The predicate keeps the first, middle and last pages
        // and skips the two between them. Updates matched by position sit on both sides of each skipped page (k0010,
        // k0012 and k0020 before the first, the run k0500..k0509 between them, k0900 and k0950 after the second), and
        // the base read returns a page of rows 455..599 and 800..910, so the run and k0900 match by the row numbers
        // of rows after a skipped page. The run's base values are in the predicate, so a base row of the run that its
        // log record does not replace shows up next to it.
        String table = PAGED_COMMIT_TIME_TABLE_NAME + "_rt";
        @Language("SQL") String query = "SELECT key, value FROM " + table + " WHERE value < 50 OR value BETWEEN 450 AND 550 OR value >= 880";
        Predicate<Long> filter = value -> value < 50 || (value >= 450 && value <= 550) || value >= 880;
        Session session = withColumnIndex(session(mode));
        Map<String, Long> expected = expectedValues(RecordMergeMode.COMMIT_TIME_ORDERING);
        assertQuery(session, query, values(expected, filter));
        assertThat(values(expected, filter))
                .contains("'k0900'", "'k0010'", "'k0505'", "'k0499'", "'k0510'")
                .doesNotContain("'k0012'", "'k0020'", "'k0950'", "'k0300'", "'k0700'");
        if (mode == Mode.MERGE_READ) {
            assertThat(metric(session, query, HudiVectorizedMorPageSource.VECTORIZED_MOR_SPLITS)).isZero();
            return;
        }
        assertThat(metric(session, query, HudiVectorizedMorPageSource.POSITION_MERGE_SPLITS)).isPositive();
        if (mode != Mode.VECTORIZED_NO_PUSHDOWN) {
            // The base read skipped two of the five pages of the one row group
            assertThat(physicalInputPositions(session, query)).isEqualTo(ROWS * 3 / 5);
            assertThat(physicalInputPositions(session(mode), query)).isEqualTo(ROWS);
        }
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void testDynamicFilterOnAColumnTheLogRecordsChange(Mode mode)
    {
        // The build side is the base value of k0001, 1, which k0900 now holds too after its update
        @Language("SQL") String query = "SELECT r.key FROM " + COMMIT_TIME_RT + " r JOIN " + COMMIT_TIME_TABLE_NAME + " o"
                + " ON r.value = o.value WHERE o.key = 'k0001'";
        Session session = Session.builder(session(mode))
                .setSystemProperty("join_distribution_type", "BROADCAST")
                .build();
        assertQuery(session, query, "VALUES 'k0001', 'k0900'");
        if (mode == Mode.VECTORIZED) {
            // Both scans read one row group each: the probe side's dynamic filter pruned the rest
            assertThat(physicalInputPositions(session, query)).isLessThan(ROWS);
        }
    }

    /**
     * The total of connector metric {@code name} over the operators of the query {@code sql} runs.
     */
    static long connectorMetric(QueryRunner queryRunner, Session session, @Language("SQL") String sql, String name)
    {
        QueryId queryId = queryRunner.executeWithPlan(session, sql).queryId();
        return queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(queryId).getQueryStats().getOperatorSummaries().stream()
                .map(operator -> operator.getConnectorMetrics().getMetrics().get(name))
                .filter(Objects::nonNull)
                .mapToLong(metric -> ((Count<?>) metric).getTotal())
                .sum();
    }

    private static String rtTable(RecordMergeMode mergeMode)
    {
        return mergeMode == RecordMergeMode.COMMIT_TIME_ORDERING ? COMMIT_TIME_RT : EVENT_TIME_RT;
    }

    private static String values(Map<String, Long> expected, Predicate<Long> filter)
    {
        return "VALUES " + expected.entrySet().stream()
                .filter(entry -> filter.test(entry.getValue()))
                .map(entry -> "('%s', CAST(%s AS BIGINT))".formatted(entry.getKey(), entry.getValue()))
                .collect(joining(", "));
    }

    private Session session(Mode mode)
    {
        return SessionBuilder.from(getSession())
                .withMorVectorizedReadEnabled(mode != Mode.MERGE_READ)
                .withMorVectorizedReadPredicatePushdownEnabled(mode != Mode.VECTORIZED_NO_PUSHDOWN)
                .withMorVectorizedReadLogPrefetchEnabled(mode != Mode.VECTORIZED_NO_PREFETCH)
                .withMorVectorizedReadEarlyBaseOpenEnabled(mode != Mode.VECTORIZED_NO_EARLY_BASE_OPEN)
                .withMorVectorizedReadAsyncLoadEnabled(mode != Mode.VECTORIZED_SYNCHRONOUS_LOAD)
                .build();
    }

    private static Session withColumnIndex(Session session)
    {
        return Session.builder(session)
                .setCatalogSessionProperty(session.getCatalog().orElseThrow(), "parquet_use_column_index", "true")
                .build();
    }

    private long metric(Session session, @Language("SQL") String sql, String name)
    {
        return connectorMetric(getQueryRunner(), session, sql, name);
    }

    private long physicalInputPositions(Session session, @Language("SQL") String sql)
    {
        QueryId queryId = getQueryRunner().executeWithPlan(session, sql).queryId();
        QueryStats stats = getQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(queryId).getQueryStats();
        return stats.getPhysicalInputPositions();
    }
}
