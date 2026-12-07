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
import io.trino.plugin.hudi.reader.HudiVectorizedMorPageSource;
import io.trino.plugin.hudi.testing.CommitTimeOrderingHudiTablesInitializer;
import io.trino.plugin.hudi.testing.EventTimeDeletesHudiTablesInitializer;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.trino.plugin.hudi.TestHudiVectorizedMorRead.connectorMetric;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link TestHudiMorMergeModeSemantics} with {@code hudi.mor-vectorized-read.enabled} on: every snapshot read takes the
 * vectorized MOR read, matching log records by record key (the fixtures' log blocks carry no positions).
 */
public class TestHudiMorMergeModeSemanticsVectorizedRead
        extends TestHudiMorMergeModeSemantics
{
    private static final List<String> QUERIES = List.of(
            "SELECT key, name, value FROM " + EventTimeDeletesHudiTablesInitializer.RT_TABLE_NAME,
            "SELECT key, value FROM " + EventTimeDeletesHudiTablesInitializer.RT_TABLE_NAME,
            "SELECT key, value FROM " + EventTimeDeletesHudiTablesInitializer.RT_TABLE_NAME + " WHERE value > 45",
            "SELECT count(*) FROM " + EventTimeDeletesHudiTablesInitializer.RT_TABLE_NAME,
            "SELECT key, name, value, code FROM " + CommitTimeOrderingHudiTablesInitializer.RT_TABLE_NAME,
            "SELECT count(*) FROM " + CommitTimeOrderingHudiTablesInitializer.RT_TABLE_NAME);

    @Override
    protected Map<String, String> connectorProperties()
    {
        return Map.of("hudi.mor-vectorized-read.enabled", "true");
    }

    @Test
    public void testVectorizedReadMatchesTheMergeRead()
    {
        Session vectorized = getSession();
        Session mergeRead = SessionBuilder.from(getSession()).withMorVectorizedReadEnabled(false).build();
        for (String sql : QUERIES) {
            // The suite's other tests only mean something if the vectorized read served them
            assertThat(connectorMetric(getQueryRunner(), vectorized, sql, HudiVectorizedMorPageSource.VECTORIZED_MOR_SPLITS)).as(sql).isPositive();
            assertThat(connectorMetric(getQueryRunner(), mergeRead, sql, HudiVectorizedMorPageSource.VECTORIZED_MOR_SPLITS)).as(sql).isZero();
            MaterializedResult expected = computeActual(mergeRead, sql);
            assertThat(computeActual(vectorized, sql).getMaterializedRows())
                    .as(sql)
                    .containsExactlyInAnyOrderElementsOf(expected.getMaterializedRows());
        }
    }

    @Test
    public void testSpilledLogRecordsFallBackToTheMergeRead()
    {
        // The split's log records spill, so the load hands the split to the merge read, which reads them again
        String sql = "SELECT key, name, value FROM " + CommitTimeOrderingHudiTablesInitializer.SPILLING_RT_TABLE_NAME;
        assertThat(connectorMetric(getQueryRunner(), getSession(), sql, HudiVectorizedMorPageSource.VECTORIZED_MOR_SPLITS)).isZero();
        assertQuery(sql, "VALUES ('k1', 'k1_updated', CAST(11 AS BIGINT)), ('k3', 'k3_base', 30)");
    }
}
