/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.integ2.testcontainers.trino;

import org.apache.hudi.integ2.testcontainers.ITTestBaseTestcontainers;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import static org.apache.hudi.integ2.testcontainers.TestcontainersConfig.Paths;

/**
 * Trino read coverage for a schema-on-write type evolution produced by a real
 * Spark write. {@code sparksql-schema-evolution-trino.commands} writes
 * {@code metric FLOAT} into {@code dt='2024-01-01'}, then appends
 * {@code metric DOUBLE} into {@code dt='2024-01-02'}. The first partition's base
 * file keeps its FLOAT physical type while hive sync reports DOUBLE for the
 * whole table, so a predicate on {@code metric} has to be evaluated against
 * statistics of a narrower physical type than the column's declared one.
 *
 * <p>Complements the connector-side unit tests of that fix, which build the
 * post-evolution state by hand: here both write-side preconditions (the earlier
 * base file is not rewritten, hive sync widens the column) are produced by the
 * write path and asserted before the Trino reads.
 *
 * <p>The schema-on-read route ({@code ALTER TABLE ... ALTER COLUMN ... TYPE})
 * is out of scope: the connector does not read {@code InternalSchema}.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class ITTestTrinoSchemaEvolution extends ITTestBaseTestcontainers {

  private static final String TABLE_PATH = "/user/hive/warehouse/schema_evolution_trino";
  private static final String SPARKSQL_SCHEMA_EVOLUTION_COMMANDS =
      Paths.DEMO_DIR + "/sparksql-schema-evolution-trino.commands";

  @BeforeAll
  public void setupOnce() throws Exception {
    assumeTrinoProfile();
    initializeServices();
    waitForHdfs();
    sparkAdhoc1.executeShellCommand("/bin/bash " + Paths.DEMO_SETUP).expectToSucceed();
    sparkAdhoc1.executeSQLFile(SPARKSQL_SCHEMA_EVOLUTION_COMMANDS)
        .expectToSucceed()
        // The append must not rewrite the v1 base file, and hive sync must
        // widen the table column; without both, the reads below would not
        // exercise an evolved column at all.
        .assertStdOutContainsLine("V1_BASE_FILE_METRIC_TYPE=FloatType")
        .assertStdOutContainsLine("TABLE_METRIC_TYPE=DoubleType")
        .assertStdOutContainsLine("SCHEMA_EVOLUTION_TEST_SUCCESS");
    trino.waitUntilReady();
  }

  @AfterAll
  public void clean() throws Exception {
    // JUnit runs @AfterAll even when the @BeforeAll assumption aborted setupOnce()
    // before initializeServices(); nothing was seeded then, so nothing to clean.
    if (sparkAdhoc1 == null) {
      return;
    }
    sparkAdhoc1.executeShellCommand("hdfs dfs -rm -R -f " + TABLE_PATH).expectToSucceed();
  }

  @Test
  public void testTrinoSeesWidenedColumnType() throws Exception {
    // The v2 append commits the widened type to the table's Hudi schema, which
    // Trino types the column from, and hive sync writes it to the metastore
    // too, so Trino must see it.
    trino.execute("DESCRIBE schema_evolution_trino")
        .expectToSucceed()
        .assertStdOutContains("metric,double");
  }

  @Test
  public void testTrinoCountAcrossEvolution() throws Exception {
    // Anchor: no predicate on the evolved column, both partitions fully visible.
    trino.execute("SELECT count(*) FROM schema_evolution_trino")
        .expectToSucceed()
        .assertStdOutContainsLine("6");
  }

  @Test
  public void testTrinoPredicateOnEvolvedColumn() throws Exception {
    // Regression assertion: the dt='2024-01-01' base file still stores metric
    // as FLOAT, so its statistics cannot be used for the DOUBLE predicate and
    // the file must be read unpruned. It must still return its matching row:
    // id=2 (2.5f) comes from that unrewritten v1 file.
    trino.execute("SELECT id FROM schema_evolution_trino WHERE metric > 1.5 ORDER BY id")
        .expectToSucceed()
        .assertStdOutContainsLine("2")
        .assertStdOutContainsLine("4")
        .assertStdOutContainsLine("6")
        .assertStdOutContainsLine("1", 0)
        .assertStdOutContainsLine("3", 0)
        .assertStdOutContainsLine("5", 0);
  }

  @Test
  public void testTrinoPredicateOnUnevolvedColumn() throws Exception {
    // Positive control: a predicate on a column whose type never changed still
    // filters correctly across both base files.
    trino.execute("SELECT id FROM schema_evolution_trino WHERE id > 4 ORDER BY id")
        .expectToSucceed()
        .assertStdOutContainsLine("5")
        .assertStdOutContainsLine("6")
        .assertStdOutContainsLine("1", 0)
        .assertStdOutContainsLine("2", 0)
        .assertStdOutContainsLine("3", 0)
        .assertStdOutContainsLine("4", 0);
  }
}
