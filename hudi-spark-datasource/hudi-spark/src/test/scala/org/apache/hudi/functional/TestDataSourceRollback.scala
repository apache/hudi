/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.functional

import org.apache.hudi.DataSourceWriteOptions.{INSERT_OPERATION_OPT_VAL, UPSERT_OPERATION_OPT_VAL}
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig}
import org.apache.hudi.functional.WriteScenarioTestUtils.{completedActions, latestFileSlices, rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords}

import org.apache.spark.sql.Row
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

/**
 * Rollback of completed and failed writes of the datasource, driven by the `rollback_to_instant` procedure and by the
 * failed-writes clean policy of the next writer: the rows read back, the instants on the timeline and the data files
 * on storage that the rollback removes or keeps.
 */
class TestDataSourceRollback extends DataSourceRollbackRestoreTestBase {

  /**
   * `rollback_to_instant` rolls back the latest completed commit and removes exactly the data files it wrote, a
   * commit that a later commit follows or that a savepoint holds is refused, and once the later commit is rolled back
   * and the savepoint deleted the commit before it rolls back too.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testRollbackOfCompletedCommits(tableType: String): Unit = {
    val opts = scenarioOpts(tableType) + (HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p1", "a2"), rec("3", 1, "p2", "a3")),
      INSERT_OPERATION_OPT_VAL, opts)
    val filesAfterFirst = dataFiles()
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1"), rec("4", 2, "p2", "b4")), UPSERT_OPERATION_OPT_VAL, opts)
    val filesAfterSecond = dataFiles()
    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "c2"), rec("3", 3, "p2", "c3"), rec("5", 3, "p3", "c5")),
      UPSERT_OPERATION_OPT_VAL, opts)
    val Seq(first, second, third) = completedCommitTimes()
    assertEquals(Set("p1", "p2", "p3"), filesWrittenBy(third).map(_._1).toSet)
    val rowsAfterSecond = Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 1, "a2"), tableRow("3", "p2", 1, "a3"),
      tableRow("4", "p2", 2, "b4"))

    withCatalogTable { table =>
      assertTrue(callFailureMessages(s"call rollback_to_instant(table => '$table', instant_time => '$second')")
        .contains(s"Found commits after time :$second, please rollback greater commits first"))
      assertEquals(Seq(first, second, third), completedCommitTimes())

      assertEquals(Seq(Row(true)), rollbackToInstant(table, third))
      assertEquals(rowsAfterSecond, snapshotRows(spark, basePath))
      if (tableType == "MERGE_ON_READ") {
        assertEquals(Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 1, "a2"), tableRow("3", "p2", 1, "a3"),
          tableRow("4", "p2", 2, "b4")), readOptimizedRows())
      }
      assertEquals(filesAfterSecond, dataFiles())
      assertEquals(Seq(first, second), completedCommitTimes())
      assertFalse(tableMetaClient(basePath).getActiveTimeline.containsInstant(third))
      assertEquals(Seq(third), rolledBackInstants())

      savepoint(second)
      assertTrue(callFailureMessages(s"call rollback_to_instant(table => '$table', instant_time => '$second')")
        .contains("Could not rollback a savepointed commit"))
      assertEquals(rowsAfterSecond, snapshotRows(spark, basePath))
      assertEquals(filesAfterSecond, dataFiles())

      spark.sql(s"call delete_savepoint(path => '$basePath', instant_time => '$second')")
      assertEquals(Seq(Row(true)), rollbackToInstant(table, second))
      assertEquals(Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 1, "a2"), tableRow("3", "p2", 1, "a3")),
        snapshotRows(spark, basePath))
      assertEquals(filesAfterFirst, dataFiles())
      assertEquals(Seq(first), completedCommitTimes())
      // the rollback of the second commit runs the pending plan its first, refused rollback left, so it is the older one
      assertEquals(Seq(second, third), rolledBackInstants().sorted)
    }
  }

  /**
   * A refused `rollback_to_instant`, of a commit that a later commit follows or that a savepoint holds, leaves the
   * table as it was: the next write commits and the commit stays.
   */
  @Disabled("A refused rollback_to_instant leaves its rollback pending and the next eager write runs it, failing while "
    + "the later commit is there and rolling the commit back once its savepoint is deleted, instead of keeping it")
  @ParameterizedTest
  @ValueSource(strings = Array("later_commit", "savepoint"))
  def testWriteAfterRefusedRollback(refusal: String): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("2", 2, "p1", "b2")), UPSERT_OPERATION_OPT_VAL, opts)
    val second = completedCommitTimes().last
    if (refusal == "later_commit") {
      writeRecords(spark, basePath, Seq(rec("3", 3, "p1", "c3")), UPSERT_OPERATION_OPT_VAL, opts)
    } else {
      savepoint(second)
    }
    withCatalogTable { table =>
      callFailureMessages(s"call rollback_to_instant(table => '$table', instant_time => '$second')")
    }
    if (refusal == "savepoint") {
      spark.sql(s"call delete_savepoint(path => '$basePath', instant_time => '$second')")
    }

    writeRecords(spark, basePath, Seq(rec("4", 4, "p1", "d4")), UPSERT_OPERATION_OPT_VAL, opts)
    val expected = Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 2, "b2")) ++
      (if (refusal == "later_commit") Seq(tableRow("3", "p1", 3, "c3")) else Seq.empty) :+ tableRow("4", "p1", 4, "d4")
    assertEquals(expected, snapshotRows(spark, basePath))
    assertTrue(completedCommitTimes().contains(second))
    assertEquals(Seq.empty, rolledBackInstants())
    assertEquals(0, tableMetaClient(basePath).getActiveTimeline.getRollbackTimeline.filterInflightsAndRequested.countInstants)
  }

  /**
   * A write that a pre-commit validator rejects leaves its instant inflight with the data files it wrote. Under the
   * eager failed-writes clean policy the next write rolls it back first; under the lazy policy the next write leaves
   * it in place, a merge-on-read compaction after it compacts only the completed writes, and `rollback_to_instant`
   * then removes its files without touching the latest file slices.
   */
  @ParameterizedTest
  @CsvSource(value = Array("COPY_ON_WRITE,EAGER", "MERGE_ON_READ,EAGER", "COPY_ON_WRITE,LAZY", "MERGE_ON_READ,LAZY"))
  def testRollbackOfFailedWrite(tableType: String, policy: String): Unit = {
    val opts = scenarioOpts(tableType) ++ Map(
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0",
      HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> policy)
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p1", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    val filesAfterFirst = dataFiles()

    val failedWrite = writeRejectedByValidator(Seq(rec("1", 2, "p1", "f1"), rec("3", 2, "p2", "f3")), opts)
    val failedFiles = filesWrittenBy(failedWrite)
    assertEquals(Set("p1", "p2"), failedFiles.map(_._1).toSet)
    assertEquals(Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 1, "a2")), snapshotRows(spark, basePath))

    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "b2")), UPSERT_OPERATION_OPT_VAL, opts)
    val expectedRows = Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 3, "b2"))
    assertEquals(expectedRows, snapshotRows(spark, basePath))
    val Seq(_, latestWrite) = completedCommitTimes()
    val latestWriteFiles = filesWrittenBy(latestWrite)

    if (policy == "EAGER") {
      assertEquals(Seq(failedWrite), rolledBackInstants())
      assertFalse(tableMetaClient(basePath).getActiveTimeline.containsInstant(failedWrite))
      assertEquals((filesAfterFirst ++ latestWriteFiles).sorted, dataFiles())
    } else {
      assertEquals(Seq(failedWrite), pendingWriteInstants())
      assertEquals(Seq.empty, rolledBackInstants())
      assertEquals((filesAfterFirst ++ failedFiles ++ latestWriteFiles).sorted, dataFiles())
      if (tableType == "MERGE_ON_READ") {
        spark.sql(s"call run_compaction(op => 'run', path => '$basePath', " +
          s"options => '${HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key}=1')")
        assertEquals(Seq("deltacommit", "deltacommit", "commit"), completedActions(basePath))
      }
      val slicesBeforeRollback = latestSliceLayout("p1")
      val filesBeforeRollback = dataFiles()

      withCatalogTable { table =>
        assertEquals(Seq(Row(true)), rollbackToInstant(table, failedWrite))
      }
      assertEquals(Seq(failedWrite), rolledBackInstants())
      assertEquals(Seq.empty, pendingWriteInstants())
      assertEquals(filesBeforeRollback.filterNot(failedFiles.contains), dataFiles())
      assertEquals(slicesBeforeRollback, latestSliceLayout("p1"))
      if (tableType == "MERGE_ON_READ") {
        val compaction = completedCommitTimes().last
        assertEquals(Seq((compaction, true, 0L)),
          slicesBeforeRollback.map { case (_, base, hasBase, logs) => (base, hasBase, logs) }.distinct)
      }
    }
    assertTrue(filesWrittenBy(failedWrite).isEmpty)
    assertEquals(expectedRows, snapshotRows(spark, basePath))
  }

  private def rollbackToInstant(table: String, instant: String): Seq[Row] =
    spark.sql(s"call rollback_to_instant(table => '$table', instant_time => '$instant')").collect().toSeq

  /** Latest file slices of a partition as (file id, base instant, has base file, number of log files), sorted. */
  private def latestSliceLayout(partition: String): Seq[(String, String, Boolean, Long)] =
    latestFileSlices(basePath, partition)
      .map(s => (s.getFileId, s.getBaseInstantTime, s.getBaseFile.isPresent, s.getLogFiles.count())).sorted
}
