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
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig}
import org.apache.hudi.functional.WriteScenarioTestUtils.{rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords, TableRow}
import org.apache.hudi.metadata.HoodieTableMetadata

import org.apache.spark.sql.Row
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

import scala.collection.JavaConverters._

/**
 * Savepoint and restore of copy-on-write tables written through the datasource, driven by the `create_savepoint`,
 * `show_savepoints`, `rollback_to_savepoint` and `delete_savepoint` procedures: the rows read back after the restore,
 * the instants it removes from the timeline and the data files it removes or keeps.
 */
class TestDataSourceSavepointRestoreCopyOnWrite extends DataSourceRollbackRestoreTestBase {

  private val opts = scenarioOpts("COPY_ON_WRITE") + (HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")

  /**
   * Restoring to a savepoint removes the completed commit after it and the last write, completed or failed and left
   * inflight, together with their data files, keeps the savepoint, and the metadata table lists the same files as
   * storage.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("completed", "failed"))
  def testRestoreToSavepoint(lastWrite: String): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p1", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1"), rec("3", 2, "p2", "b3")), UPSERT_OPERATION_OPT_VAL, opts)
    val Seq(first, second) = completedCommitTimes()
    savepoint(second)
    assertEquals(Seq(Row(second)), spark.sql(s"call show_savepoints(path => '$basePath')").collect().toSeq)
    val rowsAtSavepoint = Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 1, "a2"), tableRow("3", "p2", 2, "b3"))
    val filesAtSavepoint = dataFiles()

    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "c2"), rec("4", 3, "p3", "c4")), UPSERT_OPERATION_OPT_VAL, opts)
    val third = completedCommitTimes().last
    val lastRecords = Seq(rec("3", 4, "p2", "d3"), rec("5", 4, "p3", "d5"))
    val last = if (lastWrite == "completed") {
      writeRecords(spark, basePath, lastRecords, UPSERT_OPERATION_OPT_VAL, opts)
      completedCommitTimes().last
    } else {
      writeRejectedByValidator(lastRecords, opts)
    }
    assertTrue(filesWrittenBy(third).nonEmpty)
    assertTrue(filesWrittenBy(last).nonEmpty)

    restoreToSavepoint(second)
    assertEquals(rowsAtSavepoint, snapshotRows(spark, basePath))
    assertEquals(rowsAtSavepoint, rowsListedWithoutMetadataTable())
    assertEquals(filesAtSavepoint, dataFiles())
    assertEquals(Seq(first, second), completedCommitTimes())
    assertEquals(Seq.empty, pendingWriteInstants())
    assertEquals(Seq(Seq(third, last)), restoredInstants())
    assertEquals(Seq(Row(second)), spark.sql(s"call show_savepoints(path => '$basePath')").collect().toSeq)
    assertMetadataTableListsStorageFiles()
  }

  /**
   * Inline clean with one retained commit or one retained file version removes the file versions before the
   * savepoint but keeps the savepointed one, so restoring to the savepoint brings its row back. Restoring to a
   * commit without a savepoint is refused, and the table takes writes after the restore.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("KEEP_LATEST_COMMITS", "KEEP_LATEST_FILE_VERSIONS"))
  def testSavepointKeepsFilesThroughClean(policy: String): Unit = {
    val cleanOpts = opts ++ Map(
      HoodieCleanConfig.CLEANER_POLICY.key -> policy,
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "1",
      HoodieCleanConfig.CLEANER_FILE_VERSIONS_RETAINED.key -> "1")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), INSERT_OPERATION_OPT_VAL, cleanOpts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1")), UPSERT_OPERATION_OPT_VAL, cleanOpts)
    val Seq(first, second) = completedCommitTimes()
    savepoint(second)
    writeRecords(spark, basePath, Seq(rec("1", 3, "p1", "c1")), UPSERT_OPERATION_OPT_VAL, cleanOpts)
    writeRecords(spark, basePath, Seq(rec("1", 4, "p1", "d1")), UPSERT_OPERATION_OPT_VAL, cleanOpts)
    val Seq(_, _, third, fourth) = completedCommitTimes()

    assertTrue(tableMetaClient(basePath).getActiveTimeline.getCleanerTimeline.filterCompletedInstants.countInstants > 0)
    val expectedVersions = if (policy == "KEEP_LATEST_COMMITS") Seq(second, third, fourth) else Seq(second, fourth)
    assertEquals(expectedVersions, dataFiles().map(_._3).sorted)

    assertTrue(callFailureMessages(s"call rollback_to_savepoint(path => '$basePath', instant_time => '$first')")
      .contains(s"Commit $first not found"))
    assertEquals(Seq(first, second, third, fourth), completedCommitTimes())

    restoreToSavepoint(second)
    assertEquals(Seq(tableRow("1", "p1", 2, "b1")), snapshotRows(spark, basePath))
    assertEquals(Seq(second), dataFiles().map(_._3))
    assertEquals(Seq(first, second), completedCommitTimes())

    writeRecords(spark, basePath, Seq(rec("2", 5, "p1", "e2")), UPSERT_OPERATION_OPT_VAL, cleanOpts)
    assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 5, "e2")), snapshotRows(spark, basePath))
    spark.sql(s"call delete_savepoint(path => '$basePath', instant_time => '$second')")
    assertEquals(Seq.empty, spark.sql(s"call show_savepoints(path => '$basePath')").collect().toSeq)
  }

  /**
   * A failed write after the savepoint that the next write rolls back under the eager failed-writes clean policy
   * leaves a completed rollback; restoring to the savepoint removes it with the commit after it.
   */
  @Test
  def testRestoreRemovesRollbacksAfterSavepoint(): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("2", 2, "p2", "b2")), UPSERT_OPERATION_OPT_VAL, opts)
    val Seq(first, second) = completedCommitTimes()
    savepoint(second)
    val filesAtSavepoint = dataFiles()

    val failed = writeRejectedByValidator(Seq(rec("1", 3, "p1", "f1")), opts)
    writeRecords(spark, basePath, Seq(rec("3", 4, "p3", "c3")), UPSERT_OPERATION_OPT_VAL, opts)
    val third = completedCommitTimes().last
    assertEquals(Seq(failed), rolledBackInstants())

    restoreToSavepoint(second)
    assertEquals(Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p2", 2, "b2")), snapshotRows(spark, basePath))
    assertEquals(filesAtSavepoint, dataFiles())
    assertEquals(Seq(first, second), completedCommitTimes())
    assertEquals(0, tableMetaClient(basePath).getActiveTimeline.getRollbackTimeline.countInstants)
    assertEquals(Seq(Seq(third)), restoredInstants())
  }

  /**
   * Restoring to a savepoint at or before the oldest compaction of the metadata table rebuilds the metadata table,
   * which then lists the files of the restored table, and reads through it and through storage listing return the
   * rows of the savepoint.
   */
  @Test
  def testRestoreBeyondLastMetadataTableCompaction(): Unit = {
    val mdtOpts = opts + (HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key -> "4")
    (1 to 5).foreach(i => writeRecords(spark, basePath, Seq(rec(s"$i", i, "p1", s"a$i")), INSERT_OPERATION_OPT_VAL, mdtOpts))
    val commits = completedCommitTimes()
    assertEquals(5, commits.size)
    val oldestMetadataCompaction = metadataCompactions().head
    assertTrue(oldestMetadataCompaction > commits(1), s"$oldestMetadataCompaction is not after ${commits(1)}")

    savepoint(commits(1))
    restoreToSavepoint(commits(1))
    assertFalse(metadataCompactions().contains(oldestMetadataCompaction))
    assertEquals(1, metadataMetaClient().getCommitsTimeline.filterCompletedInstants.getInstants.asScala
      .count(!_.requestedTime.startsWith(HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP)))
    val expected = Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 2, "a2"))
    assertEquals(expected, snapshotRows(spark, basePath))
    assertEquals(expected, rowsListedWithoutMetadataTable())
    assertEquals(commits.take(2), completedCommitTimes())
    assertMetadataTableListsStorageFiles()
  }

  private def metadataMetaClient(): HoodieTableMetaClient =
    HoodieTableMetaClient.builder().setBasePath(HoodieTableMetadata.getMetadataTableBasePath(basePath))
      .setConf(storage.getConf.newInstance()).build()

  /** Completed compactions of the metadata table, oldest first. */
  private def metadataCompactions(): Seq[String] =
    metadataMetaClient().getActiveTimeline.getCommitTimeline.filterCompletedInstants.getInstants.asScala.map(_.requestedTime).toSeq

  /** The metadata table lists exactly the files storage holds in every partition. */
  private def assertMetadataTableListsStorageFiles(): Unit =
    withCatalogTable { table =>
      assertEquals(Seq.empty, spark.sql(s"call validate_metadata_table_files(table => '$table')").collect().toSeq)
    }

  /** Rows of a snapshot read that lists the files from storage instead of the metadata table, sorted. */
  private def rowsListedWithoutMetadataTable(): Seq[TableRow] =
    spark.read.format("hudi").option(HoodieMetadataConfig.ENABLE.key, "false").load(basePath)
      .select("id", "_hoodie_partition_path", "ts", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted
}
