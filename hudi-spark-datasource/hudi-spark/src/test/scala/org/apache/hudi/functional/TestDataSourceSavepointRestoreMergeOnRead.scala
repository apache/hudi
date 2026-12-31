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
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.config.HoodieCompactionConfig
import org.apache.hudi.functional.WriteScenarioTestUtils.{completedActions, latestFileIds, rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords}
import org.apache.hudi.storage.StoragePath

import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

/**
 * Savepoint and restore of merge-on-read tables written through the datasource, with compaction, clustering and clean
 * run by SQL procedures between the writes: the rows of snapshot and read-optimized reads after the restore, the
 * instants it removes and the base and log files it removes or keeps.
 */
class TestDataSourceSavepointRestoreMergeOnRead extends DataSourceRollbackRestoreTestBase {

  private val opts = scenarioOpts("MERGE_ON_READ") + (HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")

  /**
   * Restoring to a savepoint of three delta commits removes the delta commits after it and the compaction between
   * them, completed or only scheduled, with all their base and log files; every row comes back with the commit that
   * wrote it.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("completed", "scheduled"))
  def testRestoreToSavepointBeforeCompaction(compaction: String): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("2", 1, "p1", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("3", 1, "p2", "a3")), INSERT_OPERATION_OPT_VAL, opts)
    val deltaCommits = completedCommitTimes()
    savepoint(deltaCommits.last)
    val rowsAtSavepoint = Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 1, "a2"), tableRow("3", "p2", 1, "a3"))
    val filesAtSavepoint = dataFiles()

    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1"), rec("3", 2, "p2", "b3")), UPSERT_OPERATION_OPT_VAL, opts)
    val compactionInstant = compact(if (compaction == "completed") "run" else "schedule")
    assertEquals(1, compactionInstant.size)
    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "c2"), rec("4", 3, "p3", "c4")), UPSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 4, "p1", "d1")), UPSERT_OPERATION_OPT_VAL, opts)
    val laterDeltaCommits = completedCommitTimes().filter(_ > deltaCommits.last).filterNot(compactionInstant.contains)
    assertEquals(3, laterDeltaCommits.size)
    assertEquals(Seq(tableRow("1", "p1", 4, "d1"), tableRow("2", "p1", 3, "c2"), tableRow("3", "p2", 2, "b3"),
      tableRow("4", "p3", 3, "c4")), snapshotRows(spark, basePath))

    restoreToSavepoint(deltaCommits.last)
    assertEquals(rowsAtSavepoint, snapshotRows(spark, basePath))
    assertEquals(rowsAtSavepoint, readOptimizedRows())
    assertEquals(Seq(("1", deltaCommits(0)), ("2", deltaCommits(1)), ("3", deltaCommits(2))), commitTimeOfRows())
    assertEquals(filesAtSavepoint, dataFiles())
    assertEquals(Seq.fill(3)("deltacommit"), completedActions(basePath))
    assertEquals(0, tableMetaClient(basePath).getActiveTimeline.filterPendingCompactionTimeline.countInstants)
    assertEquals(Seq((laterDeltaCommits ++ compactionInstant).sorted), restoredInstants())
  }

  /**
   * Restoring to a savepoint on a compaction commit removes a delta commit on the compacted file slice and a failed
   * delta commit after it, left inflight or rolled back by the next writer, with their log and base files and the
   * rollback, and keeps the compacted base files.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("inflight", "rolled_back"))
  def testRestoreToCompactionSavepointRemovesFailedDeltaCommit(failedWrite: String): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p1", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1")), UPSERT_OPERATION_OPT_VAL, opts)
    compact("run")
    val compactionCommit = completedCommitTimes().last
    assertEquals(Seq("deltacommit", "deltacommit", "commit"), completedActions(basePath))
    savepoint(compactionCommit)
    val rowsAtSavepoint = Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 1, "a2"))
    val filesAtSavepoint = dataFiles()

    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "c2")), UPSERT_OPERATION_OPT_VAL, opts)
    val deltaCommitAfterSavepoint = completedCommitTimes().last
    val failed = writeRejectedByValidator(Seq(rec("1", 4, "p1", "f1"), rec("3", 4, "p2", "f3")), opts)
    assertTrue(filesWrittenBy(failed).nonEmpty)
    val instantsToRestore = if (failedWrite == "rolled_back") {
      writeRecords(spark, basePath, Seq(rec("2", 5, "p1", "e2")), UPSERT_OPERATION_OPT_VAL, opts)
      assertEquals(1, tableMetaClient(basePath).getActiveTimeline.getRollbackTimeline.filterCompletedInstants.countInstants)
      assertTrue(filesWrittenBy(failed).isEmpty)
      assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 5, "e2")), snapshotRows(spark, basePath))
      Seq(deltaCommitAfterSavepoint, completedCommitTimes().last)
    } else {
      Seq(deltaCommitAfterSavepoint, failed)
    }

    restoreToSavepoint(compactionCommit)
    assertEquals(rowsAtSavepoint, snapshotRows(spark, basePath))
    assertEquals(rowsAtSavepoint, readOptimizedRows())
    assertEquals(filesAtSavepoint, dataFiles())
    assertEquals(Seq("deltacommit", "deltacommit", "commit"), completedActions(basePath))
    assertEquals(Seq.empty, pendingWriteInstants())
    assertEquals(0, tableMetaClient(basePath).getActiveTimeline.getRollbackTimeline.countInstants)
    assertEquals(Seq(instantsToRestore), restoredInstants())
  }

  /**
   * Restoring to a savepoint removes the file groups created after it, by inserts into a new partition and a small
   * file limit of zero or by clustering, together with the log files written on top of them, and keeps the file
   * groups of the savepoint.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("insert", "clustering"))
  def testRestoreRemovesFileGroupsCreatedAfterSavepoint(newFileGroups: String): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p1", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    val first = completedCommitTimes().head
    savepoint(first)
    val fileGroupsAtSavepoint = latestFileIds(basePath, "p1")
    val filesAtSavepoint = dataFiles()

    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1"), rec("3", 2, "p1", "b3"), rec("4", 2, "p2", "b4")),
      UPSERT_OPERATION_OPT_VAL, opts)
    if (newFileGroups == "clustering") {
      spark.sql(s"call run_clustering(path => '$basePath', selected_partitions => 'p1')")
      assertEquals(Seq("deltacommit", "deltacommit", "replacecommit"), completedActions(basePath))
      assertTrue(latestFileIds(basePath, "p1").intersect(fileGroupsAtSavepoint).isEmpty)
    } else {
      assertTrue(latestFileIds(basePath, "p1").size > fileGroupsAtSavepoint.size)
    }
    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "c2"), rec("4", 3, "p2", "c4")), UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 3, "c2"), tableRow("3", "p1", 2, "b3"),
      tableRow("4", "p2", 3, "c4")), snapshotRows(spark, basePath))

    restoreToSavepoint(first)
    val rowsAtSavepoint = Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p1", 1, "a2"))
    assertEquals(rowsAtSavepoint, snapshotRows(spark, basePath))
    assertEquals(rowsAtSavepoint, readOptimizedRows())
    assertEquals(filesAtSavepoint, dataFiles())
    assertEquals(fileGroupsAtSavepoint, latestFileIds(basePath, "p1"))
    assertEquals(Set.empty, latestFileIds(basePath, "p2"))
    assertEquals(Seq(first), completedCommitTimes())
  }

  /**
   * A clean that retains one commit after two compactions removes a file slice that no savepoint holds and keeps
   * every file of the savepointed slices, a log file written into one of them after the savepoint included, so
   * restoring to the savepoint brings its rows back; the savepoint is deleted afterwards.
   */
  @Test
  def testRestoreToSavepointThroughClean(): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p2", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1")), UPSERT_OPERATION_OPT_VAL, opts)
    val Seq(first, second) = completedCommitTimes()
    savepoint(second)
    val savepointedFiles = dataFiles()
    assertEquals(Seq(first, second), savepointedFiles.map(_._3).distinct.sorted)

    writeRecords(spark, basePath, Seq(rec("2", 3, "p2", "c2")), UPSERT_OPERATION_OPT_VAL, opts)
    val third = completedCommitTimes().last
    assertEquals(Seq("p2"), filesWrittenBy(third).map(_._1))
    val Seq(firstCompaction) = compact("run")
    assertEquals(Seq("p1", "p2"), filesWrittenBy(firstCompaction).map(_._1))
    writeRecords(spark, basePath, Seq(rec("1", 4, "p1", "d1")), UPSERT_OPERATION_OPT_VAL, opts)
    val fourth = completedCommitTimes().last
    compact("run")
    writeRecords(spark, basePath, Seq(rec("2", 5, "p2", "e2")), UPSERT_OPERATION_OPT_VAL, opts)
    val filesBeforeClean = dataFiles()
    withCatalogTable { table =>
      spark.sql(s"call run_clean(table => '$table', clean_policy => 'KEEP_LATEST_COMMITS', retain_commits => 1)")
    }
    assertEquals(filesBeforeClean.filterNot(f => f._1 == "p1" && Set(firstCompaction, fourth).contains(f._3)), dataFiles())
    assertTrue(savepointedFiles.forall(dataFiles().contains), dataFiles().toString)
    assertEquals(Seq("p2"), filesWrittenBy(third).map(_._1))

    restoreToSavepoint(second)
    assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p2", 1, "a2")), snapshotRows(spark, basePath))
    assertEquals(savepointedFiles, dataFiles())
    assertEquals(Seq(first, second), completedCommitTimes())
    spark.sql(s"call delete_savepoint(path => '$basePath', instant_time => '$second')")
    assertEquals(Seq.empty, spark.sql(s"call show_savepoints(path => '$basePath')").collect().toSeq)
  }

  /** A restore goes through when a base file and a log file written after the savepoint are missing from storage. */
  @Test
  def testRestoreWithMissingFilesOfLaterDeltaCommit(): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p1", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1")), UPSERT_OPERATION_OPT_VAL, opts)
    val second = completedCommitTimes().last
    savepoint(second)
    val filesAtSavepoint = dataFiles()

    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "c2"), rec("3", 3, "p2", "c3")), UPSERT_OPERATION_OPT_VAL, opts)
    val third = completedCommitTimes().last
    val laterFiles = filesWrittenBy(third)
    assertEquals(Seq(("p1", true), ("p2", false)), laterFiles.map(f => (f._1, FSUtils.isLogFile(f._2))))
    laterFiles.foreach(f => assertTrue(storage.deleteFile(new StoragePath(new StoragePath(basePath, f._1), f._2))))

    restoreToSavepoint(second)
    assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 1, "a2")), snapshotRows(spark, basePath))
    assertEquals(filesAtSavepoint, dataFiles())
    assertEquals(Seq(Seq(third)), restoredInstants())
  }

  /** Runs `run_compaction` with the given operation once a delta commit is there, returns the compaction instants. */
  private def compact(op: String): Seq[String] =
    spark.sql(s"call run_compaction(op => '$op', path => '$basePath', " +
      s"options => '${HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key}=1')").collect().map(_.getString(0)).toSeq

  /** Record key and commit time of each row of a snapshot read, sorted. */
  private def commitTimeOfRows(): Seq[(String, String)] =
    spark.read.format("hudi").load(basePath).select("id", "_hoodie_commit_time").collect()
      .map(r => (r.getString(0), r.getString(1))).toSeq.sorted
}
