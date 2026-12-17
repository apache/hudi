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

import org.apache.hudi.{DataSourceWriteOptions, ScalaAssertionSupport}
import org.apache.hudi.DataSourceWriteOptions.{INSERT_OPERATION_OPT_VAL, UPSERT_OPERATION_OPT_VAL}
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.client.validator.SqlQuerySingleResultPreCommitValidator
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig, HoodiePreCommitValidatorConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieValidationException
import org.apache.hudi.functional.TableServiceTestUtils.{withCatalogTable, writeAndServiceActionsOf}
import org.apache.hudi.functional.WriteScenarioTestUtils.{rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords, Rec}
import org.apache.hudi.keygen.NonpartitionedKeyGenerator
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.testutils.HoodieSparkClientTestBase
import org.apache.hudi.util.JFunction

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.hudi.HoodieSparkSessionExtension
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

import java.util.function.Consumer

import scala.collection.JavaConverters._

/**
 * Cleaning of tables written through the datasource and SQL, by inline clean after each write, by the pre-write
 * cleaner policy and by the `run_clean` procedure: the base files each clean deletes and keeps, the clean and rollback
 * instants on the timeline, and the rows read back.
 */
class TestDataSourceCleaning extends HoodieSparkClientTestBase with ScalaAssertionSupport {
  var spark: SparkSession = _

  override def getSparkSessionExtensionsInjector: HOption[Consumer[SparkSessionExtensions]] =
    toJavaOption(Some(JFunction.toJavaConsumer((receiver: SparkSessionExtensions) =>
      new HoodieSparkSessionExtension().apply(receiver))))

  @BeforeEach override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    initHoodieStorage()
  }

  @AfterEach override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
    FileSystem.closeAll()
  }

  /**
   * Inline clean after each write keeps, for every file group, the base files its policy retains: with two retained
   * commits the versions written by the last two commits and the latest version before them, with two retained
   * versions the latest two versions. The first write is an insert or a bulk insert, the later writes upserts, SQL
   * UPDATE or MERGE INTO statements; a file group the later writes leave alone keeps its old version.
   */
  @ParameterizedTest
  @CsvSource(value = Array("insert,upsert,KEEP_LATEST_COMMITS", "bulk_insert,upsert,KEEP_LATEST_FILE_VERSIONS",
    "insert,sql_update,KEEP_LATEST_FILE_VERSIONS", "bulk_insert,sql_merge,KEEP_LATEST_COMMITS"))
  def testInlineCleanKeepsTheRetainedVersionsOfEachFileGroup(firstWrite: String, writer: String, policy: String): Unit = {
    val cleanOpts = Map(
      HoodieCleanConfig.CLEANER_POLICY.key -> policy,
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "2",
      HoodieCleanConfig.CLEANER_FILE_VERSIONS_RETAINED.key -> "2")
    val opts = scenarioOpts("COPY_ON_WRITE") ++ cleanOpts
    val partitions = Map("a" -> "p1", "b" -> "p2", "c" -> "p3")
    writeRecords(spark, basePath, partitions.toSeq.sorted.map { case (id, part) => rec(id, 1, part, "v1") }, firstWrite, opts)
    val fileGroups = keyFileIds()

    // the keys that writes 2 to 5 update, and, after each write, the commits (numbered from 1) whose base files each
    // file group keeps and the base files each clean so far deleted
    val updatedKeys = Seq(Seq("a", "b"), Seq("a"), Seq("a", "c"), Seq("a"))
    val (expectedVersions, expectedCleaned) = if (policy == "KEEP_LATEST_COMMITS") (Seq(
      Map("a" -> Seq(1, 2), "b" -> Seq(1, 2), "c" -> Seq(1)),
      Map("a" -> Seq(1, 2, 3), "b" -> Seq(1, 2), "c" -> Seq(1)),
      Map("a" -> Seq(2, 3, 4), "b" -> Seq(2), "c" -> Seq(1, 4)),
      Map("a" -> Seq(3, 4, 5), "b" -> Seq(2), "c" -> Seq(1, 4))), Seq(
      Seq.empty,
      Seq.empty,
      Seq(Set(("a", 1), ("b", 1))),
      Seq(Set(("a", 1), ("b", 1)), Set(("a", 2)))))
    else (Seq(
      Map("a" -> Seq(1, 2), "b" -> Seq(1, 2), "c" -> Seq(1)),
      Map("a" -> Seq(2, 3), "b" -> Seq(1, 2), "c" -> Seq(1)),
      Map("a" -> Seq(3, 4), "b" -> Seq(1, 2), "c" -> Seq(1, 4)),
      Map("a" -> Seq(4, 5), "b" -> Seq(1, 2), "c" -> Seq(1, 4))), Seq(
      Seq.empty,
      Seq(Set(("a", 1))),
      Seq(Set(("a", 1)), Set(("a", 2))),
      Seq(Set(("a", 1)), Set(("a", 2)), Set(("a", 3)))))
    assertEquals(Map("a" -> Seq(1), "b" -> Seq(1), "c" -> Seq(1)), baseFileVersions(fileGroups))

    def updateAndCheck(table: String): Unit =
      updatedKeys.zipWithIndex.foreach { case (keys, i) =>
        val ts = i + 2
        writer match {
          case "sql_update" =>
            spark.sql(s"update $table set value = 'v$ts', ts = $ts where id in (${keys.map(k => s"'$k'").mkString(", ")})")
          case "sql_merge" =>
            val source = keys.map(k => s"select '$k' as id, cast($ts as bigint) as ts, '${partitions(k)}' as part, " +
              s"'v$ts' as value, false as _hoodie_is_deleted").mkString(" union all ")
            spark.sql(s"merge into $table t using ($source) s on t.id = s.id when matched then update set *")
          case _ => writeRecords(spark, basePath, keys.map(k => rec(k, ts, partitions(k), s"v$ts")), UPSERT_OPERATION_OPT_VAL, opts)
        }
        assertEquals(expectedVersions(i), baseFileVersions(fileGroups), s"after write ${i + 2}")
        assertEquals(expectedCleaned(i), cleanedVersions(fileGroups), s"after write ${i + 2}")
      }

    if (writer.startsWith("sql_")) {
      cleanOpts.foreach { case (k, v) => spark.conf.set(k, v) }
      try {
        withCatalogTable(spark, basePath)(updateAndCheck)
      } finally {
        cleanOpts.keys.foreach(spark.conf.unset)
      }
    } else {
      updateAndCheck("")
    }

    assertEquals(if (policy == "KEEP_LATEST_COMMITS") Seq("commit", "commit", "commit", "commit", "clean", "commit", "clean")
    else Seq("commit", "commit", "commit", "clean", "commit", "clean", "commit", "clean"), writeAndServiceActionsOf(basePath))
    assertEquals(Seq(tableRow("a", "p1", 5, "v5"), tableRow("b", "p2", 2, "v2"), tableRow("c", "p3", 4, "v4")),
      snapshotRows(spark, basePath))
  }

  /**
   * Under the lazy failed-writes policy, writes that a pre-commit validator rejects stay inflight with the files they
   * wrote, and `run_clean` leaves them alone while their writers' heartbeats are live. Once the writers are gone the
   * clean rolls back each of them, deleting exactly the files it wrote, and leaves the completed commit and its files
   * alone, cleaning nothing.
   */
  @Test
  def testCleanRollsBackFailedWrites(): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") + (HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> "LAZY")
    writeRecords(spark, basePath, Seq(rec("a", 1, "p1", "a1"), rec("b", 1, "p1", "b1"), rec("c", 1, "p2", "c1")),
      INSERT_OPERATION_OPT_VAL, opts)
    val filesOfFirstWrite = baseFiles()
    val failedWrites = (2 to 4).map(i => failedUpsert(Seq(rec("a", i, "p1", s"a$i"), rec(s"d$i", i, "p3", s"d$i")), opts))
    val failedFiles = failedWrites.map(instant => instant -> baseFiles().filter(_._3 == instant).map(_._2).toSet).toMap
    failedWrites.foreach(instant => assertEquals(Set("p1", "p3"), baseFiles().filter(_._3 == instant).map(_._1).toSet))
    val filesBeforeClean = baseFiles()

    withCatalogTable(spark, basePath) { table =>
      assertEquals(Seq.empty, spark.sql(lazyClean(table)).collect().toSeq)
      assertEquals((failedWrites, Seq.empty), (pendingWrites(), rolledBackInstants()))
      assertEquals(filesBeforeClean, baseFiles())

      failedWrites.foreach(expireHeartbeat)
      assertEquals(Seq.empty, spark.sql(lazyClean(table)).collect().toSeq)
    }

    val timeline = tableMetaClient(basePath).getActiveTimeline
    val rollbacks = timeline.getRollbackTimeline.filterCompletedInstants.getInstants.asScala.map { instant =>
      val metadata = timeline.readRollbackMetadata(instant)
      metadata.getCommitsRollback.asScala.head -> metadata.getPartitionMetadata.values.asScala
        .flatMap(_.getSuccessDeleteFiles.asScala).map(new StoragePath(_).getName).toSet
    }.toMap
    assertEquals(failedFiles, rollbacks)
    assertEquals(Seq("commit", "rollback", "rollback", "rollback"), writeAndServiceActionsOf(basePath))
    assertEquals(Seq.empty, timeline.getCommitsTimeline.filterInflightsAndRequested.getInstants.asScala.toSeq)
    assertEquals(filesOfFirstWrite, baseFiles())
    assertEquals(Seq(tableRow("a", "p1", 1, "a1"), tableRow("b", "p1", 1, "b1"), tableRow("c", "p2", 1, "c1")),
      snapshotRows(spark, basePath))
  }

  /**
   * `run_clean` on a non-partitioned table deletes only the base file that the retained commit no longer needs, and
   * the file group keeps its two latest versions.
   */
  @Test
  def testCleanNonPartitionedTable(): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> classOf[NonpartitionedKeyGenerator].getName,
      HoodieCleanConfig.AUTO_CLEAN.key -> "false")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p", "v1")), INSERT_OPERATION_OPT_VAL, opts)
    (2 to 3).foreach(i => writeRecords(spark, basePath, Seq(rec("1", i, "p", s"v$i")), UPSERT_OPERATION_OPT_VAL, opts))
    val fileGroups = keyFileIds()
    assertEquals(Map("1" -> Seq(1, 2, 3)), baseFileVersions(fileGroups))

    withCatalogTable(spark, basePath) { table =>
      val result = spark.sql(s"call run_clean(table => '$table', retain_commits => 1)").collect().toSeq
      assertEquals(Seq((1, commitTimes()(2))), result.map(r => (r.getAs[Int]("total_files_deleted"),
        r.getAs[String]("earliest_commit_to_retain"))))
      assertEquals(Seq((result.head.getAs[String]("start_clean_time"), 1, commitTimes()(2))),
        spark.sql(s"call show_cleans(table => '$table')").collect().map(r => (r.getAs[String]("clean_time"),
          r.getAs[Int]("total_files_deleted"), r.getAs[String]("earliest_commit_to_retain"))).toSeq)
    }
    assertEquals(Seq(Set(("1", 1))), cleanedVersions(fileGroups))
    assertEquals(Seq(Seq(("", false))), cleanPartitions())
    assertEquals(Map("1" -> Seq(2, 3)), baseFileVersions(fileGroups))
    assertEquals(Seq(tableRow("1", "", 3, "v3")), snapshotRows(spark, basePath))
  }

  /**
   * The pre-write cleaner policy runs before each write starts: CLEAN cleans by the retained commits and rolls back a
   * failed write once its writer is gone, ROLLBACK_FAILED_WRITES only rolls back, and neither runs when table services
   * are disabled, so the failed write stays inflight.
   */
  @ParameterizedTest
  @CsvSource(value = Array("CLEAN,true", "ROLLBACK_FAILED_WRITES,true", "CLEAN,false"))
  def testPreWriteCleanerPolicy(policy: String, tableServicesEnabled: Boolean): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieCleanConfig.AUTO_CLEAN.key -> "false",
      HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> "LAZY",
      HoodieCleanConfig.CLEANER_POLICY.key -> "KEEP_LATEST_COMMITS",
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "2",
      HoodieCleanConfig.PREWRITE_CLEANER_POLICY.key -> policy,
      HoodieWriteConfig.TABLE_SERVICES_ENABLED.key -> tableServicesEnabled.toString)
    writeRecords(spark, basePath, Seq(rec("a", 1, "p1", "v1")), INSERT_OPERATION_OPT_VAL, opts)
    (2 to 4).foreach(i => writeRecords(spark, basePath, Seq(rec("a", i, "p1", s"v$i")), UPSERT_OPERATION_OPT_VAL, opts))
    val fileGroup = keyFileIds()
    val clean = policy == "CLEAN" && tableServicesEnabled

    // the clean before the fifth write keeps the versions of commits 2 to 4
    val failedWrite = failedUpsert(Seq(rec("a", 5, "p1", "v5")), opts)
    assertEquals(if (clean) Seq(Set(("a", 1))) else Seq.empty, cleanedVersions(fileGroup))
    // a clean leaves the failed write alone while its writer's heartbeat is live
    val filesOfFailedWrite = baseFiles()
    withCatalogTable(spark, basePath)(table => spark.sql(lazyClean(table)).collect())
    assertEquals((Seq(failedWrite), Seq.empty), (pendingWrites(), rolledBackInstants()))
    assertEquals(filesOfFailedWrite, baseFiles())
    expireHeartbeat(failedWrite)

    // the sixth write rolls the failed write back first, and the clean before the seventh write deletes the version of
    // the second write
    (6 to 7).foreach(i => writeRecords(spark, basePath, Seq(rec("a", i, "p1", s"v$i")), UPSERT_OPERATION_OPT_VAL, opts))
    assertEquals(if (clean) Seq(Set(("a", 1)), Set(("a", 2))) else Seq.empty, cleanedVersions(fileGroup))
    assertEquals(if (tableServicesEnabled) (Seq(failedWrite), Seq.empty) else (Seq.empty, Seq(failedWrite)),
      (rolledBackInstants(), pendingWrites()))
    val versions = baseFiles().filter(f => FSUtils.getFileId(f._2) == fileGroup("a")).map(_._3)
    val completed = commitTimes()
    val expectedVersions = if (clean) completed.drop(2) else if (tableServicesEnabled) completed
    else (completed :+ failedWrite).sorted
    assertEquals(expectedVersions, versions.sorted)
    assertEquals(Seq(tableRow("a", "p1", 7, "v7")), snapshotRows(spark, basePath))
  }

  /**
   * On a merge-on-read table the commits a clean retains reach back to the last delta commit before a pending
   * compaction, however many delta commits follow the compaction plan.
   */
  @Test
  def testEarliestCommitToRetainBeforePendingCompaction(): Unit = {
    val opts = scenarioOpts("MERGE_ON_READ") ++ Map(
      HoodieCleanConfig.AUTO_CLEAN.key -> "false",
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "104857600",
      HoodieWriteConfig.MERGE_SMALL_FILE_GROUP_CANDIDATES_LIMIT.key -> "1")
    // each insert goes to the small base file of the one file group, writing a new version of it
    (1 to 3).foreach(i => writeRecords(spark, basePath, Seq(rec(s"a$i", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts))
    assertEquals(1, keyFileIds().values.toSet.size)
    withCatalogTable(spark, basePath) { table =>
      val cleanRetainingOneCommit = s"call run_clean(table => '$table', retain_commits => 1)"
      assertEquals(Seq(commitTimes()(2)),
        spark.sql(cleanRetainingOneCommit).collect().map(_.getAs[String]("earliest_commit_to_retain")).toSeq)

      writeRecords(spark, basePath, Seq(rec("a1", 2, "p1", "b")), UPSERT_OPERATION_OPT_VAL, opts)
      spark.sql(s"call run_compaction(op => 'schedule', path => '$basePath', " +
        s"options => '${HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key}=1')")
      assertEquals(1, tableMetaClient(basePath).getActiveTimeline.filterPendingCompactionTimeline.countInstants)
      (4 to 5).foreach(i => writeRecords(spark, basePath, Seq(rec(s"b$i", 1, "p2", "b")), INSERT_OPERATION_OPT_VAL, opts))
      val deltaCommits = commitTimes()
      assertEquals(6, deltaCommits.size)
      spark.sql(cleanRetainingOneCommit).collect()
      val timeline = tableMetaClient(basePath).getActiveTimeline
      assertEquals(Seq(deltaCommits(2), deltaCommits(3)), timeline.getCleanerTimeline.filterCompletedInstants.getInstants.asScala
        .map(c => timeline.readCleanMetadata(c).getEarliestCommitToRetain).toSeq)
    }
    assertEquals(Seq(tableRow("a1", "p1", 2, "b"), tableRow("a2", "p1", 1, "a"), tableRow("a3", "p1", 1, "a"),
      tableRow("b4", "p2", 1, "b"), tableRow("b5", "p2", 1, "b")), snapshotRows(spark, basePath))
  }

  /** Runs an upsert that a pre-commit validator rejects, which leaves its instant inflight, and returns the instant. */
  private def failedUpsert(records: Seq[Rec], opts: Map[String, String]): String = {
    val pendingBefore = pendingWrites()
    val failure = assertThrows(classOf[Exception])(writeRecords(spark, basePath, records, UPSERT_OPERATION_OPT_VAL, opts ++ Map(
      HoodiePreCommitValidatorConfig.VALIDATOR_CLASS_NAMES.key -> classOf[SqlQuerySingleResultPreCommitValidator[_, _, _, _]].getName,
      HoodiePreCommitValidatorConfig.SINGLE_VALUE_SQL_QUERIES.key -> "select count(*) from <TABLE_NAME> where value = 'none'#1")))
    assertTrue(Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
      .exists(_.isInstanceOf[HoodieValidationException]), failure.toString)
    val pending = pendingWrites().filterNot(pendingBefore.contains)
    assertEquals(1, pending.size, s"pending instants: $pending")
    pending.head
  }

  /** Removes the heartbeat of a write, as when its writer is gone, so that the lazy failed-writes policy rolls it back. */
  private def expireHeartbeat(instant: String): Unit = {
    val heartbeat = new StoragePath(HoodieTableMetaClient.getHeartbeatFolderPath(basePath), instant)
    if (storage.exists(heartbeat)) {
      storage.deleteFile(heartbeat)
    }
  }

  /** `run_clean` under the lazy failed-writes policy, retaining the default number of commits. */
  private def lazyClean(table: String): String =
    s"call run_clean(table => '$table', options => '${HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key}=LAZY')"

  /** Instants the completed rollbacks rolled back, oldest rollback first. */
  private def rolledBackInstants(): Seq[String] = {
    val timeline = tableMetaClient(basePath).getActiveTimeline
    timeline.getRollbackTimeline.filterCompletedInstants.getInstants.asScala
      .flatMap(instant => timeline.readRollbackMetadata(instant).getCommitsRollback.asScala).toSeq
  }

  private def pendingWrites(): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterInflightsAndRequested.getInstants.asScala
      .map(_.requestedTime).toSeq

  private def commitTimes(): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants.asScala
      .map(_.requestedTime).toSeq

  /** Base files on storage as (partition, file name, instant that wrote it), sorted; "" is the table root. */
  private def baseFiles(): Seq[(String, String, String)] = {
    val root = storage.listDirectEntries(new StoragePath(basePath)).asScala.filter(e => !e.getPath.getName.startsWith("."))
    val partitions = root.filter(_.isDirectory).map(p => p.getPath.getName -> storage.listDirectEntries(p.getPath).asScala)
    (partitions :+ ("" -> root)).flatMap { case (partition, entries) =>
      entries.filter(e => !e.isDirectory && FSUtils.isBaseFile(e.getPath))
        .map(e => (partition, e.getPath.getName, FSUtils.getCommitTime(e.getPath.getName)))
    }.toSeq.sorted
  }

  /** File id of the file group holding each key. */
  private def keyFileIds(): Map[String, String] =
    spark.read.format("hudi").load(basePath).select("id", "_hoodie_file_name").collect()
      .map(r => r.getString(0) -> FSUtils.getFileId(r.getString(1))).toMap

  /** For the file group of each key, the numbers of the completed commits (from 1) whose base files are on storage. */
  private def baseFileVersions(fileGroups: Map[String, String]): Map[String, Seq[Int]] = {
    val commits = commitTimes()
    val files = baseFiles()
    fileGroups.map { case (key, fileId) =>
      key -> files.filter(f => FSUtils.getFileId(f._2) == fileId).map(f => commits.indexOf(f._3) + 1).sorted
    }
  }

  /** The base files each completed clean deleted, as (key of the file group, commit number), oldest clean first. */
  private def cleanedVersions(fileGroups: Map[String, String]): Seq[Set[(String, Int)]] = {
    val keyOfFileGroup = fileGroups.map(_.swap)
    val commits = commitTimes()
    val timeline = tableMetaClient(basePath).getActiveTimeline
    timeline.getCleanerTimeline.filterCompletedInstants.getInstants.asScala.map { instant =>
      timeline.readCleanMetadata(instant).getPartitionMetadata.values.asScala.flatMap(_.getSuccessDeleteFiles.asScala)
        .map { file =>
          val name = new StoragePath(file).getName
          (keyOfFileGroup(FSUtils.getFileId(name)), commits.indexOf(FSUtils.getCommitTime(name)) + 1)
        }.toSet
    }.toSeq
  }

  /** The partitions of each completed clean and whether it deleted the partition, oldest clean first. */
  private def cleanPartitions(): Seq[Seq[(String, Boolean)]] = {
    val timeline = tableMetaClient(basePath).getActiveTimeline
    timeline.getCleanerTimeline.filterCompletedInstants.getInstants.asScala.map { instant =>
      timeline.readCleanMetadata(instant).getPartitionMetadata.asScala.toSeq
        .map { case (partition, metadata) => (partition, metadata.getIsPartitionDeleted.booleanValue) }.sorted
    }.toSeq
  }
}
