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

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.DataSourceWriteOptions.{DELETE_PARTITION_OPERATION_OPT_VAL, INSERT_OPERATION_OPT_VAL, UPSERT_OPERATION_OPT_VAL}
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.WriteOperationType
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodieArchivalConfig, HoodieCleanConfig, HoodieTTLConfig, HoodieWriteConfig}
import org.apache.hudi.functional.TableServiceTestUtils.{withCatalogTable, writeAndServiceActionsOf}
import org.apache.hudi.functional.TestDataSourceArchivalAndPartitionTTL.{ExpireBeforeCutoffByCreationTime, ExpireBeforeCutoffByLastCommit, TTL_CUTOFF}
import org.apache.hudi.functional.WriteScenarioTestUtils.{lastCommitStats, latestFileIds, rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords}
import org.apache.hudi.metadata.HoodieTableMetadata
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.HoodieTable
import org.apache.hudi.table.action.ttl.strategy.{KeepByCreationTimeStrategy, KeepByTimeStrategy}
import org.apache.hudi.testutils.HoodieSparkClientTestBase
import org.apache.hudi.util.JFunction

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.hudi.HoodieSparkSessionExtension
import org.junit.jupiter.api.{AfterEach, BeforeEach, Disabled}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

import java.util.function.Consumer

import scala.collection.JavaConverters._

/**
 * Delete partition followed by clean and archival, metadata table services around a delete partition, and partition
 * TTL, inline and through the `run_ttl` procedure, on tables written through the datasource: the files each clean
 * deletes, the instants on the active and archived timelines, the partitions TTL drops and the rows read back.
 */
class TestDataSourceArchivalAndPartitionTTL extends HoodieSparkClientTestBase {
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
   * After a delete partition, the first clean whose retained commit follows it deletes every base file of the deleted
   * partitions and the partitions themselves, and archival later moves the commits before it and the replace commit of
   * the delete to the archived timeline, inline after a write or through `archive_commits`, with the metadata table
   * on or off.
   */
  @ParameterizedTest
  @CsvSource(value = Array("false,inline", "true,inline", "true,archive_commits"))
  def testDeletePartitionThenCleanAndArchive(metadataEnabled: Boolean, archiveTrigger: String): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "1",
      HoodieArchivalConfig.AUTO_ARCHIVE.key -> (archiveTrigger == "inline").toString,
      HoodieArchivalConfig.MIN_COMMITS_TO_KEEP.key -> "4",
      HoodieArchivalConfig.MAX_COMMITS_TO_KEEP.key -> "5",
      HoodieMetadataConfig.ENABLE.key -> metadataEnabled.toString,
      // the metadata table compacts after every delta commit, so it never holds back the archival of the data table
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key -> "1")
    writeRecords(spark, basePath, Seq(rec("a1", 1, "p1", "a"), rec("a2", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("b1", 1, "p2", "b")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("c1", 1, "p3", "c")), INSERT_OPERATION_OPT_VAL, opts)
    val deletedFiles = Seq("p1", "p2").map(p => p -> baseFileNames(p)).toMap
    assertTrue(deletedFiles.values.forall(_.nonEmpty))

    writeRecords(spark, basePath, Seq.empty, DELETE_PARTITION_OPERATION_OPT_VAL,
      opts + (DataSourceWriteOptions.PARTITIONS_TO_DELETE.key -> "p1,p2"))
    assertEquals(Seq(tableRow("c1", "p3", 1, "c")), snapshotRows(spark, basePath))
    val firstFour = tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants
      .asScala.map(i => (i.requestedTime, i.getAction)).toSeq
    assertEquals(Seq("commit", "commit", "commit", "replacecommit"), firstFour.map(_._2))
    assertEquals(Seq.empty, cleans())
    assertEquals(deletedFiles, Seq("p1", "p2").map(p => p -> baseFileNames(p)).toMap)

    writeRecords(spark, basePath, Seq(rec("c2", 2, "p3", "c")), INSERT_OPERATION_OPT_VAL, opts)
    assertEquals(Seq(Map("p1" -> (deletedFiles("p1"), true), "p2" -> (deletedFiles("p2"), true))), cleans())
    assertFalse(storage.exists(new StoragePath(basePath, "p1")))
    assertFalse(storage.exists(new StoragePath(basePath, "p2")))

    (3 to 7).foreach(i => writeRecords(spark, basePath, Seq(rec(s"c$i", i, "p3", "c")), INSERT_OPERATION_OPT_VAL, opts))
    if (archiveTrigger == "archive_commits") {
      assertTrue(firstFour.forall(i => tableMetaClient(basePath).getActiveTimeline.containsInstant(i._1)))
      spark.sql(s"call archive_commits(path => '$basePath', min_commits => 4, max_commits => 5, retain_commits => 1, " +
        s"enable_metadata => $metadataEnabled)").collect()
    }
    val metaClient = tableMetaClient(basePath)
    val archived = metaClient.getArchivedTimeline.getInstants.asScala.map(i => (i.requestedTime, i.getAction)).toSet
    assertTrue(firstFour.forall(archived.contains), s"archived $archived")
    val active = metaClient.getActiveTimeline.getInstants.asScala.map(_.requestedTime).toSet
    assertTrue(firstFour.forall(i => !active.contains(i._1)), s"active $active")
    val activeCommits = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants.countInstants
    assertTrue(activeCommits >= 4, s"$activeCommits commits stay active")
    assertEquals((1 to 7).map(i => tableRow(s"c$i", "p3", i, "c")), snapshotRows(spark, basePath))
  }

  /**
   * A delete partition with table services disabled adds only its own delta commit to the metadata table when inline
   * metadata table services are off too, and still compacts the metadata table when they are on.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testDeletePartitionWithTableServicesDisabled(inlineMetadataServices: Boolean): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieMetadataConfig.ENABLE.key -> "true",
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key -> "1")
    writeRecords(spark, basePath, (1 to 3).map(i => rec(s"$i", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)
    val before = metadataInstants()

    writeRecords(spark, basePath, Seq.empty, DELETE_PARTITION_OPERATION_OPT_VAL, opts ++ Map(
      DataSourceWriteOptions.PARTITIONS_TO_DELETE.key -> "p1",
      HoodieWriteConfig.TABLE_SERVICES_ENABLED.key -> "false",
      HoodieMetadataConfig.INLINE_TABLE_SERVICES_ENABLED.key -> inlineMetadataServices.toString))
    val deleteInstant = tableMetaClient(basePath).getActiveTimeline.lastInstant.get
    assertEquals("replacecommit", deleteInstant.getAction)
    val after = metadataInstants()
    val added = after.filterNot(before.contains)
    if (inlineMetadataServices) {
      assertTrue(added.contains(("deltacommit", deleteInstant.requestedTime)) && added.exists(_._1 == "commit"), s"added $added")
    } else {
      assertEquals(Seq(("deltacommit", deleteInstant.requestedTime)), added)
      assertTrue(before.forall(after.contains), s"before $before, after $after")
    }
    assertEquals(Seq("commit", "replacecommit"), writeAndServiceActionsOf(basePath))
    assertEquals(Seq.empty, snapshotRows(spark, basePath))
  }

  /**
   * Partition TTL, run inline after a write or by `run_ttl`, deletes the partitions whose reference time is before the
   * cutoff in one delete partition replace commit: the last commit to a partition for KEEP_BY_TIME and the commit
   * that created the partition for KEEP_BY_CREATION_TIME. A partition updated after the cutoff is kept by the first
   * and dropped by the second. Every commit of the test is less than a day old, so the test strategies keep the
   * reference time of each shipped strategy and replace only its expiry check, whole days since the reference time,
   * with a comparison to the cutoff; the day arithmetic and the choice of the strategy by type are covered only by
   * [[testPartitionTTLKeepsPartitionsWithinTheRetainedDays]].
   */
  @ParameterizedTest
  @CsvSource(value = Array("KEEP_BY_TIME,inline", "KEEP_BY_CREATION_TIME,inline", "KEEP_BY_TIME,run_ttl",
    "KEEP_BY_CREATION_TIME,run_ttl"))
  def testPartitionTTL(strategy: String, trigger: String): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE")
    writeRecords(spark, basePath, Seq(rec("a", 1, "p1", "a1"), rec("b", 1, "p2", "b1")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("c", 2, "p3", "c2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("a", 3, "p1", "a3")), UPSERT_OPERATION_OPT_VAL, opts)
    val Seq(_, secondCommit, _) = tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants
      .getInstants.asScala.map(_.requestedTime).toSeq
    val fileIdsBefore = Seq("p1", "p2").map(p => p -> latestFileIds(basePath, p)).toMap
    val strategyClass =
      if (strategy == "KEEP_BY_TIME") classOf[ExpireBeforeCutoffByLastCommit] else classOf[ExpireBeforeCutoffByCreationTime]
    val ttlOpts = Map(
      HoodieTTLConfig.DAYS_RETAIN.key -> "1",
      HoodieTTLConfig.PARTITION_TTL_STRATEGY_CLASS_NAME.key -> strategyClass.getName,
      TTL_CUTOFF -> secondCommit)
    val expired = if (strategy == "KEEP_BY_TIME") Set("p2") else Set("p1", "p2")

    if (trigger == "inline") {
      writeRecords(spark, basePath, Seq(rec("d", 4, "p3", "d4")), INSERT_OPERATION_OPT_VAL,
        opts ++ ttlOpts + (HoodieTTLConfig.INLINE_PARTITION_TTL.key -> "true"))
    } else {
      withCatalogTable(spark, basePath) { table =>
        val options = ttlOpts.map { case (k, v) => s"$k=$v" }.mkString(",")
        assertEquals(expired,
          spark.sql(s"call run_ttl(table => '$table', options => '$options')").collect().map(_.getString(0)).toSet)
      }
    }

    val stats = lastCommitStats(basePath)
    assertEquals(("replacecommit", WriteOperationType.DELETE_PARTITION), (stats.action, stats.operation))
    assertEquals(expired.map(p => p -> fileIdsBefore(p)).toMap, stats.partitionToReplacedFileIds)
    val rows = Seq(tableRow("a", "p1", 3, "a3"), tableRow("b", "p2", 1, "b1"), tableRow("c", "p3", 2, "c2")) ++
      (if (trigger == "inline") Seq(tableRow("d", "p3", 4, "d4")) else Seq.empty)
    assertEquals(rows.filterNot(r => expired.contains(r._2)), snapshotRows(spark, basePath))
  }

  /**
   * Inline partition TTL with a shipped strategy chosen by its type and one retained day drops no partition of a
   * table whose commits are all younger than a day.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("KEEP_BY_TIME", "KEEP_BY_CREATION_TIME"))
  def testPartitionTTLKeepsPartitionsWithinTheRetainedDays(policy: String): Unit = {
    val fileIdsBefore = runPartitionTTLThatExpiresNothing(policy, "inline")
    assertTrue(tableMetaClient(basePath).getActiveTimeline.getCompletedReplaceTimeline.empty)
    assertEquals(fileIdsBefore, Seq("p1", "p2").map(p => p -> latestFileIds(basePath, p)).toMap)
    assertEquals(Seq(tableRow("a", "p1", 1, "a1"), tableRow("b", "p2", 1, "b1"), tableRow("c", "p3", 2, "c2")),
      snapshotRows(spark, basePath))
  }

  /**
   * Partition TTL that finds no expired partition, inline or through `run_ttl`, leaves no pending instant behind, and
   * `run_ttl` returns no partitions.
   */
  @Disabled("Partition TTL that finds no expired partition leaves its replace commit requested, and run_ttl then fails "
    + "committing it, where both must leave no pending instant and run_ttl must return no partitions")
  @ParameterizedTest
  @ValueSource(strings = Array("inline", "run_ttl"))
  def testPartitionTTLThatExpiresNothingLeavesNoPendingInstant(trigger: String): Unit = {
    runPartitionTTLThatExpiresNothing("KEEP_BY_TIME", trigger)
    assertEquals(Seq.empty, tableMetaClient(basePath).getActiveTimeline.filterInflightsAndRequested.getInstants.asScala.toSeq)
  }

  /** Writes three partitions and runs partition TTL with one retained day; returns the file ids of two partitions before. */
  private def runPartitionTTLThatExpiresNothing(policy: String, trigger: String): Map[String, Set[String]] = {
    val opts = scenarioOpts("COPY_ON_WRITE")
    writeRecords(spark, basePath, Seq(rec("a", 1, "p1", "a1"), rec("b", 1, "p2", "b1")), INSERT_OPERATION_OPT_VAL, opts)
    val fileIdsBefore = Seq("p1", "p2").map(p => p -> latestFileIds(basePath, p)).toMap
    if (trigger == "inline") {
      writeRecords(spark, basePath, Seq(rec("c", 2, "p3", "c2")), INSERT_OPERATION_OPT_VAL, opts ++ Map(
        HoodieTTLConfig.INLINE_PARTITION_TTL.key -> "true",
        HoodieTTLConfig.PARTITION_TTL_STRATEGY_TYPE.key -> policy,
        HoodieTTLConfig.DAYS_RETAIN.key -> "1"))
    } else {
      writeRecords(spark, basePath, Seq(rec("c", 2, "p3", "c2")), INSERT_OPERATION_OPT_VAL, opts)
      withCatalogTable(spark, basePath) { table =>
        assertEquals(Seq.empty,
          spark.sql(s"call run_ttl(table => '$table', ttl_policy => '$policy', retain_days => 1)").collect().toSeq)
      }
    }
    fileIdsBefore
  }

  private def baseFileNames(partition: String): Set[String] =
    storage.listDirectEntries(new StoragePath(basePath, partition)).asScala.map(_.getPath)
      .filter(FSUtils.isBaseFile).map(_.getName).toSet

  /** For each completed clean, oldest first, the files it deleted and whether it deleted the partition, by partition. */
  private def cleans(): Seq[Map[String, (Set[String], Boolean)]] = {
    val timeline = tableMetaClient(basePath).getActiveTimeline
    timeline.getCleanerTimeline.filterCompletedInstants.getInstants.asScala.map { instant =>
      timeline.readCleanMetadata(instant).getPartitionMetadata.asScala.map { case (partition, metadata) =>
        partition -> (metadata.getSuccessDeleteFiles.asScala.map(new StoragePath(_).getName).toSet,
          metadata.getIsPartitionDeleted.booleanValue)
      }.toMap
    }.toSeq
  }

  /** Completed instants of the metadata table as (action, instant time). */
  private def metadataInstants(): Seq[(String, String)] =
    tableMetaClient(HoodieTableMetadata.getMetadataTableBasePath(basePath)).getActiveTimeline.filterCompletedInstants
      .getInstants.asScala.map(i => (i.getAction, i.requestedTime)).toSeq
}

object TestDataSourceArchivalAndPartitionTTL {

  /** Write config key of the instant time before which a partition expires, in place of the retained days. */
  val TTL_CUTOFF = "hoodie.partition.ttl.test.cutoff.instant"

  /** KEEP_BY_TIME: a partition expires when the last commit that wrote it is before the cutoff. */
  class ExpireBeforeCutoffByLastCommit(table: HoodieTable[_, _, _, _], instantTime: String)
    extends KeepByTimeStrategy(table, instantTime) {
    override def isPartitionExpired(referenceTime: String): Boolean = referenceTime < writeConfig.getProps.getString(TTL_CUTOFF)
  }

  /** KEEP_BY_CREATION_TIME: a partition expires when the commit that created it is before the cutoff. */
  class ExpireBeforeCutoffByCreationTime(table: HoodieTable[_, _, _, _], instantTime: String)
    extends KeepByCreationTimeStrategy(table, instantTime) {
    override def isPartitionExpired(referenceTime: String): Boolean = referenceTime < writeConfig.getProps.getString(TTL_CUTOFF)
  }
}
