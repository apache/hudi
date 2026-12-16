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
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.timeline.TimelineUtils
import org.apache.hudi.config.{HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.execution.bulkinsert.RowCustomColumnsSortPartitioner
import org.apache.hudi.functional.WriteScenarioTestUtils.{commitCounts, lastCommitStats, latestFileIds, latestFileSlices, rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords, CommitCounts}
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

import scala.collection.JavaConverters._

/**
 * Core write semantics of the datasource: deduplication of the records of one write, the order a user-defined bulk
 * insert partitioner gives the records of a file, the file paths commit metadata records, and the names of the log
 * files of a merge-on-read table.
 */
class TestDataSourceCoreWrites extends HoodieSparkClientTestBase {

  var spark: SparkSession = _

  @BeforeEach override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    initHoodieStorage()
  }

  @AfterEach override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
  }

  /**
   * A write that combines its records keeps one record per key and partition under a non-global index, and one
   * record per key under a global index, the one with the highest ordering value.
   */
  @ParameterizedTest
  @CsvSource(Array(
    "insert,SIMPLE,true", "insert,GLOBAL_SIMPLE,true", "insert,SIMPLE,false",
    "bulk_insert,SIMPLE,true", "bulk_insert,GLOBAL_SIMPLE,true", "bulk_insert,SIMPLE,false",
    "upsert,SIMPLE,true", "upsert,GLOBAL_SIMPLE,true"))
  def testDeduplicationOfTheRecordsOfOneWrite(operation: String, indexType: String, populateMetaFields: Boolean): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieIndexConfig.INDEX_TYPE.key -> indexType,
      HoodieWriteConfig.COMBINE_BEFORE_INSERT.key -> "true",
      // one bulk insert task, so that each partition gets one file
      HoodieWriteConfig.BULKINSERT_PARALLELISM_VALUE.key -> "1",
      HoodieTableConfig.POPULATE_META_FIELDS.key -> populateMetaFields.toString)
    writeRecords(spark, basePath, Seq(rec("k", 1, "p1", "a"), rec("k", 2, "p2", "b"), rec("k", 3, "p2", "c"),
      rec("x", 1, "p1", "x")), operation, opts)

    val global = indexType == "GLOBAL_SIMPLE"
    val expectedRows = if (global) {
      Seq(tableRow("k", "p2", 3, "c"), tableRow("x", "p1", 1, "x"))
    } else {
      Seq(tableRow("k", "p1", 1, "a"), tableRow("k", "p2", 3, "c"), tableRow("x", "p1", 1, "x"))
    }
    assertEquals(expectedRows, snapshotRows(spark, basePath, "part"))
    assertEquals(CommitCounts("commit", if (global) 2 else 3, 0, 0),
      commitCounts(lastCommitStats(basePath)))
    if (operation == BULK_INSERT_OPERATION_OPT_VAL) {
      assertEquals(Seq(1, 1), Seq("p1", "p2").map(latestFileIds(basePath, _).size))
    }
  }

  /**
   * A bulk insert with a user-defined partitioner sorts the records of a partition by the configured column.
   */
  @Test
  def testBulkInsertWithUserDefinedPartitioner(): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      DataSourceWriteOptions.ENABLE_ROW_WRITER.key -> "true",
      HoodieWriteConfig.BULKINSERT_PARALLELISM_VALUE.key -> "1",
      HoodieWriteConfig.BULKINSERT_USER_DEFINED_PARTITIONER_CLASS_NAME.key -> classOf[RowCustomColumnsSortPartitioner].getName,
      HoodieWriteConfig.BULKINSERT_USER_DEFINED_PARTITIONER_SORT_COLUMNS.key -> "value")
    val values = Seq("d", "b", "f", "a", "e", "c")
    writeRecords(spark, basePath, values.zipWithIndex.map { case (v, i) => rec(s"${i + 1}", 1, "p1", v) },
      BULK_INSERT_OPERATION_OPT_VAL, opts)

    assertEquals(CommitCounts("commit", 6, 0, 0), commitCounts(lastCommitStats(basePath)))
    val baseFiles = latestFileSlices(basePath, "p1").map(_.getBaseFile.get.getPath)
    assertEquals(1, baseFiles.size)
    val rowsInFileOrder = spark.read.parquet(baseFiles.head).select("id", "value").collect()
      .map(r => (r.getString(0), r.getString(1))).toSeq
    assertEquals(Seq(("4", "a"), ("2", "b"), ("6", "c"), ("1", "d"), ("5", "e"), ("3", "f")), rowsInFileOrder)
  }

  /**
   * Commit metadata records the path of every file a write wrote relative to the base path, under the partition
   * path, and each of them exists.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testCommitMetadataRecordsPathsRelativeToTheBasePath(tableType: String): Unit = {
    val opts = scenarioOpts(tableType) + (HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a"), rec("2", 1, "p2", "a")), BULK_INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b"), rec("2", 2, "p2", "b")), UPSERT_OPERATION_OPT_VAL, opts)

    val timeline = tableMetaClient(basePath).getActiveTimeline
    val commits = timeline.getCommitsTimeline.filterCompletedInstants.getInstants.asScala.toSeq
    val pathsByCommit = commits.map { instant =>
      TimelineUtils.getCommitMetadata(instant, timeline).getWriteStats.asScala.map(_.getPath).sorted.toSeq
    }
    assertEquals(Seq(2, 2), pathsByCommit.map(_.size))
    pathsByCommit.flatten.foreach { path =>
      assertEquals((true, true), (path.startsWith("p1/") || path.startsWith("p2/"), storage.exists(new StoragePath(basePath, path))),
        s"commit metadata path $path")
    }
    val lastCommitFiles = pathsByCommit.last.map(new StoragePath(basePath, _).getName).toSet
    val latestFiles = Seq("p1", "p2").flatMap(latestFileSlices(basePath, _)).flatMap { slice =>
      if (tableType == "COPY_ON_WRITE") Seq(slice.getBaseFile.get.getFileName)
      else slice.getLogFiles.iterator().asScala.map(_.getFileName).toSeq
    }.toSet
    assertEquals(latestFiles, lastCommitFiles)
    assertEquals(Seq(tableRow("1", "p1", 2, "b"), tableRow("2", "p2", 2, "b")), snapshotRows(spark, basePath))
  }

  /**
   * The log files of a file group of a merge-on-read table are named with the instant of the base file they belong
   * to on table version 6, and with the instant of the delta commit that wrote each of them on later versions.
   */
  @ParameterizedTest
  @ValueSource(ints = Array(6, 8))
  def testLogFileNamesByTableVersion(tableVersion: Int): Unit = {
    val opts = scenarioOpts("MERGE_ON_READ") ++ Map(
      HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE",
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString,
      HoodieWriteConfig.AUTO_UPGRADE_VERSION.key -> "false")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a"), rec("2", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)
    (2 to 4).foreach(ts => writeRecords(spark, basePath, Seq(rec("1", ts, "p1", s"v$ts")), UPSERT_OPERATION_OPT_VAL, opts))

    val metaClient = tableMetaClient(basePath)
    assertEquals(tableVersion, metaClient.getTableConfig.getTableVersion.versionCode())
    val deltaCommits = metaClient.getActiveTimeline.getDeltaCommitTimeline.filterCompletedInstants.getInstants.asScala
      .map(_.requestedTime).toSeq
    assertEquals(4, deltaCommits.size)
    val slices = latestFileSlices(basePath, "p1")
      .filter(slice => spark.read.parquet(slice.getBaseFile.get.getPath).filter("id = '1'").count() == 1)
    assertEquals(1, slices.size)
    val slice = slices.head
    assertEquals(deltaCommits.head, slice.getBaseFile.get.getCommitTime)
    val logFileInstants = slice.getLogFiles.iterator().asScala.map(_.getDeltaCommitTime).toSet
    val expectedLogFileInstants = if (tableVersion == 6) Set(deltaCommits.head) else deltaCommits.tail.toSet
    assertEquals(expectedLogFileInstants, logFileInstants)
    assertEquals(Seq(tableRow("1", "p1", 4, "v4"), tableRow("2", "p1", 1, "a")), snapshotRows(spark, basePath))
  }
}
