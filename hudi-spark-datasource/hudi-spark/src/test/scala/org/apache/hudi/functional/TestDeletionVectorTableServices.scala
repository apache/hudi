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

package org.apache.hudi.functional

import org.apache.hudi.client.{ExternalFileClusteringTestExecutionStrategy, HoodieJavaWriteClient}
import org.apache.hudi.client.common.HoodieJavaEngineContext
import org.apache.hudi.common.engine.EngineType
import org.apache.hudi.common.model.{HoodieCommitMetadata, HoodieReplaceCommitMetadata}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.table.timeline.{HoodieInstant, HoodieTimeline}
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{ClusteringUtils, Option => HOption}
import org.apache.hudi.config.{HoodieClusteringConfig, HoodieCompactionConfig, HoodieWriteConfig}
import org.apache.hudi.exception.{HoodieException, HoodieNotSupportedException, HoodieUpgradeDowngradeException}
import org.apache.hudi.hadoop.HoodieParquetInputFormat
import org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat
import org.apache.hudi.metadata.HoodieTableMetadata
import org.apache.hudi.table.action.TableServiceDeletionVectors
import org.apache.hudi.table.upgrade.{SparkUpgradeDowngradeHelper, UpgradeDowngrade}
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness

import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapred.{FileInputFormat, JobConf}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

import scala.collection.JavaConverters._

/**
 * Tables with [[HoodieTableConfig.DELETION_VECTORS_ENABLE]] on, whose deletes may live only in the deletion vectors of
 * their table format.
 */
class TestDeletionVectorTableServices extends SparkClientFunctionalTestHarness with DeletionVectorTables {

  @BeforeEach
  def setUpFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  @AfterEach
  def clearFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  /**
   * The query file index resolves the deletion vector of every slice it reads, with or without one, so a snapshot read
   * that merges log files and a read-optimized read work with the property on.
   */
  @Test
  def testReadWithDeletionVectorsEnabled(): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    // An update of partition b, whose base file has no deletion vector, gives its slice a log file to merge
    val updates = rows(10 until 12).map(row => row.copy(_2 = row._2 + "-updated"))
    write("MERGE_ON_READ", updates, "upsert")
    enableDeletionVectors()
    val deletedKeys = deletePositions("a", commit, Set(1L, 4L))
    val expected = (rows(0 until 20).filter(row => !deletedKeys.contains(row._1)).filterNot(row => updates.exists(_._1 == row._1)) ++ updates)
      .sortBy(_._1.toInt)
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(rows(0 until 20).filter(row => !deletedKeys.contains(row._1)),
      readRows(spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized").load(basePath)))
    assertEquals(expected.size.toLong, spark.read.format("hudi").load(basePath).count())
  }

  /**
   * Compaction plans the slice whose base file has a deletion vector, with or without a log file, and writes its new
   * base file without the deleted rows; a slice with neither is not compacted.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testCompactionLeavesOutDeletedRows(withLogFile: Boolean): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    val updates = if (withLogFile) rows(2 until 3).map(row => row.copy(_2 = row._2 + "-updated")) else Seq.empty
    if (withLogFile) {
      write("MERGE_ON_READ", updates, "upsert")
    }
    enableDeletionVectors()
    val deletedKeys = deletePositions("a", commit, Set(1L, 4L))
    val untouched = baseFile("b")
    val client = writeClient(Map(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    val compaction = try {
      val instant = client.scheduleCompaction(HOption.empty()).get()
      client.compact(instant, true)
      instant
    } finally {
      client.close()
    }
    val lastBeforeCompaction = registerCommits().getInstants.asScala.filter(_.requestedTime != compaction).last.requestedTime
    assertEquals(Seq(lastBeforeCompaction), DeletionVectorTestTableFormat.resolvedInstants().asScala.distinct)
    assertEquals(Map(compaction -> lastBeforeCompaction), DeletionVectorTestTableFormat.committedStateIds().asScala)

    val compacted = baseFile("a")
    assertEquals(compaction, compacted.getCommitTime)
    assertEquals(untouched.getFileName, baseFile("b").getFileName)
    val expected = (rows(0 until 20).filter(row => !deletedKeys.contains(row._1)).filterNot(row => updates.exists(_._1 == row._1)) ++ updates)
      .sortBy(_._1.toInt)
    assertEquals(expected.filter(_._4 == "a").map(row => (row._1, row._2)), rowsInFileOrder(compacted).sortBy(_._1.toInt))
    assertEquals(expected, readRows(spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized").load(basePath)))
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
  }

  /**
   * Clustering writes the file groups without the rows the deletion vectors of their base files delete, on the row
   * writer path and the record path.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testClusteringLeavesOutDeletedRows(rowWriter: Boolean): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    enableDeletionVectors()
    val deletedKeys = deletePositions("a", commit, Set(0L, 7L))
    val schema = new TableSchemaResolver(HoodieTestUtils.createMetaClient(storageConf(), basePath)).getTableSchema(false)
    val client = writeClient(Map(
      HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schema.toString,
      "hoodie.datasource.write.row.writer.enable" -> rowWriter.toString,
      HoodieClusteringConfig.PLAN_STRATEGY_SINGLE_GROUP_CLUSTERING_ENABLED.key -> "true"))
    val clustering = try {
      val instant = client.scheduleClustering(HOption.empty()).get()
      client.cluster(instant, true)
      instant
    } finally {
      client.close()
    }
    registerCommits()
    assertEquals(Map(clustering -> commit.requestedTime), DeletionVectorTestTableFormat.committedStateIds().asScala)
    val expected = rows(0 until 20).filter(row => !deletedKeys.contains(row._1))
    Seq("a", "b").foreach { partition =>
      val clustered = baseFile(partition)
      assertEquals(clustering, clustered.getCommitTime)
      assertEquals(expected.filter(_._4 == partition).map(row => (row._1, row._2)), rowsInFileOrder(clustered).sortBy(_._1.toInt))
    }
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
  }

  /**
   * Without the property the log files hold every delete, so compaction neither resolves nor applies the deletion
   * vectors of the table format, and plans only slices with log files, as for any table: not the slice of partition b,
   * whose base file has a deletion vector and no log file.
   */
  @Test
  def testCompactionWithoutThePropertyIgnoresDeletionVectors(): Unit = {
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    val updates = rows(2 until 3).map(row => row.copy(_2 = row._2 + "-updated"))
    write("MERGE_ON_READ", updates, "upsert")
    deletePositions("a", commit, Set(1L, 4L))
    deletePositions("b", commit, Set(0L))
    val untouched = baseFile("b")
    val client = writeClient(Map(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    val compaction = try {
      val instant = client.scheduleCompaction(HOption.empty()).get()
      client.compact(instant, true)
      instant
    } finally {
      client.close()
    }
    assertTrue(DeletionVectorTestTableFormat.resolvedInstants().isEmpty)
    assertTrue(DeletionVectorTestTableFormat.committedStateIds().isEmpty)
    assertEquals(untouched.getFileName, baseFile("b").getFileName)
    val compacted = baseFile("a")
    assertEquals(compaction, compacted.getCommitTime)
    val expected = rows(0 until 10).map(row => updates.find(_._1 == row._1).getOrElse(row))
    assertEquals(expected.map(row => (row._1, row._2)), rowsInFileOrder(compacted).sortBy(_._1.toInt))
  }

  /**
   * A delete the table format records on a base file after compaction resolved its deletion vector is not in the
   * compacted base file, so the table format rejects the commit, given the state the compaction resolved against, and
   * the compaction stays inflight.
   */
  @Test
  def testCompactionMissingALaterDeleteIsRejected(): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    enableDeletionVectors()
    deletePositions("a", commit, Set(1L))
    val compacted = baseFile("a")
    val client = writeClient(Map(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    try {
      val instant = client.scheduleCompaction(HOption.empty()).get()
      val result = client.compact(instant, false)
      // A delete the table format commits while the compaction runs
      val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
      val concurrent = metaClient.getInstantGenerator.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION,
        metaClient.createNewInstantTime(false), metaClient.createNewInstantTime(false))
      deletePositionsOf(compacted, concurrent, Set(1L, 2L))
      assertRefused(() => client.commitCompaction(instant, result, HOption.empty()), "gained a deletion vector", classOf[HoodieException])
      assertEquals(Map(instant -> commit.requestedTime), DeletionVectorTestTableFormat.committedStateIds().asScala)
      val timeline = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline
      assertTrue(timeline.filterPendingCompactionTimeline().containsInstant(instant))
      assertFalse(timeline.filterCompletedInstants().containsInstant(instant))
    } finally {
      client.close()
    }
  }

  /**
   * A compaction or clustering that read a base file of the table carries the state its deletion vectors were resolved
   * for, which the table format validates; without one the commit is refused before the table format is asked.
   */
  @Test
  def testTableServiceCommitThatReadBaseFilesNeedsAState(): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    enableDeletionVectors()
    deletePositions("a", commit, Set(1L))
    val schema = new TableSchemaResolver(HoodieTestUtils.createMetaClient(storageConf(), basePath)).getTableSchema(false)
    val client = writeClient(Map(
      HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1",
      HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schema.toString,
      HoodieClusteringConfig.PLAN_STRATEGY_SINGLE_GROUP_CLUSTERING_ENABLED.key -> "true"))
    try {
      val compaction = client.scheduleCompaction(HOption.empty()).get()
      val clustering = client.scheduleClustering(HOption.empty()).get()
      val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
      val clusteringInstant = ClusteringUtils.getRequestedClusteringInstant(clustering, metaClient.getActiveTimeline,
        metaClient.getInstantGenerator).get()
      val compactionMetadata = new HoodieCommitMetadata()
      val clusteringMetadata = new HoodieReplaceCommitMetadata()
      Seq(
        () => TableServiceDeletionVectors.validateCompactionCommit(metaClient, compactionMetadata, compaction),
        () => TableServiceDeletionVectors.validateClusteringCommit(metaClient, clusteringMetadata, clusteringInstant)
      ).foreach { validate =>
        assertRefused(() => validate(), "without resolving their deletion vectors", classOf[HoodieException])
      }
      val unplanned = metaClient.getInstantGenerator.getClusteringCommitRequestedInstant("19700101000000000")
      assertRefused(() => TableServiceDeletionVectors.validateClusteringCommit(metaClient, clusteringMetadata, unplanned),
        "No clustering plan for instant 19700101000000000", classOf[HoodieException])
      assertTrue(DeletionVectorTestTableFormat.committedStateIds().isEmpty)

      compactionMetadata.setDeletionVectorStateId(commit.requestedTime)
      clusteringMetadata.setDeletionVectorStateId(commit.requestedTime)
      TableServiceDeletionVectors.validateCompactionCommit(metaClient, compactionMetadata, compaction)
      TableServiceDeletionVectors.validateClusteringCommit(metaClient, clusteringMetadata, clusteringInstant)
      assertEquals(Map(compaction -> commit.requestedTime, clustering -> commit.requestedTime),
        DeletionVectorTestTableFormat.committedStateIds().asScala)
    } finally {
      client.close()
    }
  }

  /**
   * The compaction and clustering of the Java client do not apply deletion vectors, so they are refused before a plan
   * is saved, whatever engine type its write config names.
   */
  @Test
  def testTableServicesOfTheJavaClientAreRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    write("MERGE_ON_READ", rows(0 until 3).map(row => row.copy(_2 = row._2 + "-updated")), "upsert")
    enableDeletionVectors()
    val sparkClient = writeClient(Map(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    val config = HoodieWriteConfig.newBuilder().withProperties(sparkClient.getConfig.getProps).build()
    sparkClient.close()
    assertEquals(EngineType.SPARK, config.getEngineType)
    val client = new HoodieJavaWriteClient(new HoodieJavaEngineContext(storageConf()), config)
    try {
      Seq("Compaction" -> (() => client.scheduleCompaction(HOption.empty())),
        "Clustering" -> (() => client.scheduleClustering(HOption.empty()))).foreach { case (tableService, schedule) =>
        assertRefused(() => schedule(), s"$tableService on JAVA is not supported")
      }
    } finally {
      client.close()
    }
    assertNoTableServicePlans()
  }

  /**
   * Clustering with an execution strategy that rewrites base files without reading their records is refused before a
   * plan is saved.
   */
  @Test
  def testExternalFileClusteringIsRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    enableDeletionVectors()
    val client = writeClient(Map(
      HoodieClusteringConfig.EXECUTION_STRATEGY_CLASS_NAME.key -> classOf[ExternalFileClusteringTestExecutionStrategy[_]].getName,
      HoodieClusteringConfig.PLAN_STRATEGY_SINGLE_GROUP_CLUSTERING_ENABLED.key -> "true"))
    try {
      assertRefused(() => client.scheduleClustering(HOption.empty()), "without applying deletion vectors")
    } finally {
      client.close()
    }
    assertNoTableServicePlans()
  }

  private def assertNoTableServicePlans(): Unit = {
    val timeline = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline
    assertTrue(timeline.filterPendingCompactionTimeline().empty())
    assertTrue(timeline.filterPendingClusteringTimeline().empty())
  }

  /**
   * Log compaction rewrites log files, which hold no deletes of a table with deletion vectors, so it is refused before
   * an instant is created.
   */
  @Test
  def testLogCompactionIsRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    // Log files a log compaction could plan
    write("MERGE_ON_READ", rows(0 until 3).map(row => row.copy(_2 = row._2 + "-updated")), "upsert")
    write("MERGE_ON_READ", rows(3 until 6).map(row => row.copy(_2 = row._2 + "-updated")), "upsert")
    enableDeletionVectors()
    val client = writeClient()
    try {
      val error = assertThrows(classOf[HoodieNotSupportedException], () => client.scheduleLogCompaction(HOption.empty()))
      assertTrue(error.getMessage.contains(HoodieTableConfig.DELETION_VECTORS_ENABLE.key), error.getMessage)
    } finally {
      client.close()
    }
    val timeline = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline
    assertFalse(timeline.getInstants.asScala.exists(_.getAction == HoodieTimeline.LOG_COMPACTION_ACTION))
  }

  /**
   * A version 9 reader would not apply the deletion vectors, so the downgrade is refused and leaves the table at
   * version 10.
   */
  @Test
  def testDowngradeIsRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    enableDeletionVectors()
    val instantsBefore = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline.getInstants
    val client = writeClient()
    try {
      val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
      val error = assertThrows(classOf[HoodieUpgradeDowngradeException], () =>
        new UpgradeDowngrade(metaClient, client.getConfig, context(), SparkUpgradeDowngradeHelper.getInstance)
          .run(HoodieTableVersion.NINE, null))
      assertTrue(error.getMessage.contains(HoodieTableConfig.DELETION_VECTORS_ENABLE.key), error.getMessage)
    } finally {
      client.close()
    }
    // Refused before anything changed: the data table, its metadata table and the timeline
    val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
    assertEquals(HoodieTableVersion.TEN, metaClient.getTableConfig.getTableVersion)
    assertEquals(HoodieTableVersion.TEN,
      HoodieTestUtils.createMetaClient(storageConf(), HoodieTableMetadata.getMetadataTableBasePath(basePath)).getTableConfig.getTableVersion)
    assertEquals(instantsBefore, metaClient.getActiveTimeline.getInstants)
  }

  /** The Hive input formats read base files without their deletion vectors, so they refuse the table. */
  @Test
  def testHiveInputFormatsAreRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    enableDeletionVectors()
    Seq(new HoodieParquetInputFormat, new HoodieParquetRealtimeInputFormat).foreach { inputFormat =>
      val jobConf = new JobConf(spark.sparkContext.hadoopConfiguration)
      inputFormat.setConf(jobConf)
      FileInputFormat.setInputPaths(jobConf, new Path(basePath, "a"))
      assertRefused(() => inputFormat.listStatus(jobConf), "Hive input formats do not apply deletion vectors")
    }
  }
}
