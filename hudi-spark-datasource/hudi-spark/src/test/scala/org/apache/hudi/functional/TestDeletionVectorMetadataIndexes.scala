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

import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.data.HoodieListData
import org.apache.hudi.common.model.{HoodieBaseFile, HoodieDeltaWriteStat, HoodieWriteStat}
import org.apache.hudi.common.table.TableSchemaResolver
import org.apache.hudi.common.table.timeline.{HoodieInstant, HoodieTimeline}
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{HoodieDataUtils, Option => HOption}
import org.apache.hudi.config.{HoodieClusteringConfig, HoodieCompactionConfig, HoodieLockConfig, HoodieWriteConfig}
import org.apache.hudi.core.transaction.lock.InProcessLockProvider
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, HoodieTableMetadata, MetadataPartitionType, SparkHoodieBackedTableMetadataWriter}
import org.apache.hudi.metadata.HoodieMetadataPayload.SECONDARY_INDEX_RECORD_KEY_SEPARATOR
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness.getSparkSqlConf

import org.apache.spark.SparkConf
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}

import scala.collection.JavaConverters._

/**
 * The metadata table indexes of a table with deletion vectors leave out the rows they delete, when an index is
 * initialized over the existing table and when compaction and clustering update it.
 */
class TestDeletionVectorMetadataIndexes extends SparkClientFunctionalTestHarness with DeletionVectorTables {

  private val recordIndex = Map(
    HoodieMetadataConfig.ENABLE.key -> "true",
    HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true")

  private val tableName = "dv_index_test"

  override def conf: SparkConf = conf(getSparkSqlConf)

  @BeforeEach
  def setUpFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  @AfterEach
  def clearFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
    spark.sql(s"drop table if exists $tableName")
  }

  /**
   * A compaction whose write client enables the record index initializes it over the existing table, as of the commit
   * that completed last, so it maps the rows the deletion vectors keep and not the rows they delete.
   */
  @Test
  def testRecordIndexInitializedByCompactionLeavesOutDeletedKeys(): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    enableDeletionVectors()
    val deletedKeys = deletePositions("a", commit, Set(1L, 4L))
    registerCommits()
    val client = writeClient(recordIndex ++ Map(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    val compaction = try {
      val instant = client.scheduleCompaction(HOption.empty()).get()
      client.compact(instant, true)
      instant
    } finally {
      client.close()
    }
    assertTrue(HoodieTestUtils.createMetaClient(storageConf(), basePath).getTableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX))
    assertEquals(Seq(commit.requestedTime), DeletionVectorTestTableFormat.resolvedInstants().asScala.distinct)
    assertEquals(compaction, baseFile("a").getCommitTime)
    assertEquals(expectedLocations(rows(0 until 20).map(_._1).filterNot(deletedKeys.contains)), recordIndexLocations(rows(0 until 20).map(_._1)))
  }

  /** Initializing the record index over the existing table leaves out the keys the deletion vectors delete. */
  @Test
  def testRecordIndexInitializationLeavesOutDeletedKeys(): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    enableDeletionVectors()
    val deletedKeys = deletePositions("b", commit, Set(0L, 3L, 9L))
    registerCommits()
    val schema = new TableSchemaResolver(HoodieTestUtils.createMetaClient(storageConf(), basePath)).getTableSchema(false)
    val client = writeClient(recordIndex ++ Map(HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schema.toString))
    try {
      SparkHoodieBackedTableMetadataWriter.create(storageConf(), client.getConfig, context()).close()
    } finally {
      client.close()
    }
    assertEquals(Seq(commit.requestedTime), DeletionVectorTestTableFormat.resolvedInstants().asScala.distinct)
    assertEquals(Seq("a", "b"), DeletionVectorTestTableFormat.resolvedPartitions().asScala.distinct.sorted)
    assertEquals(expectedLocations(rows(0 until 20).map(_._1).filterNot(deletedKeys.contains)), recordIndexLocations(rows(0 until 20).map(_._1)))
  }

  /**
   * A secondary index and an expression index created over the existing table leave out the rows the deletion vectors
   * delete, and compaction and clustering then index the base files they write, which have no deletion vector.
   */
  @Test
  def testSecondaryAndExpressionIndexesThroughCompactionAndClustering(): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert", recordIndex)
    enableDeletionVectors()
    // The rows with the smallest and the largest name of partition a
    val deletedKeys = deleteKeys("a", commit, Set("0", "9"))
    registerCommits()
    createTable()
    spark.sql(s"create index idx_name on $tableName (name)")
    spark.sql(s"create index idx_upper_name on $tableName using column_stats(name) options(expr='upper')")
    assertEquals(Seq(commit.requestedTime), DeletionVectorTestTableFormat.resolvedInstants().asScala.distinct)
    val liveRows = rows(0 until 20).filterNot(row => deletedKeys.contains(row._1))
    val expectedSecondaryKeys = liveRows.map(row => s"${row._2}$SECONDARY_INDEX_RECORD_KEY_SEPARATOR${row._1}").sorted
    assertEquals(expectedSecondaryKeys, secondaryIndexKeys())
    assertExpressionIndexOfLatestBaseFiles()

    val compactionClient = writeClient(recordIndex ++ Map(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    val compaction = try {
      val instant = compactionClient.scheduleCompaction(HOption.empty()).get()
      compactionClient.compact(instant, true)
      instant
    } finally {
      compactionClient.close()
    }
    registerCommits()
    assertEquals(compaction, baseFile("a").getCommitTime)
    assertEquals(expectedSecondaryKeys, secondaryIndexKeys())
    assertExpressionIndexOfLatestBaseFiles()

    val schema = new TableSchemaResolver(HoodieTestUtils.createMetaClient(storageConf(), basePath)).getTableSchema(false)
    val clusteringClient = writeClient(recordIndex ++ Map(
      HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schema.toString,
      HoodieClusteringConfig.PLAN_STRATEGY_SINGLE_GROUP_CLUSTERING_ENABLED.key -> "true"))
    val clustering = try {
      val instant = clusteringClient.scheduleClustering(HOption.empty()).get()
      clusteringClient.cluster(instant, true)
      instant
    } finally {
      clusteringClient.close()
    }
    Seq("a", "b").foreach(partition => assertEquals(clustering, baseFile(partition).getCommitTime))
    assertEquals(expectedSecondaryKeys, secondaryIndexKeys())
    assertExpressionIndexOfLatestBaseFiles()
  }

  /**
   * A delta commit that only deletes rows through a deletion vector adds no file, so its write stat has no path. The
   * commit completes and leaves the files, column stats, partition stats and expression indexes as they are.
   */
  @Test
  def testCommitWithoutNewFileKeepsFileIndexes(): Unit = {
    val fileIndexes = Map(
      HoodieMetadataConfig.ENABLE.key -> "true",
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true",
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key -> "true")
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert", fileIndexes)
    createTable()
    spark.sql(s"create index idx_upper_name on $tableName using column_stats(name) options(expr='upper')")
    spark.sql(s"create index idx_lower_name on $tableName using bloom_filters(name) options(expr='lower')")
    val metadataPartitions = HoodieTestUtils.createMetaClient(storageConf(), basePath).getTableConfig.getMetadataPartitions.asScala.toSet
    assertEquals(Set("files", "column_stats", "partition_stats", "expr_index_idx_upper_name", "expr_index_idx_lower_name"), metadataPartitions)
    val indexRecords = metadataRecords()

    val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
    val schema = new TableSchemaResolver(metaClient).getTableSchema(false)
    val client = writeClient(fileIndexes ++ Map(HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schema.toString))
    val deltaCommit = try {
      val instant = client.startCommit(HoodieTimeline.DELTA_COMMIT_ACTION)
      metaClient.reloadActiveTimeline().transitionRequestedToInflight(HoodieTimeline.DELTA_COMMIT_ACTION, instant)
      val stat = new HoodieDeltaWriteStat()
      stat.setPartitionPath("a")
      stat.setFileId(baseFile("a").getFileId)
      stat.setPrevCommit(commit.requestedTime)
      stat.setNumDeletes(2)
      assertTrue(client.commitStats(instant, Seq[HoodieWriteStat](stat).asJava, HOption.empty(), HoodieTimeline.DELTA_COMMIT_ACTION))
      instant
    } finally {
      client.close()
    }

    assertEquals(deltaCommit, registerCommits().lastInstant().get().requestedTime)
    assertEquals(deltaCommit, HoodieTestUtils.createMetaClient(storageConf(), HoodieTableMetadata.getMetadataTableBasePath(basePath))
      .getActiveTimeline.getDeltaCommitTimeline.filterCompletedInstants().lastInstant().get().requestedTime)
    assertEquals(indexRecords, metadataRecords())
    assertEquals(rows(0 until 20), readRows(spark.read.format("hudi").options(fileIndexes).load(basePath)))
  }

  /** The records of the metadata table, without the fields that name the commit and file that wrote them. */
  private def metadataRecords(): Seq[String] =
    spark.sql(s"select to_json(struct(key, type, filesystemMetadata, ColumnStatsMetadata, BloomFilterMetadata)) from hudi_metadata('$basePath')")
      .collect().map(_.getString(0)).toSeq.sorted

  /** Registers the table in the catalog, for the index statements. */
  private def createTable(): Unit = {
    spark.sql(s"create table $tableName using hudi location '$basePath'")
    spark.sql(s"set ${HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key} = ${classOf[InProcessLockProvider].getName}")
  }

  /** Deletes the rows with the given keys from the base file of a partition from the given commit on. */
  private def deleteKeys(partition: String, from: HoodieInstant, keys: Set[String]): Set[String] = {
    val file = baseFile(partition)
    val keysInFileOrder = spark.read.parquet(file.getPath).select("_hoodie_record_key").collect().map(_.getString(0))
    deletePositionsOf(file, from, keys.map(key => keysInFileOrder.indexOf(key).toLong))
  }

  /** The record index location, as (partition, file id), of each key, from the latest base files. */
  private def expectedLocations(keys: Seq[String]): Map[String, (String, String)] = {
    val fileIds = Seq("a", "b").map(partition => partition -> baseFile(partition).getFileId).toMap
    keys.map(key => key -> (if (key.toInt < 10) "a" else "b", fileIds(if (key.toInt < 10) "a" else "b"))).toMap
  }

  /** The location, as (partition, file id), the record index maps each of the keys to, for the keys it maps. */
  private def recordIndexLocations(keys: Seq[String]): Map[String, (String, String)] = {
    val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
    val metadata = new HoodieBackedTableMetadata(context(), metaClient.getStorage, HoodieMetadataConfig.newBuilder().enable(true).build(), basePath)
    try {
      HoodieDataUtils.dedupeAndCollectAsMap(metadata.readRecordIndexLocationsWithKeys(HoodieListData.eager(keys.asJava))).asScala
        .map { case (key, location) => key -> (location.getPartitionPath, location.getFileId) }.toMap
    } finally {
      metadata.close()
    }
  }

  private def secondaryIndexKeys(): Seq[String] =
    spark.sql(s"select key from hudi_metadata('$basePath') where type=${MetadataPartitionType.SECONDARY_INDEX.getRecordType}")
      .collect().map(_.getString(0)).toSeq.sorted

  /**
   * The expression index has the range of the upper-cased names of the rows the deletion vectors keep, for the latest
   * base file of each partition. The column stats index has the same records with the names as they are.
   */
  private def assertExpressionIndexOfLatestBaseFiles(): Unit = {
    val latest: Seq[HoodieBaseFile] = Seq("a", "b").map(baseFile)
    val ranges = spark.sql(
      s"""select ColumnStatsMetadata.fileName, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value
         |from hudi_metadata('$basePath')
         |where type=${MetadataPartitionType.COLUMN_STATS.getRecordType} and ColumnStatsMetadata.columnName='name'
         |and ColumnStatsMetadata.minValue.member6.value like 'NAME%'""".stripMargin)
      .collect().map(row => row.getString(0) -> (row.getString(1), row.getString(2))).toMap
    assertEquals(Map(latest(0).getFileName -> ("NAME-1", "NAME-8"), latest(1).getFileName -> ("NAME-10", "NAME-19")),
      ranges.filter { case (fileName, _) => latest.exists(_.getFileName == fileName) })
  }
}
