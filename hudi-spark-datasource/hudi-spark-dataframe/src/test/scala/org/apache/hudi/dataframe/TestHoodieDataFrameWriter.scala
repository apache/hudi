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

package org.apache.hudi.dataframe

import org.apache.hudi.{DataFrameWritePath, DataFrameWriteSpec, DataSourceWriteOptions, HoodieSparkSqlWriter, HoodieWriterUtils, SparkAdapterSupport}
import org.apache.hudi.callback.{HoodieClientInitCallback, HoodieWriteCommitCallback}
import org.apache.hudi.callback.common.HoodieWriteCommitCallbackMessage
import org.apache.hudi.client.{BaseHoodieClient, WriteStatus}
import org.apache.hudi.client.validator.{PreWriteValidator, SparkPreCommitValidator}
import org.apache.hudi.common.bloom.BloomFilter
import org.apache.hudi.common.config.{HoodieConfig, TypedProperties}
import org.apache.hudi.common.data.HoodieData
import org.apache.hudi.common.engine.{HoodieEngineContext, HoodieLocalEngineContext}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{HoodieCommitMetadata, HoodieDeltaWriteStat, HoodieFileFormat, HoodiePartitionMetadata, HoodieRecord, HoodieReplaceCommitMetadata, HoodieWriteStat, WriteOperationType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.table.timeline.{HoodieInstant, HoodieTimeline}
import org.apache.hudi.common.table.view.HoodieTableFileSystemView
import org.apache.hudi.common.util.{MarkerUtils, Option => HOption}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.core.io.storage.HoodieIOFactory
import org.apache.hudi.data.HoodieJavaRDD
import org.apache.hudi.exception.{HoodieDuplicateKeyException, HoodieEarlyConflictDetectionException, HoodieException, HoodieInsertException,
  HoodieNotSupportedException, HoodieValidationException, HoodieWriteConflictException}
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.io.HoodieWriteMergeHandle
import org.apache.hudi.io.storage.row.HoodieRowParquetWriteSupport
import org.apache.hudi.keygen.SimpleKeyGenerator
import org.apache.hudi.metadata.HoodieTableMetadataUtil
import org.apache.hudi.metrics.custom.CustomizableMetricsReporter
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.{HoodieSparkTable, HoodieTable}
import org.apache.hudi.table.action.HoodieWriteMetadata
import org.apache.hudi.table.action.ttl.strategy.PartitionTTLStrategy
import org.apache.hudi.table.marker.{WriteMarkers, WriteMarkersFactory}

import com.codahale.metrics.MetricRegistry
import org.apache.avro.generic.GenericRecord
import org.apache.hadoop.conf.Configuration
import org.apache.spark.{ListenerBusTestUtils, ShuffleFilesTestUtils, SparkException, TaskContext}
import org.apache.spark.metrics.source.HiveCatalogMetrics
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart, SparkListenerStageCompleted}
import org.apache.spark.sql.{functions, DataFrame, Dataset, Row, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.{SparkPlan, SparkPlanInfo, SparkStrategy}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.ui.{SparkListenerDriverAccumUpdates, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.hudi.command.MergeIntoKeyGenerator
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String
import org.junit.jupiter.api.{AfterAll, Assertions, BeforeAll, Disabled, Test, TestInstance}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

import java.nio.file.{Files, Path, Paths}
import java.util.Properties
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._

/**
 * End-to-end tests of the DataFrame write path through the Spark datasource:
 * insert then multiple upsert commits, read back with the regular Hudi datasource.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestHoodieDataFrameWriter {

  @TempDir
  var tempDir: Path = _

  private var spark: SparkSession = _

  private val schema = StructType(Seq(
    StructField("key", StringType, nullable = false),
    StructField("partition", StringType, nullable = false),
    StructField("ts", LongType, nullable = false),
    StructField("value", StringType, nullable = false)))

  @BeforeAll
  def setUp(): Unit = {
    // A stale hudi-spark-common on the classpath (e.g. reinstalled from another branch) cannot
    // reach this module, and every write below would silently exercise the RDD write path.
    Assertions.assertTrue(DataFrameWritePath.isAvailable,
      "hudi-spark-common on the test classpath does not resolve the DataFrame write path; "
        + "rebuild it from this branch")
    spark = SparkSession.builder()
      // A failed task runs once more, as on a cluster, so that a write task can fail once and succeed.
      .master("local[2, 2]")
      .appName("hoodie-dataframe-write-path-test")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  @AfterAll
  def tearDown(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  private def writeOptions(operation: String,
                           extraOpts: Map[String, String] = Map.empty): Map[String, String] = Map(
    "hoodie.table.name" -> "test_dataframe_table",
    DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true",
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.embed.timeline.server" -> "false",
    DataSourceWriteOptions.OPERATION.key -> operation) ++ extraOpts

  private def makeDf(rows: Seq[(String, String, Long, String)]) = {
    spark.createDataFrame(
      rows.map(r => Row(r._1, r._2, r._3, r._4)).asJava, schema)
  }

  private def writeHudi(rows: Seq[(String, String, Long, String)],
                        operation: String,
                        path: String,
                        extraOpts: Map[String, String] = Map.empty): Unit = {
    val options = writeOptions(operation, extraOpts)
    val expectedWrites = HoodieDataFrameWriter.writeCount(path) +
      (if (options(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key).toBoolean) 1 else 0)
    makeDf(rows).write.format("hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(path)
    Assertions.assertEquals(expectedWrites, HoodieDataFrameWriter.writeCount(path),
      "the write did not take the expected write path")
  }

  /**
   * Runs the same writes through the DataFrame write path and the RDD write path, asserts both
   * tables read back the same rows, and returns them.
   */
  private def writeOnBothPaths(name: String,
                               extraOpts: Map[String, String],
                               writes: Seq[(String, Seq[(String, String, Long, String)])]): Seq[(String, String, Long, String)] = {
    val snapshots = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"${name}_$enabled").toString
      val opts = extraOpts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writes.foreach { case (operation, rows) => writeHudi(rows, operation, path, opts) }
      spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).sorted.toSeq
    }
    Assertions.assertEquals(snapshots(1), snapshots.head)
    snapshots.head
  }

  private def readAsMap(path: String): Map[String, (Long, String, String)] = {
    spark.read.format("hudi").load(path)
      .select("key", "ts", "value", "_hoodie_record_key")
      .collect()
      .map(r => r.getString(0) -> (r.getLong(1), r.getString(2), r.getString(3)))
      .toMap
  }

  private def completedCommits(path: String): Int = {
    HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path)
      .build()
      .getActiveTimeline.getCommitsTimeline.filterCompletedInstants.countInstants()
  }

  @Test
  def testInsertAndMultipleUpsertsEndToEnd(): Unit = {
    val path = tempDir.resolve("test_table").toString

    // Commit 1: insert into two partitions.
    writeHudi(Seq(
      ("k1", "p1", 1L, "v1"),
      ("k2", "p1", 1L, "v2"),
      ("k3", "p2", 1L, "v3"),
      ("k4", "p2", 1L, "v4")), "insert", path)

    var result = readAsMap(path)
    Assertions.assertEquals(4, result.size)
    Assertions.assertEquals((1L, "v1", "k1"), result("k1"))
    Assertions.assertEquals((1L, "v3", "k3"), result("k3"))
    Assertions.assertEquals(1, completedCommits(path))

    // Commit 2: upsert updating existing keys, deduping within the batch by ordering value,
    // and inserting a new key.
    writeHudi(Seq(
      ("k2", "p1", 2L, "v2-updated"),
      ("k3", "p2", 5L, "v3-stale"),
      ("k3", "p2", 10L, "v3-updated"),
      ("k5", "p2", 2L, "v5")), "upsert", path)

    result = readAsMap(path)
    Assertions.assertEquals(5, result.size)
    Assertions.assertEquals((1L, "v1", "k1"), result("k1"))
    Assertions.assertEquals((2L, "v2-updated", "k2"), result("k2"))
    Assertions.assertEquals((10L, "v3-updated", "k3"), result("k3"))
    Assertions.assertEquals((1L, "v4", "k4"), result("k4"))
    Assertions.assertEquals((2L, "v5", "k5"), result("k5"))
    Assertions.assertEquals(2, completedCommits(path))

    // Commit 3: another upsert on top, updating the previously inserted key.
    writeHudi(Seq(
      ("k5", "p2", 3L, "v5-updated"),
      ("k1", "p1", 4L, "v1-updated")), "upsert", path)

    result = readAsMap(path)
    Assertions.assertEquals(5, result.size)
    Assertions.assertEquals((4L, "v1-updated", "k1"), result("k1"))
    Assertions.assertEquals((3L, "v5-updated", "k5"), result("k5"))
    Assertions.assertEquals((10L, "v3-updated", "k3"), result("k3"))
    Assertions.assertEquals(3, completedCommits(path))

    // Commit 4: read-modify-write round trip; the input carries Hudi meta columns which the
    // writer must drop and regenerate.
    spark.read.format("hudi").load(path)
      .filter(functions.col("key") === "k1")
      .withColumn("ts", functions.lit(100L))
      .withColumn("value", functions.lit("v1-roundtrip"))
      .write.format("hudi")
      .options(writeOptions("upsert"))
      .mode(SaveMode.Append)
      .save(path)

    result = readAsMap(path)
    Assertions.assertEquals(5, result.size)
    Assertions.assertEquals((100L, "v1-roundtrip", "k1"), result("k1"))
    Assertions.assertEquals((3L, "v5-updated", "k5"), result("k5"))
    Assertions.assertEquals(4, completedCommits(path))

    // No duplicate record keys across the table after the merges.
    val keys = spark.read.format("hudi").load(path).select("_hoodie_record_key").collect().map(_.getString(0))
    Assertions.assertEquals(keys.length, keys.distinct.length)
  }

  @Test
  def testInsertPaddingKeepsDuplicateKeysLikeLegacyPath(): Unit = {
    val snapshots = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_insert_dups_$enabled").toString
      val opts = Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writeHudi(Seq(("d1", "p1", 1L, "x1"), ("d2", "p1", 1L, "x2")), "insert", path, opts)
      writeHudi(Seq(("d1", "p1", 2L, "y1"), ("d3", "p1", 2L, "y3")), "insert", path, opts)
      spark.read.format("hudi").load(path).select("key", "ts", "value").collect()
        .map(r => (r.getString(0), r.getLong(1), r.getString(2))).sorted.toSeq
    }
    // Inserts allow duplicate keys by default, so the second d1 lands next to the first one
    // even when it pads the same small file group.
    Assertions.assertEquals(
      Seq(("d1", 1L, "x1"), ("d1", 2L, "y1"), ("d2", 1L, "x2"), ("d3", 2L, "y3")), snapshots.head)
    Assertions.assertEquals(snapshots(1), snapshots.head)
  }

  @Test
  def testInsertsPadExistingSmallFiles(): Unit = {
    val path = tempDir.resolve("test_table_padding").toString

    writeHudi(Seq(("s1", "p1", 1L, "x1"), ("s2", "p1", 1L, "x2")), "insert", path)
    writeHudi(Seq(("s3", "p1", 1L, "x3"), ("s4", "p1", 1L, "x4")), "insert", path)

    val snapshot = spark.read.format("hudi").load(path)
    Assertions.assertEquals(4, snapshot.count())
    // The second insert pads the small file group from the first commit instead of opening a
    // new one.
    val fileIds = snapshot.select("_hoodie_file_name").collect()
      .map(r => org.apache.hudi.common.fs.FSUtils.getFileId(r.getString(0))).distinct
    Assertions.assertEquals(1, fileIds.length)
    Assertions.assertEquals(2, completedCommits(path))
  }

  @Test
  def testUpsertWithRecordLevelIndexTagging(): Unit = {
    val path = tempDir.resolve("test_table_rli").toString
    val rliOpts = Map(
      "hoodie.metadata.record.index.enable" -> "true",
      "hoodie.index.type" -> "RECORD_INDEX")

    writeHudi(Seq(
      ("r1", "p1", 1L, "w1"),
      ("r2", "p1", 1L, "w2"),
      ("r3", "p2", 1L, "w3")), "insert", path, rliOpts)

    // The record index partition exists after the first commit, so the second write tags
    // through the point-lookup strategy.
    val metaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path)
      .build()
    Assertions.assertTrue(metaClient.getTableConfig.isMetadataPartitionAvailable(
      org.apache.hudi.metadata.MetadataPartitionType.RECORD_INDEX))

    writeHudi(Seq(
      ("r2", "p1", 5L, "w2-updated"),
      ("r4", "p2", 2L, "w4")), "upsert", path, rliOpts)

    val result = readAsMap(path)
    Assertions.assertEquals(4, result.size)
    Assertions.assertEquals((1L, "w1", "r1"), result("r1"))
    Assertions.assertEquals((5L, "w2-updated", "r2"), result("r2"))
    Assertions.assertEquals((1L, "w3", "r3"), result("r3"))
    Assertions.assertEquals((2L, "w4", "r4"), result("r4"))
    Assertions.assertEquals(2, completedCommits(path))

    val keys = spark.read.format("hudi").load(path).select("_hoodie_record_key").collect().map(_.getString(0))
    Assertions.assertEquals(keys.length, keys.distinct.length)
  }

  @Test
  def testRecordIndexTaggingIsALookupNodeOfThePlan(): Unit = {
    // The keys are looked up by a node of the tagged plan, over the plan of the keys, and the
    // located keys are not rows handed back to the plan from outside of it. The node reads the
    // entries of the index from their stored bytes.
    val indexes = Seq(
      "global" -> Map("hoodie.index.type" -> "RECORD_INDEX", "hoodie.metadata.record.index.enable" -> "true"),
      "partitioned" -> partitionedRecordIndex)
    indexes.foreach { case (name, indexOpts) =>
      val path = tempDir.resolve(s"test_table_lookup_node_$name").toString
      writeHudi(Seq(("r1", "p1", 1L, "w1"), ("r2", "p1", 1L, "w2"), ("r3", "p2", 1L, "w3")), "insert", path, indexOpts)
      val commands = new java.util.concurrent.ConcurrentLinkedQueue[SparkListenerSQLExecutionStart]()
      val stages = new java.util.concurrent.ConcurrentLinkedQueue[SparkListenerStageCompleted]()
      val listener = new SparkListener {
        override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
          case start: SparkListenerSQLExecutionStart if start.sparkPlanInfo.nodeName == "Execute HoodieDataFrameWriteCommand" =>
            commands.add(start)
          case _ =>
        }

        override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = stages.add(stageCompleted)
      }
      spark.sparkContext.addSparkListener(listener)
      try {
        writeHudi(Seq(("r2", "p1", 5L, "w2-updated"), ("r4", "p2", 2L, "w4")), "upsert", path, indexOpts)
        ListenerBusTestUtils.waitUntilEmpty(spark.sparkContext)
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
      Assertions.assertEquals(1, commands.size, s"write commands of the upsert, $name index")
      def nodeNames(plan: SparkPlanInfo): Seq[String] = plan.nodeName +: plan.children.flatMap(nodeNames)
      val nodes = nodeNames(commands.peek().sparkPlanInfo)
      Assertions.assertEquals(1, nodes.count(_ == "RecordIndexLookup"), s"nodes of the tagged plan, $name index: $nodes")
      Assertions.assertFalse(nodes.exists(_.contains("ExistingRDD")), s"nodes of the tagged plan, $name index: $nodes")
      // One of the two keys of the upsert is in the index, and a lookup through the records of the
      // index decodes no entry. The metric is taken by its name from the stages of the write: the
      // node that runs is a copy of the node of the plan the command starts with.
      val decoded = stages.asScala.flatMap(_.stageInfo.accumulables.values)
        .filter(_.name.contains("number of index entries decoded")).flatMap(_.value).map(_.asInstanceOf[Long])
      Assertions.assertEquals(Seq(1L), decoded.toSeq, s"index entries decoded, $name index")
      Assertions.assertEquals(Map(
        "r1" -> (1L, "w1", "r1"), "r2" -> (5L, "w2-updated", "r2"), "r3" -> (1L, "w3", "r3"), "r4" -> (2L, "w4", "r4")),
        readAsMap(path), s"$name index")
    }
  }

  @Test
  def testShuffleStatsProfilerEndToEnd(): Unit = {
    val path = tempDir.resolve("test_table_shuffle_stats").toString
    val extra = Map(
      HoodieDataFrameWriter.PROFILER -> HoodieDataFrameWriter.PROFILER_SHUFFLE_STATS,
      HoodieDataFrameWriter.SHUFFLE_INSERT_REDUCERS -> "4")

    writeHudi(Seq(
      ("h1", "p1", 1L, "y1"),
      ("h2", "p1", 1L, "y2"),
      ("h3", "p2", 1L, "y3"),
      ("h4", "p2", 1L, "y4")), "insert", path, extra)
    writeHudi(Seq(
      ("h2", "p1", 3L, "y2-updated"),
      ("h4", "p2", 3L, "y4-updated"),
      ("h5", "p2", 2L, "y5")), "upsert", path, extra)

    val result = readAsMap(path)
    Assertions.assertEquals(5, result.size)
    Assertions.assertEquals((1L, "y1", "h1"), result("h1"))
    Assertions.assertEquals((3L, "y2-updated", "h2"), result("h2"))
    Assertions.assertEquals((1L, "y3", "h3"), result("h3"))
    Assertions.assertEquals((3L, "y4-updated", "h4"), result("h4"))
    Assertions.assertEquals((2L, "y5", "h5"), result("h5"))
    Assertions.assertEquals(2, completedCommits(path))

    // The shuffle bytes land in commit metadata so later writes can calibrate bin sizes.
    val metaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path)
      .build()
    val lastInstant = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants().lastInstant().get()
    val commitMetadata = metaClient.getActiveTimeline.readCommitMetadata(lastInstant)
    Assertions.assertTrue(
      commitMetadata.getExtraMetadata.containsKey(HoodieDataFrameWriter.SHUFFLE_BYTES_METADATA_KEY))
    Assertions.assertTrue(
      commitMetadata.getExtraMetadata.get(HoodieDataFrameWriter.SHUFFLE_BYTES_METADATA_KEY).toLong > 0)

    val keys = spark.read.format("hudi").load(path).select("_hoodie_record_key").collect().map(_.getString(0))
    Assertions.assertEquals(keys.length, keys.distinct.length)
  }

  @Test
  def testComplexKeysWithHiveStylePartitioning(): Unit = {
    val path = tempDir.resolve("test_table_complex").toString
    val opts = writeOptions("insert", Map(
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key,partition",
      "hoodie.datasource.write.hive_style_partitioning" -> "true"))
    makeDf(Seq(("c1", "p1", 1L, "z1"), ("c2", "p2", 1L, "z2"))).write.format("hudi")
      .options(opts).mode(SaveMode.Append).save(path)
    makeDf(Seq(("c1", "p1", 5L, "z1-updated"))).write.format("hudi")
      .options(opts + (DataSourceWriteOptions.OPERATION.key -> "upsert")).mode(SaveMode.Append).save(path)

    val rows = spark.read.format("hudi").load(path)
      .select("_hoodie_record_key", "_hoodie_partition_path", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getString(2))).toSet
    Assertions.assertEquals(Set(
      ("key:c1,partition:p1", "partition=p1", "z1-updated"),
      ("key:c2,partition:p2", "partition=p2", "z2")), rows)
  }

  @Test
  def testTimestampKeyGeneratorPartitioning(): Unit = {
    val snapshots = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_timestamp_$enabled").toString
      val opts = writeOptions("insert", Map(
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled,
        "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "ts",
        "hoodie.keygen.timebased.timestamp.type" -> "UNIX_TIMESTAMP",
        "hoodie.keygen.timebased.output.dateformat" -> "yyyyMMdd",
        "hoodie.keygen.timebased.timezone" -> "UTC"))
      makeDf(Seq(("t1", "unused", 0L, "a"), ("t2", "unused", 86400L, "b"))).write.format("hudi")
        .options(opts).mode(SaveMode.Append).save(path)
      makeDf(Seq(("t1", "unused", 3600L, "a-updated"))).write.format("hudi")
        .options(opts + (DataSourceWriteOptions.OPERATION.key -> "upsert")).mode(SaveMode.Append).save(path)
      spark.read.format("hudi").load(path)
        .select("key", "_hoodie_partition_path", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getString(2))).toSet
    }
    Assertions.assertEquals(Set(
      ("t1", "19700101", "a-updated"),
      ("t2", "19700102", "b")), snapshots.head)
    Assertions.assertEquals(snapshots(1), snapshots.head)
  }

  @Test
  def testUpsertWithoutPrecombineUsesCommitTimeOrdering(): Unit = {
    val snapshots = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_no_precombine_$enabled").toString
      val opts = writeOptions("insert") - "hoodie.datasource.write.precombine.field" +
        (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      makeDf(Seq(("n1", "p1", 9L, "before"))).write.format("hudi")
        .options(opts).mode(SaveMode.Append).save(path)
      makeDf(Seq(("n1", "p1", 5L, "mid"), ("n2", "p1", 5L, "dup-a"), ("n2", "p1", 1L, "dup-b"), ("n1", "p1", 1L, "after")))
        .write.format("hudi")
        .options(opts + (DataSourceWriteOptions.OPERATION.key -> "upsert")).mode(SaveMode.Append).save(path)
      Assertions.assertEquals(2, completedCommits(path))
      readAsMap(path).map { case (key, (_, value, _)) => key -> value }
    }
    // With no ordering field, the row that comes last in the batch wins.
    Assertions.assertEquals(Map("n1" -> "after", "n2" -> "dup-b"), snapshots.head)
    Assertions.assertEquals(snapshots(1), snapshots.head)
  }

  @Test
  def testSecondWriteBackfillsOptionsFromTableConfig(): Unit = {
    val path = tempDir.resolve("test_table_backfill").toString
    writeHudi(Seq(("b1", "p1", 1L, "one"), ("b2", "p2", 1L, "two")), "insert", path)

    // Only the path, the flag, and the operation: everything else comes from the table config.
    makeDf(Seq(("b1", "p1", 9L, "one-updated"))).write.format("hudi")
      .option(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key, "true")
      .option(DataSourceWriteOptions.OPERATION.key, "upsert")
      .option("hoodie.embed.timeline.server", "false")
      .mode(SaveMode.Append)
      .save(path)

    val result = readAsMap(path)
    Assertions.assertEquals(2, result.size)
    Assertions.assertEquals((9L, "one-updated", "b1"), result("b1"))
    Assertions.assertEquals(2, completedCommits(path))
  }

  @Test
  def testGlobalSimpleIndexMovesRecordAcrossPartitions(): Unit = {
    val path = tempDir.resolve("test_table_global_move").toString
    writeHudi(Seq(("g1", "pA", 1L, "orig"), ("g2", "pA", 1L, "keep")), "insert", path,
      Map("hoodie.index.type" -> "GLOBAL_SIMPLE"))
    // Default update-partition-path for the global simple index is true: the key moves to pB.
    writeHudi(Seq(("g1", "pB", 5L, "moved")), "upsert", path, Map("hoodie.index.type" -> "GLOBAL_SIMPLE"))

    val rows = spark.read.format("hudi").load(path)
      .select("key", "_hoodie_partition_path", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getString(2))).toSet
    Assertions.assertEquals(Set(("g1", "pB", "moved"), ("g2", "pA", "keep")), rows)
  }

  @Test
  def testGlobalSimpleIndexUpdatesOldPartitionWhenMigrationDisabled(): Unit = {
    val path = tempDir.resolve("test_table_global_stay").toString
    val extra = Map(
      "hoodie.index.type" -> "GLOBAL_SIMPLE",
      "hoodie.simple.index.update.partition.path" -> "false")
    writeHudi(Seq(("s1", "pA", 1L, "orig")), "insert", path, extra)
    writeHudi(Seq(("s1", "pB", 5L, "updated")), "upsert", path, extra)

    val rows = spark.read.format("hudi").load(path)
      .select("key", "_hoodie_partition_path", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getString(2))).toSet
    Assertions.assertEquals(Set(("s1", "pA", "updated")), rows)
  }

  @Test
  def testSimpleIndexTaggingReadsOnlyTheRecordKeysOfTheLatestBaseFiles(): Unit = {
    // (case, options, the columns the tagging reads from the base files)
    val cases = Seq(
      ("simple_cow", Map("hoodie.index.type" -> "SIMPLE"), Set("_hoodie_record_key")),
      ("global_simple_mor", Map(
        "hoodie.index.type" -> "GLOBAL_SIMPLE",
        "hoodie.simple.index.update.partition.path" -> "false",
        "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
        "hoodie.compact.inline" -> "true",
        "hoodie.compact.inline.max.delta.commits" -> "1"), Set("_hoodie_record_key")),
      // A table without meta fields has the key generator derive the keys from the columns of its fields.
      ("simple_cow_without_meta_fields", Map("hoodie.index.type" -> "SIMPLE", "hoodie.populate.meta.fields" -> "false"),
        Set("key", "partition")))
    cases.foreach { case (name, opts, keyColumns) =>
      val path = tempDir.resolve(s"test_table_tagging_scan_$name").toString
      writeHudi(Seq(("t1", "p1", 1L, "a1"), ("t2", "p1", 1L, "b1"), ("t3", "p2", 1L, "c1"), ("t5", "p3", 1L, "e1")),
        "insert", path, opts)
      writeHudi(Seq(("t1", "p1", 2L, "a2"), ("t3", "p2", 2L, "c2")), "upsert", path, opts)
      val (latest, all) = baseFileNames(path)
      Assertions.assertTrue(latest.nonEmpty && all.size > latest.size, s"$name: latest base files $latest of $all")
      // The upsert below has no row in p3: a partition-local index has no key to look up there.
      val untouched = Files.list(Paths.get(path, "p3")).iterator().asScala.map(_.getFileName.toString).toSet
      val scanned = if (opts("hoodie.index.type") == "SIMPLE") latest -- untouched else latest
      Assertions.assertTrue(latest.exists(untouched.contains), s"$name: latest base files $latest, files of p3 $untouched")

      val recorder = new TableFileScanRecorder(path)
      HiveCatalogMetrics.reset()
      spark.experimental.extraStrategies = Seq(recorder)
      try {
        writeHudi(Seq(("t2", "p1", 3L, "b3"), ("t4", "p2", 3L, "d3")), "upsert", path, opts)
      } finally {
        spark.experimental.extraStrategies = Nil
      }
      Assertions.assertEquals((0L, Set((keyColumns, scanned))),
        (HiveCatalogMetrics.METRIC_FILES_DISCOVERED.getCount, recorder.scans.asScala.toSet),
        s"$name: files listed by Spark, and the data columns and files of the scans of the table's base files")
      Assertions.assertEquals(Map("t1" -> (2L, "a2"), "t2" -> (3L, "b3"), "t3" -> (2L, "c2"), "t4" -> (3L, "d3"), "t5" -> (1L, "e1")),
        spark.read.format("hudi").load(path).select("key", "ts", "value").collect()
          .map(r => r.getString(0) -> (r.getLong(1), r.getString(2))).toMap, name)
    }
  }

  @Test
  def testSimpleIndexesTagWhatTheOtherWritePathTags(): Unit = {
    val nonPartitioned = Map(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
    // k3 comes with another partition in the second upsert.
    val writes = Seq(
      "insert" -> Seq(("k1", "pA", 1L, "v1"), ("k2", "pA", 1L, "v1"), ("k3", "pA", 1L, "v1"), ("k4", "pB", 1L, "v1")),
      "upsert" -> Seq(("k1", "pA", 2L, "v2"), ("k4", "pB", 2L, "v2"), ("k5", "pB", 2L, "v2")),
      "upsert" -> Seq(("k1", "pA", 3L, "v3"), ("k3", "pB", 3L, "v3"), ("k6", "pA", 3L, "v3")),
      "upsert" -> Seq(("k1", "pA", 4L, "v4"), ("k2", "pA", 4L, "v4"), ("k5", "pB", 4L, "v4")))
    for (indexType <- Seq("SIMPLE", "GLOBAL_SIMPLE"); tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ"); partitioned <- Seq(true, false)) {
      val name = s"test_table_simple_parity_${indexType}_${tableType}_$partitioned"
      val compaction = if (tableType == "MERGE_ON_READ") {
        Map("hoodie.compact.inline" -> "true", "hoodie.compact.inline.max.delta.commits" -> "2")
      } else {
        Map.empty[String, String]
      }
      val opts = Map("hoodie.index.type" -> indexType, "hoodie.datasource.write.table.type" -> tableType) ++ compaction ++
        (if (partitioned) Map.empty else nonPartitioned)
      // Only a partition-local index on a partitioned table keeps a key once per partition.
      val expected = writes.flatMap(_._2).groupBy(r => if (partitioned && indexType == "SIMPLE") (r._1, r._2) else (r._1, ""))
        .values.map(_.maxBy(_._3)).toSeq.sorted
      Assertions.assertEquals(expected, writeOnBothPaths(name, opts, writes), name)
    }
  }

  @Test
  def testDeleteMarkerColumnDeletesRows(): Unit = {
    val path = tempDir.resolve("test_table_delete_marker").toString
    val deleteSchema = StructType(schema.fields :+ StructField("_hoodie_is_deleted", org.apache.spark.sql.types.BooleanType, nullable = false))
    def df(rows: Seq[(String, String, Long, String, Boolean)]) = spark.createDataFrame(
      rows.map(r => Row(r._1, r._2, r._3, r._4, r._5)).asJava, deleteSchema)

    df(Seq(("d1", "p1", 1L, "one", false), ("d2", "p1", 1L, "two", false)))
      .write.format("hudi").options(writeOptions("insert")).mode(SaveMode.Append).save(path)
    // d1 flagged for delete, d9 is a no-op delete of a missing key, d3 is a live insert.
    df(Seq(("d1", "p1", 2L, "gone", true), ("d9", "p1", 2L, "ghost", true), ("d3", "p1", 2L, "three", false)))
      .write.format("hudi").options(writeOptions("upsert")).mode(SaveMode.Append).save(path)

    val keys = spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSet
    Assertions.assertEquals(Set("d2", "d3"), keys)
    Assertions.assertEquals(2, completedCommits(path))
  }

  @Test
  def testDeleteBehindTheStoredRowLeavesItsRecordIndexEntry(): Unit = {
    val deleteSchema = StructType(schema.fields :+ StructField("_hoodie_is_deleted", org.apache.spark.sql.types.BooleanType, nullable = false))
    def df(rows: Seq[(String, String, Long, String, Boolean)]) = spark.createDataFrame(
      rows.map(r => Row(r._1, r._2, r._3, r._4, r._5)).asJava, deleteSchema)
    val indexOpts = Seq(
      Map("hoodie.index.type" -> "RECORD_LEVEL_INDEX",
        "hoodie.metadata.global.record.level.index.enable" -> "false",
        "hoodie.metadata.record.level.index.enable" -> "true"),
      Map("hoodie.index.type" -> "RECORD_INDEX",
        "hoodie.metadata.record.index.enable" -> "true"))
    for (opts <- indexOpts; enabled <- Seq("true", "false")) {
      val path = tempDir.resolve(s"test_table_delete_behind_${opts("hoodie.index.type")}_$enabled").toString
      val options = opts ++ Map(
        "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
        "hoodie.compact.inline" -> "false",
        "hoodie.embed.timeline.server" -> "true",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      df(Seq(("e1", "p1", 5L, "one", false), ("e2", "p1", 5L, "two", false), ("e3", "p1", 5L, "three", false)))
        .write.format("hudi").options(writeOptions("insert", options)).mode(SaveMode.Append).save(path)
      // The delete of e1 is behind the stored row, the one of e2 is ahead of it.
      df(Seq(("e1", "p1", 1L, "behind", true), ("e2", "p1", 9L, "ahead", true)))
        .write.format("hudi").options(writeOptions("upsert", options)).mode(SaveMode.Append).save(path)

      val keys = spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSet
      Assertions.assertEquals(Set("e1", "e3"), keys, s"rows with $options")
      def indexed: Long = spark.read.format("hudi").load(path + "/.hoodie/metadata")
        .where("recordIndexMetadata is not null").count()
      Assertions.assertEquals(2L, indexed, s"record index entries with $options")

      // A key that was deleted is written again, and gets its index entry back.
      df(Seq(("e2", "p1", 20L, "again", false)))
        .write.format("hudi").options(writeOptions("upsert", options)).mode(SaveMode.Append).save(path)
      Assertions.assertEquals(Set("e1", "e2", "e3"),
        spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSet, s"rows with $options")
      Assertions.assertEquals(3L, indexed, s"record index entries with $options")
    }
  }

  @Test
  def testInsertsIntoNewFilesGetSecondaryIndexEntries(): Unit = {
    val entries = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_secondary_index_$enabled").toString
      val options = Map(
        "hoodie.metadata.record.index.enable" -> "true",
        "hoodie.metadata.index.secondary.column" -> "value",
        "hoodie.parquet.small.file.limit" -> "0",
        "hoodie.embed.timeline.server" -> "true",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writeHudi(Seq(("s1", "p1", 1L, "a1"), ("s2", "p1", 1L, "a2")), "insert", path, options)
      // The index exists by now, so the entries of these rows come with the write.
      writeHudi(Seq(("s3", "p1", 2L, "a3")), "insert", path, options)
      writeHudi(Seq(("s4", "p2", 3L, "a4")), "upsert", path, options)

      spark.read.format("hudi").load(path + "/.hoodie/metadata")
        .where("SecondaryIndexMetadata is not null").select("key").collect().map(_.getString(0)).toSet
    }
    Assertions.assertEquals(entries(1), entries.head)
    Assertions.assertTrue(Set("a3$s3", "a4$s4").subsetOf(entries.head), s"secondary index entries: ${entries.head}")
  }

  @Test
  def testInsertedBaseFilesHaveTheParquetSchemaOfTheOtherWritePath(): Unit = {
    val fileInfos = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_parquet_schema_$enabled").toString
      writeHudi(Seq(("q1", "p1", 1L, "a1"), ("q2", "p1", 1L, "a2")), "insert", path,
        Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
      val baseFile = java.nio.file.Files.walk(java.nio.file.Paths.get(path, "p1")).iterator().asScala
        .map(_.toString).filter(_.endsWith(".parquet")).toSeq.head
      org.apache.hudi.parquet.io.ParquetBinaryCopyChecker.collectFileInfo(spark.sparkContext.hadoopConfiguration, baseFile)
    }
    // Same bloom filter type, and every field as optional or required in one file as in the other.
    Assertions.assertTrue(org.apache.hudi.parquet.io.ParquetBinaryCopyChecker.verifyFiles(fileInfos.asJava),
      s"parquet schemas differ: ${fileInfos.map(_.getSchema)}")
  }

  @Test
  def testDroppedPartitionColumnsStayOutOfTheDataFiles(): Unit = {
    val tables = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_drop_partition_columns_$enabled").toString
      val opts = Map(DataSourceWriteOptions.DROP_PARTITION_COLUMNS.key -> "true",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writeHudi(Seq(("d1", "p1", 1L, "a1"), ("d2", "p2", 1L, "a2")), "insert", path, opts)
      writeHudi(Seq(("d1", "p1", 2L, "b1"), ("d3", "p1", 2L, "a3")), "upsert", path, opts)
      val rows = spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).sorted.toSeq
      val fileColumns = java.nio.file.Files.walk(java.nio.file.Paths.get(path)).iterator().asScala
        .map(_.toString).filter(file => file.endsWith(".parquet") && !file.contains("/.hoodie/"))
        .map(file => spark.read.parquet(file).columns.toSeq).toSet
      (rows, fileColumns)
    }
    Assertions.assertEquals(tables(1), tables.head)
    Assertions.assertEquals(Seq(("d1", "p1", 2L, "b1"), ("d2", "p2", 1L, "a2"), ("d3", "p1", 2L, "a3")), tables.head._1)
    Assertions.assertTrue(tables.head._2.nonEmpty && tables.head._2.forall(!_.contains("partition")),
      s"data file columns: ${tables.head._2}")
  }

  @Test
  def testChangeDataOfACdcTableIsTheOneOfTheOtherWritePath(): Unit = {
    for (tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ"); loggingMode <- Seq("OP_KEY_ONLY", "DATA_BEFORE_AFTER")) {
      val changes = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_cdc_${tableType}_${loggingMode}_$enabled").toString
        val opts = Map(
          "hoodie.datasource.write.table.type" -> tableType,
          "hoodie.table.cdc.enabled" -> "true",
          "hoodie.table.cdc.supplemental.logging.mode" -> loggingMode,
          "hoodie.compact.inline" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writeHudi(Seq(("c1", "p1", 1L, "a1"), ("c2", "p1", 1L, "a2"), ("c3", "p2", 1L, "a3")), "insert", path, opts)
        writeHudi(Seq(("c1", "p1", 2L, "b1"), ("c4", "p1", 2L, "a4")), "upsert", path, opts)
        writeHudi(Seq(("c2", "p1", 3L, "x")), "delete", path, opts)
        spark.read.format("hudi")
          .option("hoodie.datasource.query.type", "incremental")
          .option("hoodie.datasource.query.incremental.format", "cdc")
          .option("hoodie.datasource.read.begin.instanttime", "0")
          .load(path).select("op", "before", "after").collect()
          .map(r => (r.getString(0), r.getString(1), r.getString(2))).toSeq
      }
      def normalized(rows: Seq[(String, String, String)]): Seq[(String, String, String)] = {
        // The images carry the commit time and file name of the write that made them.
        def image(json: String): String = if (json == null) "" else {
          json.replaceAll("\"_hoodie_(commit_time|commit_seqno|file_name)\":\"[^\"]*\",?", "")
        }
        rows.map(r => (r._1, image(r._2), image(r._3))).sorted
      }
      Assertions.assertEquals(normalized(changes(1)), normalized(changes.head), s"$tableType, $loggingMode")
      Assertions.assertEquals(Seq("d", "i", "i", "i", "i", "u"), changes.head.map(_._1).sorted, s"$tableType, $loggingMode")
    }
  }

  @Test
  def testCustomDeleteMarkerDeletesWithASparkRecordMerger(): Unit = {
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val rows = writeOnBothPaths(s"test_table_custom_delete_marker_$tableType", Map(
        "hoodie.datasource.write.table.type" -> tableType,
        "hoodie.compact.inline" -> "false",
        "hoodie.write.record.merge.custom.implementation.classes" -> "org.apache.hudi.DefaultSparkRecordMerger",
        "hoodie.logfile.data.block.format" -> "parquet",
        "hoodie.payload.delete.field" -> "value",
        "hoodie.payload.delete.marker" -> "gone"),
        Seq(
          "insert" -> Seq(("m1", "p1", 1L, "a1"), ("m2", "p1", 1L, "a2")),
          // m1 is deleted, m9 has no record to delete, and m3 is new.
          "upsert" -> Seq(("m1", "p1", 2L, "gone"), ("m9", "p2", 2L, "gone"), ("m3", "p1", 2L, "a3"))))
      Assertions.assertEquals(Seq(("m2", "p1", 1L, "a2"), ("m3", "p1", 2L, "a3")), rows, tableType)
    }
  }

  @Test
  def testDeleteRowOfAPayloadWithItsOwnMarkerIsNotInserted(): Unit = {
    val dmsSchema = StructType(schema.fields :+ StructField("Op", StringType, nullable = false))
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val keys = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_dms_first_write_${tableType}_$enabled").toString
        val options = writeOptions("upsert", Map(
          "hoodie.datasource.write.table.type" -> tableType,
          "hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.AWSDmsAvroPayload",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
        val expectedWrites = HoodieDataFrameWriter.writeCount(path) + (if (enabled.toBoolean) 1 else 0)
        // The latest row of w2 deletes it, and the table has no record of w2 to delete.
        spark.createDataFrame(Seq(
          Row("w1", "p1", 1L, "a1", "I"), Row("w2", "p1", 1L, "a2", "I"), Row("w2", "p1", 2L, "a2", "D")).asJava, dmsSchema)
          .write.format("hudi").options(options).mode(SaveMode.Append).save(path)
        Assertions.assertEquals(expectedWrites, HoodieDataFrameWriter.writeCount(path), "the write did not take the expected write path")
        spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSeq
      }
      Assertions.assertEquals(keys(1), keys.head, tableType)
      Assertions.assertEquals(Seq("w1"), keys.head, tableType)
    }
  }

  @Test
  def testUpsertIntoABootstrappedTableWritesWhatTheOtherWritePathDoes(): Unit = {
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val snapshots = Seq("true", "false").map { enabled =>
        val source = tempDir.resolve(s"test_bootstrap_source_${tableType}_$enabled").toString
        val path = tempDir.resolve(s"test_table_bootstrap_${tableType}_$enabled").toString
        makeDf(Seq(("t1", "p1", 1L, "a1"), ("t2", "p1", 1L, "a2"), ("t3", "p2", 1L, "a3")))
          .write.partitionBy("partition").parquet(source)
        val opts = Map(
          "hoodie.datasource.write.table.type" -> tableType,
          "hoodie.compact.inline" -> "false",
          "hoodie.datasource.write.hive_style_partitioning" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        spark.emptyDataFrame.write.format("hudi")
          .options(writeOptions("bootstrap", opts + ("hoodie.bootstrap.base.path" -> source)))
          .mode(SaveMode.Overwrite).save(path)
        // t1 is updated in its bootstrapped file group, and t4 is new.
        writeHudi(Seq(("t1", "p1", 2L, "b1"), ("t4", "p2", 2L, "a4")), "upsert", path, opts)
        spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
          .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).sorted.toSeq
      }
      Assertions.assertEquals(snapshots(1), snapshots.head, tableType)
      Assertions.assertEquals(
        Seq(("t1", "p1", 2L, "b1"), ("t2", "p1", 1L, "a2"), ("t3", "p2", 1L, "a3"), ("t4", "p2", 2L, "a4")), snapshots.head, tableType)
    }
  }

  @Test
  def testEachInsertBucketGetsAFile(): Unit = {
    val path = tempDir.resolve("test_table_insert_buckets").toString
    val rows = (1 to 40).map(i => (s"b$i", "p1", 1L, s"v$i"))
    // One write task takes every bucket, and each bucket still gets a file of its own.
    writeHudi(rows, "insert", path, Map(
      "hoodie.datasource.write.dataframe.insert.buckets" -> "4",
      "hoodie.datasource.write.dataframe.write.tasks" -> "1"))
    val baseFiles = java.nio.file.Files.list(java.nio.file.Paths.get(path, "p1")).iterator().asScala
      .map(_.getFileName.toString).filter(_.endsWith(".parquet")).toSeq
    Assertions.assertEquals(4, baseFiles.size, s"base files: $baseFiles")
    Assertions.assertEquals(40L, spark.read.format("hudi").load(path).count())
  }

  /**
   * The write task (stage and partition) that wrote each file group in the last commit, from the
   * write token in the file name.
   */
  private def writeTaskByFileGroup(path: String): Map[String, String] = {
    val metaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path)
      .build()
    val timeline = metaClient.getActiveTimeline
    timeline.readCommitMetadata(timeline.getCommitsTimeline.filterCompletedInstants().lastInstant().get())
      .getWriteStats.asScala.map { stat =>
        val writeToken = FSUtils.getWriteTokenFromBaseFile(new StoragePath(stat.getPath).getName)
        stat.getFileId -> writeToken.split("-").take(2).mkString("-")
      }.toMap
  }

  @Test
  def testEachUpdatedFileGroupGetsAWriteTaskOfItsOwn(): Unit = {
    // More file groups than the local session's default parallelism and than the update
    // reducers the shuffle-stats profiler hashed buckets onto, so hashing could not keep them apart.
    val rows = (1 to 1000).map(i => (s"g$i", "p1", 1L, s"v$i"))
    Seq(HoodieDataFrameWriter.PROFILER_METADATA, HoodieDataFrameWriter.PROFILER_SHUFFLE_STATS).foreach { profiler =>
      val path = tempDir.resolve(s"test_table_task_per_file_group_$profiler").toString
      val opts = Map(HoodieDataFrameWriter.PROFILER -> profiler)
      writeHudi(rows, "insert", path, opts + (HoodieDataFrameWriter.INSERT_BUCKETS_PER_PARTITION -> "60"))
      val keyByFileGroup = spark.read.format("hudi").load(path).select("_hoodie_file_name", "key").collect()
        .map(r => FSUtils.getFileId(r.getString(0)) -> r.getString(1)).toMap
      Assertions.assertEquals(60, keyByFileGroup.size, profiler)

      // One update per file group.
      writeHudi(keyByFileGroup.values.toSeq.map(key => (key, "p1", 2L, "updated")), "upsert", path, opts)
      val taskByFileGroup = writeTaskByFileGroup(path)
      Assertions.assertEquals(keyByFileGroup.keySet, taskByFileGroup.keySet, profiler)
      Assertions.assertEquals(taskByFileGroup.size, taskByFileGroup.values.toSet.size,
        s"$profiler: file groups per write task: ${taskByFileGroup.groupBy(_._2).values.map(_.size).toSeq.sorted}")

      if (profiler == HoodieDataFrameWriter.PROFILER_METADATA) {
        // File groups whose updates share a reducer of the routing by file group still get a
        // write task each.
        writeHudi(keyByFileGroup.values.toSeq.map(key => (key, "p1", 3L, "shared")), "upsert", path,
          opts + (HoodieDataFrameWriter.FILE_GROUP_REDUCERS -> "1"))
        val sharedTaskByFileGroup = writeTaskByFileGroup(path)
        Assertions.assertEquals(keyByFileGroup.keySet, sharedTaskByFileGroup.keySet)
        Assertions.assertEquals(sharedTaskByFileGroup.size, sharedTaskByFileGroup.values.toSet.size,
          s"file groups per write task: ${sharedTaskByFileGroup.groupBy(_._2).values.map(_.size).toSeq.sorted}")
        Assertions.assertEquals(Set("shared"), spark.read.format("hudi").load(path)
          .filter(functions.col("key").isin(keyByFileGroup.values.toSeq: _*)).select("value").collect().map(_.getString(0)).toSet)

        // Capped, the file groups are dealt evenly across the write tasks.
        writeHudi(keyByFileGroup.values.toSeq.map(key => (key, "p1", 4L, "capped")), "upsert", path,
          opts + (HoodieDataFrameWriter.WRITE_TASKS -> "4"))
        val fileGroupsPerTask = writeTaskByFileGroup(path).groupBy(_._2).values.map(_.size)
        Assertions.assertEquals(Seq(15, 15, 15, 15), fileGroupsPerTask.toSeq, s"file groups per write task: $fileGroupsPerTask")
      }
      Assertions.assertEquals(1000L, spark.read.format("hudi").load(path).count(), profiler)
    }
  }

  @Test
  def testFileGroupReducersFollowTheLocatableFileGroups(): Unit = {
    val path = tempDir.resolve("test_table_file_group_reducers").toString
    val opts = Map("hoodie.index.type" -> "SIMPLE")
    val rows = (1 to 40).map(i => (s"k$i", "p1", 1L, s"v$i"))
    writeHudi(rows, "insert", path, opts + (HoodieDataFrameWriter.INSERT_BUCKETS_PER_PARTITION -> "4"))
    Assertions.assertEquals(4L, spark.read.format("hudi").load(path).select("_hoodie_file_name").distinct().count())

    val before = ShuffleFilesTestUtils.reducersByShuffle().keySet
    writeHudi(rows.map(row => (row._1, row._2, 2L, "updated")), "upsert", path, opts)
    val reducers = ShuffleFilesTestUtils.reducersByShuffle().filter(shuffle => !before.contains(shuffle._1)).values.toSet
    // The routing by file group has the most: eight for each of the four latest base files the
    // tagging joins against, and one for the inserts of each of its (at most two) map tasks.
    Assertions.assertTrue(reducers.nonEmpty && reducers.max > 32 && reducers.max <= 34,
      s"reducers of the shuffles of the upsert: $reducers")
    Assertions.assertEquals(Set("updated"), spark.read.format("hudi").load(path).select("value").collect().map(_.getString(0)).toSet)
  }

  @Test
  def testFileGroupReducers(): Unit = {
    // Eight per locatable file group, within the cost bound.
    Assertions.assertEquals(1, HoodieDataFrameWriter.fileGroupReducers(Some(0), 4))
    Assertions.assertEquals(480, HoodieDataFrameWriter.fileGroupReducers(Some(60), 4))
    Assertions.assertEquals(1 << 15, HoodieDataFrameWriter.fileGroupReducers(Some(1 << 20), 4))
    Assertions.assertEquals(1 << 13, HoodieDataFrameWriter.fileGroupReducers(Some(1 << 20), 1 << 12))
    // Unbounded file groups: 2^25 map task x reducer cells, between 2^12 and 2^15 reducers.
    Assertions.assertEquals(1 << 15, HoodieDataFrameWriter.fileGroupReducers(None, 1))
    Assertions.assertEquals(1 << 15, HoodieDataFrameWriter.fileGroupReducers(None, 1 << 10))
    Assertions.assertEquals(1 << 13, HoodieDataFrameWriter.fileGroupReducers(None, 1 << 12))
    Assertions.assertEquals(1 << 12, HoodieDataFrameWriter.fileGroupReducers(None, 1 << 20))
  }

  private val partitionedRecordIndex = Map(
    "hoodie.index.type" -> "RECORD_LEVEL_INDEX",
    "hoodie.metadata.global.record.level.index.enable" -> "false",
    "hoodie.metadata.record.level.index.enable" -> "true",
    "hoodie.compact.inline" -> "false")

  /**
   * An upsert that writes keys stored in p1 into both p1 and p2: a only in p1 with the p2 row newer,
   * c only in p1 with the p2 row older, and b stored in both partitions.
   */
  private val keysInTwoPartitionsOfOneUpsert = Seq(
    "insert" -> Seq(("a", "p1", 1L, "a1"), ("b", "p1", 1L, "b1"), ("b", "p2", 1L, "b2"), ("c", "p1", 1L, "c1")),
    "upsert" -> Seq(("a", "p1", 2L, "a1u"), ("a", "p2", 3L, "a2u"), ("b", "p1", 2L, "b1u"), ("b", "p2", 2L, "b2u"),
      ("c", "p1", 3L, "c1u"), ("c", "p2", 2L, "c2u")))

  @Test
  def testPartitionedRecordIndexKeepsAKeyOfEachPartitionApart(): Unit = {
    // The index maps a pair of partition path and record key to a location, so each row of the
    // upsert updates or inserts the record of its own partition.
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val path = tempDir.resolve(s"test_table_key_in_two_partitions_$tableType").toString
      val opts = partitionedRecordIndex + ("hoodie.datasource.write.table.type" -> tableType)
      keysInTwoPartitionsOfOneUpsert.foreach { case (operation, rows) => writeHudi(rows, operation, path, opts) }
      val rows = spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).sorted.toSeq
      Assertions.assertEquals(keysInTwoPartitionsOfOneUpsert(1)._2.sorted, rows, tableType)
    }
  }

  @Disabled("The record path joins the locations the partitioned record index finds back on the record key alone, "
    + "so a row of a key the batch also has in another partition is merged into that partition's record")
  @Test
  def testPartitionedRecordIndexKeepsAKeyOfEachPartitionApartOnBothPaths(): Unit = {
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      Assertions.assertEquals(keysInTwoPartitionsOfOneUpsert(1)._2.sorted,
        writeOnBothPaths(s"test_table_key_in_two_partitions_both_$tableType",
          partitionedRecordIndex + ("hoodie.datasource.write.table.type" -> tableType), keysInTwoPartitionsOfOneUpsert), tableType)
    }
  }

  @Test
  def testTaggedRowsAreReadOnceForTheirRouting(): Unit = {
    // The upfront combine ends the tagging in an exchange, whose reading stage runs once: in the
    // map stage that routes the tagged rows, and not again to count the inserts the plan sizes.
    val path = tempDir.resolve("test_table_tagged_rows_read_once").toString
    val initial = (0 until 40).map(i => (f"k$i%02d", s"p${i % 4}", 1L, "a"))
    writeHudi(initial, "insert", path)
    val upserts = (0 until 40 by 4).map(i => (f"k$i%02d", s"p${i % 4}", 2L, "b")) ++
      (40 until 50).map(i => (f"k$i%02d", s"p${i % 5}", 2L, "c"))
    val stagesReadingShuffle = new java.util.concurrent.ConcurrentHashMap[Int, Integer]()
    val listener = new SparkListener {
      override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit =
        stageCompleted.stageInfo.rddInfos.filter(_.name == "ShuffledRowRDD")
          .foreach(rdd => stagesReadingShuffle.merge(rdd.id, 1, (a: Integer, b: Integer) => Integer.valueOf(a + b)))
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      writeHudi(upserts, "upsert", path)
      ListenerBusTestUtils.waitUntilEmpty(spark.sparkContext)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    Assertions.assertFalse(stagesReadingShuffle.isEmpty, "no stage of the upsert read an exchange")
    Assertions.assertTrue(stagesReadingShuffle.values.asScala.forall(_ == 1),
      s"stages that read each exchange: $stagesReadingShuffle")
    val expected = (initial ++ upserts).groupBy(_._1).values.map(_.maxBy(_._3)).toSeq.sorted
    Assertions.assertEquals(expected, spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted)
  }

  @Test
  def testRowsStayInThePlanOfTheWriteFromTheirTaggingToTheWriteTasks(): Unit = {
    // A plan that is executed and wrapped into a frame again shows as an RDD of a SQL execution
    // in the stages that run it. The insert routes the rows of its source once, by the plan; the
    // upsert routes its tagged rows by file group first and its inserts once more.
    val path = tempDir.resolve("test_table_rows_stay_in_plan").toString
    val initial = (0 until 40).map(i => (f"k$i%02d", s"p${i % 4}", 1L, "a"))
    val upserts = (0 until 40 by 4).map(i => (f"k$i%02d", s"p${i % 4}", 2L, "b")) ++
      (40 until 50).map(i => (f"k$i%02d", s"p${i % 5}", 2L, "c"))
    val rddsOfStages = new java.util.concurrent.ConcurrentLinkedQueue[Seq[(String, Option[String])]]()
    // The shuffle records read by each stage that runs the nodes of the write tasks, in order.
    val shuffleRecordsOfWriteStages = new java.util.concurrent.ConcurrentLinkedQueue[(Int, Long)]()
    val writeNodes = Seq("RoutedRows", "RoutingBucket", "Sort")
    val listener = new SparkListener {
      override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
        val stage = stageCompleted.stageInfo
        rddsOfStages.add(stage.rddInfos.map(rdd => (rdd.name, rdd.scope.map(_.name))).toSeq)
        if (writeNodes.forall(node => stage.rddInfos.exists(_.scope.exists(_.name == node)))) {
          shuffleRecordsOfWriteStages.add((stage.stageId, stage.taskMetrics.shuffleReadMetrics.recordsRead))
        }
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      writeHudi(initial, "insert", path)
      writeHudi(upserts, "upsert", path)
      ListenerBusTestUtils.waitUntilEmpty(spark.sparkContext)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    val stages = rddsOfStages.asScala.toSeq
    Assertions.assertEquals(Seq.empty, stages.filter(_.exists(_._1 == "SQLExecutionRDD")),
      "stages that run a plan executed apart from the plan of the write")
    // The write tasks read the routed rows, each with its bucket, sorted, off the nodes of the plan.
    // Each write runs them in one stage, and its commit reads the write statuses they left in a
    // second stage of the same lineage, which reads no routed row again.
    val writeStages = stages.filter(stage => writeNodes.forall(node => stage.exists(_._2.contains(node))))
    Assertions.assertEquals(4, writeStages.size, s"stages of the writes: $stages")
    val shuffleRecords = shuffleRecordsOfWriteStages.asScala.toSeq.sortBy(_._1).map(_._2)
    Assertions.assertEquals(Seq(true, false, true, false), shuffleRecords.map(_ > 0),
      s"shuffle records read by the stages of the writes: $shuffleRecords")
    val expected = (initial ++ upserts).groupBy(_._1).values.map(_.maxBy(_._3)).toSeq.sorted
    Assertions.assertEquals(expected, spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted)
  }

  @Test
  def testWriteRunsAsACommandOfTheSqlPlan(): Unit = {
    // Routing and the write tasks run as jobs of one write command over the tagged plan, and the
    // command reports what the write tasks wrote as its metrics.
    val path = tempDir.resolve("test_table_write_command").toString
    val initial = (0 until 40).map(i => (f"k$i%02d", s"p${i % 4}", 1L, "a"))
    val upserts = (0 until 40 by 4).map(i => (f"k$i%02d", s"p${i % 4}", 2L, "b")) ++
      (40 until 50).map(i => (f"k$i%02d", s"p${i % 5}", 2L, "c"))
    writeHudi(initial, "insert", path)
    val commands = new java.util.concurrent.ConcurrentLinkedQueue[SparkListenerSQLExecutionStart]()
    val driverMetrics = new java.util.concurrent.ConcurrentLinkedQueue[SparkListenerDriverAccumUpdates]()
    // The SQL executions of the jobs that have a stage reading the routed rows, by job.
    val executionsOfWriteJobs = new java.util.concurrent.ConcurrentHashMap[Int, String]()
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        if (jobStart.stageInfos.exists(_.rddInfos.exists(_.scope.exists(_.name == "RoutedRows")))) {
          executionsOfWriteJobs.put(jobStart.jobId, String.valueOf(jobStart.properties.getProperty("spark.sql.execution.id")))
        }
      }

      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart if start.sparkPlanInfo.nodeName == "Execute HoodieDataFrameWriteCommand" =>
          commands.add(start)
        case updates: SparkListenerDriverAccumUpdates => driverMetrics.add(updates)
        case _ =>
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      writeHudi(upserts, "upsert", path)
      ListenerBusTestUtils.waitUntilEmpty(spark.sparkContext)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    Assertions.assertEquals(1, commands.size, "write commands of the upsert")
    val command = commands.peek()
    Assertions.assertEquals(1, command.sparkPlanInfo.children.size, "the tagged plan under the write command")
    // The write tasks first run in the job the command starts for them.
    Assertions.assertFalse(executionsOfWriteJobs.isEmpty, "no job read the routed rows")
    Assertions.assertEquals(command.executionId.toString, executionsOfWriteJobs.asScala.minBy(_._1)._2,
      s"SQL executions of the jobs reading the routed rows: $executionsOfWriteJobs")
    val reported = driverMetrics.asScala.filter(_.executionId == command.executionId).flatMap(_.accumUpdates).toMap
    def metric(name: String): Long = reported(command.sparkPlanInfo.metrics.find(_.name == name).get.accumulatorId)
    Assertions.assertEquals(10L, metric("number of updated rows"))
    Assertions.assertEquals(10L, metric("number of inserted rows"))
    Assertions.assertTrue(metric("output size in bytes") > 0L)
    val expected = (initial ++ upserts).groupBy(_._1).values.map(_.maxBy(_._3)).toSeq.sorted
    Assertions.assertEquals(expected, spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted)
  }

  @Test
  def testUpsertFromAThreadWithoutAnActiveSession(): Unit = {
    // The nodes the write puts over the plan of its rows take the session of the rows, which a
    // caller of the writer need not have made the active one of its thread.
    val path = tempDir.resolve("test_table_no_active_session").toString
    val initial = Seq(("k1", "p1", 1L, "a"), ("k2", "p1", 1L, "a"))
    val upserts = Seq(("k2", "p1", 2L, "b"), ("k3", "p2", 2L, "b"))
    writeHudi(initial, "insert", path)
    val frame = makeDf(upserts)
    val active = SparkSession.getActiveSession
    SparkSession.clearActiveSession()
    try {
      HoodieSparkSqlWriter.write(spark.sqlContext, SaveMode.Append, writeOptions("upsert") + ("path" -> path), frame)
    } finally {
      SparkSession.setActiveSession(active.orNull)
    }
    val expected = (initial ++ upserts).groupBy(_._1).values.map(_.maxBy(_._3)).toSeq.sorted
    Assertions.assertEquals(expected, spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted)
  }

  @Test
  def testRoutingPlansOnlyThePartitionsTheWriteTouches(): Unit = {
    val partitionedIndex = Map(
      "hoodie.index.type" -> "RECORD_LEVEL_INDEX",
      "hoodie.metadata.global.record.level.index.enable" -> "false",
      "hoodie.metadata.record.level.index.enable" -> "true")
    val globalIndex = Map(
      "hoodie.index.type" -> "RECORD_INDEX",
      "hoodie.metadata.record.index.enable" -> "true")
    val cases = Seq(
      ("partitioned_index", HoodieDataFrameWriter.PROFILER_METADATA, partitionedIndex),
      ("global_index", HoodieDataFrameWriter.PROFILER_METADATA, globalIndex),
      ("shuffle_stats", HoodieDataFrameWriter.PROFILER_SHUFFLE_STATS, partitionedIndex))
    val partitions = (0 until 24).map(i => f"p$i%02d")
    val initial = partitions.flatMap(p => Seq((s"$p-a", p, 1L, "v1"), (s"$p-b", p, 1L, "v1")))
    // Updates in three partitions, an insert that pads the small file group of one of them, and
    // inserts into a partition the table does not have yet.
    val upserts = Seq(
      ("p03-a", "p03", 2L, "v2"), ("p11-b", "p11", 2L, "v2"), ("p17-a", "p17", 2L, "v2"),
      ("p11-c", "p11", 2L, "v2"), ("pnew-a", "pnew", 2L, "v2"), ("pnew-b", "pnew", 2L, "v2"))
    cases.foreach { case (name, profiler, indexOpts) =>
      val path = tempDir.resolve(s"test_table_touched_partitions_$name").toString
      val opts = indexOpts + (HoodieDataFrameWriter.PROFILER -> profiler)
      writeHudi(initial, "insert", path, opts)
      val filesBefore = latestFileByFileGroup(path)
      Assertions.assertEquals(partitions.toSet, filesBefore.values.map(_._1).toSet, name)
      writeHudi(upserts, "upsert", path, opts)

      if (profiler == HoodieDataFrameWriter.PROFILER_METADATA) {
        val writeTaskByFile = writeTaskByFileGroup(path)
        // With streaming metadata writes a second stage reads the persisted write statuses, and a
        // file is written by whichever of the two stages computes its partition first. Both run
        // over the routed partitions, so each has the same number of tasks.
        val writeStages = writeTaskByFile.values.map(_.split("-")(1).toInt).toSet
        Assertions.assertEquals(writeTaskByFile.size, writeTaskByFile.values.map(_.split("-")(0)).toSet.size,
          s"$name: two file groups were written by one task")
        writeStages.foreach { stage =>
          val writeTasks = spark.sparkContext.statusTracker.getStageInfo(stage).get.numTasks
          // A write task of its own for each file group the write touches (p03, p17, and p11 whose
          // update joins the insert that pads it), and one insert reducer for the one new-file
          // bucket of pnew.
          Assertions.assertEquals(4, writeTasks, s"$name: $writeTasks write tasks")
        }
      }

      val expected = (initial ++ upserts).groupBy(_._1).values.map(_.maxBy(_._3)).toSeq.sorted
      val actual = spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted
      Assertions.assertEquals(expected, actual, name)

      // The insert into p11 pads its small file group and the new partition gets one file group;
      // only the touched file groups get a new file.
      val filesAfter = latestFileByFileGroup(path)
      val newFileGroups = filesAfter.keySet -- filesBefore.keySet
      Assertions.assertEquals(Set("pnew"), newFileGroups.map(filesAfter(_)._1), name)
      Assertions.assertEquals(1, newFileGroups.size, name)
      val rewritten = filesBefore.keys.filter(fileId => filesAfter(fileId) != filesBefore(fileId)).map(filesBefore(_)._1).toSet
      Assertions.assertEquals(Set("p03", "p11", "p17"), rewritten, name)
    }
  }

  @Test
  def testInsertsBeyondOneFileGetNewFileBucketsByTheirSize(): Unit = {
    // 100 records of the estimated size fill a base file, and the base file of the first commit
    // is already past that size, so no small file group takes the inserts.
    val sizing = Map(
      "hoodie.parquet.max.file.size" -> "10000",
      "hoodie.copyonwrite.record.size.estimate" -> "100",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
      "hoodie.compact.inline" -> "false")
    val initial = (0 until 20).map(i => (f"n$i%03d", "p0", 1L, "v1"))
    val upserts = (0 until 10).map(i => (f"n$i%03d", "p0", 2L, "v2")) ++ (0 until 450).map(i => (f"m$i%03d", "p0", 2L, "v2"))
    val expected = (initial ++ upserts).groupBy(_._1).values.map(_.maxBy(_._3)).toSeq.sorted
    Seq("COPY_ON_WRITE" -> Map.empty[String, String],
      "MERGE_ON_READ" -> Map("hoodie.merge.small.file.group.candidates.limit" -> "0")).foreach { case (tableType, padding) =>
      val name = s"test_table_insert_sizing_$tableType"
      val opts = sizing ++ padding + ("hoodie.datasource.write.table.type" -> tableType)
      Assertions.assertEquals(expected, writeOnBothPaths(name, opts, Seq("insert" -> initial, "upsert" -> upserts)), tableType)

      // The 450 inserts take ceil(450 * 100 / 10000) = 5 new-file buckets, each with a write task of its own.
      val path = tempDir.resolve(s"${name}_true").toString
      val newFileTasks = newFileWriteTasks(path)
      Assertions.assertEquals(450L, newFileTasks.values.sum, tableType)
      Assertions.assertEquals(5, newFileTasks.size, s"$tableType: inserts per write task $newFileTasks")

      // The count of inserts comes from the shuffle output of the tagging, not from reading the input again. The input
      // is read from an RDD, which the optimizer does not evaluate on its own as it does local rows.
      val evaluated = spark.sparkContext.longAccumulator
      val counted = functions.udf((value: String) => { evaluated.add(1); value }).asNondeterministic()
      val more = (0 until 450).map(i => Row(f"q$i%03d", "p0", 3L, "v3"))
      spark.createDataFrame(spark.sparkContext.parallelize(more), schema)
        .withColumn("value", counted(functions.col("value"))).write.format("hudi")
        .options(writeOptions("upsert", opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true")))
        .mode(SaveMode.Append).save(path)
      Assertions.assertEquals(450L, evaluated.sum, s"$tableType: input rows evaluated")
      Assertions.assertEquals(5, newFileWriteTasks(path).size, tableType)
      Assertions.assertEquals(expected.size + 450L, spark.read.format("hudi").load(path).count(), tableType)
    }
  }

  @Test
  def testPlainInsertsGetNewFileBucketsByTheirSize(): Unit = {
    // 100 records of the estimated size fill a base file. A plain insert reads its input in the
    // last stage before the routing, so its inserts are counted by a pass of their own.
    val sizing = Map(
      "hoodie.parquet.max.file.size" -> "10000",
      "hoodie.copyonwrite.record.size.estimate" -> "100")
    val nonPartitioned = Map(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
    // (name, key generator, rows, new-file buckets: ceil(450 / 100) = 5, and 3 * ceil(250 / 100) = 9)
    val cases = Seq(
      ("non_partitioned", nonPartitioned, (0 until 450).map(i => (f"n$i%03d", "p0", 1L, "v1")), 5),
      ("partitioned", Map.empty[String, String],
        Seq("p0", "p1", "p2").flatMap(p => (0 until 250).map(i => (f"$p-$i%03d", p, 1L, "v1"))), 9))
    val written = cases.map { case (name, keyGen, rows, _) =>
      val tableName = s"test_table_plain_insert_sizing_$name"
      Assertions.assertEquals(rows.sorted, writeOnBothPaths(tableName, sizing ++ keyGen, Seq("insert" -> rows)), name)
      val newFileTasks = newFileWriteTasks(tempDir.resolve(s"${tableName}_true").toString)
      Assertions.assertEquals(rows.size.toLong, newFileTasks.values.sum, name)
      val baseFiles = Seq("true", "false").map(enabled => latestFileByFileGroup(tempDir.resolve(s"${tableName}_$enabled").toString).size)
      (name, newFileTasks, baseFiles)
    }
    // Each new-file bucket gets a write task of its own.
    Assertions.assertEquals(cases.map(c => c._1 -> c._4), written.map(w => w._1 -> w._2.size),
      s"inserts per write task ${written.map(w => w._1 -> w._2)}")
    // A base file per bucket at least, and the handles of both paths roll files over on size.
    cases.zip(written).foreach { case ((name, _, _, buckets), (_, _, baseFiles)) =>
      Assertions.assertTrue(baseFiles.head >= buckets && baseFiles.head <= 2 * baseFiles(1),
        s"$name: base files on the DataFrame and the record path $baseFiles")
    }
  }

  @Test
  def testInsertsTakeTheFileGroupsOfTheRecordPath(): Unit = {
    // Each insert of a sized partition goes to the bucket the record path's partitioner picks for its key, so every
    // file group holds the same keys on both paths.
    val keys = (1 to 7).map(i => (s"k$i", "p1", 2L, "v2"))
    // A small file with room for 2 records of the estimated size, and a new file group for the rest.
    val fixedSize = Map("hoodie.copyonwrite.record.size.estimate" -> "1024", "hoodie.record.size.estimation.threshold" -> "1000000")
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val name = s"small_file_$tableType"
      val byPath = keysByFileGroupOnBothPaths(name, fixedSize + (DataSourceWriteOptions.TABLE_TYPE.key -> tableType)) { (path, opts) =>
        writeHudi(Seq(("k0", "p1", 1L, "v1")), "insert", path, opts)
        val (partition, fileName) = latestFileByFileGroup(path).values.head
        val maxFileSize = java.nio.file.Files.size(java.nio.file.Paths.get(path, partition, fileName)) + 2 * 1024 + 512
        writeHudi(keys, "insert", path, opts + ("hoodie.parquet.max.file.size" -> maxFileSize.toString))
      }
      Assertions.assertEquals(2, byPath.size, s"$name: $byPath")
      Assertions.assertTrue(byPath.exists(_._2.contains("k0")), s"$name: $byPath")
    }
    // New-file buckets of 2 records each and the last one with the rest: 4 buckets for 7 inserts, of which the record
    // path leaves the last one of a single record empty, as no key hashes past the weight of the first three; 3 for 6.
    val split = Map("hoodie.parquet.small.file.limit" -> "0", "hoodie.copyonwrite.insert.auto.split" -> "false",
      "hoodie.copyonwrite.insert.split.size" -> "2")
    val overwrite = (1 to 6).map(i => (s"b$i", "p1", 2L, "v2"))
    Seq(("insert", keys, 3), ("insert_overwrite", overwrite, 3)).foreach { case (operation, rows, fileGroups) =>
      val byPath = keysByFileGroupOnBothPaths(s"split_$operation", split) { (path, opts) =>
        writeHudi(Seq(("k0", "p1", 1L, "v1")), "insert", path, opts)
        writeHudi(rows, operation, path, opts)
      }
      val inserted = byPath.filterNot(_._2.contains("k0"))
      Assertions.assertEquals(fileGroups, inserted.size, s"$operation: $byPath")
    }
  }

  @Test
  def testInsertsWithCopiesOfAKeyTakeTheFileGroupsOfTheRecordPath(): Unit = {
    // The record path picks the bucket of an insert by the number of inserts of its partition, which counts the copies
    // of a key once. An insert counts its inserts by a pass of their own, and an upsert as it routes its rows by file
    // group: 300 keys of two copies each make ceil(300 / 40) = 8 new-file buckets on both paths, with the same keys.
    val copies = (0 until 300).flatMap(i => Seq((f"k$i%03d", "p1", 2L, "v2"), (f"k$i%03d", "p1", 3L, "v3")))
    val split = Map("hoodie.parquet.small.file.limit" -> "0", "hoodie.copyonwrite.insert.auto.split" -> "false",
      "hoodie.copyonwrite.insert.split.size" -> "40", "hoodie.combine.before.insert" -> "true")
    Seq("insert", "upsert").foreach { operation =>
      val byPath = keysByFileGroupOnBothPaths(s"copies_$operation", split) { (path, opts) =>
        writeHudi(Seq(("s0", "p1", 1L, "v1")), "insert", path, opts)
        writeHudi(copies, operation, path, opts)
      }
      val inserted = byPath.filterNot(_._2.contains("s0"))
      Assertions.assertEquals(8, inserted.size, s"$operation: $byPath")
      Assertions.assertEquals(300, inserted.map(_._2.size).sum, s"$operation: $byPath")
    }
  }

  /**
   * Runs `writes` on a table of the DataFrame write path and one of the RDD write path, asserts both
   * hold the same keys in each file group, and returns them by file group of the RDD path's table.
   */
  private def keysByFileGroupOnBothPaths(name: String, opts: Map[String, String])
                                        (writes: (String, Map[String, String]) => Unit): Seq[(String, Seq[String])] = {
    val byPath = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_record_path_buckets_${name}_$enabled").toString
      writes(path, opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
      spark.read.format("hudi").load(path).select("_hoodie_partition_path", "_hoodie_file_name", "key").collect()
        .groupBy(r => (r.getString(0), FSUtils.getFileId(r.getString(1)))).toSeq
        .map { case ((partition, _), rows) => (partition, rows.map(_.getString(2)).sorted.toSeq) }.sortBy(_.toString)
    }
    Assertions.assertEquals(byPath(1), byPath.head, s"$name: keys by file group on the DataFrame and the record path")
    byPath(1)
  }

  /** The number of records each write task (by its partition) of the last commit wrote into new file groups. */
  private def newFileWriteTasks(path: String): Map[String, Long] = {
    val metaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path)
      .build()
    val timeline = metaClient.getActiveTimeline
    timeline.readCommitMetadata(timeline.getCommitsTimeline.filterCompletedInstants().lastInstant().get())
      .getWriteStats.asScala
      .filter(_.getPrevCommit == org.apache.hudi.common.model.HoodieWriteStat.NULL_COMMIT)
      .groupBy(stat => FSUtils.getWriteTokenFromBaseFile(new StoragePath(stat.getPath).getName).split("-")(0))
      .map { case (task, stats) => task -> stats.map(_.getNumInserts).sum }
  }

  /** The partition and latest base file name of each file group of the table. */
  private def latestFileByFileGroup(path: String): Map[String, (String, String)] = {
    spark.read.format("hudi").load(path).select("_hoodie_partition_path", "_hoodie_file_name").distinct().collect()
      .map(r => FSUtils.getFileId(r.getString(1)) -> (r.getString(0), r.getString(1))).toMap
  }

  @Test
  def testInsertMergedByKeyAppliesDeleteMarkers(): Unit = {
    val deleteSchema = StructType(schema.fields :+ StructField("_hoodie_is_deleted", org.apache.spark.sql.types.BooleanType, nullable = false))
    def df(rows: Seq[(String, String, Long, String, Boolean)]) = spark.createDataFrame(
      rows.map(r => Row(r._1, r._2, r._3, r._4, r._5)).asJava, deleteSchema)
    Seq("true", "false").foreach { enabled =>
      val path = tempDir.resolve(s"test_table_insert_delete_marker_$enabled").toString
      val options = writeOptions("insert", Map(
        "hoodie.merge.allow.duplicate.on.inserts" -> "false",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
      df(Seq(("g1", "p1", 1L, "one", false), ("g2", "p1", 1L, "two", false)))
        .write.format("hudi").options(options).mode(SaveMode.Append).save(path)
      // The insert pads the small file of p1, where g1 is; in p2 the marker row has nothing to remove.
      df(Seq(("g1", "p1", 2L, "gone", true), ("g3", "p1", 2L, "three", false), ("g9", "p2", 2L, "ghost", true)))
        .write.format("hudi").options(options).mode(SaveMode.Append).save(path)
      val keys = spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSet
      Assertions.assertEquals(Set("g2", "g3"), keys, s"path enabled = $enabled")
    }
  }

  @Test
  def testUpdateOfAFileGroupUnderPendingClusteringFailsTheWrite(): Unit = {
    val failures = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_pending_clustering_$enabled").toString
      val options = Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writeHudi(Seq(("h1", "p1", 1L, "a1"), ("h2", "p1", 1L, "a2")), "upsert", path, options)
      val metaClient = HoodieTableMetaClient.builder()
        .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
        .setBasePath(path)
        .build()
      val client = org.apache.hudi.DataSourceUtils.createHoodieClient(
        new org.apache.spark.api.java.JavaSparkContext(spark.sparkContext),
        new org.apache.hudi.common.table.TableSchemaResolver(metaClient).getTableSchema(false).toString,
        path, "test_dataframe_table", Map(
          "hoodie.embed.timeline.server" -> "false",
          DataSourceWriteOptions.TABLE_TYPE.key -> "COPY_ON_WRITE").asJava)
      try {
        Assertions.assertTrue(client.scheduleClustering(org.apache.hudi.common.util.Option.empty()).isPresent,
          "no clustering was scheduled")
      } finally {
        client.close()
      }
      val failure = Assertions.assertThrows(classOf[Exception], () =>
        makeDf(Seq(("h1", "p1", 2L, "a2"))).write.format("hudi")
          .options(writeOptions("upsert", options)).mode(SaveMode.Append).save(path))
      // The write itself fails, with the clustering conflict as the cause of the upsert failure.
      val chain = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toSeq
      Assertions.assertTrue(chain.exists(t => t.isInstanceOf[org.apache.hudi.exception.HoodieUpsertException]
        && t.getCause.isInstanceOf[org.apache.hudi.exception.HoodieClusteringUpdateException]),
        s"path enabled = $enabled, unexpected failure: ${chain.map(_.getClass.getSimpleName)}")
      val deleteFailure = Assertions.assertThrows(classOf[Exception], () =>
        makeDf(Seq(("h2", "p1", 2L, "a2"))).write.format("hudi")
          .options(writeOptions("delete", options)).mode(SaveMode.Append).save(path))

      // A strategy that leaves the overlap to conflict resolution lets the update through, and the plan stays pending.
      writeHudi(Seq(("h1", "p1", 2L, "a2")), "upsert", path, options + (
        "hoodie.clustering.updates.strategy" -> "org.apache.hudi.client.clustering.update.strategy.SparkAllowUpdateStrategy"))
      Assertions.assertEquals(1, HoodieTableMetaClient.reload(metaClient).getActiveTimeline.filterPendingClusteringTimeline().countInstants(),
        s"path enabled = $enabled")
      Seq(failure, deleteFailure).map(f => (f.getClass, f.getMessage.replaceAll("\\d{17}", "<instant>")))
    }
    // The upsert and the delete fail as the write client's own upsert and delete do.
    Assertions.assertEquals(failures(1), failures.head)
  }

  @Test
  def testRecordIndexConfigFallsBackToGlobalTaggingWhenNotReady(): Unit = {
    val path = tempDir.resolve("test_table_rli_not_ready").toString
    writeHudi(Seq(("f1", "pA", 1L, "orig")), "insert", path)
    // The record index is configured but its metadata partition was never built; tagging keeps
    // global semantics (default update-partition-path for the record index is false).
    writeHudi(Seq(("f1", "pB", 5L, "updated")), "upsert", path, Map("hoodie.index.type" -> "RECORD_INDEX"))

    val rows = spark.read.format("hudi").load(path)
      .select("key", "_hoodie_partition_path", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getString(2))).toSet
    Assertions.assertEquals(Set(("f1", "pA", "updated")), rows)
  }

  @Test
  def testMergeOnReadInsertAndUpserts(): Unit = {
    val path = tempDir.resolve("test_table_mor").toString
    val mor = Map("hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
      "hoodie.logfile.data.block.format" -> "parquet")

    writeHudi(Seq(("m1", "p1", 1L, "one"), ("m2", "p1", 1L, "two"), ("m3", "p2", 1L, "three")),
      "insert", path, mor)
    writeHudi(Seq(("m2", "p1", 5L, "two-updated"), ("m4", "p2", 2L, "four")), "upsert", path, mor)
    writeHudi(Seq(("m2", "p1", 9L, "two-final")), "upsert", path, mor)

    val result = readAsMap(path)
    Assertions.assertEquals(4, result.size)
    Assertions.assertEquals((1L, "one", "m1"), result("m1"))
    Assertions.assertEquals((9L, "two-final", "m2"), result("m2"))
    Assertions.assertEquals((1L, "three", "m3"), result("m3"))
    Assertions.assertEquals((2L, "four", "m4"), result("m4"))

    val metaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path)
      .build()
    Assertions.assertEquals("MERGE_ON_READ", metaClient.getTableConfig.getTableType.name())
    Assertions.assertEquals(3,
      metaClient.getActiveTimeline.getDeltaCommitTimeline.filterCompletedInstants().countInstants())

    val keys = spark.read.format("hudi").load(path).select("_hoodie_record_key").collect().map(_.getString(0))
    Assertions.assertEquals(keys.length, keys.distinct.length)
  }

  @Test
  def testMergeOnReadInsertsPadSmallBaseFiles(): Unit = {
    val path = tempDir.resolve("test_table_mor_padding").toString
    val mor = Map("hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
      "hoodie.logfile.data.block.format" -> "parquet")

    writeHudi(Seq(("mp1", "p1", 1L, "a"), ("mp2", "p1", 1L, "b")), "insert", path, mor)
    writeHudi(Seq(("mp3", "p1", 1L, "c"), ("mp4", "p1", 1L, "d")), "insert", path, mor)

    val snapshot = spark.read.format("hudi").load(path)
    Assertions.assertEquals(4, snapshot.count())
    val fileIds = snapshot.select("_hoodie_file_name").collect()
      .map(r => org.apache.hudi.common.fs.FSUtils.getFileId(r.getString(0))).distinct
    Assertions.assertEquals(1, fileIds.length)
  }

  @Test
  def testMergeOnReadWithAvroLogBlocks(): Unit = {
    val rows = writeOnBothPaths("test_table_mor_avro_logs",
      Map("hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
        "hoodie.logfile.data.block.format" -> "avro",
        "hoodie.compact.inline" -> "false"),
      Seq(
        "insert" -> Seq(("m1", "p1", 1L, "a1"), ("m2", "p1", 1L, "a2"), ("m3", "p2", 1L, "a3")),
        "upsert" -> Seq(("m1", "p1", 2L, "b1"), ("m4", "p2", 2L, "b4")),
        "upsert" -> Seq(("m1", "p1", 1L, "stale"), ("m3", "p2", 3L, "c3"))))
    Assertions.assertEquals(
      Seq(("m1", "p1", 2L, "b1"), ("m2", "p1", 1L, "a2"), ("m3", "p2", 3L, "c3"), ("m4", "p2", 2L, "b4")), rows)
  }

  @Test
  def testCustomPayloadMergesThroughThePayload(): Unit = {
    // The payload keeps the stored row when the incoming one is older, on the ordering field
    // it reads from the record, whichever write path builds the record.
    val rows = writeOnBothPaths("test_table_custom_payload",
      Map("hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.EventTimeAvroPayload",
        "hoodie.combine.before.upsert" -> "false",
        "hoodie.combine.before.insert" -> "false"),
      Seq(
        "insert" -> Seq(("c1", "p1", 5L, "a1"), ("c2", "p1", 5L, "a2")),
        "upsert" -> Seq(("c1", "p1", 9L, "newer"), ("c2", "p1", 1L, "older"), ("c3", "p1", 1L, "a3"))))
    Assertions.assertEquals(
      Seq(("c1", "p1", 9L, "newer"), ("c2", "p1", 5L, "a2"), ("c3", "p1", 1L, "a3")), rows)
  }

  @ParameterizedTest
  @ValueSource(strings = Array("org.apache.hudi.io.HoodieWriteMergeHandle", "org.apache.hudi.io.FileGroupReaderBasedMergeHandle"))
  def testCommitTimeOrderingAppliesAnUpsertBehindTheStoredRowUnderTheWriteMergeHandle(mergeHandle: String): Unit = {
    // Under commit-time ordering the later write wins, whatever its value of the ordering field, also with an
    // engine-native merger of event-time ordering named in the options: on a table of version 8 or later the
    // merge mode picks the merger, and on one of version 6 the payload class.
    val overwriteWithLatest = Map("hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload")
    val eventTimeMerger = Map(HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> "org.apache.hudi.DefaultSparkRecordMerger")
    Seq(
      ("mode", Map("hoodie.write.record.merge.mode" -> "COMMIT_TIME_ORDERING"), true, true),
      // The RDD write path merges with the named merger under this merge handle, and keeps the stored row.
      ("mode_impl", Map("hoodie.write.record.merge.mode" -> "COMMIT_TIME_ORDERING") ++ eventTimeMerger, true,
        mergeHandle != classOf[HoodieWriteMergeHandle[_, _, _, _]].getName),
      // The column stats index of a table of version 6 keeps this path to Avro records unless a merger asks otherwise.
      ("v6_payload", TABLE_VERSION_SIX ++ overwriteWithLatest, false, true),
      ("v6_payload_impl", TABLE_VERSION_SIX ++ overwriteWithLatest ++ eventTimeMerger, true, true)
    ).foreach { case (name, opts, sparkRecords, rddPathAgrees) =>
      assertOrderingOnBothPaths(s"test_table_commit_time_${name}_${mergeHandle.split('.').last}",
        opts + ("hoodie.write.merge.handle.class" -> mergeHandle), sparkRecords,
        Seq(("o1", "p1", 1L, "behind"), ("o2", "p1", 9L, "ahead")), rddPathAgrees)
    }
  }

  @ParameterizedTest
  @ValueSource(strings = Array("org.apache.hudi.io.HoodieWriteMergeHandle", "org.apache.hudi.io.FileGroupReaderBasedMergeHandle"))
  def testEventTimeOrderingOfATableOfVersionSixFollowsItsPayloadClass(mergeHandle: String): Unit = {
    // The payload class of a table of version 6 orders by event time, so the upsert behind the stored row is not
    // applied, whichever merger the options name.
    val defaultPayload = TABLE_VERSION_SIX + ("hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.DefaultHoodieRecordPayload")
    Seq(
      ("v6_payload", defaultPayload, false),
      ("v6_payload_impl", defaultPayload + (HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> "org.apache.hudi.OverwriteWithLatestSparkRecordMerger"), true)
    ).foreach { case (name, opts, sparkRecords) =>
      assertOrderingOnBothPaths(s"test_table_event_time_${name}_${mergeHandle.split('.').last}",
        opts + ("hoodie.write.merge.handle.class" -> mergeHandle), sparkRecords,
        Seq(("o1", "p1", 5L, "a1"), ("o2", "p1", 9L, "ahead")))
    }
  }

  private val TABLE_VERSION_SIX = Map("hoodie.write.table.version" -> "6", "hoodie.write.auto.upgrade" -> "false")

  /**
   * Inserts two keys with ordering value 5, upserts one behind and one ahead of them, and asserts the rows each
   * write path leaves (the RDD write path only with `rddPathAgrees`), and with `sparkRecords` that the write tasks of
   * the DataFrame write path built no Avro record.
   */
  private def assertOrderingOnBothPaths(name: String,
                                        extraOpts: Map[String, String],
                                        sparkRecords: Boolean,
                                        expected: Seq[(String, String, Long, String)],
                                        rddPathAgrees: Boolean = true): Unit = {
    (if (rddPathAgrees) Seq(true, false) else Seq(true)).foreach { dataFrameWritePath =>
      val path = tempDir.resolve(s"${name}_$dataFrameWritePath").toString
      val opts = extraOpts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString)
      val avroRecordTasks = HoodieDataFrameWriter.avroRecordTaskCount(path)
      writeHudi(Seq(("o1", "p1", 5L, "a1"), ("o2", "p1", 5L, "a2")), "insert", path, opts)
      writeHudi(Seq(("o1", "p1", 1L, "behind"), ("o2", "p1", 9L, "ahead")), "upsert", path, opts)
      val rows = spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).sorted.toSeq
      Assertions.assertEquals(expected, rows, s"$name, DataFrame write path: $dataFrameWritePath")
      if (dataFrameWritePath && sparkRecords) {
        Assertions.assertEquals(avroRecordTasks, HoodieDataFrameWriter.avroRecordTaskCount(path), s"$name: a write task built Avro records")
      }
    }
  }

  @Test
  def testGlobalIndexMovesAKeyToAnotherPartitionUnderTheWriteMergeHandle(): Unit = {
    // The record of the key is deleted from the file group of the partition it leaves.
    val rows = writeOnBothPaths("test_table_global_move_write_merge_handle",
      Map("hoodie.index.type" -> "GLOBAL_SIMPLE",
        "hoodie.write.merge.handle.class" -> "org.apache.hudi.io.HoodieWriteMergeHandle"),
      Seq(
        "insert" -> Seq(("g1", "pA", 5L, "a1"), ("g2", "pA", 5L, "a2")),
        "upsert" -> Seq(("g1", "pB", 6L, "moved"))))
    Assertions.assertEquals(Seq(("g1", "pB", 6L, "moved"), ("g2", "pA", 5L, "a2")), rows)
  }

  @Test
  def testGlobalIndexMovesAKeyToAnotherPartitionUnderTheWriteMergeHandleWithAvroRecords(): Unit = {
    // The column stats index of a table of version 6 keeps the write to Avro records, and the record of the key is
    // deleted from the file group of the partition it leaves all the same.
    val name = "test_table_global_move_write_merge_handle_avro"
    val avroRecordTasks = HoodieDataFrameWriter.avroRecordTaskCount(tempDir.resolve(s"${name}_true").toString)
    val rows = writeOnBothPaths(name,
      TABLE_VERSION_SIX ++ Map("hoodie.index.type" -> "GLOBAL_SIMPLE",
        "hoodie.write.merge.handle.class" -> "org.apache.hudi.io.HoodieWriteMergeHandle"),
      Seq(
        "insert" -> Seq(("g1", "pA", 5L, "a1"), ("g2", "pA", 5L, "a2")),
        "upsert" -> Seq(("g1", "pB", 6L, "moved"))))
    Assertions.assertEquals(Seq(("g1", "pB", 6L, "moved"), ("g2", "pA", 5L, "a2")), rows)
    Assertions.assertTrue(HoodieDataFrameWriter.avroRecordTaskCount(tempDir.resolve(s"${name}_true").toString) > avroRecordTasks,
      "the write tasks built no Avro record")
  }

  @Test
  def testDeleteOperation(): Unit = {
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val rows = writeOnBothPaths(s"test_table_delete_$tableType",
        Map("hoodie.datasource.write.table.type" -> tableType, "hoodie.compact.inline" -> "false"),
        Seq(
          "insert" -> Seq(("k1", "p1", 1L, "a1"), ("k2", "p1", 1L, "a2"), ("k3", "p2", 1L, "a3")),
          // k9 does not exist, and k3 is deleted twice in the same batch.
          "delete" -> Seq(("k1", "p1", 2L, "x"), ("k3", "p2", 2L, "x"), ("k3", "p2", 3L, "x"), ("k9", "p1", 2L, "x")),
          "upsert" -> Seq(("k1", "p1", 5L, "back"))))
      Assertions.assertEquals(Seq(("k1", "p1", 5L, "back"), ("k2", "p1", 1L, "a2")), rows)
    }
  }

  @Test
  def testDeleteOperationDeletesWhateverTheOrderingValueOfTheRow(): Unit = {
    // Ordered by event time, a delete behind the stored row by the ordering value of its row deletes all the same:
    // the delete operation takes the keys of the rows alone.
    Seq(("COPY_ON_WRITE", "avro"), ("MERGE_ON_READ", "avro"), ("MERGE_ON_READ", "parquet")).foreach { case (tableType, logBlocks) =>
      val rows = writeOnBothPaths(s"test_table_delete_behind_${tableType}_$logBlocks",
        Map("hoodie.datasource.write.table.type" -> tableType, "hoodie.compact.inline" -> "false",
          "hoodie.logfile.data.block.format" -> logBlocks),
        Seq(
          "insert" -> Seq(("k1", "p1", 5L, "a1"), ("k2", "p1", 5L, "a2"), ("k3", "p1", 5L, "a3")),
          "delete" -> Seq(("k1", "p1", 2L, "x"), ("k2", "p1", 5L, "x"))))
      Assertions.assertEquals(Seq(("k3", "p1", 5L, "a3")), rows, s"$tableType, $logBlocks log blocks")
    }
  }

  @Test
  def testDeletePartitionDeletesThePartitionsOfTheRows(): Unit = {
    val rows = writeOnBothPaths("test_table_delete_partition", Map.empty, Seq(
      "insert" -> Seq(("k1", "p1", 1L, "a1"), ("k2", "p2", 1L, "a2"), ("k3", "p3", 1L, "a3")),
      // The rows only name partitions: their keys need not be in the table.
      "delete_partition" -> Seq(("x1", "p1", 2L, "x"), ("x2", "p3", 2L, "x"), ("x3", "p3", 2L, "x"))))
    Assertions.assertEquals(Seq(("k2", "p2", 1L, "a2")), rows)
  }

  @Test
  def testInsertOverwriteReplacesTouchedPartitions(): Unit = {
    val rows = writeOnBothPaths("test_table_insert_overwrite", Map.empty,
      Seq(
        "insert" -> Seq(("o1", "p1", 1L, "a1"), ("o2", "p1", 1L, "a2"), ("o3", "p2", 1L, "a3")),
        "insert_overwrite" -> Seq(("o4", "p1", 2L, "b4")),
        "upsert" -> Seq(("o3", "p2", 3L, "c3"))))
    Assertions.assertEquals(Seq(("o3", "p2", 3L, "c3"), ("o4", "p1", 2L, "b4")), rows)
  }

  @Test
  def testInsertOverwriteTableReplacesEveryPartition(): Unit = {
    val rows = writeOnBothPaths("test_table_insert_overwrite_table", Map.empty,
      Seq(
        "insert" -> Seq(("w1", "p1", 1L, "a1"), ("w2", "p2", 1L, "a2")),
        "insert_overwrite_table" -> Seq(("w3", "p3", 2L, "b3"))))
    Assertions.assertEquals(Seq(("w3", "p3", 2L, "b3")), rows)
  }

  @Test
  def testInsertDropsKeysTheTableAlreadyHas(): Unit = {
    val rows = writeOnBothPaths("test_table_insert_drop_dups",
      Map(DataSourceWriteOptions.INSERT_DUP_POLICY.key -> DataSourceWriteOptions.DROP_INSERT_DUP_POLICY),
      Seq(
        "insert" -> Seq(("n1", "p1", 1L, "a1"), ("n2", "p1", 1L, "a2")),
        // The rows of a key that repeats in the batch are all inserted.
        "insert" -> Seq(("n1", "p1", 2L, "dropped"), ("n3", "p1", 2L, "b3"), ("n4", "p1", 2L, "c4"), ("n4", "p1", 3L, "d4"))))
    Assertions.assertEquals(Seq(("n1", "p1", 1L, "a1"), ("n2", "p1", 1L, "a2"), ("n3", "p1", 2L, "b3"),
      ("n4", "p1", 2L, "c4"), ("n4", "p1", 3L, "d4")), rows)
  }

  @Test
  def testInsertFailsOnKeysTheTableAlreadyHas(): Unit = {
    assertInsertFailsOnBothPaths("test_table_insert_fail_dups", failPolicy,
      Seq(("f1", "p1", 1L, "a1")), Seq(("f1", "p1", 2L, "dup"), ("f2", "p1", 2L, "b2")), "f1", DuplicateExistingKey)
  }

  @Test
  def testInsertWithTheFailPolicyFailsOnKeysRepeatedInTheBatch(): Unit = {
    val setup = Seq(("b0", "p1", 1L, "s0"))
    // A non-global index keys a record by its record key and partition path.
    val simple = failPolicy + ("hoodie.index.type" -> "SIMPLE")
    assertInsertFailsOnBothPaths("test_table_fail_batch_dups_simple", simple, setup,
      Seq(("b1", "p1", 1L, "a1"), ("b2", "p2", 1L, "a2"), ("b1", "p1", 2L, "a3")), "b1", DuplicateIncomingKey)
    val acrossPartitions = writeOnBothPaths("test_table_fail_batch_dups_simple_across", simple,
      Seq("insert" -> Seq(("b1", "p1", 1L, "a1"), ("b1", "p2", 1L, "a2"))))
    Assertions.assertEquals(Seq(("b1", "p1", 1L, "a1"), ("b1", "p2", 1L, "a2")), acrossPartitions)
    // A global index keys it by its record key alone.
    assertInsertFailsOnBothPaths("test_table_fail_batch_dups_global", failPolicy + ("hoodie.index.type" -> "GLOBAL_SIMPLE"), setup,
      Seq(("b1", "p1", 1L, "a1"), ("b1", "p2", 1L, "a2")), "b1", DuplicateIncomingKey)
  }

  @Test
  def testInsertIntoATableOfANonNativeFormatFailsOnDuplicateKeysByDefault(): Unit = {
    val nonNative = Map("hoodie.table.format" -> NativeBackedTestTableFormat.NAME)
    assertInsertFailsOnBothPaths("test_table_non_native_batch_dups", nonNative, Seq(("d1", "p1", 1L, "a1")),
      Seq(("d2", "p1", 2L, "b1"), ("d3", "p1", 2L, "c1"), ("d2", "p1", 3L, "b2")), "d2", DuplicateIncomingKey)
    // Without a built record level index the table is not looked up.
    val existing = writeOnBothPaths("test_table_non_native_existing_key", nonNative,
      Seq("insert" -> Seq(("d1", "p1", 1L, "a1")), "insert" -> Seq(("d1", "p1", 2L, "a2"))))
    Assertions.assertEquals(Seq(("d1", "p1", 1L, "a1"), ("d1", "p1", 2L, "a2")), existing)
    // With a built one it is.
    assertInsertFailsOnBothPaths("test_table_non_native_record_index", nonNative ++ Map(
      "hoodie.metadata.record.index.enable" -> "true", "hoodie.index.type" -> "RECORD_INDEX"),
      Seq(("d1", "p1", 1L, "a1")), Seq(("d4", "p1", 2L, "e1"), ("d1", "p1", 2L, "a2")), "d1", DuplicateExistingKey)
    // A native table and an explicit policy keep the rows of a key that repeats in the batch.
    Seq("native" -> Map.empty[String, String],
      "none_policy" -> (nonNative + (DataSourceWriteOptions.INSERT_DUP_POLICY.key -> DataSourceWriteOptions.NONE_INSERT_DUP_POLICY)),
      "drop_policy" -> (nonNative + (DataSourceWriteOptions.INSERT_DUP_POLICY.key -> DataSourceWriteOptions.DROP_INSERT_DUP_POLICY)))
      .foreach { case (name, opts) =>
        val kept = writeOnBothPaths(s"test_table_batch_dups_kept_$name", opts,
          Seq("insert" -> Seq(("d1", "p1", 1L, "a1"), ("d1", "p1", 2L, "a2"))))
        Assertions.assertEquals(Seq(("d1", "p1", 1L, "a1"), ("d1", "p1", 2L, "a2")), kept, name)
      }
  }

  @Test
  def testCombiningBeforeTheInsertLiftsTheCheckOfTheBatch(): Unit = {
    val combine = Map("hoodie.combine.before.insert" -> "true")
    Seq("fail_policy" -> failPolicy, "non_native" -> Map("hoodie.table.format" -> NativeBackedTestTableFormat.NAME))
      .foreach { case (name, opts) =>
        val rows = writeOnBothPaths(s"test_table_combined_batch_dups_$name", opts ++ combine,
          Seq("insert" -> Seq(("c1", "p1", 1L, "a1"), ("c1", "p1", 2L, "a2"), ("c2", "p1", 1L, "b1"))))
        Assertions.assertEquals(Seq(("c1", "p1", 2L, "a2"), ("c2", "p1", 1L, "b1")), rows, name)
      }
    // The table is still looked up.
    assertInsertFailsOnBothPaths("test_table_combined_existing_key", failPolicy ++ combine, Seq(("c2", "p1", 1L, "b1")),
      Seq(("c3", "p1", 1L, "c1"), ("c3", "p1", 2L, "c2"), ("c2", "p1", 2L, "b2")), "c2", DuplicateExistingKey)
  }

  private val failPolicy = Map(DataSourceWriteOptions.INSERT_DUP_POLICY.key -> DataSourceWriteOptions.FAIL_INSERT_DUP_POLICY)

  private val DuplicateExistingKey = "The table already has a record with this key."

  private val DuplicateIncomingKey = "More than one inserted record has this key."

  /**
   * Inserts `setup` and then `rows` on both write paths, and asserts that the second insert fails the same way on
   * both, with an insert failure caused by a duplicate key failure on `duplicateKey`, and that the table keeps `setup`.
   */
  private def assertInsertFailsOnBothPaths(name: String,
                                           opts: Map[String, String],
                                           setup: Seq[(String, String, Long, String)],
                                           rows: Seq[(String, String, Long, String)],
                                           duplicateKey: String,
                                           detail: String): Unit = {
    val failures = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"${name}_$enabled").toString
      val pathOpts = opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writeHudi(setup, "insert", path, pathOpts)
      val expectedWrites = HoodieDataFrameWriter.writeCount(path) + (if (enabled.toBoolean) 1 else 0)
      val failure = Assertions.assertThrows(classOf[Exception], () =>
        makeDf(rows).write.format("hudi").options(writeOptions("insert", pathOpts)).mode(SaveMode.Append).save(path))
      Assertions.assertEquals(expectedWrites, HoodieDataFrameWriter.writeCount(path), "the write did not take the expected write path")
      val root = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toSeq.last
      Assertions.assertTrue(root.isInstanceOf[HoodieDuplicateKeyException], s"path enabled = $enabled, unexpected failure: $failure")
      Assertions.assertTrue(root.getMessage.startsWith(s"Duplicate key found for insert statement, key is: $duplicateKey. $detail"),
        root.getMessage)
      Assertions.assertEquals(setup.sorted, spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).sorted.toSeq)
      failure
    }
    def shape(failure: Throwable): (Class[_], String) = (failure.getClass, failure.getMessage.replaceAll("\\d{17}", "<instant>"))
    Assertions.assertTrue(failures.head.isInstanceOf[HoodieInsertException], failures.head.toString)
    Assertions.assertEquals(shape(failures(1)), shape(failures.head))
  }

  @Test
  def testUpsertCombinesOnStringOrderingField(): Unit = {
    // Two rows of a new key and two of an existing key in one batch: the row with the greater
    // ordering value wins, and it pads the small file group of the first commit.
    val rows = writeOnBothPaths("test_table_string_ordering",
      Map("hoodie.datasource.write.precombine.field" -> "value"),
      Seq(
        "insert" -> Seq(("s1", "p1", 1L, "a1")),
        "upsert" -> Seq(("s1", "p1", 1L, "a1_1"), ("s2", "p1", 1L, "a2"), ("s2", "p1", 1L, "a2_2"), ("s1", "p1", 1L, "a0"))))
    Assertions.assertEquals(Seq(("s1", "p1", 1L, "a1_1"), ("s2", "p1", 1L, "a2_2")), rows)
  }

  @Test
  def testPayloadClassCombinesRecordsOfAKey(): Unit = {
    // The payload class merges on its own terms, so the rows of a key are combined with the
    // table's record merger, for an existing key and for a new one.
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val rows = writeOnBothPaths(s"test_table_payload_combine_$tableType",
        Map("hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.PartialUpdateAvroPayload",
          "hoodie.datasource.write.table.type" -> tableType,
          "hoodie.compact.inline" -> "false"),
        Seq(
          "insert" -> Seq(("q1", "p1", 5L, "a1")),
          "upsert" -> Seq(("q1", "p1", 9L, "newer"), ("q1", "p1", 7L, "older"), ("q2", "p1", 3L, "x"), ("q2", "p1", 4L, "y"))))
      Assertions.assertEquals(Seq(("q1", "p1", 9L, "newer"), ("q2", "p1", 4L, "y")), rows)
    }
  }

  @Test
  def testWriteTasksThatRunAgainUnderARecordLevelIndex(): Unit = {
    // Without cached write statuses, each stage of the commit that reads them runs the write tasks
    // again. The record index has to name the file group the commit keeps for g3, which the last
    // upsert updates.
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val rows = writeOnBothPaths(s"test_table_write_tasks_run_again_$tableType",
        Map("hoodie.datasource.write.table.type" -> tableType,
          "hoodie.index.type" -> "GLOBAL_RECORD_LEVEL_INDEX",
          "hoodie.metadata.global.record.level.index.enable" -> "true",
          "hoodie.write.status.storage.level" -> "NONE",
          "hoodie.compact.inline" -> "false"),
        Seq(
          "insert" -> Seq(("g1", "p1", 1L, "a1"), ("g2", "p2", 1L, "a2")),
          "upsert" -> Seq(("g1", "p1", 2L, "b1"), ("g3", "p1", 2L, "b3")),
          "upsert" -> Seq(("g2", "p2", 3L, "c2"), ("g3", "p1", 3L, "c3"))))
      Assertions.assertEquals(Seq(("g1", "p1", 2L, "b1"), ("g2", "p2", 3L, "c2"), ("g3", "p1", 3L, "c3")), rows)
    }
  }

  @Test
  def testWriteTasksThatRunAgainOpenTheSameNewFileGroups(): Unit = {
    // Without cached write statuses the write tasks run again for each stage of the commit that
    // reads them. The record index has to name the file groups the commit keeps for the inserts
    // beyond one base file, which the last upsert updates.
    val inserts = (0 until 250).map(i => (f"r$i%03d", "p0", 2L, "b"))
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val name = s"test_table_write_tasks_reopen_new_files_$tableType"
      val rows = writeOnBothPaths(name,
        Map("hoodie.datasource.write.table.type" -> tableType,
          "hoodie.index.type" -> "GLOBAL_RECORD_LEVEL_INDEX",
          "hoodie.metadata.global.record.level.index.enable" -> "true",
          "hoodie.write.status.storage.level" -> "NONE",
          "hoodie.parquet.max.file.size" -> "10000",
          "hoodie.copyonwrite.record.size.estimate" -> "100",
          "hoodie.compact.inline" -> "false"),
        Seq(
          "insert" -> (0 until 20).map(i => (f"q$i%03d", "p0", 1L, "a")),
          "upsert" -> ((0 until 10).map(i => (f"q$i%03d", "p0", 2L, "b")) ++ inserts),
          "upsert" -> inserts.map { case (key, partition, _, _) => (key, partition, 3L, "c") }))
      val expected = (0 until 10).map(i => (f"q$i%03d", "p0", 2L, "b")) ++ (10 until 20).map(i => (f"q$i%03d", "p0", 1L, "a")) ++
        inserts.map { case (key, partition, _, _) => (key, partition, 3L, "c") }
      Assertions.assertEquals(expected.sorted, rows, tableType)
      // The file group of the first insert and the three the 250 inserts opened, one of which takes 109 keys for its
      // 100 records and rolls over into one more, on both paths.
      Assertions.assertEquals(Seq(5, 5), Seq("true", "false").map(enabled =>
        latestFileByFileGroup(tempDir.resolve(s"${name}_$enabled").toString).size), tableType)
    }
  }

  @Test
  def testPayloadClassUnderAGlobalIndexOfANonPartitionedTable(): Unit = {
    // No key can move to another partition, so the global index only locates the stored record
    // that the payload merges with in the write handle.
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val rows = writeOnBothPaths(s"test_table_global_index_payload_$tableType",
        Map("hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.PartialUpdateAvroPayload",
          "hoodie.datasource.write.table.type" -> tableType,
          DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
          "hoodie.index.type" -> "GLOBAL_RECORD_LEVEL_INDEX",
          "hoodie.metadata.global.record.level.index.enable" -> "true",
          "hoodie.compact.inline" -> "false"),
        Seq(
          "insert" -> Seq(("g1", "p1", 5L, "a1"), ("g2", "p1", 5L, "a2")),
          "upsert" -> Seq(("g1", "p2", 9L, "newer"), ("g2", "p2", 1L, "older"), ("g3", "p2", 3L, "x"), ("g3", "p2", 4L, "y"))))
      Assertions.assertEquals(Seq(("g1", "p2", 9L, "newer"), ("g2", "p1", 5L, "a2"), ("g3", "p2", 4L, "y")), rows)
    }
  }

  @Test
  def testNullOrderingValueFailsTheWrite(): Unit = {
    val nullableSchema = StructType(schema.map(_.copy(nullable = true)))
    val failures = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_null_ordering_$enabled").toString
      val df = spark.createDataFrame(Seq(Row("u1", "p1", null, "a1")).asJava, nullableSchema)
      val failure = Assertions.assertThrows(classOf[Exception], () =>
        df.write.format("hudi")
          .options(writeOptions("upsert", Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)))
          .mode(SaveMode.Append).save(path))
      var cause: Throwable = failure
      while (cause.getCause != null) {
        cause = cause.getCause
      }
      Assertions.assertTrue(cause.isInstanceOf[IllegalArgumentException], s"unexpected failure: $cause")
      Assertions.assertTrue(cause.getMessage.contains("Ordering field 'ts' has null value for record key 'u1'"),
        cause.getMessage)
      failure
    }
    // The failure of a write task is raised the same way on both paths.
    Assertions.assertEquals(failures(1).getClass, failures.head.getClass,
      s"failure on the path: ${failures.head}, failure on the record path: ${failures(1)}")
  }

  @Test
  def testNullOrderingValueIsWrittenWithASparkRecordMerger(): Unit = {
    val nullableSchema = StructType(schema.map(_.copy(nullable = true)))
    Seq("true", "false").foreach { enabled =>
      val path = tempDir.resolve(s"test_table_null_ordering_spark_$enabled").toString
      val options = writeOptions("upsert", Map(
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled,
        "hoodie.write.record.merge.custom.implementation.classes" -> "org.apache.hudi.DefaultSparkRecordMerger",
        "hoodie.logfile.data.block.format" -> "parquet"))
      spark.createDataFrame(Seq(Row("n1", "p1", null, "a1"), Row("n2", "p1", 2L, "a2")).asJava, nullableSchema)
        .write.format("hudi").options(options).mode(SaveMode.Append).save(path)
      val keys = spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSet
      Assertions.assertEquals(Set("n1", "n2"), keys)
    }
  }

  @Test
  def testVectorOfAnotherDimensionFailsTheWrite(): Unit = {
    val vectorSchema = StructType(Seq(
      StructField("key", StringType, nullable = false),
      StructField("embedding", org.apache.spark.sql.types.ArrayType(org.apache.spark.sql.types.FloatType, containsNull = false),
        nullable = false, new org.apache.spark.sql.types.MetadataBuilder().putString("hudi_type", "VECTOR(4)").build())))
    Seq("true", "false").foreach { enabled =>
      val path = tempDir.resolve(s"test_table_vector_dimension_$enabled").toString
      val df = spark.createDataFrame(Seq(Row("x1", Seq(1.0f, 2.0f))).asJava, vectorSchema)
      val failure = Assertions.assertThrows(classOf[Exception], () =>
        df.write.format("hudi")
          .option("hoodie.table.name", "test_vector_table")
          .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "key")
          .option("hoodie.datasource.write.precombine.field", "key")
          .option(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key, enabled)
          .mode(SaveMode.Append).save(path))
      val messages = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(t => String.valueOf(t.getMessage)).toSeq
      Assertions.assertTrue(messages.exists(_.contains("dimension mismatch")), s"unexpected failure: $messages")
    }
  }

  @Test
  def testNullVectorIsWritten(): Unit = {
    val vectorSchema = StructType(Seq(
      StructField("key", StringType, nullable = false),
      StructField("embedding", org.apache.spark.sql.types.ArrayType(org.apache.spark.sql.types.FloatType, containsNull = false),
        nullable = true, new org.apache.spark.sql.types.MetadataBuilder().putString("hudi_type", "VECTOR(2)").build())))
    // The size of a null array is null, as it is by default with ANSI mode on.
    spark.conf.set("spark.sql.legacy.sizeOfNull", "false")
    try {
      Seq("true", "false").foreach { enabled =>
        val path = tempDir.resolve(s"test_table_null_vector_$enabled").toString
        spark.createDataFrame(Seq(Row("y1", Seq(1.0f, 2.0f)), Row("y2", null)).asJava, vectorSchema)
          .write.format("hudi")
          .option("hoodie.table.name", "test_vector_table")
          .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "key")
          .option("hoodie.datasource.write.precombine.field", "key")
          .option(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key, enabled)
          .mode(SaveMode.Append).save(path)
        val keys = spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSet
        Assertions.assertEquals(Set("y1", "y2"), keys, s"path enabled = $enabled")
      }
    } finally {
      spark.conf.unset("spark.sql.legacy.sizeOfNull")
    }
  }

  @Test
  def testDatesBeforeTheCalendarSwitchAreWritten(): Unit = {
    val datedSchema = StructType(schema.fields ++ Seq(
      StructField("day", org.apache.spark.sql.types.DateType, nullable = true),
      StructField("moment", org.apache.spark.sql.types.TimestampType, nullable = true)))
    Seq("true", "false").foreach { enabled =>
      val path = tempDir.resolve(s"test_table_ancient_dates_$enabled").toString
      val rows = Seq(
        Row("c1", "p1", 1L, "old", java.sql.Date.valueOf("1500-01-01"), java.sql.Timestamp.valueOf("1000-01-01 00:00:00")),
        Row("c2", "p1", 1L, "new", java.sql.Date.valueOf("2020-01-01"), java.sql.Timestamp.valueOf("2020-01-01 00:00:00")))
      val options = writeOptions("upsert", Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
      spark.createDataFrame(rows.asJava, datedSchema).write.format("hudi").options(options).mode(SaveMode.Append).save(path)
      // The second write merges into the file that holds the old dates.
      spark.createDataFrame(rows.take(1).asJava, datedSchema).write.format("hudi").options(options).mode(SaveMode.Append).save(path)
      val keys = spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).toSet
      Assertions.assertEquals(Set("c1", "c2"), keys, s"path enabled = $enabled")
    }
  }

  @Test
  def testInputWithoutARequiredColumnFailsAsRecordsDo(): Unit = {
    val withoutValue = StructType(schema.fields.filterNot(_.name == "value"))
    val failures = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_missing_required_$enabled").toString
      val options = Map(
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled,
        "hoodie.datasource.write.reconcile.schema" -> "true")
      writeHudi(Seq(("m1", "p1", 1L, "a1")), "upsert", path, options)
      val failure = Assertions.assertThrows(classOf[Exception], () =>
        spark.createDataFrame(Seq(Row("m1", "p1", 2L)).asJava, withoutValue)
          .write.format("hudi").options(writeOptions("upsert", options)).mode(SaveMode.Append).save(path))
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(t => String.valueOf(t.getMessage)).toSeq
    }
    Assertions.assertTrue(failures.head.exists(_.contains("non-nullable")), s"unexpected failure: ${failures.head}")
    Assertions.assertTrue(failures(1).exists(_.contains("non-nullable")), s"unexpected failure of the other path: ${failures(1)}")
  }

  @Test
  def testMissingRecordKeyFieldFailsWithTheSameError(): Unit = {
    Seq("missing", "key,missing").foreach { recordKeyFields =>
      val messages = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_missing_key_${recordKeyFields.hashCode}_$enabled").toString
        val failure = Assertions.assertThrows(classOf[Exception], () =>
          makeDf(Seq(("e1", "p1", 1L, "a1"))).write.format("hudi")
            .options(writeOptions("insert", Map(
              DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled,
              DataSourceWriteOptions.RECORDKEY_FIELD.key -> recordKeyFields)))
            .mode(SaveMode.Append).save(path))
        var cause: Throwable = failure
        while (cause.getCause != null) {
          cause = cause.getCause
        }
        cause.getMessage
      }
      Assertions.assertTrue(messages.head.contains("missing"), messages.head)
      Assertions.assertEquals(messages(1), messages.head)
    }
  }

  @Test
  def testInputWithoutColumnsCommitsNothing(): Unit = {
    Seq("true", "false").foreach { enabled =>
      val path = tempDir.resolve(s"test_table_no_columns_$enabled").toString
      val opts = Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writeHudi(Seq(("g1", "p1", 1L, "a1")), "insert", path, opts)
      // A second commit, so the table has stored keys the upsert below could be checked against.
      writeHudi(Seq(("g1", "p1", 2L, "a1b")), "upsert", path, opts)
      spark.emptyDataFrame.write.format("hudi")
        .options(writeOptions("upsert", opts)).mode(SaveMode.Append).save(path)
      Assertions.assertEquals(3, completedCommits(path))
      Assertions.assertEquals(1L, spark.read.format("hudi").load(path).count())
    }
  }

  @Test
  def testGlobalIndexMovesAKeyOnlyWhenItsOrderingValueIsNotBehind(): Unit = {
    for (tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ");
         (indexType, moveKey) <- Seq("GLOBAL_SIMPLE" -> "hoodie.simple.index.update.partition.path",
           "GLOBAL_BLOOM" -> "hoodie.bloom.index.update.partition.path")) {
      val rows = writeOnBothPaths(s"test_table_global_move_ordering_${tableType}_$indexType",
        Map("hoodie.index.type" -> indexType,
          moveKey -> "true",
          "hoodie.datasource.write.table.type" -> tableType,
          "hoodie.compact.inline" -> "false"),
        Seq(
          "insert" -> Seq(("v1", "p1", 5L, "a1"), ("v2", "p1", 5L, "a2"), ("v3", "p1", 5L, "a3")),
          // v1 moves with a newer value, v2 would move with an older one, v3 moves on a tie.
          "upsert" -> Seq(("v1", "p2", 9L, "moved"), ("v2", "p2", 1L, "behind"), ("v3", "p2", 5L, "tie"))))
      Assertions.assertEquals(
        Seq(("v1", "p2", 9L, "moved"), ("v2", "p1", 5L, "a2"), ("v3", "p2", 5L, "tie")), rows)
    }
  }

  @Test
  def testMergeOnReadUpdatesOfASmallFileGroupAppendUnlessInsertsPadIt(): Unit = {
    Seq("true", "false").foreach { enabled =>
      val path = tempDir.resolve(s"test_table_mor_small_file_updates_$enabled").toString
      val opts = Map(
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled,
        "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
        "hoodie.compact.inline" -> "false")
      def lastCommitFiles(): Seq[String] = {
        val metaClient = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
          .setBasePath(path).build()
        val timeline = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
        timeline.readCommitMetadata(timeline.lastInstant().get()).getFileIdAndRelativePaths.values().asScala.toSeq
      }

      writeHudi(Seq(("y1", "p1", 1L, "a1"), ("y2", "p1", 1L, "a2")), "insert", path, opts)
      // Updates alone go to a log file of the small file group.
      writeHudi(Seq(("y1", "p1", 2L, "b1")), "upsert", path, opts)
      Assertions.assertTrue(lastCommitFiles().forall(_.contains(".log")), lastCommitFiles().mkString(","))
      // With an insert in the batch, the small file group is rewritten with both.
      writeHudi(Seq(("y2", "p1", 3L, "c2"), ("y3", "p1", 3L, "c3")), "upsert", path, opts)
      Assertions.assertTrue(lastCommitFiles().forall(_.endsWith(".parquet")), lastCommitFiles().mkString(","))
      Assertions.assertEquals(
        Seq(("y1", 2L, "b1"), ("y2", 3L, "c2"), ("y3", 3L, "c3")),
        spark.read.format("hudi").load(path).select("key", "ts", "value").collect()
          .map(r => (r.getString(0), r.getLong(1), r.getString(2))).sorted.toSeq)
    }
  }

  @Test
  def testPartialUpdatePayloadMergesFieldsAcrossTheRowsOfABatch(): Unit = {
    val partialSchema = StructType(Seq(
      StructField("key", StringType), StructField("partition", StringType), StructField("ts", LongType),
      StructField("rider", StringType), StructField("driver", StringType)))
    def frame(rows: Row*) = spark.createDataFrame(rows.asJava, partialSchema)
    for (tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ")) {
      val snapshots = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_partial_fields_${tableType}_$enabled").toString
        val opts = writeOptions("insert", Map(
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled,
          "hoodie.datasource.write.table.type" -> tableType,
          "hoodie.compact.inline" -> "false"))
        // The payload class and merge mode are given when the table is created and come from
        // the table afterwards.
        frame(Row("r1", "p1", 1L, "rider-0", "driver-0")).write.format("hudi")
          .options(opts ++ Map(
            "hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.PartialUpdateAvroPayload",
            "hoodie.write.record.merge.mode" -> "CUSTOM"))
          .mode(SaveMode.Append).save(path)
        frame(Row("r1", "p1", 4L, "rider-4", null), Row("r1", "p1", 6L, null, "driver-6"), Row("r1", "p1", 3L, null, null))
          .write.format("hudi")
          .options(opts + (DataSourceWriteOptions.OPERATION.key -> "upsert")).mode(SaveMode.Append).save(path)
        spark.read.format("hudi").load(path).select("key", "ts", "rider", "driver").collect()
          .map(r => (r.getString(0), r.getLong(1), r.getString(2), r.getString(3))).toSeq
      }
      Assertions.assertEquals(Seq(("r1", 6L, "rider-4", "driver-6")), snapshots.head)
      Assertions.assertEquals(snapshots(1), snapshots.head)
    }
  }

  @Test
  def testUpsertIntoNewTableBehavesAsInsert(): Unit = {
    val path = tempDir.resolve("test_table_upsert_first").toString
    writeHudi(Seq(("a1", "p1", 1L, "x1"), ("a2", "p2", 1L, "x2")), "upsert", path)

    val result = readAsMap(path)
    Assertions.assertEquals(2, result.size)
    Assertions.assertEquals((1L, "x1", "a1"), result("a1"))
    Assertions.assertEquals(1, completedCommits(path))
  }

  /**
   * Records the columns each planned scan of a Parquet source under `sourceDir` reads, the way
   * the file source strategy derives them from the projections and filters over the scan.
   */
  private class SourceScanRecorder(sourceDir: String) extends SparkStrategy {
    val readColumns = new java.util.concurrent.ConcurrentLinkedQueue[Set[String]]()

    override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
      plan match {
        case PhysicalOperation(projects, filters, relation: LogicalRelation) => relation.relation match {
          case fs: HadoopFsRelation if fs.location.rootPaths.exists(_.toString.contains(sourceDir)) =>
            readColumns.add((projects ++ filters).flatMap(_.references.map(_.name)).toSet)
          case _ =>
        }
        case _ =>
      }
      Nil
    }
  }

  /**
   * Records, for each planned Parquet scan of the files of the table at `tablePath`, the data
   * columns it reads and the names of the files it reads.
   */
  private class TableFileScanRecorder(tablePath: String) extends SparkStrategy {
    val scans = new java.util.concurrent.ConcurrentLinkedQueue[(Set[String], Set[String])]()

    override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
      plan match {
        case PhysicalOperation(projects, filters, relation: LogicalRelation) => relation.relation match {
          case fs: HadoopFsRelation if fs.fileFormat.getClass == classOf[ParquetFileFormat]
            && fs.location.rootPaths.exists(_.toString.contains(tablePath)) =>
            val referenced = (projects ++ filters).flatMap(_.references.map(_.name)).toSet
            scans.add((fs.dataSchema.fieldNames.toSet.intersect(referenced),
              fs.location.inputFiles.map(new StoragePath(_).getName).toSet))
          case _ =>
        }
        case _ =>
      }
      Nil
    }
  }

  /** The names of the latest base files of the table, and of all its base files. */
  private def baseFileNames(path: String): (Set[String], Set[String]) = {
    val all = Files.walk(Paths.get(path)).iterator().asScala
      .filter(file => file.getFileName.toString.endsWith(".parquet") && !file.toString.contains("/.hoodie"))
      .toSeq
    val metaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path)
      .build()
    val view = HoodieTableFileSystemView.fileListingBasedFileSystemView(new HoodieLocalEngineContext(metaClient.getStorageConf),
      metaClient, metaClient.getCommitsTimeline.filterCompletedInstants())
    try {
      val latest = all.map(file => Paths.get(path).relativize(file.getParent).toString).distinct
        .flatMap(partition => view.getLatestBaseFiles(partition).iterator().asScala.map(_.getFileName))
      (latest.toSet, all.map(_.getFileName.toString).toSet)
    } finally {
      view.close()
    }
  }

  private def writeFrame(df: DataFrame, path: String, options: Map[String, String]): Unit = {
    val expectedWrites = HoodieDataFrameWriter.writeCount(path) +
      (if (options(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key).toBoolean) 1 else 0)
    df.write.format("hudi").options(options).mode(SaveMode.Append).save(path)
    Assertions.assertEquals(expectedWrites, HoodieDataFrameWriter.writeCount(path),
      "the write did not take the expected write path")
  }

  @Test
  def testKeyOnlyPassOfARecordIndexReadsOnlyTheKeyColumnsOfTheInput(): Unit = {
    val path = tempDir.resolve("test_table_key_columns").toString
    val extraColumns = (0 until 21).map(i => f"c$i%02d")
    val wideSchema = StructType(schema.fields ++ extraColumns.map(StructField(_, StringType, nullable = false)))
    def wideSource(name: String, rows: Seq[(String, String, Long, String)]): DataFrame = {
      val sourcePath = tempDir.resolve(s"key_columns_source_$name").toString
      spark.createDataFrame(rows.map(r => Row((Seq(r._1, r._2, r._3, r._4) ++ extraColumns.map(_ + "_" + r._1)): _*)).asJava,
        wideSchema).write.parquet(sourcePath)
      spark.read.parquet(sourcePath)
    }
    val rliOpts = Map(
      "hoodie.metadata.record.index.enable" -> "true",
      "hoodie.index.type" -> "RECORD_INDEX")
    writeFrame(wideSource("insert", Seq(("w1", "p1", 1L, "a1"), ("w2", "p1", 1L, "a2"), ("w3", "p2", 1L, "a3"))),
      path, writeOptions("insert", rliOpts))

    val recorder = new SourceScanRecorder("key_columns_source_upsert")
    spark.experimental.extraStrategies = Seq(recorder)
    try {
      writeFrame(wideSource("upsert", Seq(("w2", "p1", 5L, "a2-updated"), ("w4", "p2", 2L, "a4"))),
        path, writeOptions("upsert", rliOpts))
    } finally {
      spark.experimental.extraStrategies = Nil
    }

    val scans = recorder.readColumns.asScala.toSet
    // The record index lookup reads the keys, the partition path the key generator also derives,
    // and the ordering field the upfront combine ranks by; the write reads every column.
    Assertions.assertTrue(scans.contains(Set("key", "partition", "ts")), s"scans of the input: $scans")
    Assertions.assertTrue(scans.contains(wideSchema.fieldNames.toSet), s"scans of the input: $scans")
    val result = readAsMap(path)
    Assertions.assertEquals(Map(
      "w1" -> (1L, "a1", "w1"), "w2" -> (5L, "a2-updated", "w2"), "w3" -> (1L, "a3", "w3"), "w4" -> (2L, "a4", "w4")), result)
  }

  @Test
  def testKeyGeneratorsReadingNestedAndSelectedColumnsWriteWhatTheOtherWritePathDoes(): Unit = {
    val nestedSchema = StructType(schema.fields ++ Seq(
      StructField("nested", StructType(Seq(
        StructField("id", StringType, nullable = false),
        StructField("region", StringType, nullable = false))), nullable = false),
      StructField("e1", StringType, nullable = false),
      StructField("e2", StringType, nullable = false)))
    def rows(values: (String, String, Long, String, String, String)*): Seq[Row] =
      values.map(v => Row(v._1, v._2, v._3, v._4, Row(v._5, v._6), "x", "y"))
    val first = rows(("k1", "p1", 1L, "v1", "n1", "east"), ("k2", "p1", 1L, "v2", "n2", "west"), ("k3", "p2", 1L, "v3", "n3", "east"))
    val second = rows(("k2", "p1", 5L, "v2-updated", "n2", "west"), ("k4", "p2", 2L, "v4", "n4", "west"))
    val rliOpts = Map(
      "hoodie.metadata.record.index.enable" -> "true",
      "hoodie.index.type" -> "RECORD_INDEX")
    val updated = Seq(("k1", "v1"), ("k2", "v2-updated"), ("k3", "v3"), ("k4", "v4"))
    // (name, write options, record key and partition path of k1 to k4)
    val cases: Seq[(String, Map[String, String], Seq[(String, String)])] = Seq(
      ("nested", rliOpts ++ Map(
        DataSourceWriteOptions.RECORDKEY_FIELD.key -> "nested.id",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "nested.region"),
        Seq(("n1", "east"), ("n2", "west"), ("n3", "east"), ("n4", "west"))),
      ("custom", rliOpts ++ Map(
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.CustomKeyGenerator",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "nested.region:simple,partition:simple"),
        Seq(("k1", "east/p1"), ("k2", "west/p1"), ("k3", "east/p2"), ("k4", "west/p2"))),
      ("timestamp", rliOpts ++ Map(
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
        DataSourceWriteOptions.RECORDKEY_FIELD.key -> "nested.id",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "ts",
        "hoodie.keygen.timebased.timestamp.type" -> "UNIX_TIMESTAMP",
        "hoodie.keygen.timebased.output.dateformat" -> "yyyyMMdd",
        "hoodie.keygen.timebased.timezone" -> "UTC"),
        Seq(("n1", "19700101"), ("n2", "19700101"), ("n3", "19700101"), ("n4", "19700101"))),
      ("complex", rliOpts ++ Map(
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.ComplexKeyGenerator",
        DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key,nested.id",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition,nested.region"),
        Seq(("key:k1,nested.id:n1", "p1/east"), ("key:k2,nested.id:n2", "p1/west"),
          ("key:k3,nested.id:n3", "p2/east"), ("key:k4,nested.id:n4", "p2/west"))),
      // A key generator of the user's reads a column the configuration does not name.
      ("user", rliOpts + (DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> classOf[KeyWithColumnE1KeyGenerator].getName),
        Seq(("k1@x", "p1"), ("k2@x", "p1"), ("k3@x", "p2"), ("k4@x", "p2"))))

    cases.foreach { case (name, opts, expectedKeys) =>
      val tables = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_key_inputs_${name}_$enabled").toString
        Seq("insert" -> first, "upsert" -> second).zipWithIndex.foreach { case ((operation, batch), i) =>
          val sourcePath = tempDir.resolve(s"key_inputs_source_${name}_${enabled}_$i").toString
          spark.createDataFrame(batch.asJava, nestedSchema).write.parquet(sourcePath)
          writeFrame(spark.read.parquet(sourcePath), path,
            writeOptions(operation, opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)))
        }
        // A partition column reads back from the partition path, which for `ts` is a formatted date.
        spark.read.format("hudi").load(path).select("_hoodie_record_key", "_hoodie_partition_path", "key", "value")
          .collect().map(r => (r.getString(0), r.getString(1), r.getString(2), r.getString(3))).sortBy(_._3).toSeq
      }
      val expected = expectedKeys.zip(updated).map { case ((recordKey, partitionPath), (key, value)) =>
        (recordKey, partitionPath, key, value)
      }
      Assertions.assertEquals(expected, tables.head, s"key generator case $name")
      Assertions.assertEquals(tables(1), tables.head, s"key generator case $name")
    }
  }

  @Test
  def testAutoGeneratedKeysWithANestedPartitionFieldWriteWhatTheOtherWritePathDoes(): Unit = {
    val nestedSchema = StructType(schema.fields :+
      StructField("nested", StructType(Seq(StructField("region", StringType, nullable = false))), nullable = false))
    val batches = Seq(
      Seq(Row("k1", "p1", 1L, "v1", Row("east")), Row("k2", "p1", 1L, "v2", Row("west"))),
      Seq(Row("k2", "p1", 5L, "v2-again", Row("west")), Row("k3", "p2", 2L, "v3", Row("east"))))
    val tables = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_auto_keys_nested_$enabled").toString
      batches.zipWithIndex.foreach { case (batch, i) =>
        val sourcePath = tempDir.resolve(s"auto_keys_source_${enabled}_$i").toString
        spark.createDataFrame(batch.asJava, nestedSchema).write.parquet(sourcePath)
        writeFrame(spark.read.parquet(sourcePath), path,
          writeOptions("insert", Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled,
            DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "nested.region")) - DataSourceWriteOptions.RECORDKEY_FIELD.key)
      }
      val written = spark.read.format("hudi").load(path).select("_hoodie_record_key", "_hoodie_partition_path", "key", "value")
        .collect().map(r => (r.getString(0), r.getString(1), r.getString(2), r.getString(3)))
      Assertions.assertEquals(written.length, written.map(_._1).distinct.length, "auto-generated record keys are unique")
      written.map(r => (r._2, r._3, r._4)).sorted.toSeq
    }
    Assertions.assertEquals(Seq(("east", "k1", "v1"), ("east", "k3", "v3"), ("west", "k2", "v2"), ("west", "k2", "v2-again")),
      tables.head)
    Assertions.assertEquals(tables(1), tables.head)
  }

  @Test
  def testWriteTheDataFrameWritePathDeclinesFailsWhenFallingBackIsDisabled(): Unit = {
    val path = tempDir.resolve("test_table_fallback_disabled").toString
    writeHudi(Seq(("f1", "p1", 1L, "a1")), "insert", path)
    val declinedUpsert = Map(HoodieWriteConfig.UPSERT_FAIL_ON_MULTIPLE_MATCHES.key -> "true")
    val noFallback = declinedUpsert + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key -> "false")
    val instantsBefore = completedAndPendingInstants(path)
    val failure = Assertions.assertThrows(classOf[HoodieNotSupportedException], () =>
      makeDf(Seq(("f1", "p1", 2L, "b1"))).write.format("hudi").options(writeOptions("upsert", noFallback))
        .mode(SaveMode.Append).save(path))
    Assertions.assertTrue(failure.getMessage.startsWith(DataFrameWritePath.FALLBACK_LOG_PREFIX), failure.getMessage)
    Assertions.assertTrue(failure.getMessage.contains(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key),
      failure.getMessage)
    Assertions.assertEquals(instantsBefore, completedAndPendingInstants(path), "the declined write started an instant")
    Assertions.assertEquals(Map("f1" -> (1L, "a1", "f1")), readAsMap(path))

    // By default the same write falls back to the RDD write path and succeeds.
    val writes = HoodieDataFrameWriter.writeCount(path)
    makeDf(Seq(("f1", "p1", 2L, "b1"))).write.format("hudi").options(writeOptions("upsert", declinedUpsert))
      .mode(SaveMode.Append).save(path)
    Assertions.assertEquals(writes, HoodieDataFrameWriter.writeCount(path), "the declined write took the DataFrame write path")
    Assertions.assertEquals(Map("f1" -> (2L, "b1", "f1")), readAsMap(path))
  }

  private def completedAndPendingInstants(path: String): Seq[String] =
    HoodieTableMetaClient.builder().setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(path).build().getActiveTimeline.getInstants.asScala.map(_.toString).toSeq

  @Test
  def testWritesOfFeaturesOfTheRecordWriteAreDeclined(): Unit = {
    val cowPath = tempDir.resolve("test_table_declined_cow").toString
    val morPath = tempDir.resolve("test_table_declined_mor").toString
    writeHudi(Seq(("d1", "p1", 1L, "a1")), "insert", cowPath)
    writeHudi(Seq(("d1", "p1", 1L, "a1")), "insert", morPath, Map(DataSourceWriteOptions.TABLE_TYPE.key -> "MERGE_ON_READ"))
    // A merge-on-read table of Vortex base files, which have no log block type of their own
    val vortexPath = tempDir.resolve("test_table_declined_vortex").toString
    writeHudi(Seq(("d1", "p1", 1L, "a1")), "insert", vortexPath, Map(DataSourceWriteOptions.TABLE_TYPE.key -> "MERGE_ON_READ"))
    val vortexMetaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)).setBasePath(vortexPath).build()
    val vortexFormat = new Properties()
    vortexFormat.setProperty(HoodieTableConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.VORTEX.name)
    HoodieTableConfig.update(vortexMetaClient.getStorage, vortexMetaClient.getMetaPath, vortexFormat)
    def reason(path: String,
               operation: WriteOperationType,
               opts: Map[String, String],
               prepped: Boolean = false,
               inputSchema: StructType = schema): Option[String] = {
      val metaClient = HoodieTableMetaClient.builder()
        .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)).setBasePath(path).build()
      val params = HoodieWriterUtils.parametersWithWriteDefaults(writeOptions(operation.value, opts))
      new HoodieDataFrameWriter().unsupportedReason(
        DataFrameWriteSpec(operation, params, metaClient, inputSchema, None, prepped, prepped, streaming = false))
    }
    def declined(what: String): Option[String] = Some(s"$what are not supported by it yet")
    val upsert = WriteOperationType.UPSERT
    val failOnMultipleMatches = Map(HoodieWriteConfig.UPSERT_FAIL_ON_MULTIPLE_MATCHES.key -> "true")
    val readsTarget = Map(HoodieWriteConfig.SPARK_SQL_MERGE_INTO_READS_TARGET_KEY -> "true")
    val updatesAsDeletesAndInserts = Map(HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "true")
    val preppedUpdate = Map(DataSourceWriteOptions.SPARK_SQL_WRITES_PREPPED_KEY -> "true")
    val movedRecordSchema = schema.add(MergeIntoKeyGenerator.MOVED_RECORD_FIELD, schema)
    val mergeIntoInserts = Map(HoodieSparkSqlWriter.SQL_MERGE_INTO_INSERTS.key -> "true",
      DataSourceWriteOptions.INSERT_DUP_POLICY.key -> DataSourceWriteOptions.DROP_INSERT_DUP_POLICY,
      "hoodie.index.type" -> "RECORD_INDEX")
    // (case, expected reason, reason)
    val cases: Seq[(String, Option[String], Option[String])] = Seq(
      ("plain upsert", None, reason(cowPath, upsert, Map.empty)),
      // The merge mode the write takes from the table, with which the write config asks for the log block type
      ("vortex base files, mor", declined("base file format VORTEX"),
        reason(vortexPath, upsert, Map(HoodieWriteConfig.RECORD_MERGE_MODE.key -> "EVENT_TIME_ORDERING"))),
      ("cardinality check", declined("upserts that fail when more than one row matches a stored record"),
        reason(cowPath, upsert, failOnMultipleMatches)),
      // The partitioned record level index locates a row in every partition that has its key.
      ("cardinality check, partitioned record level index", None,
        reason(cowPath, upsert, failOnMultipleMatches + ("hoodie.index.type" -> "RECORD_LEVEL_INDEX"))),
      ("cardinality check, prepped upsert", None, reason(cowPath, upsert, failOnMultipleMatches, prepped = true)),
      ("target read, mor", declined("MERGE INTO statements that read the target records of a merge-on-read table"),
        reason(morPath, upsert, readsTarget)),
      ("target read, cow", None, reason(cowPath, upsert, readsTarget)),
      ("updates as deletes and inserts, mor upsert", declined("updates written as deletes and inserts"),
        reason(morPath, upsert, updatesAsDeletesAndInserts)),
      ("updates as deletes and inserts, mor insert", declined("updates written as deletes and inserts"),
        reason(morPath, WriteOperationType.INSERT, updatesAsDeletesAndInserts)),
      ("updates as deletes and inserts, mor delete", declined("updates written as deletes and inserts"),
        reason(morPath, WriteOperationType.DELETE, updatesAsDeletesAndInserts)),
      ("updates as deletes and inserts, mor insert overwrite", None,
        reason(morPath, WriteOperationType.INSERT_OVERWRITE, updatesAsDeletesAndInserts)),
      ("updates as deletes and inserts, cow", None, reason(cowPath, upsert, updatesAsDeletesAndInserts)),
      ("prepped update moving records", declined("Spark SQL updates that move records across partitions"),
        reason(cowPath, upsert, preppedUpdate + (DataSourceWriteOptions.SPARK_SQL_WRITES_PREPPED_MOVES_RECORDS_KEY -> "true"),
          prepped = true)),
      ("prepped update", None, reason(cowPath, upsert, preppedUpdate, prepped = true)),
      ("moved record of a table without a record key",
        declined("MERGE INTO statements that move records of a table without a record key across partitions"),
        reason(cowPath, upsert, Map.empty, inputSchema = movedRecordSchema)),
      ("merge into inserts, mor", declined("MERGE INTO inserts checked against the record level index of a merge-on-read table"),
        reason(morPath, WriteOperationType.INSERT, mergeIntoInserts)),
      ("merge into inserts, cow", None, reason(cowPath, WriteOperationType.INSERT, mergeIntoInserts)),
      ("insert, mor", None, reason(morPath, WriteOperationType.INSERT, mergeIntoInserts - HoodieSparkSqlWriter.SQL_MERGE_INTO_INSERTS.key)))
    cases.foreach { case (name, expected, actual) => Assertions.assertEquals(expected, actual, name) }
  }

  @Test
  def testNullAndEmptyKeyFieldsGetTheKeysAndErrorsOfTheOtherWritePath(): Unit = {
    val nullableSchema = StructType(schema.map(_.copy(nullable = true)))
    val nonPartitioned = Map(
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "")
    def write(name: String, enabled: String, opts: Map[String, String], rows: Seq[Row]): String = {
      val path = tempDir.resolve(s"test_table_null_keys_${name}_$enabled").toString
      writeFrame(spark.createDataFrame(rows.asJava, nullableSchema), path,
        writeOptions("insert", opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)))
      path
    }
    // A key field of a composite key that is null or empty takes a placeholder.
    val keys = Seq("true", "false").map { enabled =>
      val path = write("composite", enabled, nonPartitioned + (DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key,partition"),
        Seq(Row("a", null, 1L, "v1"), Row("b", "", 1L, "v2")))
      spark.read.format("hudi").load(path).select("_hoodie_record_key").collect().map(_.getString(0)).sorted.toSeq
    }
    Assertions.assertEquals(Seq("key:a,partition:__null__", "key:b,partition:__empty__"), keys.head)
    Assertions.assertEquals(keys(1), keys.head)

    // A single key field that is null fails the write with the error of the Avro key generator.
    Seq("nonpartitioned" -> nonPartitioned, "simple" -> Map.empty[String, String]).foreach { case (name, opts) =>
      val messages = Seq("true", "false").map { enabled =>
        val failure = Assertions.assertThrows(classOf[Exception], () =>
          write(s"single_$name", enabled, opts, Seq(Row(null, "p1", 1L, "v1"))))
        Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toSeq.last.getMessage
      }
      Assertions.assertEquals("recordKey value: \"null\" for field: \"key\" cannot be null or empty.", messages.head, name)
      Assertions.assertEquals(messages(1), messages.head, name)
    }
  }

  @Test
  def testStreamedRowsWithMetaColumnsGetTheirOwnMetaColumns(): Unit = {
    val sparkSession = spark
    import sparkSession.implicits._
    // Rows of a streamed Hudi table bring along the meta columns of that table.
    val rows = Seq(("other1", "q1", "s1", "p1", 1L, "a1"), ("other2", "q2", "s2", "p2", 1L, "a2"))
    val tables = Seq("true", "false").zipWithIndex.map { case (enabled, i) =>
      val path = tempDir.resolve(s"test_table_streamed_meta_$enabled").toString
      val input = SparkAdapterSupport.sparkAdapter.createMemoryStream[(String, String, String, String, Long, String)](i, spark)
      input.addData(rows)
      val expectedWrites = HoodieDataFrameWriter.writeCount(path) + (if (enabled.toBoolean) 1 else 0)
      val query = input.toDS().toDF("_hoodie_record_key", "_hoodie_partition_path", "key", "partition", "ts", "value")
        .writeStream.format("hudi")
        .options(writeOptions("upsert", Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)))
        .option("checkpointLocation", tempDir.resolve(s"streamed_meta_checkpoint_$enabled").toString)
        .start(path)
      try {
        query.processAllAvailable()
      } finally {
        query.stop()
      }
      Assertions.assertEquals(expectedWrites, HoodieDataFrameWriter.writeCount(path), "the write did not take the expected write path")
      val written = spark.read.format("hudi").load(path)
      Assertions.assertEquals(written.schema.fieldNames.distinct.toSeq, written.schema.fieldNames.toSeq)
      written.select("_hoodie_record_key", "_hoodie_partition_path", "key", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getString(2), r.getLong(3), r.getString(4))).sorted.toSeq
    }
    Assertions.assertEquals(Seq(("s1", "p1", "s1", 1L, "a1"), ("s2", "p2", "s2", 1L, "a2")), tables.head)
    Assertions.assertEquals(tables(1), tables.head)
  }

  /** Options that have [[WriteInspectingValidator]] record each write between its write tasks and its commit. */
  private val inspectWrites = Map("hoodie.precommit.validators" -> classOf[WriteInspectingValidator].getName)

  private def metaClientOf(path: String): HoodieTableMetaClient = HoodieTableMetaClient.builder()
    .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
    .setBasePath(path)
    .build()

  /** The completed commits of the table, oldest first, with their commit metadata. */
  private def commitsOf(path: String): Seq[(HoodieInstant, HoodieCommitMetadata)] = {
    val timeline = metaClientOf(path).getActiveTimeline
    timeline.getCommitsTimeline.filterCompletedInstants().getInstants.asScala.toSeq.map { instant =>
      instant -> (if (instant.getAction == HoodieTimeline.REPLACE_COMMIT_ACTION) {
        timeline.readReplaceCommitMetadata(instant)
      } else {
        timeline.readCommitMetadata(instant)
      })
    }
  }

  /** The inspection of the last write to the table, which has to be the last commit of the table. */
  private def lastInspection(path: String): WriteInspection = {
    val inspection = WriteInspectingValidator.last(path)
    Assertions.assertEquals(commitsOf(path).last._1.requestedTime, inspection.instantTime,
      "the pre-commit validator did not see the last write")
    inspection
  }

  private def isLogFile(filePath: String): Boolean = FSUtils.isLogFile(new StoragePath(filePath).getName)

  private def fileName(filePath: String): String = new StoragePath(filePath).getName

  @Test
  def testMarkersOfEachWriteOnBothPaths(): Unit = {
    // (table type, marker type, embedded timeline server, reuse of the server)
    val arms = Seq(
      ("COPY_ON_WRITE", "TIMELINE_SERVER_BASED", true, false),
      ("COPY_ON_WRITE", "DIRECT", true, false),
      ("COPY_ON_WRITE", "TIMELINE_SERVER_BASED", false, false),
      ("MERGE_ON_READ", "TIMELINE_SERVER_BASED", true, true),
      ("MERGE_ON_READ", "DIRECT", false, false))
    // New files, a rewrite or log of a file group with inserts padding it and a new partition, an
    // update alone, and a delete.
    val writes = Seq(
      "insert" -> Seq(("m1", "p1", 1L, "a1"), ("m2", "p1", 1L, "a2"), ("m3", "p2", 1L, "a3")),
      "upsert" -> Seq(("m1", "p1", 2L, "b1"), ("m4", "p1", 2L, "b4"), ("m5", "p3", 2L, "b5")),
      "upsert" -> Seq(("m3", "p2", 3L, "c3")),
      "delete" -> Seq(("m2", "p1", 4L, "a2")))
    arms.foreach { case (tableType, markerType, timelineServer, reuse) =>
      val arm = s"$tableType $markerType server=$timelineServer reuse=$reuse"
      // Timeline-server-based markers without a timeline server are direct markers.
      val expectedTypeFile = if (markerType == "TIMELINE_SERVER_BASED" && timelineServer) Some(markerType) else None
      val opts = inspectWrites ++ Map(
        DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
        "hoodie.write.markers.type" -> markerType,
        "hoodie.embed.timeline.server" -> timelineServer.toString,
        "hoodie.embed.timeline.server.reuse.enabled" -> reuse.toString,
        "hoodie.compact.inline" -> "false")
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_markers_${arm.replaceAll("[^A-Za-z0-9]", "_")}_$enabled").toString
        writes.map { case (operation, rows) =>
          val what = s"$arm, $operation, dataframe path $enabled"
          writeHudi(rows, operation, path, opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
          val inspection = lastInspection(path)
          Assertions.assertEquals(expectedTypeFile, inspection.markerTypeFile, s"$what: marker type")
          Assertions.assertEquals(inspection.stats.map(stat => fileName(stat.getPath)).toSet, inspection.markers.keySet,
            s"$what: the markers before the commit and the files of the write")
          inspection.stats.filterNot(stat => isLogFile(stat.getPath)).foreach { stat =>
            val expected = if (stat.getPrevCommit == HoodieWriteStat.NULL_COMMIT) "CREATE" else "MERGE"
            Assertions.assertEquals(expected, inspection.markers(fileName(stat.getPath)), s"$what: marker of ${stat.getPath}")
          }
          val metaClient = metaClientOf(path)
          Assertions.assertFalse(metaClient.getStorage.exists(new StoragePath(metaClient.getMarkerFolderPath(inspection.instantTime))),
            s"$what: markers left after the commit")
          // Inserts that pad a small file group may also open new file groups on the DataFrame path.
          inspection.stats.map(stat => (stat.getPartitionPath, inspection.markers(fileName(stat.getPath)), isLogFile(stat.getPath)))
            .distinct.sorted
        }
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$arm: markers by partition, marker type and file kind")
    }
  }

  /**
   * The write stats of one partition of a commit, as both paths have to write them: the totals of
   * the record counts and event times, and the set of the kinds of files written, with the files
   * and commits they name replaced by what identifies them across two tables. How inserts split
   * between a small file group they pad and new file groups is not compared: the DataFrame path
   * assigns them by a hash of the record key. Base file names, file ids, instant times, byte sizes
   * and run times differ between the tables; each path's own sizes are checked against storage.
   */
  private def comparableStats(stats: Seq[HoodieWriteStat], instants: Seq[String], columnRanges: String => Option[String]): String = {
    val totals = Seq(stats.map(_.getNumWrites).sum, stats.map(_.getNumInserts).sum, stats.map(_.getNumUpdateWrites).sum,
      stats.map(_.getNumDeletes).sum, stats.map(_.getTotalWriteErrors).sum, stats.map(_.getTotalLogRecords).sum,
      stats.flatMap(stat => Option(stat.getMinEventTime)).map(_.longValue).reduceOption(_ min _),
      stats.flatMap(stat => Option(stat.getMaxEventTime)).map(_.longValue).reduceOption(_ max _))
    val kinds = stats.map { stat =>
      val delta = stat match {
        case d: HoodieDeltaWriteStat => Some(d)
        case _ => None
      }
      // A log file only takes the updates of its file group, so its column ranges are comparable.
      Seq(isLogFile(stat.getPath), stat.getPrevCommit == HoodieWriteStat.NULL_COMMIT, instants.indexOf(stat.getPrevCommit),
        Option(stat.getPrevBaseFile).isDefined, delta.map(_.getLogVersion), delta.map(_.getLogOffset > 0),
        delta.map(d => Option(d.getBaseFile).exists(_.nonEmpty)), delta.map(_.getLogFiles.size), stat.getTotalLogBlocks,
        Option(stat.getCdcStats).exists(!_.isEmpty), if (delta.isDefined) columnRanges(fileName(stat.getPath)) else None)
        .mkString("|")
    }.distinct.sorted
    (totals ++ kinds).mkString(" ")
  }

  /** The column ranges a write status carries for the column stats index, by column. */
  private def columnRangesOf(stat: HoodieWriteStat): Option[String] = {
    val ranges = stat.getColumnStats
    if (ranges.isPresent) {
      Some(ranges.get.asScala.toSeq.sortBy(_._1).map { case (column, range) =>
        s"$column:${range.getMinValue}:${range.getMaxValue}:${range.getNullCount}:${range.getValueCount}"
      }.mkString(","))
    } else {
      None
    }
  }

  /** Checks a write stat against the file it names on storage. */
  private def assertStatMatchesStorage(path: String, stat: HoodieWriteStat, what: String): Unit = {
    val file = new java.io.File(path, stat.getPath)
    Assertions.assertTrue(file.exists(), s"$what: ${stat.getPath} is not on storage")
    Assertions.assertTrue(stat.getPath.startsWith(stat.getPartitionPath + "/"), s"$what: ${stat.getPath}")
    Assertions.assertEquals(FSUtils.getFileIdFromFileName(file.getName), stat.getFileId, s"$what: file id of ${stat.getPath}")
    Assertions.assertNotNull(stat.getRuntimeStats, s"$what: runtime stats of ${stat.getPath}")
    if (isLogFile(stat.getPath)) {
      Assertions.assertTrue(stat.getFileSizeInBytes > 0 && stat.getFileSizeInBytes <= file.length(),
        s"$what: size ${stat.getFileSizeInBytes} of ${stat.getPath}, ${file.length()} bytes on storage")
    } else {
      Assertions.assertEquals(file.length(), stat.getFileSizeInBytes, s"$what: size of ${stat.getPath}")
      Assertions.assertEquals(stat.getFileSizeInBytes, stat.getTotalWriteBytes, s"$what: written bytes of ${stat.getPath}")
    }
  }

  /**
   * Checks what readers and indexes rely on in a base file a commit wrote: the meta columns, the
   * min and max record keys and bloom filter of the footer, the partition metadata file, and the
   * compression codec.
   */
  private def assertBaseFileContents(path: String, stat: HoodieWriteStat, instant: String, codec: Option[String], what: String): Unit = {
    val fullPath = new StoragePath(path, stat.getPath)
    val rows = spark.read.parquet(fullPath.toString)
      .select("_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name")
      .collect()
    rows.foreach { row =>
      if (stat.getPrevCommit == HoodieWriteStat.NULL_COMMIT) {
        Assertions.assertEquals(instant, row.getString(0), s"$what: commit time in ${stat.getPath}")
      }
      Assertions.assertTrue(row.getString(1).startsWith(row.getString(0) + "_"), s"$what: sequence number ${row.getString(1)}")
      Assertions.assertEquals(stat.getPartitionPath, row.getString(3), s"$what: partition path in ${stat.getPath}")
      Assertions.assertEquals(fullPath.getName, row.getString(4), s"$what: file name in ${stat.getPath}")
    }
    val keys = rows.map(_.getString(2))
    val storage = metaClientOf(path).getStorage
    val formatUtils = HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(HoodieFileFormat.PARQUET)
    if (keys.nonEmpty) {
      Assertions.assertEquals(Seq(keys.min, keys.max), formatUtils.readMinMaxRecordKeys(storage, fullPath).toSeq,
        s"$what: min and max record keys of ${stat.getPath}")
    }
    val bloomFilter = formatUtils.readBloomFilterFromMetadata(storage, fullPath)
    keys.foreach(key => Assertions.assertTrue(bloomFilter.mightContain(key), s"$what: bloom filter of ${stat.getPath} misses $key"))
    Assertions.assertTrue(HoodiePartitionMetadata.hasPartitionMetadata(storage, new StoragePath(path, stat.getPartitionPath)),
      s"$what: partition metadata of ${stat.getPartitionPath}")
    codec.foreach { expected =>
      val reader = org.apache.parquet.hadoop.ParquetFileReader.open(org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
        new org.apache.hadoop.fs.Path(fullPath.toUri), spark.sparkContext.hadoopConfiguration))
      try {
        reader.getFooter.getBlocks.asScala.flatMap(_.getColumns.asScala).foreach { column =>
          Assertions.assertEquals(expected, column.getCodec.name, s"$what: codec of ${column.getPath} in ${stat.getPath}")
        }
      } finally {
        reader.close()
      }
    }
  }

  @Test
  def testWriteStatsOfEachWriteOnBothPaths(): Unit = {
    // (arm, table type, options)
    val arms: Seq[(String, String, Map[String, String])] = Seq(
      ("cow", "COPY_ON_WRITE", Map("hoodie.embed.timeline.server" -> "true", "hoodie.table.cdc.enabled" -> "true",
        "hoodie.parquet.compression.codec" -> "gzip")),
      ("cow_v6", "COPY_ON_WRITE", Map("hoodie.write.table.version" -> "6")),
      ("cow_event_time", "COPY_ON_WRITE", Map("hoodie.write.track.event.time.watermark" -> "true",
        "hoodie.payload.event.time.field" -> "ts")),
      ("mor", "MERGE_ON_READ", Map("hoodie.embed.timeline.server" -> "true")),
      ("mor_v6", "MERGE_ON_READ", Map("hoodie.write.table.version" -> "6")))
    // New files in two partitions; an update with an insert padding its file group and an insert
    // into a new partition; an update alone; a delete; an overwrite of one partition.
    val writes = Seq(
      "insert" -> Seq(("w1", "p1", 1L, "a1"), ("w2", "p1", 1L, "a2"), ("w3", "p2", 1L, "a3"), ("w4", "p2", 1L, "a4")),
      "upsert" -> Seq(("w1", "p1", 2L, "b1"), ("w5", "p1", 2L, "b5"), ("w6", "p3", 2L, "b6")),
      "upsert" -> Seq(("w3", "p2", 3L, "c3")),
      "delete" -> Seq(("w2", "p1", 4L, "a2")),
      "insert_overwrite" -> Seq(("w7", "p2", 5L, "d7")))
    arms.foreach { case (arm, tableType, armOpts) =>
      val opts = inspectWrites ++ armOpts ++ Map(
        DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
        "hoodie.compact.inline" -> "false",
        "_commit_note" -> arm)
      val codec = armOpts.get("hoodie.parquet.compression.codec").map(_.toUpperCase)
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_write_stats_${arm}_$enabled").toString
        val columnRanges = scala.collection.mutable.Map[String, Option[String]]()
        val fileGroupsBefore = writes.map { case (operation, rows) =>
          val before = if (new java.io.File(path).exists()) latestFileByFileGroup(path) else Map.empty[String, (String, String)]
          writeHudi(rows, operation, path, opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
          lastInspection(path).stats.foreach(stat => columnRanges(fileName(stat.getPath)) = columnRangesOf(stat))
          before
        }
        val commits = commitsOf(path)
        Assertions.assertEquals(writes.size, commits.size, s"$arm: commits")
        val instants = commits.map(_._1.requestedTime)
        commits.zip(fileGroupsBefore).map { case ((instant, metadata), before) =>
          val what = s"$arm ${metadata.getOperationType}, dataframe path $enabled"
          val stats = metadata.getWriteStats.asScala.toSeq
          stats.foreach { stat =>
            assertStatMatchesStorage(path, stat, what)
            if (!isLogFile(stat.getPath)) {
              assertBaseFileContents(path, stat, instant.requestedTime, codec, what)
            }
          }
          // An overwrite replaces the file groups of the partitions it writes to.
          val replaced = metadata match {
            case replace: HoodieReplaceCommitMetadata => replace.getPartitionToReplaceFileIds.asScala.toSeq.map { case (partition, ids) =>
              Assertions.assertEquals(before.filter(_._2._1 == partition).keySet, ids.asScala.toSet, s"$what: replaced file groups of $partition")
              partition
            }.sorted
            case _ => Seq.empty
          }
          (instant.getAction, metadata.getOperationType, metadata.getMetadata(HoodieCommitMetadata.SCHEMA_KEY),
            metadata.getMetadata("_commit_note"), replaced,
            stats.groupBy(_.getPartitionPath).toSeq.sortBy(_._1).map { case (partition, partitionStats) =>
              partition -> comparableStats(partitionStats, instants, file => columnRanges.getOrElse(file, None))
            })
        }
      }
      byPath.head.zip(byPath(1)).foreach { case (dataFramePath, recordPath) =>
        Assertions.assertEquals(recordPath, dataFramePath, s"$arm: commit metadata and write stats of ${recordPath._2}")
      }
    }
  }

  /** The record index entries of the table: the partition and file group of each record key. */
  private def recordIndexEntries(path: String): Map[String, (String, String)] = {
    spark.read.format("hudi").load(path + "/.hoodie/metadata").where("recordIndexMetadata is not null")
      .select("key", "recordIndexMetadata").collect().map { row =>
        val info = row.getStruct(1)
        def long(field: String): Long = Option(info.getAs[java.lang.Long](field)).map(_.longValue).getOrElse(0L)
        def int(field: String): Int = Option(info.getAs[java.lang.Integer](field)).map(_.intValue).getOrElse(0)
        val location = HoodieTableMetadataUtil.getLocationFromRecordIndexInfo(info.getAs[String]("partitionName"),
          int("fileIdEncoding"), long("fileIdHighBits"), long("fileIdLowBits"), int("fileIndex"),
          info.getAs[String]("fileId"), info.getAs[java.lang.Long]("instantTime"))
        row.getString(0) -> (location.getPartitionPath, location.getFileId)
      }.toMap
  }

  @Test
  def testRecordAndSecondaryIndexEntriesOnBothPaths(): Unit = {
    // Inserts, an update that defines the secondary index, an insert, an update of the indexed
    // column, a delete, an update that moves a key to another partition, and an update alone.
    val writes = Seq(
      "insert" -> Seq(("i1", "p1", 1L, "a1"), ("i2", "p1", 1L, "a2"), ("i3", "p2", 1L, "a3"), ("i4", "p2", 1L, "a4")),
      "upsert" -> Seq(("i4", "p2", 2L, "a4")),
      "insert" -> Seq(("i5", "p1", 2L, "a5")),
      "upsert" -> Seq(("i1", "p1", 3L, "b1")),
      "delete" -> Seq(("i2", "p1", 4L, "a2")),
      "upsert" -> Seq(("i3", "p1", 5L, "c3")),
      "upsert" -> Seq(("i4", "p2", 6L, "d4")))
    for (tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ"); streaming <- Seq("true", "false")) {
      val arm = s"$tableType streaming=$streaming"
      val opts = Map(
        DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
        "hoodie.index.type" -> "RECORD_INDEX",
        "hoodie.metadata.record.index.enable" -> "true",
        "hoodie.record.index.update.partition.path" -> "true",
        "hoodie.metadata.index.secondary.column" -> "value",
        "hoodie.metadata.streaming.write.enabled" -> streaming,
        "hoodie.embed.timeline.server" -> "true",
        "hoodie.compact.inline" -> "false")
      // (rows by partition, whether the record index locates every row where it is, secondary index entries,
      // the entries the rows call for) after each write
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_index_entries_${tableType}_${streaming}_$enabled").toString
        writes.zipWithIndex.map { case ((operation, rows), i) =>
          // The secondary index is defined by the second write, which builds it from the files of the
          // first. The entries of the rows of that write itself are left out on both paths, so it
          // changes no indexed value.
          val writeOpts = if (i == 0) opts - "hoodie.metadata.index.secondary.column" else opts
          writeHudi(rows, operation, path, writeOpts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
          val table = spark.read.format("hudi").load(path)
            .select("_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name", "value").collect()
          val located = table.map(r => r.getString(0) -> (r.getString(1), FSUtils.getFileIdFromFileName(r.getString(2)))).toMap
          val secondaryKeys = spark.read.format("hudi").load(path + "/.hoodie/metadata")
            .where("SecondaryIndexMetadata is not null and not SecondaryIndexMetadata.isDeleted")
            .select("key").collect().map(_.getString(0)).toSet
          (located.map { case (key, (partition, _)) => key -> partition }, located == recordIndexEntries(path),
            secondaryKeys, table.map(r => r.getString(3) + "$" + r.getString(0)).toSet)
        }
      }
      writes.indices.foreach { i =>
        val what = s"$arm, ${writes(i)._1} of ${writes(i)._2.map(_._1).mkString(",")}"
        Assertions.assertEquals(byPath(1)(i), byPath.head(i), s"$what: rows and index entries, DataFrame path vs record path")
        Assertions.assertTrue(byPath.head(i)._2, s"$what: the record index locates every row where it is")
        if (i > 0) {
          Assertions.assertEquals(byPath.head(i)._4, byPath.head(i)._3, s"$what: secondary index entries")
        }
      }
    }
  }

  /** Options under which the write tasks of both paths write rows with [[FailingRowWriteSupport]]. */
  private def failingWriteOptions(key: String, everyAttempt: Boolean, ignoreFailed: Boolean = false): Map[String, String] = Map(
    "hoodie.parquet.spark.row.write.support.class" -> classOf[FailingRowWriteSupport].getName,
    // Unless write failures are ignored, a handle raises what fails the write of a record, which fails its task.
    "hoodie.write.ignore.failed" -> ignoreFailed.toString,
    FailingRowWriteSupport.KEY -> key,
    FailingRowWriteSupport.EVERY_ATTEMPT -> everyAttempt.toString,
    // Records of the record path are Spark records, which it writes with the same write support.
    "hoodie.write.record.merge.custom.implementation.classes" -> "org.apache.hudi.DefaultSparkRecordMerger")

  /** The data files of the table that carry the instant in their names, by path relative to the table. */
  private def dataFilesOf(path: String, instant: String): Set[String] =
    WriteInspectingValidator.dataFiles(Paths.get(path)).filter(file => fileName(file).contains(instant))

  @Test
  def testFilesOfAWriteTaskThatFailsOnceAreNotKept(): Unit = {
    // (arm, table type, operation of the write whose task fails once, options)
    val arms: Seq[(String, String, String, Map[String, String])] = Seq(
      ("cow_create", "COPY_ON_WRITE", "insert", Map.empty),
      ("cow_merge", "COPY_ON_WRITE", "upsert", Map.empty),
      ("mor_append", "MERGE_ON_READ", "upsert", Map("hoodie.logfile.data.block.format" -> "parquet")))
    val stored = Seq(("f1", "p1", 1L, "a1"), ("f2", "p1", 1L, "a2"), ("zz", "p1", 1L, "a3"))
    arms.foreach { case (arm, tableType, operation, armOpts) =>
      val opts = inspectWrites ++ armOpts ++ Map(
        DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
        "hoodie.compact.inline" -> "false",
        "hoodie.embed.timeline.server" -> "true")
      val byPath = Seq("true", "false").map { enabled =>
        val what = s"$arm, dataframe path $enabled"
        val path = tempDir.resolve(s"test_table_task_fails_once_${arm}_$enabled").toString
        val pathOpts = opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        val rows = if (operation == "insert") {
          stored
        } else {
          writeHudi(stored, "insert", path, pathOpts)
          Seq(("f1", "p1", 2L, "b1"), ("zz", "p1", 2L, "b3"))
        }
        FailingRowWriteSupport.failures.set(0)
        writeHudi(rows, operation, path, pathOpts ++ failingWriteOptions("zz", everyAttempt = false))
        Assertions.assertEquals(1, FailingRowWriteSupport.failures.get, s"$what: failed attempts")

        val inspection = lastInspection(path)
        val instant = inspection.instantTime
        val committed = commitsOf(path).last._2.getWriteStats.asScala.map(_.getPath).toSet
        val leftBehind = inspection.dataFiles.filter(file => fileName(file).contains(instant)) -- committed
        if (tableType == "COPY_ON_WRITE") {
          // The failed attempt opened its file before it failed, in the file group the commit keeps.
          Assertions.assertTrue(leftBehind.nonEmpty, s"$what: no file of the failed attempt before the commit")
          Assertions.assertEquals(leftBehind.map(file => FSUtils.getFileIdFromFileName(fileName(file))),
            leftBehind.map(file => FSUtils.getFileIdFromFileName(fileName(file)))
              .intersect(committed.map(file => FSUtils.getFileIdFromFileName(fileName(file)))),
            s"$what: file ids of the failed attempt")
        }
        val remaining = dataFilesOf(path, instant) -- committed
        Assertions.assertEquals(Set.empty[String], remaining.filterNot(isLogFile), s"$what: base files outside the commit")
        (readAsMap(path), remaining.map(isLogFile).toSeq.sorted)
      }
      val expectedRows = if (operation == "insert") {
        Map("f1" -> (1L, "a1", "f1"), "f2" -> (1L, "a2", "f2"), "zz" -> (1L, "a3", "zz"))
      } else {
        Map("f1" -> (2L, "b1", "f1"), "f2" -> (1L, "a2", "f2"), "zz" -> (2L, "b3", "zz"))
      }
      Assertions.assertEquals(expectedRows, byPath.head._1, s"$arm: rows")
      Assertions.assertEquals(byPath(1), byPath.head, s"$arm: rows and kinds of the files outside the commit")
    }
  }

  @Test
  def testWriteTaskThatFailsOnEveryAttemptFailsTheSameWayOnBothPaths(): Unit = {
    // A write handle that raises fails its task, and the job that runs the write tasks raises the
    // failure of the task as it is. With write failures ignored, the record is a write error and
    // the commit is refused.
    Seq(false, true).foreach { ignoreFailed =>
      val failures = Seq("true", "false").map { enabled =>
        val what = s"ignore failed $ignoreFailed, dataframe path $enabled"
        val path = tempDir.resolve(s"test_table_task_fails_always_${ignoreFailed}_$enabled").toString
        val writes = HoodieDataFrameWriter.writeCount(path)
        FailingRowWriteSupport.failures.set(0)
        val error = try {
          makeDf(Seq(("f1", "p1", 1L, "a1"), ("zz", "p1", 1L, "a2"))).write.format("hudi")
            .options(writeOptions("insert", failingWriteOptions("zz", everyAttempt = true, ignoreFailed)
              + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)))
            .mode(SaveMode.Append)
            .save(path)
          None
        } catch {
          case e: Exception => Some(e)
        }
        Assertions.assertTrue(error.isDefined, s"$what: the write did not fail")
        Assertions.assertEquals(writes + (if (enabled.toBoolean) 1 else 0), HoodieDataFrameWriter.writeCount(path),
          s"$what: the write did not take the expected write path")
        Assertions.assertTrue(FailingRowWriteSupport.failures.get > 0, s"$what: no write of a row failed")
        Assertions.assertEquals(0, completedCommits(path), s"$what: completed commits")
        if (!ignoreFailed) {
          val causes = Iterator.iterate[Throwable](error.get)(_.getCause).takeWhile(_ != null).toSeq
          Assertions.assertTrue(causes.exists(_.getMessage.contains("Failing the write of zz")), s"$what: causes $causes")
        }
        (error.get.getClass, error.get.getMessage.split("\n").head.replaceAll("[0-9]", ""))
      }
      val expected = if (ignoreFailed) classOf[HoodieException] else classOf[SparkException]
      Assertions.assertEquals(expected, failures(1)._1, s"ignore failed $ignoreFailed: failure of the record path")
      if (ignoreFailed) {
        Assertions.assertEquals(failures(1), failures.head, s"ignore failed $ignoreFailed: failure of the DataFrame path")
      } else {
        // The message names the stage and task of the failure, which differ between the paths.
        Assertions.assertEquals(failures(1)._1, failures.head._1, s"ignore failed $ignoreFailed: failure of the DataFrame path")
      }
    }
  }

  @Test
  def testInputRowsThatFailToEvaluateFailTheSameWayOnBothPaths(): Unit = {
    val rows = Seq(("e1", "p1", 1L, "a1"), ("e2", "p1", 1L, "bad"))
    val sourceDir = tempDir.resolve("test_table_failing_rows_source").toString
    makeDf(rows).write.parquet(sourceDir)
    val failOnBad = functions.udf((value: String) => {
      if (value == "bad") {
        throw new IllegalStateException("Failing the evaluation of a row")
      }
      value
    })
    // Rows read from files are evaluated once the write runs.
    val mismatches = for (operation <- Seq("insert", "upsert", "delete")) yield {
      val what = s"$operation of the rows"
      val failures = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_failing_rows_${operation}_$enabled").toString
        val opts = Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writeHudi(Seq(("e1", "p1", 0L, "a0")), "insert", path, opts)
        val selected = new java.util.concurrent.CopyOnWriteArrayList[Option[String]]()
        val error = try {
          DataFrameWritePath.listeningToSelections((_, reason) => selected.add(reason)) {
            spark.read.parquet(sourceDir).withColumn("value", failOnBad(functions.col("value"))).write.format("hudi")
              .options(writeOptions(operation, opts)).mode(SaveMode.Append).save(path)
          }
          None
        } catch {
          case e: Exception => Some(e)
        }
        Assertions.assertEquals(if (enabled.toBoolean) Seq(None) else Seq.empty, selected.asScala.toSeq,
          s"$what: the write did not take the expected write path, dataframe path $enabled")
        val causes = error.toSeq.flatMap(e => Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq)
        Assertions.assertTrue(error.isEmpty || causes.exists(_.getMessage == "Failing the evaluation of a row"), s"$what: causes $causes")
        Assertions.assertEquals(if (error.isEmpty) 2 else 1, completedCommits(path), s"$what: completed commits, dataframe path $enabled")
        // The outer failures up to the one of the row, without the instant, stage and task numbers that differ between the paths.
        causes.takeWhile(!_.isInstanceOf[IllegalStateException])
          .map(e => (e.getClass.getName, Option(e.getMessage)
            .map(_.split("\n").head.replaceAll("Lambda\\$[^`]*", "Lambda").replaceAll("[0-9]+", "#")).orNull)).toList
      }
      (what, failures)
    }
    // A delete reads the key columns of its rows alone on the DataFrame write path, and fails on no other column.
    val (deletes, others) = mismatches.partition(_._1 == "delete of the rows")
    Assertions.assertEquals(Seq.empty, others.filter { case (_, failures) => failures.head != failures(1) },
      "failures on the DataFrame path and the record path")
    Assertions.assertEquals(Seq(true), deletes.map { case (_, failures) => failures.head.isEmpty && failures(1).nonEmpty },
      s"failures of a delete of the rows: $deletes")
  }

  @Test
  def testTablesThatDoNotPopulateEveryMetaFieldOnBothPaths(): Unit = {
    val noMetaFields = Map("hoodie.populate.meta.fields" -> "false")
    val commitTimeOrdering = Map("hoodie.write.record.merge.mode" -> "COMMIT_TIME_ORDERING")
    // (arm, table type, options)
    val arms: Seq[(String, String, Map[String, String])] = Seq(
      ("none_simple", "COPY_ON_WRITE", noMetaFields),
      ("none_global_simple", "COPY_ON_WRITE", noMetaFields ++ commitTimeOrdering + ("hoodie.index.type" -> "GLOBAL_SIMPLE")),
      ("none_global_simple_event_time", "COPY_ON_WRITE", noMetaFields + ("hoodie.index.type" -> "GLOBAL_SIMPLE")),
      ("none_mor_simple", "MERGE_ON_READ", noMetaFields),
      ("none_mor_global_simple", "MERGE_ON_READ", noMetaFields ++ commitTimeOrdering + ("hoodie.index.type" -> "GLOBAL_SIMPLE")),
      ("commit_time_only", "COPY_ON_WRITE", Map("hoodie.meta.fields.mode" -> "COMMIT_TIME_ONLY")),
      ("file_name_only_global_simple", "COPY_ON_WRITE",
        Map("hoodie.meta.fields.mode" -> "FILE_NAME_ONLY", "hoodie.index.type" -> "GLOBAL_SIMPLE") ++ commitTimeOrdering))
    // The meta columns each arm populates, by its meta fields mode. A read of a table that populates none gives none.
    val populated = Map(
      "commit_time_only" -> Seq(HoodieRecord.COMMIT_TIME_METADATA_FIELD),
      "file_name_only_global_simple" -> Seq(HoodieRecord.FILENAME_METADATA_FIELD)).withDefaultValue(Seq.empty)
    // New files; an update with an insert padding its file group and an insert into a new
    // partition; a key that comes with another partition, and one that comes with another
    // partition and an older ordering value; a delete; an insert.
    val writes = Seq(
      "insert" -> Seq(("m1", "p1", 1L, "a1"), ("m2", "p1", 1L, "a2"), ("m3", "p2", 1L, "a3")),
      "upsert" -> Seq(("m1", "p1", 2L, "b1"), ("m4", "p1", 2L, "b4"), ("m5", "p3", 2L, "b5")),
      "upsert" -> Seq(("m2", "p2", 3L, "c2")),
      "upsert" -> Seq(("m4", "p3", 0L, "c4")),
      "delete" -> Seq(("m3", "p2", 4L, "a3")),
      "insert" -> Seq(("m6", "p1", 5L, "d6")))
    arms.foreach { case (arm, tableType, armOpts) =>
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_meta_fields_${arm}_$enabled").toString
        val opts = armOpts ++ Map(DataSourceWriteOptions.TABLE_TYPE.key -> tableType, "hoodie.compact.inline" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writes.foreach { case (operation, rows) => writeHudi(rows, operation, path, opts) }
        // The rows, and which of the meta columns a read gives are populated.
        val table = spark.read.format("hudi").load(path)
        val metaColumns = table.columns.filter(_.startsWith("_hoodie")).toSeq
        (metaColumns, table.select(("key" +: "partition" +: "ts" +: "value" +: metaColumns).map(functions.col): _*).collect()
          .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3), (4 until r.length).map(r.isNullAt)))
          .sortBy(_._1).toSeq)
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$arm: rows and their meta columns")
      val (metaColumns, rows) = byPath.head
      Assertions.assertEquals(if (populated(arm).isEmpty) Seq.empty else HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq, metaColumns,
        s"$arm: meta columns of a read")
      Assertions.assertEquals(rows.map(_ => metaColumns.map(column => !populated(arm).contains(column))), rows.map(_._5),
        s"$arm: the meta columns that are null")
    }
  }

  @Test
  def testWritesTheWriteClientRefusesToStartFailTheSameWayOnBothPaths(): Unit = {
    // (case, options of the table, options of the write that fails, operation)
    val cases: Seq[(String, Map[String, String], Map[String, String], String)] = Seq(
      ("bloom index of a table without the record key meta field", Map("hoodie.populate.meta.fields" -> "false"),
        Map("hoodie.index.type" -> "BLOOM"), "upsert"),
      ("failing pre-write validator", Map.empty, Map("hoodie.prewrite.validators" -> classOf[FailingPreWriteValidator].getName), "insert"),
      ("failing pre-write validator of a delete", Map.empty,
        Map("hoodie.prewrite.validators" -> classOf[FailingPreWriteValidator].getName), "delete"))
    cases.foreach { case (name, tableOpts, writeOpts, operation) =>
      val failures = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_refused_start_${name.replace(' ', '_')}_$enabled").toString
        val opts = tableOpts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writeHudi(Seq(("r1", "p1", 1L, "a1"), ("r2", "p2", 1L, "a2")), "insert", path, opts)
        val selected = new java.util.concurrent.CopyOnWriteArrayList[Option[String]]()
        val error = try {
          DataFrameWritePath.listeningToSelections((_, reason) => selected.add(reason)) {
            makeDf(Seq(("r1", "p1", 2L, "b1"), ("r3", "p1", 2L, "b3"))).write.format("hudi")
              .options(writeOptions(operation, opts ++ writeOpts)).mode(SaveMode.Append).save(path)
          }
          None
        } catch {
          case e: Exception => Some(e)
        }
        Assertions.assertEquals(if (enabled.toBoolean) Seq(None) else Seq.empty, selected.asScala.toSeq,
          s"$name: the write did not take the expected write path, dataframe path $enabled")
        Assertions.assertTrue(error.isDefined, s"$name: the write did not fail, dataframe path $enabled")
        Assertions.assertEquals(1, completedCommits(path), s"$name: completed commits, dataframe path $enabled")
        (error.get.getClass.getName, error.get.getMessage.split("\n").head)
      }
      Assertions.assertEquals(failures(1), failures.head, s"$name: failure on the DataFrame path")
    }
  }

  /** The bucket ids of the latest file groups of each partition of the table. */
  private def bucketsByPartition(path: String): Map[String, Seq[String]] =
    fileIdsByPartition(path).map { case (partition, fileIds) => partition -> fileIds.map(_.substring(0, 8)) }

  /** The file ids of the latest file groups of each partition of the table. */
  private def fileIdsByPartition(path: String): Map[String, Seq[String]] = {
    val metaClient = metaClientOf(path)
    val view = HoodieTableFileSystemView.fileListingBasedFileSystemView(new HoodieLocalEngineContext(metaClient.getStorageConf),
      metaClient, metaClient.getCommitsTimeline.filterCompletedInstants())
    try {
      FSUtils.getAllPartitionPaths(new HoodieLocalEngineContext(metaClient.getStorageConf), metaClient, false).asScala
        .map(partition => partition -> view.getLatestFileSlices(partition).iterator().asScala.map(_.getFileId).toSeq.sorted)
        .filter(_._2.nonEmpty).toMap
    } finally {
      view.close()
    }
  }

  @Test
  def testSimpleBucketIndexOnBothPaths(): Unit = {
    val bucketIndex = Map("hoodie.index.type" -> "BUCKET", "hoodie.bucket.index.num.buckets" -> "4",
      "hoodie.bucket.index.hash.field" -> "key")
    // New buckets in two partitions; an update, an insert into a bucket that has a file group and
    // one that has none, and an insert into a new partition; a delete; an insert; an overwrite of a partition.
    val writes = Seq(
      "insert" -> Seq(("b1", "p1", 1L, "a1"), ("b2", "p1", 1L, "a2"), ("b3", "p2", 1L, "a3")),
      "upsert" -> Seq(("b1", "p1", 2L, "b1"), ("b4", "p1", 2L, "b4"), ("b5", "p1", 2L, "b5"), ("b6", "p1", 2L, "b6"),
        ("b7", "p3", 2L, "b7")),
      "delete" -> Seq(("b2", "p1", 3L, "a2")),
      "insert" -> Seq(("b8", "p1", 4L, "c8"), ("b9", "p2", 4L, "c9"), ("b1", "p1", 4L, "c1")),
      "insert_overwrite" -> Seq(("b10", "p2", 5L, "d10"), ("b11", "p2", 5L, "d11")))
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_simple_bucket_${tableType}_$enabled").toString
        val opts = bucketIndex ++ Map(DataSourceWriteOptions.TABLE_TYPE.key -> tableType, "hoodie.compact.inline" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writes.map { case (operation, rows) =>
          writeHudi(rows, operation, path, opts)
          (operation, bucketsByPartition(path),
            spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect().map(_.toString).sorted.toSeq)
        }
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$tableType: buckets of the file groups and rows after each write")
      // Each bucket has one file group, named by its bucket.
      byPath.head.foreach { case (operation, buckets, _) =>
        buckets.foreach { case (partition, ids) =>
          Assertions.assertEquals(ids.distinct, ids, s"$tableType $operation: file groups of a bucket of $partition")
        }
      }
    }
  }

  @Test
  def testBucketsWhoseFileGroupsShareAFileIdAcrossPartitionsOnBothPaths(): Unit = {
    // Under non-blocking concurrency control the file group of a bucket has the same file id in every partition. A
    // later upsert without it updates key n1 in both partitions, each in the file group of its own partition.
    val nonBlocking = Map("hoodie.write.concurrency.mode" -> "NON_BLOCKING_CONCURRENCY_CONTROL",
      "hoodie.clean.failed.writes.policy" -> "LAZY",
      "hoodie.write.lock.provider" -> "org.apache.hudi.client.transaction.lock.InProcessLockProvider")
    val opts = Map("hoodie.index.type" -> "BUCKET", "hoodie.bucket.index.num.buckets" -> "1",
      DataSourceWriteOptions.TABLE_TYPE.key -> "MERGE_ON_READ", "hoodie.compact.inline" -> "false")
    val byPath = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_bucket_file_id_of_every_partition_$enabled").toString
      // The DataFrame write path leaves a write under non-blocking concurrency control to the RDD write path.
      writeHudi(Seq(("n1", "d1", 1L, "a1"), ("n1", "d2", 1L, "a2"), ("n2", "d1", 1L, "a3")), "insert", path,
        opts ++ nonBlocking + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false"))
      val fileIds = fileIdsByPartition(path)
      Assertions.assertEquals(fileIds("d1"), fileIds("d2"), s"file ids of the partitions, dataframe path $enabled")
      writeHudi(Seq(("n1", "d1", 2L, "b1"), ("n1", "d2", 2L, "b2")), "upsert", path,
        opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
      spark.read.format("hudi").load(path).select("key", "partition", "ts", "value").collect()
        .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).sorted.toSeq
    }
    Assertions.assertEquals(Seq(("n1", "d1", 2L, "b1"), ("n1", "d2", 2L, "b2"), ("n2", "d1", 1L, "a3")), byPath(1), "the RDD write path")
    Assertions.assertEquals(byPath(1), byPath.head, "the DataFrame write path")
  }

  @Test
  def testFailedWriteIsRolledBackOnBothPaths(): Unit = {
    // (table type, failed writes clean policy)
    val arms = Seq(("COPY_ON_WRITE", "EAGER"), ("MERGE_ON_READ", "EAGER"), ("COPY_ON_WRITE", "LAZY"))
    arms.foreach { case (tableType, policy) =>
      val byPath = Seq("true", "false").map { enabled =>
        val what = s"$tableType $policy, dataframe path $enabled"
        val path = tempDir.resolve(s"test_table_failed_write_${tableType}_${policy}_$enabled").toString
        val opts = inspectWrites ++ Map(
          DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
          "hoodie.cleaner.policy.failed.writes" -> policy,
          "hoodie.compact.inline" -> "false",
          "hoodie.embed.timeline.server" -> "true",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writeHudi(Seq(("r1", "p1", 1L, "a1"), ("r2", "p1", 1L, "a2"), ("r3", "p2", 1L, "a3")), "insert", path, opts)
        // The pre-commit validator fails the write once its files are written, which leaves its instant inflight.
        val failed = try {
          writeHudi(Seq(("r1", "p1", 2L, "b1"), ("r4", "p2", 2L, "b4"), ("r5", "p3", 2L, "b5")), "upsert", path,
            opts + (WriteInspectingValidator.FAIL -> "true"))
          false
        } catch {
          case _: Exception => true
        }
        Assertions.assertTrue(failed, s"$what: the write did not fail")
        val failedInstant = WriteInspectingValidator.last(path).instantTime
        val failedFiles = dataFilesOf(path, failedInstant)
        Assertions.assertTrue(failedFiles.nonEmpty, s"$what: no files of the failed write")
        val metaClient = metaClientOf(path)
        Assertions.assertTrue(metaClient.getActiveTimeline.filterInflightsAndRequested().containsInstant(failedInstant),
          s"$what: the failed write is not pending")
        val markerDir = new StoragePath(metaClient.getMarkerFolderPath(failedInstant))
        Assertions.assertTrue(metaClient.getStorage.exists(markerDir), s"$what: no markers of the failed write")
        if (policy == "LAZY") {
          // The writer of the failed write is gone: its heartbeat expires.
          metaClient.getStorage.deleteFile(new StoragePath(HoodieTableMetaClient.getHeartbeatFolderPath(path), failedInstant))
        }

        writeHudi(Seq(("r2", "p1", 3L, "c2")), "upsert", path, opts)
        val after = metaClientOf(path)
        Assertions.assertFalse(after.getActiveTimeline.getCommitsTimeline.containsInstant(failedInstant),
          s"$what: the failed write is still on the timeline")
        Assertions.assertFalse(after.getActiveTimeline.getRollbackTimeline.filterCompletedInstants().empty(),
          s"$what: no rollback")
        Assertions.assertEquals(Set.empty[String], dataFilesOf(path, failedInstant), s"$what: files of the failed write")
        Assertions.assertFalse(after.getStorage.exists(markerDir), s"$what: markers of the failed write")
        readAsMap(path)
      }
      Assertions.assertEquals(Map("r1" -> (1L, "a1", "r1"), "r2" -> (3L, "c2", "r2"), "r3" -> (1L, "a3", "r3")), byPath.head,
        s"$tableType $policy: rows")
      Assertions.assertEquals(byPath(1), byPath.head, s"$tableType $policy: rows")
    }
  }

  @Test
  def testWriteStatusClassOfEachWriteOnBothPaths(): Unit = {
    // An insert into new file groups, then an update of a file group (a merge, or an append on
    // merge-on-read) with an insert into a new partition.
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      Seq("true", "false").foreach { enabled =>
        val path = tempDir.resolve(s"test_table_write_status_class_${tableType}_$enabled").toString
        val opts = inspectWrites ++ Map(
          "hoodie.writestatus.class" -> classOf[TaggedWriteStatus].getName,
          DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
          "hoodie.compact.inline" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writeHudi(Seq(("t1", "p1", 1L, "a1"), ("t2", "p2", 1L, "a2")), "insert", path, opts)
        Assertions.assertEquals(Set(classOf[TaggedWriteStatus].getName), lastInspection(path).statusClasses,
          s"write statuses of an insert, $tableType, dataframe path $enabled")
        writeHudi(Seq(("t1", "p1", 2L, "b1"), ("t3", "p3", 2L, "b3")), "upsert", path, opts)
        val upsert = lastInspection(path)
        Assertions.assertEquals(Set(classOf[TaggedWriteStatus].getName), upsert.statusClasses,
          s"write statuses of an upsert, $tableType, dataframe path $enabled")
        Assertions.assertEquals(2, upsert.stats.size, s"write statuses of an upsert, $tableType, dataframe path $enabled")
      }
    }
  }

  @Test
  def testPreWriteValidatorsSeeTheRecordsOnBothPaths(): Unit = {
    val validator = Map("hoodie.prewrite.validators" -> classOf[RecordCountingPreWriteValidator].getName)
    val table = Seq(("v1", "p1", 1L, "a1"), ("v2", "p1", 1L, "a2"), ("v3", "p2", 1L, "a3"))
    // (case, write after the table above, options, the keys the validator sees; none for no records)
    val cases: Seq[(String, (String, Seq[(String, String, Long, String)]), Map[String, String], Option[Seq[String]])] = Seq(
      ("insert", "insert" -> Seq(("v4", "p1", 2L, "b4"), ("v5", "p3", 2L, "b5")), Map.empty, Some(Seq("v4", "v5"))),
      // The record key repeats in the input; the write combines them after the validators.
      ("upsert", "upsert" -> Seq(("v1", "p1", 2L, "b1"), ("v1", "p1", 3L, "c1"), ("v6", "p2", 2L, "b6")), Map.empty,
        Some(Seq("v1", "v1", "v6"))),
      ("insert overwrite", "insert_overwrite" -> Seq(("v7", "p1", 2L, "b7")), Map.empty, Some(Seq("v7"))),
      // The keys the table already has are dropped before the validators see the records.
      ("insert dropping duplicates", "insert" -> Seq(("v1", "p1", 2L, "b1"), ("v8", "p2", 2L, "b8")),
        Map("hoodie.datasource.insert.dup.policy" -> "drop"), Some(Seq("v8"))),
      // A delete gives the write client keys and no records.
      ("delete", "delete" -> Seq(("v2", "p1", 2L, "a2")), Map.empty, None))
    cases.foreach { case (name, (operation, rows), opts, expectedKeys) =>
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_pre_write_validator_${name.replace(' ', '_')}_$enabled").toString
        val pathOpts = Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writeHudi(table, "insert", path, pathOpts)
        writeHudi(rows, operation, path, pathOpts ++ opts ++ validator)
        val seen = RecordCountingPreWriteValidator.seen.get(new StoragePath(path).getName).flatten
        Assertions.assertEquals(expectedKeys, seen.map(_._1.sorted), s"$name: records the pre-write validator saw, dataframe path $enabled")
        seen
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$name: records the pre-write validator saw")
    }
    // A delete of a table without a record key is a prepped delete of the rows read from the table, whose records
    // are given to the write client.
    val byPath = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_pre_write_validator_prepped_delete_$enabled").toString
      val keyless = writeOptions("insert", Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)) -
        DataSourceWriteOptions.RECORDKEY_FIELD.key
      makeDf(table).write.format("hudi").options(keyless).mode(SaveMode.Append).save(path)
      val before = HoodieDataFrameWriter.writeCount(path)
      spark.read.format("hudi").load(path).where("key = 'v2'").write.format("hudi")
        .options(keyless ++ validator + (DataSourceWriteOptions.OPERATION.key -> "delete"))
        .mode(SaveMode.Append).save(path)
      Assertions.assertEquals(before + (if (enabled.toBoolean) 1 else 0), HoodieDataFrameWriter.writeCount(path),
        s"prepped delete: the write did not take the expected write path, dataframe path $enabled")
      Assertions.assertEquals(Seq("v1", "v3"), spark.read.format("hudi").load(path).select("key").collect().map(_.getString(0)).sorted.toSeq)
      val seen = RecordCountingPreWriteValidator.seen.get(new StoragePath(path).getName).flatten
      Assertions.assertEquals(Some(1), seen.map(_._1.size), s"prepped delete: records the pre-write validator saw, dataframe path $enabled")
      seen.map(_._2)
    }
    Assertions.assertEquals(byPath(1), byPath.head, "prepped delete: records the pre-write validator saw")
  }

  /** The name of the base path of a table, by which the recording test classes key what they record. */
  private def tableNameOf(path: String): String = new StoragePath(path).getName

  @Test
  def testConcurrentWritersOfAFileGroupOnBothPaths(): Unit = {
    // A writer is held inside its write tasks, after its merge handle has created its marker, while a
    // second writer updates the same file group. With early conflict detection the second writer
    // finds the marker and fails; without it the second writer commits and the first one fails
    // its conflict resolution at commit.
    val multiWriter = Map(
      "hoodie.write.concurrency.mode" -> "optimistic_concurrency_control",
      "hoodie.write.lock.provider" -> "org.apache.hudi.client.transaction.lock.InProcessLockProvider",
      "hoodie.cleaner.policy.failed.writes" -> "LAZY",
      "hoodie.write.markers.type" -> "DIRECT",
      // Records of the record path are Spark records, which it writes with the held write support.
      "hoodie.write.record.merge.custom.implementation.classes" -> "org.apache.hudi.DefaultSparkRecordMerger")
    Seq(true, false).foreach { earlyDetection =>
      val byPath = Seq("true", "false").map { enabled =>
        val what = s"early conflict detection $earlyDetection, dataframe path $enabled"
        val path = tempDir.resolve(s"test_table_concurrent_writers_${earlyDetection}_$enabled").toString
        val opts = multiWriter ++ Map(
          "hoodie.write.concurrency.early.conflict.detection.enable" -> earlyDetection.toString,
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writeHudi(Seq(("w1", "p1", 1L, "a1"), ("w2", "p1", 1L, "a2")), "insert", path, opts)
        val held = BlockingRowWriteSupport.hold(tableNameOf(path))
        val first = new java.util.concurrent.FutureTask[Option[Throwable]](() => {
          try {
            writeHudi(Seq(("w1", "p1", 2L, "b1")), "upsert", path, opts ++ Map(
              "hoodie.parquet.spark.row.write.support.class" -> classOf[BlockingRowWriteSupport].getName,
              BlockingRowWriteSupport.TABLE -> tableNameOf(path)))
            None
          } catch {
            case e: Throwable => Some(e)
          }
        })
        new Thread(first).start()
        Assertions.assertTrue(held.reached.await(120, java.util.concurrent.TimeUnit.SECONDS), s"$what: the first writer was not held")
        val second = try {
          writeHudi(Seq(("w2", "p1", 2L, "b2")), "upsert", path, opts)
          None
        } catch {
          case e: Throwable => Some(e)
        } finally {
          held.release.countDown()
        }
        val firstOutcome = first.get(300, java.util.concurrent.TimeUnit.SECONDS)
        // The Hudi failures in the causes of each writer's failure.
        def hudiFailures(error: Option[Throwable]): Seq[String] = error.toSeq
          .flatMap(e => Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq)
          .map(_.getClass.getName).filter(_.startsWith("org.apache.hudi"))
        (hudiFailures(firstOutcome), hudiFailures(second), readAsMap(path))
      }
      val (firstFailures, secondFailures, rows) = byPath.head
      if (earlyDetection) {
        Assertions.assertEquals(Seq.empty, firstFailures, s"early conflict detection: failures of the first writer")
        Assertions.assertTrue(secondFailures.contains(classOf[HoodieEarlyConflictDetectionException].getName),
          s"early conflict detection: failures of the second writer $secondFailures")
        Assertions.assertEquals(Map("w1" -> (2L, "b1", "w1"), "w2" -> (1L, "a2", "w2")), rows, "early conflict detection: rows")
      } else {
        Assertions.assertTrue(firstFailures.contains(classOf[HoodieWriteConflictException].getName),
          s"conflict resolution: failures of the first writer $firstFailures")
        Assertions.assertEquals(Seq.empty, secondFailures, s"conflict resolution: failures of the second writer")
        Assertions.assertEquals(Map("w1" -> (1L, "a1", "w1"), "w2" -> (2L, "b2", "w2")), rows, "conflict resolution: rows")
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"early conflict detection $earlyDetection: failures and rows")
    }
  }

  /** The completed instants of the active timeline by action, and the number of archived ones. */
  private def timelineShape(path: String): (Map[String, Int], Int) = {
    val metaClient = metaClientOf(path)
    val active = metaClient.getActiveTimeline.filterCompletedInstants().getInstants.asScala.toSeq
    val archived = metaClient.getArchivedTimeline.getInstants.asScala.size
    (active.groupBy(_.getAction).map { case (action, instants) => action -> instants.size }, archived)
  }

  @Test
  def testTableServicesAfterEachWriteOnBothPaths(): Unit = {
    // (arm, table type, options, the action the service completes)
    val arms: Seq[(String, String, Map[String, String], String)] = Seq(
      ("inline_compaction", "MERGE_ON_READ", Map("hoodie.compact.inline" -> "true",
        "hoodie.compact.inline.max.delta.commits" -> "2"), HoodieTimeline.COMMIT_ACTION),
      ("inline_clustering", "COPY_ON_WRITE", Map("hoodie.clustering.inline" -> "true",
        "hoodie.clustering.inline.max.commits" -> "2"), HoodieTimeline.REPLACE_COMMIT_ACTION),
      ("inline_clean", "COPY_ON_WRITE", Map("hoodie.clean.automatic" -> "true",
        "hoodie.cleaner.commits.retained" -> "1"), HoodieTimeline.CLEAN_ACTION),
      ("async_clean", "COPY_ON_WRITE", Map("hoodie.clean.automatic" -> "true", "hoodie.clean.async.enabled" -> "true",
        "hoodie.cleaner.commits.retained" -> "1"), HoodieTimeline.CLEAN_ACTION),
      ("archival", "COPY_ON_WRITE", Map("hoodie.clean.automatic" -> "true", "hoodie.cleaner.commits.retained" -> "1",
        "hoodie.keep.min.commits" -> "2", "hoodie.keep.max.commits" -> "3"), HoodieTimeline.CLEAN_ACTION))
    val writes = Seq(
      "insert" -> Seq(("s1", "p1", 1L, "a1"), ("s2", "p1", 1L, "a2"), ("s3", "p2", 1L, "a3")),
      "upsert" -> Seq(("s1", "p1", 2L, "b1"), ("s4", "p2", 2L, "b4")),
      "upsert" -> Seq(("s2", "p1", 3L, "c2"), ("s3", "p2", 3L, "c3")),
      "upsert" -> Seq(("s1", "p1", 4L, "d1")),
      "delete" -> Seq(("s4", "p2", 5L, "b4")),
      "upsert" -> Seq(("s2", "p1", 6L, "e2"), ("s5", "p3", 6L, "e5")))
    for ((arm, tableType, armOpts, action) <- arms; server <- Seq("true", "false")) {
      val what = s"$arm, timeline server $server"
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_services_${arm}_${server}_$enabled").toString
        val opts = Map("hoodie.compact.inline" -> "false") ++ armOpts ++ Map(
          DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
          "hoodie.embed.timeline.server" -> server,
          // Every file group takes the inserts of its partition, so clustering has small file groups to rewrite.
          "hoodie.clustering.plan.strategy.small.file.limit" -> "1073741824",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writes.foreach { case (operation, rows) => writeHudi(rows, operation, path, opts) }
        val (actions, archived) = timelineShape(path)
        Assertions.assertTrue(actions.getOrElse(action, 0) > 0, s"$what: no completed $action, dataframe path $enabled: $actions")
        if (arm == "archival") {
          Assertions.assertTrue(archived > 0, s"$what: nothing archived, dataframe path $enabled")
        }
        (actions, archived, readAsMap(path))
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$what: completed instants by action, archived instants and rows")
    }
  }

  @Test
  def testCallbacksAndCommitMetricsOfEachWriteOnBothPaths(): Unit = {
    val writes = Seq(
      "insert" -> Seq(("b1", "p1", 1L, "a1"), ("b2", "p1", 1L, "a2"), ("b3", "p2", 1L, "a3")),
      "upsert" -> Seq(("b1", "p1", 2L, "b1"), ("b4", "p3", 2L, "b4")),
      "delete" -> Seq(("b2", "p1", 3L, "a2")))
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_callbacks_${tableType}_$enabled").toString
        val opts = Map(
          DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
          "hoodie.compact.inline" -> "false",
          "hoodie.write.commit.callback.on" -> "true",
          "hoodie.write.commit.callback.class" -> classOf[RecordingCommitCallback].getName,
          "hoodie.client.init.callback.classes" -> classOf[RecordingClientInitCallback].getName,
          "hoodie.metrics.on" -> "true",
          "hoodie.metrics.reporter.type" -> "CONSOLE",
          "hoodie.metrics.reporter.class" -> classOf[RecordingMetricsReporter].getName,
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writes.map { case (operation, rows) =>
          val name = tableNameOf(path)
          val initsBefore = RecordingClientInitCallback.count(name)
          val callbacksBefore = RecordingCommitCallback.messages(name).size
          writeHudi(rows, operation, path, opts)
          val instant = commitsOf(path).last._1
          val callbacks = RecordingCommitCallback.messages(name)
          Assertions.assertEquals(instant.requestedTime, callbacks.last.getCommitTime, s"$operation: the commit callback of the last write")
          (operation,
            RecordingClientInitCallback.count(name) - initsBefore,
            callbacks.size - callbacksBefore,
            callbacks.last.getCommitActionType.orElse(null),
            callbacks.last.getHoodieWriteStat.asScala.map(stat => (stat.getPartitionPath, stat.getNumWrites, stat.getNumDeletes,
              stat.getNumUpdateWrites, stat.getNumInserts)).sorted.toList,
            RecordingMetricsReporter.commitGauges(path, instant.getAction))
        }
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$tableType: callbacks and commit metrics of each write")
      byPath.head.foreach { case (operation, inits, callbacks, _, _, gauges) =>
        Assertions.assertTrue(inits > 0, s"$tableType $operation: no client init callback")
        Assertions.assertEquals(1, callbacks, s"$tableType $operation: commit callbacks")
        // The commit of a delete leaves no counts of records and files among the gauges, on either path.
        Assertions.assertTrue(operation == "delete" || gauges.nonEmpty, s"$tableType $operation: no commit metrics")
      }
    }
  }

  @Test
  def testSchemaEvolutionOnWriteOnBothPaths(): Unit = {
    val base = StructType(Seq(StructField("key", StringType, nullable = false), StructField("partition", StringType, nullable = false),
      StructField("ts", LongType, nullable = false), StructField("value", StringType), StructField("n", IntegerType)))
    // (case, schema of the second write, its rows, options)
    val cases: Seq[(String, StructType, Seq[Row], Map[String, String])] = Seq(
      ("added column", base.add(StructField("extra", StringType)),
        Seq(Row("e1", "p1", 2L, "b1", 2, "x1"), Row("e3", "p2", 2L, "b3", 3, "x3")), Map.empty),
      ("widened type", StructType(base.fields.map(f => if (f.name == "n") StructField("n", LongType) else f)),
        Seq(Row("e1", "p1", 2L, "b1", 5000000000L), Row("e3", "p2", 2L, "b3", 3L)), Map.empty),
      ("missing column set to null", StructType(base.fields.filterNot(_.name == "value")),
        Seq(Row("e1", "p1", 2L, 2), Row("e3", "p2", 2L, 3)), Map("hoodie.write.set.null.for.missing.columns" -> "true")))
    for ((name, secondSchema, secondRows, caseOpts) <- cases; tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ")) {
      val what = s"$name, $tableType"
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_schema_evolution_${name.replace(' ', '_')}_${tableType}_$enabled").toString
        val opts = Map(DataSourceWriteOptions.TABLE_TYPE.key -> tableType, "hoodie.compact.inline" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled) ++ caseOpts
        Seq(("insert", base, Seq(Row("e1", "p1", 1L, "a1", 1), Row("e2", "p1", 1L, "a2", 1))), ("upsert", secondSchema, secondRows))
          .foreach { case (operation, writeSchema, rows) =>
            val writes = HoodieDataFrameWriter.writeCount(path)
            spark.createDataFrame(rows.asJava, writeSchema).write.format("hudi").options(writeOptions(operation, opts))
              .mode(SaveMode.Append).save(path)
            Assertions.assertEquals(writes + (if (enabled.toBoolean) 1 else 0), HoodieDataFrameWriter.writeCount(path),
              s"$what: the write did not take the expected write path, dataframe path $enabled")
          }
        val table = spark.read.format("hudi").load(path)
        val columns = table.schema.fields.filterNot(_.name.startsWith("_hoodie")).map(f => s"${f.name} ${f.dataType.simpleString}").toSeq
        (columns, table.drop(HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq: _*).collect().map(_.toString).sorted.toSeq)
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$what: table schema and rows")
    }
  }

  @Test
  def testTableUpgradeOnWriteOnBothPaths(): Unit = {
    Seq("6", "8").foreach { version =>
      Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
        val what = s"version $version, $tableType"
        val byPath = Seq("true", "false").map { enabled =>
          val path = tempDir.resolve(s"test_table_upgrade_${version}_${tableType}_$enabled").toString
          val opts = Map(DataSourceWriteOptions.TABLE_TYPE.key -> tableType, "hoodie.compact.inline" -> "false",
            DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
          writeHudi(Seq(("u1", "p1", 1L, "a1"), ("u2", "p1", 1L, "a2"), ("u3", "p2", 1L, "a3")), "insert", path,
            opts + ("hoodie.write.table.version" -> version))
          Assertions.assertEquals(version.toInt, metaClientOf(path).getTableConfig.getTableVersion.versionCode, s"$what: table version")
          writeHudi(Seq(("u1", "p1", 2L, "b1"), ("u4", "p2", 2L, "b4")), "upsert", path, opts)
          writeHudi(Seq(("u2", "p1", 3L, "a2")), "delete", path, opts)
          (metaClientOf(path).getTableConfig.getTableVersion, readAsMap(path))
        }
        Assertions.assertEquals(HoodieTableVersion.current, byPath.head._1, s"$what: table version after the writes")
        Assertions.assertEquals(byPath(1), byPath.head, s"$what: table version and rows")
      }
    }
  }

  @Test
  def testPartitionTtlAfterAWriteOnBothPaths(): Unit = {
    val byPath = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"test_table_partition_ttl_$enabled").toString
      val opts = Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
      writeHudi(Seq(("t1", "p1", 1L, "a1"), ("t2", "p2", 1L, "a2"), ("t3", "p3", 1L, "a3")), "insert", path, opts)
      writeHudi(Seq(("t1", "p1", 2L, "b1"), ("t4", "p2", 2L, "b4")), "upsert", path, opts ++ Map(
        "hoodie.partition.ttl.inline" -> "true",
        "hoodie.partition.ttl.strategy.class" -> classOf[ExpireSelectedPartitionsStrategy].getName,
        "hoodie.partition.ttl.strategy.partition.selected" -> "p2"))
      val (actions, _) = timelineShape(path)
      (actions, readAsMap(path))
    }
    Assertions.assertEquals(Map("t1" -> (2L, "b1", "t1"), "t3" -> (1L, "a3", "t3")), byPath.head._2, "rows after the partition expired")
    Assertions.assertEquals(byPath(1), byPath.head, "completed instants by action and rows")
  }

  @Test
  def testKeyGeneratorsOnBothPaths(): Unit = {
    // (case, options)
    val cases: Seq[(String, Map[String, String])] = Seq(
      ("complex", Map(DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key,ts",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.ComplexKeyGenerator")),
      ("complex hive style", Map(DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key,partition",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition,ts",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.ComplexKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning" -> "true")),
      ("custom", Map(DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition:simple,ts:timestamp",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.CustomKeyGenerator",
        "hoodie.keygen.timebased.timestamp.type" -> "EPOCHMILLISECONDS",
        "hoodie.keygen.timebased.output.dateformat" -> "yyyyMMdd")),
      ("non-partitioned", Map(DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator")),
      ("non-partitioned global index", Map(DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.index.type" -> "GLOBAL_SIMPLE")))
    val writes = Seq(
      "insert" -> Seq(("k1", "p1", 1L, "a1"), ("k2", "p1", 1L, "a2"), ("k3", "p2", 1L, "a3")),
      "upsert" -> Seq(("k1", "p1", 1L, "b1"), ("k4", "p2", 2L, "b4")),
      "delete" -> Seq(("k2", "p1", 1L, "a2")))
    for ((name, caseOpts) <- cases; tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ")) {
      val byPath = Seq("true", "false").map { enabled =>
        val path = tempDir.resolve(s"test_table_key_generators_${name.replaceAll("[ -]", "_")}_${tableType}_$enabled").toString
        val opts = caseOpts ++ Map(DataSourceWriteOptions.TABLE_TYPE.key -> tableType, "hoodie.compact.inline" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled)
        writes.foreach { case (operation, rows) => writeHudi(rows, operation, path, opts) }
        spark.read.format("hudi").load(path).select("_hoodie_record_key", "_hoodie_partition_path", "key", "ts", "value")
          .collect().map(_.toString).sorted.toSeq
      }
      Assertions.assertEquals(byPath(1), byPath.head, s"$name, $tableType: keys, partition paths and rows")
      Assertions.assertEquals(3, byPath.head.size, s"$name, $tableType: rows")
    }
  }
}

/** What a write left between its write tasks and its commit, as [[WriteInspectingValidator]] saw it. */
case class WriteInspection(instantTime: String,
                           markers: Map[String, String],
                           markerTypeFile: Option[String],
                           dataFiles: Set[String],
                           statusClasses: Set[String],
                           stats: Seq[HoodieWriteStat])

/**
 * A pre-commit validator that records, for each write, the markers by data file name and IO type,
 * the marker type file, the data files on storage, and the write statuses. With
 * [[WriteInspectingValidator.FAIL]] set, it then fails the write, which leaves it inflight.
 */
class WriteInspectingValidator(table: HoodieSparkTable[_], context: HoodieEngineContext, config: HoodieWriteConfig)
  extends SparkPreCommitValidator[AnyRef, AnyRef, AnyRef, HoodieData[WriteStatus]](
    table.asInstanceOf[HoodieSparkTable[AnyRef]], context, config) {

  override def validate(instantTime: String,
                        writeResult: HoodieWriteMetadata[HoodieData[WriteStatus]],
                        before: Dataset[Row],
                        after: Dataset[Row]): Unit = {
    val statuses = writeResult.getWriteStatuses.collectAsList().asScala.toSeq
    val markers = WriteMarkersFactory.get(config.getMarkersType, table, instantTime).allMarkerFilePaths().asScala.map { marker =>
      val name = marker.substring(marker.lastIndexOf('/') + 1)
      WriteMarkers.stripMarkerSuffix(name) -> name.substring(name.lastIndexOf('.') + 1)
    }.toMap
    val storage = table.getMetaClient.getStorage
    val markerDir = table.getMetaClient.getMarkerFolderPath(instantTime)
    val markerTypeFile = if (storage.exists(new StoragePath(markerDir, MarkerUtils.MARKER_TYPE_FILENAME))) {
      Some(MarkerUtils.readMarkerType(storage, markerDir).get.name)
    } else {
      None
    }
    val basePath = Paths.get(table.getMetaClient.getBasePath.toUri.getPath)
    WriteInspectingValidator.inspections.put(table.getMetaClient.getBasePath.getName, WriteInspection(instantTime, markers,
      markerTypeFile, WriteInspectingValidator.dataFiles(basePath), statuses.map(_.getClass.getName).toSet, statuses.map(_.getStat)))
    if (config.getProps.getBoolean(WriteInspectingValidator.FAIL, false)) {
      throw new HoodieValidationException(s"Failing the write of $instantTime")
    }
  }

  override protected def validateRecordsBeforeAndAfter(before: Dataset[Row], after: Dataset[Row], partitionsAffected: java.util.Set[String]): Unit = {
  }
}

object WriteInspectingValidator {

  /** Whether the validator fails the write once it has recorded it. */
  val FAIL = "hoodie.test.write.inspecting.validator.fail"

  /** The inspection of the last write of each table, by the name of its base path. */
  val inspections = new ConcurrentHashMap[String, WriteInspection]()

  def last(basePath: String): WriteInspection = inspections.get(new StoragePath(basePath).getName)

  /** The data files of the table, by path relative to it. */
  def dataFiles(basePath: Path): Set[String] = Files.walk(basePath).iterator().asScala
    .filter(file => Files.isRegularFile(file) && !basePath.relativize(file).toString.startsWith(".hoodie"))
    .map(file => basePath.relativize(file).toString)
    .filter(file => file.endsWith(".parquet") || FSUtils.isLogFile(new StoragePath(file).getName))
    .toSet
}

/** A write support that fails the write of the row with the record key [[FailingRowWriteSupport.KEY]] names. */
class FailingRowWriteSupport(conf: Configuration, structType: StructType, bloomFilterOpt: HOption[BloomFilter], config: HoodieConfig)
  extends HoodieRowParquetWriteSupport(conf, structType, bloomFilterOpt, config) {

  private val failingKey = config.getString(FailingRowWriteSupport.KEY)
  private val everyAttempt = config.getBooleanOrDefault(FailingRowWriteSupport.EVERY_ATTEMPT, false)

  override def write(row: InternalRow): Unit = {
    val task = TaskContext.get()
    if (failingKey != null && task != null && (everyAttempt || task.attemptNumber() == 0)
      && row.numFields > HoodieRecord.RECORD_KEY_META_FIELD_ORD && !row.isNullAt(HoodieRecord.RECORD_KEY_META_FIELD_ORD)
      && row.getUTF8String(HoodieRecord.RECORD_KEY_META_FIELD_ORD).toString == failingKey) {
      FailingRowWriteSupport.failures.incrementAndGet()
      throw new IllegalStateException(s"Failing the write of $failingKey in attempt ${task.attemptNumber()}")
    }
    super.write(row)
  }
}

object FailingRowWriteSupport {

  val KEY = "hoodie.test.failing.write.support.key"

  /** Whether every attempt of the task fails, rather than only its first. */
  val EVERY_ATTEMPT = "hoodie.test.failing.write.support.every.attempt"

  val failures = new AtomicInteger()
}

/** A write status class of the user's. */
class TaggedWriteStatus(trackSuccessRecords: java.lang.Boolean, failureFraction: java.lang.Double, isMetadataTable: java.lang.Boolean)
  extends WriteStatus(trackSuccessRecords, failureFraction, isMetadataTable)

/** A pre-write validator that records the records it was given, by the name of the base path. */
class RecordCountingPreWriteValidator extends PreWriteValidator {

  override def validate[T](instantTime: String,
                           writeOperationType: WriteOperationType,
                           metaClient: HoodieTableMetaClient,
                           writeConfig: HoodieWriteConfig,
                           engineContext: HoodieEngineContext,
                           recordsOpt: HOption[HoodieData[HoodieRecord[T]]]): Unit = {
    RecordCountingPreWriteValidator.seen.put(metaClient.getBasePath.getName, if (recordsOpt.isPresent) {
      val records = HoodieJavaRDD.getJavaRDD(recordsOpt.get).rdd.map(record => (record.getRecordKey, record.getClass.getName)).collect()
      Some((records.map(_._1).toSeq, records.map(_._2).toSet))
    } else {
      None
    })
  }
}

object RecordCountingPreWriteValidator {
  /** The record keys and record classes the validator was given, by the name of the base path. */
  val seen: scala.collection.concurrent.Map[String, Option[(Seq[String], Set[String])]] =
    new ConcurrentHashMap[String, Option[(Seq[String], Set[String])]]().asScala
}

/** A key generator of the user's that appends column `e1`, which no key generator option names, to the record key. */
class KeyWithColumnE1KeyGenerator(props: TypedProperties) extends SimpleKeyGenerator(props) {

  override def getRecordKey(record: GenericRecord): String = super.getRecordKey(record) + "@" + record.get("e1")

  override def getRecordKey(row: Row): String = super.getRecordKey(row) + "@" + row.getAs[String]("e1")

  override def getRecordKey(row: InternalRow, schema: StructType): UTF8String =
    UTF8String.fromString(super.getRecordKey(row, schema).toString + "@" + row.getString(schema.fieldIndex("e1")))
}

/** A pre-write validator that fails every write. */
class FailingPreWriteValidator extends PreWriteValidator {

  override def validate[T](instantTime: String,
                           writeOperationType: WriteOperationType,
                           metaClient: HoodieTableMetaClient,
                           writeConfig: HoodieWriteConfig,
                           engineContext: HoodieEngineContext,
                           recordsOpt: HOption[HoodieData[HoodieRecord[T]]]): Unit =
    throw new HoodieValidationException(s"Failing the write of $instantTime")
}

/** A write support that holds the first write of a row of the table [[BlockingRowWriteSupport.TABLE]] names until released. */
class BlockingRowWriteSupport(conf: Configuration, structType: StructType, bloomFilterOpt: HOption[BloomFilter], config: HoodieConfig)
  extends HoodieRowParquetWriteSupport(conf, structType, bloomFilterOpt, config) {

  private val table = config.getString(BlockingRowWriteSupport.TABLE)

  override def write(row: InternalRow): Unit = {
    Option(table).flatMap(name => Option(BlockingRowWriteSupport.holds.remove(name))).foreach { hold =>
      hold.reached.countDown()
      hold.release.await(300, java.util.concurrent.TimeUnit.SECONDS)
    }
    super.write(row)
  }
}

object BlockingRowWriteSupport {

  val TABLE = "hoodie.test.blocking.write.support.table"

  /** The first write of a row reached the hold, and the hold is released. */
  case class Hold(reached: java.util.concurrent.CountDownLatch, release: java.util.concurrent.CountDownLatch)

  private val holds = new ConcurrentHashMap[String, Hold]()

  /** Holds the next write of a row of the table named `table`. */
  def hold(table: String): Hold = {
    val hold = Hold(new java.util.concurrent.CountDownLatch(1), new java.util.concurrent.CountDownLatch(1))
    holds.put(table, hold)
    hold
  }
}

/** A commit callback that records the messages of each table, by the name of its base path. */
class RecordingCommitCallback(config: HoodieWriteConfig) extends HoodieWriteCommitCallback {

  override def call(message: HoodieWriteCommitCallbackMessage): Unit =
    RecordingCommitCallback.recorded.computeIfAbsent(new StoragePath(message.getBasePath).getName,
      (_: String) => new java.util.concurrent.CopyOnWriteArrayList[HoodieWriteCommitCallbackMessage]()).add(message)
}

object RecordingCommitCallback {
  private val recorded = new ConcurrentHashMap[String, java.util.List[HoodieWriteCommitCallbackMessage]]()

  def messages(table: String): Seq[HoodieWriteCommitCallbackMessage] =
    Option(recorded.get(table)).map(_.asScala.toSeq).getOrElse(Seq.empty)
}

/** A client init callback that counts the clients of each table, by the name of its base path. */
class RecordingClientInitCallback extends HoodieClientInitCallback {

  override def call(hoodieClient: BaseHoodieClient): Unit =
    RecordingClientInitCallback.counts.computeIfAbsent(new StoragePath(hoodieClient.getConfig.getBasePath).getName,
      (_: String) => new AtomicInteger()).incrementAndGet()
}

object RecordingClientInitCallback {
  private val counts = new ConcurrentHashMap[String, AtomicInteger]()

  def count(table: String): Int = Option(counts.get(table)).map(_.get).getOrElse(0)
}

/** A metrics reporter that keeps the registry of each table, by its base path. */
class RecordingMetricsReporter(props: Properties, registry: MetricRegistry) extends CustomizableMetricsReporter(props, registry) {

  RecordingMetricsReporter.registries.put(new StoragePath(props.getProperty("hoodie.base.path")).toUri.getPath, registry)

  override def start(): Unit = {}

  override def report(): Unit = {}

  override def stop(): Unit = {}
}

object RecordingMetricsReporter {
  private val registries = new ConcurrentHashMap[String, MetricRegistry]()

  /**
   * The commit metrics of `action` of the table at `path` that count records and files, the last
   * commit's: durations, times, instants and byte sizes are left out.
   */
  def commitGauges(path: String, action: String): Map[String, Any] =
    Option(registries.get(new StoragePath(path).toUri.getPath)).map(_.getGauges.asScala.toMap).getOrElse(Map.empty)
      .collect { case (name, gauge) if name.contains(s".$action.") && !name.matches("(?i).*(time|duration|byte|size|instant).*") =>
        name.substring(name.indexOf(s".$action.") + 1) -> gauge.getValue
      }
}

/** A partition TTL strategy that expires the partitions it is given. */
class ExpireSelectedPartitionsStrategy(table: HoodieTable[_, _, _, _], instantTime: String)
  extends PartitionTTLStrategy(table, instantTime) {

  override def getExpiredPartitionPaths: java.util.List[String] = getPartitionPathsForTTL
}
