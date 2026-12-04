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

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, HoodieFileIndex, HoodieSchemaConversionUtils, PartitionStatsIndexSupport}
import org.apache.hudi.DataSourceWriteOptions.{PARTITIONPATH_FIELD, RECORDKEY_FIELD}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.model.HoodieTableType
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.spark.sql.{HoodieCatalystExpressionUtils, Row, SaveMode, SparkSession}
import org.apache.spark.sql.types.{DoubleType, FloatType, IntegerType, StringType, StructField, StructType}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Tag}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{EnumSource, ValueSource}

import scala.collection.JavaConverters._

/**
 * Data skipping over files whose column statistics Parquet does not give: a FLOAT / DOUBLE column holding NaN
 * (apache/hudi#18754) and a string column whose min and max reach 4 KB together (apache/hudi#18755). Skipping is
 * an optimization, so every query must return the same rows with it as without it.
 */
@Tag("functional")
class TestDataSkippingWithUnreliableColStats extends HoodieSparkClientTestBase {

  var spark: SparkSession = _

  private val schema = StructType(Seq(
    StructField("rk", IntegerType, nullable = false),
    StructField("p", StringType, nullable = false),
    StructField("s", StringType, nullable = true),
    StructField("d", DoubleType, nullable = true),
    StructField("f", FloatType, nullable = true)))

  // Parquet writes no statistics for a chunk whose min and max reach 4 KB together
  private val longString = "Y" * 4096

  private def options(tableType: HoodieTableType): Map[String, String] = Map(
    "hoodie.insert.shuffle.parallelism" -> "2",
    "hoodie.upsert.shuffle.parallelism" -> "2",
    RECORDKEY_FIELD.key -> "rk",
    PARTITIONPATH_FIELD.key -> "p",
    HoodieTableConfig.ORDERING_FIELDS.key -> "rk",
    HoodieWriteConfig.TBL_NAME.key -> "hoodie_unreliable_col_stats",
    DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name,
    HoodieMetadataConfig.ENABLE.key -> "true",
    HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true",
    HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key -> "true",
    HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key -> "s,d,f",
    "hoodie.compact.inline" -> "false",
    // One file per insert, so that files with and without statistics share a partition
    "hoodie.parquet.small.file.limit" -> "0")

  @BeforeEach
  override def setUp(): Unit = {
    initPath()
    // Fail a query whose index lookup fails, rather than fall back to listing every file
    initQueryIndexConf()
    initSparkContexts()
    spark = sqlContext.sparkSession
    initHoodieStorage()
  }

  @AfterEach
  override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
  }

  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testNaNInBaseFile(tableType: HoodieTableType): Unit = {
    val opts = options(tableType)
    insert(opts, (0 until 5).map(k => Row(k, "P1", "a", k.toDouble, k.toFloat)))
    insert(opts, (0 until 5).map(k => Row(10 + k, "P1", "b", 300.0 + k, 300.0f + k)) :+ Row(20, "P1", "b", Double.NaN, Float.NaN))
    insert(opts, Seq(Row(30, "P1", "c", Double.NaN, Float.NaN), Row(31, "P1", "c", Double.NaN, null)))
    insert(opts, (0 until 5).map(k => Row(40 + k, "P2", "d", 100.0 + k, 100.0f + k)))

    // Spark orders NaN above every other value, so `> 250` matches the NaN rows
    Seq("d > 250", "d >= 309", "d = double('NaN')", "d < 1", "d != 300.0", "d IS NULL", "d IS NOT NULL",
      "f > 250", "f = float('NaN')", "f IS NULL", "s = 'b'"
    ).foreach(assertSameRowsWithSkipping)
    assertEquals(Set(20, 30, 31), rows("d > 1000", skipping = true))
    // Files with statistics are still pruned: the first one in P1 and the one in P2
    assertCandidateFiles("d >= 309", 2, 4)
    assertCandidateFiles("d < 1", 3, 4)

    // The bounds of the other files in P1 would prune the partition for `d > 1000`
    assertFalse(partitionStats("d").contains("P1"))
    assertTrue(partitionStats("d").contains("P2"))
  }

  /**
   * Below table version 10, the stats of a log file come from its records rather than from Parquet: NaN is the max.
   */
  @ParameterizedTest
  @ValueSource(ints = Array(9, 10))
  def testNaNInMergeOnReadLogFile(tableVersion: Int): Unit = {
    val opts = options(HoodieTableType.MERGE_ON_READ) + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString)
    insert(opts, Seq(Row(1, "P1", "a", 1.0, 1.0f), Row(2, "P1", "a", 2.0, 2.0f), Row(3, "P1", "a", 3.0, 3.0f)))
    insert(opts, Seq(Row(4, "P1", "b", 4.0, 4.0f), Row(5, "P1", "b", Double.NaN, Float.NaN)))
    write(opts, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL, Seq(Row(1, "P1", "a", 1.5, 1.5f), Row(2, "P1", "a", Double.NaN, Float.NaN)))
    assertTrue(listFiles("P1").exists(_.contains(".log.")), s"expected a log file in ${listFiles("P1")}")

    Seq("d > 250", "d = double('NaN')", "d < 2", "f > 250", "f = float('NaN')").foreach(assertSameRowsWithSkipping)
    assertEquals(Set(2, 5), rows("d > 250", skipping = true))
  }

  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testStringWithoutStatistics(tableType: HoodieTableType): Unit = {
    val opts = options(tableType)
    insert(opts, (0 until 5).map(k => Row(k, "P1", s"short_$k", k.toDouble, k.toFloat)))
    insert(opts, Seq(Row(10, "P1", "Y", 1.0, 1.0f), Row(11, "P1", longString, 2.0, 2.0f), Row(12, "P1", null, 3.0, 3.0f)))
    insert(opts, Seq(Row(20, "P1", "Y", 1.0, 1.0f), Row(21, "P1", longString, 2.0, 2.0f)))
    insert(opts, (0 until 5).map(k => Row(30 + k, "P2", s"other_$k", k.toDouble, k.toFloat)))

    Seq("s = 'Y'", "s IN ('Y', 'Z')", "s > 'X'", "s LIKE 'Y%'", "s IS NULL", "s IS NOT NULL", "s = 'short_2'", "d = 2.0"
    ).foreach(assertSameRowsWithSkipping)
    assertEquals(Set(10, 20), rows("s = 'Y'", skipping = true))
    assertEquals(Set(12), rows("s IS NULL", skipping = true))
    // Files with statistics are still pruned: the one in P2 by its partition and file stats, the first one in P1
    // by its file stats only
    assertCandidateFiles("s = 'short_2'", 3, 4)
    assertCandidateFiles("s = 'other_2'", 3, 4)

    // The bounds of the short strings in P1 would prune the partition for `s = 'Y'`
    assertFalse(partitionStats("s").contains("P1"))
    assertTrue(partitionStats("s").contains("P2"))
  }

  private def insert(opts: Map[String, String], rows: Seq[Row]): Unit =
    write(opts, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL, rows)

  private def write(opts: Map[String, String], operation: String, rows: Seq[Row]): Unit =
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema).write.format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .mode(if (storage.exists(new org.apache.hudi.storage.StoragePath(basePath, ".hoodie"))) SaveMode.Append else SaveMode.Overwrite)
      .save(basePath)

  private def listFiles(partition: String): Seq[String] =
    storage.listDirectEntries(new org.apache.hudi.storage.StoragePath(basePath, partition)).asScala.map(_.getPath.getName).toSeq

  private def rows(predicate: String, skipping: Boolean, processingMode: String = HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_IN_MEMORY): Set[Int] =
    spark.read.format("hudi")
      .option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, skipping.toString)
      .option(HoodieMetadataConfig.ENABLE.key, "true")
      .option(HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_OVERRIDE.key, processingMode)
      .load(basePath)
      .where(predicate).select("rk").collect().map(_.getInt(0)).toSet

  private def assertSameRowsWithSkipping(predicate: String): Unit = {
    val expected = rows(predicate, skipping = false)
    Seq(HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_IN_MEMORY, HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_ENGINE)
      .foreach { mode =>
        assertEquals(expected, rows(predicate, skipping = true, mode), s"`$predicate` with data skipping, $mode")
      }
  }

  /**
   * Asserts that data skipping lists the given number of the table's files for the predicate, in memory and on
   * the engine.
   */
  private def assertCandidateFiles(predicate: String, expected: Int, total: Int): Unit = {
    assertEquals(total, candidateFiles(predicate, skipping = false, HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_IN_MEMORY))
    Seq(HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_IN_MEMORY, HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_ENGINE)
      .foreach { mode =>
        assertEquals(expected, candidateFiles(predicate, skipping = true, mode), s"files for `$predicate` with data skipping, $mode")
      }
  }

  private def candidateFiles(predicate: String, skipping: Boolean, processingMode: String): Int = {
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    val tableSchema = spark.read.format("hudi").load(basePath).schema
    val fileIndex = HoodieFileIndex(spark, metaClient, None, Map(
      "path" -> basePath,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> skipping.toString,
      HoodieMetadataConfig.ENABLE.key -> "true",
      HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_OVERRIDE.key -> processingMode), includeLogFiles = true)
    fileIndex.listFiles(Seq.empty, Seq(HoodieCatalystExpressionUtils.resolveExpr(spark, predicate, tableSchema)))
      .flatMap(_.files).size
  }

  /** The partition stats of the column, by partition. */
  private def partitionStats(column: String): Map[String, AnyRef] = {
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    val tableSchema = spark.read.format("hudi").load(basePath).schema
    new PartitionStatsIndexSupport(spark, tableSchema,
      HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(tableSchema, "record", ""),
      HoodieMetadataConfig.newBuilder().enable(true).build(), metaClient)
      .loadColumnStatsIndexRecords(Seq(column), shouldReadInMemory = true)
      .collectAsList().asScala.map(stats => stats.getFileName -> stats).toMap
  }
}
