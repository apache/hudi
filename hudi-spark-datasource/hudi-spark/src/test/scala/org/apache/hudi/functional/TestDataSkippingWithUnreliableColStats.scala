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

import org.apache.hudi.{ColumnStatsIndexSupport, DataSourceReadOptions, DataSourceWriteOptions, HoodieFileIndex, HoodieSchemaConversionUtils, PartitionStatsIndexSupport}
import org.apache.hudi.DataSourceWriteOptions.{PARTITIONPATH_FIELD, RECORDKEY_FIELD}
import org.apache.hudi.avro.model.{DoubleWrapper, HoodieMetadataColumnStats, HoodieMetadataRecord, StringWrapper}
import org.apache.hudi.callback.common.WriteStatusValidator
import org.apache.hudi.client.{SparkRDDWriteClient, WriteStatus}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.data.HoodieData
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{DefaultHoodieRecordPayload, HoodieAvroRecord, HoodieFailedWritesCleaningPolicy, HoodieKey, HoodieRecord, HoodieTableType, WriteConcurrencyMode}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.hudi.common.util.{CompactionUtils, Option => HOption}
import org.apache.hudi.config.{HoodieArchivalConfig, HoodieCleanConfig, HoodieCompactionConfig, HoodieIndexConfig, HoodieLockConfig, HoodieWriteConfig}
import org.apache.hudi.core.transaction.lock.InProcessLockProvider
import org.apache.hudi.exception.HoodieUpgradeDowngradeException
import org.apache.hudi.index.{HoodieIndex, HoodieSparkIndexClient}
import org.apache.hudi.metadata.{HoodieBackedTableMetadataWriter, HoodieMetadataPayload, HoodieMetadataWriteUtils, HoodieTableMetadata, HoodieTableMetadataUtil, MetadataPartitionType, SparkMetadataWriterFactory}
import org.apache.hudi.metadata.index.model.IndexPartitionAndRecords
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.upgrade.{SparkUpgradeDowngradeHelper, UpgradeDowngrade}
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.avro.generic.{GenericData, GenericRecord}
import org.apache.spark.sql.{HoodieCatalystExpressionUtils, Row, SaveMode, SparkSession}
import org.apache.spark.sql.types.{DoubleType, FloatType, IntegerType, StringType, StructField, StructType}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Tag, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertNull, assertThrows, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, EnumSource, ValueSource}

import java.util.concurrent.{Executors, Future, TimeUnit}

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
    val logFile = listFiles("P1").find(_.contains(".log."))
    assertTrue(logFile.isDefined, s"expected a log file in ${listFiles("P1")}")
    // Avro 1.12 records holding NaN are not equal
    assertTrue(columnStats("d")(logFile.get).getMaxValue.asInstanceOf[DoubleWrapper].getValue.isNaN)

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

  /**
   * A write at table version 9 stores a file without statistics for a column the same as a write at version 10: no
   * min / max and a null null count.
   */
  @Test
  def testNoStatsAtTableVersion9(): Unit = {
    val opts = options(HoodieTableType.COPY_ON_WRITE) + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> "9")
    insert(opts, (0 until 5).map(k => Row(k, "P1", "a", k.toDouble, k.toFloat)))
    insert(opts, Seq(Row(10, "P1", "b", 300.0, 300.0f), Row(11, "P1", longString, Double.NaN, Float.NaN)))
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    assertEquals(HoodieTableVersion.NINE, metaClient.getTableConfig.getTableVersion)
    val Seq(_, file) = listFiles("P1").filter(_.endsWith(".parquet")).sortBy(FSUtils.getCommitTime)
    Seq("d", "f", "s").foreach { column =>
      val stats = columnStats(column)(file)
      assertNull(stats.getMinValue, column)
      assertNull(stats.getMaxValue, column)
      assertNull(stats.getNullCount, column)
      assertEquals(2L, stats.getValueCount, column)
    }
  }

  /**
   * Below table version 10, column stats and partition stats of FLOAT, DOUBLE, string and binary columns are
   * ignored: older writers stored wrong ones that look valid for a file holding NaN (min = max = 0.0) and a file
   * holding a long string (every value null). Other columns still prune. Upgrading the table to version 10 drops
   * the indexes, and the next write rebuilds them, so they prune these columns again.
   */
  @Test
  def testStatsOfOlderWritersBelowTableVersion10(): Unit = {
    val opts = options(HoodieTableType.COPY_ON_WRITE) + (HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key -> "s,d,rk")
    val optsAt9 = opts + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> "9")
    insert(optsAt9, (0 until 5).map(k => Row(k, "P1", "a", k.toDouble, k.toFloat)))
    insert(optsAt9, (0 until 5).map(k => Row(10 + k, "P1", "b", 300.0 + k, 300.0f + k)) :+ Row(15, "P1", "b", Double.NaN, Float.NaN))
    insert(optsAt9, Seq(Row(20, "P1", "Y", 1.0, 1.0f), Row(21, "P1", longString, 2.0, 2.0f)))
    insert(optsAt9, (0 until 5).map(k => Row(30 + k, "P2", "d", 100.0 + k, 100.0f + k)))
    val Seq(_, nanFile, longStringFile) = listFiles("P1").filter(_.endsWith(".parquet")).sortBy(FSUtils.getCommitTime)
    writeStatsOfOlderWriter(optsAt9, nanFile, longStringFile)
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    assertEquals(HoodieTableVersion.NINE, metaClient.getTableConfig.getTableVersion)

    val predicates = Seq("d > 250", "d = double('NaN')", "d < 1", "s = 'Y'", "s > 'X'", "s IS NULL", "s IS NOT NULL", "rk = 12")
    predicates.foreach(assertSameRowsWithSkipping)
    assertEquals(Set(10, 11, 12, 13, 14, 15), rows("d > 250", skipping = true))
    assertEquals(Set(20), rows("s = 'Y'", skipping = true))
    // The statistics of an INT column still prune, those of a DOUBLE or string column do not
    assertCandidateFiles("rk = 12", 1, 4)
    assertCandidateFiles("rk = 32", 1, 4)
    assertCandidateFiles("d = 100.0", 4, 4)
    assertCandidateFiles("s = 'd'", 4, 4)

    // The upgrade drops both indexes and the write rebuilds them from the files
    insert(opts, (0 until 5).map(k => Row(40 + k, "P2", "e", 500.0 + k, 500.0f + k)))
    val upgraded = HoodieTableMetaClient.reload(metaClient)
    assertEquals(HoodieTableVersion.TEN, upgraded.getTableConfig.getTableVersion)
    assertTrue(upgraded.getTableConfig.getMetadataPartitions.containsAll(java.util.Arrays.asList(
      HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS, HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS)))
    assertNull(columnStats("d")(nanFile).getNullCount)
    assertNull(columnStats("s")(longStringFile).getNullCount)
    predicates.foreach(assertSameRowsWithSkipping)
    // Only the file in P2 holding 100.0 and the NaN file, without statistics for the column, are left
    assertCandidateFiles("d = 100.0", 2, 5)
    assertCandidateFiles("s = 'd'", 2, 5)
    assertCandidateFiles("rk = 12", 1, 5)
    // P1 holds a file without statistics for d and s, so its partition stats leave them out
    assertFalse(partitionStats("d").contains("P1"))
    assertTrue(partitionStats("d").contains("P2"))
    assertFalse(partitionStats("s").contains("P1"))
    assertTrue(partitionStats("rk").contains("P1"))
  }

  /**
   * Stores the column stats and partition stats an older writer stored: min = max = 0.0 with the real null count
   * for the column holding NaN, and every value null for the column holding the long string. The partition stats of
   * P1 aggregate them.
   */
  private def writeStatsOfOlderWriter(opts: Map[String, String], nanFile: String, longStringFile: String): Unit = {
    val d = columnStats("d")(nanFile)
    val s = columnStats("s")(longStringFile)
    def partitionRecord(template: HoodieMetadataColumnStats, min: Any, max: Any, nullCount: Long, valueCount: Long): HoodieRecord[_] =
      statsRecord(MetadataPartitionType.PARTITION_STATS, HoodieTableMetadataUtil.getPartitionStatsIndexKey("P1", template.getColumnName),
        template, "P1", min, max, nullCount, valueCount)
    commitStats(opts,
      Seq(fileStatsRecord(d, 0.0, 0.0, 0L), fileStatsRecord(s, null, null, s.getValueCount)),
      Seq(partitionRecord(d, 0.0, 4.0, 0L, 13L), partitionRecord(s, "a", "b", 2L, 13L)))
    assertEquals(DoubleWrapper.newBuilder().setValue(0.0).build(), columnStats("d")(nanFile).getMaxValue)
    assertEquals(s.getValueCount, columnStats("s")(longStringFile).getNullCount)
  }

  private def statsRecord(partitionType: MetadataPartitionType, key: String, template: HoodieMetadataColumnStats, fileName: String,
                          min: Any, max: Any, nullCount: Long, valueCount: Long): HoodieRecord[_] = {
    def wrapped(value: Any): AnyRef = value match {
      case d: Double => DoubleWrapper.newBuilder().setValue(d).build()
      case s: String => StringWrapper.newBuilder().setValue(s).build()
      case null => null
    }
    // A tight bound replaces the statistics stored for the key
    val stats = HoodieMetadataColumnStats.newBuilder(template).setFileName(fileName).setMinValue(wrapped(min))
      .setMaxValue(wrapped(max)).setNullCount(nullCount).setValueCount(valueCount).setIsDeleted(false).setIsTightBound(true).build()
    val metadataRecord = new HoodieMetadataRecord()
    metadataRecord.setKey(key)
    metadataRecord.setType(partitionType.getRecordType)
    metadataRecord.setColumnStatsMetadata(stats)
    new HoodieAvroRecord(new HoodieKey(key, partitionType.getPartitionPath), new HoodieMetadataPayload(HOption.of[GenericRecord](metadataRecord)))
  }

  /** Returns column stats for the column and file, in P1, of the template. */
  private def fileStatsRecord(template: HoodieMetadataColumnStats, min: Any, max: Any, nullCount: Long): HoodieRecord[_] =
    statsRecord(MetadataPartitionType.COLUMN_STATS,
      HoodieMetadataPayload.getColumnStatsIndexKey("P1", HoodieColumnRangeMetadata.fromColumnStats(template)),
      template, template.getFileName, min, max, nullCount, template.getValueCount)

  private def commitStats(opts: Map[String, String], fileRecords: Seq[HoodieRecord[_]], partitionRecords: Seq[HoodieRecord[_]]): Unit =
    commitToMetadataTable(opts, java.util.Arrays.asList(
      IndexPartitionAndRecords.of(MetadataPartitionType.COLUMN_STATS.getPartitionPath, context.parallelize(fileRecords.asJava, 1)),
      IndexPartitionAndRecords.of(MetadataPartitionType.PARTITION_STATS.getPartitionPath, context.parallelize(partitionRecords.asJava, 1))))

  /**
   * Upgrading to table version 10 drops the statistics of a column that is no longer indexed as well: they would be
   * used once the column is indexed again.
   */
  @Test
  def testColumnIndexedAgainAfterUpgrade(): Unit = {
    val opts = options(HoodieTableType.COPY_ON_WRITE)
    def indexing(columns: String, tableVersion: Int): Map[String, String] = opts +
      (HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key -> columns) + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString)
    insert(indexing("s,d,rk", 9), Seq(Row(1, "P1", "a", 1.0, 1.0f)))
    insert(indexing("s,d,rk", 9), Seq(Row(10, "P1", "b", 300.0, 300.0f), Row(11, "P1", "b", Double.NaN, Float.NaN)))
    insert(indexing("s,d,rk", 9), Seq(Row(20, "P1", "Y", 1.0, 1.0f), Row(21, "P1", longString, 2.0, 2.0f)))
    val Seq(_, nanFile, longStringFile) = listFiles("P1").filter(_.endsWith(".parquet")).sortBy(FSUtils.getCommitTime)
    writeStatsOfOlderWriter(indexing("s,d,rk", 9), nanFile, longStringFile)
    insert(indexing("rk", 9), Seq(Row(30, "P2", "c", 1.0, 1.0f)))
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    assertFalse(metaClient.getIndexForMetadataPartition(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS).get.getSourceFields.contains("d"))

    insert(indexing("rk", 10), Seq(Row(40, "P2", "c", 1.0, 1.0f)))
    insert(indexing("s,d,rk", 10), Seq(Row(50, "P2", "c", 1.0, 1.0f)))
    assertEquals(HoodieTableVersion.TEN, HoodieTableMetaClient.reload(metaClient).getTableConfig.getTableVersion)
    Seq("d > 250", "s = 'Y'", "rk = 10").foreach(assertSameRowsWithSkipping)
    assertEquals(Set(10, 11), rows("d > 250", skipping = true))
    assertEquals(Set(20), rows("s = 'Y'", skipping = true))
  }

  /**
   * A record key can be long enough for Parquet to leave out the statistics of its meta column, for which older writers
   * stored that every key is null.
   */
  @Test
  def testLongRecordKey(): Unit = {
    val opts = options(HoodieTableType.COPY_ON_WRITE) + (RECORDKEY_FIELD.key -> "s")
    val optsAt9 = opts + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> "9")
    insert(optsAt9, Seq(Row(1, "P1", "a", 1.0, 1.0f)))
    insert(optsAt9, Seq(Row(2, "P1", "Y", 1.0, 1.0f), Row(3, "P1", longString, 2.0, 2.0f)))
    val Seq(_, longKeyFile) = listFiles("P1").filter(_.endsWith(".parquet")).sortBy(FSUtils.getCommitTime)
    val key = columnStats(HoodieRecord.RECORD_KEY_METADATA_FIELD)(longKeyFile)
    commitStats(optsAt9, Seq(fileStatsRecord(key, null, null, key.getValueCount)), Seq.empty)
    assertEquals(2L, columnStats(HoodieRecord.RECORD_KEY_METADATA_FIELD)(longKeyFile).getNullCount)

    val predicate = s"${HoodieRecord.RECORD_KEY_METADATA_FIELD} = 'Y'"
    assertSameRowsWithSkipping(predicate)
    assertEquals(Set(2), rows(predicate, skipping = true))

    insert(opts, Seq(Row(4, "P1", "b", 1.0, 1.0f)))
    assertNull(columnStats(HoodieRecord.RECORD_KEY_METADATA_FIELD)(longKeyFile).getNullCount)
    assertSameRowsWithSkipping(predicate)
    assertEquals(Set(2), rows(predicate, skipping = true))
    // The files holding only short keys are pruned
    assertCandidateFiles(predicate, 1, 3)
  }

  /**
   * The upgrade to table version 10 deletes column stats and partition stats. A restore to a savepoint from before it
   * rolls back the ones built since, so they are dropped from the table config as well and the next write builds them
   * from all files. Those built before the savepoint are kept.
   */
  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,true,beforeUpgrade", "COPY_ON_WRITE,false,beforeUpgrade", "MERGE_ON_READ,true,beforeUpgrade", "MERGE_ON_READ,false,beforeUpgrade",
    "COPY_ON_WRITE,false,beforeRebuild", "COPY_ON_WRITE,false,afterRebuild", "MERGE_ON_READ,true,afterRebuild"))
  def testRestoreToSavepointAfterUpgrade(tableType: HoodieTableType, partitionStats: Boolean, savepoint: String): Unit = {
    def opts(tableVersion: Int): Map[String, String] = options(tableType) +
      (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString) +
      (HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key -> partitionStats.toString)
    insert(opts(9), Seq(Row(1, "P1", "a", 1.0, 1.0f)))
    insert(opts(9), Seq(Row(2, "P1", "b", 2.0, 2.0f)))
    if (savepoint == "afterRebuild") {
      insert(opts(10), Seq(Row(3, "P1", "c", 3.0, 3.0f)))
    }
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    val savepointTime = metaClient.getCommitsTimeline.filterCompletedInstants.lastInstant.get.requestedTime
    val savepointVersion = metaClient.getTableConfig.getTableVersion.versionCode
    withClient(opts(savepointVersion))(_.savepoint(savepointTime, "user", "comment"))
    if (savepoint == "beforeRebuild") {
      // No write builds the indexes between the upgrade and the restore
      changeTableVersion(metaClient, 10)
      assertFalse(HoodieTableMetaClient.reload(metaClient).getTableConfig.getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS))
    } else {
      write(opts(10), DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL, Seq(Row(1, "P1", "z", 100.0, 100.0f)))
      insert(opts(10), Seq(Row(4, "P1", "y", 200.0, 200.0f)))
    }

    withClient(opts(10))(_.restoreToSavepoint(savepointTime))
    val tableConfig = HoodieTableMetaClient.reload(metaClient).getTableConfig
    assertEquals(HoodieTableVersion.TEN, tableConfig.getTableVersion)
    assertEquals(savepoint == "afterRebuild", tableConfig.getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS))
    val restoredRows = if (savepoint == "afterRebuild") Set(1, 2, 3) else Set(1, 2)
    assertEquals(restoredRows, rows("rk > 0", skipping = true))
    Seq("d = 1.0", "d = 100.0", "s = 'a'").foreach(assertSameRowsWithSkipping)

    insert(opts(10), Seq(Row(5, "P1", "e", 5.0, 5.0f)))
    write(opts(10), DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL, Seq(Row(2, "P1", "f", 6.0, 6.0f)))
    assertEquals(restoredRows + 5, rows("rk > 0", skipping = true))
    Seq("d = 1.0", "d = 2.0", "d = 5.0", "d = 6.0", "s = 'a'").foreach(assertSameRowsWithSkipping)
    // Every file has stats, also those from before the savepoint
    val filesWithStats = columnStats("d").keySet
    listFiles("P1").filter(file => file.endsWith(".parquet") && !file.startsWith(".")).foreach { file =>
      assertTrue(filesWithStats.contains(file), s"$file has no column stats")
    }
  }

  /**
   * As above, with the instants of the metadata table that built the indexes after the upgrade archived before the restore,
   * which then does not roll them back.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testRestoreToSavepointAfterArchivedRebuild(tableType: HoodieTableType): Unit = {
    def opts(tableVersion: Int): Map[String, String] = options(tableType) + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString)
    def insertKeys(tableVersion: Int, keys: Range): Unit =
      keys.foreach(key => insert(opts(tableVersion), Seq(Row(key, "P1", s"s$key", key.toDouble, key.toFloat))))
    insertKeys(9, 1 to 14)
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    val savepointTime = metaClient.getCommitsTimeline.filterCompletedInstants.lastInstant.get.requestedTime
    withClient(opts(9))(_.savepoint(savepointTime, "user", "comment"))
    // The indexes are built without the values of key 14 at the savepoint
    write(opts(9), DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL, Seq(Row(14, "P1", "z", 100.0, 100.0f)))
    insertKeys(10, 15 to 15)
    val metadataPath = new StoragePath(metaClient.getMetaPath, "metadata")
    val metadataMetaClient = HoodieTableMetaClient.builder().setBasePath(metadataPath).setConf(storageConf).build()
    def buildInstantsArchived: Boolean = metadataMetaClient.reloadActiveTimeline().getInstants.asScala
      .forall(!_.requestedTime.startsWith(HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP))
    (16 to 45).foreach(key => if (!buildInstantsArchived) insertKeys(10, key to key))
    assertTrue(buildInstantsArchived)
    // Otherwise the restore deletes the metadata table and builds it again
    assertTrue(metadataMetaClient.getActiveTimeline.getCommitAndReplaceTimeline.filterCompletedInstants.firstInstant.get.requestedTime < savepointTime)

    withClient(opts(10))(_.restoreToSavepoint(savepointTime))
    assertEquals(Set(HoodieTableMetadataUtil.PARTITION_NAME_FILES), HoodieTableMetaClient.reload(metaClient).getTableConfig.getMetadataPartitions.asScala.toSet)
    assertEquals((1 to 14).toSet, rows("rk > 0", skipping = true))

    insertKeys(10, 51 to 53)
    assertEquals(((1 to 14) ++ (51 to 53)).toSet, rows("rk > 0", skipping = true))
    Seq("d = 1.0", "d = 14.0", "d = 100.0", "d = 53.0", "s = 's14'").foreach(assertSameRowsWithSkipping)
    assertEquals(Set(14), rows("d = 14.0", skipping = true))
    assertTrue(HoodieTableMetaClient.reload(metaClient).getTableConfig.getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS))
  }

  /**
   * The indexes built after the upgrade must not hide the files of the record index, whose instants in the metadata table
   * are archived: its keys would be inserted again, or the write fails.
   */
  @Test
  def testUpgradeWithArchivedRecordIndexInstants(): Unit = {
    def opts(tableVersion: Int): Map[String, String] = options(HoodieTableType.MERGE_ON_READ) ++ Map(
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString,
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.RECORD_INDEX.name,
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key -> "4",
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "2",
      HoodieArchivalConfig.MIN_COMMITS_TO_KEEP.key -> "4",
      HoodieArchivalConfig.MAX_COMMITS_TO_KEEP.key -> "10")
    def upsert(tableVersion: Int, keys: Range, value: Int): Unit = write(opts(tableVersion), DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL,
      keys.map(key => Row(key, "P1", s"s$value", value.toDouble, value.toFloat)))
    upsert(9, 1 to 10, 0)
    val metadataPath = new StoragePath(new StoragePath(basePath, HoodieTableMetaClient.METAFOLDER_NAME), "metadata")
    val metadataMetaClient = HoodieTableMetaClient.builder().setBasePath(metadataPath).setConf(storageConf).build()
    // Updates do not write to the record index. Stop after an archival, so that the next write does not archive again.
    def recordIndexArchived: Boolean = {
      val timeline = metadataMetaClient.reloadActiveTimeline().getCommitsTimeline
      timeline.countInstants() <= 7 && HoodieTableMetadataUtil
        .getPartitionLatestFileSlices(metadataMetaClient, HOption.empty(), HoodieTableMetadataUtil.PARTITION_NAME_RECORD_INDEX).asScala
        .forall(fileSlice => !timeline.containsInstant(fileSlice.getBaseInstantTime))
    }
    (1 to 40).foreach(value => if (!recordIndexArchived) upsert(9, 1 to 1, value))
    assertTrue(recordIndexArchived)

    (100 to 102).foreach { value =>
      upsert(10, 1 to 10, value)
      assertEquals(10, spark.read.format("hudi").load(basePath).count())
      assertEquals((1 to 10).toSet, rows(s"d = $value.0", skipping = true))
    }
  }

  /**
   * The indexes built after the upgrade must not reuse the instant of an indexing that completed right before it: the
   * metadata table rolls back its commit at that instant, which holds the index built by the indexing.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testUpgradeAfterAsyncIndexing(tableType: HoodieTableType): Unit = {
    def opts(tableVersion: Int): Map[String, String] = options(tableType) + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString)
    val recordIndexOpts = Map(
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.RECORD_INDEX.name,
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true")
    def rowsOf(keys: Range, value: Int): Seq[Row] = keys.map(key => Row(key, "P1", s"s$value", value.toDouble, value.toFloat))
    insert(opts(9), rowsOf(1 to 10, 1))
    insert(opts(9), rowsOf(11 to 20, 2))
    buildIndex(opts(9) ++ multiWriterOptions ++ recordIndexOpts + (HoodieMetadataConfig.ASYNC_INDEX_ENABLE.key -> "true"), MetadataPartitionType.RECORD_INDEX)
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    assertEquals(HoodieTimeline.INDEXING_ACTION, metaClient.getActiveTimeline.filterCompletedInstants().lastInstant().get.getAction)

    (3 to 4).foreach { value =>
      write(opts(10) ++ recordIndexOpts, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL, rowsOf(1 to 10, value))
      assertEquals(20, spark.read.format("hudi").load(basePath).count())
      assertEquals((1 to 10).toSet, rows(s"d = $value.0", skipping = true))
      assertEquals((11 to 20).toSet, rows("d = 2.0", skipping = true))
    }
    // Neither stats index rolled back the other one
    assertTrue(listFiles("P1").filter(_.endsWith(".parquet")).forall(columnStats("d").contains))
    assertTrue(partitionStats("d").contains("P1"))
  }

  private def withClient(opts: Map[String, String])(action: SparkRDDWriteClient[_] => Unit): Unit = {
    val client = new SparkRDDWriteClient(context, HoodieWriteConfig.newBuilder().withPath(basePath).withProps(opts.asJava).build())
    try action(client) finally client.close()
  }

  /**
   * Upgrading to and downgrading from table version 10 completes a pending compaction of the metadata table, and rolls
   * back a pending log compaction, before it deletes column stats and partition stats, as the plans name their files.
   */
  @ParameterizedTest
  @CsvSource(Array(
    "9,10,compaction,false", "10,9,compaction,false",
    "9,10,logcompaction,false", "9,10,logcompaction,true", "10,9,logcompaction,true"))
  def testUpgradeDowngradeWithPendingMetadataCompaction(fromVersion: Int, toVersion: Int, action: String, inflight: Boolean): Unit = {
    val isLogCompaction = action == HoodieTimeline.LOG_COMPACTION_ACTION
    val metaClient = writeTableForVersionChange(fromVersion)
    val metadataClient = metadataWriteClient(metaClient, fromVersion)
    val instant = try {
      val scheduled = if (isLogCompaction) metadataClient.scheduleLogCompaction(HOption.empty()) else metadataClient.scheduleCompaction(HOption.empty())
      if (inflight) {
        // Not committed
        metadataClient.logCompact(scheduled.get)
      }
      scheduled.get
    } finally {
      metadataClient.close()
    }
    val metadataMetaClient = HoodieTableMetaClient.builder().setBasePath(metadataClient.getConfig.getBasePath).setConf(storageConf).build()
    val plan = if (isLogCompaction) CompactionUtils.getLogCompactionPlan(metadataMetaClient, instant) else CompactionUtils.getCompactionPlan(metadataMetaClient, instant)
    assertTrue(plan.getOperations.asScala.exists(_.getPartitionPath == HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS))

    changeTableVersion(metaClient, toVersion)
    val timeline = metadataMetaClient.reloadActiveTimeline()
    assertTrue(timeline.filterPendingCompactionTimeline().empty())
    assertTrue(timeline.filterPendingLogCompactionTimeline().empty())
    assertEquals(!isLogCompaction, timeline.filterCompletedInstants().getWriteTimeline.containsInstant(instant))
    assertTableAfterVersionChange(metaClient, toVersion)
  }

  /**
   * A compaction of the metadata table that another job is still running is left to it: the upgrade or downgrade fails
   * until the job is done or its heartbeat expires.
   */
  @ParameterizedTest
  @CsvSource(Array("9,10", "10,9"))
  def testUpgradeDowngradeWithRunningMetadataCompaction(fromVersion: Int, toVersion: Int): Unit = {
    val metaClient = writeTableForVersionChange(fromVersion)
    val metadataClient = metadataWriteClient(metaClient, fromVersion)
    try {
      val instant = metadataClient.scheduleCompaction(HOption.empty()).get
      val result = metadataClient.compact(instant)
      assertThrows(classOf[HoodieUpgradeDowngradeException], () => changeTableVersion(metaClient, toVersion))
      assertEquals(fromVersion, HoodieTableMetaClient.reload(metaClient).getTableConfig.getTableVersion.versionCode)
      metadataClient.commitCompaction(instant, result, HOption.empty())
    } finally {
      metadataClient.close()
    }
    changeTableVersion(HoodieTableMetaClient.reload(metaClient), toVersion)
    assertTableAfterVersionChange(metaClient, toVersion)
  }

  /**
   * An upgrade that fails can leave the metadata table at version 10 and the table at version 9, where writers go on.
   * The next attempt resolves the pending compactions of the metadata table as well.
   */
  @Test
  def testUpgradeWithPendingCompactionOfUpgradedMetadataTable(): Unit = {
    val metaClient = writeTableForVersionChange(9)
    val metadataConfig = metadataWriteConfig(metaClient, 9)
    val metadataMetaClient = HoodieTableMetaClient.builder().setBasePath(metadataConfig.getBasePath).setConf(storageConf).build()
    new UpgradeDowngrade(metadataMetaClient, metadataConfig, context, SparkUpgradeDowngradeHelper.getInstance).run(HoodieTableVersion.TEN, null)
    val metadataClient = metadataWriteClient(metaClient, 9)
    try {
      assertTrue(metadataClient.scheduleCompaction(HOption.empty()).isPresent)
    } finally {
      metadataClient.close()
    }
    assertEquals(HoodieTableVersion.TEN, HoodieTableMetaClient.reload(metadataMetaClient).getTableConfig.getTableVersion)
    assertEquals(HoodieTableVersion.NINE, HoodieTableMetaClient.reload(metaClient).getTableConfig.getTableVersion)
    assertFalse(metadataMetaClient.reloadActiveTimeline().filterPendingCompactionTimeline().empty())

    changeTableVersion(metaClient, 10)
    assertTrue(metadataMetaClient.reloadActiveTimeline().filterPendingCompactionTimeline().empty())
    assertTableAfterVersionChange(metaClient, 10)
  }

  /**
   * With async indexing, writes after the upgrade or downgrade go on without the dropped indexes until the indexer has
   * built them.
   */
  @ParameterizedTest
  @CsvSource(Array("9,10", "10,9"))
  def testAsyncIndexingAfterUpgradeDowngrade(fromVersion: Int, toVersion: Int): Unit = {
    val metaClient = writeTableForVersionChange(fromVersion)
    changeTableVersion(metaClient, toVersion)
    val opts = asyncIndexingOptionsAt(toVersion)
    def hasColumnStats: Boolean = HoodieTableMetaClient.reload(metaClient).getTableConfig.getMetadataPartitions
      .contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS)
    insert(opts, Seq(Row(3, "P1", "c", 3.0, 3.0f)))
    assertFalse(hasColumnStats)
    assertSameRowsWithSkipping("d = 3.0")

    buildIndex(opts, MetadataPartitionType.COLUMN_STATS)
    assertTrue(hasColumnStats)
    insert(opts, Seq(Row(4, "P1", "d", 4.0, 4.0f)))
    assertEquals(4, columnStats("d").size)
    assertEquals(Set(1, 2, 3, 4), rows("rk > 0", skipping = true))
    assertSameRowsWithSkipping("d = 3.0")
  }

  /**
   * A write that runs while the indexer starts to build partition stats updates them too: the indexer takes the write as
   * indexed once it is completed in the metadata table.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testAsyncIndexingDuringWrite(streamingMetadataWrites: Boolean): Unit = {
    val metaClient = writeTableForVersionChange(9)
    changeTableVersion(metaClient, 10)
    val opts = asyncIndexingOptionsAt(10) + (HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> streamingMetadataWrites.toString)
    buildIndex(opts, MetadataPartitionType.COLUMN_STATS)

    insertWhileIndexing(opts, Row(3, "P1", "c", 500.0, 500.0f), MetadataPartitionType.PARTITION_STATS.getPartitionPath) {
      buildIndex(opts, MetadataPartitionType.PARTITION_STATS)
    }
    assertTrue(partitionStats("d").contains("P1"))
    assertEquals(Set(3), rows("d > 400", skipping = true))
    assertSameRowsWithSkipping("s = 'c'")
  }

  /**
   * A write during which a second expression index is created updates that index too. The writer opens its reader of the
   * metadata table when the write starts, before the index exists, and the update reads the index.
   */
  @Test
  def testExpressionIndexCreatedDuringWrite(): Unit = {
    val opts = optionsAt(10) ++ multiWriterOptions
    insert(opts, Seq(Row(1, "P1", "a", 1.0, 1.0f)))
    createExpressionIndex("idx_upper", "upper")
    insert(opts, Seq(Row(2, "P1", "b", 2.0, 2.0f)))
    insertWhileIndexing(opts, Row(3, "P1", "C", 3.0, 3.0f), "expr_index_idx_lower") {
      createExpressionIndex("idx_lower", "lower")
    }
    assertEquals(Set(3), rows("lower(s) = 'c'", skipping = true))
    assertEquals(Set(2), rows("upper(s) = 'B'", skipping = true))
  }

  /**
   * Inserts the row and runs the given indexing after the data files are written and before the write commits. The
   * indexing has to wait for the write.
   */
  private def insertWhileIndexing(opts: Map[String, String], row: Row, indexPath: String)(index: => Unit): Unit = {
    val indexer = Executors.newSingleThreadExecutor()
    val client = new SparkRDDWriteClient[DefaultHoodieRecordPayload](context, HoodieWriteConfig.newBuilder().withPath(basePath)
      .withSchema(HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(schema, "record", "").toString).withProps(opts.asJava).build())
    try {
      val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
      val instantTime = client.startCommit()
      val writeStatuses = client.insert(jsc.parallelize(java.util.Collections.singletonList(record(row)), 1), instantTime)
      var indexing: Future[_] = null
      // Runs before the write takes the lock to commit
      val startIndexing = new WriteStatusValidator {
        override def validate(totalRecords: Long, totalErroredRecords: Long, writeStatuses: HOption[HoodieData[WriteStatus]]): Boolean = {
          indexing = indexer.submit(new Runnable {
            override def run(): Unit = index
          })
          // Wait until the index is in the table config and the indexing no longer changes it, as it waits for the write
          val deadline = System.currentTimeMillis() + 60000
          var indexStates = Seq.empty[(java.util.Set[String], java.util.Set[String])]
          def isBuilt: Boolean = indexStates.size == 10 && indexStates.distinct.size == 1 && indexStates.head._1.contains(indexPath)
          while (!indexing.isDone && !isBuilt && System.currentTimeMillis() < deadline) {
            Thread.sleep(100)
            val tableConfig = HoodieTableMetaClient.reload(metaClient).getTableConfig
            indexStates = (indexStates :+ ((tableConfig.getMetadataPartitions, tableConfig.getMetadataPartitionsInflight))).takeRight(10)
          }
          assertFalse(indexing.isDone, "the indexing has to wait for the write")
          assertTrue(isBuilt, "the index has to be built before the write commits")
          true
        }
      }
      assertTrue(client.commit(instantTime, writeStatuses, HOption.empty(), HoodieTimeline.COMMIT_ACTION,
        java.util.Collections.emptyMap[String, java.util.List[String]](), HOption.empty(), HOption.of(startIndexing)))
      indexing.get(120, TimeUnit.SECONDS)
      assertTrue(HoodieTableMetaClient.reload(metaClient).getTableConfig.getMetadataPartitions.contains(indexPath))
    } finally {
      client.close()
      indexer.shutdownNow()
    }
  }

  /** Creates a column stats expression index on s. */
  private def createExpressionIndex(name: String, expression: String): Unit = {
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    multiWriterOptions.foreach { case (key, value) => spark.conf.set(key, value) }
    try {
      new HoodieSparkIndexClient(spark).create(metaClient, name, HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS,
        java.util.Collections.singletonMap("s", java.util.Collections.emptyMap[String, String]()),
        java.util.Collections.singletonMap("expr", expression), java.util.Collections.emptyMap[String, String]())
    } finally {
      multiWriterOptions.keys.foreach(spark.conf.unset)
    }
  }

  private def record(row: Row): HoodieRecord[DefaultHoodieRecordPayload] = {
    val avroSchema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(schema, "record", "").toAvroSchema
    val avroRecord = new GenericData.Record(avroSchema)
    schema.fieldNames.zip(row.toSeq).foreach { case (name, value) => avroRecord.put(name, value) }
    val orderingValue: Comparable[_] = Int.box(row.getInt(0))
    new HoodieAvroRecord(new HoodieKey(row.getInt(0).toString, row.getString(1)), new DefaultHoodieRecordPayload(avroRecord, orderingValue))
  }

  private def asyncIndexingOptionsAt(tableVersion: Int): Map[String, String] =
    optionsAt(tableVersion) ++ multiWriterOptions + (HoodieMetadataConfig.ASYNC_INDEX_ENABLE.key -> "true")

  private val multiWriterOptions = Map(
    HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL.name,
    HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key -> classOf[InProcessLockProvider].getName)

  /** Builds the index the way the indexer does. */
  private def buildIndex(opts: Map[String, String], partitionType: MetadataPartitionType): Unit = {
    val client = new SparkRDDWriteClient(context, HoodieWriteConfig.newBuilder().withPath(basePath).withProps(opts.asJava).build())
    try {
      val instant = client.scheduleIndexing(java.util.Collections.singletonList(partitionType), java.util.Collections.emptyList())
      assertTrue(client.index(instant.get).isPresent)
    } finally {
      client.close()
    }
  }

  private def optionsAt(tableVersion: Int): Map[String, String] =
    options(HoodieTableType.COPY_ON_WRITE) + (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString)

  private def writeTableForVersionChange(tableVersion: Int): HoodieTableMetaClient = {
    insert(optionsAt(tableVersion), Seq(Row(1, "P1", "a", 1.0, 1.0f)))
    insert(optionsAt(tableVersion), Seq(Row(2, "P1", "b", 2.0, 2.0f)))
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    assertEquals(tableVersion, metaClient.getTableConfig.getTableVersion.versionCode)
    metaClient
  }

  /** Returns a client of the metadata table that schedules a compaction or log compaction whatever the number of commits. */
  private def metadataWriteClient(metaClient: HoodieTableMetaClient, tableVersion: Int): SparkRDDWriteClient[_] =
    new SparkRDDWriteClient(context, metadataWriteConfig(metaClient, tableVersion))

  private def metadataWriteConfig(metaClient: HoodieTableMetaClient, tableVersion: Int): HoodieWriteConfig = {
    val writeConfig = HoodieWriteConfig.newBuilder().withPath(basePath).withProps(optionsAt(tableVersion).asJava).build()
    val metadataConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, metaClient.getTableConfig.getTableVersion)
    metadataConfig.setValue(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS, "1")
    metadataConfig.setValue(HoodieCompactionConfig.ENABLE_LOG_COMPACTION, "true")
    metadataConfig.setValue(HoodieCompactionConfig.LOG_COMPACTION_BLOCKS_THRESHOLD, "1")
    metadataConfig
  }

  private def changeTableVersion(metaClient: HoodieTableMetaClient, toVersion: Int): Unit = {
    val writeConfig = HoodieWriteConfig.newBuilder().withPath(basePath).withProps(optionsAt(toVersion).asJava).build()
    new UpgradeDowngrade(metaClient, writeConfig, context, SparkUpgradeDowngradeHelper.getInstance)
      .run(HoodieTableVersion.fromVersionCode(toVersion), null)
  }

  /** Asserts that the next write succeeds and builds column stats again. */
  private def assertTableAfterVersionChange(metaClient: HoodieTableMetaClient, toVersion: Int): Unit = {
    insert(optionsAt(toVersion), Seq(Row(3, "P1", "c", 3.0, 3.0f)))
    val changed = HoodieTableMetaClient.reload(metaClient)
    assertEquals(toVersion, changed.getTableConfig.getTableVersion.versionCode)
    assertTrue(changed.getTableConfig.getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS))
    assertEquals(Set(1, 2, 3), rows("rk > 0", skipping = true))
    assertSameRowsWithSkipping("d = 2.0")
  }

  /**
   * Writers stored column stats without min / max but with the real null count for column chunks Parquet gives no
   * min / max for, for ex INT96 or legacy binary statistics. Such a record is read as no statistics, rather than as
   * a file whose every value is null.
   */
  @Test
  def testNullBoundsForNonNullValues(): Unit = {
    val opts = options(HoodieTableType.COPY_ON_WRITE)
    insert(opts, (0 until 5).map(k => Row(k, "P1", "a", k.toDouble, k.toFloat)))
    insert(opts, (0 until 5).map(k => Row(10 + k, "P1", "b", 10.0 + k, 10.0f + k)))
    insert(opts, (0 until 5).map(k => Row(20 + k, "P2", "c", 20.0 + k, 20.0f + k)))
    val Seq(_, file) = listFiles("P1").filter(_.endsWith(".parquet")).sortBy(FSUtils.getCommitTime)
    commitStats(opts, Seq(fileStatsRecord(columnStats("d")(file), null, null, 0L)), Seq.empty)

    Seq("d = 12.0", "d > 5", "d < 1", "d IS NULL", "d IS NOT NULL").foreach(assertSameRowsWithSkipping)
    assertEquals(Set(12), rows("d = 12.0", skipping = true))
    // The other files are still pruned: the first one in P1 by its file stats, the one in P2 by its partition
    // and file stats
    assertCandidateFiles("d = 12.0", 1, 3)
    assertCandidateFiles("d = 2.0", 2, 3)
  }

  /** Commits the given records to the metadata table, as the metadata writer does for a commit of the table. */
  private def commitToMetadataTable(opts: Map[String, String], records: java.util.List[IndexPartitionAndRecords]): Unit = {
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    val writeConfig = HoodieWriteConfig.newBuilder().withPath(basePath).withProps(opts.asJava).build()
    val writer = SparkMetadataWriterFactory.create(storageConf, writeConfig, context, metaClient.getTableConfig)
    try {
      val commit = classOf[HoodieBackedTableMetadataWriter[_, _]].getDeclaredMethod("commit", classOf[String], classOf[java.util.List[_]])
      commit.setAccessible(true)
      commit.invoke(writer, metaClient.createNewInstantTime(false), records)
    } finally {
      writer.close()
    }
  }

  /** The column stats of the column, by file. */
  private def columnStats(column: String): Map[String, HoodieMetadataColumnStats] = {
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    val tableSchema = spark.read.format("hudi").load(basePath).schema
    new ColumnStatsIndexSupport(spark, tableSchema,
      HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(tableSchema, "record", ""),
      HoodieMetadataConfig.newBuilder().enable(true).build(), metaClient)
      .loadColumnStatsIndexRecords(Seq(column), shouldReadInMemory = true)
      .collectAsList().asScala.map(stats => stats.getFileName -> stats).toMap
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
