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

import org.apache.hudi.{DataSourceReadOptions, DataSourceUtils, DataSourceWriteOptions, DefaultSparkRecordMerger, HoodieDataSourceHelpers, HoodieSparkUtils, ScalaAssertionSupport, SparkDatasetMixin}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.common.config.{HoodieMemoryConfig, HoodieMetadataConfig, HoodieStorageConfig, RecordMergeMode}
import org.apache.hudi.common.config.TimestampKeyGeneratorConfig.{TIMESTAMP_INPUT_DATE_FORMAT, TIMESTAMP_OUTPUT_DATE_FORMAT, TIMESTAMP_TIMEZONE_FORMAT, TIMESTAMP_TYPE_FIELD}
import org.apache.hudi.common.model._
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.testutils.{HoodieTestDataGenerator, HoodieTestUtils}
import org.apache.hudi.common.testutils.HoodieTestDataGenerator.recordsToStrings
import org.apache.hudi.common.util.Option
import org.apache.hudi.common.util.StringUtils.isNullOrEmpty
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.exception.{ExceptionUtil, HoodieAppendException, HoodieException, HoodieUpgradeDowngradeException}
import org.apache.hudi.functional.WriteScenarioTestUtils.{baseFileRowCounts, commitCounts, completedActions, lastCommitStats, latestFileIds, latestFileSlices, rec, scenarioOpts, snapshotRows, tableRow, writeRecords, CommitCounts}
import org.apache.hudi.index.HoodieIndex.IndexType
import org.apache.hudi.keygen.constant.KeyGeneratorType
import org.apache.hudi.metadata.HoodieTableMetadataUtil.{metadataPartitionExists, PARTITION_NAME_SECONDARY_INDEX_PREFIX}
import org.apache.hudi.storage.{StoragePath, StoragePathInfo}
import org.apache.hudi.table.action.compact.CompactionTriggerStrategy
import org.apache.hudi.table.upgrade.TestUpgradeDowngrade.getFixtureName
import org.apache.hudi.testutils.{DataSourceTestUtils, HoodieSparkClientTestBase}
import org.apache.hudi.util.JFunction

import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.Path
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.hudi.HoodieSparkSessionExtension
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, CsvSource, EnumSource, MethodSource, ValueSource}

import java.io.File
import java.net.URI
import java.nio.file.{Files, Paths}
import java.sql.Timestamp
import java.util.function.Consumer
import java.util.stream.Collectors

import scala.collection.JavaConverters._

/**
 * Tests on Spark DataSource for MOR table.
 */
class TestMORDataSource extends HoodieSparkClientTestBase with SparkDatasetMixin with ScalaAssertionSupport {

  var spark: SparkSession = null
  val commonOpts = Map(
    "hoodie.insert.shuffle.parallelism" -> "4",
    "hoodie.upsert.shuffle.parallelism" -> "4",
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
    HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
    HoodieWriteConfig.TBL_NAME.key -> "hoodie_test"
  )
  val sparkOpts = Map(
    HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[DefaultSparkRecordMerger].getName,
    HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet"
  )

  val verificationCol: String = "driver"
  val updatedVerificationVal: String = "driver_update"

  @BeforeEach override def setUp() {
    setTableName("hoodie_test")
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    initTestDataGenerator()
    initHoodieStorage()
  }

  @AfterEach override def tearDown() = {
    cleanupSparkContexts()
    cleanupTestDataGenerator()
    cleanupFileSystem()
  }

  override def getSparkSessionExtensionsInjector: Option[Consumer[SparkSessionExtensions]] =
    toJavaOption(
      Some(
        JFunction.toJavaConsumer((receiver: SparkSessionExtensions) => new HoodieSparkSessionExtension().apply(receiver)))
    )

  @Test
  def testLsmUpsertUsesUtf8Ordering(): Unit = {
    val fullWidthAKey = "Ａ-key"
    val emojiFaceKey = "😀-key"
    val _spark = spark
    import _spark.implicits._

    Seq(HoodieTableType.COPY_ON_WRITE, HoodieTableType.MERGE_ON_READ).foreach { tableType =>
      val tablePath = s"${basePath}_${tableType.name.toLowerCase}_lsm"
      val options = Map[String, String](
        DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name,
        DataSourceWriteOptions.OPERATION.key -> UPSERT_OPERATION_OPT_VAL,
        DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
        HoodieTableConfig.TABLE_STORAGE_LAYOUT.key -> HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue,
        HoodieWriteConfig.TBL_NAME.key -> s"hoodie_lsm_${tableType.name.toLowerCase}",
        HoodieMetadataConfig.ENABLE.key -> "false",
        HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
        HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet",
        "hoodie.insert.shuffle.parallelism" -> "1",
        "hoodie.upsert.shuffle.parallelism" -> "1")
      val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO, options)

      Seq(
        (fullWidthAKey, "full-width-a-v1", 1L),
        (emojiFaceKey, "emoji-v1", 1L))
        .toDF("id", "value", "ts")
        .repartition(1)
        .write.format("hudi")
        .options(writeOpts)
        .mode(SaveMode.Append)
        .save(tablePath)

      val metaClient = HoodieTableMetaClient.builder()
        .setBasePath(tablePath)
        .setConf(storageConf.newInstance())
        .build()
      assertTrue(metaClient.getTableConfig.isLSMTreeStorageLayout)

      // All LSM sorted runs use UTF-8 byte order, where U+FF21 (Ａ) sorts before U+1F600 (😀).
      val physicalBaseFileKeys = spark.read.parquet(tablePath)
        .select(HoodieRecord.RECORD_KEY_METADATA_FIELD)
        .collect()
        .map(_.getString(0))
        .toList
      assertEquals(Seq(fullWidthAKey, emojiFaceKey), physicalBaseFileKeys)

      Seq(
        (fullWidthAKey, "full-width-a-v2", 2L),
        (emojiFaceKey, "emoji-v2", 2L))
        .toDF("id", "value", "ts")
        .repartition(1)
        .write.format("hudi")
        .options(writeOpts)
        .mode(SaveMode.Append)
        .save(tablePath)

      val actual = spark.read.format("hudi")
        .options(readOpts)
        .load(tablePath)
        .select("id", "value")
        .collect()
        .map(row => row.getString(0) -> row.getString(1))
        .toMap
      assertEquals(Map(
        fullWidthAKey -> "full-width-a-v2",
        emojiFaceKey -> "emoji-v2"), actual)
    }
  }

  @Test
  def testLsmBaseFileOnlyReadPreservesDuplicateKeys(): Unit = {
    val duplicateKey = "duplicate-key"
    val tablePath = s"${basePath}_mor_lsm_base_file_only_duplicates"
    val _spark = spark
    import _spark.implicits._

    val options = Map[String, String](
      DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
      DataSourceWriteOptions.OPERATION.key -> INSERT_OPERATION_OPT_VAL,
      DataSourceWriteOptions.INSERT_DUP_POLICY.key -> DataSourceWriteOptions.NONE_INSERT_DUP_POLICY,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
      HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
      HoodieTableConfig.TABLE_STORAGE_LAYOUT.key -> HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue,
      HoodieWriteConfig.COMBINE_BEFORE_INSERT.key -> "false",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_mor_lsm_base_file_only_duplicates",
      HoodieMetadataConfig.ENABLE.key -> "false",
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
      "hoodie.insert.shuffle.parallelism" -> "1")
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO, options)

    Seq(
      (duplicateKey, "first", 1L),
      (duplicateKey, "second", 2L))
      .toDF("id", "value", "ts")
      .repartition(1)
      .write.format("hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(tablePath)

    val physicalRows = spark.read.parquet(tablePath)
      .select("id", "value")
      .collect()
    assertEquals(2, physicalRows.length)
    assertEquals(Set("first", "second"), physicalRows.map(_.getString(1)).toSet)

    val dataFiles = storage.listDirectEntries(new StoragePath(tablePath)).asScala
      .filterNot(_.isDirectory)
    assertEquals(1, dataFiles.count(_.getPath.getName.endsWith(HoodieFileFormat.PARQUET.getFileExtension)))
    assertFalse(dataFiles.exists(pathInfo => org.apache.hudi.common.fs.FSUtils.isLogFile(pathInfo.getPath)))

    val metaClient = HoodieTableMetaClient.builder()
      .setBasePath(tablePath)
      .setConf(storageConf.newInstance())
      .build()
    assertTrue(metaClient.getTableConfig.isLSMTreeStorageLayout)

    // With no log records to merge, the LSM reader delegates directly to the base-file iterator and
    // preserve duplicate record keys just like the classic Spark file-group reader.
    val snapshotRows = spark.read.format("hudi")
      .options(readOpts)
      .load(tablePath)
      .select("id", "value")
      .collect()
    assertEquals(2, snapshotRows.length)
    assertTrue(snapshotRows.forall(_.getString(0) == duplicateKey))
    assertEquals(Set("first", "second"), snapshotRows.map(_.getString(1)).toSet)

    Seq((duplicateKey, "latest", 3L))
      .toDF("id", "value", "ts")
      .repartition(1)
      .write.format("hudi")
      .options(writeOpts + (DataSourceWriteOptions.OPERATION.key -> UPSERT_OPERATION_OPT_VAL))
      .mode(SaveMode.Append)
      .save(tablePath)

    // Once an update adds a sorted run, the LSM merge treats equal physical keys as one logical key.
    val mergedRows = spark.read.format("hudi")
      .options(readOpts)
      .load(tablePath)
      .select("id", "value")
      .collect()
    assertEquals(1, mergedRows.length)
    assertEquals(duplicateKey, mergedRows.head.getString(0))
    assertEquals("latest", mergedRows.head.getString(1))
  }

  @Test
  def testLsmIncrementalAndSkipMergeReads(): Unit = {
    val fullWidthAKey = "Ａ-key"
    val emojiFaceKey = "😀-key"
    val tablePath = s"${basePath}_mor_lsm_read_paths"
    val _spark = spark
    import _spark.implicits._

    val options = Map[String, String](
      DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
      DataSourceWriteOptions.OPERATION.key -> UPSERT_OPERATION_OPT_VAL,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
      HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
      HoodieTableConfig.TABLE_STORAGE_LAYOUT.key -> HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue,
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_mor_lsm_read_paths",
      HoodieMetadataConfig.ENABLE.key -> "false",
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
      HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet",
      "hoodie.insert.shuffle.parallelism" -> "1",
      "hoodie.upsert.shuffle.parallelism" -> "1")
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO, options)

    Seq(
      (fullWidthAKey, "full-width-a-v1", 1L),
      (emojiFaceKey, "emoji-v1", 1L))
      .toDF("id", "value", "ts")
      .repartition(1)
      .write.format("hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(tablePath)
    val firstCompletionTime = DataSourceTestUtils.latestDeltaCommitCompletionTime(storage, tablePath)

    // Updating only the first physical key makes the base and log sorted runs have different key
    // sets, exposing an ordering mismatch while the readers merge them.
    Seq((fullWidthAKey, "full-width-a-v2", 2L))
      .toDF("id", "value", "ts")
      .repartition(1)
      .write.format("hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(tablePath)

    val expectedSnapshot = Map(
      fullWidthAKey -> "full-width-a-v2",
      emojiFaceKey -> "emoji-v1")
    val snapshotRows = spark.read.format("hudi")
      .options(readOpts)
      .load(tablePath)
      .select("id", "value")
      .collect()
    assertEquals(2, snapshotRows.length)
    val actualSnapshot = snapshotRows
      .map(row => row.getString(0) -> row.getString(1))
      .toMap
    assertEquals(expectedSnapshot, actualSnapshot)

    val incrementalOptions = readOpts ++ Map(
      DataSourceReadOptions.QUERY_TYPE.key -> DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL,
      DataSourceReadOptions.START_COMMIT.key -> firstCompletionTime)
    val expectedIncremental = Map(fullWidthAKey -> "full-width-a-v2")
    val incrementalRows = spark.read.format("hudi")
      .options(incrementalOptions)
      .load(tablePath)
      .select("id", "value")
      .collect()
    assertEquals(1, incrementalRows.length)
    val actualIncremental = incrementalRows
      .map(row => row.getString(0) -> row.getString(1))
      .toMap
    assertEquals(expectedIncremental, actualIncremental)

    // Skip-merge intentionally stays on the classic reader and exposes the base and log versions.
    val skipMergeRows = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.REALTIME_MERGE.key, DataSourceReadOptions.REALTIME_SKIP_MERGE_OPT_VAL)
      .load(tablePath)
      .select("id", "value")
      .collect()
    assertEquals(3, skipMergeRows.length)
    val skipMergeVersions = skipMergeRows
      .map(row => row.getString(0) -> row.getString(1))
      .groupBy(_._1)
      .mapValues(_.map(_._2).toSet)
    assertEquals(Set("full-width-a-v1", "full-width-a-v2"), skipMergeVersions(fullWidthAKey))
    assertEquals(Set("emoji-v1"), skipMergeVersions(emojiFaceKey))
  }

  @ParameterizedTest
  @CsvSource(Array(
    // Inferred as COMMIT_TIME_ORDERING
    "AVRO, AVRO, avro, false,,,CURRENT", "AVRO, SPARK, parquet, false,,,CURRENT",
    "SPARK, AVRO, parquet, false,,,CURRENT", "SPARK, SPARK, parquet, false,,,CURRENT",
    "AVRO, AVRO, avro, false,,,EIGHT", "AVRO, SPARK, parquet, false,,,EIGHT",
    "SPARK, AVRO, parquet, false,,,EIGHT", "SPARK, SPARK, parquet, false,,,EIGHT",
    // EVENT_TIME_ORDERING without precombine field
    "AVRO, AVRO, avro, false,,EVENT_TIME_ORDERING,CURRENT", "AVRO, SPARK, parquet, false,,EVENT_TIME_ORDERING,CURRENT",
    "SPARK, AVRO, parquet, false,,EVENT_TIME_ORDERING,CURRENT", "SPARK, SPARK, parquet, false,,EVENT_TIME_ORDERING,CURRENT",
    "AVRO, AVRO, avro, false,,EVENT_TIME_ORDERING,EIGHT", "AVRO, SPARK, parquet, false,,EVENT_TIME_ORDERING,EIGHT",
    "SPARK, AVRO, parquet, false,,EVENT_TIME_ORDERING,EIGHT", "SPARK, SPARK, parquet, false,,EVENT_TIME_ORDERING,EIGHT",
    // EVENT_TIME_ORDERING with empty precombine field
    "AVRO, AVRO, avro, true,,EVENT_TIME_ORDERING,CURRENT", "AVRO, SPARK, parquet, true,,EVENT_TIME_ORDERING,CURRENT",
    "SPARK, AVRO, parquet, true,,EVENT_TIME_ORDERING,CURRENT", "SPARK, SPARK, parquet, true,,EVENT_TIME_ORDERING,CURRENT",
    "AVRO, AVRO, avro, true,,EVENT_TIME_ORDERING,EIGHT", "AVRO, SPARK, parquet, true,,EVENT_TIME_ORDERING,EIGHT",
    "SPARK, AVRO, parquet, true,,EVENT_TIME_ORDERING,EIGHT", "SPARK, SPARK, parquet, true,,EVENT_TIME_ORDERING,EIGHT",
    // Inferred as EVENT_TIME_ORDERING
    "AVRO, AVRO, avro, true, timestamp,,CURRENT", "AVRO, SPARK, parquet, true, timestamp,,CURRENT",
    "SPARK, AVRO, parquet, true, timestamp,,CURRENT", "SPARK, SPARK, parquet, true, timestamp,,CURRENT",
    "AVRO, AVRO, avro, true, timestamp,,EIGHT", "AVRO, SPARK, parquet, true, timestamp,,EIGHT",
    "SPARK, AVRO, parquet, true, timestamp,,EIGHT", "SPARK, SPARK, parquet, true, timestamp,,EIGHT",
    // test table version 6
    "AVRO, AVRO, avro, true,timestamp,EVENT_TIME_ORDERING,SIX",
    "AVRO, AVRO, avro, true,timestamp,COMMIT_TIME_ORDERING,SIX"))
  def testCount(readType: HoodieRecordType,
                writeType: HoodieRecordType,
                logType: String,
                hasPreCombineField: Boolean,
                precombineField: String,
                recordMergeMode: String,
                tableVersionName: String): Unit = {
    val tableVersion = if (tableVersionName.equals("CURRENT")) {
      HoodieTableVersion.current()
    } else {
      HoodieTableVersion.valueOf(tableVersionName)
    }
    var (_, readOpts) = getWriterReaderOpts(readType)
    var (writeOpts, _) = getWriterReaderOpts(writeType)
    readOpts = readOpts ++ Map(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> logType)
    writeOpts = writeOpts ++ Map(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> logType)
    readOpts = readOpts - HoodieTableConfig.ORDERING_FIELDS.key
    if (!hasPreCombineField) {
      writeOpts = writeOpts - HoodieTableConfig.ORDERING_FIELDS.key
    } else {
      writeOpts = writeOpts ++ Map(HoodieTableConfig.ORDERING_FIELDS.key ->
        (if (isNullOrEmpty(precombineField)) "" else precombineField))
    }
    if (!isNullOrEmpty(recordMergeMode)) {
      writeOpts = writeOpts ++ Map(HoodieWriteConfig.RECORD_MERGE_MODE.key -> recordMergeMode)
    }
    if (isNullOrEmpty(recordMergeMode)) {
      assertFalse(writeOpts.contains(HoodieWriteConfig.RECORD_MERGE_MODE.key))
    }
    val firstWriteOpts = if (tableVersion == HoodieTableVersion.SIX) {
      writeOpts = writeOpts ++ Map(HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> HoodieTableVersion.SIX.versionCode().toString)
      writeOpts = writeOpts - HoodieWriteConfig.RECORD_MERGE_MODE.key
      if (recordMergeMode.equals(RecordMergeMode.COMMIT_TIME_ORDERING.name)) {
        writeOpts = writeOpts ++ Map(DataSourceWriteOptions.PAYLOAD_CLASS_NAME.key() -> classOf[OverwriteWithLatestAvroPayload].getName)
      } else if (recordMergeMode.equals(RecordMergeMode.EVENT_TIME_ORDERING.name)) {
        writeOpts = writeOpts ++ Map(DataSourceWriteOptions.PAYLOAD_CLASS_NAME.key() -> classOf[DefaultHoodieRecordPayload].getName)
      }
      writeOpts
    } else if (tableVersion == HoodieTableVersion.EIGHT) {
      writeOpts = writeOpts ++ Map(
        HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> HoodieTableVersion.EIGHT.versionCode().toString)
      writeOpts
    } else { // For Current version.
      writeOpts
    }

    // First Operation:
    // Producing parquet files to three default partitions.
    // SNAPSHOT view on MOR table with parquet files only.
    val records1 = recordsToStrings(dataGen.generateInserts("001", 100)).asScala.toSeq
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(firstWriteOpts)
      .option("hoodie.compact.inline", "false") // else fails due to compaction & deltacommit instant times being same
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))
    val expectedMergeMode = if (isNullOrEmpty(recordMergeMode)) {
      if (hasPreCombineField) {
        RecordMergeMode.EVENT_TIME_ORDERING.name
      }
      else {
        RecordMergeMode.COMMIT_TIME_ORDERING.name
      }
    } else {
      recordMergeMode
    }
    val expectedConfigs = (
      if (tableVersion.versionCode() == HoodieTableVersion.current().versionCode()) {
        Map(HoodieTableConfig.RECORD_MERGE_MODE.key -> expectedMergeMode,
          HoodieTableConfig.VERSION.key -> HoodieTableVersion.current().versionCode().toString)
      } else if (tableVersion == HoodieTableVersion.EIGHT) {
        Map(HoodieTableConfig.RECORD_MERGE_MODE.key -> expectedMergeMode,
          HoodieTableConfig.VERSION.key -> HoodieTableVersion.EIGHT.versionCode().toString)
      } else {
        Map(HoodieTableConfig.VERSION.key -> HoodieTableVersion.SIX.versionCode().toString)
      } ++
      (if (hasPreCombineField && !isNullOrEmpty(precombineField)) {
        Map(HoodieTableConfig.ORDERING_FIELDS.key -> precombineField)
      } else {
        Map()
      })).asJava
    val nonExistentConfigs: java.util.List[String] = (if (hasPreCombineField) {
      Seq[String]()
    } else {
      Seq(HoodieTableConfig.ORDERING_FIELDS.key)
    }).asJava
    HoodieTestUtils.validateTableConfig(storage, basePath, expectedConfigs, nonExistentConfigs)
    val commit1CompletionTime = if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    } else {
      DataSourceTestUtils.latestCommitRequestTime(storage, basePath)
    }
    val hudiSnapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)

    assertEquals(100, hudiSnapshotDF1.count()) // still 100, since we only updated

    // Second Operation:
    // Upsert the update to the default partitions with duplicate records. Produced a log file for each parquet.
    // SNAPSHOT view should read the log files only with the latest commit time.
    val records2 = recordsToStrings(dataGen.generateUniqueUpdates("002", 100)).asScala.toSeq
    val inputDF2: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)
    HoodieTestUtils.validateTableConfig(storage, basePath, expectedConfigs, nonExistentConfigs)
    val commit2CompletionTime = if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    } else {
      DataSourceTestUtils.latestCommitRequestTime(storage, basePath)
    }
    val hudiSnapshotDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(100, hudiSnapshotDF2.count()) // still 100, since we only updated
    val commit1Time = hudiSnapshotDF1.select("_hoodie_commit_time").head().get(0).toString
    val commit2Time = hudiSnapshotDF2.select("_hoodie_commit_time").head().get(0).toString
    assertEquals(hudiSnapshotDF2.select("_hoodie_commit_time").distinct().count(), 1)
    assertTrue(commit2Time > commit1Time)
    assertEquals(100, hudiSnapshotDF2.join(hudiSnapshotDF1, Seq("_hoodie_record_key"), "left").count())

    // incremental view
    // validate incremental queries only for table version 8
    // 1.0 reader (table version 8) supports incremental query reads using completion time
    if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      // base file only
      val hudiIncDF1 = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, "000")
        .option(DataSourceReadOptions.END_COMMIT.key, commit1CompletionTime)
        .load(basePath)
      assertEquals(100, hudiIncDF1.count())
      assertEquals(1, hudiIncDF1.select("_hoodie_commit_time").distinct().count())
      assertEquals(commit1Time, hudiIncDF1.select("_hoodie_commit_time").head().get(0).toString)
      hudiIncDF1.limit(1).collect

      // log file only
      val hudiIncDF2 = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, commit1CompletionTime)
        .option(DataSourceReadOptions.END_COMMIT.key, commit2CompletionTime)
        .load(basePath)
      assertEquals(100, hudiIncDF2.count())
      assertEquals(1, hudiIncDF2.select("_hoodie_commit_time").distinct().count())
      assertEquals(commit2Time, hudiIncDF2.select("_hoodie_commit_time").head().get(0).toString)
      hudiIncDF2.limit(1).collect

      // base file + log file
      val hudiIncDF3 = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, "000")
        .option(DataSourceReadOptions.END_COMMIT.key, commit2CompletionTime)
        .load(basePath)
      assertEquals(100, hudiIncDF3.count())
      // log file being load
      assertEquals(1, hudiIncDF3.select("_hoodie_commit_time").distinct().count())
      assertEquals(commit2Time, hudiIncDF3.select("_hoodie_commit_time").head().get(0).toString)

      // Test incremental query has no instant in range
      val emptyIncDF = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, "000")
        .option(DataSourceReadOptions.END_COMMIT.key, "001")
        .load(basePath)
      assertEquals(0, emptyIncDF.count())
    }

    // Unmerge
    val hudiSnapshotSkipMergeDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .option(DataSourceReadOptions.REALTIME_MERGE.key, DataSourceReadOptions.REALTIME_SKIP_MERGE_OPT_VAL)
      .load(basePath)
    assertEquals(200, hudiSnapshotSkipMergeDF2.count())
    assertEquals(100, hudiSnapshotSkipMergeDF2.select("_hoodie_record_key").distinct().count())
    assertEquals(200, hudiSnapshotSkipMergeDF2.join(hudiSnapshotDF2, Seq("_hoodie_record_key"), "left").count())

    // Test Read Optimized Query on MOR table
    val hudiRODF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)
    assertEquals(100, hudiRODF2.count())

    // Third Operation:
    // Upsert another update to the default partitions with 50 duplicate records. Produced the second log file for each parquet.
    // SNAPSHOT view should read the latest log files.
    val records3 = recordsToStrings(dataGen.generateUniqueUpdates("003", 50)).asScala.toSeq
    val inputDF3: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)
    HoodieTestUtils.validateTableConfig(storage, basePath, expectedConfigs, nonExistentConfigs)
    val hudiSnapshotDF3 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    // still 100, because we only updated the existing records
    assertEquals(100, hudiSnapshotDF3.count())

    // 50 from commit2, 50 from commit3
    assertEquals(hudiSnapshotDF3.select("_hoodie_commit_time").distinct().count(), 2)
    assertEquals(50, hudiSnapshotDF3.filter(col("_hoodie_commit_time") > commit2Time).count())
    assertEquals(50,
      hudiSnapshotDF3.join(hudiSnapshotDF2, Seq("_hoodie_record_key", "_hoodie_commit_time"), "inner").count())

    // incremental query from commit2Time
    // validate incremental queries only for table version 8
    // 1.0 reader (table version 8) supports incremental query reads using completion time
    if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      val hudiIncDF4 = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, commit2CompletionTime)
        .load(basePath)
      assertEquals(50, hudiIncDF4.count())

      // skip merge incremental view
      // including commit 2 and commit 3
      val hudiIncDF4SkipMerge = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, "000")
        .option(DataSourceReadOptions.REALTIME_MERGE.key, DataSourceReadOptions.REALTIME_SKIP_MERGE_OPT_VAL)
        .load(basePath)
      assertEquals(250, hudiIncDF4SkipMerge.count())
    }

    // Fourth Operation:
    // Insert records to a new partition. Produced a new parquet file.
    // SNAPSHOT view should read the latest log files from the default partition and parquet from the new partition.
    val partitionPaths = new Array[String](1)
    partitionPaths.update(0, "2020/01/10")
    val newDataGen = new HoodieTestDataGenerator(partitionPaths)
    val records4 = recordsToStrings(newDataGen.generateInserts("004", 100)).asScala.toSeq
    val inputDF4: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records4, 2))
    inputDF4.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)
    HoodieTestUtils.validateTableConfig(storage, basePath, expectedConfigs, nonExistentConfigs)
    val hudiSnapshotDF4 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    // 200, because we insert 100 records to a new partition
    assertEquals(200, hudiSnapshotDF4.count())
    assertEquals(100,
      hudiSnapshotDF1.join(hudiSnapshotDF4, Seq("_hoodie_record_key"), "inner").count())

    // Incremental query, 50 from log file, 100 from base file of the new partition.
    // validate incremental queries only for table version 8
    // 1.0 reader (table version 8) supports incremental query reads using completion time
    if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      val hudiIncDF5 = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, commit2CompletionTime)
        .load(basePath)
      assertEquals(150, hudiIncDF5.count())
    }

    // Fifth Operation:
    // Upsert records to the new partition. Produced a newer version of parquet file.
    // SNAPSHOT view should read the latest log files from the default partition
    // and the latest parquet from the new partition.
    val records5 = recordsToStrings(newDataGen.generateUniqueUpdates("005", 50)).asScala.toSeq
    val inputDF5: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records5, 2))
    inputDF5.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)
    val commit5CompletionTime = if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    } else {
      DataSourceTestUtils.latestCommitRequestTime(storage, basePath)
    }
    HoodieTestUtils.validateTableConfig(storage, basePath, expectedConfigs, nonExistentConfigs)
    val hudiSnapshotDF5 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(200, hudiSnapshotDF5.count())

    // Sixth Operation:
    // Insert 2 records and trigger compaction.
    val records6 = recordsToStrings(newDataGen.generateInserts("006", 2)).asScala.toSeq
    val inputDF6: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records6, 2))
    inputDF6.write.format("org.apache.hudi")
      .options(writeOpts)
      .option("hoodie.compact.inline", "true")
      .mode(SaveMode.Append)
      .save(basePath)
    HoodieTestUtils.validateTableConfig(storage, basePath, expectedConfigs, nonExistentConfigs)
    val commit6CompletionTime = if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    } else {
      DataSourceTestUtils.latestCommitRequestTime(storage, basePath)
    }
    val hudiSnapshotDF6 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath).where("partition = '2020/01/10'")
    assertEquals(102, hudiSnapshotDF6.count())
    // validate incremental queries only for table version 8
    // 1.0 reader (table version 8) supports incremental query reads using completion time
    if (tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      val hudiIncDF6 = spark.read.format("org.apache.hudi")
        .options(readOpts)
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, commit5CompletionTime)
        .option(DataSourceReadOptions.END_COMMIT.key, commit6CompletionTime)
        .load(basePath)
      // even though compaction updated 150 rows, since preserve commit metadata is true, they won't be part of incremental query.
      // inserted 2 new row
      assertEquals(2, hudiIncDF6.count())
    }
  }

  @Test
  def testSpill() {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.SPARK)

    val records1 = recordsToStrings(dataGen.generateInserts("001", 100)).asScala.toSeq
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option("hoodie.compact.inline", "false") // else fails due to compaction & deltacommit instant times being same
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val records2 = recordsToStrings(dataGen.generateUniqueUpdates("002", 100)).asScala.toSeq
    val inputDF2: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)

    // Make force spill
    spark.sparkContext.hadoopConfiguration.set(
      HoodieMemoryConfig.MAX_MEMORY_FRACTION_FOR_COMPACTION.key, "0.00001")
    val hudiSnapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(100, hudiSnapshotDF1.count()) // still 100, since we only updated
    spark.sparkContext.hadoopConfiguration.set(
      HoodieMemoryConfig.MAX_MEMORY_FRACTION_FOR_COMPACTION.key,
      HoodieMemoryConfig.DEFAULT_MR_COMPACTION_MEMORY_FRACTION)
  }

  @ParameterizedTest
  @CsvSource(value = Array("string;8", "string;9", "decimal(10,2);8", "decimal(10,2);9"), delimiter = ';')
  def testPrecombinedDeleteWithEngineOrdering(orderingType: String, tableVersion: Int): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.SPARK)
    val opts = writeOpts ++ Map(
      TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      RECORDKEY_FIELD.key -> "id",
      PARTITIONPATH_FIELD.key -> "",
      HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> RecordMergeMode.EVENT_TIME_ORDERING.name(),
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString,
      HoodieTableConfig.VERSION.key -> tableVersion.toString,
      "hoodie.compact.inline" -> "false")

    def write(rows: Seq[(String, String, Boolean)], mode: SaveMode): Unit = {
      val localSpark = spark
      import localSpark.implicits._
      rows.toDF("id", "ts", "_hoodie_is_deleted")
        .withColumn("ts", col("ts").cast(orderingType))
        .coalesce(1).write.format("hudi").options(opts).mode(mode).save(basePath)
    }

    write(Seq(("id1", "100", false), ("id2", "100", false)), SaveMode.Overwrite)
    // Both keys go through precombine. The older delete must not remove id1's base row.
    write(Seq(("id1", "050", false), ("id1", "060", true),
      ("id2", "050", false), ("id2", "110", true)), SaveMode.Append)

    val rows = spark.read.format("hudi").options(readOpts).load(basePath).select("id", "ts").collect()
    assertEquals(1, rows.length)
    assertEquals("id1", rows.head.getString(0))
    assertEquals(0, BigDecimal(rows.head.get(1).toString).compare(BigDecimal(100)))
  }

  @ParameterizedTest
  @CsvSource(value = Array("AVRO,6", "AVRO,8", "SPARK,6", "SPARK,8"))
  def testPayloadDelete(recordType: HoodieRecordType, tableVersion: Int) {
    var (writeOpts, readOpts) = getWriterReaderOpts(recordType)
    writeOpts = writeOpts + (HoodieTableConfig.VERSION.key() -> tableVersion.toString,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> tableVersion.toString)

    // First Operation:
    // Producing parquet files to three default partitions.
    // SNAPSHOT view on MOR table with parquet files only.
    val records1 = recordsToStrings(dataGen.generateInserts("001", 100)).asScala.toSeq
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option("hoodie.compact.inline", "false") // else fails due to compaction & deltacommit instant times being same
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val commit1CompletionTime = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))
    val hudiSnapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(100, hudiSnapshotDF1.count()) // still 100, since we only updated

    // Second Operation:
    // Upsert 50 delete records
    // Snopshot view should only read 50 records
    val records2 = recordsToStrings(dataGen.generateUniqueDeleteRecords("002", 50)).asScala.toSeq
    val inputDF2: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)
    val hudiSnapshotDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(50, hudiSnapshotDF2.count()) // 50 records were deleted
    assertEquals(hudiSnapshotDF2.select("_hoodie_commit_time").distinct().count(), 1)
    val commit1Time = hudiSnapshotDF1.select("_hoodie_commit_time").head().get(0).toString
    val commit2Time = hudiSnapshotDF2.select("_hoodie_commit_time").head().get(0).toString
    assertTrue(commit1Time.equals(commit2Time))
    assertEquals(50, hudiSnapshotDF2.join(hudiSnapshotDF1, Seq("_hoodie_record_key"), "left").count())

    // unmerge query, skip the delete records
    val hudiSnapshotDF2Unmerge = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .option(DataSourceReadOptions.REALTIME_MERGE.key, DataSourceReadOptions.REALTIME_SKIP_MERGE_OPT_VAL)
      .load(basePath)
    assertEquals(100, hudiSnapshotDF2Unmerge.count())

    // incremental query, read 50 delete records from log file and get 0 count.
    val hudiIncDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commit1CompletionTime)
      .load(basePath)
    assertEquals(0, hudiIncDF1.count())

    // Third Operation:
    // Upsert 50 delete records to delete the reset
    // Snopshot view should read 0 record
    val records3 = recordsToStrings(dataGen.generateUniqueDeleteRecords("003", 50)).asScala.toSeq
    val inputDF3: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)
    val hudiSnapshotDF3 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(0, hudiSnapshotDF3.count()) // 100 records were deleted, 0 record to load
  }

  @ParameterizedTest
  @CsvSource(value = Array("AVRO,6", "AVRO,8", "SPARK,6", "SPARK,8"))
  def testPrunedFiltered(recordType: HoodieRecordType, tableVersion: Int) {
    var (writeOpts, readOpts) = getWriterReaderOpts(recordType)
    writeOpts = writeOpts + (HoodieTableConfig.VERSION.key() -> tableVersion.toString,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> tableVersion.toString)

    // First Operation:
    // Producing parquet files to three default partitions.
    // SNAPSHOT view on MOR table with parquet files only.

    // Overriding the partition-path field
    val opts = writeOpts + (DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition_path")

    val hoodieRecords1 = dataGen.generateInserts("001", 100)

    val inputDF1 = toDataset(spark, hoodieRecords1)
    inputDF1.write.format("org.apache.hudi")
      .options(opts)
      .option("hoodie.compact.inline", "false") // else fails due to compaction & deltacommit instant times being same
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .option(DataSourceWriteOptions.PAYLOAD_CLASS_NAME.key, classOf[DefaultHoodieRecordPayload].getName)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val commit1CompletionTime = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    val hudiSnapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    val commit1Time = hudiSnapshotDF1.select("_hoodie_commit_time").head().get(0).toString

    assertEquals(100, hudiSnapshotDF1.count())
    // select nested columns with order different from the actual schema
    assertEquals("amount,currency,tip_history,_hoodie_commit_seqno",
      hudiSnapshotDF1
        .select("fare.amount", "fare.currency", "tip_history", "_hoodie_commit_seqno")
        .orderBy(desc("_hoodie_commit_seqno"))
        .columns.mkString(","))

    // Second Operation:
    // Upsert 50 update records
    // Snopshot view should read 100 records
    val records2 = dataGen.generateUniqueUpdates("002", 50)
    val inputDF2 = toDataset(spark, records2)
    inputDF2.write.format("org.apache.hudi")
      .options(opts)
      .mode(SaveMode.Append)
      .save(basePath)
    val hudiSnapshotDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    val hudiIncDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "000")
      .load(basePath)
    val hudiIncDF1Skipmerge = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.REALTIME_MERGE.key, DataSourceReadOptions.REALTIME_SKIP_MERGE_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "000")
      .load(basePath)
    val hudiIncDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, if (tableVersion == 6) commit1Time else commit1CompletionTime)
      .load(basePath)

    // filter first commit and only read log records
    assertEquals(50,  hudiSnapshotDF2.select("_hoodie_commit_seqno", "fare.amount", "fare.currency", "tip_history")
      .filter(col("_hoodie_commit_time") > commit1Time).count())
    assertEquals(50,  hudiIncDF1.select("_hoodie_commit_seqno", "fare.amount", "fare.currency", "tip_history")
      .filter(col("_hoodie_commit_time") > commit1Time).count())
    assertEquals(50,  hudiIncDF2
      .select("_hoodie_commit_seqno", "fare.amount", "fare.currency", "tip_history").count())
    assertEquals(150,  hudiIncDF1Skipmerge
      .select("_hoodie_commit_seqno", "fare.amount", "fare.currency", "tip_history").count())

    // select nested columns with order different from the actual schema
    verifySchemaAndTypes(hudiSnapshotDF1)
    verifySchemaAndTypes(hudiSnapshotDF2)
    verifySchemaAndTypes(hudiIncDF1)
    verifySchemaAndTypes(hudiIncDF2)
    verifySchemaAndTypes(hudiIncDF1Skipmerge)

    // make sure show() work
    verifyShow(hudiSnapshotDF1)
    verifyShow(hudiSnapshotDF2)
    verifyShow(hudiIncDF1)
    verifyShow(hudiIncDF2)
    verifyShow(hudiIncDF1Skipmerge)

    val record3 = dataGen.generateUpdatesWithTimestamp("003", hoodieRecords1, -1)
    val inputDF3 = toDataset(spark, record3)
    inputDF3.write.format("org.apache.hudi").options(opts)
      .mode(SaveMode.Append).save(basePath)

    val hudiSnapshotDF3 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)

    verifyShow(hudiSnapshotDF3);

    assertEquals(100, hudiSnapshotDF3.count())
    assertEquals(0, hudiSnapshotDF3.filter("rider = 'rider-003'").count())
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testVectorizedReader(recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    spark.conf.set("spark.sql.parquet.enableVectorizedReader", true)
    assertTrue(spark.conf.get("spark.sql.parquet.enableVectorizedReader").toBoolean)
    // Vectorized Reader will only be triggered with AtomicType schema,
    // which is not null, UDTs, arrays, structs, and maps.
    val schema = HoodieTestDataGenerator.SHORT_TRIP_SCHEMA
    val records1 = recordsToStrings(dataGen.generateInsertsAsPerSchema("001", 100, schema)).asScala.toSeq
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option("hoodie.compact.inline", "false") // else fails due to compaction & deltacommit instant times being same
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val hudiSnapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(100, hudiSnapshotDF1.count())

    val records2 = recordsToStrings(dataGen.generateUniqueUpdatesAsPerSchema("002", 50, schema))
      .asScala.toSeq
    val inputDF2: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)
    val hudiSnapshotDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)
    assertEquals(100, hudiSnapshotDF2.count())

    // loading correct type
    val sampleRow = hudiSnapshotDF2
      .select("fare", "driver", "_hoodie_is_deleted")
      .head()
    assertEquals(sampleRow.getDouble(0), sampleRow.get(0))
    assertEquals(sampleRow.getString(1), sampleRow.get(1))
    assertEquals(sampleRow.getBoolean(2), sampleRow.get(2))

    // test show()
    hudiSnapshotDF1.limit(1).collect
    hudiSnapshotDF2.limit(1).collect
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testPreCombineFieldForReadMOR(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    writeData((1, "a0", 10, 100, false), writeOpts)
    checkAnswer((1, "a0", 10, 100, false), readOpts)

    writeData((1, "a0", 12, 99, false), writeOpts)
    // The value has not update, because the version 99 < 100
    checkAnswer((1, "a0", 10, 100, false), readOpts)

    writeData((1, "a0", 12, 101, false), writeOpts)
    // The value has update
    checkAnswer((1, "a0", 12, 101, false), readOpts)

    writeData((1, "a0", 14, 98, false), writeOpts)
    // Latest value should be ignored if preCombine honors ordering
    checkAnswer((1, "a0", 12, 101, false), readOpts)

    writeData((1, "a0", 16, 97, true), writeOpts)
    // Ordering value will be honored, the delete record is considered as obsolete
    // because it has smaller version number (97 < 101)
    checkAnswer((1, "a0", 12, 101, false), readOpts)

    writeData((1, "a0", 18, 96, false), writeOpts)
    // Ordering value will be honored, the data record is considered as obsolete
    // because it has smaller version number (96 < 101)
    checkAnswer((1, "a0", 12, 101, false), readOpts)
  }

  private def writeData(data: (Int, String, Int, Int, Boolean), opts: Map[String, String]): Unit = {
    val _spark = spark
    import _spark.implicits._
    val df = Seq(data).toDF("id", "name", "value", "version", "_hoodie_is_deleted")
    df.write.format("org.apache.hudi")
      .options(opts)
      // use DefaultHoodieRecordPayload here
      .option(PAYLOAD_CLASS_NAME.key, classOf[DefaultHoodieRecordPayload].getCanonicalName)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .option(RECORDKEY_FIELD.key, "id")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "version")
      .option(PARTITIONPATH_FIELD.key, "")
      .mode(SaveMode.Append)
      .save(basePath)
  }

  private def checkAnswer(expect: (Int, String, Int, Int, Boolean), opts: Map[String, String]): Unit = {
    val readDf = spark.read.format("org.apache.hudi")
      .options(opts)
      .load(basePath)
    if (expect._5) {
      assertTrue(readDf.isEmpty, "Found df " + readDf.collectAsList().get(0).mkString(","))
    } else {
      val row1 = readDf.select("id", "name", "value", "version", "_hoodie_is_deleted").take(1)(0)
      assertEquals(Row(expect.productIterator.toSeq: _*), row1)
    }
  }

  def verifySchemaAndTypes(df: DataFrame): Unit = {
    assertEquals("amount,currency,tip_history,_hoodie_commit_seqno",
      df.select("fare.amount", "fare.currency", "tip_history", "_hoodie_commit_seqno")
        .orderBy(desc("_hoodie_commit_seqno"))
        .columns.mkString(","))
    val sampleRow = df
      .select("begin_lat", "current_date", "fare.currency", "tip_history", "nation")
      .orderBy(desc("_hoodie_commit_time"))
      .head()
    assertEquals(sampleRow.getDouble(0), sampleRow.get(0))
    assertEquals(sampleRow.getDate(1), sampleRow.get(1))
    assertEquals(sampleRow.getString(2), sampleRow.get(2))
    assertEquals(sampleRow.getSeq(3), sampleRow.get(3))
    assertEquals(sampleRow.getAs[Array[Byte]](4), sampleRow.get(4))
  }

  def verifyShow(df: DataFrame): Unit = {
    df.limit(1).collect()
    df.select("_hoodie_commit_seqno", "fare.amount", "fare.currency", "tip_history").limit(1).collect()
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableVersion], names = Array("SIX", "EIGHT"))
  def testIncrementalQueryMORWithCompactionAndClean(tableVersion: HoodieTableVersion): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO)
    initMetaClient(HoodieTableType.MERGE_ON_READ)
    // delta commit1
    // delta commit2
    // delta commit3
    // commit <--compaction
    // delta commit4
    // delta commit5
    // clean
    for (i <- 1 to 5) {
      val records = recordsToStrings(dataGen.generateInserts("%05d".format(i), 10)).asScala.toList
      val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

      inputDF.write.format("hudi")
        .options(writeOpts)
        .option(HoodieCompactionConfig.INLINE_COMPACT.key(), "true")
        .option(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), tableVersion.versionCode().toString)
        .option(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key(), "3")
        .option(HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key(), "2")
        .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
        .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
        // Use InMemoryIndex to generate log only mor table.
        .option(HoodieIndexConfig.INDEX_TYPE.key, IndexType.INMEMORY.toString)
        .mode(if (i == 1) SaveMode.Overwrite else SaveMode.Append)
        .save(basePath)
    }

    // specify begin time as 000 for the incremental query, and the query will fallback to full table scan.
    val rowCount1 = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.INCREMENTAL_FALLBACK_TO_FULL_TABLE_SCAN.key(), "true")
      .option(DataSourceReadOptions.START_COMMIT.key(), "000")
      .load(basePath)
      .count()
    assertEquals(50, rowCount1)
  }

  @ParameterizedTest
  @CsvSource(Array(
    "true,false,AVRO", "true,true,AVRO", "false,true,AVRO", "false,false,AVRO",
    "true,false,SPARK", "true,true,SPARK", "false,true,SPARK", "false,false,SPARK"
  ))
  def testQueryMORWithBasePathAndFileIndex(partitionEncode: Boolean, isMetadataEnabled: Boolean, recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val N = 20
    // Test query with partition prune if URL_ENCODE_PARTITIONING has enable
    val records1 = dataGen.generateInsertsContainsAllPartitions("000", N)
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1).asScala.toSeq, 2))
    inputDF1.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, partitionEncode)
      .option(HoodieMetadataConfig.ENABLE.key, isMetadataEnabled)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val commitInstantTime1 = HoodieDataSourceHelpers.latestCommit(storage, basePath)
    val commitCompletionTime1 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    val countIn20160315 = records1.asScala.count(record => record.getPartitionPath == "2016/03/15")
    // query the partition by filter
    val count1 = spark.read.format("hudi")
      .options(readOpts)
      .option(HoodieMetadataConfig.ENABLE.key, isMetadataEnabled)
      .load(basePath)
      .filter("partition = '2016/03/15'")
      .count()
    assertEquals(countIn20160315, count1)

    // query the partition by path
    val partitionPath = if (partitionEncode) "2016%2F03%2F15" else "2016/03/15"
    val count2 = spark.read.format("hudi")
      .options(readOpts)
      .option(HoodieMetadataConfig.ENABLE.key, isMetadataEnabled)
      .load(basePath + s"/$partitionPath")
      .count()
    assertEquals(countIn20160315, count2)

    // Second write with Append mode
    val records2 = dataGen.generateInsertsContainsAllPartitions("000", N + 1)
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records2).asScala.toSeq, 2))
    inputDF2.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, partitionEncode)
      .option(HoodieMetadataConfig.ENABLE.key, isMetadataEnabled)
      .mode(SaveMode.Append)
      .save(basePath)
    // Incremental query without "*" in path
    val hoodieIncViewDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commitCompletionTime1)
      .load(basePath)
    assertEquals(N + 1, hoodieIncViewDF1.count())
  }

  @ParameterizedTest
  @CsvSource(Array(
    "true, false, AVRO", "false, true, AVRO", "false, false, AVRO", "true, true, AVRO",
    "true, false, SPARK", "false, true, SPARK", "false, false, SPARK", "true, true, SPARK"
  ))
  def testMORPartitionPrune(partitionEncode: Boolean, hiveStylePartition: Boolean, recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val partitions = Array("2021/03/01", "2021/03/02", "2021/03/03", "2021/03/04", "2021/03/05")
    val newDataGen =  new HoodieTestDataGenerator(partitions)
    val records1 = newDataGen.generateInsertsContainsAllPartitions("000", 100).asScala
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1.asJava).asScala.toSeq, 2))

    val partitionCounts = partitions.map(p => p -> records1.count(r => r.getPartitionPath == p)).toMap

    inputDF1.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, partitionEncode)
      .option(DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key, hiveStylePartition)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val count1 = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .filter("partition = '2021/03/01'")
      .count()
    assertEquals(partitionCounts("2021/03/01"), count1)

    val count2 = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .filter("partition > '2021/03/01' and partition < '2021/03/03'")
      .count()
    assertEquals(partitionCounts("2021/03/02"), count2)

    val count3 = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .filter("partition != '2021/03/01'")
      .count()
    assertEquals(records1.size - partitionCounts("2021/03/01"), count3)

    val count4 = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .filter("partition like '2021/03/03%'")
      .count()
    assertEquals(partitionCounts("2021/03/03"), count4)

    val count5 = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .filter("partition like '%2021/03/%'")
      .count()
    assertEquals(records1.size, count5)

    val count6 = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .filter("partition = '2021/03/01' or partition = '2021/03/05'")
      .count()
    assertEquals(partitionCounts("2021/03/01") + partitionCounts("2021/03/05"), count6)

    val count7 = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .filter("substr(partition, 9, 10) = '03'")
      .count()

    assertEquals(partitionCounts("2021/03/03"), count7)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testReadLogOnlyMergeOnReadTable(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    initMetaClient(HoodieTableType.MERGE_ON_READ)
    val records1 = dataGen.generateInsertsContainsAllPartitions("000", 20)
    val inputDF = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1).asScala.toSeq, 2))
    inputDF.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      // Use InMemoryIndex to generate log only mor table.
      .option(HoodieIndexConfig.INDEX_TYPE.key, IndexType.INMEMORY.toString)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    // There should no base file in the file list.
    assertTrue(DataSourceTestUtils.isLogFileOnly(basePath))
    // Test read log only mor table.
    assertEquals(20, spark.read.format("hudi").options(readOpts).load(basePath).count())
  }

  @Test
  def testTempFilesCleanForClustering(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts()

    val records1 = recordsToStrings(dataGen.generateInserts("001", 1000)).asScala.toSeq
    val inputDF1: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key(), DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key(), DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      // option for clustering
      .option("hoodie.clustering.inline", "true")
      .option("hoodie.clustering.plan.strategy.sort.columns", "begin_lat, begin_lon")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val tempPath = new Path(basePath, HoodieTableMetaClient.TEMPFOLDER_NAME)
    val fs = tempPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
    assertEquals(true, fs.listStatus(tempPath).isEmpty)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testClusteringOnNullableColumn(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val records1 = recordsToStrings(dataGen.generateInserts("001", 1000)).asScala.toSeq
    val inputDF1: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records1, 2))
      .withColumn("cluster_id", when(expr("end_lon < 0.2 "), lit(null).cast("string"))
          .otherwise(col("_row_key")))
      .withColumn("struct_cluster_col", when(expr("end_lon < 0.1"), lit(null))
          .otherwise(struct(col("cluster_id"), col("_row_key"))))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key(), DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key(), DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      // option for clustering
      .option("hoodie.clustering.inline", "true")
      .option("hoodie.clustering.inline.max.commits", "1")
      .option("hoodie.clustering.plan.strategy.target.file.max.bytes", "1073741824")
      .option("hoodie.clustering.plan.strategy.small.file.limit", "629145600")
      .option("hoodie.clustering.plan.strategy.sort.columns", "struct_cluster_col")
      .mode(SaveMode.Overwrite)
      .save(basePath)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testClusteringSamePrecombine(recordType: HoodieRecordType): Unit = {
    var writeOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.OPERATION.key() -> DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL,
      DataSourceWriteOptions.TABLE_TYPE.key()-> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      "hoodie.clustering.inline"-> "true",
      "hoodie.clustering.inline.max.commits" -> "2",
      "hoodie.clustering.plan.strategy.sort.columns" -> "_row_key",
      "hoodie.metadata.enable" -> "false",
      "hoodie.datasource.write.row.writer.enable" -> "false"
    )
    if (recordType.equals(HoodieRecordType.SPARK)) {
      writeOpts = Map(HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[DefaultSparkRecordMerger].getName,
        HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet") ++ writeOpts
    }
    val records1 = recordsToStrings(dataGen.generateInserts("001", 10)).asScala.toSeq
    val inputDF1: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val records2 = recordsToStrings(dataGen.generateUniqueUpdates("002", 5)).asScala.toSeq
    val inputDF2: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)

    assertEquals(5,
      spark.read.format("hudi").load(basePath)
        .select("_row_key", "partition", "rider")
        .except(inputDF2.select("_row_key", "partition", "rider")).count())
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testClusteringSamePrecombineWithDelete(recordType: HoodieRecordType): Unit = {
    var writeOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.OPERATION.key() -> DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL,
      DataSourceWriteOptions.TABLE_TYPE.key() -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      "hoodie.clustering.inline" -> "true",
      "hoodie.clustering.inline.max.commits" -> "2",
      "hoodie.clustering.plan.strategy.sort.columns" -> "_row_key",
      "hoodie.metadata.enable" -> "false",
      "hoodie.datasource.write.row.writer.enable" -> "false"
    )
    if (recordType.equals(HoodieRecordType.SPARK)) {
      writeOpts = Map(HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[DefaultSparkRecordMerger].getName,
        HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet") ++ writeOpts
    }
    val records1 = recordsToStrings(dataGen.generateInserts("001", 10)).asScala.toSeq
    val inputDF1: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    writeOpts = writeOpts + (DataSourceWriteOptions.OPERATION.key() -> DataSourceWriteOptions.DELETE_OPERATION_OPT_VAL)
    val records2 = recordsToStrings(dataGen.generateUniqueUpdates("002", 5)).asScala.toSeq
    val inputDF2: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)

    assertEquals(5,
      spark.read.format("hudi").load(basePath).count())
  }

  @ParameterizedTest
  @CsvSource(Array("avro, 6", "parquet, 6", "avro, 8", "parquet, 8", "avro, 9", "parquet, 9"))
  def testLogicalTypesReadRepair(logBlockFormat: String, tableVersion: Int): Unit = {
    val logBlockString = if (logBlockFormat == "avro") {
      ""
    } else {
      "_parquet_log"
    }
    val prevTimezone = spark.conf.get("spark.sql.session.timeZone")
    val propertyValue: String = System.getProperty("spark.testing")
    try {
      if (HoodieSparkUtils.isSpark3_3) {
        System.setProperty("spark.testing", "true")
      }
      spark.conf.set("spark.sql.session.timeZone", "UTC")
      val tableName = "trips_logical_types_json_mor_read_v" + tableVersion + logBlockString
      val dataPath = "file://" + basePath + "/" + tableName
      val zipOutput = Paths.get(new URI(dataPath))
      HoodieTestUtils.extractZipToDirectory("/" + tableName + ".zip", zipOutput, getClass)
      val tableBasePath = zipOutput.toString

      val df = spark.read.format("hudi").load(tableBasePath)

      val rows = df.collect()
      assertEquals(20, rows.length)
      for (row <- rows) {
        val hash = row.get(6).asInstanceOf[String].hashCode()
        if ((hash & 1)== 0) {
          assertEquals("2020-01-01T00:00:00.001Z", row.get(15).asInstanceOf[Timestamp].toInstant.toString)
          assertEquals("2020-06-01T12:00:00.000001Z", row.get(16).asInstanceOf[Timestamp].toInstant.toString)
          assertEquals("2015-05-20T12:34:56.001", row.get(17).toString)
          assertEquals("2017-07-07T07:07:07.000001", row.get(18).toString)
        } else {
          assertEquals("2019-12-31T23:59:59.999Z", row.get(15).asInstanceOf[Timestamp].toInstant.toString)
          assertEquals("2020-06-01T11:59:59.999999Z", row.get(16).asInstanceOf[Timestamp].toInstant.toString)
          assertEquals("2015-05-20T12:34:55.999", row.get(17).toString)
          assertEquals("2017-07-07T07:07:06.999999", row.get(18).toString)
        }
      }
      assertEquals(10, df.filter("ts_millis > timestamp('2020-01-01 00:00:00Z')").count())
      assertEquals(10, df.filter("ts_millis < timestamp('2020-01-01 00:00:00Z')").count())
      assertEquals(0, df.filter("ts_millis > timestamp('2020-01-01 00:00:00.001Z')").count())
      assertEquals(0, df.filter("ts_millis < timestamp('2019-12-31 23:59:59.999Z')").count())

      assertEquals(10, df.filter("ts_micros > timestamp('2020-06-01 12:00:00Z')").count())
      assertEquals(10, df.filter("ts_micros < timestamp('2020-06-01 12:00:00Z')").count())
      assertEquals(0, df.filter("ts_micros > timestamp('2020-06-01 12:00:00.000001Z')").count())
      assertEquals(0, df.filter("ts_micros < timestamp('2020-06-01 11:59:59.999999Z')").count())

      assertEquals(10, df.filter("local_ts_millis > CAST('2015-05-20 12:34:56' AS TIMESTAMP_NTZ)").count())
      assertEquals(10, df.filter("local_ts_millis < CAST('2015-05-20 12:34:56' AS TIMESTAMP_NTZ)").count())
      assertEquals(0, df.filter("local_ts_millis > CAST('2015-05-20 12:34:56.001' AS TIMESTAMP_NTZ)").count())
      assertEquals(0, df.filter("local_ts_millis < CAST('2015-05-20 12:34:55.999' AS TIMESTAMP_NTZ)").count())

      assertEquals(10, df.filter("local_ts_micros > CAST('2017-07-07 07:07:07' AS TIMESTAMP_NTZ)").count())
      assertEquals(10, df.filter("local_ts_micros < CAST('2017-07-07 07:07:07' AS TIMESTAMP_NTZ)").count())
      assertEquals(0, df.filter("local_ts_micros > CAST('2017-07-07 07:07:07.000001' AS TIMESTAMP_NTZ)").count())
      assertEquals(0, df.filter("local_ts_micros < CAST('2017-07-07 07:07:06.999999' AS TIMESTAMP_NTZ)").count())
    } finally {
      spark.conf.set("spark.sql.session.timeZone", prevTimezone)
      if (HoodieSparkUtils.isSpark3_3) {
        if (propertyValue == null) {
          System.clearProperty("spark.testing")
        } else {
          System.setProperty("spark.testing", propertyValue)
        }
      }
    }
  }

  /**
   * This tests the case that query by with a specified partition condition on hudi table which is
   * different between the value of the partition field and the actual partition path,
   * like hudi table written by TimestampBasedKeyGenerator.
   *
   * For MOR table, test all the three query modes.
   */
  @ParameterizedTest
  @CsvSource(Array("AVRO", "SPARK"))
  def testPrunePartitionForTimestampBasedKeyGenerator(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val options = commonOpts ++ Map(
      "hoodie.compact.inline" -> "false",
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
      TIMESTAMP_TYPE_FIELD.key -> "DATE_STRING",
      TIMESTAMP_OUTPUT_DATE_FORMAT.key -> "yyyy/MM/dd",
      TIMESTAMP_TIMEZONE_FORMAT.key -> "GMT+8:00",
      TIMESTAMP_INPUT_DATE_FORMAT.key -> "yyyy-MM-dd"
    ) ++ writeOpts

    val dataGen1 = new HoodieTestDataGenerator(Array("2022-01-01"))
    val records1 = recordsToStrings(dataGen1.generateInserts("001", 50)).asScala.toSeq
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)
    val commit1Time = metaClient.getActiveTimeline.lastInstant().get().requestedTime

    val dataGen2 = new HoodieTestDataGenerator(Array("2022-01-02"))
    val records2 = recordsToStrings(dataGen2.generateInserts("002", 60)).asScala.toSeq
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)
    val commit2Time = metaClient.reloadActiveTimeline.lastInstant().get().requestedTime
    val commit2CompletionTime = metaClient.getActiveTimeline.lastInstant().get().getCompletionTime

    val records3 = recordsToStrings(dataGen2.generateUniqueUpdates("003", 20)).asScala.toSeq
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)
    val commit3Time = metaClient.reloadActiveTimeline.lastInstant().get().requestedTime
    val commit3CompletionTime = metaClient.getActiveTimeline.lastInstant().get().getCompletionTime

    // snapshot query
    val snapshotQueryRes = spark.read.format("hudi").options(readOpts).load(basePath)
    assertEquals(snapshotQueryRes.where(s"_hoodie_commit_time = '$commit1Time'").count, 50)
    assertEquals(snapshotQueryRes.where(s"_hoodie_commit_time = '$commit2Time'").count, 40)
    assertEquals(snapshotQueryRes.where(s"_hoodie_commit_time = '$commit3Time'").count, 20)

    assertEquals(snapshotQueryRes.where("partition = '2022-01-01'").count, 50)
    assertEquals(snapshotQueryRes.where("partition = '2022-01-02'").count, 60)

    // read_optimized query
    val readOptimizedQueryRes = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)
    assertEquals(readOptimizedQueryRes.where("partition = '2022-01-01'").count, 50)
    assertEquals(readOptimizedQueryRes.where("partition = '2022-01-02'").count, 60)

    // incremental query
    val incrementalQueryRes = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commit2CompletionTime)
      .option(DataSourceReadOptions.END_COMMIT.key, commit3CompletionTime)
      .load(basePath)
    assertEquals(0, incrementalQueryRes.where("partition = '2022-01-01'").count)
    assertEquals(20, incrementalQueryRes.where("partition = '2022-01-02'").count)
  }

  /**
   * Test read-optimized query on MOR during inflight compaction.
   *
   * The following scenario is tested:
   * Hudi timeline:
   * > Deltacommit1 (DC1, completed), writing file group 1 (fg1)
   * > Deltacommit2 (DC2, completed), updating fg1
   * > Compaction3 (C3, inflight), compacting fg1
   * > Deltacommit4 (DC4, completed), updating fg1
   *
   * On storage, these are the data files for fg1:
   * file slice v1:
   * - fg1_dc1.parquet (from DC1)
   * - .fg1_dc1.log (from DC2)
   * file slice v2:
   * - fg1_c3.parquet (from C3, inflight)
   * - .fg1_c3.log (from DC4)
   *
   * The read-optimized query should read `fg1_dc1.parquet` only in this case.
   */
  @Test
  def testReadOptimizedQueryAfterInflightCompactionAndCompletedDeltaCommit(): Unit = {
    val (tableName, tablePath) = ("hoodie_mor_ro_read_test_table", s"${basePath}_mor_test_table")
    val orderingFields = "col3"
    val recordKeyField = "key"
    val dataField = "age"

    val options = Map[String, String](
      DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
      DataSourceWriteOptions.OPERATION.key -> UPSERT_OPERATION_OPT_VAL,
      HoodieTableConfig.ORDERING_FIELDS.key -> orderingFields,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> recordKeyField,
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
      HoodieWriteConfig.TBL_NAME.key -> tableName,
      "hoodie.insert.shuffle.parallelism" -> "1",
      "hoodie.upsert.shuffle.parallelism" -> "1")

    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO, options)

    // First batch with all inserts
    // Deltacommit1 (DC1, completed), writing file group 1 (fg1)
    // fg1_dc1.parquet written to storage
    // For record key "0", the row is (0, 0, 1000)
    val firstDf = spark.range(0, 10).toDF(recordKeyField)
      .withColumn(orderingFields, expr(recordKeyField))
      .withColumn(dataField, expr(recordKeyField + " + 1000"))

    firstDf.write.format("hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    // Second batch with all updates
    // Deltacommit2 (DC2, completed), updating fg1
    // .fg1_dc1.log (from DC2) written to storage
    // For record key "0", the row is (0, 0, 2000)
    val secondDf = spark.range(0, 10).toDF(recordKeyField)
      .withColumn(orderingFields, expr(recordKeyField))
      .withColumn(dataField, expr(recordKeyField + " + 2000"))

    secondDf.write.format("hudi")
      .options(writeOpts)
      .mode(SaveMode.Append).save(tablePath)

    val compactionOptions = writeOpts ++ Map(
      HoodieCompactionConfig.INLINE_COMPACT_TRIGGER_STRATEGY.key -> CompactionTriggerStrategy.NUM_COMMITS.name,
      HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1",
      DataSourceWriteOptions.ASYNC_COMPACT_ENABLE.key -> "false",
      HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key -> classOf[OverwriteWithLatestAvroPayload].getName
    )

    // Schedule and execute compaction, leaving the compaction inflight
    // Compaction3 (C3, inflight), compacting fg1
    // fg1_c3.parquet is written to storage
    val client = DataSourceUtils.createHoodieClient(
      spark.sparkContext, "", tablePath, tableName,
      compactionOptions.asJava).asInstanceOf[SparkRDDWriteClient[HoodieRecordPayload[Nothing]]]

    val compactionInstant = client.scheduleCompaction(Option.empty()).get()

    // NOTE: this executes the compaction to write the compacted base files, and leaves the
    // compaction instant still inflight, emulating a compaction action that is in progress
    client.compact(compactionInstant).getWriteStatuses.collect();
    client.close()

    // Third batch with all updates
    // Deltacommit4 (DC4, completed), updating fg1
    // .fg1_c3.log (from DC4) is written to storage
    // For record key "0", the row is (0, 0, 3000)
    val thirdDf = spark.range(0, 10).toDF(recordKeyField)
      .withColumn(orderingFields, expr(recordKeyField))
      .withColumn(dataField, expr(recordKeyField + " + 3000"))

    thirdDf.write.format("hudi")
      .options(writeOpts)
      // need to disable inline compaction for this test to avoid the compaction instant being completed
      .option(HoodieCompactionConfig.INLINE_COMPACT.key, "false")
      .mode(SaveMode.Append).save(tablePath)

    // Read-optimized query on MOR
    val roDf = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(
        DataSourceReadOptions.QUERY_TYPE.key,
        DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(tablePath)

    // The base file in the first file slice, i.e., fg1_dc1.parquet, should be read only
    assertEquals(10, roDf.count())
    assertEquals(
      1000L,
      roDf.where(col(recordKeyField) === 0).select(dataField).collect()(0).getLong(0))
  }

  @ParameterizedTest
  @ValueSource(ints = Array(6, 8))
  def testSnapshotQueryAfterInflightDeltaCommit(tableVersion: Int): Unit = {
    val (tableName, tablePath) = ("hoodie_mor_snapshot_read_test_table", s"${basePath}_mor_test_table")
    val orderingFields = "col3"
    val recordKeyField = "key"
    val dataField = "age"

    val options = Map[String, String](
      DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
      DataSourceWriteOptions.OPERATION.key -> UPSERT_OPERATION_OPT_VAL,
      HoodieTableConfig.ORDERING_FIELDS.key -> orderingFields,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> recordKeyField,
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
      HoodieWriteConfig.TBL_NAME.key -> tableName,
      "hoodie.insert.shuffle.parallelism" -> "1",
      "hoodie.upsert.shuffle.parallelism" -> "1")

    var (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO, options)
    writeOpts = writeOpts ++ Map(
      HoodieTableConfig.VERSION.key() -> tableVersion.toString,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> tableVersion.toString)

    val firstDf = spark.range(0, 10).toDF(recordKeyField)
      .withColumn(orderingFields, expr(recordKeyField))
      .withColumn(dataField, expr(recordKeyField + " + 1000"))
    firstDf.write.format("hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    val secondDf = spark.range(0, 10).toDF(recordKeyField)
      .withColumn(orderingFields, expr(recordKeyField))
      .withColumn(dataField, expr(recordKeyField + " + 2000"))
    secondDf.write.format("hudi")
      .options(writeOpts)
      .mode(SaveMode.Append).save(tablePath)

    // Snapshot query on MOR
    val snapshotDf = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(tablePath)

    // Delete last completed instant
    metaClient = createMetaClient(spark, tablePath)
    val files = storage.listDirectEntries(metaClient.getTimelinePath).stream()
      .filter(f => f.getPath.getName.contains(metaClient.getActiveTimeline.lastInstant().get().requestedTime())
        && !f.getPath.getName.contains("inflight")
        && !f.getPath.getName.contains("requested"))
      .collect(Collectors.toList[StoragePathInfo]).asScala
    assertEquals(1, files.size)
    storage.deleteFile(files.head.getPath)

    // verify snapshot query returns data written using firstDf
    assertEquals(10, snapshotDf.count())
    assertEquals(
      1000L,
      snapshotDf.where(col(recordKeyField) === 0).select(dataField).collect()(0).getLong(0))
  }

  @ParameterizedTest
  @CsvSource(Array(
    "AVRO, AVRO, END_MAP",
    "AVRO, SPARK, END_MAP",
    "SPARK, AVRO, END_MAP",
    "AVRO, AVRO, END_ARRAY",
    "AVRO, SPARK, END_ARRAY",
    "SPARK, AVRO, END_ARRAY"))
  def testRecordTypeCompatibilityWithParquetLog(readType: HoodieRecordType,
                                                writeType: HoodieRecordType,
                                                transformMode: String): Unit = {
    def transform(sourceDF: DataFrame, transformed: String): DataFrame = {
      transformed match {
        case "END_MAP" => sourceDF
          .withColumn("obj_ids", array(lit("wk_tenant_id")))
          .withColumn("obj_maps", map(lit("wk_tenant_id"), col("obj_ids")))
        case "END_ARRAY" => sourceDF
          .withColumn("obj_maps", map(lit("wk_tenant_id"), lit("wk_tenant_id")))
          .withColumn("obj_ids", array(col("obj_maps")))
      }
    }

    var (_, readOpts) = getWriterReaderOpts(readType)
    var (writeOpts, _) = getWriterReaderOpts(writeType)
    readOpts = readOpts ++ Map(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet")
    writeOpts = writeOpts ++ Map(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet")
    val records = dataGen.generateInserts("001", 10)

    // End with array
    val inputDF1 = transform(spark.read.json(
      spark.sparkContext.parallelize(recordsToStrings(records).asScala.toSeq, 2))
      .withColumn("wk_tenant_id", lit("wk_tenant_id"))
      .withColumn("ref_id", lit("wk_tenant_id")), transformMode)
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION_OPT_KEY, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE_OPT_KEY, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      // CanIndexLogFile=true
      .option(HoodieIndexConfig.INDEX_TYPE_PROP, IndexType.INMEMORY.name())
      .mode(SaveMode.Overwrite)
      .save(basePath)
    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))

    val snapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE_OPT_KEY, DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL)
      .load(basePath)

    def sort(df: DataFrame): DataFrame = df.sort("_row_key")

    val inputRows = sort(inputDF1).collectAsList()
    val readRows = sort(snapshotDF1.drop(HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq: _*)).collectAsList()

    assertEquals(inputRows, readRows)
  }

  def getWriterReaderOpts(recordType: HoodieRecordType = HoodieRecordType.AVRO,
                          opt: Map[String, String] = commonOpts):
  (Map[String, String], Map[String, String]) = {
    recordType match {
      case HoodieRecordType.SPARK => (opt ++ sparkOpts, sparkOpts)
      case _ => (opt, Map.empty)
    }
  }

  @ParameterizedTest
  @CsvSource(Array("8", "9"))
  def testMergerStrategySet(tableVersion: String): Unit = {
    val (writeOpts, _) = getWriterReaderOpts()
    val input = recordsToStrings(dataGen.generateInserts("000", 1)).asScala
    val inputDf= spark.read.json(spark.sparkContext.parallelize(input.toSeq, 1))
    val mergerStrategyName = "example_merger_strategy"
    inputDf.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, "MERGE_ON_READ")
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.RECORD_MERGE_STRATEGY_ID.key(), mergerStrategyName)
      .option(DataSourceWriteOptions.RECORD_MERGE_MODE.key(), RecordMergeMode.CUSTOM.name())
      .option(HoodieWriteConfig.WRITE_TABLE_VERSION.key, tableVersion)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)
    assertEquals(metaClient.getTableConfig.getRecordMergeStrategyId, mergerStrategyName)
  }

  @ParameterizedTest
  @CsvSource(value = Array(
    "AVRO;AVRO;string;ts", "SPARK;SPARK;string;ts", "SPARK;SPARK;decimal(10,2);ts", "SPARK;SPARK;string;ts,seq",
    "AVRO;SPARK;string;ts"), delimiter = ';')
  def testNativeDeleteLogWithEngineOrdering(recordType: HoodieRecordType, logCompactionRecordType: HoodieRecordType,
                                            orderingType: String, orderingFields: String): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)
    val opts = writeOpts ++ Map(
      TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      RECORDKEY_FIELD.key -> "id",
      PARTITIONPATH_FIELD.key -> "",
      HoodieTableConfig.ORDERING_FIELDS.key -> orderingFields,
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> RecordMergeMode.EVENT_TIME_ORDERING.name(),
      // Table version 10 writes deletes to native delete log files.
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> HoodieTableVersion.TEN.versionCode().toString,
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
      HoodieCompactionConfig.ENABLE_LOG_COMPACTION.key -> "true",
      HoodieCompactionConfig.LOG_COMPACTION_BLOCKS_THRESHOLD.key -> "1")

    def write(rows: Seq[(String, String, Boolean)], mode: SaveMode): Unit = {
      val localSpark = spark
      import localSpark.implicits._
      rows.toDF("id", "ts", "_hoodie_is_deleted")
        .withColumn("ts", col("ts").cast(orderingType))
        .withColumn("seq", when(col("_hoodie_is_deleted"), lit(null)).otherwise(lit("1")).cast(orderingType))
        .coalesce(1).write.format("hudi").options(opts).mode(mode).save(basePath)
    }

    write(Seq(("id1", "100", false), ("id2", "100", false)), SaveMode.Overwrite)
    // The delete leaves seq null, so with two ordering fields its second value is missing.
    write(Seq(("id1", "110", true)), SaveMode.Append)
    write(Seq(("id2", "120", false)), SaveMode.Append)

    // Log compaction reads the delete back and writes it into a new native delete log. Its record type can differ
    // from the writers', e.g. when a Spark-typed job compacts deletes that an Avro-typed one wrote.
    val logCompactionOpts = if (logCompactionRecordType == HoodieRecordType.SPARK) opts ++ sparkOpts else opts
    val client = DataSourceUtils.createHoodieClient(spark.sparkContext, "", basePath, tableName, logCompactionOpts.asJava)
      .asInstanceOf[SparkRDDWriteClient[HoodieRecordPayload[Nothing]]]
    try {
      val logCompactionInstant = client.scheduleLogCompaction(Option.empty()).get()
      client.logCompact(logCompactionInstant, true)
    } finally {
      client.close()
    }

    def readOrdering(): Map[String, Int] = spark.read.format("hudi").options(readOpts).load(basePath)
      .select("id", "ts").collect().map(row => row.getString(0) -> BigDecimal(row.get(1).toString).toInt).toMap

    // The delete keeps its ordering value: an older update leaves id1 deleted, a newer one brings it back.
    write(Seq(("id1", "105", false)), SaveMode.Append)
    assertEquals(Map("id2" -> 120), readOrdering())
    write(Seq(("id1", "115", false)), SaveMode.Append)
    assertEquals(Map("id1" -> 115, "id2" -> 120), readOrdering())
  }

  /**
   * Test Read-Optimized and time travel query on MOR table with RECORD_INDEX enabled.
   */
  @Test
  def testReadOptimizedAndTimeTravelWithRecordIndex(): Unit = {
    var (writeOpts, readOpts) = getWriterReaderOpts()
    writeOpts = writeOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0",
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
      HoodieIndexConfig.INDEX_TYPE.key -> IndexType.RECORD_INDEX.name()
    )
    readOpts = readOpts ++ Map(
      HoodieMetadataConfig.ENABLE.key -> "true",
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true"
    )
    initMetaClient(HoodieTableType.MERGE_ON_READ)
    // Create a MOR table and add three records to the table.
    val records = recordsToStrings(dataGen.generateInserts("000", 3)).asScala.toSeq
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    var roDf = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)
    // assert count
    assertEquals(3, roDf.count())

    // choose a record to delete
    val deleteRecord = recordsToStrings(dataGen.generateUniqueDeleteRecords("002", 1)).asScala.toSeq
    // get the record key from the deleted record records2
    val recordKey = deleteRecord.head.split(",")(1).split(":")(1).trim.replace("\"", "")
    // delete the record
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(deleteRecord, 1))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.DELETE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    // load RO view again with data skipping enabled
    roDf = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)

    // There should still be 3 records in RO view
    assertEquals(3, roDf.count())
    // deleted record should still show in RO view
    assertEquals(1, roDf.where(s"_row_key = '$recordKey'").count())

    // load snapshot view
    val snapshotDF = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
    // There should be only 2 records in snapshot view
    assertEquals(2, snapshotDF.count())
    // deleted record should NOT show in snapshot view
    assertEquals(0, snapshotDF.where(s"_row_key = '$recordKey'").count())

    // get the first instant on the timeline
    val firstInstant = metaClient.reloadActiveTimeline().filterCompletedInstants().firstInstant().get()
    // do a time travel query with data skipping enabled
    val timeTravelDF = spark.read.format("hudi")
      .options(readOpts)
      .option("as.of.instant", firstInstant.requestedTime)
      .load(basePath)
    // there should still be 3 records in time travel view
    assertEquals(3, timeTravelDF.count())
    // deleted record should still show in time travel view
    assertEquals(1, timeTravelDF.where(s"_row_key = '$recordKey'").count())
  }

  /**
   * Test Secondary Index creation through datasource and metadata write configs.
   *
   * 1. Insert a batch of data with record_index enabled.
   * 2. Upsert another batch of data with secondary index configs.
   * 3. Validate that secondary index is created.
   */
  @Test
  def testSecondaryIndexCreation(): Unit = {
    var (writeOpts, readOpts) = getWriterReaderOpts()
    writeOpts = writeOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0",
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
      HoodieIndexConfig.INDEX_TYPE.key -> IndexType.RECORD_INDEX.name()
    )
    readOpts = readOpts ++ Map(
      HoodieMetadataConfig.ENABLE.key -> "true",
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true"
    )
    initMetaClient(HoodieTableType.MERGE_ON_READ)
    // Create a MOR table and add 10 records to the table.
    val records = recordsToStrings(dataGen.generateInserts("000", 3)).asScala.toSeq
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val snapshotDF = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    assertEquals(3, snapshotDF.count())

    // Upsert another batch with secondary index configs
    val secondaryIndexName = "idx_rider"
    val secondaryIndexColumn = "rider"
    writeOpts = writeOpts ++ Map(
      HoodieMetadataConfig.SECONDARY_INDEX_ENABLE_PROP.key -> "true",
      HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> secondaryIndexName,
      HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> secondaryIndexColumn
    )
    val records2 = recordsToStrings(dataGen.generateInserts("001", 3)).asScala.toSeq
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 10))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)

    // validate that secondary index is created
    metaClient = HoodieTableMetaClient.reload(metaClient)
    assertTrue(metadataPartitionExists(basePath, context, PARTITION_NAME_SECONDARY_INDEX_PREFIX + secondaryIndexName))
    assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains(PARTITION_NAME_SECONDARY_INDEX_PREFIX + secondaryIndexName))

    // let us create one more index
    val secondaryIndexName2 = "idx_driver"
    val secondaryIndexColumn2 = "driver"
    writeOpts = writeOpts ++ Map(
      HoodieMetadataConfig.SECONDARY_INDEX_ENABLE_PROP.key -> "true",
      HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> secondaryIndexName2,
      HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> secondaryIndexColumn2
    )
    val records3 = recordsToStrings(dataGen.generateInserts("002", 3)).asScala.toSeq
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 10))
    inputDF3.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .save(basePath)

    // validate that secondary index is created
    metaClient = HoodieTableMetaClient.reload(metaClient)
    assertTrue(metadataPartitionExists(basePath, context, PARTITION_NAME_SECONDARY_INDEX_PREFIX + secondaryIndexName2))
    assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains(PARTITION_NAME_SECONDARY_INDEX_PREFIX + secondaryIndexName2))
  }

  @Test
  def testMultipleOrderingFields() {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO)

    // Insert Operation
    var records = recordsToStrings(dataGen.generateInserts("003", 100)).asScala.toList
    var inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF = inputDF.withColumn("timestamp", lit(10))

    val commonOptsWithMultipleOrderingFields = writeOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "timestamp,rider",
      DataSourceWriteOptions.RECORD_MERGE_MODE.key() -> RecordMergeMode.EVENT_TIME_ORDERING.name(),
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test"
    )
    inputDF.write.format("hudi")
      .options(commonOptsWithMultipleOrderingFields)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    records = recordsToStrings(dataGen.generateUniqueUpdates("002", 10)).asScala.toList
    inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF = inputDF.withColumn("timestamp", lit(10))
    inputDF.write.format("hudi")
      .options(commonOptsWithMultipleOrderingFields)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    assertEquals(0, spark.read.format("org.apache.hudi").load(basePath).filter("rider = 'rider-002'").count())

    records = recordsToStrings(dataGen.generateUniqueUpdates("004", 10)).asScala.toList
    inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF = inputDF.withColumn("timestamp", lit(10))
    inputDF.write.format("hudi")
      .options(commonOptsWithMultipleOrderingFields)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    assertEquals(10, spark.read.format("org.apache.hudi").load(basePath).filter("rider = 'rider-004'").count())

    records = recordsToStrings(dataGen.generateUniqueUpdates("001", 10)).asScala.toList
    inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF = inputDF.withColumn("timestamp", lit(20))
    inputDF.write.format("hudi")
      .options(commonOptsWithMultipleOrderingFields)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    assertEquals(10, spark.read.format("org.apache.hudi").load(basePath).filter("rider = 'rider-001'").count())
  }

  @ParameterizedTest
  @CsvSource(Array(
    "6,8,true,UPGRADE", // Normal upgrade: table=6, write=8, autoUpgrade=true → should upgrade
    "6,9,true,UPGRADE", // Normal upgrade: table=6, write=9, autoUpgrade=true → should upgrade
    "6,6,false,NO_UPGRADE", // Auto-upgrade disabled: table=6, write=6, autoUpgrade=false → no upgrade
    "6,8,false,NO_UPGRADE", // Auto-upgrade disabled: table=6, write=8, autoUpgrade=false → no upgrade
    "4,8,true,EXCEPTION", // Auto-upgrade enabled: Should throw exception since table version is less than 6
    "4,8,false,EXCEPTION", // Auto-upgrade disabled: Should throw exception since table version is less than 6
    "8,8,false,NO_UPGRADE", // Auto-upgrade disabled: Should not upgrade as auto-upgrade is disabled and same versions
    "8,8,true,NO_UPGRADE" // Auto-upgrade enabled: Should not upgrade as auto-upgrade is enabled and same versions
  ))
  def testBaseHoodieWriteClientUpgradeDecisionLogic(
    tableVersionStr: String,
    writeVersionStr: String,
    autoUpgrade: Boolean,
    expectedResult: String): Unit = {
    val tableVersion = HoodieTableVersion.fromVersionCode(tableVersionStr.toInt)
    val writeVersion = HoodieTableVersion.fromVersionCode(writeVersionStr.toInt)
    // Create a temporary directory for this test
    val testBasePath = s"${basePath}_upgrade_test_${tableVersionStr}_${writeVersionStr}_${autoUpgrade}_${System.currentTimeMillis()}"

    try {
      loadFixtureTable(testBasePath, tableVersion)

      val testWriteOpts = getFixtureCompatibleWriteOpts() ++ Map(
        HoodieWriteConfig.WRITE_TABLE_VERSION.key -> writeVersion.versionCode().toString,
        HoodieWriteConfig.AUTO_UPGRADE_VERSION.key -> autoUpgrade.toString,
        DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
        DataSourceWriteOptions.OPERATION.key -> DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL
      )

      val testData = createFixtureCompatibleTestData()
      val schema = StructType(Array(
        StructField("id", StringType, false),
        StructField("name", StringType, false),
        StructField("ts", LongType, false),
        StructField("partition", StringType, false)
      ))
      val inputDF = spark.createDataFrame(spark.sparkContext.parallelize(testData), schema)

      // Execute the test based on expected result
      expectedResult match {
        case "UPGRADE" =>
          // Should perform upgrade successfully
          inputDF.write.format("hudi")
            .options(testWriteOpts)
            .mode(SaveMode.Append)
            .save(testBasePath)

          // Verify table was upgraded
          val upgradeMetaClient = HoodieTableMetaClient.builder()
            .setConf(storageConf.newInstance())
            .setBasePath(testBasePath)
            .build()
          assertEquals(
            writeVersion.versionCode(),
            upgradeMetaClient.getTableConfig.getTableVersion.versionCode(),
            s"Table should have been upgraded to at least version ${writeVersion.versionCode()}")

          // Verify data integrity
          val resultDF = spark.read.format("hudi").load(testBasePath)
          assertEquals(11, resultDF.count(), "Data should be preserved after upgrade")

        case "NO_UPGRADE" =>
          // Should complete successfully without upgrade
          inputDF.write.format("hudi")
            .options(testWriteOpts)
            .mode(SaveMode.Append)
            .save(testBasePath)

          // Verify table version remained unchanged
          val noUpgradeMetaClient = HoodieTableMetaClient.builder()
            .setConf(storageConf.newInstance())
            .setBasePath(testBasePath)
            .build()
          assertEquals(tableVersion, noUpgradeMetaClient.getTableConfig.getTableVersion,
            s"Table version should remain at $tableVersion")

          // Verify data integrity
          val resultDF = spark.read.format("hudi").load(testBasePath)
          assertEquals(11, resultDF.count(), "Data should be written successfully without upgrade")

        case "EXCEPTION" =>
          // Should throw HoodieUpgradeDowngradeException
          val exception = assertThrows(classOf[HoodieUpgradeDowngradeException]) {
            inputDF.write.format("hudi")
              .options(testWriteOpts)
              .mode(SaveMode.Append)
              .save(testBasePath)
          }

          // Verify exception message contains expected content
          val expectedMessageFragment = if (tableVersion.versionCode() < HoodieTableVersion.SIX.versionCode()) {
            // For Hudi 1.1.0: any table version < 6 throws exception with this message
            "Hudi 1.x release only supports table version greater than version 6 or above"
          } else {
            "upgrade"
          }
          assertTrue(exception.getMessage.contains(expectedMessageFragment),
            s"Exception message should contain '${expectedMessageFragment}', but was: ${exception.getMessage}")
      }

    } finally {
      // Cleanup test directory
      try {
        val testPath = new StoragePath(testBasePath)
        if (storage.exists(testPath)) {
          storage.deleteDirectory(testPath)
        }
      } catch {
        case _: Exception => // Ignore cleanup errors
      }
    }
  }

  @ParameterizedTest
  @CsvSource(Array("6", "9"))
  def testIncrementalAndTimeTravelWithEventTimeOrdering(tableVersion: String): Unit = {
    val _spark = spark
    import _spark.implicits._

    // Configuration with event time ordering enabled
    val commonOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp", // Required for event time ordering
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion,
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "" // non-partitioned
    )

    // Helper method to get commit time based on table version
    // v6 uses requestedTime, v9+ uses completionTime
    def getCommitTime(tableVersion: String): String = {
      metaClient.reloadActiveTimeline()
      val lastInstant = metaClient.getActiveTimeline.filterCompletedInstants().lastInstant().get()
      if (tableVersion == "6") {
        lastInstant.requestedTime
      } else {
        lastInstant.getCompletionTime
      }
    }

    // Helper method to write data and return version-appropriate commit time
    def writeBatch(df: DataFrame, opts: Map[String, String], tableVersion: String, mode: SaveMode = SaveMode.Append): String = {
      df.write.format("hudi").options(opts).mode(mode).save(basePath)
      // Initialize metaClient after first write if it doesn't exist
      if (metaClient == null) {
        metaClient = createMetaClient(spark, basePath)
      }
      getCommitTime(tableVersion)
    }

    // Commit c1 - Initial Insert (10 records with timestamp 1000)
    val df1 = Seq(
      (1, "val1", 1000L, false),
      (2, "val2", 1000L, false),
      (3, "val3", 1000L, false),
      (4, "val4", 1000L, false),
      (5, "val5", 1000L, false),
      (6, "val6", 1000L, false),
      (7, "val7", 1000L, false),
      (8, "val8", 1000L, false),
      (9, "val9", 1000L, false),
      (10, "val10", 1000L, false)
    ).toDF("id", "value", "timestamp", "_hoodie_is_deleted")
    val commit1 = writeBatch(df1, commonOpts, tableVersion, SaveMode.Overwrite)

    // Commit c2 - Updates with mixed ordering values and deletes
    // Tests event time ordering: higher timestamps should win, lower should be ignored
    val df2 = Seq(
      // Updates with higher timestamps (should win over original records)
      (1, "val1_updated_high", 2000L, false),
      (2, "val2_updated_high", 2000L, false),
      (3, "val3_updated_high", 2000L, false),
      // Updates with lower timestamps (should be ignored due to event time ordering)
      (4, "val4_updated_low", 500L, false),
      (5, "val5_updated_low", 500L, false),
      // Deletes using _hoodie_is_deleted column
      (9, "val9", 2000L, true),
      (10, "val10", 2000L, true)
    ).toDF("id", "value", "timestamp", "_hoodie_is_deleted")
    val commit2 = writeBatch(df2, commonOpts, tableVersion)

    metaClient.reload()
    val currentTableVersion = metaClient.getTableConfig.getTableVersion.versionCode()
    assert(currentTableVersion == tableVersion.toInt,
      s"Table version should remain $tableVersion but found $currentTableVersion after second write")

    // Commit c3 - New Inserts (3 new records)
    val df3 = Seq(
      (11, "val11", 3000L, false),
      (12, "val12", 3000L, false),
      (13, "val13", 3000L, false)
    ).toDF("id", "value", "timestamp", "_hoodie_is_deleted")
    val commit3 = writeBatch(df3, commonOpts, tableVersion)

    // Commit c4 - More Updates (should override previous values)
    val df4 = Seq(
      (2, "val2_updated_again", 4000L, false), // Update existing record
      (4, "val4_updated_high", 4000L, false),  // This should now override the original (higher than 1000)
      (6, "val6_updated", 4000L, false)        // Update another record
    ).toDF("id", "value", "timestamp", "_hoodie_is_deleted")
    val commit4 = writeBatch(df4, commonOpts, tableVersion)

    // Commit c5 - Final Delete
    val df5 = Seq(
      (7, "val7", 5000L, true) // Delete record 7
    ).toDF("id", "value", "timestamp", "_hoodie_is_deleted")
    val commit5 = writeBatch(df5, commonOpts, tableVersion)

    // Commit c6 - Test deletes with lower ordering values (should be ignored)
    val df6 = Seq(
      (1, "val1", 500L, true),  // Attempt to delete record 1 with lower timestamp
      (11, "val11", 2000L, true), // Attempt to delete record 11 with lower timestamp
      (13, "val13", 1000L, true)  // Attempt to delete record 13 with lower timestamp
    ).toDF("id", "value", "timestamp", "_hoodie_is_deleted")
    val commit6 = writeBatch(df6, commonOpts, tableVersion)

    // Time Travel Query - Query state as of c2
    // Should show: 8 records (10 original - 2 deletes)
    // Records 1,2,3 should have updated values (higher timestamps)
    // Records 4,5 should have original values (lower timestamp updates ignored)
    val timeTravelDf2 = spark.read.format("hudi")
      .option(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key, commit2)
      .load(basePath)
      .select("id", "value", "timestamp")
      .orderBy("id")
      .collect()

    val expectedC2 = Array(
      Row(1, "val1_updated_high", 2000L), // Updated (higher timestamp)
      Row(2, "val2_updated_high", 2000L), // Updated (higher timestamp)
      Row(3, "val3_updated_high", 2000L), // Updated (higher timestamp)
      Row(4, "val4", 1000L),              // Original value kept (lower timestamp update ignored)
      Row(5, "val5", 1000L),              // Original value kept (lower timestamp update ignored)
      Row(6, "val6", 1000L),              // Original value
      Row(7, "val7", 1000L),              // Original value
      Row(8, "val8", 1000L)               // Original value
      // Records 9 and 10 are deleted
    )
    assertEquals(expectedC2.length, timeTravelDf2.length)
    expectedC2.zip(timeTravelDf2).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Time Travel Query - Query state as of c4
    // Should show: 11 records (8 from c2 + 3 new from c3, with updates from c4)
    val timeTravelDf4 = spark.read.format("hudi")
      .option(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key, commit4)
      .load(basePath)
      .select("id", "value", "timestamp")
      .orderBy("id")
      .collect()

    val expectedC4 = Array(
      Row(1, "val1_updated_high", 2000L), // From c2
      Row(2, "val2_updated_again", 4000L), // Updated in c4
      Row(3, "val3_updated_high", 2000L), // From c2
      Row(4, "val4_updated_high", 4000L), // Finally updated in c4 (higher than original)
      Row(5, "val5", 1000L),              // Still original value
      Row(6, "val6_updated", 4000L),      // Updated in c4
      Row(7, "val7", 1000L),              // Original value (deleted later in c5)
      Row(8, "val8", 1000L),              // Original value
      Row(11, "val11", 3000L),            // New record from c3
      Row(12, "val12", 3000L),            // New record from c3
      Row(13, "val13", 3000L)             // New record from c3
    )
    assertEquals(expectedC4.length, timeTravelDf4.length)
    expectedC4.zip(timeTravelDf4).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Incremental Query (c1, c3) - Multi-commit range
    // Note: Incremental query range semantics differ by table version:
    // - v6: Uses open_close range (START exclusive, END inclusive) so for now doing a commit - 1 on start time
    // - v9: Uses close_close range (both START and END inclusive)
    val incrementalDf1 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "000")
      .option(DataSourceReadOptions.END_COMMIT.key, commit3)
      .load(basePath)
      .select("id", "value", "timestamp")
      .orderBy("id")
      .collect()

    // Expected records for incremental query (c1, c3):
    // Should include all changes from c1, c2, and c3
    // - c1: Initial inserts 1-10
    // - c2: Updates to 1,2,3 (higher timestamps), 4,5 (lower timestamps ignored but still appear as touched), deletes 9,10
    // - c3: New inserts 11,12,13
    val expectedIncremental1 = Array(
      Row(1, "val1_updated_high", 2000L),  // Original from c1, updated in c2
      Row(2, "val2_updated_high", 2000L),  // Original from c1, updated in c2
      Row(3, "val3_updated_high", 2000L),  // Original from c1, updated in c2
      Row(4, "val4", 1000L),                // Original from c1, touched in c2 but original value kept
      Row(5, "val5", 1000L),                // Original from c1, touched in c2 but original value kept
      Row(6, "val6", 1000L),                // Original from c1
      Row(7, "val7", 1000L),                // Original from c1
      Row(8, "val8", 1000L),                // Original from c1
      Row(11, "val11", 3000L),              // New insert from c3
      Row(12, "val12", 3000L),              // New insert from c3
      Row(13, "val13", 3000L)               // New insert from c3
      // Records 9,10 deleted in c2 won't appear in incremental results
    )
    assertEquals(expectedIncremental1.length, incrementalDf1.length,
      s"Incremental query (c1,c3) should return ${expectedIncremental1.length} records")
    expectedIncremental1.zip(incrementalDf1).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Incremental Query (c3, latest) - Open-ended range
    // Should include changes from c3, c4 and c5
    val incrementalDf2 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commit2)
      .load(basePath) // No END_COMMIT means up to latest
      .select("id", "value", "timestamp")
      .orderBy("id")
      .collect()

    // Expected records for incremental query (c3, latest):
    // Should include changes from c3, c4 and c5
    // - c3: New inserts 11,12,13
    // - c4: Updates to 2,4,6
    // - c5: Delete 7 (may not appear in results depending on configuration)
    val expectedIncremental2 = Array(
      Row(2, "val2_updated_again", 4000L), // Updated in c4
      Row(4, "val4_updated_high", 4000L),  // Updated in c4
      Row(6, "val6_updated", 4000L),       // Updated in c4
      Row(11, "val11", 3000L),             // New insert from c3
      Row(12, "val12", 3000L),             // New insert from c3
      Row(13, "val13", 3000L)              // New insert from c3
      // Record 7 deleted in c5 typically won't appear in incremental results
    )
    assertEquals(expectedIncremental2.length, incrementalDf2.length,
      s"Incremental query (c3,latest) should return ${expectedIncremental2.length} records")
    expectedIncremental2.zip(incrementalDf2).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Final Snapshot Validation - Verify final state after all commits
    // Expected: 10 records (11 after c3, minus 1 delete in c5)
    val finalDf = spark.read.format("hudi").load(basePath)
      .select("id", "value", "timestamp")
      .orderBy("id")
      .collect()

    val expectedFinal = Array(
      Row(1, "val1_updated_high", 2000L), // From c2
      Row(2, "val2_updated_again", 4000L), // From c4
      Row(3, "val3_updated_high", 2000L), // From c2
      Row(4, "val4_updated_high", 4000L), // From c4
      Row(5, "val5", 1000L),              // Original (low timestamp updates ignored)
      Row(6, "val6_updated", 4000L),      // From c4
      // Row 7 deleted in c5
      Row(8, "val8", 1000L),              // Original
      // Rows 9,10 deleted in c2
      Row(11, "val11", 3000L),            // From c3
      Row(12, "val12", 3000L),            // From c3
      Row(13, "val13", 3000L)             // From c3
    )
    assertEquals(expectedFinal.length, finalDf.length, "Final snapshot should have correct number of records")
    expectedFinal.zip(finalDf).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }
  }

  @ParameterizedTest
  @MethodSource(Array("provideParamsForKeyGenTest"))
  def testUserProvidedKeyGeneratorClass(keyGenClass: Option[String],
                                        keyGenType: Option[String],
                                        tableVersion: Option[HoodieTableVersion]): Unit = {
    val recordType = HoodieRecordType.AVRO
    // the table is new, so the guard against a legacy single-field complex key encoding below version 9 does not apply
    var opts: Map[String, String] = Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      HoodieWriteConfig.MERGE_SMALL_FILE_GROUP_CANDIDATES_LIMIT.key -> "0",
      HoodieWriteConfig.ENABLE_COMPLEX_KEYGEN_VALIDATION.key -> "false"
    )
    if (tableVersion.isPresent) {
      opts = opts ++ Map(HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.get.versionCode.toString)
    }
    if (keyGenClass.isPresent) {
      opts = opts ++ Map(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key -> keyGenClass.get)
    }
    if (keyGenType.isPresent) {
      opts = opts ++ Map(HoodieWriteConfig.KEYGENERATOR_TYPE.key -> keyGenType.get)
    }
    val (writeOpts, readOpts) = getWriterReaderOpts(
      recordType,
      CommonOptionUtils.commonOpts ++ opts ++ Map(
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition")
    )
    val expectedKeyGenType = if (keyGenClass.isEmpty) {
      // By default SIMPLE type is returned when no class is provided.
      KeyGeneratorType.SIMPLE.name
    } else {
      KeyGeneratorType.fromClassName(keyGenClass.get()).name
    }

    // Insert.
    val records = recordsToStrings(dataGen.generateInserts("000", 10)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    writeToHudi(writeOpts, inputDF)
    var actualDF = spark.read.format("hudi").options(readOpts).load(basePath)

    // Transform the input keys based on the key generator to match the expected format
    val inputKeyDF = TestCOWDataSource.transformRecordKeyColumn(
        inputDF.select("_row_key"), "_row_key", KeyGeneratorType.valueOf(expectedKeyGenType))
      .sort("_row_key")
    var actualKeyDF = actualDF.select("_hoodie_record_key").sort("_hoodie_record_key")
    assertTrue(inputKeyDF.except(actualKeyDF).isEmpty && actualKeyDF.except(inputKeyDF).isEmpty)
    val tableConfig = getHoodieMetaClient(storageConf, basePath).getTableConfig
    val expectedTableVersion = TestCOWDataSource.writeTableVersionOrDefault(tableVersion)
    assertEquals(expectedTableVersion, tableConfig.getTableVersion)
    assertEquals(expectedKeyGenType, tableConfig.getProps.getString(HoodieTableConfig.KEY_GENERATOR_TYPE.key, null))
    // A user-provided key generator is persisted as a class at every table version, the others below version 8.
    val expectedKeyGenClass = if (KeyGeneratorType.USER_PROVIDED.name == expectedKeyGenType) {
      keyGenClass.get
    } else if (expectedTableVersion.lesserThan(HoodieTableVersion.EIGHT)) {
      KeyGeneratorType.valueOf(expectedKeyGenType).getClassName
    } else {
      null
    }
    assertEquals(expectedKeyGenClass, tableConfig.getProps.getString(HoodieTableConfig.KEY_GENERATOR_CLASS_NAME.key, null))

    // First update.
    val firstUpdate = recordsToStrings(dataGen.generateUpdatesForAllRecords("001")).asScala.toList
    val firstUpdateDF = spark.read.json(spark.sparkContext.parallelize(firstUpdate, 2))
    writeToHudi(writeOpts, firstUpdateDF, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
    actualDF = spark.read.format("hudi").options(readOpts).load(basePath)
    actualKeyDF = actualDF.select("_hoodie_record_key").sort("_hoodie_record_key")
    assertTrue(inputKeyDF.except(actualKeyDF).isEmpty && actualKeyDF.except(inputKeyDF).isEmpty)

    // Second update.
    // Change keyGenerator class name to generate exception.
    val opt = writeOpts ++ Map(
      "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.SqlKeyGenerator")
    assertThrows(classOf[HoodieException])({
      writeToHudi(opt, firstUpdateDF, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
    })
  }

  private def loadFixtureTable(testBasePath: String, version: HoodieTableVersion): HoodieTableMetaClient = {
    val fixtureName = getFixtureName(version, "")
    val resourcePath = s"/upgrade-downgrade-fixtures/unsupported-upgrade-tables/$fixtureName"

    // Create temporary directory for fixture extraction
    val tempFixtureDir = Files.createTempDirectory("hudi-fixture-")

    try {
      // Extract fixture to temporary directory
      HoodieTestUtils.extractZipToDirectory(resourcePath, tempFixtureDir, this.getClass)

      // Copy extracted table to test location
      val tableName = fixtureName.replace(".zip", "")
      val extractedTablePath = tempFixtureDir.resolve(tableName).toFile
      val testTablePath = new File(testBasePath)

      // Copy the extracted table contents to our test path
      FileUtils.copyDirectory(extractedTablePath, testTablePath)

      // Verify the table was loaded at the expected version
      val metaClient = HoodieTableMetaClient.builder()
        .setConf(storageConf.newInstance())
        .setBasePath(testBasePath)
        .build()
      assertEquals(version, metaClient.getTableConfig.getTableVersion,
        s"Fixture table should be at version ${version}")
      metaClient
    } finally {
      // Cleanup temporary fixture directory
      try {
        FileUtils.deleteDirectory(tempFixtureDir.toFile)
      } catch {
        case _: Exception => // Ignore cleanup errors
      }
    }
  }

  private def getFixtureCompatibleWriteOpts(): Map[String, String] = {
    Map(
      // Don't override table name - let fixture table configuration take precedence
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",         // Fixture uses 'id' as record key
      HoodieTableConfig.ORDERING_FIELDS.key -> "ts",        // Fixture uses 'ts' as precombine field
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition", // Fixture uses 'partition' as partition field
      "hoodie.upsert.shuffle.parallelism" -> "2",
      "hoodie.insert.shuffle.parallelism" -> "2"
    ) ++ sparkOpts
  }

  private def createFixtureCompatibleTestData(): Seq[Row] = {
    // Create test data that matches fixture schema: (id, name, ts, partition)
    Seq(
      Row("id9", "TestUser1", 9000L, "2023-01-05"),
      Row("id10", "TestUser2", 10000L, "2023-01-05"),
      Row("id11", "TestUser3", 11000L, "2023-01-06")
    )
  }

  private def writeToHudi(opts: Map[String, String], df: Dataset[Row],
                          operation: String = DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL): Unit = {
    df.write.format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .mode(SaveMode.Append)
      .save(basePath)
  }

  /**
   * Test that incremental reads work on MOR tables when the data schema contains fields
   * with the same name as Hudi meta fields (e.g., _hoodie_partition_path). This tests
   * the fix that filters out duplicate fields when merging skeleton schema with data
   * schema in IncrementalRelation.
   *
   * This simulates the scenario when creating derived datasets using HUDIIncrSource
   * where the source table's data already contains _hoodie_partition_path as a regular
   * data column (from a previous Hudi read), but the downstream table uses a different
   * partition field.
   *
   * Without the fix, this would fail with:
   * org.apache.spark.sql.AnalysisException: Found duplicate column(s) in the data schema
   */
  @Test
  def testIncrementalReadWithDuplicateMetaFieldInDataSchema(): Unit = {
    val _spark = spark
    import _spark.implicits._

    // Create a DataFrame with _hoodie_partition_path as a regular data column
    // while using a separate "partition" column as the actual partition field.
    val df = Seq(
      ("row1", "src_partition1", "partition1", 1000L, "value1"),
      ("row2", "src_partition1", "partition1", 1001L, "value2"),
      ("row3", "src_partition2", "partition2", 1002L, "value3")
    ).toDF("_row_key", "_hoodie_partition_path", "partition", "timestamp", "data")

    val writeOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test_mor_dup_meta_field"
    )

    // Write initial data
    df.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    // Add an upsert to create log files in the MOR table
    val dfUpdate = Seq(
      ("row1", "src_partition1", "partition1", 2000L, "value1_updated"),
      ("row4", "src_partition2", "partition2", 2001L, "value4")
    ).toDF("_row_key", "_hoodie_partition_path", "partition", "timestamp", "data")

    dfUpdate.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // Initialize metaClient
    metaClient = createMetaClient(spark, basePath)

    // Perform incremental read - this should not fail with duplicate field error
    val incrementalDf = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "000")
      .load(basePath)

    // Verify the data was read correctly (3 original + 1 new = 4 rows)
    assertEquals(4, incrementalDf.count())

    // Verify that the data columns are present and correct
    val results = incrementalDf.select("_row_key", "data")
      .orderBy("_row_key")
      .collect()

    // row1 was updated with new value
    assertEquals("row1", results(0).getAs[String]("_row_key"))
    assertEquals("value1_updated", results(0).getAs[String]("data"))

    assertEquals("row2", results(1).getAs[String]("_row_key"))
    assertEquals("value2", results(1).getAs[String]("data"))

    assertEquals("row3", results(2).getAs[String]("_row_key"))
    assertEquals("value3", results(2).getAs[String]("data"))

    // row4 is new from the upsert
    assertEquals("row4", results(3).getAs[String]("_row_key"))
    assertEquals("value4", results(3).getAs[String]("data"))
  }

  @Test
  def testNestedFieldPartition(): Unit = {
    TestCOWDataSource.runNestedFieldPartitionTest(spark, basePath, storage, "MOR")
  }

  @ParameterizedTest
  @CsvSource(value = Array("AVRO;bigint;8", "SPARK;bigint;9", "SPARK;string;8", "SPARK;decimal(10,2);9", "SPARK;bigint;10"), delimiter = ';')
  def testDeleteWithNestedOrderingFieldRespectsEventTimeOrdering(recordType: HoodieRecordType, orderingType: String, tableVersion: Int): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)
    val opts = writeOpts ++ Map(
      TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      RECORDKEY_FIELD.key -> "id",
      PARTITIONPATH_FIELD.key -> "",
      HoodieTableConfig.ORDERING_FIELDS.key -> "meta.ts",
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> RecordMergeMode.EVENT_TIME_ORDERING.name(),
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString,
      HoodieTableConfig.VERSION.key -> tableVersion.toString,
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false")

    def write(rows: Seq[(String, String, Boolean)], mode: SaveMode): Unit = {
      val localSpark = spark
      import localSpark.implicits._
      rows.toDF("id", "ts", "_hoodie_is_deleted")
        .select(col("id"), struct(col("ts").cast(orderingType).as("ts")).as("meta"), col("_hoodie_is_deleted"))
        .coalesce(1).write.format("hudi").options(opts).mode(mode).save(basePath)
    }

    write(Seq(("id1", "100", false), ("id2", "100", false)), SaveMode.Overwrite)
    // The delete of id1 is older than the stored row and must not remove it; the delete of id2 is newer.
    // "050" has a leading zero so that it also sorts before "100" as a string.
    val deletes = Seq(("id1", "050", true), ("id2", "150", true))
    if (tableVersion == HoodieTableVersion.TEN.versionCode()) {
      val error = assertThrows(classOf[Exception]) { write(deletes, SaveMode.Append) }
      assertTrue(ExceptionUtil.isCausedBy(error, classOf[HoodieAppendException]), error.toString)
      assertTrue(ExceptionUtil.validateErrorMsg(error, "Native delete log ordering field meta.ts must be a top-level table field"))
    } else {
      write(deletes, SaveMode.Append)
      val rows = spark.read.format("hudi").options(readOpts).load(basePath).select("id", "meta.ts").collect()
      assertEquals(Seq("id1"), rows.map(_.getString(0)).toSeq)
      assertEquals(100, BigDecimal(rows.head.get(1).toString).toInt)
    }
  }

  /**
   * Updates of records in two partitions append a log file to the file group of each partition, a delete appends
   * another, and compaction merges the log files into new base files and counts the updates and deletes it applied.
   */
  @Test
  def testUpdatesAndDeletesAcrossPartitionsThenCompaction(): Unit = {
    val opts = scenarioOpts("MERGE_ON_READ") + (HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE")
    writeRecords(spark, basePath, (1 to 6).map(i => rec(s"$i", 1, "p1", "a")) ++ (7 to 10).map(i => rec(s"$i", 1, "p2", "a")),
      UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals(CommitCounts("deltacommit", 10, 0, 0), commitCounts(lastCommitStats(basePath)))
    assertEquals(Seq(0, 0), Seq("p1", "p2").map(logFileCount))

    writeRecords(spark, basePath, (1 to 8).map(i => rec(s"$i", 2, if (i <= 6) "p1" else "p2", "b")),
      UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals(CommitCounts("deltacommit", 0, 8, 0), commitCounts(lastCommitStats(basePath)))
    assertEquals(Seq(1, 1), Seq("p1", "p2").map(logFileCount))

    writeRecords(spark, basePath, Seq(rec("9", 3, "p2", "x"), rec("10", 3, "p2", "x")), DELETE_OPERATION_OPT_VAL,
      opts ++ Map(HoodieCompactionConfig.INLINE_COMPACT.key -> "true",
        HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "3"))
    assertEquals(CommitCounts("deltacommit", 0, 0, 2), commitCounts(lastCommitStats(basePath, 1)))
    val compactionStats = lastCommitStats(basePath)
    assertEquals((CommitCounts("commit", 0, 8, 2), WriteOperationType.COMPACT),
      (commitCounts(compactionStats), compactionStats.operation))
    assertEquals(Seq("deltacommit", "deltacommit", "deltacommit", "commit"), completedActions(basePath))
    assertEquals(Seq(0, 0), Seq("p1", "p2").map(logFileCount))
    assertEquals(Seq(6L, 2L), Seq("p1", "p2").flatMap(baseFileRowCounts(spark, basePath, _)))
    assertEquals((1 to 8).map(i => tableRow(s"$i", if (i <= 6) "p1" else "p2", 2, "b")).sorted, snapshotRows(spark, basePath))
  }

  /**
   * Inserts pack a small base file without log files through a merge that also takes the updates of the file group,
   * updates alone go to a log file, and a file group with a log file takes no more inserts until it is compacted.
   */
  @Test
  def testSmallFileHandlingOnMergeOnRead(): Unit = {
    val opts = scenarioOpts("MERGE_ON_READ") + (HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE")
    writeRecords(spark, basePath, (1 to 4).map(i => rec(s"$i", 1, "p1", "a")), UPSERT_OPERATION_OPT_VAL, opts)
    val fileId = latestFileIds(basePath, "p1").head

    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b"), rec("5", 2, "p1", "a"), rec("6", 2, "p1", "a")),
      UPSERT_OPERATION_OPT_VAL, opts)
    val padStats = lastCommitStats(basePath)
    assertEquals((CommitCounts("deltacommit", 2, 1, 0), Set(fileId)), (commitCounts(padStats), padStats.fileIds))
    assertEquals((Set(fileId), 0), (latestFileIds(basePath, "p1"), logFileCount("p1")))
    assertEquals(Seq(6L), baseFileRowCounts(spark, basePath, "p1"))

    writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "b")), UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals(CommitCounts("deltacommit", 0, 1, 0), commitCounts(lastCommitStats(basePath)))
    assertEquals((Set(fileId), 1), (latestFileIds(basePath, "p1"), logFileCount("p1")))

    writeRecords(spark, basePath, Seq(rec("7", 4, "p1", "a")), UPSERT_OPERATION_OPT_VAL, opts)
    val newFileGroupStats = lastCommitStats(basePath)
    assertEquals(CommitCounts("deltacommit", 1, 0, 0), commitCounts(newFileGroupStats))
    assertEquals(newFileGroupStats.fileIds + fileId, latestFileIds(basePath, "p1"))
    assertEquals(2, latestFileIds(basePath, "p1").size)

    writeRecords(spark, basePath, Seq(rec("3", 5, "p1", "b")), UPSERT_OPERATION_OPT_VAL,
      opts ++ Map(HoodieCompactionConfig.INLINE_COMPACT.key -> "true",
        HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    assertEquals("commit", lastCommitStats(basePath).action)
    assertEquals(0, logFileCount("p1"))
    assertEquals(Seq(1L, 6L), baseFileRowCounts(spark, basePath, "p1"))
    assertEquals(Seq(tableRow("1", "p1", 2, "b"), tableRow("2", "p1", 3, "b"), tableRow("3", "p1", 5, "b"),
      tableRow("4", "p1", 1, "a"), tableRow("5", "p1", 2, "a"), tableRow("6", "p1", 2, "a"), tableRow("7", "p1", 4, "a")),
      snapshotRows(spark, basePath))
  }

  /**
   * With a bucket index of one bucket per partition, the inserts of later writes go to the file group of the bucket,
   * and compaction merges them into its base file.
   */
  @Test
  def testInsertsIntoTheBucketOfABucketIndex(): Unit = {
    val opts = scenarioOpts("MERGE_ON_READ") ++ Map(
      HoodieIndexConfig.INDEX_TYPE.key -> "BUCKET",
      HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> "1",
      HoodieIndexConfig.BUCKET_INDEX_HASH_FIELD.key -> "id")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a"), rec("2", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)
    val fileIds = latestFileIds(basePath, "p1")
    assertEquals(1, fileIds.size)
    val logFilesBefore = logFileCount("p1")

    writeRecords(spark, basePath, Seq(rec("3", 2, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)
    val stats = lastCommitStats(basePath)
    assertEquals(("deltacommit", fileIds), (stats.action, stats.fileIds))
    assertEquals(fileIds, latestFileIds(basePath, "p1"))
    assertEquals(logFilesBefore + 1, logFileCount("p1"))

    writeRecords(spark, basePath, Seq(rec("4", 3, "p1", "a")), INSERT_OPERATION_OPT_VAL,
      opts ++ Map(HoodieCompactionConfig.INLINE_COMPACT.key -> "true",
        HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    assertEquals("commit", lastCommitStats(basePath).action)
    assertEquals((fileIds, 0), (latestFileIds(basePath, "p1"), logFileCount("p1")))
    assertEquals(Seq(4L), baseFileRowCounts(spark, basePath, "p1"))
    assertEquals(Seq(tableRow("1", "p1", 1, "a"), tableRow("2", "p1", 1, "a"), tableRow("3", "p1", 2, "a"),
      tableRow("4", "p1", 3, "a")), snapshotRows(spark, basePath))
  }

  /**
   * An insert overwrite replaces the file groups of the partition with their log files, compaction leaves the replaced
   * file groups alone, and delete partition replaces the file groups of a partition with log files.
   */
  @Test
  def testInsertOverwriteThenCompactionAndDeletePartition(): Unit = {
    val opts = scenarioOpts("MERGE_ON_READ") + (HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE")
    writeRecords(spark, basePath, (1 to 3).map(i => rec(s"$i", 1, "p1", "a")) :+ rec("4", 1, "p2", "a"),
      UPSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b")), UPSERT_OPERATION_OPT_VAL, opts)
    val p1Before = latestFileIds(basePath, "p1")
    val p2Before = latestFileIds(basePath, "p2")
    assertEquals(1, logFileCount("p1"))

    writeRecords(spark, basePath, Seq(rec("5", 3, "p1", "a")), INSERT_OVERWRITE_OPERATION_OPT_VAL, opts)
    val overwriteStats = lastCommitStats(basePath)
    assertEquals(CommitCounts("replacecommit", 1, 0, 0), commitCounts(overwriteStats))
    assertEquals(Map("p1" -> p1Before), overwriteStats.partitionToReplacedFileIds)
    val p1After = latestFileIds(basePath, "p1")
    assertEquals(overwriteStats.fileIds, p1After)
    assertTrue(p1After.intersect(p1Before).isEmpty)

    writeRecords(spark, basePath, Seq(rec("5", 4, "p1", "b")), UPSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("4", 5, "p2", "b")), UPSERT_OPERATION_OPT_VAL,
      opts ++ Map(HoodieCompactionConfig.INLINE_COMPACT.key -> "true",
        HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    val compactionStats = lastCommitStats(basePath)
    assertEquals((CommitCounts("commit", 0, 2, 0), p1After ++ p2Before), (commitCounts(compactionStats), compactionStats.fileIds))
    assertEquals(Seq(0, 0), Seq("p1", "p2").map(logFileCount))
    assertEquals(Seq(tableRow("4", "p2", 5, "b"), tableRow("5", "p1", 4, "b")), snapshotRows(spark, basePath))

    writeRecords(spark, basePath, Seq(rec("4", 6, "p2", "c")), UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals(1, logFileCount("p2"))
    writeRecords(spark, basePath, Seq.empty, DELETE_PARTITION_OPERATION_OPT_VAL,
      opts + (DataSourceWriteOptions.PARTITIONS_TO_DELETE.key -> "p2"))
    val deletePartitionStats = lastCommitStats(basePath)
    assertEquals(("replacecommit", WriteOperationType.DELETE_PARTITION), (deletePartitionStats.action, deletePartitionStats.operation))
    assertEquals(Map("p2" -> p2Before), deletePartitionStats.partitionToReplacedFileIds)
    assertEquals(Seq(tableRow("5", "p1", 4, "b")), snapshotRows(spark, basePath))
  }

  /**
   * Inline compaction runs on each write that meets its trigger, the number of delta commits since the last compaction,
   * the time since then, either of them or both, and only when a file group has log files; the compacted base file holds the record
   * the ordering of the table picks, so a later update with a lower ordering value wins under commit time ordering.
   * Inline log compaction runs once a file group has as many log files as its threshold, and adds one log file.
   */
  @ParameterizedTest
  @CsvSource(value = Array(
    "NUM_COMMITS,3,3600,EVENT_TIME_ORDERING,deltacommit deltacommit deltacommit commit deltacommit",
    "NUM_COMMITS,3,3600,COMMIT_TIME_ORDERING,deltacommit deltacommit deltacommit commit deltacommit",
    "NUM_AND_TIME,1,3600,EVENT_TIME_ORDERING,deltacommit deltacommit deltacommit deltacommit",
    "NUM_AND_TIME,3,0,EVENT_TIME_ORDERING,deltacommit deltacommit deltacommit commit deltacommit",
    "NUM_OR_TIME,10,0,COMMIT_TIME_ORDERING,deltacommit deltacommit commit deltacommit commit deltacommit commit",
    "NUM_OR_TIME,3,3600,EVENT_TIME_ORDERING,deltacommit deltacommit deltacommit commit deltacommit",
    "TIME_ELAPSED,10,0,COMMIT_TIME_ORDERING,deltacommit deltacommit commit deltacommit commit deltacommit commit",
    "LOG_COMPACTION,3,0,EVENT_TIME_ORDERING,deltacommit deltacommit deltacommit deltacommit deltacommit"))
  def testInlineCompactionTriggers(strategy: String, deltaCommits: Int, seconds: Int, mergeMode: String,
                                   expectedActions: String): Unit = {
    val logCompaction = strategy == "LOG_COMPACTION"
    val compactionOpts = if (logCompaction) Map(
      HoodieCompactionConfig.INLINE_LOG_COMPACT.key -> "true",
      HoodieCompactionConfig.LOG_COMPACTION_BLOCKS_THRESHOLD.key -> deltaCommits.toString)
    else Map(
      HoodieCompactionConfig.INLINE_COMPACT.key -> "true",
      HoodieCompactionConfig.INLINE_COMPACT_TRIGGER_STRATEGY.key -> strategy,
      HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> deltaCommits.toString,
      HoodieCompactionConfig.INLINE_COMPACT_TIME_DELTA_SECONDS.key -> seconds.toString)
    val opts = scenarioOpts("MERGE_ON_READ") ++ compactionOpts ++ Map(
      HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE",
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> mergeMode)
    writeRecords(spark, basePath, (1 to 4).map(i => rec(s"$i", 10, "p1", "a")), UPSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 5, "p1", "b"), rec("2", 5, "p1", "b")), UPSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 7, "p1", "c"), rec("2", 7, "p1", "c")), UPSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("3", 12, "p1", "d")), UPSERT_OPERATION_OPT_VAL, opts)

    assertEquals(expectedActions.split(" ").toSeq, completedActions(basePath))
    if (logCompaction) {
      // the log files of the three updates, and the one log compaction wrote
      assertEquals((WriteOperationType.LOG_COMPACT, 4), (lastCommitStats(basePath).operation, logFileCount("p1")))
    }
    val (ts, value) = if (mergeMode == RecordMergeMode.COMMIT_TIME_ORDERING.name) (7, "c") else (10, "a")
    assertEquals(Seq(tableRow("1", "p1", ts, value), tableRow("2", "p1", ts, value), tableRow("3", "p1", 12, "d"),
      tableRow("4", "p1", 10, "a")), snapshotRows(spark, basePath))
  }

  private def logFileCount(partition: String): Int =
    latestFileSlices(basePath, partition).map(_.getLogFiles.count().toInt).sum
}

object TestMORDataSource {
  def provideParamsForKeyGenTest(): java.util.List[Arguments] = {
    val keyGenSettings = Seq(
      (Option.of("org.apache.hudi.keygen.MockUserProvidedKeyGenerator"), Option.of(KeyGeneratorType.USER_PROVIDED.name())),
      (Option.empty[String](), Option.of(KeyGeneratorType.SIMPLE.name())),
      (Option.of("org.apache.hudi.keygen.SimpleAvroKeyGenerator"), Option.of(KeyGeneratorType.SIMPLE.name())),
      (Option.of("org.apache.hudi.keygen.ComplexKeyGenerator"), Option.empty[String]()))
    val tableVersions = Seq(Option.of(HoodieTableVersion.SIX), Option.of(HoodieTableVersion.EIGHT),
      Option.of(HoodieTableVersion.NINE), Option.of(HoodieTableVersion.TEN), Option.empty[HoodieTableVersion]())
    (for ((keyGenClass, keyGenType) <- keyGenSettings; tableVersion <- tableVersions)
      yield Arguments.of(keyGenClass, keyGenType, tableVersion)).asJava
  }
}
