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

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, DefaultSparkRecordMerger, HoodieDataSourceHelpers}
import org.apache.hudi.HoodieFileIndex.DataSkippingFailureMode
import org.apache.hudi.bootstrap.SparkParquetBootstrapDataProvider
import org.apache.hudi.client.bootstrap.selector.{FullRecordBootstrapModeSelector, MetadataOnlyBootstrapModeSelector}
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.config.{HoodieMetadataConfig, HoodieStorageConfig}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.function.SerializableFunctionUnchecked
import org.apache.hudi.common.model.{FileSlice, HoodieRecord, HoodieRecordGlobalLocation}
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.config.{HoodieBootstrapConfig, HoodieClusteringConfig, HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.functional.TestDataSourceForBootstrap.{dropMetaCols, sort}
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.index.HoodieIndex
import org.apache.hudi.keygen.{NonpartitionedKeyGenerator, SimpleKeyGenerator}
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, HoodieTableMetadataUtil}
import org.apache.hudi.storage.{HoodieStorage, StoragePath}
import org.apache.hudi.testutils.{DataSourceTestUtils, HoodieClientTestUtils}

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.{DataFrame, Dataset, Row, SaveMode, SparkSession}
import org.apache.spark.sql.functions.{col, lit}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, EnumSource, ValueSource}

import java.time.Instant
import java.util.Collections

import scala.collection.JavaConverters._

class TestDataSourceForBootstrap {

  var spark: SparkSession = _
  val commonOpts: Map[String, String] = Map(
    HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key -> "4",
    HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key -> "4",
    HoodieWriteConfig.DELETE_PARALLELISM_VALUE.key -> "4",
    HoodieWriteConfig.BULKINSERT_PARALLELISM_VALUE.key -> "4",
    HoodieWriteConfig.FINALIZE_WRITE_PARALLELISM_VALUE.key -> "4",
    HoodieBootstrapConfig.PARALLELISM_VALUE.key -> "4",
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
    HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
    HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
    HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "false"
  )

  val sparkRecordTypeOpts = Map(
    HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[DefaultSparkRecordMerger].getName,
    HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet"
  )

  var basePath: String = _
  var srcPath: String = _
  var fs: FileSystem = _
  var storage: HoodieStorage = _

  val partitionPaths: List[String] = List("2020-04-01", "2020-04-02", "2020-04-03")
  val numRecords: Int = 100
  val numRecordsUpdate: Int = 10
  val verificationRowKey: String = "trip_0"
  val verificationCol: String = "driver"
  val originalVerificationVal: String = "driver_0"
  val updatedVerificationVal: String = "driver_update"
  val metadataOnlySelector: String = classOf[MetadataOnlyBootstrapModeSelector].getCanonicalName
  val fullRecordSelector: String = classOf[FullRecordBootstrapModeSelector].getCanonicalName

  /**
   * TODO rebase onto existing test base-class to avoid duplication
   */
  @BeforeEach
  def initialize(@TempDir tempDir: java.nio.file.Path): Unit = {
    val sparkConf = HoodieClientTestUtils.getSparkConfForTest(getClass.getSimpleName)

    spark = SparkSession.builder.config(sparkConf).getOrCreate
    basePath = tempDir.toAbsolutePath.toString + "/base"
    srcPath = tempDir.toAbsolutePath.toString + "/src"
    fs = HadoopFSUtils.getFs(basePath, spark.sparkContext.hadoopConfiguration)
    storage = HoodieTestUtils.getStorage(new StoragePath(basePath))
  }

  @AfterEach def tearDown(): Unit ={
    // Close spark session
    if (spark != null) {
      spark.stop()
      spark = null
    }

    // Close file system
    if (fs != null) {
      fs.close()
      fs = null
    }
  }

  @Test def testMetadataBootstrapCOWNonPartitioned(): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, Collections.emptyList(), jsc,
      spark.sqlContext)

    // Write source data non-partitioned
    sourceDF.write
      .format("parquet")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    // Perform bootstrap
    val bootstrapKeygenClass = classOf[NonpartitionedKeyGenerator].getName
    val options = commonOpts.-(DataSourceWriteOptions.PARTITIONPATH_FIELD.key)
    val commitInstantTime1 = runBootstrapAndVerifyCommit(
      DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL,
      extraOpts = options ++ Map(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> bootstrapKeygenClass),
      bootstrapKeygenClass = bootstrapKeygenClass
    )
    val commitCompletionTime1 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    // check marked directory clean up
    assert(!fs.exists(new Path(basePath, ".hoodie/.temp/00000000000001")))

    // Read bootstrapped table and verify count using glob path
    val hoodieROViewDF1 = spark.read.format("hudi").load(basePath)
    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewDF1)).collectAsList())

    // Read bootstrapped table and verify count using Hudi file index
    val hoodieROViewDF2 = spark.read.format("hudi").load(basePath)
    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewDF2)).collectAsList())

    // Perform upsert
    val updateTimestamp = Instant.now.toEpochMilli
    val updateDF = TestBootstrap.generateTestRawTripDataset(updateTimestamp, 0, numRecordsUpdate,
      Collections.emptyList(), jsc, spark.sqlContext)

    updateDF.write
      .format("hudi")
      .options(options)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL)
      .option(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key, bootstrapKeygenClass)
      .mode(SaveMode.Append)
      .save(basePath)

    val commitInstantTime2: String = HoodieDataSourceHelpers.latestCommit(fs, basePath)
    assertEquals(1, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())

    // Read table after upsert and verify count using glob path
    val hoodieROViewDF3 = spark.read.format("hudi").load(basePath)
    assertEquals(numRecords, hoodieROViewDF3.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF3.filter(s"timestamp == $updateTimestamp").count())
    // Read with base path using Hudi file index
    val hoodieROViewDF1WithBasePath = spark.read.format("hudi").load(basePath)
    assertEquals(numRecords, hoodieROViewDF1WithBasePath.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF1WithBasePath.filter(s"timestamp == $updateTimestamp").count())

    verifyIncrementalViewResult(commitInstantTime1, commitInstantTime2, commitCompletionTime1, isPartitioned = false, isHiveStylePartitioned = true)
  }

  @ParameterizedTest
  @CsvSource(value = Array(
    "org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector,AVRO",
    // TODO(HUDI-5807) enable for spark native records
    /* "org.apache.hudi.client.bootstrap.selector.FullRecordBootstrapModeSelector,SPARK",
    "org.apache.hudi.client.bootstrap.selector.FullRecordBootstrapModeSelector,AVRO",*/
    "org.apache.hudi.client.bootstrap.selector.FullRecordBootstrapModeSelector,SPARK"
  ))
  def testMetadataBootstrapCOWHiveStylePartitioned(bootstrapSelector: String, recordType: HoodieRecordType): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    // Write source data hive style partitioned
    sourceDF.write
      .partitionBy("datestr")
      .format("parquet")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val readOpts = commonOpts ++ Map(
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr",
        DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
        HoodieBootstrapConfig.MODE_SELECTOR_CLASS_NAME.key -> bootstrapSelector
    )

    // Perform bootstrap
    val commitInstantTime1 = runBootstrapAndVerifyCommit(
      DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL,
      readOpts ++ getRecordTypeOpts(recordType),
      classOf[SimpleKeyGenerator].getName)

    val commitCompletionTime1 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    // check marked directory clean up
    assert(!fs.exists(new Path(basePath, ".hoodie/.temp/00000000000001")))

    val expectedDF = bootstrapSelector match {
      case `metadataOnlySelector` =>
        sort(sourceDF)
      case `fullRecordSelector` =>
        sort(sourceDF)
    }

    // Read bootstrapped table and verify count
    val hoodieROViewDF1 = spark.read.options(readOpts).format("hudi").load(basePath)
    assertEquals(expectedDF.collectAsList(), sort(dropMetaCols(hoodieROViewDF1)).collectAsList())

    // Read bootstrapped table and verify count using Hudi file index
    val hoodieROViewDF2 = spark.read.options(readOpts).format("hudi").load(basePath)
    assertEquals(expectedDF.collectAsList(), sort(dropMetaCols(hoodieROViewDF2)).collectAsList())

    // Perform upsert
    val updateTimestamp = Instant.now.toEpochMilli
    val updateDF = TestBootstrap.generateTestRawTripDataset(updateTimestamp, 0, numRecordsUpdate, partitionPaths.asJava,
      jsc, spark.sqlContext)

    val writeOpts = commonOpts ++ getRecordTypeOpts(recordType)

    updateDF.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL)
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "datestr")
      // Required because source data is hive style partitioned
      .option(DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key, "true")
      .mode(SaveMode.Append)
      .save(basePath)

    val commitInstantTime2: String = HoodieDataSourceHelpers.latestCommit(fs, basePath)
    assertEquals(1, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())

    // Read table after upsert and verify count using glob path
    val hoodieROViewDF3 = spark.read.format("hudi").load(basePath)
    assertEquals(numRecords, hoodieROViewDF3.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF3.filter(s"timestamp == $updateTimestamp").count())
    // Read table after upsert and verify count using Hudi file index
    val hoodieROViewDF4 = spark.read.format("hudi").load(basePath)
    assertEquals(numRecords, hoodieROViewDF4.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF3.filter(s"timestamp == $updateTimestamp").count())

    verifyIncrementalViewResult(commitInstantTime1, commitInstantTime2, commitCompletionTime1, isPartitioned = true, isHiveStylePartitioned = true)
  }

  @Test
  def testMetadataBootstrapCOWPartitioned(): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ getRecordTypeOpts(HoodieRecordType.AVRO) ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr"
    )

    // Perform bootstrap
    val commitInstantTime1 = runBootstrapAndVerifyCommit(
      DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL,
      writeOpts,
      classOf[SimpleKeyGenerator].getName)
    val commitCompletionTime1 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    // Read bootstrapped table and verify count using glob path
    val hoodieROViewDF1 = spark.read.format("hudi").load(basePath)
    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewDF1)).collectAsList())

    // Read with base path using Hudi file index
    val hoodieROViewWithBasePathDF1 = spark.read.format("hudi").load(basePath)
    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewWithBasePathDF1)).collectAsList())

    // Perform upsert based on the written bootstrap table
    val updateDf1 = hoodieROViewDF1.filter(col("_row_key") === verificationRowKey).withColumn(verificationCol, lit(updatedVerificationVal))
    updateDf1.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // Read table after upsert and verify the updated value
    assertEquals(1, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())
    val hoodieROViewDF2 = spark.read.format("hudi").load(basePath)
    hoodieROViewDF2.collect()
    assertEquals(updatedVerificationVal, hoodieROViewDF2.filter(col("_row_key") === verificationRowKey).select(verificationCol).first.getString(0))

    // Perform upsert based on the source data
    val updateTimestamp = Instant.now.toEpochMilli
    val updateDF2 = TestBootstrap.generateTestRawTripDataset(updateTimestamp, 0, numRecordsUpdate, partitionPaths.asJava,
      jsc, spark.sqlContext)

    updateDF2.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val commitInstantTime3: String = HoodieDataSourceHelpers.latestCommit(fs, basePath)
    assertEquals(2, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())

    // Read table after upsert and verify count using glob paths
    val hoodieROViewDF3 = spark.read.format("hudi").load(basePath)
    assertEquals(numRecords, hoodieROViewDF3.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF3.filter(s"timestamp == $updateTimestamp").count())
    // Read table after upsert and verify count using Hudi file index
    val hoodieROViewDF4 = spark.read.format("hudi").load(basePath)
    assertEquals(numRecords, hoodieROViewDF4.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF4.filter(s"timestamp == $updateTimestamp").count())

    verifyIncrementalViewResult(commitInstantTime1, commitInstantTime3, commitCompletionTime1, isPartitioned = true, isHiveStylePartitioned = true)
  }

  /**
   * Data skipping on a metadata-only bootstrapped table must return the same rows as a full scan once column stats and
   * partition stats cover data columns, which the bootstrap skeleton files do not contain.
   */
  @ParameterizedTest
  @CsvSource(value = Array("COPY_ON_WRITE,true", "COPY_ON_WRITE,false", "MERGE_ON_READ,true", "MERGE_ON_READ,false"))
  def testMetadataBootstrapDataSkippingWithColumnStats(tableType: String, partitionStats: String): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr"
    )
    runBootstrapAndVerifyCommit(tableType, writeOpts, classOf[SimpleKeyGenerator].getName)

    // Enabling column stats (and optionally partition stats) after the bootstrap indexes the skeleton files, which only
    // carry the meta columns, next to the new file group in a new partition and the rewritten or appended file group
    // of an updated record
    val indexOpts = writeOpts ++ Map(
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true",
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key -> partitionStats,
      DataSourceWriteOptions.OPERATION.key -> DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL,
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType
    )
    val insertTimestamp = Instant.now.toEpochMilli
    TestBootstrap.generateTestRawTripDataset(insertTimestamp, numRecords, numRecords + numRecordsUpdate,
      Collections.singletonList("2020-04-04"), jsc, spark.sqlContext)
      .write.format("hudi").options(indexOpts).mode(SaveMode.Append).save(basePath)
    sourceDF.filter(col("_row_key") === "trip_1").withColumn(verificationCol, lit(updatedVerificationVal))
      .write.format("hudi").options(indexOpts).mode(SaveMode.Append).save(basePath)
    val metadataPartitions = HoodieTestUtils.createMetaClient(storage, basePath).getTableConfig.getMetadataPartitions
    assertTrue(metadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS))
    assertEquals(partitionStats.toBoolean, metadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS))

    def read(dataSkipping: Boolean, filter: String): java.util.List[Row] =
      sort(spark.read.format("hudi")
        .option(HoodieMetadataConfig.ENABLE.key, "true")
        .option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, dataSkipping.toString)
        .load(basePath).filter(filter)).collectAsList()

    Seq("rider = 'rider_7'", "rider in ('rider_7', 'rider_105')", s"$verificationCol = '$updatedVerificationVal'",
      "driver >= 'driver_5'", s"timestamp = $timestamp", "_hoodie_record_key = 'trip_7' and rider = 'rider_7'",
      "_hoodie_commit_time = '00000000000001' and driver >= 'driver_5'").foreach { filter =>
      val expected = read(dataSkipping = false, filter)
      assertTrue(expected.size() > 0, filter)
      assertEquals(expected, read(dataSkipping = true, filter), filter)
    }
  }

  /**
   * An expression index on a METADATA_ONLY bootstrapped table must read the data columns from the bootstrap source
   * files, as the skeleton files only hold the meta columns. Data skipping on the index must return the same rows as a
   * full scan, whether the index is only built over the bootstrapped files or also updated by a later write.
   */
  @ParameterizedTest
  @CsvSource(value = Array("COPY_ON_WRITE,false", "COPY_ON_WRITE,true", "MERGE_ON_READ,false", "MERGE_ON_READ,true"))
  def testMetadataBootstrapExpressionIndex(tableType: String, writeAfterIndex: Boolean): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType
    )
    runBootstrapAndVerifyCommit(tableType, writeOpts, classOf[SimpleKeyGenerator].getName)

    // Builds the index over the latest file slices, which are the bootstrap skeleton files
    val tableName = "hoodie_bootstrap_expr_index"
    spark.sql("set hoodie.write.lock.provider = org.apache.hudi.client.transaction.lock.InProcessLockProvider")
    spark.sql(s"create table $tableName using hudi location '$basePath'")
    spark.sql(s"create index idx_upper_driver on $tableName using column_stats(driver) options(expr='upper')")
    assertTrue(HoodieTestUtils.createMetaClient(storage, basePath).getTableConfig.getMetadataPartitions
      .contains(HoodieTableMetadataUtil.PARTITION_NAME_EXPRESSION_INDEX_PREFIX + "idx_upper_driver"))

    val filters = Seq("upper(driver) = 'DRIVER_5'", "upper(driver) in ('DRIVER_7', 'DRIVER_8')") ++ (
      if (writeAfterIndex) {
        // Updates a record of a bootstrapped partition, which rewrites (COW) or appends to (MOR) its file group and
        // updates the index for the written file only
        sourceDF.filter(col("_row_key") === verificationRowKey).withColumn(verificationCol, lit(updatedVerificationVal))
          .write.format("hudi")
          .options(writeOpts)
          .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
          .mode(SaveMode.Append)
          .save(basePath)
        Seq(s"upper(driver) = '${updatedVerificationVal.toUpperCase}'")
      } else {
        Seq.empty
      })

    // A failing index lookup must not fall back to a full scan
    spark.sqlContext.setConf(DataSkippingFailureMode.configName, DataSkippingFailureMode.Strict.value)
    def read(dataSkipping: Boolean, filter: String): java.util.List[Row] =
      sort(spark.read.format("hudi")
        .option(HoodieMetadataConfig.ENABLE.key, "true")
        .option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, dataSkipping.toString)
        .load(basePath).filter(filter)).collectAsList()

    filters.foreach { filter =>
      val expected = read(dataSkipping = false, filter)
      assertTrue(expected.size() > 0, filter)
      assertEquals(expected, read(dataSkipping = true, filter), filter)
    }
    spark.sql(s"drop table $tableName")
  }

  /**
   * Data skipping on a metadata-only bootstrapped table read with data queries only must keep the bootstrapped file
   * slices the column stats index lookup returns as candidates.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testMetadataBootstrapDataQueriesOnlyWithDataSkipping(tableType: String): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr"
    )
    runBootstrapAndVerifyCommit(tableType, writeOpts, classOf[SimpleKeyGenerator].getName)

    // Inserting into a new partition leaves the bootstrapped file groups untouched and initializes the column stats
    // index over all of them, on the timestamp column only
    val insertTimestamp = Instant.now.toEpochMilli
    val insertDF = TestBootstrap.generateTestRawTripDataset(insertTimestamp, numRecords, numRecords + numRecordsUpdate,
      Collections.singletonList("2020-04-04"), jsc, spark.sqlContext)
    insertDF.write
      .format("hudi")
      .options(writeOpts)
      .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key, "true")
      .option(HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key, "timestamp")
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType)
      .mode(SaveMode.Append)
      .save(basePath)
    assertTrue(HoodieTestUtils.createMetaClient(storage, basePath).getTableConfig
      .getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS))

    val readOpts = Map(
      HoodieMetadataConfig.ENABLE.key -> "true",
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true",
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true",
      HoodieBootstrapConfig.DATA_QUERIES_ONLY.key -> "true"
    )
    val allDF = sourceDF.union(insertDF)
    Seq("_row_key = 'trip_7'", "rider in ('rider_7', 'rider_105')", "driver >= 'driver_5'", s"timestamp = $timestamp")
      .foreach { filter =>
        val expected = sort(allDF.filter(filter)).collectAsList()
        assertTrue(expected.size() > 0)
        assertEquals(expected,
          sort(dropMetaCols(spark.read.format("hudi").options(readOpts).load(basePath).filter(filter))).collectAsList())
      }
  }

  @Test
  def testMetadataBootstrapMORPartitionedInlineClustering(): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)
    // Prepare source data
    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc, spark.sqlContext)
    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr"
    )

    // Perform bootstrap
    val commitInstantTime1 = runBootstrapAndVerifyCommit(
      DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      writeOpts,
      classOf[SimpleKeyGenerator].getName)

    // Read bootstrapped table and verify count
    val hoodieROViewDF1 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key,
        DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)
    assertEquals(numRecords, hoodieROViewDF1.count())

    // Perform upsert with clustering
    val updateTimestamp = Instant.now.toEpochMilli
    val updateDF = TestBootstrap.generateTestRawTripDataset(updateTimestamp, 0, numRecordsUpdate, partitionPaths.asJava, jsc, spark.sqlContext)

    updateDF.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .option(HoodieClusteringConfig.INLINE_CLUSTERING.key, "true")
      .option(HoodieClusteringConfig.INLINE_CLUSTERING_MAX_COMMITS.key, "1")
      .option(HoodieClusteringConfig.PLAN_STRATEGY_SORT_COLUMNS.key, "datestr")
      .mode(SaveMode.Append)
      .save(basePath)

    // Expect 2 new commits since meta bootstrap - delta commit and replacecommit (due to inline clustering)
    assertEquals(2, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())

    // Read table after upsert and verify count.
    val hoodieROViewDF2 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key,
        DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)
    assertEquals(numRecords, hoodieROViewDF2.count())

    // Test query without "*" for MOR READ_OPTIMIZED
    val hoodieROViewDFWithBasePath = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key,
        DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)
    assertEquals(numRecords, hoodieROViewDFWithBasePath.count())
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType],
    // TODO(HUDI-5807) enable for spark native records
    names = Array("AVRO" /*, "SPARK" */))
  def testMetadataBootstrapMORPartitionedInlineCompactionOn(recordType: HoodieRecordType): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ getRecordTypeOpts(recordType) ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr"
    )

    // Perform bootstrap
    val commitInstantTime1 = runBootstrapAndVerifyCommit(
      DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      writeOpts,
      classOf[SimpleKeyGenerator].getName)

    // Read bootstrapped table and verify count
    val hoodieROViewDF1 = spark.read.format("hudi")
                            .option(DataSourceReadOptions.QUERY_TYPE.key,
                              DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
                            .load(basePath)
    assertEquals(numRecords, hoodieROViewDF1.count())

    // Perform upsert
    val updateTimestamp = Instant.now.toEpochMilli
    val updateDF = TestBootstrap.generateTestRawTripDataset(updateTimestamp, 0, numRecordsUpdate, partitionPaths.asJava,
      jsc, spark.sqlContext)

    updateDF.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .option(HoodieCompactionConfig.INLINE_COMPACT.key, "true")
      .option(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key, "1")
      .mode(SaveMode.Append)
      .save(basePath)

    // Expect 2 new commits since meta bootstrap - delta commit and compaction commit (due to inline compaction)
    assertEquals(2, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())

    // Read table after upsert and verify count. Since we have inline compaction enabled the RO view will have
    // the updated rows.
    val hoodieROViewDF2 = spark.read.format("hudi")
                            .option(DataSourceReadOptions.QUERY_TYPE.key,
                              DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
                            .load(basePath)
    assertEquals(numRecords, hoodieROViewDF2.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF2.filter(s"timestamp == $updateTimestamp").count())
    // Test query without "*" for MOR READ_OPTIMIZED
    val hoodieROViewDFWithBasePath = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key,
        DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)
    assertEquals(numRecords, hoodieROViewDFWithBasePath.count())
    assertEquals(numRecordsUpdate, hoodieROViewDFWithBasePath.filter(s"timestamp == $updateTimestamp").count())
  }

  @Test
  def testMetadataBootstrapMORPartitioned(): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr"
    )

    // Perform bootstrap
    val commitInstantTime1 = runBootstrapAndVerifyCommit(
      DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      writeOpts,
      classOf[SimpleKeyGenerator].getName)

    // Read bootstrapped table and verify count
    val hoodieROViewDF1 = spark.read.format("hudi")
                            .option(DataSourceReadOptions.QUERY_TYPE.key,
                              DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
                            .load(basePath)

    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewDF1)).collectAsList())

    // Read bootstrapped table without "*"
    val hoodieROViewDFWithBasePath = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key,
        DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath)

    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewDFWithBasePath)).collectAsList())

    // Perform upsert based on the written bootstrap table
    val updateDf1 = hoodieROViewDF1.filter(col("_row_key") === verificationRowKey).withColumn(verificationCol, lit(updatedVerificationVal))
    updateDf1.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // Read table after upsert and verify the value
    assertEquals(1, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())
    val hoodieROViewDF2 = spark.read.format("hudi")
                            .option(DataSourceReadOptions.QUERY_TYPE.key,
                              DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
                            .load(basePath)
    hoodieROViewDF2.collect()
    assertEquals(originalVerificationVal, hoodieROViewDF2.filter(col("_row_key") === verificationRowKey).select(verificationCol).first.getString(0))

    // Perform upsert based on the source data
    val updateTimestamp = Instant.now.toEpochMilli
    val updateDF2 = TestBootstrap.generateTestRawTripDataset(updateTimestamp, 0, numRecordsUpdate,
      partitionPaths.asJava, jsc, spark.sqlContext)

    updateDF2.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // Expect 2 new commit since meta bootstrap - 2 delta commits (because inline compaction is off)
    assertEquals(2, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())

    // Read table after upsert and verify count. Since we have inline compaction off the RO view will have
    // no updated rows.
    val hoodieROViewDF3 = spark.read.format("hudi")
                            .option(DataSourceReadOptions.QUERY_TYPE.key,
                              DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
                            .load(basePath)
    assertEquals(numRecords, hoodieROViewDF3.count())
    assertEquals(0, hoodieROViewDF3.filter(s"timestamp == $updateTimestamp").count())
  }

  @Test
  def testFullBootstrapCOWPartitioned(): Unit = {
    val timestamp = Instant.now.toEpochMilli
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)

    val sourceDF = TestBootstrap.generateTestRawTripDataset(timestamp, 0, numRecords, partitionPaths.asJava, jsc,
      spark.sqlContext)

    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr"
    )

    // Perform bootstrap
    val bootstrapDF = spark.emptyDataFrame
    bootstrapDF.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BOOTSTRAP_OPERATION_OPT_VAL)
      .option(HoodieBootstrapConfig.BASE_PATH.key, srcPath)
      .option(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key, classOf[SimpleKeyGenerator].getName)
      .option(HoodieBootstrapConfig.MODE_SELECTOR_CLASS_NAME.key, classOf[FullRecordBootstrapModeSelector].getName)
      .option(HoodieBootstrapConfig.FULL_BOOTSTRAP_INPUT_PROVIDER_CLASS_NAME.key, classOf[SparkParquetBootstrapDataProvider].getName)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val commitInstantTime1: String = HoodieDataSourceHelpers.latestCommit(storage, basePath)
    val commitInstantCompletionTime1: String = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    assertEquals(HoodieTimeline.FULL_BOOTSTRAP_INSTANT_TS, commitInstantTime1)

    // Read bootstrapped table and verify count
    val hoodieROViewDF1 = spark.read.format("hudi")
      .option(HoodieBootstrapConfig.DATA_QUERIES_ONLY.key(), "true").load(basePath)
    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewDF1)).collectAsList())

    val hoodieROViewDFWithBasePath = spark.read.format("hudi")
      .option(HoodieBootstrapConfig.DATA_QUERIES_ONLY.key(), "true").load(basePath)
    assertEquals(sort(sourceDF).collectAsList(), sort(dropMetaCols(hoodieROViewDFWithBasePath)).collectAsList())

    // Perform upsert
    val updateTimestamp = Instant.now.toEpochMilli
    val updateDF = TestBootstrap.generateTestRawTripDataset(updateTimestamp, 0, numRecordsUpdate, partitionPaths.asJava,
      jsc, spark.sqlContext)

    updateDF.write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val commitInstantTime2: String = HoodieDataSourceHelpers.latestCommit(fs, basePath)
    assertEquals(1, HoodieDataSourceHelpers.listCommitsSince(fs, basePath, commitInstantTime1).size())

    // Read table after upsert and verify count
    val hoodieROViewDF2 = spark.read.format("hudi")
      .option(HoodieBootstrapConfig.DATA_QUERIES_ONLY.key(), "true").load(basePath)
    assertEquals(numRecords, hoodieROViewDF2.count())
    assertEquals(numRecordsUpdate, hoodieROViewDF2.filter(s"timestamp == $updateTimestamp").count())

    verifyIncrementalViewResult(commitInstantTime1, commitInstantTime2, commitInstantCompletionTime1, isPartitioned = true, isHiveStylePartitioned = true)
  }

  @ParameterizedTest
  @CsvSource(value = Array(
    "COPY_ON_WRITE,org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector,true,false",
    "MERGE_ON_READ,org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector,true,false",
    "COPY_ON_WRITE,org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector,false,false",
    "MERGE_ON_READ,org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector,false,false",
    "COPY_ON_WRITE,org.apache.hudi.client.bootstrap.selector.FullRecordBootstrapModeSelector,true,false",
    "MERGE_ON_READ,org.apache.hudi.client.bootstrap.selector.FullRecordBootstrapModeSelector,false,false",
    "COPY_ON_WRITE,org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector,true,true",
    "MERGE_ON_READ,org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector,true,true"
  ))
  def testRecordIndexOnBootstrappedTable(tableType: String, bootstrapSelector: String, globalIndex: Boolean,
                                         secondaryIndex: Boolean): Unit = {
    val jsc = JavaSparkContext.fromSparkContext(spark.sparkContext)
    val sourceDF = TestBootstrap.generateTestRawTripDataset(Instant.now.toEpochMilli, 0, numRecords, partitionPaths.asJava,
      jsc, spark.sqlContext)
    sourceDF.write.format("parquet")
      .partitionBy("datestr")
      .mode(SaveMode.Overwrite)
      .save(srcPath)

    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "datestr",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      HoodieBootstrapConfig.MODE_SELECTOR_CLASS_NAME.key -> bootstrapSelector
    )
    val bootstrapInstant = runBootstrapAndVerifyCommit(tableType, writeOpts, classOf[SimpleKeyGenerator].getName)
    val bootstrappedLocations = spark.read.format("hudi").load(basePath)
      .select("_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name").collect()
      .map(row => row.getString(0) -> (row.getString(1), FSUtils.getFileId(row.getString(2)))).toMap
    assertEquals(numRecords, bootstrappedLocations.size)

    // the first write with the record index enabled builds it, and the secondary index, from the bootstrapped file groups
    val secondaryIndexOpts = if (secondaryIndex) {
      Map(HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> "idx_rider", HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "rider")
    } else {
      Map.empty[String, String]
    }
    val recordIndexOpts = writeOpts ++ secondaryIndexOpts ++ (if (globalIndex) {
      Map(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
        HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX.name)
    } else {
      Map(HoodieMetadataConfig.RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
        HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.RECORD_LEVEL_INDEX.name)
    })
    upsertDriver(recordIndexOpts, sourceDF, verificationRowKey, updatedVerificationVal)

    val recordIndexLocations = readRecordIndexLocations()
    assertEquals(bootstrappedLocations.keySet, recordIndexLocations.keySet, "The record index should hold every bootstrapped key")
    bootstrappedLocations.foreach { case (recordKey, (partitionPath, fileId)) =>
      val location = recordIndexLocations(recordKey)
      assertEquals(partitionPath, location.getPartitionPath, s"Partition of $recordKey")
      assertEquals(fileId, location.getFileId, s"File group of $recordKey")
      assertEquals(bootstrapInstant, location.getInstantTime, s"Instant time of $recordKey")
    }

    // an upsert of another bootstrapped key, tagged by the record index, updates it in place
    val otherRowKey = "trip_1"
    upsertDriver(recordIndexOpts, sourceDF, otherRowKey, updatedVerificationVal)
    val readDF = spark.read.format("hudi").load(basePath)
    assertEquals(numRecords, readDF.count())
    assertEquals(numRecords, readDF.select("_row_key").distinct().count())
    Seq(verificationRowKey, otherRowKey).foreach { recordKey =>
      assertEquals(updatedVerificationVal,
        readDF.filter(col("_row_key") === recordKey).select(verificationCol).first.getString(0))
    }
    assertEquals(bootstrappedLocations.map { case (recordKey, (_, fileId)) => recordKey -> fileId },
      readRecordIndexLocations().map { case (recordKey, location) => recordKey -> location.getFileId },
      "The updates should stay in the bootstrapped file groups")

    if (secondaryIndex) {
      assertTrue(HoodieTestUtils.createMetaClient(storage, basePath).getTableConfig.getMetadataPartitions.contains("secondary_index_idx_rider"),
        "The secondary index should be built")
      Seq(true, false).foreach { dataSkipping =>
        val df = spark.read.format("hudi")
          .option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, dataSkipping.toString)
          .load(basePath)
        Seq("rider_0" -> Seq(verificationRowKey), "rider_5" -> Seq("trip_5"), "rider_missing" -> Seq.empty).foreach { case (rider, expectedRowKeys) =>
          assertEquals(expectedRowKeys, df.filter(col("rider") === rider).select("_row_key").collect().map(_.getString(0)).toSeq,
            s"Rows with rider $rider and data skipping $dataSkipping")
        }
      }
    }
  }

  private def upsertDriver(writeOpts: Map[String, String], sourceDF: DataFrame, recordKey: String, driver: String): Unit = {
    sourceDF.filter(col("_row_key") === recordKey).withColumn(verificationCol, lit(driver))
      .write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
  }

  private def readRecordIndexLocations(): Map[String, HoodieRecordGlobalLocation] = {
    val metadata = new HoodieBackedTableMetadata(new HoodieSparkEngineContext(JavaSparkContext.fromSparkContext(spark.sparkContext)),
      storage, HoodieMetadataConfig.newBuilder().enable(true).build(), basePath)
    val allFileSlices: SerializableFunctionUnchecked[java.util.List[FileSlice], java.util.List[FileSlice]] = fileSlices => fileSlices
    try {
      metadata.readRecordIndexLocations(allFileSlices).collectAsList().asScala.map(pair => pair.getKey -> pair.getValue).toMap
    } finally {
      metadata.close()
    }
  }

  def runBootstrapAndVerifyCommit(tableType: String,
                                  extraOpts: Map[String, String] = Map.empty,
                                  bootstrapKeygenClass: String): String = {
    val bootstrapDF = spark.emptyDataFrame
    bootstrapDF.write
      .format("hudi")
      .options(extraOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BOOTSTRAP_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType)
      .option(HoodieBootstrapConfig.BASE_PATH.key, srcPath)
      .option(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key, bootstrapKeygenClass)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val commitInstantTime1: String = HoodieDataSourceHelpers.latestCommit(fs, basePath)
    val expectedBootstrapInstant =
      if (fullRecordSelector.equals(extraOpts.getOrElse(HoodieBootstrapConfig.MODE_SELECTOR_CLASS_NAME.key,
        HoodieBootstrapConfig.MODE_SELECTOR_CLASS_NAME.defaultValue)))
        HoodieTimeline.FULL_BOOTSTRAP_INSTANT_TS
      else HoodieTimeline.METADATA_BOOTSTRAP_INSTANT_TS
    assertEquals(expectedBootstrapInstant, commitInstantTime1)
    commitInstantTime1
  }

  def verifyIncrementalViewResult(bootstrapCommitInstantTime: String, latestCommitInstantTime: String,
                                  bootstrapCommitCompletionTime: String, isPartitioned: Boolean,
                                  isHiveStylePartitioned: Boolean): Unit = {
    // incrementally pull only changes in the bootstrap commit, which would pull all the initial records written
    // during bootstrap
    val hoodieIncViewDF1 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "000")
      .option(DataSourceReadOptions.END_COMMIT.key, bootstrapCommitCompletionTime)
      .load(basePath)

    assertEquals(numRecords, hoodieIncViewDF1.count())
    var countsPerCommit = hoodieIncViewDF1.groupBy("_hoodie_commit_time").count().collect()
    assertEquals(1, countsPerCommit.length)
    assertEquals(bootstrapCommitInstantTime, countsPerCommit(0).get(0))

    // incrementally pull only changes after bootstrap commit, which would pull only the updated records in the
    // later commits
    val hoodieIncViewDF2 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, bootstrapCommitCompletionTime)
      .load(basePath)

    assertEquals(numRecordsUpdate, hoodieIncViewDF2.count())
    countsPerCommit = hoodieIncViewDF2.groupBy("_hoodie_commit_time").count().collect()
    assertEquals(1, countsPerCommit.length)
    assertEquals(latestCommitInstantTime, countsPerCommit(0).get(0))

    if (isPartitioned) {
      val relativePartitionPath = if (isHiveStylePartitioned) "/datestr=2020-04-02/*" else "/2020-04-02/*"
      // pull the update commits within certain partitions
      val hoodieIncViewDF3 = spark.read.format("hudi")
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, bootstrapCommitCompletionTime)
        .option(DataSourceReadOptions.INCR_PATH_GLOB.key, relativePartitionPath)
        .load(basePath)

      assertEquals(hoodieIncViewDF2.filter(col("_hoodie_partition_path").contains("2020-04-02")).count(),
        hoodieIncViewDF3.count())
    }
  }

  def getRecordTypeOpts(recordType: HoodieRecordType): Map[String, String] =
    recordType match {
      case HoodieRecordType.SPARK => sparkRecordTypeOpts
      case _ => Map.empty
    }
}

object TestDataSourceForBootstrap {

  def sort(df: DataFrame): Dataset[Row] = df.sort("_row_key")

  def dropMetaCols(df: DataFrame): DataFrame =
    df.drop(HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq: _*)

}
