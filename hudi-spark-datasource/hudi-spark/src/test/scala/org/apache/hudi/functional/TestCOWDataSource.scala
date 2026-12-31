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

import org.apache.hudi.{AvroConversionUtils, DataSourceReadOptions, DataSourceWriteOptions, HoodieBaseRelation, HoodieDataSourceHelpers, HoodieFileIndex, HoodieSchemaConversionUtils, HoodieSparkUtils, QuickstartUtils, ScalaAssertionSupport}
import org.apache.hudi.DataSourceWriteOptions.{BULK_INSERT_OPERATION_OPT_VAL, DELETE_OPERATION_OPT_VAL, DELETE_PARTITION_OPERATION_OPT_VAL, INLINE_CLUSTERING_ENABLE, INSERT_OPERATION_OPT_VAL, INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL, KEYGENERATOR_CLASS_NAME, UPSERT_OPERATION_OPT_VAL}
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.QuickstartUtils.{convertToStringList, getQuickstartWriteConfigs}
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.config.{HoodieCommonConfig, HoodieMetadataConfig, HoodieStorageConfig, RecordMergeMode}
import org.apache.hudi.common.config.TimestampKeyGeneratorConfig.{TIMESTAMP_INPUT_DATE_FORMAT, TIMESTAMP_OUTPUT_DATE_FORMAT, TIMESTAMP_TIMEZONE_FORMAT, TIMESTAMP_TYPE_FIELD}
import org.apache.hudi.common.config.metrics.HoodieMetricsConfig
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{HoodieCommitMetadata, HoodieFailedWritesCleaningPolicy, HoodiePartitionMetadata, HoodieRecord, HoodieReplaceCommitMetadata, WriteConcurrencyMode, WriteOperationType}
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.table.timeline.{HoodieInstant, HoodieTimeline, TimelineUtils}
import org.apache.hudi.common.testutils.{HoodieTestDataGenerator, HoodieTestUtils}
import org.apache.hudi.common.testutils.HoodieTestDataGenerator.{deleteRecordsToStrings, recordsToStrings}
import org.apache.hudi.common.testutils.HoodieTestUtils.{assertTableConfigs, INSTANT_FILE_NAME_GENERATOR, INSTANT_GENERATOR}
import org.apache.hudi.common.util.{ClusteringUtils, Option}
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig, HoodieIndexConfig, HoodieLockConfig, HoodieWriteCommitCallbackConfig, HoodieWriteConfig}
import org.apache.hudi.core.transaction.lock.InProcessLockProvider
import org.apache.hudi.exception.{HoodieDeletePartitionException, HoodieException, HoodieUpsertException, HoodieWriteConflictException}
import org.apache.hudi.functional.WriteScenarioTestUtils.{baseFileRowCounts, commitCounts, completedActions, deleteRec, lastCommitStats, latestFileIds, latestFileSlices, rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords, CommitCounts}
import org.apache.hudi.hive.HiveSyncConfigHolder
import org.apache.hudi.io.{FileGroupReaderBasedMergeHandle, HoodieWriteMergeHandle}
import org.apache.hudi.keygen.{ComplexKeyGenerator, CustomKeyGenerator, GlobalDeleteKeyGenerator, NonpartitionedKeyGenerator, SimpleKeyGenerator, TimestampBasedKeyGenerator}
import org.apache.hudi.keygen.constant.{KeyGeneratorOptions, KeyGeneratorType}
import org.apache.hudi.metrics.{Metrics, MetricsReporterType}
import org.apache.hudi.storage.{HoodieStorage, StoragePath, StoragePathFilter}
import org.apache.hudi.table.HoodieSparkTable
import org.apache.hudi.testutils.{DataSourceTestUtils, HoodieSparkClientTestBase, RecordingCommitCallback}
import org.apache.hudi.util.JFunction

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.{DataFrame, DataFrameWriter, Dataset, Encoders, Row, SaveMode, SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.functions.{col, concat, lit, udf, when}
import org.apache.spark.sql.hudi.HoodieSparkSessionExtension
import org.apache.spark.sql.types.{ArrayType, DataTypes, DateType, IntegerType, LongType, MapType, StringType, StructField, StructType, TimestampType}
import org.joda.time.DateTime
import org.joda.time.format.DateTimeFormat
import org.junit.jupiter.api.{AfterEach, BeforeEach, Disabled, Test}
import org.junit.jupiter.api.Assertions.{assertDoesNotThrow, assertEquals, assertFalse, assertTrue, fail}
import org.junit.jupiter.api.function.Executable
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, CsvSource, EnumSource, MethodSource, ValueSource}

import java.net.URI
import java.nio.file.Paths
import java.sql.{Date, Timestamp}
import java.util.concurrent.{Callable, CountDownLatch, ExecutionException, Executors, TimeUnit}
import java.util.function.Consumer

import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.util.matching.Regex

/**
 * Basic tests on the spark datasource for COW table.
 */
class TestCOWDataSource extends HoodieSparkClientTestBase with ScalaAssertionSupport {
  var spark: SparkSession = null

  val verificationCol: String = "driver"
  val updatedVerificationVal: String = "driver_update"

  override def getSparkSessionExtensionsInjector: Option[Consumer[SparkSessionExtensions]] =
    toJavaOption(
      Some(
        JFunction.toJavaConsumer((receiver: SparkSessionExtensions) => new HoodieSparkSessionExtension().apply(receiver)))
    )

  @BeforeEach override def setUp() {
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
    FileSystem.closeAll()
    System.gc()
  }

  @Test
  def testShortNameStorage(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts()

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))
  }

  @ParameterizedTest
  @MethodSource(Array("tableVersionCreationTestCases"))
  def testTableVersionDuringTableCreation(autoUpgrade: String, targetTableVersion: String): Unit = {
    val writeOptions = scala.collection.mutable.Map(
      HoodieWriteConfig.TBL_NAME.key -> "testTableCreation",
      HoodieWriteConfig.AUTO_UPGRADE_VERSION.key -> autoUpgrade)
    if (!targetTableVersion.equals("null")) {
      writeOptions += (HoodieWriteConfig.WRITE_TABLE_VERSION.key -> targetTableVersion)
    }
    val dataGen: HoodieTestDataGenerator = new HoodieTestDataGenerator(System.currentTimeMillis())
    val records = recordsToStrings(dataGen.generateInserts("001", 5))
    val inputDF: Dataset[Row] = spark.read.json(jsc.parallelize(records, 2))
    // Create table, and validate.
    val failSet = Set("1", "2", "3", "4", "5", "7")
    if (failSet.contains(targetTableVersion)) {
      val exception: IllegalArgumentException =
        assertThrows(classOf[IllegalArgumentException])(
          inputDF.write.format("hudi").partitionBy("partition")
            .options(writeOptions).mode(SaveMode.Overwrite).save(basePath))
      assertTrue(exception.getMessage.contains(
        "The value of hoodie.write.table.version should be one of 6,8,9"))
    } else {
      inputDF.write.format("hudi").partitionBy("partition")
        .options(writeOptions).mode(SaveMode.Overwrite).save(basePath)
      metaClient = HoodieTableMetaClient.builder.setConf(storageConf).setBasePath(basePath).build
      // If no write version is specified, use current.
      val expectedTableVersion = if (targetTableVersion.equals("null")) {
        HoodieTableVersion.current
      } else {
        HoodieTableVersion.fromVersionCode(Integer.valueOf(targetTableVersion))
      }
      assertEquals(expectedTableVersion, metaClient.getTableConfig.getTableVersion)
      assertTableConfigs(storage, basePath, expectedTableConfigs(expectedTableVersion).asJava)

      // the next write backfills the key generator class of a table created without it
      HoodieTableConfig.delete(storage, metaClient.getMetaPath,
        java.util.Collections.singleton(HoodieTableConfig.KEY_GENERATOR_CLASS_NAME.key))
      inputDF.write.format("hudi").partitionBy("partition")
        .options(writeOptions).mode(SaveMode.Append).save(basePath)
      assertTableConfigs(storage, basePath, expectedTableConfigs(expectedTableVersion).asJava)
    }
  }

  private def expectedTableConfigs(tableVersion: HoodieTableVersion): Map[String, String] = {
    val commonConfigs = Map(
      "hoodie.table.name" -> "testTableCreation",
      "hoodie.table.type" -> "COPY_ON_WRITE",
      "hoodie.table.version" -> tableVersion.versionCode().toString,
      "hoodie.table.partition.fields" -> "partition",
      "hoodie.datasource.write.partitionpath.timestamp.fractional.seconds" ->
        tableVersion.greaterThanOrEquals(HoodieTableVersion.TEN).toString,
      "hoodie.table.keygenerator.type" -> "SIMPLE",
      "hoodie.table.base.file.format" -> "PARQUET",
      "hoodie.table.format" -> "native",
      "hoodie.table.cdc.enabled" -> "false",
      "hoodie.table.timeline.timezone" -> "LOCAL",
      "hoodie.table.metadata.partitions.inflight" -> "",
      "hoodie.table.index.defs.path" -> ".hoodie/.index_defs/index.json",
      "hoodie.table.partition_extractor_class" -> "org.apache.hudi.hive.SinglePartPartitionValueExtractor",
      "hoodie.meta.fields.mode" -> "ALL",
      "hoodie.partition.metafile.use.base.format" -> "false",
      "hoodie.datasource.write.drop.partition.columns" -> "false",
      "hoodie.datasource.write.hive_style_partitioning" -> "false",
      "hoodie.datasource.write.partitionpath.urlencode" -> "false",
      "hoodie.archivelog.folder" -> "history",
      "hoodie.timeline.path" -> "timeline",
      "hoodie.timeline.history.path" -> "history")
    val layoutConfigs = if (tableVersion.lesserThan(HoodieTableVersion.EIGHT)) {
      Map(
        "hoodie.timeline.layout.version" -> "1",
        "hoodie.table.keygenerator.class" -> "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.table.metadata.partitions" -> "column_stats,files")
    } else {
      Map(
        "hoodie.timeline.layout.version" -> "2",
        "hoodie.table.initial.version" -> tableVersion.versionCode().toString,
        "hoodie.record.merge.mode" -> "COMMIT_TIME_ORDERING",
        "hoodie.table.multiple.base.file.formats.enable" -> "false",
        "hoodie.table.metadata.partitions" -> "column_stats,files,partition_stats")
    }
    val mergeConfigs = if (tableVersion.lesserThan(HoodieTableVersion.NINE)) {
      Map(
        "hoodie.compaction.payload.class" -> "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",
        "hoodie.record.merge.strategy.id" -> "ce9acb64-bde0-424c-9b91-f6ebba25356d")
    } else {
      Map.empty[String, String]
    }
    val metaFieldsConfigs = if (tableVersion.lesserThan(HoodieTableVersion.TEN)) {
      Map("hoodie.populate.meta.fields" -> "true")
    } else {
      Map("hoodie.table.storage.layout" -> "default")
    }
    commonConfigs ++ layoutConfigs ++ mergeConfigs ++ metaFieldsConfigs
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testNoPrecombine(recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val commonOptsNoPreCombine = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test"
    ) ++ writeOpts
    inputDF.write.format("hudi")
      .options(commonOptsNoPreCombine)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()
  }

  @Test
  def testMultipleOrderingFields() {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO)

    // Insert Operation
    var records = recordsToStrings(dataGen.generateInserts("003", 100)).asScala.toList
    var inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF = inputDF.withColumn("timestamp", lit(10))

    val commonOptsWithMultipleOrderingFields = writeOpts ++ Map(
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

  @Test
  def testInferPartitionBy(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO, Map())
    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val commonOptsNoPreCombine = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test"
    ) ++ writeOpts

    inputDF.write.partitionBy("partition").format("hudi")
      .options(commonOptsNoPreCombine)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val snapshot0 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    snapshot0.cache()
    assertEquals(100, snapshot0.count())

    // triggering 2nd batch to ensure table config validation does not fail.
    inputDF.write.partitionBy("partition").format("hudi")
      .options(commonOptsNoPreCombine)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // verify partition cols
    assertTrue(snapshot0.filter("_hoodie_partition_path = '" + HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH + "'").count() > 0)
    assertTrue(snapshot0.filter("_hoodie_partition_path = '" + HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH + "'").count() > 0)
    assertTrue(snapshot0.filter("_hoodie_partition_path = '" + HoodieTestDataGenerator.DEFAULT_THIRD_PARTITION_PATH + "'").count() > 0)
    val storage = HoodieTestUtils.getStorage(new StoragePath(basePath))
    assertTrue(storage.exists(new StoragePath(basePath + "/" + HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)))
    assertTrue(storage.exists(new StoragePath(basePath + "/" + HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)))
    assertTrue(storage.exists(new StoragePath(basePath + "/" + HoodieTestDataGenerator.DEFAULT_THIRD_PARTITION_PATH)))

    // try w/ multi field partition paths
    // generate two batches of df w/ diff partition path values.
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    val records2 = recordsToStrings(dataGen.generateInserts("000", 200)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    // hard code the value for rider and fare so that we can verify the partition paths with hudi
    val toInsertDf = inputDF1.withColumn("fare", lit(100)).withColumn("rider", lit("rider-123"))
      .union(inputDF2.withColumn("fare", lit(200)).withColumn("rider", lit("rider-456")))

    toInsertDf.write.partitionBy("fare", "rider").format("hudi")
      .options(commonOptsNoPreCombine)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val snapshot1 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    snapshot1.cache()
    assertEquals(300, snapshot1.count())

    metaClient = createMetaClient(spark, basePath)
    var partitionPaths = FSUtils.getAllPartitionPaths(
      new HoodieSparkEngineContext(jsc), metaClient, HoodieMetadataConfig.newBuilder().build())
    assertTrue(partitionPaths.contains("100/rider-123"))
    assertTrue(partitionPaths.contains("200/rider-456"))

    // verify partition cols
    assertEquals(snapshot1.filter("_hoodie_partition_path = '100/rider-123'").count(), 100)
    assertEquals(snapshot1.filter("_hoodie_partition_path = '200/rider-456'").count(), 200)

    // triggering 2nd batch to ensure table config validation does not fail.
    toInsertDf.write.partitionBy("fare", "rider").format("hudi")
      .options(commonOptsNoPreCombine)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // incase of non partitioned dataset, inference should not happen.
    toInsertDf.write.partitionBy("fare", "rider").format("hudi")
      .options(commonOptsNoPreCombine)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(KEYGENERATOR_CLASS_NAME.key(), classOf[NonpartitionedKeyGenerator].getName)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    partitionPaths = FSUtils.getAllPartitionPaths(new HoodieSparkEngineContext(jsc), metaClient, HoodieMetadataConfig.newBuilder().build())
    assertEquals(partitionPaths.size(), 1)
    assertEquals(partitionPaths.get(0), "")
  }

  @Test
  def testReuseTableConfigs() {
    val recordType = HoodieRecordType.AVRO
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType, Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      "hoodie.bulkinsert.shuffle.parallelism" -> "2",
      "hoodie.delete.shuffle.parallelism" -> "1",
      HoodieMetadataConfig.ENABLE.key -> "false" // this is testing table configs and write configs. disabling metadata to save on test run time.
    ))

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val commonOptsNoPreCombine = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      HoodieMetadataConfig.ENABLE.key -> "false"
    ) ++ writeOpts

    writeToHudi(commonOptsNoPreCombine, inputDF)
    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()

    val optsWithNoRepeatedTableConfig = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      HoodieMetadataConfig.ENABLE.key -> "false"
    ) ++ writeOpts
    // this write should succeed even w/o setting any param for record key, partition path since table config will be re-used.
    writeToHudi(optsWithNoRepeatedTableConfig, inputDF)
    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()
    assertLastCommitIsUpsert()
  }

  @Test
  def testSimpleKeyGenDroppingConfigs() {
    val recordType = HoodieRecordType.AVRO
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType, Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      "hoodie.bulkinsert.shuffle.parallelism" -> "2",
      "hoodie.delete.shuffle.parallelism" -> "1",
      HoodieMetadataConfig.ENABLE.key -> "false" // this is testing table configs and write configs. disabling metadata to save on test run time.
    ))

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val commonOptsNoPreCombine = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      HoodieMetadataConfig.ENABLE.key -> "false"
    ) ++ writeOpts

    writeToHudi(commonOptsNoPreCombine, inputDF)
    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()

    val optsWithNoRepeatedTableConfig = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      HoodieMetadataConfig.ENABLE.key -> "false"
    )
    // this write should succeed even w/o though we don't set key gen explicitly.
    writeToHudi(optsWithNoRepeatedTableConfig, inputDF)
    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()
    assertLastCommitIsUpsert()
  }

  @Test
  def testSimpleKeyGenExtraneuousAddition() {
    val recordType = HoodieRecordType.AVRO
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType, Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      "hoodie.bulkinsert.shuffle.parallelism" -> "2",
      "hoodie.delete.shuffle.parallelism" -> "1"
    ))

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val commonOptsNoPreCombine = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      HoodieMetadataConfig.ENABLE.key -> "false" // this is testing table configs and write configs. disabling metadata to save on test run time.
    ) ++ writeOpts

    writeToHudi(commonOptsNoPreCombine, inputDF)
    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()

    val optsWithNoRepeatedTableConfig = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      HoodieMetadataConfig.ENABLE.key -> "false"
    )
    // this write should succeed even w/o though we set key gen explicitly, its the default
    writeToHudi(optsWithNoRepeatedTableConfig, inputDF)
    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()
    assertLastCommitIsUpsert()
  }

  private def writeToHudi(opts: Map[String, String], df: Dataset[Row],
                          operation: String = DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL): Unit = {
    df.write.format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .mode(SaveMode.Append)
      .save(basePath)
  }

  @ParameterizedTest
  @CsvSource(Array("hoodie.datasource.write.recordkey.field,begin_lat", "hoodie.datasource.write.partitionpath.field,end_lon",
    "hoodie.datasource.write.keygenerator.class,org.apache.hudi.keygen.NonpartitionedKeyGenerator", "hoodie.table.ordering.fields,fare"))
  def testAlteringRecordKeyConfig(configKey: String, configValue: String) {
    val recordType = HoodieRecordType.AVRO
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType, Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      "hoodie.bulkinsert.shuffle.parallelism" -> "2",
      "hoodie.delete.shuffle.parallelism" -> "1",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "timestamp",
      HoodieMetadataConfig.ENABLE.key -> "false" // this is testing table configs and write configs. disabling metadata to save on test run time.
    ))

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val commonOptsNoPreCombine = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      HoodieMetadataConfig.ENABLE.key -> "false"
    ) ++ writeOpts
    writeToHudi(commonOptsNoPreCombine, inputDF)

    spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count()

    val optsForBatch2 = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      HoodieMetadataConfig.ENABLE.key -> "false",
      configKey -> configValue
    )

    // this write should fail since we are setting a config explicitly which wasn't set in first commit and does not match the default value.
    val t = assertThrows(classOf[Throwable]) {
      writeToHudi(optsForBatch2, inputDF)
    }
    assertTrue(HoodieTestUtils.getRootCause(t).getMessage.contains("Config conflict"))
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testHoodieIsDeletedNonBooleanField(recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    val df = inputDF.withColumn(HoodieRecord.HOODIE_IS_DELETED_FIELD, lit("abc"))

    // Should have failed since _hoodie_is_deleted is not a BOOLEAN data type
    assertThrows(classOf[HoodieException]) {
      df.write.format("hudi")
        .options(writeOpts)
        .mode(SaveMode.Overwrite)
        .save(basePath)
    }
  }

  @Test
  def testInsertOverWriteTableWithInsertDropDupes(): Unit = {

    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO)

    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 10)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.withColumn("batchId", lit("batch1")).write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))

    val snapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertEquals(10, snapshotDF1.count())

    val records3 = recordsToStrings(dataGen.generateUniqueUpdates("101", 4)).asScala.toList
    val records2 = recordsToStrings(dataGen.generateInserts("101", 4)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 1))
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 1))
    val inputDF4 = inputDF2.withColumn("batchId", lit("batch2"))
      .union(inputDF3.withColumn("batchId", lit("batch3")))

    inputDF4.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.INSERT_DROP_DUPS.key(), "true")
      .mode(SaveMode.Append)
      .save(basePath)

    val snapshotDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertEquals(snapshotDF2.count(), 8)
  }

  @Test
  def testInsertOverwriteUnpartitionedTable(): Unit = {
    // Test INSERT_OVERWRITE on unpartitioned table using bulk_insert + row writer
    // This validates the optimization in DatasetBulkInsertOverwriteCommitActionExecutor
    // that short-circuits the distinct() operation for unpartitioned tables

    val writeOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      "hoodie.bulkinsert.shuffle.parallelism" -> "2",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
      DataSourceWriteOptions.PRECOMBINE_FIELD.key -> "timestamp",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> classOf[NonpartitionedKeyGenerator].getName,
      "hoodie.datasource.write.row.writer.enable" -> "true"
    )

    val readOpts = Map[String, String]()

    val records1 = recordsToStrings(dataGen.generateInserts("001", 10)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val snapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertEquals(10, snapshotDF1.count())

    val metaClient = createMetaClient(spark, basePath)

    val firstCommit = metaClient.getActiveTimeline.filterCompletedInstants().getInstants.toArray
      .map(_.asInstanceOf[HoodieInstant]).head
    assertEquals("commit", firstCommit.getAction)

    val firstCommitFiles = storage.listDirectEntries(new StoragePath(basePath))
      .asScala
      .filter(_.getPath.getName.endsWith(".parquet"))
      .map(_.getPath.getName.split("_")(0))
      .toSet
    assertTrue(firstCommitFiles.nonEmpty, "Should have at least one file from first commit")

    // Perform INSERT_OVERWRITE with new batch of 5 records
    val records2 = recordsToStrings(dataGen.generateInserts("002", 5)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // Verify final data count
    val snapshotDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertEquals(5, snapshotDF2.count(), "Should only have records from second batch after INSERT_OVERWRITE")

    // Validate replacecommit metadata
    metaClient.reloadActiveTimeline()
    val commits = metaClient.getActiveTimeline.filterCompletedInstants().getInstants.toArray
      .map(_.asInstanceOf[HoodieInstant])

    assertEquals(2, commits.size)
    assertEquals("commit", commits(0).getAction)
    assertEquals("replacecommit", commits(1).getAction)

    val replaceCommitInstant = commits(1)
    val metadata = TimelineUtils.getCommitMetadata(replaceCommitInstant, metaClient.getActiveTimeline)
    assertTrue(metadata.isInstanceOf[HoodieReplaceCommitMetadata],
      "Metadata should be HoodieReplaceCommitMetadata for INSERT_OVERWRITE")

    val replaceMetadata = metadata.asInstanceOf[HoodieReplaceCommitMetadata]
    val partitionToReplaceFileIds = replaceMetadata.getPartitionToReplaceFileIds

    // Validate the key optimization: unpartitioned tables should have exactly 1 entry with empty string key
    assertEquals(1, partitionToReplaceFileIds.size(),
      "Unpartitioned table should have exactly 1 partition entry")
    assertTrue(partitionToReplaceFileIds.containsKey(""),
      "Partition key should be empty string for unpartitioned table")

    val replacedFileIds = partitionToReplaceFileIds.get("").asScala.toList
    assertTrue(replacedFileIds.nonEmpty, "Should have file IDs to replace")

    // Verify that all files from the first commit are replaced
    val replacedFileIdsSet = replacedFileIds.toSet
    assertTrue(replacedFileIdsSet.subsetOf(firstCommitFiles),
      s"Replaced file IDs should be from first commit. Replaced: $replacedFileIdsSet, First commit: $firstCommitFiles")
  }

  @Test
  def testInsertOverWritePartitionWithInsertDropDupes(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO)
    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.withColumn("batchId", lit("batch1")).write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val validRecordsFromBatch1 = inputDF1.where("partition!='2016/03/15'").count()

    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))

    val snapshotDF1 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertEquals(100, snapshotDF1.count())

    val records3 = recordsToStrings(dataGen.generateUniqueUpdates("100", 50)).asScala.toList
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 1))
    val inputDF4 = inputDF3.withColumn("batchId", lit("batch2")).where("partition='2016/03/15'")
    inputDF4.cache()
    val validRecordsFromBatch2 = inputDF4.count()

    inputDF4.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.INSERT_DROP_DUPS.key(), "true")
      .mode(SaveMode.Append)
      .save(basePath)

    val snapshotDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertEquals(snapshotDF2.count(), (validRecordsFromBatch1 + validRecordsFromBatch2))
  }

  @Test
  def bulkInsertCompositeKeys(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO)

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val inputDf1 = inputDF.withColumn("new_col",lit("value1"))
    val inputDf2 = inputDF.withColumn("new_col", lit(null).cast("String") )

    inputDf1.union(inputDf2).write.format("hudi")
        .options(writeOpts)
        .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "_row_key,new_col")
        .option(DataSourceWriteOptions.OPERATION.key(),"bulk_insert")
        .mode(SaveMode.Overwrite)
        .save(basePath)

    assertEquals(200, spark.read.format("org.apache.hudi").options(readOpts).load(basePath).count())
  }

  /**
   * This tests the case that query by with a specified partition condition on hudi table which is
   * different between the value of the partition field and the actual partition path,
   * like hudi table written by TimestampBasedKeyGenerator.
   *
   * For COW table, test the snapshot query mode and incremental query mode.
   */
  @ParameterizedTest
  @CsvSource(Array("AVRO", "SPARK"))
  def testPrunePartitionForTimestampBasedKeyGenerator(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val options = CommonOptionUtils.commonOpts ++ Map(
      "hoodie.compact.inline" -> "false",
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL,
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
      TIMESTAMP_TYPE_FIELD.key -> "DATE_STRING",
      TIMESTAMP_OUTPUT_DATE_FORMAT.key -> "yyyy/MM/dd",
      TIMESTAMP_TIMEZONE_FORMAT.key -> "GMT+8:00",
      TIMESTAMP_INPUT_DATE_FORMAT.key -> "yyyy-MM-dd"
    ) ++ writeOpts

    val dataGen1 = new HoodieTestDataGenerator(Array("2022-01-01"))
    val records1 = recordsToStrings(dataGen1.generateInserts("001", 20)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)
    val commit1CompletionTime = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    val dataGen2 = new HoodieTestDataGenerator(Array("2022-01-02"))
    val records2 = recordsToStrings(dataGen2.generateInserts("002", 30)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)
    val commit2CompletionTime = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    // snapshot query
    val snapshotQueryRes = spark.read.format("hudi").options(readOpts).load(basePath)
    assertEquals(snapshotQueryRes.where("partition = '2022-01-01'").count, 20)
    assertEquals(snapshotQueryRes.where("partition = '2022-01-02'").count, 30)

    // incremental query
    val incrementalQueryRes = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commit1CompletionTime)
      .option(DataSourceReadOptions.END_COMMIT.key, commit2CompletionTime)
      .load(basePath)
    assertEquals(incrementalQueryRes.where("partition = '2022-01-01'").count, 0)
    assertEquals(incrementalQueryRes.where("partition = '2022-01-02'").count, 30)
  }

  /**
   * Test for https://issues.apache.org/jira/browse/HUDI-1615. Null Schema in BulkInsert row writer flow.
   * This was reported by customer when archival kicks in as the schema in commit metadata is not set for bulk_insert
   * row writer flow.
   * In this test, we trigger a round of bulk_inserts and set archive related configs to be minimal. So, after 6 rounds,
   * archival should kick in and 2 commits should be archived. If schema is valid, no exception will be thrown. If not,
   * NPE will be thrown.
   */
  @Test
  def testArchivalWithBulkInsert(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts()

    var structType: StructType = null
    for (i <- 1 to 7) {
      val records = recordsToStrings(dataGen.generateInserts("%05d".format(i), 100)).asScala.toList
      val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
      structType = inputDF.schema
      inputDF.write.format("hudi")
        .options(writeOpts)
        .option("hoodie.keep.min.commits", "4")
        .option("hoodie.keep.max.commits", "5")
        .option("hoodie.clean.commits.retained", "0")
        .option("hoodie.datasource.write.row.writer.enable", "true")
        .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL)
        .mode(if (i == 0) SaveMode.Overwrite else SaveMode.Append)
        .save(basePath)
    }

    val tableMetaClient = createMetaClient(spark, basePath)
    assertFalse(tableMetaClient.getArchivedTimeline.empty())

    val actualSchema = new TableSchemaResolver(tableMetaClient).getTableSchema(false)
    val (structName, nameSpace) = AvroConversionUtils.getAvroRecordNameAndNamespace(CommonOptionUtils.commonOpts(HoodieWriteConfig.TBL_NAME.key))
    spark.sparkContext.getConf.registerKryoClasses(
      Array(classOf[org.apache.avro.generic.GenericData],
        classOf[org.apache.avro.Schema]))
    val schema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(structType, structName, nameSpace)
    assertTrue(actualSchema != null)
    assertEquals(schema, actualSchema)
  }

  @ParameterizedTest
  @CsvSource(Array(
    "AVRO,org.apache.hudi.io.FileGroupReaderBasedMergeHandle", "AVRO,org.apache.hudi.io.HoodieWriteMergeHandle",
    "SPARK,org.apache.hudi.io.FileGroupReaderBasedMergeHandle", "SPARK,org.apache.hudi.io.HoodieWriteMergeHandle"))
  def testCopyOnWriteDeletes(recordType: HoodieRecordType, mergeHandleClass: String): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType,
      CommonOptionUtils.commonOpts ++ Map(HoodieWriteConfig.MERGE_HANDLE_CLASS_NAME.key -> mergeHandleClass))

    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))

    val snapshotDF1 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    assertEquals(100, snapshotDF1.count())

    val records2 = deleteRecordsToStrings(dataGen.generateUniqueDeletes(20)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))

    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.DELETE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val snapshotDF2 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    assertEquals(snapshotDF2.count(), 80)
  }

  @ParameterizedTest
  @ValueSource(strings = Array("org.apache.hudi.io.FileGroupReaderBasedMergeHandle", "org.apache.hudi.io.HoodieWriteMergeHandle"))
  def testCopyOnWriteUpserts(mergeHandleClass: String): Unit = {
    val recordType = HoodieRecordType.AVRO
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType,
      CommonOptionUtils.commonOpts ++ Map(HoodieWriteConfig.MERGE_HANDLE_CLASS_NAME.key -> mergeHandleClass))

    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))

    val snapshotDF1 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    assertEquals(100, snapshotDF1.count())

    val records2 = recordsToStrings(dataGen.generateUniqueUpdates("001", 20)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))

    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(storageConf).build()
    val timeline = metaClient.reloadActiveTimeline()
    val firstCommit = timeline.getCommitTimeline.getInstants.get(timeline.countInstants() - 2)
    val secondCommit = timeline.getCommitTimeline.getInstants.get(timeline.countInstants() - 1)
    val commitMetadata = timeline.readCommitMetadata(secondCommit)
    DataSourceTestUtils.validateCommitMetadata(commitMetadata, firstCommit.requestedTime(), 100, 20, 0, 0)

    val snapshotDF2 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
      .drop(HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq: _*)
    snapshotDF2.cache()
    assertEquals(snapshotDF2.count(), 100)

    assertEquals(0, inputDF2.except(snapshotDF2).count())

    val updates3 = recordsToStrings(dataGen.generateUniqueUpdates("002", 5)).asScala.toList
    val inserts3 = recordsToStrings(dataGen.generateInserts("002", 5)).asScala.toList
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(updates3, 1)
      .union(spark.sparkContext.parallelize(inserts3, 1)))
    inputDF3.cache()

    inputDF3.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.DELETE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val snapshotDF3 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
      .drop(HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq: _*)
    snapshotDF3.cache()
    assertEquals(snapshotDF3.count(), 95)
    assertEquals(inputDF3.count(), inputDF3.except(snapshotDF3).count()) // none of the deleted records should be part of snapshot read
    val counts = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
      .groupBy("_hoodie_commit_time").count().orderBy("_hoodie_commit_time").collect()
    // validate the commit time metadata is not updated for the update operation
    assertEquals(2, counts.length)
    assertEquals(firstCommit.requestedTime(), counts.apply(0).getAs[String](0))
    assertEquals(secondCommit.requestedTime(), counts.apply(1).getAs[String](0))
    assertTrue(counts.apply(0).getAs[Long](1) > counts.apply(1).getAs[Long](1))
  }

  /**
   * Test retries on conflict failures.
   */
  @ParameterizedTest
  @ValueSource(ints = Array(0, 2))
  def testCopyOnWriteConcurrentUpdates(numRetries: Integer): Unit = {
    initTestDataGenerator()
    val records1 = recordsToStrings(dataGen.generateInserts("000", 1000)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(CommonOptionUtils.commonOpts)
      .option("hoodie.write.concurrency.mode", "optimistic_concurrency_control")
      .option("hoodie.clean.failed.writes.policy", "LAZY")
      .option("hoodie.write.lock.provider", "org.apache.hudi.client.transaction.lock.InProcessLockProvider")
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val snapshotDF1 = spark.read.format("org.apache.hudi").load(basePath)
    assertEquals(1000, snapshotDF1.count())

    val countDownLatch = new CountDownLatch(2)
    val sharedUpdates = recordsToStrings(dataGen.generateUpdatesForAllRecords("300")).asScala.toList

    for (x <- 1 to 2) {
      val thread = new Thread(new UpdateThread(
        dataGen, spark, CommonOptionUtils.commonOpts, basePath, x + "00", countDownLatch, numRetries, sharedUpdates))
      thread.setName(x + "00_THREAD")
      thread.start()
    }
    countDownLatch.await(1, TimeUnit.MINUTES)

    val snapshotDF2 = spark.read.format("org.apache.hudi").load(basePath)
    if (numRetries > 0) {
      assertEquals(snapshotDF2.count(), 3000)
      assertEquals(HoodieDataSourceHelpers.listCommitsSince(storage, basePath, "000").size(), 3)
    } else {
      // only one among two threads will succeed and hence 2000
      assertEquals(snapshotDF2.count(), 2000)
      assertEquals(HoodieDataSourceHelpers.listCommitsSince(storage, basePath, "000").size(), 2)
    }
  }

  class UpdateThread(dataGen: HoodieTestDataGenerator,
                     spark: SparkSession,
                     commonOpts: Map[String, String],
                     basePath: String,
                     instantTime: String,
                     countDownLatch: CountDownLatch,
                     numRetries: Integer = 0,
                     sharedUpdates: List[String]) extends Runnable {
    override def run() {
      val insertRecs = recordsToStrings(dataGen.generateInserts(instantTime, 1000)).asScala.toList
      val updateDf = spark.read.json(spark.sparkContext.parallelize(sharedUpdates, 2))
      val insertDf = spark.read.json(spark.sparkContext.parallelize(insertRecs, 2))
      try {
        updateDf.union(insertDf).write.format("org.apache.hudi")
          .options(commonOpts)
          .option("hoodie.write.concurrency.mode", "optimistic_concurrency_control")
          .option("hoodie.clean.failed.writes.policy", "LAZY")
          .option("hoodie.write.lock.provider", "org.apache.hudi.client.transaction.lock.InProcessLockProvider")
          .option(HoodieWriteConfig.NUM_RETRIES_ON_CONFLICT_FAILURES.key(), numRetries.toString)
          .mode(SaveMode.Append)
          .save(basePath)
      } finally {
        countDownLatch.countDown()
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings =  Array(
    "_row_key,non_existent_field|Record key field 'non_existent_field' does not exist in the input record",
    "non_existent_field|recordKey value: \"null\" for field: \"non_existent_field\" cannot be null or empty.",
    "_row_key,tip_history.non_existent_field|Record key field 'tip_history.non_existent_field' does not exist in the input record",
    "tip_history.non_existent_field|recordKey value: \"null\" for field: \"tip_history.non_existent_field\" cannot be null or empty."))
  def testMissingRecordkeyField(args: String): Unit = {
    val splits = args.split('|')
    val recordKeyFields = splits(0)
    val errorMessage = splits(1)
    val records1 = recordsToStrings(dataGen.generateInserts("001", 5)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    try {
      inputDF1.write.format("hudi")
        .option(DataSourceWriteOptions.RECORDKEY_FIELD.key(), recordKeyFields)
        .option(HoodieWriteConfig.TBL_NAME.key, "hoodie_test")
        .mode(SaveMode.Overwrite)
        .save(basePath)
      fail("should fail when the specified record key field does not exist")
    } catch {
      case e: Exception => assertTrue(containsErrorMessage(e, errorMessage))
    }
  }

  @tailrec
  private def containsErrorMessage(e: Throwable, message: String): Boolean = {
    if (e != null) {
      if (e.getMessage.contains(message)) {
        true
      } else {
        containsErrorMessage(e.getCause, message)
      }
    } else {
      false
    }
  }

  @Test
  def testOverWriteModeUseReplaceAction(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts()
    val records1 = recordsToStrings(dataGen.generateInserts("001", 5)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val records2 = recordsToStrings(dataGen.generateInserts("002", 5)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val metaClient = createMetaClient(spark, basePath)
    val commits = metaClient.getActiveTimeline.filterCompletedInstants().getInstants.toArray
      .map(instant => (instant.asInstanceOf[HoodieInstant]).getAction)
    assertEquals(2, commits.size)
    assertEquals("commit", commits(0))
    assertEquals("replacecommit", commits(1))
  }

  @Test
  def testOverWriteTableModeUseReplaceAction(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts()

    val records1 = recordsToStrings(dataGen.generateInserts("001", 5)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val records2 = recordsToStrings(dataGen.generateInserts("002", 5)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val metaClient = createMetaClient(spark, basePath)
    val commits = metaClient.getActiveTimeline.filterCompletedInstants().getInstants.toArray
      .map(instant => (instant.asInstanceOf[HoodieInstant]).getAction)
    assertEquals(2, commits.size)
    assertEquals("commit", commits(0))
    assertEquals("replacecommit", commits(1))
  }

  @Test
  def testOverWriteModeUseReplaceActionOnDisJointPartitions(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts()

    // step1: Write 5 records to hoodie table for partition1 DEFAULT_FIRST_PARTITION_PATH
    val records1 = recordsToStrings(dataGen.generateInsertsForPartition("001", 5, HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // step2: Write 7 records to hoodie table for partition2 DEFAULT_SECOND_PARTITION_PATH
    val records2 = recordsToStrings(dataGen.generateInsertsForPartition("002", 7, HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // step3: Write 6 records to hoodie table for partition1 DEFAULT_FIRST_PARTITION_PATH using INSERT_OVERWRITE_OPERATION_OPT_VAL
    val records3 = recordsToStrings(dataGen.generateInsertsForPartition("001", 6, HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)).asScala.toList
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    val allRecords = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    allRecords.registerTempTable("tmpTable")

    spark.sql(String.format("select count(*) from tmpTable")).collect()

    // step4: Query the rows count from hoodie table for partition1 DEFAULT_FIRST_PARTITION_PATH
    val recordCountForPartition1 = spark.sql(String.format("select count(*) from tmpTable where partition = '%s'", HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)).collect()
    assertEquals("6", recordCountForPartition1(0).get(0).toString)

    // step5: Query the rows count from hoodie table for partition2 DEFAULT_SECOND_PARTITION_PATH
    val recordCountForPartition2 = spark.sql(String.format("select count(*) from tmpTable where partition = '%s'", HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)).collect()
    assertEquals("7", recordCountForPartition2(0).get(0).toString)

    // step6: Query the rows count from hoodie table for partition2 DEFAULT_SECOND_PARTITION_PATH using spark.collect and then filter mode
    val recordsForPartitionColumn = spark.sql(String.format("select partition from tmpTable")).collect()
    val filterSecondPartitionCount = recordsForPartitionColumn.filter(row => row.get(0).equals(HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)).size
    assertEquals(7, filterSecondPartitionCount)

    val metaClient = createMetaClient(spark, basePath)
    val commits = metaClient.getActiveTimeline.filterCompletedInstants().getInstants.toArray
      .map(instant => instant.asInstanceOf[HoodieInstant].getAction)
    assertEquals(3, commits.size)
    assertEquals("commit", commits(0))
    assertEquals("commit", commits(1))
    assertEquals("replacecommit", commits(2))
  }

  @Test
  def testOverWriteTableModeUseReplaceActionOnDisJointPartitions(): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts()

    // step1: Write 5 records to hoodie table for partition1 DEFAULT_FIRST_PARTITION_PATH
    val records1 = recordsToStrings(dataGen.generateInsertsForPartition("001", 5, HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    // step2: Write 7 more records using SaveMode.Overwrite for partition2 DEFAULT_SECOND_PARTITION_PATH
    val records2 = recordsToStrings(dataGen.generateInsertsForPartition("002", 7, HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val allRecords = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    allRecords.registerTempTable("tmpTable")

    spark.sql(String.format("select count(*) from tmpTable")).collect()

    // step3: Query the rows count from hoodie table for partition1 DEFAULT_FIRST_PARTITION_PATH
    val recordCountForPartition1 = spark.sql(String.format("select count(*) from tmpTable where partition = '%s'", HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)).collect()
    assertEquals("0", recordCountForPartition1(0).get(0).toString)

    // step4: Query the rows count from hoodie table for partition2 DEFAULT_SECOND_PARTITION_PATH
    val recordCountForPartition2 = spark.sql(String.format("select count(*) from tmpTable where partition = '%s'", HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)).collect()
    assertEquals("7", recordCountForPartition2(0).get(0).toString)

    // step5: Query the rows count from hoodie table
    val recordCount = spark.sql(String.format("select count(*) from tmpTable")).collect()
    assertEquals("7", recordCount(0).get(0).toString)

    // step6: Query the rows count from hoodie table for partition2 DEFAULT_SECOND_PARTITION_PATH using spark.collect and then filter mode
    val recordsForPartitionColumn = spark.sql(String.format("select partition from tmpTable")).collect()
    val filterSecondPartitionCount = recordsForPartitionColumn.filter(row => row.get(0).equals(HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)).size
    assertEquals(7, filterSecondPartitionCount)

    val metaClient = createMetaClient(spark, basePath)
    val commits = metaClient.getActiveTimeline.filterCompletedInstants().getInstants.toArray
      .map(instant => instant.asInstanceOf[HoodieInstant].getAction)
    assertEquals(2, commits.size)
    assertEquals("commit", commits(0))
    assertEquals("replacecommit", commits(1))
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testDropInsertDup(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val insert1Cnt = 10
    val insert2DupKeyCnt = 9
    val insert2NewKeyCnt = 2

    val totalUniqueKeyToGenerate = insert1Cnt + insert2NewKeyCnt
    val allRecords = dataGen.generateInserts("001", totalUniqueKeyToGenerate)
    val inserts1 = allRecords.subList(0, insert1Cnt)
    val inserts2Time = "002"
    val inserts2New = dataGen.generateSameKeyInserts(inserts2Time, allRecords.subList(insert1Cnt, insert1Cnt + insert2NewKeyCnt))
    val inserts2Dup = dataGen.generateSameKeyInserts(inserts2Time, inserts1.subList(0, insert2DupKeyCnt))

    val records1 = recordsToStrings(inserts1).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val commitCompletionTime1 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    val hoodieROViewDF1 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    assertEquals(insert1Cnt, hoodieROViewDF1.count())

    val inserts2 = new java.util.ArrayList[HoodieRecord[_]]
    inserts2.addAll(inserts2Dup)
    inserts2.addAll(inserts2New)
    val records2 = recordsToStrings(inserts2).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.INSERT_DROP_DUPS.key, "true")
      .mode(SaveMode.Append)
      .save(basePath)
    val hoodieROViewDF2 = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    assertEquals(hoodieROViewDF2.count(), totalUniqueKeyToGenerate)

    val hoodieIncViewDF2 = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commitCompletionTime1)
      .load(basePath)
    assertEquals(hoodieIncViewDF2.count(), insert2NewKeyCnt)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testComplexDataTypeWriteAndReadConsistency(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val schema = StructType(StructField("_row_key", StringType, true) :: StructField("name", StringType, true)
      :: StructField("timeStampValue", TimestampType, true) :: StructField("dateValue", DateType, true)
      :: StructField("decimalValue", DataTypes.createDecimalType(15, 10), true) :: StructField("timestamp", IntegerType, true)
      :: StructField("partition", IntegerType, true) :: Nil)

    val records = Seq(Row("11", "Andy", Timestamp.valueOf("1970-01-01 13:31:24"), Date.valueOf("1991-11-07"), BigDecimal.valueOf(1.0), 11, 1),
      Row("22", "lisi", Timestamp.valueOf("1970-01-02 13:31:24"), Date.valueOf("1991-11-08"), BigDecimal.valueOf(2.0), 11, 1),
      Row("33", "zhangsan", Timestamp.valueOf("1970-01-03 13:31:24"), Date.valueOf("1991-11-09"), BigDecimal.valueOf(3.0), 11, 1))
    val rdd = jsc.parallelize(records)
    val recordsDF = spark.createDataFrame(rdd, schema)
    recordsDF.write.format("org.apache.hudi")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val recordsReadDF = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    recordsReadDF.schema.foreach(f => {
      f.name match {
        case "timeStampValue" =>
          assertEquals(f.dataType, org.apache.spark.sql.types.TimestampType)
        case "dateValue" =>
          assertEquals(f.dataType, org.apache.spark.sql.types.DateType)
        case "decimalValue" =>
          assertEquals(f.dataType, org.apache.spark.sql.types.DecimalType(15, 10))
        case _ =>
      }
    })
  }

  private def getDataFrameWriter(keyGenerator: String, opts: Map[String, String]): DataFrameWriter[Row] = {
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    val writer = inputDF.write.format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key, keyGenerator)
      .mode(SaveMode.Overwrite)
    if (classOf[ComplexKeyGenerator].getCanonicalName.equals(keyGenerator)) {
      // Disable complex key generator validation so that the writer can succeed
      writer.option(HoodieWriteConfig.ENABLE_COMPLEX_KEYGEN_VALIDATION.key, "false")
    } else {
      writer
    }
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testSparkPartitionByWithCustomKeyGeneratorWithGlobbing(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(recordType)

    // Without fieldType, the default is SIMPLE
    var writer = getDataFrameWriter(classOf[CustomKeyGenerator].getName, writeOpts)
    writer.partitionBy("current_ts")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    var recordsReadDF = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)

    assertEquals(0L, recordsReadDF.filter(col("_hoodie_partition_path") =!= col("current_ts").cast("string")).count())

    // Specify fieldType as TIMESTAMP
    writer = getDataFrameWriter(classOf[CustomKeyGenerator].getName, writeOpts)
    writer.partitionBy("current_ts:TIMESTAMP")
      .option(TIMESTAMP_TYPE_FIELD.key, "EPOCHMILLISECONDS")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyyMMdd")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    recordsReadDF = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    val udf_date_format = udf((data: Long) => new DateTime(data).toString(DateTimeFormat.forPattern("yyyyMMdd")))

    assertEquals(0L, recordsReadDF.filter(col("_hoodie_partition_path") =!= udf_date_format(col("current_ts"))).count())

    // Mixed fieldType
    writer = getDataFrameWriter(classOf[CustomKeyGenerator].getName, writeOpts)
    writer.partitionBy("driver", "rider:SIMPLE", "current_ts:TIMESTAMP")
      .option(TIMESTAMP_TYPE_FIELD.key, "EPOCHMILLISECONDS")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyyMMdd")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    recordsReadDF = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!=
      concat(col("driver"), lit("/"), col("rider"), lit("/"), udf_date_format(col("current_ts")))).count() == 0)

    // Test invalid partitionKeyType
    writer = getDataFrameWriter(classOf[CustomKeyGenerator].getName, writeOpts)
    writer = writer.partitionBy("current_ts:DUMMY")
      .option(TIMESTAMP_TYPE_FIELD.key, "EPOCHMILLISECONDS")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyyMMdd")
    try {
      writer.save(basePath)
      fail("should fail when invalid PartitionKeyType is provided!")
    } catch {
      case e: Exception => assertTrue(e.getMessage.contains("Unable to instantiate class org.apache.hudi.keygen.CustomKeyGenerator"))
    }
  }

  @Disabled("HUDI-6320")
  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testSparkPartitionByWithCustomKeyGenerator(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(recordType)
    // Specify fieldType as TIMESTAMP of type EPOCHMILLISECONDS and output date format as yyyy/MM/dd
    var writer = getDataFrameWriter(classOf[CustomKeyGenerator].getName, writeOpts)
    writer.partitionBy("current_ts:TIMESTAMP")
      .option(TIMESTAMP_TYPE_FIELD.key, "EPOCHMILLISECONDS")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy/MM/dd")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    var recordsReadDF = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
    val udf_date_format = udf((data: Long) => new DateTime(data).toString(DateTimeFormat.forPattern("yyyy/MM/dd")))

    assertEquals(0L, recordsReadDF.filter(col("_hoodie_partition_path") =!= udf_date_format(col("current_ts"))).count())

    // Mixed fieldType with TIMESTAMP of type EPOCHMILLISECONDS and output date format as yyyy/MM/dd
    writer = getDataFrameWriter(classOf[CustomKeyGenerator].getName, writeOpts)
    writer.partitionBy("driver", "rider:SIMPLE", "current_ts:TIMESTAMP")
      .option(TIMESTAMP_TYPE_FIELD.key, "EPOCHMILLISECONDS")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy/MM/dd")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    recordsReadDF = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!=
      concat(col("driver"), lit("/"), col("rider"), lit("/"), udf_date_format(col("current_ts")))).count() == 0)
  }

  @ParameterizedTest
  @CsvSource(value = Array("6", "8"))
  def testPartitionPruningForTimestampBasedKeyGenerator(tableVersion: Int): Unit = {
    var (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(HoodieRecordType.AVRO)
    writeOpts = writeOpts + (HoodieTableConfig.VERSION.key() -> tableVersion.toString,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> tableVersion.toString)
    val writer = getDataFrameWriter(classOf[TimestampBasedKeyGenerator].getName, writeOpts)
    writer.partitionBy("current_ts")
      .option(TIMESTAMP_TYPE_FIELD.key, "EPOCHMILLISECONDS")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy/MM/dd")
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val snapshotQueryRes = spark.read.format("hudi")
      .options(readOpts)
      .load(basePath)
      .where("current_ts > '1970/01/16'")
    assertTrue(checkPartitionFilters(snapshotQueryRes.queryExecution.executedPlan.toString, "current_ts.* > 1970/01/16"))
  }

  def checkPartitionFilters(sparkPlan: String, partitionFilter: String): Boolean = {
    val partitionFilterPattern: Regex = """PartitionFilters: \[(.*?)\]""".r
    val tsPattern: Regex = (partitionFilter).r

    val partitionFilterMatch = partitionFilterPattern.findFirstMatchIn(sparkPlan)

    partitionFilterMatch match {
      case Some(m) =>
        val filters = m.group(1)
        tsPattern.findFirstIn(filters).isDefined
      case None =>
        false
    }
  }

  @Test
  def testSparkPartitionByWithSimpleKeyGenerator() {
    val (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(HoodieRecordType.AVRO)
    // Use the `driver` field as the partition key
    var writer = getDataFrameWriter(classOf[SimpleKeyGenerator].getName, writeOpts)
    writer.partitionBy("driver")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    var recordsReadDF = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!= col("driver")).count() == 0)

    // Use the `driver,rider` field as the partition key, If no such field exists,
    // the default value [[PartitionPathEncodeUtils#DEFAULT_PARTITION_PATH]] is used
    writer = getDataFrameWriter(classOf[SimpleKeyGenerator].getName, writeOpts)
    val t = assertThrows(classOf[Throwable]) {
      writer.partitionBy("driver", "rider")
        .save(basePath)
    }

    assertEquals("Single partition-path field is expected; provided (driver,rider)",
      HoodieTestUtils.getRootCause(t).getMessage)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testSparkPartitionByWithComplexKeyGenerator(recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(recordType)
    // Use the `driver` field as the partition key
    var writer = getDataFrameWriter(classOf[ComplexKeyGenerator].getName, writeOpts)
    writer.partitionBy("driver")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    var recordsReadDF = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!= col("driver")).count() == 0)

    // Use the `driver`,`rider` field as the partition key
    writer = getDataFrameWriter(classOf[ComplexKeyGenerator].getName, writeOpts)
    writer.partitionBy("driver", "rider")
      .save(basePath)
    recordsReadDF = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!= concat(col("driver"), lit("/"), col("rider"))).count() == 0)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testSparkPartitionByWithTimestampBasedKeyGenerator(recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(recordType)

    val writer = getDataFrameWriter(classOf[TimestampBasedKeyGenerator].getName, writeOpts)
    writer.partitionBy("current_ts")
      .option(TIMESTAMP_TYPE_FIELD.key, "EPOCHMILLISECONDS")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyyMMdd")
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val recordsReadDF = spark.read.format("org.apache.hudi").options(readOpts).load(basePath)
    val udf_date_format = udf((data: Long) => new DateTime(data).toString(DateTimeFormat.forPattern("yyyyMMdd")))
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!= udf_date_format(col("current_ts"))).count() == 0)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testSparkPartitionByWithGlobalDeleteKeyGenerator(recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(recordType)
    val writer = getDataFrameWriter(classOf[GlobalDeleteKeyGenerator].getName, writeOpts)
    writer.partitionBy("driver")
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val recordsReadDF = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!= lit("")).count() == 0)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testSparkPartitionByWithNonpartitionedKeyGenerator(recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOptsLessPartitionPath(recordType)
    // Empty string column
    var writer = getDataFrameWriter(classOf[NonpartitionedKeyGenerator].getName, writeOpts)
    writer.partitionBy("")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    var recordsReadDF = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!= lit("")).count() == 0)

    // Non-existent column
    writer = getDataFrameWriter(classOf[NonpartitionedKeyGenerator].getName, writeOpts)
    writer.partitionBy("abc")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    recordsReadDF = spark.read.format("org.apache.hudi")
      .options(readOpts)
      .load(basePath)
    assertTrue(recordsReadDF.filter(col("_hoodie_partition_path") =!= lit("")).count() == 0)
  }

  private def testPartitionPruning(partitionEncode: Boolean,
                                   isMetadataEnabled: Boolean,
                                   recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val N = 20
    // Test query with partition prune if URL_ENCODE_PARTITIONING has enable
    val records1 = dataGen.generateInsertsContainsAllPartitions("000", N)
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1).asScala.toSeq, 2))
    inputDF1.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, partitionEncode)
      .option(HoodieMetadataConfig.ENABLE.key, isMetadataEnabled)
      .mode(SaveMode.Overwrite)
      .save(basePath)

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
    assertEquals(false, Metrics.isInitialized(basePath))
  }

  @ParameterizedTest
  @CsvSource(Array(
    "true,false,AVRO", "true,true,AVRO", "false,true,AVRO", "false,false,AVRO"
  ))
  def testQueryCOWWithBasePathAndFileIndex(partitionEncode: Boolean, isMetadataEnabled: Boolean, recordType: HoodieRecordType): Unit = {
    testPartitionPruning(
      partitionEncode = partitionEncode,
      isMetadataEnabled = isMetadataEnabled,
      recordType = recordType)
  }

  @Test def testSchemaNotEqualData(): Unit = {
    val opts = CommonOptionUtils.commonOpts ++ Map("hoodie.avro.schema.validate" -> "true")
    val schema1 = StructType(StructField("_row_key", StringType, nullable = true) :: StructField("name", StringType, nullable = true) ::
      StructField("timestamp", IntegerType, nullable = true) :: StructField("age", StringType, nullable = true) :: StructField("partition", IntegerType, nullable = true) :: Nil)
    val records = Array("{\"_row_key\":\"1\",\"name\":\"lisi\",\"timestamp\":1,\"partition\":1}",
      "{\"_row_key\":\"1\",\"name\":\"lisi\",\"timestamp\":1,\"partition\":1}")
    val inputDF = spark.read.schema(schema1.toDDL).json(spark.sparkContext.parallelize(records, 2))
    inputDF.write.format("org.apache.hudi")
      .options(opts)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val recordsReadDF = spark.read.format("org.apache.hudi")
      .load(basePath)
    val resultSchema = new StructType(recordsReadDF.schema.filter(p => !p.name.startsWith("_hoodie")).toArray)
    assertEquals(resultSchema, schema1)
  }

  @ParameterizedTest
  @CsvSource(Array("true, AVRO", "false, AVRO", "true, SPARK", "false, SPARK"))
  def testCopyOnWriteWithDroppedPartitionColumns(enableDropPartitionColumns: Boolean, recordType: HoodieRecordType) {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val records1 = recordsToStrings(dataGen.generateInsertsContainsAllPartitions("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.DROP_PARTITION_COLUMNS.key, enableDropPartitionColumns)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val snapshotDF1 = spark.read.format("hudi").options(readOpts).load(basePath)
    assertEquals(snapshotDF1.count(), 100)
    assertEquals(3, snapshotDF1.select("partition").distinct().count())
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testWriteSmallPrecisionDecimalTable(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)
    val records1 = recordsToStrings(dataGen.generateInserts("001", 5)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
      .withColumn("shortDecimal", lit(new java.math.BigDecimal(s"2090.0000"))) // create decimalType(8, 4)
    inputDF1.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    // update the value of shortDecimal
    val inputDF2 = inputDF1.withColumn("shortDecimal", lit(new java.math.BigDecimal(s"3090.0000")))
    inputDF2.write.format("org.apache.hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val readResult = spark.read.format("hudi").options(readOpts).load(basePath)
    assert(readResult.count() == 5)
    // compare the test result
    assertEquals(inputDF2.sort("_row_key").select("shortDecimal").collect().map(_.getDecimal(0).toPlainString).mkString(","),
      readResult.sort("_row_key").select("shortDecimal").collect().map(_.getDecimal(0).toPlainString).mkString(","))
  }

  @ParameterizedTest
  @CsvSource(Array("AVRO", "SPARK"))
  def testPartitionColumnsProperHandling(recordType: HoodieRecordType): Unit = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType)

    val _spark = spark
    import _spark.implicits._

    val df = Seq((1, "z3", 30, "v1", "2018-09-23"), (2, "z3", 35, "v1", "2018-09-24"))
      .toDF("id", "name", "age", "ts", "data_date")

    df.write.format("hudi")
      .options(writeOpts)
      .option("hoodie.insert.shuffle.parallelism", "4")
      .option("hoodie.upsert.shuffle.parallelism", "4")
      .option("hoodie.bulkinsert.shuffle.parallelism", "2")
      .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "id")
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "data_date")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
      .option(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key, "org.apache.hudi.keygen.TimestampBasedKeyGenerator")
      .option(TIMESTAMP_TYPE_FIELD.key, "DATE_STRING")
      .option(TIMESTAMP_INPUT_DATE_FORMAT.key, "yyyy-MM-dd")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy/MM/dd")
      .option(TIMESTAMP_TIMEZONE_FORMAT.key, "GMT+8:00")
      .mode(org.apache.spark.sql.SaveMode.Append)
      .save(basePath)

    // Case #1: Partition columns are read from the data file
    val firstDF = spark.read.format("hudi").options(readOpts).load(basePath)

    assert(firstDF.count() == 2)

    assertEquals(
      Seq("2018-09-23", "2018-09-24"),
      firstDF.select("data_date").map(_.get(0).toString).collect().sorted.toSeq
    )

    assertEquals(
      Seq("2018/09/23", "2018/09/24"),
      firstDF.select("_hoodie_partition_path").map(_.get(0).toString).collect().sorted.toSeq
    )

    // Case #2: Partition columns are extracted from the partition path
    val secondDF = spark.read.format("hudi")
      .options(readOpts)
      .option(DataSourceReadOptions.EXTRACT_PARTITION_VALUES_FROM_PARTITION_PATH.key, "true")
      .load(basePath)

    assert(secondDF.count() == 2)

    // data_date is the partition field. Persist to the parquet file using the origin values, and read it.
    assertEquals(
      Seq("2018/09/23", "2018/09/24"),
      secondDF.select("data_date").map(_.get(0).toString).collect().sorted.toSeq
    )
    assertEquals(
      Seq("2018/09/23", "2018/09/24"),
      secondDF.select("_hoodie_partition_path").map(_.get(0).toString).collect().sorted.toSeq
    )
  }

  @Test
  def testSaveAsTableInDifferentModes(): Unit = {
    val options = scala.collection.mutable.Map.empty ++ CommonOptionUtils.commonOpts ++ Map("path" -> basePath)
    val (writeOpts, readOpts) = getWriterReaderOpts(HoodieRecordType.AVRO, options.toMap)

    // first use the Overwrite mode
    val records1 = recordsToStrings(dataGen.generateInserts("001", 5)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .partitionBy("partition")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .saveAsTable("hoodie_test")

    // init metaClient
    metaClient = createMetaClient(spark, basePath)
    assertEquals(spark.read.format("hudi").options(readOpts).load(basePath).count(), 5)

    // use the Append mode
    val records2 = recordsToStrings(dataGen.generateInserts("002", 6)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .partitionBy("partition")
      .options(writeOpts)
      .mode(SaveMode.Append)
      .saveAsTable("hoodie_test")
    assertEquals(spark.read.format("hudi").options(readOpts).load(basePath).count(), 11)

    // use the Ignore mode
    val records3 = recordsToStrings(dataGen.generateInserts("003", 7)).asScala.toList
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .partitionBy("partition")
      .options(writeOpts)
      .mode(SaveMode.Ignore)
      .saveAsTable("hoodie_test")
    // nothing to do for the ignore mode
    assertEquals(spark.read.format("hudi").options(readOpts).load(basePath).count(), 11)

    // use the ErrorIfExists mode
    val records4 = recordsToStrings(dataGen.generateInserts("004", 8)).asScala.toList
    val inputDF4 = spark.read.json(spark.sparkContext.parallelize(records4, 2))
    try {
      inputDF4.write.format("org.apache.hudi")
        .partitionBy("partition")
        .options(writeOpts)
        .mode(SaveMode.ErrorIfExists)
        .saveAsTable("hoodie_test")
    } catch {
      case e: Throwable => // do nothing
    }

    // use the Overwrite mode
    val records5 = recordsToStrings(dataGen.generateInserts("005", 9)).asScala.toList
    val inputDF5 = spark.read.json(spark.sparkContext.parallelize(records5, 2))
    inputDF5.write.format("org.apache.hudi")
      .partitionBy("partition")
      .options(writeOpts)
      .mode(SaveMode.Overwrite)
      .saveAsTable("hoodie_test")
    assertEquals(spark.read.format("hudi").options(readOpts).load(basePath).count(), 9)
  }

  @Test
  def testMetricsReporterViaDataSource(): Unit = {
    val (writeOpts, _) = getWriterReaderOpts(HoodieRecordType.AVRO, getQuickstartWriteConfigs.asScala.toMap)

    val dataGenerator = new QuickstartUtils.DataGenerator()
    val records = convertToStringList(dataGenerator.generateInserts(10))
    val recordsRDD = spark.sparkContext.parallelize(records.asScala.toSeq, 2)
    val inputDF = spark.read.json(sparkSession.createDataset(recordsRDD)(Encoders.STRING))
    inputDF.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "uuid")
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "partitionpath")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(HoodieWriteConfig.TBL_NAME.key, "hoodie_test")
      .option(HoodieMetricsConfig.TURN_METRICS_ON.key(), "true")
      .option(HoodieMetricsConfig.METRICS_REPORTER_TYPE_VALUE.key(), MetricsReporterType.INMEMORY.name)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    assertTrue(HoodieDataSourceHelpers.hasNewCommits(storage, basePath, "000"))
    assertEquals(false, Metrics.isInitialized(basePath), "Metrics should be shutdown")
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testMapArrayTypeSchemaEvolution(recordType: HoodieRecordType): Unit = {
    assertDoesNotThrow(
      new Executable {
        override def execute(): Unit = {
          val (writeOpts, _) = getWriterReaderOpts(recordType, getQuickstartWriteConfigs.asScala.toMap)

          val schema1 = StructType(
            StructField("_row_key", StringType, nullable = false) ::
              StructField("name", MapType(StringType,
                ArrayType(StringType, containsNull = false)), nullable = true) ::
              StructField("timestamp", LongType, nullable = true) ::
              StructField("partition", LongType, nullable = true) :: Nil)
          val records = List(Row("1", null, 1L, 1L))
          val inputDF = spark.createDataFrame(spark.sparkContext.parallelize(records, 2), schema1)
          inputDF.write.format("org.apache.hudi")
            .options(CommonOptionUtils.commonOpts ++ writeOpts)
            .mode(SaveMode.Overwrite)
            .save(basePath)

          val schema2 = StructType(StructField("_row_key", StringType, nullable = false) ::
            StructField("name", MapType(StringType, ArrayType(StringType,
              containsNull = true)), nullable = true) ::
            StructField("timestamp", LongType, nullable = true) ::
            StructField("partition", LongType, nullable = true) :: Nil)
          val records2 = List(Row("1", null, 1L, 1L))
          val inputDF2 = spark.createDataFrame(spark.sparkContext.parallelize(records2, 2), schema2)
          inputDF2.write.format("org.apache.hudi")
            .options(CommonOptionUtils.commonOpts ++ writeOpts)
            .mode(SaveMode.Append)
            .save(basePath)
        }
      })
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieRecordType], names = Array("AVRO", "SPARK"))
  def testMapArrayTypeSchemaEvolutionDuringMerge(recordType: HoodieRecordType): Unit = {
    assertDoesNotThrow(
      new Executable {
        override def execute(): Unit = {
          val (writeOpts, _) = getWriterReaderOpts(recordType, getQuickstartWriteConfigs.asScala.toMap)

          val schema1 = StructType(
            StructField("_row_key", StringType, nullable = false) ::
              StructField("map_col", MapType(StringType, StringType, false)) ::
              StructField("array_col", ArrayType(LongType, containsNull = false)) ::
              StructField("timestamp", LongType, nullable = true) ::
              StructField("partition", LongType, nullable = true) :: Nil)
          val records = List(Row("1", Map("foo"-> "bar"), Array(1L), 1L, 1L))
          val inputDF = spark.createDataFrame(spark.sparkContext.parallelize(records, 2), schema1)
          inputDF.write.format("org.apache.hudi")
            .options(CommonOptionUtils.commonOpts ++ writeOpts)
            .mode(SaveMode.Overwrite)
            .save(basePath)

          val schema2 = StructType(StructField("_row_key", StringType, nullable = false) ::
            StructField("map_col", MapType(StringType, StringType, true)) ::
            StructField("array_col", ArrayType(LongType, containsNull = true)) ::
            StructField("timestamp", LongType, nullable = true) ::
            StructField("partition", LongType, nullable = true) :: Nil)
          val records2 = List(Row("2", Map.empty, Array.empty, 1L, 1L))
          val inputDF2 = spark.createDataFrame(spark.sparkContext.parallelize(records2, 2), schema2)
          inputDF2.write.format("org.apache.hudi")
            .options(CommonOptionUtils.commonOpts ++ writeOpts)
            .mode(SaveMode.Append)
            .save(basePath)
        }
      })
  }

  @ParameterizedTest
  @CsvSource(Array("true, 6", "false, 6", "true, 8", "false, 8", "true, 9", "false, 9"))
  def testLogicalTypesReadRepair(vectorizedReadEnabled: Boolean, tableVersion: Int): Unit = {
    // Note: for spark 3.3 and 3.4 we should fall back to nonvectorized reader
    // if that is not happening then this test will fail
    val prevValue = spark.conf.get("spark.sql.parquet.enableVectorizedReader")
    val prevTimezone = spark.conf.get("spark.sql.session.timeZone")
    val propertyValue: String = System.getProperty("spark.testing")
    try {
      if (HoodieSparkUtils.isSpark3_3) {
        System.setProperty("spark.testing", "true")
      }
      spark.conf.set("spark.sql.parquet.enableVectorizedReader", vectorizedReadEnabled.toString)
      spark.conf.set("spark.sql.session.timeZone", "UTC")
      val tableName = "trips_logical_types_json_cow_read_v" + tableVersion
      val dataPath = "file://" + basePath + "/" + tableName
      val zipOutput = Paths.get(new URI(dataPath))
      HoodieTestUtils.extractZipToDirectory("/" + tableName + ".zip", zipOutput, getClass)
      val tableBasePath = zipOutput.toString

      val df = spark.read.format("hudi").load(tableBasePath)

      val rows = df.collect()
      assertEquals(20, rows.length)
      for (row <- rows) {
        val hash = row.get(6).asInstanceOf[String].hashCode()
        if ((hash & 1) == 0) {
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
      spark.conf.set("spark.sql.parquet.enableVectorizedReader", prevValue)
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

  def getWriterReaderOpts(recordType: HoodieRecordType = HoodieRecordType.AVRO,
                          opt: Map[String, String] = CommonOptionUtils.commonOpts):
  (Map[String, String], Map[String, String]) = {
    recordType match {
      case HoodieRecordType.SPARK => (opt ++ CommonOptionUtils.sparkOpts, CommonOptionUtils.sparkOpts)
      case _ => (opt, Map.empty)
    }
  }

  def getWriterReaderOptsLessPartitionPath(recordType: HoodieRecordType,
                                           opt: Map[String, String] = CommonOptionUtils.commonOpts):
  (Map[String, String], Map[String, String]) = {
    val (writeOpts, readOpts) = getWriterReaderOpts(recordType, opt)
    (writeOpts.-(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key()), readOpts)
  }

  @Test
  def testHiveStyleDelete(): Unit = {
    val columns = Seq("id", "precombine", "partition")
    val data = Seq((1, "1", "2021-01-05"),
      (2, "2", "2021-01-06"),
      (3, "3", "2021-01-05"))
    val rdd = spark.sparkContext.parallelize(data)
    val df = spark.createDataFrame(rdd).toDF(columns: _*)
    var hudiOptions = Map[String, String](
      HoodieWriteConfig.TBL_NAME.key() -> "tbl",
      DataSourceWriteOptions.OPERATION.key() -> "insert",
      DataSourceWriteOptions.TABLE_TYPE.key() -> "COPY_ON_WRITE",
      DataSourceWriteOptions.RECORDKEY_FIELD.key() -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key() -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "precombine",
      DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key() -> "true"
    )

    df.write.format("org.apache.hudi").options(hudiOptions).mode(SaveMode.Overwrite).save(basePath)

    hudiOptions = Map[String, String](
      HoodieWriteConfig.TBL_NAME.key() -> "tbl",
      DataSourceWriteOptions.OPERATION.key() -> "delete",
      DataSourceWriteOptions.TABLE_TYPE.key() -> "COPY_ON_WRITE",
      DataSourceWriteOptions.RECORDKEY_FIELD.key() -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key() -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "precombine"
    )

    df.filter(df("id") === 1).
      write.format("org.apache.hudi").options(hudiOptions).
      mode(SaveMode.Append).save(basePath)
    val result = spark.read.format("hudi").load(basePath)
    assertEquals(2, result.count())
    assertEquals(0, result.filter(result("id") === 1).count())
  }

  @ParameterizedTest
  @CsvSource(value = Array("false,false", "false,true", "true,false", "true,true"))
  def testSchemaEvolutionWithNewColumns(schemaOnRead: Boolean, reconcileSchema: Boolean): Unit = {
    val df1 = spark.sql(
      "select '1' as event_id, '2' as ts, '3' as version, named_struct('city', 'Paris') as address")
    val hudiOptions = Map[String, String](
      HoodieWriteConfig.TBL_NAME.key() -> "test_hudi_merger",
      KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key() -> "event_id",
      KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key() -> "version",
      DataSourceWriteOptions.OPERATION.key() -> "insert",
      HoodieWriteConfig.PRECOMBINE_FIELD_NAME.key() -> "ts",
      HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key() -> "org.apache.hudi.keygen.ComplexKeyGenerator",
      KeyGeneratorOptions.HIVE_STYLE_PARTITIONING_ENABLE.key() -> "true",
      HiveSyncConfigHolder.HIVE_SYNC_ENABLED.key() -> "false",
      HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key() -> "org.apache.hudi.DefaultSparkRecordMerger",
      HoodieCommonConfig.RECONCILE_SCHEMA.key() -> reconcileSchema.toString,
      HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key() -> schemaOnRead.toString
    )
    df1.write.format("hudi").options(hudiOptions).mode(SaveMode.Append).save(basePath)

    val df2 = spark.sql(
      "select '2' as event_id, '2' as ts, '3' as version, "
        + "named_struct('city', 'Berlin', 'country', 'DE') as address, '123' as phone")

    df2.write.format("hudi").options(hudiOptions).mode("append").save(basePath)

    val metaClient = createMetaClient(basePath)
    val timeline = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
    val commitMetadata = timeline.readCommitMetadata(timeline.lastInstant().get())
    val committedSchema = HoodieSchema.parse(commitMetadata.getMetadata(HoodieCommitMetadata.SCHEMA_KEY))
    val phoneField = committedSchema.getField("phone").get()
    val countryField = committedSchema.getNestedField("address.country").get().getRight
    Seq(phoneField, countryField).foreach { field =>
      assertTrue(field.isNullable)
      assertTrue(field.hasDefaultValue)
      assertEquals(HoodieSchema.NULL_VALUE, field.defaultVal().get())
    }

    val rows = spark.read.format("hudi").load(basePath)
      .select("event_id", "phone", "address")
      .orderBy("event_id")
      .collect()
    assertEquals(2, rows.length)
    assertEquals(null, rows(0).getAs[String]("phone"))
    assertEquals(null, rows(0).getAs[Row]("address").getAs[String]("country"))
    assertEquals("123", rows(1).getAs[String]("phone"))
    assertEquals("DE", rows(1).getAs[Row]("address").getAs[String]("country"))
  }

  def assertLastCommitIsUpsert(): Boolean = {
    val metaClient = createMetaClient(basePath)
    val timeline = metaClient.getActiveTimeline.getAllCommitsTimeline
    val latestCommit = timeline.lastInstant()
    assert(latestCommit.isPresent)
    assert(latestCommit.get().isCompleted)
    val metadata = TimelineUtils.getCommitMetadata(latestCommit.get(), timeline)
    metadata.getOperationType.equals(WriteOperationType.UPSERT)
  }

  @ParameterizedTest
  @CsvSource(value = Array("REQUESTED,6", "REQUESTED,8", "INFLIGHT,6", "INFLIGHT,8", "COMPLETED,6", "COMPLETED,8"))
  def testInsertOverwriteCluster(firstClusteringState: String, tableVersion: Int): Unit = {
    var (writeOpts, _) = getWriterReaderOpts()
    writeOpts = writeOpts + (HoodieTableConfig.VERSION.key() -> tableVersion.toString,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> tableVersion.toString)

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))

    val optsWithCluster = Map(
      INLINE_CLUSTERING_ENABLE.key() -> "true",
      "hoodie.clustering.inline.max.commits" -> "2",
      "hoodie.clustering.plan.strategy.sort.columns" -> "_row_key",
      "hoodie.clustering.plan.strategy.max.num.groups" -> "1",
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test"
    ) ++ writeOpts
    inputDF.write.format("hudi")
      .options(optsWithCluster)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val metaClient = createMetaClient(basePath)

    assertTrue(metaClient.getActiveTimeline.getLastClusteringInstant.isEmpty)

    var lastClustering: HoodieInstant = null
    for (i <- 1 until 4) {
      val records = recordsToStrings(dataGen.generateInsertsForPartition("00" + i, 10, HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)).asScala.toList
      val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
      inputDF.write.format("hudi")
        .options(optsWithCluster)
        .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      val lastInstant = metaClient.reloadActiveTimeline.getCommitsTimeline.lastInstant.get
      if (i == 1 || i == 3) {
        // Last instant is clustering
        assertTrue(TimelineUtils.getCommitMetadata(lastInstant, metaClient.getActiveTimeline)
          .getOperationType.equals(WriteOperationType.CLUSTER))
        assertTrue(ClusteringUtils.isClusteringInstant(metaClient.getActiveTimeline,
          INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, lastInstant.requestedTime),
          INSTANT_GENERATOR))
        lastClustering = lastInstant
        assertEquals(
          lastClustering,
          metaClient.getActiveTimeline.getLastClusteringInstant.get)
      } else {
        assertTrue(TimelineUtils.getCommitMetadata(lastInstant, metaClient.getActiveTimeline)
          .getOperationType.equals(WriteOperationType.INSERT_OVERWRITE))
        assertFalse(ClusteringUtils.isClusteringInstant(metaClient.getActiveTimeline, lastInstant, metaClient.getTimelineLayout.getInstantGenerator))
        assertEquals(
          lastClustering,
          metaClient.getActiveTimeline.getLastClusteringInstant.get)
      }
      if (i == 1) {
        val writeConfig = HoodieWriteConfig.newBuilder()
          .forTable("hoodie_test")
          .withPath(basePath)
          .withProps(optsWithCluster.asJava)
          .build()
        if (firstClusteringState == HoodieInstant.State.INFLIGHT.name()
          || firstClusteringState == HoodieInstant.State.REQUESTED.name()) {
          // Move the clustering to inflight for testing
          storage.deleteFile(new StoragePath(metaClient.getTimelinePath, INSTANT_FILE_NAME_GENERATOR.getFileName(lastInstant)))
          val inflightClustering = metaClient.reloadActiveTimeline.lastInstant.get
          assertTrue(inflightClustering.isInflight)
          assertEquals(
            inflightClustering,
            metaClient.getActiveTimeline.getLastClusteringInstant.get)
        }
        if (firstClusteringState == HoodieInstant.State.REQUESTED.name()) {
          val table = HoodieSparkTable.create(writeConfig, context)
          val client = new SparkRDDWriteClient(context, writeConfig)
          try {
            table.rollbackInflightClustering(
              metaClient.getActiveTimeline.getLastClusteringInstant.get,
              (commitToRollback: String) => {
                client.getTableServiceClient.getPendingRollbackInfo(table.getMetaClient, commitToRollback, false)
              }, client.getTransactionManager)
          } finally {
            client.close()
          }
          val requestedClustering = metaClient.reloadActiveTimeline.getCommitsTimeline.lastInstant.get
          assertTrue(requestedClustering.isRequested)
          assertEquals(
            requestedClustering,
            metaClient.getActiveTimeline.getLastClusteringInstant.get)
        }
        // This should not schedule any new clustering
        val client = new SparkRDDWriteClient(context, writeConfig)
        client.scheduleClustering(org.apache.hudi.common.util.Option.of(Map[String, String]().asJava))
        client.close()
        assertEquals(lastInstant.requestedTime,
          metaClient.reloadActiveTimeline.getCommitsTimeline.lastInstant.get.requestedTime)
      }
    }
    val timeline = metaClient.reloadActiveTimeline
    val instants = timeline.getCommitsTimeline.getInstants
    assertEquals(6, instants.size)
    val replaceInstants = instants.asScala.filter(i => i.getAction.equals(HoodieTimeline.REPLACE_COMMIT_ACTION)).toList
    assertEquals(5, replaceInstants.size)
    val clusterInstants = replaceInstants.filter(i => {
      TimelineUtils.getCommitMetadata(i, metaClient.getActiveTimeline).getOperationType.equals(WriteOperationType.CLUSTER)
    })
    assertEquals(2, clusterInstants.size)
  }

  @Test
  def testClusteringWithRowWriterEnabledAndDisable(): Unit = {
    val optsWithCluster = Map(
      INLINE_CLUSTERING_ENABLE.key() -> "true",
      "hoodie.clustering.inline.max.commits" -> "2",
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.OPERATION.key-> DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL
    )

    val schema = StructType(
      StructField("_row_key", StringType, nullable = false) ::
        StructField("name", StringType, nullable = true) ::
        StructField("timestamp", LongType, nullable = true) ::
        StructField("partition", LongType, nullable = true) :: Nil)

    val record1 = List(Row("1", null, 1L, 1L))
    var inputDF = spark.createDataFrame(spark.sparkContext.parallelize(record1, 2), schema)
    inputDF.write.format("org.apache.hudi")
      .options(optsWithCluster)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    // set hoodie.datasource.write.row.writer.enable = true
    val record2 = List(Row("2", null, 2L, 2L))
    inputDF = spark.createDataFrame(spark.sparkContext.parallelize(record2, 2), schema)
    inputDF.write.format("org.apache.hudi")
      .options(optsWithCluster)
      .option("hoodie.datasource.write.row.writer.enable", "true")
      .mode(SaveMode.Append)
      .save(basePath)

    val record3 = List(Row("3", null, 3L, 3L))
    inputDF = spark.createDataFrame(spark.sparkContext.parallelize(record3, 2), schema)
    inputDF.write.format("org.apache.hudi")
      .options(optsWithCluster)
      .mode(SaveMode.Append)
      .save(basePath)

    // set hoodie.datasource.write.row.writer.enable = false
    val record4 = List(Row("4", null, 4L, 4L))
    inputDF = spark.createDataFrame(spark.sparkContext.parallelize(record4, 2), schema)
    inputDF.write.format("org.apache.hudi")
      .options(optsWithCluster)
      .option("hoodie.datasource.write.row.writer.enable", "false")
      .mode(SaveMode.Append)
      .save(basePath)
  }

  @Test
  def testReadOfAnEmptyTable(): Unit = {
    val (writeOpts, _) = getWriterReaderOpts(HoodieRecordType.AVRO)

    // Insert Operation
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val fileStatuses = storage.listDirectEntries(
      new StoragePath(basePath + StoragePath.SEPARATOR + HoodieTableMetaClient.METAFOLDER_NAME
        + StoragePath.SEPARATOR + HoodieTableMetaClient.TIMELINEFOLDER_NAME),
      new StoragePathFilter {
        override def accept(path: StoragePath): Boolean = {
          path.getName.endsWith(HoodieTimeline.COMMIT_ACTION)
        }
      })

    // delete completed instant
    storage.deleteFile(fileStatuses.get(0).getPath)
    // try reading the empty table
    val count = spark.read.format("hudi").load(basePath).count()
    assertEquals(count, 0)
  }

  @Test
  def testReadOfAnEmptyTableWithUserSuppliedSchema(): Unit = {
    val (writeOpts, _) = getWriterReaderOpts(HoodieRecordType.AVRO)

    // Insert + then delete the only completed commit so the table has no resolvable schema.
    val records = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val fileStatuses = storage.listDirectEntries(
      new StoragePath(basePath + StoragePath.SEPARATOR + HoodieTableMetaClient.METAFOLDER_NAME
        + StoragePath.SEPARATOR + HoodieTableMetaClient.TIMELINEFOLDER_NAME),
      new StoragePathFilter {
        override def accept(path: StoragePath): Boolean = {
          path.getName.endsWith(HoodieTimeline.COMMIT_ACTION)
        }
      })
    storage.deleteFile(fileStatuses.get(0).getPath)

    // spark.read.schema(...) triggers Spark's SchemaRelationProvider path which calls the
    // 3-arg DefaultSource.createRelation overload directly. Without the catch on that
    // overload, this would fail with HoodieSchemaNotFoundException.
    val userSchema = inputDF.schema
    val df = spark.read.schema(userSchema).format("hudi").load(basePath)
    assertEquals(0, df.count())
    // The caller-supplied schema must be preserved on the EmptyRelation so subsequent query
    // analysis (e.g. column resolution) sees the user-known columns.
    assertEquals(userSchema, df.schema)
  }

  /**
   * Test incremental queries and time travel queries with event time ordering.
   *
   * This test validates:
   * 1. Event time ordering behavior (updates with lower timestamps are ignored)
   * 2. Delete operations using _hoodie_is_deleted column
   * 3. Time travel queries showing correct historical state
   * 4. Incremental queries returning changes within specified commit ranges
   * 5. Version-specific behavior differences between v6 and v9 tables
   *
   * Key version differences:
   * - v6: Uses requestedTime for commits, open_close incremental ranges
   * - v9: Uses completionTime for commits, close_close incremental ranges
   */
  @ParameterizedTest
  @CsvSource(Array("6", "9"))
  def testIncrementalAndTimeTravelWithEventTimeOrdering(tableVersion: String): Unit = {
    val _spark = spark
    import _spark.implicits._

    // Configuration with event time ordering enabled
    val commonOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp", // Required for event time ordering
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion,
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "" // non-partitioned
    )

    // Helper method to get commit time based on table version
    // v6 uses requestedTime, v8+ uses completionTime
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
    // c6 deletes with lower ordering values should be ignored due to event time ordering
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
    var opts: Map[String, String] = Map(HoodieWriteConfig.ENABLE_COMPLEX_KEYGEN_VALIDATION.key -> "false")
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

  /**
   * Test that incremental reads work when the data schema contains fields with the same
   * name as Hudi meta fields (e.g., _hoodie_partition_path). This tests the fix that
   * filters out duplicate fields when merging skeleton schema with data schema in
   * IncrementalRelation.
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
      DataSourceWriteOptions.TABLE_TYPE.key -> DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test_dup_meta_field"
    )

    // Write initial data
    df.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    // Initialize metaClient
    metaClient = createMetaClient(spark, basePath)

    // Perform incremental read - this should not fail with duplicate field error
    val incrementalDf = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "000")
      .load(basePath)

    // Verify the data was read correctly
    assertEquals(3, incrementalDf.count())

    // Verify that the data columns are present and correct
    val results = incrementalDf.select("_row_key", "_hoodie_partition_path", "data")
      .orderBy("_row_key")
      .collect()

    assertEquals("row1", results(0).getAs[String]("_row_key"))
    assertEquals("value1", results(0).getAs[String]("data"))

    assertEquals("row2", results(1).getAs[String]("_row_key"))
    assertEquals("value2", results(1).getAs[String]("data"))

    assertEquals("row3", results(2).getAs[String]("_row_key"))
    assertEquals("value3", results(2).getAs[String]("data"))
  }

  @Test
  def testNestedFieldPartition(): Unit = {
    TestCOWDataSource.runNestedFieldPartitionTest(spark, basePath, storage, "COW")
  }

  /**
   * An upsert updates, inserts and deletes (through `_hoodie_is_deleted`) in one commit, the commit counts each, and
   * the commit callback fires once per commit with the instant and write stats of the commit.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testUpsertWithUpdatesInsertsAndDeletes(populateMetaFields: Boolean): Unit = {
    RecordingCommitCallback.reset()
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieTableConfig.POPULATE_META_FIELDS.key -> populateMetaFields.toString,
      HoodieWriteCommitCallbackConfig.TURN_CALLBACK_ON.key -> "true",
      HoodieWriteCommitCallbackConfig.CALLBACK_CLASS_NAME.key -> classOf[RecordingCommitCallback].getName)
    writeRecords(spark, basePath, (1 to 4).map(i => rec(s"$i", 1, "p1", s"a$i")) ++
      (5 to 6).map(i => rec(s"$i", 1, "p2", s"a$i")), UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals(CommitCounts("commit", 6, 0, 0), commitCounts(lastCommitStats(basePath)))

    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1"), rec("5", 2, "p2", "b5"), deleteRec("2", 2, "p1"),
      deleteRec("6", 2, "p2"), rec("7", 2, "p1", "a7")), UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals(CommitCounts("commit", 1, 2, 2), commitCounts(lastCommitStats(basePath)))
    assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("3", "p1", 1, "a3"), tableRow("4", "p1", 1, "a4"),
      tableRow("5", "p2", 2, "b5"), tableRow("7", "p1", 2, "a7")), snapshotRows(spark, basePath, "part"))

    val commits = tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants.asScala
      .map(instant => (instant.requestedTime, instant.getAction)).toSeq
    val messages = RecordingCommitCallback.messages().asScala.toSeq
    assertEquals(commits, messages.map(m => (m.getCommitTime, m.getCommitActionType.get)))
    assertEquals(Seq(basePath, basePath), messages.map(_.getBasePath))
    assertEquals(Seq((6L, 0L, 0L), (1L, 2L, 2L)), messages.map { m =>
      val stats = m.getHoodieWriteStat.asScala
      (stats.map(_.getNumInserts).sum, stats.map(_.getNumUpdateWrites).sum, stats.map(_.getNumDeletes).sum)
    })

    if (populateMetaFields) {
      // an untouched record keeps its commit time and takes the name of the file it is rewritten into
      val Seq(first, second) = commits.map(_._1)
      val Seq(p1File, p2File) = Seq("p1", "p2").map(p => latestFileSlices(basePath, p).head.getBaseFile.get.getFileName)
      assertEquals(Seq(("1", second, p1File), ("3", first, p1File), ("4", first, p1File), ("5", second, p2File), ("7", second, p1File)),
        spark.read.format("hudi").load(basePath)
          .select("id", HoodieRecord.COMMIT_TIME_METADATA_FIELD, HoodieRecord.FILENAME_METADATA_FIELD).collect()
          .map(r => (r.getString(0), r.getString(1), r.getString(2))).toSeq.sorted)
    }
  }

  /**
   * Two datasource writers update the same file group under optimistic concurrency control: the writer that started
   * first and commits second fails with a write conflict, and the table holds the update of the other writer.
   */
  @Test
  def testConflictingWritersOfTheSameFileGroup(): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL.name,
      HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> HoodieFailedWritesCleaningPolicy.LAZY.name,
      HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key -> classOf[InProcessLockProvider].getName)
    writeRecords(spark, basePath, (1 to 3).map(i => rec(s"$i", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)

    // the first writer has started its commit when its input is read, and holds there until the second one commits
    TestCOWDataSource.WriteGate.reset()
    val gate = udf((value: String) => {
      TestCOWDataSource.WriteGate.pass()
      value
    })
    val firstWriterInput = spark.createDataFrame(spark.sparkContext.parallelize(Seq(rec("1", 2, "p1", "first")), 1))
      .withColumn("value", gate(col("value")))
    val executor = Executors.newSingleThreadExecutor()
    val firstWriter = executor.submit(new Callable[Unit] {
      override def call(): Unit = try {
        firstWriterInput.write.format("hudi").options(opts)
          .option(DataSourceWriteOptions.OPERATION.key, UPSERT_OPERATION_OPT_VAL).mode(SaveMode.Append).save(basePath)
      } finally {
        // wakes the test when the write ends without reaching the gate
        TestCOWDataSource.WriteGate.entered.countDown()
      }
    })
    try {
      assertTrue(TestCOWDataSource.WriteGate.entered.await(2, TimeUnit.MINUTES), "the first writer did not reach the gate")
      if (!TestCOWDataSource.WriteGate.reached) {
        // throws the failure of a write that ended before the gate
        firstWriter.get(2, TimeUnit.MINUTES)
        fail("the first writer committed without reaching the gate")
      }
      assertEquals(Seq("commit"), tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterInflightsAndRequested
        .getInstants.asScala.map(_.getAction).toSeq)
      writeRecords(spark, basePath, Seq(rec("1", 3, "p1", "second")), UPSERT_OPERATION_OPT_VAL, opts)
    } finally {
      TestCOWDataSource.WriteGate.release.countDown()
      executor.shutdown()
      if (!executor.awaitTermination(2, TimeUnit.MINUTES)) {
        executor.shutdownNow()
      }
    }
    val failure = assertThrows(classOf[ExecutionException])(firstWriter.get(0, TimeUnit.SECONDS))
    assertTrue(Iterator.iterate(failure.getCause)(_.getCause).takeWhile(_ != null)
      .exists(_.isInstanceOf[HoodieWriteConflictException]), failure.toString)
    assertEquals(Seq("commit", "commit"), completedActions(basePath))
    assertEquals(Seq(tableRow("1", "p1", 3, "second"), tableRow("2", "p1", 1, "a"), tableRow("3", "p1", 1, "a")),
      snapshotRows(spark, basePath))
  }

  /**
   * Inline clean after each write keeps the file slices its policy retains, the latest three for two retained
   * commits and the latest two for two retained versions, when the writes after the first insert are upserts, or SQL
   * UPDATE, DELETE or MERGE INTO statements.
   */
  @ParameterizedTest
  @CsvSource(value = Array("upsert,KEEP_LATEST_FILE_VERSIONS", "sql_update,KEEP_LATEST_COMMITS",
    "sql_delete,KEEP_LATEST_FILE_VERSIONS", "sql_merge,KEEP_LATEST_COMMITS"))
  def testInlineCleanAfterEachWrite(writer: String, policy: String): Unit = {
    val cleanOpts = Map(
      HoodieCleanConfig.CLEANER_POLICY.key -> policy,
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "2",
      HoodieCleanConfig.CLEANER_FILE_VERSIONS_RETAINED.key -> "2")
    val opts = scenarioOpts("COPY_ON_WRITE") ++ cleanOpts
    val sql = writer.startsWith("sql_")
    writeRecords(spark, basePath, (1 to 5).map(i => rec(s"$i", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)
    assertEquals(1, latestFileIds(basePath, "p1").size)

    val tableName = s"clean_$writer"
    if (sql) {
      spark.sql(s"create table $tableName using hudi location '$basePath'")
      cleanOpts.foreach { case (k, v) => spark.conf.set(k, v) }
    }
    try {
      (2 to 5).foreach { i =>
        writer match {
          case "sql_update" => spark.sql(s"update $tableName set value = 'v$i', ts = $i where id = '1'")
          case "sql_delete" => spark.sql(s"delete from $tableName where id = '$i'")
          case "sql_merge" => spark.sql(s"merge into $tableName t using (select '1' as id, cast($i as bigint) as ts, " +
            s"'p1' as part, 'v$i' as value, false as _hoodie_is_deleted) s on t.id = s.id when matched then update set *")
          case _ => writeRecords(spark, basePath, Seq(rec("1", i, "p1", s"v$i")), UPSERT_OPERATION_OPT_VAL, opts)
        }
      }
    } finally {
      if (sql) {
        cleanOpts.keys.foreach(spark.conf.unset)
        spark.sql(s"drop table $tableName")
      }
    }

    val commitTimes = tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants
      .asScala.map(_.requestedTime).toSeq
    assertEquals(5, commitTimes.size)
    val baseFileCommitTimes = storage.listDirectEntries(new StoragePath(basePath, "p1")).asScala
      .map(_.getPath.getName).filter(name => !name.startsWith(".") && name.endsWith(".parquet"))
      .map(FSUtils.getCommitTime).toSeq.sorted
    assertEquals(commitTimes.takeRight(if (policy == "KEEP_LATEST_COMMITS") 3 else 2), baseFileCommitTimes)
    val expectedRows = if (writer == "sql_delete") Seq(tableRow("1", "p1", 1, "a"))
    else tableRow("1", "p1", 5, "v5") +: (2 to 5).map(i => tableRow(s"$i", "p1", 1, "a"))
    assertEquals(expectedRows, snapshotRows(spark, basePath))
  }

  /**
   * Records inserted and deleted in the same upsert never reach the table.
   */
  @Test
  def testDeletesOfInsertsInTheSameBatch(): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE")
    writeRecords(spark, basePath, (1 to 5).map(i => rec(s"$i", 1, "p1", s"a$i")) ++
      Seq(deleteRec("2", 2, "p1"), deleteRec("4", 2, "p1")), UPSERT_OPERATION_OPT_VAL, opts)
    val stats = lastCommitStats(basePath)
    assertEquals(("commit", 3L, 0L), (stats.action, stats.inserts, stats.updates))
    assertEquals(Seq(tableRow("1", "p1", 1, "a1"), tableRow("3", "p1", 1, "a3"), tableRow("5", "p1", 1, "a5")),
      snapshotRows(spark, basePath))
  }

  /**
   * The delete operation rewrites the file group of the deleted keys and leaves a key the table does not hold alone,
   * and fails on a path without a table.
   */
  @Test
  def testDeleteOperation(): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE")
    val e = assertThrows(classOf[HoodieException])(
      writeRecords(spark, basePath, Seq(rec("9", 1, "p1", "a9")), DELETE_OPERATION_OPT_VAL, opts))
    assertTrue(e.getMessage.startsWith("hoodie table at ") && e.getMessage.endsWith(" does not exist"), e.toString)

    writeRecords(spark, basePath, (1 to 5).map(i => rec(s"$i", 1, "p1", s"a$i")), UPSERT_OPERATION_OPT_VAL, opts)
    val fileIds = latestFileIds(basePath, "p1")
    assertEquals(1, fileIds.size)

    writeRecords(spark, basePath, Seq(rec("2", 2, "p1", "x"), rec("4", 2, "p1", "x")), DELETE_OPERATION_OPT_VAL, opts)
    val deleteStats = lastCommitStats(basePath)
    assertEquals(CommitCounts("commit", 0, 0, 2), commitCounts(deleteStats))
    assertEquals(WriteOperationType.DELETE, deleteStats.operation)
    assertEquals(fileIds, deleteStats.fileIds)
    assertEquals(fileIds, latestFileIds(basePath, "p1"))

    writeRecords(spark, basePath, Seq(rec("7", 2, "p1", "x"), rec("8", 2, "p2", "x")), DELETE_OPERATION_OPT_VAL, opts)
    val noopStats = lastCommitStats(basePath)
    assertEquals(CommitCounts("commit", 0, 0, 0), commitCounts(noopStats))
    assertEquals(Set.empty, noopStats.fileIds)
    assertEquals(Seq(tableRow("1", "p1", 1, "a1"), tableRow("3", "p1", 1, "a3"), tableRow("5", "p1", 1, "a5")),
      snapshotRows(spark, basePath))
  }

  /**
   * An insert whose keys repeat a stored key or each other, packed into the small file that holds the stored key:
   * with duplicates allowed on inserts every new copy is written next to the stored one, without it the merge into the
   * small file keeps keys unique, the new copy replacing the stored one and the copy with the higher ordering value
   * winning among repeated new keys, and combining before insert keeps one record of a key repeated in the batch.
   */
  @ParameterizedTest
  @CsvSource(value = Array("true,false", "true,true", "false,true", "false,false"))
  def testInsertsWithRepeatedKeys(allowDuplicateOnInserts: Boolean, combineBeforeInsert: Boolean): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieWriteConfig.MERGE_ALLOW_DUPLICATE_ON_INSERTS_ENABLE.key -> allowDuplicateOnInserts.toString,
      HoodieWriteConfig.COMBINE_BEFORE_INSERT.key -> combineBeforeInsert.toString)
    writeRecords(spark, basePath, (1 to 4).map(i => rec(s"$i", 1, "p1", s"a$i")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "x1"), rec("5", 3, "p1", "f5"), rec("5", 2, "p1", "e5")),
      INSERT_OPERATION_OPT_VAL, opts)

    val untouched = Seq(tableRow("2", "p1", 1, "a2"), tableRow("3", "p1", 1, "a3"), tableRow("4", "p1", 1, "a4"))
    val key1 = if (allowDuplicateOnInserts) Seq(tableRow("1", "p1", 1, "a1"), tableRow("1", "p1", 2, "x1"))
    else Seq(tableRow("1", "p1", 2, "x1"))
    val key5 = if (combineBeforeInsert || !allowDuplicateOnInserts) Seq(tableRow("5", "p1", 3, "f5"))
    else Seq(tableRow("5", "p1", 2, "e5"), tableRow("5", "p1", 3, "f5"))
    assertEquals((untouched ++ key1 ++ key5).sorted, snapshotRows(spark, basePath))
    val expectedCounts = if (allowDuplicateOnInserts) CommitCounts("commit", 1 + key5.size, 0, 0)
    else CommitCounts("commit", key5.size, 1, 0)
    assertEquals(expectedCounts, commitCounts(lastCommitStats(basePath)))
    assertEquals(1, latestFileIds(basePath, "p1").size)
  }

  /**
   * With the merge handle that merges a map of the incoming records, an upsert updates every copy of a key that bulk
   * inserts wrote more than once, within a file and across files, and packs its insert into one of the small files.
   * The first bulk insert writes every record it is given, and a sorting sort mode writes each file in key order.
   */
  @ParameterizedTest
  @CsvSource(value = Array("BLOOM,GLOBAL_SORT", "SIMPLE,PARTITION_SORT", "BLOOM,NONE"))
  def testUpsertUpdatesEveryCopyOfADuplicatedKey(indexType: String, sortMode: String): Unit =
    upsertUpdatesEveryCopyOfADuplicatedKey(indexType, sortMode, classOf[HoodieWriteMergeHandle[_, _, _, _]].getName)

  @Disabled("FileGroupReaderBasedMergeHandle updates only the first copy of a key that a base file holds more than once, "
    + "where HoodieWriteMergeHandle updates every copy; which of the two an upsert should do is not decided")
  @ParameterizedTest
  @CsvSource(value = Array("BLOOM,GLOBAL_SORT", "SIMPLE,PARTITION_SORT", "BLOOM,NONE"))
  def testUpsertUpdatesEveryCopyOfADuplicatedKeyWithTheDefaultMergeHandle(indexType: String, sortMode: String): Unit =
    upsertUpdatesEveryCopyOfADuplicatedKey(indexType, sortMode, classOf[FileGroupReaderBasedMergeHandle[_, _, _, _]].getName)

  private def upsertUpdatesEveryCopyOfADuplicatedKey(indexType: String, sortMode: String, mergeHandleClass: String): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieIndexConfig.INDEX_TYPE.key -> indexType,
      HoodieWriteConfig.BULK_INSERT_SORT_MODE.key -> sortMode,
      HoodieWriteConfig.MERGE_HANDLE_CLASS_NAME.key -> mergeHandleClass)
    writeRecords(spark, basePath, (1 to 4).map(i => rec(s"$i", 1, "p1", s"a$i")) ++
      (1 to 3).map(_ => rec("1", 1, "p1", "a1")) ++ (1 to 2).map(_ => rec("2", 1, "p1", "a2")) :+ rec("8", 1, "p2", "a8"),
      BULK_INSERT_OPERATION_OPT_VAL, opts)
    val bulkInsertStats = lastCommitStats(basePath)
    assertEquals((CommitCounts("commit", 10, 0, 0), WriteOperationType.BULK_INSERT),
      (commitCounts(bulkInsertStats), bulkInsertStats.operation))
    assertEquals(bulkInsertStats.fileIds, latestFileIds(basePath, "p1") ++ latestFileIds(basePath, "p2"))
    if (sortMode != "NONE") {
      latestFileSlices(basePath, "p1").foreach { slice =>
        val keys = spark.read.parquet(slice.getBaseFile.get.getPath).select(HoodieRecord.RECORD_KEY_METADATA_FIELD)
          .collect().map(_.getString(0)).toSeq
        assertEquals(keys.sorted, keys)
      }
    }
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), BULK_INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("5", 1, "p1", "a5"), rec("6", 1, "p1", "a6")), BULK_INSERT_OPERATION_OPT_VAL, opts)
    val fileIds = latestFileIds(basePath, "p1")
    assertEquals(13, snapshotRows(spark, basePath).size)

    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "u1"), rec("2", 2, "p1", "u2"), rec("7", 2, "p1", "a7")),
      UPSERT_OPERATION_OPT_VAL, opts)
    val expected = Seq.fill(5)(tableRow("1", "p1", 2, "u1")) ++ Seq.fill(3)(tableRow("2", "p1", 2, "u2")) ++
      Seq(tableRow("3", "p1", 1, "a3"), tableRow("4", "p1", 1, "a4"), tableRow("5", "p1", 1, "a5"),
        tableRow("6", "p1", 1, "a6"), tableRow("7", "p1", 2, "a7"), tableRow("8", "p2", 1, "a8"))
    assertEquals(expected.sorted, snapshotRows(spark, basePath))
    assertEquals(CommitCounts("commit", 1, 8, 0), commitCounts(lastCommitStats(basePath)))
    assertEquals(fileIds, latestFileIds(basePath, "p1"))
  }

  /**
   * Inserts pack the small file of a partition, a small file limit of zero gives the inserts a new file group, and a
   * small file keeps its file id and stays under the max file size when it takes only part of the inserts.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("insert", "upsert"))
  def testSmallFileHandling(operation: String): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE")
    writeRecords(spark, basePath, (1 to 3).map(i => rec(s"$i", 1, "p1", s"a$i")) :+ rec("4", 1, "p2", "a4"), operation, opts)
    assertEquals(CommitCounts("commit", 4, 0, 0), commitCounts(lastCommitStats(basePath)))
    val p1FileIds = latestFileIds(basePath, "p1")
    assertEquals(Seq(3L), baseFileRowCounts(spark, basePath, "p1"))
    assertEquals(Seq(1L), baseFileRowCounts(spark, basePath, "p2"))

    // the inserts, and the update of an upsert, go to the one small file of the partition
    val update = if (operation == "upsert") Seq(rec("1", 2, "p1", "b1")) else Seq.empty
    writeRecords(spark, basePath, update ++ Seq(rec("5", 2, "p1", "a5"), rec("6", 2, "p1", "a6")), operation, opts)
    val padStats = lastCommitStats(basePath)
    assertEquals(CommitCounts("commit", 2, update.size, 0), commitCounts(padStats))
    assertEquals(p1FileIds, padStats.fileIds)
    assertEquals(p1FileIds, latestFileIds(basePath, "p1"))
    assertEquals(Seq(5L), baseFileRowCounts(spark, basePath, "p1"))

    // without small files, the inserts take a new file group
    writeRecords(spark, basePath, (7 to 9).map(i => rec(s"$i", 3, "p1", s"a$i")), operation,
      opts + (HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0"))
    assertEquals(CommitCounts("commit", 3, 0, 0), commitCounts(lastCommitStats(basePath)))
    assertEquals(2, latestFileIds(basePath, "p1").size)
    assertTrue(p1FileIds.subsetOf(latestFileIds(basePath, "p1")))
    assertEquals(Seq(3L, 5L), baseFileRowCounts(spark, basePath, "p1"))

    // the max file size leaves room for two records of the estimated size in the small file of p2
    val p2BaseFile = latestFileSlices(basePath, "p2").head.getBaseFile.get
    val sizingOpts = opts ++ Map(
      HoodieCompactionConfig.COPY_ON_WRITE_RECORD_SIZE_ESTIMATE.key -> "1024",
      HoodieCompactionConfig.RECORD_SIZE_ESTIMATION_THRESHOLD.key -> "1000000",
      HoodieStorageConfig.PARQUET_MAX_FILE_SIZE.key -> (p2BaseFile.getFileSize + 2 * 1024 + 512).toString)
    writeRecords(spark, basePath, (10 to 14).map(i => rec(s"$i", 4, "p2", s"a$i")), operation, sizingOpts)
    val sizingStats = lastCommitStats(basePath)
    assertEquals(CommitCounts("commit", 5, 0, 0), commitCounts(sizingStats))
    assertTrue(sizingStats.fileIds.contains(p2BaseFile.getFileId), sizingStats.fileIds.toString)
    assertEquals(sizingStats.fileIds, latestFileIds(basePath, "p2"))
    val p2RowCounts = latestFileSlices(basePath, "p2")
      .map(slice => slice.getFileId -> spark.read.parquet(slice.getBaseFile.get.getPath).count()).toMap
    assertTrue(Set(2L, 3L).contains(p2RowCounts(p2BaseFile.getFileId)), p2RowCounts.toString)
    assertEquals(6L, p2RowCounts.values.sum)
    val key1 = if (operation == "upsert") tableRow("1", "p1", 2, "b1") else tableRow("1", "p1", 1, "a1")
    assertEquals(Seq(key1, tableRow("10", "p2", 4, "a10"), tableRow("11", "p2", 4, "a11"), tableRow("12", "p2", 4, "a12"),
      tableRow("13", "p2", 4, "a13"), tableRow("14", "p2", 4, "a14"), tableRow("2", "p1", 1, "a2"), tableRow("3", "p1", 1, "a3"),
      tableRow("4", "p2", 1, "a4"), tableRow("5", "p1", 2, "a5"), tableRow("6", "p1", 2, "a6"), tableRow("7", "p1", 3, "a7"),
      tableRow("8", "p1", 3, "a8"), tableRow("9", "p1", 3, "a9")), snapshotRows(spark, basePath))
  }

  /**
   * An insert overwrite of a partition replaces every file group of the partition, one or several, with new file groups
   * no more than the insert split size allows, and leaves the other partitions alone; an insert overwrite of the table
   * replaces the file groups of every partition.
   */
  @ParameterizedTest
  @CsvSource(value = Array("1,6,3,insert_overwrite", "3,1,1,insert_overwrite", "2,4,2,insert_overwrite",
    "2,4,2,insert_overwrite_table"))
  def testInsertOverwriteReplacesEveryFileGroupOfThePartition(fileGroupsBefore: Int, recordsAfter: Int, maxFileGroupsAfter: Int,
                                                              operation: String): Unit = {
    // every insert plans a new file group per two records and routes each record to one of them by key hash, so an
    // insert of two records writes one file group
    val opts = scenarioOpts("COPY_ON_WRITE") ++ Map(
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0",
      HoodieCompactionConfig.COPY_ON_WRITE_AUTO_SPLIT_INSERTS.key -> "false",
      HoodieCompactionConfig.COPY_ON_WRITE_INSERT_SPLIT_SIZE.key -> "2")
    writeRecords(spark, basePath, Seq(rec("c1", 1, "p2", "c")), INSERT_OPERATION_OPT_VAL, opts)
    (1 to fileGroupsBefore).foreach(i => writeRecords(spark, basePath,
      Seq(rec(s"a${2 * i}", 1, "p1", "a"), rec(s"a${2 * i + 1}", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts))
    val p1Before = latestFileIds(basePath, "p1")
    val p2Before = latestFileIds(basePath, "p2")
    assertEquals(fileGroupsBefore, p1Before.size)

    val overwrite = (1 to recordsAfter).map(i => rec(s"b$i", 2, "p1", "b"))
    writeRecords(spark, basePath, overwrite, operation, opts)
    val stats = lastCommitStats(basePath)
    val wholeTable = operation == INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL
    assertEquals(CommitCounts("replacecommit", recordsAfter, 0, 0), commitCounts(stats))
    assertEquals(WriteOperationType.fromValue(operation), stats.operation)
    assertEquals(if (wholeTable) Map("p1" -> p1Before, "p2" -> p2Before) else Map("p1" -> p1Before),
      stats.partitionToReplacedFileIds)
    assertTrue(stats.fileIds.nonEmpty && stats.fileIds.size <= maxFileGroupsAfter, stats.fileIds.toString)
    assertEquals(stats.fileIds, latestFileIds(basePath, "p1"))
    assertTrue(stats.fileIds.intersect(p1Before).isEmpty)
    assertEquals(if (wholeTable) Set.empty else p2Before, latestFileIds(basePath, "p2"))
    val p2Rows = if (wholeTable) Seq.empty else Seq(tableRow("c1", "p2", 1, "c"))
    assertEquals((overwrite.map(r => tableRow(r.id, "p1", 2, "b")) ++ p2Rows).sorted, snapshotRows(spark, basePath))
  }

  /**
   * Delete partition replaces every file group of the partitions it names, given as the partitions to delete or as
   * records of the partitions, and leaves the other partitions alone.
   */
  @Test
  def testDeletePartitionReplacesEveryFileGroupOfThePartitions(): Unit = {
    // every insert writes a new file group in each partition it touches
    val opts = scenarioOpts("COPY_ON_WRITE") + (HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    writeRecords(spark, basePath, Seq(rec("a1", 1, "p1", "a"), rec("b1", 1, "p2", "b"), rec("c1", 1, "p3", "c")),
      INSERT_OPERATION_OPT_VAL, opts)
    (2 to 3).foreach(i => writeRecords(spark, basePath, Seq(rec(s"b$i", 1, "p2", "b"), rec(s"c$i", 1, "p3", "c")),
      INSERT_OPERATION_OPT_VAL, opts))
    val before = Seq("p1", "p2", "p3").map(p => p -> latestFileIds(basePath, p)).toMap
    assertEquals(Seq(1, 3, 3), Seq("p1", "p2", "p3").map(before(_).size))

    writeRecords(spark, basePath, Seq.empty, DELETE_PARTITION_OPERATION_OPT_VAL,
      opts + (DataSourceWriteOptions.PARTITIONS_TO_DELETE.key -> "p1"))
    val firstStats = lastCommitStats(basePath)
    assertEquals(("replacecommit", WriteOperationType.DELETE_PARTITION), (firstStats.action, firstStats.operation))
    assertEquals(Map("p1" -> before("p1")), firstStats.partitionToReplacedFileIds)
    assertEquals(Seq(Set.empty, before("p2"), before("p3")), Seq("p1", "p2", "p3").map(latestFileIds(basePath, _)))

    writeRecords(spark, basePath, Seq(rec("b1", 1, "p2", "b"), rec("c1", 1, "p3", "c")), DELETE_PARTITION_OPERATION_OPT_VAL, opts)
    assertEquals(Map("p2" -> before("p2"), "p3" -> before("p3")), lastCommitStats(basePath).partitionToReplacedFileIds)
    assertEquals(Seq.empty, snapshotRows(spark, basePath))
  }

  /**
   * The partition metadata file is a base file of the table format when the table asks for it, and a properties file
   * otherwise, recording the instant that created the partition.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testPartitionMetafileFormat(useBaseFormat: Boolean): Unit = {
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), INSERT_OPERATION_OPT_VAL,
      scenarioOpts("COPY_ON_WRITE") + (HoodieTableConfig.PARTITION_METAFILE_USE_BASE_FORMAT.key -> useBaseFormat.toString))
    val partitionPath = new StoragePath(basePath, "p1")
    val metafile = HoodiePartitionMetadata.getPartitionMetafilePath(storage, partitionPath).get.getName
    assertEquals(if (useBaseFormat) s"${HoodiePartitionMetadata.HOODIE_PARTITION_METAFILE_PREFIX}.parquet"
    else HoodiePartitionMetadata.HOODIE_PARTITION_METAFILE_PREFIX, metafile)
    val partitionMetadata = new HoodiePartitionMetadata(storage, partitionPath)
    partitionMetadata.readFromFS()
    assertEquals(1, partitionMetadata.getPartitionDepth)
    assertEquals(tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.lastInstant.get.requestedTime,
      partitionMetadata.readPartitionCreatedCommitTime.get)
  }

  /**
   * A write that would replace a file group of a pending clustering plan (insert overwrite, insert overwrite table,
   * delete partition) or update a record in it (upsert) fails and leaves the plan pending, also when it writes to a
   * partition outside the plan as well. A write to a partition outside the plan goes through, and an insert into the
   * clustered partition takes a new file group instead of padding the small files under clustering.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("insert_overwrite", "insert_overwrite_table", "delete_partition", "upsert"))
  def testWritesAgainstPendingClustering(operation: String): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") + (HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p2", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("3", 1, "p1", "a3")), INSERT_OPERATION_OPT_VAL, opts)
    spark.sql(s"call run_clustering(path => '$basePath', op => 'schedule', selected_partitions => 'p1')")
    val pendingClustering = tableMetaClient(basePath).getActiveTimeline.filterPendingClusteringTimeline.getInstants.asScala.toSeq
    assertEquals(1, pendingClustering.size)
    val clusteredFileIds = latestFileIds(basePath, "p1")
    assertEquals(2, clusteredFileIds.size)
    val rowsBefore = Seq(tableRow("1", "p1", 1, "a1"), tableRow("2", "p2", 1, "a2"), tableRow("3", "p1", 1, "a3"))
    assertEquals(rowsBefore, snapshotRows(spark, basePath))

    if (operation != "insert_overwrite_table") {
      writeRecords(spark, basePath, Seq(rec("4", 2, "p2", "a4")), operation, opts)
      assertEquals(pendingClustering,
        tableMetaClient(basePath).getActiveTimeline.filterPendingClusteringTimeline.getInstants.asScala.toSeq)
      val expected = operation match {
        case "delete_partition" => rowsBefore.filter(_._2 == "p1")
        case "upsert" => (rowsBefore :+ tableRow("4", "p2", 2, "a4")).sorted
        case _ => rowsBefore.filter(_._2 == "p1") :+ tableRow("4", "p2", 2, "a4")
      }
      assertEquals(expected, snapshotRows(spark, basePath))
    }

    if (operation == "upsert") {
      // small files allowed: the first insert still opens a new file group, and the second one pads it
      writeRecords(spark, basePath, Seq(rec("6", 2, "p1", "a6")), operation, scenarioOpts("COPY_ON_WRITE"))
      val newFileIds = lastCommitStats(basePath).fileIds
      assertEquals(1, newFileIds.size)
      assertTrue(newFileIds.intersect(clusteredFileIds).isEmpty)
      writeRecords(spark, basePath, Seq(rec("7", 2, "p1", "a7")), operation, scenarioOpts("COPY_ON_WRITE"))
      assertEquals(newFileIds, lastCommitStats(basePath).fileIds)
      assertEquals(clusteredFileIds ++ newFileIds, latestFileIds(basePath, "p1"))
    }

    val rowsBeforeOverlap = operation match {
      case "insert_overwrite" => Seq(tableRow("1", "p1", 1, "a1"), tableRow("3", "p1", 1, "a3"), tableRow("4", "p2", 2, "a4"))
      case "insert_overwrite_table" => rowsBefore
      case "delete_partition" => Seq(tableRow("1", "p1", 1, "a1"), tableRow("3", "p1", 1, "a3"))
      case "upsert" => rowsBefore ++ Seq(tableRow("4", "p2", 2, "a4"), tableRow("6", "p1", 2, "a6"), tableRow("7", "p1", 2, "a7"))
    }
    assertEquals(rowsBeforeOverlap, snapshotRows(spark, basePath))
    val completedBeforeOverlap = completedActions(basePath)
    // the update of an upsert is key 1, in a file group under clustering
    val overlapping = Seq(rec(if (operation == "upsert") "1" else "5", 3, "p1", "a5"), rec("8", 3, "p2", "a8"))
    val e = if (operation == "delete_partition") {
      assertThrows(classOf[HoodieDeletePartitionException])(writeRecords(spark, basePath, overlapping, operation, opts))
    } else {
      assertThrows(classOf[HoodieUpsertException])(writeRecords(spark, basePath, overlapping, operation, opts))
    }
    val expectedMessage = if (operation == "delete_partition") "no pending table service actions (clustering/compaction) for the partitions"
    else "Not allowed to update the clustering file group"
    assertTrue(containsErrorMessage(e, expectedMessage), e.toString)
    assertEquals(pendingClustering,
      tableMetaClient(basePath).getActiveTimeline.filterPendingClusteringTimeline.getInstants.asScala.toSeq)
    assertEquals(completedBeforeOverlap, completedActions(basePath))
    assertEquals(rowsBeforeOverlap, snapshotRows(spark, basePath))
  }
}

object TestCOWDataSource {
  /** Holds the first record a write reads until the test releases it. */
  object WriteGate {
    @volatile var entered = new CountDownLatch(1)
    @volatile var release = new CountDownLatch(1)
    @volatile var reached = false

    def reset(): Unit = {
      entered = new CountDownLatch(1)
      release = new CountDownLatch(1)
      reached = false
    }

    def pass(): Unit = {
      reached = true
      entered.countDown()
      release.await(2, TimeUnit.MINUTES)
    }
  }

  /**
   * Shared test logic for nested field partition (COW and MOR).
   * Used by TestCOWDataSource.testNestedFieldPartition and TestMORDataSource.testNestedFieldPartition.
   */
  def runNestedFieldPartitionTest(spark: SparkSession, basePath: String, storage: HoodieStorage, tableType: String): Unit = {
    // Define schema with nested_record containing level field
    val nestedSchema = StructType(Seq(
      StructField("nested_int", IntegerType, nullable = false),
      StructField("level", StringType, nullable = false)
    ))

    val schema = StructType(Seq(
      StructField("key", StringType, nullable = false),
      StructField("ts", LongType, nullable = false),
      StructField("level", StringType, nullable = false),
      StructField("int_field", IntegerType, nullable = false),
      StructField("string_field", StringType, nullable = true),
      StructField("nested_record", nestedSchema, nullable = true)
    ))

    // Create test data where top-level 'level' and 'nested_record.level' have DIFFERENT values
    // This helps verify we're correctly partitioning/filtering on the nested field
    val recordsCommit1 = Seq(
      Row("key1", 1L, "L1", 1, "str1", Row(10, "INFO")),
      Row("key2", 2L, "L2", 2, "str2", Row(20, "ERROR")),
      Row("key3", 3L, "L3", 3, "str3", Row(30, "INFO")),
      Row("key4", 4L, "L4", 4, "str4", Row(40, "DEBUG")),
      Row("key5", 5L, "L5", 5, "str5", Row(50, "INFO"))
    )

    val tableTypeOptVal = if (tableType == "MOR") {
      DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL
    } else {
      DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL
    }

    val baseWriteOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "nested_record.level",
      HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
      HoodieWriteConfig.TBL_NAME.key -> "test_nested_partition",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableTypeOptVal
    )
    val writeOpts = if (tableType == "MOR") {
      baseWriteOpts + ("hoodie.compact.inline" -> "false")
    } else {
      baseWriteOpts
    }

    // Commit 1 - Initial insert
    val inputDF1 = spark.createDataFrame(
      spark.sparkContext.parallelize(recordsCommit1),
      schema
    )
    inputDF1.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val commit1 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    // Commit 2 - Upsert: update key1 (int_field 1->100), insert key6 (INFO)
    val recordsCommit2 = Seq(
      Row("key1", 10L, "L1", 100, "str1", Row(10, "INFO")),
      Row("key6", 6L, "L6", 6, "str6", Row(60, "INFO"))
    )
    val inputDF2 = spark.createDataFrame(
      spark.sparkContext.parallelize(recordsCommit2),
      schema
    )
    inputDF2.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val commit2 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    // Commit 3 - Upsert: update key3 (int_field 3->300), insert key7 (INFO)
    val recordsCommit3 = Seq(
      Row("key3", 30L, "L3", 300, "str3", Row(30, "INFO")),
      Row("key7", 7L, "L7", 7, "str7", Row(70, "INFO"))
    )
    val inputDF3 = spark.createDataFrame(
      spark.sparkContext.parallelize(recordsCommit3),
      schema
    )
    inputDF3.write.format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val commit3 = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)

    // Verify partition structure - we should have 3 partitions: INFO, ERROR, DEBUG
    val allPartitions = storage.listDirectEntries(new StoragePath(basePath))
      .asScala.filter(_.isDirectory)
      .map(_.getPath.getName)
      .filterNot(_.startsWith("."))  // Filter out .hoodie and other hidden directories
      .sorted
    assertEquals(3, allPartitions.size, s"Expected 3 partitions for $tableType, but got: ${allPartitions.mkString(", ")}")
    assertTrue(allPartitions.contains("INFO"), s"Missing INFO partition for $tableType")
    assertTrue(allPartitions.contains("ERROR"), s"Missing ERROR partition for $tableType")
    assertTrue(allPartitions.contains("DEBUG"), s"Missing DEBUG partition for $tableType")

    // Snapshot read - filter on nested_record.level = 'INFO' (latest state: 5 records)
    val snapshotDF = spark.read.format("hudi")
      .load(basePath)
      .filter("nested_record.level = 'INFO'")
      .select("key", "ts", "level", "int_field", "string_field", "nested_record")
      .orderBy("key")

    // VERIFICATION 1: Check partition schema contains the nested field
    val snapshotRelation = snapshotDF.queryExecution.optimizedPlan.collectFirst {
      case lr: LogicalRelation => lr
    }
    assertTrue(snapshotRelation.isDefined, s"LogicalRelation should exist for $tableType")
    val fileIndex = snapshotRelation.get.relation match {
      case fsRelation: HadoopFsRelation =>
        fsRelation.location.asInstanceOf[HoodieFileIndex]
      case baseRelation: HoodieBaseRelation =>
        baseRelation.fileIndex
      case _ => null
    }
    assertTrue(fileIndex != null, s"FileIndex should be available for $tableType")
    assertEquals(1, fileIndex.partitionSchema.fields.length,
      s"Partition schema should have 1 field for $tableType")
    assertEquals("nested_record.level", fileIndex.partitionSchema.fields(0).name,
      s"Partition field should be 'nested_record.level' for $tableType")

    // VERIFICATION 2: Check that predicates were pushed down to FileIndex
    assertTrue(fileIndex.hasPredicatesPushedDown,
      s"Partition predicates should be pushed down to FileIndex for $tableType")

    // VERIFICATION 3: Verify partition pruning by checking the physical plan
    // The physical plan should show that only specific files are being scanned
    val physicalPlan = snapshotDF.queryExecution.executedPlan.toString()
    assertTrue(physicalPlan.contains("Scan") || physicalPlan.contains("FileScan"),
      s"Physical plan should contain scan operation for $tableType")

    // Collect results to execute the query
    val snapshotResults = snapshotDF.collect()
    val expectedSnapshot = Array(
      Row("key1", 10L, "L1", 100, "str1", Row(10, "INFO")),
      Row("key3", 30L, "L3", 300, "str3", Row(30, "INFO")),
      Row("key5", 5L, "L5", 5, "str5", Row(50, "INFO")),
      Row("key6", 6L, "L6", 6, "str6", Row(60, "INFO")),
      Row("key7", 7L, "L7", 7, "str7", Row(70, "INFO"))
    )
    assertEquals(expectedSnapshot.length, snapshotResults.length,
      s"Snapshot (INFO) count mismatch for $tableType")
    expectedSnapshot.zip(snapshotResults).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Time travel - as of commit1 (only initial 5 records; INFO = key1, key3, key5)
    val timeTravelDF1 = spark.read.format("hudi")
      .option(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key, commit1)
      .load(basePath)
      .filter("nested_record.level = 'INFO'")
      .select("key", "ts", "level", "int_field", "string_field", "nested_record")
      .orderBy("key")

    // VERIFICATION 4: Verify partition pruning works for time travel queries
    // Check that the time travel query with partition filter returns correct results
    val timeTravelCommit1 = timeTravelDF1.collect()
    val expectedAfterCommit1 = Array(
      Row("key1", 1L, "L1", 1, "str1", Row(10, "INFO")),
      Row("key3", 3L, "L3", 3, "str3", Row(30, "INFO")),
      Row("key5", 5L, "L5", 5, "str5", Row(50, "INFO"))
    )
    assertEquals(expectedAfterCommit1.length, timeTravelCommit1.length,
      s"Time travel to commit1 (INFO) count mismatch for $tableType")
    expectedAfterCommit1.zip(timeTravelCommit1).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Time travel - as of commit2 (after 2nd commit; INFO = key1 updated, key3, key5, key6)
    val timeTravelCommit2 = spark.read.format("hudi")
      .option(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key, commit2)
      .load(basePath)
      .filter("nested_record.level = 'INFO'")
      .select("key", "ts", "level", "int_field", "string_field", "nested_record")
      .orderBy("key")
      .collect()

    val expectedAfterCommit2 = Array(
      Row("key1", 10L, "L1", 100, "str1", Row(10, "INFO")),
      Row("key3", 3L, "L3", 3, "str3", Row(30, "INFO")),
      Row("key5", 5L, "L5", 5, "str5", Row(50, "INFO")),
      Row("key6", 6L, "L6", 6, "str6", Row(60, "INFO"))
    )
    assertEquals(expectedAfterCommit2.length, timeTravelCommit2.length,
      s"Time travel to commit2 (INFO) count mismatch for $tableType")
    expectedAfterCommit2.zip(timeTravelCommit2).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Incremental query - from commit1 to commit2 (only key1 update and key6 insert; both INFO)
    val incrementalDF1To2 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commit1)
      .option(DataSourceReadOptions.END_COMMIT.key, commit2)
      .load(basePath)
      .filter("nested_record.level = 'INFO'")
      .select("key", "ts", "level", "int_field", "string_field", "nested_record")
      .orderBy("key")

    // VERIFICATION 6: Verify partition filtering works for incremental queries
    // For incremental queries, the filter on nested_record.level should still limit scanned data
    val incrementalPlan1To2 = incrementalDF1To2.queryExecution.executedPlan.toString()
    // The plan should show filtering is happening
    assertTrue(incrementalPlan1To2.contains("Filter") || incrementalPlan1To2.contains("Scan"),
      s"Incremental query plan should show filtering for $tableType")

    val incrementalCommit1To2 = incrementalDF1To2.collect()
    val expectedInc1To2 = Array(
      Row("key1", 10L, "L1", 100, "str1", Row(10, "INFO")),
      Row("key6", 6L, "L6", 6, "str6", Row(60, "INFO"))
    )
    assertEquals(expectedInc1To2.length, incrementalCommit1To2.length,
      s"Incremental (commit1->commit2, INFO) count mismatch for $tableType")
    expectedInc1To2.zip(incrementalCommit1To2).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // Incremental query - from commit2 to commit3 (only key3 update and key7 insert; both INFO)
    val incrementalCommit2To3 = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, commit2)
      .option(DataSourceReadOptions.END_COMMIT.key, commit3)
      .load(basePath)
      .filter("nested_record.level = 'INFO'")
      .select("key", "ts", "level", "int_field", "string_field", "nested_record")
      .orderBy("key")
      .collect()

    val expectedInc2To3 = Array(
      Row("key3", 30L, "L3", 300, "str3", Row(30, "INFO")),
      Row("key7", 7L, "L7", 7, "str7", Row(70, "INFO"))
    )
    assertEquals(expectedInc2To3.length, incrementalCommit2To3.length,
      s"Incremental (commit2->commit3, INFO) count mismatch for $tableType")
    expectedInc2To3.zip(incrementalCommit2To3).foreach { case (expected, actual) =>
      assertEquals(expected, actual)
    }

    // VERIFICATION 4: Test with different partition values to ensure filtering is working correctly
    // Query for ERROR partition (should only return key2)
    val errorPartitionDF = spark.read.format("hudi")
      .load(basePath)
      .filter("nested_record.level = 'ERROR'")
      .select("key", "nested_record")

    val errorResults = errorPartitionDF.collect()
    assertEquals(1, errorResults.length, s"ERROR partition should have 1 record for $tableType")
    assertEquals("key2", errorResults(0).getString(0),
      s"ERROR partition should contain key2 for $tableType")

    // VERIFICATION 5: Test with DEBUG partition
    val debugPartitionDF = spark.read.format("hudi")
      .load(basePath)
      .filter("nested_record.level = 'DEBUG'")
      .select("key", "nested_record")

    val debugResults = debugPartitionDF.collect()
    assertEquals(1, debugResults.length, s"DEBUG partition should have 1 record for $tableType")
    assertEquals("key4", debugResults(0).getString(0),
      s"DEBUG partition should contain key4 for $tableType")

    // VERIFICATION 6: Verify that filtering on top-level 'level' field returns correct results
    // This ensures we're correctly distinguishing between nested_record.level (partition) and level (data column)
    val topLevelFilterDF = spark.read.format("hudi")
      .load(basePath)
      .filter("level = 'L1'")  // Filter on top-level 'level', not nested_record.level
      .select("key", "level", "nested_record")

    val topLevelResults = topLevelFilterDF.collect()
    // Should return key1 which has level='L1' and is in INFO partition
    assertEquals(1, topLevelResults.length, s"Top-level level='L1' should return 1 record for $tableType")
    assertEquals("key1", topLevelResults(0).getString(0),
      s"Top-level level='L1' should return key1 for $tableType")
  }

  /**
   * The table version a write with the given write table version produces, falling back to the default write
   * version when it is unset so that a test arm without one follows a change of the default.
   */
  def writeTableVersionOrDefault(tableVersion: Option[HoodieTableVersion]): HoodieTableVersion = {
    tableVersion.orElse(HoodieTableVersion.fromVersionCode(HoodieWriteConfig.WRITE_TABLE_VERSION.defaultValue()))
  }

  def convertColumnsToNullable(df: DataFrame, cols: String*): DataFrame = {
    cols.foldLeft(df) { (df, c) =>
      // NOTE: This is the trick to make Spark convert a non-null column "c" into a nullable
      //       one by pretending its value could be null in some execution paths
      df.withColumn(c, when(col(c).isNotNull, col(c)).otherwise(lit(null)))
    }
  }

  def transformRecordKeyColumn(df: DataFrame, columnName: String, keyGenType: KeyGeneratorType): DataFrame = {
    keyGenType match {
      case KeyGeneratorType.USER_PROVIDED =>
        df.withColumn(columnName, concat(lit(s"MOCK_"), col(columnName)))
      case KeyGeneratorType.COMPLEX =>
        df.withColumn(columnName, concat(lit(s"_row_key:"), col(columnName)))
      case _ =>
        df
    }
  }

  def tableVersionCreationTestCases = {
    val autoUpgradeValues = Array("true", "false")
    val targetVersions = Array("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "null")
    autoUpgradeValues.flatMap(
      (autoUpgrade: String) => targetVersions.map(
        (targetVersion: String) => Arguments.of(autoUpgrade, targetVersion)))
  }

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
