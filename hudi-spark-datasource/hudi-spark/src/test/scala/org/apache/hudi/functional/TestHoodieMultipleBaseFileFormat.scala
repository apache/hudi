/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.functional

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, DefaultSparkRecordMerger, HoodieSparkUtils, SparkDatasetMixin}
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.common.config.{HoodieCommonConfig, HoodieMetadataConfig, HoodieStorageConfig}
import org.apache.hudi.common.engine.{HoodieEngineContext, HoodieLocalEngineContext}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{HoodieFileFormat, HoodieTableType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.timeline.{HoodieInstant, HoodieTimeline}
import org.apache.hudi.common.table.view.{FileSystemViewManager, FileSystemViewStorageConfig, SyncableFileSystemView}
import org.apache.hudi.common.testutils.HoodieTestDataGenerator.{recordsToStrings, DEFAULT_FIRST_PARTITION_PATH, DEFAULT_SECOND_PARTITION_PATH}
import org.apache.hudi.config.{HoodieClusteringConfig, HoodieCompactionConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieNotSupportedException
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.spark.sql.{Dataset, Row, SaveMode, SparkSession}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{EnumSource, ValueSource}

import scala.collection.JavaConverters._

/**
 * Test cases on multiple base file format support for COW and MOR table types.
 */
class TestHoodieMultipleBaseFileFormat extends HoodieSparkClientTestBase with SparkDatasetMixin {

  var spark: SparkSession = null
  val commonOpts = Map(
    "hoodie.insert.shuffle.parallelism" -> "4",
    "hoodie.upsert.shuffle.parallelism" -> "4",
    HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE.key -> "true",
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

  private def buildFsView(tablePath: String): (HoodieTableMetaClient, SyncableFileSystemView) = {
    val metaClient = HoodieTableMetaClient.builder().setBasePath(tablePath).setStorage(storage).build
    val engineContext: HoodieEngineContext = new HoodieLocalEngineContext(storageConf)
    val metadataConfig: HoodieMetadataConfig = HoodieMetadataConfig.newBuilder.build
    val viewManager: FileSystemViewManager = FileSystemViewManager.createViewManager(
      engineContext, metadataConfig, FileSystemViewStorageConfig.newBuilder.build,
      HoodieCommonConfig.newBuilder.build,
      (mc: HoodieTableMetaClient) => metaClient.getTableFormat.getMetadataFactory.create(engineContext, mc.getStorage, metadataConfig, tablePath))
    (metaClient, viewManager.getFileSystemView(metaClient))
  }

  @Test
  def testMultiFileFormatForCOWTableType(): Unit = {
    insertAndValidateSnapshot(basePath, HoodieTableType.COPY_ON_WRITE.name())
  }

  @Test
  def testMultiFileFormatForMORTableType(): Unit = {
    insertAndValidateSnapshot(basePath, HoodieTableType.MERGE_ON_READ.name())
  }

  def insertAndValidateSnapshot(basePath: String, tableType: String): Unit = {
    // Insert records in Parquet format to one of the partitions.
    val records1 = recordsToStrings(dataGen.generateInsertsForPartition("001", 10, DEFAULT_FIRST_PARTITION_PATH)).asScala.toSeq
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    // Insert records to a new partition in ORC format.
    val records2 = recordsToStrings(dataGen.generateInsertsForPartition("002", 10, DEFAULT_SECOND_PARTITION_PATH)).asScala.toSeq
    val inputDF2: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType)
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.ORC.name())
      .mode(SaveMode.Append)
      .save(basePath)

    // Check if the ORC files exist.
    val (_, fsView) = buildFsView(basePath)
    val orcFiles = fsView.getAllBaseFiles(DEFAULT_SECOND_PARTITION_PATH).filter(bf => bf.getFileName.endsWith("orc"))
    assertTrue(orcFiles.count() > 0)

    // Snapshot Read the table
    val hudiDf = spark.read.format("hudi").load(basePath)
    assertEquals(20, hudiDf.count())

    // Update and generate new slice across partitions.
    val records3 = recordsToStrings(dataGen.generateUniqueUpdates("003", 10)).asScala.toSeq
    val inputDF3: Dataset[Row] = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType)
      .mode(SaveMode.Append)
      .save(basePath)

    // Snapshot Read the table
    val hudiDfAfterUpdate = spark.read.format("hudi").load(basePath)
    assertEquals(20, hudiDfAfterUpdate.count())

    // Select subset of columns
    val rows = spark.read.format("hudi").load(basePath).select("driver", "rider").collect()
    assertEquals(20, rows.length)
    rows.foreach(row => {
      assertTrue(row.getAs[String](0).nonEmpty)
      assertTrue(row.getAs[String](1).nonEmpty)
    })
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testTableLevelOrcDefaultWithoutWriteFormat(tableType: HoodieTableType): Unit = {
    val tablePath = s"$basePath/table_level_orc_${tableType.name().toLowerCase}"
    val records = recordsToStrings(dataGen.generateInsertsForPartition("001", 10, DEFAULT_FIRST_PARTITION_PATH)).asScala.toSeq
    val inputDF = spark.read.json(spark.sparkContext.parallelize(records, 2))
    inputDF.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .option(HoodieTableConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.ORC.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    // Append again without setting hoodie.base.file.format or hoodie.table.base.file.format.
    val records2 = recordsToStrings(dataGen.generateInsertsForPartition("002", 10, DEFAULT_SECOND_PARTITION_PATH)).asScala.toSeq
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .mode(SaveMode.Append)
      .save(tablePath)

    val (_, fsView) = buildFsView(tablePath)
    val p1Files = fsView.getLatestBaseFiles(DEFAULT_FIRST_PARTITION_PATH).iterator().asScala.toList
    val p2Files = fsView.getLatestBaseFiles(DEFAULT_SECOND_PARTITION_PATH).iterator().asScala.toList
    assertTrue(p1Files.nonEmpty)
    assertTrue(p2Files.nonEmpty)
    assertTrue(p1Files.forall(_.getFileName.endsWith(HoodieFileFormat.ORC.getFileExtension)),
      s"Expected ORC files in partition 1, got: ${p1Files.map(_.getFileName)}")
    assertTrue(p2Files.forall(_.getFileName.endsWith(HoodieFileFormat.ORC.getFileExtension)),
      s"Expected ORC files in partition 2, got: ${p2Files.map(_.getFileName)}")
    assertEquals(20, spark.read.format("hudi").load(tablePath).count())
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testOrcPreservedAcrossUpdateCompactionAndClustering(tableType: HoodieTableType): Unit = {
    val tablePath = s"$basePath/orc_rewrite_${tableType.name().toLowerCase}"

    // Insert Parquet into partition 1.
    val records1 = recordsToStrings(dataGen.generateInsertsForPartition("001", 10, DEFAULT_FIRST_PARTITION_PATH)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(records1, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    // Insert ORC into partition 2.
    val records2 = recordsToStrings(dataGen.generateInsertsForPartition("002", 10, DEFAULT_SECOND_PARTITION_PATH)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(records2, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.ORC.name())
      .mode(SaveMode.Append)
      .save(tablePath)

    // Update records in partition 2 without setting hoodie.base.file.format.
    // For MOR, also run inline compaction so the ORC file group is rewritten.
    val updates = recordsToStrings(dataGen.generateUniqueUpdates("003", 10)).asScala.toSeq
    var writer = spark.read.json(spark.sparkContext.parallelize(updates, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .mode(SaveMode.Append)
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      writer = writer
        .option(HoodieCompactionConfig.INLINE_COMPACT.key, "true")
        .option(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key, "1")
    }
    writer.save(tablePath)

    val (_, fsViewAfterUpdate) = buildFsView(tablePath)
    val p1AfterUpdate = fsViewAfterUpdate.getLatestBaseFiles(DEFAULT_FIRST_PARTITION_PATH).iterator().asScala.toList
    val p2AfterUpdate = fsViewAfterUpdate.getLatestBaseFiles(DEFAULT_SECOND_PARTITION_PATH).iterator().asScala.toList
    assertTrue(p1AfterUpdate.nonEmpty && p1AfterUpdate.forall(_.getFileName.endsWith(HoodieFileFormat.PARQUET.getFileExtension)),
      s"Partition 1 should stay Parquet after update/compaction, got: ${p1AfterUpdate.map(_.getFileName)}")
    assertTrue(p2AfterUpdate.nonEmpty && p2AfterUpdate.forall(_.getFileName.endsWith(HoodieFileFormat.ORC.getFileExtension)),
      s"Partition 2 should stay ORC after update/compaction, got: ${p2AfterUpdate.map(_.getFileName)}")
    assertEquals(20, spark.read.format("hudi").load(tablePath).count())

    // Run inline clustering without setting hoodie.base.file.format.
    val updates2 = recordsToStrings(dataGen.generateUniqueUpdates("004", 5)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(updates2, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .option(HoodieClusteringConfig.INLINE_CLUSTERING.key, "true")
      .option(HoodieClusteringConfig.INLINE_CLUSTERING_MAX_COMMITS.key, "1")
      .option(HoodieClusteringConfig.PLAN_STRATEGY_SMALL_FILE_LIMIT.key, String.valueOf(Long.MaxValue))
      .mode(SaveMode.Append)
      .save(tablePath)

    val (metaClientAfterCluster, fsViewAfterCluster) = buildFsView(tablePath)
    val replaceCommits = metaClientAfterCluster.getActiveTimeline.getCompletedReplaceTimeline.getInstants
    assertFalse(replaceCommits.isEmpty, "Expected a completed clustering replacecommit")
    val p1AfterCluster = fsViewAfterCluster.getLatestBaseFiles(DEFAULT_FIRST_PARTITION_PATH).iterator().asScala.toList
    val p2AfterCluster = fsViewAfterCluster.getLatestBaseFiles(DEFAULT_SECOND_PARTITION_PATH).iterator().asScala.toList
    assertTrue(p1AfterCluster.nonEmpty && p1AfterCluster.forall(_.getFileName.endsWith(HoodieFileFormat.PARQUET.getFileExtension)),
      s"Partition 1 should stay Parquet after clustering, got: ${p1AfterCluster.map(_.getFileName)}")
    assertTrue(p2AfterCluster.nonEmpty && p2AfterCluster.forall(_.getFileName.endsWith(HoodieFileFormat.ORC.getFileExtension)),
      s"Partition 2 should stay ORC after clustering, got: ${p2AfterCluster.map(_.getFileName)}")
    assertEquals(20, spark.read.format("hudi").load(tablePath).count())
  }

  @ParameterizedTest
  @ValueSource(strings = Array(
    "org.apache.hudi.client.clustering.run.strategy.SparkBinaryCopyClusteringExecutionStrategy",
    "org.apache.hudi.client.clustering.run.strategy.SparkStreamCopyClusteringExecutionStrategy"
  ))
  def testBinaryAndStreamCopyClusteringFallsBackForNonParquetFiles(strategyClass: String): Unit = {
    val tablePath = s"$basePath/binary_copy_fallback_${strategyClass.split("\\.").last}"

    // Insert Parquet into partition 1 and ORC into partition 2.
    val records1 = recordsToStrings(dataGen.generateInsertsForPartition("001", 10, DEFAULT_FIRST_PARTITION_PATH)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(records1, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, HoodieTableType.COPY_ON_WRITE.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    val records2 = recordsToStrings(dataGen.generateInsertsForPartition("002", 10, DEFAULT_SECOND_PARTITION_PATH)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(records2, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, HoodieTableType.COPY_ON_WRITE.name())
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.ORC.name())
      .mode(SaveMode.Append)
      .save(tablePath)

    // Run inline clustering with binary/stream copy strategy; must fall back cleanly instead of failing on ORC files.
    val updates = recordsToStrings(dataGen.generateUniqueUpdates("003", 5)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(updates, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, HoodieTableType.COPY_ON_WRITE.name())
      .option(HoodieClusteringConfig.INLINE_CLUSTERING.key, "true")
      .option(HoodieClusteringConfig.INLINE_CLUSTERING_MAX_COMMITS.key, "1")
      .option(HoodieClusteringConfig.PLAN_STRATEGY_SMALL_FILE_LIMIT.key, String.valueOf(Long.MaxValue))
      .option(HoodieClusteringConfig.EXECUTION_STRATEGY_CLASS_NAME.key, strategyClass)
      .mode(SaveMode.Append)
      .save(tablePath)

    val (metaClient, fsView) = buildFsView(tablePath)
    assertFalse(metaClient.getActiveTimeline.getCompletedReplaceTimeline.getInstants.isEmpty)
    val p2Files = fsView.getLatestBaseFiles(DEFAULT_SECOND_PARTITION_PATH).iterator().asScala.toList
    assertTrue(p2Files.nonEmpty && p2Files.forall(_.getFileName.endsWith(HoodieFileFormat.ORC.getFileExtension)),
      s"Partition 2 should remain ORC after fallback clustering, got: ${p2Files.map(_.getFileName)}")
    assertEquals(20, spark.read.format("hudi").load(tablePath).count())
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testLanceAndVortexMixedWithParquet(tableType: HoodieTableType): Unit = {
    val tablePath = s"$basePath/lance_vortex_mixed_${tableType.name().toLowerCase}"
    val simpleOpts = Map(
      "hoodie.insert.shuffle.parallelism" -> "2",
      "hoodie.upsert.shuffle.parallelism" -> "2",
      HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE.key -> "true",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
      HoodieWriteConfig.TBL_NAME.key -> s"mixed_lance_vortex_${tableType.name().toLowerCase}",
      HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[DefaultSparkRecordMerger].getName
    )

    val parquetDf = spark.createDataFrame(Seq(
      ("1", "alice", 10L, "p_parquet"),
      ("2", "bob", 20L, "p_parquet")
    )).toDF("id", "name", "ts", "partition")
    parquetDf.write.format("hudi")
      .options(simpleOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    val lanceDf = spark.createDataFrame(Seq(
      ("3", "charlie", 30L, "p_lance"),
      ("4", "diana", 40L, "p_lance")
    )).toDF("id", "name", "ts", "partition")
    lanceDf.write.format("hudi")
      .options(simpleOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.LANCE.name())
      .mode(SaveMode.Append)
      .save(tablePath)

    val includeVortex = HoodieSparkUtils.gteqSpark4_0
    if (includeVortex) {
      val vortexDf = spark.createDataFrame(Seq(
        ("5", "eve", 50L, "p_vortex"),
        ("6", "frank", 60L, "p_vortex")
      )).toDF("id", "name", "ts", "partition")
      vortexDf.write.format("hudi")
        .options(simpleOpts)
        .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
        .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.VORTEX.name())
        .option("hoodie.datasource.write.row.writer.enable", "false")
        .mode(SaveMode.Append)
        .save(tablePath)
    }

    val (_, fsView) = buildFsView(tablePath)
    val parquetFiles = fsView.getLatestBaseFiles("p_parquet").iterator().asScala.toList
    val lanceFiles = fsView.getLatestBaseFiles("p_lance").iterator().asScala.toList
    assertTrue(parquetFiles.exists(_.getFileName.endsWith(HoodieFileFormat.PARQUET.getFileExtension)))
    assertTrue(lanceFiles.exists(_.getFileName.endsWith(HoodieFileFormat.LANCE.getFileExtension)))
    if (includeVortex) {
      val vortexFiles = fsView.getLatestBaseFiles("p_vortex").iterator().asScala.toList
      assertTrue(vortexFiles.exists(_.getFileName.endsWith(HoodieFileFormat.VORTEX.getFileExtension)))
    }

    val readRows = spark.read.format("hudi").load(tablePath).select("id", "name").collect()
      .map(r => (r.getString(0), r.getString(1))).toSet
    val expectedRows = if (includeVortex) {
      Set(("1", "alice"), ("2", "bob"), ("3", "charlie"), ("4", "diana"), ("5", "eve"), ("6", "frank"))
    } else {
      Set(("1", "alice"), ("2", "bob"), ("3", "charlie"), ("4", "diana"))
    }
    assertEquals(expectedRows, readRows)
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testListingBasedRollbackDeletesNonTableFormatFiles(tableType: HoodieTableType): Unit = {
    val tablePath = s"$basePath/rollback_other_format_${tableType.name().toLowerCase}"

    // Commit initial Parquet write.
    val records1 = recordsToStrings(dataGen.generateInsertsForPartition("001", 5, DEFAULT_FIRST_PARTITION_PATH)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(records1, 2)).write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    // Simulate a failed inflight write that wrote an ORC base file without markers.
    val metaClient = HoodieTableMetaClient.builder().setBasePath(tablePath).setStorage(storage).build()
    val failedInstantTime = metaClient.createNewInstantTime(false)
    val action = if (tableType == HoodieTableType.COPY_ON_WRITE) {
      HoodieTimeline.COMMIT_ACTION
    } else {
      HoodieTimeline.DELTA_COMMIT_ACTION
    }
    val requested = metaClient.getInstantGenerator.createNewInstant(HoodieInstant.State.REQUESTED, action, failedInstantTime)
    metaClient.getActiveTimeline.createNewInstant(requested)
    metaClient.getActiveTimeline.transitionRequestedToInflight(requested, org.apache.hudi.common.util.Option.empty())

    val failedOrcFileName = FSUtils.makeBaseFileName(failedInstantTime, "1-0-1", "failed-orc-fg", HoodieFileFormat.ORC.getFileExtension)
    val failedOrcPath = new StoragePath(s"$tablePath/$DEFAULT_FIRST_PARTITION_PATH/$failedOrcFileName")
    storage.create(failedOrcPath, true).close()
    assertTrue(storage.exists(failedOrcPath))

    val writeConfig = HoodieWriteConfig.newBuilder()
      .withPath(tablePath)
      .withRollbackUsingMarkers(false)
      .build()
    val writeClient = new SparkRDDWriteClient(context, writeConfig)
    try {
      assertTrue(writeClient.rollback(failedInstantTime))
    } finally {
      writeClient.close()
    }

    assertFalse(storage.exists(failedOrcPath), "Listing-based rollback should delete the failed ORC base file")
    assertEquals(5, spark.read.format("hudi").load(tablePath).count())
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testMultiFormatDisabledBehaviorUnchanged(tableType: HoodieTableType): Unit = {
    val tablePath = s"$basePath/multi_format_disabled_${tableType.name().toLowerCase}"
    val records = recordsToStrings(dataGen.generateInsertsForPartition("001", 10, DEFAULT_FIRST_PARTITION_PATH)).asScala.toSeq
    spark.read.json(spark.sparkContext.parallelize(records, 2)).write.format("hudi")
      .options(commonOpts)
      .option(HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE.key, "false")
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType.name())
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.ORC.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    val (_, fsView) = buildFsView(tablePath)
    val files = fsView.getLatestBaseFiles(DEFAULT_FIRST_PARTITION_PATH).iterator().asScala.toList
    assertTrue(files.nonEmpty)
    assertTrue(files.forall(_.getFileName.endsWith(HoodieFileFormat.PARQUET.getFileExtension)),
      s"With multi-format disabled, expected Parquet files only, got: ${files.map(_.getFileName)}")
    assertEquals(10, spark.read.format("hudi").load(tablePath).count())
  }

  @Test
  def testHFileRejectedWhenMultiFormatEnabled(): Unit = {
    val tablePath = s"$basePath/hfile_rejected"
    val records = recordsToStrings(dataGen.generateInsertsForPartition("001", 5, DEFAULT_FIRST_PARTITION_PATH)).asScala.toSeq
    val df = spark.read.json(spark.sparkContext.parallelize(records, 2))
    val ex = assertThrows(classOf[Exception], () => {
      df.write.format("hudi")
        .options(commonOpts)
        .option(DataSourceWriteOptions.TABLE_TYPE.key, HoodieTableType.COPY_ON_WRITE.name())
        .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.HFILE.name())
        .mode(SaveMode.Overwrite)
        .save(tablePath)
    })
    var cause: Throwable = ex
    var foundNotSupported = false
    while (cause != null && !foundNotSupported) {
      if (cause.isInstanceOf[HoodieNotSupportedException]) {
        foundNotSupported = true
      }
      cause = cause.getCause
    }
    assertTrue(foundNotSupported, s"Expected HoodieNotSupportedException in cause chain, got: $ex")
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testRecordIndexSecondaryIndexAndColumnStatsOnMixedFormatTable(tableType: HoodieTableType): Unit = {
    val tablePath = s"$basePath/mdt_mixed_${tableType.name().toLowerCase}"
    val mdtOpts = Map(
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.PRECOMBINE_FIELD_NAME.key -> "ts",
      HoodieWriteConfig.TBL_NAME.key -> s"mdt_mixed_${tableType.name().toLowerCase}",
      HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE.key -> "true",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name(),
      "hoodie.metadata.enable" -> "true",
      "hoodie.metadata.record.index.enable" -> "true",
      "hoodie.metadata.index.column.stats.enable" -> "true",
      "hoodie.metadata.index.column.stats.column.list" -> "name,score"
    )

    // Write 1: Parquet
    spark.createDataFrame(Seq(
      ("1", "alice", 10, 100L, "p_parquet"),
      ("2", "bob", 20, 100L, "p_parquet")
    )).toDF("id", "name", "score", "ts", "partition")
      .write.format("hudi")
      .options(mdtOpts)
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.PARQUET.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    // Write 2: ORC
    spark.createDataFrame(Seq(
      ("3", "charlie", 30, 200L, "p_orc"),
      ("4", "diana", 40, 200L, "p_orc")
    )).toDF("id", "name", "score", "ts", "partition")
      .write.format("hudi")
      .options(mdtOpts)
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.ORC.name())
      .mode(SaveMode.Append)
      .save(tablePath)

    // Write 3: Lance (no column stats exposed; must never be pruned)
    spark.createDataFrame(Seq(
      ("5", "eve", 30, 300L, "p_lance")
    )).toDF("id", "name", "score", "ts", "partition")
      .write.format("hudi")
      .options(mdtOpts)
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.LANCE.name())
      .option(HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key, classOf[DefaultSparkRecordMerger].getName)
      .mode(SaveMode.Append)
      .save(tablePath)

    // Verify full read returns all 5 rows across Parquet, ORC, and Lance.
    val allRows = spark.read.format("hudi")
      .option("hoodie.metadata.enable", "true")
      .option("hoodie.enable.data.skipping", "true")
      .load(tablePath)
      .select("id", "name", "score").collect()
      .map(r => (r.getString(0), r.getString(1), r.getInt(2))).toSet
    assertEquals(
      Set(("1", "alice", 10), ("2", "bob", 20), ("3", "charlie", 30), ("4", "diana", 40), ("5", "eve", 30)),
      allRows)

    // Verify data skipping with column stats returns both the ORC row (indexed stats) and Lance row (no stats -> never pruned).
    val score30Rows = spark.read.format("hudi")
      .option("hoodie.metadata.enable", "true")
      .option("hoodie.enable.data.skipping", "true")
      .load(tablePath)
      .filter("score = 30")
      .select("id", "name").collect()
      .map(r => (r.getString(0), r.getString(1))).toSet
    assertEquals(Set(("3", "charlie"), ("5", "eve")), score30Rows)

    // Verify metadata table column_stats partition contains stats for both Parquet and ORC files.
    val metaClient = HoodieTableMetaClient.builder().setBasePath(tablePath).setStorage(storage).build()
    val metadataConfig = org.apache.hudi.common.config.HoodieMetadataConfig.newBuilder().enable(true).build()
    val metadataTable = metaClient.getTableFormat.getMetadataFactory.create(
      new org.apache.hudi.client.common.HoodieSparkEngineContext(jsc),
      metaClient.getStorage,
      metadataConfig,
      tablePath)
    try {
      // Verify record index contains keys from Parquet, ORC, and Lance.
      val recordLocations = metadataTable.readRecordIndexLocationsWithKeys(
        new org.apache.hudi.client.common.HoodieSparkEngineContext(jsc).parallelize(
          java.util.Arrays.asList("1", "3", "5"), 1))
        .collectAsList().asScala
      assertEquals(Set("1", "3", "5"), recordLocations.map(_.getLeft).toSet)

      // Verify column stats exist for both .parquet and .orc files.
      val colStatsRecords = metadataTable.getColumnStats(
        java.util.Arrays.asList(
          org.apache.hudi.common.util.collection.Pair.of("p_parquet",
            buildFsView(tablePath)._2.getLatestBaseFiles("p_parquet").findFirst().get().getFileName),
          org.apache.hudi.common.util.collection.Pair.of("p_orc",
            buildFsView(tablePath)._2.getLatestBaseFiles("p_orc").findFirst().get().getFileName)),
        "score")
      assertEquals(2, colStatsRecords.size(), s"Expected column stats for both Parquet and ORC files, got: $colStatsRecords")
    } finally {
      metadataTable.close()
    }

    // Build secondary index on mixed-format table via SQL and query it.
    val tblName = s"mixed_sec_idx_${tableType.name().toLowerCase}"
    spark.sql(s"CREATE TABLE $tblName USING hudi LOCATION '$tablePath'")
    try {
      spark.sql("set hoodie.write.lock.provider=org.apache.hudi.core.transaction.lock.InProcessLockProvider")
      spark.sql(s"CREATE INDEX idx_name ON $tblName (name)")
      val secRows = spark.sql(s"SELECT id, name FROM $tblName WHERE name IN ('alice', 'charlie')")
        .collect().map(r => (r.getString(0), r.getString(1))).toSet
      assertEquals(Set(("1", "alice"), ("3", "charlie")), secRows)
    } finally {
      spark.sql(s"DROP TABLE IF EXISTS $tblName")
    }
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testIncrementalReadsOnMixedFormatTable(tableType: HoodieTableType): Unit = {
    val tablePath = s"$basePath/incr_mixed_${tableType.name().toLowerCase}"
    val incrOpts = Map(
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      HoodieWriteConfig.PRECOMBINE_FIELD_NAME.key -> "ts",
      HoodieWriteConfig.TBL_NAME.key -> s"incr_mixed_${tableType.name().toLowerCase}",
      HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE.key -> "true",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name()
    )

    // Commit 1: Parquet
    spark.createDataFrame(Seq(
      ("1", "alice", 100L, "p1")
    )).toDF("id", "name", "ts", "partition")
      .write.format("hudi")
      .options(incrOpts)
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.PARQUET.name())
      .mode(SaveMode.Overwrite)
      .save(tablePath)

    // Commit 2: ORC
    spark.createDataFrame(Seq(
      ("2", "bob", 200L, "p2")
    )).toDF("id", "name", "ts", "partition")
      .write.format("hudi")
      .options(incrOpts)
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.ORC.name())
      .mode(SaveMode.Append)
      .save(tablePath)

    // Commit 3: Lance
    spark.createDataFrame(Seq(
      ("3", "charlie", 300L, "p3")
    )).toDF("id", "name", "ts", "partition")
      .write.format("hudi")
      .options(incrOpts)
      .option(HoodieWriteConfig.BASE_FILE_FORMAT.key, HoodieFileFormat.LANCE.name())
      .option(HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key, classOf[DefaultSparkRecordMerger].getName)
      .mode(SaveMode.Append)
      .save(tablePath)

    val incrDf = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "000")
      .load(tablePath)
    val incrRows = incrDf.select("id", "name").collect().map(r => (r.getString(0), r.getString(1))).toSet
    assertEquals(Set(("1", "alice"), ("2", "bob"), ("3", "charlie")), incrRows)
  }
}
