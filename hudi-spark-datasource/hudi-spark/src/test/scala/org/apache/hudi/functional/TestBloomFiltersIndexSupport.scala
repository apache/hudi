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

import org.apache.hudi.{BloomFiltersIndexSupport, DataSourceReadOptions, DataSourceWriteOptions, ExpressionIndexSupport, HoodieFileIndex, SparkBaseIndexSupport}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.HoodieConversionUtils.toScalaOption
import org.apache.hudi.common.bloom.{BloomFilter, BloomFilterFactory, BloomFilterTypeCode}
import org.apache.hudi.common.config.{HoodieMetadataConfig, HoodieStorageConfig, TypedProperties}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{FileSlice, HoodieTableType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.view.HoodieTableFileSystemView
import org.apache.hudi.common.testutils.HoodieTestDataGenerator.recordsToStrings
import org.apache.hudi.common.util.collection.Pair
import org.apache.hudi.common.util.hash.{FileIndexID, PartitionIndexID}
import org.apache.hudi.config.{HoodieIndexConfig, HoodieLockConfig, HoodieWriteConfig}
import org.apache.hudi.core.read.BaseHoodieTableFileIndex.PartitionPath
import org.apache.hudi.core.transaction.lock.InProcessLockProvider
import org.apache.hudi.hadoop.fs.{HadoopFSUtils, RecordingLocalFileSystem}
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call
import org.apache.hudi.metadata.{HoodieMetadataPayload, HoodieTableMetadata, HoodieTableMetadataUtil}
import org.apache.hudi.testutils.HoodieSparkClientTestBase
import org.apache.hudi.util.{JavaConversions, JFunction}

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Expression, Literal}
import org.apache.spark.sql.functions.{col, not}
import org.apache.spark.sql.types.StringType
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.mockito.ArgumentMatchers
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, times, verify, when}
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer

import java.util.concurrent.atomic.AtomicInteger
import java.util.stream.Collectors

import scala.collection.{mutable, JavaConverters}
import scala.collection.JavaConverters._

class TestBloomFiltersIndexSupport extends HoodieSparkClientTestBase {

  val sqlTempTable = "hudi_tbl_bloom"
  var spark: SparkSession = _
  var instantTime: AtomicInteger = _
  val metadataOpts: Map[String, String] = Map(
    HoodieMetadataConfig.ENABLE.key -> "true",
    HoodieMetadataConfig.ENABLE_METADATA_INDEX_BLOOM_FILTER.key -> "true",
    HoodieMetadataConfig.BLOOM_FILTER_INDEX_FOR_COLUMNS.key -> "_row_key"
  )
  val commonOpts: Map[String, String] = Map(
    "hoodie.insert.shuffle.parallelism" -> "4",
    "hoodie.upsert.shuffle.parallelism" -> "4",
    HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
    RECORDKEY_FIELD.key -> "_row_key",
    PARTITIONPATH_FIELD.key -> "partition",
    HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
    HoodieTableConfig.POPULATE_META_FIELDS.key -> "true"
  ) ++ metadataOpts
  // Disabling column stats also disables partition stats, which could otherwise prune on _row_key first.
  private val bloomPruningOpts = commonOpts ++ Map(
    HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "false",
    DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
  var mergedDfList: List[DataFrame] = List.empty

  @BeforeEach
  override def setUp(): Unit = {
    initPath()
    initQueryIndexConf()
    initSparkContexts()
    initHoodieStorage()
    initTestDataGenerator()

    setTableName("hoodie_test")
    initMetaClient()

    instantTime = new AtomicInteger(1)

    spark = sqlContext.sparkSession
  }

  @AfterEach
  override def tearDown(): Unit = {
    cleanupFileSystem()
    cleanupSparkContexts()
  }

  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testIndexInitialization(tableType: HoodieTableType): Unit = {
    val hudiOpts = commonOpts + (DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name())
    doWriteAndValidateBloomFilters(
      hudiOpts,
      operation = DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL,
      saveMode = SaveMode.Overwrite)
  }

  /**
   * Test case to do a write with updates and then validate file pruning using bloom filters.
   */
  @Test
  def testBloomFiltersIndexFilePruning(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts + (
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")

    doWriteAndValidateBloomFilters(
      hudiOpts,
      operation = DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL,
      saveMode = SaveMode.Overwrite,
      shouldValidate = false)
    doWriteAndValidateBloomFilters(
      hudiOpts,
      operation = DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL,
      saveMode = SaveMode.Append)

    createTempTable(hudiOpts)
    verifyQueryPredicate(hudiOpts, "_row_key")
  }

  /**
   * The bloom index lookup for all candidate files reads each index file no more often than the lookup for a
   * single candidate file does, so the cost does not grow with the number of candidate files sharing an index
   * file group.
   */
  @Test
  def testBloomFilterLookupReadsEachIndexFileOnce(): Unit = {
    val hudiOpts = writeFilesForBloomLookup(Map(
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true",
      HoodieMetadataConfig.METADATA_INDEX_BLOOM_FILTER_FILE_GROUP_COUNT.key -> "2"))
    val recordKey = mergedDfList.head.select("_row_key").head().getString(0)
    val recordingMetaClient = createRecordingMetaClient()
    val support = new BloomFiltersIndexSupport(spark, metadataConfig(hudiOpts), recordingMetaClient)

    assertBloomLookupReadsEachIndexFileOnce(support, recordingMetaClient, hudiOpts,
      HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS, EqualTo(attribute("_row_key"), Literal(recordKey)), Seq(recordKey))
  }

  /**
   * Same as [[testBloomFilterLookupReadsEachIndexFileOnce]] for a bloom filter expression index.
   */
  @Test
  def testExpressionBloomFilterLookupReadsEachIndexFileOnce(): Unit = {
    val hudiOpts = writeFilesForBloomLookup(Map(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true"))
    val tableName = "hudi_tbl_bloom_expr"
    spark.sql(s"create table $tableName using hudi location '$basePath'")
    try {
      spark.conf.set(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key, classOf[InProcessLockProvider].getName)
      spark.sql(s"create index idx_rider on $tableName using bloom_filters(rider)")
    } finally {
      spark.conf.unset(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key)
    }
    val rider = mergedDfList.head.select("rider").head().getString(0)
    val recordingMetaClient = createRecordingMetaClient()
    val support = new ExpressionIndexSupport(spark, spark.read.format("hudi").load(basePath).schema,
      metadataConfig(hudiOpts), recordingMetaClient)

    assertBloomLookupReadsEachIndexFileOnce(support, recordingMetaClient, hudiOpts,
      "expr_index_idx_rider", EqualTo(attribute("rider"), Literal(rider)), Seq(rider))
  }

  /**
   * Candidate files are looked up in batches of at most 64 files; a file without a bloom filter stays a candidate.
   */
  @Test
  def testBloomFilterLookupBatchesCandidateFiles(): Unit = {
    val metadata = mock(classOf[HoodieTableMetadata])
    val bloomFilterWithKey = BloomFilterFactory.createBloomFilter(10, 0.0001, 10, BloomFilterTypeCode.SIMPLE.name)
    bloomFilterWithKey.add("key1")
    val bloomFilterWithoutKey = BloomFilterFactory.createBloomFilter(10, 0.0001, 10, BloomFilterTypeCode.SIMPLE.name)
    val batchSizes = mutable.Buffer[Int]()
    when(metadata.getBloomFilters(any[java.util.List[Pair[String, String]]](), any[String]()))
      .thenAnswer(new Answer[java.util.Map[Pair[String, String], BloomFilter]] {
        override def answer(invocation: InvocationOnMock): java.util.Map[Pair[String, String], BloomFilter] = {
          val requested = invocation.getArgument[java.util.List[Pair[String, String]]](0).asScala
          batchSizes += requested.size
          requested.filter(_.getRight != "f2").map { partitionAndFile =>
            partitionAndFile -> (if (partitionAndFile.getRight == "f1") bloomFilterWithoutKey else bloomFilterWithKey)
          }.toMap.asJava
        }
      })
    class SupportWithMetadata extends BloomFiltersIndexSupport(spark, HoodieMetadataConfig.newBuilder().enable(true).build(), metaClient) {
      override protected lazy val metadataTable: HoodieTableMetadata = metadata

      def candidates(partitionAndFileNames: Seq[(String, String)]): Set[String] =
        getCandidateFilesFromBloomFilters(HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS, partitionAndFileNames, Seq("key1"))
    }
    val fileNames = (0 until 300).map(i => s"f$i")

    assertEquals(fileNames.toSet - "f1", new SupportWithMetadata().candidates(fileNames.map(fileName => ("p1", fileName))))
    assertEquals(Seq(64, 64, 64, 64, 44), batchSizes)
    verify(metadata, times(5)).getBloomFilters(
      any[java.util.List[Pair[String, String]]](), ArgumentMatchers.eq(HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS))
  }

  /**
   * Inserts two batches into new files only, so that there are more base files than index file groups.
   */
  private def writeFilesForBloomLookup(extraOpts: Map[String, String]): Map[String, String] = {
    val hudiOpts = commonOpts ++ extraOpts + ("hoodie.parquet.small.file.limit" -> "0")
    Seq(SaveMode.Overwrite, SaveMode.Append).foreach { saveMode =>
      val batch = recordsToStrings(dataGen.generateInserts(getInstantTime(), 20)).asScala.toSeq
      val batchDf = spark.read.json(spark.sparkContext.parallelize(batch, 2))
      batchDf.cache()
      batchDf.write.format("hudi").options(hudiOpts)
        .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
        .mode(saveMode)
        .save(basePath)
      mergedDfList = mergedDfList :+ batchDf
    }
    metaClient = HoodieTableMetaClient.reload(metaClient)
    hudiOpts
  }

  private def createRecordingMetaClient(): HoodieTableMetaClient = {
    val conf = new Configuration(spark.sparkContext.hadoopConfiguration)
    RecordingLocalFileSystem.register(conf)
    HoodieTableMetaClient.builder().setConf(HadoopFSUtils.getStorageConfWithCopy(conf)).setBasePath(basePath).build()
  }

  private def opensUnder(dir: String): Map[String, Int] =
    RecordingLocalFileSystem.getCalls(Call.operation("open").and(Call.pathContains(dir))).asScala
      .groupBy(_.getPath).map { case (path, calls) => path -> calls.size }

  private def metadataConfig(hudiOpts: Map[String, String]): HoodieMetadataConfig =
    HoodieMetadataConfig.newBuilder().fromProperties(TypedProperties.fromMap(hudiOpts.asJava)).build()

  private def assertBloomLookupReadsEachIndexFileOnce(support: SparkBaseIndexSupport,
                                                      recordingMetaClient: HoodieTableMetaClient,
                                                      hudiOpts: Map[String, String],
                                                      bloomFilterPartition: String,
                                                      dataFilter: Expression,
                                                      keys: Seq[String]): Unit = {
    val indexDir = s"/.hoodie/metadata/$bloomFilterPartition/"
    val fileSlices: Seq[(Option[PartitionPath], Seq[FileSlice])] =
      HoodieFileIndex(spark, metaClient, None, hudiOpts + ("path" -> basePath)).filterFileSlices(Seq.empty, Seq.empty)
    val partitionAndFileNames = fileSlices.flatMap { case (partition, slices) =>
      slices.map(slice => (partition.map(_.getPath).getOrElse(""), slice.getBaseFile.get.getFileName))
    }

    // Look up one file at a time to get the expected candidates and the opens a single-file lookup needs per index file
    val singleLookupOpens = mutable.Map[String, Int]().withDefaultValue(0)
    val summedOpens = mutable.Map[String, Int]().withDefaultValue(0)
    val metadata = recordingMetaClient.getTableFormat.getMetadataFactory.create(
      context, recordingMetaClient.getStorage, metadataConfig(hudiOpts), basePath)
    val expectedCandidates = partitionAndFileNames.filter { case (partition, fileName) =>
      RecordingLocalFileSystem.reset()
      val bloomFilter = metadata.getBloomFilter(partition, fileName, bloomFilterPartition)
      opensUnder(indexDir).foreach { case (path, opens) =>
        singleLookupOpens(path) = math.max(singleLookupOpens(path), opens)
        summedOpens(path) += opens
      }
      !bloomFilter.isPresent || keys.exists(bloomFilter.get.mightContain)
    }.map(_._2).toSet
    metadata.close()
    assertTrue(summedOpens.exists { case (path, opens) => opens > singleLookupOpens(path) },
      s"some index file must serve more than one of the ${partitionAndFileNames.size} candidate files")

    RecordingLocalFileSystem.reset()
    val candidates = support.computeCandidateFileNames(null, Seq(dataFilter), Seq.empty, fileSlices, shouldPushDownFilesFilter = false)
    val lookupOpens = opensUnder(indexDir)
    assertTrue(lookupOpens.nonEmpty, s"the lookup must read $indexDir")
    lookupOpens.foreach { case (path, opens) =>
      assertTrue(opens <= singleLookupOpens(path),
        s"$path opened $opens times, a single-file lookup opens it ${singleLookupOpens(path)} times")
    }
    assertEquals(Some(expectedCandidates), candidates)
    assertTrue(expectedCandidates.nonEmpty && expectedCandidates.size < partitionAndFileNames.size)
  }

  /**
   * Regression for #20668: base-file blooms do not cover new keys in logs. A negative base
   * bloom must not prune a whole base+log slice, and log-only slices must also survive.
   * Layout: base-and-log = base(a) + log(b), base-only = base(c), log-only = log(d).
   */
  @Test
  def testBloomFiltersIndexWithLogOnlyKeys(): Unit = {
    val session = spark
    import session.implicits._

    // One bucket sends b to a's file group. Disable other query indexes and compaction
    // so that metadata bloom pruning is tested against records that remain in logs.
    val opts = bloomPruningOpts ++ Map(
      TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      HoodieIndexConfig.INDEX_TYPE.key -> "BUCKET",
      HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> "1",
      HoodieIndexConfig.BUCKET_QUERY_INDEX.key -> "false",
      "hoodie.compact.inline" -> "false",
      "hoodie.compact.schedule.inline" -> "false")

    Seq(("a", "base-and-log", 1L), ("c", "base-only", 1L)).toDF("_row_key", "partition", "timestamp")
      .write.format("hudi").options(opts)
      .option(OPERATION.key, INSERT_OVERWRITE_OPERATION_OPT_VAL).mode(SaveMode.Overwrite).save(basePath)
    Seq(("b", "base-and-log", 2L)).toDF("_row_key", "partition", "timestamp")
      .write.format("hudi").options(opts)
      .option(OPERATION.key, UPSERT_OPERATION_OPT_VAL).mode(SaveMode.Append).save(basePath)
    // A new bucket would create a base file; INMEMORY allows a genuine log-only insert.
    Seq(("d", "log-only", 2L)).toDF("_row_key", "partition", "timestamp")
      .write.format("hudi").options(opts)
      .option(HoodieIndexConfig.INDEX_TYPE.key, "INMEMORY")
      .option(OPERATION.key, INSERT_OPERATION_OPT_VAL).mode(SaveMode.Append).save(basePath)

    metaClient = HoodieTableMetaClient.reload(metaClient)
    assertFalse(latestBaseBloom(opts, "base-and-log").get.mightContain("b"), "A bloom false positive would mask the pruning bug")

    // The reader's declared index need not match the writer that produced the logs.
    val readOpts = opts + (HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE")
    val fileIndex = HoodieFileIndex(spark, metaClient, None, readOpts + ("path" -> basePath), includeLogFiles = true)
    val filters = Seq(EqualTo(attribute("_row_key"), Literal("b")))
    val retained = fileIndex.filterFileSlices(filters, Seq.empty)
    val slices = retained.flatMap(_._2)
    assertEquals(Set("base-and-log", "log-only"), slices.map(_.getPartitionPath).toSet)
    assertTrue(slices.forall(_.hasLogFiles))
    assertTrue(slices.find(_.getPartitionPath == "log-only").get.getBaseFile.isEmpty)

    // When only log-bearing slices remain, bloom keeps each of them: an answer the lookup passes over for the next index.
    val bloomIndex = new BloomFiltersIndexSupport(spark, getWriteConfig(readOpts).getMetadataConfig, metaClient)
    assertEquals(Some(slices.map(_.getLatestLogFile.get.getFileName).toSet),
      bloomIndex.computeCandidateFileNames(fileIndex, filters, Seq("_row_key"), retained, shouldPushDownFilesFilter = false))

    def query(keys: Seq[String], skipping: Boolean = true): Set[String] = {
      spark.read.format("hudi").options(readOpts)
        .option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, skipping.toString)
        .load(basePath).filter(col("_row_key").isin(keys: _*)).select("_row_key").as[String].collect().toSet
    }

    // Without skipping all four keys are visible. Bloom pruning must preserve both log keys
    // and the base record a in the retained base+log slice (not just its log files).
    val allKeys = Seq("a", "b", "c", "d")
    assertEquals(allKeys.toSet, query(allKeys, skipping = false))
    assertEquals(allKeys.toSet, query(allKeys))
    assertEquals(Set("b"), query(Seq("b")))
    assertEquals(Set("d"), query(Seq("d")))
  }

  @Test
  def testBaseSliceWithMissingBloomIsRetained(): Unit = {
    val session = spark
    import session.implicits._

    def insert(key: String, partition: String, writeBloom: Boolean, mode: SaveMode): Unit = {
      Seq((key, partition, 1L)).toDF("_row_key", "partition", "timestamp")
        .write.format("hudi").options(bloomPruningOpts).option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
        .option(HoodieStorageConfig.PARQUET_WITH_BLOOM_FILTER_ENABLED.key, writeBloom).mode(mode).save(basePath)
    }
    insert("a", "indexed", writeBloom = true, mode = SaveMode.Overwrite)
    insert("b", "unindexed", writeBloom = false, mode = SaveMode.Append)

    metaClient = HoodieTableMetaClient.reload(metaClient)
    assertFalse(latestBaseBloom(bloomPruningOpts, "indexed").get.mightContain("b"))
    assertTrue(latestBaseBloom(bloomPruningOpts, "unindexed").isEmpty)

    // A negative bloom rules out the indexed slice; a missing bloom cannot rule out the other slice.
    val fileIndex = HoodieFileIndex(spark, metaClient, None, bloomPruningOpts + ("path" -> basePath))
    val retained = fileIndex.filterFileSlices(Seq(EqualTo(attribute("_row_key"), Literal("b"))), Seq.empty).flatMap(_._2)
    assertEquals(Seq("unindexed"), retained.map(_.getPartitionPath))
  }

  private def latestBaseBloom(opts: Map[String, String], partition: String): Option[BloomFilter] = {
    val tableMetadata = metadata(getWriteConfig(opts), context)
    val view = new HoodieTableFileSystemView(tableMetadata, metaClient, metaClient.getActiveTimeline)
    try {
      val baseFile = view.getLatestBaseFiles(partition).findFirst().get()
      toScalaOption(tableMetadata.getBloomFilter(partition, baseFile.getFileName))
    } finally {
      view.close()
    }
  }

  private def createTempTable(hudiOpts: Map[String, String]): Unit = {
    val readDf = spark.read.format("hudi").options(hudiOpts).load(basePath)
    readDf.createOrReplaceTempView(sqlTempTable)
  }

  def verifyQueryPredicate(hudiOpts: Map[String, String], columnName: String): Unit = {
    val reckey = mergedDfList.last.limit(1).collect().map(row => row.getAs(columnName).toString)
    val dataFilter = EqualTo(attribute(columnName), Literal(reckey(0)))
    verifyFilePruning(hudiOpts, dataFilter)
  }

  private def attribute(partition: String): AttributeReference = {
    AttributeReference(partition, StringType, true)()
  }


  private def verifyFilePruning(opts: Map[String, String], dataFilter: Expression): Unit = {
    // with data skipping
    val commonOpts = opts + ("path" -> basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)
    var fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts, includeLogFiles = true)
    val filteredPartitionDirectories = fileIndex.listFiles(Seq(), Seq(dataFilter))
    val filteredFilesCount = filteredPartitionDirectories.flatMap(s => s.files).size
    assertTrue(filteredFilesCount < getLatestDataFilesCount(opts))

    // with no data skipping
    fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts + (DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "false"), includeLogFiles = true)
    val filesCountWithNoSkipping = fileIndex.listFiles(Seq(), Seq(dataFilter)).flatMap(s => s.files).size
    assertTrue(filesCountWithNoSkipping == getLatestDataFilesCount(opts))
  }

  private def getLatestDataFilesCount(opts: Map[String, String], includeLogFiles: Boolean = true) = {
    var totalLatestDataFiles = 0L
    getTableFileSystemView(opts).getAllLatestFileSlicesBeforeOrOn(metaClient.getActiveTimeline.lastInstant().get().requestedTime)
      .values()
      .forEach(JFunction.toJavaConsumer[java.util.stream.Stream[FileSlice]]
        (slices => slices.forEach(JFunction.toJavaConsumer[FileSlice](
          slice => totalLatestDataFiles += (if (includeLogFiles) slice.getLogFiles.count() else 0)
            + (if (slice.getBaseFile.isPresent) 1 else 0)))))
    totalLatestDataFiles
  }

  private def getTableFileSystemView(opts: Map[String, String]): HoodieTableFileSystemView = {
    new HoodieTableFileSystemView(metadataWriter(getWriteConfig(opts)).getTableMetadata, metaClient, metaClient.getActiveTimeline)
  }

  private def doWriteAndValidateBloomFilters(hudiOpts: Map[String, String],
                                             operation: String,
                                             saveMode: SaveMode,
                                             shouldValidate: Boolean = true): Unit = {
    var latestBatch: mutable.Buffer[String] = null
    if (operation == UPSERT_OPERATION_OPT_VAL) {
      val instantTime = getInstantTime()
      val records = recordsToStrings(dataGen.generateUniqueUpdates(instantTime, 1))
      records.addAll(recordsToStrings(dataGen.generateInserts(instantTime, 1)))
      latestBatch = records.asScala
    } else if (operation == INSERT_OVERWRITE_OPERATION_OPT_VAL) {
      latestBatch = recordsToStrings(dataGen.generateInsertsForPartition(
        getInstantTime(), 5, dataGen.getPartitionPaths.last)).asScala
    } else {
      latestBatch = recordsToStrings(dataGen.generateInserts(getInstantTime(), 5)).asScala
    }
    val latestBatchDf = spark.read.json(spark.sparkContext.parallelize(latestBatch.toSeq, 2))
    latestBatchDf.cache()
    latestBatchDf.write.format("org.apache.hudi")
      .options(hudiOpts)
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .mode(saveMode)
      .save(basePath)

    metaClient = HoodieTableMetaClient.reload(metaClient)
    calculateMergedDf(latestBatchDf, operation)
    if (shouldValidate) {
      validateBloomFiltersIndex(hudiOpts)
    }
  }

  private def getInstantTime(): String = {
    String.format("%03d", new Integer(instantTime.incrementAndGet()))
  }

  private def validateBloomFiltersIndex(hudiOpts: Map[String, String]): Unit = {
    metaClient = HoodieTableMetaClient.reload(metaClient)
    val writeConfig = getWriteConfig(hudiOpts)
    val metadata = metadataWriter(writeConfig).getTableMetadata
    val readDf = spark.read.format("hudi").load(basePath)
    val rowArr = readDf.collect()

    assertTrue(rowArr.length > 0)

    val bloomFilterMetadataMap = spark.read.format("hudi")
      .load(HoodieTableMetadata.getMetadataTableBasePath(basePath))
      .where("type = 4")
      .select("key", "BloomFilterMetadata")
      .collect()
      .map(row => (row.get(0), row.getStruct(1)))
      .toMap

    for (row <- rowArr) {
      val recordKey: String = row.getAs("_hoodie_record_key")
      val partitionPath: String = row.getAs("_hoodie_partition_path")
      val fileName: String = row.getAs("_hoodie_file_name")
      val commitTime: String = FSUtils.getCommitTime(fileName)
      val bloomFilterRecordKey = HoodieMetadataPayload.getBloomFilterIndexKey(
        new PartitionIndexID(partitionPath), new FileIndexID(fileName))
      // Validate bloom filter record in the metadata table
      assertTrue(bloomFilterMetadataMap.contains(bloomFilterRecordKey))
      assertEquals(commitTime, bloomFilterMetadataMap(bloomFilterRecordKey).get(1))

      // Validate table metadata API fetching the bloom filter
      val bloomFilter = metadata.getBloomFilter(partitionPath, fileName)
      assertTrue(bloomFilter.isPresent, "BloomFilter should be present for " + fileName)
      assertTrue(bloomFilter.get().mightContain(recordKey))
    }
  }

  private def getWriteConfig(hudiOpts: Map[String, String]): HoodieWriteConfig = {
    val props = TypedProperties.fromMap(JavaConverters.mapAsJavaMapConverter(hudiOpts).asJava)
    HoodieWriteConfig.newBuilder()
      .withProps(props)
      .withPath(basePath)
      .build()
  }

  private def calculateMergedDf(latestBatchDf: DataFrame, operation: String): DataFrame = {
    val prevDfOpt = mergedDfList.lastOption
    if (prevDfOpt.isEmpty) {
      mergedDfList = mergedDfList :+ latestBatchDf
      sparkSession.emptyDataFrame
    } else {
      if (operation == INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL) {
        mergedDfList = mergedDfList :+ latestBatchDf
        prevDfOpt.get
      } else if (operation == INSERT_OVERWRITE_OPERATION_OPT_VAL) {
        val overwrittenPartitions = latestBatchDf.select("partition")
          .collectAsList().stream().map[String](JavaConversions.getFunction[Row, String](r => r.getString(0))).collect(Collectors.toList[String])
        val prevDf = prevDfOpt.get
        val latestSnapshot = prevDf
          .filter(not(col("partition").isInCollection(overwrittenPartitions)))
          .union(latestBatchDf)
        mergedDfList = mergedDfList :+ latestSnapshot
        prevDf.filter(col("partition").isInCollection(overwrittenPartitions))
      } else {
        val prevDf = prevDfOpt.get
        val prevDfOld = prevDf.join(latestBatchDf, prevDf("_row_key") === latestBatchDf("_row_key")
          && prevDf("partition") === latestBatchDf("partition") && prevDf("trip_type") === latestBatchDf("trip_type"), "leftanti")
        val latestSnapshot = prevDfOld.union(latestBatchDf)
        mergedDfList = mergedDfList :+ latestSnapshot
        sparkSession.emptyDataFrame
      }
    }
  }

}
