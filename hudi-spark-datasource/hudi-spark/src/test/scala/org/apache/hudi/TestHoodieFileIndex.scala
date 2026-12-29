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

package org.apache.hudi

import org.apache.hudi.DataSourceReadOptions.{FILE_INDEX_LISTING_MODE_EAGER, FILE_INDEX_LISTING_MODE_LAZY, QUERY_TYPE, QUERY_TYPE_SNAPSHOT_OPT_VAL}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.HoodieFileIndex.DataSkippingFailureMode
import org.apache.hudi.client.HoodieJavaWriteClient
import org.apache.hudi.client.common.HoodieJavaEngineContext
import org.apache.hudi.client.utils.SparkPartitionUtils
import org.apache.hudi.common.config.{HoodieConfig, HoodieMetadataConfig, HoodieStorageConfig, TypedProperties}
import org.apache.hudi.common.config.TimestampKeyGeneratorConfig.{INPUT_TIME_UNIT, TIMESTAMP_INPUT_DATE_FORMAT, TIMESTAMP_OUTPUT_DATE_FORMAT, TIMESTAMP_OUTPUT_TIMEZONE_FORMAT, TIMESTAMP_TYPE_FIELD}
import org.apache.hudi.common.engine.EngineType
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{FileSlice, HoodieBaseFile, HoodieRecord, HoodieTableType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.view.HoodieTableFileSystemView
import org.apache.hudi.common.testutils.{HoodieTestDataGenerator, HoodieTestUtils}
import org.apache.hudi.common.testutils.HoodieTestDataGenerator.recordsToStrings
import org.apache.hudi.common.util.PartitionPathEncodeUtils
import org.apache.hudi.common.util.StringUtils.isNullOrEmpty
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieException
import org.apache.hudi.keygen.{ComplexKeyGenerator, CustomKeyGenerator}
import org.apache.hudi.keygen.TimestampBasedAvroKeyGenerator.TimestampType
import org.apache.hudi.keygen.constant.KeyGeneratorType
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration
import org.apache.hudi.testutils.HoodieSparkClientTestBase
import org.apache.hudi.util.JFunction

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, EqualTo, Expression, GetStructField, GreaterThanOrEqual, LessThan, Literal, Or}
import org.apache.spark.sql.execution.datasources.{FileIndex, HadoopFsRelation, LogicalRelation, NoopCache, PartitionDirectory, PartitionedFile}
import org.apache.spark.sql.functions.{lit, struct}
import org.apache.spark.sql.hudi.HoodieSparkSessionExtension
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.junit.jupiter.api.{BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, CsvSource, EnumSource, MethodSource, ValueSource}

import java.util.Properties
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.function.Consumer

import scala.collection.JavaConverters._
import scala.util.Random

class TestHoodieFileIndex extends HoodieSparkClientTestBase with ScalaAssertionSupport with SparkAdapterSupport {
  protected def withRDDPersistenceValidation(f: => Unit): Unit = {
    org.apache.hudi.testutils.SparkRDDValidationUtils.withRDDPersistenceValidation(spark, new org.apache.hudi.testutils.SparkRDDValidationUtils.ThrowingRunnable {
      override def run(): Unit = f
    })
  }

  var spark: SparkSession = _
  val commonOpts = Map(
    "hoodie.insert.shuffle.parallelism" -> "4",
    "hoodie.upsert.shuffle.parallelism" -> "4",
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
    HoodieTableConfig.ORDERING_FIELDS.key() -> "timestamp",
    HoodieWriteConfig.TBL_NAME.key -> "hoodie_test"
  )

  var queryOpts = Map(
    DataSourceReadOptions.QUERY_TYPE.key -> DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL
  )

  override def getSparkSessionExtensionsInjector: common.util.Option[Consumer[SparkSessionExtensions]] =
    toJavaOption(
      Some(
        JFunction.toJavaConsumer((receiver: SparkSessionExtensions) =>
          new HoodieSparkSessionExtension().apply(receiver))))

  @BeforeEach
  override def setUp() {
    setTableName("hoodie_test")
    super.setUp()
    initPath()
    spark = sqlContext.sparkSession
    queryOpts = queryOpts ++ Map("path" -> basePath)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testPartitionSchema(partitionEncode: Boolean): Unit = {
    val props = new Properties()
    props.setProperty(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, String.valueOf(partitionEncode))
    initMetaClient(props)
    val records1 = dataGen.generateInsertsContainsAllPartitions("000", 100)
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1).asScala.toSeq, 2))
    inputDF1.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, partitionEncode)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)
    val fileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts)
    assertEquals("partition", fileIndex.partitionSchema.fields.map(_.name).mkString(","))
  }

  /**
   * Unit test for `parsePartitionColumnValues` method in `SparkHoodieTableFileIndex`.
   *
   * This test verifies that the `parsePartitionColumnValues` method correctly returns
   * partition values when the `propsMap` in the table configuration does not contain the
   * expected timestamp configuration key, simulating a `null` scenario. Specifically,
   * this test validates the behavior for the `TIMESTAMP` key generator type, ensuring
   * that the partition path string is passed as `UTF8String` in the result array.
   */
  @Test
  def testParsePartitionValues(): Unit = {
    // Set up table configuration and schema to use TIMESTAMP key generator
    val tableConfig = metaClient.getTableConfig
    tableConfig.setValue(HoodieTableConfig.KEY_GENERATOR_TYPE, KeyGeneratorType.TIMESTAMP.name())
    tableConfig.setValue(HoodieTableConfig.PARTITION_FIELDS, "col1")
    // Define schema with one partition column (col1)
    val fields = List(
      StructField.apply("f1", DataTypes.DoubleType, nullable = true),
      StructField.apply("col1", DataTypes.LongType, nullable = true))
    val schema = StructType.apply(fields)
    // Set partition column and partition path for testing
    val partitionColumns = Array("col1")
    val partitionPath = "2023/10/28"
    val fileIndex = HoodieFileIndex(spark, metaClient, Some(schema), queryOpts)
    // Create file index and validate the result
    val result = fileIndex.parsePartitionColumnValues(partitionColumns, partitionPath)
    assertEquals(1, result.length)
    assertEquals(UTF8String.fromString(partitionPath), result(0))
  }

  @ParameterizedTest
  @MethodSource(Array("keyGeneratorParameters"))
  def testPartitionSchemaForBuiltInKeyGenerator(keyGenerator: String): Unit = {
    val records1 = dataGen.generateInsertsContainsAllPartitions("000", 100)
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1).asScala.toSeq, 2))
    val writer: DataFrameWriter[Row] = inputDF1.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(TIMESTAMP_TYPE_FIELD.key, TimestampType.DATE_STRING.name())
      .option(TIMESTAMP_INPUT_DATE_FORMAT.key, "yyyy/MM/dd")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy-MM-dd")
      .mode(SaveMode.Overwrite)

    if (isNullOrEmpty(keyGenerator)) {
      writer.save(basePath)
    } else {
      writer.option(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key, keyGenerator)
        .save(basePath)
    }

    metaClient = HoodieTableMetaClient.reload(metaClient)
    val fileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts)
    assertEquals("partition", fileIndex.partitionSchema.fields.map(_.name).mkString(","))
  }

  @ParameterizedTest
  @ValueSource(strings = Array(
    "org.apache.hudi.keygen.CustomKeyGenerator",
    "org.apache.hudi.keygen.CustomAvroKeyGenerator"))
  def testPartitionSchemaForCustomKeyGenerator(keyGenerator: String): Unit = {
    val records1 = dataGen.generateInsertsContainsAllPartitions("000", 100)
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1).asScala.toSeq, 2))
    inputDF1.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key, keyGenerator)
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "partition:simple")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)
    val fileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts)
    assertEquals("partition", fileIndex.partitionSchema.fields.map(_.name).mkString(","))
  }

  @Test
  def testPartitionSchemaWithoutKeyGenerator(): Unit = {
    val metaClient = HoodieTestUtils.init(
      storageConf, basePath, HoodieTableType.COPY_ON_WRITE, HoodieTableMetaClient.newTableBuilder()
        .fromMetaClient(this.metaClient)
        .setRecordKeyFields("_row_key")
        .setPartitionFields("partition_path")
        .setTableName("hoodie_test")
        .build())
    val props = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "_row_key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition_path",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "timestamp",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.OPERATION.key -> DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL
    )
    val writeConfig = HoodieWriteConfig.newBuilder()
      .withEngineType(EngineType.JAVA)
      .withPath(basePath)
      .withSchema(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA)
      .withProps(props.asJava)
      .build()
    val context = new HoodieJavaEngineContext(HoodieTestUtils.getDefaultStorageConf)
    val writeClient = new HoodieJavaWriteClient(context, writeConfig)
    val instantTime = writeClient.startCommit()

    val records: java.util.List[HoodieRecord[Nothing]] =
      dataGen.generateInsertsContainsAllPartitions(instantTime, 100)
        .asInstanceOf[java.util.List[HoodieRecord[Nothing]]]
    writeClient.commit(instantTime, writeClient.insert(records, instantTime))
    metaClient.reloadActiveTimeline()

    val fileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts)
    assertEquals("partition_path", fileIndex.partitionSchema.fields.map(_.name).mkString(","))
    writeClient.close()
  }

  @ParameterizedTest
  @CsvSource(Array("true,true", "true,false", "false,true", "false,false"))
  def testPartitionPruneWithPartitionEncode(partitionEncode: Boolean, listLazily: Boolean): Unit = {
    withRDDPersistenceValidation {
      val props = new Properties()
      props.setProperty(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, String.valueOf(partitionEncode))
      initMetaClient(props)
      val partitions = Array("2021/03/08", "2021/03/09", "2021/03/10", "2021/03/11", "2021/03/12")
      val newDataGen = new HoodieTestDataGenerator(partitions)
      val records1 = newDataGen.generateInsertsContainsAllPartitions("000", 100)
      val inputDF1 = spark.read.json(spark.sparkContext.parallelize(recordsToStrings(records1).asScala.toSeq, 2))
      inputDF1.write.format("hudi")
        .options(commonOpts)
        .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
        .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, partitionEncode)
        .mode(SaveMode.Overwrite)
        .save(basePath)
      metaClient = HoodieTableMetaClient.reload(metaClient)

      val listingMode = if (listLazily) FILE_INDEX_LISTING_MODE_LAZY else FILE_INDEX_LISTING_MODE_EAGER

      val opts = queryOpts + (DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> listingMode)
      val fileIndex = HoodieFileIndex(spark, metaClient, None, opts)

      val partitionFilter1 = EqualTo(attribute("partition"), literal("2021/03/08"))
      val partitionName = if (partitionEncode) PartitionPathEncodeUtils.escapePathName("2021/03/08")
      else "2021/03/08"
      val partitionAndFilesAfterPrune = fileIndex.listFiles(Seq(partitionFilter1), Seq.empty)
      assertEquals(1, partitionAndFilesAfterPrune.size)

      val PartitionDirectory(partitionValues, filesInPartition) = partitionAndFilesAfterPrune(0)
      assertEquals(partitionValues.toSeq(Seq(StringType)).mkString(","), "2021/03/08")
      assertEquals(getFileCountInPartitionPath(partitionName), filesInPartition.size)

      val partitionFilter2 = And(
        GreaterThanOrEqual(attribute("partition"), literal("2021/03/08")),
        LessThan(attribute("partition"), literal("2021/03/10"))
      )
      val prunedPartitions = fileIndex.listFiles(Seq(partitionFilter2), Seq.empty)
        .map(_.values.toSeq(Seq(StringType))
          .mkString(","))
        .toList
        .sorted

      assertEquals(List("2021/03/08", "2021/03/09"), prunedPartitions)
    }
  }

  @ParameterizedTest
  @CsvSource(value = Array("lazy,true", "lazy,false",
    "eager,true", "eager,false"))
  def testIndexRefreshesFileSlices(listingModeOverride: String,
                                   useMetadataTable: Boolean): Unit = {
    def getDistinctCommitTimeFromAllFilesInIndex(files: Seq[PartitionDirectory]): Seq[String] = {
      files.flatMap(_.files).map(fileStatus => new HoodieBaseFile(fileStatus.getPath.toString)).map(_.getCommitTime).distinct
    }

    val r = new Random(0xDEED)
    // partition column values are [0, 5)
    val tuples = for (i <- 1 to 1000) yield (r.nextString(1000), r.nextInt(5), r.nextString(1000))

    val writeOpts = commonOpts ++ Map(HoodieMetadataConfig.ENABLE.key -> useMetadataTable.toString)
    val _spark = spark
    import _spark.implicits._
    val inputDF = tuples.toDF("_row_key", "partition", "timestamp")
    inputDF
      .write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    val readOpts = queryOpts ++ Map(
      HoodieMetadataConfig.ENABLE.key -> useMetadataTable.toString,
      DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> listingModeOverride
    )

    metaClient = HoodieTableMetaClient.reload(metaClient)
    val fileIndexFirstWrite = HoodieFileIndex(spark, metaClient, None, readOpts)

    val listFilesAfterFirstWrite = fileIndexFirstWrite.listFiles(Nil, Nil)
    val distinctListOfCommitTimesAfterFirstWrite = getDistinctCommitTimeFromAllFilesInIndex(listFilesAfterFirstWrite)
    val firstWriteCommitTime = metaClient.getActiveTimeline.filterCompletedInstants().lastInstant().get().requestedTime
    assertEquals(1, distinctListOfCommitTimesAfterFirstWrite.size, "Should have only one commit")
    assertEquals(firstWriteCommitTime, distinctListOfCommitTimesAfterFirstWrite.head, "All files should belong to the first existing commit")

    val nextBatch = for (
      i <- 0 to 4
    ) yield (r.nextString(1000), i, r.nextString(1000))

    nextBatch.toDF("_row_key", "partition", "timestamp")
      .write
      .format("hudi")
      .options(writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

    fileIndexFirstWrite.refresh()
    val fileSlicesAfterSecondWrite = fileIndexFirstWrite.listFiles(Nil, Nil)
    val distinctListOfCommitTimesAfterSecondWrite = getDistinctCommitTimeFromAllFilesInIndex(fileSlicesAfterSecondWrite)
    metaClient = HoodieTableMetaClient.reload(metaClient)
    val lastCommitTime = metaClient.getActiveTimeline.filterCompletedInstants().lastInstant().get().requestedTime

    assertEquals(1, distinctListOfCommitTimesAfterSecondWrite.size, "All basefiles affected so all have same commit time")
    assertEquals(lastCommitTime, distinctListOfCommitTimesAfterSecondWrite.head, "All files should be of second commit after index refresh")
  }

  @ParameterizedTest
  @CsvSource(value = Array("lazy,true,true", "lazy,true,false", "lazy,false,true", "lazy,false,false",
    "eager,true,true", "eager,true,false", "eager,false,true", "eager,false,false"))
  def testPartitionPruneWithMultiplePartitionColumns(listingModeOverride: String,
                                                     useMetadataTable: Boolean,
                                                     enablePartitionPathPrefixAnalysis: Boolean): Unit = {
    val _spark = spark
    import _spark.implicits._

    val writerOpts: Map[String, String] = commonOpts ++ Map(
      DataSourceWriteOptions.OPERATION.key -> DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL,
      RECORDKEY_FIELD.key -> "id",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "version",
      PARTITIONPATH_FIELD.key -> "dt,hh",
      HoodieMetadataConfig.ENABLE.key -> useMetadataTable.toString
    )

    val readerOpts: Map[String, String] = queryOpts ++ Map(
      HoodieMetadataConfig.ENABLE.key -> useMetadataTable.toString,
      DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> listingModeOverride,
      DataSourceReadOptions.FILE_INDEX_LISTING_PARTITION_PATH_PREFIX_ANALYSIS_ENABLED.key -> enablePartitionPathPrefixAnalysis.toString
    )

    var fileIndex: HoodieFileIndex = null

    {
      // Case #1: Partition pruning expected to be able to prune partitions successfully (based on provided filters)

      // Test the case the partition column size is equal to the partition directory level.
      val inputDF1 = (for (i <- 0 until 10) yield (i, s"a$i", 10 + i, 10000,
        s"2021-03-0${i % 2 + 1}", "10")).toDF("id", "name", "price", "version", "dt", "hh")

      inputDF1.write.format("hudi")
        .options(writerOpts)
        .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, "false")
        .mode(SaveMode.Overwrite)
        .save(basePath)

      // NOTE: We're init-ing file-index in advance to additionally test refreshing capability
      metaClient = HoodieTableMetaClient.reload(metaClient)
      fileIndex = HoodieFileIndex(spark, metaClient, None, readerOpts)


      val partitionFilters = And(
        EqualTo(attribute("dt"), literal("2021-03-01")),
        EqualTo(attribute("hh"), literal("10"))
      )

      val partitionAndFilesAfterPrune = fileIndex.listFiles(Seq(partitionFilters), Seq.empty)
      assertEquals(1, partitionAndFilesAfterPrune.size)

      val PartitionDirectory(partitionValues, filesAfterPrune) = partitionAndFilesAfterPrune.head
      assertEquals("2021-03-01,10", partitionValues.toSeq(Seq(StringType)).mkString(","))
      assertEquals(getFileCountInPartitionPath("2021-03-01/10"), filesAfterPrune.size)

      val readDF = spark.read.format("hudi").options(readerOpts).load()

      assertEquals(10, readDF.count())
      assertEquals(5, readDF.filter("dt = '2021-03-01' and hh = '10'").count())
    }

    {
      // Case #2: Partition pruning expected to NOT be able to prune partitions successfully (due to
      //          non-encoded slash being used w/in partition-value)

      // Test the case that partition column size not match the partition directory level and
      // partition column size is > 1. We will not trait it as partitioned table when read.
      val inputDF2 = (for (i <- 0 until 10) yield (i, s"a$i", 10 + i, 100 * i + 10000,
        s"2021/03/0${i % 2 + 1}", "10")).toDF("id", "name", "price", "version", "dt", "hh")

      inputDF2.write.format("hudi")
        .options(writerOpts)
        .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, "false")
        .mode(SaveMode.Overwrite)
        .save(basePath)

      fileIndex.refresh()

      val partitionFilter2 = And(
        EqualTo(attribute("dt"), literal("2021/03/01")),
        EqualTo(attribute("hh"), literal("10"))
      )
      // NOTE: That if file-index is in lazy-listing mode and we can't parse partition values, there's no way
      //       to recover from this since Spark by default have to inject partition values parsed from the partition paths.
      if (listingModeOverride == DataSourceReadOptions.FILE_INDEX_LISTING_MODE_LAZY) {
        assertThrows(classOf[HoodieException]) {
          fileIndex.listFiles(Seq(partitionFilter2), Seq.empty)
        }
      } else {
        val partitionAndFilesNoPruning = fileIndex.listFiles(Seq(partitionFilter2), Seq.empty)

        assertEquals(1, partitionAndFilesNoPruning.size)
        // The partition prune would not work for this case, so the partition value it
        // returns is a InternalRow.empty.
        assertTrue(partitionAndFilesNoPruning.forall(_.values.numFields == 0))
        // The returned file size should equal to the whole file size in all the partition paths.
        assertEquals(getFileCountInPartitionPaths("2021/03/01/10", "2021/03/02/10"),
          partitionAndFilesNoPruning.flatMap(_.files).length)

        val readDF = spark.read.format("hudi").options(readerOpts).load()

        assertEquals(10, readDF.count())
        // There are 5 rows in the  dt = 2021/03/01 and hh = 10
        assertEquals(5, readDF.filter("dt = '2021/03/01' and hh ='10'").count())
      }
    }

    {
      // Case #3: Partition pruning expected to be able to prune partitions successfully (slashes
      //          will be URL-encoded inside partition-values)

      val inputDF3 = (for (i <- 0 until 10) yield (i, s"a$i", 10 + i, 100 * i + 10000,
        s"2021/03/0${i % 2 + 1}", "10")).toDF("id", "name", "price", "version", "dt", "hh")

      inputDF3.write.format("hudi")
        .options(writerOpts)
        .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, "true")
        .mode(SaveMode.Overwrite)
        .save(basePath)

      fileIndex.refresh()

      val partitionFilters = And(
        EqualTo(attribute("dt"), literal("2021/03/01")),
        EqualTo(attribute("hh"), literal("10"))
      )

      val partitionAndFilesAfterPrune = fileIndex.listFiles(Seq(partitionFilters), Seq.empty)
      assertEquals(1, partitionAndFilesAfterPrune.size)

      val PartitionDirectory(partitionValues, filesAfterPrune) = partitionAndFilesAfterPrune.head
      assertEquals("2021/03/01,10", partitionValues.toSeq(Seq(StringType)).mkString(","))
      assertEquals(getFileCountInPartitionPath("2021%2F03%2F01/10"), filesAfterPrune.size)

      val readDF = spark.read.format("hudi").options(readerOpts).load()

      assertEquals(10, readDF.count())
      assertEquals(5, readDF.filter("dt = '2021/03/01' and hh = '10'").count())
    }
  }

  /**
   * This test mainly ensures all non-partition-prefix filter can be pushed successfully
   */
  @ParameterizedTest
  @CsvSource(value = Array("true, false", "false, false", "true, true", "false, true"))
  def testPartitionPruneWithMultiplePartitionColumnsWithComplexExpression(useMetadataTable: Boolean,
                                                                          complexExpressionPushDown: Boolean): Unit = {
    val _spark = spark
    import _spark.implicits._

    val partitionNames = Seq("prefix", "dt", "hh", "country")
    val writerOpts: Map[String, String] = commonOpts ++ Map(
      DataSourceWriteOptions.OPERATION.key -> DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL,
      RECORDKEY_FIELD.key -> "id",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "version",
      PARTITIONPATH_FIELD.key -> partitionNames.mkString(","),
      HoodieMetadataConfig.ENABLE.key -> useMetadataTable.toString
    )

    val readerOpts: Map[String, String] = queryOpts ++ Map(
      HoodieMetadataConfig.ENABLE.key -> useMetadataTable.toString,
      DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> "lazy",
      DataSourceReadOptions.FILE_INDEX_LISTING_PARTITION_PATH_PREFIX_ANALYSIS_ENABLED.key -> "true"
    )

    // Add a prefix "default" to ensure `PushDownByPartitionPrefix` not work
    val inputDF1 = (for (i <- 0 until 10) yield (i, s"a$i", 10 + i, 10000,
      "default", s"2021-03-0${i % 2 + 1}", i % 6 + 1, if (i % 2 == 0) "CN" else "SG"))
      .toDF("id", "name", "price", "version", "prefix", "dt", "hh", "country")

    inputDF1.write.format("hudi")
      .options(writerOpts)
      .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, complexExpressionPushDown.toString)
      .option(DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key, complexExpressionPushDown.toString)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    // NOTE: We're init-ing file-index in advance to additionally test refreshing capability
    metaClient = HoodieTableMetaClient.reload(metaClient)
    val fileIndex = HoodieFileIndex(spark, metaClient, None, readerOpts)

    val partitionFilters = EqualTo(attribute("hh"), Literal.create(5))

    val partitionAndFilesAfterPrune = fileIndex.listFiles(Seq(partitionFilters), Seq.empty)
    assertEquals(1, partitionAndFilesAfterPrune.size)

    assertEquals(fileIndex.areAllPartitionPathsCached(), !complexExpressionPushDown)

    val PartitionDirectory(partitionActualValues, filesAfterPrune) = partitionAndFilesAfterPrune.head
    val partitionExpectValues = Seq("default", "2021-03-01", "5", "CN")
    assertEquals(partitionExpectValues.mkString(","), partitionActualValues.toSeq(Seq(StringType)).mkString(","))
    // `hh` is an int partition column, so the value parsed from the path must be typed: the rendered
    // string above cannot tell Integer(5) from UTF8String("5"), getInt can
    assertEquals(5, partitionActualValues.getInt(2))
    assertEquals(getFileCountInPartitionPath(makePartitionPath(partitionNames, partitionExpectValues, complexExpressionPushDown)),
      filesAfterPrune.size)

    val readDF = spark.read.format("hudi").options(readerOpts).load()

    assertEquals(10, readDF.count())
    assertEquals(1, readDF.filter("hh = 5").count())
  }

  @ParameterizedTest
  @CsvSource(value = Array("true", "false"))
  def testFileListingPartitionPrefixAnalysis(enablePartitionPathPrefixAnalysis: Boolean): Unit = {
    val _spark = spark
    import _spark.implicits._
    withRDDPersistenceValidation {
      val writerOpts: Map[String, String] = commonOpts ++ Map(
        DataSourceWriteOptions.OPERATION.key -> DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL,
        RECORDKEY_FIELD.key -> "id",
        HoodieTableConfig.ORDERING_FIELDS.key() -> "version",
        PARTITIONPATH_FIELD.key -> "dt,hh"
      )

      val readerOpts: Map[String, String] = queryOpts ++ Map(
        DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> "eager",
        DataSourceReadOptions.FILE_INDEX_LISTING_PARTITION_PATH_PREFIX_ANALYSIS_ENABLED.key -> enablePartitionPathPrefixAnalysis.toString
      )

      // Test the case the partition column size is equal to the partition directory level.
      val inputDF1 = (for (i <- 0 until 10) yield (i, s"a$i", 10 + i, 10000,
        s"2021/03/0${i % 2 + 1}", s"${i % 3}")).toDF("id", "name", "price", "version", "dt", "hh")

      inputDF1.write.format("hudi")
        .options(writerOpts)
        .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, "false")
        .mode(SaveMode.Overwrite)
        .save(basePath)

      metaClient = HoodieTableMetaClient.reload(metaClient)
      val fileIndex = HoodieFileIndex(spark, metaClient, None, readerOpts)

      val partitionFilters = EqualTo(attribute("dt"), literal("2021/03/01"))
      val partitionAndFilesAfterPrune = fileIndex.listFiles(Seq(partitionFilters), Seq.empty)

      // In this case only partitions nested under `2021-03-01` folder should be listed
      assertEquals(1, partitionAndFilesAfterPrune.size)

      val (partitionValuesSeq, perPartitionFilesSeq) = partitionAndFilesAfterPrune.map {
        case PartitionDirectory(values, files) => (values.toSeq(Seq(StringType)), files)
      }.unzip

      val expectedListedFiles = if (enablePartitionPathPrefixAnalysis) {
        getFileCountInPartitionPaths("2021/03/01/0", "2021/03/01/1", "2021/03/01/2")
      } else {
        fileIndex.allBaseFiles.length
      }

      assertEquals(expectedListedFiles, perPartitionFilesSeq.map(_.size).sum)

      val readDF = spark.read.format("hudi").options(readerOpts).load()

      assertEquals(10, readDF.count())
      assertEquals(3, readDF.filter("hh = '1'").count())
      assertEquals(5, readDF.filter("dt = '2021/03/01'").count())
      assertEquals(1, readDF.filter("dt = '2021/03/01' and hh = '1'").count())
    }
  }

  @ParameterizedTest
  @CsvSource(value = Array("true,true", "true,false", "false,true", "false,false"))
  def testFileListingWithPartitionPrefixPruning(enableMetadataTable: Boolean,
                                                enablePartitionPathPrefixAnalysis: Boolean):
  Unit = {
    val _spark = spark
    import _spark.implicits._

    val writerOpts: Map[String, String] = commonOpts ++ Map(
      DataSourceWriteOptions.OPERATION.key -> DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL,
      HoodieMetadataConfig.ENABLE.key -> enableMetadataTable.toString,
      RECORDKEY_FIELD.key -> "id",
      PARTITIONPATH_FIELD.key -> "region_code,dt",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "price"
    )

    val readerOpts: Map[String, String] = queryOpts ++ Map(
      HoodieMetadataConfig.ENABLE.key -> enableMetadataTable.toString,
      DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> "eager",
      DataSourceReadOptions.FILE_INDEX_LISTING_PARTITION_PATH_PREFIX_ANALYSIS_ENABLED.key -> enablePartitionPathPrefixAnalysis.toString
    )

    // The following partitions are generated:
    // ("1", "2023/01/01"), ("1", "2023/01/02"),
    // ("10", "2023/01/01"), ("10", "2023/01/02"),
    // ("100", "2023/01/01"), ("100", "2023/01/02"),
    // ("2", "2023/01/01"), ("2", "2023/01/02"),
    // ("20", "2023/01/01"), ("20", "2023/01/02"),
    // ("200", "2023/01/01"), ("200", "2023/01/02")
    val inputDF1 = (for (i <- 0 until 100) yield
      (i, s"a$i", 10 + i, s"${if (i < 50) 1 else 2}" + "0" * (i % 3), s"2023/01/0${i % 2 + 1}"))
      .toDF("id", "name", "price", "region_code", "dt")

    inputDF1.write.format("hudi")
      .options(writerOpts)
      .option(DataSourceWriteOptions.URL_ENCODE_PARTITIONING.key, "false")
      .mode(SaveMode.Overwrite)
      .save(basePath)

    metaClient = HoodieTableMetaClient.reload(metaClient)

    // Test getting partition paths in a subset of directories
    val metadata = metaClient.getTableFormat.getMetadataFactory.create(context,
      metaClient.getStorage,
      HoodieMetadataConfig.newBuilder().enable(enableMetadataTable).build(),
      metaClient.getBasePath.toString)
    assertEquals(
      Seq("1/2023/01/01", "1/2023/01/02"),
      metadata.getPartitionPathWithPathPrefixes(Seq("1").asJava).asScala.sorted)
    assertEquals(
      Seq("1/2023/01/01", "1/2023/01/02", "10/2023/01/01", "10/2023/01/02",
        "100/2023/01/01", "100/2023/01/02", "2/2023/01/01", "2/2023/01/02",
        "20/2023/01/01", "20/2023/01/02", "200/2023/01/01", "200/2023/01/02"),
      metadata.getPartitionPathWithPathPrefixes(Seq("").asJava).asScala.sorted)
    assertEquals(
      Seq("1/2023/01/01"),
      metadata.getPartitionPathWithPathPrefixes(Seq("1/2023/01/01").asJava).asScala.sorted)

    val fileIndex = HoodieFileIndex(spark, metaClient, None, readerOpts)
    val readDF = spark.read.format("hudi").options(readerOpts).load()

    // Partition predicates, SQL predicate expression, whether prefix pruning should kick in,
    // expected partitions after pruning with partition prefix
    val testCases = Seq(
      // prefix pruning should kick in
      (Seq(EqualTo(attribute("region_code"), literal("1"))),
        "region_code = '1'",
        enablePartitionPathPrefixAnalysis,
        Seq(("1", "2023/01/01"), ("1", "2023/01/02"))),
      // prefix pruning does not kick in and fall back to full listing
      (Seq(EqualTo(attribute("dt"), literal("2023/01/01"))),
        "dt = '2023/01/01'",
        false,
        Seq(("1", "2023/01/01"), ("10", "2023/01/01"), ("100", "2023/01/01"),
          ("2", "2023/01/01"), ("20", "2023/01/01"), ("200", "2023/01/01"))),
      // Exact matching should kick in
      (Seq(EqualTo(attribute("dt"), literal("2023/01/01")),
        EqualTo(attribute("region_code"), literal("1"))),
        "dt = '2023/01/01' and region_code = '1'",
        enablePartitionPathPrefixAnalysis,
        Seq(("1", "2023/01/01"))),
      // no partition matched
      (Seq(EqualTo(attribute("region_code"), literal("0"))),
        "region_code = '0'",
        enablePartitionPathPrefixAnalysis,
        Seq())
    )

    testCases.foreach(testCase => {
      val partitionAndFilesAfterPruning = fileIndex.listFiles(testCase._1, Seq.empty)
      assertEquals(1, partitionAndFilesAfterPruning.size)
      val (partitionValuesSeq, perPartitionFilesSeq) = partitionAndFilesAfterPruning.map {
        case PartitionDirectory(values, files) =>
          (values.toSeq(Seq(StringType)), files)
      }.unzip
      val partitionPaths = perPartitionFilesSeq.flatten
        .map(file => extractPartitionPathFromFilePath(new StoragePath(file.getPath.toUri)))
        .distinct
        .sorted
      val expectedPartitionPaths = if (testCase._3) {
        testCase._4.map(e => e._1 + "/" + e._2)
      } else {
        fileIndex.allBaseFiles
          .map(file => extractPartitionPathFromFilePath(file.getPath))
          .distinct
          .sorted
      }
      assertEquals(expectedPartitionPaths, partitionPaths)
      assertEquals(
        testCase._4,
        readDF.filter(testCase._2)
          .select("region_code", "dt").distinct().collect()
          .map(row => (row.getString(0), row.getString(1))).sorted.toSeq)
    })
  }

  private def extractPartitionPathFromFilePath(filePath: StoragePath): String = {
    val relativeFilePath = FSUtils.getRelativePartitionPath(metaClient.getBasePath, filePath)
    val names = relativeFilePath.split("/")
    val fileName = names(names.length - 1)
    relativeFilePath.stripSuffix(fileName).stripSuffix("/")
  }

  @ParameterizedTest
  @CsvSource(Array("true,a.b.c", "false,a.b.c", "true,c", "false,c"))
  def testQueryPartitionPathsForNestedPartition(useMetaFileList: Boolean, partitionBy: String): Unit = {
    val inputDF = spark.range(100)
      .withColumn("c", lit("c"))
      .withColumn("b", struct("c"))
      .withColumn("a", struct("b"))
    inputDF.write.format("hudi")
      .options(commonOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(RECORDKEY_FIELD.key, "id")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
      .option(PARTITIONPATH_FIELD.key, partitionBy)
      .option(HoodieMetadataConfig.ENABLE.key(), useMetaFileList)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)
    val fileIndex = HoodieFileIndex(spark, metaClient, None,
      queryOpts ++ Map(HoodieMetadataConfig.ENABLE.key -> useMetaFileList.toString))
    // test if table is partitioned on nested columns, getAllQueryPartitionPaths does not break
    assert(fileIndex.getAllQueryPartitionPaths.get(0).getPath.equals("c"))
  }

  @Test
  def testDataSkippingWhileFileListing(): Unit = {
    val r = new Random(0xDEED)
    val tuples = for (i <- 1 to 1000) yield (i, 1000 - i, r.nextString(5), r.nextInt(4))

    val _spark = spark
    import _spark.implicits._
    val inputDF = tuples.toDF("id", "inv_id", "str", "rand")

    val writeMetadataOpts = Map(
      HoodieMetadataConfig.ENABLE.key -> "true",
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true"
    )

    val opts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      RECORDKEY_FIELD.key -> "id",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "id",
      HoodieTableConfig.POPULATE_META_FIELDS.key -> "true"
    ) ++ writeMetadataOpts

    // If there are any failures in the Data Skipping flow, test should fail
    spark.sqlContext.setConf(DataSkippingFailureMode.configName, DataSkippingFailureMode.Strict.value);

    inputDF.repartition(4)
      .write
      .format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
      .option(HoodieStorageConfig.PARQUET_MAX_FILE_SIZE.key, 100 * 1024)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    metaClient = HoodieTableMetaClient.reload(metaClient)

    case class TestCase(enableMetadata: Boolean,
                        enableColumnStats: Boolean,
                        enableDataSkipping: Boolean,
                        columnStatsProcessingModeOverride: String = null)

    val testCases: Seq[TestCase] =
      TestCase(enableMetadata = false, enableColumnStats = false, enableDataSkipping = false) ::
        TestCase(enableMetadata = false, enableColumnStats = false, enableDataSkipping = true) ::
        TestCase(enableMetadata = true, enableColumnStats = false, enableDataSkipping = true) ::
        TestCase(enableMetadata = false, enableColumnStats = true, enableDataSkipping = true) ::
        TestCase(enableMetadata = true, enableColumnStats = true, enableDataSkipping = true) ::
        TestCase(enableMetadata = true, enableColumnStats = true, enableDataSkipping = true, columnStatsProcessingModeOverride = HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_IN_MEMORY) ::
        TestCase(enableMetadata = true, enableColumnStats = true, enableDataSkipping = true, columnStatsProcessingModeOverride = HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_ENGINE) ::
        Nil

    for (testCase <- testCases) {
      val readMetadataOpts = Map(
        // NOTE: Metadata Table has to be enabled on the read path as well
        HoodieMetadataConfig.ENABLE.key -> testCase.enableMetadata.toString,
        HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> testCase.enableColumnStats.toString,
        HoodieTableConfig.POPULATE_META_FIELDS.key -> "true"
      )

      val props = Map[String, String](
        "path" -> basePath,
        QUERY_TYPE.key -> QUERY_TYPE_SNAPSHOT_OPT_VAL,
        HoodieMetadataConfig.ENABLE.key -> testCase.enableMetadata.toString,
        DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> testCase.enableDataSkipping.toString,
        HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_OVERRIDE.key -> testCase.columnStatsProcessingModeOverride
      ) ++ readMetadataOpts

      val fileIndex = HoodieFileIndex(spark, metaClient, Option.empty, props, NoopCache)

      val allFilesPartitions = fileIndex.listFiles(Seq(), Seq())
      assertEquals(10, allFilesPartitions.head.files.length)

      if (testCase.enableDataSkipping && testCase.enableMetadata) {
        // We're selecting a single file that contains "id" == 1 row, which there should be
        // strictly 1. Given that 1 is minimal possible value, Data Skipping should be able to
        // truncate search space to just a single file
        val dataFilter = EqualTo(AttributeReference("id", IntegerType, nullable = false)(), Literal(1))
        val filteredPartitions = fileIndex.listFiles(Seq(), Seq(dataFilter))
        assertEquals(1, filteredPartitions.head.files.length)
      }
    }
  }

  /**
   * Data skipping on column and partition stats must keep exactly the partitions and file
   * groups holding a matching row. An index read in memory must be evaluated on the driver without launching
   * a Spark job, and no lookup may leave anything persisted.
   */
  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testDataSkippingCandidatesAndSparkJobs(tableType: HoodieTableType): Unit = {
    val schema = StructType(Seq(StructField("id", IntegerType, nullable = false), StructField("opt", LongType),
      StructField("name", StringType), StructField("d", DateType), StructField("ts", LongType, nullable = false),
      StructField("p", StringType, nullable = false)))
    def row(id: Int, opt: java.lang.Long, ts: Long): Row = Row(id, opt, f"$id%04d",
      java.sql.Date.valueOf(java.time.LocalDate.of(2020, 1, 1).plusDays(id)), ts, if (id < 200) "a" else "b")
    // Four files of 100 consecutive ids, two per partition: "opt" is all null in the first and third,
    // mixed in the second and never null in the fourth
    val rows = (0 until 400).map { id =>
      row(id, if ((id / 100 == 1 && id % 2 == 0) || id / 100 == 3) Long.box(id) else null, 0L)
    }
    val writeOpts = Map(
      HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name,
      RECORDKEY_FIELD.key -> "id",
      PARTITIONPATH_FIELD.key -> "p",
      HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
      HoodieMetadataConfig.ENABLE.key -> "true",
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true",
      // "ts" has no statistics
      HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key -> "id,opt,name,d",
      HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key -> "true")
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 4), schema).write.format("hudi").options(writeOpts)
      .option(OPERATION.key, BULK_INSERT_OPERATION_OPT_VAL).mode(SaveMode.Overwrite).save(basePath)
    val fileGroupOfId = spark.read.format("hudi").load(basePath).select("id", HoodieRecord.FILENAME_METADATA_FIELD)
      .collect().map(row => row.getInt(0) -> FSUtils.getFileId(row.getString(1))).toMap
    val allFileGroups = fileGroupOfId.values.toSet
    assertEquals(4, allFileGroups.size)
    // An update adds a log file on MOR holding the only non-null "opt" of the first file group
    spark.createDataFrame(spark.sparkContext.parallelize(Seq(row(10, Long.box(10), 1L)), 1), schema).write.format("hudi")
      .options(writeOpts).option(OPERATION.key, UPSERT_OPERATION_OPT_VAL).mode(SaveMode.Append).save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)
    spark.sqlContext.setConf(DataSkippingFailureMode.configName, DataSkippingFailureMode.Strict.value)

    // Partition stats skip null-count predicates, so those keep every partition
    val nullCountPredicates = Set("opt IS NOT NULL", "opt IS NULL")
    Seq("id > 350", "id = 120", "id IN (5, 250)", "id < 0", "name = '0120'", "name >= '0350'",
      "d < DATE '2020-01-05'", "ts >= 0L AND id > 350", "opt IS NOT NULL", "opt IS NULL"
    ).foreach { predicate =>
      val matching = spark.read.format("hudi").option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, "false")
        .load(basePath).where(predicate).select("id", "p").collect()
      val expectedFileGroups = matching.map(row => fileGroupOfId(row.getInt(0))).toSet
      val expectedPartitions = if (nullCountPredicates.contains(predicate)) Set("a", "b") else matching.map(_.getString(1)).toSet
      assertTrue(expectedFileGroups.size < allFileGroups.size, s"$predicate must be able to skip a file group")
      Seq(HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_IN_MEMORY,
        HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_ENGINE).foreach { mode =>
        val fileIndex = HoodieFileIndex(spark, metaClient, Option.empty, queryOpts ++ Map(
          HoodieMetadataConfig.ENABLE.key -> "true",
          DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true",
          HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_OVERRIDE.key -> mode), NoopCache,
          includeLogFiles = tableType == HoodieTableType.MERGE_ON_READ)
        val filter = HoodieCatalystExpressionUtils.resolveExpr(spark, predicate, fileIndex.schema)
        assertEquals(expectedPartitions, fileIndex.prunePartitionsAndGetFileSlices(Seq(filter), Seq.empty)._2
          .map(_._1.get.getPath).toSet, s"$predicate partitions in $mode mode")
        val persistedBefore = spark.sparkContext.getPersistentRDDs.keySet
        val (slices, jobs) = countSparkJobs(fileIndex.filterFileSlices(Seq(filter), Seq.empty))
        assertEquals(expectedFileGroups, slices.flatMap(_._2).map(_.getFileId).toSet, s"$predicate in $mode mode")
        assertEquals(persistedBefore, spark.sparkContext.getPersistentRDDs.keySet, s"$predicate left data persisted")
        if (mode == HoodieMetadataConfig.COLUMN_STATS_INDEX_PROCESSING_MODE_IN_MEMORY) {
          assertEquals(0, jobs, s"$predicate must not launch a Spark job when the index is read in memory")
        } else {
          assertTrue(jobs > 0, s"$predicate must read the index on the cluster")
        }
      }
    }

    // Index stats are byte-ordered, so a filter on a string of a non-binary collation (Spark 4) keeps every
    // partition and file group, while the other conjuncts still prune
    if (HoodieSparkUtils.gteqSpark4_0) {
      val collated = DataType.fromDDL("STRING COLLATE UTF8_LCASE")
      val fileIndex = HoodieFileIndex(spark, metaClient, Option.empty, queryOpts ++ Map(
        HoodieMetadataConfig.ENABLE.key -> "true",
        DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true"), NoopCache,
        includeLogFiles = tableType == HoodieTableType.MERGE_ON_READ)
      def candidates(filters: Seq[Expression]): (Set[String], Set[String]) = {
        val slices = fileIndex.filterFileSlices(filters, Seq.empty)
        (slices.map(_._1.get.getPath).toSet, slices.flatMap(_._2).map(_.getFileId).toSet)
      }
      val collatedName = EqualTo(AttributeReference("name", collated)(), Literal.create(UTF8String.fromString("0120"), collated))
      val idAbove350 = HoodieCatalystExpressionUtils.resolveExpr(spark, "id > 350", fileIndex.schema)
      assertEquals((Set("a", "b"), allFileGroups), candidates(Seq(collatedName)))
      assertEquals((Set("b"), Set(fileGroupOfId(399))), candidates(Seq(collatedName, idAbove350)))
    }
  }

  /**
   * Partition paths are matched by their bytes, so a partition predicate on a string of a non-binary collation must
   * not narrow the listing to the partition path its literal spells: under UNICODE_AI, 'cafe' also matches 'cafe'
   * with an accent
   */
  @Test
  def testPartitionListingIgnoresPredicatesOnNonBinaryCollations(): Unit = {
    assumeTrue(HoodieSparkUtils.gteqSpark4_0, "Collations only exist on Spark 4")
    val _spark = spark
    import _spark.implicits._
    Seq((1, "cafe"), (2, "caf\u00e9"), (3, "tea")).toDF("id", "p")
      .write.format("hudi")
      .option(HoodieWriteConfig.TBL_NAME.key, "hoodie_test")
      .option(RECORDKEY_FIELD.key, "id")
      .option(PARTITIONPATH_FIELD.key, "p")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)

    val collated = DataType.fromDDL("STRING COLLATE UNICODE_AI")
    // NOTE: The literal comes first so that the comparison takes its collation: the table's partition column is a
    //       plain string, since Hudi does not write collated columns yet
    val filter = EqualTo(Literal.create(UTF8String.fromString("cafe"), collated), AttributeReference("p", collated)())
    val fileIndex = HoodieFileIndex(spark, metaClient, None,
      queryOpts + (DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> FILE_INDEX_LISTING_MODE_LAZY))
    assertEquals(Set("cafe", "caf\u00e9"), fileIndex.listFiles(Seq(filter), Seq.empty).map(_.values.getString(0)).toSet)
  }

  /**
   * The partition filters of a table with the timestamp key generator are rewritten into its output format, and the
   * rewritten literals keep their collation: under UTF8_LCASE, '2021-jan-01' matches the partition '2021-Jan-01'
   */
  @Test
  def testTimestampKeyGeneratorFilterKeepsCollation(): Unit = {
    assumeTrue(HoodieSparkUtils.gteqSpark4_0, "Collations only exist on Spark 4")
    val _spark = spark
    import _spark.implicits._
    Seq((1, "2021-01-01"), (2, "2021-02-01")).toDF("id", "dt")
      .write.format("hudi")
      .option(HoodieWriteConfig.TBL_NAME.key, "hoodie_test")
      .option(RECORDKEY_FIELD.key, "id")
      .option(PARTITIONPATH_FIELD.key, "dt")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
      .option(KEYGENERATOR_CLASS_NAME.key, "org.apache.hudi.keygen.TimestampBasedKeyGenerator")
      .option(TIMESTAMP_TYPE_FIELD.key, TimestampType.DATE_STRING.name())
      .option(TIMESTAMP_INPUT_DATE_FORMAT.key, "yyyy-MM-dd")
      .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy-MMM-dd")
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)

    val collated = DataType.fromDDL("STRING COLLATE UTF8_LCASE")
    def filterOn(value: String): Expression =
      EqualTo(Literal.create(UTF8String.fromString(value), collated), AttributeReference("dt", collated)())
    // '2021-01-01' is converted from the input format, '2021-jan-01' only parses in the output format and is kept
    Seq("2021-01-01" -> "2021-Jan-01", "2021-jan-01" -> "2021-jan-01").foreach { case (value, converted) =>
      val literals = HoodieFileIndex.convertFilterForTimestampKeyGenerator(metaClient, Seq(filterOn(value)))
        .flatMap(_.collect { case literal: Literal => literal })
      assertEquals(Seq((UTF8String.fromString(converted), collated)), literals.map(l => (l.value, l.dataType)))
    }

    // NOTE: The literal comes first so that the comparison takes its collation. Filters are only converted for a file
    //       index that embeds file slices, as the one of a Spark query does
    val fileIndex = HoodieFileIndex(spark, metaClient, None,
      queryOpts + (DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key -> FILE_INDEX_LISTING_MODE_LAZY),
      shouldEmbedFileSlices = true)
    assertEquals(Set("2021-Jan-01"), fileIndex.listFiles(Seq(filterOn("2021-jan-01")), Seq.empty).map(_.values.getString(0)).toSet)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testTimestampPartitionValuesWrittenAsEpochMicros(ansiEnabled: Boolean): Unit = {
    val inputDF = spark.sql(
      """
        |SELECT 1 AS id, timestamp_micros(1123456) AS partitionpath
        |UNION ALL SELECT 2 AS id, timestamp_micros(123456) AS partitionpath
        |UNION ALL SELECT 3 AS id, timestamp_micros(0) AS partitionpath
        |UNION ALL SELECT 4 AS id, timestamp_micros(-1000000) AS partitionpath
        |UNION ALL SELECT 5 AS id, timestamp_micros(1700000000123456) AS partitionpath
        |UNION ALL SELECT 6 AS id, CAST(NULL AS TIMESTAMP) AS partitionpath
        |UNION ALL SELECT 7 AS id, timestamp_micros(2023) AS partitionpath
      """.stripMargin)

    inputDF.write.format("hudi")
      .option(HoodieWriteConfig.TBL_NAME.key, "hoodie_test")
      .option(RECORDKEY_FIELD.key, "id")
      .option(PARTITIONPATH_FIELD.key, "partitionpath")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
      .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)

    val expectedRows = Seq(
      (1, Some(1123456L)),
      (2, Some(123456L)),
      (3, Some(0L)),
      (4, Some(-1000000L)),
      (5, Some(1700000000123456L)),
      (6, None),
      (7, Some(2023L))
    )

    Seq("UTC", "Asia/Kolkata").foreach { zoneId =>
      withSessionConf(Map("spark.sql.ansi.enabled" -> ansiEnabled.toString, "spark.sql.session.timeZone" -> zoneId)) {
        val fileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts)
        assertEquals(
          Set("-1000000", "0", "2023", "1123456", "123456", "1700000000123456", PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH),
          fileIndex.getAllQueryPartitionPaths.asScala.map(_.getPath).toSet)
        assertEquals(1123456L, SparkPartitionUtils.getPartitionFieldVals(
          metaClient.getTableConfig, "1123456", basePath, fileIndex.rawHoodieSchema,
          spark.sparkContext.hadoopConfiguration).head)
        assertEquals(2023L, SparkPartitionUtils.getPartitionFieldVals(
          metaClient.getTableConfig, "2023", basePath, fileIndex.rawHoodieSchema,
          spark.sparkContext.hadoopConfiguration).head)

        val readDF = spark.read.format("hudi").load(basePath)
        val actualRows = readDF.selectExpr("id", "unix_micros(partitionpath)")
          .collect()
          .map(r => (r.getInt(0), if (r.isNullAt(1)) None else Some(r.getLong(1))))
          .sortBy(_._1)
          .toSeq
        assertEquals(expectedRows, actualRows, s"Full scan mismatch for ansi=$ansiEnabled, tz=$zoneId")

        assertEquals(Seq(1),
          readDF.filter("partitionpath = timestamp_micros(1123456)").select("id").collect().map(_.getInt(0)).toSeq)
        assertEquals(Seq(2),
          readDF.filter("partitionpath = timestamp_micros(123456)").select("id").collect().map(_.getInt(0)).toSeq)
        assertEquals(Seq(7),
          readDF.filter("partitionpath = timestamp_micros(2023)").select("id").collect().map(_.getInt(0)).toSeq)
        assertEquals(Seq(4),
          readDF.filter("partitionpath < timestamp_micros(0)").select("id").collect().map(_.getInt(0)).toSeq)
        assertEquals(Seq(6),
          readDF.filter("partitionpath IS NULL").select("id").collect().map(_.getInt(0)).toSeq)
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testTimestampPartitionValuesHiveStyleAndFormattedPaths(ansiEnabled: Boolean): Unit = {
    withSessionConf(Map("spark.sql.ansi.enabled" -> ansiEnabled.toString, "spark.sql.session.timeZone" -> "UTC")) {
      // Hive-style, URL-encoded epoch-micros partitions extracted directly from the partition path
      val hiveStylePath = s"$basePath/epoch_micros_hive_style"
      spark.sql(
        """
          |SELECT 1 AS id, timestamp_micros(1123456) AS partitionpath
          |UNION ALL SELECT 2 AS id, timestamp_micros(123456) AS partitionpath
        """.stripMargin)
        .write.format("hudi")
        .option(HoodieWriteConfig.TBL_NAME.key, "hoodie_test_hive_style")
        .option(RECORDKEY_FIELD.key, "id")
        .option(PARTITIONPATH_FIELD.key, "partitionpath")
        .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
        .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
        .option(HIVE_STYLE_PARTITIONING.key, "true")
        .option(URL_ENCODE_PARTITIONING.key, "true")
        .mode(SaveMode.Overwrite)
        .save(hiveStylePath)

      val hiveStyleRead = spark.read.format("hudi")
        .option(DataSourceReadOptions.EXTRACT_PARTITION_VALUES_FROM_PARTITION_PATH.key, "true")
        .load(hiveStylePath)
      val hiveStyleActual = hiveStyleRead
        .selectExpr("id", "unix_micros(partitionpath)")
        .collect()
        .map(r => (r.getInt(0), r.getLong(1)))
        .sortBy(_._1)
        .toSeq
      assertEquals(Seq((1, 1123456L), (2, 123456L)), hiveStyleActual)
      assertEquals(Seq(1),
        hiveStyleRead.filter("partitionpath = timestamp_micros(1123456)").select("id").collect().map(_.getInt(0)).toSeq)

      // Formatted timestamp partition paths (consistent logical timestamps enabled) still read and prune cleanly.
      // Consistent logical timestamps format through java.sql.Timestamp#toString in the JVM default zone, so align
      // the Spark session timezone with it for the round-trip assertion.
      val formattedPath = s"$basePath/formatted_ts"
      withSessionConf(Map("spark.sql.session.timeZone" -> java.util.TimeZone.getDefault.getID)) {
        spark.sql(
          """
            |SELECT 1 AS id, TIMESTAMP '2023-03-01 01:02:03' AS partitionpath
            |UNION ALL SELECT 2 AS id, TIMESTAMP '2023-03-02 04:05:06' AS partitionpath
          """.stripMargin)
          .write.format("hudi")
          .option(HoodieWriteConfig.TBL_NAME.key, "hoodie_test_formatted")
          .option(RECORDKEY_FIELD.key, "id")
          .option(PARTITIONPATH_FIELD.key, "partitionpath")
          .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
          .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
          .option(KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key, "true")
          .option(URL_ENCODE_PARTITIONING.key, "true")
          .mode(SaveMode.Overwrite)
          .save(formattedPath)

        val formattedRead = spark.read.format("hudi").load(formattedPath)
        assertEquals(Seq(1, 2), formattedRead.select("id").collect().map(_.getInt(0)).sorted.toSeq)
        assertEquals(Seq(2),
          formattedRead.filter("partitionpath = TIMESTAMP '2023-03-02 04:05:06'")
            .select("id").collect().map(_.getInt(0)).toSeq)
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testCustomKeyGeneratorTimestampFormattedYearPartitionPruning(ansiEnabled: Boolean): Unit = {
    withSessionConf(Map("spark.sql.ansi.enabled" -> ansiEnabled.toString, "spark.sql.session.timeZone" -> "UTC")) {
      val customYearPath = s"$basePath/custom_year_ts"
      spark.sql(
        """
          |SELECT 1 AS id, timestamp_micros(1672531200000000) AS ts
          |UNION ALL
          |SELECT 2 AS id, timestamp_micros(1704067200000000) AS ts
        """.stripMargin)
        .write.format("hudi")
        .option(HoodieWriteConfig.TBL_NAME.key, "years")
        .option(RECORDKEY_FIELD.key, "id")
        .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
        .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
        .option(KEYGENERATOR_CLASS_NAME.key, classOf[CustomKeyGenerator].getName)
        .option(PARTITIONPATH_FIELD.key, "ts:timestamp")
        .option(KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key, "true")
        .option(TIMESTAMP_TYPE_FIELD.key, TimestampType.SCALAR.name)
        .option(INPUT_TIME_UNIT.key, TimeUnit.MICROSECONDS.name)
        .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy")
        .option(TIMESTAMP_OUTPUT_TIMEZONE_FORMAT.key, "UTC")
        .option(HoodieMetadataConfig.ENABLE.key, "false")
        .mode(SaveMode.Overwrite)
        .save(customYearPath)

      val tableMetaClient = HoodieTableMetaClient.builder()
        .setConf(storageConf)
        .setBasePath(customYearPath)
        .build()
      val fileIndex = HoodieFileIndex(spark, tableMetaClient, None,
        queryOpts + ("path" -> customYearPath, HoodieMetadataConfig.ENABLE.key -> "false"))
      assertEquals(Set("2023", "2024"), fileIndex.getAllQueryPartitionPaths.asScala.map(_.getPath).toSet)
      assertEquals(1672531200000000L, SparkPartitionUtils.getPartitionFieldVals(
        tableMetaClient.getTableConfig, "2023", customYearPath, fileIndex.rawHoodieSchema,
        spark.sparkContext.hadoopConfiguration).head)

      def verifyYearQueries(listingMode: String, prefixAnalysisEnabled: Boolean): Unit = {
        val df = spark.read.format("hudi")
          .option(HoodieMetadataConfig.ENABLE.key, "false")
          .option(DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key, listingMode)
          .option(DataSourceReadOptions.FILE_INDEX_LISTING_PARTITION_PATH_PREFIX_ANALYSIS_ENABLED.key,
            prefixAnalysisEnabled.toString)
          .load(customYearPath)

        def ids(predicate: String): Seq[Int] =
          df.filter(predicate).select("id").collect().map(_.getInt(0)).sorted.toSeq

        assertEquals(Seq(1), ids("ts = timestamp_micros(1672531200000000)"),
          s"Equality filter mismatch for ansi=$ansiEnabled, listingMode=$listingMode, prefix=$prefixAnalysisEnabled")
        assertEquals(Seq(1),
          ids("ts >= timestamp_micros(1672531200000000) AND ts < timestamp_micros(1672531200000001)"),
          s"Range filter mismatch for ansi=$ansiEnabled, listingMode=$listingMode, prefix=$prefixAnalysisEnabled")
        assertEquals(Seq(1, 2), ids("1 = 1"),
          s"Unfiltered read mismatch for ansi=$ansiEnabled, listingMode=$listingMode, prefix=$prefixAnalysisEnabled")
      }

      verifyYearQueries(FILE_INDEX_LISTING_MODE_LAZY, prefixAnalysisEnabled = true)
      verifyYearQueries(FILE_INDEX_LISTING_MODE_LAZY, prefixAnalysisEnabled = false)
      verifyYearQueries(FILE_INDEX_LISTING_MODE_EAGER, prefixAnalysisEnabled = true)

      // Legacy pre-v8 CustomKeyGenerator tables omit :timestamp from hoodie.table.partition.fields
      val props = new Properties()
      props.setProperty(HoodieTableConfig.PARTITION_FIELDS.key, "ts")
      HoodieTableConfig.update(tableMetaClient.getStorage, tableMetaClient.getMetaPath, props)
      verifyYearQueries(FILE_INDEX_LISTING_MODE_LAZY, prefixAnalysisEnabled = true)
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testCustomKeyGeneratorMixedAndComplexTimestampPartitions(ansiEnabled: Boolean): Unit = {
    withSessionConf(Map("spark.sql.ansi.enabled" -> ansiEnabled.toString, "spark.sql.session.timeZone" -> "UTC")) {
      // CustomKeyGenerator mixing a raw epoch-micros :simple column with a formatted yyyy :timestamp column
      val mixedPath = s"$basePath/custom_mixed_ts"
      spark.sql(
        """
          |SELECT 1 AS id, timestamp_micros(123456) AS ts_raw, timestamp_micros(1672531200000000) AS ts_year
          |UNION ALL
          |SELECT 2 AS id, timestamp_micros(1123456) AS ts_raw, timestamp_micros(1704067200000000) AS ts_year
        """.stripMargin)
        .write.format("hudi")
        .option(HoodieWriteConfig.TBL_NAME.key, "mixed_custom_ts")
        .option(RECORDKEY_FIELD.key, "id")
        .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
        .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
        .option(KEYGENERATOR_CLASS_NAME.key, classOf[CustomKeyGenerator].getName)
        .option(PARTITIONPATH_FIELD.key, "ts_raw:simple,ts_year:timestamp")
        .option(TIMESTAMP_TYPE_FIELD.key, TimestampType.SCALAR.name)
        .option(INPUT_TIME_UNIT.key, TimeUnit.MICROSECONDS.name)
        .option(TIMESTAMP_OUTPUT_DATE_FORMAT.key, "yyyy")
        .option(TIMESTAMP_OUTPUT_TIMEZONE_FORMAT.key, "UTC")
        .mode(SaveMode.Overwrite)
        .save(mixedPath)

      val mixedMetaClient = HoodieTableMetaClient.builder()
        .setConf(storageConf)
        .setBasePath(mixedPath)
        .build()
      val mixedFileIndex = HoodieFileIndex(spark, mixedMetaClient, None, queryOpts + ("path" -> mixedPath))
      assertEquals(Set("123456/2023", "1123456/2024"),
        mixedFileIndex.getAllQueryPartitionPaths.asScala.map(_.getPath).toSet)

      val mixedRead = spark.read.format("hudi").load(mixedPath)
      assertEquals(Seq((1, 123456L, 1672531200000000L), (2, 1123456L, 1704067200000000L)),
        mixedRead.selectExpr("id", "unix_micros(ts_raw)", "unix_micros(ts_year)")
          .collect().map(r => (r.getInt(0), r.getLong(1), r.getLong(2))).sortBy(_._1).toSeq)
      assertEquals(Seq(1),
        mixedRead.filter("ts_raw = timestamp_micros(123456)").select("id").collect().map(_.getInt(0)).toSeq)
      assertEquals(Seq(2),
        mixedRead.filter("ts_year = timestamp_micros(1704067200000000)").select("id").collect().map(_.getInt(0)).toSeq)
      assertEquals(Seq(1),
        mixedRead.filter("ts_raw = timestamp_micros(123456) AND ts_year = timestamp_micros(1672531200000000)")
          .select("id").collect().map(_.getInt(0)).toSeq)

      // ComplexKeyGenerator with composite (region, ts) epoch-micros partition
      val complexPath = s"$basePath/complex_epoch_micros"
      spark.sql(
        """
          |SELECT 1 AS id, 'us' AS region, timestamp_micros(123456) AS ts
          |UNION ALL
          |SELECT 2 AS id, 'eu' AS region, timestamp_micros(1123456) AS ts
        """.stripMargin)
        .write.format("hudi")
        .option(HoodieWriteConfig.TBL_NAME.key, "complex_ts")
        .option(RECORDKEY_FIELD.key, "id")
        .option(HoodieTableConfig.ORDERING_FIELDS.key, "id")
        .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
        .option(KEYGENERATOR_CLASS_NAME.key, classOf[ComplexKeyGenerator].getName)
        .option(PARTITIONPATH_FIELD.key, "region,ts")
        .mode(SaveMode.Overwrite)
        .save(complexPath)

      val complexRead = spark.read.format("hudi").load(complexPath)
      assertEquals(Seq(1),
        complexRead.filter("region = 'us' AND ts = timestamp_micros(123456)").select("id").collect().map(_.getInt(0)).toSeq)
      assertEquals(Seq(2),
        complexRead.filter("ts = timestamp_micros(1123456)").select("id").collect().map(_.getInt(0)).toSeq)
    }
  }

  private def withSessionConf[T](confs: Map[String, String])(f: => T): T = {
    val sessionConf = spark.sessionState.conf
    val previous = confs.keys.map(k => k -> sessionConf.getConfString(k, null)).toMap
    confs.foreach { case (k, v) => sessionConf.setConfString(k, v) }
    try {
      f
    } finally {
      previous.foreach {
        case (k, null) => sessionConf.unsetConf(k)
        case (k, v) => sessionConf.setConfString(k, v)
      }
    }
  }

  /**
   * Returns the result of `f` with the number of Spark jobs it launched. Marker jobs before and after
   * delimit them, since the listener bus delivers events asynchronously but in order.
   */
  private def countSparkJobs[T](f: => T): (T, Int) = {
    val (before, after) = ("count-spark-jobs-before", "count-spark-jobs-after")
    val jobGroups = new ConcurrentLinkedQueue[String]()
    val afterSeen = new CountDownLatch(1)
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        val group = Option(jobStart.properties).flatMap(p => Option(p.getProperty("spark.jobGroup.id"))).getOrElse("")
        jobGroups.add(group)
        if (group == after) {
          afterSeen.countDown()
        }
      }
    }
    def runMarker(group: String): Unit = {
      spark.sparkContext.setJobGroup(group, group)
      try {
        spark.sparkContext.parallelize(Seq(1), 1).count()
      } finally {
        spark.sparkContext.clearJobGroup()
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      runMarker(before)
      val result = f
      runMarker(after)
      assertTrue(afterSeen.await(60, TimeUnit.SECONDS), "Timed out waiting for Spark listener events")
      val groups = jobGroups.asScala.toSeq
      (result, groups.indexOf(after) - groups.indexOf(before) - 1)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  private def attribute(partition: String): AttributeReference = {
    AttributeReference(partition, StringType, true)()
  }

  private def literal(value: String): Literal = {
    Literal.create(value)
  }

  private def getFileCountInPartitionPath(partitionPath: String): Int = {
    metaClient.reloadActiveTimeline()
    val activeInstants = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants
    val fileSystemView = HoodieTableFileSystemView.fileListingBasedFileSystemView(
      new HoodieJavaEngineContext(new HadoopStorageConfiguration(false)), metaClient, activeInstants)
    fileSystemView.getAllBaseFiles(partitionPath).iterator().asScala.toSeq.length
  }

  private def getFileCountInPartitionPaths(partitionPaths: String*): Int = {
    partitionPaths.map(getFileCountInPartitionPath).sum
  }

  private def makePartitionPath(partitionNames: Seq[String],
                                partitionValues: Seq[String],
                                hiveStylePartitioning: Boolean): String = {
    if (hiveStylePartitioning) {
      partitionNames.zip(partitionValues).map {
        case (name, value) => s"$name=$value"
      }.mkString(StoragePath.SEPARATOR)
    } else {
      partitionValues.mkString(StoragePath.SEPARATOR)
    }
  }

  // ---- buildNestedPartitionSchema tests ----

  @ParameterizedTest
  @MethodSource(Array("buildNestedPartitionSchemaCases"))
  def testBuildNestedPartitionSchema(name: String, flat: StructType, expected: StructType): Unit = {
    assertEquals(expected, SparkHoodieTableFileIndex.buildNestedPartitionSchema(flat))
  }

  @Test
  def testBuildNestedPartitionSchemaConflictThrows(): Unit = {
    // "a" as leaf and "a.b" as nested — conflict
    val flat = StructType(Seq(StructField("a", StringType), StructField("a.b", IntegerType)))
    assertThrows(classOf[IllegalStateException]) {
      SparkHoodieTableFileIndex.buildNestedPartitionSchema(flat)
    }
  }

  // ---- extractNestedPartitionFilters tests ----

  @ParameterizedTest
  @MethodSource(Array("extractNestedPartitionFiltersCases"))
  def testExtractNestedPartitionFilters(name: String,
                                        filters: Seq[Expression],
                                        partitionColumns: Set[String],
                                        expected: Seq[Expression]): Unit = {
    assertEquals(expected, HoodieFileIndex.extractNestedPartitionFilters(filters, partitionColumns))
  }


  /**
   * The file index returns one directory per partition for base-file-only slices, so that consumers
   * of the listing see partitions rather than file slices, while slices with log files keep a directory
   * of their own. Split planning stays the same as for one directory per file slice.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testListFilesGroupsFileSlicesByPartition(tableType: HoodieTableType): Unit = {
    val partitionCount = 5
    val commitCount = 3
    val table = writeFileGroups(tableType, partitionCount, commitCount)
    val fileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts,
      includeLogFiles = tableType == HoodieTableType.MERGE_ON_READ, shouldEmbedFileSlices = true)

    val directories = fileIndex.listFiles(Nil, Nil)
    assertDirectoryLayout(directories, partitionCount, partitionCount * commitCount, fileSlicesWithLogFilesCount = 0)
    directories.foreach(directory => assertEquals(commitCount, directory.files.size))
    assertSameSplitPlanning(fileIndex, directories, exactFileOrder = true)

    val snapshot = DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL
    val readOptimized = DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL
    val incremental = DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL
    Seq(snapshot, readOptimized, incremental).foreach { queryType =>
      assertDirectoryLayout(loadFileIndex(queryType).listFiles(Nil, Nil), partitionCount, partitionCount * commitCount,
        fileSlicesWithLogFilesCount = 0)
      assertEquals(table.timestamps.toSeq.sorted, readTimestamps(queryType))
    }

    if (tableType == HoodieTableType.MERGE_ON_READ) {
      // update one record in each of the first two partitions, which appends log files to one file group of each
      val updates = Seq(("key-0-0", 0, "ts-3"), ("key-0-1", 1, "ts-3"))
      upsertToLogFiles(table, updates)
      fileIndex.refresh()

      val directoriesWithLogFiles = fileIndex.listFiles(Nil, Nil)
      assertDirectoryLayout(directoriesWithLogFiles, partitionCount, partitionCount * commitCount - 2, fileSlicesWithLogFilesCount = 2)
      assertSameSplitPlanning(fileIndex, directoriesWithLogFiles, exactFileOrder = false)

      // snapshot and incremental queries merge the log files, while read-optimized queries read the base files only
      val updatedTimestamps = table.timestamps ++ updates.map { case (key, _, timestamp) => key -> timestamp }
      Seq(snapshot, incremental).foreach { queryType =>
        assertDirectoryLayout(loadFileIndex(queryType).listFiles(Nil, Nil), partitionCount, partitionCount * commitCount - 2,
          fileSlicesWithLogFilesCount = 2)
        assertEquals(updatedTimestamps.toSeq.sorted, readTimestamps(queryType))
      }
      assertDirectoryLayout(loadFileIndex(readOptimized).listFiles(Nil, Nil), partitionCount, partitionCount * commitCount,
        fileSlicesWithLogFilesCount = 0)
      assertEquals(table.timestamps.toSeq.sorted, readTimestamps(readOptimized))

      // without embedded file slices, a partition directory lists the base and log files of the partition
      val legacyFileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts, includeLogFiles = true)
      val legacyDirectories = legacyFileIndex.listFiles(Nil, Nil)
      assertEquals(partitionCount, legacyDirectories.size)
      assertFalse(legacyDirectories.exists(_.values.isInstanceOf[HoodiePartitionFileSliceMapping]))
      assertEquals(partitionCount * commitCount + 2, legacyDirectories.map(_.files.size).sum)
    }
  }

  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testListFilesGroupsFileSlicesOfNonPartitionedTable(tableType: HoodieTableType): Unit = {
    val commitCount = 3
    val table = writeFileGroups(tableType, partitionCount = 1, commitCount, partitioned = false)
    val fileIndex = HoodieFileIndex(spark, metaClient, None, queryOpts,
      includeLogFiles = tableType == HoodieTableType.MERGE_ON_READ, shouldEmbedFileSlices = true)

    val directories = fileIndex.listFiles(Nil, Nil)
    assertEquals(1, directories.size)
    assertEquals(commitCount, directories.head.files.size)
    assertFalse(directories.head.values.isInstanceOf[HoodiePartitionFileSliceMapping])
    assertSameSplitPlanning(fileIndex, directories, exactFileOrder = true)

    if (tableType == HoodieTableType.MERGE_ON_READ) {
      val updates = Seq(("key-0-0", 0, "ts-3"))
      upsertToLogFiles(table, updates)
      fileIndex.refresh()

      val directoriesWithLogFiles = fileIndex.listFiles(Nil, Nil)
      assertEquals(2, directoriesWithLogFiles.size)
      assertFalse(directoriesWithLogFiles.head.values.isInstanceOf[HoodiePartitionFileSliceMapping])
      assertEquals(commitCount - 1, directoriesWithLogFiles.head.files.size)
      assertTrue(getMappedSlice(directoriesWithLogFiles.last).hasLogFiles)
      assertEquals((table.timestamps ++ updates.map { case (key, _, timestamp) => key -> timestamp }).toSeq.sorted,
        readTimestamps(DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL))
    }
  }

  /**
   * A table written by [[writeFileGroups]]: its write options, its partition paths, and the timestamp written for each record key.
   */
  private case class FileGroupsTable(writeOpts: Map[String, String], partitionPaths: Seq[String], timestamps: Map[String, String])

  /**
   * Writes `commitCount` inserts, each adding a new file group to every partition, and checks on storage that
   * every partition holds `commitCount` base-file-only slices, which the small file limit of 0 is there to ensure.
   */
  private def writeFileGroups(tableType: HoodieTableType, partitionCount: Int, commitCount: Int,
                              partitioned: Boolean = true): FileGroupsTable = {
    val writeOpts = commonOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name,
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> (if (partitioned) "partition" else ""),
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    val partitionPaths = if (partitioned) (0 until partitionCount).map(_.toString) else Seq("")
    val _spark = spark
    import _spark.implicits._
    val records = (0 until commitCount).flatMap { commit =>
      val tuples = for (i <- 0 until 20) yield (s"key-$commit-$i", i % partitionCount, s"ts-$commit")
      tuples.toDF("_row_key", "partition", "timestamp")
        .write.format("hudi").options(writeOpts)
        .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL)
        .mode(if (commit == 0) SaveMode.Overwrite else SaveMode.Append)
        .save(basePath)
      tuples
    }
    metaClient = HoodieTableMetaClient.reload(metaClient)

    latestFileSlices(partitionPaths).foreach { case (partitionPath, slices) =>
      assertEquals(commitCount, slices.size, s"File groups in partition '$partitionPath'")
      slices.foreach(slice => assertTrue(slice.getBaseFile.isPresent && !slice.hasLogFiles, s"Expected a base-file-only slice: $slice"))
    }
    FileGroupsTable(writeOpts, partitionPaths, records.map { case (key, _, timestamp) => key -> timestamp }.toMap)
  }

  /**
   * Upserts records with existing keys and checks on storage that each update was appended as a log file to
   * its file group, rather than merged into a new base file or written to a new file group.
   */
  private def upsertToLogFiles(table: FileGroupsTable, updates: Seq[(String, Int, String)]): Unit = {
    def baseFiles(slices: Map[String, Seq[FileSlice]]): Set[String] =
      slices.values.flatten.map(_.getBaseFile.get.getPath).toSet
    val baseFilesBeforeUpdate = baseFiles(latestFileSlices(table.partitionPaths))

    val _spark = spark
    import _spark.implicits._
    updates.toDF("_row_key", "partition", "timestamp")
      .write.format("hudi").options(table.writeOpts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)

    val slices = latestFileSlices(table.partitionPaths)
    assertEquals(baseFilesBeforeUpdate, baseFiles(slices))
    val slicesWithLogFiles = slices.values.flatten.filter(_.hasLogFiles).toSeq
    assertEquals(updates.size, slicesWithLogFiles.size)
    slicesWithLogFiles.foreach(slice => assertEquals(1L, slice.getLogFiles.count()))
  }

  /**
   * Lists the latest file slices of the partitions from storage, independent of the file index under test.
   */
  private def latestFileSlices(partitionPaths: Seq[String]): Map[String, Seq[FileSlice]] = {
    val fileSystemView = HoodieTableFileSystemView.fileListingBasedFileSystemView(
      new HoodieJavaEngineContext(new HadoopStorageConfiguration(false)), metaClient,
      metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants)
    try {
      partitionPaths.map(partitionPath =>
        partitionPath -> fileSystemView.getLatestFileSlices(partitionPath).iterator().asScala.toList).toMap
    } finally {
      fileSystemView.close()
    }
  }

  private def readTable(queryType: String): DataFrame = {
    val incrementalOpts = if (queryType == DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL) {
      Map(DataSourceReadOptions.START_COMMIT.key -> "000")
    } else {
      Map.empty[String, String]
    }
    spark.read.format("hudi").option(DataSourceReadOptions.QUERY_TYPE.key, queryType).options(incrementalOpts).load(basePath)
  }

  private def loadFileIndex(queryType: String): FileIndex = {
    readTable(queryType).queryExecution.analyzed.collectFirst {
      case relation: LogicalRelation => relation.relation.asInstanceOf[HadoopFsRelation].location
    }.get
  }

  private def readTimestamps(queryType: String): Seq[(String, String)] = {
    readTable(queryType).select("_row_key", "timestamp").collect().map(row => (row.getString(0), row.getString(1))).toSeq.sorted
  }

  /**
   * Asserts one directory per partition holding all base-file-only slices, plus one directory per file slice with log files.
   */
  private def assertDirectoryLayout(directories: Seq[PartitionDirectory], partitionCount: Int,
                                    baseFileOnlyCount: Int, fileSlicesWithLogFilesCount: Int): Unit = {
    val (perSliceDirectories, perPartitionDirectories) =
      directories.partition(_.values.isInstanceOf[HoodiePartitionFileSliceMapping])
    assertEquals(partitionCount, perPartitionDirectories.size)
    assertEquals(partitionCount, perPartitionDirectories.map(_.values).distinct.size)
    assertEquals(baseFileOnlyCount, perPartitionDirectories.map(_.files.size).sum)
    assertEquals(fileSlicesWithLogFilesCount, perSliceDirectories.size)
    perSliceDirectories.foreach(directory => assertTrue(getMappedSlice(directory).hasLogFiles))
  }

  private def getMappedSlice(directory: PartitionDirectory): FileSlice = {
    assertEquals(1, directory.files.size)
    val fileId = FSUtils.getFileIdFromFilePath(new StoragePath(directory.files.head.getPath.toString))
    directory.values.asInstanceOf[HoodiePartitionFileSliceMapping].getSlice(fileId).get
  }

  /**
   * Asserts that Spark plans the same file partitions from the listed directories as from one directory
   * per file slice. Equal-sized files may swap places between tasks when the order is not exact.
   */
  private def assertSameSplitPlanning(fileIndex: HoodieFileIndex,
                                      directories: Seq[PartitionDirectory],
                                      exactFileOrder: Boolean): Unit = {
    val config = new HoodieConfig(TypedProperties.fromMap(queryOpts.asJava))
    val perSliceDirectories = fileIndex.filterFileSlices(Nil, Nil).flatMap { case (partitionOpt, slices) =>
      slices.map(slice => PartitionDirectoryConverter.convertFileSliceToPartitionDirectory(
        InternalRow.fromSeq(partitionOpt.get.getValues), slice, config))
    }
    assertTrue(perSliceDirectories.size > directories.size)
    val maxSplitBytes = 4 * 1024L
    def plan(dirs: Seq[PartitionDirectory]): Seq[Seq[(String, Long, Long, InternalRow)]] = {
      val files = dirs.flatMap(dir => sparkAdapter.splitFiles(spark, dir, isSplitable = true, maxSplitBytes))
        .sortBy(_.length)(implicitly[Ordering[Long]].reverse)
      sparkAdapter.getFilePartitions(spark, files, maxSplitBytes).map(_.files.toSeq.map(describe))
    }
    val expected = plan(perSliceDirectories)
    val actual = plan(directories)
    assertEquals(expected.size, actual.size)
    if (exactFileOrder) {
      assertEquals(expected, actual)
    } else {
      assertEquals(expected.map(_.map(_._3)), actual.map(_.map(_._3)))
      assertEquals(expected.flatten.sortBy(f => (f._1, f._2)), actual.flatten.sortBy(f => (f._1, f._2)))
    }
  }

  private def describe(file: PartitionedFile): (String, Long, Long, InternalRow) = {
    val partitionValues = file.partitionValues match {
      case mapping: HoodiePartitionFileSliceMapping => mapping.getPartitionValues
      case values => values
    }
    (sparkAdapter.getSparkPartitionedFileUtils.getPathFromPartitionedFile(file).toString, file.start, file.length, partitionValues)
  }
}

object TestHoodieFileIndex {

  def keyGeneratorParameters(): java.util.stream.Stream[Arguments] = {
    java.util.stream.Stream.of(
      Arguments.arguments(null.asInstanceOf[String]),
      Arguments.arguments("org.apache.hudi.keygen.ComplexKeyGenerator"),
      Arguments.arguments("org.apache.hudi.keygen.SimpleKeyGenerator"),
      Arguments.arguments("org.apache.hudi.keygen.TimestampBasedKeyGenerator")
    )
  }

  def buildNestedPartitionSchemaCases(): java.util.stream.Stream[Arguments] = {
    val nested = StructType(Seq(
      StructField("nested_record", StructType(Seq(StructField("level", StringType, nullable = true))), nullable = true)))
    val twoLevel = StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("b", StructType(Seq(StructField("c", IntegerType, nullable = true))), nullable = true))), nullable = true)))
    val siblings = StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("b", StringType, nullable = true),
        StructField("c", IntegerType, nullable = true))), nullable = true)))
    val mixed = StructType(Seq(
      StructField("country", StringType, nullable = true),
      StructField("nested_record", StructType(Seq(StructField("level", StringType, nullable = true))), nullable = true)))
    java.util.stream.Stream.of(
      Arguments.of("empty",
        new StructType(),
        new StructType()),
      Arguments.of("flat",
        StructType(Seq(StructField("country", StringType))),
        StructType(Seq(StructField("country", StringType, nullable = true)))),
      Arguments.of("singleNested",
        StructType(Seq(StructField("nested_record.level", StringType))),
        nested),
      Arguments.of("twoLevelNesting",
        StructType(Seq(StructField("a.b.c", IntegerType))),
        twoLevel),
      Arguments.of("siblingFields",
        StructType(Seq(StructField("a.b", StringType), StructField("a.c", IntegerType))),
        siblings),
      Arguments.of("mixedFlatAndNested",
        StructType(Seq(StructField("country", StringType), StructField("nested_record.level", StringType))),
        mixed)
    )
  }

  def extractNestedPartitionFiltersCases(): java.util.stream.Stream[Arguments] = {
    val levelStruct = StructType(Seq(StructField("level", StringType)))
    val multiFieldStruct = StructType(Seq(
      StructField("nested_int", IntegerType), StructField("level", StringType)))

    val partFilter = EqualTo(
      GetStructField(AttributeReference("nested_record", levelStruct)(), 0, Some("level")),
      Literal("INFO"))
    val dataFilter = EqualTo(AttributeReference("int_field", IntegerType)(), Literal(5))
    val siblingFilter = EqualTo(
      GetStructField(AttributeReference("nested_record", multiFieldStruct)(), 0, Some("nested_int")),
      Literal(10))
    val orFilter = Or(
      EqualTo(GetStructField(AttributeReference("nested_record", levelStruct)(), 0, Some("level")), Literal("INFO")),
      EqualTo(GetStructField(AttributeReference("nested_record", levelStruct)(), 0, Some("level")), Literal("ERROR")))

    java.util.stream.Stream.of(
      Arguments.of("partitionFilterExtractedDataFilterDropped",
        Seq(partFilter, dataFilter), Set("nested_record.level"), Seq(partFilter)),
      Arguments.of("siblingFieldExcluded",
        Seq(siblingFilter), Set("nested_record.level"), Seq.empty[Expression]),
      Arguments.of("orWithOnlyPartitionColumnsExtracted",
        Seq(orFilter), Set("nested_record.level"), Seq(orFilter))
    )
  }
}
