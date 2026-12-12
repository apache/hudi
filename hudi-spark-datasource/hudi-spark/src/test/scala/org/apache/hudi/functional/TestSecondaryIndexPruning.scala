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

import org.apache.hudi.{AvroConversionUtils, DataSourceReadOptions, DataSourceWriteOptions, HoodieFileIndex, HoodieSchemaConversionUtils, HoodieSparkUtils}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.client.{SparkRDDWriteClient, WriteStatus}
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.client.transaction.{BucketIndexConcurrentFileWritesConflictResolutionStrategy, SimpleConcurrentFileWritesConflictResolutionStrategy}
import org.apache.hudi.common.config.{HoodieMetadataConfig, HoodieStorageConfig, RecordMergeMode, TypedProperties}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model._
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.common.table.view.HoodieTableFileSystemView
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.config._
import org.apache.hudi.core.transaction.lock.InProcessLockProvider
import org.apache.hudi.data.HoodieJavaRDD
import org.apache.hudi.exception.{HoodieMetadataIndexException, HoodieWriteConflictException}
import org.apache.hudi.functional.TestSecondaryIndexPruning.{BlockingWriteStatus, SecondaryIndexStreamingWritesTestCase, SecondaryIndexTestCase}
import org.apache.hudi.index.HoodieIndex
import org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory
import org.apache.hudi.metadata._
import org.apache.hudi.metadata.HoodieMetadataPayload.SECONDARY_INDEX_RECORD_KEY_SEPARATOR
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.HoodieSparkTable
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness.getSparkSqlConf
import org.apache.hudi.testutils.SparkClientFunctionalTestHarnessScala
import org.apache.hudi.util.{JavaConversions, JFunction}

import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Expression, Literal}
import org.apache.spark.sql.types.StringType
import org.junit.jupiter.api.{BeforeEach, Tag, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, CsvSource, EnumSource, MethodSource, ValueSource}
import org.junit.jupiter.params.provider.Arguments.arguments
import org.scalatest.Assertions.{assertResult, assertThrows}

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

/**
 * Test cases for secondary index
 */
@Tag("functional-c")
class TestSecondaryIndexPruning extends SparkClientFunctionalTestHarnessScala {

  val metadataOpts: Map[String, String] = Map(
    HoodieMetadataConfig.ENABLE.key -> "true",
    HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true"
  )
  val commonOpts: Map[String, String] = Map(
    "hoodie.insert.shuffle.parallelism" -> "4",
    "hoodie.upsert.shuffle.parallelism" -> "4",
    HoodieWriteConfig.TBL_NAME.key -> "hoodie_test",
    RECORDKEY_FIELD.key -> "record_key_col",
    PARTITIONPATH_FIELD.key -> "partition_key_col",
    HIVE_STYLE_PARTITIONING.key -> "true",
    HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
    HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key() -> "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",
    DataSourceWriteOptions.RECORD_MERGE_MODE.key() -> RecordMergeMode.COMMIT_TIME_ORDERING.name()
  ) ++ metadataOpts
  var mergedDfList: List[DataFrame] = List.empty
  var tableName = "hoodie_"
  var metaClient: HoodieTableMetaClient = _

  override def conf: SparkConf = conf(getSparkSqlConf)

  @BeforeEach
  override def runBeforeEach(): Unit = {
    super.runBeforeEach()
    spark.sql("set hoodie.write.lock.provider = org.apache.hudi.client.transaction.lock.InProcessLockProvider")
  }

  @Test
  def testSecondaryIndexWithoutRecordIndex(): Unit = {
    tableName += "test_secondary_index_without_rli"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // do a couple of inserts
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      // create secondary index without RLI and assert exception
      assertThrows[HoodieMetadataIndexException] {
        spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testSecondaryIndexWithFilters(hoodieTableType: HoodieTableType): Unit = {
    val tableType = hoodieTableType.name()
    val isPartitioned = true
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    val sqlTableType = if (tableType.equals(HoodieTableType.COPY_ON_WRITE.name())) "cow" else "mor"
    tableName += "test_secondary_index_with_filters" + (if (isPartitioned) "_partitioned" else "") + sqlTableType
    val partitionedByClause = if (isPartitioned) "partitioned by(partition_key_col)" else ""

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | $partitionedByClause
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'def', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_not_record_key_col"))
      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
      // validate data skipping with filters on secondary key column
      withSQLConf("hoodie.metadata.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {

        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'abc'")(
          Seq(1, "row1", "abc", "p1")
        )
        verifyQueryPredicate(hudiOpts, "not_record_key_col")

        // create another secondary index on non-string column
        spark.sql(s"create index idx_ts on $tableName (ts)")
        // validate index created successfully
        metaClient = HoodieTableMetaClient.reload(metaClient)
        assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_ts"))
        // validate data skipping
        verifyQueryPredicate(hudiOpts, "ts")
        // validate the secondary index records themselves
        checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
          Seq(s"1${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
          Seq(s"2${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
          Seq(s"3${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3"),
          Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
          Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
          Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
        )
        // update the secondary key column after creating multiple secondary indexes
        spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row1'")
        // validate the secondary index records themselves
        checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
          // row1 record is updated
          Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
          Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
          Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
          Seq(s"1${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
          Seq(s"2${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
          Seq(s"3${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false)
        )
        // validate data and data skipping
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
          Seq(1, "row1", "xyz", "p1")
        )
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where ts = 1")(
          Seq(1, "row1", "xyz", "p1")
        )
        verifyQueryPredicate(hudiOpts, "not_record_key_col", "abc")
        verifyQueryPredicate(hudiOpts, "ts")
      }
    }
  }

  @Test
  def testSecondaryIndexWithNonAsciiSecondaryKeyValues(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> COW_TABLE_TYPE_OPT_VAL,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    tableName += "test_secondary_index_non_ascii_partitioned_cow"

    // These two secondary values have UTF-16 order reversed vs their raw UTF-8 byte order:
    // U+E000 encodes to bytes EE 80 80 while U+20000 encodes to F0 A0 80 80, so U+E000 sorts
    // before U+20000 by UTF-8 bytes; but in UTF-16 the U+20000 surrogate pair (D840 DC00)
    // sorts before the single U+E000 code unit. The fix orders metadata keys by UTF-8 bytes,
    // matching HFile, so both lookups must still resolve to the correct row.
    val bmpVal = new String(Character.toChars(0xE000)) + "acme"
    val astralVal = new String(Character.toChars(0x20000)) + "acme"
    val asciiVal = "acme"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'cow',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // small file limit 0 so each insert lands in its own file, giving data skipping something to prune
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', '$bmpVal', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', '$astralVal', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', '$asciiVal', 'p3')")
      // create secondary index on the column holding the non-ascii values
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_not_record_key_col"))
      // non-ascii secondary values must be preserved verbatim in the secondary index records
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(bmpVal + SECONDARY_INDEX_RECORD_KEY_SEPARATOR + "row1"),
        Seq(astralVal + SECONDARY_INDEX_RECORD_KEY_SEPARATOR + "row2"),
        Seq(asciiVal + SECONDARY_INDEX_RECORD_KEY_SEPARATOR + "row3")
      )
      withSQLConf("hoodie.metadata.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
        // each non-ascii equality predicate must resolve to exactly its own row via the SI prefix lookup
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = '$bmpVal'")(
          Seq(1, "row1", bmpVal, "p1")
        )
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = '$astralVal'")(
          Seq(2, "row2", astralVal, "p2")
        )
        // data skipping must prune files using the non-ascii secondary keys
        verifyFilePruning(hudiOpts, EqualTo(attribute("not_record_key_col"), Literal(bmpVal)))
        verifyFilePruning(hudiOpts, EqualTo(attribute("not_record_key_col"), Literal(astralVal)))
      }
    }
  }

  @Test
  def testCreateAndDropSecondaryIndex(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    tableName += "test_secondary_index_create_drop_partitioned_mor"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'mor',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'def', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
      // drop secondary index
      spark.sql(s"drop index idx_not_record_key_col on $tableName")
      // validate index dropped successfully
      metaClient = HoodieTableMetaClient.reload(metaClient)
      assert(!metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_not_record_key_col"))
      // query metadata table and check no records for secondary index
      assert(spark.sql(s"select * from hudi_metadata('$basePath') where type=7").count() == 0)
    }
  }

  @ParameterizedTest
  @MethodSource(Array("testSecondaryIndexPruningStreamingParameters"))
  def testSecondaryIndexPruningWithUpdates(testCase: SecondaryIndexStreamingWritesTestCase): Unit = {
    val tableType = testCase.tableType
    val isPartitioned = testCase.isPartitioned
    val isStreamingWritesEnabled = testCase.isStreamingWrites
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    val sqlTableType = if (tableType.equals(HoodieTableType.COPY_ON_WRITE.name())) "cow" else "mor"
    tableName += "test_secondary_index_pruning_with_updates" + (if (isPartitioned) "_partitioned" else "") + sqlTableType
    val partitionedByClause = if (isPartitioned) "partitioned by(partition_key_col)" else ""

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",
         |  hoodie.metadata.streaming.write.enabled = '$isStreamingWritesEnabled'
         | )
         | $partitionedByClause
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {

      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'def', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()

      assertEquals(metaClient.getTableConfig.getTableType.name(), tableType)

      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
    }
    // validate data skipping with filters on secondary key column
    withSQLConf("hoodie.metadata.enable" -> "true",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {

      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'abc'")(
        Seq(1, "row1", "abc", "p1")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col")

      // update the secondary key column
      spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row1'")
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )
      // validate data and data skipping
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(1, "row1", "xyz", "p1")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col", "abc")

      // update the secondary key column
      spark.sql(s"update $tableName set not_record_key_col = 'xyz2' where record_key_col = 'row1'")
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"xyz2${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )
      // validate data and data skipping
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(1, "row1", "xyz2", "p1")
      )
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testSecondaryIndexWithAsyncCompaction(isStreamingWritesEnabled: Boolean): Unit = {
    val tableType = "MERGE_ON_READ"
    val isPartitioned = true
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    val sqlTableType = if (tableType.equals(HoodieTableType.COPY_ON_WRITE.name())) "cow" else "mor"
    tableName += "test_async_compaction" + (if (isPartitioned) "_partitioned" else "") + sqlTableType + isStreamingWritesEnabled
    val partitionedByClause = if (isPartitioned) "partitioned by(partition_key_col)" else ""

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",
         |  hoodie.metadata.streaming.write.enabled = '$isStreamingWritesEnabled'
         | )
         | $partitionedByClause
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'def', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()

      assertEquals(metaClient.getTableConfig.getTableType.name(), tableType)

      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
    }
    // validate data skipping with filters on secondary key column
    withSQLConf("hoodie.metadata.enable" -> "true",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'abc'")(
        Seq(1, "row1", "abc", "p1")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col")

      // update the secondary key column
      spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row1'")
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )
      // validate data and data skipping
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(1, "row1", "xyz", "p1")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col", "abc")
    }

    spark.sql(s"refresh table $tableName")
    // Schedule compaction (inflight)
    withSQLConf("hoodie.compact.inline" -> "false",
      "hoodie.compact.inline.max.delta.commits" -> "1") {
      spark.sql(s"schedule compaction on $tableName")
      val compactionRows = spark.sql(s"show compaction on $tableName").collect()
      val compactionInstant = compactionRows(0).getString(0)
      assertTrue(compactionRows.length == 1)

      // update the secondary key column
      spark.sql(s"update $tableName set not_record_key_col = 'xyz3' where record_key_col = 'row1'")
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"xyz3${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )
      // validate data and data skipping
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(1, "row1", "xyz3", "p1")
      )

      // Complete compaction
      spark.sql(s"run compaction on $tableName at $compactionInstant")
      spark.sql(s"refresh table $tableName")

      // Verify compaction
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assertTrue(metaClient.getActiveTimeline.getCommitTimeline.filterCompletedInstants.lastInstant.isPresent)

      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"xyz3${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )
      // validate data and data skipping
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(1, "row1", "xyz3", "p1")
      )
    }
  }

  @ParameterizedTest
  @MethodSource(Array("testSecondaryIndexPruningParameters"))
  def testSecondaryIndexWithPartitionStatsIndex(testCase: SecondaryIndexTestCase): Unit = {
    val tableType = testCase.tableType
    val isPartitioned = testCase.isPartitioned
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    val sqlTableType = if (tableType.equals(HoodieTableType.COPY_ON_WRITE.name())) "cow" else "mor"
    tableName += "test_secondary_index_with_partition_stats_index" + (if (isPartitioned) "_partitioned" else "") + sqlTableType
    val partitionedByClause = if (isPartitioned) "partitioned by(partition_key_col)" else ""
    val partitionStatsEnable = if (isPartitioned)
      s"""
         |'hoodie.metadata.index.partition.stats.enable' = 'true',
         |'hoodie.metadata.index.column.stats.enable' = 'true',
        """.stripMargin else ""
    val columnsToIndex = if (isPartitioned) "'hoodie.metadata.index.column.stats.column.list' = 'name'," else ""

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  name string,
         |  record_key_col string,
         |  secondary_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  $partitionStatsEnable
         |  $columnsToIndex
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | $partitionedByClause
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'gandhi', 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'nehru', 'row2', 'cde', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'patel', 'row3', 'def', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_secondary_key_col on $tableName (secondary_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_secondary_key_col"))
      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
    }
    // validate data skipping with filters on secondary key column
    withSQLConf("hoodie.metadata.enable" -> "true",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
      checkAnswer(s"select ts, record_key_col, secondary_key_col, partition_key_col from $tableName where secondary_key_col = 'abc'")(
        Seq(1, "row1", "abc", "p1")
      )
      verifyQueryPredicate(hudiOpts, "secondary_key_col")

      // create another secondary index on non-string column
      spark.sql(s"create index idx_ts on $tableName (ts)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.reload(metaClient)
      assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_ts"))
      // validate data skipping
      verifyQueryPredicate(hudiOpts, "ts")
      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"1${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"2${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"3${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3"),
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
    }
  }

  /**
   * Test case to write with updates and validate secondary index with multiple writers.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testSecondaryIndexWithConcurrentWrites(tableType: HoodieTableType): Unit = {
    val tableName = "hudi_multi_writer_table_" + tableType.name()

    // Common Hudi options
    val hudiOpts = commonOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name(),
      HoodieWriteConfig.TBL_NAME.key -> tableName,
      HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key() -> WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL.name,
      HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key() -> HoodieFailedWritesCleaningPolicy.LAZY.name,
      HoodieCompactionConfig.INLINE_COMPACT.key() -> "false",
      HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key() -> classOf[InProcessLockProvider].getName,
      HoodieLockConfig.WRITE_CONFLICT_RESOLUTION_STRATEGY_CLASS_NAME.key() -> classOf[SimpleConcurrentFileWritesConflictResolutionStrategy].getName
    )

    // Create the Hudi table
    spark.sql(
      s"""
         |CREATE TABLE $tableName (
         |  ts BIGINT,
         |  record_key_col STRING,
         |  not_record_key_col STRING,
         |  partition_key_col STRING
         |) USING hudi
         | OPTIONS (
         |  primaryKey = 'record_key_col',
         |  orderingFields = 'ts',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | PARTITIONED BY (partition_key_col)
         | LOCATION '$basePath'
       """.stripMargin)
    // Insert some data
    spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
    spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
    // create secondary index
    spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")

    val executor = Executors.newFixedThreadPool(2)
    implicit val executorContext: ExecutionContext = ExecutionContext.fromExecutor(executor)
    val function = new(Int => Boolean) {
      override def apply(writerId: Int): Boolean = {
        try {
          val data = if (writerId == 1) Seq(
            (System.currentTimeMillis(), s"row$writerId", s"value${writerId}_1", s"p$writerId")
          ) else Seq(
            (System.currentTimeMillis(), s"row$writerId", s"value${writerId}_2", s"p$writerId")
          )

          val df = spark.createDataFrame(data).toDF("ts", "record_key_col", "not_record_key_col", "partition_key_col")
          df.write.format("hudi")
            .options(hudiOpts)
            .mode("append")
            .save(basePath)
          true
        } catch {
          case _: HoodieWriteConflictException => false
          case e => throw new Exception("Multi write failed", e)
        }
      }
    }
    // Set up futures for two writers
    val f1 = Future[Boolean] {
      function.apply(1)
    }(executorContext)
    val f2 = Future[Boolean] {
      function.apply(2)
    }(executorContext)

    Await.result(f1, Duration("5 minutes"))
    Await.result(f2, Duration("5 minutes"))

    assertTrue(f1.value.get.get || f2.value.get.get)
    executor.shutdownNow()

    // Query the secondary index metadata
    checkAnswer(
      s"""
         |SELECT key, SecondaryIndexMetadata.isDeleted
         |FROM hudi_metadata('$basePath')
         |WHERE type=7
       """.stripMargin)(
      Seq(s"value1_1${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
      Seq(s"value2_2${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false)
    )
  }

  /**
   * Test case to write with updates and validate secondary index with multiple writers.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testSecondaryIndexWithCompactionAndCleaning(tableType: HoodieTableType): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name(),
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key() -> "1")
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      hudiOpts = hudiOpts ++ Map(
        HoodieCompactionConfig.INLINE_COMPACT.key() -> "true",
        HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key() -> "2",
        HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key() -> "0"
      )
    }
    val sqlTableType = if (tableType == HoodieTableType.COPY_ON_WRITE) "cow" else "mor"
    tableName += "test_secondary_index_pruning_compact_clean_" + sqlTableType

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
         |  ${HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key} = '1',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    var morConf = if (tableType == HoodieTableType.MERGE_ON_READ) {
      Map(
        "hoodie.compact.inline" -> "true",
        "hoodie.compact.inline.max.delta.commits" -> "2",
        "hoodie.metadata.compact.num.delta.commits" -> "15"
      )
    } else {
      Map.empty[String, String]
    }
    morConf = morConf + ("hoodie.parquet.small.file.limit" -> "0")
    withSQLConf(morConf.toSeq: _*) {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'def', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
      // validate data skipping with filters on secondary key column
      withSQLConf(
        "hoodie.metadata.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'abc'")(
          Seq(1, "row1", "abc", "p1")
        )
        verifyQueryPredicate(hudiOpts, "not_record_key_col")

        // update the secondary key column
        spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row1'")
        // validate the secondary index records themselves
        checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
          Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
          Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
          Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
        )
        // validate data and data skipping
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
          Seq(1, "row1", "xyz", "p1")
        )
        verifyQueryPredicate(hudiOpts, "not_record_key_col", "abc")
      }
    }
  }

  /**
   * Test case to write with updates and validate secondary index with multiple writers.
   * Any one table type is enough to test this as we are validating the metadata table.
   */
  @Test
  def testSecondaryIndexWithMDTCompaction(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key() -> "2")
    val tableName = "test_secondary_index_with_mdt_compaction"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'mor',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
         |  ${HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key} = '2',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()

      // do another insert and validate compaction in metadata table
      spark.sql(s"insert into $tableName values(3, 'row3', 'def', 'p2')")
      val metadataTableFSView = HoodieSparkTable.create(getWriteConfig(hudiOpts), context()).getTableMetadata.asInstanceOf[HoodieBackedTableMetadata].getMetadataFileSystemView
      try {
        val compactionTimeline = metadataTableFSView.getVisibleCommitsAndCompactionTimeline.filterCompletedAndCompactionInstants()
        val lastCompactionInstant = compactionTimeline
          .filter(JavaConversions.getPredicate((instant: HoodieInstant) =>
            compactionTimeline.readCommitMetadata(instant)
              .getOperationType == WriteOperationType.COMPACT))
          .lastInstant()
        val compactionBaseFile = metadataTableFSView.getAllBaseFiles("secondary_index_idx_not_record_key_col")
          .filter(JavaConversions.getPredicate((f: HoodieBaseFile) => f.getCommitTime.equals(lastCompactionInstant.get().requestedTime)))
          .findAny()
        assertTrue(compactionBaseFile.isPresent)
      } finally {
        metadataTableFSView.close()
      }

      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1"),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2"),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3")
      )
      // validate data skipping with filters on secondary key column
      withSQLConf("hoodie.metadata.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'abc'")(
          Seq(1, "row1", "abc", "p1")
        )
      }
    }
  }

  /**
   * Test case to write with updates and validate secondary index with EVENT_TIME_ORDERING merge mode.
   */
  @Test
  def testSecondaryIndexWithEventTimeOrderingMerge(): Unit = {
    val tableName = "test_secondary_index_with_event_time_ordering_merge"

    // Create the Hudi table
    spark.sql(
      s"""
         |CREATE TABLE $tableName (
         |  ts BIGINT,
         |  record_key_col STRING,
         |  not_record_key_col STRING,
         |  partition_key_col STRING
         |) USING hudi
         | OPTIONS (
         |  primaryKey = 'record_key_col',
         |  type = 'mor',
         |  orderingFields = 'ts',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true'
         | )
         | PARTITIONED BY (partition_key_col)
         | LOCATION '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      // Insert some data
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")

      // Update the secondary key column with higher ts value
      spark.sql(s"update $tableName set not_record_key_col = 'xyz', ts = 3 where record_key_col = 'row1'")
      // validate data and SI
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(3, "row1", "xyz", "p1")
      )
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )

      // update the secondary key column with higher ts value and to original secondary key value 'abc'
      spark.sql(s"update $tableName set not_record_key_col = 'abc', ts = 4 where record_key_col = 'row1'")
      // validate data and SI
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(4, "row1", "abc", "p1")
      )
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )

      // update the secondary key column with lower ts value, this should be ignored
      spark.sql(s"update $tableName set not_record_key_col = 'xyz', ts = 0 where record_key_col = 'row1'")
      // validate data and SI
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
        Seq(4, "row1", "abc", "p1")
      )
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )
    }
  }

  /**
   * Test case to write with updates and validate secondary index with CUSTOM merge mode using CDC payload.
   */
  @Test
  def testSecondaryIndexWithCustomMergeMode(): Unit = {
    val tableName = "test_secondary_index_with_custom_merge"

    // Create the Hudi table
    spark.sql(
      s"""
         |CREATE TABLE $tableName (
         |  record_key_col BIGINT,
         |  Op STRING,
         |  replicadmstimestamp STRING,
         |  not_record_key_col STRING
         |) USING hudi
         | OPTIONS (
         |  primaryKey = 'record_key_col',
         |  type = 'mor',
         |  orderingFields = 'replicadmstimestamp',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = 'org.apache.hudi.common.model.AWSDmsAvroPayload',
         |  hoodie.datasource.write.keygenerator.class = 'org.apache.hudi.keygen.NonpartitionedKeyGenerator',
         |  hoodie.table.cdc.enabled = 'true',
         |  hoodie.table.cdc.supplemental.logging.mode = 'data_before_after'
         | )
         | LOCATION '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    var extraConf = Map("hoodie.parquet.small.file.limit" -> "0")
    if (HoodieSparkUtils.gteqSpark3_4) {
      extraConf = extraConf + ("spark.sql.defaultColumn.enabled" -> "false")
    }
    withSQLConf(extraConf.toSeq: _*) {
      // Insert some data
      spark.sql(
        s"""|INSERT INTO $tableName(record_key_col, Op, replicadmstimestamp, not_record_key_col) VALUES
            |    (1, 'I', '2023-06-14 15:46:06.953746', 'A'),
            |    (2, 'I', '2023-06-14 15:46:07.953746', 'B'),
            |    (3, 'I', '2023-06-14 15:46:08.953746', 'C');
            |    """.stripMargin)
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")

      // validate data and SI
      checkAnswer(s"select record_key_col, Op, replicadmstimestamp, not_record_key_col from $tableName")(
        Seq(1, "I", "2023-06-14 15:46:06.953746", "A"),
        Seq(2, "I", "2023-06-14 15:46:07.953746", "B"),
        Seq(3, "I", "2023-06-14 15:46:08.953746", "C")
      )
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"A${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}1", false),
        Seq(s"B${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}2", false),
        Seq(s"C${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}3", false)
      )

      // Update the delete Op value for record_key_col = 3
      spark.sql(s"update $tableName set Op = 'D' where record_key_col = 3")

      // validate data and SI
      checkAnswer(s"select record_key_col, Op, replicadmstimestamp, not_record_key_col from $tableName")(
        Seq(1, "I", "2023-06-14 15:46:06.953746", "A"),
        Seq(2, "I", "2023-06-14 15:46:07.953746", "B")
      )
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"A${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}1", false),
        Seq(s"B${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}2", false)
      )
    }
  }

  @Test
  def testSecondaryIndexWithMultipleUpdatesForSameRecord(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key() -> "20")
    val tableName = "test_secondary_index_with_multiple_updates_same_record"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'mor',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
         |  ${HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key} = '20',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'abc', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'hjk', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"hjk${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false)
      )

      // do another insert and validate compaction in metadata table
      spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row3'")
      spark.sql(s"update $tableName set not_record_key_col = 'xyz1' where record_key_col = 'row3'")
      spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row3'")
      spark.sql(s"update $tableName set not_record_key_col = 'xyz2' where record_key_col = 'row3'")
    }

    // validate data skipping with filters on secondary key column
    withSQLConf(
      "hoodie.metadata.enable" -> "true",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col in ('xyz','xyz1')")(

      )
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col in ('xyz','xyz2')")(
        Seq(3, "row3", "xyz2", "p2")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col", "xyz2")
    }
  }

  @Test
  def testSecondaryIndexWithOnlyDeleteLogs(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key() -> "20")
    val tableName = "test_secondary_index_with_only_delete"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'mor',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
         |  ${HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key} = '20',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'hjk', 'p1')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"hjk${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false)
      )

      // do a hard delete
      spark.sql(s"delete from $tableName where record_key_col = 'row2'")
    }
    // validate data skipping with filters on secondary key column
    withSQLConf(
      "hoodie.metadata.enable" -> "true",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col in ('abc')")(
        Seq(1, "row1", "abc", "p1")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col", "abc")
    }
  }

  @Test
  def testSecondaryIndexWithUpdateFollowedByDelete(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key() -> "20")
    val tableName = "test_secondary_index_with_update_and_delete"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'mor',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
         |  ${HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key} = '20',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'def', 'p1')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'hjk', 'p1')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"hjk${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false)
      )

      // few updates for same key
      spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row3'")
      spark.sql(s"update $tableName set not_record_key_col = 'xyz1' where record_key_col = 'row3'")
      spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row2'")
      // delete for same key that was just updated
      spark.sql(s"delete from $tableName where record_key_col = 'row2'")
    }

    // validate data skipping with filters on secondary key column
    withSQLConf(
      "hoodie.metadata.enable" -> "true",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col in ('xyz','xyz1')")(
        Seq(3, "row3", "xyz1", "p1")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col", "xyz1")
      // query with all secondary keys including deleted
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col in ('abc','def','hjk','xyz','xyz1')")(
        Seq(1, "row1", "abc", "p1"),
        Seq(3, "row3", "xyz1", "p1")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col")
    }
  }

  @Test
  def testSecondaryIndexWithSameSecondaryKeyUpdatesForMultipleRecords(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key() -> "20")
    val tableName = "test_secondary_index_with_same_sec_key"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'mor',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
         |  ${HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key} = '20',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'abc', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'hjk', 'p2')")
      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_not_record_key_col"))
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"hjk${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false)
      )

      // do updates for different records with same secondary key
      spark.sql(s"update $tableName set not_record_key_col = 'def' where record_key_col = 'row1'")
      spark.sql(s"update $tableName set not_record_key_col = 'abc' where record_key_col = 'row3'")
      spark.sql(s"update $tableName set not_record_key_col = 'poc' where record_key_col = 'row2'")
    }

    // validate data skipping with filters on secondary key column
    withSQLConf(
      "hoodie.metadata.enable" -> "true",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col in ('abc')")(
        Seq(3, "row3", "abc", "p2")
      )
      verifyQueryPredicate(hudiOpts, "not_record_key_col", "abc")
    }
  }

  /**
   * Test case to write with updates and validate secondary index with clustering.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testSecondaryIndexWithClusteringAndCleaning(tableType: HoodieTableType): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name(),
      HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "1")
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      hudiOpts = hudiOpts ++ Map(
        HoodieClusteringConfig.INLINE_CLUSTERING.key -> "true",
        HoodieClusteringConfig.INLINE_CLUSTERING_MAX_COMMITS.key -> "1",
        HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0"
      )
    }
    val sqlTableType = if (tableType == HoodieTableType.COPY_ON_WRITE) "cow" else "mor"
    tableName += "test_secondary_index_pruning_cluster_clean_" + sqlTableType

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
         |  ${HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key} = '1',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0",
      "hoodie.clustering.inline" -> "true",
      "hoodie.clustering.inline.max.commits" -> "1") {
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()

      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      confirmLastCommitType(ActionType.replacecommit)
      spark.sql(s"insert into $tableName values(2, 'row2', 'cde', 'p2')")
      confirmLastCommitType(ActionType.replacecommit)
      spark.sql(s"insert into $tableName values(3, 'row3', 'def', 'p2')")
      confirmLastCommitType(ActionType.replacecommit)

      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.reload(metaClient)
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false))
      // validate data skipping with filters on secondary key column
      withSQLConf(
        "hoodie.metadata.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        "hoodie.fileIndex.dataSkippingFailureMode" -> "strict"
      ) {
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'abc'")(
          Seq(1, "row1", "abc", "p1")
        )
        verifyQueryPredicate(hudiOpts, "not_record_key_col")

        // update the secondary key column
        spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row1'")
        // validate the secondary index records themselves
        checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
          Seq(s"cde${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
          Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
          Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
        )
        // validate data and data skipping
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where record_key_col = 'row1'")(
          Seq(1, "row1", "xyz", "p1")
        )
        verifyQueryPredicate(hudiOpts, "not_record_key_col")

        // update the secondary key column by update.
        spark.sql(s"update $tableName set not_record_key_col = 'efg' where record_key_col = 'row2'")
        confirmLastCommitType(ActionType.replacecommit)
        // validate the secondary index records themselves
        checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
          Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
          Seq(s"efg${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
          Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false))

        // update the secondary key column by update.
        spark.sql(s"update $tableName set not_record_key_col = 'fgh' where record_key_col = 'row2'")
        confirmLastCommitType(ActionType.replacecommit)
        // validate the secondary index records themselves
        checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
          Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
          Seq(s"fgh${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
          Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false))

        // update the secondary index by delete.
        spark.sql(s"delete from $tableName where record_key_col = 'row3'")
        confirmLastCommitType(ActionType.replacecommit)
        // validate the secondary index records themselves
        checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
          Seq(s"fgh${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
          Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
        )
      }
    }
  }

  private def confirmLastCommitType(actionType: ActionType): Unit = {
    metaClient = HoodieTableMetaClient.reload(metaClient)
    val instants = metaClient.getActiveTimeline.getInstants
    assertFalse(instants.isEmpty)
    assertTrue(instants.get(instants.size - 1).getAction.equals(actionType.name))
  }

  /**
   * 1. Enable secondary index and record_index (files already enabled by default).
   * 2. Do an insert and validate the secondary index initialization.
   * 3. Do an update and validate the secondary index.
   * 4. Do a savepoint and restore, and validate secondary index deleted.
   * 5. Do an update and validate the secondary index is recreated.
   */
  @Test
  def testSecondaryIndexWithSavepointAndRestore(): Unit = {
    val tableName = "test_secondary_index_with_savepoint_and_restore"
    val hudiOpts = commonOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    val sqlTableType = "mor"

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // by setting small file limit to 0, each insert will create a new file
    // need to generate more file for non-partitioned table to test data skipping
    // as the partitioned table will have only one file per partition
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")

      // create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")
      // validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      // validate the secondary index records themselves
      checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1")
      )
      // Do a savepoint
      val firstCompletedInstant = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants().lastInstant()
      val writeClient = new SparkRDDWriteClient(new HoodieSparkEngineContext(jsc), getWriteConfig(hudiOpts))
      writeClient.savepoint(firstCompletedInstant.get().requestedTime, "testUser", "savepoint to first commit")
      writeClient.close()
      val savepointTimestamp = metaClient.reloadActiveTimeline().getSavePointTimeline.filterCompletedInstants().lastInstant().get().requestedTime
      assertEquals(firstCompletedInstant.get().requestedTime, savepointTimestamp)
      // Restore to savepoint
      writeClient.restoreToSavepoint(savepointTimestamp)
      // verify restore completed
      assertTrue(metaClient.reloadActiveTimeline().getRestoreTimeline.lastInstant().isPresent)
      // verify secondary index partition is deleted
      metaClient = HoodieTableMetaClient.reload(metaClient)
      assertFalse(metaClient.getTableConfig.getMetadataPartitions.contains(MetadataPartitionType.PARTITION_STATS.getPartitionPath))
      // however index definition should still be present
      assertTrue(metaClient.getIndexMetadata.isPresent && metaClient.getIndexMetadata.get.getIndexDefinitions.get("secondary_index_idx_not_record_key_col").getIndexType.equals("secondary_index"))

      // update the secondary key column
      spark.sql(s"update $tableName set not_record_key_col = 'xyz' where record_key_col = 'row1'")
      // validate the secondary index records themselves
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"xyz${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false)
      )
    }
  }

  @ParameterizedTest
  @EnumSource(value = classOf[HoodieTableType])
  def testUpdatesReInsertsDeletes(hoodieTableType: HoodieTableType): Unit = {
    val tableType = hoodieTableType.name()
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    val sqlTableType = if (tableType.equals(HoodieTableType.COPY_ON_WRITE.name())) "cow" else "mor"
    val tableName = s"test_updates_reinserts_deletes_$sqlTableType"

    spark.sql(
      s"""
         |CREATE TABLE $tableName (
         |    ts BIGINT,
         |    id STRING,
         |    rider STRING,
         |    driver STRING,
         |    fare DOUBLE,
         |    city STRING,
         |    state STRING
         |) USING HUDI
         | options(
         |    primaryKey ='id',
         |    type = '$sqlTableType',
         |    hoodie.metadata.enable = 'true',
         |    hoodie.metadata.record.index.enable = 'true',
         |    hoodie.datasource.write.recordkey.field = 'id',
         |    hoodie.enable.data.skipping = 'true',
         |    hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | PARTITIONED BY (city, state)
         | location '$basePath'
         |""".stripMargin)

    var sqlConf = Map(
      "hoodie.parquet.small.file.limit" -> "0",
      "hoodie.enable.data.skipping" -> "true",
      "hoodie.metadata.enable" -> "true"
    )
    if (HoodieSparkUtils.gteqSpark3_4) {
      sqlConf = sqlConf + ("spark.sql.defaultColumn.enabled" -> "false")
    }

    withSQLConf(sqlConf.toSeq: _*) {
      spark.sql(
        s"""|INSERT INTO $tableName(ts, id, rider, driver, fare, city, state) VALUES
            |    (1695159649,'trip1','rider-A','driver-K',19.10,'san_francisco','california'),
            |    (1695091554,'trip2','rider-C','driver-M',27.70,'sunnyvale','california'),
            |    (1695332066,'trip3','rider-E','driver-O',93.50,'austin','texas'),
            |    (1695516137,'trip4','rider-F','driver-P',34.15,'houston','texas');
            |    """.stripMargin)
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName;")(
        Seq(1695159649, "trip1", "rider-A", "driver-K", 19.10, "san_francisco", "california"),
        Seq(1695091554, "trip2", "rider-C", "driver-M", 27.70, "sunnyvale", "california"),
        Seq(1695332066, "trip3", "rider-E", "driver-O", 93.50, "austin", "texas"),
        Seq(1695516137, "trip4", "rider-F", "driver-P", 34.15, "houston", "texas"))

      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      spark.sql(s"create index idx_rider_$tableName ON $tableName (rider)")
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName where rider = 'rider-E'")(
        Seq(1695332066, "trip3", "rider-E", "driver-O", 93.50, "austin", "texas"))
      verifyQueryPredicate(hudiOpts, "rider")

      spark.sql(s"create index idx_driver_$tableName ON $tableName (driver)")
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName where driver = 'driver-P'")(
        Seq(1695516137, "trip4", "rider-F", "driver-P", 34.15, "houston", "texas")
      )
      verifyQueryPredicate(hudiOpts, "driver")

      // update such that there are two rider-E records
      spark.sql(s"update $tableName set rider = 'rider-E' where rider = 'rider-F'")
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName where rider = 'rider-E'")(
        Seq(1695332066, "trip3", "rider-E", "driver-O", 93.50, "austin", "texas"),
        Seq(1695516137, "trip4", "rider-E", "driver-P", 34.15, "houston", "texas")
      )
      verifyQueryPredicate(hudiOpts, "rider")

      // delete one of those records
      spark.sql(s"delete from $tableName where id = 'trip4'")
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName where rider = 'rider-E'")(
        Seq(1695332066, "trip3", "rider-E", "driver-O", 93.50, "austin", "texas")
      )

      // reinsert a rider-E record  while changing driver value as well.
      spark.sql(s"insert into $tableName values(1695516137,'trip4','rider-G','driver-Q',34.15,'houston','texas')")
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName where driver = 'driver-Q';")(
        Seq(1695516137, "trip4", "rider-G", "driver-Q", 34.15, "houston", "texas")
      )

      // update two other records to rider-E as well.
      spark.sql(s"update $tableName set rider = 'rider-E' where rider in ('rider-C','rider-G');")
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName where rider = 'rider-E'")(
        Seq(1695091554, "trip2", "rider-E", "driver-M", 27.70, "sunnyvale", "california"),
        Seq(1695332066, "trip3", "rider-E", "driver-O", 93.50, "austin", "texas"),
        Seq(1695516137, "trip4", "rider-E", "driver-Q", 34.15, "houston", "texas")
      )
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName where driver = 'driver-Q'")(
        Seq(1695516137, "trip4", "rider-E", "driver-Q", 34.15, "houston", "texas")
      )
      verifyQueryPredicate(hudiOpts, "rider")
    }
  }

  @Test
  def testSecondaryIndexWithComplexTypes(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    tableName += "test_secondary_index_with_complex_data_types"

    // Create table with complex data types
    spark.sql(
      s"""
         |create table $tableName (
         |  record_key_col string,
         |  array_col array<int>,
         |  map_col map<string, int>,
         |  struct_col struct<field1:int, field2:string>,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)

    // Insert dummy records
    withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
      spark.sql(s"insert into $tableName values ('row1', array(1, 2, 3), map('key1', 10, 'key2', 20), named_struct('field1', 1, 'field2', 'value1'), 'p1')")
      spark.sql(s"insert into $tableName values ('row2', array(4, 5, 6), map('key1', 30, 'key2', 40), named_struct('field1', 2, 'field2', 'value2'), 'p2')")
    }

    // Creation of secondary indexes for complex columns should fail
    val secondaryIndexColumns = Seq("struct_col", "array_col", "map_col")
    secondaryIndexColumns.foreach { col =>
      assertThrows[HoodieMetadataIndexException] {
        spark.sql(s"create index idx_$col on $tableName ($col)")
      }
    }
  }

  @Test
  def testSecondaryIndexWithNestedFields(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    tableName += "test_secondary_index_with_nested_fields"

    // Create table with nested fields
    spark.sql(
      s"""
         |create table $tableName (
         |  record_key_col string,
         |  student struct<
         |    name: struct<first_name:string, last_name:string>,
         |    age: int
         |  >,
         |  ts bigint
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | location '$basePath'
      """.stripMargin)
    // insert initial records
    spark.sql(s"insert into $tableName values('id1', named_struct('name', named_struct('first_name', 'John', 'last_name', 'Doe'), 'age', 20), 1)")
    spark.sql(s"insert into $tableName values('id2', named_struct('name', named_struct('first_name', 'Jane', 'last_name', 'Smith'), 'age', 25), 2)")
    // create secondary index on student.name.last_name field
    spark.sql(s"create index idx_last_name on $tableName (student.name.last_name)")
    // validate index creation
    metaClient = HoodieTableMetaClient.builder()
      .setBasePath(basePath)
      .setConf(HoodieTestUtils.getDefaultStorageConf)
      .build()
    assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_last_name"))
    // validate index records
    checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
      Seq(s"Doe${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id1"),
      Seq(s"Smith${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id2")
    )
    // verify pruning
    checkAnswer(s"select record_key_col, student.name.last_name, ts from $tableName where student.name.last_name = 'Doe'")(
      Seq("id1", "Doe", 1)
    )
    // update nested field
    spark.sql(s"update $tableName set student = named_struct('name', named_struct('first_name', 'John', 'last_name', 'Brown'), 'age', 20) where record_key_col = 'id1'")
    // validate updated index records
    checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
      Seq(s"Brown${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id1", false),
      Seq(s"Smith${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id2", false)
    )
    // verify pruning
    checkAnswer(s"select record_key_col, student.name.last_name, ts from $tableName where student.name.last_name = 'Brown'")(
      Seq("id1", "Brown", 1)
    )
  }

  /**
   * Test Secondary Index with partially failed commit.
   * 1. Create a table and insert some records
   * 2. Create a secondary index on a column
   * 3. Two rounds of Updates the column value for some records
   * 4. Fail the commit partially
   * 5. Validate the secondary index records
   */
  @Test
  def testSecondaryIndexWithPartiallyFailedCommit(): Unit = {
    var hudiOpts = commonOpts
    hudiOpts = hudiOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true")
    tableName += "test_secondary_index_with_partially_failed_commit"

    // Create table and insert some records
    spark.sql(
      s"""
         |create table $tableName (
         |  record_key_col string,
         |  name string,
         |  age int,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey ='record_key_col',
         |  type = 'mor',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(partition_key_col)
         | location '$basePath'
       """.stripMargin)
    // insert initial records
    spark.sql(s"insert into $tableName values('id1', 'John', 30, 'p1')")
    spark.sql(s"insert into $tableName values('id2', 'Jane', 25, 'p2')")
    // create secondary index on name field
    spark.sql(s"create index idx_name on $tableName (name)")
    // validate index creation
    metaClient = HoodieTableMetaClient.builder()
      .setBasePath(basePath)
      .setConf(HoodieTestUtils.getDefaultStorageConf)
      .build()
    assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_name"))
    // validate index records
    checkAnswer(s"select key from hudi_metadata('$basePath') where type=7")(
      Seq(s"John${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id1"),
      Seq(s"Jane${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id2")
    )
    // update name field
    spark.sql(s"update $tableName set name = 'John Doe' where record_key_col = 'id1'")
    // validate updated index records
    checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
      Seq(s"John Doe${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id1", false),
      Seq(s"Jane${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id2", false)
    )
    // do another update
    spark.sql(s"update $tableName set name = 'Jane Doe' where record_key_col = 'id2'")
    // validate updated index records
    checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
      Seq(s"John Doe${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id1", false),
      Seq(s"Jane Doe${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id2", false)
    )
    // fail the commit partially
    metaClient = HoodieTableMetaClient.reload(metaClient)
    deleteLastCompletedCommitFromTimeline(hudiOpts, metaClient)
    // validate index records
    checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
      Seq(s"John Doe${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id1", false),
      Seq(s"Jane${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}id2", false)
    )
  }

  /**
   * A secondary index created through write options includes the changes of the write that creates it, and a
   * bulk_insert adds its records to the index, with streaming metadata writes:
   *  - upsert: the creating write updates the secondary key of an existing key, first written without the record index;
   *  - insert: the creating write inserts a new key;
   *  - first_write: the first write of the table creates it with the record index and the secondary index;
   *  - first_write_orc: the same with ORC base files, whose reader needs the schema of the table before its first commit.
   *    Only the index entries are checked: a query of the table fails in the ORC reader, also without an index;
   *  - second_index: the table already has a secondary index on another column;
   *  - move_partition: the creating write moves a key to another partition;
   *  - bulk_insert: the creating write is a bulk_insert with the row writer;
   *  - bulk_insert_existing_index: a bulk_insert with the row writer into a table with the index;
   *  - bulk_insert_no_row_writer: the creating write is a bulk_insert without the row writer;
   *  - first_bulk_insert_drop_partition_columns: the first write of the table creates it with a bulk_insert with the
   *    row writer that drops the partition columns, whose create handle does not track the secondary index stats;
   *  - first_bulk_insert_drop_partition_columns_partition_index: the same with the index on the partition column, which
   *    the files do not store;
   *  - bulk_insert_commit_time_only: two bulk_inserts with the row writer into a copy-on-write table that populates only
   *    the commit time meta field, whose create handle does not track the secondary index stats. Only the index entries
   *    are checked: the streaming update of the record index gets no record keys from a table that does not populate
   *    them, so data skipping through the secondary index finds no file for the new key.
   * A merge-on-read table writes the updates to log files.
   */
  @ParameterizedTest
  @MethodSource(Array("secondaryIndexCreatedByWriteParameters"))
  def testSecondaryIndexCreatedByWriteIncludesItsChanges(tableType: String, scenario: String): Unit = {
    val hudiOpts = commonOpts - HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> "true",
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    def indexOpts(indexName: String, column: String): Map[String, String] = hudiOpts ++ Map(
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX.name,
      HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> indexName,
      HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> column)
    val createIndexOpts = indexOpts("idx_not_record_key_col", "not_record_key_col")
    def write(rows: Seq[(Long, String, String, String)], opts: Map[String, String], op: String): Unit =
      toDf(rows).write.format("hudi").options(opts).option(OPERATION.key, op).mode("append").save(basePath)

    val rows = Seq((1L, "row1", "abc", "p1"), (2L, "row2", "cde", "p2"))
    val row1Updated = (3L, "row1", "xyz", "p1")
    val row3 = (3L, "row3", "xyz", "p1")
    val row3Entries = Seq("abc" -> "row1", "cde" -> "row2", "xyz" -> "row3")
    // the key of the row with the secondary key xyz, and the expected entries of the secondary indexes
    val (recordKey, expected) = scenario match {
      case "upsert" =>
        write(rows, hudiOpts, INSERT_OPERATION_OPT_VAL)
        write(Seq(row1Updated), createIndexOpts, UPSERT_OPERATION_OPT_VAL)
        ("row1", Seq("cde" -> "row2", "xyz" -> "row1"))
      case "insert" =>
        write(rows, hudiOpts, INSERT_OPERATION_OPT_VAL)
        write(Seq(row3), createIndexOpts, INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
      case "first_write" =>
        write(rows :+ row3, createIndexOpts, INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
      case "first_write_orc" =>
        write(rows :+ row3, createIndexOpts + (HoodieTableConfig.BASE_FILE_FORMAT.key -> HoodieFileFormat.ORC.name), INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
      case "second_index" =>
        write(rows, indexOpts("idx_ts", "ts"), INSERT_OPERATION_OPT_VAL)
        write(Seq(row1Updated), createIndexOpts, UPSERT_OPERATION_OPT_VAL)
        if (tableType == HoodieTableType.MERGE_ON_READ.name) {
          assertTrue(lastCommitWroteLogFile(), "the update is written to a log file")
        }
        ("row1", Seq("2" -> "row2", "3" -> "row1", "cde" -> "row2", "xyz" -> "row1"))
      case "move_partition" =>
        write(rows, hudiOpts, INSERT_OPERATION_OPT_VAL)
        write(Seq(row1Updated.copy(_4 = "p2")), createIndexOpts + (HoodieIndexConfig.RECORD_INDEX_UPDATE_PARTITION_PATH_ENABLE.key -> "true"),
          UPSERT_OPERATION_OPT_VAL)
        ("row1", Seq("cde" -> "row2", "xyz" -> "row1"))
      case "bulk_insert" =>
        write(rows, hudiOpts, INSERT_OPERATION_OPT_VAL)
        write(Seq(row3), createIndexOpts, BULK_INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
      case "bulk_insert_existing_index" =>
        write(rows, createIndexOpts, INSERT_OPERATION_OPT_VAL)
        write(Seq(row3), createIndexOpts, BULK_INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
      case "bulk_insert_no_row_writer" =>
        write(rows, hudiOpts, INSERT_OPERATION_OPT_VAL)
        write(Seq(row3), createIndexOpts + (ENABLE_ROW_WRITER.key -> "false"), BULK_INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
      case "first_bulk_insert_drop_partition_columns" =>
        write(rows :+ row3, createIndexOpts + (DROP_PARTITION_COLUMNS.key -> "true"), BULK_INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
      case "first_bulk_insert_drop_partition_columns_partition_index" =>
        write(rows :+ row3, indexOpts("idx_partition_key_col", "partition_key_col") + (DROP_PARTITION_COLUMNS.key -> "true"),
          BULK_INSERT_OPERATION_OPT_VAL)
        // known limitation: the files do not store the dropped partition column, so its secondary key is null, as for
        // the other write handles; a filter on a partition column prunes partitions and never reads this index
        val nullKey = String.valueOf(SecondaryIndexKeyUtils.NULL_CHAR)
        ("row3", Seq(nullKey -> "row1", nullKey -> "row2", nullKey -> "row3"))
      case "bulk_insert_commit_time_only" =>
        val commitTimeOnlyOpts = Map(
          HoodieTableConfig.POPULATE_META_FIELDS.key -> "false",
          HoodieTableConfig.META_FIELDS_MODE.key -> MetaFieldsMode.COMMIT_TIME_ONLY.name)
        write(rows, createIndexOpts ++ commitTimeOnlyOpts, BULK_INSERT_OPERATION_OPT_VAL)
        write(Seq(row3), createIndexOpts ++ commitTimeOnlyOpts, BULK_INSERT_OPERATION_OPT_VAL)
        ("row3", row3Entries)
    }

    if (scenario != "bulk_insert_commit_time_only" && scenario != "first_write_orc") {
      assertRecordKeysWithAndWithoutDataSkipping(hudiOpts, "not_record_key_col = 'xyz'", Seq(recordKey))
    }
    checkSecondaryIndexEntries(expected)
  }

  /**
   * A bulk_insert with the row writer of a key twice into a table with a secondary index fails with streaming metadata
   * writes, as the Avro create handle does, unless the records are combined by key before the insert.
   */
  @Test
  def testRowWriterBulkInsertOfDuplicateKeysWithSecondaryIndex(): Unit = {
    val hudiOpts = commonOpts ++ Map(
      HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> "true",
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX.name,
      HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> "idx_not_record_key_col",
      HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "not_record_key_col")
    def bulkInsert(opts: Map[String, String]): Unit = toDf(Seq((3L, "row3", "xyz", "p1"), (4L, "row3", "xyz", "p1")))
      .write.format("hudi").options(opts).option(OPERATION.key, BULK_INSERT_OPERATION_OPT_VAL).mode("append").save(basePath)
    toDf(Seq((1L, "row1", "abc", "p1"), (2L, "row2", "cde", "p2")))
      .write.format("hudi").options(hudiOpts).option(OPERATION.key, INSERT_OPERATION_OPT_VAL).mode("append").save(basePath)

    val exception = org.junit.jupiter.api.Assertions.assertThrows(classOf[Exception], new org.junit.jupiter.api.function.Executable {
      override def execute(): Unit = bulkInsert(hudiOpts)
    })
    val message = Iterator.iterate[Throwable](exception)(_.getCause).takeWhile(_ != null).map(_.getMessage).filter(_ != null)
      .find(_.contains("appears more than once"))
    assertTrue(message.exists(_.contains(s"${HoodieWriteConfig.COMBINE_BEFORE_INSERT.key}=true")), s"unexpected failure: $exception")

    bulkInsert(hudiOpts + (HoodieWriteConfig.COMBINE_BEFORE_INSERT.key -> "true"))
    checkSecondaryIndexEntries(Seq("abc" -> "row1", "cde" -> "row2", "xyz" -> "row3"))
  }

  /**
   * A writer that starts before another writer creates a secondary index through write options, and commits after
   * it, adds its changes to the index: the update of the secondary key of an existing key, the insert of a new key and
   * the delete of a key. The index is created after the write handles of the writer were built, or while its data write
   * runs, after its streaming metadata write chose the metadata partitions to update. A merge-on-read table writes the
   * update and the delete to log files.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,false", "MERGE_ON_READ,false", "COPY_ON_WRITE,true", "MERGE_ON_READ,true"))
  def testSecondaryIndexCreatedDuringConcurrentWrite(tableType: HoodieTableType, duringDataWrite: Boolean): Unit = {
    val hudiOpts = commonOpts ++ concurrentStreamingWriteOpts + (DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name)
    val instantB = writeConcurrentlyWithIndexCreation(hudiOpts, duringDataWrite, Map(
      HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> "idx_not_record_key_col",
      HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "not_record_key_col"))
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      assertTrue(commitWroteLogFile(instantB), "the update and the delete are written to log files")
    }

    assertRecordKeysWithAndWithoutDataSkipping(hudiOpts, "not_record_key_col in ('xyz', 'uvw', 'cde')", Seq("row1", "row3"))
    checkSecondaryIndexEntries(Seq("xyz" -> "row1", "uvw" -> "row3", "rst" -> "row4"))
  }

  /**
   * A writer that starts before another writer creates an expression index through write options, and commits after
   * it, adds the stats of the files it writes to the index, before or during its data write.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,false", "MERGE_ON_READ,false", "COPY_ON_WRITE,true", "MERGE_ON_READ,true"))
  def testExpressionIndexCreatedDuringConcurrentWrite(tableType: HoodieTableType, duringDataWrite: Boolean): Unit = {
    val hudiOpts = commonOpts ++ concurrentStreamingWriteOpts + (DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name)
    // only writer A enables the expression index, so B adds the stats of its files through the check under the commit lock
    writeConcurrentlyWithIndexCreation(hudiOpts, duringDataWrite, Map(
      HoodieMetadataConfig.EXPRESSION_INDEX_ENABLE_PROP.key -> "true",
      HoodieMetadataConfig.EXPRESSION_INDEX_NAME.key -> "idx_upper_not_record_key_col",
      HoodieMetadataConfig.EXPRESSION_INDEX_COLUMN.key -> "not_record_key_col",
      HoodieMetadataConfig.EXPRESSION_INDEX_TYPE.key -> HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS,
      HoodieMetadataConfig.EXPRESSION_INDEX_OPTIONS.key -> "expr=upper"))
    assertTrue(HoodieTableMetaClient.builder().setBasePath(basePath).setConf(HoodieTestUtils.getDefaultStorageConf).build()
      .getTableConfig.getMetadataPartitions.contains("expr_index_idx_upper_not_record_key_col"))

    assertRecordKeysWithAndWithoutDataSkipping(hudiOpts, "upper(not_record_key_col) in ('XYZ', 'UVW')", Seq("row1", "row3"))
  }

  /**
   * Writes the rows of the concurrent index creation tests. Writer B upserts the given rows, by default row1 and row3
   * in p1, and deletes row2 in p2, it builds its table before the index exists. Writer A creates the index with the
   * given options while B is in flight, inserting row4 in p2, after the write handles of B were built, or while the
   * data write of B runs.
   *
   * @return the instant of writer B
   */
  private def writeConcurrentlyWithIndexCreation(hudiOpts: Map[String, String], duringDataWrite: Boolean,
                                                 createIndexOpts: Map[String, String],
                                                 rowsB: Seq[(Long, String, String, String)] = Seq((3L, "row1", "xyz", "p1"), (3L, "row3", "uvw", "p1"))): String = {
    toDf(Seq((1L, "row1", "abc", "p1"), (2L, "row2", "cde", "p2")))
      .write.format("hudi").options(hudiOpts).option(OPERATION.key, INSERT_OPERATION_OPT_VAL).mode("append").save(basePath)

    val (recordsToUpsertB, schemaB) = toHoodieRecords(toDf(rowsB), hudiOpts)
    val deleteB = new HoodieAvroRecord(new HoodieKey("row2", "partition_key_col=p2"),
      new OverwriteWithLatestAvroPayload(org.apache.hudi.common.util.Option.empty[org.apache.avro.generic.GenericRecord]()))
      .asInstanceOf[HoodieRecord[OverwriteWithLatestAvroPayload]]
    val recordsB = recordsToUpsertB.union(jsc.parallelize(java.util.Collections.singletonList(deleteB), 1))
    val writeClientB = new SparkRDDWriteClient[OverwriteWithLatestAvroPayload](new HoodieSparkEngineContext(jsc),
      getWriteConfig(hudiOpts + (HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schemaB.toString)
        ++ (if (duringDataWrite) Map(HoodieWriteConfig.WRITE_STATUS_CLASS_NAME.key -> classOf[BlockingWriteStatus].getName) else Map.empty)))
    def createIndex(): Unit = toDf(Seq((4L, "row4", "rst", "p2"))).write.format("hudi").options(hudiOpts ++ createIndexOpts)
      .option(OPERATION.key, INSERT_OPERATION_OPT_VAL).mode("append").save(basePath)
    try {
      val instantB = writeClientB.startCommit()
      val writeStatusesB = writeClientB.upsert(recordsB, instantB)
      if (duringDataWrite) {
        // B runs its data write in commit, A creates the index while the data write of B is blocked
        BlockingWriteStatus.block()
        val commitB = Future(writeClientB.commit(instantB, writeStatusesB))(ExecutionContext.global)
        BlockingWriteStatus.awaitBlocked()
        createIndex()
        BlockingWriteStatus.release()
        assertTrue(Await.result(commitB, 3.minutes))
      } else {
        createIndex()
        assertTrue(writeClientB.commit(instantB, writeStatusesB))
      }
      instantB
    } finally {
      BlockingWriteStatus.release()
      writeClientB.close()
    }
  }

  /**
   * Converts the rows of the data frame to the records a write client upserts, with the schema of the rows.
   */
  private def toHoodieRecords(df: DataFrame, hudiOpts: Map[String, String])
  : (org.apache.spark.api.java.JavaRDD[HoodieRecord[OverwriteWithLatestAvroPayload]], Schema) = {
    val (structName, nameSpace) = AvroConversionUtils.getAvroRecordNameAndNamespace(hudiOpts(HoodieWriteConfig.TBL_NAME.key))
    val schema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(df.schema, structName, nameSpace)
    val keyGenerator = HoodieSparkKeyGeneratorFactory.createKeyGenerator(TypedProperties.fromMap(JavaConverters.mapAsJavaMapConverter(hudiOpts).asJava))
    val records = HoodieSparkUtils.createRdd(df, structName, nameSpace).map(record =>
      new HoodieAvroRecord(keyGenerator.getKey(record), new OverwriteWithLatestAvroPayload(record, record.get("ts").asInstanceOf[Comparable[_]]))
        .asInstanceOf[HoodieRecord[OverwriteWithLatestAvroPayload]]).toJavaRDD()
    (records, schema.toAvroSchema)
  }

  /**
   * A bucket index writes the inserts of a merge-on-read table to log files, with non-blocking concurrency control. A
   * writer that starts before another writer creates a secondary index through write options, and commits after it,
   * adds the inserts of its log files to the index. When the index is created while the data write runs, the check
   * under the commit lock builds the update of the index, otherwise the streaming update reads the files of the write.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testSecondaryIndexCreatedDuringConcurrentWriteOfLogInserts(duringDataWrite: Boolean): Unit = {
    val hudiOpts = commonOpts ++ concurrentStreamingWriteOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
      // non-blocking concurrency control checks the table type of the write config
      HoodieTableConfig.TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.BUCKET.name,
      HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> "1",
      HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL.name,
      HoodieLockConfig.WRITE_CONFLICT_RESOLUTION_STRATEGY_CLASS_NAME.key -> classOf[BucketIndexConcurrentFileWritesConflictResolutionStrategy].getName)
    // row3 is the first record of p3, in a new bucket
    val instantB = writeConcurrentlyWithIndexCreation(hudiOpts, duringDataWrite, Map(
      HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> "idx_not_record_key_col",
      HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "not_record_key_col"),
      rowsB = Seq((3L, "row1", "xyz", "p1"), (3L, "row3", "uvw", "p3")))
    val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(HoodieTestUtils.getDefaultStorageConf).build()
    val instant = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants().getInstants.stream()
      .filter(JavaConversions.getPredicate((i: HoodieInstant) => i.requestedTime == instantB)).findFirst().get()
    assertTrue(JavaConverters.asScalaBufferConverter(metaClient.getActiveTimeline.readCommitMetadata(instant).getWriteStats).asScala
      .exists(stat => FSUtils.isLogFile(new StoragePath(basePath, stat.getPath)) && stat.getPartitionPath == "partition_key_col=p3"
        && stat.getNumInserts > 0), "the insert into the new bucket is written to a log file")

    assertRecordKeysWithAndWithoutDataSkipping(hudiOpts, "not_record_key_col in ('xyz', 'uvw', 'cde')", Seq("row1", "row3"))
    checkSecondaryIndexEntries(Seq("xyz" -> "row1", "uvw" -> "row3", "rst" -> "row4"))
  }

  /**
   * An append handle that rolls over to a new log file reports each log file in its own write status, and each of them
   * covers the secondary index the handle tracks. The streaming update builds the same records for the commit from the
   * files of the write statuses, as for a handle that did not track the index, when the commit writes a key to two log
   * files of a file group: it reads the log files of a file group together.
   */
  @Test
  def testSecondaryIndexOfKeyWrittenToTwoLogFilesOfOneCommit(): Unit = {
    val hudiOpts = commonOpts ++ concurrentStreamingWriteOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
      HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> "idx_not_record_key_col",
      HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "not_record_key_col")
    toDf(Seq((1L, "row1", "abc", "p1"), (1L, "row2", "cde", "p1")))
      .write.format("hudi").options(hudiOpts).option(OPERATION.key, INSERT_OPERATION_OPT_VAL).mode("append").save(basePath)

    // updates of row1 that are not combined before the write, and a log file that rolls over at the first size check of
    // its writer, so that each log file of the commit has an update of row1
    val (records, schema) = toHoodieRecords(toDf((1 to 300).map(i => (i + 1L, "row1", f"v$i%03d", "p1"))), hudiOpts)
    val writeConfig = getWriteConfig(hudiOpts ++ Map(
      HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schema.toString,
      // the inline log files of a table below version 10 and the native log files
      HoodieStorageConfig.LOGFILE_DATA_BLOCK_MAX_SIZE.key -> "1",
      HoodieStorageConfig.LOGFILE_MAX_SIZE.key -> "1",
      HoodieStorageConfig.PARQUET_MAX_FILE_SIZE.key -> "1",
      HoodieWriteConfig.COMBINE_BEFORE_UPSERT.key -> "false"))
    val indexPartition = "secondary_index_idx_not_record_key_col"
    val engineContext = new HoodieSparkEngineContext(jsc)
    val writeClient = new SparkRDDWriteClient[OverwriteWithLatestAvroPayload](engineContext, writeConfig)
    try {
      val instant = writeClient.startCommit()
      val writeStatuses = writeClient.upsert(records.coalesce(1), instant).collect()
      val dataWriteStatuses = JavaConverters.asScalaBufferConverter(writeStatuses).asScala.toList
        .filter(_.getPartitionPath == "partition_key_col=p1")
      assertTrue(dataWriteStatuses.size > 1, s"the append handle rolls over to a new log file: ${dataWriteStatuses.map(_.getStat.getPath)}")
      dataWriteStatuses.foreach(status => assertTrue(status.getIndexStats.coversSecondaryIndex(indexPartition), status.getStat.getPath))

      val dataMetaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(HoodieTestUtils.getDefaultStorageConf).build()
      def secondaryIndexRecords(statuses: Seq[WriteStatus]): Seq[(String, Boolean)] = {
        val mapper = new SecondaryIndexMapper(writeConfig, dataMetaClient, java.util.Collections.singleton(indexPartition), instant, engineContext)
        val generated = mapper.generate(HoodieJavaRDD.of(jsc.parallelize(JavaConverters.seqAsJavaListConverter(statuses).asJava, 1)))
        JavaConverters.asScalaBufferConverter(generated.collectAsList()).asScala.toList
          .map(record => (record.getRecordKey, record.getData.asInstanceOf[HoodieMetadataPayload].isSecondaryIndexDeleted)).sorted
      }
      // the write statuses of a handle that did not track the index
      val uncoveredWriteStatuses = dataWriteStatuses.map { status =>
        val uncovered = new WriteStatus(false, 0.0d)
        uncovered.setFileId(status.getFileId)
        uncovered.setPartitionPath(status.getPartitionPath)
        uncovered.setStat(status.getStat)
        uncovered
      }
      assertFalse(uncoveredWriteStatuses.exists(_.getIndexStats.coversSecondaryIndex(indexPartition)))
      assertEquals(secondaryIndexRecords(dataWriteStatuses), secondaryIndexRecords(uncoveredWriteStatuses))
      assertTrue(writeClient.commit(instant, jsc.parallelize(writeStatuses)))
    } finally {
      writeClient.close()
    }

    // the index holds the secondary keys the table reads
    val rows = spark.read.format("hudi").load(basePath).select("not_record_key_col", "record_key_col").collect()
      .map(row => row.getString(0) -> row.getString(1)).toSeq
    assertEquals(2, rows.size)
    checkSecondaryIndexEntries(rows)
  }

  /**
   * A writer that starts before another writer creates a secondary index on a timestamp-millis column, and commits
   * after it, adds the same entries as the index initialization and the update without streaming metadata writes,
   * which read the files with the reader of the engine: the timestamp in microseconds.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieTableType])
  def testSecondaryIndexOnTimestampMillisCreatedDuringConcurrentWrite(tableType: HoodieTableType): Unit = {
    val schema = new Schema.Parser().parse(
      """{"type": "record", "name": "hoodie_test_record", "namespace": "hoodie.hoodie_test", "fields": [
        |{"name": "ts", "type": "long"}, {"name": "record_key_col", "type": "string"},
        |{"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        |{"name": "partition_key_col", "type": "string"}]}""".stripMargin)
    val hudiOpts = commonOpts ++ concurrentStreamingWriteOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType.name,
      HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> schema.toString)
    def records(rows: Seq[(String, Long, String)]): org.apache.spark.api.java.JavaRDD[HoodieRecord[OverwriteWithLatestAvroPayload]] =
      jsc.parallelize(JavaConverters.seqAsJavaListConverter(rows.map { case (key, eventTimeMillis, partition) =>
        val record = new GenericData.Record(schema)
        record.put("ts", 1L)
        record.put("record_key_col", key)
        record.put("event_time", eventTimeMillis)
        record.put("partition_key_col", partition)
        new HoodieAvroRecord(new HoodieKey(key, s"partition_key_col=$partition"), new OverwriteWithLatestAvroPayload(record, 1L))
          .asInstanceOf[HoodieRecord[OverwriteWithLatestAvroPayload]]
      }).asJava)
    def newWriteClient(opts: Map[String, String]) =
      new SparkRDDWriteClient[OverwriteWithLatestAvroPayload](new HoodieSparkEngineContext(jsc), getWriteConfig(opts))
    def insert(rows: Seq[(String, Long, String)], opts: Map[String, String]): Unit = {
      val writeClient = newWriteClient(opts)
      try {
        val instant = writeClient.startCommit()
        assertTrue(writeClient.commit(instant, writeClient.insert(records(rows), instant)))
      } finally {
        writeClient.close()
      }
    }
    HoodieTableMetaClient.newTableBuilder().setTableType(tableType).setTableName("hoodie_test").setRecordKeyFields("record_key_col")
      .setPartitionFields("partition_key_col").setHiveStylePartitioningEnable(true).setOrderingFields("ts")
      .setRecordMergeMode(RecordMergeMode.COMMIT_TIME_ORDERING).setPayloadClassName(classOf[OverwriteWithLatestAvroPayload].getName)
      .initTable(HoodieTestUtils.getDefaultStorageConf, basePath)
    insert(Seq(("row1", 1000L, "p1"), ("row2", 3000L, "p2")), hudiOpts)

    // writer B updates the timestamp of row1 and inserts row3, writer A creates the index while B is in flight
    val writeClientB = newWriteClient(hudiOpts)
    try {
      val instantB = writeClientB.startCommit()
      val writeStatusesB = writeClientB.upsert(records(Seq(("row1", 2000L, "p1"), ("row3", 4000L, "p1"))), instantB)
      insert(Seq(("row4", 5000L, "p2")), hudiOpts ++ Map(
        HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> "idx_event_time",
        HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "event_time"))
      assertTrue(writeClientB.commit(instantB, writeStatusesB))
    } finally {
      writeClientB.close()
    }

    // the index initialization read row2 in microseconds
    checkSecondaryIndexEntries(Seq("2000000" -> "row1", "3000000" -> "row2", "4000000" -> "row3"), "key not like '%row4'")
  }

  /**
   * Options of a writer with streaming metadata writes and the global record level index, that runs concurrently with
   * other writers of the test under optimistic concurrency control.
   */
  private val concurrentStreamingWriteOpts: Map[String, String] = Map(
    HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> "true",
    HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX.name,
    HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0",
    HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL.name,
    HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> HoodieFailedWritesCleaningPolicy.LAZY.name,
    HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key -> classOf[InProcessLockProvider].getName)

  private def toDf(rows: Seq[(Long, String, String, String)]): DataFrame =
    spark.createDataFrame(rows).toDF("ts", "record_key_col", "not_record_key_col", "partition_key_col")

  /**
   * Checks that the secondary index entries of the table, optionally restricted by a condition on the key, are the
   * given pairs of secondary key and record key.
   */
  private def checkSecondaryIndexEntries(expected: Seq[(String, String)], condition: String = "true"): Unit =
    checkAnswer(s"select key from hudi_metadata('$basePath') where type=7 and $condition")(
      expected.map { case (secondaryKey, key) => Seq(s"$secondaryKey$SECONDARY_INDEX_RECORD_KEY_SEPARATOR$key") }: _*)

  /**
   * Asserts that the query with the filter reads the rows of the given record keys with data skipping, failing if data
   * skipping fails, and without it.
   */
  private def assertRecordKeysWithAndWithoutDataSkipping(opts: Map[String, String], filter: String, expected: Seq[String]): Unit =
    withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
      Seq("true", "false").foreach(dataSkipping => assertEquals(expected,
        spark.read.format("hudi").options(opts).option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, dataSkipping)
          .load(basePath).filter(filter).select("record_key_col").collect().map(_.getString(0)).toSeq.sorted,
        s"rows with data skipping $dataSkipping"))
    }

  private def commitWroteLogFile(instantTime: String): Boolean = {
    val timeline = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(HoodieTestUtils.getDefaultStorageConf).build()
      .getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
    val instant = timeline.getInstants.stream().filter(JavaConversions.getPredicate((i: HoodieInstant) => i.requestedTime == instantTime))
      .findFirst().get()
    JavaConverters.asScalaBufferConverter(timeline.readCommitMetadata(instant).getWriteStats).asScala
      .exists(stat => FSUtils.isLogFile(new StoragePath(basePath, stat.getPath)))
  }

  private def lastCommitWroteLogFile(): Boolean =
    commitWroteLogFile(HoodieTableMetaClient.builder().setBasePath(basePath).setConf(HoodieTestUtils.getDefaultStorageConf).build()
      .getActiveTimeline.getCommitsTimeline.filterCompletedInstants().lastInstant().get().requestedTime)

  /**
   * Test Secondary Index with partition path update using global record index.
   * This test validates that when a record moves from one partition (file group) to another
   * using global index, the secondary index is correctly updated and queries work as expected.
   *
   * Test flow:
   * 1. Create a table with global index enabled
   * 2. Insert records into different partitions with a secondary index
   * 3. Update partition path of a record (moving it from partition A to B)
   * 4. Validate secondary index metadata is correct (no duplicates, no missing entry)
   * 5. Validate query results using secondary index pruning
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,true", "COPY_ON_WRITE,false", "MERGE_ON_READ,true", "MERGE_ON_READ,false"))
  def testSecondaryIndexWithPartitionPathUpdateUsingGlobalIndex(tableType: HoodieTableType,
                                                                enableStreamingWrite: Boolean): Unit = {
    val sqlTableType = if (tableType == HoodieTableType.COPY_ON_WRITE) "cow" else "mor"
    val tableName = "test_secondary_index_with_partition_update_global_index_" + sqlTableType + "_" + enableStreamingWrite

    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  record_key_col string,
         |  not_record_key_col string,
         |  partition_key_col string
         |) using hudi
         | options (
         |  primaryKey = 'record_key_col',
         |  type = '$sqlTableType',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'record_key_col',
         |  hoodie.enable.data.skipping = 'true',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",
         |  hoodie.index.type = 'RECORD_INDEX',
         |  hoodie.record.index.update.partition.path = 'true',
         |  hoodie.metadata.streaming.write.enabled = '$enableStreamingWrite'
         | )
         | partitioned by (partition_key_col)
         | location '$basePath'
       """.stripMargin)

    withSQLConf(
      "hoodie.parquet.small.file.limit" -> "0"
    ) {
      // Insert initial records into different partitions
      spark.sql(s"insert into $tableName values(1, 'row1', 'abc', 'p1')")
      spark.sql(s"insert into $tableName values(2, 'row2', 'def', 'p2')")
      spark.sql(s"insert into $tableName values(3, 'row3', 'ghi', 'p2')")
      spark.sql(s"insert into $tableName values(4, 'row4', 'ghi', 'p2')")

      // Create secondary index
      spark.sql(s"create index idx_not_record_key_col on $tableName (not_record_key_col)")

      // Validate index created successfully
      metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_not_record_key_col"))

      // Validate the secondary index records before partition update
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"ghi${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"ghi${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row4", false)
      )

      // Validate data skipping with filters on secondary key column
      withSQLConf("hoodie.metadata.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
        checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'ghi'")(
          Seq(3, "row3", "ghi", "p2"),
          Seq(4, "row4", "ghi", "p2")
        )
      }

      // Update partition path - move row3 from p2 to p3 using MERGE INTO
      // This moves a record from file group A to file group B
      spark.sql(
        s"""
           |MERGE INTO $tableName AS target
           |USING (SELECT 3 as ts, 'row3' as record_key_col, 'ghi' as not_record_key_col, 'p3' as partition_key_col) AS source
           |ON target.record_key_col = source.record_key_col
           |WHEN MATCHED THEN UPDATE SET *
       """.stripMargin)

      // Validate the secondary index records after partition update
      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"ghi${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"ghi${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row4", false)
      )

      // Validate data after partition update
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'ghi'")(
        Seq(3, "row3", "ghi", "p3"),
        Seq(4, "row4", "ghi", "p2")
      )

      // Validate all records are in correct partitions
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName order by record_key_col")(
        Seq(1, "row1", "abc", "p1"),
        Seq(2, "row2", "def", "p2"),
        Seq(3, "row3", "ghi", "p3"),
        Seq(4, "row4", "ghi", "p2")
      )

      // Update both secondary column value and partition path
      // This moves a record from file group A to file group B
      spark.sql(
        s"""
           |MERGE INTO $tableName AS target
           |USING (SELECT 4 as ts, 'row4' as record_key_col, 'jkl' as not_record_key_col, 'p3' as partition_key_col) AS source
           |ON target.record_key_col = source.record_key_col
           |WHEN MATCHED THEN UPDATE SET *
       """.stripMargin)

      checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
        Seq(s"abc${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row1", false),
        Seq(s"def${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row2", false),
        Seq(s"ghi${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row3", false),
        Seq(s"jkl${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}row4", false)
      )

      // Validate data after partition update
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName where not_record_key_col = 'jkl'")(
        Seq(4, "row4", "jkl", "p3")
      )

      // Validate all records are in correct partitions
      checkAnswer(s"select ts, record_key_col, not_record_key_col, partition_key_col from $tableName order by record_key_col")(
        Seq(1, "row1", "abc", "p1"),
        Seq(2, "row2", "def", "p2"),
        Seq(3, "row3", "ghi", "p3"),
        Seq(4, "row4", "jkl", "p3")
      )
    }
  }

  private def deleteLastCompletedCommitFromTimeline(hudiOpts: Map[String, String], metaClient: HoodieTableMetaClient): Unit = {
    val lastInstant = metaClient.reloadActiveTimeline.getCommitsTimeline.lastInstant().get()
    assertTrue(hoodieStorage().deleteFile(new StoragePath(metaClient.getTimelinePath, HoodieTestUtils.INSTANT_FILE_NAME_GENERATOR.getFileName(lastInstant))))
    mergedDfList = mergedDfList.take(mergedDfList.size - 1)
  }

  private def checkAnswer(query: String)(expects: Seq[Any]*): Unit = {
    assertResult(expects.map(row => Row(row: _*)).toArray.sortBy(_.toString()))(spark.sql(query).collect().sortBy(_.toString()))
  }

  private def verifyQueryPredicate(hudiOpts: Map[String, String], columnName: String, nonExistentKey: String = ""): Unit = {
    mergedDfList = mergedDfList :+ spark.read.format("hudi").options(hudiOpts).load(basePath).repartition(1).cache()
    val secondaryKey = mergedDfList.last.limit(2).collect().filter(row => !row.getAs(columnName).toString.equals(nonExistentKey))
      .map(row => row.getAs(columnName).toString).head
    val dataFilter = EqualTo(attribute(columnName), Literal(secondaryKey))
    verifyFilePruning(hudiOpts, dataFilter)
  }

  private def attribute(partition: String): AttributeReference = {
    AttributeReference(partition, StringType, nullable = true)()
  }

  private def verifyFilePruning(opts: Map[String, String], dataFilter: Expression): Unit = {
    // with data skipping
    val commonOpts = opts + ("path" -> basePath)
    metaClient = HoodieTableMetaClient.reload(metaClient)
    var fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts, includeLogFiles = true)
    val filteredPartitionDirectories = fileIndex.listFiles(Seq(), Seq(dataFilter))
    val filteredFilesCount = filteredPartitionDirectories.flatMap(s => s.files).size
    val latestDataFilesCount = getLatestDataFilesCount(opts)
    assertTrue(filteredFilesCount > 0 && filteredFilesCount < latestDataFilesCount)

    // with no data skipping
    fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts + (DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "false"), includeLogFiles = true)
    val filesCountWithNoSkipping = fileIndex.listFiles(Seq(), Seq(dataFilter)).flatMap(s => s.files).size
    assertTrue(filesCountWithNoSkipping == latestDataFilesCount)
    fileIndex.close()
  }

  private def getLatestDataFilesCount(opts: Map[String, String], includeLogFiles: Boolean = true) = {
    var totalLatestDataFiles = 0L
    val fsView: HoodieTableFileSystemView = getTableFileSystemView(opts)
    try {
      fsView.getAllLatestFileSlicesBeforeOrOn(metaClient.getActiveTimeline.lastInstant().get().requestedTime)
        .values()
        .forEach(JFunction.toJavaConsumer[java.util.stream.Stream[FileSlice]]
          (slices => slices.forEach(JFunction.toJavaConsumer[FileSlice](
            slice => totalLatestDataFiles += (if (includeLogFiles) slice.getLogFiles.count() else 0)
              + (if (slice.getBaseFile.isPresent) 1 else 0)))))
    } finally {
      fsView.close()
    }
    totalLatestDataFiles
  }

  private def getTableFileSystemView(opts: Map[String, String]): HoodieTableFileSystemView = {
    val metadataTable = new HoodieBackedTableMetadata(context(), metaClient.getStorage, getWriteConfig(opts).getMetadataConfig, metaClient.getBasePath.toString, true);
    new HoodieTableFileSystemView(metadataTable, metaClient, metaClient.getActiveTimeline)
  }

  private def getWriteConfig(hudiOpts: Map[String, String]): HoodieWriteConfig = {
    val props = TypedProperties.fromMap(JavaConverters.mapAsJavaMapConverter(hudiOpts).asJava)
    HoodieWriteConfig.newBuilder()
      .withProps(props)
      .withPath(basePath)
      .build()
  }
}

object TestSecondaryIndexPruning {

  case class SecondaryIndexTestCase(tableType: String, isPartitioned: Boolean)

  def testSecondaryIndexPruningParameters(): java.util.stream.Stream[Arguments] = {
    java.util.stream.Stream.of(
      arguments(SecondaryIndexTestCase("COPY_ON_WRITE", isPartitioned = true)),
      arguments(SecondaryIndexTestCase("COPY_ON_WRITE", isPartitioned = false)),
      arguments(SecondaryIndexTestCase("MERGE_ON_READ", isPartitioned = true)),
      arguments(SecondaryIndexTestCase("MERGE_ON_READ", isPartitioned = false))
    )
  }

  def secondaryIndexCreatedByWriteParameters(): java.util.stream.Stream[Arguments] = {
    val scenarios = Seq("upsert", "insert", "first_write", "second_index", "move_partition", "bulk_insert",
      "bulk_insert_existing_index", "bulk_insert_no_row_writer", "first_bulk_insert_drop_partition_columns",
      "first_bulk_insert_drop_partition_columns_partition_index")
    // a merge-on-read table populates all the meta fields
    java.util.stream.Stream.of(Seq("COPY_ON_WRITE", "MERGE_ON_READ")
      .flatMap(tableType => scenarios.map(scenario => arguments(tableType, scenario))) :+
      arguments("COPY_ON_WRITE", "bulk_insert_commit_time_only") :+ arguments("COPY_ON_WRITE", "first_write_orc"): _*)
  }

  /**
   * A write status of the data table that blocks the first write task that creates it after block() is called, until
   * release() is called.
   */
  class BlockingWriteStatus(trackSuccessRecords: java.lang.Boolean, failureFraction: java.lang.Double, isMetadataTable: java.lang.Boolean)
    extends WriteStatus(trackSuccessRecords, failureFraction, isMetadataTable) {
    if (!isMetadataTable.booleanValue() && BlockingWriteStatus.blocking.compareAndSet(true, false)) {
      BlockingWriteStatus.blocked.countDown()
      BlockingWriteStatus.released.await(3, TimeUnit.MINUTES)
    }
  }

  object BlockingWriteStatus {
    private val blocking = new AtomicBoolean(false)
    @volatile private var blocked = new CountDownLatch(1)
    @volatile private var released = new CountDownLatch(1)

    def block(): Unit = {
      blocked = new CountDownLatch(1)
      released = new CountDownLatch(1)
      blocking.set(true)
    }

    def awaitBlocked(): Unit = assertTrue(blocked.await(3, TimeUnit.MINUTES), "the data write did not start")

    def release(): Unit = {
      blocking.set(false)
      released.countDown()
    }
  }

  case class SecondaryIndexStreamingWritesTestCase(tableType: String, isPartitioned: Boolean, isStreamingWrites: Boolean)

  def testSecondaryIndexPruningStreamingParameters(): java.util.stream.Stream[Arguments] = {
    java.util.stream.Stream.of(
      arguments(SecondaryIndexStreamingWritesTestCase("COPY_ON_WRITE", isPartitioned = true, isStreamingWrites = true)),
      arguments(SecondaryIndexStreamingWritesTestCase("MERGE_ON_READ", isPartitioned = true, isStreamingWrites = true))
    )
  }
}
