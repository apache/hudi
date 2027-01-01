/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.functional.cdc

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.DataSourceWriteOptions.{MOR_TABLE_TYPE_OPT_VAL, PARTITIONPATH_FIELD_OPT_KEY, PRECOMBINE_FIELD_OPT_KEY, RECORDKEY_FIELD_OPT_KEY}
import org.apache.hudi.QuickstartUtils.getQuickstartWriteConfigs
import org.apache.hudi.common.model.{HoodieRecord, MetaFieldsMode}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.table.cdc.{HoodieCDCOperation, HoodieCDCSupplementalLoggingMode}
import org.apache.hudi.common.table.cdc.HoodieCDCSupplementalLoggingMode.OP_KEY_ONLY
import org.apache.hudi.common.table.cdc.HoodieCDCUtils.schemaBySupplementalLoggingMode
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.common.testutils.HoodieTestDataGenerator
import org.apache.hudi.common.testutils.HoodieTestDataGenerator.{deleteRecordsToStrings, recordsToStrings}
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieException

import org.apache.avro.generic.GenericRecord
import org.apache.spark.sql.{DataFrame, Row, SaveMode}
import org.apache.spark.sql.types.{ArrayType, DateType, DecimalType, IntegerType, LongType, MapType, StringType, StructField, StructType, TimestampType}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, EnumSource}

import java.time.{Instant, LocalDate}
import java.util.Properties

import scala.collection.JavaConverters._

class TestCDCDataFrameSuite extends HoodieCDCTestBase {

  /**
   * Step1: Insert 100
   * Step2: Upsert 50
   * Step3: Delete 20 With Clustering
   * Step4: Insert Overwrite 50
   * Step5: Insert 7
   * Step6: Insert 3
   * Step7: Upsert 30 With Clean
   * Step8: Bulk_Insert 20
   */
  @ParameterizedTest
  @CsvSource(Array("OP_KEY_ONLY,org.apache.hudi.io.HoodieWriteMergeHandle",
    "DATA_BEFORE,org.apache.hudi.io.HoodieWriteMergeHandle",
    "DATA_BEFORE_AFTER,org.apache.hudi.io.HoodieWriteMergeHandle",
    "OP_KEY_ONLY,org.apache.hudi.io.FileGroupReaderBasedMergeHandle",
    "DATA_BEFORE,org.apache.hudi.io.FileGroupReaderBasedMergeHandle",
    "DATA_BEFORE_AFTER,org.apache.hudi.io.FileGroupReaderBasedMergeHandle"))
  def testCOWDataSourceWrite(loggingMode: HoodieCDCSupplementalLoggingMode, mergeHandleClassName: String): Unit = {
    val options = commonOpts ++ Map(
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode.name(),
      HoodieWriteConfig.MERGE_HANDLE_CLASS_NAME.key() -> mergeHandleClassName
    )

    var totalInsertedCnt = 0L
    var totalUpdatedCnt = 0L
    var totalDeletedCnt = 0L
    var allVisibleCDCData = spark.emptyDataFrame

    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    metaClient = createMetaClient(spark, basePath)

    val schemaResolver = new TableSchemaResolver(metaClient)
    val dataSchema = schemaResolver.getTableSchema(false)
    val cdcSchema = schemaBySupplementalLoggingMode(loggingMode, dataSchema)

    totalInsertedCnt += 100
    val instant1 = metaClient.reloadActiveTimeline.lastInstant().get()
    // all the data is new-coming, it will write out cdc log files.
    assertFalse(hasCDCLogFile(instant1))
    val commitTime1 = instant1.requestedTime
    val cdcDataOnly1 = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(cdcDataOnly1, 100, 0, 0)

    // Upsert Operation
    val hoodieRecords2 = dataGen.generateUniqueUpdates("001", 50)
    val records2 = recordsToStrings(hoodieRecords2).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant2 = metaClient.reloadActiveTimeline.lastInstant().get()

    // part of data are updated, it will write out cdc log files
    assertTrue(hasCDCLogFile(instant2))
    // check cdc data
    val cdcDataFromCDCLogFile2 = getCDCLogFile(instant2).flatMap(readCDCLogFile(_, cdcSchema))
    // check the num of cdc data
    assertEquals(cdcDataFromCDCLogFile2.size, 50)
    // check record key, before, after according to the supplemental logging mode
    checkCDCDataForInsertOrUpdate(loggingMode, cdcSchema, dataSchema,
      cdcDataFromCDCLogFile2, hoodieRecords2, HoodieCDCOperation.UPDATE)

    val commitTime2 = instant2.requestedTime
    var currentSnapshotData = spark.read.format("hudi").load(basePath)
    // at the last commit, 100 records are inserted.
    val insertedCnt2 = currentSnapshotData.count() - 100
    val updatedCnt2 = 50 - insertedCnt2
    val cdcDataOnly2 = cdcDataFrame(instantBefore(commitTime2))
    assertCDCOpCnt(cdcDataOnly2, insertedCnt2, updatedCnt2, 0)
    totalUpdatedCnt += updatedCnt2
    totalInsertedCnt += insertedCnt2

    // Delete Operation With Clustering Operation
    val records3 = deleteRecordsToStrings(dataGen.generateUniqueDeletes(20)).asScala.toList
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .options(options)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.DELETE_OPERATION_OPT_VAL)
      .option("hoodie.clustering.inline", "true")
      .option("hoodie.clustering.inline.max.commits", "1")
      .mode(SaveMode.Append)
      .save(basePath)
    val instant3 = metaClient.reloadActiveTimeline.lastInstant().get()
    // only part of data are deleted and some data will write back to the file.
    // it will write out cdc log files. But instant3 is the clustering instant, not the delete one. so we omit to test.
    val commitTime3 = instant3.requestedTime
    currentSnapshotData = spark.read.format("hudi").load(basePath)
    // here we use `commitTime2` to query the change data in commit 3.
    // because `commitTime3` is the ts of the clustering operation, not the delete operation.
    val cdcDataOnly3 = cdcDataFrame(commitTime2)
    assertCDCOpCnt(cdcDataOnly3, 0, 0, 20)
    totalDeletedCnt += 20

    // all the change data  in the range [commitTime1, commitTime3]
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // check both starting and ending are provided
    val cdcDataFrom2To3 = cdcDataFrame(commitTime1, commitTime3)
    assertCDCOpCnt(cdcDataFrom2To3, insertedCnt2, updatedCnt2, 20)

    // Insert Overwrite Operation
    val records4 = recordsToStrings(dataGen.generateInserts("003", 50)).asScala.toList
    val inputDF4 = spark.read.json(spark.sparkContext.parallelize(records4, 2))
    inputDF4.write.format("org.apache.hudi")
      .options(options)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant4 = metaClient.reloadActiveTimeline.lastInstant().get()
    // the files which keep all the old data will be replaced directly.
    // and all the new data will write out some new file groups.
    // it will NOT write out cdc log files
    assertFalse(hasCDCLogFile(instant4))
    val commitTime4 = instant4.requestedTime
    val cdcDataOnly4 = cdcDataFrame(instantBefore(commitTime4))
    val insertedCnt4 = 50
    val deletedCnt4 = currentSnapshotData.count()
    assertCDCOpCnt(cdcDataOnly4, insertedCnt4, 0, deletedCnt4)
    totalInsertedCnt += insertedCnt4
    totalDeletedCnt += deletedCnt4
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)
    val cdcDataOrdered = cdcDataFrame(instantBefore(commitTime1)).orderBy("ts_ms")
    assertCDCOpCnt(cdcDataOrdered, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)
    assertEquals(allVisibleCDCData.collect().length, cdcDataOrdered.collect().length)

    val records5 = recordsToStrings(dataGen.generateInserts("005", 7)).asScala.toList
    val inputDF5 = spark.read.json(spark.sparkContext.parallelize(records5, 2))
    inputDF5.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)

    val records6 = recordsToStrings(dataGen.generateInserts("006", 3)).asScala.toList
    val inputDF6 = spark.read.json(spark.sparkContext.parallelize(records6, 2))
    inputDF6.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)

    // Upsert Operation With Clean Operation
    val records7 = recordsToStrings(dataGen.generateUniqueUpdates("007", 30)).asScala.toList
    val inputDF7 = spark.read.json(spark.sparkContext.parallelize(records7, 2))
    inputDF7.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.clean.automatic", "true")
      .option("hoodie.keep.min.commits", "4")
      .option("hoodie.keep.max.commits", "5")
      .option("hoodie.clean.commits.retained", "3")
      .mode(SaveMode.Append)
      .save(basePath)
    val instant7 = metaClient.reloadActiveTimeline.getCommitsTimeline.lastInstant().get()
    // part of data are updated, it will write out cdc log files.
    val cdcDataOnly7 = cdcDataFrame(instantBefore(instant7.requestedTime))
    val currentData = spark.read.format("hudi").load(basePath)
    val insertedCnt7 = currentData.count() - 60
    val updatedCnt7 = 30 - insertedCnt7
    assertCDCOpCnt(cdcDataOnly7, insertedCnt7, updatedCnt7, 0)
    // here cause we do the clean operation and just remain the commit4 to commit7,
    // so we need to reset the total cnt.
    // 60 is the number of inserted records since commit 4.
    totalInsertedCnt = 60 + insertedCnt7
    totalUpdatedCnt = updatedCnt7
    totalDeletedCnt = 0
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime4))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // Bulk_Insert Operation With Clean Operation
    val records8 = recordsToStrings(dataGen.generateInserts("008", 20)).asScala.toList
    val inputDF8 = spark.read.json(spark.sparkContext.parallelize(records8, 2))
    inputDF8.write.format("org.apache.hudi")
      .options(options)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant8 = metaClient.reloadActiveTimeline.lastInstant().get()
    // the files which keep all the old data will be replaced directly.
    // and all the new data will write out some new file groups.
    // it will NOT write out cdc log files
    assertFalse(hasCDCLogFile(instant8))
    val commitTime8 = instant8.requestedTime
    val cdcDataOnly8 = cdcDataFrame(instantBefore(commitTime8))
    assertCDCOpCnt(cdcDataOnly8, 20, 0, 0)
    totalInsertedCnt += 20
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime4))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // test start commit time in archived timeline. cdc query should fail
    assertThrows(classOf[HoodieException], () => {
      cdcDataFrame(instantBefore(commitTime1))
    })
  }

  /**
   * Step1: Insert 100
   * Step2: Upsert 50
   * Step3: Delete 20 With Compaction
   * Step4: Bulk_Insert 100
   * Step5: Upsert 60 With Clustering
   * Step6: Insert Overwrite 70
   * Step7,8: Insert 10 in two commits
   * Step9: Upsert 30 With Clean
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieCDCSupplementalLoggingMode])
  def testMORDataSourceWrite(loggingMode: HoodieCDCSupplementalLoggingMode): Unit = {
    val options = commonOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key() -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode.name()
    )

    var totalInsertedCnt = 0L
    var totalUpdatedCnt = 0L
    var totalDeletedCnt = 0L
    var allVisibleCDCData = spark.emptyDataFrame

    // 1. Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    metaClient = createMetaClient(spark, basePath)

    val schemaResolver = new TableSchemaResolver(metaClient)
    val dataSchema = schemaResolver.getTableSchema(false)
    val cdcSchema = schemaBySupplementalLoggingMode(loggingMode, dataSchema)

    totalInsertedCnt += 100
    val instant1 = metaClient.reloadActiveTimeline.lastInstant().get()
    // all the data is new-coming, it will write out cdc log files.
    assertFalse(hasCDCLogFile(instant1))
    val commitTime1 = instant1.requestedTime
    val cdcDataOnly1 = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(cdcDataOnly1, 100, 0, 0)

    // 2. Upsert Operation
    val records2_1 = recordsToStrings(dataGen.generateUniqueUpdates("001", 30)).asScala.toList
    val inputDF2_1 = spark.read.json(spark.sparkContext.parallelize(records2_1, 2))
    val records2_2 = recordsToStrings(dataGen.generateInserts("001", 20)).asScala.toList
    val inputDF2_2 = spark.read.json(spark.sparkContext.parallelize(records2_2, 2))
    inputDF2_1.union(inputDF2_2).write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant2 = metaClient.reloadActiveTimeline.lastInstant().get()

    // part of data are updated, it will write out cdc log files
    assertTrue(hasCDCLogFile(instant2))
    val cdcDataFromCDCLogFile2 = getCDCLogFile(instant2).flatMap(readCDCLogFile(_, cdcSchema))
    assertEquals(cdcDataFromCDCLogFile2.size, 50)
    // check op
    assertEquals(cdcDataFromCDCLogFile2.count(r => r.getData.asInstanceOf[GenericRecord].get(0).toString == "u"), 30)
    assertEquals(cdcDataFromCDCLogFile2.count(r => r.getData.asInstanceOf[GenericRecord].get(0).toString == "i"), 20)

    val commitTime2 = instant2.requestedTime
    var currentSnapshotData = spark.read.format("hudi").load(basePath)
    // at the last commit, 100 records are inserted.
    val insertedCnt2 = currentSnapshotData.count() - 100
    val updatedCnt2 = 50 - insertedCnt2
    val cdcDataOnly2 = cdcDataFrame(instantBefore(commitTime2))
    assertCDCOpCnt(cdcDataOnly2, insertedCnt2, updatedCnt2, 0)
    totalUpdatedCnt += updatedCnt2
    totalInsertedCnt += insertedCnt2

    // 3. Delete Operation With Compaction Operation
    val records3 = deleteRecordsToStrings(dataGen.generateUniqueDeletes(20)).asScala.toList
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .options(options)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.DELETE_OPERATION_OPT_VAL)
      .option("hoodie.compact.inline", "true")
      .option("hoodie.compact.inline.max.delta.commits", "1")
      .mode(SaveMode.Append)
      .save(basePath)
    val instant3 = metaClient.reloadActiveTimeline.lastInstant().get()
    // in cases that there is log files, it will NOT write out cdc log files.
    // But instant3 is the compaction instant, not the delete one. so we omit to test.
    val commitTime3 = instant3.requestedTime
    currentSnapshotData = spark.read.format("hudi").load(basePath)
    // here we use `commitTime2` to query the change data in commit 3.
    // because `commitTime3` is the ts of the clustering operation, not the delete operation.
    val cdcDataOnly3 = cdcDataFrame(commitTime2)
    assertCDCOpCnt(cdcDataOnly3, 0, 0, 20)

    totalDeletedCnt += 20
    // all the change data  in the range [commitTime1, commitTime3]
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // 4. Bulk_Insert Operation
    val records4 = recordsToStrings(dataGen.generateInserts("003", 100)).asScala.toList
    val inputDF4 = spark.read.json(spark.sparkContext.parallelize(records4, 2))
    inputDF4.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.compact.inline", "false")
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BULK_INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant4 = metaClient.reloadActiveTimeline.lastInstant().get()
    // all the new data will write out some new file groups.
    // it will NOT write out cdc log files
    assertFalse(hasCDCLogFile(instant4))
    val commitTime4 = instant4.requestedTime
    val cntForInstant4 = spark.read.format("hudi").load(basePath).count()
    val cdcDataOnly4 = cdcDataFrame(instantBefore(commitTime4))
    val insertedCnt4 = 100
    assertCDCOpCnt(cdcDataOnly4, insertedCnt4, 0, 0)

    totalInsertedCnt += insertedCnt4
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)
    val cdcDataOrdered = cdcDataFrame(instantBefore(commitTime1)).orderBy("ts_ms")
    assertCDCOpCnt(cdcDataOrdered, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)
    assertEquals(allVisibleCDCData.collect().length, cdcDataOrdered.collect().length)

    // 5. Upsert Operation With Clustering Operation
    val records5 = recordsToStrings(dataGen.generateUniqueUpdates("004", 60)).asScala.toList
    val inputDF5 = spark.read.json(spark.sparkContext.parallelize(records5, 2))
    inputDF5.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.clustering.inline", "true")
      .option("hoodie.clustering.inline.max.commits", "1")
      .option("hoodie.compact.inline", "false")
      .mode(SaveMode.Append)
      .save(basePath)
    val instant5 = metaClient.reloadActiveTimeline.lastInstant().get()
    // in cases that there is log files, it will NOT write out cdc log files.
    // But instant9 is the clustering instant, not the upsert one. so we omit to test.
    val commitTime5 = instant5.requestedTime
    // here we use `commitTime4` to query the change data in commit 5.
    // because `commitTime5` is the ts of the clean operation, not the upsert operation.
    val cdcDataOnly5 = cdcDataFrame(commitTime4)
    val cntForInstant5 = spark.read.format("hudi").load(basePath).count()
    val insertedCnt5 = cntForInstant5 - cntForInstant4
    val updatedCnt5 = 60 - insertedCnt5
    assertCDCOpCnt(cdcDataOnly5, insertedCnt5, updatedCnt5, 0)

    totalInsertedCnt += insertedCnt5
    totalUpdatedCnt += updatedCnt5
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // check both starting and ending are provided
    val cdcDataFrom3To4 = cdcDataFrame(commitTime2, commitTime4)
    assertCDCOpCnt(cdcDataFrom3To4, insertedCnt4, 0, 20)

    // 6. Insert Overwrite Operation
    val records6 = recordsToStrings(dataGen.generateInserts("005", 70)).asScala.toList
    val inputDF6 = spark.read.json(spark.sparkContext.parallelize(records6, 2))
    inputDF6.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.compact.inline", "false")
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_TABLE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant6 = metaClient.reloadActiveTimeline.lastInstant().get()
    // the files which keep all the old data will be replaced directly.
    // and all the new data will write out some new file groups.
    // it will NOT write out cdc log files
    assertFalse(hasCDCLogFile(instant6))
    val commitTime6 = instant6.requestedTime
    val cntForInstant6 = spark.read.format("hudi").load(basePath).count()
    val cdcDataOnly6 = cdcDataFrame(instantBefore(commitTime6))
    assertCDCOpCnt(cdcDataOnly6, 70, 0, cntForInstant5)
    totalInsertedCnt += 70
    totalDeletedCnt += cntForInstant5
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // 7,8. insert 10 records
    val records7 = recordsToStrings(dataGen.generateInserts("006", 7)).asScala.toList
    val inputDF7 = spark.read.json(spark.sparkContext.parallelize(records7, 2))
    inputDF7.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.compact.inline", "false")
      .mode(SaveMode.Append)
      .save(basePath)
    totalInsertedCnt += 7

    val records8 = recordsToStrings(dataGen.generateInserts("007", 3)).asScala.toList
    val inputDF8 = spark.read.json(spark.sparkContext.parallelize(records8, 2))
    inputDF8.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.compact.inline", "false")
      .mode(SaveMode.Append)
      .save(basePath)
    val instant8 = metaClient.reloadActiveTimeline.lastInstant().get()
    val commitTime8 = instant8.requestedTime
    totalInsertedCnt += 3

    // 8. Upsert Operation With Clean Operation
    val inputDF9 = inputDF6.limit(30) // 30 updates to inserts added after insert overwrite table. if not for this, updates generated from datagne,
    // could split as inserts and updates from hudi standpoint due to insert overwrite table operation.
    inputDF9.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.clean.automatic", "true")
      .option("hoodie.keep.min.commits", "16")
      .option("hoodie.keep.max.commits", "17")
      .option("hoodie.clean.commits.retained", "15")
      .option("hoodie.compact.inline", "false")
      .mode(SaveMode.Append)
      .save(basePath)
    val instant9 = metaClient.reloadActiveTimeline.lastInstant().get()
    // in cases that there is log files, it will NOT write out cdc log files.
    // But instant9 is the clean instant, not the upsert one. so we omit to test.
    val commitTime9 = instant9.requestedTime
    val cntForInstant9 = spark.read.format("hudi").load(basePath).count()
    val cdcDataOnly9 = cdcDataFrame(commitTime8)
    val insertedCnt9 = cntForInstant9 - cntForInstant6 - 10
    val updatedCnt9 = 30 - insertedCnt9
    assertCDCOpCnt(cdcDataOnly9, insertedCnt9, updatedCnt9, 0)

    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt + 30, totalDeletedCnt)
  }

  /**
   * Step1: Insert Data 100
   * Step2: Insert Overwrite Partition
   * Step3: Delete Partition
   * Step4: Upsert
   */
  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,data_before_after,TEN", "MERGE_ON_READ,data_before_after,TEN",
    "COPY_ON_WRITE,data_before,TEN", "MERGE_ON_READ,data_before,TEN",
    "COPY_ON_WRITE,op_key_only,TEN", "MERGE_ON_READ,op_key_only,TEN",
    "COPY_ON_WRITE,data_before_after,SIX", "COPY_ON_WRITE,data_before,SIX", "COPY_ON_WRITE,op_key_only,SIX"))
  def testDataSourceWriteWithPartitionField(tableType: String, loggingMode: String, tableVersion: HoodieTableVersion): Unit = {
    val options = commonOpts ++ Map(
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.versionCode().toString,
      HoodieWriteConfig.AUTO_UPGRADE_VERSION.key -> "false"
    )

    var totalInsertedCnt = 0L
    var totalUpdatedCnt = 0L
    var totalDeletedCnt = 0L
    var allVisibleCDCData = spark.emptyDataFrame

    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    val partitionToCnt = spark.read.format("hudi").load(basePath)
      .groupBy("partition").count().collect()
      .map(row => row.getString(0) -> row.getLong(1)).toMap
    assert(partitionToCnt.contains(HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH))
    assert(partitionToCnt.contains(HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH))

    // init meta client
    metaClient = createMetaClient(spark, basePath)

    totalInsertedCnt += 100
    val instant1 = metaClient.reloadActiveTimeline.lastInstant().get()
    // all the data is new-coming, it will write out cdc log files.
    assertFalse(hasCDCLogFile(instant1))
    val commitTime1 = instant1.requestedTime
    val cdcDataOnly1 = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(cdcDataOnly1, 100, 0, 0)

    // Insert Overwrite Partition Operation
    val records2 = recordsToStrings(dataGen.generateInsertsForPartition("001", 30, HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(options)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.INSERT_OVERWRITE_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant2 = metaClient.reloadActiveTimeline.lastInstant().get()
    // the files which keep all the old data will be replaced directly.
    // and all the new data will write out some new file groups.
    // it will NOT write out cdc log files
    assertFalse(hasCDCLogFile(instant2))
    val commitTime2 = instant2.requestedTime
    val insertedCnt2 = 30
    val deletedCnt2 = partitionToCnt(HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH)
    val cdcDataOnly2 = cdcDataFrame(instantBefore(commitTime2))
    assertCDCOpCnt(cdcDataOnly2, insertedCnt2, 0, deletedCnt2)

    totalInsertedCnt += insertedCnt2
    totalDeletedCnt += deletedCnt2
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // Drop Partition
    spark.emptyDataFrame.write.format("org.apache.hudi")
      .options(options)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.DELETE_PARTITION_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.PARTITIONS_TO_DELETE.key(), HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant3 = metaClient.reloadActiveTimeline.lastInstant().get()
    // the files belongs to this partition will be replaced directly.
    // it will NOT write out cdc log files.
    assertFalse(hasCDCLogFile(instant3))
    val commitTime3 = instant3.requestedTime
    val cntForInstant3 = spark.read.format("hudi").load(basePath).count()
    // here we use `commitTime2` to query the change data in commit 3.
    // because `commitTime3` is the ts of the clustering operation, not the delete operation.
    val cdcDataOnly3 = cdcDataFrame(instantBefore(commitTime3))
    val deletedCnt3 = partitionToCnt(HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH)
    assertCDCOpCnt(cdcDataOnly3, 0, 0, deletedCnt3)

    totalDeletedCnt += deletedCnt3
    // all the change data  in the range [commitTime1, commitTime3]
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // Upsert Operation
    val records4 = recordsToStrings(dataGen.generateUniqueUpdates("000", 50)).asScala.toList
    val inputDF4 = spark.read.json(spark.sparkContext.parallelize(records4, 2))
    inputDF4.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant4 = metaClient.reloadActiveTimeline.lastInstant().get()
    val commitTime4 = instant4.requestedTime
    val cntForInstant4 = spark.read.format("hudi").load(basePath).count()
    val cdcDataOnly4 = cdcDataFrame(instantBefore(commitTime4))
    val insertedCnt4 = cntForInstant4 - cntForInstant3
    val updatedCnt4 = 50 - insertedCnt4
    assertCDCOpCnt(cdcDataOnly4, insertedCnt4, updatedCnt4, 0)

    totalInsertedCnt += insertedCnt4
    totalUpdatedCnt += updatedCnt4
    allVisibleCDCData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(allVisibleCDCData, totalInsertedCnt, totalUpdatedCnt, totalDeletedCnt)

    // check both starting and ending are provided
    val cdcDataFrom2To3 = cdcDataFrame(instantBefore(commitTime2), commitTime3)
    assertCDCOpCnt(cdcDataFrom2To3, insertedCnt2, 0, deletedCnt2 + deletedCnt3)
  }

  @ParameterizedTest
  @EnumSource(classOf[HoodieCDCSupplementalLoggingMode])
  def testCDCWithMultiBlocksAndLogFiles(loggingMode: HoodieCDCSupplementalLoggingMode): Unit = {
    val (blockSize, logFileSize) = if (loggingMode == OP_KEY_ONLY) {
      // only op and key will be stored in cdc log file, we set the smaller values for the two configs.
      // so that it can also write out more than one cdc log file
      // and each of cdc log file has more that one data block as we expect.
      (256, 1024)
    } else {
      (2048, 5120)
    }
    val options = commonOpts ++ Map(
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode.name(),
      "hoodie.logfile.data.block.max.size" -> blockSize.toString,
      "hoodie.logfile.max.size" -> logFileSize.toString
    )

    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    metaClient = createMetaClient(spark, basePath)

    val schemaResolver = new TableSchemaResolver(metaClient)
    val dataSchema = schemaResolver.getTableSchema(false)
    val cdcSchema = schemaBySupplementalLoggingMode(loggingMode, dataSchema)

    // Upsert Operation
    val hoodieRecords2 = dataGen.generateUniqueUpdates("001", 50)
    val records2 = recordsToStrings(hoodieRecords2).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)
    val instant2 = metaClient.reloadActiveTimeline.lastInstant().get()

    // check cdc data
    val cdcLogFiles2 = getCDCLogFile(instant2)
    val cdcDataFromCDCLogFile2 = cdcLogFiles2.flatMap(readCDCLogFile(_, cdcSchema))
    // check the num of cdc data
    assertEquals(cdcDataFromCDCLogFile2.size, 50)
    // check record key, before, after according to the supplemental logging mode
    checkCDCDataForInsertOrUpdate(loggingMode, cdcSchema, dataSchema,
      cdcDataFromCDCLogFile2, hoodieRecords2, HoodieCDCOperation.UPDATE)

    val commitTime2 = instant2.requestedTime
    var currentSnapshotData = spark.read.format("hudi").load(basePath)
    // at the last commit, 100 records are inserted.
    val insertedCnt2 = currentSnapshotData.count() - 100
    val updatedCnt2 = 50 - insertedCnt2
    val cdcDataOnly2 = cdcDataFrame(instantBefore(commitTime2))
    assertCDCOpCnt(cdcDataOnly2, insertedCnt2, updatedCnt2, 0)
  }

  @Test
  def testCDCWithAWSDMSPayload(): Unit = {
    val options = Map(
      "hoodie.table.name" -> "test",
      "hoodie.datasource.write.recordkey.field" -> "id",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "replicadmstimestamp",
      "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
      "hoodie.datasource.write.partitionpath.field" -> "",
      "hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.AWSDmsAvroPayload",
      "hoodie.table.cdc.enabled" -> "true",
      "hoodie.table.cdc.supplemental.logging.mode" -> "data_before_after"
    )

    val data: Seq[(String, String, String, String)] = Seq(
      ("1", "I", "2023-06-14 15:46:06.953746", "A"),
      ("2", "I", "2023-06-14 15:46:07.953746", "B"),
      ("3", "I", "2023-06-14 15:46:08.953746", "C")
    )

    val schema: StructType = StructType(Seq(
      StructField("id", StringType),
      StructField("Op", StringType),
      StructField("replicadmstimestamp", StringType),
      StructField("code", StringType)
    ))

    val df = spark.createDataFrame(data.map(Row.fromTuple).asJava, schema)
    df.write
      .format("org.apache.hudi")
      .option("hoodie.datasource.write.operation", "upsert")
      .options(options)
      .mode("append")
      .save(basePath)

    assertEquals(spark.read.format("org.apache.hudi").load(basePath).count(), 3)

    val newData: Seq[(String, String, String, String)] = Seq(
      ("3", "D", "2023-06-14 15:47:09.953746", "B")
    )

    val newDf = spark.createDataFrame(newData.map(Row.fromTuple).asJava, schema)

    newDf.write
      .format("org.apache.hudi")
      .option("hoodie.datasource.write.operation", "upsert")
      .options(options)
      .mode("append")
      .save(basePath)

    assertEquals(spark.read.format("org.apache.hudi").load(basePath).count(), 2)
  }

  @ParameterizedTest
  @EnumSource(classOf[HoodieCDCSupplementalLoggingMode])
  def testCDCCleanRetain(loggingMode: HoodieCDCSupplementalLoggingMode): Unit = {
    val options = Map(
      "hoodie.table.cdc.enabled" -> "true",
      "hoodie.table.cdc.supplemental.logging.mode" -> loggingMode.name(),
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      "hoodie.bulkinsert.shuffle.parallelism" -> "2",
      "hoodie.delete.shuffle.parallelism" -> "1",
      "hoodie.datasource.write.recordkey.field" -> "_row_key",
      HoodieTableConfig.ORDERING_FIELDS.key() -> "timestamp",
      "hoodie.table.name" -> ("hoodie_test" + loggingMode.name()),
      "hoodie.clean.automatic" -> "true",
      "hoodie.clean.commits.retained" -> "1"
    )

    // Insert Operation
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    val inputDF1 = spark.read.json(spark.sparkContext.parallelize(records1, 2))
    inputDF1.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    metaClient = createMetaClient(spark, basePath)

    // Upsert Operation
    val hoodieRecords2 = dataGen.generateUniqueUpdates("001", 50)
    val records2 = recordsToStrings(hoodieRecords2).asScala.toList
    val inputDF2 = spark.read.json(spark.sparkContext.parallelize(records2, 2))
    inputDF2.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.datasource.write.operation", "upsert")
      .mode(SaveMode.Append)
      .save(basePath)
    val instant2 = metaClient.reloadActiveTimeline.lastInstant().get()
    val cdcLogFiles2 = getCDCLogFile(instant2)
    assertTrue(isFilesExistInFileSystem(cdcLogFiles2))

    // Upsert Operation
    val hoodieRecords3 = dataGen.generateUniqueUpdates("002", 50)
    val records3 = recordsToStrings(hoodieRecords3).asScala.toList
    val inputDF3 = spark.read.json(spark.sparkContext.parallelize(records3, 2))
    inputDF3.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.datasource.write.operation", "upsert")
      .mode(SaveMode.Append)
      .save(basePath)

    // Upsert Operation
    val hoodieRecords4 = dataGen.generateUniqueUpdates("003", 50)
    val records4 = recordsToStrings(hoodieRecords4).asScala.toList
    val inputDF4 = spark.read.json(spark.sparkContext.parallelize(records4, 2))
    inputDF4.write.format("org.apache.hudi")
      .options(options)
      .option("hoodie.datasource.write.operation", "upsert")
      .mode(SaveMode.Append)
      .save(basePath)
    assertFalse(isFilesExistInFileSystem(cdcLogFiles2))
  }

  @ParameterizedTest
  @EnumSource(classOf[HoodieCDCSupplementalLoggingMode])
  def testCDCWhenFirstWriteContainsUpsertAndDelete(loggingMode: HoodieCDCSupplementalLoggingMode): Unit = {
      val schema = StructType(List(
        StructField("_id", StringType, nullable = true),
        StructField("Op", StringType, nullable = true),
        StructField("replicadmstimestamp", StringType, nullable = true),
        StructField("code", StringType, nullable = true),
        StructField("partition", StringType, nullable = true)
      ))

      val rdd1 = spark.sparkContext.parallelize(Seq(
        Row("1", "I", "2023-06-14 15:46:06.953746", "A", "A"),
        Row("1", "U", "2023-06-20 15:46:06.953746", "A", "A"),
        Row("2", "I", "2023-06-14 15:46:06.953746", "A", "A"),
        Row("2", "D", "2023-06-20 15:46:06.953746", "A", "A")
      ))
      val df1 = spark.createDataFrame(rdd1, schema)
      df1.write.format("hudi")
        .option(DataSourceWriteOptions.TABLE_TYPE.key(), MOR_TABLE_TYPE_OPT_VAL)
        .options(getQuickstartWriteConfigs)
        .option(RECORDKEY_FIELD_OPT_KEY, "_id")
        .option(PRECOMBINE_FIELD_OPT_KEY, "replicadmstimestamp")
        .option(PARTITIONPATH_FIELD_OPT_KEY, "partition")
        .option(HoodieWriteConfig.TBL_NAME.key(), tableName + loggingMode.name())
        .option("hoodie.datasource.write.operation", "upsert")
        .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.ComplexKeyGenerator")
        .option("hoodie.datasource.write.payload.class", "org.apache.hudi.common.model.AWSDmsAvroPayload")
        .option("hoodie.table.cdc.enabled", "true")
        .option("hoodie.table.cdc.supplemental.logging.mode", loggingMode.name())
        .mode(SaveMode.Append).save(basePath)

      val rdd2 = spark.sparkContext.parallelize(Seq(
        Row("1", "U", "2023-06-14 15:46:06.953746", "A", "A"),
        Row("2", "U", "2023-06-20 15:46:06.953746", "A", "A"),
        Row("3", "I", "2023-06-20 15:46:06.953746", "A", "A")
      ))
      val df2 = spark.createDataFrame(rdd2, schema)
      df2.write.format("hudi")
        .option(DataSourceWriteOptions.TABLE_TYPE.key(), MOR_TABLE_TYPE_OPT_VAL)
        .options(getQuickstartWriteConfigs)
        .option(RECORDKEY_FIELD_OPT_KEY, "_id")
        .option(PRECOMBINE_FIELD_OPT_KEY, "replicadmstimestamp")
        .option(PARTITIONPATH_FIELD_OPT_KEY, "partition")
        .option(HoodieWriteConfig.TBL_NAME.key(), tableName + loggingMode.name())
        .option("hoodie.datasource.write.operation", "upsert")
        .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.ComplexKeyGenerator")
        .option("hoodie.datasource.write.payload.class", "org.apache.hudi.common.model.AWSDmsAvroPayload")
        .option("hoodie.table.cdc.enabled", "true")
        .option("hoodie.table.cdc.supplemental.logging.mode", loggingMode.name())
        .mode(SaveMode.Append).save(basePath)

      val metaClient = createMetaClient(spark, basePath)
      val startTimeStamp = metaClient.reloadActiveTimeline().firstInstant().get.requestedTime
      val latestTimeStamp = metaClient.reloadActiveTimeline().lastInstant().get.requestedTime

      val result1 = spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "incremental")
        .option("hoodie.datasource.read.begin.instanttime", "0")
        .option("hoodie.datasource.read.end.instanttime", startTimeStamp)
        .option("hoodie.datasource.query.incremental.format", "cdc")
        .load(basePath)
      result1.collect()
      assertCDCOpCnt(result1, 1, 0, 0)
      assertEquals(result1.count(), 1)

      val result2 = spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "incremental")
        .option("hoodie.datasource.read.begin.instanttime", startTimeStamp)
        .option("hoodie.datasource.read.end.instanttime", latestTimeStamp)
        .option("hoodie.datasource.query.incremental.format", "cdc")
        .load(basePath)
      result2.collect()
      assertCDCOpCnt(result2, 2, 1, 0)
      assertEquals(result2.count(), 3)

      val result3 = spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "incremental")
        .option("hoodie.datasource.read.begin.instanttime", "0")
        .option("hoodie.datasource.read.end.instanttime", latestTimeStamp)
        .option("hoodie.datasource.query.incremental.format", "cdc")
        .load(basePath)
      result3.collect()
      assertCDCOpCnt(result3, 3, 1, 0)
      assertEquals(result3.count(), 4)
    }

  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,data_before_after", "MERGE_ON_READ,data_before_after",
    "COPY_ON_WRITE,data_before", "MERGE_ON_READ,data_before",
    "COPY_ON_WRITE,op_key_only", "MERGE_ON_READ,op_key_only"))
  def testCDCWithComplexDataTypes(tableType: String, loggingMode: String): Unit = {
    // Create a schema with complex data types
    val complexSchema = StructType(Seq(
      StructField("_row_key", StringType, nullable = false),
      StructField("timestamp", LongType, nullable = false),
      StructField("simple_field", StringType, nullable = true),
      StructField("array_field", ArrayType(IntegerType), nullable = true),
      StructField("map_field", MapType(StringType, StringType), nullable = true),
      StructField("struct_field", StructType(Seq(
        StructField("name", StringType, nullable = true),
        StructField("age", IntegerType, nullable = true)
      )), nullable = true)
    ))
    val options = commonOpts ++ Map(
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode,
      DataSourceWriteOptions.TABLE_TYPE.key() -> tableType,
      "hoodie.table.name" -> "test_complex_data_types"
    )

    // Create initial data with complex types
    val initialData = spark.createDataFrame(spark.sparkContext.parallelize(Seq(
      Row("key1", 1001L, "value1", Array(1, 2, 3), Map("key1" -> "val1", "key2" -> "val2"), Row("John", 30)),
      Row("key2", 1002L, "value2", Array(4, 5, 6), Map("key3" -> "val3", "key4" -> "val4"), Row("Jane", 25))
    )), complexSchema)

    // Write initial data
    initialData.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)

    // Get the first commit time
    val instant1 = metaClient.reloadActiveTimeline.lastInstant().get()
    val commitTime1 = instant1.requestedTime

    // Verify initial CDC data
    val cdcData1 = cdcDataFrame(instantBefore(commitTime1))
    assertEquals(2, cdcData1.count())
    assertCDCOpCnt(cdcData1, 2, 0, 0)

    // Check that complex data types are properly serialized in CDC data
    val cdcRows = cdcData1.collect()
    cdcRows.foreach { row =>
      val afterJson = row.getAs[String]("after").replace(" ", "")
      assertTrue(afterJson != null)
      if (afterJson.contains(""""_row_key":"key1"""")) {
        assertTrue(afterJson.contains(""""array_field":[1,2,3]"""), s"Expected array field in: $afterJson")
        assertTrue(afterJson.contains(""""map_field":{"key1":"val1","key2":"val2"}"""), s"Expected map field in: $afterJson")
        assertTrue(afterJson.contains(""""struct_field":{"name":"John","age":30}"""), s"Expected struct field in: $afterJson")
      } else if (afterJson.contains(""""_row_key":"key2"""")) {
        assertTrue(afterJson.contains(""""array_field":[4,5,6]"""), s"Expected array field in: $afterJson")
        assertTrue(afterJson.contains(""""map_field":{"key3":"val3","key4":"val4"}"""), s"Expected map field in: $afterJson")
        assertTrue(afterJson.contains(""""struct_field":{"name":"Jane","age":25}"""), s"Expected struct field in: $afterJson")
      }
    }

    // Upsert with updated complex data
    val updatedData = spark.createDataFrame(spark.sparkContext.parallelize(Seq(
      Row("key1", 1005L, "updated_value1", Array(7, 8, 9), Map("key5" -> "val5", "key6" -> "val6"), Row("Jack", 35)),
      Row("key3", 1001L, "value3", Array(10, 11), Map("key7" -> "val7"), Row("Bob", 40))
    )), complexSchema)

    // Write updated data
    updatedData.write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)

    val instant2 = metaClient.reloadActiveTimeline.lastInstant().get()
    val commitTime2 = instant2.requestedTime

    // Check CDC data for upsert operation
    val cdcData2 = cdcDataFrame(commitTime1)
    val updatedCnt = cdcData2.collect().count(r => r.getAs[String]("op") == "u")
    val insertedCnt = cdcData2.collect().count(r => r.getAs[String]("op") == "i")

    assertTrue(updatedCnt >= 1, s"Expected at least 1 update operation, got $updatedCnt")
    assertTrue(insertedCnt >= 1, s"Expected at least 1 insert operation, got $insertedCnt")

    // Verify that CDC data contains properly formatted complex data types
    val allCDCData = cdcDataFrame(instantBefore(commitTime2))
    val allRows = allCDCData.collect()

    // Look for the updated record in CDC
    val updatedRecordFound = allRows.exists { row =>
      val afterJson = row.getAs[String]("after").replace(" ", "")
      afterJson != null && afterJson.contains(""""simple_field":"updated_value1"""") &&
        afterJson.contains(""""array_field":[7,8,9]""") &&
        afterJson.contains(""""map_field":{"key5":"val5","key6":"val6"}""") &&
        afterJson.contains(""""struct_field":{"name":"Jack","age":35}""")
    }
    assertTrue(updatedRecordFound, "Should have found the updated record with complex data types in CDC")

    // Look for the new record in CDC
    val newRecordFound = allRows.exists { row =>
      val afterJson = row.getAs[String]("after").replace(" ", "")
      afterJson != null && afterJson.contains(""""simple_field":"value3""") &&
        afterJson.contains(""""array_field":[10,11]""") &&
        afterJson.contains(""""map_field":{"key7":"val7"}""") &&
        afterJson.contains(""""struct_field":{"name":"Bob","age":40}""")
    }
    assertTrue(newRecordFound, "Should have found the new record with complex data types in CDC")
  }

  /**
   * Regression test for HUDI-14363: the CDC incremental query must produce before/after images
   * that contain only business columns, never the _hoodie_* meta columns. Before the fix, images
   * inferred directly from base/log data files (e.g. the BASE_FILE_INSERT case, which is hit by an
   * insert-only commit that writes no CDC log file) leaked the meta columns, while images served
   * from the supplemental CDC log did not - producing an inconsistent, alternating-per-commit
   * schema. This reproduces the reporter's scenario (MOR + inline compaction every delta commit +
   * upsert inserts) and asserts no image carries meta fields for any supplemental logging mode.
   */
  @ParameterizedTest
  @EnumSource(classOf[HoodieCDCSupplementalLoggingMode])
  def testCDCImagesExcludeHoodieMetaFields(loggingMode: HoodieCDCSupplementalLoggingMode): Unit = {
    val options = commonOpts ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key() -> DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL,
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode.name(),
      "hoodie.compact.inline" -> "true",
      "hoodie.compact.inline.max.delta.commits" -> "1"
    )

    // 1. Insert - this commit writes no CDC log file, so its change data is inferred from the base
    // file via the BASE_FILE_INSERT case (the path that previously leaked _hoodie_* meta columns).
    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    spark.read.json(spark.sparkContext.parallelize(records1, 2))
      .write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)
    val instant1 = metaClient.reloadActiveTimeline.lastInstant().get()
    assertFalse(hasCDCLogFile(instant1))
    val commitTime1 = instant1.requestedTime

    // 2. Upsert (updates + new inserts) - exercises the supplemental CDC log (AS_IS) path too.
    val updates = recordsToStrings(dataGen.generateUniqueUpdates("001", 30)).asScala.toList
    val inserts = recordsToStrings(dataGen.generateInserts("001", 20)).asScala.toList
    spark.read.json(spark.sparkContext.parallelize(updates ++ inserts, 2))
      .write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)

    // Read all change data and assert no before/after image contains a Hudi meta column. Note we
    // check the actual meta-column names rather than the "_hoodie_" prefix: _hoodie_is_deleted is a
    // business/payload field (the soft-delete marker carried in the record schema), not a meta
    // column, so it is expected to remain in the image.
    val allCDCData = cdcDataFrame(instantBefore(commitTime1)).collect()
    assertTrue(allCDCData.nonEmpty, "Expected some CDC rows")
    allCDCData.foreach { row =>
      Seq("before", "after").foreach { col =>
        val json = row.getAs[String](col)
        if (json != null) {
          HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.asScala.foreach { metaCol =>
            assertFalse(json.contains(metaCol),
              s"$col image should not contain meta column $metaCol, but was: $json")
          }
        }
      }
    }
  }

  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,earliest", "MERGE_ON_READ,earliest", "COPY_ON_WRITE,EARLIEST", "MERGE_ON_READ,EARLIEST"))
  def testCDCReadFromEarliest(tableType: String, beginInstant: String): Unit = {
    val options = commonOpts ++ Map(DataSourceWriteOptions.TABLE_TYPE.key() -> tableType)

    val records1 = recordsToStrings(dataGen.generateInserts("000", 100)).asScala.toList
    spark.read.json(spark.sparkContext.parallelize(records1, 2))
      .write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)
    val commitTime1 = metaClient.reloadActiveTimeline.lastInstant().get().requestedTime

    val records2 = recordsToStrings(dataGen.generateUniqueUpdates("001", 30)).asScala.toList
    spark.read.json(spark.sparkContext.parallelize(records2, 2))
      .write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)

    val cdcFromEarliest = cdcDataFrame(beginInstant)
    assertCDCOpCnt(cdcFromEarliest, 100, 30, 0)
    assertEquals(
      cdcDataFrame(instantBefore(commitTime1)).collect().map(_.toString).sorted.toSeq,
      cdcFromEarliest.collect().map(_.toString).sorted.toSeq)
  }

  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,data_before_after,TEN", "MERGE_ON_READ,data_before_after,TEN",
    "COPY_ON_WRITE,data_before,TEN", "MERGE_ON_READ,data_before,TEN",
    "COPY_ON_WRITE,op_key_only,TEN", "MERGE_ON_READ,op_key_only,TEN",
    "COPY_ON_WRITE,data_before_after,NINE", "MERGE_ON_READ,data_before_after,NINE",
    "COPY_ON_WRITE,data_before,NINE", "MERGE_ON_READ,data_before,NINE",
    "COPY_ON_WRITE,op_key_only,NINE", "MERGE_ON_READ,op_key_only,NINE"))
  def testCDCImagesWithLogicalTypes(tableType: String, loggingMode: String, tableVersion: HoodieTableVersion): Unit = {
    val schema = StructType(Seq(
      StructField("_row_key", StringType, nullable = false),
      StructField("timestamp", LongType, nullable = false),
      StructField("amt", DecimalType(7, 2), nullable = true),
      StructField("d", DateType, nullable = true),
      StructField("ts", TimestampType, nullable = true)
    ))
    val options = commonOpts ++ Map(
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode,
      DataSourceWriteOptions.TABLE_TYPE.key() -> tableType,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.versionCode().toString,
      HoodieWriteConfig.AUTO_UPGRADE_VERSION.key -> "false"
    )
    val day = LocalDate.of(2026, 10, 13)
    val ts = Instant.parse("2026-10-13T17:00:00.123456Z")

    val inserts = (1 to 3).map(i => Row(i.toString, 1L, new java.math.BigDecimal("1.25"), day, ts))
    spark.createDataFrame(inserts.asJava, schema)
      .write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Overwrite)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)
    val commitTime1 = metaClient.reloadActiveTimeline.lastInstant().get().requestedTime

    val update = Seq(Row("1", 2L, new java.math.BigDecimal("9.99"), day, ts))
    spark.createDataFrame(update.asJava, schema)
      .write.format("org.apache.hudi")
      .options(options)
      .mode(SaveMode.Append)
      .save(basePath)

    val cdcData = cdcDataFrame(instantBefore(commitTime1))
    assertCDCOpCnt(cdcData, 3, 1, 0)
    val updateRow = cdcData.where("op = 'u'").select("before", "after").head()
    assertEquals(
      """{"_row_key":"1","timestamp":1,"amt":1.25,"d":"2026-10-13","ts":"2026-10-13T17:00:00.123456Z"}""",
      updateRow.getString(0))
    assertEquals(
      """{"_row_key":"1","timestamp":2,"amt":9.99,"d":"2026-10-13","ts":"2026-10-13T17:00:00.123456Z"}""",
      updateRow.getString(1))
  }

  /**
   * With duplicate inserts allowed, an insert into a small file writes a new version of the file that holds the
   * existing records and the new ones, without a cdc log. Only the new ones are changes of that commit.
   */
  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,data_before_after", "MERGE_ON_READ,data_before_after",
    "COPY_ON_WRITE,data_before", "MERGE_ON_READ,data_before",
    "COPY_ON_WRITE,op_key_only", "MERGE_ON_READ,op_key_only"))
  def testInsertIntoExistingBaseFile(tableType: String, loggingMode: String): Unit = {
    val options = Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key -> loggingMode,
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false")
    val insert = DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL
    val upsert = DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL

    val commit1 = writeRows(options, insert, ("1", "a", "p1"), ("1", "b", "p2"))
    val commit2 = writeRows(options, insert, ("2", "c", "p1"))
    // key 1 exists in p1 already, and key 3 occurs twice
    val commit3 = writeRows(options, insert, ("1", "d", "p1"), ("3", "e", "p1"), ("3", "f", "p1"))
    val commit4 = writeRows(options, upsert, ("2", "g", "p1"))
    val commit5 = writeRows(options, insert, ("4", "h", "p1"), ("4", "i", "p2"))
    Seq(commit2, commit3).foreach { commit =>
      val stats = metaClient.getActiveTimeline.readCommitMetadata(commit).getWriteStats
      assertEquals(1, stats.size())
      assertTrue(stats.get(0).getNumInserts < stats.get(0).getNumWrites, "The insert should rewrite an existing base file")
    }

    val commit3Changes = Seq(
      (commit3.requestedTime, "i", null, image("1", "d", "p1")),
      (commit3.requestedTime, "i", null, image("3", "e", "p1")),
      (commit3.requestedTime, "i", null, image("3", "f", "p1")))
    val allChanges = Seq(
      (commit1.requestedTime, "i", null, image("1", "a", "p1")),
      (commit1.requestedTime, "i", null, image("1", "b", "p2")),
      (commit2.requestedTime, "i", null, image("2", "c", "p1"))) ++ commit3Changes ++ Seq(
      (commit4.requestedTime, "u", image("2", "c", "p1"), image("2", "g", "p1")),
      (commit5.requestedTime, "i", null, image("4", "h", "p1")),
      (commit5.requestedTime, "i", null, image("4", "i", "p2")))
    assertEquals(allChanges, readChanges(cdcDataFrame("earliest")))
    assertEquals(commit3Changes, readChanges(cdcDataFrame(commit2.requestedTime, commit3.requestedTime)))
  }

  /**
   * The inserted records of a rewritten base file are recognized by their commit time, so the other meta fields are
   * not needed.
   */
  @ParameterizedTest
  @EnumSource(value = classOf[MetaFieldsMode], names = Array("COMMIT_TIME_ONLY", "COMMIT_TIME_AND_FILE_NAME"))
  def testInsertIntoExistingBaseFileWithCommitTime(metaFieldsMode: MetaFieldsMode): Unit = {
    val options = Map(HoodieTableConfig.META_FIELDS_MODE.key -> metaFieldsMode.name)
    val insert = DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL
    val commit1 = writeRows(options, insert, ("1", "a", "p1"))
    val commit2 = writeRows(options, insert, ("2", "b", "p1"))

    assertEquals(
      Seq((commit1.requestedTime, "i", null, image("1", "a", "p1")), (commit2.requestedTime, "i", null, image("2", "b", "p1"))),
      readChanges(cdcDataFrame("earliest")))
  }

  /**
   * Without commit times, the inserted records of a rewritten base file cannot be recognized. This is a MERGE_ON_READ
   * table, because Spark rejects every CDC query on a COPY_ON_WRITE table without commit times.
   */
  @Test
  def testInsertIntoExistingBaseFileWithoutCommitTime(): Unit = {
    val options = Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> MOR_TABLE_TYPE_OPT_VAL,
      HoodieTableConfig.META_FIELDS_MODE.key -> MetaFieldsMode.NONE.name)
    insertKeys(options, Seq("1"))
    insertKeys(options, Seq("2"))

    assertCDCQueryFails("_hoodie_commit_time is not populated")
  }

  /**
   * The statistics of an insert that rewrites a file count the delete-marked records as inserts, so they can equal
   * those of a new file. Whether such a record removed an existing one is unknown, so the query has to fail.
   */
  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,2,1,2", "MERGE_ON_READ,2,1,2",
    "COPY_ON_WRITE,1,1,1", "COPY_ON_WRITE,1,0,1", "COPY_ON_WRITE,1,1,2"))
  def testInsertOfDeleteMarkedRecords(tableType: String, numExisting: Int, numNew: Int, numMarked: Int): Unit = {
    val options = Map(DataSourceWriteOptions.TABLE_TYPE.key -> tableType)
    // the delete-marked record of the first insert goes into a new file
    insertKeys(options, Seq("0"), markedKeys = Seq("90"))
    val existingKeys = (1 until numExisting).map(_.toString)
    existingKeys.foreach(key => insertKeys(options, Seq(key)))
    assertEquals("0" +: existingKeys, insertedKeys(cdcDataFrame("earliest")))

    insertKeys(options, (10 until 10 + numNew).map(_.toString), markedKeys = (91 until 91 + numMarked).map(_.toString))
    assertCDCQueryFails(deleteMarkedRecordsMessage)
  }

  /**
   * Without duplicates, an insert removes the existing records that its delete-marked records match. If CDC was off at
   * that time, there is no cdc log that tells so.
   */
  @Test
  def testInsertOfDeleteMarkedRecordsBeforeEnablingCDC(): Unit = {
    insertKeys(optionsWithoutCDCAndDuplicates, Seq("1", "2"))
    insertKeys(optionsWithoutCDCAndDuplicates, Seq("3"), markedKeys = Seq("2"))
    assertEquals(Seq("1", "3"), spark.read.format("hudi").load(basePath).select("_row_key").collect().map(_.getString(0)).sorted.toSeq)

    enableCDC()
    assertCDCQueryFails(deleteMarkedRecordsMessage)
  }

  /**
   * Without duplicates, an insert updates the existing records with the same keys. If CDC was off at that time, the
   * updated records must not be returned as inserts.
   */
  @Test
  def testInsertOfExistingKeyBeforeEnablingCDC(): Unit = {
    insertKeys(optionsWithoutCDCAndDuplicates, Seq("1"))
    insertKeys(optionsWithoutCDCAndDuplicates, Seq("1", "2"))

    enableCDC()
    assertCDCQueryFails("There should be a cdc log file.")
  }

  private val deleteMarkedRecordsMessage = "an insert with delete-marked records rewrote an existing file"

  private val optionsWithoutCDCAndDuplicates = Map(
    HoodieTableConfig.CDC_ENABLED.key -> "false",
    HoodieWriteConfig.MERGE_ALLOW_DUPLICATE_ON_INSERTS_ENABLE.key -> "false")

  private def enableCDC(): Unit = {
    val cdcProps = new Properties()
    cdcProps.put(HoodieTableConfig.CDC_ENABLED.key, "true")
    HoodieTableConfig.update(metaClient.getStorage, metaClient.getMetaPath, cdcProps)
  }

  private def assertCDCQueryFails(expectedMessage: String): Unit = {
    val exception = assertThrows(classOf[HoodieException], () => cdcDataFrame("earliest").collect())
    assertTrue(exception.getMessage.contains(expectedMessage), exception.getMessage)
  }

  private def insertKeys(options: Map[String, String], keys: Seq[String], markedKeys: Seq[String] = Seq.empty): Unit = {
    writeData(options, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL,
      spark.createDataFrame((keys.map((_, false)) ++ markedKeys.map((_, true))).map { case (key, marked) => (key, "p1", 1L, marked) })
        .toDF("_row_key", "partition", "timestamp", HoodieRecord.HOODIE_IS_DELETED_FIELD))
  }

  private def insertedKeys(cdcData: DataFrame): Seq[String] = {
    cdcData.where("op = 'i'").selectExpr("get_json_object(after, '$._row_key')").collect().map(_.getString(0)).sorted.toSeq
  }

  private def writeRows(options: Map[String, String], operation: String, rows: (String, String, String)*): HoodieInstant = {
    writeData(options, operation, spark.createDataFrame(rows.map { case (key, name, partition) => (key, name, partition, 1L) })
      .toDF("_row_key", "name", "partition", "timestamp"))
  }

  private def writeData(options: Map[String, String], operation: String, data: DataFrame): HoodieInstant = {
    data.coalesce(1)
      .write.format("hudi")
      .options(commonOpts ++ options)
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .mode(SaveMode.Append)
      .save(basePath)
    metaClient = createMetaClient(spark, basePath)
    metaClient.getCommitsTimeline.lastInstant().get()
  }

  private def image(key: String, name: String, partition: String): String =
    s"""{"_row_key":"$key","name":"$name","partition":"$partition","timestamp":1}"""

  private def readChanges(cdcData: DataFrame): Seq[(String, String, String, String)] = {
    cdcData.select("ts_ms", "op", "before", "after").collect()
      .map(row => (row.getString(0), row.getString(1), row.getString(2), row.getString(3)))
      .sortBy { case (commitTime, _, _, after) => (commitTime, after) }
      .toSeq
  }
}
