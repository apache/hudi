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

import org.apache.hudi.{DataSourceWriteOptions, DefaultSparkRecordMerger}
import org.apache.hudi.DataSourceReadOptions.{INCREMENTAL_FORMAT, INCREMENTAL_FORMAT_CDC_VAL, QUERY_TYPE, QUERY_TYPE_INCREMENTAL_OPT_VAL, START_COMMIT}
import org.apache.hudi.common.config.HoodieStorageConfig
import org.apache.hudi.common.model.HoodieRecordMerger
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.functional.TestDataSourceMergeModes.{CustomStrategySparkMerger, MergeRec}
import org.apache.hudi.functional.WriteScenarioTestUtils.{commitCounts, completedActions, lastCommitStats, latestFileSlices, tableRow, CommitCounts, TableRow}
import org.apache.hudi.io.{CustomMerger, CustomPayload}
import org.apache.hudi.testutils.{DataSourceTestUtils, HoodieSparkClientTestBase}

import org.apache.spark.sql.{SaveMode, SparkSession}
import org.junit.jupiter.api.{AfterEach, BeforeEach}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

/**
 * How the merge mode of a table decides between a stored record and an update or delete of it with a higher, equal
 * or lower ordering value, as rows read back, commit counts and change data capture of the write show it.
 */
class TestDataSourceMergeModes extends HoodieSparkClientTestBase {

  var spark: SparkSession = _

  @BeforeEach override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    initHoodieStorage()
  }

  @AfterEach override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
  }

  /**
   * Six records with ordering value 5 take an upsert that updates key 1 with 20 and key 2 with 2, deletes key 3 with
   * 5, key 4 with 20 and key 5 with 2, and inserts key 7. Event time ordering keeps the higher or equal ordering
   * value, commit time ordering the later write, and the custom payload and an Avro-typed custom merger the strictly
   * lower one.
   * On copy-on-write the merge happens in the write and its commit counts and change data capture show only what it
   * applied; on merge-on-read the updates and deletes go to a log file, and the snapshot read and then compaction
   * merge them the same way. A Spark record merger with a custom strategy merges as event time ordering does.
   */
  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,EVENT_TIME_ORDERING", "COPY_ON_WRITE,COMMIT_TIME_ORDERING", "COPY_ON_WRITE,CUSTOM_PAYLOAD",
    "COPY_ON_WRITE,CUSTOM_MERGER", "MERGE_ON_READ,EVENT_TIME_ORDERING", "MERGE_ON_READ,COMMIT_TIME_ORDERING",
    "MERGE_ON_READ,CUSTOM_PAYLOAD", "MERGE_ON_READ,SPARK_MERGER"))
  def testMergeOfUpdatesAndDeletesByOrderingValue(tableType: String, mergeMode: String): Unit = {
    val cow = tableType == "COPY_ON_WRITE"
    val opts = Map(
      HoodieWriteConfig.TBL_NAME.key -> "merge_modes",
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "part",
      HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
      HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE",
      HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
      // the insert of the upsert opens a new file group, so that on merge-on-read the updates and deletes stay in a log
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0",
      HoodieTableConfig.CDC_ENABLED.key -> cow.toString,
      "hoodie.insert.shuffle.parallelism" -> "2",
      "hoodie.upsert.shuffle.parallelism" -> "2") ++ mergeModeOpts(mergeMode)

    write((1 to 6).map(i => MergeRec(s"$i", 5, "p1", "a")), opts)
    val firstCommitCompletion = DataSourceTestUtils.latestCommitCompletionTime(storage, basePath)
    val firstBaseFiles = latestFileSlices(basePath, "p1").map(slice => slice.getFileId -> slice.getBaseFile.get.getCommitTime).toMap
    write(Seq(MergeRec("1", 20, "p1", "b"), MergeRec("2", 2, "p1", "b"), MergeRec.delete("3", 5),
      MergeRec.delete("4", 20), MergeRec.delete("5", 2), MergeRec("7", 15, "p1", "a")), opts)

    val untouched = (1 to 7).map(i => i.toString -> tableRow(s"$i", "p1", if (i == 7) 15 else 5, "a")).toMap
    val (expected, counts, changes) = mergeMode match {
      case "EVENT_TIME_ORDERING" | "SPARK_MERGER" =>
        (untouched - "3" - "4" + ("1" -> tableRow("1", "p1", 20, "b")), (1, 1, 2),
          Seq(("d", "3", "5", null), ("d", "4", "5", null), ("i", "7", null, "15"), ("u", "1", "5", "20")))
      case "COMMIT_TIME_ORDERING" =>
        (untouched -- Seq("3", "4", "5") + ("1" -> tableRow("1", "p1", 20, "b")) + ("2" -> tableRow("2", "p1", 2, "b")), (1, 2, 3),
          Seq(("d", "3", "5", null), ("d", "4", "5", null), ("d", "5", "5", null), ("i", "7", null, "15"),
            ("u", "1", "5", "20"), ("u", "2", "5", "2")))
      case "CUSTOM_PAYLOAD" | "CUSTOM_MERGER" =>
        (untouched - "5" + ("2" -> tableRow("2", "p1", 2, "b")), (1, 1, 1),
          Seq(("d", "5", "5", null), ("i", "7", null, "15"), ("u", "2", "5", "2")))
    }
    val expectedRows = expected.values.toSeq.sorted

    // the merger implementation is not a table property, so a reader and compaction are given it as a writer is
    val mergerOpts = mergeModeOpts(mergeMode).filter(_._1 == HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key)
    assertEquals(expectedRows, readRows(mergerOpts))
    if (cow) {
      assertEquals(CommitCounts("commit", counts._1, counts._2, counts._3), commitCounts(lastCommitStats(basePath)))
      // the custom merger is Avro-typed, which the copy-on-write merge uses; a Spark read needs a Spark-typed merger,
      // which change data capture reads with, so the Avro-typed merger has no change data read here
      if (mergeMode != "CUSTOM_MERGER") {
        assertEquals(changes, cdcChanges(firstCommitCompletion, mergerOpts))
      }
    } else {
      assertEquals(Seq("deltacommit", "deltacommit"), completedActions(basePath))
      // the file groups of the first write keep their base files and the updates and deletes are in their log files
      val original = latestFileSlices(basePath, "p1").filter(slice => firstBaseFiles.contains(slice.getFileId))
      assertEquals((firstBaseFiles, true), (original.map(slice => slice.getFileId -> slice.getBaseFile.get.getCommitTime).toMap,
        original.exists(_.getLogFiles.count() > 0)))
      val compactionOpts = (mergerOpts + (HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
        .map { case (k, v) => s"$k=$v" }.mkString(",")
      spark.sql(s"call run_compaction(op => 'run', path => '$basePath', options => '$compactionOpts')")
      assertEquals(Seq("deltacommit", "deltacommit", "commit"), completedActions(basePath))
      assertEquals(0, logFileCount())
      assertEquals(expectedRows, readRows(mergerOpts))
    }
  }

  private def mergeModeOpts(mergeMode: String): Map[String, String] = mergeMode match {
    case "EVENT_TIME_ORDERING" | "COMMIT_TIME_ORDERING" => Map(HoodieWriteConfig.RECORD_MERGE_MODE.key -> mergeMode)
    case "CUSTOM_PAYLOAD" => Map(
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> "CUSTOM",
      HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key -> classOf[CustomPayload].getName)
    case "CUSTOM_MERGER" => Map(
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> "CUSTOM",
      HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[CustomMerger].getName,
      HoodieWriteConfig.RECORD_MERGE_STRATEGY_ID.key -> CustomMerger.getStrategyId)
    case "SPARK_MERGER" => Map(
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> "CUSTOM",
      HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[CustomStrategySparkMerger].getName,
      HoodieWriteConfig.RECORD_MERGE_STRATEGY_ID.key -> HoodieRecordMerger.CUSTOM_MERGE_STRATEGY_UUID,
      HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet")
  }

  private def write(records: Seq[MergeRec], opts: Map[String, String]): Unit =
    spark.createDataFrame(spark.sparkContext.parallelize(records, 2)).write.format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)

  private def readRows(readOpts: Map[String, String]): Seq[TableRow] =
    spark.read.format("hudi").options(readOpts).load(basePath).select("id", "part", "timestamp", "value").collect()
      .map(r => tableRow(r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted

  /** Operation, record key and the ordering values before and after of each change the writes after `begin` made, sorted. */
  private def cdcChanges(begin: String, readOpts: Map[String, String]): Seq[(String, String, String, String)] =
    spark.read.format("hudi")
      .options(readOpts)
      .option(QUERY_TYPE.key, QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(INCREMENTAL_FORMAT.key, INCREMENTAL_FORMAT_CDC_VAL)
      .option(START_COMMIT.key, begin)
      .load(basePath)
      .selectExpr("op", "coalesce(get_json_object(after, '$.id'), get_json_object(before, '$.id'))",
        "get_json_object(before, '$.timestamp')", "get_json_object(after, '$.timestamp')")
      .collect().map(r => (r.getString(0), r.getString(1), r.getString(2), r.getString(3))).toSeq
      .sortBy(c => (c._1, c._2))

  private def logFileCount(): Int = latestFileSlices(basePath, "p1").map(_.getLogFiles.count().toInt).sum
}

object TestDataSourceMergeModes {

  case class MergeRec(id: String, timestamp: Long, part: String, value: String, _hoodie_is_deleted: Boolean = false)

  object MergeRec {
    def delete(id: String, timestamp: Long): MergeRec = MergeRec(id, timestamp, "p1", "deleted", _hoodie_is_deleted = true)
  }

  /** The default Spark record merger under the custom merge strategy id. */
  class CustomStrategySparkMerger extends DefaultSparkRecordMerger {
    override def getMergingStrategy: String = HoodieRecordMerger.CUSTOM_MERGE_STRATEGY_UUID
  }
}
