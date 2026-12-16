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

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.common.engine.HoodieLocalEngineContext
import org.apache.hudi.common.model.{FileSlice, HoodieReplaceCommitMetadata, WriteOperationType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.timeline.TimelineUtils
import org.apache.hudi.common.table.view.HoodieTableFileSystemView
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieWriteConfig}

import org.apache.spark.sql.{SaveMode, SparkSession}

import scala.collection.JavaConverters._

/**
 * Small keyed records and the table state that the write scenario tests of the datasource assert on: the rows a
 * snapshot read returns, the action and write stats of the last commit, and the latest file slices of a partition.
 */
object WriteScenarioTestUtils {

  case class Rec(id: String, ts: Long, part: String, value: String, _hoodie_is_deleted: Boolean = false)

  /** A row of a snapshot read: record key, partition path, ordering value and payload value. */
  type TableRow = (String, String, Long, String)

  /** Write stats of one commit, summed over its write stats. */
  case class CommitStats(action: String, operation: WriteOperationType, inserts: Long, updates: Long, deletes: Long,
                         fileIds: Set[String], partitionToReplacedFileIds: Map[String, Set[String]])

  /** The action of a commit and its insert, update and delete counts, the part of [[CommitStats]] most cases check. */
  case class CommitCounts(action: String, inserts: Long, updates: Long, deletes: Long)

  def commitCounts(stats: CommitStats): CommitCounts = CommitCounts(stats.action, stats.inserts, stats.updates, stats.deletes)

  def rec(id: String, ts: Long, part: String, value: String): Rec = Rec(id, ts, part, value)

  def deleteRec(id: String, ts: Long, part: String): Rec = Rec(id, ts, part, "deleted", _hoodie_is_deleted = true)

  def tableRow(id: String, part: String, ts: Long, value: String): TableRow = (id, part, ts, value)

  def scenarioOpts(tableType: String): Map[String, String] = Map(
    HoodieWriteConfig.TBL_NAME.key -> "write_scenarios",
    DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "part",
    HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
    // a merge-on-read test runs compaction itself, so that the last commit is the write it checks
    HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
    "hoodie.insert.shuffle.parallelism" -> "2",
    "hoodie.upsert.shuffle.parallelism" -> "2",
    "hoodie.delete.shuffle.parallelism" -> "2",
    "hoodie.bulkinsert.shuffle.parallelism" -> "2")

  def writeRecords(spark: SparkSession, basePath: String, records: Seq[Rec], operation: String,
            opts: Map[String, String]): Unit = {
    spark.createDataFrame(spark.sparkContext.parallelize(records, 2)).write.format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .mode(SaveMode.Append)
      .save(basePath)
  }

  /** Rows of a snapshot read, sorted, by default with the partition path the table stores each record in. */
  def snapshotRows(spark: SparkSession, basePath: String, partitionColumn: String = "_hoodie_partition_path"): Seq[TableRow] =
    spark.read.format("hudi").load(basePath)
      .select("id", partitionColumn, "ts", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted

  def tableMetaClient(basePath: String): HoodieTableMetaClient = HoodieTestUtils.createMetaClient(basePath)

  /** Write stats of the last completed commit, or of the commit `fromLast` commits before it. */
  def lastCommitStats(basePath: String, fromLast: Int = 0): CommitStats = {
    val timeline = tableMetaClient(basePath).getActiveTimeline
    val completed = timeline.getCommitsTimeline.filterCompletedInstants
    val instant = completed.nthInstant(completed.countInstants - 1 - fromLast).get
    val metadata = TimelineUtils.getCommitMetadata(instant, timeline)
    val stats = metadata.getWriteStats.asScala
    val replaced = metadata match {
      case replace: HoodieReplaceCommitMetadata =>
        replace.getPartitionToReplaceFileIds.asScala.map { case (p, ids) => p -> ids.asScala.toSet }.toMap
      case _ => Map.empty[String, Set[String]]
    }
    CommitStats(instant.getAction, metadata.getOperationType, stats.map(_.getNumInserts).sum,
      stats.map(_.getNumUpdateWrites).sum, stats.map(_.getNumDeletes).sum, stats.map(_.getFileId).toSet, replaced)
  }

  /** Actions of the completed instants of the commits timeline, oldest first. */
  def completedActions(basePath: String): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants.asScala.map(_.getAction).toSeq

  def latestFileSlices(basePath: String, partition: String): Seq[FileSlice] = {
    val client = tableMetaClient(basePath)
    val view = HoodieTableFileSystemView.fileListingBasedFileSystemView(
      new HoodieLocalEngineContext(client.getStorageConf), client, client.getActiveTimeline.filterCompletedInstants)
    try {
      view.getLatestFileSlices(partition).iterator().asScala.toList
    } finally {
      view.close()
    }
  }

  def latestFileIds(basePath: String, partition: String): Set[String] =
    latestFileSlices(basePath, partition).map(_.getFileId).toSet

  /** Number of rows in the latest base file of each file group of the partition, sorted. */
  def baseFileRowCounts(spark: SparkSession, basePath: String, partition: String): Seq[Long] =
    latestFileSlices(basePath, partition).filter(_.getBaseFile.isPresent)
      .map(slice => spark.read.parquet(slice.getBaseFile.get.getPath).count()).sorted
}
