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

package org.apache.hudi.dataframe

import org.apache.hudi.common.model.HoodieFileGroupId
import org.apache.hudi.common.table.timeline.{HoodieTimeline, TimelineLayout}
import org.apache.hudi.common.util.CollectionUtils
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.execution.estimator.RecordSizeEstimatorFactory
import org.apache.hudi.table.HoodieTable

import org.apache.spark.internal.Logging

import scala.collection.JavaConverters._

/**
 * Routing plan for insert records. Per partition path: the routing buckets of the small file
 * groups that take inserts, and the new-file buckets that the inserts beyond them open. In a
 * partition of `sizedPartitions` each bucket takes a share of the inserts by the records it is
 * planned for. Elsewhere the inserts of a partition hash evenly across its small file groups, or
 * else across `newFileBuckets` new-file buckets.
 */
case class InsertRoutingPlan(smallFileSlotsByPartition: Map[String, Array[String]],
                             newFileBuckets: Int,
                             sizedPartitions: Map[String, SizedInserts] = Map.empty) extends Serializable

/**
 * The inserts of a partition split across its buckets: its small file groups, in the order of
 * their slots in the plan, take `paddingRecords` each, and its new-file buckets take
 * `newFileRecords` each.
 */
case class SizedInserts(inserts: Long, paddingRecords: Array[Long], newFileRecords: Array[Long]) extends Serializable {
  def newFileBuckets: Int = newFileRecords.length
}

/**
 * Plans insert routing from table metadata only, with no pass over the incoming data: the
 * average record size comes from commit metadata and small file groups come from the file-system
 * view of the partitions that take inserts, which are only evaluated when there is a plan to make.
 * Small file groups with room left become padding slots, so inserts fill them up through the
 * merge path instead of opening new file groups. Given the number of inserts per partition, the
 * small file groups take what fits, as many new-file buckets as the rest fills base files open,
 * and the write handles cap file sizes by the bytes they write.
 */
object MetadataSizingProfiler extends Logging {

  /**
   * @param insertsByPartition     the number of inserts per partition, where the write knows it;
   *                               otherwise `partitions` names the partitions to pad.
   * @param newFileBucketsOverride the number of new-file buckets of a partition that opens new
   *                               files, in place of sizing them by its inserts.
   * @param pads                   whether inserts may go to small file groups.
   * @param updatedFileGroups      the file groups of a merge-on-read table that take no inserts for the
   *                               updates the write appends to them.
   */
  def plan(table: HoodieTable[_, _, _, _],
           writeConfig: HoodieWriteConfig,
           insertsByPartition: Option[Map[String, Long]],
           partitions: => Iterable[String],
           newFileBucketsOverride: Option[Int],
           pads: Boolean,
           mergeOnRead: Boolean,
           paddingBucketPrefix: String,
           pendingClusteringFileGroups: Set[HoodieFileGroupId],
           updatedFileGroups: Set[HoodieFileGroupId]): InsertRoutingPlan = {
    val smallFileLimit = writeConfig.getParquetSmallFileLimit
    val maxFileSize = writeConfig.getParquetMaxFileSize
    val completedCommits = table.getMetaClient.getActiveTimeline
      .getCommitsTimeline.filterCompletedInstants()
    lazy val avgRecordSize = averageRecordSize(table, writeConfig)
    val paddedPartitions = insertsByPartition.map(_.collect { case (partition, inserts) if inserts > 0 => partition })
      .getOrElse(partitions)
    // (partition, routing bucket, records it has room for) of the small file groups with room for
    // at least one more record.
    val candidates: Seq[(String, String, Long)] =
      if (!pads || smallFileLimit <= 0 || completedCommits.countInstants() == 0) {
        Seq.empty
      } else {
        val fsView = table.getHoodieView
        val sized: Iterator[(String, String, Long)] = if (mergeOnRead) {
          // Slice-based sizing, and never pad a slice that has log files: the write-path merge
          // handle reads only the base file, so padding a logged slice would drop its log records.
          // Pending-compaction slices are excluded so the rewrite cannot race the compactor. A
          // partition offers its smallest slices other than those of `updatedFileGroups`, as many as
          // the candidates limit allows.
          val candidatesLimit = writeConfig.getSmallFileGroupCandidatesLimit
          val latestCompleted = completedCommits.lastInstant().get().requestedTime()
          paddedPartitions.iterator.flatMap { partition =>
            fsView.getLatestFileSlicesBeforeOrOn(partition, latestCompleted, false).iterator().asScala
              .filter(slice => slice.getLogFiles.count() == 0
                && slice.getBaseFile.isPresent
                && slice.getBaseFile.get().getFileSize > 0
                && slice.getTotalFileSizeAsParquetFormat(writeConfig) < smallFileLimit
                && !updatedFileGroups.contains(new HoodieFileGroupId(partition, slice.getFileId)))
              .map(slice => (slice, (maxFileSize - slice.getTotalFileSizeAsParquetFormat(writeConfig)) / avgRecordSize))
              .filter(_._2 > 0)
              .toSeq.sortBy(_._1.getBaseFile.get().getFileSize).take(candidatesLimit)
              .map { case (slice, room) => (partition, slice.getFileId, room) }
          }
        } else {
          paddedPartitions.iterator.flatMap { partition =>
            fsView.getLatestBaseFiles(partition).iterator().asScala
              .filter(baseFile => baseFile.getFileSize > 0 && baseFile.getFileSize < smallFileLimit)
              .map(baseFile => (partition, baseFile.getFileId, (maxFileSize - baseFile.getFileSize) / avgRecordSize))
              .filter(_._3 > 0)
          }
        }
        // A file group that a pending clustering is rewriting takes no new records.
        sized
          .filterNot { case (partition, fileId, _) => pendingClusteringFileGroups.contains(new HoodieFileGroupId(partition, fileId)) }
          .map { case (partition, fileId, room) => (partition, HoodieDataFrameWriter.fileGroupBucket(paddingBucketPrefix, partition, fileId), room) }
          .toSeq
      }
    val candidatesByPartition: Map[String, Seq[(String, Long)]] =
      candidates.groupBy(_._1).map { case (partition, slots) => (partition, slots.map(slot => (slot._2, slot._3))) }
    val newFileBuckets = newFileBucketsOverride.getOrElse(1)
    val plan = insertsByPartition match {
      case None =>
        InsertRoutingPlan(candidatesByPartition.map { case (partition, slots) => (partition, slots.map(_._1).toArray) }, newFileBuckets)
      case Some(counts) =>
        // As the record path sizes its insert buckets: small file groups take what fits in them,
        // and the rest opens new-file buckets of a base file's worth of records each.
        val recordsPerBucket = if (writeConfig.shouldAutoTuneInsertSplits) {
          math.max(1L, math.ceil(maxFileSize.toDouble / avgRecordSize).toLong)
        } else {
          math.max(1L, writeConfig.getCopyOnWriteInsertSplitSize.toLong)
        }
        val sized = counts.collect { case (partition, inserts) if inserts > 0 =>
          var unassigned = inserts
          val padding = candidatesByPartition.getOrElse(partition, Seq.empty).flatMap { case (slot, room) =>
            val records = math.min(room, unassigned)
            unassigned -= records
            if (records > 0) Some((slot, records)) else None
          }
          val buckets = if (unassigned == 0) {
            0
          } else {
            math.max(1, newFileBucketsOverride.getOrElse(math.min(Int.MaxValue, (unassigned + recordsPerBucket - 1) / recordsPerBucket).toInt))
          }
          // Each new-file bucket takes a base file's worth of records and the last one the rest, as on the record
          // path; a number of buckets given in place of sizing them shares the rest evenly.
          val newFileRecords = Array.tabulate(buckets) { bucket =>
            if (newFileBucketsOverride.isDefined) {
              unassigned * (bucket + 1) / buckets - unassigned * bucket / buckets
            } else {
              math.min(recordsPerBucket, unassigned - bucket * recordsPerBucket)
            }
          }
          (partition, (padding, SizedInserts(inserts, padding.map(_._2).toArray, newFileRecords)))
        }
        InsertRoutingPlan(
          sized.collect { case (partition, (padding, _)) if padding.nonEmpty => (partition, padding.map(_._1).toArray) },
          newFileBuckets,
          sized.map { case (partition, (_, inserts)) => (partition, inserts) })
    }
    val newFiles = if (insertsByPartition.isDefined) {
      s"${plan.sizedPartitions.values.map(_.newFileBuckets).sum} new-file buckets for " +
        s"${plan.sizedPartitions.values.map(_.inserts).sum} inserts across ${plan.sizedPartitions.size} partitions"
    } else {
      s"$newFileBuckets new-file buckets per partition"
    }
    val recordSize = if (candidates.nonEmpty || insertsByPartition.isDefined) s", avg record size $avgRecordSize" else ""
    log.info(s"Insert routing plan: ${plan.smallFileSlotsByPartition.values.map(_.length).sum} small-file "
      + s"padding slots across ${plan.smallFileSlotsByPartition.size} partitions, $newFiles$recordSize")
    plan
  }

  private def averageRecordSize(table: HoodieTable[_, _, _, _], writeConfig: HoodieWriteConfig): Long = {
    val layout = TimelineLayout.fromVersion(table.getActiveTimeline.getTimelineLayoutVersion)
    RecordSizeEstimatorFactory.createRecordSizeEstimator(writeConfig)
      .averageBytesPerRecord(
        table.getMetaClient.getActiveTimeline
          .getTimelineOfActions(CollectionUtils.createSet(
            HoodieTimeline.COMMIT_ACTION, HoodieTimeline.DELTA_COMMIT_ACTION, HoodieTimeline.REPLACE_COMMIT_ACTION))
          .filterCompletedInstants(),
        layout.getCommitMetadataSerDe)
  }
}
