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

package org.apache.spark.sql.hudi.execution

import org.apache.spark.{MapOutputStatistics, MapOutputTrackerMaster, Partition, Partitioner, ShuffleDependency, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.UnsafeRowSerializer
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.ThreadUtils

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.Duration

/**
 * Maps routing buckets to reducers. A pinned bucket (a file group the write merges into or
 * appends to) gets a reducer of its own, by its index in `pinnedBuckets`: its write task rewrites
 * or appends to a whole file group, whose cost follows the file group rather than the rows the
 * bucket receives. Any other bucket that is not an insert bucket hashes into the
 * `updateReducers` after the pinned ones, or into the pinned range where there are none. Insert
 * buckets spread over a range of `insertReducers` after those, the buckets of a partition onto
 * consecutive reducers: from the offset `insertOffsets` gives the start of their names, or else
 * from a hash of it.
 */
class BucketRangePartitioner(pinnedBuckets: Array[String],
                             insertReducers: Int,
                             insertBucketPrefix: String,
                             insertOffsets: Map[String, Int] = Map.empty,
                             updateReducers: Int = 0) extends Partitioner {
  private val pinnedIndex: Map[String, Int] = pinnedBuckets.zipWithIndex.toMap

  /** The reducers before the insert reducers: the pinned buckets' and the update reducers. */
  val pinnedReducers: Int = math.max(1, pinnedBuckets.length + updateReducers)

  override val numPartitions: Int = pinnedReducers + insertReducers

  override def getPartition(key: Any): Int = {
    val bucket = key.asInstanceOf[String]
    if (bucket.startsWith(insertBucketPrefix)) {
      // An insert bucket ends in ":" and its slot within the partition.
      val slotStart = bucket.lastIndexOf(':') + 1
      val slot = bucket.substring(slotStart).toInt
      val partitionBuckets = bucket.substring(0, slotStart)
      val offset = insertOffsets.getOrElse(partitionBuckets, partitionBuckets.hashCode)
      pinnedReducers + nonNegativeMod(offset + slot, insertReducers)
    } else {
      pinnedIndex.getOrElse(bucket,
        if (updateReducers > 0) {
          pinnedBuckets.length + nonNegativeMod(bucket.hashCode, updateReducers)
        } else {
          nonNegativeMod(bucket.hashCode, pinnedReducers)
        })
    }
  }

  private def nonNegativeMod(hash: Int, mod: Int): Int = ((hash % mod) + mod) % mod
}

/**
 * A slice of a routing shuffle that a write task reads: the map-output range of one reducer of
 * the `shuffle`-th dependency, and, where the reducer also holds the rows of file groups other
 * tasks write, the file ids of the rows the task keeps.
 */
case class ShuffleRead(shuffle: Int, reducerId: Int, startMapIndex: Int, endMapIndex: Int, fileIds: Option[Set[String]] = None)

private class ShuffleReadsPartition(override val index: Int, val reads: Seq[ShuffleRead]) extends Partition

/**
 * The rows of routing shuffles as write tasks planned them: one partition per task, reading its
 * slices through the shuffle manager's map-range reader (the same public seam AQE uses for
 * coalesced and skew-split partitions). Declaring the dependencies keeps lineage intact: lost
 * shuffle files re-run only the affected map tasks.
 */
class ShuffleReadsRdd(@transient sc: SparkContext,
                      dependencies: Seq[ShuffleDependency[_, InternalRow, InternalRow]],
                      tasks: Array[Seq[ShuffleRead]],
                      fileIdOrdinal: Int)
  extends RDD[InternalRow](sc, dependencies) {

  override protected def getPartitions: Array[Partition] =
    tasks.zipWithIndex.map { case (reads, i) => new ShuffleReadsPartition(i, reads) }

  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] = {
    split.asInstanceOf[ShuffleReadsPartition].reads.iterator.flatMap { read =>
      val reader = SparkEnv.get.shuffleManager.getReader[Any, InternalRow](
        dependencies(read.shuffle).shuffleHandle, read.startMapIndex, read.endMapIndex, read.reducerId, read.reducerId + 1,
        context, context.taskMetrics().createTempShuffleReadMetrics())
      val rows = reader.read().map(_._2)
      read.fileIds match {
        case Some(fileIds) => rows.filter(row => !row.isNullAt(fileIdOrdinal) && fileIds.contains(row.getString(fileIdOrdinal)))
        case None => rows
      }
    }
  }
}

/** The map output statistics of a map stage that ran on its own. */
class MapStageStats private[execution](private[execution] val stats: MapOutputStatistics) {
  def totalBytes: Long = stats.bytesByPartitionId.sum
}

/**
 * Runs a body under a Spark SQL execution id so the catalyst plan of the write shows up in the
 * SQL tab and its jobs link to it (SQLExecution is private[sql], hence this shim's package).
 */
object HoodieSqlExecution {
  def withExecutionId[T](queryExecution: org.apache.spark.sql.execution.QueryExecution,
                         name: String)(body: => T): T = {
    org.apache.spark.sql.execution.SQLExecution.withNewExecutionId(queryExecution, Some(name))(body)
  }
}

/**
 * The routing shuffles of the write: rows go to the reducers a partitioner maps their routing
 * buckets to, the map stage can run on its own, and the write tasks are then planned from the
 * map output statistics (free metadata every shuffle produces) on the driver.
 */
object HoodieRoutingShuffle extends Logging {

  /**
   * The shuffle of rows to the reducers the partitioner maps their routing buckets to, the way a
   * SQL exchange shuffles rows (reducer ids computed on the map side, unsafe-row serialization).
   * Being an RDD shuffle rather than a SQL exchange, adaptive query execution cannot coalesce or
   * split its partitions.
   */
  def dependency(rows: RDD[InternalRow],
                 schema: StructType,
                 bucketOrdinal: Int,
                 partitioner: Partitioner): ShuffleDependency[Int, InternalRow, InternalRow] = {
    // As in a SQL exchange: a sort-based shuffle serializes each row as it takes it, while other
    // shuffle managers may hold on to the reused row objects.
    val copyRows = !SparkEnv.get.shuffleManager.isInstanceOf[SortShuffleManager]
    val pairs = rows.mapPartitions { iter =>
      val toUnsafe = UnsafeProjection.create(schema)
      iter.map { row =>
        val unsafe = row match {
          case unsafeRow: UnsafeRow => unsafeRow
          case other => toUnsafe(other)
        }
        (partitioner.getPartition(unsafe.getString(bucketOrdinal)), if (copyRows) unsafe.copy() else unsafe)
      }
    }
    new ShuffleDependency[Int, InternalRow, InternalRow](
      pairs, new ReducerIdPassthrough(partitioner.numPartitions), new UnsafeRowSerializer(schema.length))
  }

  /** Runs the map stage of a shuffle on its own, unless it has no map tasks. */
  def runMapStage(dependency: ShuffleDependency[_, _, _]): Option[MapStageStats] = {
    if (dependency.rdd.partitions.isEmpty) {
      None
    } else {
      Some(new MapStageStats(ThreadUtils.awaitResult(dependency.rdd.sparkContext.submitMapStage(dependency), Duration.Inf)))
    }
  }

  /** The number of map tasks of a shuffle. */
  def mapTasks(dependency: ShuffleDependency[_, _, _]): Int = dependency.rdd.partitions.length

  /**
   * Write task slices from measured block sizes: pinned reducers pass through whole, and insert
   * reducers are bin-packed into contiguous map ranges targeting the given byte size.
   */
  def sizedBins(shuffle: Int,
                dependency: ShuffleDependency[_, _, _],
                mapStage: MapStageStats,
                pinnedReducers: Int,
                insertReducers: Int,
                binSizeBytes: Long): Seq[ShuffleRead] = {
    val stats = mapStage.stats
    val tracker = SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    // Only insert reducers are split by map output, so only their block sizes are read per map.
    val insertBlockSizes: Array[Array[Long]] = tracker.shuffleStatuses(dependency.shuffleId)
      .withMapStatuses { statuses =>
        statuses.map(status => Array.tabulate(insertReducers)(i => status.getSizeForBlock(pinnedReducers + i)))
      }
    val numMaps = insertBlockSizes.length

    val bins = new ArrayBuffer[ShuffleRead]()
    (0 until pinnedReducers).foreach { reducer =>
      if (stats.bytesByPartitionId(reducer) > 0) {
        bins += ShuffleRead(shuffle, reducer, 0, numMaps)
      }
    }
    (0 until insertReducers).foreach { insertReducer =>
      val reducer = pinnedReducers + insertReducer
      var start = 0
      var accumulated = 0L
      (0 until numMaps).foreach { mapIndex =>
        accumulated += insertBlockSizes(mapIndex)(insertReducer)
        if (accumulated >= binSizeBytes && mapIndex + 1 < numMaps) {
          bins += ShuffleRead(shuffle, reducer, start, mapIndex + 1)
          start = mapIndex + 1
          accumulated = 0L
        }
      }
      if (accumulated > 0) {
        bins += ShuffleRead(shuffle, reducer, start, numMaps)
      }
    }
    log.info(s"Routing shuffle planned ${bins.size} write tasks from $numMaps map outputs, "
      + s"${stats.bytesByPartitionId.sum} shuffle bytes, bin target $binSizeBytes bytes")
    bins.toSeq
  }
}

/** Takes the key of a shuffled pair as its reducer. */
private class ReducerIdPassthrough(override val numPartitions: Int) extends Partitioner {
  override def getPartition(key: Any): Int = key.asInstanceOf[Int]
}
