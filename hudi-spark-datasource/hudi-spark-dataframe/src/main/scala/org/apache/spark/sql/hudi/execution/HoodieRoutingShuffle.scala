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

import org.apache.spark.{MapOutputTrackerMaster, Partition, Partitioner, ShuffleDependency, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.{RDD, ShuffledRDD}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode, UnsafeRowSerializer}
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.ThreadUtils

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.Duration

/**
 * Maps routing buckets to reducers. A pinned bucket (a file group the write merges into or
 * appends to) gets a reducer of its own, by its index in `pinnedBuckets`: its write task rewrites
 * or appends to a whole file group, whose cost follows the file group rather than the rows the
 * bucket receives, and pinned buckets that share a reducer are written one after the other. A
 * bucket missing from `pinnedBuckets` hashes into their range. Insert buckets spread over a
 * range of `insertReducers` after it, the buckets of a partition onto consecutive reducers: from
 * the offset `insertOffsets` gives the start of their names, or else from a hash of it.
 * Below the reducer count, `maxPartitions` wraps reducer ids around, dealing the pinned buckets
 * evenly; a reduce side that splits reducers by map output must not cap them, as a split reducer
 * would then split a pinned bucket.
 */
class BucketRangePartitioner(pinnedBuckets: Array[String],
                             insertReducers: Int,
                             insertBucketPrefix: String,
                             maxPartitions: Int = Int.MaxValue,
                             insertOffsets: Map[String, Int] = Map.empty) extends Partitioner {
  private val pinnedIndex: Map[String, Int] = pinnedBuckets.zipWithIndex.toMap

  val pinnedReducers: Int = math.max(1, pinnedBuckets.length)

  override val numPartitions: Int = math.min(pinnedReducers + insertReducers, maxPartitions)

  override def getPartition(key: Any): Int = {
    val bucket = key.asInstanceOf[String]
    val reducer = if (bucket.startsWith(insertBucketPrefix)) {
      // An insert bucket ends in ":" and its slot within the partition.
      val slotStart = bucket.lastIndexOf(':') + 1
      val slot = bucket.substring(slotStart).toInt
      val partitionBuckets = bucket.substring(0, slotStart)
      val offset = insertOffsets.getOrElse(partitionBuckets, partitionBuckets.hashCode)
      pinnedReducers + nonNegativeMod(offset + slot, insertReducers)
    } else {
      pinnedIndex.getOrElse(bucket, nonNegativeMod(bucket.hashCode, pinnedReducers))
    }
    reducer % numPartitions
  }

  private def nonNegativeMod(hash: Int, mod: Int): Int = ((hash % mod) + mod) % mod
}

/** One write task's slice of the shuffle: a contiguous map-output range of one reducer. */
case class ShuffleBin(reducerId: Int, startMapIndex: Int, endMapIndex: Int)

private class RoutingShuffleBinPartition(override val index: Int, val bin: ShuffleBin) extends Partition

/**
 * Reduce side of the profiled routing shuffle: one RDD partition per planned bin, each reading
 * its bin's map-output range through the shuffle manager's map-range reader (the same public
 * seam AQE uses for skew splits), sorted by the routing-bucket key via the dependency's key
 * ordering so a write task sees each bucket as one contiguous run. Declaring the dependency
 * keeps lineage intact: lost shuffle files re-run only the affected map tasks.
 */
class HoodieRoutingShuffledRdd(@transient sc: SparkContext,
                               dependency: ShuffleDependency[String, InternalRow, InternalRow],
                               bins: Array[ShuffleBin])
  extends RDD[(String, InternalRow)](sc, Seq(dependency)) {

  override protected def getPartitions: Array[Partition] =
    bins.zipWithIndex.map { case (bin, i) => new RoutingShuffleBinPartition(i, bin) }

  override def compute(split: Partition, context: TaskContext): Iterator[(String, InternalRow)] = {
    val bin = split.asInstanceOf[RoutingShuffleBinPartition].bin
    val reader = SparkEnv.get.shuffleManager.getReader[String, InternalRow](
      dependency.shuffleHandle, bin.startMapIndex, bin.endMapIndex, bin.reducerId, bin.reducerId + 1,
      context, context.taskMetrics().createTempShuffleReadMetrics())
    reader.read().map(pair => (pair._1, pair._2))
  }
}

case class RoutingShuffleResult(rows: RDD[(String, InternalRow)], totalShuffleBytes: Long, binCount: Int)

/**
 * The routing shuffle as a physical-plan node (the DeltaOptimizedWriterExec shape): the child
 * plan stays catalyst end to end and the shuffle, map-stage profiling, and bin planning happen
 * inside doExecute, so the writer never dereferences the query into an RDD itself.
 */
case class HoodieRoutingShuffleExec(child: SparkPlan,
                                    bucketOrdinal: Int,
                                    pinnedBuckets: Array[String],
                                    insertReducers: Int,
                                    insertBucketPrefix: String,
                                    binSizeBytes: Long) extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output

  @transient private var planned: RoutingShuffleResult = _

  /** Populated once doExecute has planned the shuffle; carries calibration bytes and bin count. */
  def shuffleStats: RoutingShuffleResult = planned

  override protected def doExecute(): RDD[InternalRow] = {
    val ordinal = bucketOrdinal
    val pairs = child.execute().mapPartitions { rows =>
      // The child's rows are reused buffers; the sorter buffers them, so copy per record.
      rows.map(row => (row.getString(ordinal), row.copy()))
    }
    planned = HoodieRoutingShuffle.execute(
      pairs, pinnedBuckets, insertReducers, insertBucketPrefix, binSizeBytes)
    planned.rows.map(_._2)
  }

  override protected def withNewChildInternal(newChild: SparkPlan): HoodieRoutingShuffleExec =
    copy(child = newChild)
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
 * The shuffle-stats profiler mechanism: materialize only the map stage of the routing shuffle,
 * read per-block byte sizes from the map output tracker (free metadata every shuffle produces,
 * accurate to the tracker's size quantization), and plan write tasks from measured sizes on the
 * driver. Pinned reducers pass through whole; insert reducers are bin-packed into contiguous
 * map ranges targeting the given byte size.
 */
object HoodieRoutingShuffle extends Logging {

  /**
   * Shuffles rows to the reducers the partitioner maps their routing buckets to, the way a SQL
   * exchange shuffles rows (reducer ids computed on the map side, unsafe-row serialization). Being
   * an RDD shuffle rather than a SQL exchange, adaptive query execution cannot coalesce or split
   * its partitions.
   */
  def exchange(rows: RDD[InternalRow],
               schema: StructType,
               bucketOrdinal: Int,
               partitioner: Partitioner): RDD[InternalRow] = {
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
    new ShuffledRDD[Int, InternalRow, InternalRow](pairs, new ReducerIdPassthrough(partitioner.numPartitions))
      .setSerializer(new UnsafeRowSerializer(schema.length))
      .map(_._2)
  }

  def execute(pairs: RDD[(String, InternalRow)],
              pinnedBuckets: Array[String],
              insertReducers: Int,
              insertBucketPrefix: String,
              binSizeBytes: Long): RoutingShuffleResult = {
    val sc = pairs.sparkContext
    val partitioner = new BucketRangePartitioner(pinnedBuckets, insertReducers, insertBucketPrefix)
    val dependency = new ShuffleDependency[String, InternalRow, InternalRow](
      pairs, partitioner, SparkEnv.get.serializer, Option(implicitly[Ordering[String]]))

    val stats = ThreadUtils.awaitResult(sc.submitMapStage(dependency), Duration.Inf)
    val tracker = SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    val pinnedReducers = partitioner.pinnedReducers
    // Only insert reducers are split by map output, so only their block sizes are read per map.
    val insertBlockSizes: Array[Array[Long]] = tracker.shuffleStatuses(dependency.shuffleId)
      .withMapStatuses { statuses =>
        statuses.map(status => Array.tabulate(insertReducers)(i => status.getSizeForBlock(pinnedReducers + i)))
      }
    val numMaps = insertBlockSizes.length

    val bins = new ArrayBuffer[ShuffleBin]()
    (0 until pinnedReducers).foreach { reducer =>
      if (stats.bytesByPartitionId(reducer) > 0) {
        bins += ShuffleBin(reducer, 0, numMaps)
      }
    }
    (0 until insertReducers).foreach { insertReducer =>
      val reducer = pinnedReducers + insertReducer
      var start = 0
      var accumulated = 0L
      (0 until numMaps).foreach { mapIndex =>
        accumulated += insertBlockSizes(mapIndex)(insertReducer)
        if (accumulated >= binSizeBytes && mapIndex + 1 < numMaps) {
          bins += ShuffleBin(reducer, start, mapIndex + 1)
          start = mapIndex + 1
          accumulated = 0L
        }
      }
      if (accumulated > 0) {
        bins += ShuffleBin(reducer, start, numMaps)
      }
    }

    val totalBytes = stats.bytesByPartitionId.sum
    log.info(s"Routing shuffle planned ${bins.size} write tasks from $numMaps map outputs, "
      + s"$totalBytes shuffle bytes, bin target $binSizeBytes bytes")
    RoutingShuffleResult(new HoodieRoutingShuffledRdd(sc, dependency, bins.toArray), totalBytes, bins.size)
  }
}

/** Takes the key of a shuffled pair as its reducer. */
private class ReducerIdPassthrough(override val numPartitions: Int) extends Partitioner {
  override def getPartition(key: Any): Int = key.asInstanceOf[Int]
}
