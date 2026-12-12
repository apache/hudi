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

import org.apache.hudi.HoodieSparkUtils
import org.apache.hudi.common.model.HoodieFileGroupId

import org.apache.spark.ShuffleDependency
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, Expression, GenericInternalRow, JoinedRow, Murmur3Hash, Predicate, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.util.HyperLogLogPlusPlusHelper
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode, UnsafeRowSerializer}
import org.apache.spark.sql.types.{DataType, IntegerType, StringType}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.AccumulatorV2

/**
 * The routing bucket of a row, from its partition path, the file group the tagging located it in
 * (none for an insert), the hash of its record key, the way `hash` over the key column gives it,
 * and its record key.
 */
case class RowBuckets(partitionPathOrdinal: Int,
                      recordKeyOrdinal: Int,
                      fileIdOrdinal: Int,
                      bucketOf: (String, String, Int, UTF8String) => String,
                      keyHashOrdinal: Option[Int] = None) {

  /** The buckets of the rows of one task. */
  private[execution] def ofRows(): RowBucket = new RowBucket(this)
}

private[execution] class RowBucket(buckets: RowBuckets) {
  private val keyHash = UnsafeProjection.create(Seq[Expression](buckets.keyHashOrdinal match {
    case Some(ordinal) => BoundReference(ordinal, IntegerType, nullable = false)
    case None => new Murmur3Hash(Seq(BoundReference(buckets.recordKeyOrdinal, StringType, nullable = true)))
  }))

  def partitionPath(row: InternalRow): String = string(row, buckets.partitionPathOrdinal)

  def fileId(row: InternalRow): String = string(row, buckets.fileIdOrdinal)

  def apply(row: InternalRow, partitionPath: String, fileId: String): String =
    buckets.bucketOf(partitionPath, fileId, keyHash(row).getInt(0), row.getUTF8String(buckets.recordKeyOrdinal))

  private def string(row: InternalRow, ordinal: Int): String =
    if (row.isNullAt(ordinal)) null else row.getString(ordinal)
}

/**
 * How a routing exchange routes rows: by the reducer the partitioner maps their routing buckets
 * to. A row `droppedFromInsertBuckets` holds for is not routed where its bucket is an insert bucket.
 * With `distinctInsertKeys`, the inserts of a partition the exchange counts are its distinct record
 * keys, which a row of a key that comes more than once is one of.
 */
case class RowRouting(buckets: RowBuckets,
                      partitioner: BucketRangePartitioner,
                      droppedFromInsertBuckets: Option[Expression] = None,
                      distinctInsertKeys: Boolean = false)

/**
 * Shuffles the rows of its child to the reducers their routing buckets map to, the way a SQL
 * exchange shuffles rows (reducer ids computed on the map side, unsafe-row serialization), with
 * a routing that may depend on the number of map tasks. The map stage can run on its own, after
 * which the write tasks are planned on the driver from what it produced: its map output
 * statistics and, with `countsRows`, the inserts of each partition and the file groups located
 * rows go to. The plan of the child runs once, in the map stage, and [[RoutedRowsExec]] reads the
 * slices of the exchange the write tasks take. Being a node of the write rather than a SQL
 * exchange, adaptive query execution does not coalesce or split its partitions.
 */
case class RoutingExchangeExec(child: SparkPlan,
                               @transient routingOf: Int => RowRouting,
                               countsRows: Boolean) extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output

  // The rows of a plan run outside a SQL execution take the session's configuration with them.
  @transient private lazy val rows: RDD[InternalRow] = HoodieSparkUtils.injectSQLConf(child.execute(), conf)

  @transient lazy val routing: RowRouting = routingOf(rows.getNumPartitions)

  @transient private lazy val seen: RoutedRowsSeen = {
    val accumulator = new RoutedRowsSeen
    sparkContext.register(accumulator)
    accumulator
  }

  @transient lazy val dependency: ShuffleDependency[Int, InternalRow, InternalRow] = {
    val routing = this.routing
    val input = child.output
    val seen = if (countsRows) Some(this.seen) else None
    val copyRows = RoutingShuffle.holdsOnToRows
    val routed = rows.mapPartitionsWithIndex { (mapIndex, iter) =>
      new RoutedRowIterator(iter, mapIndex, routing, input, seen, copyRows)
    }
    new ShuffleDependency[Int, InternalRow, InternalRow](
      routed, new ReducerIdPassthrough(routing.partitioner.numPartitions), new UnsafeRowSerializer(input.length))
  }

  /** The number of map tasks of the exchange. */
  def mapTasks: Int = rows.getNumPartitions

  /** Runs the map stage on its own, unless it has no map tasks. */
  def runMapStage(): Option[MapStageStats] = RoutingShuffle.runMapStage(dependency)

  /** The inserts of each partition the map tasks counted. */
  def insertsByPartition: Map[String, Long] = seen.insertsByPartition

  /** The file groups the map tasks saw located rows go to. */
  def locatedFileGroups: Set[HoodieFileGroupId] = seen.locatedFileGroups

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException(s"The rows of $nodeName are read by the slices write tasks take of it")

  override protected def withNewChildInternal(newChild: SparkPlan): RoutingExchangeExec = copy(child = newChild)
}

/**
 * The rows of a map task with their reducers: those the routing keeps, counted by `seen` once
 * the task has routed its last row.
 */
private class RoutedRowIterator(rows: Iterator[InternalRow],
                                mapIndex: Int,
                                routing: RowRouting,
                                input: Seq[Attribute],
                                seen: Option[RoutedRowsSeen],
                                copyRows: Boolean) extends Iterator[(Int, InternalRow)] {
  private val toUnsafe = UnsafeProjection.create(input, input)
  private val bucketOf = routing.buckets.ofRows()
  private val dropped = routing.droppedFromInsertBuckets.map(Predicate.create(_, input))
  private val inserts = new java.util.HashMap[String, Array[Long]]()
  // The record keys of the inserts of each partition, where they are counted once each.
  private val insertKeys = new java.util.HashMap[String, InternalRow]()
  // The file ids of the file groups located rows go to, by partition.
  private val located = new java.util.HashMap[String, java.util.HashSet[String]]()
  private var routed: (Int, InternalRow) = _
  private var published = false

  override def hasNext: Boolean = {
    while (routed == null && rows.hasNext) {
      val row = rows.next() match {
        case unsafeRow: UnsafeRow => unsafeRow
        case other => toUnsafe(other)
      }
      val partitionPath = bucketOf.partitionPath(row)
      val fileId = bucketOf.fileId(row)
      val bucket = bucketOf(row, partitionPath, fileId)
      if (!dropped.exists(marker => routing.partitioner.isInsertBucket(bucket) && marker.eval(row))) {
        if (seen.isDefined) {
          if (fileId == null && routing.distinctInsertKeys) {
            insertKeys.computeIfAbsent(partitionPath, _ => RoutedRowsSeen.newSketch())
            RoutedRowsSeen.SKETCH.update(insertKeys.get(partitionPath), 0, row.getUTF8String(routing.buckets.recordKeyOrdinal), StringType)
          } else if (fileId == null) {
            val count = inserts.get(partitionPath)
            if (count == null) inserts.put(partitionPath, Array(1L)) else count(0) += 1
          } else {
            located.computeIfAbsent(partitionPath, _ => new java.util.HashSet[String]()).add(fileId)
          }
        }
        routed = (routing.partitioner.getPartition(bucket), if (copyRows) row.copy() else row)
      }
    }
    if (routed == null && !published) {
      published = true
      seen.foreach { accumulator =>
        val counted = new scala.collection.mutable.HashMap[String, Long]()
        inserts.forEach((partition, count) => counted.put(partition, count(0)))
        val locatedFileGroups = scala.collection.mutable.HashSet[HoodieFileGroupId]()
        located.forEach((partition, fileIds) => fileIds.forEach(fileId => locatedFileGroups.add(new HoodieFileGroupId(partition, fileId))))
        val keySketches = new scala.collection.mutable.HashMap[String, Array[Long]]()
        insertKeys.forEach((partition, sketch) => keySketches.put(partition, RoutedRowsSeen.words(sketch)))
        accumulator.add(RoutedRowsOfMapTask(mapIndex, counted.toMap, locatedFileGroups.toSet, keySketches.toMap))
      }
    }
    routed != null
  }

  override def next(): (Int, InternalRow) = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    val next = routed
    routed = null
    next
  }
}

/** What a map task of a routing exchange saw: see [[RoutedRowsSeen]]. */
private case class RoutedRowsOfMapTask(mapIndex: Int,
                                       inserts: Map[String, Long],
                                       locatedFileGroups: Set[HoodieFileGroupId],
                                       insertKeys: Map[String, Array[Long]])

/**
 * What the map tasks of a routing exchange saw: the inserts of each partition, kept by map task
 * so that a map task Spark runs again, or speculatively, replaces its counts instead of adding
 * to them, and the file groups located rows go to. Where the inserts are distinct keys, a sketch
 * of the keys of each partition is kept instead, which a map task that runs again adds nothing to.
 */
private class RoutedRowsSeen extends AccumulatorV2[RoutedRowsOfMapTask, RoutedRowsSeen] {
  private val insertsByMapTask = scala.collection.mutable.HashMap[Int, Map[String, Long]]()
  private val located = scala.collection.mutable.HashSet[HoodieFileGroupId]()
  private val insertKeys = scala.collection.mutable.HashMap[String, InternalRow]()

  override def isZero: Boolean = insertsByMapTask.isEmpty && located.isEmpty && insertKeys.isEmpty

  override def copy(): RoutedRowsSeen = {
    val copied = new RoutedRowsSeen
    copied.merge(this)
    copied
  }

  override def reset(): Unit = {
    insertsByMapTask.clear()
    located.clear()
    insertKeys.clear()
  }

  override def add(seen: RoutedRowsOfMapTask): Unit = {
    insertsByMapTask(seen.mapIndex) = seen.inserts
    located ++= seen.locatedFileGroups
    seen.insertKeys.foreach { case (partition, words) => mergeKeys(partition, RoutedRowsSeen.sketchOf(words)) }
  }

  override def merge(other: AccumulatorV2[RoutedRowsOfMapTask, RoutedRowsSeen]): Unit = {
    val seen = other.value
    insertsByMapTask ++= seen.insertsByMapTask
    located ++= seen.located
    seen.insertKeys.foreach { case (partition, sketch) => mergeKeys(partition, sketch) }
  }

  private def mergeKeys(partition: String, sketch: InternalRow): Unit = insertKeys.get(partition) match {
    case Some(merged) => RoutedRowsSeen.SKETCH.merge(merged, sketch, 0, 0)
    case None => insertKeys(partition) = RoutedRowsSeen.sketchOf(RoutedRowsSeen.words(sketch))
  }

  override def value: RoutedRowsSeen = this

  def insertsByPartition: Map[String, Long] = insertsByMapTask.values.flatten.toSeq
    .groupBy(_._1).map { case (partition, counts) => (partition, counts.map(_._2).sum) } ++
    insertKeys.map { case (partition, sketch) => (partition, RoutedRowsSeen.SKETCH.query(sketch, 0)) }

  def locatedFileGroups: Set[HoodieFileGroupId] = located.toSet
}

private object RoutedRowsSeen {

  /** The sketch of the distinct keys of a partition, as Spark's approximate distinct count keeps it. */
  val SKETCH = new HyperLogLogPlusPlusHelper(0.05)

  def newSketch(): InternalRow = sketchOf(new Array[Long](SKETCH.numWords))

  def sketchOf(words: Array[Long]): InternalRow = new GenericInternalRow(words.map(word => word: Any))

  def words(sketch: InternalRow): Array[Long] = Array.tabulate(SKETCH.numWords)(sketch.getLong)
}

/**
 * The rows of routing exchanges as write tasks planned them: one partition per task, reading its
 * slices of the exchanges.
 */
case class RoutedRowsExec(exchanges: Seq[RoutingExchangeExec], @transient tasks: Seq[Seq[ShuffleRead]]) extends SparkPlan {

  override def children: Seq[SparkPlan] = exchanges

  override def output: Seq[Attribute] = exchanges.head.output

  override protected def doExecute(): RDD[InternalRow] = new ShuffleReadsRdd(
    sparkContext, exchanges.map(_.dependency), tasks.toArray, exchanges.head.routing.buckets.partitionPathOrdinal,
    exchanges.head.routing.buckets.fileIdOrdinal)

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[SparkPlan]): RoutedRowsExec =
    copy(exchanges = newChildren.map(_.asInstanceOf[RoutingExchangeExec]))
}

/** Appends to each row of its child the routing bucket `buckets` gives it. */
case class RoutingBucketExec(child: SparkPlan, buckets: RowBuckets, bucket: Attribute) extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output :+ bucket

  override protected def doExecute(): RDD[InternalRow] = {
    val buckets = this.buckets
    val fields: Array[DataType] = output.map(_.dataType).toArray
    child.execute().mapPartitions { rows =>
      val bucketOf = buckets.ofRows()
      val toUnsafe = UnsafeProjection.create(fields)
      val appended = new GenericInternalRow(1)
      val joined = new JoinedRow
      rows.map { row =>
        appended.update(0, UTF8String.fromString(bucketOf(row, bucketOf.partitionPath(row), bucketOf.fileId(row))))
        toUnsafe(joined(row, appended))
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): RoutingBucketExec = copy(child = newChild)
}
