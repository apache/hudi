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

import org.apache.hudi.SparkAdapterSupport
import org.apache.hudi.common.data.HoodieListData
import org.apache.hudi.common.metrics.Registry
import org.apache.hudi.common.model.{HoodieRecordGlobalLocation, HoodieRecordLocation}
import org.apache.hudi.common.util.{HoodieDataUtils, HoodieTimer, Option => HOption}
import org.apache.hudi.common.util.collection.{Pair => HoodiePair}
import org.apache.hudi.index.PartitionedRecordIndexFileGroupLookupFunction
import org.apache.hudi.metadata.{BucketizedMetadataTableFileGroupIndexParser, HoodieTableMetadata, HoodieTableMetadataUtil, MetadataPartitionType}
import org.apache.hudi.metrics.RecordIndexLookupMetrics

import org.apache.spark.ShuffleDependency
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, BoundReference, Expression, UnsafeProjection}
import org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode, UnsafeRowSerializer}
import org.apache.spark.sql.types.{LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.JavaConverters._

/**
 * The record index of a table as a lookup of record keys reads it. A shard is one file group of
 * the index. A key of a global index hashes into all of them. A key of an index kept per data
 * partition hashes into the file groups of the partition of its row, which are numbered after
 * those of the partitions that sort before it.
 *
 * @param partitionShards for an index kept per data partition, the first shard and the number of
 *                        shards of each data partition the index has file groups for.
 * @param lookupMetrics   where the lookup tasks count the keys they look up, if anywhere.
 */
class RecordIndexShards private(tableMetadata: HoodieTableMetadata,
                                val numShards: Int,
                                partitionShards: Option[java.util.Map[String, (Int, Int)]],
                                lookupMetrics: HOption[Registry]) extends Serializable {

  private val shardPartitions: Array[String] = partitionShards.map { shards =>
    val partitions = new Array[String](numShards)
    shards.asScala.foreach { case (partition, (first, count)) =>
      (first until first + count).foreach(partitions(_) = partition)
    }
    partitions
  }.orNull

  /** Whether the index is kept per data partition. */
  def partitioned: Boolean = partitionShards.isDefined

  /** The shard of a key, or -1 where the index has no file group for the partition of its row. */
  def shardOf(partitionPath: String, recordKey: String): Int = partitionShards match {
    case Some(shards) =>
      val firstAndCount = shards.get(partitionPath)
      if (firstAndCount == null) {
        -1
      } else {
        firstAndCount._1 + HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(recordKey, firstAndCount._2)
      }
    case None => HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(recordKey, numShards)
  }

  /** The keys of one shard that the index holds, each with its location. */
  def locate(shard: Int, recordKeys: java.util.List[String]): Iterator[(String, HoodieRecordGlobalLocation)] = {
    if (recordKeys.isEmpty) {
      Iterator.empty
    } else if (partitioned) {
      val partition = shardPartitions(shard)
      new PartitionedRecordIndexFileGroupLookupFunction(tableMetadata, lookupMetrics)
        .call(recordKeys.iterator().asScala.map(key => HoodiePair.of(partition, key)).asJava)
        .asScala
    } else {
      val shardTimer = HoodieTimer.start()
      val locations = tableMetadata.readRecordIndexLocationsWithKeys(HoodieListData.eager[String](recordKeys))
      try {
        val found = HoodieDataUtils.dedupeAndCollectAsList(locations).asScala
        if (lookupMetrics.isPresent) {
          RecordIndexLookupMetrics.recordShardLookup(lookupMetrics.get, recordKeys,
            found.map(_.getKey).toSet.asJava, shardTimer.endTimer())
        }
        found.map(pair => (pair.getKey, pair.getValue)).iterator
      } finally {
        locations.unpersistWithDependencies()
      }
    }
  }

  override def toString: String = s"RecordIndexShards($numShards)"
}

object RecordIndexShards {

  /**
   * The shards of the record index the metadata of a table holds.
   *
   * @param partitioned whether the index is kept per data partition.
   */
  def of(tableMetadata: HoodieTableMetadata, partitioned: Boolean, lookupMetrics: HOption[Registry]): RecordIndexShards = {
    if (partitioned) {
      val fileGroupCounts = new java.util.HashMap[String, Integer]()
      tableMetadata.getBucketizedFileGroupsForPartitionedRLI(MetadataPartitionType.RECORD_INDEX).asScala
        .foreach { case (partition, fileGroups) => fileGroupCounts.put(partition, fileGroups.size()) }
      val partitionShards = new java.util.HashMap[String, (Int, Int)]()
      BucketizedMetadataTableFileGroupIndexParser.generatePartitionToBaseIndexOffsets(fileGroupCounts).asScala
        .foreach { case (partition, first) => partitionShards.put(partition, (first.intValue(), fileGroupCounts.get(partition).intValue())) }
      new RecordIndexShards(tableMetadata,
        math.max(1, BucketizedMetadataTableFileGroupIndexParser.calculateNumberOfFileGroups(fileGroupCounts)),
        Some(partitionShards), lookupMetrics)
    } else {
      new RecordIndexShards(tableMetadata,
        tableMetadata.getNumFileGroupsForPartition(MetadataPartitionType.RECORD_INDEX), None, lookupMetrics)
    }
  }
}

/**
 * The keys of its child that the record index holds, each with its location: the partition, the
 * file group and the instant of the row with the key, and its position, which is null.
 *
 * @param recordKey     the record key column of the child.
 * @param partitionPath the partition path column of the child, for an index kept per data partition.
 */
case class RecordIndexLookup(recordKey: Attribute,
                             partitionPath: Option[Attribute],
                             child: LogicalPlan,
                             output: Seq[Attribute],
                             @transient shards: RecordIndexShards) extends UnaryNode {

  override def producedAttributes: AttributeSet = AttributeSet(output)

  override protected def withNewChildInternal(newChild: LogicalPlan): RecordIndexLookup = copy(child = newChild)
}

object RecordIndexLookup extends SparkAdapterSupport {

  /**
   * The keys of `keys` that the record index holds, each with its location, as a plan over the
   * plan of `keys`.
   *
   * @param keys    rows of a record key and, for an index kept per data partition, the partition
   *                path of its row after it.
   * @param columns the names of the returned columns: record key, partition path, file id,
   *                instant time and position.
   */
  def locate(keys: DataFrame, shards: RecordIndexShards, columns: Seq[String]): DataFrame = {
    val keyColumns = keys.queryExecution.analyzed.output
    val types = Seq(StringType, StringType, StringType, StringType, LongType)
    val output = columns.zip(types).map { case (name, dataType) => AttributeReference(name, dataType, nullable = true)() }
    RecordIndexLookupStrategy.register(keys.sparkSession)
    sparkAdapter.getUnsafeUtils.createDataFrameFrom(keys.sparkSession,
      RecordIndexLookup(keyColumns.head, if (shards.partitioned) Some(keyColumns(1)) else None,
        keys.queryExecution.analyzed, output, shards))
  }
}

/** Plans a [[RecordIndexLookup]] as a [[RecordIndexLookupExec]]. */
object RecordIndexLookupStrategy extends SparkStrategy {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case lookup: RecordIndexLookup =>
      RecordIndexLookupExec(lookup.recordKey, lookup.partitionPath, planLater(lookup.child), lookup.output, lookup.shards) :: Nil
    case _ => Nil
  }

  /** Makes the planner of the session plan record index lookups. */
  def register(spark: SparkSession): Unit = {
    val experimental = spark.experimental
    experimental.synchronized {
      if (!experimental.extraStrategies.contains(this)) {
        experimental.extraStrategies = experimental.extraStrategies :+ this
      }
    }
  }
}

/**
 * Looks the record keys of its child up in the record index. The keys shuffle to one reducer per
 * shard of the index, the way a routing exchange shuffles rows (reducer ids computed on the map
 * side, unsafe-row serialization), and each reducer does point lookups against its shard. Only
 * the keys shuffle: the index is read in place.
 */
case class RecordIndexLookupExec(recordKey: Attribute,
                                 partitionPath: Option[Attribute],
                                 child: SparkPlan,
                                 output: Seq[Attribute],
                                 @transient shards: RecordIndexShards) extends UnaryExecNode {

  override def producedAttributes: AttributeSet = AttributeSet(output)

  @transient private lazy val dependency: ShuffleDependency[Int, InternalRow, InternalRow] = {
    val shards = this.shards
    val keyOrdinal = child.output.indexWhere(_.exprId == recordKey.exprId)
    val partitionOrdinal = partitionPath.map(partition => child.output.indexWhere(_.exprId == partition.exprId)).getOrElse(-1)
    val copyRows = RoutingShuffle.holdsOnToRows
    val sharded = child.execute().mapPartitions { rows =>
      new ShardedKeyIterator(rows, shards, keyOrdinal, partitionOrdinal, copyRows)
    }
    new ShuffleDependency[Int, InternalRow, InternalRow](
      sharded, new ReducerIdPassthrough(shards.numShards), new UnsafeRowSerializer(1))
  }

  override protected def doExecute(): RDD[InternalRow] = {
    val shards = this.shards
    val reads = Array.tabulate(shards.numShards)(shard => Seq(ShuffleRead(0, shard, 0, Int.MaxValue)))
    new ShuffleReadsRdd(sparkContext, Seq(dependency), reads, -1).mapPartitionsWithIndex { (shard, keyRows) =>
      val recordKeys = new java.util.ArrayList[String]()
      keyRows.foreach(row => recordKeys.add(row.getString(0)))
      val writer = new UnsafeRowWriter(5)
      shards.locate(shard, recordKeys).map { case (key, location) =>
        writer.reset()
        writer.zeroOutNullBytes()
        writer.write(0, UTF8String.fromString(key))
        writer.write(1, UTF8String.fromString(location.getPartitionPath))
        writer.write(2, UTF8String.fromString(location.getFileId))
        writer.write(3, UTF8String.fromString(location.getInstantTime))
        if (HoodieRecordLocation.isPositionValid(location.getPosition)) {
          writer.write(4, location.getPosition)
        } else {
          writer.setNullAt(4)
        }
        writer.getRow
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): RecordIndexLookupExec = copy(child = newChild)
}

/** The record keys of a map task, each as a row of its own with the shard it is looked up in. */
private class ShardedKeyIterator(rows: Iterator[InternalRow],
                                 shards: RecordIndexShards,
                                 keyOrdinal: Int,
                                 partitionOrdinal: Int,
                                 copyRows: Boolean) extends Iterator[(Int, InternalRow)] {
  private val toKeyRow = UnsafeProjection.create(Seq[Expression](BoundReference(keyOrdinal, StringType, nullable = true)))
  private var sharded: (Int, InternalRow) = _

  override def hasNext: Boolean = {
    while (sharded == null && rows.hasNext) {
      val row = rows.next()
      val partitionPath = if (partitionOrdinal < 0) null else row.getString(partitionOrdinal)
      val shard = shards.shardOf(partitionPath, row.getString(keyOrdinal))
      if (shard >= 0) {
        val keyRow = toKeyRow(row)
        sharded = (shard, if (copyRows) keyRow.copy() else keyRow)
      }
    }
    sharded != null
  }

  override def next(): (Int, InternalRow) = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    val next = sharded
    sharded = null
    next
  }
}
