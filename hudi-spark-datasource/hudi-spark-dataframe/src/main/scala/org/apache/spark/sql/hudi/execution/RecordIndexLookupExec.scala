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
import org.apache.hudi.common.config.HoodieReaderConfig
import org.apache.hudi.common.data.HoodieListData
import org.apache.hudi.common.metrics.Registry
import org.apache.hudi.common.model.{FileSlice, HoodieRecordGlobalLocation, HoodieRecordLocation}
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.read.lsm.LsmReaderUtils
import org.apache.hudi.common.util.{HoodieDataUtils, HoodieTimer, Option => HOption, ValidationUtils}
import org.apache.hudi.common.util.collection.{Pair => HoodiePair}
import org.apache.hudi.index.PartitionedRecordIndexFileGroupLookupFunction
import org.apache.hudi.io.util.IOUtils
import org.apache.hudi.metadata.{BucketizedMetadataTableFileGroupIndexParser, HoodieBackedTableMetadata, HoodieMetadataPayload, HoodieTableMetadata, HoodieTableMetadataUtil, MetadataKeyedLookup, MetadataPartitionType, RecordIndexValueDecoder}
import org.apache.hudi.metrics.RecordIndexLookupMetrics

import org.apache.avro.util.Utf8
import org.apache.spark.{ShuffleDependency, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, BoundReference, Expression, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode, UnsafeRowSerializer}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{LongType, StringType}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Routes record keys to the shards of the record index of a table. A shard is one file group of
 * the index. A key of a global index hashes into all of them. A key of an index kept per data
 * partition hashes into the file groups of the partition of its row, which are numbered after
 * those of the partitions that sort before it. This is all of the index that a map task of a
 * lookup is sent.
 *
 * @param partitionShards for an index kept per data partition, the first shard and the number of
 *                        shards of each data partition the index has file groups for.
 */
class RecordIndexRouter(val numShards: Int,
                        partitionShards: Option[java.util.Map[UTF8String, (Int, Int)]]) extends Serializable {

  /** Whether the index is kept per data partition. */
  def partitioned: Boolean = partitionShards.isDefined

  /** The shard of a key, or -1 where the index has no file group for the partition of its row. */
  def shardOf(partitionPath: UTF8String, recordKey: UTF8String): Int = partitionShards match {
    case Some(shards) =>
      val firstAndCount = shards.get(partitionPath)
      if (firstAndCount == null) {
        -1
      } else {
        firstAndCount._1 + RecordIndexShards.fileGroupIndex(recordKey, firstAndCount._2)
      }
    case None => RecordIndexShards.fileGroupIndex(recordKey, numShards)
  }

  /** The first shard and the number of shards of a data partition, of an index kept per data partition. */
  def shardsOf(partition: String): (Int, Int) = partitionShards.get.get(UTF8String.fromString(partition))
}

/**
 * The record index of a table as the reducers of a lookup of record keys read it, one shard each.
 *
 * @param router          routes the keys to the shards.
 * @param shardPartitions  for an index kept per data partition, the data partition of each shard.
 * @param readsStoredBytes whether the entries of the index are read from the bytes they are stored
 *                         in, in the files of the shards. They are read as records otherwise.
 * @param lookupMetrics    where the lookup tasks count the keys they look up, if anywhere.
 */
class RecordIndexShards private(tableMetadata: HoodieTableMetadata,
                                val router: RecordIndexRouter,
                                shardPartitions: Option[Array[String]],
                                val readsStoredBytes: Boolean,
                                lookupMetrics: HOption[Registry]) extends Serializable {

  def numShards: Int = router.numShards

  /** Whether the index is kept per data partition. */
  def partitioned: Boolean = router.partitioned

  /**
   * The keys of the rows of one shard that the index holds, each as a row of the key, the
   * partition, the file id and the instant of its location and a null position.
   *
   * @param numKeys           counts the key rows.
   * @param numDecodedEntries counts the entries of the index that are decoded.
   */
  def locate(shard: Int, keyRows: Iterator[InternalRow], numKeys: SQLMetric, numDecodedEntries: SQLMetric): Iterator[InternalRow] = {
    if (!keyRows.hasNext) {
      Iterator.empty
    } else if (readsStoredBytes) {
      val metadata = tableMetadata.asInstanceOf[HoodieBackedTableMetadata]
      new LocatedKeyIterator(keyRows, () => metadata.openRecordIndexLookup(fileSlice(metadata, shard)), lookupMetrics, numKeys, numDecodedEntries)
    } else {
      locateByRecords(shard, keyRows, numKeys)
    }
  }

  /**
   * The file slice of a shard, which the record reader of the metadata table reads for the keys
   * of the shard. The metadata table has to have the file groups the keys were routed among.
   */
  private[execution] def fileSlice(metadata: HoodieBackedTableMetadata, shard: Int): FileSlice = shardPartitions match {
    case Some(partitions) =>
      val partition = partitions(shard)
      val (first, count) = router.shardsOf(partition)
      val slices = metadata.getBucketizedFileGroupsForPartitionedRLI(MetadataPartitionType.RECORD_INDEX).get(partition)
      val numFileGroups = if (slices == null) 0 else slices.size()
      ValidationUtils.checkState(numFileGroups == count,
        s"The record index of ${metadata.getMetadataMetaClient.getBasePath} has $numFileGroups file groups for the partition $partition, "
          + s"and the keys of shard $shard were routed among $count")
      slices.get(shard - first)
    case None =>
      val slices = metadata.getFilegroupsForPartition(MetadataPartitionType.RECORD_INDEX)
      ValidationUtils.checkState(slices.size() == numShards,
        s"The record index of ${metadata.getMetadataMetaClient.getBasePath} has ${slices.size()} file groups, "
          + s"and the keys of shard $shard were routed among $numShards")
      slices.get(shard)
  }

  /** Locates the keys through the records of the index the table metadata reads. */
  private def locateByRecords(shard: Int, keyRows: Iterator[InternalRow], numKeys: SQLMetric): Iterator[InternalRow] = {
    val recordKeys = new java.util.ArrayList[String]()
    keyRows.foreach(row => recordKeys.add(row.getString(0)))
    numKeys.add(recordKeys.size())
    val located: Iterator[(String, HoodieRecordGlobalLocation)] = shardPartitions match {
      case Some(partitions) =>
        new PartitionedRecordIndexFileGroupLookupFunction(tableMetadata, lookupMetrics)
          .call(recordKeys.iterator().asScala.map(key => HoodiePair.of(partitions(shard), key)).asJava)
          .asScala
      case None =>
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
    val writer = new UnsafeRowWriter(5)
    located.map { case (key, location) =>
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

  override def toString: String = s"RecordIndexShards($numShards)"
}

object RecordIndexShards {

  /**
   * The shards of the record index the metadata of a table holds.
   *
   * @param partitioned whether the index is kept per data partition.
   */
  def of(tableMetadata: HoodieTableMetadata, partitioned: Boolean, lookupMetrics: HOption[Registry]): RecordIndexShards = {
    // The reader of the metadata table has the files of the shards, which hold the stored bytes
    // of the entries as the lookup reads them unless the metadata table is of the LSM layout,
    // which has a reader of its own. Other table metadata has the records of the index only.
    val readsStoredBytes = tableMetadata match {
      case metadata: HoodieBackedTableMetadata =>
        !LsmReaderUtils.shouldUseLsmReader(metadata.getMetadataMetaClient.getTableConfig, HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE)
      case _ => false
    }
    if (partitioned) {
      val fileGroups = tableMetadata.getBucketizedFileGroupsForPartitionedRLI(MetadataPartitionType.RECORD_INDEX).asScala
      val fileGroupCounts = new java.util.HashMap[String, Integer]()
      fileGroups.foreach { case (partition, slices) => fileGroupCounts.put(partition, slices.size()) }
      val numShards = math.max(1, BucketizedMetadataTableFileGroupIndexParser.calculateNumberOfFileGroups(fileGroupCounts))
      val partitionShards = new java.util.HashMap[UTF8String, (Int, Int)]()
      val shardPartitions = new Array[String](numShards)
      BucketizedMetadataTableFileGroupIndexParser.generatePartitionToBaseIndexOffsets(fileGroupCounts).asScala
        .foreach { case (partition, first) =>
          val count = fileGroupCounts.get(partition).intValue()
          partitionShards.put(UTF8String.fromString(partition), (first.intValue(), count))
          (0 until count).foreach(index => shardPartitions(first + index) = partition)
        }
      new RecordIndexShards(tableMetadata, new RecordIndexRouter(numShards, Some(partitionShards)), Some(shardPartitions), readsStoredBytes, lookupMetrics)
    } else {
      val numShards = tableMetadata.getNumFileGroupsForPartition(MetadataPartitionType.RECORD_INDEX)
      new RecordIndexShards(tableMetadata, new RecordIndexRouter(numShards, None), None, readsStoredBytes, lookupMetrics)
    }
  }

  /**
   * The file group of the record index a key maps to among `numFileGroups`, which is the one
   * `HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex` maps the string of the key to: that
   * hashes the UTF-16 code units of the string, which are computed here from the UTF-8 bytes of
   * the key, a character outside of the basic plane as its two surrogates. Bytes that are not
   * well-formed UTF-8 are mapped as the string they decode to.
   */
  def fileGroupIndex(recordKey: UTF8String, numFileGroups: Int): Int = {
    if (numFileGroups == 1) {
      0
    } else {
      val base = recordKey.getBaseObject
      val offset = recordKey.getBaseOffset
      val numBytes = recordKey.numBytes()
      var hash = 0
      var i = 0
      var wellFormed = true
      while (wellFormed && i < numBytes) {
        val lead = Platform.getByte(base, offset + i) & 0xff
        // The number of bytes of the character, by the range of its first byte
        val length = if (lead < 0x80) 1 else if (lead < 0xc2) 0 else if (lead < 0xe0) 2 else if (lead < 0xf0) 3 else if (lead < 0xf5) 4 else 0
        if (length == 0 || i + length > numBytes) {
          wellFormed = false
        } else if (length == 1) {
          hash = 31 * hash + lead
        } else {
          val second = Platform.getByte(base, offset + i + 1) & 0xff
          // The second byte of a character is restricted further after some first bytes: these
          // exclude the longer forms of shorter characters, the surrogates, and the code points
          // past the last one
          val secondInRange = lead match {
            case 0xe0 => second >= 0xa0 && second <= 0xbf
            case 0xed => second >= 0x80 && second <= 0x9f
            case 0xf0 => second >= 0x90 && second <= 0xbf
            case 0xf4 => second >= 0x80 && second <= 0x8f
            case _ => second >= 0x80 && second <= 0xbf
          }
          var codePoint = ((lead & (0xff >> (length + 1))) << 6) | (second & 0x3f)
          var continuation = 2
          while (secondInRange && continuation < length) {
            val next = Platform.getByte(base, offset + i + continuation) & 0xff
            if ((next & 0xc0) == 0x80) {
              codePoint = (codePoint << 6) | (next & 0x3f)
              continuation += 1
            } else {
              continuation = Int.MaxValue
            }
          }
          if (!secondInRange || continuation != length) {
            wellFormed = false
          } else if (length < 4) {
            hash = 31 * hash + codePoint
          } else {
            hash = 31 * (31 * hash + Character.highSurrogate(codePoint)) + Character.lowSurrogate(codePoint)
          }
        }
        i += length
      }
      if (wellFormed) {
        Math.abs(Math.abs(hash) % numFileGroups)
      } else {
        HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(recordKey.toString, numFileGroups)
      }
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
 * side, unsafe-row serialization), and each reducer does point lookups against its shard, in the
 * order of the keys in the files of the shard. Only the keys shuffle: the index is read in place.
 */
case class RecordIndexLookupExec(recordKey: Attribute,
                                 partitionPath: Option[Attribute],
                                 child: SparkPlan,
                                 output: Seq[Attribute],
                                 @transient shards: RecordIndexShards) extends UnaryExecNode {

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numKeys" -> SQLMetrics.createMetric(sparkContext, "number of keys looked up"),
    "numDecodedEntries" -> SQLMetrics.createMetric(sparkContext, "number of index entries decoded"))

  override def producedAttributes: AttributeSet = AttributeSet(output)

  @transient private lazy val dependency: ShuffleDependency[Int, InternalRow, InternalRow] = {
    // The map tasks are sent the router of the keys, and not the reader of the metadata table
    val router = shards.router
    val keyOrdinal = child.output.indexWhere(_.exprId == recordKey.exprId)
    val partitionOrdinal = partitionPath.map(partition => child.output.indexWhere(_.exprId == partition.exprId)).getOrElse(-1)
    val copyRows = RoutingShuffle.holdsOnToRows
    val sharded = child.execute().mapPartitions { rows =>
      new ShardedKeyIterator(rows, router, keyOrdinal, partitionOrdinal, copyRows)
    }
    new ShuffleDependency[Int, InternalRow, InternalRow](
      sharded, new ReducerIdPassthrough(router.numShards), new UnsafeRowSerializer(1))
  }

  override protected def doExecute(): RDD[InternalRow] = {
    val shards = this.shards
    val numKeys = longMetric("numKeys")
    val numDecodedEntries = longMetric("numDecodedEntries")
    val reads = Array.tabulate(shards.numShards)(shard => Seq(ShuffleRead(0, shard, 0, Int.MaxValue)))
    new ShuffleReadsRdd(sparkContext, Seq(dependency), reads, -1, -1).mapPartitionsWithIndex { (shard, keyRows) =>
      shards.locate(shard, keyRows, numKeys, numDecodedEntries)
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): RecordIndexLookupExec = copy(child = newChild)
}

/** The record keys of a map task, each as a row of its own with the shard it is looked up in. */
private class ShardedKeyIterator(rows: Iterator[InternalRow],
                                 router: RecordIndexRouter,
                                 keyOrdinal: Int,
                                 partitionOrdinal: Int,
                                 copyRows: Boolean) extends Iterator[(Int, InternalRow)] {
  private val toKeyRow = UnsafeProjection.create(Seq[Expression](BoundReference(keyOrdinal, StringType, nullable = true)))
  private var sharded: (Int, InternalRow) = _

  override def hasNext: Boolean = {
    while (sharded == null && rows.hasNext) {
      val row = rows.next()
      val partitionPath = if (partitionOrdinal < 0) null else row.getUTF8String(partitionOrdinal)
      val shard = router.shardOf(partitionPath, row.getUTF8String(keyOrdinal))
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

/**
 * The keys of one shard that the index holds, each as a row with its location, from point
 * lookups of the stored bytes of their entries: the distinct keys are looked up in the order of
 * their bytes, which is the order of the files of the shard, and the fields of an entry go from
 * its bytes to the row. The returned row is reused from one key to the next.
 */
private class LocatedKeyIterator(keyRows: Iterator[InternalRow],
                                 openLookup: () => MetadataKeyedLookup,
                                 lookupMetrics: HOption[Registry],
                                 numKeys: SQLMetric,
                                 numDecodedEntries: SQLMetric) extends Iterator[InternalRow] {
  private val keys: Array[Array[Byte]] = {
    val collected = new ArrayBuffer[Array[Byte]]()
    keyRows.foreach(row => collected += row.getUTF8String(0).getBytes)
    collected.toArray
  }
  // The time of the lookup starts with the keys of the shard read from the shuffle, as that of a lookup through records does
  private val startNanos = System.nanoTime()
  java.util.Arrays.sort(keys, (left: Array[Byte], right: Array[Byte]) => IOUtils.compareTo(left, right))
  private val lookup = openLookup()
  private val writer = new LocatedKeyWriter()
  private val decoders = new java.util.IdentityHashMap[HoodieSchema, RecordIndexValueDecoder]()
  private var decoderSchema: HoodieSchema = _
  private var decoder: RecordIndexValueDecoder = _
  private var position = 0
  private var located: InternalRow = _
  private var locatedKeyRows = 0L
  private var decodedEntries = 0L
  private var closed = false
  // The time the lookup of the shard takes: its keys sorted, its files opened and its keys looked up
  private var lookupNanos = System.nanoTime() - startNanos

  numKeys.add(keys.length)
  // A consumer that stops early, or fails, leaves the files of the shard to the end of the task
  Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => close()))

  override def hasNext: Boolean = {
    if (located == null && position < keys.length) {
      val start = System.nanoTime()
      while (located == null && position < keys.length) {
        val key = keys(position)
        var keyRowsOfKey = 1
        position += 1
        while (position < keys.length && java.util.Arrays.equals(keys(position), key)) {
          keyRowsOfKey += 1
          position += 1
        }
        if (lookup.seekTo(key)) {
          val schema = lookup.getValueSchema
          if (schema ne decoderSchema) {
            decoder = decoders.computeIfAbsent(schema, (writerSchema: HoodieSchema) => new RecordIndexValueDecoder(writerSchema))
            decoderSchema = schema
          }
          writer.recordKey = key
          decoder.decode(lookup.getValueBytes, lookup.getValueOffset, lookup.getValueLength, writer)
          located = writer.row
          locatedKeyRows += keyRowsOfKey
          decodedEntries += 1
        }
      }
      lookupNanos += System.nanoTime() - start
      if (position == keys.length) {
        numDecodedEntries.add(decodedEntries)
        if (lookupMetrics.isPresent) {
          RecordIndexLookupMetrics.recordShardLookup(lookupMetrics.get, keys.length, locatedKeyRows, lookupNanos / 1000000L)
        }
        close()
      }
    }
    located != null
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    val next = located
    located = null
    next
  }

  private def close(): Unit = {
    if (!closed) {
      closed = true
      lookup.close()
    }
  }
}

/**
 * Writes the fields of a record index entry, with the key it was found for, to a row of a located
 * key. The file id and the instant of an entry are strings built from numbers it stores, and many
 * keys share few of them, so the strings built last are kept: at most `maxKeptStrings` of each,
 * which are a few tens of bytes each.
 */
private[execution] class LocatedKeyWriter(maxKeptStrings: Int = 1 << 16) extends RecordIndexValueDecoder.Sink {
  private val writer = new UnsafeRowWriter(5)
  private val fileIds = new java.util.HashMap[FileIdBits, UTF8String]()
  private val instants = new java.util.HashMap[InstantMillis, UTF8String]()
  // Looked up with, so that a lookup of a kept string creates no object
  private val fileIdBits = new FileIdBits(0L, 0L, 0)
  private val instantMillis = new InstantMillis(0L)

  /** The key the next entry was found for. */
  var recordKey: Array[Byte] = _

  /** The row of the entry written last. */
  def row: UnsafeRow = writer.getRow

  override def accept(partitionName: Utf8, fileIdEncoding: Int, fileIdHighBits: Long, fileIdLowBits: Long,
                      fileIndex: Int, fileId: Utf8, instantTime: Long): Unit = {
    writer.reset()
    writer.zeroOutNullBytes()
    writer.write(0, recordKey)
    writer.write(1, partitionName.getBytes, 0, partitionName.getByteLength)
    if (fileIdEncoding == HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING_UUID) {
      fileIdBits.high = fileIdHighBits
      fileIdBits.low = fileIdLowBits
      fileIdBits.index = fileIndex
      var built = fileIds.get(fileIdBits)
      if (built == null) {
        built = UTF8String.fromString(HoodieTableMetadataUtil.getLocationFromRecordIndexInfo(
          null, fileIdEncoding, fileIdHighBits, fileIdLowBits, fileIndex, null, instantTime).getFileId)
        if (fileIds.size() >= maxKeptStrings) {
          fileIds.clear()
        }
        fileIds.put(new FileIdBits(fileIdHighBits, fileIdLowBits, fileIndex), built)
      }
      writer.write(2, built)
    } else {
      writer.write(2, fileId.getBytes, 0, fileId.getByteLength)
    }
    instantMillis.millis = instantTime
    var instant = instants.get(instantMillis)
    if (instant == null) {
      instant = UTF8String.fromString(HoodieMetadataPayload.formatRecordIndexInstantTime(instantTime))
      if (instants.size() >= maxKeptStrings) {
        instants.clear()
      }
      instants.put(new InstantMillis(instantTime), instant)
    }
    writer.write(3, instant)
    writer.setNullAt(4)
  }
}

/** The numbers a record index entry stores for a file id made of a UUID and a file index. */
private final class FileIdBits(var high: Long, var low: Long, var index: Int) {

  override def hashCode: Int = 31 * (31 * java.lang.Long.hashCode(high) + java.lang.Long.hashCode(low)) + index

  override def equals(other: Any): Boolean = other match {
    case that: FileIdBits => high == that.high && low == that.low && index == that.index
    case _ => false
  }
}

/** The number a record index entry stores for an instant. */
private final class InstantMillis(var millis: Long) {

  override def hashCode: Int = java.lang.Long.hashCode(millis)

  override def equals(other: Any): Boolean = other match {
    case that: InstantMillis => millis == that.millis
    case _ => false
  }
}
