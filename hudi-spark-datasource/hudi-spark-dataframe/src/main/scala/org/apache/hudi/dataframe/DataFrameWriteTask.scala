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

import org.apache.hudi.{AvroConversionUtils, HoodieCreateRecordUtils}
import org.apache.hudi.client.WriteStatus
import org.apache.hudi.common.avro.HoodieAvroUtils
import org.apache.hudi.common.engine.{ReaderContextFactory, TaskContextSupplier}
import org.apache.hudi.common.model.{EmptyHoodieRecordPayload, HoodieAvroRecord, HoodieEmptyRecord, HoodieFileGroupId, HoodieKey, HoodieOperation, HoodieRecord, HoodieRecordLocation, HoodieRecordMerger, HoodieSparkRecord, WriteOperationType}
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaCache}
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.read.{BufferedRecordMergerFactory, DeleteContext}
import org.apache.hudi.common.util.{HoodieRecordUtils, Option => HOption, OrderingValues, StringUtils}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.exception.{HoodieClusteringUpdateException, HoodieUpsertException}
import org.apache.hudi.execution.SparkLazyInsertIterable
import org.apache.hudi.index.bucket.BucketIdentifier
import org.apache.hudi.io.{AppendHandleFactory, CreateHandleFactory, HoodieMergeHandleFactory, HoodieWriteMergeHandle, MergeContext, MergeUtils}
import org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory
import org.apache.hudi.metadata.HoodieTableMetadataUtil
import org.apache.hudi.table.HoodieTable
import org.apache.hudi.table.action.commit.{BaseWriteHelper, BucketType, BulkInsertDataInternalWriterHelper}

import org.apache.spark.sql.HoodieInternalRowUtils
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.unsafe.types.UTF8String

import java.nio.charset.StandardCharsets
import java.util.UUID

import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer

/**
 * How routed rows become Avro records for the write handles, for tables whose merging or log
 * format works on Avro: the row is converted with the input schema, rewritten to the writer
 * schema when they differ, and wrapped with the table's payload class.
 *
 * @param attachOrderingValue whether records carry their ordering value, as they do when the
 *                            write combines records and the table has ordering fields.
 * @param deleteOrdering how a row that deletes takes an ordering value.
 * @param partialUpdateSchema the schema of the partial updates of a MERGE INTO, which a located row
 *                            that updates is rewritten to after its ordering value is taken.
 */
case class AvroRecordSpec(sourceSchema: String,
                          writerSchema: String,
                          payloadClass: String,
                          orderingFields: java.util.List[String],
                          attachOrderingValue: Boolean,
                          deleteOrdering: DeleteOrdering,
                          partialUpdateSchema: Option[String],
                          requiresOrderingValue: Boolean,
                          consistentLogicalTimestamp: Boolean)

/** How a row that deletes takes an ordering value. */
sealed trait DeleteOrdering

object DeleteOrdering {

  /** It takes none, and deletes as the record path deletes a key. */
  case object NotCarried extends DeleteOrdering

  /**
   * It carries the ordering value its row holds, as the delete of a MERGE INTO clause does on a merge-on-read table
   * ordered by event time.
   */
  case object Carried extends DeleteOrdering

  /**
   * As [[Carried]], or the default one where its row holds none, as the delete of a stored row without one does in a
   * MERGE INTO that reads the target.
   */
  case object CarriedWhereHeld extends DeleteOrdering
}

/**
 * Executor-side write task of the DataFrame write path: consumes one Spark partition of routed
 * rows (sorted by the routing-bucket column) and drives one write handle per bucket run.
 *
 * <p>Each insert bucket goes through a {@link BulkInsertDataInternalWriterHelper}, which rotates
 * {@code HoodieRowCreateHandle}s on file-size limits, or with {@code recordBasedInserts} or
 * {@code combineRecords} through the record-based create handle. Update buckets
 * feed a streaming iterator of records into the merge handle resolved by
 * {@link HoodieMergeHandleFactory} ({@code FileGroupReaderBasedMergeHandle} by default), or into
 * the append handle on merge-on-read tables. Records are engine-native rows unless
 * {@code avroRecords} is set.
 *
 * <p>The bucket of a small file group that takes inserts holds the untagged inserts first and
 * the tagged updates of the file group after them. A run that starts with an insert merges into
 * the base file; a run without inserts is a plain update, which appends on merge-on-read tables.
 * Either way one handle writes the file group.
 *
 * <p>With {@code combineRecords}, rows arrive sorted by record key within a bucket and the
 * records of a key are reduced to one with the table's record merger before they reach a handle,
 * which is how the write combines records whose merging is more than keeping one copy by the
 * ordering fields (payload classes, custom mergers).
 *
 * <p>With {@code combinesCopies}, the rows of a key come next to each other within a bucket, the
 * copy the write keeps first, and only that copy is written.
 *
 * <p>With {@code partialUpdateSchema}, the rows appended to a file group carry the fields of that
 * schema alone, which the append handle writes as partial updates.
 */
class DataFrameWriteTask(writeConfig: HoodieWriteConfig,
                         table: HoodieTable[InternalRow, _, _, _],
                         readerContextFactory: ReaderContextFactory[InternalRow],
                         instantTime: String,
                         operation: WriteOperationType,
                         routedSchema: StructType,
                         dataFieldCount: Int,
                         writerSchema: StructType,
                         bucketOrdinal: Int,
                         rowOpOrdinal: Int,
                         taggedOrdinal: Int,
                         taggedInstantOrdinal: Int,
                         taggedPositionOrdinal: Int,
                         mergeOnRead: Boolean,
                         pendingClusteringFileGroups: Set[HoodieFileGroupId],
                         avroRecords: Option[AvroRecordSpec],
                         recordBasedInserts: Boolean,
                         combineRecords: Boolean,
                         sqlConfOverrides: Map[String, String],
                         bucketIndexed: Boolean = false,
                         combinesCopies: Boolean = false,
                         partialUpdateSchema: Option[StructType] = None) extends Serializable {

  import DataFrameWriteTask.RecordFactory

  private val recordType: HoodieRecordType =
    if (avroRecords.isDefined) HoodieRecordType.AVRO else HoodieRecordType.SPARK

  @transient private var recordReducer: Option[(HoodieRecord[InternalRow], HoodieRecord[InternalRow]) => HoodieRecord[InternalRow]] = None

  /** Writes the rows of one partition of the routed rows, `writeTaskIndex` being its index. */
  def execute(writeTaskIndex: Int, iter: Iterator[InternalRow]): Iterator[WriteStatus] = {
    if (!iter.hasNext) {
      Iterator.empty
    } else if (sqlConfOverrides.isEmpty) {
      executeNonEmpty(writeTaskIndex, iter)
    } else {
      // The handles read the conf when they open their file writers, all within this call.
      val conf = new SQLConf()
      SQLConf.get.getAllConfs.foreach { case (key, value) => conf.setConfString(key, value) }
      sqlConfOverrides.foreach { case (key, value) => conf.setConfString(key, value) }
      SQLConf.withExistingConf(conf) {
        executeNonEmpty(writeTaskIndex, iter)
      }
    }
  }

  private def executeNonEmpty(writeTaskIndex: Int, iter: Iterator[InternalRow]): Iterator[WriteStatus] = {
    val metaFieldCount = HoodieRecord.HOODIE_META_COLUMNS.size()
    // Meta columns are nullable in a base file, whichever handle writes it.
    val writeSchema = StructType(routedSchema.fields.take(metaFieldCount).map(_.copy(nullable = true)) ++ writerSchema.fields)
    val writeProjection = DataFrameWriteTask.conformingProjection(routedSchema, 0, metaFieldCount + dataFieldCount, writeSchema)
    avroRecords.foreach(_ => HoodieDataFrameWriter.countAvroRecordTask(writeConfig.getBasePath))
    val recordFactory = avroRecords.map(avroRecordFactory(_, partial = false)).getOrElse(sparkRecordFactory(writerSchema))
    val appendRecordFactory = partialUpdateSchema.map(schema =>
      avroRecords.map(avroRecordFactory(_, partial = true)).getOrElse(sparkRecordFactory(schema))).getOrElse(recordFactory)
    recordReducer = if (combineRecords) Some(createRecordReducer()) else None

    val taskContextSupplier = table.getTaskContextSupplier
    val statuses = new ListBuffer[WriteStatus]()
    val buffered = (if (combinesCopies) firstCopies(iter) else iter).buffered

    while (buffered.hasNext) {
      val head = buffered.head
      val bucket = head.getString(bucketOrdinal)
      if (!bucket.startsWith(HoodieDataFrameWriter.INSERT_BUCKET_PREFIX)) {
        // The inserts of a run come first, so a run that starts with a tagged row has none.
        statuses ++= upserting(BucketType.UPDATE, writeTaskIndex) {
          if (!mergeOnRead || head.isNullAt(taggedOrdinal)) {
            mergeBucket(buffered, bucket, recordFactory, taskContextSupplier)
          } else {
            appendBucket(buffered, bucket, appendRecordFactory, taskContextSupplier)
          }
        }
      } else {
        val bucketFileIdPrefix = DataFrameWriteTask.newFileIdPrefix(instantTime, writeTaskIndex, bucket, bucketIndexed)
        statuses ++= upserting(BucketType.INSERT, writeTaskIndex) {
          if (recordBasedInserts || recordReducer.isDefined || handlesTrackSecondaryIndexes) {
            insertBucket(buffered, bucket, bucketFileIdPrefix, recordFactory, taskContextSupplier)
          } else {
            insertRowBucket(buffered, bucketFileIdPrefix, writeSchema, writeProjection, taskContextSupplier)
          }
        }
      }
    }
    statuses.iterator
  }

  /** The first row of each key of a bucket, of rows that come with the copies of a key next to each other. */
  private def firstCopies(rows: Iterator[InternalRow]): Iterator[InternalRow] = {
    // The rows may share one buffer, so what is compared with the next row is copied.
    var bucket: UTF8String = null
    var key: UTF8String = null
    rows.filter { row =>
      val rowBucket = row.getUTF8String(bucketOrdinal)
      val rowKey = row.getUTF8String(HoodieRecord.RECORD_KEY_META_FIELD_ORD)
      if (key != null && rowKey == key && rowBucket == bucket) {
        false
      } else {
        bucket = rowBucket.clone()
        key = rowKey.clone()
        true
      }
    }
  }

  /** Writes a bucket run, failing as the write client's write of a bucket of the type fails. */
  private def upserting(bucketType: BucketType, writeTaskIndex: Int)(write: => Seq[WriteStatus]): Seq[WriteStatus] = {
    try {
      write
    } catch {
      case t: Throwable => throw new HoodieUpsertException(s"Error upserting bucketType $bucketType for partition :$writeTaskIndex", t)
    }
  }

  /**
   * Insert run through the row-based create handle. A bucket gets file groups of its own, so the
   * files of a write follow from its routing plan and not from which buckets share a task.
   */
  private def insertRowBucket(buffered: BufferedIterator[InternalRow],
                              bucketFileIdPrefix: String,
                              writeSchema: StructType,
                              writeProjection: InternalRow => InternalRow,
                              taskContextSupplier: TaskContextSupplier): Seq[WriteStatus] = {
    // The row buffer behind the head is reused, so the bucket to compare with is copied.
    val bucket = buffered.head.getUTF8String(bucketOrdinal).clone()
    val helper = new BulkInsertDataInternalWriterHelper(
      table, rowInsertConfig, instantTime, taskContextSupplier.getPartitionIdSupplier.get,
      taskContextSupplier.getStageIdSupplier.get.toLong, taskContextSupplier.getAttemptIdSupplier.get,
      writeSchema, writeConfig.populateMetaFields(), true) {
      override protected def getNextFileId(): String = {
        val fileId = s"$bucketFileIdPrefix-$numFilesWritten"
        numFilesWritten += 1
        fileId
      }
    }
    while (buffered.hasNext && buffered.head.getUTF8String(bucketOrdinal) == bucket) {
      helper.write(writeProjection(buffered.next()))
    }
    helper.getWriteStatuses.asScala.toSeq
  }

  /** The rows of the task come without the partition columns the write drops, so the row writer has none to drop. */
  @transient private lazy val rowInsertConfig: HoodieWriteConfig = {
    if (writeConfig.shouldDropPartitionColumns) {
      HoodieWriteConfig.newBuilder().withProperties(writeConfig.getProps)
        .withProps(java.util.Collections.singletonMap(HoodieTableConfig.DROP_PARTITION_COLUMNS.key, "false")).build()
    } else {
      writeConfig
    }
  }

  /**
   * Whether the metadata table takes the secondary index entries of the write from what the
   * write handles track, which the row-based create handle does not do. The task looks the
   * index definitions up the way a handle does.
   */
  private lazy val handlesTrackSecondaryIndexes: Boolean = {
    val indexMetadata = table.getMetaClient.getIndexMetadata
    writeConfig.isMetadataStreamingWritesEnabled(table.getMetaClient.getTableConfig.getTableVersion) &&
      indexMetadata.isPresent && indexMetadata.get.getIndexDefinitions.values.asScala
        .exists(_.getIndexName.startsWith(HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX_PREFIX))
  }

  /**
   * Whether a routed row deletes the copy of its key a MERGE INTO moves to another partition, which is written with no
   * ordering value, as the record path writes it.
   */
  private def isMoveDelete(row: InternalRow): Boolean = row.getUTF8String(rowOpOrdinal) == DataFrameWriteTask.ROW_OP_MOVE_DELETE

  /** Builds engine-native records of `recordSchema`, the writer schema or the partial update schema. */
  private def sparkRecordFactory(recordSchema: StructType): RecordFactory = {
    val dataProjection = DataFrameWriteTask.conformingProjection(
      routedSchema, HoodieRecord.HOODIE_META_COLUMNS.size(), dataFieldCount, recordSchema)
    (row, key, isDelete) => {
      // The projection reuses its output buffer, and the merge machinery buffers incoming
      // records, so each record needs its own copy.
      val dataRow = dataProjection(row).copy()
      if (isDelete) {
        // The delete is also the operation of the record, which a copy of the record keeps: a merge handle that
        // copies its incoming records would write the record as an update otherwise.
        new HoodieSparkRecord(key, dataRow, recordSchema, false, HoodieOperation.DELETE,
          (if (isMoveDelete(row)) OrderingValues.getDefault else null).asInstanceOf[Comparable[_]], true)
      } else {
        new HoodieSparkRecord(key, dataRow, recordSchema, false)
      }
    }
  }

  /** Builds Avro records of the writer schema, or with `partial` the updates of the partial update schema. */
  private def avroRecordFactory(spec: AvroRecordSpec, partial: Boolean): RecordFactory = {
    val metaFieldCount = HoodieRecord.HOODIE_META_COLUMNS.size()
    val sourceStructType = StructType(routedSchema.fields.slice(metaFieldCount, metaFieldCount + dataFieldCount))
    val sourceSchema = HoodieSchema.parse(spec.sourceSchema)
    val targetSchema = HoodieSchema.parse(spec.writerSchema)
    val dataProjection = UnsafeProjection.create(
      (metaFieldCount until metaFieldCount + dataFieldCount).map(i =>
        BoundReference(i, routedSchema.fields(i).dataType, nullable = true)))
    val toAvro = AvroConversionUtils.createInternalRowToAvroConverter(sourceStructType, sourceSchema, sourceSchema.isNullable)
    val sameSchema = sourceSchema == targetSchema
    val targetAvroSchema = targetSchema.toAvroSchema
    val partialAvroSchema = spec.partialUpdateSchema.filter(_ => partial).map(HoodieSchema.parse(_).toAvroSchema)
    (row, key, isDeleteOperation) => {
      val record = if (isDeleteOperation && spec.deleteOrdering != DeleteOrdering.NotCarried && !isMoveDelete(row)) {
        val orderingValue = HoodieCreateRecordUtils.getOrderingValue(spec.orderingFields, toAvro(dataProjection(row)),
          key.getRecordKey, spec.consistentLogicalTimestamp, spec.requiresOrderingValue && spec.deleteOrdering == DeleteOrdering.Carried)
        new HoodieAvroRecord(key, new EmptyHoodieRecordPayload(), HoodieOperation.DELETE, orderingValue, true)
      } else if (isDeleteOperation) {
        // A row that deletes by operation deletes the way the record path deletes a key, with an empty payload,
        // which the merging of every payload takes as a delete. The delete is also the operation of the record,
        // which a copy of the record keeps.
        new HoodieAvroRecord(key, new EmptyHoodieRecordPayload(), HoodieOperation.DELETE)
      } else {
        val converted = toAvro(dataProjection(row))
        val avroRecord = if (sameSchema) converted else HoodieAvroUtils.rewriteRecordDeep(converted, targetAvroSchema)
        val written = partialAvroSchema.map(HoodieAvroUtils.rewriteRecordDeep(avroRecord, _)).getOrElse(avroRecord)
        // Whether the record deletes is left for the handle to find out from the record and its
        // payload, which may depend on how the handle writes it.
        if (spec.attachOrderingValue) {
          val orderingValue = HoodieCreateRecordUtils.getOrderingValue(spec.orderingFields, avroRecord,
            key.getRecordKey, spec.consistentLogicalTimestamp, spec.requiresOrderingValue)
          HoodieRecordUtils.createHoodieRecord(written, orderingValue, key, spec.payloadClass, null)
        } else {
          HoodieRecordUtils.createHoodieRecord(written, key, spec.payloadClass, null)
        }
      }
      record.asInstanceOf[HoodieRecord[_]]
    }
  }

  /**
   * The records of one contiguous bucket run, combined per key when the write combines records.
   * With {@code located}, each record carries the location its row was tagged with, which is how
   * the append handle books it as an update and learns its position in the base file.
   */
  private def bucketRecordIterator(buffered: BufferedIterator[InternalRow],
                                   bucket: String,
                                   recordFactory: RecordFactory,
                                   located: Boolean): java.util.Iterator[HoodieRecord[InternalRow]] = {
    val records = bucketRowRecords(buffered, bucket, recordFactory, located)
    val combined = recordReducer match {
      case None => records
      case Some(combine) =>
        // Rows are sorted by record key within the bucket, so the records of a key are adjacent.
        new Iterator[HoodieRecord[InternalRow]] {
          private val source = records.buffered
          override def hasNext: Boolean = source.hasNext
          override def next(): HoodieRecord[InternalRow] = {
            var record = source.next()
            val location = record.getCurrentLocation
            while (source.hasNext && source.head.getKey == record.getKey) {
              record = combine(record, source.next())
            }
            if (location != null && record.getCurrentLocation == null) {
              record.setCurrentLocation(location)
            }
            record
          }
        }
    }
    combined.asJava
  }

  /**
   * The function that reduces two records of a key to one, set up the way the write client sets
   * up record deduplication.
   */
  private def createRecordReducer(): (HoodieRecord[InternalRow], HoodieRecord[InternalRow]) => HoodieRecord[InternalRow] = {
    val readerContext = readerContextFactory.getContext
    readerContext.initRecordMergerForIngestion(writeConfig.getProps)
    val orderingFieldNames = HoodieRecordUtils.getOrderingFieldNames(readerContext.getMergeMode, table.getMetaClient)
      .toArray(Array.empty[String])
    val recordSchema = HoodieSchemaCache.intern(HoodieSchema.parse(
      if (StringUtils.nonEmpty(writeConfig.getPartialUpdateSchema)) writeConfig.getPartialUpdateSchema else writeConfig.getWriteSchema))
    val mergeProps = readerContext.getMergeProps(writeConfig.getProps)
    val merger = BufferedRecordMergerFactory.create(
      readerContext,
      readerContext.getMergeMode,
      false,
      readerContext.getRecordMerger.map[HoodieRecordMerger](m => HoodieRecordUtils.mergerToPreCombineMode(m)),
      HOption.ofNullable(writeConfig.getPayloadClass),
      recordSchema,
      mergeProps,
      table.getMetaClient.getTableConfig.getPartialUpdateMode)
    val schema = HoodieSchema.parse(writeConfig.getSchema)
    val recordContext = readerContext.getRecordContext
    val deleteContext = DeleteContext.fromRecordSchema(mergeProps, schema)
    (previous, next) => BaseWriteHelper.reduceRecords(
      mergeProps, merger, orderingFieldNames, previous, next, schema, recordContext, deleteContext)
  }

  /** The records of one contiguous bucket run, read off the shared row iterator. */
  private def bucketRowRecords(rows: BufferedIterator[InternalRow],
                               bucket: String,
                               recordFactory: RecordFactory,
                               located: Boolean): Iterator[HoodieRecord[InternalRow]] = {
    val fileId = if (located) HoodieDataFrameWriter.fileIdOfBucket(bucket) else null
    new Iterator[HoodieRecord[InternalRow]] {
      override def hasNext: Boolean =
        rows.hasNext && rows.head.getString(bucketOrdinal) == bucket

      override def next(): HoodieRecord[InternalRow] = {
        val row = rows.next()
        val key = new HoodieKey(
          row.getString(HoodieRecord.RECORD_KEY_META_FIELD_ORD),
          row.getString(HoodieRecord.PARTITION_PATH_META_FIELD_ORD))
        val isDelete = row.getUTF8String(rowOpOrdinal) == DataFrameWriteTask.ROW_OP_DELETE || isMoveDelete(row)
        val record: HoodieRecord[_] = if (operation == WriteOperationType.DELETE) {
          // A delete carries no row, only the key of the record to remove.
          new HoodieEmptyRecord(key, recordType)
        } else {
          recordFactory(row, key, isDelete)
        }
        if (located) {
          val taggedInstant = if (row.isNullAt(taggedInstantOrdinal)) instantTime else row.getString(taggedInstantOrdinal)
          val position =
            if (row.isNullAt(taggedPositionOrdinal)) HoodieRecordLocation.INVALID_POSITION else row.getLong(taggedPositionOrdinal)
          record.setCurrentLocation(new HoodieRecordLocation(taggedInstant, fileId, position))
        }
        record.asInstanceOf[HoodieRecord[InternalRow]]
      }
    }
  }

  /**
   * Merges one contiguous run of rows (all routed to the same file group) into that file group
   * by streaming records into the merge handle.
   */
  private def mergeBucket(buffered: BufferedIterator[InternalRow],
                          bucket: String,
                          recordFactory: RecordFactory,
                          taskContextSupplier: TaskContextSupplier): Seq[WriteStatus] = {
    val fileId = HoodieDataFrameWriter.fileIdOfBucket(bucket)
    val partitionPath = buffered.head.getString(HoodieRecord.PARTITION_PATH_META_FIELD_ORD)
    rejectUpdateToPendingClustering(partitionPath, fileId)
    val recordItr = bucketRecordIterator(buffered, bucket, recordFactory, located = false)

    val mergeHandle = HoodieMergeHandleFactory.create(
      operation, writeConfig, instantTime,
      table.asInstanceOf[HoodieTable[InternalRow, AnyRef, AnyRef, AnyRef]],
      MergeContext.create(recordItr), partitionPath, fileId, taskContextSupplier,
      HoodieSparkKeyGeneratorFactory.createBaseKeyGenerator(writeConfig))
    mergeHandle match {
      case writeMergeHandle: HoodieWriteMergeHandle[_, _, _, _] =>
        writeMergeHandle.asInstanceOf[HoodieWriteMergeHandle[InternalRow, AnyRef, AnyRef, AnyRef]]
          .setReaderContext(readerContextFactory.getContext)
      case _ =>
    }
    MergeUtils.runMerge(mergeHandle, instantTime, fileId).asScala.flatMap(_.asScala).toSeq
  }

  /** MOR update run: append the bucket's records as a new log file of its file group. */
  private def appendBucket(buffered: BufferedIterator[InternalRow],
                           bucket: String,
                           recordFactory: RecordFactory,
                           taskContextSupplier: TaskContextSupplier): Seq[WriteStatus] = {
    val fileId = HoodieDataFrameWriter.fileIdOfBucket(bucket)
    val partitionPath = buffered.head.getString(HoodieRecord.PARTITION_PATH_META_FIELD_ORD)
    rejectUpdateToPendingClustering(partitionPath, fileId)
    val recordItr = bucketRecordIterator(buffered, bucket, recordFactory, located = true)
    val appendHandle = new AppendHandleFactory[InternalRow, AnyRef, AnyRef, AnyRef]().create(
      writeConfig, instantTime,
      table.asInstanceOf[HoodieTable[InternalRow, AnyRef, AnyRef, AnyRef]],
      partitionPath, fileId, recordItr, taskContextSupplier)
    appendHandle.doAppend()
    appendHandle.close().asScala.toSeq
  }

  /** Insert run through the record-based create handle, which rolls files over on size. */
  private def insertBucket(buffered: BufferedIterator[InternalRow],
                           bucket: String,
                           bucketFileIdPrefix: String,
                           recordFactory: RecordFactory,
                           taskContextSupplier: TaskContextSupplier): Seq[WriteStatus] = {
    val recordItr = bucketRecordIterator(buffered, bucket, recordFactory, located = false)
    val writeStatuses: java.util.Iterator[java.util.List[WriteStatus]] =
      new SparkLazyInsertIterable[InternalRow](recordItr, true, writeConfig, instantTime, table,
        bucketFileIdPrefix, taskContextSupplier,
        new CreateHandleFactory[InternalRow, AnyRef, AnyRef, AnyRef]())
    writeStatuses.asScala.flatMap(_.asScala).toList
  }

  /** Updates to a file group that a pending clustering is rewriting are rejected. */
  private def rejectUpdateToPendingClustering(partitionPath: String, fileId: String): Unit = {
    val fileGroup = new HoodieFileGroupId(partitionPath, fileId)
    if (pendingClusteringFileGroups.contains(fileGroup)) {
      throw DataFrameWriteTask.pendingClusteringUpdateError(fileGroup)
    }
  }
}

object DataFrameWriteTask {

  private val ROW_OP_DELETE = UTF8String.fromString(HoodieDataFrameWriter.ROW_OP_DELETE)
  private val ROW_OP_MOVE_DELETE = UTF8String.fromString(HoodieDataFrameWriter.ROW_OP_MOVE_DELETE)

  /**
   * The file id prefix of the file groups an insert run opens. Spark may run a write task more
   * than once, and the record index and the commit can each take the statuses of a different run,
   * so the prefix is a function of the instant, the write task and the bucket. Under a bucket
   * index it starts with the bucket id, the slot the bucket ends in, as the index names the file
   * groups of its buckets.
   */
  def newFileIdPrefix(instantTime: String, writeTaskIndex: Int, bucket: String, bucketIndexed: Boolean = false): String = {
    val prefix = UUID.nameUUIDFromBytes(s"$instantTime/$writeTaskIndex/$bucket".getBytes(StandardCharsets.UTF_8)).toString
    if (bucketIndexed) {
      BucketIdentifier.bucketIdStr(bucket.substring(bucket.lastIndexOf(':') + 1).toInt) + prefix.substring(8)
    } else {
      prefix
    }
  }

  def pendingClusteringUpdateError(fileGroup: HoodieFileGroupId): HoodieClusteringUpdateException =
    new HoodieClusteringUpdateException(
      s"Not allowed to update the clustering file group $fileGroup. "
        + "For pending clustering operations, we are not going to support update for now.")

  /** Builds the record a handle takes from a routed row, its key, and whether it is a delete. */
  private[dataframe] type RecordFactory = (InternalRow, HoodieKey, Boolean) => HoodieRecord[_]

  /**
   * Projects `count` columns of `source` starting at `offset` into rows of `target`. Columns that
   * already line up with the target are copied by position; otherwise the row is rewritten by
   * field name, which reorders columns, fills missing ones with nulls and widens types.
   */
  def conformingProjection(source: StructType, offset: Int, count: Int, target: StructType): InternalRow => UnsafeRow = {
    val slice = StructType(source.fields.slice(offset, offset + count))
    val byPosition = UnsafeProjection.create(
      (offset until offset + count).map(i => BoundReference(i, source.fields(i).dataType, nullable = true)))
    if (sameIgnoringNullability(slice, target)) {
      row => byPosition(row)
    } else {
      row => HoodieInternalRowUtils.getCachedUnsafeRowWriter(slice, target)(byPosition(row))
    }
  }

  /**
   * Whether rows of `source` can be rewritten by field name into rows of `target`. A field the
   * target requires a value for has to be in the source: the rewrite fills a missing field with
   * null.
   */
  def canConform(source: StructType, target: StructType): Boolean =
    sameIgnoringNullability(source, target) ||
      (coversRequiredFields(source, target) &&
        scala.util.Try(HoodieInternalRowUtils.getCachedUnsafeRowWriter(source, target)).isSuccess)

  private def coversRequiredFields(source: DataType, target: DataType): Boolean = (source, target) match {
    case (s: StructType, t: StructType) => t.fields.forall { targetField =>
      s.fields.find(_.name == targetField.name) match {
        case Some(sourceField) => coversRequiredFields(sourceField.dataType, targetField.dataType)
        case None => targetField.nullable
      }
    }
    case (s: ArrayType, t: ArrayType) => coversRequiredFields(s.elementType, t.elementType)
    case (s: MapType, t: MapType) => coversRequiredFields(s.valueType, t.valueType)
    case _ => true
  }

  private def sameIgnoringNullability(left: DataType, right: DataType): Boolean = (left, right) match {
    case (l: StructType, r: StructType) =>
      l.length == r.length && l.fields.zip(r.fields).forall { case (lf, rf) =>
        lf.name == rf.name && sameIgnoringNullability(lf.dataType, rf.dataType)
      }
    case (l: ArrayType, r: ArrayType) => sameIgnoringNullability(l.elementType, r.elementType)
    case (l: MapType, r: MapType) =>
      sameIgnoringNullability(l.keyType, r.keyType) && sameIgnoringNullability(l.valueType, r.valueType)
    case _ => left == right
  }
}
