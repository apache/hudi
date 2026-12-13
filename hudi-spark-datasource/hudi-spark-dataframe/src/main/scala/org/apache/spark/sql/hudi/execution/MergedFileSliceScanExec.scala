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
import org.apache.hudi.common.engine.ReaderContextFactory
import org.apache.hudi.common.model.{FileSlice, HoodieOperation, HoodieRecord, HoodieRecordLocation}
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaUtils}
import org.apache.hudi.common.schema.internal.utils.SerDeHelper
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.common.table.read.{BaseFileUpdateCallback, BufferedRecord, HoodieFileGroupReader}
import org.apache.hudi.common.util.{Option => HOption}

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, HoodieInternalRowUtils, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.logical.{LeafNode, LogicalPlan, Statistics}
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{BooleanType, DataType, LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.JavaConverters._

/**
 * The file slices a [[MergedFileSliceScan]] reads, with what reading them takes on an executor.
 *
 * @param slices               latest merged file slices with a base file, as of `latestInstant`.
 * @param dataSchema           the schema of the table with its meta fields.
 * @param storedFields         the names of the data fields of the table each row is read with.
 * @param useRecordPositions   whether log records are merged into the base rows by their positions.
 * @param internalSchema       the internal schema of a table with schema on read, as JSON.
 */
case class MergedFileSlices(metaClient: HoodieTableMetaClient,
                            readerContextFactory: ReaderContextFactory[InternalRow],
                            latestInstant: String,
                            slices: Seq[FileSlice],
                            dataSchema: String,
                            storedFields: Seq[String],
                            useRecordPositions: Boolean,
                            internalSchema: Option[String]) extends Serializable {

  /** The schema the slices are read with: the record key and the stored fields. */
  private def requestedSchema: HoodieSchema = HoodieSchemaUtils.generateProjectionSchema(HoodieSchema.parse(dataSchema),
    (HoodieRecord.RECORD_KEY_METADATA_FIELD +: storedFields).asJava)

  /** The types of the stored fields, as the reader reads them. */
  def storedTypes: Seq[DataType] = {
    val requested = HoodieInternalRowUtils.getCachedSchema(requestedSchema)
    storedFields.map(field => requested(field).dataType)
  }

  /** The rows of the base file of `slice` as the file group reader merges the log files into them, see [[MergedFileSliceScan]]. */
  def read(slice: FileSlice, toOutput: InternalRow => InternalRow): Iterator[InternalRow] = {
    val schema = HoodieSchema.parse(dataSchema)
    val requested = requestedSchema
    val positions = new BaseRowPositions
    val reader = HoodieFileGroupReader.builder[InternalRow]()
      .withReaderContext(readerContextFactory.getContext)
      .withHoodieTableMetaClient(metaClient)
      .withLatestCommitTime(latestInstant)
      .withBaseFileOption(slice.getBaseFile)
      .withLogFiles(slice.getLogFiles)
      .withPartitionPath(slice.getPartitionPath)
      .withDataSchema(schema)
      .withRequestedSchema(requested)
      .withInternalSchemaOpt(SerDeHelper.fromJson(internalSchema.orNull))
      .withProps(metaClient.getTableConfig.getProps)
      .withShouldUseRecordPosition(useRecordPositions)
      .withFileGroupUpdateCallback(HOption.of[BaseFileUpdateCallback[InternalRow]](positions))
      .build()
    val records = reader.getClosableIterator
    Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => records.close()))
    val partition = UTF8String.fromString(slice.getPartitionPath)
    val fileId = UTF8String.fromString(slice.getFileId)
    val instant = UTF8String.fromString(slice.getBaseInstantTime)
    val requestedStruct = HoodieInternalRowUtils.getCachedSchema(requested)
    val keyOrdinal = requestedStruct.fieldIndex(HoodieRecord.RECORD_KEY_METADATA_FIELD)
    val storedOrdinals = storedFields.map(requestedStruct.fieldIndex)
    val storedTypes = storedFields.map(field => requestedStruct(field).dataType)
    val values = new GenericInternalRow(6 + storedFields.length)

    def row(key: UTF8String, position: Long, stored: Option[InternalRow]): InternalRow = {
      values.update(0, key)
      values.update(1, partition)
      values.update(2, fileId)
      values.update(3, instant)
      values.setLong(4, position)
      storedTypes.indices.foreach { i =>
        val ordinal = storedOrdinals(i)
        values.update(5 + i, stored.map(merged => if (merged.isNullAt(ordinal)) null else merged.get(ordinal, storedTypes(i))).orNull)
      }
      values.setBoolean(5 + storedTypes.length, stored.isDefined)
      toOutput(values)
    }

    new Iterator[InternalRow] {
      // The row the reader returned last, and its position: the reader keeps it until it is asked for the next one.
      private var live: InternalRow = _
      private var livePosition = HoodieRecordLocation.INVALID_POSITION
      private var exhausted = false

      // The reader tells the callback of the base rows it deletes as it looks for the next row it returns, so those
      // come first.
      private def advance(): Unit = {
        while (positions.deleted.isEmpty && live == null && !exhausted) {
          if (records.hasNext) {
            val merged = records.next()
            val position = positions.next()
            // A row only the log files hold has no position, and no base row to locate.
            if (HoodieRecordLocation.isPositionValid(position)) {
              live = merged
              livePosition = position
            }
          } else {
            exhausted = true
            records.close()
          }
        }
      }

      override def hasNext: Boolean = {
        advance()
        positions.deleted.nonEmpty || live != null
      }

      override def next(): InternalRow = {
        if (!hasNext) {
          throw new NoSuchElementException
        }
        if (positions.deleted.nonEmpty) {
          val (key, position) = positions.deleted.dequeue()
          row(UTF8String.fromString(key), position, None)
        } else {
          val merged = live
          live = null
          row(merged.getUTF8String(keyOrdinal), livePosition, Some(merged))
        }
      }
    }
  }
}

/**
 * Counts the positions of the rows of a base file as the file group reader returns or deletes them, as
 * `HoodieIndexUtils` counts them for the records it reads, and keeps the base rows it deletes. The reader returns
 * the rows of the base file in order, before the records only the log files hold, and tells this callback of a
 * deleted row before it returns the next one. A row deleted as a later copy of a key whose earlier row was deleted
 * comes without its key, and is counted only.
 */
private class BaseRowPositions extends BaseFileUpdateCallback[InternalRow] {
  private var nextPosition = 0L
  private var pastBaseFile = false
  val deleted: scala.collection.mutable.Queue[(String, Long)] = scala.collection.mutable.Queue.empty

  def next(): Long = if (pastBaseFile) {
    HoodieRecordLocation.INVALID_POSITION
  } else {
    nextPosition += 1
    nextPosition - 1
  }

  override def onUpdate(recordKey: String, previousRecord: BufferedRecord[InternalRow], mergedRecord: BufferedRecord[InternalRow]): Unit = {}

  override def onInsert(recordKey: String, newRecord: BufferedRecord[InternalRow]): Unit = {
    pastBaseFile = true
  }

  override def onDelete(recordKey: String, previousRecord: BufferedRecord[InternalRow], hoodieOperation: HoodieOperation): Unit = {
    if (previousRecord != null) {
      deleted.enqueue((recordKey, next()))
    }
  }

  override def onDeletedDuplicate(): Unit = next()

  override def onFailure(recordKey: String): Unit = {}
}

/**
 * The rows of the base files of merged file slices with the log files of the slices merged into them, one row per
 * row of a base file, in the order of the file: its record key, the partition path, file id and base instant of its
 * slice, its position in the base file, the stored fields of the merged row and whether the row is live. A base row a
 * log file deletes is not live and has no stored values; a later copy of a key whose earlier row a log file deleted is
 * left out. The records only the log files hold are left out.
 */
case class MergedFileSliceScan(output: Seq[Attribute], @transient slices: MergedFileSlices) extends LeafNode {

  override def producedAttributes: org.apache.spark.sql.catalyst.expressions.AttributeSet =
    org.apache.spark.sql.catalyst.expressions.AttributeSet(output)

  override def computeStats(): Statistics =
    Statistics(sizeInBytes = BigInt(math.max(1L, slices.slices.map(_.getTotalFileSize).sum)))

  override def simpleString(maxFields: Int): String = s"MergedFileSliceScan ${slices.slices.length} file slices"
}

object MergedFileSliceScan extends SparkAdapterSupport {

  /**
   * The rows of `slices`, with columns of the given names: record key, partition path, file id, base instant,
   * position, a column per stored field, and whether the row is live.
   */
  def scan(spark: SparkSession, slices: MergedFileSlices, columns: Seq[String]): DataFrame = {
    val types = Seq(StringType, StringType, StringType, StringType, LongType) ++ slices.storedTypes :+ BooleanType
    require(columns.length == types.length, s"${types.length} columns are named by ${columns.length} names")
    val output = columns.zip(types).map { case (name, dataType) => AttributeReference(name, dataType, nullable = true)() }
    MergedFileSliceScanStrategy.register(spark)
    sparkAdapter.getUnsafeUtils.createDataFrameFrom(spark, MergedFileSliceScan(output, slices))
  }
}

/** Plans a [[MergedFileSliceScan]] as a [[MergedFileSliceScanExec]]. */
object MergedFileSliceScanStrategy extends SparkStrategy {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case scan: MergedFileSliceScan => MergedFileSliceScanExec(scan.output, scan.slices) :: Nil
    case _ => Nil
  }

  /** Makes the planner of the session plan merged file slice scans. */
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
 * Reads the rows of [[MergedFileSliceScan]], one Spark partition per file slice, through the file group reader of
 * the engine's reader context.
 */
case class MergedFileSliceScanExec(output: Seq[Attribute], @transient slices: MergedFileSlices) extends LeafExecNode {

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override def producedAttributes: org.apache.spark.sql.catalyst.expressions.AttributeSet =
    org.apache.spark.sql.catalyst.expressions.AttributeSet(output)

  override def simpleString(maxFields: Int): String = s"MergedFileSliceScan ${slices.slices.length} file slices"

  override protected def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val reads = slices.copy(slices = Seq.empty)
    val types = output.map(_.dataType).toArray
    sparkContext.parallelize(slices.slices, math.max(1, slices.slices.length)).mapPartitionsInternal { sliceIter =>
      val toUnsafe = UnsafeProjection.create(types)
      sliceIter.flatMap(slice => reads.read(slice, toUnsafe)).map { row =>
        numOutputRows += 1
        row
      }
    }
  }
}
