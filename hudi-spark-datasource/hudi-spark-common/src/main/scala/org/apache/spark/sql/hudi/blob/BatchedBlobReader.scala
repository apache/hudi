/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.sql.hudi.blob

import org.apache.hudi.HoodieSparkUtils.sparkAdapter
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaType}
import org.apache.hudi.common.util.HoodieStorageUtils
import org.apache.hudi.io.SeekableDataInputStream
import org.apache.hudi.storage.{HoodieStorage, StorageConfiguration, StoragePath}
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration

import org.apache.hadoop.conf.Configuration
import org.apache.spark.SparkContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Dataset, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{GenericRowWithSchema, SpecificInternalRow}
import org.apache.spark.sql.types.{BinaryType, BlobType, DataType, StructField, StructType}
import org.apache.spark.util.SerializableConfiguration
import org.slf4j.LoggerFactory

import java.io.InputStream

import scala.collection.mutable.ArrayBuffer

/**
 * Batched byte range reader that optimizes I/O by combining consecutive reads for out-of-line data.
 *
 * This reader analyzes sequences of read requests within a partition and merges
 * consecutive or nearby reads into single I/O operations. This significantly reduces
 * the number of seeks and reads when processing sorted data.
 *
 * <h3>Schema Requirement:</h3>
 * The blob column must match the schema defined in {@link HoodieSchema.Blob}:
 * <pre>
 * struct {
 *   type: string                   // "inline" or "out_of_line"
 *   data: binary (nullable)       // inline data (null for out_of_line)
 *   reference: struct (nullable) { // file reference (null for inline)
 *     external_path: string
 *     offset: long
 *     length: long
 *     managed: boolean
 *   }
 * }
 * </pre>
 *
 * <h3>Key Features:</h3>
 * <ul>
 *   <li>Batches consecutive reads from the same file</li>
 *   <li>Configurable gap threshold for merging nearby reads</li>
 *   <li>Lookahead buffer to identify batch opportunities</li>
 *   <li>Preserves input row order in output</li>
 * </ul>
 *
 * <h3>Usage Example:</h3>
 * {{{
 * import org.apache.hudi.udf.BatchedByteRangeReader
 * import org.apache.spark.sql.functions._
 * // Read a table with a blob column (e.g. image_data)
 * val df = spark.read.format("hudi").load("/my_path").select("image_data", "record_id")
 *
 * // Read with batching (best when data is sorted by external_path, offset)
 * val result = BatchedByteRangeReader.readBatched(df, structColName = "file_info")
 *
 * // Result has: image_data, record_id, data
 * result.show()
 * }}}
 *
 * <h3>Performance Tips:</h3>
 * <ul>
 *   <li>Sort input by (blob.reference.external_path, blob.reference.offset) for maximum batching effectiveness</li>
 *   <li>Increase lookaheadSize for better batch detection (at cost of memory)</li>
 *   <li>Tune maxGapBytes based on your data access patterns</li>
 * </ul>
 *
 * @param resolveStorage Supplies the HoodieStorage for a blob reference. A HoodieStorage is bound
 *                       to the filesystem of the path it is built with, and a reference is only
 *                       known once its row arrives, so this is called per read rather than once.
 * @param maxGapBytes    Maximum gap between ranges to consider for batching (default: 4KB)
 * @param lookaheadRows  Number of rows to buffer for batch detection (default: 50)
 * @param tableBasePath  Base path of the Hudi table the blob column was read from, if known. A table of
 *                       blob layout version 1 resolves scheme-less references against it; see
 *                       [[BatchedBlobReader.resolveReferencePath]].
 * @param tableLayoutVersion Blob layout version of that table; None or "unknown" opens scheme-less references as written.
 */
class BatchedBlobReader(
                         resolveStorage: StoragePath => HoodieStorage,
                         maxGapBytes: Int = 4096,
                         lookaheadRows: Int = 50,
                         tableBasePath: Option[String] = None,
                         tableLayoutVersion: Option[String] = None) {

  /** The constructor without a table: every reference opens as written, or as its URI says. */
  def this(resolveStorage: StoragePath => HoodieStorage, maxGapBytes: Int, lookaheadRows: Int) =
    this(resolveStorage, maxGapBytes, lookaheadRows, None, None)

  private val logger = LoggerFactory.getLogger(classOf[BatchedBlobReader])

  /**
   * Process a partition iterator, batching consecutive reads.
   *
   * This method consumes the input iterator and produces an output iterator
   * with each row containing the original data plus a "data" column with the
   * bytes read from the file.
   *
   * @param rows         Iterator of input rows with struct column
   * @param structColIdx Index of the struct column in the row
   * @param outputSchema Schema for output rows
   * @param accessor     Type class for accessing row fields
   * @param builder      Type class for building output rows
   * @tparam R           Row type (Row or InternalRow)
   * @return Iterator of output rows with data column added
   */
  def processPartition[R](
      rows: Iterator[R],
      structColIdx: Int,
      outputSchema: StructType)
      (implicit accessor: RowAccessor[R], builder: RowBuilder[R]): Iterator[R] = {

    // Create buffered iterator for lookahead
    val bufferedRows = rows.buffered

    // Result buffer to maintain order
    val resultIterator = new Iterator[R] {
      private var currentBatch: Iterator[R] = Iterator.empty
      private var rowIndex = 0L

      override def hasNext: Boolean = {
        if (currentBatch.hasNext) {
          true
        } else if (bufferedRows.hasNext) {
          // Process next batch
          currentBatch = processNextBatch()
          currentBatch.hasNext
        } else {
          false
        }
      }

      override def next(): R = {
        if (!hasNext) {
          throw new NoSuchElementException("No more rows")
        }
        currentBatch.next()
      }

      /**
       * Collect and process the next batch of rows.
       */
      private def processNextBatch(): Iterator[R] = {
        // Collect up to lookaheadSize rows with their original indices
        val batch = collectBatch()

        if (batch.isEmpty) {
          Iterator.empty
        } else {
          // Partition the batch into three groups
          val (inlineRows, outOfLineRows) = batch.partition(_.inlineBytes.isDefined)
          val (wholeFileRows, rangeRows) = outOfLineRows.partition(_.length < 0)

          // Case 1: Inline — return bytes directly without I/O
          val inlineResults = inlineRows.map { ri =>
            RowResult(builder.buildRow(ri.originalRow, ri.inlineBytes.get, outputSchema), ri.index)
          }

          // Case 2: Whole-file reads
          val wholeFileResults = wholeFileRows.map(readWholeFile(_, outputSchema))

          // Case 3: Regular range reads — merge consecutive ranges and batch
          val mergedRanges = identifyConsecutiveRanges(rangeRows)
          val rangeResults = mergedRanges.flatMap(readAndSplitRange(_, outputSchema))

          // Sort by original index to preserve input order
          (inlineResults ++ wholeFileResults ++ rangeResults).sortBy(_.index).map(_.row).iterator
        }
      }

      /**
       * Collect up to lookaheadSize rows from the input iterator.
       */
      private def collectBatch(): Seq[RowInfo[R]] = {
        val batch = ArrayBuffer[RowInfo[R]]()
        var collected = 0

        while (bufferedRows.hasNext && collected < lookaheadRows) {
          // Spark's upstream InternalRow iterator can reuse a single buffer
          // across next() calls; without copying, every buffered RowInfo
          // aliases the last emitted row — non-blob columns (id, etc.) would
          // collapse to the tail value by the time we emit the batch
          val row = accessor.copy(bufferedRows.next())
          // Handle null struct column (null blob)
          if (accessor.isNullAt(row, structColIdx)) {
            batch += RowInfo[R](
              originalRow = row,
              filePath = "",
              offset = -1,
              length = -1,
              index = rowIndex,
              inlineBytes = Some(null)
            )
            rowIndex += 1
            collected += 1
          } else {
            val blobStruct = accessor.getStruct(row, structColIdx, HoodieSchema.Blob.getFieldCount)
            // Dispatch based on storage_type (field 0)
            val storageType = accessor.getString(blobStruct, 0)
            if (storageType == HoodieSchema.Blob.INLINE) {
              // INLINE + CONTENT: inline_data is populated; return bytes directly (1-hop).
              // INLINE + DESCRIPTOR: inline_data is null and the scan synthesized a
              // reference pointing into the backing file's storage layout. We refuse to
              // materialize bytes here — DESCRIPTOR is a metadata-only mode for INLINE
              // rows, and the synthesized reference is an internal pointer, not
              // user-facing storage info. Callers must switch to CONTENT mode or stop
              // using read_blob() on INLINE columns under DESCRIPTOR.
              if (!accessor.isNullAt(blobStruct, 1)) {
                val bytes = accessor.getBytes(blobStruct, 1)
                batch += RowInfo[R](
                  originalRow = row,
                  filePath = "",
                  offset = -1,
                  length = -1,
                  index = rowIndex,
                  inlineBytes = Some(bytes)
                )
              } else {
                throw new IllegalStateException(
                  s"read_blob() cannot materialize bytes for an INLINE blob under " +
                    s"DESCRIPTOR mode. Under hoodie.read.blob.inline.mode=DESCRIPTOR, " +
                    s"INLINE blobs are returned as metadata-only (inline_data=NULL, " +
                    s"synthesized reference). To read bytes, set " +
                    s"hoodie.read.blob.inline.mode=CONTENT")
              }
            } else if (storageType  == HoodieSchema.Blob.OUT_OF_LINE) {
              // Case 2 or 3: Out-of-line — get reference struct (field 2)
              require(!accessor.isNullAt(blobStruct, 2), s"Out-of-line blob at row $rowIndex must set reference")
              val referenceStruct = accessor.getStruct(blobStruct, 2, HoodieSchema.Blob.getReferenceFieldCount)
              val externalPath = accessor.getString(referenceStruct, 0)
              require(externalPath != null && externalPath.nonEmpty, s"Blob reference must have non-empty external_path at row $rowIndex")
              // Resolve before grouping so rows of one object merge on the same (resolved) path
              val managed = !accessor.isNullAt(referenceStruct, 3) && accessor.getBoolean(referenceStruct, 3)
              val filePath = BatchedBlobReader.resolveReferencePath(externalPath, managed, tableBasePath, tableLayoutVersion)
              val offsetIsNull = accessor.isNullAt(referenceStruct, 1)
              val lengthIsNull = accessor.isNullAt(referenceStruct, 2)
              if (offsetIsNull && lengthIsNull) {
                // Case 2: Whole-file read — no offset/length specified; sentinel length = -1
                batch += RowInfo[R](
                  originalRow = row,
                  filePath = filePath,
                  offset = 0,
                  length = -1,
                  index = rowIndex
                )
              } else if (offsetIsNull || lengthIsNull) {
                throw new IllegalArgumentException(s"Blob reference for '$filePath' must set both offset and length, or neither")
              } else {
                // Case 3: Regular range read
                val offset = accessor.getLong(referenceStruct, 1)
                val length = accessor.getLong(referenceStruct, 2)
                require(offset >= 0, s"Blob offset must be non-negative for '$filePath': $offset")
                require(length >= 0, s"Blob length must be non-negative for '$filePath': $length")
                batch += RowInfo[R](
                  originalRow = row,
                  filePath = filePath,
                  offset = offset,
                  length = length,
                  index = rowIndex
                )
              }
            } else {
              throw new IllegalArgumentException(s"Unsupported blob storage_type at row $rowIndex: $storageType")
            }
            rowIndex += 1
            collected += 1
          }
        }
        batch.toSeq
      }
    }

    resultIterator
  }

  /**
   * Identify consecutive ranges that can be batched together.
   *
   * This method groups rows by file path, sorts them by (offset, length), and merges
   * ranges that are adjacent or within maxGapBytes of each other. Rows carrying the identical
   * descriptor (same file path, offset and length) share one read. Overlapping ranges throw,
   * because a blob is a distinct entity and two blobs never share bytes.
   *
   * @param rows Sequence of row information
   * @return Sequence of merged ranges
   */
  private[blob] def identifyConsecutiveRanges[R](rows: Seq[RowInfo[R]]): Seq[MergedRange[R]] = {
    // Group by file path
    val byFile = rows.groupBy(_.filePath)

    val allRanges = ArrayBuffer[MergedRange[R]]()

    byFile.foreach { case (filePath, fileRows) =>
      // Sort by offset, then by length, so rows carrying the identical descriptor are adjacent
      val sorted = fileRows.sortBy(r => (r.offset, r.length))

      // Merge consecutive ranges
      val merged = mergeRanges(sorted, maxGapBytes)
      allRanges ++= merged
    }

    allRanges.toSeq
  }

  /**
   * Merge consecutive ranges within the gap threshold.
   *
   * Rows are grouped by file and sorted by (offset, length) before they reach this method.
   * Adjacent ranges and ranges within the gap threshold are merged into a single read, and rows
   * carrying the identical descriptor (same file path, offset and length) share one read: that
   * is one blob referenced by more than one row. Overlapping ranges throw, because a blob is a
   * distinct entity and two blobs never share bytes.
   *
   * @param rows   Rows from the same file, sorted by (offset, length)
   * @param maxGap Maximum gap to consider for merging
   * @return Sequence of merged ranges
   */
  private[blob] def mergeRanges[R](rows: Seq[RowInfo[R]], maxGap: Int): Seq[MergedRange[R]] = {

    val result = ArrayBuffer[MergedRange[R]]()
    var currentFilePath: String = null
    var currentStartOffset: Long = 0L
    var currentEndOffset: Long = 0L
    var currentRows: ArrayBuffer[RowInfo[R]] = null

    rows.foreach { row =>
      if (currentRows == null) {
        // Start first range
        currentFilePath = row.filePath
        currentStartOffset = row.offset
        currentEndOffset = row.offset + row.length
        currentRows = ArrayBuffer(row)
      } else if (row.offset == currentRows.last.offset && row.length == currentRows.last.length) {
        // Same descriptor as the previous row: one blob referenced by more than one row (join
        // fan-out, duplicate records). It is served from the current read and the range does
        // not grow.
        currentRows += row
      } else {
        val gap = row.offset - currentEndOffset
        // A blob is a distinct entity, so two blobs never share bytes. Rows are sorted by
        // (offset, length) and identical descriptors were handled above, so a start inside the
        // current range means two different blobs overlap, which indicates corruption.
        if (row.offset < currentEndOffset) {
          throw new IllegalArgumentException(
            s"Overlapping blob ranges detected: previous range [${currentStartOffset}, ${currentEndOffset}) and current row [${row.offset}, ${row.offset + row.length}) in file ${row.filePath}"
          )
        }
        if (gap >= 0 && gap <= maxGap) {
          // Merge into current range
          currentEndOffset = math.max(currentEndOffset, row.offset + row.length)
          currentRows += row
        } else {
          // Save current range and start new one
          result += MergedRange[R](
            filePath = currentFilePath,
            startOffset = currentStartOffset,
            endOffset = currentEndOffset,
            rows = currentRows.toSeq
          )
          currentFilePath = row.filePath
          currentStartOffset = row.offset
          currentEndOffset = row.offset + row.length
          currentRows = ArrayBuffer(row)
        }
      }
    }

    // Add final range
    if (currentRows != null) {
      result += MergedRange[R](
        filePath = currentFilePath,
        startOffset = currentStartOffset,
        endOffset = currentEndOffset,
        rows = currentRows.toSeq
      )
    }

    result.toSeq
  }

  /**
   * Read an entire file and return it as a single row result.
   *
   * Used for whole-file out-of-line blobs where no offset or length is specified.
   *
   * @param rowInfo      Row information with the file path
   * @param outputSchema Schema for output rows
   * @param builder      Type class for building output rows
   * @tparam R           Row type (Row or InternalRow)
   * @return Sequence containing a single row result
   */
  private def readWholeFile[R](
      rowInfo: RowInfo[R],
      outputSchema: StructType)
      (implicit builder: RowBuilder[R]): RowResult[R] = {

    var storage: HoodieStorage = null
    var inputStream: InputStream = null
    try {
      val path = new StoragePath(rowInfo.filePath)
      storage = resolveStorage(path)
      inputStream = storage.open(path)
      val buffer = inputStream.readAllBytes()

      logger.debug(s"Read entire file ${rowInfo.filePath} (${buffer.length} bytes)")

      RowResult(builder.buildRow(rowInfo.originalRow, buffer, outputSchema), rowInfo.index)
    } finally {
      if (inputStream != null) {
        try {
          inputStream.close()
        } catch {
          case e: Exception =>
            logger.warn(s"Error closing stream for ${rowInfo.filePath}", e)
        }
      }
      closeStorage(storage, rowInfo.filePath)
    }
  }

  /**
   * Read a merged range and split it back into individual row results.
   *
   * This method performs a single I/O operation to read the entire merged
   * range, then splits the buffer into individual results for each original
   * row.
   *
   * @param range        The merged range to read
   * @param outputSchema Schema for output rows
   * @param builder      Type class for building output rows
   * @tparam R           Row type (Row or InternalRow)
   * @return Sequence of row results with original indices
   */
  private def readAndSplitRange[R](
      range: MergedRange[R],
      outputSchema: StructType)
      (implicit builder: RowBuilder[R]): Seq[RowResult[R]] = {

    var storage: HoodieStorage = null
    var inputStream: SeekableDataInputStream = null
    try {
      // Get or open file handle
      val path = new StoragePath(range.filePath)
      storage = resolveStorage(path)
      inputStream = storage.openSeekable(path, false)

      // Seek to start offset
      inputStream.seek(range.startOffset)

      // Read the entire merged range
      val totalLengthLong = range.endOffset - range.startOffset
      require(totalLengthLong >= 0 && totalLengthLong <= Int.MaxValue, s"Range too large: $totalLengthLong bytes exceeds Int.MaxValue")
      val totalLength = totalLengthLong.toInt
      val buffer = new Array[Byte](totalLength)
      inputStream.readFully(buffer, 0, totalLength)

      logger.debug(
        s"Read ${totalLength} bytes from ${range.filePath} at offset ${range.startOffset} " +
        s"for ${range.rows.length} rows"
      )

      // Split buffer into individual results
      range.rows.map { rowInfo =>
        val relativeOffset = (rowInfo.offset - range.startOffset).toInt
        val data = buffer.slice(relativeOffset, relativeOffset + rowInfo.length.toInt)

        // Build output row using type class
        val outputRow = builder.buildRow(rowInfo.originalRow, data, outputSchema)

        RowResult[R](
          row = outputRow,
          index = rowInfo.index
        )
      }

    } catch {
      case e: Exception =>
        logger.error(
          s"Failed to read range from ${range.filePath} " +
          s"at offset ${range.startOffset}, length ${range.endOffset - range.startOffset}",
          e
        )
        throw e
    } finally {
      if (inputStream != null) {
        try {
          inputStream.close()
        } catch {
          case e: Exception =>
            logger.warn(s"Error closing input stream for ${range.filePath}", e)
        }
      }
      closeStorage(storage, range.filePath)
    }
  }

  /**
   * Storage is resolved per read, so the read that resolved it closes it. HoodieHadoopStorage
   * treats this as a no-op because it does not own the cached Hadoop filesystem, but another
   * hoodie.storage.class implementation may hold resources of its own.
   */
  private def closeStorage(storage: HoodieStorage, filePath: String): Unit = {
    if (storage != null) {
      try {
        storage.close()
      } catch {
        case e: Exception =>
          logger.warn(s"Error closing storage for $filePath", e)
      }
    }
  }
}

/**
 * Type class for accessing row fields.
 * Abstracts over Row and InternalRow API differences.
 *
 * @tparam R Row type (Row or InternalRow)
 */
private[blob] trait RowAccessor[R] {
  def getStruct(row: R, structColIdx: Int, numFields: Int): R
  def getString(struct: R, fieldIdx: Int): String
  def getLong(struct: R, fieldIdx: Int): Long
  def getBoolean(struct: R, fieldIdx: Int): Boolean
  def getBytes(row: R, fieldIdx: Int): Array[Byte]
  def isNullAt(row: R, fieldIdx: Int): Boolean
  // Return a deep copy safe to retain across iterator advances. Spark's child
  // InternalRow iterator may hand out a single mutated buffer, so batching
  // requires copying before stashing the row.
  def copy(row: R): R
}

/**
 * Type class for building output rows.
 * Abstracts over Row and InternalRow construction.
 *
 * @tparam R Row type (Row or InternalRow)
 */
private[blob] trait RowBuilder[R] {
  def buildRow(originalRow: R, data: Array[Byte], outputSchema: StructType): R
}

/**
 * Type class instances for Row.
 */
private[blob] object RowAccessor {
  implicit val rowAccessor: RowAccessor[Row] = new RowAccessor[Row] {
    override def getStruct(row: Row, structColIdx: Int, numFields: Int): Row = row.getStruct(structColIdx)
    override def getString(struct: Row, fieldIdx: Int): String = struct.getString(fieldIdx)
    override def getLong(struct: Row, fieldIdx: Int): Long = struct.getLong(fieldIdx)
    override def getBoolean(struct: Row, fieldIdx: Int): Boolean = struct.getBoolean(fieldIdx)
    override def getBytes(row: Row, fieldIdx: Int): Array[Byte] = row.getAs[Array[Byte]](fieldIdx)
    override def isNullAt(row: Row, fieldIdx: Int): Boolean = row.isNullAt(fieldIdx)
    override def copy(row: Row): Row = row
  }

  implicit val internalRowAccessor: RowAccessor[InternalRow] = new RowAccessor[InternalRow] {
    override def getStruct(row: InternalRow, structColIdx: Int, numFields: Int): InternalRow = row.getStruct(structColIdx, numFields)
    override def getString(struct: InternalRow, fieldIdx: Int): String = {
      val utf8String = struct.getUTF8String(fieldIdx)
      if (utf8String == null) null else utf8String.toString
    }
    override def getLong(struct: InternalRow, fieldIdx: Int): Long = struct.getLong(fieldIdx)
    override def getBoolean(struct: InternalRow, fieldIdx: Int): Boolean = struct.getBoolean(fieldIdx)
    override def getBytes(row: InternalRow, fieldIdx: Int): Array[Byte] = row.getBinary(fieldIdx)
    override def isNullAt(row: InternalRow, fieldIdx: Int): Boolean = row.isNullAt(fieldIdx)
    override def copy(row: InternalRow): InternalRow = row.copy()
  }
}

/**
 * Type class instances for Row builders.
 */
private[blob] object RowBuilder {
  implicit val rowBuilder: RowBuilder[Row] = new RowBuilder[Row] {
    override def buildRow(originalRow: Row, data: Array[Byte], outputSchema: StructType): Row = {
      val outputValues = new Array[Any](originalRow.length + 1)
      var i = 0
      while (i < originalRow.length) {
        outputValues(i) = originalRow.get(i)
        i += 1
      }
      outputValues(originalRow.length) = data
      new GenericRowWithSchema(outputValues, outputSchema)
    }
  }

  implicit val internalRowBuilder: RowBuilder[InternalRow] = new RowBuilder[InternalRow] {
    override def buildRow(originalRow: InternalRow, data: Array[Byte], outputSchema: StructType): InternalRow = {
      val outputRow = new SpecificInternalRow(outputSchema.fields.map(_.dataType))
      var i = 0
      while (i < originalRow.numFields) {
        if (originalRow.isNullAt(i)) {
          outputRow.setNullAt(i)
        } else {
          val dataType = outputSchema.fields(i).dataType
          // Copy field using generic get/update for compatibility
          outputRow.update(i, InternalRow.copyValue(originalRow.get(i, dataType)))
        }
        i += 1
      }
      // Set the data field (last position)
      outputRow.update(originalRow.numFields, data)
      outputRow
    }
  }
}

/**
 * Information about a single row to be read.
 *
 * @param originalRow Original input row
 * @param filePath    Path to the file
 * @param offset      Byte offset in file
 * @param length      Number of bytes to read
 * @param index       Original position in input (for ordering)
 * @tparam R          Row type (Row or InternalRow)
 */
private case class RowInfo[R](
    originalRow: R,
    filePath: String,
    offset: Long,
    length: Long,
    index: Long,
    inlineBytes: Option[Array[Byte]] = None)

/**
 * A merged range combining multiple consecutive reads.
 *
 * @param filePath    Path to the file
 * @param startOffset Start byte offset of merged range
 * @param endOffset   End byte offset of merged range (exclusive)
 * @param rows        Individual rows included in this range
 * @tparam R          Row type (Row or InternalRow)
 */
private case class MergedRange[R](
    filePath: String,
    startOffset: Long,
    endOffset: Long,
    rows: Seq[RowInfo[R]]) {
}

/**
 * Result row with its original index for ordering.
 *
 * @param row   Output row with data
 * @param index Original position in input
 * @tparam R    Row type (Row or InternalRow)
 */
private case class RowResult[R](
    row: R,
    index: Long)

/**
 * Companion object providing the main API for batched byte range reading.
 */
object BatchedBlobReader {

  val MAX_GAP_BYTES_CONF = "hoodie.blob.batching.max.gap.bytes"
  val LOOKAHEAD_SIZE_CONF = "hoodie.blob.batching.lookahead.size"

  /** Default maximum gap to consider for batching */
  val DEFAULT_MAX_GAP_BYTES = 4096

  /** Default lookahead buffer size */
  val DEFAULT_LOOKAHEAD_SIZE = 50

  val DATA_COL = "__temp__data"

  /**
   * Broadcasts the Hadoop configuration behind `storageConf` wrapped in Spark's
   * [[SerializableConfiguration]], which survives any `spark.serializer`. A broadcast
   * [[HadoopStorageConfiguration]] arrives on executors with a null configuration under Kryo
   * unless Hudi's Kryo registrator is configured, because its configuration is transient.
   */
  def broadcastStorageConf(sc: SparkContext,
                           storageConf: StorageConfiguration[_]): Broadcast[SerializableConfiguration] =
    sc.broadcast(new SerializableConfiguration(storageConf.unwrapAs(classOf[Configuration])))

  /** Rebuilds the storage configuration on an executor from [[broadcastStorageConf]]'s value. */
  def storageConfFrom(broadcastConf: Broadcast[SerializableConfiguration]): StorageConfiguration[_] =
    new HadoopStorageConfiguration(broadcastConf.value.value)

  /**
   * Resolves a blob reference's external_path to the path that is opened.
   *
   * A path with a URI scheme is opened as given. A scheme-less path depends on the blob layout version of
   * the table the reference belongs to:
   *  - None (a Hudi table without `hoodie.table.blob.layout.version`) or "unknown" (the table is not known
   *    here: a DataFrame not read from a Hudi table, a temporary view, a cached or checkpointed DataFrame, a
   *    stream): opened as written, as before blob layout versions existed;
   *  - "1": resolved against the table base path regardless of managed (cleaner ownership only). A leading
   *    slash is table-relative; use file:/... for a local absolute path. The base must be known and the
   *    resolved path must stay within it;
   *  - anything else ("mixed" tables, or an unsupported version): refused.
   *
   * @param externalPath  The reference's external_path
   * @param managed       Cleaner ownership; does not affect path resolution
   * @param tableBasePath Base path of the Hudi table the reference belongs to, if known
   * @param tableLayoutVersion Blob layout version of that table, "unknown", or "mixed"
   * @return The path to open
   * @throws IllegalArgumentException for a scheme-less path of a mixed or unsupported layout version, or of
   *                                  layout version 1 when it escapes the base or the base is unknown
   */
  def resolveReferencePath(externalPath: String, managed: Boolean, tableBasePath: Option[String],
                           tableLayoutVersion: Option[String]): String = {
    val uri = new StoragePath(externalPath).toUri
    if (uri.getScheme != null || tableLayoutVersion.isEmpty || tableLayoutVersion.contains("unknown")) {
      externalPath
    } else {
      require(tableLayoutVersion.contains("1"), s"Unsupported or ambiguous blob layout version: $tableLayoutVersion")
      tableBasePath match {
        case Some(base) =>
          val basePath = new StoragePath(base)
          val resolved = new StoragePath(basePath, externalPath.stripPrefix(StoragePath.SEPARATOR)).toString
          val baseString = basePath.toString
          val basePrefix = if (baseString.endsWith(StoragePath.SEPARATOR)) baseString else baseString + StoragePath.SEPARATOR
          if (!resolved.startsWith(basePrefix)) {
            throw new IllegalArgumentException(
              s"Blob reference '$externalPath' resolves to '$resolved', outside the table base path '$base'")
          }
          resolved
        case None =>
          throw new IllegalArgumentException(
            s"Blob reference '$externalPath' is relative to its table's base path, which is unknown here. read_blob() resolves it " +
              s"only when the blob column is read directly from a Hudi table (not from a cached or checkpointed DataFrame); " +
              s"BatchedBlobReader.readBatched takes the table base path as tableBasePath")
      }
    }
  }

  /** Legacy entry point retained for Java as well as Scala callers. */
  def resolveReferencePath(externalPath: String, managed: Boolean, tableBasePath: Option[String]): String =
    resolveReferencePath(externalPath, managed, tableBasePath, None)

  /**
   * Read byte ranges from a DataFrame with a Blob column.
   *
   * The struct column must contain the HoodieSchema.Blob structure:
   * - storage_type (String): "out_of_line" or "inline"
   * - bytes (Binary, nullable): inline blob data or null
   * - reference (Struct, nullable): out-of-line reference with external_path, offset, length, and managed fields
   * Returns a DataFrame with all original columns plus a "data" column containing byte arrays.
   *
   * For best performance, sort the input DataFrame by the struct fields (file_path, offset)
   * before calling this method.
   *
   * With neither `tableBasePath` nor `tableLayoutVersion` given, both are derived from a batch `df`'s plan as
   * SQL `read_blob()` derives them: a column read directly from a Hudi table of blob layout version 1 resolves
   * scheme-less references against that table's base path, and a column read from a Hudi table without a layout
   * version, or whose table is unknown (a DataFrame not read from a Hudi table, a temporary view, a cached or
   * checkpointed DataFrame), opens them as written. A streaming `df` is resolved once, before any micro-batch
   * exists, so its table is always unknown here, even when it streams from a Hudi table (SQL `read_blob()`
   * resolves each micro-batch); for such a stream from a layout version 1 table pass `tableBasePath` and
   * `tableLayoutVersion = Some("1")`. A column produced by tables of different layout versions refuses
   * scheme-less references. References with a URI scheme are read as given in every case. A caller that passes
   * either argument states the resolution itself (see [[resolveReferencePath]]).
   *
   * @param df             Input DataFrame with struct column
   * @param storageConf    Storage configuration for file access
   * @param maxGapBytes    Max gap to consider consecutive (default: 4096)
   * @param lookaheadSize  Rows to buffer for batching (default: 50)
   * @param columnName     Optional column name to resolve. If not provided, searches for column with hudi_blob=true metadata
   * @param keepTempColumn If true, keeps __temp__data column; if false (default), renames it to original column name
   * @param tableBasePath  Base path of the Hudi table `df` was read from, used to resolve scheme-less
   *                       references (see [[resolveReferencePath]])
   * @param tableLayoutVersion Blob layout version of that table; None opens scheme-less references as written
   * @return DataFrame with struct column + data column
   * @throws IllegalArgumentException if struct column is missing or has wrong schema
   */
  def readBatched(
      df: Dataset[Row],
      storageConf: StorageConfiguration[_],
      maxGapBytes: Int = DEFAULT_MAX_GAP_BYTES,
      lookaheadSize: Int = DEFAULT_LOOKAHEAD_SIZE,
      columnName: Option[String] = None,
      keepTempColumn: Boolean = false,
      tableBasePath: Option[String] = None,
      tableLayoutVersion: Option[String] = None): Dataset[Row] = {

    require(maxGapBytes >= 0, "maxGapBytes must be non-negative")
    require(lookaheadSize > 0, "lookaheadSize must be positive")

    val spark = df.sparkSession

    // Get struct column index - use provided column name or fallback to metadata search
    val (structColIdx, structColName) = columnName match {
      case Some(name) =>
        // Use provided column name directly
        val idx = df.schema.fieldIndex(name)
        (idx, name)
      case None =>
        // Fallback to metadata-based inference
        getBlobColumn(df.schema)
    }

    val structField = df.schema(structColIdx)
    require(isCompatibleBlobType(structField.dataType),
      s"Blob column '$structColName' must be compatible with BlobType (type, data, reference struct), found: ${structField.dataType}")

    // Without either argument, resolve as SQL read_blob() does, from the table that produces the column.
    val (resolvedBasePath, resolvedLayoutVersion) = if (tableBasePath.isEmpty && tableLayoutVersion.isEmpty && df.isStreaming) {
      // A streamed column's table is unknown here, and optimizing a streaming plan outside a running query fails.
      (None, Some("unknown"))
    } else if (tableBasePath.isEmpty && tableLayoutVersion.isEmpty) {
      val plan = df.queryExecution.optimizedPlan
      val blobAttr = plan.output(structColIdx)
      (BlobTableBasePath.resolve(plan, blobAttr), BlobTableBasePath.resolveLayoutVersion(plan, blobAttr))
    } else {
      (tableBasePath, tableLayoutVersion)
    }

    // Create output schema (input + data column)
    val outputSchema = df.schema.add(StructField(DATA_COL, BinaryType, nullable = true))

    val broadcastConf = broadcastStorageConf(spark.sparkContext, storageConf)

    // Apply mapPartitions
    val result = df.mapPartitions { partition =>
      // Create reader for this partition
      val partitionConf = storageConfFrom(broadcastConf)
      val reader = new BatchedBlobReader(
        HoodieStorageUtils.getStorage(_, partitionConf), maxGapBytes, lookaheadSize, resolvedBasePath, resolvedLayoutVersion)

      // Import implicit instances for Row
      import RowAccessor.rowAccessor
      import RowBuilder.rowBuilder

      // Process partition
      val iter = reader.processPartition[Row](partition, structColIdx, outputSchema)
      iter
    } (sparkAdapter.getCatalystExpressionUtils.getEncoder(outputSchema))

    if (keepTempColumn) {
      // Keep both columns for ReadBlobRule
      result
    } else {
      // Backwards compatible behavior: rename __temp__data to original column name
      result.drop(structColName).withColumnRenamed(DATA_COL, structColName)
    }
  }

  /** [[readBatched]] without table arguments, with every argument given: the signature before table arguments existed. */
  def readBatched(
      df: Dataset[Row],
      storageConf: StorageConfiguration[_],
      maxGapBytes: Int,
      lookaheadSize: Int,
      columnName: Option[String],
      keepTempColumn: Boolean): Dataset[Row] =
    readBatched(df, storageConf, maxGapBytes, lookaheadSize, columnName, keepTempColumn, None, None)

  /**
   * Process RDD[InternalRow] directly without DataFrame conversion.
   *
   * This method provides optimized processing for physical plan execution,
   * avoiding the overhead of RDD → DataFrame → RDD conversions.
   *
   * @param rdd           Input RDD of InternalRows
   * @param schema        Schema of the input RDD
   * @param storageConf   Storage configuration for file access
   * @param maxGapBytes   Max gap to consider consecutive (default: 4096)
   * @param lookaheadSize Rows to buffer for batching (default: 50)
   * @param columnName    Name of the blob column to read. A name shared by several columns is ambiguous (the
   *                      lookup picks one of them); callers that know the column's position use [[processRDDAtOrdinal]].
   * @param tableBasePath Base path of the Hudi table the rows were read from, used to resolve scheme-less
   *                      references (see [[resolveReferencePath]]); the rows carry no plan, so nothing is derived
   * @param tableLayoutVersion Blob layout version of that table; None opens scheme-less references as written
   * @return RDD with struct column + data column
   * @throws IllegalArgumentException if struct column is missing or has wrong schema
   */
  def processRDD(
      rdd: RDD[InternalRow],
      schema: StructType,
      broadcastConf: Broadcast[SerializableConfiguration],
      maxGapBytes: Int = DEFAULT_MAX_GAP_BYTES,
      lookaheadSize: Int = DEFAULT_LOOKAHEAD_SIZE,
      columnName: String,
      tableBasePath: Option[String] = None,
      tableLayoutVersion: Option[String] = None): RDD[InternalRow] = {

    processRDDAtOrdinal(rdd, schema, broadcastConf, maxGapBytes, lookaheadSize, schema.fieldIndex(columnName), tableBasePath, tableLayoutVersion)
  }

  /**
   * [[processRDD]] with a broadcast [[StorageConfiguration]] and every argument given: the signature before the
   * broadcast became a [[SerializableConfiguration]] ([[broadcastStorageConf]]). Every reference opens as written, or
   * as its URI says. Under Kryo the broadcast configuration reaches executors only with Hudi's Kryo registrator.
   */
  def processRDD(
      rdd: RDD[InternalRow],
      schema: StructType,
      broadcastConf: Broadcast[StorageConfiguration[_]],
      maxGapBytes: Int,
      lookaheadSize: Int,
      columnName: String): RDD[InternalRow] =
    processAtOrdinal(rdd, schema, () => broadcastConf.value, maxGapBytes, lookaheadSize, schema.fieldIndex(columnName), None, None)

  /**
   * Process RDD[InternalRow] directly, reading the blob column at a given position of `schema`.
   *
   * Unlike [[processRDD]], the column is identified by its ordinal rather than its name, so it is
   * unambiguous when several columns share a name (e.g. a join of two blob tables).
   *
   * @param rdd           Input RDD of InternalRows
   * @param schema        Schema of the input RDD
   * @param broadcastConf Broadcast storage configuration for file access
   * @param maxGapBytes   Max gap to consider consecutive (default: 4096)
   * @param lookaheadSize Rows to buffer for batching (default: 50)
   * @param structColIdx  Ordinal of the blob column in `schema`
   * @param tableBasePath Base path of the Hudi table the rows were read from, used to resolve scheme-less
   *                      references (see [[resolveReferencePath]]); the rows carry no plan, so nothing is derived
   * @param tableLayoutVersion Blob layout version of that table; None opens scheme-less references as written
   * @return RDD with struct column + data column
   * @throws IllegalArgumentException if the ordinal is out of range or the column has the wrong schema
   */
  def processRDDAtOrdinal(
      rdd: RDD[InternalRow],
      schema: StructType,
      broadcastConf: Broadcast[SerializableConfiguration],
      maxGapBytes: Int = DEFAULT_MAX_GAP_BYTES,
      lookaheadSize: Int = DEFAULT_LOOKAHEAD_SIZE,
      structColIdx: Int,
      tableBasePath: Option[String] = None,
      tableLayoutVersion: Option[String] = None): RDD[InternalRow] =
    processAtOrdinal(rdd, schema, () => storageConfFrom(broadcastConf), maxGapBytes, lookaheadSize, structColIdx,
      tableBasePath, tableLayoutVersion)

  /** [[processRDDAtOrdinal]] with the storage configuration built on each executor by `storageConf`. */
  private def processAtOrdinal(
      rdd: RDD[InternalRow],
      schema: StructType,
      storageConf: () => StorageConfiguration[_],
      maxGapBytes: Int,
      lookaheadSize: Int,
      structColIdx: Int,
      tableBasePath: Option[String],
      tableLayoutVersion: Option[String]): RDD[InternalRow] = {

    require(maxGapBytes >= 0, "maxGapBytes must be non-negative")
    require(lookaheadSize > 0, "lookaheadSize must be positive")
    require(structColIdx >= 0 && structColIdx < schema.length,
      s"Blob column ordinal $structColIdx is out of range for schema with ${schema.length} fields")

    val structField = schema(structColIdx)
    require(isCompatibleBlobType(structField.dataType),
      s"Blob column '${structField.name}' must be compatible with BlobType (type, data, reference struct), found: ${structField.dataType}")

    // Create output schema (input + __temp__data column)
    val outputSchema = schema.add(StructField(DATA_COL, BinaryType, nullable = true))

    // Process partitions using InternalRow type classes
    rdd.mapPartitions { partition =>
      val partitionConf = storageConf()
      val reader = new BatchedBlobReader(
        HoodieStorageUtils.getStorage(_, partitionConf), maxGapBytes, lookaheadSize, tableBasePath, tableLayoutVersion)

      // Import implicit instances for InternalRow
      import RowAccessor.internalRowAccessor
      import RowBuilder.internalRowBuilder

      val iter = reader.processPartition[InternalRow](partition, structColIdx, outputSchema)
      iter
    }
  }

  /**
   * Find the blob column by searching for metadata hudi_blob=true.
   *
   * This is a fallback method used when no explicit column name is provided.
   * Searches through all fields in the schema to find the first field
   * that has metadata with key "hudi_blob" set to boolean true.
   *
   * @param structType The schema to search
   * @return The index of the blob column and the name of the column
   * @throws IllegalArgumentException if no blob column is found
   */
  private def getBlobColumn(structType: StructType): (Int, String) = {
    // Find field with metadata key hudi_blob=true
    val blobFieldIndex = structType.fields.zipWithIndex.find { case (field, _) =>
      field.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD) &&
        field.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD).equalsIgnoreCase(HoodieSchemaType.BLOB.name)
    }.map(fieldAndIndex => (fieldAndIndex._2, fieldAndIndex._1.name))

    blobFieldIndex.getOrElse {
      throw new IllegalArgumentException(
        s"No blob column found with metadata hudi_blob=true. " +
        s"Available columns: ${structType.fieldNames.mkString(", ")}"
      )
    }
  }

  // Validate that the struct column is compatible with BlobType
  private def isCompatibleBlobType(dt: DataType): Boolean = dt match {
    case struct: StructType => DataType.equalsIgnoreCaseAndNullability(struct, BlobType.dataType)
    case _ => false
  }
}
