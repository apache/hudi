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

package org.apache.hudi.cdc

import org.apache.hudi.{HoodieSchemaConversionUtils, HoodieTableSchema, SparkAdapterSupport, SparkFileFormatInternalRowReaderContext}
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.HoodieDataSourceHelper.AvroDeserializerSupport
import org.apache.hudi.cdc.CDCFileGroupIterator.{CDC_OPERATION_DELETE, CDC_OPERATION_INSERT, CDC_OPERATION_UPDATE}
import org.apache.hudi.common.config.{HoodieCommonConfig, HoodieMemoryConfig, HoodieMetadataConfig, HoodieReaderConfig, TypedProperties}
import org.apache.hudi.common.config.HoodieCommonConfig.{DISK_MAP_BITCASK_COMPRESSION_ENABLED, SPILLABLE_DISK_MAP_TYPE}
import org.apache.hudi.common.config.HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{FileSlice, HoodieLogFile, HoodieRecord, HoodieRecordMerger}
import org.apache.hudi.common.model.HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaUtils}
import org.apache.hudi.common.schema.internal.InternalSchema
import org.apache.hudi.common.serialization.DefaultSerializer
import org.apache.hudi.common.table.{HoodieTableMetaClient, PartialUpdateMode}
import org.apache.hudi.common.table.cdc.{HoodieCDCFileSplit, HoodieCDCUtils}
import org.apache.hudi.common.table.cdc.HoodieCDCInferenceCase._
import org.apache.hudi.common.table.cdc.HoodieCDCOperation._
import org.apache.hudi.common.table.cdc.HoodieCDCSupplementalLoggingMode._
import org.apache.hudi.common.table.log.{HoodieCDCEngineRecordAccessor, HoodieCDCInlineLogRecordIterator, HoodieCDCLogRecord, HoodieCDCLogRecordIterator, HoodieCDCNativeLogRecordIterator, HoodieMergedLogRecordReader}
import org.apache.hudi.common.table.read.{BufferedRecord, BufferedRecordMerger, BufferedRecordMergerFactory, BufferedRecords, FileGroupReaderSchemaHandler, HoodieFileGroupReader, HoodieReadStats, IteratorMode, TableState, UpdateProcessor}
import org.apache.hudi.common.table.read.buffer.KeyBasedFileGroupRecordBuffer
import org.apache.hudi.common.util.{DefaultSizeEstimator, HoodieRecordUtils, HoodieStorageUtils, Option, ValidationUtils}
import org.apache.hudi.common.util.collection.{ClosableIterator, ExternalSpillableMap}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.data.CloseableIteratorListener
import org.apache.hudi.io.util.FileIOUtils
import org.apache.hudi.storage.{StorageConfiguration, StoragePath}

import org.apache.avro.generic.GenericRecord
import org.apache.hadoop.conf.Configuration
import org.apache.parquet.avro.HoodieAvroParquetSchemaConverter.getAvroSchemaConverter
import org.apache.spark.Partition
import org.apache.spark.sql.HoodieCatalystExpressionUtils.generateUnsafeProjection
import org.apache.spark.sql.HoodieInternalRowUtils
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Projection
import org.apache.spark.sql.execution.datasources.SparkColumnarFileReader
import org.apache.spark.sql.types.StructType
import org.apache.spark.unsafe.types.UTF8String

import java.io.Closeable
import java.util
import java.util.{Collections, Locale}
import java.util.function.UnaryOperator
import java.util.stream.Collectors

import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * The split that will be processed by spark task.
 * The [[changes]] should be sorted first.
 */
case class HoodieCDCFileGroupSplit(changes: Array[HoodieCDCFileSplit])

class CDCFileGroupIterator(split: HoodieCDCFileGroupSplit,
                           tableState: TableState,
                           conf: StorageConfiguration[Configuration],
                           baseFileReader: SparkColumnarFileReader,
                           originTableSchema: HoodieTableSchema,
                           cdcSchema: StructType,
                           requiredCdcSchema: StructType,
                           props: TypedProperties)
  extends Iterator[InternalRow]
  with SparkAdapterSupport with AvroDeserializerSupport with Closeable {

  @deprecated("Use the constructor that takes a TableState", "1.3.0")
  def this(split: HoodieCDCFileGroupSplit,
           metaClient: HoodieTableMetaClient,
           conf: StorageConfiguration[Configuration],
           baseFileReader: SparkColumnarFileReader,
           originTableSchema: HoodieTableSchema,
           cdcSchema: StructType,
           requiredCdcSchema: StructType,
           props: TypedProperties) = {
    this(split, TableState.fromMetaClient(metaClient), conf, baseFileReader, originTableSchema, cdcSchema,
      requiredCdcSchema, props)
  }

  private lazy val readerContext = {
    val bufferedReaderContext = new SparkFileFormatInternalRowReaderContext(baseFileReader,
      Seq.empty, Seq.empty, conf, tableState.getTableConfig)
    bufferedReaderContext.initRecordMerger(readerProperties)
    bufferedReaderContext
  }

  private lazy val orderingFieldNames = HoodieRecordUtils.getOrderingFieldNames(readerContext.getMergeMode, tableState.getTableConfig)
  private lazy val payloadClass: Option[String] = if (recordMerger.getMergingStrategy == PAYLOAD_BASED_MERGE_STRATEGY_UUID) {
    Option.of(tableState.getTableConfig.getPayloadClass)
  } else {
    Option.empty.asInstanceOf[Option[String]]
  }
  private lazy val partialUpdateModeOpt: Option[PartialUpdateMode] = tableState.getTableConfig.getPartialUpdateMode
  private var isPartialMergeEnabled = false
  private var bufferedRecordMerger = getBufferedRecordMerger
  private def getBufferedRecordMerger: BufferedRecordMerger[InternalRow] = BufferedRecordMergerFactory.create(readerContext,
    readerContext.getMergeMode, isPartialMergeEnabled, Option.of(recordMerger),
    payloadClass, schema, props, partialUpdateModeOpt)

  private lazy val storage = HoodieStorageUtils.getStorage(tableState.getBasePath, conf)

  private lazy val basePath = tableState.getBasePath

  private lazy val readerProperties: TypedProperties = {
    val configuration = conf.unwrapAs(classOf[Configuration])
    val readerProps = TypedProperties.copy(props)
    readerProps.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key,
      configuration.getInt(HoodieMemoryConfig.MAX_DFS_STREAM_BUFFER_SIZE.key(),
        HoodieMemoryConfig.DEFAULT_MR_MAX_DFS_STREAM_BUFFER_SIZE).toString)
    readerProps.setProperty(SPILLABLE_MAP_BASE_PATH.key,
      configuration.get(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key,
        FileIOUtils.getDefaultSpillableMapBasePath))
    readerProps.setProperty(SPILLABLE_DISK_MAP_TYPE.key,
      configuration.get(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key,
        HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.defaultValue.toString))
    readerProps.setProperty(DISK_MAP_BITCASK_COMPRESSION_ENABLED.key,
      configuration.getBoolean(HoodieCommonConfig.DISK_MAP_BITCASK_COMPRESSION_ENABLED.key(),
        HoodieCommonConfig.DISK_MAP_BITCASK_COMPRESSION_ENABLED.defaultValue()).toString)
    readerProps
  }

  private lazy val recordMerger: HoodieRecordMerger = readerContext.getRecordMerger().get()

  protected override val schema: HoodieSchema = originTableSchema.schema

  protected override val structTypeSchema: StructType = originTableSchema.structTypeSchema

  private val cdcSupplementalLoggingMode = tableState.getTableConfig.cdcSupplementalLoggingMode

  private lazy val cdcHoodieSchema: HoodieSchema = HoodieCDCUtils.schemaBySupplementalLoggingMode(
    cdcSupplementalLoggingMode,
    HoodieSchemaUtils.removeMetadataFields(schema)
  )

  private lazy val cdcSparkSchema: StructType = HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(cdcHoodieSchema)

  private lazy val sparkPartitionedFileUtils = sparkAdapter.getSparkPartitionedFileUtils

  private lazy val tableSchemaOpt = if (schema != null) {
    val hadoopConf = storage.getConf.unwrapAs(classOf[Configuration])
    val parquetSchema = getAvroSchemaConverter(hadoopConf).convert(schema)
    org.apache.hudi.common.util.Option.of(parquetSchema)
  } else {
    org.apache.hudi.common.util.Option.empty[org.apache.parquet.schema.MessageType]()
  }

  private lazy val projection: Projection = generateUnsafeProjection(cdcSchema, requiredCdcSchema)

  // Iterator on cdc file
  private val cdcFileIter = split.changes.iterator

  // The instant that is currently being processed
  private var currentInstant: String = _

  // The change file that is currently being processed
  private var currentCDCFileSplit: HoodieCDCFileSplit = _

  /**
   * Two cases will use this to iterator the records:
   * 1) extract the change data from the base file directly, including 'BASE_FILE_INSERT', 'BASE_FILE_CONCAT' and 'BASE_FILE_DELETE'.
   * 2) when the type of cdc file is 'REPLACE_COMMIT',
   * use this to trace the records that are converted from the '[[beforeImageRecords]]
   */
  private var recordIter: Iterator[BufferedRecord[InternalRow]] = Iterator.empty

  /**
   * Only one case where it will be used is that extract the change data from log files for mor table.
   * At the time, 'logRecordIter' will work with [[beforeImageRecords]] that keep all the records of the previous file slice.
   */
  private var logRecordIter: Iterator[BufferedRecord[InternalRow]] = Iterator.empty
  private var keyBasedFileGroupRecordBuffer: Option[KeyBasedFileGroupRecordBuffer[InternalRow]] = Option.empty.asInstanceOf[Option[KeyBasedFileGroupRecordBuffer[InternalRow]]]

  /**
   * Only one case where it will be used is that extract the change data from cdc log files.
   */
  private var cdcRecordIterator: HoodieCDCLogRecordIterator[_] = HoodieCDCLogRecordIterator.empty()

  /**
   * The next record need to be returned when call next().
   */
  protected var recordToLoad: InternalRow = _

  private var nextRecordLoaded: Boolean = false

  /**
   * The list of files to which 'beforeImageRecords' belong.
   * Use it to determine if 'beforeImageRecords' contains all the required data that extract
   * the change data from the current cdc file.
   */
  private val beforeImageFiles: mutable.ArrayBuffer[String] = mutable.ArrayBuffer.empty

  /**
   * Keep the before-image data. There cases will use this:
   * 1) the cdc infer case is [[LOG_FILE]];
   * 2) the cdc infer case is [[AS_IS]] and [[cdcSupplementalLoggingMode]] is 'op_key'.
   */
  private val beforeImageRecords: mutable.Map[String, BufferedRecord[InternalRow]] = mutable.Map.empty

  /**
   * Keep the after-image data. Only one case will use this:
   * the cdc infer case is [[AS_IS]] and [[cdcSupplementalLoggingMode]] is [[OP_KEY_ONLY]] or [[DATA_BEFORE]].
   */
  private val afterImageRecords: util.Map[String, BufferedRecord[InternalRow]] = new ExternalSpillableMap[String, BufferedRecord[InternalRow]](
    props.getLong(HoodieWriteConfig.CDC_FILE_GROUP_ITERATOR_MEMORY_SPILL_BYTES.key(),
      HoodieWriteConfig.CDC_FILE_GROUP_ITERATOR_MEMORY_SPILL_BYTES.defaultValue()),
    props.getString(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key, FileIOUtils.getDefaultSpillableMapBasePath),
    new DefaultSizeEstimator[String],
    new DefaultSizeEstimator[BufferedRecord[InternalRow]],
    ExternalSpillableMap.DiskMapType.valueOf(props.getString(
      SPILLABLE_DISK_MAP_TYPE.key(), SPILLABLE_DISK_MAP_TYPE.defaultValue().toString)
      .toUpperCase(Locale.ROOT)),
    new DefaultSerializer[BufferedRecord[InternalRow]],
    props.getBoolean(DISK_MAP_BITCASK_COMPRESSION_ENABLED.key(), DISK_MAP_BITCASK_COMPRESSION_ENABLED.defaultValue()),
    getClass.getSimpleName)

  // Per-schema cache of the (image projection, json converter) used to build CDC before/after
  // images. Keyed by the record's schema id so schema evolution is handled correctly.
  private val cdcImageConverterMap: mutable.Map[Integer, (UnaryOperator[InternalRow], InternalRowToJsonStringConverter)] = mutable.Map.empty

  private lazy val cdcDataSparkSchema: StructType = HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(
    HoodieSchemaUtils.removeMetadataFields(schema))

  private lazy val nativeCdcParquetSchemaOpt = {
    val hadoopConf = storage.getConf.unwrapAs(classOf[Configuration])
    val parquetSchema = getAvroSchemaConverter(hadoopConf).convert(cdcHoodieSchema)
    org.apache.hudi.common.util.Option.of(parquetSchema)
  }

  private lazy val cdcImageConverter = new InternalRowToJsonStringConverter(cdcDataSparkSchema)

  private lazy val inlineCdcImageDeserializer = sparkAdapter.createAvroDeserializer(
    HoodieSchemaUtils.removeMetadataFields(schema), cdcDataSparkSchema)

  private def needLoadNextFile: Boolean = {
    !recordIter.hasNext &&
      !logRecordIter.hasNext &&
      !cdcRecordIterator.hasNext
  }

  @tailrec final def hasNextInternal: Boolean = {
    if (needLoadNextFile) {
      loadCdcFile()
    }
    if (currentCDCFileSplit == null) {
      false
    } else {
      currentCDCFileSplit.getCdcInferCase match {
        case BASE_FILE_INSERT | BASE_FILE_CONCAT | BASE_FILE_DELETE | REPLACE_COMMIT =>
          if (recordIter.hasNext && loadNext()) {
            true
          } else {
            hasNextInternal
          }
        case LOG_FILE =>
          if (logRecordIter.hasNext && loadNext()) {
            true
          } else {
            hasNextInternal
          }
        case AS_IS =>
          if (cdcRecordIterator.hasNext && loadNext()) {
            true
          } else {
            hasNextInternal
          }
      }
    }
  }

  override def hasNext: Boolean = {
    if (nextRecordLoaded) {
      true
    } else {
      hasNextInternal
    }
  }

  override final def next(): InternalRow = {
    nextRecordLoaded = false
    projection(recordToLoad)
  }

  def loadNext(): Boolean = {
    var loaded = false
    currentCDCFileSplit.getCdcInferCase match {
      case BASE_FILE_INSERT | BASE_FILE_CONCAT =>
        val originRecord = recordIter.next()
        recordToLoad.update(3, convertBufferedRecordToJsonString(originRecord))
        loaded = true
      case BASE_FILE_DELETE =>
        val originRecord = recordIter.next()
        recordToLoad.update(2, convertBufferedRecordToJsonString(originRecord))
        loaded = true
      case LOG_FILE =>
        loaded = loadNextLogRecord()
      case AS_IS =>
        loadNextCdcRecord()
        loaded = true
      case REPLACE_COMMIT =>
        val originRecord = recordIter.next()
        recordToLoad.update(2, convertBufferedRecordToJsonString(originRecord))
        loaded = true
    }
    nextRecordLoaded = loaded
    loaded
  }

  /**
   * Load the next log record, and judge how to convert it to cdc format.
   */
  private def loadNextLogRecord(): Boolean = {
    var loaded = false
    val logRecord = logRecordIter.next()
    if (logRecord.isDelete) {
      // it's a deleted record.
      val existingRecordOpt = beforeImageRecords.remove(logRecord.getRecordKey)
      if (existingRecordOpt.isEmpty) {
        // no real record is deleted, just ignore.
      } else {
        // there is a real record deleted.
        recordToLoad.update(0, CDC_OPERATION_DELETE)
        recordToLoad.update(2, convertBufferedRecordToJsonString(existingRecordOpt.get))
        recordToLoad.update(3, null)
        loaded = true
      }
    } else {
      val existingRecordOpt = beforeImageRecords.get(logRecord.getRecordKey)
      if (existingRecordOpt.isEmpty) {
        // a new record is inserted.
        recordToLoad.update(0, CDC_OPERATION_INSERT)
        recordToLoad.update(2, null)
        recordToLoad.update(3, convertBufferedRecordToJsonString(logRecord))
        // insert into beforeImageRecords
        beforeImageRecords(logRecord.getRecordKey) = logRecord
        loaded = true
      } else {
        // a existed record is updated.
        val existingRecord = existingRecordOpt.get
        val mergeRecord = merge(existingRecord, logRecord)
        if (existingRecord != mergeRecord) {
          recordToLoad.update(0, CDC_OPERATION_UPDATE)
          recordToLoad.update(2, convertBufferedRecordToJsonString(existingRecord))
          recordToLoad.update(3, convertBufferedRecordToJsonString(mergeRecord))
          // update into beforeImageRecords
          beforeImageRecords(logRecord.getRecordKey) = mergeRecord
          loaded = true
        }
      }
    }
    loaded
  }

  private def loadCdcFile(): Unit = {
    // reset all the iterator first.
    recordIter = Iterator.empty
    logRecordIter = Iterator.empty
    cdcRecordIterator.close()
    cdcRecordIterator = HoodieCDCLogRecordIterator.empty()
    keyBasedFileGroupRecordBuffer.ifPresent(k => k.close())
    keyBasedFileGroupRecordBuffer = Option.empty.asInstanceOf[Option[KeyBasedFileGroupRecordBuffer[InternalRow]]]
    beforeImageRecords.clear()
    afterImageRecords.clear()

    if (cdcFileIter.hasNext) {
      val split = cdcFileIter.next()
      currentInstant = split.getInstant
      currentCDCFileSplit = split
      currentCDCFileSplit.getCdcInferCase match {
        case BASE_FILE_INSERT | BASE_FILE_CONCAT =>
          assert(currentCDCFileSplit.getCdcFiles != null && currentCDCFileSplit.getCdcFiles.size() == 1)
          val absCDCPath = new StoragePath(basePath, currentCDCFileSplit.getCdcFiles.get(0))
          val fileStatus = storage.getPathInfo(absCDCPath)

          val pf = sparkPartitionedFileUtils.createPartitionedFile(
            InternalRow.empty, absCDCPath, 0, fileStatus.getLength)
          // This read bypasses SparkFileFormatInternalRowReaderContext, so it makes the same
          // whole-variant request that context makes for top-level variant columns of a parquet
          // base file and restores native VariantType afterwards (#19578); a variant nested in a
          // struct, array or map stays native and the reader reconstructs it, shredded or not
          // (#19775). The restore projection reuses one output buffer, hence the copy before
          // buffering.
          val baseRows = SparkFileFormatInternalRowReaderContext
            .fullVariantReadSchemaWithOrdinals(originTableSchema.structTypeSchema) match {
            case Some((rewritten, ordinals)) =>
              val restore = SparkFileFormatInternalRowReaderContext.variantRestoreProjection(rewritten, ordinals)
              baseFileReader.read(pf, rewritten, new StructType(),
                toJavaOption(originTableSchema.internalSchema), Seq.empty, conf, tableSchemaOpt)
                .map(row => restore(row).copy(): InternalRow)
            case None =>
              baseFileReader.read(pf, originTableSchema.structTypeSchema, new StructType(),
                toJavaOption(originTableSchema.internalSchema), Seq.empty, conf, tableSchemaOpt)
          }
          val insertedRows = if (split.getCdcInferCase == BASE_FILE_CONCAT) {
            val commitTimeOrdinal = originTableSchema.structTypeSchema.fieldIndex(HoodieRecord.COMMIT_TIME_METADATA_FIELD)
            baseRows.filter(_.getString(commitTimeOrdinal) == currentInstant)
          } else {
            baseRows
          }
          recordIter = insertedRows
            .map(record => BufferedRecords.fromEngineRecord(record, schema, readerContext.getRecordContext, orderingFieldNames, false))
        case BASE_FILE_DELETE =>
          assert(currentCDCFileSplit.getBeforeFileSlice.isPresent)
          recordIter = loadFileSlice(currentCDCFileSplit.getBeforeFileSlice.get)
        case LOG_FILE =>
          assert(currentCDCFileSplit.getCdcFiles != null && currentCDCFileSplit.getCdcFiles.size() == 1
            && currentCDCFileSplit.getBeforeFileSlice.isPresent)
          loadBeforeFileSliceIfNeeded(currentCDCFileSplit.getBeforeFileSlice.get)
          val absLogPath = new StoragePath(basePath, currentCDCFileSplit.getCdcFiles.get(0))
          val logFile = new HoodieLogFile(storage.getPathInfo(absLogPath))
          logRecordIter = loadLogFile(logFile, split.getInstant)
        case AS_IS =>
          assert(currentCDCFileSplit.getCdcFiles != null && !currentCDCFileSplit.getCdcFiles.isEmpty)
          // load beforeFileSlice to beforeImageRecords
          if (currentCDCFileSplit.getBeforeFileSlice.isPresent) {
            loadBeforeFileSliceIfNeeded(currentCDCFileSplit.getBeforeFileSlice.get)
          }
          // load afterFileSlice to afterImageRecords
          if (currentCDCFileSplit.getAfterFileSlice.isPresent) {
            val iter = loadFileSlice(currentCDCFileSplit.getAfterFileSlice.get())
            afterImageRecords.clear()
            iter.foreach { bufferedRecord =>
              afterImageRecords.put(bufferedRecord.getRecordKey, bufferedRecord)
            }
          }

          cdcRecordIterator = createCdcRecordIterator(currentCDCFileSplit)
        case REPLACE_COMMIT =>
          if (currentCDCFileSplit.getBeforeFileSlice.isPresent) {
            loadBeforeFileSliceIfNeeded(currentCDCFileSplit.getBeforeFileSlice.get)
          }
          recordIter = beforeImageRecords.values.iterator
      }
      resetRecordFormat()
    } else {
      currentInstant = null
      currentCDCFileSplit = null
    }
  }

  /**
   * Initialize the partial fields of the data to be returned in advance to speed up.
   */
  private def resetRecordFormat(): Unit = {
    recordToLoad = currentCDCFileSplit.getCdcInferCase match {
      case BASE_FILE_INSERT | BASE_FILE_CONCAT =>
        InternalRow.fromSeq(Seq(
          CDC_OPERATION_INSERT, convertToUTF8String(currentInstant),
          null, null))
      case BASE_FILE_DELETE =>
        InternalRow.fromSeq(Seq(
          CDC_OPERATION_DELETE, convertToUTF8String(currentInstant),
          null, null))
      case LOG_FILE =>
        InternalRow.fromSeq(Seq(
          null, convertToUTF8String(currentInstant),
          null, null))
      case AS_IS =>
        InternalRow.fromSeq(Seq(
          null, convertToUTF8String(currentInstant),
          null, null))
      case REPLACE_COMMIT =>
        InternalRow.fromSeq(Seq(
          CDC_OPERATION_DELETE, convertToUTF8String(currentInstant),
          null, null))
    }
  }

  /**
   * If [[beforeImageFiles]] are the list of file that we want to load exactly, use this directly.
   * Otherwise we need to re-load what we need.
   */
  private def loadBeforeFileSliceIfNeeded(fileSlice: FileSlice): Unit = {
    val files = List(fileSlice.getBaseFile.get().getPath) ++
      fileSlice.getLogFiles.collect(Collectors.toList[HoodieLogFile]).asScala
        .map(f => f.getPath.toUri.toString).toList
    val same = files.sorted == beforeImageFiles.sorted.toList
    if (!same) {
      // clear up the beforeImageRecords
      beforeImageRecords.clear()
      val iter = loadFileSlice(fileSlice)
      iter.foreach { bufferedRecord =>
        beforeImageRecords.put(bufferedRecord.getRecordKey, bufferedRecord)
      }
      // reset beforeImageFiles
      beforeImageFiles.clear()
      beforeImageFiles.append(files: _*)
    }
  }

  private def loadFileSlice(fileSlice: FileSlice): Iterator[BufferedRecord[InternalRow]] = {
    loadFileSlice(fileSlice, readerContext)
  }

  private def loadFileSlice(fileSlice: FileSlice, readerContext: SparkFileFormatInternalRowReaderContext): Iterator[BufferedRecord[InternalRow]] = {
    val fileGroupReader = HoodieFileGroupReader.builder()
      .withReaderContext(readerContext)
      .withTableState(tableState)
      .withStorage(storage)
      .withBaseFileOption(fileSlice.getBaseFile)
      .withLogFiles(fileSlice.getLogFiles)
      .withPartitionPath(fileSlice.getPartitionPath)
      .withDataSchema(schema)
      .withRequestedSchema(schema)
      .withInternalSchemaOpt(toJavaOption(originTableSchema.internalSchema))
      .withProps(readerProperties)
      .withLatestCommitTime(split.changes.last.getInstant)
      .build()
    CloseableIteratorListener.addListener(fileGroupReader.getClosableBufferedRecordIterator).asScala
  }

  private def loadLogFile(logFile: HoodieLogFile, instant: String): Iterator[BufferedRecord[InternalRow]] = {
    val partitionPath = FSUtils.getRelativePartitionPath(basePath, logFile.getPath.getParent)
    readerContext.setLatestCommitTime(instant)
    readerContext.setHasBootstrapBaseFile(false)
    readerContext.setHasLogFiles(true)
    readerContext.setSchemaHandler(
      new FileGroupReaderSchemaHandler[InternalRow](readerContext, schema, schema, Option.empty[InternalSchema](), readerProperties, tableState))
    val stats = new HoodieReadStats
    keyBasedFileGroupRecordBuffer.ifPresent(k => k.close())
    keyBasedFileGroupRecordBuffer = Option.of(new KeyBasedFileGroupRecordBuffer[InternalRow](readerContext, readerContext.getMergeMode,
      tableState.getTableConfig.getPartialUpdateMode, readerProperties, tableState.getTableConfig.getOrderingFields,
      UpdateProcessor.create(stats, readerContext, true, Option.empty(), props)))

    HoodieMergedLogRecordReader.newBuilder[InternalRow]
      .withStorage(storage)
      .withHoodieReaderContext(readerContext)
      .withLogFiles(Collections.singletonList(logFile))
      .withReverseReader(false)
      .withBufferSize(HoodieMetadataConfig.MAX_READER_BUFFER_SIZE_PROP.defaultValue)
      .withPartition(partitionPath)
      .withTableState(tableState)
      .withRecordBuffer(keyBasedFileGroupRecordBuffer.get())
      .build

    CloseableIteratorListener.addListener(keyBasedFileGroupRecordBuffer.get().getLogRecordIterator).asScala
  }

  private def readNativeCdcFile(cdcFile: String): Iterator[InternalRow] = {
    val absCDCPath = new StoragePath(basePath, cdcFile)
    val fileStatus = storage.getPathInfo(absCDCPath)
    val pf = sparkPartitionedFileUtils.createPartitionedFile(
      InternalRow.empty, absCDCPath, 0, fileStatus.getLength)
    baseFileReader.read(pf, cdcSparkSchema, new StructType(),
      org.apache.hudi.common.util.Option.empty(), Seq.empty, conf, nativeCdcParquetSchemaOpt)
  }

  private val nativeCdcRecordAccessor = new HoodieCDCEngineRecordAccessor[InternalRow] {
    override def getOperation(record: InternalRow): String = record.getString(0)
    override def getRecordKey(record: InternalRow): String = record.getString(1)
    override def getImage(record: InternalRow, ordinal: Int, imageArity: Int): InternalRow = {
      if (record.isNullAt(ordinal)) null else record.getStruct(ordinal, imageArity)
    }
  }

  private def createCdcRecordIterator(fileSplit: HoodieCDCFileSplit): HoodieCDCLogRecordIterator[_] = {
    if (fileSplit.getCdcFiles == null || fileSplit.getCdcFiles.isEmpty) {
      HoodieCDCLogRecordIterator.empty()
    } else if (isNativeCdcFileSplit(fileSplit)) {
      new HoodieCDCNativeLogRecordIterator[InternalRow](
        fileSplit.getCdcFiles.iterator(),
        cdcFile => ClosableIterator.wrap(readNativeCdcFile(cdcFile).asJava),
        nativeCdcRecordAccessor)
    } else {
      val cdcLogFiles = fileSplit.getCdcFiles.asScala.map { cdcFile =>
        new HoodieLogFile(storage.getPathInfo(new StoragePath(basePath, cdcFile)))
      }.toArray
      new HoodieCDCInlineLogRecordIterator(storage, cdcLogFiles, cdcHoodieSchema)
    }
  }

  private def isNativeCdcFileSplit(fileSplit: HoodieCDCFileSplit): Boolean = {
    val nativeFlags = fileSplit.getCdcFiles.asScala.map(path => FSUtils.isNativeLogFile(path))
    ValidationUtils.checkState(nativeFlags.forall(_ == nativeFlags.head),
      "CDC file split cannot mix inline and native CDC log files")
    nativeFlags.head
  }

  private def loadNextCdcRecord(): Unit = {
    val record = cdcRecordIterator.next()
    cdcSupplementalLoggingMode match {
      case `DATA_BEFORE_AFTER` =>
        recordToLoad.update(0, convertToUTF8String(record.getOperation))
        recordToLoad.update(2, cdcRecordImageToJson(record, 2))
        recordToLoad.update(3, cdcRecordImageToJson(record, 3))
      case `DATA_BEFORE` =>
        recordToLoad.update(0, convertToUTF8String(record.getOperation))
        recordToLoad.update(2, cdcRecordImageToJson(record, 2))
        parse(record.getOperation) match {
          case INSERT | UPDATE =>
            recordToLoad.update(3, convertBufferedRecordToJsonString(afterImageRecords.get(record.getRecordKey)))
          case _ =>
            recordToLoad.update(3, null)
        }
      case _ =>
        loadNextKeyOnlyCdcRecord(record)
    }
  }

  private def loadNextKeyOnlyCdcRecord(record: HoodieCDCLogRecord[_]): Unit = {
    recordToLoad.update(0, convertToUTF8String(record.getOperation))
    parse(record.getOperation) match {
      case INSERT =>
        recordToLoad.update(2, null)
        recordToLoad.update(3, convertBufferedRecordToJsonString(afterImageRecords.get(record.getRecordKey)))
      case UPDATE =>
        recordToLoad.update(2, convertBufferedRecordToJsonString(beforeImageRecords(record.getRecordKey)))
        recordToLoad.update(3, convertBufferedRecordToJsonString(afterImageRecords.get(record.getRecordKey)))
      case _ =>
        recordToLoad.update(2, convertBufferedRecordToJsonString(beforeImageRecords(record.getRecordKey)))
        recordToLoad.update(3, null)
    }
  }

  private def cdcRecordImageToJson(record: HoodieCDCLogRecord[_], ordinal: Int): UTF8String = {
    if (record.isNative) {
      val image = record.getEngineImage(ordinal, cdcDataSparkSchema.length).asInstanceOf[InternalRow]
      if (image == null) null else cdcImageConverter.convert(image)
    } else {
      recordToJsonAsUTF8String(record.getAvroImage(ordinal).asInstanceOf[GenericRecord])
    }
  }

  /**
   * Convert InternalRow to json string.
   */
  private def convertBufferedRecordToJsonString(record: BufferedRecord[InternalRow]): UTF8String = {
    val (imageProjection, converter) = cdcImageConverterMap.getOrElseUpdate(record.getSchemaId, {
      val recordSchema = readerContext.getRecordContext.decodeAvroSchema(record.getSchemaId)
      // CDC before/after images must contain only business columns. Records read from base/log
      // files carry the _hoodie_* meta columns (kept on the InternalRow because they are needed
      // internally for record keying and merging), while images served from the supplemental CDC
      // log already have them stripped at write time (HoodieCDCLogger). Project each record onto
      // the meta-stripped image schema so every inference case produces a schema-consistent,
      // business-columns-only image.
      val imageSchema = HoodieSchemaUtils.removeMetadataFields(recordSchema)
      val projection = readerContext.getRecordContext.projectRecord(recordSchema, imageSchema)
      val converter = new InternalRowToJsonStringConverter(HoodieInternalRowUtils.getCachedSchema(imageSchema))
      (projection, converter)
    })
    converter.convert(imageProjection.apply(record.getRecord))
  }

  /**
   * The data of string type is stored in InternalRow using UTF8String type.
   */
  private def convertToUTF8String(str: String): UTF8String = {
    UTF8String.fromString(str)
  }

  private def recordToJsonAsUTF8String(record: GenericRecord): UTF8String = {
    if (record == null) {
      null
    } else {
      val row = inlineCdcImageDeserializer.deserialize(record).get.asInstanceOf[InternalRow]
      cdcImageConverter.convert(row)
    }
  }

  private def merge(currentRecord: BufferedRecord[InternalRow], newRecord: BufferedRecord[InternalRow]): BufferedRecord[InternalRow] = {
    if (!isPartialMergeEnabled && keyBasedFileGroupRecordBuffer.isPresent && keyBasedFileGroupRecordBuffer.get().isPartialMergingEnabled) {
      isPartialMergeEnabled = true
      bufferedRecordMerger = getBufferedRecordMerger
    }
    val deltaMergeResult = bufferedRecordMerger.deltaMerge(newRecord, currentRecord)
    if (deltaMergeResult.isEmpty) {
      currentRecord
    } else {
      deltaMergeResult.get()
    }
  }

  override def close(): Unit = {
    recordIter = Iterator.empty
    logRecordIter = Iterator.empty
    cdcRecordIterator.close()
    cdcRecordIterator = HoodieCDCLogRecordIterator.empty()
    keyBasedFileGroupRecordBuffer.ifPresent(k => k.close())
    keyBasedFileGroupRecordBuffer = Option.empty.asInstanceOf[Option[KeyBasedFileGroupRecordBuffer[InternalRow]]]
    beforeImageRecords.clear()
    afterImageRecords.clear()
  }

}

object CDCFileGroupIterator {
  val CDC_OPERATION_DELETE: UTF8String = UTF8String.fromString(DELETE.getValue)
  val CDC_OPERATION_INSERT: UTF8String = UTF8String.fromString(INSERT.getValue)
  val CDC_OPERATION_UPDATE: UTF8String = UTF8String.fromString(UPDATE.getValue)
}
