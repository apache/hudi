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

package org.apache.hudi

import org.apache.hadoop.conf.Configuration
import org.apache.hudi.SparkFileFormatInternalRowReaderContext.{filterIsSafeForBootstrap, filterIsSafeForPrimaryKey, getAppliedRequiredSchema}
import org.apache.hudi.common.engine.HoodieReaderContext
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{HoodieFileFormat, HoodieRecord}
import org.apache.hudi.common.model.HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaUtils}
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.log.InstantRange
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler
import org.apache.hudi.common.table.read.buffer.PositionBasedFileGroupRecordBuffer.ROW_INDEX_TEMPORARY_COLUMN_NAME
import org.apache.hudi.common.util.{HoodieVectorUtils, Option => HOption}
import org.apache.hudi.common.util.ValidationUtils.checkState
import org.apache.hudi.common.util.collection.{CachingIterator, ClosableIterator, CloseableMappingIterator, Pair => HPair}
import org.apache.hudi.io.storage.{HoodieSparkFileReaderFactory, HoodieSparkParquetReader, VectorConversionUtils}
import org.apache.hudi.storage.{HoodieStorage, StorageConfiguration, StoragePath}
import org.apache.hudi.util.CloseableInternalRowIterator
import org.apache.parquet.avro.HoodieAvroParquetSchemaConverter.getAvroSchemaConverter
import org.apache.spark.sql.HoodieInternalRowUtils
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, GetStructField, JoinedRow, UnsafeProjection}
import org.apache.spark.sql.execution.datasources.{PartitionedFile, SparkColumnarFileReader}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.hudi.SparkAdapter
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.{ArrayType, ByteType, DoubleType, FloatType, LongType, MetadataBuilder, StructField, StructType}
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarBatch}

import java.util.function.{Function => JFunction, UnaryOperator}

import scala.collection.JavaConverters._

/**
 * Implementation of [[HoodieReaderContext]] to read [[InternalRow]]s with
 * [[ParquetFileFormat]] on Spark.
 *
 * This uses Spark parquet reader to read parquet data files or parquet log blocks.
 *
 * @param parquetFileReader A reader that transforms a [[PartitionedFile]] to an iterator of
 *                          [[InternalRow]]. This is required for reading the base file and
 *                          not required for reading a file group with only log files.
 * @param filters           spark filters that might be pushed down into the reader
 * @param requiredFilters   filters that are required and should always be used, even in merging situations
 * @param sparkRequiredSchema the query's Spark-side required schema, when the caller has one. It travels
 *                            alongside the engine's [[HoodieSchema]] because a Spark 4.1 PushVariantIntoScan
 *                            projection carries per-field VariantMetadata (extraction path / timezone /
 *                            failOnError) that HoodieSchema has nowhere to store: HoodieSparkSchemaConverters
 *                            collapses the projected struct back to a plain VARIANT, so the projected Spark
 *                            schema cannot be recovered from a HoodieSchema round-trip (#18739 sub-task 4).
 *                            Kept Spark-side so the engine-neutral schema model stays free of Spark 4.1
 *                            variant concepts. The same overlay also types the record context's row writers
 *                            - the required-to-requested output converter and the bootstrap skeleton/data
 *                            join - through BaseSparkInternalRecordContext.setRowShape, see setSchemaHandler.
 * @param instantRangeOpt optional requested-time range applied to base and log records before merging
 */
class SparkFileFormatInternalRowReaderContext(baseFileReader: SparkColumnarFileReader,
                                              filters: Seq[Filter],
                                              requiredFilters: Seq[Filter],
                                              storageConfiguration: StorageConfiguration[_],
                                              tableConfig: HoodieTableConfig,
                                              sparkRequiredSchema: Option[StructType] = None,
                                              instantRangeOpt: HOption[InstantRange] = HOption.empty())
  extends BaseSparkInternalRowReaderContext(storageConfiguration, tableConfig, instantRangeOpt,
    SparkFileFormatInternalRecordContext.apply(tableConfig)) {

  // Java-friendly auxiliary constructor (Scala default args don't generate matching Java overloads).
  def this(baseFileReader: SparkColumnarFileReader,
           filters: Seq[Filter],
           requiredFilters: Seq[Filter],
           storageConfiguration: StorageConfiguration[_],
           tableConfig: HoodieTableConfig) =
    this(baseFileReader, filters, requiredFilters, storageConfiguration, tableConfig, None, HOption.empty())

  def this(baseFileReader: SparkColumnarFileReader,
           filters: Seq[Filter],
           requiredFilters: Seq[Filter],
           storageConfiguration: StorageConfiguration[_],
           tableConfig: HoodieTableConfig,
           sparkRequiredSchema: Option[StructType]) =
    this(baseFileReader, filters, requiredFilters, storageConfiguration, tableConfig, sparkRequiredSchema, HOption.empty())

  lazy val sparkAdapter: SparkAdapter = SparkAdapterSupport.sparkAdapter
  private lazy val recordKeyFields = Option(tableConfig.getRecordKeyFields.orElse(null)).map(_.map(_.toLowerCase).toSet).getOrElse(Set.empty)
  private lazy val bootstrapSafeFilters: Seq[Filter] = filters.filter(filterIsSafeForBootstrap) ++ requiredFilters
  private lazy val morFilters = filters.filter(filterIsSafeForPrimaryKey(_, recordKeyFields)) ++ requiredFilters
  private lazy val allFilters = filters ++ requiredFilters

  // For each field of `target`, replace its dataType with the matching field's projected
  // variant struct from `source` (when present), recursing into struct members so a variant
  // reached through a struct path is overlaid too. Fields are matched by name (findFieldByName);
  // non-matching fields pass through. The recursion mirrors PushVariantIntoScan's
  // VariantInRelation.rewriteType, which rewrites variants at the root of the relation output
  // and below STRUCT paths only, so an array element or a map value is never overlaid here
  // either (#19775). Why a parallel `sparkRequiredSchema` overlay exists at all is documented on
  // that constructor parameter.
  private def overlayVariantProjections(target: StructType, source: StructType): StructType = {
    StructType(target.fields.map { f =>
      (f.dataType, SparkFileFormatInternalRowReaderContext.findFieldByName(source, f.name).map(_.dataType)) match {
        case (_, Some(projStruct: StructType)) if sparkAdapter.isVariantProjectionStruct(projStruct) =>
          f.copy(dataType = projStruct)
        case (targetStruct: StructType, Some(sourceStruct: StructType)) =>
          f.copy(dataType = overlayVariantProjections(targetStruct, sourceStruct))
        case _ => f
      }
    })
  }

  // Whether the query carries a Spark 4.1 PushVariantIntoScan projection at all.
  private lazy val hasVariantProjection: Boolean =
    sparkRequiredSchema.exists(_.fields.exists(f => sparkAdapter.containsVariantProjection(f.dataType)))

  private def isPayloadBasedMerge: Boolean = {
    // getRecordMerger() is a Lombok getter over a field initialized to null (not Option.empty());
    // it stays null until HoodieReaderContext.initRecordMerger runs (HoodieFileGroupReader calls it
    // from its constructor), so the null guard is required.
    val merger = getRecordMerger()
    merger != null && merger.isPresent && merger.get.getMergingStrategy == PAYLOAD_BASED_MERGE_STRATEGY_UUID
  }

  private def hasLogFilesToMerge: Boolean = java.lang.Boolean.TRUE.equals(getHasLogFiles)

  // True when a Spark 4.1+ PushVariantIntoScan projection must be deferred past the merge:
  // payload-based MOR merges round-trip base and log records through Avro against HoodieSchema
  // (where variant columns stay VariantType), so both sides stay native VariantVal during the
  // merge and the projection runs once on the reader output via getOutputRecordProjection.
  private def shouldDeferVariantProjection: Boolean =
    hasVariantProjection && isPayloadBasedMerge && hasLogFilesToMerge

  // True when the scan and merge itself carry the PushVariantIntoScan projected struct shape
  // (base-file overlay and record-context rowShape). Base-only slices on a payload-based table
  // perform no merge, so they keep native Parquet projection.
  private def shouldProjectVariantsInScan: Boolean =
    hasVariantProjection && !shouldDeferVariantProjection

  // True when log readers (parquet native projection + avro rewrite) should project variants.
  private def shouldProjectLogVariants: Boolean =
    hasVariantProjection && !isPayloadBasedMerge

  // HoodieFileGroupReader installs the schema handler after initRecordMerger and before it asks for
  // the output converter, so this is where the record context learns what shape its rows carry.
  // When shouldProjectVariantsInScan holds, base rows (and any log rows) are read in the projected
  // shape; on a payload-based slice with log files, both sides stay native VariantVal for the Avro
  // merge and getOutputRecordProjection applies the PushVariantIntoScan projection once on output.
  // Every row writer and field accessor the record context builds from an engine schema needs the
  // shape: the output converter, which projects the reader's required schema down to the requested
  // one (FileGroupReaderSchemaHandler.getOutputConverter), the bootstrap skeleton/data join
  // (getBootstrapProjection), and the partial-update merges that rebuild a row field by field
  // (SparkRecordMergingUtils.mergePartialRecords, mergeWithEngineRecord). Without it they read the
  // projection struct through UnsafeRow.getVariant - byte-identical only while the struct's null
  // bitset stays small, and a NegativeArraySizeException once enough pushed fields are null.
  override def setSchemaHandler(schemaHandler: FileGroupReaderSchemaHandler[InternalRow]): Unit = {
    super.setSchemaHandler(schemaHandler)
    if (shouldProjectVariantsInScan) {
      val requiredStruct = sparkRequiredSchema.get
      recordContext.asInstanceOf[BaseSparkInternalRecordContext].setRowShape(
        overlayVariantProjections(_, requiredStruct))
    }
  }

  override def getOutputRecordProjection(requestedSchema: HoodieSchema): HOption[UnaryOperator[InternalRow]] = {
    if (!shouldDeferVariantProjection) {
      HOption.empty()
    } else {
      val requestedStruct = HoodieInternalRowUtils.getCachedSchema(requestedSchema)
      val targetStruct = overlayVariantProjections(requestedStruct, sparkRequiredSchema.get)
      sparkAdapter.buildVariantProjector(requestedStruct, targetStruct) match {
        case Some(projector) =>
          HOption.of(new UnaryOperator[InternalRow] {
            override def apply(row: InternalRow): InternalRow = projector(row)
          })
        case None => HOption.empty()
      }
    }
  }

  // Aligns avro log-block records with the PushVariantIntoScan-projected variant shape before
  // they reach the merger. Preserves merger metadata cols (_hoodie_record_key,
  // _tmp_metadata_row_index) which the merger reads by ordinal — projecting down to the bare
  // required schema would drop them and the merger would read garbage offsets. Parquet log blocks
  // project natively in getFileRecordIterator, so only the avro log reader calls this hook.
  override def projectLogBlockRecords(
      recordIterator: ClosableIterator[InternalRow],
      dataBlockSchema: HoodieSchema): ClosableIterator[InternalRow] = {
    if (!shouldProjectLogVariants) {
      return recordIterator
    }
    val requiredStruct = sparkRequiredSchema.get
    val dataStruct = HoodieInternalRowUtils.getCachedSchema(dataBlockSchema)
    val targetStruct = overlayVariantProjections(dataStruct, requiredStruct)
    sparkAdapter.buildVariantProjector(dataStruct, targetStruct) match {
      case Some(p) =>
        new CloseableMappingIterator[InternalRow, InternalRow](recordIterator,
          new JFunction[InternalRow, InternalRow] {
            // .copy() because the buffer stores rows into ExternalSpillableMap and
            // UnsafeProjection reuses a single output buffer.
            override def apply(r: InternalRow): InternalRow = p(r).copy()
          })
      case None => recordIterator
    }
  }

  override def getFileRecordIterator(filePath: StoragePath,
                                     start: Long,
                                     length: Long,
                                     dataSchema: HoodieSchema, // dataSchema refers to table schema in most cases(non log file reads).
                                     requiredSchema: HoodieSchema,
                                     storage: HoodieStorage): ClosableIterator[InternalRow] = {
    val hasRowIndexField = requiredSchema.getField(ROW_INDEX_TEMPORARY_COLUMN_NAME).isPresent
    if (hasRowIndexField) {
      assert(getRecordContext.supportsParquetRowIndex())
    }
    // Use the engine's augmented requiredSchema (includes merger metadata cols the merger
    // reads from base rows), overlaying the projected variant shape from sparkRequiredSchema
    // when the scan itself should project variants (HoodieSchema collapses the projected
    // struct back to VariantType, dropping the VariantMetadata parquet-mr looks for). On a
    // payload-based MOR merge both base and log files stay native VariantType and
    // getOutputRecordProjection projects once on reader output.
    val isLogFile = FSUtils.isLogFile(filePath)
    val shouldOverlayVariantProjection =
      if (isLogFile) shouldProjectLogVariants else shouldProjectVariantsInScan
    val structType = if (shouldOverlayVariantProjection) {
      overlayVariantProjections(HoodieInternalRowUtils.getCachedSchema(requiredSchema), sparkRequiredSchema.get)
    } else {
      HoodieInternalRowUtils.getCachedSchema(requiredSchema)
    }

    // Parquet stores VECTOR as FIXED_LEN_BYTE_ARRAY, so the reader needs BinaryType
    // and we decode back to ArrayType below. Lance returns ArrayType natively, so skip
    // the rewrite only for Lance files including native log files; inline log files
    // always go through the rewrite path.
    val isInlineLog = FSUtils.isInlineLogFile(filePath)
    val isLanceFile = !isInlineLog &&
      HoodieFileFormat.fromFileExtension(filePath.getFileExtension) == HoodieFileFormat.LANCE
    val vectorColumnInfo: Map[Int, HoodieSchema.Vector] = if (isLanceFile) {
      Map.empty
    } else {
      SparkFileFormatInternalRowReaderContext.detectVectorColumns(requiredSchema)
    }
    val parquetReadStructType = if (vectorColumnInfo.nonEmpty) {
      SparkFileFormatInternalRowReaderContext.replaceVectorColumnsWithBinary(structType, vectorColumnInfo)
    } else {
      structType
    }

    // Internal reads have no catalyst plan, so nothing rewrites VariantType fields the way
    // PushVariantIntoScan does for user queries. For parquet base files, request the same
    // whole-variant shape that rewrite would (one child "0" at path "$") for each top-level
    // variant column and restore native VariantType after the scan, so write-side callers
    // (compaction, clustering, merge) and the query paths that build this context without
    // sparkRequiredSchema (CDC under default configs; the streaming source only with
    // hoodie.file.group.reader.enabled=false) read a SHREDDED file through the contract
    // PushVariantIntoScan established (#19556, #19578). It is a contract, not a workaround for
    // the reader: on Spark 4.1+ a native VariantType request is reconstructed from a shredded
    // group at any depth (ParquetReadSupport.clipParquetType passes the leaf group through,
    // ParquetToSparkSchemaConverter carries the catalyst target into struct members, list
    // elements and map values, and ParquetRowConverter assembles it), which is why nested
    // variants are read natively here and are not rewritten (#19775). What does read a
    // shredded group as value=null is a request in the physical {metadata, value} shape,
    // which only the schema-on-read internal-schema branch produces; the projection shape is
    // what lets ParquetSchemaEvolutionUtils.validateNoShreddedVariants name this route there
    // instead of failing inside the read. User-facing reads pass sparkRequiredSchema and are
    // overlaid above. Spark < 4.1 cannot reconstruct shredded values on read (SPARK-54410)
    // and the adapter returns None; Spark 4.0 does write shredded files, so its pre-existing
    // read-side gap stays as is.
    val isParquetBaseFile = !isInlineLog && !isLogFile &&
      HoodieFileFormat.fromFileExtension(filePath.getFileExtension) == HoodieFileFormat.PARQUET
    val (readStructTypeForScan, variantOrdinals) =
      if (sparkRequiredSchema.isEmpty && isParquetBaseFile) {
        SparkFileFormatInternalRowReaderContext.fullVariantReadSchemaWithOrdinals(parquetReadStructType)
          .getOrElse((parquetReadStructType, Set.empty[Int]))
      } else {
        (parquetReadStructType, Set.empty[Int])
      }

    val (readSchema, readFilters) = getSchemaAndFiltersForRead(readStructTypeForScan, hasRowIndexField)
    if (isLogFile) {
      // NOTE: now only primary key based filtering is supported for log files
      // Position-based merging pairs log records with the RECORD_POSITIONS bitmap by index (see
      // PositionBasedFileGroupRecordBuffer), which requires the record stream to contain every
      // record of the block. Pushing filters into the scan can physically drop records (e.g. with
      // parquet record-level filtering) and misalign that pairing, so push no filters in that case.
      val logReadFilters = if (getShouldMergeUseRecordPosition) Seq.empty[Filter] else readFilters
      // Log files reach this method either as an inline parquet data block or as a native log file.
      // Inline paths do not carry the parquet extension, so resolve them by the log block contract.
      val fileFormat = if (isInlineLog) {
        HoodieFileFormat.PARQUET
      } else {
        HoodieFileFormat.fromFileExtension(filePath.getFileExtension)
      }
      fileFormat match {
        case HoodieFileFormat.PARQUET =>
          val reader = new HoodieSparkFileReaderFactory(storage).newParquetFileReader(filePath)
            .asInstanceOf[HoodieSparkParquetReader]
          val rawIterator = if (shouldOverlayVariantProjection) {
            // Thread the variant-overlaid struct (carrying VariantMetadata that HoodieSchema can't
            // represent) so parquet-mr decodes variants into the projected struct shape natively,
            // mirroring the base-file branch below. Gated so payload-based tables keep full variants.
            reader.getUnsafeRowIterator(requiredSchema, structType, logReadFilters.asJava)
          } else {
            reader.getUnsafeRowIterator(requiredSchema, logReadFilters.asJava)
          }
          rawIterator.asInstanceOf[ClosableIterator[InternalRow]]
        case _ =>
          val fileInfo = sparkAdapter.getSparkPartitionedFileUtils
            .createPartitionedFile(InternalRow.empty, filePath, start, length)
          new CloseableInternalRowIterator(baseFileReader.read(fileInfo,
            readSchema, StructType(Seq.empty), getSchemaHandler.getInternalSchemaOpt,
            logReadFilters, storage.getConf.asInstanceOf[StorageConfiguration[Configuration]]))
      }
    } else {
      // partition value is empty because the spark parquet reader will append the partition columns to
      // each row if they are given. That is the only usage of the partition values in the reader.
      val fileInfo = sparkAdapter.getSparkPartitionedFileUtils
        .createPartitionedFile(InternalRow.empty, filePath, start, length)

      // Convert Avro dataSchema to Parquet MessageType for timestamp precision conversion
      val tableSchemaOpt = if (dataSchema != null) {
        val hadoopConf = storage.getConf.unwrapAs(classOf[Configuration])
        val parquetSchema = getAvroSchemaConverter(hadoopConf).convert(dataSchema)
        org.apache.hudi.common.util.Option.of(parquetSchema)
      } else {
        org.apache.hudi.common.util.Option.empty[org.apache.parquet.schema.MessageType]()
      }
      val rawIterator = new CloseableInternalRowIterator(baseFileReader.read(fileInfo,
        readSchema, StructType(Seq.empty), getSchemaHandler.getInternalSchemaOpt,
        readFilters, storage.getConf.asInstanceOf[StorageConfiguration[Configuration]], tableSchemaOpt))

      // Post-process: restore native VariantType from the full-variant projection shape
      // (child 0 of each rewritten field), then convert binary VECTOR columns back to arrays.
      val (variantRestoredIterator, variantRestoredSchema) = if (variantOrdinals.nonEmpty) {
        val restoredSchema = StructType(readSchema.fields.zipWithIndex.map { case (f, i) =>
          if (variantOrdinals.contains(i)) f.copy(dataType = structType.fields(i).dataType) else f
        })
        (SparkFileFormatInternalRowReaderContext.wrapWithVariantRestore(rawIterator, readSchema, variantOrdinals),
          restoredSchema)
      } else {
        (rawIterator, readSchema)
      }
      if (vectorColumnInfo.nonEmpty) {
        SparkFileFormatInternalRowReaderContext.wrapWithVectorConversion(variantRestoredIterator, vectorColumnInfo, variantRestoredSchema)
      } else {
        variantRestoredIterator
      }
    }
  }

  private def getSchemaAndFiltersForRead(structType: StructType, hasRowIndexField: Boolean): (StructType, Seq[Filter]) = {
    val schemaForRead = getAppliedRequiredSchema(structType, hasRowIndexField)
    if (!getHasLogFiles && !getNeedsBootstrapMerge) {
      (schemaForRead, allFilters)
    } else if (!getHasLogFiles && hasRowIndexField) {
      (schemaForRead, bootstrapSafeFilters)
    } else if (!getNeedsBootstrapMerge) {
      (schemaForRead, morFilters)
    } else {
      (schemaForRead, requiredFilters)
    }
  }

  /**
   * Merge the skeleton file and data file iterators into a single iterator that will produce rows that contain all columns from the
   * skeleton file iterator, followed by all columns in the data file iterator
   *
   * @param skeletonFileIterator iterator over bootstrap skeleton files that contain hudi metadata columns
   * @param dataFileIterator     iterator over data files that were bootstrapped into the hudi table
   * @return iterator that concatenates the skeletonFileIterator and dataFileIterator
   */
  override def mergeBootstrapReaders(skeletonFileIterator: ClosableIterator[InternalRow],
                                     skeletonRequiredSchema: HoodieSchema,
                                     dataFileIterator: ClosableIterator[InternalRow],
                                     dataRequiredSchema: HoodieSchema,
                                     partitionFieldAndValues: java.util.List[HPair[String, Object]]): ClosableIterator[InternalRow] = {
    doBootstrapMerge(skeletonFileIterator.asInstanceOf[ClosableIterator[Any]], skeletonRequiredSchema,
      dataFileIterator.asInstanceOf[ClosableIterator[Any]], dataRequiredSchema, partitionFieldAndValues)
  }

  private def doBootstrapMerge(skeletonFileIterator: ClosableIterator[Any],
                               skeletonRequiredSchema: HoodieSchema,
                               dataFileIterator: ClosableIterator[Any],
                               dataRequiredSchema: HoodieSchema,
                               partitionFieldAndValues: java.util.List[HPair[String, Object]]): ClosableIterator[InternalRow] = {
    if (getRecordContext.supportsParquetRowIndex()) {
      assert(skeletonRequiredSchema.getField(ROW_INDEX_TEMPORARY_COLUMN_NAME).isPresent)
      assert(dataRequiredSchema.getField(ROW_INDEX_TEMPORARY_COLUMN_NAME).isPresent)
      val rowIndexColumn = new java.util.HashSet[String]()
      rowIndexColumn.add(ROW_INDEX_TEMPORARY_COLUMN_NAME)
      //always remove the row index column from the skeleton because the data file will also have the same column
      val skeletonProjection = recordContext.projectRecord(skeletonRequiredSchema,
        HoodieSchemaUtils.removeFields(skeletonRequiredSchema, rowIndexColumn))

      //If we need to do position based merging with log files we will leave the row index column at the end
      val dataProjection = if (getShouldMergeUseRecordPosition) {
        getBootstrapProjection(dataRequiredSchema, dataRequiredSchema, partitionFieldAndValues)
      } else {
        getBootstrapProjection(dataRequiredSchema,
          HoodieSchemaUtils.removeFields(dataRequiredSchema, rowIndexColumn), partitionFieldAndValues)
      }

      //row index will always be the last column
      val skeletonRowIndex = skeletonRequiredSchema.getFields.size() - 1
      val dataRowIndex = dataRequiredSchema.getFields.size() - 1

      //Always use internal row for positional merge because
      //we need to iterate row by row when merging
      new CachingIterator[InternalRow] {
        val combinedRow = new JoinedRow()

        private def getNextSkeleton: (InternalRow, Long) = {
          val nextSkeletonRow = skeletonFileIterator.next().asInstanceOf[InternalRow]
          (nextSkeletonRow, nextSkeletonRow.getLong(skeletonRowIndex))
        }

        private def getNextData: (InternalRow, Long) = {
          val nextDataRow = dataFileIterator.next().asInstanceOf[InternalRow]
          (nextDataRow,  nextDataRow.getLong(dataRowIndex))
        }

        override def close(): Unit = {
          skeletonFileIterator.close()
          dataFileIterator.close()
        }

        override protected def doHasNext(): Boolean = {
          if (!dataFileIterator.hasNext || !skeletonFileIterator.hasNext) {
            false
          } else {
            var nextSkeleton = getNextSkeleton
            var nextData = getNextData
            while (nextSkeleton._2 != nextData._2) {
              if (nextSkeleton._2 > nextData._2) {
                if (!dataFileIterator.hasNext) {
                  return false
                } else {
                  nextData = getNextData
                }
              } else {
                if (!skeletonFileIterator.hasNext) {
                  return false
                } else {
                  nextSkeleton = getNextSkeleton
                }
              }
            }
            nextRecord = combinedRow(skeletonProjection.apply(nextSkeleton._1), dataProjection.apply(nextData._1))
            true
          }
        }
      }
    } else {
      val dataProjection = getBootstrapProjection(dataRequiredSchema, dataRequiredSchema, partitionFieldAndValues)
      new ClosableIterator[Any] {
        val combinedRow = new JoinedRow()

        override def hasNext: Boolean = {
          //If the iterators are out of sync it is probably due to filter pushdown
          checkState(dataFileIterator.hasNext == skeletonFileIterator.hasNext,
            "Bootstrap data-file iterator and skeleton-file iterator have to be in-sync!")
          dataFileIterator.hasNext && skeletonFileIterator.hasNext
        }

        override def next(): Any = {
          (skeletonFileIterator.next(), dataFileIterator.next()) match {
            case (s: ColumnarBatch, d: ColumnarBatch) =>
              //This will not be used until [HUDI-7693] is implemented
              val numCols = s.numCols() + d.numCols()
              val vecs: Array[ColumnVector] = new Array[ColumnVector](numCols)
              for (i <- 0 until numCols) {
                if (i < s.numCols()) {
                  vecs(i) = s.column(i)
                } else {
                  vecs(i) = d.column(i - s.numCols())
                }
              }
              assert(s.numRows() == d.numRows())
              sparkAdapter.makeColumnarBatch(vecs, s.numRows())
            case (_: ColumnarBatch, _: InternalRow) => throw new IllegalStateException("InternalRow ColumnVector mismatch")
            case (_: InternalRow, _: ColumnarBatch) => throw new IllegalStateException("InternalRow ColumnVector mismatch")
            case (s: InternalRow, d: InternalRow) => combinedRow(s, dataProjection.apply(d))
          }
        }

        override def close(): Unit = {
          skeletonFileIterator.close()
          dataFileIterator.close()
        }
      }.asInstanceOf[ClosableIterator[InternalRow]]
    }
  }
}

object SparkFileFormatInternalRowReaderContext {
  /** Look up a field by name, honoring `spark.sql.caseSensitive`. */
  private[hudi] def findFieldByName(schema: StructType, name: String): Option[StructField] = {
    if (SQLConf.get.caseSensitiveAnalysis) {
      schema.fields.find(_.name == name)
    } else {
      schema.fields.find(_.name.equalsIgnoreCase(name))
    }
  }

  // From "namedExpressions.scala": Used to construct to record position field metadata.
  private val FILE_SOURCE_GENERATED_METADATA_COL_ATTR_KEY = "__file_source_generated_metadata_col"
  private val FILE_SOURCE_METADATA_COL_ATTR_KEY = "__file_source_metadata_col"
  private val METADATA_COL_ATTR_KEY = "__metadata_col"

  def getAppliedRequiredSchema(requiredSchema: StructType, shouldAddRecordPosition: Boolean): StructType = {
    if (shouldAddRecordPosition) {
      val metadata = new MetadataBuilder()
        .putString(METADATA_COL_ATTR_KEY, ROW_INDEX_TEMPORARY_COLUMN_NAME)
        .putBoolean(FILE_SOURCE_METADATA_COL_ATTR_KEY, value = true)
        .putString(FILE_SOURCE_GENERATED_METADATA_COL_ATTR_KEY, ROW_INDEX_TEMPORARY_COLUMN_NAME)
        .build()
      val rowIndexField = StructField(ROW_INDEX_TEMPORARY_COLUMN_NAME, LongType, nullable = false, metadata)
      StructType(requiredSchema.fields.filterNot(isIndexTempColumn) :+ rowIndexField)
    } else {
      requiredSchema
    }
  }

  /**
   * Only valid if there is support for RowIndexField and no log files
   * Filters are safe for bootstrap if meta col filters are independent from data col filters.
   */
  def filterIsSafeForBootstrap(filter: Filter): Boolean = {
    val metaRefCount = filter.references.count(c => HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.contains(c.toLowerCase))
    metaRefCount == filter.references.length || metaRefCount == 0
  }

  /**
   * Only valid if the filter's references only include primary key columns or {@link HoodieRecord.RECORD_KEY_METADATA_FIELD}
   */
  def filterIsSafeForPrimaryKey(filter: Filter, recordKeyFields: Set[String]): Boolean = {
    filter.references.forall(c => recordKeyFields.contains(c.toLowerCase) || c.equalsIgnoreCase(HoodieRecord.RECORD_KEY_METADATA_FIELD))
  }

  private def isIndexTempColumn(field: StructField): Boolean = {
    field.name.equals(ROW_INDEX_TEMPORARY_COLUMN_NAME)
  }

  /**
   * Detects VECTOR columns from HoodieSchema.
   * Delegates to [[HoodieVectorUtils.detectVectorColumns]].
   * @return Map of ordinal to Vector schema for VECTOR fields.
   */
  private[hudi] def detectVectorColumns(schema: HoodieSchema): Map[Int, HoodieSchema.Vector] = {
    HoodieVectorUtils.detectVectorColumns(schema).asScala.map { case (k, v) => (k.intValue(), v) }.toMap
  }

  /**
   * Detects VECTOR columns from Spark StructType metadata.
   * Delegates to [[VectorConversionUtils.detectVectorColumnsFromMetadata]].
   * @return Map of ordinal to Vector schema for VECTOR fields.
   */
  def detectVectorColumnsFromMetadata(schema: StructType): Map[Int, HoodieSchema.Vector] = {
    VectorConversionUtils.detectVectorColumnsFromMetadata(schema).asScala.map { case (k, v) => (k.intValue(), v) }.toMap
  }

  /**
   * Replaces ArrayType with BinaryType for VECTOR columns so the Parquet reader
   * can read FIXED_LEN_BYTE_ARRAY data without type mismatch.
   * Delegates to [[VectorConversionUtils.replaceVectorColumnsWithBinary]].
   */
  def replaceVectorColumnsWithBinary(structType: StructType, vectorColumns: Map[Int, HoodieSchema.Vector]): StructType = {
    val javaMap = vectorColumns.map { case (k, v) => (Integer.valueOf(k), v.asInstanceOf[AnyRef]) }.asJava
    VectorConversionUtils.replaceVectorColumnsWithBinary(structType, javaMap)
  }

  /**
   * Rewrites top-level VariantType fields of `structType` into the full-variant projection
   * shape (see SparkAdapter.buildFullVariantReadSchema) and returns it with the ordinals of
   * the rewritten fields, or None when nothing rewrites (no top-level variant field, or no
   * shredded read support on this Spark version). Variants nested in structs, arrays and maps
   * stay native and are reconstructed by the reader as they are. Shared by this context and
   * direct base-file reads that bypass it (CDCFileGroupIterator's BASE_FILE_INSERT case).
   */
  private[hudi] def fullVariantReadSchemaWithOrdinals(structType: StructType): Option[(StructType, Set[Int])] = {
    SparkAdapterSupport.sparkAdapter.buildFullVariantReadSchema(structType).map { rewritten =>
      val ordinals = rewritten.fields.indices
        .filter(i => rewritten.fields(i).dataType != structType.fields(i).dataType)
        .toSet
      (rewritten, ordinals)
    }
  }

  /**
   * Projection restoring native VariantType columns from the full-variant projection shape:
   * each rewritten column is a struct with a single child "0" holding the reconstructed
   * variant, so restoring is a projection of that child. NOTE: UnsafeProjection reuses its
   * output buffer; callers that buffer rows must copy them.
   */
  private[hudi] def variantRestoreProjection(readSchema: StructType, variantOrdinals: Set[Int]): UnsafeProjection = {
    val exprs: Seq[Expression] = readSchema.fields.zipWithIndex.map { case (field, i) =>
      val ref = BoundReference(i, field.dataType, field.nullable)
      if (variantOrdinals.contains(i)) {
        GetStructField(ref, 0, Some("0"))
      } else {
        ref: Expression
      }
    }.toSeq
    UnsafeProjection.create(exprs)
  }

  /**
   * Restores native VariantType columns from the full-variant projection shape requested for
   * internal reads of parquet base files (see SparkAdapter.buildFullVariantReadSchema).
   */
  private[hudi] def wrapWithVariantRestore(
      iterator: ClosableIterator[InternalRow],
      readSchema: StructType,
      variantOrdinals: Set[Int]): ClosableIterator[InternalRow] = {
    val projection = variantRestoreProjection(readSchema, variantOrdinals)
    new ClosableIterator[InternalRow] {
      override def hasNext: Boolean = iterator.hasNext
      override def next(): InternalRow = projection(iterator.next())
      override def close(): Unit = iterator.close()
    }
  }

  /**
   * Wraps an iterator to convert binary VECTOR columns back to typed arrays.
   * Unpacks bytes from FIXED_LEN_BYTE_ARRAY into GenericArrayData using the canonical vector byte order.
   * Uses UnsafeProjection to make a defensive copy of each row.
   */
  private[hudi] def wrapWithVectorConversion(
      iterator: ClosableIterator[InternalRow],
      vectorColumns: Map[Int, HoodieSchema.Vector],
      readSchema: StructType): ClosableIterator[InternalRow] = {
    val javaVectorCols: java.util.Map[Integer, HoodieSchema.Vector] =
      vectorColumns.map { case (k, v) => (Integer.valueOf(k), v) }.asJava
    // Build output schema: replace BinaryType with the correct ArrayType for vector columns
    val outputFields = readSchema.fields.zipWithIndex.map { case (field, i) =>
      vectorColumns.get(i) match {
        case Some(vec) =>
          val elemType = vec.getVectorElementType match {
            case HoodieSchema.Vector.VectorElementType.FLOAT => FloatType
            case HoodieSchema.Vector.VectorElementType.DOUBLE => DoubleType
            case HoodieSchema.Vector.VectorElementType.INT8 => ByteType
          }
          field.copy(dataType = ArrayType(elemType, containsNull = false))
        case None => field
      }
    }
    val outputSchema = StructType(outputFields)
    val projection = UnsafeProjection.create(outputSchema)
    val mapper = VectorConversionUtils.buildRowMapper(readSchema, javaVectorCols, projection.apply(_))
    new ClosableIterator[InternalRow] {
      override def hasNext: Boolean = iterator.hasNext
      override def next(): InternalRow = mapper.apply(iterator.next())
      override def close(): Unit = iterator.close()
    }
  }

}
