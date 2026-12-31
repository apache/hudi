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

package org.apache.spark.sql.execution.datasources.parquet

import org.apache.hudi.{HoodieFileIndex, HoodieSchemaConversionUtils, HoodieSparkUtils, HoodieTableSchema, SparkAdapterSupport, SparkFileFormatInternalRowReaderContext}
import org.apache.hudi.HoodieConversionUtils.toScalaOption
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.client.utils.SparkInternalSchemaConverter
import org.apache.hudi.common.config.{HoodieMemoryConfig, HoodieReaderConfig, TypedProperties}
import org.apache.hudi.common.model.HoodieFileFormat
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.schema.HoodieSchemaRepair
import org.apache.hudi.common.schema.HoodieSchemaUtils
import org.apache.hudi.common.schema.internal.InternalSchema
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.log.InstantRange
import org.apache.hudi.common.table.read.{BufferedRecordMergerFactory, HoodieFileGroupReader, TableState}
import org.apache.hudi.common.table.read.buffer.PositionBasedFileGroupRecordBuffer
import org.apache.hudi.common.table.read.lsm.LsmReaderUtils
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.exception.HoodieNotSupportedException
import org.apache.hudi.io.MergeUtils
import org.apache.hudi.io.storage.HoodieSparkParquetReader.ENABLE_LOGICAL_TIMESTAMP_REPAIR
import org.apache.hudi.sql.vectorized.RowBatchWriter
import org.apache.hudi.storage.StorageConfiguration
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.hadoop.mapreduce.Job
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.{FileFormat, OutputWriterFactory, PartitionedFile, SparkColumnarFileReader, SparkSchemaTransformUtils}
import org.apache.spark.sql.execution.datasources.orc.OrcUtils
import org.apache.spark.sql.execution.vectorized.{OffHeapColumnVector, OnHeapColumnVector}
import org.apache.spark.sql.hudi.MultipleColumnarFileFormatReader
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.util.SerializableConfiguration

import java.util.Locale

import scala.collection.JavaConverters.mapAsJavaMapConverter

trait HoodieFormatTrait {

  // Used so that the planner only projects once and does not stack overflow
  var isProjected: Boolean = false
  // Set when the plan already wraps the scan in a Filter on the required filters, so the scan need not enforce them
  var requiredFiltersAppliedInPlan: Boolean = false
  def getRequiredFilters: Seq[Filter]
}

/**
 * This class utilizes {@link HoodieFileGroupReader} and its related classes to support reading
 * from Parquet or ORC formatted base files and their log files.
 *
 * @param specifiedQueryTimestamp the instant of a time travel query; without one, each scan reads up to the latest
 *                        completed instant of the relation's timeline, which a refresh of its file index reloads
 * @param instantRangeOpt optional requested-time range applied before file-group record merging;
 *                        unlike Spark's required filters, this prevents a later out-of-range log
 *                        record from masking an earlier in-range version of the same key
 * @param isCDC           whether this is a CDC query; CDC rows are produced by the CDC iterator rather than read
 *                        directly from base files, so CDC reads are neither vectorized nor split
 */
class HoodieFileGroupReaderBasedFileFormat(tablePath: String,
                                           tableSchema: HoodieTableSchema,
                                           tableName: String,
                                           specifiedQueryTimestamp: Option[String],
                                           mandatoryFields: Seq[String],
                                           isMOR: Boolean,
                                           isBootstrap: Boolean,
                                           isIncremental: Boolean,
                                           validCommits: String,
                                           shouldUseRecordPosition: Boolean,
                                           requiredFilters: Seq[Filter],
                                           isMultipleBaseFileFormatsEnabled: Boolean,
                                           hoodieFileFormat: HoodieFileFormat,
                                           instantRangeOpt: HOption[InstantRange] = HOption.empty(),
                                           @transient tableMetaClient: Option[HoodieTableMetaClient] = None,
                                           isCDC: Boolean = false)
  extends ParquetFileFormat with SparkAdapterSupport with HoodieFormatTrait with Logging with Serializable {

  private lazy val schema = tableSchema.schema

  private lazy val hasTimestampMillisFieldInTableSchema = HoodieSchemaRepair.hasTimestampMillisField(schema)
  private lazy val supportBatchWithTableSchema = HoodieSparkUtils.gteqSpark3_5 || !hasTimestampMillisFieldInTableSchema
  /**
   * Returns the base file format's short name so that Spark's nested predicate pushdown allowlist
   * (spark.sql.optimizer.nestedPredicatePushdown.supportedFileSources, default "parquet,orc")
   * matches on every read path. Tables with multiple base file formats report "parquet", since
   * both the Parquet and ORC filter translation resolve nested column names. Other formats (Lance,
   * Vortex) report their own name, which keeps them off the default allowlist.
   */
  override def shortName(): String = {
    if (isMultipleBaseFileFormatsEnabled || hoodieFileFormat == null) {
      "parquet"
    } else {
      hoodieFileFormat.name().toLowerCase(Locale.ROOT)
    }
  }

  override def toString: String = "HoodieFileGroupReaderBasedFileFormat"

  def getRequiredFilters: Seq[Filter] = requiredFilters

  /** The instant a scan reads up to: the time travel instant, else the latest completed instant of `metaClient`. */
  def getQueryTimestamp(metaClient: HoodieTableMetaClient): String = specifiedQueryTimestamp.getOrElse(
    toScalaOption(metaClient.getCommitsAndCompactionTimeline.filterCompletedInstants.lastInstant)
      .map(_.requestedTime).getOrElse(HoodieTimeline.INIT_INSTANT_TS))

  def isMORTable: Boolean = isMOR

  def isIncrementalQuery: Boolean = isIncremental

  def isBootstrapTable: Boolean = isBootstrap

  def isMultipleBaseFileFormats: Boolean = isMultipleBaseFileFormatsEnabled

  /** Whether this read merges log records into the base file by row position. */
  def usesRecordPositions: Boolean = shouldUseRecordPosition

  def hasTimestampMillisField: Boolean = hasTimestampMillisFieldInTableSchema

  private val sanitizedTableName = HoodieSchemaUtils.getRecordQualifiedName(tableName)

  private def evaluateRequiredFiltersPerRow: Boolean = requiredFilters.nonEmpty && !requiredFiltersAppliedInPlan

  /**
   * Cached result of vector column detection keyed by schema identity.
   * Avoids re-parsing metadata on repeated supportBatch calls with the same schema.
   */
  @transient private var cachedVectorDetection: (StructType, Map[Int, HoodieSchema.Vector]) = _

  private def detectVectorColumnsCached(schema: StructType): Map[Int, HoodieSchema.Vector] = {
    if (cachedVectorDetection != null && (cachedVectorDetection._1 eq schema)) {
      cachedVectorDetection._2
    } else {
      val result = detectVectorColumns(schema)
      cachedVectorDetection = (schema, result)
      result
    }
  }

  /**
   * True when `dataType` itself, or anything it nests, satisfies `predicate`. A struct that
   * matches is reported without descending into it, so a variant projection struct is answered
   * as one type rather than as its pushed-down extraction fields.
   */
  private def containsType(dataType: DataType, predicate: DataType => Boolean): Boolean = {
    predicate(dataType) || (dataType match {
      case s: StructType => s.fields.exists(f => containsType(f.dataType, predicate))
      case a: ArrayType => containsType(a.elementType, predicate)
      case m: MapType => containsType(m.valueType, predicate)
      case _ => false
    })
  }

  private def isVariantProjection(dataType: DataType): Boolean = dataType match {
    case s: StructType => sparkAdapter.isVariantProjectionStruct(s)
    case _ => false
  }

  /**
   * Whether the base-file reader may use a vectorized reader for a scan whose output schema is `schema`.
   *
   * This is a pure function of the session conf, the schema and the table properties. No state is kept
   * between calls on purpose: Spark only calls [[supportBatch]] for scans whose schema is below
   * spark.sql.codegen.maxFields, so [[buildReaderWithPartitionValues]] must evaluate this itself for
   * the schema it is handed rather than reuse the answer given for some earlier scan.
   */
  private def canReadVectorized(sparkSession: SparkSession, schema: StructType): Boolean = {
    // Vector columns are stored as FIXED_LEN_BYTE_ARRAY in Parquet but read as ArrayType in Spark.
    // The binary→array conversion requires row-level access, so disable vectorized batch reading.
    if (detectVectorColumnsCached(schema).nonEmpty) {
      false
    } else if (schema.fields.exists(f => containsType(f.dataType, isVariantProjection))) {
      // Spark 4.1's PushVariantIntoScan rewrites a variant column to a struct of pushed-down
      // extractions. The Spark vectorized parquet reader treats this as a nested type change
      // (data column is VariantType, required is a struct) and refuses to read in vectorized
      // mode (ParquetSchemaEvolutionUtils throws). Force row-based reading on this path.
      false
    } else if (HoodieSparkUtils.gteqSpark4_1
        && schema.fields.exists(f => containsType(f.dataType, sparkAdapter.isVariantType))) {
      // #18605: Spark 4.1's vectorized variant read produces UnsafeRow encodings that SIGBUS
      // during RangePartitioner sampling. Force row-based reads. Spark 4.0 unaffected.
      //
      // Both checks above walk the schema instead of scanning top-level fields only. Spark's
      // ParquetUtils.isBatchReadSupported treats VariantType as an atomic type and, once
      // spark.sql.parquet.enableNestedColumnVectorizedReader is on - on by default since Spark
      // 3.4.0 (added in 3.3.0, off) - nested columns as batch-readable, so at stock settings a
      // variant reached the vectorized reader whenever it sat inside a struct/array/map even
      // though a top-level one did not. The SIGBUS is in the UnsafeRow encoding of the vectorized
      // variant vectors that RangePartitioner samples, and it samples WHOLE rows, so a variant
      // carried inside a struct is exposed exactly the same way under any range-partitioned query.
      // The cost is that nested-variant tables lose vectorization on 4.1+ by default, exactly as
      // top-level ones do.
      false
    } else {
      val conf = sparkSession.sessionState.conf
      val parquetBatchSupported = ParquetUtils.isBatchReadSupportedForSchema(conf, schema) && supportBatchWithTableSchema
      val orcBatchSupported = conf.orcVectorizedReaderEnabled &&
        schema.forall(s => OrcUtils.supportColumnarReads(
          s.dataType, sparkSession.sessionState.conf.orcVectorizedReaderNestedColumnEnabled))
      // TODO: Implement columnar batch reading https://github.com/apache/hudi/issues/17736
      val lanceBatchSupported = false
      // The Vortex reader returns rows only
      val vortexBatchSupported = false

      val formatSupportsBatch = if (isMultipleBaseFileFormatsEnabled) {
        parquetBatchSupported && orcBatchSupported
      } else if (hoodieFileFormat == HoodieFileFormat.PARQUET) {
        parquetBatchSupported
      } else if (hoodieFileFormat == HoodieFileFormat.ORC) {
        orcBatchSupported
      } else if (hoodieFileFormat == HoodieFileFormat.LANCE) {
        lanceBatchSupported
      } else if (hoodieFileFormat == HoodieFileFormat.VORTEX) {
        vortexBatchSupported
      } else {
        throw new HoodieNotSupportedException("Unsupported file format: " + hoodieFileFormat)
      }
      // MOR incremental embeds file slices that may contain log files requiring row-level
      // merging, and CDC rows are built by a row-based iterator that reads base files through
      // the same reader, so vectorized reading must be disabled for both. All other combinations
      // (COW snapshot, COW incremental, MOR snapshot) either have no log merging or handle it via
      // a separate non-vectorized fileGroupBaseFileReader while the base file reader stays vectorized.
      !(isIncremental && (isMOR || isCDC)) && !isBootstrap && formatSupportsBatch
    }
  }

  /**
   * Whether the table merges log records by commit time or event time with the built-in merging, so that the file
   * group reader can merge them into base file batches. Null on a deserialized format, where it is never consulted.
   */
  @transient private lazy val vectorizedMorTableSupported: Boolean =
    Option(tableMetaClient).flatten.exists { metaClient =>
      val tableConfig = metaClient.getTableConfig
      // The merge matches log records by row position or by the stored record key, and appends every partition value
      !BufferedRecordMergerFactory.needsFullRowMerge(tableConfig) && tableConfig.populateMetaFields() &&
        !LsmReaderUtils.shouldUseLsmReader(tableConfig, HoodieReaderConfig.MERGE_TYPE.defaultValue()) &&
        !tableConfig.getPartitionFields.orElse(Array.empty[String]).exists(mandatoryFields.contains)
    }

  /**
   * Whether a merge-on-read snapshot scan with output `schema` returns columnar batches, with the log records of each
   * file slice merged into its vectorized base file batches by the file group reader.
   */
  private def supportsVectorizedMor(sparkSession: SparkSession, schema: StructType): Boolean = {
    isMOR && !isIncremental && !isCDC && !isBootstrap && !isMultipleBaseFileFormatsEnabled &&
      hoodieFileFormat == HoodieFileFormat.PARQUET && requiredFilters.isEmpty && !internalSchemaOpt.isPresent &&
      sessionConf(sparkSession, HoodieReaderConfig.VECTORIZED_MOR_READ_ENABLED.key).forall(_.toBoolean) &&
      !sessionConf(sparkSession, HoodieReaderConfig.MERGE_TYPE.key).exists(_.equalsIgnoreCase(HoodieReaderConfig.REALTIME_SKIP_MERGE)) &&
      RowBatchWriter.isSupported(schema) && detectVectorColumnsCached(schema).isEmpty && vectorizedMorTableSupported
  }

  /**
   * Whether the table format stores deletes as deletion vectors; the file group reader then reads every slice with a
   * deletion vector, and a scan that returns batches needs an output schema whose rows can be written into batches.
   * Read from the meta client of the relation, which every relation passes; false for a format built without one,
   * which then plans its scans as for a table without deletion vectors.
   */
  @transient private lazy val hasDeletionVectorSupport: Boolean =
    Option(tableMetaClient).flatten.exists(_.getTableFormat.getDeletionVectorSupport.isPresent)

  /** A session setting given as `key` or, as spark-submit passes it, `spark.key`. */
  private def sessionConf(sparkSession: SparkSession, key: String): Option[String] =
    sparkSession.conf.getOption(key).orElse(sparkSession.conf.getOption("spark." + key))

  /**
   * Checks if the file format supports returning columnar batches, please refer to SPARK-40918.
   *
   * NOTE: a merge-on-read scan returns batches only where [[supportsVectorizedMor]] holds; otherwise slices with
   * log files are merged row by row and the scan returns rows.
   */
  override def supportBatch(sparkSession: SparkSession, schema: StructType): Boolean = {
    val vectorized = canReadVectorized(sparkSession, schema)
    // Required filters (the commit-time range of an incremental query) must hold for every row, but the
    // vectorized reader only uses them to prune row groups. Unless the plan already filters on them, return
    // rows rather than batches so that the base file read can evaluate them row by row; decoding stays vectorized.
    val returningBatch = vectorized && !evaluateRequiredFiltersPerRow && (!isMOR || supportsVectorizedMor(sparkSession, schema)) &&
      (!hasDeletionVectorSupport || RowBatchWriter.isSupported(schema) && detectVectorColumnsCached(schema).isEmpty)
    logDebug(s"supportReturningBatch: $returningBatch, supportVectorizedRead: $vectorized, " +
      s"isIncremental: $isIncremental, isCDC: $isCDC, isBootstrap: $isBootstrap, isMOR: $isMOR")
    returningBatch
  }

  //for partition columns that we read from the file, we don't want them to be constant column vectors so we
  //modify the vector types in this scenario
  override def vectorTypes(requiredSchema: StructType,
                           partitionSchema: StructType,
                           sqlConf: SQLConf): Option[Seq[String]] = {
    val originalVectorTypes = super.vectorTypes(requiredSchema, partitionSchema, sqlConf)
    if (isMOR || hasDeletionVectorSupport) {
      // A merge-on-read batch mixes the Parquet reader's vectors with row-id views and vectors written from log rows,
      // and a batch of a slice with a deletion vector is such a view or is written from rows, so the generated code
      // reads them through the ColumnVector interface
      None
    } else if (mandatoryFields.isEmpty) {
      originalVectorTypes
    } else {
      val regularVectorType = if (!sqlConf.offHeapColumnVectorEnabled) {
        classOf[OnHeapColumnVector].getName
      } else {
        classOf[OffHeapColumnVector].getName
      }
      originalVectorTypes.map {
        o: Seq[String] => o.zipWithIndex.map(a => {
          val isPartitionField = a._2 >= requiredSchema.length
          if (isPartitionField
            && {
              val fieldName = partitionSchema.fields(a._2 - requiredSchema.length).name
              mandatoryFields.contains(fieldName) && !isNestedPartitionField(fieldName)
            }) {
            regularVectorType
          } else {
            a._1
          }
        })
      }
    }
  }

  private lazy val internalSchemaOpt: HOption[InternalSchema] = if (tableSchema.internalSchema.isEmpty) {
    HOption.empty()
  } else {
    HOption.of(tableSchema.internalSchema.get)
  }

  override def isSplitable(sparkSession: SparkSession,
                           options: Map[String, String],
                           path: Path): Boolean = {
    // NOTE: When we have and only the base file that needs to be read with normal reading mode,
    // we can consider the current format to be equivalent to `org.apache.spark.sql.execution.datasources.parquet.ParquetFormat`.
    // Naturally, we can maintain the same `isSplitable` logic as the upper-level format.
    // This will enable us to take advantage of spark's file splitting capability.
    // For overly large single files, we can use multiple concurrent tasks to read them, thereby reducing the overall job reading time consumption
    val superSplitable = super.isSplitable(sparkSession, options, path)
    val isLance = hoodieFileFormat == HoodieFileFormat.LANCE
    // COW incremental reads have no log files to merge, so file splitting is safe.
    // MOR, CDC and bootstrap reads need to disable splitting.
    val splitable = !isMOR && !isCDC && !isBootstrap && !isLance && superSplitable
    logDebug(s"isSplitable: $splitable, super.isSplitable: $superSplitable, isMOR: $isMOR, isIncremental: $isIncremental, " +
      s"isCDC: $isCDC, isBootstrap: $isBootstrap")
    splitable
  }

  override def buildReaderWithPartitionValues(spark: SparkSession,
                                              dataStructType: StructType,
                                              partitionSchema: StructType,
                                              requiredSchema: StructType,
                                              filters: Seq[Filter],
                                              options: Map[String, String],
                                              hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    // Driver side, once per scan: Spark 4.0 cannot read a PushVariantIntoScan projection struct and
    // has to fail here rather than in the schema-change path (#20032). Checked on the data schema:
    // the rule rewrites every variant column of the relation, into a placeholder struct when the
    // query never reads it, so a scan that requires no variant still carries the rewrite there.
    sparkAdapter.validateVariantProjectionReadable(dataStructType)
    val outputSchema = StructType(requiredSchema.fields ++ partitionSchema.fields)
    val isCount = requiredSchema.isEmpty && !isMOR && !isIncremental
    // Spark planner only adds the user-provided predicates (from `WHERE` clause or `.filter()`)
    // to `filters`; the `requiredFilters` from `HoodieBaseHadoopFsRelationFactory#getRequiredFilters`
    // are not visible to the planner, thus the `requiredSchema` passed by Spark can miss the
    // columns in `requiredFilters`.  This happens for incremental query where `requiredFilters`
    // is present.  To allow correct projection and filtering, the columns from `requiredFilters`
    // are added back to the `readRequiredSchema` for reading the file.
    val filterOnlyFields = requiredFilters.flatMap(_.references).distinct
      .filterNot(name => requiredSchema.fieldNames.contains(name) || partitionSchema.fieldNames.contains(name))
      .flatMap(name => dataStructType.fields.find(_.name == name))
    val readRequiredSchema = StructType(requiredSchema.fields ++ filterOnlyFields)
    val augmentedStorageConf = new HadoopStorageConfiguration(hadoopConf).getInline
    setSchemaEvolutionConfigs(augmentedStorageConf)
    augmentedStorageConf.set(ENABLE_LOGICAL_TIMESTAMP_REPAIR, hasTimestampMillisFieldInTableSchema.toString)
    // Nested partition columns (e.g. "nested_record.level") are never read from the data file: the
    // flattened dotted name is not a valid top-level field and the value is materialized from the
    // partition path. Always keep them in the appended ("remaining") partition fields so they are
    // not converted into a top-level Avro field below, which would fail Avro name validation.
    val (remainingPartitionSchemaArr, fixedPartitionIndexesArr) = partitionSchema.fields.toSeq.zipWithIndex.filter(p => !mandatoryFields.contains(p._1.name) || isNestedPartitionField(p._1.name)).unzip

    // The schema of the partition cols we want to append the value instead of reading from the file
    val remainingPartitionSchema = StructType(remainingPartitionSchemaArr)

    // index positions of the remainingPartitionSchema fields in partitionSchema
    val fixedPartitionIndexes = fixedPartitionIndexesArr.toSet

    // schema that we want fg reader to output to us
    val exclusionFields = new java.util.HashSet[String]()
    exclusionFields.add("op")
    partitionSchema.fields.foreach(f => exclusionFields.add(f.name))
    val requestedStructType = StructType(readRequiredSchema.fields ++ partitionSchema.fields.filter(f => mandatoryFields.contains(f.name) && !isNestedPartitionField(f.name)))
    val requestedSchema = HoodieSchemaUtils.pruneDataSchema(schema, HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(requestedStructType, sanitizedTableName), exclusionFields)
    // The reader emits requestedSchema -- FileGroupReaderSchemaHandler projects its merged rows back
    // down to it -- and that is wider than requestedStructType wherever pruneDataSchema had to keep a
    // column whole: a union (a member0..memberN struct on the Spark side), a BLOB or a VARIANT that
    // Spark's nested schema pruning asked only some inner fields of. Bind the output projection to the
    // emitted shape rather than to what was asked for, so it resolves by name and drops the rest; a
    // field the reader does not widen keeps the requested type, which is what it already had.
    val readerStructType = HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(requestedSchema)
    val requestedFieldsByName = requestedStructType.fields.map(f => f.name -> f).toMap
    val projectionInputSchema = StructType(readerStructType.fields.map { readerField =>
      requestedFieldsByName.get(readerField.name) match {
        case Some(f) if !SparkSchemaTransformUtils.needsNestedPruning(readerField.dataType, f.dataType) => f
        case _ => readerField
      }
    })
    val dataStructTypeWithMandatoryPartitionFields = StructType(dataStructType.fields ++ partitionSchema.fields.filter(f => mandatoryFields.contains(f.name) && !isNestedPartitionField(f.name)))
    val dataSchema = HoodieSchemaUtils.pruneDataSchema(schema, HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(dataStructTypeWithMandatoryPartitionFields, sanitizedTableName), exclusionFields)

    // Decide per scan: Spark skips supportBatch for scans wider than spark.sql.codegen.maxFields.
    // Never write it to spark.sql.parquet.enableVectorizedReader: Spark uses that conf to decide whether to
    // convert the scan output to UnsafeRow, and skipping the conversion for vectorized rows fails.
    val vectorizedRead = canReadVectorized(spark, outputSchema)

    val baseFileReader = spark.sparkContext.broadcast(buildBaseFileReader(spark, options, augmentedStorageConf.unwrap(), dataStructType, vectorizedRead))
    // The relation's meta client carries the timeline the scan was planned against; build one only when the
    // format is used without a relation. The field is null rather than None on a deserialized format.
    val metaClient: HoodieTableMetaClient = Option(tableMetaClient).flatten.getOrElse(HoodieTableMetaClient
      .builder().setConf(augmentedStorageConf).setBasePath(tablePath).build)
    val deletionVectorSupport = metaClient.getTableFormat.getDeletionVectorSupport.orElse(null)
    // A slice with a deletion vector is read through the file group reader even on a copy-on-write table, which
    // falls back to a row-based read where it cannot skip the deleted rows in batches
    val fileGroupBaseFileReader = if ((isMOR || deletionVectorSupport != null) && vectorizedRead) {
      // The row-based merge of the file group reader reads base files row by row; its vectorized merge reads them
      // with baseFileReader
      spark.sparkContext.broadcast(buildBaseFileReader(spark, options, augmentedStorageConf.unwrap(), dataStructType, enableVectorizedRead = false))
    } else {
      baseFileReader
    }

    val broadcastedStorageConf = spark.sparkContext.broadcast(new SerializableConfiguration(augmentedStorageConf.unwrap()))
    val cdcProps: TypedProperties = HoodieFileIndex.getConfigProperties(spark, options, null)
    cdcProps.setProperty(HoodieTableConfig.HOODIE_TABLE_NAME_KEY, tableName)

    val engineContext = new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext))
    val maxMemoryPerCompaction = MergeUtils.getMaxMemoryPerCompaction(engineContext.getTaskContextSupplier, options.asJava)

    // Only a MOR scan is given log files, the only files checked against the committed instants or resolved
    // through schema versions; base files resolve their schema-on-read versions in the parquet reader.
    val tableState = TableState.snapshotOf(metaClient, isMOR, isMOR && internalSchemaOpt.isPresent)
    val queryTimestamp = getQueryTimestamp(metaClient)
    val readerProps = TypedProperties.copy(metaClient.getTableConfig.getProps)
    options.foreach(kv => readerProps.setProperty(kv._1, kv._2))
    readerProps.put(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), String.valueOf(maxMemoryPerCompaction))
    // A merge-on-read scan that returns batches needs every file slice as batches, including slices with log files,
    // and so does any scan of a table with deletion vectors, for its slices with one. Without the scan's decision in
    // the options, it is recomputed the way supportBatch made it.
    val scanReturnsBatch = (isMOR || deletionVectorSupport != null) && options.get(FileFormat.OPTION_RETURNING_BATCH).map(_.toBoolean)
      .getOrElse(supportBatch(spark, outputSchema))
    readerProps.setProperty(HoodieFileGroupReaderFunction.SCAN_RETURNS_BATCH_KEY, scanReturnsBatch.toString)
    Seq(HoodieReaderConfig.VECTORIZED_MOR_READ_ENABLED.key, HoodieReaderConfig.VECTORIZED_MOR_READ_MAX_LOG_RECORDS.key,
      HoodieReaderConfig.LOG_READ_AHEAD_BYTES.key, HoodieReaderConfig.LOG_READ_AHEAD_EXECUTOR_BYTES.key).foreach { key =>
      if (!options.contains(key)) {
        sessionConf(spark, key).foreach(readerProps.setProperty(key, _))
      }
    }
    // The scan drops deleted rows without looking at their keys, so a position-based merge under commit-time
    // ordering takes the positions of a delete block from its header and skips reading the block content
    val skipDeleteBlockContentKey = PositionBasedFileGroupRecordBuffer.SKIP_DELETE_BLOCK_CONTENT
    if (!options.contains(skipDeleteBlockContentKey)) {
      readerProps.setProperty(skipDeleteBlockContentKey, sessionConf(spark, skipDeleteBlockContentKey).getOrElse("true"))
    }

    val (baseReadRequiredSchema, readVectorColumns) = withVectorRewrite(readRequiredSchema)
    val baseFileReadSchemas = if (readVectorColumns.nonEmpty) {
      val (baseOutputSchema, outputVectorColumns) = withVectorRewrite(outputSchema)
      BaseFileReadSchemas(baseReadRequiredSchema, readVectorColumns, baseOutputSchema, outputVectorColumns,
        withVectorRewrite(requestedStructType)._1)
    } else {
      BaseFileReadSchemas(baseReadRequiredSchema, readVectorColumns, outputSchema, Map.empty, requestedStructType)
    }

    val state = new HoodieFileGroupReadState(tableState, tableSchema, queryTimestamp, readerProps, cdcProps,
      dataSchema, requestedSchema, internalSchemaOpt, instantRangeOpt, shouldUseRecordPosition, isCount, filters,
      requiredFilters, requiredSchema, partitionSchema, remainingPartitionSchema, fixedPartitionIndexes, outputSchema,
      projectionInputSchema, baseFileReadSchemas, evaluateRequiredFiltersPerRow, deletionVectorSupport)
    new HoodieFileGroupReaderFunction(baseFileReader, fileGroupBaseFileReader, broadcastedStorageConf,
      spark.sparkContext.broadcast(JavaSerializedValue(state)))
  }

  private def buildBaseFileReader(spark: SparkSession,
                                  options: Map[String, String],
                                  configuration: Configuration,
                                  dataSchema: StructType,
                                  enableVectorizedRead: Boolean): SparkColumnarFileReader = {
    if (isMultipleBaseFileFormatsEnabled) {
      val parquetReader = sparkAdapter.createParquetFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration)
      val orcReader = sparkAdapter.createOrcFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration, dataSchema)
      val lanceReader = sparkAdapter.createLanceFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration).orNull
      val vortexReader = sparkAdapter.createVortexFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration).orNull
      new MultipleColumnarFileFormatReader(parquetReader, orcReader, lanceReader, vortexReader)
    } else if (hoodieFileFormat == HoodieFileFormat.PARQUET) {
      sparkAdapter.createParquetFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration)
    } else if (hoodieFileFormat == HoodieFileFormat.ORC) {
      sparkAdapter.createOrcFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration, dataSchema)
    } else if (hoodieFileFormat == HoodieFileFormat.LANCE) {
      sparkAdapter.createLanceFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration).orNull
    } else if (hoodieFileFormat == HoodieFileFormat.VORTEX) {
      sparkAdapter.createVortexFileReader(enableVectorizedRead, spark.sessionState.conf, options, configuration).orNull
    } else {
      throw new HoodieNotSupportedException("Unsupported file format: " + hoodieFileFormat)
    }
  }

  private def setSchemaEvolutionConfigs(conf: StorageConfiguration[Configuration]): Unit = {
    if (internalSchemaOpt.isPresent) {
      conf.set(SparkInternalSchemaConverter.HOODIE_TABLE_PATH, tablePath)
      conf.set(SparkInternalSchemaConverter.HOODIE_VALID_COMMITS_LIST, validCommits)
    }
  }

  private def detectVectorColumns(schema: StructType): Map[Int, HoodieSchema.Vector] =
    SparkFileFormatInternalRowReaderContext.detectVectorColumnsFromMetadata(schema)

  private def replaceVectorFieldsWithBinary(schema: StructType, vectorCols: Map[Int, HoodieSchema.Vector]): StructType =
    SparkFileFormatInternalRowReaderContext.replaceVectorColumnsWithBinary(schema, vectorCols)

  /**
   * Detects vector columns and replaces them with BinaryType in one step.
   *
   * <p>The BinaryType rewrite is Parquet-specific: Hudi stores VECTOR columns as
   * FIXED_LEN_BYTE_ARRAY in Parquet, so the reader must see BinaryType and the raw
   * bytes are post-converted back to ArrayType. Other formats (e.g. Lance) encode
   * vectors natively as Arrow FixedSizeList and return ArrayType directly, so the
   * rewrite would introduce a spurious ArrayType→BinaryType cast during schema
   * evolution and break the read. Skip the rewrite for those formats.
   *
   * @return (modified schema with BinaryType for vectors, vector column ordinal map)
   */
  private def withVectorRewrite(schema: StructType): (StructType, Map[Int, HoodieSchema.Vector]) = {
    // Only Parquet needs the BinaryType rewrite; other formats (Lance) return ArrayType natively.
    if (hoodieFileFormat != HoodieFileFormat.PARQUET) {
      (schema, Map.empty[Int, HoodieSchema.Vector])
    } else {
      val vecs = detectVectorColumns(schema)
      if (vecs.isEmpty) {
        (schema, vecs)
      } else {
        (replaceVectorFieldsWithBinary(schema, vecs), vecs)
      }
    }
  }

  /**
   * A partition column whose name is a nested field path (e.g. "nested_record.level") cannot be
   * read from the data file as a flat top-level column, nor converted into a top-level Avro field
   * (Avro rejects '.' in names). Its value is always materialized from the partition path, so such
   * fields are treated as appended partition fields rather than read from the file.
   */
  private def isNestedPartitionField(name: String): Boolean = name.contains(".")

  override def inferSchema(sparkSession: SparkSession, options: Map[String, String], files: Seq[FileStatus]): Option[StructType] = {
    if (isMultipleBaseFileFormatsEnabled || hoodieFileFormat == HoodieFileFormat.PARQUET) {
      ParquetUtils.inferSchema(sparkSession, options, files)
    } else {
      OrcUtils.inferSchema(sparkSession, files, options)
    }
  }

  override def prepareWrite(sparkSession: SparkSession, job: Job, options: Map[String, String], dataSchema: StructType): OutputWriterFactory = {
    throw new HoodieNotSupportedException("HoodieFileGroupReaderBasedFileFormat does not support writing")
  }
}
