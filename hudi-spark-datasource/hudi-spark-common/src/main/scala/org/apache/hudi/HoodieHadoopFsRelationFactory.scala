/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi

import org.apache.hudi.HoodieBaseRelation.{convertToHoodieSchema, isSchemaEvolutionEnabledOnRead}
import org.apache.hudi.HoodieConversionUtils.toScalaOption
import org.apache.hudi.cdc.HoodieCDCFileIndex
import org.apache.hudi.common.config.HoodieReaderConfig
import org.apache.hudi.common.model.HoodieRecord
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.schema.internal.InternalSchema
import org.apache.hudi.common.schema.internal.convert.InternalSchemaConverter
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, TableSchemaResolver}
import org.apache.hudi.common.table.log.InstantRange
import org.apache.hudi.common.table.log.InstantRange.RangeType
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.common.util.StringUtils.isNullOrEmpty
import org.apache.hudi.exception.HoodieException
import org.apache.hudi.keygen.{CustomAvroKeyGenerator, CustomKeyGenerator, TimestampBasedAvroKeyGenerator, TimestampBasedKeyGenerator}
import org.apache.hudi.storage.StoragePath

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{SparkSession, SQLContext}
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.parquet.HoodieFileGroupReaderBasedFileFormat
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType

import scala.collection.JavaConverters._
import scala.util.{Failure, Success, Try}

trait HoodieHadoopFsRelationFactory {
  def build(): HadoopFsRelation
  def buildFileIndex(): FileIndex
  def buildFileFormat(): FileFormat
  def buildPartitionSchema(): StructType
  def buildDataSchema(): StructType
  def buildBucketSpec(): Option[BucketSpec]
  def buildOptions(): Map[String, String]
}

abstract class HoodieBaseHadoopFsRelationFactory(val sqlContext: SQLContext,
                                                 val metaClient: HoodieTableMetaClient,
                                                 val options: Map[String, String],
                                                 val schemaSpec: Option[StructType],
                                                 val isBootstrap: Boolean
                                                ) extends SparkAdapterSupport with HoodieHadoopFsRelationFactory with Logging {
  protected lazy val sparkSession: SparkSession = sqlContext.sparkSession
  protected lazy val optParams: Map[String, String] = options

  private lazy val resolver: Resolver = sparkSession.sessionState.analyzer.resolver
  private lazy val metaFieldNames: Set[String] = HoodieRecord.HOODIE_META_COLUMNS.asScala.toSet

  private lazy val tableName: String = metaClient.getTableConfig.getTableName
  private lazy val tableConfig: HoodieTableConfig = metaClient.getTableConfig
  private lazy val basePath: StoragePath = metaClient.getBasePath
  private lazy val partitionColumns: Array[String] = tableConfig.getPartitionFields.orElse(Array.empty)

  // very much not recommended to use a partition column as the precombine
  private lazy val partitionColumnsHasPrecombine = orderingFields.nonEmpty && partitionColumns.exists(col => orderingFields.contains(col))

  private lazy val keygenTypeHasVariablePartitionCols = isTimestampKeygen || isCustomKeygen

  private lazy val isTimestampKeygen = !isNullOrEmpty(tableConfig.getKeyGeneratorClassName) &&
    (tableConfig.getKeyGeneratorClassName.equals(classOf[TimestampBasedKeyGenerator].getName) ||
    tableConfig.getKeyGeneratorClassName.equals(classOf[TimestampBasedAvroKeyGenerator].getName))

  private lazy val isCustomKeygen = !isNullOrEmpty(tableConfig.getKeyGeneratorClassName) &&
    (tableConfig.getKeyGeneratorClassName.equals(classOf[CustomKeyGenerator].getName) ||
    tableConfig.getKeyGeneratorClassName.equals(classOf[CustomAvroKeyGenerator].getName))

  private lazy val variableTimestampKeygenPartitionCols: Seq[String] = if (isTimestampKeygen) {
    tableConfig.getPartitionFields.orElse(Array.empty).toSeq
  } else if (isCustomKeygen) {
    val timestampFieldsOpt = CustomAvroKeyGenerator.getTimestampFields(tableConfig)
    if (timestampFieldsOpt.isPresent) {
      timestampFieldsOpt.get().asScala.toSeq
    } else {
      // timestamp fields above are determined using partition type
      // For older tables the partition type may not be available so falling back to partition fields in those cases
      tableConfig.getPartitionFields.orElse(Array.empty).toSeq
    }
  } else {
    Seq.empty
  }

  protected lazy val partitionColumnsToRead: Seq[String] = {
    if (shouldExtractPartitionValuesFromPartitionPath) {
      Seq.empty
    } else if (partitionColumnsHasPrecombine) {
      logWarning(s"Not recommended for field '${orderingFields}' to be both precombine and partition")
      if (keygenTypeHasVariablePartitionCols) {
        // still need to read any timestamp/custom keygen timestamp columns
        if (variableTimestampKeygenPartitionCols.exists(col => orderingFields.contains(col))) {
          // precombine is already included in the list
          variableTimestampKeygenPartitionCols
        } else {
          // precombine is not included in the list so we append it
          variableTimestampKeygenPartitionCols ++ orderingFields
        }
      } else {
        // not timestamp/custom keygen so just need to read precombine
        orderingFields
      }
    } else if (keygenTypeHasVariablePartitionCols) {
      variableTimestampKeygenPartitionCols
    } else {
      Seq.empty
    }
  }

  protected lazy val (tableSchema: HoodieSchema, internalSchemaOpt: Option[InternalSchema]) = {
    val schemaResolver = new TableSchemaResolver(metaClient)
    val internalSchemaOpt = if (!isSchemaEvolutionEnabledOnRead(optParams, sparkSession)) {
      None
    } else {
      Try {
        specifiedQueryTimestamp.map(schemaResolver.getTableInternalSchemaFromCommitMetadata)
          .getOrElse(schemaResolver.getTableInternalSchemaFromCommitMetadata)
      } match {
        case Success(internalSchemaOpt) => toScalaOption(internalSchemaOpt)
        case Failure(e) =>
          None
      }
    }

    val (name, namespace) = HoodieSchemaConversionUtils.getRecordNameAndNamespace(tableName)
    val schema: HoodieSchema = internalSchemaOpt.map { is =>
      InternalSchemaConverter.convert(is, namespace + "." + name)
    } orElse {
      specifiedQueryTimestamp.map(schemaResolver.getTableSchema)
    } orElse {
      schemaSpec.map(s => convertToHoodieSchema(s, tableName))
    } getOrElse {
      Try(schemaResolver.getTableSchema) match {
        case Success(schema) => schema
        case Failure(e) => throw e
      }
    }

    (schema, internalSchemaOpt)
  }

  private lazy val validCommits: String = if (internalSchemaOpt.nonEmpty) {
    val instantFileNameGenerator = metaClient.getTimelineLayout.getInstantFileNameGenerator
    timeline.getInstants.iterator.asScala.map(instant => instantFileNameGenerator.getFileName(instant)).mkString(",")
  } else {
    ""
  }

  protected lazy val tableStructSchema: StructType = {
    // UPDATE and MERGE INTO commit the schema of the relation, and the cache behind
    // convertHoodieSchemaToStructType ignores field docs, so it can return outdated comments
    val converted = HoodieSchemaConversionUtils.convertHoodieSchemaToDataType(tableSchema).asInstanceOf[StructType]
    val metaFieldMetadata = sparkAdapter.createCatalystMetadataForMetaField

    // NOTE: Here we annotate meta-fields with corresponding metadata such that Spark (>= 3.2)
    //       is able to recognize such fields as meta-fields
    StructType(converted.map { field =>
      if (metaFieldNames.exists(metaFieldName => resolver(metaFieldName, field.name))) {
        field.copy(metadata = metaFieldMetadata)
      } else {
        field
      }
    })
  }

  protected lazy val orderingFields: List[String] = {
    val tablePrecombineFields = tableConfig.getOrderingFields
    if (tablePrecombineFields.isEmpty) {
      DataSourceOptionsHelper.getPreCombineFields(optParams)
        .orElse(java.util.Collections.emptyList[String])
        .asScala.toList
    } else {
      tablePrecombineFields.asScala.toList
    }
  }

  private lazy val specifiedQueryTimestamp: Option[String] =
    optParams.get(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key)
      .map(HoodieSqlCommonUtils.formatQueryInstant)

  private val shouldExtractPartitionValuesFromPartitionPath: Boolean = {
    // Controls whether partition columns (which are the source for the partition path values) should
    // be omitted from persistence in the data files. On the read path it affects whether partition values (values
    // of partition columns) will be read from the data file or extracted from partition path
    val shouldOmitPartitionColumns = metaClient.getTableConfig.shouldDropPartitionColumns && partitionColumns.nonEmpty
    val shouldExtractPartitionValueFromPath =
      optParams.getOrElse(DataSourceReadOptions.EXTRACT_PARTITION_VALUES_FROM_PARTITION_PATH.key,
        DataSourceReadOptions.EXTRACT_PARTITION_VALUES_FROM_PARTITION_PATH.defaultValue.toString).toBoolean
    shouldOmitPartitionColumns || shouldExtractPartitionValueFromPath || isBootstrap
  }

  private lazy val shouldUseRecordPosition: Boolean = checkIfPositionalMergingEnabled()

  private lazy val timeline: HoodieTimeline =
  // NOTE: We're including compaction here since it's not considering a "commit" operation
    metaClient.getCommitsAndCompactionTimeline.filterCompletedInstants

  private def checkIfPositionalMergingEnabled(): Boolean = {
    if (!HoodieSparkUtils.gteqSpark3_5) {
      false
    } else {
      val configKey = HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS.key
      optParams.getOrElse(configKey,
        sqlContext.getConf(configKey, HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS.defaultValue.toString)).toBoolean
    }
  }

  protected lazy val fileStatusCache: FileStatusCache = FileStatusCache.getOrCreate(sparkSession)

  protected def getMandatoryFields: Seq[String] = partitionColumnsToRead

  protected def isMOR: Boolean

  protected def isIncremental: Boolean

  protected def getRequiredFilters: Seq[Filter]

  /** Requested-time range to apply before file-group record merging, when required by the query. */
  protected def getInstantRange: HOption[InstantRange] = HOption.empty()

  /** Bounds of the full-file-slice merge of an incremental query, when it is enabled. */
  protected def getFullFileSliceMergeBounds: Option[IncrementalMergeBounds] = None

  protected def isCDC: Boolean = false

  override def buildFileFormat(): FileFormat = {
    val tableConfig = metaClient.getTableConfig
    new HoodieFileGroupReaderBasedFileFormat(basePath.toString,
      HoodieTableSchema(tableStructSchema, tableSchema, internalSchemaOpt),
      tableConfig.getTableName, specifiedQueryTimestamp, getMandatoryFields, isMOR, isBootstrap,
      isIncremental, validCommits, shouldUseRecordPosition, getRequiredFilters,
      tableConfig.isMultipleBaseFileFormatsEnabled, tableConfig.getBaseFileFormat, getInstantRange, Some(metaClient), isCDC,
      getFullFileSliceMergeBounds)
  }

  override def buildBucketSpec(): Option[BucketSpec] = None

  override def buildOptions(): Map[String, String] = optParams
  override def build(): HadoopFsRelation = {
    HadoopFsRelation(
      location = buildFileIndex(),
      partitionSchema = buildPartitionSchema(),
      dataSchema = buildDataSchema(),
      bucketSpec = buildBucketSpec(),
      fileFormat = buildFileFormat(),
      options = buildOptions())(sparkSession)
  }
}

class HoodieMergeOnReadSnapshotHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                       override val metaClient: HoodieTableMetaClient,
                                                       override val options: Map[String, String],
                                                       override val schemaSpec: Option[StructType],
                                                       isBootstrap: Boolean)
  extends HoodieBaseHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {
  private val fileIndex: HoodieFileIndex = new HoodieFileIndex(
    sparkSession,
    metaClient,
    Some(tableStructSchema),
    optParams,
    fileStatusCache,
    includeLogFiles = true,
    shouldEmbedFileSlices = true)

  override def buildFileIndex(): FileIndex = fileIndex

  override protected def isMOR: Boolean = true

  override protected def isIncremental: Boolean = false

  override protected def getRequiredFilters: Seq[Filter] = Seq.empty

  override def buildPartitionSchema(): StructType = fileIndex.partitionSchema

  override def buildDataSchema(): StructType = fileIndex.dataSchema
}

abstract class HoodieBaseMergeOnReadIncrementalHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                                       override val metaClient: HoodieTableMetaClient,
                                                                       override val options: Map[String, String],
                                                                       override val schemaSpec: Option[StructType],
                                                                       isBootstrap: Boolean)
  extends HoodieBaseHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {

  override protected def getMandatoryFields: Seq[String] = Seq(HoodieRecord.COMMIT_TIME_METADATA_FIELD) ++ partitionColumnsToRead

  override protected def isMOR: Boolean = true

  override protected def isIncremental: Boolean = true
}

abstract class HoodieMergeOnReadIncrementalHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                                   override val metaClient: HoodieTableMetaClient,
                                                                   override val options: Map[String, String],
                                                                   override val schemaSpec: Option[StructType],
                                                                   isBootstrap: Boolean,
                                                                   mergeOnReadIncrementalRelation: MergeOnReadIncrementalRelation)
  extends HoodieBaseMergeOnReadIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {

  private val incrementalFileIndex = new HoodieIncrementalFileIndex(
    sparkSession, metaClient, schemaSpec, options, fileStatusCache, true, mergeOnReadIncrementalRelation)

  override def buildFileIndex(): HoodieFileIndex = incrementalFileIndex

  override protected def getRequiredFilters: Seq[Filter] = incrementalFileIndex.getRequiredFilters

  override protected def getInstantRange: HOption[InstantRange] = mergeOnReadIncrementalRelation.getInstantRange

  override protected def getFullFileSliceMergeBounds: Option[IncrementalMergeBounds] =
    mergeOnReadIncrementalRelation.getFullFileSliceMergeBounds

  override def buildPartitionSchema(): StructType = incrementalFileIndex.partitionSchema

  override def buildDataSchema(): StructType = incrementalFileIndex.dataSchema
}

class HoodieMergeOnReadIncrementalHadoopFsRelationFactoryV1(override val sqlContext: SQLContext,
                                                            override val metaClient: HoodieTableMetaClient,
                                                            override val options: Map[String, String],
                                                            override val schemaSpec: Option[StructType],
                                                            isBootstrap: Boolean)
  extends HoodieMergeOnReadIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap,
    MergeOnReadIncrementalRelationV1(sqlContext, options, metaClient, schemaSpec))

class HoodieMergeOnReadIncrementalHadoopFsRelationFactoryV2(override val sqlContext: SQLContext,
                                                            override val metaClient: HoodieTableMetaClient,
                                                            override val options: Map[String, String],
                                                            override val schemaSpec: Option[StructType],
                                                            isBootstrap: Boolean,
                                                            rangeType: RangeType = RangeType.OPEN_CLOSED)
  extends HoodieMergeOnReadIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap,
    MergeOnReadIncrementalRelationV2(sqlContext, options, metaClient, schemaSpec, rangeType))

class HoodieMergeOnReadCDCHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                  override val metaClient: HoodieTableMetaClient,
                                                  override val options: Map[String, String],
                                                  override val schemaSpec: Option[StructType],
                                                  isBootstrap: Boolean,
                                                  rangeType: RangeType = RangeType.OPEN_CLOSED)
  extends HoodieBaseMergeOnReadIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {
  private val hoodieCDCFileIndex = new HoodieCDCFileIndex(
    sparkSession, metaClient, schemaSpec, options, fileStatusCache, true, rangeType)

  override def buildFileIndex(): HoodieFileIndex = hoodieCDCFileIndex

  override def buildDataSchema(): StructType = HoodieCDCFileIndex.FULL_CDC_SPARK_SCHEMA

  override def buildPartitionSchema(): StructType = StructType(Nil)

  override protected def getRequiredFilters: Seq[Filter] = Seq.empty

  override protected def isCDC: Boolean = true
}

class HoodieCopyOnWriteSnapshotHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                        override val metaClient: HoodieTableMetaClient,
                                                        override val options: Map[String, String],
                                                        override val schemaSpec: Option[StructType],
                                                        isBootstrap: Boolean)
  extends HoodieBaseHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {

  val fileIndex: HoodieFileIndex = new HoodieFileIndex(
    sparkSession,
    metaClient,
    Some(tableStructSchema),
    optParams,
    fileStatusCache,
    shouldEmbedFileSlices = true)

  override def buildFileIndex(): HoodieFileIndex = fileIndex

  override protected def isMOR: Boolean = false

  override protected def isIncremental: Boolean = false

  override protected def getRequiredFilters: Seq[Filter] = Seq.empty

  override def buildPartitionSchema(): StructType = fileIndex.partitionSchema

  override def buildDataSchema(): StructType = fileIndex.dataSchema
}

abstract class HoodieBaseCopyOnWriteIncrementalHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                                       override val metaClient: HoodieTableMetaClient,
                                                                       override val options: Map[String, String],
                                                                       override val schemaSpec: Option[StructType],
                                                                       isBootstrap: Boolean)
  extends HoodieBaseHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {

  // Incremental reads filter on _hoodie_commit_time, so a table that does not populate it can only
  // ever return nothing. Reject rather than hand back an empty result, which reads as "no new data"
  // instead of "this query cannot work here".
  //
  // The same guard exists in IncrementalRelationV1/V2, but those classes back only the streaming
  // source — a Spark datasource incremental read is served by this factory, so without this check
  // hoodie.meta.fields.mode=NONE / FILE_NAME_ONLY silently returned zero rows.
  if (!metaClient.getTableConfig.isCommitTimePopulated) {
    throw new HoodieException("Incremental queries are not supported when _hoodie_commit_time is not populated. "
      + "hoodie.meta.fields.mode is a physical-storage decision baked into files at write time, so it cannot be "
      + "changed by flipping write options, and it cannot be widened afterwards either — hudi-cli may only narrow a "
      + "mode, since existing files are never rewritten. Recreating the table is the only way to enable incremental "
      + "queries on it: create it with hoodie.meta.fields.mode=COMMIT_TIME_ONLY (or COMMIT_TIME_AND_FILE_NAME, or ALL).")
  }

  override protected def getMandatoryFields(): Seq[String] = Seq(HoodieRecord.RECORD_KEY_METADATA_FIELD, HoodieRecord.COMMIT_TIME_METADATA_FIELD) ++
    orderingFields ++ partitionColumnsToRead

  override protected def isMOR: Boolean = false

  override protected def isIncremental: Boolean = true

}

abstract class HoodieCopyOnWriteIncrementalHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                                       override val metaClient: HoodieTableMetaClient,
                                                                       override val options: Map[String, String],
                                                                       override val schemaSpec: Option[StructType],
                                                                       isBootstrap: Boolean,
                                                                       mergeOnReadIncrementalRelation: MergeOnReadIncrementalRelation)
  extends HoodieBaseCopyOnWriteIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {

  private val incrementalFileIndex = new HoodieIncrementalFileIndex(
    sparkSession, metaClient, schemaSpec, options, fileStatusCache, false, mergeOnReadIncrementalRelation)

  override def buildFileIndex(): HoodieFileIndex = incrementalFileIndex

  override protected def getRequiredFilters: Seq[Filter] = incrementalFileIndex.getRequiredFilters

  override def buildPartitionSchema(): StructType = incrementalFileIndex.partitionSchema

  override def buildDataSchema(): StructType = incrementalFileIndex.dataSchema
}

class HoodieCopyOnWriteIncrementalHadoopFsRelationFactoryV1(override val sqlContext: SQLContext,
                                                            override val metaClient: HoodieTableMetaClient,
                                                            override val options: Map[String, String],
                                                            override val schemaSpec: Option[StructType],
                                                            isBootstrap: Boolean)
extends HoodieCopyOnWriteIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap,
  MergeOnReadIncrementalRelationV1(sqlContext, options, metaClient, schemaSpec))

class HoodieCopyOnWriteIncrementalHadoopFsRelationFactoryV2(override val sqlContext: SQLContext,
                                                            override val metaClient: HoodieTableMetaClient,
                                                            override val options: Map[String, String],
                                                            override val schemaSpec: Option[StructType],
                                                            isBootstrap: Boolean,
                                                            rangeType: RangeType = RangeType.OPEN_CLOSED)
  extends HoodieCopyOnWriteIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap,
    MergeOnReadIncrementalRelationV2(sqlContext, options, metaClient, schemaSpec, rangeType))

class HoodieCopyOnWriteCDCHadoopFsRelationFactory(override val sqlContext: SQLContext,
                                                  override val metaClient: HoodieTableMetaClient,
                                                  override val options: Map[String, String],
                                                  override val schemaSpec: Option[StructType],
                                                  isBootstrap: Boolean,
                                                  rangeType: RangeType = RangeType.OPEN_CLOSED)
  extends HoodieBaseCopyOnWriteIncrementalHadoopFsRelationFactory(sqlContext, metaClient, options, schemaSpec, isBootstrap) {

  private val hoodieCDCFileIndex = new HoodieCDCFileIndex(
    sparkSession, metaClient, schemaSpec, options, fileStatusCache, false, rangeType)
  override def buildFileIndex(): HoodieFileIndex = hoodieCDCFileIndex

  override def buildDataSchema(): StructType = HoodieCDCFileIndex.FULL_CDC_SPARK_SCHEMA

  override def buildPartitionSchema(): StructType = StructType(Nil)

  override protected def getRequiredFilters: Seq[Filter] = Seq.empty

  override protected def isCDC: Boolean = true
}
