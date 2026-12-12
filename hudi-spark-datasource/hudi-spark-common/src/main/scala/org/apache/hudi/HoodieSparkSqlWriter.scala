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

package org.apache.hudi

import org.apache.hudi.AutoRecordKeyGenerationUtils.{mayBeValidateParamsForAutoGenerationOfRecordKeys, shouldAutoGenerateRecordKeys}
import org.apache.hudi.DataSourceOptionsHelper.fetchMissingWriteConfigsFromTableConfig
import org.apache.hudi.DataSourceUtils.SparkDataSourceWriteStatusValidator
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.HoodieConversionUtils.{toProperties, toScalaOption}
import org.apache.hudi.HoodieSchemaConversionUtils.{convertStructTypeToHoodieSchema, getRecordNameAndNamespace}
import org.apache.hudi.HoodieSparkSqlWriter.{StreamingWriteParams, WriteClientSchema}
import org.apache.hudi.HoodieSparkSqlWriterInternal.{handleInsertDuplicates, shouldDropDuplicatesForInserts, shouldFailWhenDuplicatesFound}
import org.apache.hudi.HoodieWriterUtils._
import org.apache.hudi.client.{HoodieWriteResult, SparkRDDWriteClient}
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.commit.{DatasetBucketRescaleCommitActionExecutor, DatasetBulkInsertCommitActionExecutor, DatasetBulkInsertOverwriteCommitActionExecutor, DatasetBulkInsertOverwriteTableCommitActionExecutor}
import org.apache.hudi.common.NativeTableFormat
import org.apache.hudi.common.config._
import org.apache.hudi.common.engine.HoodieEngineContext
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model._
import org.apache.hudi.common.model.HoodieTableType.{COPY_ON_WRITE, MERGE_ON_READ}
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaType, HoodieSchemaUtils => HoodieCommonSchemaUtils}
import org.apache.hudi.common.schema.internal.InternalSchema
import org.apache.hudi.common.schema.internal.convert.InternalSchemaConverter
import org.apache.hudi.common.schema.internal.utils.SerDeHelper
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.table.timeline.HoodieInstantTimeGenerator
import org.apache.hudi.common.util.{CommitUtils, ConfigUtils, Option => HOption, StringUtils}
import org.apache.hudi.common.util.ConfigUtils.getAllConfigKeys
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieIndexConfig, HoodieInternalConfig, HoodieWriteConfig}
import org.apache.hudi.config.HoodieBootstrapConfig.{BASE_PATH, INDEX_CLASS_NAME}
import org.apache.hudi.config.HoodieWriteConfig.{SPARK_SQL_MERGE_INTO_PREPPED_KEY, WRITE_TABLE_VERSION}
import org.apache.hudi.exception.{HoodieException, HoodieRecordCreationException, HoodieWriteConflictException}
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.hive.{HiveSyncConfigHolder, HiveSyncTool}
import org.apache.hudi.hive.ddl.HiveSyncMode
import org.apache.hudi.index.HoodieIndex
import org.apache.hudi.index.bucket.partition.PartitionBucketIndexUtils
import org.apache.hudi.keygen.{BaseKeyGenerator, KeyGenUtils, TimestampBasedAvroKeyGenerator, TimestampBasedKeyGenerator}
import org.apache.hudi.keygen.constant.{ComplexKeyGenEncoding, KeyGeneratorType}
import org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory
import org.apache.hudi.metadata.MetadataPartitionType
import org.apache.hudi.metrics.Metrics
import org.apache.hudi.storage.HoodieStorage
import org.apache.hudi.sync.common.HoodieSyncConfig
import org.apache.hudi.sync.common.util.SyncUtilHelpers
import org.apache.hudi.sync.common.util.SyncUtilHelpers.getHoodieMetaSyncException
import org.apache.hudi.table.action.commit.BaseWriteHelper
import org.apache.hudi.util.{SparkConfigUtils, SparkKeyGenUtils}
import org.apache.hudi.util.SparkConfigUtils.getStringWithAltKeys

import org.apache.avro.generic.GenericData
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.hive.conf.HiveConf
import org.apache.hadoop.hive.shims.ShimLoader
import org.apache.spark.{SPARK_VERSION, SparkContext}
import org.apache.spark.api.java.{JavaRDD, JavaSparkContext}
import org.apache.spark.sql._
import org.apache.spark.sql.execution.{QueryExecution, SQLExecution}
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.{BiConsumer, BiFunction}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.{Failure, Success, Try}
import scala.util.control.NoStackTrace

object HoodieSparkSqlWriter {

  case class StreamingWriteParams(hoodieTableConfigOpt: Option[HoodieTableConfig] = Option.empty,
                                  asyncCompactionTriggerFn: Option[SparkRDDWriteClient[_] => Unit] = Option.empty,
                                  asyncClusteringTriggerFn: Option[SparkRDDWriteClient[_] => Unit] = Option.empty,
                                  extraPreCommitFn: Option[BiConsumer[HoodieTableMetaClient, HoodieCommitMetadata]] = Option.empty,
                                  // When set, the caller constructs the write client from the resolved write config and owns
                                  // its lifecycle: the writer does not close it after the write.
                                  writeClientFactory: Option[(HoodieSparkEngineContext, HoodieWriteConfig) => SparkRDDWriteClient[_]] = Option.empty,
                                  // Schema the caller-owned write client was created with. The client is reused only while
                                  // it matches the schema of the write, otherwise the factory creates a new one.
                                  writeClientSchema: Option[WriteClientSchema] = Option.empty)

  /**
   * Writer schema and internal schema of a write config, captured when a write client is created. The write config
   * itself is not a stable record of them, since table services running on the client update its schema.
   */
  case class WriteClientSchema(schema: String, internalSchema: String)

  object WriteClientSchema {
    def of(writeConfig: HoodieWriteConfig): WriteClientSchema =
      WriteClientSchema(StringUtils.nullToEmpty(writeConfig.getSchema), StringUtils.nullToEmpty(writeConfig.getInternalSchema))
  }

  /**
   * Controls whether incoming batch's schema's nullability constraints should be canonicalized
   * relative to the table's schema. For ex, in case field A is marked as null-able in table's schema, but is marked
   * as non-null in the incoming batch, w/o canonicalization such write might fail as we won't be able to read existing
   * null records from the table (for updating, for ex). Note, that this config has only effect when
   * 'hoodie.datasource.write.reconcile.schema' is set to false
   *
   * NOTE: This is an internal config that is not exposed to the public
   */
  val CANONICALIZE_SCHEMA: ConfigProperty[Boolean] =
    ConfigProperty.key("hoodie.internal.write.schema.canonicalize")
      .defaultValue(true)

  /**
   * For merge into from spark-sql, we need some special handling. for eg, schema validation should be disabled
   * for writes from merge into. This config is used for internal purposes.
   */
  val SQL_MERGE_INTO_WRITES: ConfigProperty[Boolean] =
    ConfigProperty.key("hoodie.internal.sql.merge.into.writes")
      .defaultValue(false)

  /**
   * Set for a MERGE INTO that is written as an insert, which fails unless the index finds every record key the table
   * holds. This config is used for internal purposes.
   */
  val SQL_MERGE_INTO_INSERTS: ConfigProperty[Boolean] =
    ConfigProperty.key("hoodie.internal.sql.merge.into.inserts")
      .defaultValue(false)

  /**
   * For spark streaming use-cases, holds the batch Id.
   */
  val SPARK_STREAMING_BATCH_ID = "hoodie.internal.spark.streaming.batch.id"

  def write(sqlContext: SQLContext,
            mode: SaveMode,
            optParams: Map[String, String],
            sourceDf: DataFrame,
            streamingWritesParamsOpt: Option[StreamingWriteParams] = Option.empty,
            hoodieWriteClient: Option[SparkRDDWriteClient[_]] = Option.empty,
            schemaFromCatalog: Option[HoodieSchema] = Option.empty):
  (Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig) = {
    new HoodieSparkSqlWriterInternal().write(sqlContext, mode, optParams, sourceDf, streamingWritesParamsOpt, hoodieWriteClient,
      schemaFromCatalog = schemaFromCatalog)
  }

  /**
   * Writes the source rows of a MERGE INTO with the clauses of the statement evaluated on them, which the DataFrame
   * write path does. None when that path does not take the write: nothing is started for it then, and the caller
   * writes the statement another way. With falling back disabled, the write fails with the reason instead.
   */
  def writeMergeIntoClauses(sqlContext: SQLContext,
                            optParams: Map[String, String],
                            sourceDf: DataFrame,
                            schemaFromCatalog: Option[HoodieSchema],
                            mergeClauses: MergeIntoClauses):
  Option[(Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig)] = {
    try {
      Some(new HoodieSparkSqlWriterInternal().write(sqlContext, SaveMode.Append, optParams, sourceDf,
        schemaFromCatalog = schemaFromCatalog, mergeClauses = Some(mergeClauses)))
    } catch {
      case _: MergeIntoClausesNotWritten => None
    }
  }

  /** Raised, before anything is started, for a write whose MERGE INTO clauses the DataFrame write path does not take. */
  private[hudi] class MergeIntoClausesNotWritten extends RuntimeException with NoStackTrace

  def bootstrap(sqlContext: SQLContext,
                mode: SaveMode,
                optParams: Map[String, String],
                df: DataFrame,
                hoodieTableConfigOpt: Option[HoodieTableConfig] = Option.empty,
                streamingWritesParamsOpt: Option[StreamingWriteParams] = Option.empty,
                hoodieWriteClient: Option[SparkRDDWriteClient[_]] = Option.empty): Boolean = {
    new HoodieSparkSqlWriterInternal().bootstrap(sqlContext, mode, optParams, df, hoodieTableConfigOpt, streamingWritesParamsOpt, hoodieWriteClient)
  }

  def cleanup(): Unit = {
    Metrics.shutdownAllMetrics()
  }

  def getBulkInsertRowConfig(writerSchema: org.apache.hudi.common.util.Option[HoodieSchema], hoodieConfig: HoodieConfig,
                             basePath: String, tblName: String): HoodieWriteConfig = {
    var writerSchemaStr: String = null
    if (writerSchema.isPresent) {
      writerSchemaStr = writerSchema.get().toString
    }
    // Make opts mutable since it could be modified by tryOverrideParquetWriteLegacyFormatProperty
    val optsWithoutSchema = mutable.Map() ++ hoodieConfig.getProps.asScala
    val opts = if (writerSchema.isPresent) {
      optsWithoutSchema ++ Map(HoodieWriteConfig.AVRO_SCHEMA_STRING.key -> writerSchemaStr)
    } else {
      optsWithoutSchema
    }

    DataSourceUtils.createHoodieConfig(writerSchemaStr, basePath, tblName, opts.asJava)
  }
}

class HoodieSparkSqlWriterInternal {

  private val log = LoggerFactory.getLogger(getClass)
  private var tableExists: Boolean = false
  private var asyncCompactionTriggerFnDefined: Boolean = false
  private var asyncClusteringTriggerFnDefined: Boolean = false
  private var writeClientOwnedByCaller: Boolean = false
  // instant started by the current write and the client that started it, to stop its heartbeat if the write fails
  private var startedInstant: Option[(SparkRDDWriteClient[_], String)] = None

  def write(sqlContext: SQLContext,
            mode: SaveMode,
            optParams: Map[String, String],
            sourceDf: DataFrame,
            streamingWritesParamsOpt: Option[StreamingWriteParams] = Option.empty,
            hoodieWriteClient: Option[SparkRDDWriteClient[_]] = Option.empty,
            schemaFromCatalog: Option[HoodieSchema] = Option.empty,
            mergeClauses: Option[MergeIntoClauses] = Option.empty):
  (Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig) = {

    val retryWrite: () => (Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig) = () => {
      var succeeded = false
      var counter = 0
      val maxRetry: Integer = Integer.parseInt(optParams.getOrElse(HoodieWriteConfig.NUM_RETRIES_ON_CONFLICT_FAILURES.key(), HoodieWriteConfig.NUM_RETRIES_ON_CONFLICT_FAILURES.defaultValue().toString))
      var toReturn: (Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig) = null

      while (counter <= maxRetry && !succeeded) {
        try {
          startedInstant = None
          toReturn = writeInternal(sqlContext, mode, optParams, sourceDf, streamingWritesParamsOpt, hoodieWriteClient,
            schemaFromCatalog = schemaFromCatalog, mergeClauses = mergeClauses)
          if (counter > 0) {
            log.info(s"Write Succeeded after $counter attempts")
          }
          succeeded = true
        } catch {
          case e: HoodieWriteConflictException =>
            releaseStartedInstant()
            val writeConcurrencyMode = optParams.getOrElse(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(), HoodieWriteConfig.WRITE_CONCURRENCY_MODE.defaultValue())
            if (WriteConcurrencyMode.supportsMultiWriter(writeConcurrencyMode) && counter < maxRetry) {
              counter += 1
              log.warn(s"Conflict found. Retrying again for attempt no $counter")
            } else {
              throw e
            }
          case e: Throwable =>
            releaseStartedInstant()
            throw e
        }
      }
      toReturn
    }
    retryWrite()
  }

  /**
   * Stops the heartbeat of the instant a failed write started, when the caller owns the write client: the client
   * lives on, so its heartbeat would otherwise keep the failed instant looking alive and block its rollback under
   * the lazy failed-writes clean policy. A client the writer owns is closed instead, which stops all its heartbeats.
   */
  private def releaseStartedInstant(): Unit = {
    if (writeClientOwnedByCaller) {
      startedInstant.foreach { case (client, instant) =>
        try {
          client.releaseResources(instant)
        } catch {
          case e: Exception => log.warn(s"Failed to release the resources of instant $instant", e)
        }
      }
    }
    startedInstant = None
  }

  private def recordStartedInstant(client: SparkRDDWriteClient[_], instant: String): String = {
    startedInstant = Some((client, instant))
    instant
  }

  private def writeInternal(sqlContext: SQLContext,
                            mode: SaveMode,
                            optParams: Map[String, String],
                            sourceDf: DataFrame,
                            streamingWritesParamsOpt: Option[StreamingWriteParams] = Option.empty,
                            hoodieWriteClient: Option[SparkRDDWriteClient[_]] = Option.empty,
                            schemaFromCatalog: Option[HoodieSchema] = Option.empty,
                            mergeClauses: Option[MergeIntoClauses] = Option.empty):
  (Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig) = {

    assert(optParams.get("path").exists(!StringUtils.isNullOrEmpty(_)), "'path' must be set")
    val path = optParams("path")
    val basePath = new Path(path)

    val sparkSession = sqlContext.sparkSession
    val sparkContext = sqlContext.sparkContext

    val fs = basePath.getFileSystem(sparkContext.hadoopConfiguration)
    tableExists = fs.exists(new Path(basePath, HoodieTableMetaClient.METAFOLDER_NAME))
    var tableConfig = getHoodieTableConfig(sparkContext, path, mode, streamingWritesParamsOpt.map(_.hoodieTableConfigOpt).orElse(Option.apply(Option.empty)).get)
    // get params w/o injecting default and validate
    val paramsWithoutDefaults = HoodieWriterUtils.getParamsWithAlternatives(optParams)
    val originKeyGeneratorClassName = HoodieWriterUtils.getOriginKeyGenerator(paramsWithoutDefaults)
    val timestampKeyGeneratorConfigs = extractConfigsRelatedToTimestampBasedKeyGenerator(
      originKeyGeneratorClassName, paramsWithoutDefaults)

    // Validate datasource and tableconfig keygen are the same
    validateKeyGeneratorConfig(originKeyGeneratorClassName, tableConfig)
    validateTableConfig(sparkSession, optParams, tableConfig, mode == SaveMode.Overwrite)

    asyncCompactionTriggerFnDefined = streamingWritesParamsOpt.map(_.asyncCompactionTriggerFn.isDefined).orElse(Some(false)).get
    asyncClusteringTriggerFnDefined = streamingWritesParamsOpt.map(_.asyncClusteringTriggerFn.isDefined).orElse(Some(false)).get
    writeClientOwnedByCaller = streamingWritesParamsOpt.exists(_.writeClientFactory.isDefined)
    // re-use table configs and inject defaults.
    var (parameters, hoodieConfig) = mergeParamsAndGetHoodieConfig(optParams, tableConfig, mode, streamingWritesParamsOpt.isDefined)
    val databaseName = hoodieConfig.getStringOrDefault(HoodieTableConfig.DATABASE_NAME, "")
    val tblName = hoodieConfig.getStringOrThrow(HoodieWriteConfig.TBL_NAME,
      s"'${HoodieWriteConfig.TBL_NAME.key}' must be set.").trim

    assert(!StringUtils.isNullOrEmpty(hoodieConfig.getString(HoodieWriteConfig.TBL_NAME)),
      s"'${HoodieWriteConfig.TBL_NAME.key}' must be set.")

    sparkContext.getConf.getOption("spark.serializer") match {
      case Some(ser) if ser.equals("org.apache.spark.serializer.KryoSerializer") =>
      case _ => throw new HoodieException("hoodie only support org.apache.spark.serializer.KryoSerializer as spark.serializer")
    }
    val tableType = HoodieTableType.valueOf(hoodieConfig.getString(TABLE_TYPE))
    val operation = deduceOperation(hoodieConfig, paramsWithoutDefaults, sourceDf)

    val preppedSparkSqlMergeInto = parameters.getOrElse(SPARK_SQL_MERGE_INTO_PREPPED_KEY, "false").toBoolean
    val preppedSparkSqlWrites = parameters.getOrElse(SPARK_SQL_WRITES_PREPPED_KEY, "false").toBoolean
    val preppedWriteOperation = canDoPreppedWrites(hoodieConfig, parameters, operation, sourceDf)
    if (preppedWriteOperation && tableType == HoodieTableType.MERGE_ON_READ
      && hoodieConfig.getBooleanOrDefault(HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS)) {
      // The frame can hold a row more than once, or a row another write has replaced since the frame was read, and
      // each of its records would be split into a delete of that row and an insert
      throw BaseWriteHelper.keylessTableNotSupported()
    }

    val jsc = new JavaSparkContext(sparkContext)
    if (streamingWritesParamsOpt.map(_.asyncCompactionTriggerFn.isDefined).orElse(Some(false)).get) {
      if (jsc.getConf.getOption(SparkConfigs.SPARK_SCHEDULER_ALLOCATION_FILE_KEY).isDefined) {
        jsc.setLocalProperty("spark.scheduler.pool", SparkConfigs.SPARK_DATASOURCE_WRITER_POOL_NAME)
      }
    }

    val keyGenerator = HoodieSparkKeyGeneratorFactory.createKeyGenerator(TypedProperties.copy(hoodieConfig.getProps))
    val tableVersion = Integer.valueOf(getStringWithAltKeys(parameters, HoodieWriteConfig.WRITE_TABLE_VERSION))
    if (mode == SaveMode.Ignore && tableExists) {
      log.info(s"hoodie table at $basePath already exists. Ignoring & not performing actual writes.")
      (false, common.util.Option.empty(), common.util.Option.empty(), common.util.Option.empty(), hoodieWriteClient.orNull, tableConfig)
    } else {
      // Handle various save modes
      handleSaveModes(sparkSession, mode, basePath, tableConfig, tblName, operation, fs)
      val partitionColumns = SparkKeyGenUtils.getPartitionColumns(keyGenerator, toProperties(parameters), false)
      val partitionColumnsForKeyGenerator = SparkKeyGenUtils.getPartitionColumnsForKeyGenerator(toProperties(parameters), HoodieTableVersion.fromVersionCode(tableVersion))
      val timelineTimeZone = HoodieTimelineTimeZone.valueOf(hoodieConfig.getStringOrDefault(HoodieTableConfig.TIMELINE_TIMEZONE))
      val tableMetaClient = if (tableExists) {
        HoodieInstantTimeGenerator.setCommitTimeZone(timelineTimeZone)
        HoodieTableMetaClient.builder
          .setConf(HadoopFSUtils.getStorageConfWithCopy(sparkContext.hadoopConfiguration))
          .setBasePath(path)
          .build()
      } else {
        val baseFileFormat = hoodieConfig.getStringOrDefault(HoodieTableConfig.BASE_FILE_FORMAT)
        val archiveLogFolder = hoodieConfig.getStringOrDefault(HoodieTableConfig.TIMELINE_HISTORY_PATH)
        // Only forward the deprecated boolean when the user actually stated it. TableBuilder rejects a
        // boolean that contradicts an explicit meta.fields.mode, and getBooleanOrDefault would hand it
        // the `true` default for every writer that never mentioned the property — turning a plain
        // `hoodie.meta.fields.mode=COMMIT_TIME_ONLY` into a spurious conflict.
        val populateMetaFields: java.lang.Boolean =
          if (hoodieConfig.contains(HoodieTableConfig.POPULATE_META_FIELDS)) {
            hoodieConfig.getBoolean(HoodieTableConfig.POPULATE_META_FIELDS)
          } else {
            null
          }
        val metaFieldsMode = hoodieConfig.getString(HoodieTableConfig.META_FIELDS_MODE)
        val useBaseFormatMetaFile = hoodieConfig.getBooleanOrDefault(HoodieTableConfig.PARTITION_METAFILE_USE_BASE_FORMAT);
        val payloadClass = hoodieConfig.getString(DataSourceWriteOptions.PAYLOAD_CLASS_NAME)
        val recordMergeStrategyId = hoodieConfig.getString(DataSourceWriteOptions.RECORD_MERGE_STRATEGY_ID)
        val keyGenProp =
          if (StringUtils.nonEmpty(hoodieConfig.getString(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME)))
            hoodieConfig.getString(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME)
          else KeyGeneratorType.getKeyGeneratorClassName(hoodieConfig)
        val partitionValueExtractorClassName = hoodieConfig.getStringOrDefault(
          DataSourceWriteOptions.PARTITION_EXTRACTOR_CLASS.key(),
          hoodieConfig.getStringOrDefault(HoodieSyncConfig.META_SYNC_PARTITION_EXTRACTOR_CLASS.key(), null))
        val tableFormat = hoodieConfig.getStringOrDefault(HoodieTableConfig.TABLE_FORMAT)
        HoodieTableMetaClient.newTableBuilder()
          .setTableType(tableType)
          .setTableVersion(tableVersion)
          .setTableFormat(tableFormat)
          .setTableStorageLayout(hoodieConfig.getStringOrDefault(HoodieTableConfig.TABLE_STORAGE_LAYOUT))
          .setDatabaseName(databaseName)
          .setTableName(tblName)
          .setBaseFileFormat(baseFileFormat)
          .setArchiveLogFolder(archiveLogFolder)
          // we can't fetch preCombine field from hoodieConfig object, since it falls back to "ts" as default value,
          // but we are interested in what user has set, hence fetching from optParams.
          .setOrderingFields(ConfigUtils.getOrderingFieldsStrDuringWrite(optParams.asJava))
          .setPartitionFields(partitionColumnsForKeyGenerator)
          .setPopulateMetaFields(populateMetaFields)
          .setMetaFieldsModeFromString(metaFieldsMode)
          .setRecordKeyFields(hoodieConfig.getString(RECORDKEY_FIELD))
          .setComplexKeyGenEncoding(explicitComplexKeyGenEncoding(hoodieConfig))
          .setSecondaryKeyFields(hoodieConfig.getString(SECONDARYKEY_COLUMN_NAME))
          .setCDCEnabled(hoodieConfig.getBooleanOrDefault(HoodieTableConfig.CDC_ENABLED))
          .setCDCSupplementalLoggingMode(hoodieConfig.getStringOrDefault(HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE))
          .setKeyGeneratorClassProp(keyGenProp)
          .setPartitionValueExtractorClass(partitionValueExtractorClassName)
          .set(timestampKeyGeneratorConfigs.asJava.asInstanceOf[java.util.Map[String, Object]])
          .setHiveStylePartitioningEnable(hoodieConfig.getBoolean(HIVE_STYLE_PARTITIONING))
          .setUrlEncodePartitioning(hoodieConfig.getBoolean(URL_ENCODE_PARTITIONING))
          .setTimestampPartitionFractionalSeconds(
            if (hoodieConfig.contains(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS)) {
              hoodieConfig.getBoolean(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS)
            } else {
              null
            })
          .setPartitionMetafileUseBaseFormat(useBaseFormatMetaFile)
          .setShouldDropPartitionColumns(hoodieConfig.getBooleanOrDefault(HoodieTableConfig.DROP_PARTITION_COLUMNS))
          .setCommitTimezone(timelineTimeZone)
          .setPayloadClassName(payloadClass)
          .setRecordMergeStrategyId(recordMergeStrategyId)
          .setRecordMergeMode(RecordMergeMode.getValue(hoodieConfig.getString(HoodieWriteConfig.RECORD_MERGE_MODE)))
          .setMultipleBaseFileFormatsEnabled(hoodieConfig.getBoolean(HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE))
          .setTableFormat(hoodieConfig.getStringOrDefault(HoodieTableConfig.TABLE_FORMAT))
          .setTableFormatConfigs(hoodieConfig.getProps)
          .setRecordDeleteFieldAndMarker(parameters.getOrElse(DefaultHoodieRecordPayload.DELETE_KEY, null), parameters.getOrElse(DefaultHoodieRecordPayload.DELETE_MARKER, null))
          .initTable(HadoopFSUtils.getStorageConfWithCopy(sparkContext.hadoopConfiguration), path)
      }

      // take care of partition level bucket index which is simple bucket index.
      // for BUCKET_RESCALE action will set related configs in call command, so skip here.
      if (hoodieConfig.getStringOrDefault(HoodieIndexConfig.INDEX_TYPE, "") == HoodieIndex.IndexType.BUCKET.name
        && PartitionBucketIndexUtils.isPartitionSimpleBucketIndex(tableMetaClient.getStorageConf, basePath.toString)
        && hoodieConfig.getStringOrDefault(HoodieInternalConfig.BULKINSERT_OVERWRITE_OPERATION_TYPE, "") != WriteOperationType.BUCKET_RESCALE.value()) {

        val latestHashingConfig = PartitionBucketIndexHashingConfig.loadingLatestHashingConfig(tableMetaClient)
        hoodieConfig.setValue(HoodieIndexConfig.BUCKET_INDEX_PARTITION_EXPRESSIONS.key, latestHashingConfig.getExpressions)
        hoodieConfig.setValue(HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key, latestHashingConfig.getDefaultBucketNumber.toString)
        hoodieConfig.setValue(HoodieIndexConfig.BUCKET_INDEX_PARTITION_RULE_TYPE.key, latestHashingConfig.getRule)
        parameters = parameters ++ Map(HoodieIndexConfig.BUCKET_INDEX_PARTITION_EXPRESSIONS.key -> latestHashingConfig.getExpressions)
        parameters = parameters ++ Map(HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> latestHashingConfig.getDefaultBucketNumber.toString)
        parameters = parameters ++ Map(HoodieIndexConfig.BUCKET_INDEX_PARTITION_RULE_TYPE.key -> latestHashingConfig.getRule)
      }

      var instantTime: String = null
      tableConfig = tableMetaClient.getTableConfig
      // The key generator follows the layout the table records, including the one a new table was just given,
      // whatever the write options say: validateTableConfig does not check them under SaveMode.Overwrite
      val fractionalSecondsKey = HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key
      val fractionalSeconds = tableConfig.getStringOrDefault(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS)
      parameters = parameters ++ Map(fractionalSecondsKey -> fractionalSeconds)
      hoodieConfig.setValue(fractionalSecondsKey, fractionalSeconds)

      val commitActionType = CommitUtils.getCommitActionType(operation, tableConfig.getTableType)

      // Register Avro classes ([[Schema]], [[GenericData]]) w/ Kryo
      sparkContext.getConf.registerKryoClasses(
        Array(classOf[GenericData],
          classOf[HoodieSchema]))

      val shouldReconcileSchema = parameters(DataSourceWriteOptions.RECONCILE_SCHEMA.key()).toBoolean
      val latestTableSchemaOpt = getLatestTableSchema(tableMetaClient, schemaFromCatalog)
      val df = if (preppedWriteOperation || preppedSparkSqlWrites || preppedSparkSqlMergeInto || sourceDf.isStreaming) {
        sourceDf
      } else {
        sourceDf.drop(HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq: _*)
      }
      // NOTE: We need to make sure that upon conversion of the schemas b/w Catalyst's [[StructType]] and
      //       Avro's [[Schema]] we're preserving corresponding "record-name" and "record-namespace" that
      //       play crucial role in establishing compatibility b/w schemas
      val (avroRecordName, avroRecordNamespace) = latestTableSchemaOpt.map(s =>
        (s.getName, toScalaOption(s.getNamespace).orNull))
        .getOrElse(getRecordNameAndNamespace(tblName))

      // The rows a MERGE INTO writes with its clauses evaluated on the input are the ones the clauses give.
      val sourceSchema = HoodieSchemaConversionUtils.convertUserStructTypeToHoodieSchema(
        mergeClauses.map(_.outputSchema).getOrElse(df.schema), avroRecordName, avroRecordNamespace)
      val internalSchemaOpt = HoodieSchemaUtils.getLatestTableInternalSchema(hoodieConfig, tableMetaClient).orElse {
        // In case we need to reconcile the schema and schema evolution is enabled,
        // we will force-apply schema evolution to the writer's schema
        if (shouldReconcileSchema && hoodieConfig.getBooleanOrDefault(DataSourceReadOptions.SCHEMA_EVOLUTION_ENABLED)) {
          val allowOperationMetaDataField = parameters.getOrElse(HoodieWriteConfig.ALLOW_OPERATION_METADATA_FIELD.key(), "false").toBoolean
          Some(InternalSchemaConverter.convert(
            HoodieCommonSchemaUtils.addMetadataFields(
              latestTableSchemaOpt.getOrElse(sourceSchema),
              allowOperationMetaDataField
            )
          ))
        } else {
          None
        }
      }

      val (writeResult: HoodieWriteResult, writeClient: SparkRDDWriteClient[_]) =
        operation match {
          case WriteOperationType.DELETE | WriteOperationType.DELETE_PREPPED =>
            mayBeValidateParamsForAutoGenerationOfRecordKeys(parameters, hoodieConfig)
            if (!tableExists) {
              throw new HoodieException(s"hoodie table at $basePath does not exist")
            }

            // Create a HoodieWriteClient & issue the delete.
            val internalSchemaOpt = HoodieSchemaUtils.getLatestTableInternalSchema(hoodieConfig, tableMetaClient)
            val schemaEvolutionOpts = addSchemaEvolutionParameters(parameters, internalSchemaOpt)
            val preppedDelete = preppedSparkSqlWrites || preppedWriteOperation
            // The keys of the rows to delete, and their locations for a prepped delete, read from the table config of the started commit.
            def keysAndLocationsToDelete(): JavaRDD[(HoodieKey, HOption[HoodieRecordLocation])] = {
              val deleteKeyGenProps = KeyGenUtils.withComplexKeyGenEncoding(TypedProperties.copy(hoodieConfig.getProps), tableMetaClient.getTableConfig)
              val genericRecords = HoodieSparkUtils.createRdd(df, avroRecordName, avroRecordNamespace)
              genericRecords.mapPartitions(it => {
                val keyGenerator: Option[BaseKeyGenerator] = if (preppedDelete) {
                  None
                } else {
                  Some(HoodieSparkKeyGeneratorFactory.createKeyGenerator(deleteKeyGenProps).asInstanceOf[BaseKeyGenerator])
                }
                it.map { avroRec =>
                  HoodieCreateRecordUtils.getHoodieKeyAndMaybeLocationFromAvroRecord(keyGenerator, avroRec, preppedDelete, preppedSparkSqlWrites || preppedSparkSqlMergeInto || preppedWriteOperation)
                }
              }).toJavaRDD()
            }
            // Only a prepped delete gives the write client its records.
            val recordWriteRecords = if (preppedDelete) {
              Some((_: SparkRDDWriteClient[_], _: String) => DataSourceUtils.preppedDeleteRecords(
                DataSourceUtils.createHoodieConfig(null, path, tblName, schemaEvolutionOpts.asJava).getRecordMerger.getRecordType,
                keysAndLocationsToDelete()).asInstanceOf[JavaRDD[HoodieRecord[_]]])
            } else {
              None
            }
            val dataFrameWriteSpec = DataFrameWriteSpec(operation, schemaEvolutionOpts, tableMetaClient, df.schema, None,
              preppedDelete, preppedDelete, streamingWritesParamsOpt.isDefined, recordWriteRecords = recordWriteRecords)
            val dataFrameWritePath = DataFrameWritePath.select(dataFrameWriteSpec)
            val deleteOpts = schemaEvolutionOpts ++ dataFrameWritePath.map(_.clientOptions(dataFrameWriteSpec)).getOrElse(Map.empty)
            // A client that is reused across writes gets the latest table schema upfront, so that a later change of the
            // table schema is detected. Otherwise the client sets it on its first delete.
            val deleteSchemaStr = if (writeClientOwnedByCaller) {
              new TableSchemaResolver(tableMetaClient).getTableSchemaIfPresent(false).map[String](s => s.toString).orElse(null)
            } else {
              null
            }
            val client = reusableWriteClient(hoodieWriteClient, streamingWritesParamsOpt, deleteSchemaStr, deleteOpts)
              .getOrElse(createWriteClient(jsc, deleteSchemaStr, path, tblName, deleteOpts.asJava, streamingWritesParamsOpt))
              .asInstanceOf[SparkRDDWriteClient[_]]

            if (isAsyncCompactionEnabled(client, tableConfig, parameters, jsc.hadoopConfiguration())) {
              streamingWritesParamsOpt.map(_.asyncCompactionTriggerFn.get.apply(client))
            }
            if (isAsyncClusteringEnabled(client, parameters)) {
              streamingWritesParamsOpt.map(_.asyncClusteringTriggerFn.get.apply(client))
            }

            // scalastyle:off
            if (dataFrameWritePath.isDefined) {
              return writeAsDataFrame(dataFrameWritePath.get, dataFrameWriteSpec, client, parameters, df, basePath,
                commitActionType, streamingWritesParamsOpt)
            }
            // scalastyle:on

            instantTime = recordStartedInstant(client, client.startCommit(commitActionType))
            // Ingestion setup may have recorded the encoding, and commit start may have upgraded the table.
            tableMetaClient.reloadTableConfig()
            // Issue deletes
            val writeStatuses = DataSourceUtils.doDeleteOperation(client, keysAndLocationsToDelete(), instantTime, preppedDelete)
            (writeStatuses, client)

          case WriteOperationType.DELETE_PARTITION =>
            if (!tableExists) {
              throw new HoodieException(s"hoodie table at $basePath does not exist")
            }

            val keyGenerator = HoodieSparkKeyGeneratorFactory.createKeyGenerator(TypedProperties.copy(hoodieConfig.getProps))
            val tableMetaClient = HoodieTableMetaClient.builder
              .setConf(HadoopFSUtils.getStorageConfWithCopy(sparkContext.hadoopConfiguration))
              .setBasePath(basePath.toString)
              .build()
            // Partitions the options name need no rows. Otherwise the rows name them, by their partition paths.
            val partitionsFromOptions = parameters.contains(DataSourceWriteOptions.PARTITIONS_TO_DELETE.key())
            val dataFrameWriteSpec = DataFrameWriteSpec(operation, parameters, tableMetaClient, df.schema, None,
              keysFromMetaColumns = false, locationFromMetaColumns = false, streamingWritesParamsOpt.isDefined)
            val dataFrameWritePath = if (partitionsFromOptions) None else DataFrameWritePath.select(dataFrameWriteSpec)
            // Get list of partitions to delete, unless the DataFrame write path derives it from the rows
            val partitionsToDelete: Option[java.util.List[String]] = if (partitionsFromOptions) {
              val partitionColsToDelete = parameters(DataSourceWriteOptions.PARTITIONS_TO_DELETE.key()).split(",")
              Some(java.util.Arrays.asList(resolvePartitionWildcards(java.util.Arrays.asList(partitionColsToDelete: _*).asScala.toList, jsc,
                tableMetaClient.getStorage, hoodieConfig, basePath.toString, tableMetaClient): _*))
            } else if (dataFrameWritePath.isDefined) {
              None
            } else {
              val genericRecords = HoodieSparkUtils.createRdd(df, avroRecordName, avroRecordNamespace)
              Some(genericRecords.map(gr => keyGenerator.getKey(gr).getPartitionPath).toJavaRDD().distinct().collect())
            }

            // Issue the delete.
            val schemaStr = new TableSchemaResolver(tableMetaClient).getTableSchema(false).toString
            val client = reusableWriteClient(hoodieWriteClient, streamingWritesParamsOpt, schemaStr, parameters)
              .getOrElse(createWriteClient(jsc, schemaStr, path, tblName, parameters.asJava, streamingWritesParamsOpt))
              .asInstanceOf[SparkRDDWriteClient[_]]
            // Issue delete partitions
            instantTime = recordStartedInstant(client, client.startDeletePartitionCommit(tableMetaClient))
            val writeResult = partitionsToDelete match {
              case Some(partitions) => DataSourceUtils.doDeletePartitionsOperation(client, partitions, instantTime)
              case None => dataFrameWritePath.get.write(dataFrameWriteSpec, client, instantTime, df).writeResult
            }
            (writeResult, client)

          // Here all other (than DELETE, DELETE_PARTITION) write operations are handled
          case _ =>
            // NOTE: Target writer's schema is deduced based on
            //         - Source's schema
            //         - Existing table's schema (including its Hudi's [[InternalSchema]] representation)
            val writerSchema = HoodieSchemaUtils.deduceWriterSchema(
              sourceSchema,
              latestTableSchemaOpt,
              internalSchemaOpt,
              parameters
            )

            validateSchemaForHoodieIsDeleted(writerSchema)
            mayBeValidateParamsForAutoGenerationOfRecordKeys(parameters, hoodieConfig)

            // Check whether partition columns should be persisted w/in the data-files, or should
            // be instead omitted from them and simply encoded into the partition path (which is Spark's
            // behavior by default)
            // TODO move partition columns handling down into the handlers
            val shouldDropPartitionColumns = hoodieConfig.getBoolean(DataSourceWriteOptions.DROP_PARTITION_COLUMNS)
            val dataFileSchema = if (shouldDropPartitionColumns) {
              val truncatedSchema = generateSchemaWithoutPartitionColumns(partitionColumns, writerSchema)
              // NOTE: We have to register this schema w/ Kryo to make sure it's able to apply an optimization
              //       allowing it to avoid the need to ser/de the whole schema along _every_ Avro record
              registerAvroSchemasWithKryo(sparkContext, truncatedSchema)
              truncatedSchema
            } else {
              writerSchema
            }

            // Remove meta columns from writerSchema if isPrepped is true.
            val processedDataSchema = if (preppedSparkSqlWrites || preppedSparkSqlMergeInto || preppedWriteOperation) {
              HoodieCommonSchemaUtils.removeMetadataFields(dataFileSchema)
            } else {
              dataFileSchema
            }

            // Create a HoodieWriteClient & issue the write.
            val schemaEvolutionOpts = addSchemaEvolutionParameters(parameters, internalSchemaOpt, Some(writerSchema))
            val rowWriterBulkInsert = hoodieConfig.getBoolean(ENABLE_ROW_WRITER) && operation == WriteOperationType.BULK_INSERT
            // The records the write client is given for the rows, made with the table config of the started commit.
            def recordsOfRows(writeConfig: HoodieWriteConfig, instant: String): JavaRDD[HoodieRecord[_]] =
              Try(HoodieCreateRecordUtils.createHoodieRecordRdd(
                HoodieCreateRecordUtils.createHoodieRecordRddArgs(df, writeConfig, parameters, avroRecordName,
                  avroRecordNamespace, writerSchema, processedDataSchema, operation, instant, preppedSparkSqlWrites,
                  preppedSparkSqlMergeInto, preppedWriteOperation, tableMetaClient.getTableConfig))) match {
                // CAST EXPLANATION:
                // This cast is required due to Scala/Java generic variance mismatch.
                // 1. Java returns JavaRDD[HoodieRecord[_ <: Object]] (wildcard maps to Object bound)
                // 2. Scala expects JavaRDD[HoodieRecord[_]] (existential type maps to Any)
                // 3. JavaRDD is Invariant in Scala, so these types are not compatible without a cast.
                // Please do not remove, even if IDE marks it as redundant.
                case Success(recs) => recs.asInstanceOf[JavaRDD[HoodieRecord[_]]]
                case Failure(e) => throw new HoodieRecordCreationException("Failed to create Hoodie Spark Record", e)
              }
            // The rows a MERGE INTO gives its clauses to are not the records it writes.
            val recordWriteRecords = if (mergeClauses.isDefined) {
              None
            } else {
              Some((client: SparkRDDWriteClient[_], instant: String) => handleInsertDuplicates(
                recordsOfRows(DataSourceUtils.createHoodieConfig(processedDataSchema.toString, path, tblName, schemaEvolutionOpts.asJava), instant),
                hoodieConfig, tableMetaClient, operation, client, instant))
            }
            val dataFrameWriteSpec = DataFrameWriteSpec(operation, schemaEvolutionOpts, tableMetaClient, df.schema, Some(writerSchema),
              preppedSparkSqlWrites || preppedWriteOperation,
              preppedSparkSqlWrites || preppedWriteOperation || preppedSparkSqlMergeInto, streamingWritesParamsOpt.isDefined,
              mergeClauses, recordWriteRecords)
            val dataFrameWritePath = if (rowWriterBulkInsert) None else DataFrameWritePath.select(dataFrameWriteSpec)
            if (mergeClauses.isDefined && dataFrameWritePath.isEmpty) {
              throw new HoodieSparkSqlWriter.MergeIntoClausesNotWritten
            }
            val finalOpts = schemaEvolutionOpts ++ dataFrameWritePath.map(_.clientOptions(dataFrameWriteSpec)).getOrElse(Map.empty)
            val client = reusableWriteClient(hoodieWriteClient, streamingWritesParamsOpt, processedDataSchema.toString, finalOpts)
              .getOrElse {
                // TODO(HUDI-4772) proper writer-schema has to be specified here
                createWriteClient(jsc, processedDataSchema.toString, path, tblName, finalOpts.asJava, streamingWritesParamsOpt)
              }

            if (isAsyncCompactionEnabled(client, tableConfig, parameters, jsc.hadoopConfiguration())) {
              streamingWritesParamsOpt.map(_.asyncCompactionTriggerFn.get.apply(client))
            }

            if (isAsyncClusteringEnabled(client, parameters)) {
              streamingWritesParamsOpt.map(_.asyncClusteringTriggerFn.get.apply(client))
            }

            // Short-circuit if bulk_insert via row is enabled.
            // scalastyle:off
            if (rowWriterBulkInsert) {
              return bulkInsertAsRow(client, parameters, hoodieConfig, df, mode, tblName, basePath, writerSchema, tableConfig)
            }
            if (dataFrameWritePath.isDefined) {
              return writeAsDataFrame(dataFrameWritePath.get, dataFrameWriteSpec, client, parameters, df, basePath,
                commitActionType, streamingWritesParamsOpt)
            }
            // scalastyle:on

            val writeConfig = client.getConfig
            instantTime = recordStartedInstant(client, client.startCommit(commitActionType))
            // Ingestion setup may have recorded the encoding, and commit start may have upgraded the table.
            tableMetaClient.reloadTableConfig()
            tableConfig = tableMetaClient.getTableConfig
            // Convert to RDD[HoodieRecord] and force type immediately
            val hoodieRecords: JavaRDD[HoodieRecord[_]] = recordsOfRows(writeConfig, instantTime)

            try {
              // Remove duplicates from incoming records based on existing keys from storage.
              val dedupedHoodieRecords = handleInsertDuplicates(hoodieRecords, hoodieConfig, tableMetaClient, operation, client, instantTime)
              val writeResult = DataSourceUtils.doWriteOperation(client, dedupedHoodieRecords, instantTime, operation,
                preppedSparkSqlWrites || preppedWriteOperation)
              (writeResult, client)
            } catch {
              case e: HoodieException =>
                // close the write client in all cases
                closeWriteClient(client, instantTime, tableConfig, parameters, jsc.hadoopConfiguration())
                throw e
            }
        }

      // Check for errors and commit the write.
      try {
        val (writeSuccessful, compactionInstant, clusteringInstant) =
          commitAndPerformPostOperations(sparkSession, df.schema,
            writeResult, parameters, writeClient, tableConfig, jsc,
            TableInstantInfo(basePath, instantTime, commitActionType, operation), streamingWritesParamsOpt.map(_.extraPreCommitFn)
              .orElse(Option.apply(Option.empty)).get)

        (writeSuccessful, common.util.Option.ofNullable(instantTime), compactionInstant, clusteringInstant, writeClient, tableConfig)
      } finally {
        closeWriteClient(writeClient, instantTime, tableConfig, parameters, jsc.hadoopConfiguration())
      }
    }
  }

  private def createWriteClient(jsc: JavaSparkContext, schemaStr: String, path: String, tblName: String,
                                parameters: java.util.Map[String, String],
                                streamingWritesParamsOpt: Option[StreamingWriteParams]): SparkRDDWriteClient[_] = {
    streamingWritesParamsOpt.flatMap(_.writeClientFactory) match {
      case Some(factory) =>
        DataSourceUtils.createHoodieClient(jsc, schemaStr, path, tblName, parameters,
          new BiFunction[HoodieSparkEngineContext, HoodieWriteConfig, SparkRDDWriteClient[_]] {
            override def apply(context: HoodieSparkEngineContext, writeConfig: HoodieWriteConfig): SparkRDDWriteClient[_] =
              factory(context, writeConfig)
          })
      case None =>
        DataSourceUtils.createHoodieClient(jsc, schemaStr, path, tblName, parameters)
    }
  }

  /**
   * Returns the write client passed in by the caller if it can serve a write with the given schema. A caller-owned
   * client (streaming sink) is reused across writes, but carries the schema of the write that created it: once the
   * schema changed (e.g. the table schema evolved under a streaming query), the caller's factory creates a new
   * client instead, as HoodieStreamer does on a schema change. Otherwise the write and its commit metadata would use
   * the stale schema.
   */
  private def reusableWriteClient(hoodieWriteClient: Option[SparkRDDWriteClient[_]],
                                  streamingWritesParamsOpt: Option[StreamingWriteParams],
                                  schemaStr: String,
                                  writeOpts: Map[String, String]): Option[SparkRDDWriteClient[_]] = {
    if (!writeClientOwnedByCaller) {
      hoodieWriteClient
    } else {
      hoodieWriteClient.filter { _ =>
        val requiredSchema = WriteClientSchema(StringUtils.nullToEmpty(schemaStr),
          StringUtils.nullToEmpty(writeOpts.getOrElse(HoodieWriteConfig.INTERNAL_SCHEMA_STRING.key, null)))
        val clientSchema = streamingWritesParamsOpt.flatMap(_.writeClientSchema)
        val reusable = clientSchema.exists(current => current.schema == requiredSchema.schema
          && isSameInternalSchema(current.internalSchema, requiredSchema.internalSchema))
        if (!reusable) {
          log.info(s"Writer schema changed (schema hash ${clientSchema.map(_.schema.hashCode)} -> "
            + s"${requiredSchema.schema.hashCode}), re-creating the write client")
        }
        reusable
      }
    }
  }

  private def isSameInternalSchema(current: String, required: String): Boolean = {
    // the version id of an internal schema is set to the instant that saved it, so it changes on every commit
    current == required || {
      val currentSchema = SerDeHelper.fromJson(current)
      val requiredSchema = SerDeHelper.fromJson(required)
      currentSchema.isPresent && requiredSchema.isPresent && currentSchema.get.equalsIgnoringVersion(requiredSchema.get)
    }
  }

  private def closeWriteClient(writeClient: SparkRDDWriteClient[_], instantTime: String, tableConfig: HoodieTableConfig,
                               parameters: Map[String, String], configuration: Configuration): Unit = {
    if (writeClientOwnedByCaller) {
      // a caller-owned client (streaming sink) is reused across writes and closed by its owner. Stop the heartbeat
      // of this write's instant in case it failed before commit (a no-op after a successful commit), so that the
      // failed instant can be rolled back while the client lives on.
      if (instantTime != null) {
        writeClient.releaseResources(instantTime)
      }
    } else {
      val asyncCompactionEnabled = isAsyncCompactionEnabled(writeClient, tableConfig, parameters, configuration)
      val asyncClusteringEnabled = isAsyncClusteringEnabled(writeClient, parameters)
      if (!asyncCompactionEnabled && !asyncClusteringEnabled) {
        writeClient.close()
      }
    }
  }

  def deduceOperation(hoodieConfig: HoodieConfig, paramsWithoutDefaults: Map[String, String], df: Dataset[Row]): WriteOperationType = {
    var operation = WriteOperationType.fromValue(hoodieConfig.getString(OPERATION))
    // TODO clean up
    // It does not make sense to allow upsert() operation if INSERT_DROP_DUPS is true
    // or INSERT_DUP_POLICY is `drop` or `fail`.
    // Auto-correct the operation to "insert" if OPERATION is set to "upsert" wrongly
    // or not set (in which case it will be set as "upsert" by parametersWithWriteDefaults()) .
    if ((hoodieConfig.getBoolean(INSERT_DROP_DUPS) ||
      shouldDropDuplicatesForInserts(hoodieConfig) ||
      shouldFailWhenDuplicatesFound(hoodieConfig))
      && operation == WriteOperationType.UPSERT) {

      log.warn(s"$UPSERT_OPERATION_OPT_VAL is not applicable " +
        s"when $INSERT_DROP_DUPS is set to be true, or $INSERT_DUP_POLICY is set to fail or drop, " +
        s"overriding the $OPERATION to be $INSERT_OPERATION_OPT_VAL")

      operation = WriteOperationType.INSERT
      operation
    } else {
      // if no record key, and no meta fields, we should treat it as append only workload and make bulk_insert as operation type.
      if (!hoodieConfig.contains(DataSourceWriteOptions.RECORDKEY_FIELD.key())
        && !paramsWithoutDefaults.contains(OPERATION.key()) && !df.schema.fieldNames.contains(HoodieRecord.RECORD_KEY_METADATA_FIELD)) {
        log.warn(s"Choosing BULK_INSERT as the operation type since auto record key generation is applicable")
        operation = WriteOperationType.BULK_INSERT
      }
      operation
    }
  }

  /**
   * Resolve wildcards in partitions
   *
   * @param partitions list of partitions that may contain wildcards
   * @param jsc        instance of java spark context
   * @param storage    [[HoodieStorage]] instance
   * @param cfg        hoodie config
   * @param basePath   base path
   * @return Pair of(boolean, table schema), where first entry will be true only if schema conversion is required.
   */
  private def resolvePartitionWildcards(partitions: List[String], jsc: JavaSparkContext,
                                        storage: HoodieStorage, cfg: HoodieConfig, basePath: String, metaClient: HoodieTableMetaClient): List[String] = {
    //find out if any of the input partitions have wildcards
    //note:spark-sql may url-encode special characters (* -> %2A)
    var (wildcardPartitions, fullPartitions) = partitions.partition(partition => partition.matches(".*(\\*|%2A).*"))

    val allPartitions = FSUtils.getAllPartitionPaths(new HoodieSparkEngineContext(jsc): HoodieEngineContext,
      metaClient, HoodieMetadataConfig.newBuilder().fromProperties(cfg.getProps).build())

    if (fullPartitions.nonEmpty) {
      fullPartitions = fullPartitions.filter(partition => allPartitions.contains(partition))
    }

    if (wildcardPartitions.nonEmpty) {
      //go through list of partitions with wildcards and add all partitions that match to val fullPartitions
      wildcardPartitions.foreach(partition => {
        //turn wildcard into regex
        //regex for start of line is ^ and end of line is $
        //If the partitionpath was just alphanumeric we would just replace * with .*
        //Since there could be characters that could be considered regex in the partitionpath we must
        //prevent that from happening. Any text inbetween \\Q and \\E is considered literal
        //So we start the string with \\Q and end with \\E and then whenever we find a * we add \\E before
        //and \\Q after so all other characters besides .* will be enclosed between a set of \\Q \\E
        val wildcardToken: String = if (partition.contains("*")) "*" else "%2A"
        val regexPartition = "^\\Q" + partition.replace(wildcardToken, "\\E.*\\Q") + "\\E$"

        //filter all partitions with the regex and append the result to the list of full partitions
        fullPartitions = List.concat(fullPartitions, allPartitions.asScala.filter(_.matches(regexPartition)))
      })
    }
    fullPartitions.distinct
  }

  def getPartitionColumns(partitionParam: String): Seq[String] = {
    partitionParam.split(",")
      .map(partitionField => partitionField.trim)
      .filter(_.nonEmpty)
      .toSeq
  }

  def generateSchemaWithoutPartitionColumns(partitionParam: String, schema: HoodieSchema): HoodieSchema = {
    val partitionColumns = getPartitionColumns(partitionParam)
      org.apache.hudi.common.schema.HoodieSchemaUtils.removeFields(schema, partitionColumns.toSet.asJava)
  }

  def addSchemaEvolutionParameters(parameters: Map[String, String], internalSchemaOpt: Option[InternalSchema], writeSchemaOpt: Option[HoodieSchema] = None): Map[String, String] = {
    val schemaEvolutionEnable = if (internalSchemaOpt.isDefined) "true" else "false"

    val schemaValidateEnable = if (schemaEvolutionEnable.toBoolean && parameters.getOrElse(DataSourceWriteOptions.RECONCILE_SCHEMA.key(), "false").toBoolean) {
      // force disable schema validate, now we support schema evolution, no need to do validate
      "false"
    } else {
      parameters.getOrElse(HoodieWriteConfig.AVRO_SCHEMA_VALIDATE_ENABLE.key(), HoodieWriteConfig.AVRO_SCHEMA_VALIDATE_ENABLE.defaultValue())
    }
    // correct internalSchema, internalSchema should contain hoodie metadata columns.
    val correctInternalSchema = internalSchemaOpt.map { internalSchema =>
      if (internalSchema.findField(HoodieRecord.RECORD_KEY_METADATA_FIELD) == null && writeSchemaOpt.isDefined) {
        val allowOperationMetaDataField = parameters.getOrElse(HoodieWriteConfig.ALLOW_OPERATION_METADATA_FIELD.key(), "false").toBoolean
        InternalSchemaConverter.convert(org.apache.hudi.common.schema.HoodieSchemaUtils.addMetadataFields(writeSchemaOpt.get, allowOperationMetaDataField))
      } else {
        internalSchema
      }
    }
    parameters ++ Map(HoodieWriteConfig.INTERNAL_SCHEMA_STRING.key() -> SerDeHelper.toJson(correctInternalSchema.getOrElse(null)),
      HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key() -> schemaEvolutionEnable,
      HoodieWriteConfig.AVRO_SCHEMA_VALIDATE_ENABLE.key() -> schemaValidateEnable)
  }

  private def registerAvroSchemasWithKryo(sparkContext: SparkContext, targetSchemas: HoodieSchema*): Unit = {
    sparkContext.getConf.registerAvroSchemas(targetSchemas.map(_.toAvroSchema()): _*)
  }

  private def getLatestTableSchema(tableMetaClient: HoodieTableMetaClient, schemaFromCatalog: Option[HoodieSchema]): Option[HoodieSchema] = {
    val tableSchemaResolver = new TableSchemaResolver(tableMetaClient)
    toScalaOption(tableSchemaResolver.getTableSchemaFromLatestCommit(false))
      .orElse(schemaFromCatalog)
  }

  def bootstrap(sqlContext: SQLContext,
                mode: SaveMode,
                optParams: Map[String, String],
                df: DataFrame,
                hoodieTableConfigOpt: Option[HoodieTableConfig] = Option.empty,
                streamingWritesParamsOpt: Option[StreamingWriteParams] = Option.empty,
                hoodieWriteClient: Option[SparkRDDWriteClient[_]] = Option.empty): Boolean = {

    assert(optParams.get("path").exists(!StringUtils.isNullOrEmpty(_)), "'path' must be set")
    val path = optParams("path")
    val basePath = new Path(path)
    val sparkSession = sqlContext.sparkSession
    val sparkContext = sqlContext.sparkContext
    val fs = basePath.getFileSystem(sparkContext.hadoopConfiguration)
    tableExists = fs.exists(new Path(basePath, HoodieTableMetaClient.METAFOLDER_NAME))
    // fetch table config for an already existing table and SaveMode is not Overwrite.
    val tableConfig = getHoodieTableConfig(sparkContext, path, mode, hoodieTableConfigOpt)
    validateTableConfig(sparkSession, optParams, tableConfig, mode == SaveMode.Overwrite)

    val (parameters, hoodieConfig) = mergeParamsAndGetHoodieConfig(optParams, tableConfig, mode, streamingWritesParamsOpt.isDefined)
    val tableName = hoodieConfig.getStringOrThrow(HoodieWriteConfig.TBL_NAME, s"'${HoodieWriteConfig.TBL_NAME.key}' must be set.")
    val tableType = hoodieConfig.getStringOrDefault(TABLE_TYPE)
    val bootstrapBasePath = hoodieConfig.getStringOrThrow(BASE_PATH,
      s"'${BASE_PATH.key}' is required for '${BOOTSTRAP_OPERATION_OPT_VAL}'" +
        " operation'")
    assert(!path.equals(bootstrapBasePath), "Bootstrap base path and Hudi table base path must be different")
    val bootstrapIndexClass = hoodieConfig.getStringOrDefault(INDEX_CLASS_NAME)

    var schema: String = null
    if (df.schema.nonEmpty) {
      val (structName, namespace) = HoodieSchemaConversionUtils.getRecordNameAndNamespace(tableName)
      schema = HoodieSchemaConversionUtils.convertUserStructTypeToHoodieSchema(df.schema, structName, namespace).toString
    } else {
      schema = HoodieSchema.NULL_SCHEMA.toString
    }

    if (mode == SaveMode.Ignore && tableExists) {
      log.error(s"hoodie table at $basePath already exists. Ignoring & not performing actual writes.")
      if (!hoodieWriteClient.isEmpty) {
        hoodieWriteClient.get.close()
      }
      false
    } else {
      // Handle various save modes
      handleSaveModes(sparkSession, mode, basePath, tableConfig, tableName, WriteOperationType.BOOTSTRAP, fs)

      if (!tableExists) {
        val archiveLogFolder = hoodieConfig.getStringOrDefault(HoodieTableConfig.TIMELINE_HISTORY_PATH)
        val tableVersion = Integer.valueOf(getStringWithAltKeys(parameters, HoodieWriteConfig.WRITE_TABLE_VERSION))
        val partitionColumnsWithType = SparkKeyGenUtils.getPartitionColumnsForKeyGenerator(toProperties(parameters), HoodieTableVersion.fromVersionCode(tableVersion))
        val recordKeyFields = hoodieConfig.getString(DataSourceWriteOptions.RECORDKEY_FIELD)
        val payloadClass = hoodieConfig.getString(DataSourceWriteOptions.PAYLOAD_CLASS_NAME)
        val recordMergerStrategy = hoodieConfig.getString(DataSourceWriteOptions.RECORD_MERGE_STRATEGY_ID)
        val keyGenProp =
          if (StringUtils.nonEmpty(hoodieConfig.getString(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME)))
            hoodieConfig.getString(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME)
          else KeyGeneratorType.getKeyGeneratorClassName(hoodieConfig)
        val timestampKeyGeneratorConfigs = extractConfigsRelatedToTimestampBasedKeyGenerator(keyGenProp, parameters)
        // null when unstated — see the note on the non-bootstrap path above.
        val populateMetaFields: java.lang.Boolean =
          parameters.get(HoodieTableConfig.POPULATE_META_FIELDS.key())
            .map(v => java.lang.Boolean.valueOf(v))
            .orNull
        val metaFieldsMode = parameters.get(HoodieTableConfig.META_FIELDS_MODE.key()).orNull
        val baseFileFormat = hoodieConfig.getStringOrDefault(HoodieTableConfig.BASE_FILE_FORMAT)
        val useBaseFormatMetaFile = java.lang.Boolean.parseBoolean(parameters.getOrElse(
          HoodieTableConfig.PARTITION_METAFILE_USE_BASE_FORMAT.key(),
          String.valueOf(HoodieTableConfig.PARTITION_METAFILE_USE_BASE_FORMAT.defaultValue())
        ))
        val tableFormat = hoodieConfig.getStringOrDefault(HoodieTableConfig.TABLE_FORMAT)
        val partitionValueExtractorClassName = hoodieConfig.getStringOrDefault(
          DataSourceWriteOptions.PARTITION_EXTRACTOR_CLASS.key(), null)
        HoodieTableMetaClient.newTableBuilder()
          .setTableType(HoodieTableType.valueOf(tableType))
          .setTableName(tableName)
          .setRecordKeyFields(recordKeyFields)
          .setComplexKeyGenEncoding(explicitComplexKeyGenEncoding(hoodieConfig))
          .setTableVersion(tableVersion)
          .setTableFormat(tableFormat)
          .setTableFormatConfigs(hoodieConfig.getProps)
          .setTableStorageLayout(hoodieConfig.getStringOrDefault(HoodieTableConfig.TABLE_STORAGE_LAYOUT))
          .setArchiveLogFolder(archiveLogFolder)
          .setPayloadClassName(payloadClass)
          .setRecordMergeMode(RecordMergeMode.getValue(hoodieConfig.getString(HoodieWriteConfig.RECORD_MERGE_MODE)))
          .setRecordMergeStrategyId(recordMergerStrategy)
          .setOrderingFields(ConfigUtils.getOrderingFieldsStrDuringWrite(hoodieConfig.getProps))
          .setBootstrapIndexClass(bootstrapIndexClass)
          .setBaseFileFormat(baseFileFormat)
          .setBootstrapBasePath(bootstrapBasePath)
          .setPartitionFields(partitionColumnsWithType)
          .setCDCEnabled(hoodieConfig.getBooleanOrDefault(HoodieTableConfig.CDC_ENABLED))
          .setCDCSupplementalLoggingMode(hoodieConfig.getStringOrDefault(HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE))
          .setPopulateMetaFields(populateMetaFields)
          .setMetaFieldsModeFromString(metaFieldsMode)
          .setKeyGeneratorClassProp(keyGenProp)
          .setPartitionValueExtractorClass(partitionValueExtractorClassName)
          .set(timestampKeyGeneratorConfigs.asJava.asInstanceOf[java.util.Map[String, Object]])
          .setHiveStylePartitioningEnable(hoodieConfig.getBoolean(HIVE_STYLE_PARTITIONING))
          .setUrlEncodePartitioning(hoodieConfig.getBoolean(URL_ENCODE_PARTITIONING))
          .setCommitTimezone(HoodieTimelineTimeZone.valueOf(hoodieConfig.getStringOrDefault(HoodieTableConfig.TIMELINE_TIMEZONE)))
          .setPartitionMetafileUseBaseFormat(useBaseFormatMetaFile)
          .setRecordDeleteFieldAndMarker(parameters.getOrElse(DefaultHoodieRecordPayload.DELETE_KEY, null), parameters.getOrElse(DefaultHoodieRecordPayload.DELETE_MARKER, null))
          .initTable(HadoopFSUtils.getStorageConfWithCopy(sparkContext.hadoopConfiguration), path)
      }

      val jsc = new JavaSparkContext(sparkContext)
      val writeClient = hoodieWriteClient.getOrElse(DataSourceUtils.createHoodieClient(jsc,
        schema, path, tableName, parameters.asJava))
      try {
        writeClient.bootstrap(org.apache.hudi.common.util.Option.empty())
      } finally {
        writeClient.close()
      }
      val metaSyncSuccess = metaSync(sparkSession, hoodieConfig, basePath, df.schema)
      metaSyncSuccess
    }
  }

  def validateSchemaForHoodieIsDeleted(schema: HoodieSchema): Unit = {
    val fieldOpt = schema.getField(HoodieRecord.HOODIE_IS_DELETED_FIELD)
    if (fieldOpt.isPresent &&
      fieldOpt.get().schema().getNonNullType.getType != HoodieSchemaType.BOOLEAN) {
      throw new HoodieException(HoodieRecord.HOODIE_IS_DELETED_FIELD + " has to be BOOLEAN type. Passed in dataframe's schema has type "
        + fieldOpt.get().schema().getType)
    }
  }

  def bulkInsertAsRow(writeClient: SparkRDDWriteClient[_],
                      parameters: Map[String, String],
                      hoodieConfig: HoodieConfig,
                      df: DataFrame,
                      mode: SaveMode,
                      tblName: String,
                      basePath: Path,
                      writerSchema: HoodieSchema,
                      tableConfig: HoodieTableConfig):
  (Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig) = {
    if (hoodieConfig.getBoolean(INSERT_DROP_DUPS)) {
      throw new HoodieException("Dropping duplicates with bulk_insert in row writer path is not supported yet")
    }
    val sqlContext = writeClient.getEngineContext.asInstanceOf[HoodieSparkEngineContext].getSqlContext
    val jsc = writeClient.getEngineContext.asInstanceOf[HoodieSparkEngineContext].getJavaSparkContext

    val writeConfig = HoodieSparkSqlWriter.getBulkInsertRowConfig(org.apache.hudi.common.util.Option.of(writerSchema), hoodieConfig, basePath.toString, tblName)
    val overwriteOperationType = Option(hoodieConfig.getString(HoodieInternalConfig.BULKINSERT_OVERWRITE_OPERATION_TYPE))
      .map(WriteOperationType.fromValue)
      .orNull

    val commitActionType = CommitUtils.getCommitActionType(overwriteOperationType, writeConfig.getTableType)
    val instantTime = recordStartedInstant(writeClient, writeClient.startCommit(commitActionType))
    val executor = mode match {
      case _ if overwriteOperationType == null =>
        // Don't need to overwrite
        new DatasetBulkInsertCommitActionExecutor(writeConfig, writeClient, instantTime)
      case SaveMode.Append if overwriteOperationType == WriteOperationType.INSERT_OVERWRITE =>
        // INSERT OVERWRITE PARTITION uses Append mode
        new DatasetBulkInsertOverwriteCommitActionExecutor(writeConfig, writeClient, instantTime)
      case SaveMode.Append if overwriteOperationType == WriteOperationType.BUCKET_RESCALE =>
        new DatasetBucketRescaleCommitActionExecutor(writeConfig, writeClient, instantTime)
      case SaveMode.Overwrite if overwriteOperationType == WriteOperationType.INSERT_OVERWRITE_TABLE =>
        new DatasetBulkInsertOverwriteTableCommitActionExecutor(writeConfig, writeClient, instantTime)
      case _ =>
        throw new HoodieException(s"$mode with bulk_insert in row writer path is not supported yet");
    }

    val writeResult = try {
      executor.execute(df, tableConfig.isTablePartitioned)
    } catch {
      case e: HoodieException =>
        // close the write client in all cases
        closeWriteClient(writeClient, instantTime, tableConfig, parameters, jsc.hadoopConfiguration())
        throw e
    }

    try {
      val (writeSuccessful, compactionInstant, clusteringInstant) = commitAndPerformPostOperations(
        sqlContext.sparkSession, df.schema, writeResult, parameters, writeClient, tableConfig, jsc,
        TableInstantInfo(basePath, instantTime, executor.getCommitActionType, executor.getWriteOperationType), Option.empty)
      (writeSuccessful, HOption.ofNullable(instantTime), compactionInstant, clusteringInstant, writeClient, tableConfig)
    } finally {
      closeWriteClient(writeClient, instantTime, tableConfig, parameters, jsc.hadoopConfiguration())
    }
  }

  /**
   * Runs the record write on the DataFrame write path and commits it. Mirrors [[bulkInsertAsRow]]:
   * the instant is started here, and the commit and everything after it are shared with the other paths.
   */
  private def writeAsDataFrame(writePath: DataFrameWritePath,
                               spec: DataFrameWriteSpec,
                               writeClient: SparkRDDWriteClient[_],
                               parameters: Map[String, String],
                               df: DataFrame,
                               basePath: Path,
                               commitActionType: String,
                               streamingWritesParamsOpt: Option[StreamingWriteParams]):
  (Boolean, HOption[String], HOption[String], HOption[String], SparkRDDWriteClient[_], HoodieTableConfig) = {
    val sparkSession = df.sparkSession
    val jsc = new JavaSparkContext(sparkSession.sparkContext)
    val instantTime = recordStartedInstant(writeClient, writeClient.startCommit(commitActionType))
    // Ingestion setup may have recorded the encoding, and commit start may have upgraded the table.
    spec.metaClient.reloadTableConfig()
    val tableConfig = spec.metaClient.getTableConfig

    val result = try {
      writePath.write(spec, writeClient, instantTime, df)
    } catch {
      // The write tasks run in the write, and what fails in them is not always a HoodieException.
      case e: Throwable =>
        // close the write client in all cases
        closeWriteClient(writeClient, instantTime, tableConfig, parameters, jsc.hadoopConfiguration())
        throw e
    }

    val callerPreCommitFn = streamingWritesParamsOpt.flatMap(_.extraPreCommitFn)
    val preCommitFn = new BiConsumer[HoodieTableMetaClient, HoodieCommitMetadata] {
      override def accept(metaClient: HoodieTableMetaClient, commitMetadata: HoodieCommitMetadata): Unit = {
        callerPreCommitFn.foreach(_.accept(metaClient, commitMetadata))
        result.addExtraMetadata(commitMetadata)
      }
    }
    try {
      val (writeSuccessful, compactionInstant, clusteringInstant) = commitAndPerformPostOperations(
        sparkSession, df.schema, result.writeResult, parameters, writeClient, tableConfig, jsc,
        TableInstantInfo(basePath, instantTime, commitActionType, spec.operation), Some(preCommitFn))
      (writeSuccessful, HOption.ofNullable(instantTime), compactionInstant, clusteringInstant, writeClient, tableConfig)
    } finally {
      closeWriteClient(writeClient, instantTime, tableConfig, parameters, jsc.hadoopConfiguration())
    }
  }

  private def handleSaveModes(spark: SparkSession, mode: SaveMode, tablePath: Path, tableConfig: HoodieTableConfig, tableName: String,
                              operation: WriteOperationType, fs: FileSystem): Unit = {
    if (mode == SaveMode.Append && tableExists) {
      val existingTableName = tableConfig.getTableName
      val resolver = spark.sessionState.conf.resolver
      if (!resolver(existingTableName, tableName)) {
        throw new HoodieException(s"hoodie table with name $existingTableName already exists at $tablePath," +
          s" can not append data to the table with another name $tableName.")
      }
    }

    if (!WriteOperationType.isDelete(operation)) {
      if (mode == SaveMode.ErrorIfExists && tableExists) {
        throw new HoodieException(s"hoodie table at $tablePath already exists.")
      } else if (mode == SaveMode.Overwrite && tableExists && operation != WriteOperationType.INSERT_OVERWRITE_TABLE) {
        // When user set operation as INSERT_OVERWRITE_TABLE,
        // overwrite will use INSERT_OVERWRITE_TABLE operator in doWriteOperation
        // TODO HUDI-6286 should not delete old data if using `Overwrite` mode
        log.warn(s"hoodie table at $tablePath already exists. Deleting existing data & overwriting with new data.")
        fs.delete(tablePath, true)
        tableExists = false
      }
    } else {
      // Delete Operation only supports Append mode
      if (mode != SaveMode.Append) {
        throw new HoodieException(s"Append is the only save mode applicable for ${operation.toString} operation")
      }
    }
  }

  private def metaSync(spark: SparkSession, hoodieConfig: HoodieConfig, basePath: Path,
                       schema: StructType): Boolean = {
    val hiveSyncEnabled = hoodieConfig.getStringOrDefault(HiveSyncConfigHolder.HIVE_SYNC_ENABLED).toBoolean
    var metaSyncEnabled = hoodieConfig.getStringOrDefault(HoodieSyncConfig.META_SYNC_ENABLED).toBoolean
    val syncClientToolClassSet = scala.collection.mutable.Set[String]()
    hoodieConfig.getString(META_SYNC_CLIENT_TOOL_CLASS_NAME).split(",").foreach(syncClass => syncClientToolClassSet += syncClass)

    // for backward compatibility
    if (hiveSyncEnabled) metaSyncEnabled = true

    // for AWS glue compatibility
    if (hoodieConfig.getString(HiveSyncConfigHolder.HIVE_SYNC_MODE) == HiveSyncMode.GLUE.name()) {
      syncClientToolClassSet += "org.apache.hudi.aws.sync.AwsGlueCatalogSyncTool"
    }

    if (metaSyncEnabled) {
      val fs = basePath.getFileSystem(spark.sessionState.newHadoopConf())
      val baseFileFormat = hoodieConfig.getStringOrDefault(HoodieSyncConfig.META_SYNC_BASE_FILE_FORMAT);
      val properties = TypedProperties.fromMap(hoodieConfig.getProps)
      properties.put(HiveSyncConfigHolder.HIVE_SYNC_SCHEMA_STRING_LENGTH_THRESHOLD.key, spark.sessionState.conf.getConf(StaticSQLConf.SCHEMA_STRING_LENGTH_THRESHOLD).toString)
      properties.put(HoodieSyncConfig.META_SYNC_SPARK_VERSION.key, SPARK_VERSION)
      properties.put(HoodieSyncConfig.META_SYNC_USE_FILE_LISTING_FROM_METADATA.key, hoodieConfig.getBoolean(HoodieMetadataConfig.ENABLE))
      if ((fs.getConf.get(HiveConf.ConfVars.METASTOREPWD.varname) == null || fs.getConf.get(HiveConf.ConfVars.METASTOREPWD.varname).isEmpty) &&
        (properties.get(HiveSyncConfigHolder.HIVE_PASS.key()) == null || properties.get(HiveSyncConfigHolder.HIVE_PASS.key()).toString.isEmpty || properties.get(HiveSyncConfigHolder.HIVE_PASS.key()).toString.equalsIgnoreCase(HiveSyncConfigHolder.HIVE_PASS.defaultValue()))) {
        try {
          val passwd = ShimLoader.getHadoopShims.getPassword(spark.sparkContext.hadoopConfiguration, HiveConf.ConfVars.METASTOREPWD.varname)
          if (passwd != null && !passwd.isEmpty) {
            fs.getConf.set(HiveConf.ConfVars.METASTOREPWD.varname, passwd)
            properties.put(HiveSyncConfigHolder.HIVE_PASS.key(), passwd)
          }
        } catch {
          case e: Exception =>
            log.info("Exception while trying to get Meta Sync password from hadoop credential store", e)
        }
      }
      // Collect exceptions in list because we want all sync to run. Then we can throw
      val failedMetaSyncs = new mutable.HashMap[String, HoodieException]()
      syncClientToolClassSet.foreach(impl => {
        try {
          SyncUtilHelpers.runHoodieMetaSync(impl.trim, properties, fs.getConf, fs, basePath.toString, baseFileFormat)
        } catch {
          case e: HoodieException =>
            log.info("SyncTool class " + impl.trim + " failed with exception", e)
            failedMetaSyncs.put(impl, e)
        }
      })
      if (failedMetaSyncs.nonEmpty) {
        throw getHoodieMetaSyncException(failedMetaSyncs.asJava)
      }
    }

    // Since Hive tables are now synced as Spark data source tables which are cached after Spark SQL queries
    // we must invalidate this table in the cache so writes are reflected in later queries
    if (metaSyncEnabled) {
      getHiveTableNames(hoodieConfig).foreach(name => {
        val syncDb = hoodieConfig.getStringOrDefault(HIVE_DATABASE)
        val qualifiedTableName = String.join(".", syncDb, name)
        if (spark.catalog.databaseExists(syncDb) && spark.catalog.tableExists(qualifiedTableName)) {
          spark.catalog.refreshTable(qualifiedTableName)
        }
      })
    }
    true
  }

  private def getHiveTableNames(hoodieConfig: HoodieConfig): List[String] = {
    val tableName = hoodieConfig.getStringOrDefault(HIVE_TABLE)
    val tableType = hoodieConfig.getStringOrDefault(TABLE_TYPE)

    if (tableType.equals(COW_TABLE_TYPE_OPT_VAL)) {
      List(tableName)
    } else {
      val roSuffix = if (hoodieConfig.getBooleanOrDefault(HIVE_SKIP_RO_SUFFIX_FOR_READ_OPTIMIZED_TABLE)) {
        ""
      } else {
        HiveSyncTool.SUFFIX_READ_OPTIMIZED_TABLE
      }
      List(tableName + roSuffix,
        tableName + HiveSyncTool.SUFFIX_SNAPSHOT_TABLE)
    }
  }

  /**
   * Group all table/action specific information into a case class.
   */
  case class TableInstantInfo(basePath: Path, instantTime: String, commitActionType: String, operation: WriteOperationType)

  private def commitAndPerformPostOperations(spark: SparkSession,
                                             schema: StructType,
                                             writeResult: HoodieWriteResult,
                                             parameters: Map[String, String],
                                             client: SparkRDDWriteClient[_],
                                             tableConfig: HoodieTableConfig,
                                             jsc: JavaSparkContext,
                                             tableInstantInfo: TableInstantInfo,
                                             extraPreCommitFn: Option[BiConsumer[HoodieTableMetaClient, HoodieCommitMetadata]]
                                            ): (Boolean, HOption[java.lang.String], HOption[java.lang.String]) = {
    val hasErrors = new AtomicBoolean(false)
    log.debug("Proceeding to commit the write.")
    // get extra metadata from props
    // 1. properties starting with commit metadata key prefix
    // 2. properties related to checkpoint in spark streaming
    val extraMetadataOpt = common.util.Option.of(DataSourceUtils.getExtraMetadata(parameters.asJava))
    val commitSuccess =
      client.commit(tableInstantInfo.instantTime, writeResult.getWriteStatuses,
        extraMetadataOpt,
        tableInstantInfo.commitActionType,
        writeResult.getPartitionToReplaceFileIds,
        common.util.Option.ofNullable(extraPreCommitFn.orNull),
        org.apache.hudi.common.util.Option.of(new SparkDataSourceWriteStatusValidator(tableInstantInfo.operation, hasErrors)))

    if (!hasErrors.get()) {
      if (commitSuccess) {
        log.info("Commit " + tableInstantInfo.instantTime + " successful!")
      }
      else {
        log.info("Commit " + tableInstantInfo.instantTime + " failed!")
      }

      val asyncCompactionEnabled = isAsyncCompactionEnabled(client, tableConfig, parameters, jsc.hadoopConfiguration())
      val compactionInstant: common.util.Option[java.lang.String] =
        if (asyncCompactionEnabled) {
          client.scheduleCompaction(extraMetadataOpt)
        } else {
          common.util.Option.empty()
        }

      log.debug(s"Compaction Scheduled is $compactionInstant")

      val asyncClusteringEnabled = isAsyncClusteringEnabled(client, parameters)
      val clusteringInstant: common.util.Option[java.lang.String] =
        if (asyncClusteringEnabled) {
          client.scheduleClustering(extraMetadataOpt)
        } else {
          common.util.Option.empty()
        }

      log.debug(s"Clustering Scheduled is $clusteringInstant")

      val metaSyncSuccess = metaSync(spark, HoodieWriterUtils.convertMapToHoodieConfig(parameters),
        tableInstantInfo.basePath, schema)

      log.debug(s"Is Async Compaction Enabled ? $asyncCompactionEnabled")
      (commitSuccess && metaSyncSuccess, compactionInstant, clusteringInstant)
    } else {
      (false, common.util.Option.empty(), common.util.Option.empty())
    }
  }

  private def isAsyncCompactionEnabled(client: SparkRDDWriteClient[_],
                                       tableConfig: HoodieTableConfig,
                                       parameters: Map[String, String], configuration: Configuration): Boolean = {
    log.debug(s"Config.inlineCompactionEnabled ? ${client.getConfig.inlineCompactionEnabled}")
    (asyncCompactionTriggerFnDefined && !client.getConfig.inlineCompactionEnabled
      && parameters.get(ASYNC_COMPACT_ENABLE.key).exists(r => r.toBoolean)
      && tableConfig.getTableType == MERGE_ON_READ)
  }

  private def isAsyncClusteringEnabled(client: SparkRDDWriteClient[_],
                                       parameters: Map[String, String]): Boolean = {
    log.debug(s"Config.asyncClusteringEnabled ? ${client.getConfig.isAsyncClusteringEnabled}")
    (asyncClusteringTriggerFnDefined && !client.getConfig.inlineClusteringEnabled
      && client.getConfig.isAsyncClusteringEnabled)
  }

  /**
   * Fetch table config for an already existing table and if save mode is not Overwrite.
   *
   * @param sparkContext         instance of {@link SparkContext} to use.
   * @param tablePath            table base path.
   * @param mode                 save mode in use.
   * @param hoodieTableConfigOpt return table config from this Option if present. else poll from a new metaClient.
   * @return {@link HoodieTableConfig} is conditions match. if not, returns null.
   */
  private def getHoodieTableConfig(sparkContext: SparkContext,
                                   tablePath: String,
                                   mode: SaveMode,
                                   hoodieTableConfigOpt: Option[HoodieTableConfig]): HoodieTableConfig = {
    if (tableExists && mode != SaveMode.Overwrite) {
      hoodieTableConfigOpt.getOrElse(
        HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConfWithCopy(sparkContext.hadoopConfiguration))
          .setBasePath(tablePath)
          .build().getTableConfig)
    } else {
      null
    }
  }

  /** The record key encoding explicitly requested for a new single-field complex keygen table, if any. */
  private def explicitComplexKeyGenEncoding(hoodieConfig: HoodieConfig): ComplexKeyGenEncoding = {
    if (hoodieConfig.contains(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING)) {
      ComplexKeyGenEncoding.fromString(hoodieConfig.getString(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING))
    } else {
      null
    }
  }

  private def mergeParamsAndGetHoodieConfig(optParams: Map[String, String],
                                            tableConfig: HoodieTableConfig, mode: SaveMode,
                                            isStreamingWrite: Boolean): (Map[String, String], HoodieConfig) = {
    val translatedOptions = DataSourceWriteOptions.mayBeDerivePartitionPath(optParams)
    var translatedOptsWithMappedTableConfig = mutable.Map.empty ++ translatedOptions.toMap
    if (tableConfig != null && mode != SaveMode.Overwrite) {
      // for missing write configs corresponding to table configs, fill them up.
      fetchMissingWriteConfigsFromTableConfig(tableConfig, optParams).foreach((kv) => translatedOptsWithMappedTableConfig += (kv._1 -> kv._2))
    }
    if (null != tableConfig && mode != SaveMode.Overwrite) {
      // over-ride only if not explicitly set by the user.
      tableConfig.getProps.asScala.filter(kv => !optParams.contains(kv._1))
        .foreach { case (key, value) =>
          translatedOptsWithMappedTableConfig += (key -> value)
        }
    }
    val mergedParams = mutable.Map.empty ++ HoodieWriterUtils.withDefaultIndexOfTableFormat(
      HoodieWriterUtils.parametersWithWriteDefaults(translatedOptsWithMappedTableConfig.toMap))
    if (!mergedParams.contains(HoodieTableConfig.TYPE.key) && mergedParams.contains(TABLE_TYPE.key)) {
      mergedParams(HoodieTableConfig.TYPE.key) = mergedParams(TABLE_TYPE.key)
    }
    if (mergedParams.contains(KEYGENERATOR_CLASS_NAME.key) && !mergedParams.contains(HoodieTableConfig.KEY_GENERATOR_TYPE.key)) {
      mergedParams(HoodieTableConfig.KEY_GENERATOR_TYPE.key) = KeyGeneratorType.fromClassName(mergedParams(DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key)).name
    }
    // use preCombineField to fill in PAYLOAD_ORDERING_FIELD_PROP_KEY
    val orderingFieldsStr = ConfigUtils.getOrderingFieldsStrDuringWrite(mergedParams.asJava)
    if (!StringUtils.isNullOrEmpty(orderingFieldsStr)) {
      mergedParams.put(HoodiePayloadProps.PAYLOAD_ORDERING_FIELD_PROP_KEY, orderingFieldsStr)
    }
    if (mergedParams.get(OPERATION.key()).get == INSERT_OPERATION_OPT_VAL && mergedParams.contains(DataSourceWriteOptions.INSERT_DUP_POLICY.key())
      && mergedParams.get(DataSourceWriteOptions.INSERT_DUP_POLICY.key()).get != FAIL_INSERT_DUP_POLICY) {
      // enable merge allow duplicates when operation type is insert
      mergedParams.getOrElseUpdate(HoodieWriteConfig.MERGE_ALLOW_DUPLICATE_ON_INSERTS_ENABLE.key(), "true")
    }
    // enable inline compaction for batch writes if applicable
    if (!isStreamingWrite
      && mergedParams.getOrElse(DataSourceWriteOptions.TABLE_TYPE.key(), COPY_ON_WRITE.name()) == MERGE_ON_READ.name()
      && !optParams.contains(HoodieCompactionConfig.INLINE_COMPACT.key())
      && !optParams.contains(DataSourceWriteOptions.ASYNC_COMPACT_ENABLE.key)) {
      mergedParams.put(HoodieCompactionConfig.INLINE_COMPACT.key(), "true")
    }
    // disable drop partition columns when upsert MOR table
    if (mergedParams.get(OPERATION.key).get == UPSERT_OPERATION_OPT_VAL
      && mergedParams.getOrElse(DataSourceWriteOptions.TABLE_TYPE.key, COPY_ON_WRITE.name) == MERGE_ON_READ.name) {
      mergedParams.put(HoodieTableConfig.DROP_PARTITION_COLUMNS.key, "false")
    }

    val tableVersion = if (tableConfig != null) {
      tableConfig.getTableVersion
    } else {
      HoodieTableVersion.fromVersionCode(
        SparkConfigUtils.getStringWithAltKeys(mergedParams, WRITE_TABLE_VERSION).toInt)
    }
    // Handle merge properties.
    if (!mergedParams.contains(DataSourceWriteOptions.RECORD_MERGE_MODE.key())
      || !mergedParams.contains(DataSourceWriteOptions.PAYLOAD_CLASS_NAME.key())
      || !mergedParams.contains(DataSourceWriteOptions.RECORD_MERGE_STRATEGY_ID.key())) {
      val inferredMergeConfigs = HoodieTableConfig.inferMergingConfigsForWrites(
        RecordMergeMode.getValue(mergedParams.getOrElse(DataSourceWriteOptions.RECORD_MERGE_MODE.key(), null)),
        mergedParams.getOrElse(DataSourceWriteOptions.PAYLOAD_CLASS_NAME.key(), ""),
        mergedParams.getOrElse(DataSourceWriteOptions.RECORD_MERGE_STRATEGY_ID.key(), ""),
        ConfigUtils.getOrderingFieldsStrDuringWrite(optParams.asJava),
        tableVersion)
      mergedParams.put(DataSourceWriteOptions.RECORD_MERGE_MODE.key(), inferredMergeConfigs.getLeft.name())
      mergedParams.put(HoodieTableConfig.RECORD_MERGE_MODE.key(), inferredMergeConfigs.getLeft.name())
      if (inferredMergeConfigs.getMiddle != null) {
        mergedParams.put(DataSourceWriteOptions.PAYLOAD_CLASS_NAME.key(), inferredMergeConfigs.getMiddle)
        mergedParams.put(HoodieTableConfig.PAYLOAD_CLASS_NAME.key(), inferredMergeConfigs.getMiddle)
      }
      if (inferredMergeConfigs.getRight != null) {
        mergedParams.put(DataSourceWriteOptions.RECORD_MERGE_STRATEGY_ID.key(), inferredMergeConfigs.getRight)
        mergedParams.put(HoodieTableConfig.RECORD_MERGE_STRATEGY_ID.key(), inferredMergeConfigs.getRight)
      }
    } else {
      mergedParams.put(HoodieTableConfig.PAYLOAD_CLASS_NAME.key(), mergedParams(HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key()))
      mergedParams.put(HoodieTableConfig.RECORD_MERGE_MODE.key(), mergedParams(HoodieWriteConfig.RECORD_MERGE_MODE.key()))
      mergedParams.put(HoodieTableConfig.RECORD_MERGE_STRATEGY_ID.key(), mergedParams(HoodieWriteConfig.RECORD_MERGE_STRATEGY_ID.key()))
    }

    val params = mergedParams.toMap
    (params, HoodieWriterUtils.convertMapToHoodieConfig(params))
  }

  private def extractConfigsRelatedToTimestampBasedKeyGenerator(keyGenerator: String,
                                                                params: Map[String, String]): Map[String, String] = {
    if (classOf[TimestampBasedKeyGenerator].getCanonicalName.equals(keyGenerator) ||
      classOf[TimestampBasedAvroKeyGenerator].getCanonicalName.equals(keyGenerator)) {
      val allKeys = getAllConfigKeys(HoodieTableConfig.PERSISTED_CONFIG_LIST)
      params.filterKeys(allKeys.contains).toMap
    } else {
      Map.empty
    }
  }

  private def getExecutionId(context: SparkContext, newQueryExecution: QueryExecution): Option[Long] = {
    // If the `QueryExecution` does not match the current execution ID, it means the execution ID
    // belongs to another plan job, so we couldn't update UI in this plan job.
    Option(context.getLocalProperty(SQLExecution.EXECUTION_ID_KEY))
      .map(_.toLong).filter(SQLExecution.getQueryExecution(_) eq newQueryExecution)
  }
}

object HoodieSparkSqlWriterInternal {
  // Check if duplicates should be dropped.
  def shouldDropDuplicatesForInserts(hoodieConfig: HoodieConfig): Boolean = {
    hoodieConfig.contains(INSERT_DUP_POLICY) &&
      hoodieConfig.getString(INSERT_DUP_POLICY).equalsIgnoreCase(DROP_INSERT_DUP_POLICY)
  }

  // Check if we should fail if duplicates are found.
  def shouldFailWhenDuplicatesFound(hoodieConfig: HoodieConfig): Boolean = {
    hoodieConfig.contains(INSERT_DUP_POLICY) &&
      hoodieConfig.getString(INSERT_DUP_POLICY).equalsIgnoreCase(FAIL_INSERT_DUP_POLICY)
  }

  // Check if deduplication is required.
  def isDeduplicationRequired(hoodieConfig: HoodieConfig): Boolean = {
    hoodieConfig.getBoolean(INSERT_DROP_DUPS) ||
      shouldFailWhenDuplicatesFound(hoodieConfig) ||
      shouldDropDuplicatesForInserts(hoodieConfig)
  }

  // An insert into a table of a non-native table format with a record key that sets no duplicate policy fails on
  // duplicate record keys. A native table keeps them unless a policy says otherwise. This is the format the table
  // loads, which is native for a name that no table format implementation answers to, such as NATIVE.
  def failsOnDuplicatesByDefault(hoodieConfig: HoodieConfig, tableMetaClient: HoodieTableMetaClient): Boolean = {
    !hoodieConfig.contains(INSERT_DUP_POLICY) &&
      !NativeTableFormat.TABLE_FORMAT.equals(tableMetaClient.getTableFormat.getName) &&
      !shouldAutoGenerateRecordKeys(hoodieConfig.getProps.asScala.toMap)
  }

  // Check if deduplication is needed.
  def isDeduplicationNeeded(operation: WriteOperationType): Boolean = {
    operation == WriteOperationType.INSERT
  }

  // Without the record level index its lookup reads the keys of the base files only, which misses the keys in the log
  // files of a merge-on-read table. The start of the commit may have dropped the index, as by rolling back a failed
  // write with the index disabled.
  private def validateRecordIndexFindsEveryKey(tableConfig: HoodieTableConfig, writeConfig: HoodieWriteConfig): Unit = {
    val isRecordIndex = writeConfig.getIndexType match {
      case HoodieIndex.IndexType.RECORD_INDEX | HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX |
           HoodieIndex.IndexType.RECORD_LEVEL_INDEX => true
      case _ => false
    }
    if (isRecordIndex && tableConfig.getTableType == HoodieTableType.MERGE_ON_READ
      && !tableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX)) {
      throw new HoodieException("Cannot insert the source records of a MERGE INTO whose merge condition is always false: " +
        "the record level index is not available, so the write cannot tell whether the table holds a record key")
    }
  }

  def handleInsertDuplicates(incomingRecords: JavaRDD[HoodieRecord[_]],
                             hoodieConfig: HoodieConfig,
                             tableMetaClient: HoodieTableMetaClient,
                             operation: WriteOperationType,
                             client: SparkRDDWriteClient[_],
                             instantTime: String): JavaRDD[HoodieRecord[_]] = {
    // Resolve duplicates on the committing client's engine context and config rather than a throwaway
    // context. The record index lookup this triggers collects its counters into a registry owned by the
    // context that ran the lookup, and postCommit drains the client's context; a separate context would
    // strand those counters and the INSERT would publish none. See RecordIndexLookupMetrics.
    lazy val engineContext = client.getEngineContext.asInstanceOf[HoodieSparkEngineContext]
    val mergeIntoInserts = isDeduplicationRequired(hoodieConfig) && isDeduplicationNeeded(operation) &&
      hoodieConfig.getBooleanOrDefault(HoodieSparkSqlWriter.SQL_MERGE_INTO_INSERTS)
    if (mergeIntoInserts) {
      validateRecordIndexFindsEveryKey(tableMetaClient.getTableConfig, client.getConfig)
    }
    if (!isDeduplicationNeeded(operation)) {
      incomingRecords
    } else if (shouldFailWhenDuplicatesFound(hoodieConfig)) {
      DataSourceUtils.failOnDuplicates(engineContext, incomingRecords, client.getConfig, instantTime, true)
      incomingRecords
    } else if (isDeduplicationRequired(hoodieConfig)) {
      DataSourceUtils.handleDuplicates(engineContext, incomingRecords, client.getConfig, false)
    } else if (failsOnDuplicatesByDefault(hoodieConfig, tableMetaClient)) {
      DataSourceUtils.failOnDuplicatesByDefault(engineContext, incomingRecords, client.getConfig, instantTime)
      incomingRecords
    } else {
      incomingRecords
    }
  }
}
