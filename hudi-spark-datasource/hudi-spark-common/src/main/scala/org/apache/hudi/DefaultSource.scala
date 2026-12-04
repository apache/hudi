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

import org.apache.hudi.DataSourceReadOptions._
import org.apache.hudi.DataSourceWriteOptions.{BOOTSTRAP_OPERATION_OPT_VAL, OPERATION, STREAMING_CHECKPOINT_IDENTIFIER}
import org.apache.hudi.cdc.HoodieCDCFileIndex
import org.apache.hudi.common.config.HoodieStorageConfig
import org.apache.hudi.common.model.HoodieTableType.{COPY_ON_WRITE, MERGE_ON_READ}
import org.apache.hudi.common.model.WriteConcurrencyMode
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.util.{ConfigUtils, TablePathUtils}
import org.apache.hudi.common.util.HoodieStorageUtils
import org.apache.hudi.common.util.ValidationUtils.checkState
import org.apache.hudi.config.HoodieWriteConfig.{WRITE_CONCURRENCY_MODE, WRITE_TABLE_VERSION}
import org.apache.hudi.exception.{HoodieException, HoodieSchemaNotFoundException}
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.io.storage.HoodieSparkIOFactory
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.util.SparkConfigUtils

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession, SQLContext}
import org.apache.spark.sql.execution.streaming.{Sink, Source}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils.isUsingHiveCatalog
import org.apache.spark.sql.hudi.streaming.{HoodieEarliestOffsetRangeLimit, HoodieLatestOffsetRangeLimit, HoodieSourceAdmissionControl, HoodieSpecifiedOffsetRangeLimit, HoodieStreamSourceV1, HoodieStreamSourceV2}
import org.apache.spark.sql.sources._
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

import scala.collection.JavaConverters._

/**
  * Hoodie Spark Datasource, for reading and writing hoodie tables
  *
  */
class DefaultSource extends RelationProvider
  with SchemaRelationProvider
  with CreatableRelationProvider
  with DataSourceRegister
  with StreamSinkProvider
  with StreamSourceProvider
  with SparkAdapterSupport
  with Serializable {

  SparkSession.getActiveSession.foreach { spark =>
    val sparkVersion = spark.version
    if (sparkVersion.startsWith("0.") || sparkVersion.startsWith("1.") || sparkVersion.startsWith("2.")) {
      // Enable "passPartitionByAsOptions" to support "write.partitionBy(...)"
      spark.conf.set("spark.sql.legacy.sources.write.passPartitionByAsOptions", "true")
    }
    // Always use spark io factory
    spark.sparkContext.hadoopConfiguration.set(HoodieStorageConfig.HOODIE_IO_FACTORY_CLASS.key(),
      classOf[HoodieSparkIOFactory].getName)
    // Revisit EMRFS incompatibilities, for now disable
    spark.sparkContext.hadoopConfiguration.set("fs.s3.metadata.cache.expiration.seconds", "0")
  }

  private val log = LoggerFactory.getLogger(classOf[DefaultSource])

  override def createRelation(sqlContext: SQLContext,
                              parameters: Map[String, String]): BaseRelation = {
    try {
      val relation = createRelation(sqlContext, parameters, null)
      if (relation.schema.isEmpty) {
        new EmptyRelation(sqlContext, new StructType())
      } else {
        relation
      }
    } catch {
      case _: HoodieSchemaNotFoundException => new EmptyRelation(sqlContext, new StructType())
      case e => throw e
    }
  }

  override def createRelation(sqlContext: SQLContext,
                              optParams: Map[String, String],
                              schema: StructType): BaseRelation = {
    val path = optParams.get("path")
    val readPathsStr = optParams.get(DataSourceReadOptions.READ_PATHS.key)

    // These are three independent problems and each gets its own message. They used to share one
    // condition, so a user passing plain partition paths through read.paths was told that their
    // non-glob paths were unsupported glob paths, which is neither true nor actionable.
    //
    // Checked before any storage handle is built, so a doomed call does not open one first.
    //
    // read.paths is reported ahead of a glob in 'path' because it is the more fundamental of the
    // two: the option is gone entirely, and its replacement resolves the glob case as well.
    if (readPathsStr.isDefined) {
      // Deliberately fires for an explicitly empty value too: setting the key at all is asking for
      // an option that no longer exists. 1.2.0 already rejected "" here, since Some("") made the
      // old readPaths.nonEmpty check true, so this keeps the rejection and only reworks the wording.
      throw new HoodieException(
        s"'${READ_PATHS.key()}' is no longer supported as of Hudi 1.2.0. ${DefaultSource.LOAD_BASE_PATH_INSTEAD}")
    }
    if (path.isEmpty) {
      // Does not offer read.paths as an alternative: setting it throws above.
      throw new HoodieException(s"'path' must be specified. ${DefaultSource.LOAD_BASE_PATH_INSTEAD}")
    }
    if (path.get.contains("*")) {
      throw new HoodieException(
        s"Glob paths are not supported as of Hudi 1.2.0. ${DefaultSource.LOAD_BASE_PATH_INSTEAD}")
    }

    val storage = HoodieStorageUtils.getStorage(
      path.get, HadoopFSUtils.getStorageConf(sqlContext.sparkContext.hadoopConfiguration))

    // Add default options for unspecified read options keys.
    // Effective precedence (low -> high):
    // 1) global DFS props
    // 2) spark.hoodie.* SQL confs (normalized to hoodie.* in collectHoodieAndSparkHoodieConfs)
    // 3) hoodie.* SQL confs
    // 4) explicit DataFrame/DataSource options
    val parameters = DataSourceOptionsHelper.parametersWithReadDefaults(
      DataSourceOptionsHelper.collectHoodieAndSparkHoodieConfs(sqlContext, optParams))

    // Get the table base path
    val tablePath = DataSourceUtils.getTablePath(storage, Seq(new StoragePath(path.get)).asJava)
    log.info("Obtained hudi table path: " + tablePath)

    val metaClient = HoodieTableMetaClient.builder().setMetaserverConfig(parameters.toMap.asJava)
      .setConf(storage.getConf.newInstance())
      .setBasePath(tablePath).build()

    // Add preCombineField to options for buildReaderWithPartitionValues properly
    val options = if (metaClient.getTableConfig.getOrderingFieldsStr.isPresent) {
      parameters ++ Map(HoodieTableConfig.ORDERING_FIELDS.key -> metaClient.getTableConfig.getOrderingFieldsStr.orElse(null))
    } else {
      parameters
    }

    // Spark's DataSource.resolveRelation() invokes this 3-arg overload directly via the
    // SchemaRelationProvider path when a user-supplied schema is present (e.g.
    // spark.read.schema(...).load(path)). The 2-arg overload catches
    // HoodieSchemaNotFoundException and returns an EmptyRelation, but that catch is bypassed
    // on this path, so we mirror the same handling here. Preserve the caller-supplied schema
    // so subsequent query analysis (e.g. column resolution in WHERE clauses) sees the
    // HMS-known columns even though the on-disk table is schemaless. The 2-arg overload also
    // re-enters this method with schema=null, so we must fall back to an empty StructType
    // when schema is null to avoid an NPE in the 2-arg overload's relation.schema.isEmpty check.
    val relation = try {
      DefaultSource.createRelation(sqlContext, metaClient, schema, options.toMap)
    } catch {
      case _: HoodieSchemaNotFoundException =>
        new EmptyRelation(sqlContext, Option(schema).getOrElse(new StructType()))
    }
    log.info(s"Created relation ${relation.getClass.getSimpleName} with ${options.size} resolved options")
    relation
  }

  /**
   * This DataSource API is used for writing the DataFrame at the destination. For now, we are returning a dummy
   * relation here because Spark does not really make use of the relation returned, and just returns an empty
   * dataset at [[org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand.run()]]. This saves us the cost
   * of creating and returning a parquet relation here.
   *
   * TODO: Revisit to return a concrete relation here when we support CREATE TABLE AS for Hudi with DataSource API.
   * That is the only case where Spark seems to actually need a relation to be returned here
   * [[org.apache.spark.sql.execution.datasources.DataSource.writeAndRead()]]
   *
   * @param sqlContext Spark SQL Context
   * @param mode       Mode for saving the DataFrame at the destination
   * @param optParams  Parameters passed as part of the DataFrame write operation
   * @param df         Spark DataFrame to be written
   * @return Spark Relation
   */
  override def createRelation(sqlContext: SQLContext,
                              mode: SaveMode,
                              optParams: Map[String, String],
                              df: DataFrame): BaseRelation = {
    // Pull `spark.hoodie.*` from SparkConf, normalize to canonical `hoodie.*`, and merge
    // with explicit options (explicit options win), so configs like
    // `--conf spark.hoodie.datasource.hive_sync.use_spark_catalog=true` are honored on
    // writes too. Unlike the read path, we deliberately do NOT forward bare `hoodie.*`
    // session confs here: the DataFrame write path historically honored only the explicit
    // `.option(...)` map, and injecting ambient session `hoodie.*` state would silently
    // change every write. `HoodieSparkSqlWriter` and downstream callers see only canonical keys.
    val effectiveOpts =
      DataSourceOptionsHelper.collectSparkHoodieConfs(sqlContext, optParams)
    try {
      if (effectiveOpts.get(OPERATION.key).contains(BOOTSTRAP_OPERATION_OPT_VAL)) {
        HoodieSparkSqlWriter.bootstrap(sqlContext, mode, effectiveOpts, df)
      } else {
        val (success, _, _, _, _, _) = HoodieSparkSqlWriter.write(sqlContext, mode, effectiveOpts, df)
        if (!success) {
          throw new HoodieException("Failed to write to Hudi")
        }
      }
    }
    finally {
      HoodieSparkSqlWriter.cleanup()
    }

    new HoodieEmptyRelation(sqlContext, df.schema)
  }

  override def createSink(sqlContext: SQLContext,
                          optParams: Map[String, String],
                          partitionColumns: Seq[String],
                          outputMode: OutputMode): Sink = {
    // Capture the flow's SQLConf once. The same canonical options must drive validation,
    // checkpoint deduplication and every micro-batch write, even if the session changes later.
    val sessionOpts = DataSourceOptionsHelper.collectSparkHoodieConfs(sqlContext, Map.empty)
    val effectiveOpts = DataSourceOptionsHelper.collectSparkHoodieConfs(sqlContext, optParams)
    val overriddenKeys = sessionOpts.keys.filter(key => effectiveOpts.get(key) != sessionOpts.get(key)).toSeq.sorted
    if (overriddenKeys.nonEmpty) {
      log.warn(s"Explicit streaming writer/storage options override session spark.hoodie.* settings for: ${overriddenKeys.mkString(", ")}. "
        + "Check legacy table storage options if a flow's SET does not take effect.")
    }
    validateMultiWriterConfigs(effectiveOpts)
    new HoodieStreamingSink(
      sqlContext,
      effectiveOpts,
      partitionColumns,
      outputMode)
  }

  def validateMultiWriterConfigs(options: Map[String, String]) : Unit = {
    if (ConfigUtils.resolveEnum(classOf[WriteConcurrencyMode], options.getOrElse(WRITE_CONCURRENCY_MODE.key(),
      WRITE_CONCURRENCY_MODE.defaultValue())).supportsMultiWriter()) {
      // ensure some valid value is set for identifier
      checkState(options.contains(STREAMING_CHECKPOINT_IDENTIFIER.key()), "For multi-writer scenarios, please set "
        + STREAMING_CHECKPOINT_IDENTIFIER.key() + ". Each writer should set different values for this identifier")
    }
  }

  override def shortName(): String = "hudi_v1"

  override def sourceSchema(sqlContext: SQLContext,
                            schema: Option[StructType],
                            providerName: String,
                            parameters: Map[String, String]): (String, StructType) = {
    HoodieSourceAdmissionControl.readLimit(DataSourceOptionsHelper.collectHoodieAndSparkHoodieConfs(sqlContext, parameters))
    val path = parameters.get("path")
    if (path.isEmpty || path.get == null) {
      throw new HoodieException(s"'path'  must be specified.")
    }
    val metaClient = HoodieTableMetaClient.builder().setConf(
      HadoopFSUtils.getStorageConf(sqlContext.sparkSession.sessionState.newHadoopConf()))
      .setBasePath(path.get).build()

    val sqlSchema = DefaultSource.resolveSchema(metaClient, parameters, schema)
    (shortName(), sqlSchema)
  }

  override def createSource(sqlContext: SQLContext,
                            metadataPath: String,
                            schema: Option[StructType],
                            providerName: String,
                            parameters: Map[String, String]): Source = {
    HoodieSourceAdmissionControl.readLimit(DataSourceOptionsHelper.collectHoodieAndSparkHoodieConfs(sqlContext, parameters))
    val offsetRangeLimit = parameters.getOrElse(START_OFFSET.key(), START_OFFSET.defaultValue()) match {
      case offset if offset.equalsIgnoreCase("earliest") =>
        HoodieEarliestOffsetRangeLimit
      case offset if offset.equalsIgnoreCase("latest") =>
        HoodieLatestOffsetRangeLimit
      case instantTime =>
        HoodieSpecifiedOffsetRangeLimit(instantTime)
    }

    // NOTE: In cases when Hive Metastore is used as catalog and the table is partitioned, schema in the HMS might contain
    //       Hive-specific partitioning columns created specifically for HMS to handle partitioning appropriately. In that
    //       case  we opt in to not be providing catalog's schema, and instead force Hudi relations to fetch the schema
    //       from the table itself
    val userSchema = if (isUsingHiveCatalog(sqlContext.sparkSession)) {
      None
    } else {
      schema
    }

    val storageConf = HadoopFSUtils.getStorageConf(sqlContext.sparkSession.sessionState.newHadoopConf())
    val tablePath: StoragePath = {
      val path = new StoragePath(parameters.getOrElse("path", "Missing 'path' option"))
      val fs = HoodieStorageUtils.getStorage(path, storageConf)
      TablePathUtils.getTablePath(fs, path).get()
    }
    val metaClient = HoodieTableMetaClient.builder()
      .setConf(storageConf.newInstance()).setBasePath(tablePath.toString).build()
    // Check if the streaming table read version is set. If set, use the corresponding source
    // which uses the version corresponding to IncrementalRelation to read the data. And, also
    // does the checkpoint management based on the version.
    val targetTableVersion: Integer = Integer.parseInt(
      parameters.getOrElse(WRITE_TABLE_VERSION.key, WRITE_TABLE_VERSION.defaultValue.toString))
    val readTableVersion = if (SparkConfigUtils.containsConfigProperty(parameters, STREAMING_READ_TABLE_VERSION)) {
      Integer.parseInt(parameters(STREAMING_READ_TABLE_VERSION.key))
    } else {
      metaClient.getTableConfig.getTableVersion.versionCode()
    }
    if (readTableVersion >= HoodieTableVersion.EIGHT.versionCode()) {
      new HoodieStreamSourceV2(
        sqlContext, metaClient, metadataPath, userSchema, parameters, offsetRangeLimit, HoodieTableVersion.fromVersionCode(targetTableVersion))
    } else {
      new HoodieStreamSourceV1(
        sqlContext, metaClient, metadataPath, userSchema, parameters, offsetRangeLimit, HoodieTableVersion.fromVersionCode(targetTableVersion))
    }
  }
}

object DefaultSource {

  private val log = LoggerFactory.getLogger(classOf[DefaultSource])

  /**
   * What to do instead, appended to every rejection in
   * `createRelation(sqlContext, optParams, schema)` so the user is never told only what does not
   * work. Predicates on the partition columns are pushed down and prune partitions before any file
   * is listed, which is what selecting paths by hand was for.
   * See HoodieFileIndex#prunePartitionsAndGetFileSlices.
   */
  private[hudi] val LOAD_BASE_PATH_INSTEAD: String =
    "Load the table base path and filter on the partition columns instead, for example " +
      "spark.read.format(\"hudi\").load(basePath).where(\"part = 'a'\"): such predicates are " +
      "pushed down and prune partitions before files are listed."

  def createRelation(sqlContext: SQLContext,
                     metaClient: HoodieTableMetaClient,
                     schema: StructType,
                     parameters: Map[String, String]): BaseRelation = {
    val tableType = metaClient.getTableType
    val isBootstrappedTable = metaClient.getTableConfig.getBootstrapBasePath.isPresent
    val queryType = SparkConfigUtils.getStringWithAltKeys(parameters, QUERY_TYPE)
    val isCdcQuery = queryType == QUERY_TYPE_INCREMENTAL_OPT_VAL &&
      parameters.get(INCREMENTAL_FORMAT.key).contains(INCREMENTAL_FORMAT_CDC_VAL)

    val createTimeLineRln = parameters.get(DataSourceReadOptions.CREATE_TIMELINE_RELATION.key())
    val createFSRln = parameters.get(DataSourceReadOptions.CREATE_FILESYSTEM_RELATION.key())

    if (createTimeLineRln.isDefined) {
      new TimelineRelation(sqlContext, parameters, metaClient)
    } else if (createFSRln.isDefined) {
      new FileSystemRelation(sqlContext, parameters, metaClient)
    } else {
      log.info(s"Is bootstrapped table => $isBootstrappedTable, tableType is: $tableType, queryType is: $queryType")

      // NOTE: In cases when Hive Metastore is used as catalog and the table is partitioned, schema in the HMS might contain
      //       Hive-specific partitioning columns created specifically for HMS to handle partitioning appropriately. In that
      //       case  we opt in to not be providing catalog's schema, and instead force Hudi relations to fetch the schema
      //       from the table itself
      val userSchema = if (isUsingHiveCatalog(sqlContext.sparkSession)) {
        None
      } else {
        Option(schema)
      }

      lazy val isNotMetadataTable = !metaClient.isMetadataTable
      lazy val tableVersion = if (SparkConfigUtils.containsConfigProperty(parameters, INCREMENTAL_READ_TABLE_VERSION)) {
        Integer.parseInt(parameters(INCREMENTAL_READ_TABLE_VERSION.key))
      } else {
        metaClient.getTableConfig.getTableVersion.versionCode()
      }
      lazy val hoodieTableSupportsCompletionTime = tableVersion >= HoodieTableVersion.EIGHT.versionCode()
      if (metaClient.getCommitsTimeline.filterCompletedInstants.countInstants() == 0) {
        new EmptyRelation(sqlContext, resolveSchema(metaClient, parameters, Some(schema)))
      } else if (isCdcQuery) {
        if (tableType == COPY_ON_WRITE) {
          new HoodieCopyOnWriteCDCHadoopFsRelationFactory(
            sqlContext, metaClient, parameters, userSchema, isBootstrap = false).build()
        } else {
          new HoodieMergeOnReadCDCHadoopFsRelationFactory(
            sqlContext, metaClient, parameters, userSchema, isBootstrap = false).build()
        }
      } else {

        (tableType, queryType, isBootstrappedTable) match {
          case (COPY_ON_WRITE, QUERY_TYPE_SNAPSHOT_OPT_VAL, false) |
               (COPY_ON_WRITE, QUERY_TYPE_READ_OPTIMIZED_OPT_VAL, false) |
               (MERGE_ON_READ, QUERY_TYPE_READ_OPTIMIZED_OPT_VAL, false) =>
            if (isNotMetadataTable) {
              new HoodieCopyOnWriteSnapshotHadoopFsRelationFactory(
                sqlContext, metaClient, parameters, userSchema, isBootstrap = false).build()
            } else {
              resolveBaseFileOnlyRelation(sqlContext, userSchema, metaClient, parameters)
            }
          case (COPY_ON_WRITE, QUERY_TYPE_INCREMENTAL_OPT_VAL, _) =>
            if (hoodieTableSupportsCompletionTime) {
              new HoodieCopyOnWriteIncrementalHadoopFsRelationFactoryV2(
                sqlContext, metaClient, parameters, userSchema, isBootstrappedTable).build()
            } else {
              new HoodieCopyOnWriteIncrementalHadoopFsRelationFactoryV1(
                sqlContext, metaClient, parameters, userSchema, isBootstrappedTable).build()
            }

          case (MERGE_ON_READ, QUERY_TYPE_SNAPSHOT_OPT_VAL, false) =>
            if (isNotMetadataTable) {
              new HoodieMergeOnReadSnapshotHadoopFsRelationFactory(
                sqlContext, metaClient, parameters, userSchema, isBootstrap = false).build()
            } else {
              new MergeOnReadSnapshotRelation(sqlContext, parameters, metaClient, userSchema)
            }

          case (MERGE_ON_READ, QUERY_TYPE_SNAPSHOT_OPT_VAL, true) =>
            new HoodieMergeOnReadSnapshotHadoopFsRelationFactory(
              sqlContext, metaClient, parameters, userSchema, isBootstrap = true).build()

          case (MERGE_ON_READ, QUERY_TYPE_INCREMENTAL_OPT_VAL, _) =>
            if (hoodieTableSupportsCompletionTime) {
              new HoodieMergeOnReadIncrementalHadoopFsRelationFactoryV2(
                sqlContext, metaClient, parameters, userSchema, isBootstrappedTable).build()
            } else {
              new HoodieMergeOnReadIncrementalHadoopFsRelationFactoryV1(
                sqlContext, metaClient, parameters, userSchema, isBootstrappedTable).build()
            }

          case (_, _, true) =>
            new HoodieCopyOnWriteSnapshotHadoopFsRelationFactory(
              sqlContext, metaClient, parameters, userSchema, isBootstrap = true).build()

          case (_, _, _) =>
            throw new HoodieException(s"Invalid query type : $queryType for tableType: $tableType," +
              s"isBootstrappedTable: $isBootstrappedTable ")
        }
      }
    }
  }

  private def resolveBaseFileOnlyRelation(sqlContext: SQLContext,
                                          userSchema: Option[StructType],
                                          metaClient: HoodieTableMetaClient,
                                          optParams: Map[String, String]): BaseRelation = {
    val baseRelation = new BaseFileOnlyRelation(sqlContext, metaClient, optParams, userSchema)

    // NOTE: We fallback to [[HadoopFsRelation]] in all of the cases except ones requiring usage of
    //       [[BaseFileOnlyRelation]] to function correctly. This is necessary to maintain performance parity w/
    //       vanilla Spark, since some of the Spark optimizations are predicated on the using of [[HadoopFsRelation]].
    //
    //       You can check out HUDI-3896 for more details
    if (baseRelation.hasSchemaOnRead) {
      baseRelation
    } else {
      baseRelation.toHadoopFsRelation
    }
  }

  private def resolveSchema(metaClient: HoodieTableMetaClient,
                            parameters: Map[String, String],
                            schema: Option[StructType]): StructType = {
    val isCdcQuery = HoodieCDCFileIndex.isCDCEnabled(metaClient) &&
      parameters.get(QUERY_TYPE.key).contains(QUERY_TYPE_INCREMENTAL_OPT_VAL) &&
      parameters.get(INCREMENTAL_FORMAT.key).contains(INCREMENTAL_FORMAT_CDC_VAL)
    if (isCdcQuery) {
      HoodieCDCFileIndex.FULL_CDC_SPARK_SCHEMA
    } else {
      val schemaResolver = new TableSchemaResolver(metaClient)
      try {
        val schema = schemaResolver.getTableSchema
        HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(schema)
      } catch {
        case _: Exception =>
          if (schema.isEmpty || schema.get == null) {
            throw new HoodieSchemaNotFoundException("Failed to resolve source schema")
          }
          schema.get
      }
    }
  }
}
