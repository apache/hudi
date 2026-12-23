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

package org.apache.spark.sql.hudi

import org.apache.hudi.{DataSourceReadOptions, HoodieSchemaConversionUtils, SparkAdapterSupport}
import org.apache.hudi.DataSourceWriteOptions.COMMIT_METADATA_KEYPREFIX
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.NativeTableFormat
import org.apache.hudi.common.config.{HoodieMetadataConfig, TypedProperties}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.HoodieRecord
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, TableSchemaResolver}
import org.apache.hudi.common.table.read.IncrementalQueryAnalyzer
import org.apache.hudi.common.table.timeline.{HoodieInstantTimeGenerator, HoodieTimeline, TimelineUtils}
import org.apache.hudi.common.table.timeline.TimelineUtils.parseDateFromInstantTime
import org.apache.hudi.common.util.PartitionPathEncodeUtils
import org.apache.hudi.exception.HoodieException
import org.apache.hudi.keygen.KeyGenUtils
import org.apache.hudi.storage.{HoodieStorage, StoragePath, StoragePathInfo}
import org.apache.hudi.util.SparkConfigUtils

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, HoodieCatalogTable}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, Expression, Literal}
import org.apache.spark.sql.hudi.command.exception.HoodieAnalysisException
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.types._

import java.net.URI
import java.text.SimpleDateFormat
import java.util.Locale

import scala.collection.JavaConverters._
import scala.util.Try

object HoodieSqlCommonUtils extends SparkAdapterSupport {

  /**
   * Whether the table is of a non-native table format, see [[HoodieTableConfig.TABLE_FORMAT]]. This is the format
   * the table loads, which is native for a name that no table format implementation answers to, such as NATIVE.
   */
  def isNonNativeTableFormat(sparkSession: SparkSession, table: CatalogTable): Boolean =
    !NativeTableFormat.TABLE_FORMAT.equals(new HoodieCatalogTable(sparkSession, table).metaClient.getTableFormat.getName)
  // NOTE: {@code SimpleDataFormat} is NOT thread-safe
  // TODO replace w/ DateTimeFormatter
  private val defaultDateFormat =
  ThreadLocal.withInitial(new java.util.function.Supplier[SimpleDateFormat] {
    override def get() = new SimpleDateFormat("yyyy-MM-dd")
  })

  def getTableSqlSchema(metaClient: HoodieTableMetaClient,
                        includeMetadataFields: Boolean = false): Option[StructType] = {
    val schemaResolver = new TableSchemaResolver(metaClient)
    val schema = try Some(schemaResolver.getTableSchema(includeMetadataFields))
    catch {
      case _: Throwable => None
    }
    // The cache behind convertHoodieSchemaToStructType ignores field docs, so it can return outdated comments
    schema.map(HoodieSchemaConversionUtils.convertHoodieSchemaToDataType(_).asInstanceOf[StructType])
  }

  def getAllPartitionPaths(spark: SparkSession, table: CatalogTable, metaClient: HoodieTableMetaClient): Seq[String] = {
    val sparkEngine = new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext))
    val metadataConfig = {
      val properties = TypedProperties.fromMap((spark.sessionState.conf.getAllConfs ++ table.storage.properties ++ table.properties).asJava)
      HoodieMetadataConfig.newBuilder.fromProperties(properties).build()
    }
    FSUtils.getAllPartitionPaths(sparkEngine, metaClient, metadataConfig).asScala.toSeq
  }

  def getFilesInPartitions(spark: SparkSession,
                           table: CatalogTable,
                           metaClient: HoodieTableMetaClient,
                           partitionPaths: Seq[String]): Map[String, Seq[StoragePathInfo]] = {
    val sparkEngine = new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext))
    val metadataConfig = {
      val properties = TypedProperties.fromMap((spark.sessionState.conf.getAllConfs ++ table.storage.properties ++ table.properties).asJava)
      HoodieMetadataConfig.newBuilder.fromProperties(properties).build()
    }
    FSUtils.getFilesInPartitions(sparkEngine, metaClient, metadataConfig, partitionPaths.toArray).asScala
      .map(e => (e._1, e._2.asScala.toSeq))
      .toMap
  }

  /**
   * Determine whether slash separated date partitioning is enabled
   */
  def isSlashSeparatedDatePartitioning(partitionPaths: Seq[String], table: CatalogTable): Boolean = {
    if (table.partitionColumnNames.nonEmpty) {
      partitionPaths.forall(partitionPath => {
        table.partitionColumnNames.size == 1 && partitionPath.split("/").length == 3
      })
    } else {
      false
    }
  }

  /**
   * This method is used to compatible with the old non-hive-styled partition table.
   * By default we enable the "hoodie.datasource.write.hive_style_partitioning"
   * when writing data to hudi table by spark sql by default.
   * If the exist table is a non-hive-styled partitioned table, we should
   * disable the "hoodie.datasource.write.hive_style_partitioning" when
   * merge or update the table. Or else, we will get an incorrect merge result
   * as the partition path mismatch.
   */
  def isHiveStyledPartitioning(partitionPaths: Seq[String], table: CatalogTable): Boolean = {
    if (table.partitionColumnNames.nonEmpty) {
      val isHiveStylePartitionPath = (path: String) => {
        val fragments = path.split("/")
        if (fragments.size != table.partitionColumnNames.size) {
          false
        } else {
          fragments.zip(table.partitionColumnNames).forall {
            case (pathFragment, partitionColumn) => pathFragment.startsWith(s"$partitionColumn=")
          }
        }
      }
      partitionPaths.forall(isHiveStylePartitionPath)
    } else {
      true
    }
  }

  /**
   * Determine whether URL encoding is enabled
   */
  def isUrlEncodeEnabled(partitionPaths: Seq[String], table: CatalogTable): Boolean = {
    if (table.partitionColumnNames.nonEmpty) {
      partitionPaths.forall(partitionPath => partitionPath.split("/").length == table.partitionColumnNames.size)
    } else {
      false
    }
  }

  /**
   * Add the hoodie meta fields to the schema.
   * @param schema
   * @return
   */
  def addMetaFields(schema: StructType): StructType = {
    val metaFields = HoodieRecord.HOODIE_META_COLUMNS.asScala
    // filter the meta field to avoid duplicate field.
    val dataFields = schema.fields.filterNot(f => metaFields.contains(f.name))
    val fields = metaFields.map(StructField(_, StringType)) ++ dataFields
    StructType(fields.toSeq)
  }

  private lazy val metaFields = HoodieRecord.HOODIE_META_COLUMNS.asScala.toSet

  /**
   * Remove the meta fields from the schema.
   * @param schema
   * @return
   */
  def removeMetaFields(schema: StructType): StructType = {
    StructType(schema.fields.filterNot(f => isMetaField(f.name)))
  }

  def isMetaField(name: String): Boolean = {
    metaFields.contains(name)
  }

  def removeMetaFields[T <: Attribute](attrs: Seq[T]): Seq[T] = {
    attrs.filterNot(attr => isMetaField(attr.name))
  }

  /**
   * Get the table location.
   * @param tableId
   * @param spark
   * @return
   */
  def getTableLocation(tableId: TableIdentifier, spark: SparkSession): String = {
    val table = spark.sessionState.catalog.getTableMetadata(tableId)
    getTableLocation(table, spark)
  }

  def getTableLocation(properties: Map[String, String], identifier: TableIdentifier, sparkSession: SparkSession): String = {
    val location: Option[String] = Some(properties.getOrElse("location", ""))
    val isManaged = location.isEmpty || location.get.isEmpty
    val uri = if (isManaged) {
      Some(sparkSession.sessionState.catalog.defaultTablePath(identifier))
    } else {
      Some(new StoragePath(location.get).toUri)
    }
    getTableLocation(uri, identifier, sparkSession)
  }

  def getTableLocation(table: CatalogTable, sparkSession: SparkSession): String = {
    val uri = table.storage.locationUri.orElse {
      Some(sparkSession.sessionState.catalog.defaultTablePath(table.identifier))
    }
    getTableLocation(uri, table.identifier, sparkSession)
  }

  def getTableLocation(uri: Option[URI], identifier: TableIdentifier, sparkSession: SparkSession): String = {
    val conf = sparkSession.sessionState.newHadoopConf()
    uri.map(makePathQualified(_, conf))
      .map(removePlaceHolder)
      .getOrElse(throw new IllegalArgumentException(s"Missing location for $identifier"))
  }

  private def removePlaceHolder(path: String): String = {
    if (path == null || path.length == 0) {
      path
    } else if (path.endsWith("-__PLACEHOLDER__")) {
      path.substring(0, path.length() - 16)
    } else {
      path
    }
  }

  def makePathQualified(path: URI, hadoopConf: Configuration): String = {
    val hadoopPath = new Path(path)
    val fs = hadoopPath.getFileSystem(hadoopConf)
    fs.makeQualified(hadoopPath).toUri.toString
  }

  /**
   * Check if the hoodie.properties exists in the table path.
   */
  def tableExistsInPath(tablePath: String, storage: HoodieStorage): Boolean = {
    val basePath = new StoragePath(tablePath)
    val metaPath = new StoragePath(basePath, HoodieTableMetaClient.METAFOLDER_NAME)
    storage.exists(metaPath)
  }

  /**
   * Check if Sql options are Hoodie Config keys.
   *
   * TODO: standardize the key prefix so that we don't need this helper (HUDI-4935)
   */
  private def isHoodieConfigKey(key: String, commitMetadataKeyPrefix: String): Boolean =
    key.startsWith("hoodie.") || key.startsWith(commitMetadataKeyPrefix) ||
      key == DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key

  def filterHoodieConfigs(opts: Map[String, String]): Map[String, String] =
    opts.filterKeys(isHoodieConfigKey(_,
      opts.getOrElse(COMMIT_METADATA_KEYPREFIX.key, COMMIT_METADATA_KEYPREFIX.defaultValue()))).toMap

  def extractSparkPrefixedHoodieConfigs(opts: Map[String, String]): Map[String, String] =
    opts.filter { case (k, _) => k.startsWith("spark.hoodie.") }
      .map { case (k, v) => (k.stripPrefix("spark."), v) }

  /**
   * Checks whether Spark is using Hive as Session's Catalog
   */
  def isUsingHiveCatalog(sparkSession: SparkSession): Boolean =
    sparkSession.sessionState.conf.getConf(StaticSQLConf.CATALOG_IMPLEMENTATION) == "hive"

  private val SUPPORTED_FORMATS_MSG: String =
    "Supported time formats are: 'yyyyMMddHHmmss[SSS]', 'yyyy-MM-dd', " +
      "'yyyy-MM-dd HH:mm:ss[.SSS]', 'yyyy-MM-ddTHH:mm:ss[.SSS]', " +
      "epoch seconds (10-digit number), or epoch millis (13-digit number)"

  private def isAllDigits(s: String): Boolean = s.nonEmpty && s.forall(_.isDigit)

  /**
   * Convert different query instant time format to the Hudi commit time format.
   * Supported formats:
   *   - yyyyMMddHHmmss or yyyyMMddHHmmssSSS (Hudi native)
   *   - yyyy-MM-dd (ISO date)
   *   - yyyy-MM-dd HH:mm:ss[.SSS] (ISO datetime with space separator)
   *   - yyyy-MM-ddTHH:mm:ss[.SSS] (ISO datetime with T separator)
   *   - 10-digit all-numeric string (epoch seconds)
   *   - 13-digit all-numeric string (epoch millis)
   */
  def formatQueryInstant(queryInstant: String): String = {
    val instantLength = queryInstant.length
    if (instantLength >= 19 && instantLength <= 23 && queryInstant.contains("T")) {
      HoodieInstantTimeGenerator.getInstantForDateString(queryInstant.replace('T', ' '))
    } else if (instantLength == 19 || instantLength == 23) {
      HoodieInstantTimeGenerator.getInstantForDateString(queryInstant)
    } else if (instantLength == HoodieInstantTimeGenerator.SECS_INSTANT_ID_LENGTH
      || instantLength == HoodieInstantTimeGenerator.MILLIS_INSTANT_ID_LENGTH) {
      validateInstant(queryInstant)
      queryInstant
    } else if (instantLength == 10 && !isAllDigits(queryInstant)) {
      TimelineUtils.formatDate(defaultDateFormat.get().parse(queryInstant))
    } else if (instantLength == 10 && isAllDigits(queryInstant)) {
      TimelineUtils.formatDate(new java.util.Date(queryInstant.toLong * 1000L))
    } else if (instantLength == 13 && isAllDigits(queryInstant)) {
      TimelineUtils.formatDate(new java.util.Date(queryInstant.toLong))
    } else {
      throw new IllegalArgumentException(
        s"Unsupported query instant time format: $queryInstant. $SUPPORTED_FORMATS_MSG")
    }
  }

  private val INCREMENTAL_SENTINEL_VALUES: Set[String] = Set(
    IncrementalQueryAnalyzer.START_COMMIT_EARLIEST,
    "000",
    HoodieTimeline.INIT_INSTANT_TS,
    HoodieTimeline.METADATA_BOOTSTRAP_INSTANT_TS,
    HoodieTimeline.FULL_BOOTSTRAP_INSTANT_TS
  )

  private def isLegacyZeroPrefixedInstant(instantValue: String): Boolean = {
    instantValue.nonEmpty &&
      instantValue.length < HoodieInstantTimeGenerator.SECS_INSTANT_ID_LENGTH &&
      instantValue.startsWith("0") &&
      isAllDigits(instantValue)
  }

  /**
   * Validate and normalize an incremental query instant (begin or end).
   * Allows sentinel values like "earliest" and "000" to pass through unchanged,
   * and delegates all other values to [[formatQueryInstant]] for format validation
   * and normalization to the Hudi commit time format.
   */
  def formatIncrementalInstant(instantValue: String): String = {
    if (INCREMENTAL_SENTINEL_VALUES.contains(instantValue.toLowerCase(Locale.ROOT))
      || INCREMENTAL_SENTINEL_VALUES.contains(instantValue)
      || isLegacyZeroPrefixedInstant(instantValue)) {
      instantValue
    } else {
      formatQueryInstant(instantValue)
    }
  }

  def formatName(sparkSession: SparkSession, name: String): String = {
    if (sparkSession.sessionState.conf.caseSensitiveAnalysis) name else name.toLowerCase(Locale.ROOT)
  }

  /**
   * Check if this is a empty table path.
   */
  def isEmptyPath(tablePath: String, conf: Configuration): Boolean = {
    val basePath = new Path(tablePath)
    val fs = basePath.getFileSystem(conf)
    if (fs.exists(basePath)) {
      fs.listStatus(basePath).isEmpty
    } else {
      true
    }
  }

  // Find the origin column from schema by column name, throw an HoodieAnalysisException if the column
  // reference is invalid.
  def findColumnByName(schema: StructType, name: String, resolver: Resolver):Option[StructField] = {
    schema.fields.collectFirst {
      case field if resolver(field.name, name) => field
    }
  }

  // Compare a [[StructField]] to another, return true if they have the same column
  // name(by resolver) and dataType.
  def columnEqual(field: StructField, other: StructField, resolver: Resolver): Boolean = {
    resolver(field.name, other.name) && field.dataType == other.dataType
  }

  def castIfNeeded(child: Expression, dataType: DataType): Expression = {
    child match {
      case Literal(nul, NullType) => Literal(nul, dataType)
      case expr if child.dataType != dataType => Cast(expr, dataType, Option(SQLConf.get.sessionLocalTimeZone))
      case _ => child
    }
  }

  def normalizePartitionSpec[T](
                                 partitionSpec: Map[String, T],
                                 partColNames: Seq[String],
                                 tblName: String,
                                 resolver: Resolver): Map[String, T] = {
    val normalizedPartSpec = partitionSpec.toSeq.map { case (key, value) =>
      val normalizedKey = partColNames.find(resolver(_, key)).getOrElse {
        throw new HoodieAnalysisException(s"$key is not a valid partition column in table $tblName.")
      }
      normalizedKey -> value
    }

    if (normalizedPartSpec.size < partColNames.size) {
      throw new HoodieAnalysisException(
        "All partition columns need to be specified for Hoodie's partition")
    }

    val lowerPartColNames = partColNames.map(_.toLowerCase)
    if (lowerPartColNames.distinct.length != lowerPartColNames.length) {
      val duplicateColumns = lowerPartColNames.groupBy(identity).collect {
        case (x, ys) if ys.length > 1 => s"`$x`"
      }
      throw new HoodieAnalysisException(
        s"Found duplicate column(s) in the partition schema: ${duplicateColumns.mkString(", ")}")
    }

    normalizedPartSpec.toMap
  }

  def getPartitionPathToDrop(
                              hoodieCatalogTable: HoodieCatalogTable,
                              normalizedSpecs: Seq[Map[String, String]]): String = {
    normalizedSpecs.map(makePartitionPath(hoodieCatalogTable, _)).mkString(",")
  }

  private def makePartitionPath(partitionFields: Seq[String],
                                normalizedSpecs: Map[String, String],
                                enableEncodeUrl: Boolean,
                                enableHiveStylePartitioning: Boolean,
                                slashSeparatedDatePartitioning: Boolean): String = {
    // NOTE: Slash-separated date partitioning only kicks in for a table partitioned by a single
    //       (date) column, mirroring the guard in [[KeyGenUtils#getRecordPartitionPath]] that drives
    //       the write path -- these commands have to name the very same directory the writer created.
    //       Hive-style partitioning is excluded because the config documents the two as mutually
    //       exclusive, and the write paths do not agree on what the combination should produce
    //       (tracked in HUDI issue #19669), so there is no single directory to name here
    val useSlashSeparatedDates =
      slashSeparatedDatePartitioning && !enableHiveStylePartitioning && partitionFields.length == 1
    partitionFields.map { partitionColumn =>
      val encodedPartitionValue = if (enableEncodeUrl) {
        PartitionPathEncodeUtils.escapePathName(normalizedSpecs(partitionColumn))
      } else {
        normalizedSpecs(partitionColumn)
      }
      if (enableHiveStylePartitioning) {
        s"$partitionColumn=$encodedPartitionValue"
      } else if (useSlashSeparatedDates) {
        toSlashSeparatedDate(encodedPartitionValue)
      } else {
        encodedPartitionValue
      }
    }.mkString("/")
  }

  /**
   * Turns a `yyyy-MM-dd` formatted partition value into the `yyyy/MM/dd` directory structure
   * requested by `hoodie.datasource.write.slash.separated.date.partitioning`, mirroring the
   * substitution the write path performs in `KeyGenUtils#getRecordPartitionPath`.
   *
   * The path-breaking values the writer refuses to slash are refused here for the same reasons, by
   * asking [[KeyGenUtils#hasPathBreakingDash]] rather than restating the rule: these commands have
   * to name the directory the writer created, so the two have to agree on every value, not just on
   * the dates. See that method for what each excluded case does to the path.
   */
  private def toSlashSeparatedDate(partitionValue: String): String = {
    if (KeyGenUtils.hasPathBreakingDash(partitionValue)) partitionValue else partitionValue.replace('-', '/')
  }

  def makePartitionPath(hoodieCatalogTable: HoodieCatalogTable,
                        normalizedSpecs: Map[String, String]): String = {
    val tableConfig = hoodieCatalogTable.tableConfig
    val enableHiveStylePartitioning =  java.lang.Boolean.parseBoolean(tableConfig.getHiveStylePartitioningEnable)
    val enableEncodeUrl = java.lang.Boolean.parseBoolean(tableConfig.getUrlEncodePartitioning)
    val slashSeparatedDatePartitioning = tableConfig.getSlashSeparatedDatePartitioning

    makePartitionPath(hoodieCatalogTable.partitionFields, normalizedSpecs, enableEncodeUrl,
      enableHiveStylePartitioning, slashSeparatedDatePartitioning)
  }

  private def validateInstant(queryInstant: String): Unit = {
    // Provided instant has to either
    //  - Match one of the bootstrapping instants
    //  - Be parse-able (as a date)
    val valid = queryInstant match {
      case HoodieTimeline.INIT_INSTANT_TS |
           HoodieTimeline.METADATA_BOOTSTRAP_INSTANT_TS |
           HoodieTimeline.FULL_BOOTSTRAP_INSTANT_TS => true

      case _ => Try(parseDateFromInstantTime(queryInstant)).isSuccess
    }

    if (!valid) {
      throw new HoodieException(s"Got an invalid instant ($queryInstant)")
    }
  }

  /**
   * Check if Polaris catalog is enabled in the Spark session.
   * @param sparkSession The Spark session
   * @return true if Polaris catalog is configured, false otherwise
   */
  def isUsingPolarisCatalog(sparkSession: SparkSession): Boolean = {
    val sparkSessionConfigs = sparkSession.conf.getAll
    val polarisCatalogClassName = SparkConfigUtils.getStringWithAltKeys(
      sparkSessionConfigs, DataSourceReadOptions.POLARIS_CATALOG_CLASS_NAME)
    sparkSessionConfigs
      .filter(_._1.startsWith("spark.sql.catalog."))
      .exists(_._2 == polarisCatalogClassName)
  }
}
