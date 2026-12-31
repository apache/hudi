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

package org.apache.hudi.comet

import org.apache.hudi.{DataSourceReadOptions, HoodieFileIndex, HoodiePartitionCDCFileGroupMapping, HoodiePartitionFileSliceMapping, SparkAdapterSupport}
import org.apache.hudi.common.config.{HoodieCommonConfig, HoodieReaderConfig, RecordMergeMode}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{HoodieFileFormat, HoodieLogFile}
import org.apache.hudi.common.table.{HoodieTableMetaClient, TableSchemaResolver}
import org.apache.hudi.common.util.PartitionPathEncodeUtils
import org.apache.hudi.storage.StoragePath

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.{isSpark35Plus, withFallbackReason}
import org.apache.comet.objectstore.NativeConfig
import org.apache.comet.parquet.CometParquetUtils
import org.apache.comet.rules.CometScanContrib
import org.apache.comet.serde.OperatorOuterClass
import org.apache.comet.serde.QueryPlanSerde.serializeDataType
import org.apache.comet.serde.operator.HudiBaseFileScanSerde

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Attribute, InputFileBlockLength, InputFileBlockStart, InputFileName, PlanExpression}
import org.apache.spark.sql.catalyst.util.MetadataColumnHelper
import org.apache.spark.sql.comet.{CometHudiNativeScanExec, HudiScanEnvelope, SerializedPlan}
import org.apache.spark.sql.execution.{FileSourceScanExec, InSubqueryExec, SparkPlan, SubqueryAdaptiveBroadcastExec}
import org.apache.spark.sql.execution.datasources.{FilePartition, HadoopFsRelation, PartitionDirectory, PartitionedFile}
import org.apache.spark.sql.execution.datasources.parquet.{HoodieFileGroupReaderBasedFileFormat, ParquetOptions}
import org.apache.spark.sql.internal.LegacyBehaviorPolicy
import org.apache.spark.sql.types.{ArrayType, BooleanType, ByteType, DataType, DateType, IntegerType, LongType, MapType, ShortType, StringType, StructType, TimestampNTZType, TimestampType}

import java.lang.ref.WeakReference
import java.util.IdentityHashMap

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Converts a Hudi data source V1 scan into a Comet native scan that reads file slices through
 * hudi-rs. Registered as a Comet scan contrib through the JDK ServiceLoader.
 *
 * Claims every scan over Hudi's file format and no other. Conversion is conservative: any shape
 * outside the supported set (snapshot reads of Parquet tables whose partition columns are stored
 * in the data files, with primitive output types) is declined with a fallback reason, which
 * leaves the plan on Hudi's JVM scan.
 */
class HudiCometScanProvider extends CometScanContrib with Logging {

  override def tryTransformV1(
      plan: SparkPlan,
      session: SparkSession,
      scanExec: FileSourceScanExec,
      relation: HadoopFsRelation): Option[SparkPlan] = {
    if (!relation.fileFormat.isInstanceOf[HoodieFileGroupReaderBasedFileFormat]) {
      return None
    }
    // Comet offers a scan to its contribs before the checks it applies to every V1 scan, so the
    // ones that decline a scan before any format is considered are applied here first.
    if (scanExec.expressions.exists(_.exists {
        case attr: Attribute => attr.isMetadataCol
        case _ => false
      })) {
      return Some(withFallbackReason(scanExec, "Native Hudi scan does not read metadata columns"))
    }
    if (!isSpark35Plus && scanExec.partitionFilters.exists(_.exists {
        case sub: InSubqueryExec => sub.plan.isInstanceOf[SubqueryAdaptiveBroadcastExec]
        case _ => false
      })) {
      return Some(withFallbackReason(scanExec, "AQE Dynamic Partition Pruning requires Spark 3.5+"))
    }
    // These read a thread-local that only Spark's FileScanRDD sets.
    if (plan.exists(_.expressions.exists(_.exists {
        case _: InputFileName | _: InputFileBlockStart | _: InputFileBlockLength => true
        case _ => false
      }))) {
      return Some(withFallbackReason(scanExec,
        "Native Hudi scan is not compatible with input_file_name, input_file_block_start, " +
          "or input_file_block_length"))
    }
    Some(convert(relation.sparkSession, scanExec)
      .getOrElse(withFallbackReason(scanExec, s"Native Hudi scan declined ${relation.fileFormat}")))
  }

  private def convert(
      session: SparkSession,
      scanExec: FileSourceScanExec): Option[SparkPlan] = {
    if (!session.conf
        .getOption(HudiCometScanProvider.SCAN_ENABLED_KEY)
        .exists(_.toBoolean)) {
      return None
    }
    val relation = scanExec.relation
    val format = relation.fileFormat.asInstanceOf[HoodieFileGroupReaderBasedFileFormat]
    if (format.isIncrementalQuery || format.isBootstrapTable ||
      format.isMultipleBaseFileFormats || format.getRequiredFilters.nonEmpty) {
      return None
    }
    if (scanExec.requiredSchema.isEmpty) {
      return None
    }
    // Spark lists the partitions without the filters that hold a subquery (a
    // scalar subquery, or a dynamic partition pruning filter) and applies
    // those once the subqueries resolve at execution. The checks below run on
    // that unpruned listing, a superset of what the scan reads, and the exec
    // node plans its tasks again after pruning.
    val runtimeFilters =
      scanExec.partitionFilters.filter(_.exists(_.isInstanceOf[PlanExpression[_]]))
    if (scanExec.output.exists(attr =>
        attr.dataType.isInstanceOf[StructType] || attr.dataType.isInstanceOf[ArrayType] ||
          attr.dataType.isInstanceOf[MapType])) {
      return None
    }
    // hudi-rs converts the whole table schema, projected or not, and its
    // mapping of Avro's local timestamps is not validated against the JVM read.
    if (relation.dataSchema.exists(_.dataType == TimestampNTZType)) {
      return None
    }

    // The guards Comet applies to its own native scan. Comet offers a scan to
    // its contribs before them, so they are repeated here.
    val conf = session.sessionState.conf
    if (!CometConf.COMET_EXEC_ENABLED.get(conf)) {
      return None
    }
    if (conf.ignoreCorruptFiles || conf.ignoreMissingFiles ||
      relation.options.get("ignorecorruptfiles").contains("true") ||
      relation.options.get("ignoremissingfiles").contains("true")) {
      return None
    }
    if (!conf.parquetVectorizedReaderEnabled &&
      !CometConf.COMET_SCAN_ALLOW_DISABLED_PARQUET_VECTORIZED_READER.get(conf)) {
      return None
    }
    val hadoopConf = session.sessionState.newHadoopConfWithOptions(relation.options)
    if (CometParquetUtils.encryptionEnabled(hadoopConf)) {
      return None
    }

    // Read options that change what the JVM read returns and that hudi-rs
    // does not take. Hudi folds the session's hoodie.* confs into the relation
    // options; the session is checked too in case a caller set one later.
    def readOption(key: String): Option[String] =
      relation.options.get(key).orElse(session.conf.getOption(key))
    if (readOption(HoodieReaderConfig.MERGE_TYPE.key)
        .exists(_.equalsIgnoreCase(HoodieReaderConfig.REALTIME_SKIP_MERGE))) {
      return None
    }
    if (readOption(DataSourceReadOptions.EXTRACT_PARTITION_VALUES_FROM_PARTITION_PATH.key)
        .exists(_.toBoolean)) {
      return None
    }
    // Schema on read resolves renamed and retyped columns through the table's
    // internal schema history, which only the JVM reader has.
    if (readOption(HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key).exists(_.toBoolean)) {
      return None
    }

    val fileIndex = relation.location match {
      case index: HoodieFileIndex => index
      case _ => return None
    }
    val tableConfig = fileIndex.metaClient.getTableConfig
    val tableVersion = tableConfig.getTableVersion.versionCode()
    // The versions the hudi-rs file group reader accepts. Merge-on-read
    // additionally requires 8+, where log files are sealed per commit, so the
    // planned file paths fully determine the data the reader must see.
    if (!HudiCometScanProvider.SUPPORTED_TABLE_VERSIONS.contains(tableVersion) ||
      (format.isMORTable && tableVersion < 8)) {
      return None
    }
    if (tableConfig.shouldDropPartitionColumns()) {
      return None
    }
    // The native scans read base files without the deletion vectors of the table format
    if (fileIndex.metaClient.getTableFormat.getDeletionVectorSupport.isPresent) {
      return None
    }
    if (tableConfig.getBaseFileFormat != HoodieFileFormat.PARQUET) {
      return None
    }
    // hudi-rs refuses to open a table with more than one ordering field, and
    // its log merge implements only the two built-in merge modes: a CUSTOM
    // mode (a payload class or merger) and the LSM layout's version collapse
    // have no native counterpart.
    if (tableConfig.getOrderingFields.size > 1 || tableConfig.isLSMTreeStorageLayout) {
      return None
    }
    if (format.isMORTable) {
      val mergeMode = tableConfig.getRecordMergeMode
      if (mergeMode != RecordMergeMode.COMMIT_TIME_ORDERING &&
        mergeMode != RecordMergeMode.EVENT_TIME_ORDERING) {
        return None
      }
    }
    // A time-travel read resolves the table schema at the requested instant, while hudi-rs reads
    // and merges every slice with the latest table schema.
    val timeTravelInstant = readOption(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key)
    if (timeTravelInstant.isDefined) {
      val schemaResolver = new TableSchemaResolver(fileIndex.metaClient)
      if (schemaResolver.getTableSchema(format.getQueryTimestamp(fileIndex.metaClient)) !=
        schemaResolver.getTableSchema) {
        return None
      }
    }
    val baseUri = fileIndex.metaClient.getBasePath.toString
    // The native scan reads through object_store, which resolves only these
    // schemes; any other would fail at task time instead of falling back.
    val scheme = Option(new StoragePath(baseUri).toUri.getScheme).getOrElse("file")
    if (!HudiCometScanProvider.SUPPORTED_SCHEMES.contains(scheme.toLowerCase)) {
      return None
    }
    if (HudiCometScanProvider.hasUrlDelimiter(baseUri)) {
      return None
    }
    // An S3 or ABFS table is read through the object store Comet's own native
    // scan would build for these files, so the same Hadoop settings (fs.s3a.*
    // keys, per-bucket overrides, credential providers) apply. Every table
    // file lives under the base path.
    val objectStoreOptions = NativeConfig.extractScanObjectStoreOptions(
      hadoopConf,
      Seq(new StoragePath(baseUri).toUri)) match {
      case Right(options) => options
      case Left(_) => return None
    }
    // Every output column must come out of the data files: the native reader
    // has no partition-value append path. Partition columns are stored in the
    // files (dropped partition columns are gated out above), but the JVM read
    // appends the value parsed back from the partition path instead, and the
    // two agree only when the key generator writes values into the path
    // unchanged and the type's path form round-trips. Generators that
    // transform values (timestamp-based, custom) and types whose rendering
    // loses information (a timestamp keeps milliseconds and follows the JVM
    // time zone) stay on the JVM scan. A scan of a partitioned table always
    // outputs its partition columns, whatever the query projects.
    val partitionSchema = relation.partitionSchema
    val partitionColumns = partitionSchema.fieldNames.toSet
    val availableColumns = relation.dataSchema.fieldNames.toSet ++ partitionColumns
    if (!scanExec.output.forall(attr => availableColumns.contains(attr.name))) {
      return None
    }
    if (scanExec.output.exists(attr => partitionColumns.contains(attr.name))) {
      if (!HudiCometScanProvider.IDENTITY_KEY_GENERATORS.contains(
          Option(tableConfig.getKeyGeneratorClassName)
            .getOrElse("org.apache.hudi.keygen.SimpleKeyGenerator"))) {
        return None
      }
      if (!partitionSchema.forall(field =>
          HudiCometScanProvider.PATH_ROUND_TRIP_PARTITION_TYPES.contains(field.dataType))) {
        return None
      }
      if (!HudiCometScanProvider.partitionValuesRoundTrip(
          HudiCometScanProvider.eligibilityListing(scanExec, fileIndex), partitionSchema, fileIndex,
          baseUri)) {
        return None
      }
    }

    // Spark's Parquet reader rebases dates and timestamps a writer stored in the hybrid Julian
    // calendar, as each file's footer says, and hudi-rs does not. A scan that outputs or merges
    // on such a column runs through Comet's Parquet scan, which rebases them, also in a base file
    // it hands to hudi-rs. A slice with log files is merged by hudi-rs as stored, which equals the
    // JVM read for every output value late enough not to rebase (dates from 1582-10-15,
    // timestamps from 1900); with CALENDAR_CHECK_ENABLED_KEY on, the native scan stops on an
    // earlier one. A merge on such an ordering field, which the output need not carry, and a read
    // in LEGACY rebase mode, which asks for rebasing, keep slices with log files on the JVM.
    val mergesOnCalendarColumn = format.isMORTable &&
      tableConfig.getOrderingFields.asScala.exists(field =>
        relation.dataSchema.exists(f =>
          conf.resolver(f.name, field) && HudiCometScanProvider.isCalendarType(f.dataType)))
    val readsCalendarColumns =
      scanExec.output.exists(attr => HudiCometScanProvider.isCalendarType(attr.dataType)) ||
        mergesOnCalendarColumn
    val parquetOptions = new ParquetOptions(relation.options, scanExec.conf)
    val legacy = LegacyBehaviorPolicy.LEGACY.toString
    val avroRebaseModeInRead = scanExec.conf.getConfString(
      "spark.sql.avro.datetimeRebaseModeInRead",
      scanExec.conf.getConfString("spark.sql.legacy.avro.datetimeRebaseModeInRead", "EXCEPTION"))
    val legacyRebase = parquetOptions.datetimeRebaseModeInRead == legacy ||
      parquetOptions.int96RebaseModeInRead == legacy || avroRebaseModeInRead.equalsIgnoreCase(legacy)
    val readsLogFiles = format.isMORTable && !mergesOnCalendarColumn &&
      !(readsCalendarColumns && legacyRebase)
    // Rebasing a legacy timestamp needs the zone its writer used, which a base file Hudi writes
    // through Avro does not record, so a legacy-mode read of a timestamp stays on the JVM.
    if ((parquetOptions.datetimeRebaseModeInRead == legacy ||
        parquetOptions.int96RebaseModeInRead == legacy) &&
      scanExec.output.exists(_.dataType == TimestampType)) {
      return None
    }

    // The tasks are planned when the scan executes, over the partitions it lists then, so
    // listing runs inside the query's stages as Spark's own scan does. Here every slice of a
    // listing without data filters, a superset of what the scan reads, is only checked.
    if (!HudiCometScanProvider.canPlan(
        session, HudiCometScanProvider.eligibilityListing(scanExec, fileIndex), baseUri,
        readsLogFiles)) {
      return None
    }

    // Runtime filters still hold AQE's pruning placeholders here, which differ between copies of
    // the same scan; leaving them out lets equal scans share an exchange or query stage.
    val canonicalScan = scanExec
      .copy(partitionFilters = scanExec.partitionFilters.filterNot(runtimeFilters.contains))
      .canonicalized
    val scanHashCode = canonicalScan.hashCode()
    val timelineSnapshot = HudiCometScanProvider.timelineSnapshot(fileIndex.metaClient)
    val commonBuilder = OperatorOuterClass.HudiScanCommon
      .newBuilder()
      .setTableBaseUri(baseUri)
      .setScanHashCode(scanHashCode)
      .setTimelineSnapshot(timelineSnapshot)
      // Bounds the log-file scan to instants at or before the query instant,
      // exactly as the JVM file group reader does with the same timestamp; a
      // snapshot read passes the latest completed instant, a time-travel read
      // the requested one. Base files need no bound: the driver's listing only
      // names base files from admitted commits. The scan node takes both this
      // and the timeline snapshot again when it lists.
      .putOptions(HudiCometScanProvider.AS_OF_TIMESTAMP_KEY, format.getQueryTimestamp(fileIndex.metaClient))
      // Whether the JVM read merges log records into the base file by row position, which
      // hudi-rs defaults off, so the JVM's effective value is passed along.
      .putOptions(
        HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS.key,
        format.usesRecordPositions.toString)
      .putAllObjectStoreOptions(objectStoreOptions.asJava)
    if (session.conf.getOption(HudiCometScanProvider.CALENDAR_CHECK_ENABLED_KEY).exists(_.toBoolean)) {
      commonBuilder.putOptions(HudiCometScanProvider.CALENDAR_CHECK_OPTION, "true")
    }
    // A file slice with no log files is its base file, which the JVM scan reads with Spark's
    // Parquet reader. Comet's native Parquet scan reads those slices here, with the scan's data
    // filters, unless the read is one where the two could differ:
    //  - a time-travel read, kept whole on the reader that bounds it by the query instant;
    //  - a table with a millisecond timestamp, whose older base files the JVM reader repairs
    //    against the table schema;
    //  - a table partitioned on a nested field, whose partition column the files store nested
    //    while the JVM scan takes its value from the path;
    //  - a read Comet's Parquet scan declines.
    // A base file that stores a column as another type than the table's, or lacks a column
    // other than a table data column, is found from its footer when it is read, and stays on
    // the Hudi reader.
    val baseFilesAsParquet = session.conf
      .getOption(HudiCometScanProvider.BASE_FILES_AS_PARQUET_ENABLED_KEY)
      .forall(_.toBoolean) &&
      timeTravelInstant.isEmpty &&
      !format.hasTimestampMillisField &&
      !partitionColumns.exists(_.contains(".")) &&
      !tableConfig.getPartitionFields.orElse(Array.empty[String]).exists(_.contains("."))
    val parquetScan = if (baseFilesAsParquet) {
      HudiBaseFileScanSerde.nativeScanCommon(
        s"HudiScan $baseUri",
        scanExec.output,
        scanExec.dataFilters,
        objectStoreOptions,
        hadoopConf,
        conf)
    } else {
      None
    }
    if (readsCalendarColumns && parquetScan.isEmpty) {
      return None
    }
    parquetScan.foreach { parquetScan =>
      commonBuilder
        .setParquetScan(parquetScan)
        .addAllTableDataColumns(
          relation.dataSchema.fieldNames.filterNot(partitionColumns.contains).toSeq.asJava)
        .setDatetimeRebaseModeInRead(parquetOptions.datetimeRebaseModeInRead)
        .setInt96RebaseModeInRead(parquetOptions.int96RebaseModeInRead)
    }
    for (attr <- scanExec.output) {
      val field = OperatorOuterClass.SparkStructField
        .newBuilder()
        .setName(attr.name)
        .setNullable(attr.nullable)
      serializeDataType(attr.dataType) match {
        case Some(dataType) => field.setDataType(dataType)
        case None => return None
      }
      commonBuilder.addRequiredSchema(field)
    }
    val commonBytes = commonBuilder.build().toByteArray

    // The plan carries only the identity of the scan; the full common block and each
    // partition's slices are injected from the byte arrays above at execution time.
    val placeholder = OperatorOuterClass.Operator
      .newBuilder()
      .setPlanId(scanExec.id)
      .setContribScan(HudiScanEnvelope.pack(
        OperatorOuterClass.HudiScan
          .newBuilder()
          .setCommon(
            OperatorOuterClass.HudiScanCommon
              .newBuilder()
              .setTableBaseUri(baseUri)
              .setScanHashCode(scanHashCode))
          .build()))
      .build()

    logInfo(
      s"Converting Hudi scan of $baseUri to a Comet native scan")
    Some(
      CometHudiNativeScanExec(
        placeholder,
        scanExec.output,
        scanExec,
        SerializedPlan(None),
        baseUri,
        canonicalScan,
        scanHashCode,
        commonBytes,
        readsLogFiles,
        runtimeFilters))
  }
}

object HudiCometScanProvider extends SparkAdapterSupport {

  /**
   * Listings without data filters, by the file index's timeline instance and then by file index,
   * query instant and canonical static partition filters. AQE plans a query again after each
   * stage with new scan nodes over the same relation, and scans that differ only in data filters
   * share one entry; leaving data filters out also skips Hudi's data skipping, which only the
   * executed scan needs. Refreshing a file index reloads its timeline and so starts new entries;
   * the old ones go when their timeline is collected.
   */
  private val listings = new java.util.WeakHashMap[
    AnyRef, java.util.Map[AnyRef, (WeakReference[HoodieFileIndex], Seq[PartitionDirectory])]]()

  private val MaxListingsPerTimeline = 32

  /** The partition directories `scan` selects, through the Spark version's adapter. */
  def selectedPartitionDirectories(scan: FileSourceScanExec): Seq[PartitionDirectory] =
    sparkAdapter.getSparkPartitionedFileUtils.selectedPartitionDirectories(scan)

  /** The partitions `scanExec` lists without its data filters: a superset of what it reads. */
  def eligibilityListing(
      scanExec: FileSourceScanExec,
      fileIndex: HoodieFileIndex): Seq[PartitionDirectory] = {
    val unfiltered = scanExec.copy(dataFilters = Nil)
    val queryTimestamp = scanExec.relation.fileFormat match {
      case format: HoodieFileGroupReaderBasedFileFormat => format.getQueryTimestamp(fileIndex.metaClient)
      case _ => return selectedPartitionDirectories(unfiltered)
    }
    // Timelines compare by identity, and the file index lists from the one its meta client holds.
    val timeline = fileIndex.metaClient.getActiveTimeline
    val staticFilters =
      scanExec.partitionFilters.filterNot(_.exists(_.isInstanceOf[PlanExpression[_]]))
    val key =
      (System.identityHashCode(fileIndex), queryTimestamp, staticFilters.map(_.canonicalized))
    val byKey = listings.synchronized {
      var map = listings.get(timeline)
      if (map == null) {
        map = java.util.Collections.synchronizedMap(new java.util.LinkedHashMap[
          AnyRef, (WeakReference[HoodieFileIndex], Seq[PartitionDirectory])](16, 0.75f, true) {
          override def removeEldestEntry(eldest: java.util.Map.Entry[
              AnyRef, (WeakReference[HoodieFileIndex], Seq[PartitionDirectory])]): Boolean =
            size() > MaxListingsPerTimeline
        })
        listings.put(timeline, map)
      }
      map
    }
    val cached = byKey.get(key)
    if (cached != null && (cached._1.get eq fileIndex)) {
      cached._2
    } else {
      val listed = selectedPartitionDirectories(unfiltered)
      val maxFiles = scanExec.relation.sparkSession.conf.getOption(LISTING_CACHE_MAX_FILES_KEY)
        .map(_.toLong).getOrElse(DEFAULT_LISTING_CACHE_MAX_FILES)
      def files(listing: Seq[PartitionDirectory]): Long = listing.map(_.files.size.toLong).sum
      byKey.synchronized {
        byKey.put(key, (new WeakReference(fileIndex), listed))
        var held = byKey.values.asScala.map(entry => files(entry._2)).sum
        val entries = byKey.entrySet.iterator
        while (held > maxFiles && entries.hasNext) {
          val entry = entries.next()
          if (entry.getKey != key || maxFiles <= 0) {
            held -= files(entry.getValue._2)
            entries.remove()
          }
        }
      }
      listed
    }
  }

  /** The hudi-rs read option bounding a scan to instants at or before its value. */
  val AS_OF_TIMESTAMP_KEY = "hoodie.read.as.of.timestamp"

  /**
   * Every instant of every action on the active timeline, with its state and completion time,
   * plus the table config, so the value changes whenever anything is added, completed, rolled
   * back or restored, and whenever a table property changes without a commit.
   */
  def timelineSnapshot(metaClient: HoodieTableMetaClient): String = {
    val instants = metaClient.getActiveTimeline.getInstants.asScala
    val digest = java.security.MessageDigest.getInstance("SHA-256")
    def add(entry: String): Unit =
      digest.update(entry.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    instants.foreach { instant =>
      add(s"${instant.getState},${instant.getAction},${instant.requestedTime}," +
        s"${instant.getCompletionTime};")
    }
    val props = metaClient.getTableConfig.getProps
    props.stringPropertyNames.asScala.toSeq.sorted.foreach { name =>
      add(s"$name=${props.getProperty(name)};")
    }
    s"${instants.size}-${digest.digest().map("%02x".format(_)).mkString}"
  }

  /**
   * Session config for the listed files one table snapshot's planning listings may hold together
   * on the driver; the least recently used listings beyond it are dropped, and the newest is kept.
   * 0 keeps none.
   */
  val LISTING_CACHE_MAX_FILES_KEY = "spark.comet.scan.hudi.listing.cache.max.files"

  private val DEFAULT_LISTING_CACHE_MAX_FILES = 200000L

  /**
   * Session config making the native scan fail a slice with log files that holds a date before
   * 1582-10-15 or a timestamp before 1900, values Spark could rebase between calendars and the
   * native merge returns as stored; off unless set to true.
   */
  val CALENDAR_CHECK_ENABLED_KEY = "spark.comet.scan.hudi.calendar.check.enabled"

  /** The plan option carrying CALENDAR_CHECK_ENABLED_KEY to the native operator. */
  private val CALENDAR_CHECK_OPTION = "comet.hudi.calendar.check"

  /** Session config gating the native Hudi scan; off unless set to true. */
  val SCAN_ENABLED_KEY = "spark.comet.scan.hudi.enabled"

  /**
   * Session config for reading file slices that have no log files through Comet's native Parquet
   * scan instead of the Hudi reader; on unless set to false.
   */
  val BASE_FILES_AS_PARQUET_ENABLED_KEY = "spark.comet.scan.hudi.base.files.as.parquet.enabled"

  private val PARQUET_EXTENSION = HoodieFileFormat.PARQUET.getFileExtension

  val SUPPORTED_TABLE_VERSIONS: Set[Int] = Set(6, 8, 9)

  /** Key generators that write partition values into the path unchanged. */
  val IDENTITY_KEY_GENERATORS: Set[String] = Set(
    "org.apache.hudi.keygen.SimpleKeyGenerator",
    "org.apache.hudi.keygen.ComplexKeyGenerator",
    "org.apache.hudi.keygen.NonpartitionedKeyGenerator")

  /** Partition column types whose value survives the path rendering and parse the JVM read does. */
  val PATH_ROUND_TRIP_PARTITION_TYPES: Set[DataType] =
    Set(StringType, IntegerType, LongType, ShortType, ByteType, DateType, BooleanType)

  /** Types whose values Spark's Parquet reader rebases from the hybrid Julian calendar. */
  def isCalendarType(dataType: DataType): Boolean =
    dataType == DateType || dataType == TimestampType

  /** URI schemes the object_store crate behind the native scan resolves. */
  val SUPPORTED_SCHEMES: Set[String] =
    Set("file", "s3", "s3a", "gs", "abfs", "abfss", "az", "adl", "azure")

  /**
   * Whether a table location holds a character that is a delimiter or an escape in a URL, which
   * the native reader parses the location as, so it would open another location.
   */
  def hasUrlDelimiter(path: String): Boolean =
    path.exists(c => c == '%' || c == '#' || c == '?' || c == '\\')

  /**
   * Whether the native readers return the partition values the JVM read does for `partitions`.
   * The JVM read appends the values Spark parses back from each partition path, while the native
   * readers return the values the files hold. Writing the parsed values back the way Hudi does
   * gives the listed path only when they are the values Hudi wrote it from; a path Spark changes
   * while parsing (unescaping `%XX`, splitting a non-Hive-style piece that holds `=`) or the
   * default partition, which parses as null, does not round-trip.
   */
  def partitionValuesRoundTrip(
      partitions: Seq[PartitionDirectory],
      partitionSchema: StructType,
      fileIndex: HoodieFileIndex,
      baseUri: String): Boolean = {
    val tableConfig = fileIndex.metaClient.getTableConfig
    val hiveStyle = java.lang.Boolean.parseBoolean(tableConfig.getHiveStylePartitioningEnable)
    val urlEncode = java.lang.Boolean.parseBoolean(tableConfig.getUrlEncodePartitioning)
    val basePrefix =
      if (baseUri.endsWith(StoragePath.SEPARATOR)) baseUri else baseUri + StoragePath.SEPARATOR
    partitions.forall { partition =>
      val values = partition.values match {
        case mapping: HoodiePartitionFileSliceMapping => mapping.getPartitionValues
        case row => row
      }
      val rendered = partitionSchema.fields.indices.map { i =>
        if (values.isNullAt(i)) {
          None
        } else {
          val field = partitionSchema.fields(i)
          val value = field.dataType match {
            case StringType => Some(values.getUTF8String(i).toString)
            case IntegerType => Some(values.getInt(i).toString)
            case LongType => Some(values.getLong(i).toString)
            case ShortType => Some(values.getShort(i).toString)
            case ByteType => Some(values.getByte(i).toString)
            case BooleanType => Some(values.getBoolean(i).toString)
            case DateType => Some(java.time.LocalDate.ofEpochDay(values.getInt(i).toLong).toString)
            case _ => None
          }
          value.filter(v => v.nonEmpty && (urlEncode || partitionSchema.size == 1 || !v.contains('/')))
            .map(v => if (urlEncode) PartitionPathEncodeUtils.escapePathName(v) else v)
            .map(v => if (hiveStyle) s"${field.name}=$v" else v)
        }
      }
      rendered.forall(_.isDefined) && partition.files.forall { file =>
        val path = new StoragePath(file.getPath.toString).toString
        path.startsWith(basePrefix) && {
          val relative = path.substring(basePrefix.length)
          relative.substring(0, math.max(relative.lastIndexOf('/'), 0)) == rendered.flatten.mkString("/")
        }
      }
    }
  }

  /** Whether every slice in `partitions` is one the native reader takes. */
  def canPlan(
      session: SparkSession,
      partitions: Seq[PartitionDirectory],
      baseUri: String,
      readsLogFiles: Boolean): Boolean =
    planTasks(session, partitions, baseUri, readsLogFiles).isDefined

  /**
   * The serialized file slices of each task over `partitions`, or None when a partition holds a
   * shape the native reader does not take (see [[planTasks]]).
   */
  def planPartitions(
      session: SparkSession,
      partitions: Seq[PartitionDirectory],
      baseUri: String,
      readsLogFiles: Boolean): Option[Array[Array[Byte]]] =
    planTasks(session, partitions, baseUri, readsLogFiles).map(_.map { slices =>
      val builder = OperatorOuterClass.HudiScan.newBuilder()
      for (slice <- slices) {
        val sliceBuilder = OperatorOuterClass.HudiFileSlice
          .newBuilder()
          .setBaseFilePath(slice.baseFilePath)
          .addAllLogFilePaths(slice.logFilePaths.asJava)
        if (slice.baseFileSize > 0) {
          sliceBuilder.setBaseFileSize(slice.baseFileSize)
        }
        slice.plainBaseFile.foreach(sliceBuilder.setBaseFileUri)
        builder.addFileSlices(sliceBuilder)
      }
      builder.build().toByteArray
    }.toArray)

  /**
   * A file slice as a task reads it: the base file and log file paths relative to the table base,
   * as the hudi-rs reader expects them, and the base file's size from the listing (0 when the
   * listing does not know it). `plainBaseFile` is set for a slice the JVM scan reads as a plain
   * Parquet file, which the file index lists without a file slice mapping because it has no log
   * files and no bootstrap base file; it holds the base file's URI as Comet's native Parquet scan
   * takes it.
   */
  private case class PlannedSlice(
      baseFilePath: String,
      logFilePaths: Seq[String],
      baseFileSize: Long,
      plainBaseFile: Option[String])

  /**
   * The file slices of each task, or None when any partition holds a shape the native reader
   * does not take: CDC file groups, a slice with no base file, a slice with log files unless
   * `readsLogFiles`, a file outside the table base path.
   *
   * Slices are packed into tasks the way Spark's file scan packs its files, by base file size up
   * to the same split size, so small files share a task. A base file larger than the split size
   * is one task here, where Spark's copy-on-write read would split it by byte range.
   */
  private def planTasks(
      session: SparkSession,
      partitions: Seq[PartitionDirectory],
      baseUri: String,
      readsLogFiles: Boolean): Option[Seq[Seq[PlannedSlice]]] = {
    val basePrefix =
      if (baseUri.endsWith(StoragePath.SEPARATOR)) baseUri else baseUri + StoragePath.SEPARATOR
    def relativize(path: String): Option[String] = {
      val normalized = new StoragePath(path).toString
      if (normalized.startsWith(basePrefix)) {
        Some(normalized.substring(basePrefix.length))
      } else {
        None
      }
    }
    val partitionedFileUtils = sparkAdapter.getSparkPartitionedFileUtils
    val files = new ArrayBuffer[PartitionedFile]()
    val slicesByFile = new IdentityHashMap[PartitionedFile, PlannedSlice]()
    for (partition <- partitions) {
      for (file <- partition.files) {
        val filePath = file.getPath.toString
        // (base file path, log file paths, whether the JVM scan reads the slice as a file,
        // base file size)
        val slice: (String, Seq[String], Boolean, Long) = partition.values match {
          case _: HoodiePartitionCDCFileGroupMapping => return None
          case mapping: HoodiePartitionFileSliceMapping =>
            val fileId = FSUtils.getFileIdFromFilePath(new StoragePath(filePath))
            mapping.getSlice(fileId) match {
              case Some(fileSlice) =>
                if (!fileSlice.getBaseFile.isPresent) {
                  return None
                }
                // A log-bearing slice is merged natively only in a merge-on-read
                // snapshot read (not e.g. a read-optimized query) that allows it.
                if (!readsLogFiles && fileSlice.getLogFiles.findAny().isPresent) {
                  return None
                }
                val base = relativize(fileSlice.getBaseFile.get().getPath) match {
                  case Some(p) => p
                  case None => return None
                }
                val logFiles = new ArrayBuffer[String]()
                for (logFile <- fileSlice.getLogFiles
                    .sorted(HoodieLogFile.getLogFileComparator)
                    .iterator()
                    .asScala) {
                  relativize(logFile.getPath.toString) match {
                    case Some(p) => logFiles += p
                    case None => return None
                  }
                }
                (base, logFiles.toSeq, false, math.max(fileSlice.getBaseFile.get().getFileSize, 0L))
              case None =>
                relativize(filePath) match {
                  case Some(p) => (p, Seq.empty, true, file.getLen)
                  case None => return None
                }
            }
          case _ =>
            relativize(filePath) match {
              case Some(p) => (p, Seq.empty, true, file.getLen)
              case None => return None
            }
        }
        val partitionedFile = partitionedFileUtils.createPartitionedFile(
          partition.values, new StoragePath(filePath), 0, file.getLen)
        files += partitionedFile
        val plainBaseFile =
          if (slice._3 && file.getLen > 0 && slice._1.endsWith(PARQUET_EXTENSION)) {
            Some(partitionedFile.filePath.toString)
          } else {
            None
          }
        slicesByFile.put(partitionedFile, PlannedSlice(slice._1, slice._2, slice._4, plainBaseFile))
      }
    }
    // Largest first, as Spark orders its splits before packing them.
    val sortedFiles = files.sortBy(_.length)(Ordering[Long].reverse).toSeq
    val maxSplitBytes = FilePartition.maxSplitBytes(session, partitions)
    Some(sparkAdapter.getFilePartitions(session, sortedFiles, maxSplitBytes)
      .map(_.files.map(slicesByFile.get).toSeq))
  }
}

