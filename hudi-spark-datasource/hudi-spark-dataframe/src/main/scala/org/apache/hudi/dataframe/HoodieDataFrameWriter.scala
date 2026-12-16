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

package org.apache.hudi.dataframe

import org.apache.hudi.{DataFrameWritePath, DataFrameWriteResult, DataFrameWriteSpec, DataSourceUtils, DataSourceWriteOptions, DefaultSparkRecordMerger, HoodieSchemaConversionUtils, HoodieSparkSqlWriter, HoodieSparkSqlWriterInternal, HoodieSparkUtils, HoodieWriterUtils, MergeIntoClause, MergeIntoClauses, OverwriteWithLatestSparkRecordMerger, SparkAdapterSupport}
import org.apache.hudi.client.{HoodieWriteResult, SparkRDDWriteClient, WriteStatus}
import org.apache.hudi.client.clustering.update.strategy.{SparkAllowUpdateStrategy, SparkRejectUpdateStrategy}
import org.apache.hudi.client.utils.SparkValidatorUtils
import org.apache.hudi.common.config.{HoodieCommonConfig, HoodieReaderConfig, RecordMergeMode, TypedProperties}
import org.apache.hudi.common.data.HoodieData
import org.apache.hudi.common.data.HoodieData.HoodieDataCacheKey
import org.apache.hudi.common.engine.{HoodieEngineContext, ReaderContextFactory}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{DefaultHoodieRecordPayload, HoodieBaseFile, HoodieCommitMetadata, HoodieFileFormat, HoodieFileGroupId, HoodiePayloadProps, HoodieRecord, HoodieRecordLocation, HoodieRecordMerger, HoodieTableType, OverwriteWithLatestAvroPayload, WriteOperationType}
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.common.util.{CommitUtils, ConfigUtils, HoodieRecordUtils, NumericUtils, Option => HOption, StringUtils}
import org.apache.hudi.common.util.collection.{Pair => HoodiePair}
import org.apache.hudi.config.{HoodieInternalConfig, HoodieWriteConfig}
import org.apache.hudi.data.HoodieJavaRDD
import org.apache.hudi.exception.{HoodieClusteringUpdateException, HoodieInsertException, HoodieUpsertException}
import org.apache.hudi.index.{HoodieIndex, SparkHoodieIndexFactory}
import org.apache.hudi.index.bucket.{BucketIdentifier, HoodieSimpleBucketIndex}
import org.apache.hudi.index.bucket.partition.{NumBucketsFunction, PartitionBucketIndexUtils}
import org.apache.hudi.io.HoodieKeyLocationFetchHandle
import org.apache.hudi.keygen.{BaseKeyGenerator, KeyGenUtils}
import org.apache.hudi.keygen.constant.KeyGeneratorType
import org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory
import org.apache.hudi.metadata.{HoodieIndexVersion, HoodieTableMetadataUtil, MetadataPartitionType}
import org.apache.hudi.metrics.RecordIndexLookupMetrics
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.HoodieTable
import org.apache.hudi.table.action.HoodieWriteMetadata
import org.apache.hudi.util.{CommonClientUtils, SparkKeyGenUtils}

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.api.java.JavaRDD
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Column, DataFrame, Dataset, HoodieInternalRowUtils, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Ascending, Attribute, AttributeReference, AttributeSeq, AttributeSet, BindReferences, CaseWhen, Coalesce, Descending, EqualTo, Expression, GetStructField, If, IsNotNull, IsNull, Literal, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.execution.{ProjectExec, SortExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.datasources.HadoopFsRelation
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec}
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{array, coalesce, col, count_distinct, explode, lit, monotonically_increasing_id, row_number, size, struct, udf, when}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils.castIfNeeded
import org.apache.spark.sql.hudi.command.{HoodieCommandMetrics, MergeIntoKeyGenerator, SqlKeyGenerator}
import org.apache.spark.sql.hudi.execution.{BucketRangePartitioner, FirstInputRowOfKey, FirstRowOfKey, FirstRowOfKeyExec, HoodieDataFrameWriteCommand, HoodieSqlExecution, LiveCopiesOfKey, MapStageStats, MergedFileSlices, MergedFileSliceScan, MultipleMatchesCheck, RecordIndexLookup, RecordIndexShards, RoutedRowsExec, RoutingBucketExec, RoutingExchangeExec, RoutingShuffle, RowBuckets, RowRouting, ShuffleRead}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, IntegerType, LongType, MapType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/**
 * The record write of a datasource write as DataFrame transformations, on Spark's internal rows
 * from the input to the file writers: key generation and meta columns as a projection, index
 * tagging as a join or an index lookup, routing as a shuffle on a routing-bucket column, and the
 * write as per-bucket tasks driving the row-based write handles. Table setup, the commit and
 * everything after it stay with the caller.
 */
class HoodieDataFrameWriter extends DataFrameWritePath with SparkAdapterSupport with Logging {

  import HoodieDataFrameWriter._

  override def unsupportedReason(spec: DataFrameWriteSpec): Option[String] = {
    val params = spec.parameters
    val tableConfig = spec.metaClient.getTableConfig
    lazy val writeConfig = resolveWriteConfig(spec)
    val mergeOnRead = tableConfig.getTableType == HoodieTableType.MERGE_ON_READ
    lazy val index = SparkHoodieIndexFactory.createIndex(writeConfig)
    lazy val taggedUpsert = isTaggedUpsert(spec, index)
    // Checked before the write config is resolved, which fails for a base file format without a log block type
    val tableChecks: Seq[(() => Boolean, String)] = Seq(
      (() => !SUPPORTED_OPERATIONS.contains(spec.operation), s"operation ${spec.operation.value}"),
      (() => tableConfig.isLSMTreeStorageLayout, "the LSM tree storage layout"),
      (() => tableConfig.getBaseFileFormat != HoodieFileFormat.PARQUET || tableConfig.isMultipleBaseFileFormatsEnabled,
        s"base file format ${tableConfig.getBaseFileFormat}"))
    lazy val checks: Seq[(() => Boolean, String)] = Seq(
      (() => StringUtils.nonEmpty(writeConfig.getIndexClass), "custom index classes"),
      (() => !SUPPORTED_INDEX_TYPES.contains(writeConfig.getIndexType), s"index type ${writeConfig.getIndexType}"),
      (() => writeConfig.getIndexType == HoodieIndex.IndexType.BUCKET
        && writeConfig.getBucketIndexEngineType != HoodieIndex.BucketIndexEngineType.SIMPLE,
        s"bucket index engine ${writeConfig.getBucketIndexEngineType}"),
      (() => writeConfig.getIndexType == HoodieIndex.IndexType.BUCKET && (writeConfig.isNonBlockingConcurrencyControl
        || NumBucketsFunction.fromWriteConfig(writeConfig).isPartitionLevelBucketIndexEnabled
        || PartitionBucketIndexUtils.isPartitionSimpleBucketIndex(spec.metaClient.getStorageConf, spec.metaClient.getBasePath.toString)),
        "bucket indexes with non-blocking concurrency control or partition-level bucket numbers"),
      (() => writeConfig.getIndexType == HoodieIndex.IndexType.BUCKET && params.getOrElse(PROFILER, PROFILER_METADATA) == PROFILER_SHUFFLE_STATS,
        "bucket indexes with the shuffle-stats profiler"),
      (() => (isCustomMerge(writeConfig, tableConfig) || payloadDecides(writeConfig))
        && SparkHoodieIndexFactory.isGlobalIndex(writeConfig) && globalIndexMergesWithStoredRecords(spec, writeConfig, tableConfig),
        "custom merges a global index makes while tagging"),
      (() => combinesInTask(spec, writeConfig, tableConfig)
        && params.getOrElse(PROFILER, PROFILER_METADATA) == PROFILER_SHUFFLE_STATS,
        "custom merging that combines records with the shuffle-stats profiler"),
      (() => writeConfig.allowOperationMetadataField, "the operation meta field"),
      (() => spec.inputSchema.fieldNames.exists(isInternalColumn), "input columns named like a column the write adds to its rows"),
      // Rejecting comes before any rollback of the clustering, so only allowing combines with one.
      (() => writeConfig.getClusteringUpdatesStrategyClass != classOf[SparkRejectUpdateStrategy[_]].getName
        && (writeConfig.isRollbackPendingClustering || !allowsUpdatesOfPendingClustering(writeConfig)),
        "clustering update strategies other than rejecting the update or leaving it to conflict resolution"),
      // The rows of a MERGE INTO that no insert clause accepts are only known to its payload in the write handles, and
      // to the plan that evaluates its clauses.
      (() => (writeConfig.isSparkSqlMergeIntoFailingOnDuplicateInserts && spec.mergeClauses.isEmpty) ||
        (spec.locationFromMetaColumns && insertDuplicateHandling(spec, writeConfig, tableConfig) != NoDuplicateHandling),
        "duplicate key checks of the rows a MERGE INTO inserts"),
      // The plan that evaluates the clauses of a MERGE INTO counts the rows of a key its join with the stored keys
      // locates, and a row the record level index locates comes from no such join. The rows of a table without a record
      // key come joined with the stored rows they match, whatever the index type.
      (() => failsOnMultipleMatches(spec, writeConfig, index) && (spec.mergeClauses.isEmpty
        || (RECORD_INDEX_TYPES.contains(writeConfig.getIndexType) && !joinsStoredRows(spec))),
        "upserts that fail when more than one row matches a stored record"),
      (() => mergeOnRead && clausesReadTarget(writeConfig) && taggedUpsert && !tagsAgainstMergedFileSlices(spec, writeConfig),
        "MERGE INTO statements that read the target records of a merge-on-read table"),
      (() => mergeOnRead && writeConfig.shouldWriteUpdatesAsDeletesAndInserts
        && UPDATES_AS_DELETES_AND_INSERTS_OPERATIONS.contains(spec.operation),
        "updates written as deletes and inserts"),
      (() => spec.keysFromMetaColumns && params.getOrElse(DataSourceWriteOptions.SPARK_SQL_WRITES_PREPPED_KEY, "false").toBoolean
        && params.getOrElse(DataSourceWriteOptions.SPARK_SQL_WRITES_PREPPED_MOVES_RECORDS_KEY, "false").toBoolean,
        "Spark SQL updates that move records across partitions"),
      (() => spec.inputSchema.fieldNames.contains(MergeIntoKeyGenerator.MOVED_RECORD_FIELD) && spec.mergeClauses.isEmpty,
        "MERGE INTO statements that move records of a table without a record key across partitions"),
      // The start of the commit can drop the record level index, so whether the index is built is known only then.
      (() => mergeOnRead && RECORD_INDEX_TYPES.contains(writeConfig.getIndexType) && mergeIntoInsertsCheckedAgainstTable(spec),
        "MERGE INTO inserts checked against the record level index of a merge-on-read table"))
    if (spec.operation == WriteOperationType.DELETE_PARTITION) {
      // Only the partition paths of the rows are derived, whatever the table is.
      None
    } else {
      firstUnsupported(tableChecks).orElse(firstUnsupported(checks ++ spec.mergeClauses.toSeq.flatMap(clauses =>
        mergeClauseChecks(spec, clausesOfWrite(clauses, writeConfig, tableConfig), writeConfig))))
    }
  }

  override def mergeClausesUnsupportedByTable(spec: DataFrameWriteSpec): Option[String] =
    firstUnsupported(tableClauseChecks(spec.metaClient.getTableConfig))

  private def firstUnsupported(checks: Seq[(() => Boolean, String)]): Option[String] =
    checks.collectFirst { case (applies, what) if applies() => s"$what are not supported by it yet" }

  /**
   * What keeps a write to the table from evaluating the clauses of a MERGE INTO on its rows, by the table config
   * alone, which the statement knows before it sets up its write.
   */
  private def tableClauseChecks(tableConfig: HoodieTableConfig): Seq[(() => Boolean, String)] = Seq(
    (() => tableConfig.getRecordMergeMode == RecordMergeMode.CUSTOM || tableConfig.getPartialUpdateMode.isPresent,
      ORDERED_MERGE_REASON))

  /**
   * What keeps the write from evaluating the clauses of a MERGE INTO on its rows: the statement is
   * then written with the clauses left to its payload class.
   */
  private def mergeClauseChecks(spec: DataFrameWriteSpec,
                                clauses: MergeIntoClauses,
                                writeConfig: HoodieWriteConfig): Seq[(() => Boolean, String)] = {
    val tableConfig = spec.metaClient.getTableConfig
    val sourceColumns = clauses.sourceOutput.map(attr => attr.exprId -> attr.name).toMap
    val storedRow = AttributeSet(clauses.targetOutput)
    val readsSource = clauses.references.toSeq.filterNot(storedRow.contains)
    val tagsAgainstMergedSlices = tagsAgainstMergedFileSlices(spec, writeConfig)
    lazy val stored = storedColumns(clauses, writeConfig, tableConfig, tagsAgainstMergedSlices)
    // The stored rows of a statement that reads the target come with its tagging, whatever columns it reads.
    lazy val readsStoredRows = stored.nonEmpty || tagsAgainstMergedSlices
    val mergeOnRead = tableConfig.getTableType == HoodieTableType.MERGE_ON_READ
    val resolver = SQLConf.get.resolver
    lazy val keptInputColumns = spec.inputSchema.fieldNames.filterNot(name =>
      HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.asScala.exists(resolver(_, name)))
    tableClauseChecks(tableConfig) ++ Seq(
      // The rows of a table without a record key come with their locations, and those of a statement on it that
      // matches no row are inserted.
      (() => spec.keysFromMetaColumns || spec.locationFromMetaColumns == tableConfig.getRecordKeyFields.isPresent
        || !(spec.operation == WriteOperationType.UPSERT || (spec.locationFromMetaColumns && spec.operation == WriteOperationType.INSERT)),
        "MERGE INTO clauses evaluated in the plan of a write other than the upsert of a table with a record key or the "
          + "upsert or insert of a table without one"),
      // The global simple and bloom indexes of such a write locate a key of a merge-on-read table in the base files of
      // every partition, where a log file can have deleted or updated it, and the merged file slices are read with the
      // row index of the file source.
      (() => globalIndexMergesLocatedRows(spec, writeConfig) && !HoodieSparkUtils.gteqSpark3_5,
        "MERGE INTO clauses evaluated in the plan of a write under a global simple or bloom index of a merge-on-read table below Spark 3.5"),
      // A row that moves to another partition is held against the ordering value of the stored row, which the record
      // level index does not read.
      (() => movesMatchedRows(spec, writeConfig, tableConfig) && RECORD_INDEX_TYPES.contains(writeConfig.getIndexType)
        && orderingFieldsOf(writeConfig, tableConfig).nonEmpty,
        "MERGE INTO clauses that can move a record across partitions under a record level index ordered by event time"),
      // The partition a row moves to is the one its columns give it.
      (() => movesMatchedRows(spec, writeConfig, tableConfig) && droppedPartitionColumns(spec).nonEmpty,
        "MERGE INTO clauses that can move a record across partitions of a table that drops its partition columns"),
      // The bucket index locates a row in the file group of its bucket whether or not the file group holds its key,
      // which the clauses would take as matched.
      (() => writeConfig.getIndexType == HoodieIndex.IndexType.BUCKET,
        "MERGE INTO clauses evaluated in the plan of a write under a bucket index"),
      (() => !PLAN_ORDERED_MERGE_MODES.contains(writeConfig.getRecordMergeMode)
        || isCustomMerge(writeConfig, tableConfig) || payloadDecides(writeConfig),
        ORDERED_MERGE_REASON),
      // The base files the rows are tagged against hold the stored rows, and a record level index holds none.
      (() => stored.nonEmpty && RECORD_INDEX_TYPES.contains(writeConfig.getIndexType) && !joinsStoredRows(spec),
        "MERGE INTO clauses that read the stored row under a record level index"),
      (() => orderingFieldsOf(writeConfig, tableConfig).exists(field => !clauses.targetOutput.exists(_.name == field))
        || stored.exists(attr => droppedPartitionColumns(spec).contains(attr.name)),
        "MERGE INTO clauses that read a stored field the base files do not hold as a column"),
      (() => stored.exists(attr => attr.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD) || containsVariant(attr.dataType)),
        "MERGE INTO clauses that read a stored column of a type the base files encode in a form of their own"),
      // A base file of a bootstrapped table can hold the meta columns alone, and under schema on read a file can
      // hold a column under another name.
      (() => readsStoredRows && (tableConfig.getBootstrapBasePath.isPresent || writeConfig.getSchemaEvolutionEnable),
        "MERGE INTO clauses that read the stored row of a bootstrapped table or of a table with schema on read"),
      // A clause reads a column of the input rows by its name, which the tagged rows keep apart from the meta columns.
      (() => readsSource.exists(attr => !sourceColumns.get(attr.exprId).exists(name => keptInputColumns.count(resolver(_, name)) == 1)),
        "MERGE INTO clauses that read a column the rows of the write do not carry under a name of its own"),
      // The stored row comes with the record key the base files hold in their meta column.
      (() => readsStoredRows && HoodieSparkKeyGeneratorFactory.createBaseKeyGenerator(writeConfig).isPresent,
        "MERGE INTO clauses that read the stored row of a table that does not populate the record key meta field"),
      // The pre-write validators are given the records of the statement, which its payload makes.
      (() => StringUtils.nonEmpty(writeConfig.getPreWriteValidators),
        "MERGE INTO clauses evaluated in the plan of a write with pre-write validators"),
      // The matched clauses of a statement that reads no field of a merge-on-read table are evaluated on the source
      // row alone, for each row the index locates, whatever the log files hold for it. The column an update leaves
      // unassigned is the one such a clause reads, which the payload class leaves out of a partial log block, or sets
      // to null.
      (() => mergeOnRead && !clausesReadTarget(writeConfig)
        && storedColumns(clauses, writeConfig, tableConfig, tagsAgainstMergedSlices = false).nonEmpty,
        "MERGE INTO updates that leave columns of a merge-on-read table unassigned"))
  }

  /**
   * Whether the write of a MERGE INTO that reads the target records of a merge-on-read table, with its clauses
   * evaluated in its plan, reads them from the merged file slices of the table as it tags its rows: under the simple
   * and bloom indexes, which locate a key in the base files of its partition, or of every partition for a global one,
   * where the file source gives the rows of a base file their positions. So does a write whose global index merges
   * every located row with its stored row ([[globalIndexMergesLocatedRows]]).
   */
  private def tagsAgainstMergedFileSlices(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig): Boolean =
    spec.mergeClauses.isDefined && spec.metaClient.getTableConfig.getTableType == HoodieTableType.MERGE_ON_READ &&
      (clausesReadTarget(writeConfig) || globalIndexMergesLocatedRows(spec, writeConfig)) &&
      MERGED_FILE_SLICE_INDEX_TYPES.contains(writeConfig.getIndexType) && HoodieSparkUtils.gteqSpark3_5

  /** Whether the clauses of a MERGE INTO read the target rows, as the statement says in the write config. */
  private def clausesReadTarget(writeConfig: HoodieWriteConfig): Boolean = writeConfig.isSparkSqlMergeIntoReadingTarget

  /**
   * Whether the rows of a MERGE INTO come joined with the stored rows they match, with the location of each in the meta
   * columns, as those of a statement on a table without a record key do. The write then looks up no row, and the index
   * type it is configured with does not decide where a row goes, as for the record write of such a statement.
   */
  private def joinsStoredRows(spec: DataFrameWriteSpec): Boolean = spec.mergeClauses.isDefined && spec.locationFromMetaColumns

  /**
   * Whether the global simple or bloom index of a merge-on-read table merges every row of a MERGE INTO it locates with
   * the stored row of the merged file slice of its file group as it tags it, whatever the clauses read, as the record
   * path does: its payload class orders the records by neither commit time nor event time, and these indexes can
   * locate a key in more than one file group. A key it locates with no live stored row is then an insert into the
   * partition of its source row.
   */
  private def globalIndexMergesLocatedRows(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig): Boolean =
    spec.mergeClauses.isDefined && !joinsStoredRows(spec) && spec.metaClient.getTableConfig.getTableType == HoodieTableType.MERGE_ON_READ &&
      (writeConfig.getIndexType == HoodieIndex.IndexType.GLOBAL_SIMPLE || writeConfig.getIndexType == HoodieIndex.IndexType.GLOBAL_BLOOM)

  /**
   * Whether a key that the index locates with no live copy takes the not-matched clauses at the location of its
   * first copy, where an insert there wins over the delete of the copy: under commit time ordering, or under event
   * time ordering without an ordering field. Otherwise the row of the key is dropped.
   */
  private def insertsAtDeletedCopy(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Boolean =
    writeConfig.getRecordMergeMode == RecordMergeMode.COMMIT_TIME_ORDERING ||
      (writeConfig.getRecordMergeMode == RecordMergeMode.EVENT_TIME_ORDERING && tableConfig.getOrderingFields.isEmpty)

  /**
   * The data fields of the partial update schema the updates of a merge-on-read table are appended with, where the
   * write appends partial updates.
   */
  private def partialUpdateFields(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Option[Seq[String]] =
    partialUpdateSchemaOf(writeConfig, tableConfig).map(_.getFields.asScala.map(_.name).toSeq)

  /**
   * The schema the write task builds the records of the updates of a MERGE INTO it appends with, where they are
   * partial updates. A payload class of a statement builds its records for that schema itself.
   */
  private def partialUpdateSchemaOfClauses(spec: DataFrameWriteSpec,
                                           writeConfig: HoodieWriteConfig,
                                           tableConfig: HoodieTableConfig): Option[HoodieSchema] =
    spec.mergeClauses.flatMap(_ => partialUpdateSchemaOf(writeConfig, tableConfig))

  private def partialUpdateSchemaOf(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Option[HoodieSchema] =
    if (tableConfig.getTableType == HoodieTableType.MERGE_ON_READ && writeConfig.shouldWritePartialUpdates) {
      Some(org.apache.hudi.common.schema.HoodieSchemaUtils.removeMetadataFields(HoodieSchema.parse(writeConfig.getPartialUpdateSchema)))
    } else {
      None
    }

  /**
   * The clauses of a MERGE INTO as the write evaluates them. An update appended as a partial update writes the fields
   * of the partial update schema alone, which hold the ordering fields under event-time ordering, as the statement
   * assigns them, and gives the columns it leaves out no value.
   */
  private def clausesOfWrite(clauses: MergeIntoClauses, writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): MergeIntoClauses =
    partialUpdateFields(writeConfig, tableConfig) match {
      case None => clauses
      case Some(fields) =>
        val leftOut = clauses.targetOutput.map(attr => if (fields.contains(attr.name)) None else Some(Literal(null, attr.dataType)))
        clauses.copy(matched = clauses.matched.map(clause => clause.copy(values = clause.values.map(_.zip(leftOut).map {
          case (value, written) => written.getOrElse(value)
        }))))
    }

  /** The schema of the rows the write hands to the file writers: the one the clauses of a MERGE INTO give them, or that of the input. */
  private def writtenSchema(spec: DataFrameWriteSpec): StructType = spec.mergeClauses.map(_.outputSchema).getOrElse(spec.inputSchema)

  /**
   * Whether an update whose ordering value equals that of the stored row applies, as
   * `DefaultHoodieRecordPayload` reads it from the write config.
   */
  private def updatesOnSameOrdering(writeConfig: HoodieWriteConfig): Boolean =
    java.lang.Boolean.parseBoolean(writeConfig.getProps.getProperty(HoodiePayloadProps.UPDATE_ON_SAME_PAYLOAD_ORDERING_FIELD_PROP_KEY,
      HoodiePayloadProps.DEFAULT_UPDATE_ON_SAME_PAYLOAD_ORDERING_FIELD_PROP_VALUE))

  /** The fields the write orders the records of a key by, none under commit-time ordering. */
  private def orderingFieldsOf(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Seq[String] =
    if (writeConfig.getRecordMergeMode == RecordMergeMode.EVENT_TIME_ORDERING) tableConfig.getOrderingFields.asScala.toSeq else Seq.empty

  /**
   * The ordering fields whose values the delete of a MERGE INTO clause carries: those of a merge-on-read table
   * ordered by event time, where the delete is appended to the log files with the ordering value of its source row,
   * as the payload class appends it, and is held against the stored row by it when the file group is read. None
   * otherwise.
   */
  private def clauseDeleteOrderingFields(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Seq[String] =
    if (tableConfig.getTableType == HoodieTableType.MERGE_ON_READ) orderingFieldsOf(writeConfig, tableConfig) else Seq.empty

  /**
   * How the rows a MERGE INTO clause deletes take an ordering value: those of the [[clauseDeleteOrderingFields]], if
   * any, and under a statement that reads the merged file slices, none where the stored row has none.
   */
  private def deleteOrderingOf(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): DeleteOrdering =
    if (spec.mergeClauses.isEmpty || clauseDeleteOrderingFields(writeConfig, tableConfig).isEmpty) {
      DeleteOrdering.NotCarried
    } else if (tagsAgainstMergedFileSlices(spec, writeConfig) && clausesReadTarget(writeConfig)) {
      DeleteOrdering.CarriedWhereHeld
    } else {
      DeleteOrdering.Carried
    }

  /**
   * The data columns of the table whose stored values the write of a MERGE INTO reads for the rows
   * it locates: the ones its clauses read and, for a statement that updates a copy-on-write table,
   * the ordering fields, which decide whether an update applies. An update of a merge-on-read table
   * is appended to its log files and held against the stored row when the file group is read,
   * unless the write `tagsAgainstMergedSlices`: then the ordering fields decide whether an update applies,
   * and whether a delete carries an ordering value.
   */
  private def storedColumns(clauses: MergeIntoClauses,
                            writeConfig: HoodieWriteConfig,
                            tableConfig: HoodieTableConfig,
                            tagsAgainstMergedSlices: Boolean): Seq[Attribute] = {
    val read = clauses.references
    val ordering = if ((clauses.matched.exists(_.values.isDefined) && tableConfig.getTableType == HoodieTableType.COPY_ON_WRITE)
      || (clauses.matched.nonEmpty && tagsAgainstMergedSlices)) {
      orderingFieldsOf(writeConfig, tableConfig).toSet
    } else {
      Set.empty[String]
    }
    clauses.targetOutput.filter(attr => read.contains(attr) || ordering.contains(attr.name))
  }

  override def clientOptions(spec: DataFrameWriteSpec): Map[String, String] = {
    val params = spec.parameters
    if (spec.operation == WriteOperationType.DELETE_PARTITION) {
      // Deleting partitions writes no record.
      Map.empty
    } else {
      val writeConfig = DataSourceUtils.createHoodieConfig(spec.writerSchema.map(_.toString).orNull,
        spec.metaClient.getBasePath.toString, params(HoodieWriteConfig.TBL_NAME.key), params.asJava)
      // The engine-native merger of the table's ordering keeps the merge on InternalRow. A merger the user names
      // decides only where the ordering is custom, and asks for engine-native records where this path would not
      // pick them.
      orderingRecordMerger(writeConfig, spec.metaClient.getTableConfig)
        .filter(_ => canWriteSparkRecords(spec, writeConfig) || namesSparkRecordMerger(params))
        .map(merger => Map(
          HoodieReaderConfig.RECORD_MERGE_IMPL_CLASSES_WRITE_CONFIG_KEY -> merger.getClass.getName,
          HoodieWriteConfig.RECORD_MERGE_STRATEGY_ID.key -> merger.getMergingStrategy))
        // Otherwise the handles take the records the merger of the options takes, Avro ones by default.
        .getOrElse(Map.empty)
    }
  }

  /**
   * The engine-native record merger of the ordering the table merges records by: the merge mode on a table of
   * version 8 or later, and the payload class on an older one. None where the merging is custom or a payload class
   * has behavior of its own.
   */
  private def orderingRecordMerger(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Option[HoodieRecordMerger] = {
    val mergeMode = if (tableConfig.getTableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      writeConfig.getRecordMergeMode
    } else {
      Option(HoodieTableConfig.inferRecordMergeModeFromPayloadClass(writeConfig.getPayloadClass))
        .getOrElse(writeConfig.getRecordMergeMode)
    }
    if (isCustomMerge(writeConfig, tableConfig) || payloadDecides(writeConfig)) {
      None
    } else {
      mergeMode match {
        case RecordMergeMode.COMMIT_TIME_ORDERING => Some(new OverwriteWithLatestSparkRecordMerger)
        case RecordMergeMode.EVENT_TIME_ORDERING => Some(new DefaultSparkRecordMerger)
        case _ => None
      }
    }
  }

  /** Whether the record mergers the write options name include one of engine-native records. */
  private def namesSparkRecordMerger(params: Map[String, String]): Boolean =
    params.get(HoodieReaderConfig.RECORD_MERGE_IMPL_CLASSES_WRITE_CONFIG_KEY).exists { classes =>
      ConfigUtils.split2List(classes).asScala.exists(merger =>
        scala.util.Try(HoodieRecordUtils.loadRecordMerger(merger).getRecordType == HoodieRecordType.SPARK).getOrElse(false))
    }

  /**
   * Whether engine-native records write the table the way Avro records do. They do not where the
   * merging goes through a payload class or a custom merger, where log blocks are Avro, where the
   * column stats index predates the version that covers every type for them, where rows cannot
   * be rewritten to the writer schema as rows, where a merge would read a variant column of a
   * base file with schema-on-read, which the row-based reader does not serve, and where a merge
   * would read a bootstrapped base file, whose rows it cannot rewrite to the writer schema in
   * every partitioning, and where a merge would read a base file without the record key meta
   * field.
   */
  private def canWriteSparkRecords(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig): Boolean = {
    val tableConfig = spec.metaClient.getTableConfig
    val avroLogBlocks = tableConfig.getTableType == HoodieTableType.MERGE_ON_READ &&
      CommonClientUtils.getLogBlockType(writeConfig, tableConfig) != HoodieLogBlockType.PARQUET_DATA_BLOCK
    val columnStatsByRecordType = HoodieTableMetadataUtil.existingIndexVersionOrDefault(
      MetadataPartitionType.COLUMN_STATS.getPartitionPath, spec.metaClient).lowerThan(HoodieIndexVersion.V2)
    val variantUnderSchemaOnRead =
      spec.parameters.getOrElse(HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key, "false").toBoolean &&
        containsVariant(spec.writerSchema.map(HoodieInternalRowUtils.getCachedSchema).getOrElse(writtenSchema(spec)))
    !isCustomMerge(writeConfig, tableConfig) && !payloadDecides(writeConfig) && !avroLogBlocks &&
      !columnStatsByRecordType && !variantUnderSchemaOnRead && !tableConfig.getBootstrapBasePath.isPresent &&
      tableConfig.getMetaFieldsMode.isRecordKeyPopulated && rowsConformToWriterSchema(spec)
  }

  private def containsVariant(dataType: DataType): Boolean = dataType match {
    case struct: StructType => struct.fields.exists(field => containsVariant(field.dataType))
    case array: ArrayType => containsVariant(array.elementType)
    case map: MapType => containsVariant(map.keyType) || containsVariant(map.valueType)
    case other => other.typeName == "variant"
  }

  /** Whether the input rows can be rewritten to the writer schema without leaving InternalRow. */
  private def rowsConformToWriterSchema(spec: DataFrameWriteSpec): Boolean = spec.writerSchema.forall { schema =>
    val metaColumns = HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.asScala.toSet
    val source = StructType(writtenSchema(spec).fields.filterNot(field => metaColumns.contains(field.name)))
    val target = HoodieInternalRowUtils.getCachedSchema(
      org.apache.hudi.common.schema.HoodieSchemaUtils.removeMetadataFields(schema))
    DataFrameWriteTask.canConform(source, target)
  }

  override def write(spec: DataFrameWriteSpec,
                     client: SparkRDDWriteClient[_],
                     instantTime: String,
                     df: DataFrame): DataFrameWriteResult = {
    if (spec.operation == WriteOperationType.DELETE_PARTITION) {
      deletePartitions(spec, client, instantTime, df)
    } else {
      try {
        writeRows(spec, client, instantTime, df)
      } catch {
        case e: WriteTasksFailure => throw e.getCause
        case e: WriteStartFailure => throw e.getCause
        // What fails before the write stats are collected fails the way the write client's own write does.
        case e: Throwable => throw writeFailure(spec, instantTime, e)
      }
    }
  }

  /**
   * The exception the write client's own write of the operation raises for `e`: a prepped upsert
   * or delete raises `e` as it is, a delete raises a delete failure, and the other writes an upsert
   * failure. The schema check and the duplicate key check of an insert run before that write, and
   * their insert failures are raised as they are.
   */
  private def writeFailure(spec: DataFrameWriteSpec, instantTime: String, e: Throwable): Throwable = {
    val operation = spec.operation
    val inserts = operation == WriteOperationType.INSERT || operation == WriteOperationType.INSERT_OVERWRITE ||
      operation == WriteOperationType.INSERT_OVERWRITE_TABLE
    val deletes = operation == WriteOperationType.DELETE
    e match {
      case _ if spec.keysFromMetaColumns && (operation == WriteOperationType.UPSERT || deletes) => e
      case _: HoodieUpsertException => e
      case _: HoodieInsertException if inserts => e
      case _ if deletes => new HoodieUpsertException(s"Failed to delete for commit time $instantTime", e)
      case _ => new HoodieUpsertException(s"Failed to upsert for commit time $instantTime", e)
    }
  }

  /** Deletes the partitions the rows of `df` are in, by the partition paths the key generator derives for them. */
  private def deletePartitions(spec: DataFrameWriteSpec,
                               client: SparkRDDWriteClient[_],
                               instantTime: String,
                               df: DataFrame): DataFrameWriteResult = {
    val writeConfig = client.getConfig
    val metaClient = spec.metaClient
    val input = executable(df)
    val keys = KeyGeneratorExpression.column(input, keyGeneratorProps(writeConfig, metaClient), instantTime,
      !metaClient.getTableConfig.getRecordKeyFields.isPresent,
      generatesKeysFromAvro(input, spec, writeConfig, keyGeneratorProps(writeConfig, metaClient)),
      avroRecordsWithoutThisPath(spec, writeConfig))
    val partitions = input.select(keys.getField(KeyGeneratorExpression.PARTITION_PATH_FIELD))
      .distinct().collect().map(_.getString(0)).toSeq
    countWrite(writeConfig.getBasePath)
    DataFrameWriteResult(client.deletePartitions(partitions.asJava, instantTime))
  }

  /**
   * A micro-batch of the streaming sink only allows its physical plan to be executed, so a plan
   * over its rows is built from that.
   */
  private def executable(df: DataFrame): DataFrame = {
    if (df.isStreaming) {
      sparkAdapter.getUnsafeUtils.createDataFrameFromRDD(df.sparkSession, df.queryExecution.toRdd, df.schema)
    } else {
      df
    }
  }

  private def writeRows(spec: DataFrameWriteSpec,
                        client: SparkRDDWriteClient[_],
                        instantTime: String,
                        df: DataFrame): DataFrameWriteResult = {
    val spark = df.sparkSession
    val operation = spec.operation
    val writeConfig = client.getConfig
    val engineContext = client.getEngineContext
    // Prepped upserts and deletes are booked under their own operation types, as the write client does.
    val clientOperation = (operation, spec.keysFromMetaColumns) match {
      case (WriteOperationType.UPSERT, true) => WriteOperationType.UPSERT_PREPPED
      case (WriteOperationType.DELETE, true) => WriteOperationType.DELETE_PREPPED
      case _ => operation
    }
    // What the write client raises as it starts the write, before any record is written, is raised as it is, as the
    // write client's own write raises it.
    val table = try {
      val started = client.initTable(clientOperation, HOption.of(instantTime))
      operation match {
        case WriteOperationType.UPSERT => started.validateUpsertSchema()
        case WriteOperationType.DELETE =>
        case _ => started.validateInsertSchema()
      }
      // The pre-write validators are given the records the write client is given for the rows, made for them alone.
      val preWriteRecords: HOption[HoodieData[HoodieRecord[AnyRef]]] = spec.recordWriteRecords
        .filter(_ => StringUtils.nonEmpty(writeConfig.getPreWriteValidators))
        .map(records => HOption.of[HoodieData[HoodieRecord[AnyRef]]](
          HoodieJavaRDD.of(records(client, instantTime).asInstanceOf[JavaRDD[HoodieRecord[AnyRef]]])))
        .getOrElse(HOption.empty())
      client.asInstanceOf[SparkRDDWriteClient[AnyRef]].preWrite(instantTime, clientOperation, started.getMetaClient, preWriteRecords)
      started
    } catch {
      case NonFatal(e) => throw new WriteStartFailure(e)
    }
    countWrite(writeConfig.getBasePath)
    if (payloadDecides(writeConfig)) {
      increment(payloadWriteCounts, writeConfig.getBasePath)
    }
    val tableConfig = table.getMetaClient.getTableConfig
    // A delete writes no rows, so its schema is the table's, which the client sets for deletes.
    val droppedColumns = droppedPartitionColumns(spec)
    val writerSchema = org.apache.hudi.common.schema.HoodieSchemaUtils.removeFields(
      org.apache.hudi.common.schema.HoodieSchemaUtils.removeMetadataFields(
        spec.writerSchema.getOrElse(HoodieSchema.parse(writeConfig.getSchema))), droppedColumns.asJava)

    val input = executable(df)

    // Stage 1 + 2: key generation and meta columns as pure projections.
    val prepared = prepareInput(input, spec, writeConfig, table.getMetaClient, instantTime)
    val uncombined = uncombinedRows(spec, writeConfig, prepared.combine)

    // Stage 3: index tagging (record-level-index point lookup or simple-index join), unless
    // the rows already carry their file group.
    val mergeClauses = spec.mergeClauses.map(clausesOfWrite(_, writeConfig, tableConfig))
    val tagsAgainstMergedSlices = tagsAgainstMergedFileSlices(spec, writeConfig)
    val stored = mergeClauses.toSeq.flatMap(storedColumns(_, writeConfig, tableConfig, tagsAgainstMergedSlices))
    val (located, locatableFileGroups) = tagRecords(spark, prepared.rows, prepared.partitionPaths, spec, writeConfig, table,
      engineContext, instantTime, stored.map(attr => StructField(attr.name, attr.dataType)), prepared.combine, uncombined, tagsAgainstMergedSlices)

    // The clauses of a MERGE INTO turn the tagged rows of its source into the rows to write.
    val (tagged, written) = mergeClauses match {
      case Some(clauses) =>
        increment(mergeClauseWriteCounts, writeConfig.getBasePath)
        val dataColumns = clauses.targetOutput.filterNot(attr => droppedColumns.contains(attr.name))
        val clauseRows = applyMergeClauses(located, clauses, dataColumns, stored, orderingFieldsOf(writeConfig, tableConfig),
          updatesOnSameOrdering(writeConfig), clauseDeleteOrderingFields(writeConfig, tableConfig),
          deleteOrderingOf(spec, writeConfig, tableConfig), tagsAgainstMergedSlices, uncombined)
        (requireVectorDimensions(
          if (movesMatchedRows(spec, writeConfig, tableConfig)) {
            moveMatchedRows(clauseRows, keyGeneratorProps(writeConfig, table.getMetaClient), instantTime,
              uncombined.exists(_.failsOnMultipleMatches))
          } else {
            clauseRows
          }, spec),
          prepared.copy(dataSchema = StructType(dataColumns.map(attr => StructField(attr.name, attr.dataType)))))
      case None => (located, prepared)
    }

    // Routing, sizing and the write tasks run as one write command over the tagged plan, which
    // their jobs and what they write are reported under.
    val taggedWrite = TaggedWrite(spec, writeConfig, engineContext, table, instantTime, written, writerSchema, tagged,
      locatableFileGroups)
    HoodieDataFrameWriteCommand.run(tagged, tableConfig.getTableName, operation.value, instantTime) {
      (taggedPlan, metrics) => routeAndWrite(taggedWrite, taggedPlan, metrics)
    }
  }

  /**
   * Stages 4 and 5 of the write, over the physical plan of the tagged rows: routes the rows to
   * their file groups, sizes the new files, and runs the write tasks. The returned write statuses
   * are written, and not committed.
   */
  private def routeAndWrite(taggedWrite: TaggedWrite,
                            taggedPlan: SparkPlan,
                            metrics: Map[String, SQLMetric]): DataFrameWriteResult = {
    import taggedWrite._
    val spark = tagged.sparkSession
    val operation = spec.operation
    val params = spec.parameters
    val tableConfig = table.getMetaClient.getTableConfig
    val mergeOnRead = tableConfig.getTableType == HoodieTableType.MERGE_ON_READ
    val overwrite = operation == WriteOperationType.INSERT_OVERWRITE || operation == WriteOperationType.INSERT_OVERWRITE_TABLE
    val bucketIndexed = isBucketIndexed(writeConfig)
    val routesLocatedRows = operation == WriteOperationType.UPSERT || operation == WriteOperationType.DELETE ||
      spec.locationFromMetaColumns || (bucketIndexed && operation == WriteOperationType.INSERT)

    // Stage 4: routing on a bucket column; updates pin to their file group, inserts hash
    // across small-file padding slots and new-file buckets planned from table metadata and the
    // number of inserts of each partition. An overwrite replaces the file groups it would pad,
    // so it only opens new ones.
    val profilerMode = params.getOrElse(PROFILER, PROFILER_METADATA)
    // The shuffle-stats profiler splits the inserts of a bucket into write tasks by their
    // measured bytes, so it does not size new-file buckets up front.
    val newFileBucketsOverride = if (bucketIndexed) {
      Some(writeConfig.getBucketIndexNumBuckets)
    } else {
      params.get(INSERT_BUCKETS_PER_PARTITION).map(_.toInt)
        .orElse(if (profilerMode == PROFILER_SHUFFLE_STATS) Some(1) else None)
    }
    // Read from the timeline by a view of its own: the plan and the write tasks have to agree on
    // the file groups a pending clustering is rewriting.
    val pendingClusteringFileGroups: Set[HoodieFileGroupId] =
      table.getFileSystemView.getFileGroupsInPendingClustering.iterator().asScala.map(_.getKey).toSet
    // The file groups a write may not update or replace; none where that is left to conflict resolution.
    val protectedFileGroups = if (allowsUpdatesOfPendingClustering(writeConfig)) Set.empty[HoodieFileGroupId] else pendingClusteringFileGroups

    // Rows that carry their position in the input come with every copy of their key, which the write tasks combine.
    val combinesCopies = tagged.columns.contains(INPUT_ORDER_COL)
    // Where the last stage of the tagging reads only exchanged rows, its rows are routed by their
    // file group in a map stage of their own, which also counts the inserts of each partition and
    // finds the file groups located rows go to. The inserts are routed once more by the plan made
    // from those counts. Where that stage reads a source, the inserts are counted by a pass of
    // their own over the partition paths (the shuffle-stats profiler sizes the write tasks from the
    // shuffle instead, and a delete keeps only the rows the index locates), and every row is
    // routed once by the plan. Rows with the copies of a key that can be located in file groups of
    // the table are routed by file group either way, so that the tagging runs once and only the
    // file groups the write touches get a write task, and their inserts are the distinct keys.
    val locatesCopies = combinesCopies && routesLocatedRows && !locatableFileGroups.contains(0)
    // The merge that packs inserts into a small base file takes every record of its file group, and would take the
    // partial updates of the write for full records, or the clauses of a MERGE INTO evaluated on the merged stored row
    // for source rows: the file groups the write updates take no inserts, and the rows are routed by file group to
    // find them.
    val excludesUpdatedFileGroups = mergeOnRead && (writeConfig.shouldWritePartialUpdates || tagsAgainstMergedFileSlices(spec, writeConfig))
    val located = if (readsSourceInLastStage(taggedPlan) && !locatesCopies && !excludesUpdatedFileGroups) {
      None
    } else {
      Some(routeByFileGroup(spark, taggedPlan, tagged.schema, operation, locatableFileGroups,
        params.get(FILE_GROUP_REDUCERS).map(_.toInt), combinesCopies))
    }
    val insertsByPartition = located match {
      case Some(byFileGroup) =>
        protectedFileGroups.find(byFileGroup.locatedFileGroups.contains)
          .foreach(fileGroup => throw DataFrameWriteTask.pendingClusteringUpdateError(fileGroup))
        Some(byFileGroup.insertsByPartition)
      case None =>
        val counted = if (profilerMode == PROFILER_METADATA && operation != WriteOperationType.DELETE) {
          Some(countInserts(tagged, tableConfig.isTablePartitioned, combinesCopies))
        } else {
          None
        }
        rejectUpdatesOfPendingClustering(tagged, protectedFileGroups)
        counted
    }
    val updatedFileGroups = if (excludesUpdatedFileGroups) {
      located.map(_.locatedFileGroups).getOrElse(Set.empty[HoodieFileGroupId])
    } else {
      Set.empty[HoodieFileGroupId]
    }
    val insertPlan = MetadataSizingProfiler.plan(table, writeConfig, insertsByPartition,
      table.getTableMetadata.getAllPartitionPaths.asScala, newFileBucketsOverride, pads = !overwrite && !bucketIndexed, mergeOnRead,
      if (mergeOnRead) MERGE_BUCKET_PREFIX else UPDATE_BUCKET_PREFIX, pendingClusteringFileGroups, updatedFileGroups)
    // The tagged updates of a small file group that takes inserts join them in one bucket, so
    // one handle writes the file group, when the write task can rely on the order of rows
    // within a bucket.
    val routing = new BucketRouting(insertPlan, colocateUpdatesWithPadding = profilerMode != PROFILER_SHUFFLE_STATS, bucketIndexed)

    val actionType = CommitUtils.getCommitActionType(operation, tableConfig.getTableType)
    table.getActiveTimeline.transitionRequestedToInflight(
      table.getMetaClient.createNewInstant(HoodieInstant.State.REQUESTED, actionType, instantTime),
      HOption.empty())

    // The rows the plan routes: every tagged row, or the inserts the routing by file group kept
    // apart. A delete-marker row that opens a new file has no record to remove.
    val deleteMarker = deleteMarkerOf(tagged, writeConfig, tableConfig).map(boundTo(tagged, _))
    val routedSchema = StructType(tagged.schema.fields :+ StructField(ROUTING_BUCKET_COL, StringType))
    val bucketOrdinal = routedSchema.fieldIndex(ROUTING_BUCKET_COL)
    val fileIdOrdinal = routedSchema.fieldIndex(TAGGED_FILE_ID_COL)
    val pinned = located match {
      case Some(_) => routing.paddingSlots
      case None => pinnedBuckets(table, routing, routesLocatedRows)
    }
    // Each pinned bucket and each new-file bucket gets a reducer of its own where the inserts of
    // each partition are known. Otherwise the inserts of a table without partitions get one per
    // new-file bucket, and those of a partitioned table spread over the default parallelism.
    // The shuffle-stats profiler splits the reducers of the inserts by their measured bytes.
    val (insertReducers, insertOffsets) = if (profilerMode == PROFILER_SHUFFLE_STATS) {
      (params.getOrElse(SHUFFLE_INSERT_REDUCERS, "50").toInt, Map.empty[String, Int])
    } else if (insertsByPartition.isDefined) {
      val sized = insertPlan.sizedPartitions.toSeq.sortBy(_._1)
      val starts = sized.map(_._2.newFileBuckets).scanLeft(0)(_ + _)
      (math.max(1, starts.last), sized.map(partition => insertBucketPrefix(partition._1)).zip(starts).toMap)
    } else {
      (if (tableConfig.isTablePartitioned) spark.sparkContext.defaultParallelism else insertPlan.newFileBuckets, Map.empty[String, Int])
    }
    val partitioner = new BucketRangePartitioner(pinned, insertReducers, INSERT_BUCKET_PREFIX, insertOffsets)
    val buckets = rowBuckets(tagged.schema, routing)
    val plannedExchange = HoodieSqlExecution.withActiveSession(spark) {
      val plannedRows: Option[SparkPlan] = located match {
        case Some(byFileGroup) => byFileGroup.inserts
        case None => Some(taggedPlan)
      }
      plannedRows.map(rows => RoutingExchangeExec(rows, _ => RowRouting(buckets, partitioner, deleteMarker), countsRows = false))
    }
    val exchanges = located.map(_.exchange).toSeq ++ plannedExchange
    val plannedIndex = exchanges.length - 1

    // Stage 5: write tasks, each reading its slices of the routing shuffles, driving the write
    // handles. The reader context factory is created on the driver (the table's engine context
    // is not usable on executors) and shipped with the task.
    val (plannedTasks, shuffleBytes) = plannedExchange match {
      case None => (Seq.empty[Seq[ShuffleRead]], None)
      case Some(exchange) if profilerMode == PROFILER_SHUFFLE_STATS =>
        // Only the map stage runs first, and measured block sizes plan the write tasks.
        val stats = withJobDescription(spark, s"hudi dataframe write: routing shuffle map stage with sizing profile ($operation)") {
          exchange.runMapStage()
        }
        val sizeRatio = readShuffleSizeRatio(table.getMetaClient)
        val binSize = math.max(1L, (writeConfig.getParquetMaxFileSize * sizeRatio).toLong)
        (stats.toSeq.flatMap(s => RoutingShuffle.sizedBins(plannedIndex, exchange.dependency, s, partitioner.pinnedReducers,
          insertReducers, binSize)).map(Seq(_)), stats.map(_.totalBytes))
      case Some(exchange) =>
        // The rows are routed before the write tasks run, so a row that fails to evaluate fails the write as the
        // RDD write path fails it in the stages before its write tasks.
        withJobDescription(spark, s"hudi dataframe write: routing shuffle map stage ($operation)") {
          exchange.runMapStage()
        }
        val maps = exchange.mapTasks
        ((0 until partitioner.numPartitions).map(reducer => Seq(ShuffleRead(plannedIndex, reducer, 0, maps))), None)
    }
    val writeTasks = assignWriteTasks(plannedTasks, pinned, partitioner.pinnedReducers, located, routing,
      if (profilerMode == PROFILER_SHUFFLE_STATS) Int.MaxValue else params.get(WRITE_TASKS).map(tasks => math.max(1, tasks.toInt)).getOrElse(Int.MaxValue))
    log.info(s"Routing ${pinned.length} pinned buckets, ${located.map(_.locatedFileGroups.size).getOrElse(0)} file groups "
      + s"routed by file group, and $insertReducers insert reducers to ${writeTasks.length} write tasks")

    val sparkTable = table.asInstanceOf[HoodieTable[InternalRow, _, _, _]]
    val readerContextFactory = sparkTable.getReaderContextFactoryForWrite
    val task = new DataFrameWriteTask(
      writeConfig, sparkTable, readerContextFactory, instantTime, operation, routedSchema,
      prepared.dataSchema.length, HoodieInternalRowUtils.getCachedSchema(writerSchema), bucketOrdinal,
      routedSchema.fieldIndex(ROW_OP_COL), fileIdOrdinal,
      routedSchema.fieldIndex(TAGGED_INSTANT_COL), routedSchema.fieldIndex(TAGGED_POSITION_COL), mergeOnRead,
      protectedFileGroups,
      avroRecordSpec(spec, prepared.dataSchema, writerSchema, writeConfig, tableConfig),
      // The row-based create handle takes rows in the writer schema and neither consults a
      // payload class, nor tracks the event-time watermark, nor the records of a table without
      // their record key meta field.
      // The row-based create handle rolls over to a new file group on size, which a bucket index does not allow.
      recordBasedInserts = bucketIndexed || payloadDecides(writeConfig) || !rowsConformToWriterSchema(spec) ||
        !tableConfig.getMetaFieldsMode.isRecordKeyPopulated ||
        (ConfigUtils.isTrackingEventTimeWatermark(writeConfig.getProps) && ConfigUtils.getEventTimeFieldName(writeConfig.getProps) != null),
      combineRecords = combinesInTask(spec, writeConfig, tableConfig),
      sqlConfOverrides = writeTaskConfOverrides(spec, writeConfig),
      bucketIndexed = bucketIndexed,
      combinesCopies = combinesCopies,
      partialUpdateSchema = partialUpdateSchemaOfClauses(spec, writeConfig, tableConfig).map(HoodieInternalRowUtils.getCachedSchema))

    // Each row takes the bucket the plan gives it once its write task has read it. Within a
    // bucket, the inserts that pad the file group come before its tagged updates, so the write
    // task sees from the first row whether the run pads. Combining in the write task also needs
    // the records of a key next to each other, and keeping one copy of a key needs the copy to
    // keep first. Inserts come in key order, so that a write task Spark runs again rolls over to
    // the next file group after the same keys.
    val combines = combinesInTask(spec, writeConfig, tableConfig)
    val copyOrder = if (combinesCopies) {
      prepared.combine.toSeq.flatMap(_.ordering).map(column => SortOrder(boundTo(tagged, column), Descending))
    } else {
      Seq.empty
    }
    val sortedRows = HoodieSqlExecution.withActiveSession(spark) {
      val routedRows = RoutingBucketExec(RoutedRowsExec(exchanges, writeTasks), buckets,
        AttributeReference(ROUTING_BUCKET_COL, StringType)())
      val recordKey = routedRows.output(routedSchema.fieldIndex(HoodieRecord.RECORD_KEY_METADATA_FIELD))
      val taggedFileId = routedRows.output(fileIdOrdinal)
      val sortOrder = Seq(routedRows.output(bucketOrdinal), IsNotNull(taggedFileId),
        if (combines || combinesCopies) recordKey else CaseWhen(Seq((IsNull(taggedFileId), recordKey))))
      SortExec(sortOrder.map(SortOrder(_, Ascending)) ++ copyOrder, global = false, routedRows).execute()
    }
    if (profilerMode == PROFILER_SHUFFLE_STATS) {
      spark.sparkContext.setJobDescription(s"hudi dataframe write: ${writeTasks.length} write tasks and commit ($operation)")
    }
    val statusRdd = HoodieSparkUtils.injectSQLConf(
      sortedRows.mapPartitionsWithIndex((index, iter) => task.execute(index, iter)), SQLConf.get)
    val extraMetadata = if (profilerMode == PROFILER_SHUFFLE_STATS) {
      located.flatMap(_.stats).map(_.totalBytes).orElse(shuffleBytes)
        .map(bytes => Map(SHUFFLE_BYTES_METADATA_KEY -> bytes.toString)).getOrElse(Map.empty[String, String])
    } else {
      Map.empty[String, String]
    }
    val javaRdd = new JavaRDD[WriteStatus](statusRdd)
    HoodieJavaRDD.of(javaRdd).persist(
      writeConfig.getString(HoodieWriteConfig.WRITE_STATUS_STORAGE_LEVEL_VALUE),
      engineContext, HoodieDataCacheKey.of(writeConfig.getBasePath, instantTime))
    val replacedFileIds = partitionToReplacedFileIds(operation, javaRdd, table, writeConfig, protectedFileGroups)
    if (StringUtils.nonEmpty(writeConfig.getPreCommitValidators)) {
      val writeMetadata = new HoodieWriteMetadata[HoodieData[WriteStatus]]()
      writeMetadata.setWriteStatuses(HoodieJavaRDD.of(javaRdd))
      writeMetadata.setPartitionToReplaceFileIds(replacedFileIds)
      SparkValidatorUtils.runValidators(writeConfig, writeMetadata, engineContext, table, instantTime)
    }
    // Unless the replaced partitions of an overwrite or a pre-commit validator read the write
    // statuses above, the write tasks run here, and what fails in them here is raised as it is,
    // the way the commit raised it. The command reports what they wrote, whether or not the
    // commit that follows completes.
    val writeStats = try {
      javaRdd.rdd.map(_.getStat).collect()
    } catch {
      case e: Throwable => throw new WriteTasksFailure(e)
    }
    val written = new HoodieCommitMetadata()
    writeStats.foreach(stat => written.addWriteStat(stat.getPartitionPath, stat))
    HoodieCommandMetrics.updateCommitMetrics(metrics, written)
    DataFrameWriteResult(new HoodieWriteResult(javaRdd, replacedFileIds), extraMetadata)
  }

  /**
   * Evaluates the clauses of a MERGE INTO on the tagged rows of its source. A row located in the
   * table takes the first matched clause whose condition holds, any other row the first
   * not-matched one, and the row is dropped when it takes none. The clause a row takes is
   * decided once, in a projection of its own, and gives the row its operation and, in place of
   * the columns of the source, the `dataColumns` of the table it writes. A matched clause reads
   * the stored row from the `stored` columns the tagging brought along. Under event-time ordering,
   * where `stored` holds the `orderingFields`, an update whose `orderingFields` are behind those of
   * the stored row is dropped, and the stored row stays, as is one whose `orderingFields` equal
   * them unless `updatesOnSameOrdering`. A row that a clause deletes carries the values the row holds
   * in the columns named like the `deleteOrderingFields`, and no other value, and under the `deleteOrdering`
   * [[DeleteOrdering.CarriedWhereHeld]] no ordering value when the stored row has none. With `tagsAgainstMergedSlices`, a
   * row is matched when the stored row the tagging pairs it with is live. The `uncombined` rows of a key are combined
   * into those of one input row once their clauses are decided.
   */
  private def applyMergeClauses(tagged: Dataset[Row],
                                clauses: MergeIntoClauses,
                                dataColumns: Seq[Attribute],
                                stored: Seq[Attribute],
                                orderingFields: Seq[String],
                                updatesOnSameOrdering: Boolean,
                                deleteOrderingFields: Seq[String],
                                deleteOrdering: DeleteOrdering,
                                tagsAgainstMergedSlices: Boolean,
                                uncombined: Option[UncombinedRows]): Dataset[Row] = {
    val sourceColumns = clauses.sourceOutput.map(attr => attr.exprId -> attr.name).toMap
    val storedNames = stored.zipWithIndex.map { case (attr, index) => attr.exprId -> (STORED_VALUE_COL_PREFIX + index) }.toMap
    def column(expression: Expression): Column = sparkAdapter.createColumnFromExpression(expression)
    def attribute(rows: Dataset[Row], name: String): Attribute = rows.queryExecution.analyzed.output.filter(_.name == name) match {
      case Seq(attr) => attr
      case found => throw new IllegalStateException(s"${found.length} columns named $name in the rows of a MERGE INTO")
    }
    // The clauses read the columns of the source, which the rows carry under the names they came with.
    def onRows(rows: Dataset[Row])(expression: Expression): Expression = expression.transform {
      case attr: AttributeReference if sourceColumns.contains(attr.exprId) => attribute(rows, sourceColumns(attr.exprId))
      case attr: AttributeReference if storedNames.contains(attr.exprId) => attribute(rows, storedNames(attr.exprId))
    }
    def firstOf(conditions: Seq[Option[Expression]], offset: Int): Expression = if (conditions.isEmpty) {
      Literal(null, IntegerType)
    } else {
      CaseWhen(conditions.zipWithIndex.map { case (condition, index) =>
        (condition.map(onRows(tagged)).getOrElse(Literal.TrueLiteral), Literal(offset + index))
      })
    }
    val matched = if (tagsAgainstMergedSlices) {
      Coalesce(Seq(attribute(tagged, LIVE_COL), Literal.FalseLiteral))
    } else {
      IsNotNull(attribute(tagged, TAGGED_FILE_ID_COL))
    }
    val clause = If(matched,
      firstOf(clauses.matched.map(_.condition), 0),
      firstOf(clauses.notMatched.map(_.condition), clauses.matched.length))
    val taking = tagged.withColumn(MERGE_CLAUSE_COL, column(clause)).filter(col(MERGE_CLAUSE_COL).isNotNull)
    val decided = uncombined.map { rows =>
      FirstInputRowOfKey.of(taking, rows.order.keys.map(expressionOf(taking, _)),
        rows.order.ordering.map(column => SortOrder(expressionOf(taking, column), Descending)),
        IsNotNull(attribute(taking, TAGGED_FILE_ID_COL)), attribute(taking, HoodieRecord.RECORD_KEY_METADATA_FIELD),
        rows.failsOnDuplicateInserts)
    }.getOrElse(taking)

    val taken = attribute(decided, MERGE_CLAUSE_COL)
    val indexed = (clauses.matched ++ clauses.notMatched).zipWithIndex
    def takes(index: Int): Expression = EqualTo(taken, Literal(index))
    val values = dataColumns.map { attr =>
      val ordinal = clauses.targetOutput.indexOf(attr)
      val branches = indexed.collect { case (MergeIntoClause(_, Some(clauseValues)), index) =>
        (takes(index), onRows(decided)(clauseValues(ordinal)))
      }
      // The rows carry each ordering field in the column of its name: the source column so named, or else the value
      // the update clauses assign it, which the statement adds to its source rows.
      val deleteBranches = if (deleteOrderingFields.contains(attr.name)) {
        val storedOrdering = stored.filter(field => deleteOrderingFields.contains(field.name)).map(field => attribute(decided, storedNames(field.exprId)))
        val ordering = if (deleteOrdering == DeleteOrdering.CarriedWhereHeld && storedOrdering.nonEmpty) {
          If(storedOrdering.map(IsNull(_): Expression).reduce((left, right) => And(left, right)), Literal(null, attr.dataType), castIfNeeded(attribute(decided, attr.name), attr.dataType))
        } else {
          castIfNeeded(attribute(decided, attr.name), attr.dataType)
        }
        indexed.collect { case (MergeIntoClause(_, None), index) => (takes(index), ordering) }
      } else {
        Seq.empty
      }
      // A row that a clause deletes carries no other value.
      val allBranches = branches ++ deleteBranches
      column(if (allBranches.isEmpty) Literal(null, attr.dataType) else CaseWhen(allBranches)).as(attr.name)
    }
    val deletes = indexed.collect { case (MergeIntoClause(_, None), index) => (takes(index), Literal(ROW_OP_DELETE): Expression) }
    val rowOp = if (deletes.isEmpty) Literal(ROW_OP_UPSERT) else CaseWhen(deletes, Literal(ROW_OP_UPSERT))
    // The ordering values of the stored row stay until the updates are held against them.
    val compared = orderingFields.filter(field => stored.exists(_.name == field))
    val storedOrdering = compared.zipWithIndex.map { case (field, index) =>
      col(storedNames(stored.find(_.name == field).get.exprId)).as(STORED_ORDERING_COL_PREFIX + index)
    }
    val written = decided.select(
      (HoodieRecord.HOODIE_META_COLUMNS.asScala.toSeq.map(col) ++ values
        ++ Seq(col(TAGGED_FILE_ID_COL), column(rowOp).as(ROW_OP_COL), col(TAGGED_INSTANT_COL), col(TAGGED_POSITION_COL))
        ++ storedOrdering): _*)
    if (compared.isEmpty) {
      written
    } else {
      val updates = col(TAGGED_FILE_ID_COL).isNotNull && col(ROW_OP_COL) === ROW_OP_UPSERT
      val ordering = struct(compared.zipWithIndex.map { case (field, index) => col(quoted(field)).as(index.toString) }: _*)
      val storedOrdering = struct(compared.indices.map(index => col(STORED_ORDERING_COL_PREFIX + index).as(index.toString)): _*)
      val applies = if (updatesOnSameOrdering) ordering >= storedOrdering else ordering > storedOrdering
      written.filter(!updates || applies).drop(compared.indices.map(STORED_ORDERING_COL_PREFIX + _): _*)
    }
  }

  /**
   * The rows of a MERGE INTO under a global index that moves records across partitions, where an update of a located
   * row whose columns, as its clauses give them, name another partition than the one it is located in becomes two
   * rows, as the merged lookup of the index makes of it: a delete at the file group it is located in, which carries no
   * ordering value, and an insert into the partition the key generator gives its columns. The key generator is
   * evaluated for located updates alone. With `oneInsertPerKey`, a key located in more than one file group is inserted
   * once, by the first of its rows that moves by file id and position, as the record path keeps one insert of a key
   * where it fails on more than one source row matching a stored record.
   */
  private def moveMatchedRows(rows: Dataset[Row], keyGenProps: TypedProperties, instantTime: String, oneInsertPerKey: Boolean): Dataset[Row] = {
    val keys = plainKeys(rows, keyGenProps, instantTime)
    val partition = col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)
    val locatedUpdate = col(TAGGED_FILE_ID_COL).isNotNull && col(ROW_OP_COL) === ROW_OP_UPSERT
    val movedTo = when(locatedUpdate, keys.getField(KeyGeneratorExpression.PARTITION_PATH_FIELD))
    val moving = rows.withColumn(MOVED_PARTITION_COL, when(!(movedTo <=> partition), movedTo))
    if (oneInsertPerKey) {
      // The rows of a key come clustered by the key from the tagging, so the window adds a sort and no exchange.
      val firstMove = Window.partitionBy(col(HoodieRecord.RECORD_KEY_METADATA_FIELD))
        .orderBy(col(MOVED_PARTITION_COL).isNull, col(TAGGED_FILE_ID_COL), col(TAGGED_POSITION_COL))
      splitMovedRows(moving.withColumn(FIRST_MOVE_COL, row_number().over(firstMove) === 1), col(FIRST_MOVE_COL)).drop(FIRST_MOVE_COL)
    } else {
      splitMovedRows(moving, lit(true))
    }
  }

  /** The keys the key generator of the table gives rows it reads as rows, none of them generated. */
  private def plainKeys(rows: DataFrame, keyGenProps: TypedProperties, instantTime: String): Column =
    KeyGeneratorExpression.column(rows, keyGenProps, instantTime, autoGenerateRecordKeys = false, avroKeys = false,
      avroKeysOfRefusedRows = false)

  /**
   * Splits each row whose key moves from the partition of its location to the one in [[MOVED_PARTITION_COL]], null for
   * a row that stays, into the rows the record path writes for it: a delete at its location, which carries no ordering
   * value, and, where `inserts` holds, an insert into the partition it moves to, with no location.
   */
  private def splitMovedRows(rows: Dataset[Row], inserts: Column): Dataset[Row] = {
    // Each moved row that inserts comes twice, the second time as the insert.
    val copies = rows.withColumn(MOVED_INSERT_COL,
      explode(when(col(MOVED_PARTITION_COL).isNull || !inserts, array(lit(false))).otherwise(array(lit(false), lit(true)))))
    val inserted = col(MOVED_INSERT_COL)
    val unlocated = (name: String, dataType: DataType) => when(!inserted, col(name)).otherwise(lit(null).cast(dataType))
    val split = copies
      .withColumn(HoodieRecord.PARTITION_PATH_METADATA_FIELD,
        when(inserted, col(MOVED_PARTITION_COL)).otherwise(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)))
      .withColumn(ROW_OP_COL, when(col(MOVED_PARTITION_COL).isNotNull && !inserted, lit(ROW_OP_MOVE_DELETE)).otherwise(col(ROW_OP_COL)))
    Seq(TAGGED_FILE_ID_COL -> StringType, TAGGED_INSTANT_COL -> StringType, TAGGED_POSITION_COL -> LongType)
      .filter { case (name, _) => rows.columns.contains(name) }
      .foldLeft(split) { case (moved, (name, dataType)) => moved.withColumn(name, unlocated(name, dataType)) }
      .drop(MOVED_PARTITION_COL, MOVED_INSERT_COL)
  }

  /**
   * Fails the write, before anything is written, when it updates a file group that a pending
   * clustering is rewriting. The write tasks refuse such an update as well, but only once they
   * run, after files of other tasks may have been written.
   */
  private def rejectUpdatesOfPendingClustering(tagged: Dataset[Row], pendingClusteringFileGroups: Set[HoodieFileGroupId]): Unit = {
    if (pendingClusteringFileGroups.nonEmpty) {
      val pendingFileIds = pendingClusteringFileGroups.map(_.getFileId).toSeq
      tagged.filter(col(TAGGED_FILE_ID_COL).isin(pendingFileIds: _*))
        .select(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD), col(TAGGED_FILE_ID_COL))
        .filter((row: Row) => pendingClusteringFileGroups.contains(new HoodieFileGroupId(row.getString(0), row.getString(1))))
        .head(1)
        .foreach(row => throw DataFrameWriteTask.pendingClusteringUpdateError(new HoodieFileGroupId(row.getString(0), row.getString(1))))
    }
  }

  /**
   * SQL conf entries the write tasks set over the session's. Where the write is one of Avro
   * records without this path, dates and timestamps are written in the calendar they come in,
   * as an Avro record's are, unless the session says how to rebase them.
   */
  private def writeTaskConfOverrides(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig): Map[String, String] = {
    if (avroRecordsWithoutThisPath(spec, writeConfig)) {
      Seq(PARQUET_REBASE_MODE_IN_WRITE, PARQUET_INT96_REBASE_MODE_IN_WRITE)
        .filterNot(SQLConf.get.contains).map(_ -> "CORRECTED").toMap
    } else {
      Map.empty
    }
  }

  /**
   * The file groups an overwrite replaces: every file group of the partitions it wrote to (or of
   * the statically named partitions), or of the whole table for a table overwrite.
   */
  private def partitionToReplacedFileIds(operation: WriteOperationType,
                                         writeStatuses: JavaRDD[WriteStatus],
                                         table: HoodieTable[_, _, _, _],
                                         writeConfig: HoodieWriteConfig,
                                         pendingClusteringFileGroups: Set[HoodieFileGroupId]): java.util.Map[String, java.util.List[String]] = {
    val partitions: Seq[String] = operation match {
      case WriteOperationType.INSERT_OVERWRITE =>
        val staticPartitions = writeConfig.getStringOrDefault(HoodieInternalConfig.STATIC_OVERWRITE_PARTITION_PATHS)
        if (StringUtils.nonEmpty(staticPartitions)) {
          staticPartitions.split(",").toSeq
        } else {
          writeStatuses.rdd.map(_.getStat.getPartitionPath).distinct().collect().toSeq
        }
      case WriteOperationType.INSERT_OVERWRITE_TABLE =>
        FSUtils.getAllPartitionPaths(table.getContext, table.getMetaClient, writeConfig.getMetadataConfig).asScala.toSeq
      case _ => Seq.empty
    }
    val replaced = new java.util.HashMap[String, java.util.List[String]]()
    partitions.foreach { partition =>
      val fileIds = table.getSliceView.getLatestFileSlices(partition).iterator().asScala.map(_.getFileId).toSeq.distinct
      fileIds.map(new HoodieFileGroupId(partition, _)).find(pendingClusteringFileGroups.contains).foreach { fileGroup =>
        throw new HoodieClusteringUpdateException(
          s"Not allowed to update the clustering file group $fileGroup. "
            + "For pending clustering operations, we are not going to support update for now.")
      }
      replaced.put(partition, fileIds.asJava)
    }
    replaced
  }

  /**
   * Whether a row is a delete by what it carries: the built-in marker column, or the field and
   * value the merge properties name for deletes, which the merging reads off the row where no
   * payload class decides.
   */
  private def deleteMarkerOf(rows: DataFrame, writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Option[Column] = {
    val builtIn = if (rows.columns.contains(DELETE_MARKER_COL)) {
      Some(coalesce(col(DELETE_MARKER_COL), lit(false)))
    } else {
      None
    }
    val props = mergeProps(writeConfig, tableConfig)
    val custom = for {
      field <- Option(props.getProperty(DefaultHoodieRecordPayload.DELETE_KEY)).filter(_.nonEmpty)
      marker <- Option(props.getProperty(DefaultHoodieRecordPayload.DELETE_MARKER)).filter(_.nonEmpty)
      if !payloadDecides(writeConfig) && resolves(rows, field)
    } yield coalesce(col(field).cast(StringType) === lit(marker), lit(false))
    (builtIn ++ custom).reduceOption(_ || _)
  }

  private def allowsUpdatesOfPendingClustering(writeConfig: HoodieWriteConfig): Boolean =
    writeConfig.getClusteringUpdatesStrategyClass == classOf[SparkAllowUpdateStrategy[_]].getName

  private def resolveWriteConfig(spec: DataFrameWriteSpec): HoodieWriteConfig = {
    val params = spec.parameters ++ clientOptions(spec)
    DataSourceUtils.createHoodieConfig(spec.writerSchema.map(_.toString).orNull, spec.metaClient.getBasePath.toString,
      params(HoodieWriteConfig.TBL_NAME.key), params.asJava)
  }

  /** How the handles take records when the write config's record merger works on Avro records. */
  private def avroRecordSpec(spec: DataFrameWriteSpec,
                             inputSchema: StructType,
                             writerSchema: HoodieSchema,
                             writeConfig: HoodieWriteConfig,
                             tableConfig: HoodieTableConfig): Option[AvroRecordSpec] = {
    if (writeConfig.getRecordMerger.getRecordType != HoodieRecordType.AVRO) {
      None
    } else {
      val sourceSchema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(
        inputSchema, writerSchema.getName, writerSchema.getNamespace.orElse(null))
      val orderingFields = tableConfig.getOrderingFields
      val payloadClass = writeConfig.getPayloadClass
      Some(AvroRecordSpec(
        sourceSchema = sourceSchema.toString,
        writerSchema = writerSchema.toString,
        payloadClass = payloadClass,
        orderingFields = orderingFields,
        attachOrderingValue = shouldCombine(spec, writeConfig, tableConfig) && !orderingFields.isEmpty,
        deleteOrdering = deleteOrderingOf(spec, writeConfig, tableConfig),
        partialUpdateSchema = partialUpdateSchemaOfClauses(spec, writeConfig, tableConfig).map(_.toString),
        requiresOrderingValue = !(tableConfig.getRecordMergeMode == RecordMergeMode.COMMIT_TIME_ORDERING
          || classOf[OverwriteWithLatestAvroPayload].getName == payloadClass),
        consistentLogicalTimestamp = spec.parameters.getOrElse(
          DataSourceWriteOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key,
          DataSourceWriteOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.defaultValue).toBoolean))
    }
  }

  /**
   * What an insert does with record keys that repeat among its rows or that the table already has, decided as
   * HoodieSparkSqlWriter decides it for the record write: the fail policy checks the rows and the table, the drop
   * policy drops the rows of keys the table has, and an insert into a table of a non-native format with a record
   * key and no policy checks the rows, and the table only through a built record level index. Combining the
   * rows before the insert lifts the check of the rows.
   */
  private def insertDuplicateHandling(spec: DataFrameWriteSpec,
                                      writeConfig: HoodieWriteConfig,
                                      tableConfig: HoodieTableConfig): InsertDuplicateHandling = {
    val hoodieConfig = HoodieWriterUtils.convertMapToHoodieConfig(spec.parameters)
    val failsOnIncoming = !writeConfig.shouldCombineBeforeInsert()
    if (spec.operation != WriteOperationType.INSERT) {
      NoDuplicateHandling
    } else if (HoodieSparkSqlWriterInternal.shouldFailWhenDuplicatesFound(hoodieConfig)) {
      InsertDuplicateHandling(failsOnIncoming, looksUpTable = true, failsOnExisting = true)
    } else if (HoodieSparkSqlWriterInternal.isDeduplicationRequired(hoodieConfig)) {
      InsertDuplicateHandling(failsOnIncoming = false, looksUpTable = true, failsOnExisting = false)
    } else if (HoodieSparkSqlWriterInternal.failsOnDuplicatesByDefault(hoodieConfig, spec.metaClient)) {
      val recordIndexBuilt = StringUtils.isNullOrEmpty(writeConfig.getIndexClass) &&
        RECORD_INDEX_TYPES.contains(writeConfig.getIndexType) &&
        tableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX)
      InsertDuplicateHandling(failsOnIncoming, looksUpTable = recordIndexBuilt, failsOnExisting = true)
    } else {
      NoDuplicateHandling
    }
  }

  /**
   * Whether the write inserts the rows of a MERGE INTO with an always-false merge condition and checks their keys
   * against the table, for which HoodieSparkSqlWriter requires an index that finds every key of the table.
   */
  private def mergeIntoInsertsCheckedAgainstTable(spec: DataFrameWriteSpec): Boolean = {
    val hoodieConfig = HoodieWriterUtils.convertMapToHoodieConfig(spec.parameters)
    HoodieSparkSqlWriterInternal.isDeduplicationNeeded(spec.operation) &&
      HoodieSparkSqlWriterInternal.isDeduplicationRequired(hoodieConfig) &&
      hoodieConfig.getBooleanOrDefault(HoodieSparkSqlWriter.SQL_MERGE_INTO_INSERTS)
  }

  /**
   * Fails on a record key that more than one row has, keyed as the index of the write keys a record: by record key
   * for a global index, and by record key and partition path otherwise.
   */
  private def failOnIncomingDuplicates(rows: Dataset[Row], writeConfig: HoodieWriteConfig): Unit = {
    rows.groupBy(indexKeyColumns(SparkHoodieIndexFactory.isGlobalIndex(writeConfig)).map(col): _*).count()
      .filter(col("count") > 1)
      .select(HoodieRecord.RECORD_KEY_METADATA_FIELD)
      .head(1)
      .foreach(row => throw DataSourceUtils.duplicateIncomingKeyException(row.getString(0)))
  }

  /** The columns the index of a write keys a row by: the record key alone for a global index, and the partition path too otherwise. */
  private def indexKeyColumns(globalIndex: Boolean): Seq[String] =
    HoodieRecord.RECORD_KEY_METADATA_FIELD +: (if (globalIndex) Seq.empty else Seq(HoodieRecord.PARTITION_PATH_METADATA_FIELD))

  /** Raises a failure of the duplicate key check of an insert as HoodieSparkSqlWriter raises it. */
  private def checkingDuplicates(instantTime: String)(check: => Unit): Unit = {
    try {
      check
    } catch {
      case e: Exception => throw new HoodieInsertException(s"Failed to insert for commit time $instantTime", e)
    }
  }

  /**
   * Whether merging two records of a key is more than picking one by ordering: a custom merge
   * mode, or a partial update mode, under which the fields of both records make up the result.
   */
  private def isCustomMerge(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Boolean =
    writeConfig.getRecordMergeMode == RecordMergeMode.CUSTOM || tableConfig.getRecordMergeMode == RecordMergeMode.CUSTOM ||
      tableConfig.getPartialUpdateMode.isPresent

  /** Whether the write's payload class has behavior of its own, beyond what the merge mode expresses. */
  private def payloadDecides(writeConfig: HoodieWriteConfig): Boolean = {
    val payloadClass = writeConfig.getPayloadClass
    StringUtils.nonEmpty(payloadClass) && !HoodieRecordUtils.isPayloadClassDeprecated(payloadClass)
  }

  /**
   * Whether the records of a key are combined in the write task with the table's record merger,
   * as custom mergers and payload classes need; otherwise one copy of each key is kept by the
   * ordering fields, by `FirstRowOfKey` in the tagging or by the write task.
   */
  private def combinesInTask(spec: DataFrameWriteSpec,
                             writeConfig: HoodieWriteConfig,
                             tableConfig: HoodieTableConfig): Boolean =
    shouldCombine(spec, writeConfig, tableConfig) && (isCustomMerge(writeConfig, tableConfig) || payloadDecides(writeConfig))

  /**
   * Whether the global index of the record path, where records merge through a payload class or a
   * custom merger, merges incoming records with the stored records of their keys while tagging
   * them, so that the merge decides where a record goes and whether it is written: when a key may
   * move to another partition, and on a merge-on-read table that does not order by commit time,
   * when the index may locate a key in more than one file group or a row deletes. The record path
   * also combines the records of a key across the partitions they come with, which combining in
   * the write task does not.
   */
  private def globalIndexMergesWithStoredRecords(spec: DataFrameWriteSpec,
                                                 writeConfig: HoodieWriteConfig,
                                                 tableConfig: HoodieTableConfig): Boolean = {
    val ordersAgainstStored = tableConfig.getTableType == HoodieTableType.MERGE_ON_READ &&
      writeConfig.getRecordMergeMode != RecordMergeMode.COMMIT_TIME_ORDERING
    val locatesKeysInSeveralFileGroups = writeConfig.getIndexType == HoodieIndex.IndexType.GLOBAL_SIMPLE ||
      writeConfig.getIndexType == HoodieIndex.IndexType.GLOBAL_BLOOM
    val props = mergeProps(writeConfig, tableConfig)
    val deletes = spec.operation == WriteOperationType.DELETE || spec.inputSchema.fieldNames.exists(field =>
      field == DELETE_MARKER_COL || field == props.getProperty(DefaultHoodieRecordPayload.DELETE_KEY))
    (tableConfig.isTablePartitioned && (updatesPartitionPath(writeConfig) || combinesInTask(spec, writeConfig, tableConfig))) ||
      (ordersAgainstStored && (locatesKeysInSeveralFileGroups || deletes))
  }

  /**
   * Whether the write of a MERGE INTO moves a located row whose columns, as its clauses give them, name another
   * partition than the one the global index locates it in, which a global index that updates the partition path of a
   * partitioned table does.
   */
  private def movesMatchedRows(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): Boolean =
    spec.mergeClauses.isDefined && !joinsStoredRows(spec) && SparkHoodieIndexFactory.isGlobalIndex(writeConfig) && tableConfig.isTablePartitioned &&
      updatesPartitionPath(writeConfig)

  /**
   * Whether the write fails when more than one of its rows matches a stored record, as the upsert of the write client
   * does: an upsert the client tags, under an index that locates a row only at the stored records of its key.
   */
  private def failsOnMultipleMatches(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig,
                                     index: => HoodieIndex[_, _]): Boolean = {
    lazy val taggingIndex = index
    writeConfig.shouldFailUpsertOnMultipleMatches && isTaggedUpsert(spec, taggingIndex) && taggingIndex.locatesOnlyMatchingRecords
  }

  /** Whether the write is an upsert whose records the write client tags, which it does not for a prepped one. */
  private def isTaggedUpsert(spec: DataFrameWriteSpec, index: HoodieIndex[_, _]): Boolean =
    spec.operation == WriteOperationType.UPSERT && !spec.keysFromMetaColumns && index.requiresTagging(WriteOperationType.UPSERT)

  /**
   * The rows of a key of a MERGE INTO that the write tags one by one, where it checks them as the upsert of the write
   * client does: with more than one matching a stored record, or with more than one inserted, where the statement asks
   * for it. The rows are combined by `combine` once their clauses are decided. None where the write combines them
   * before tagging, or does not combine them.
   */
  private def uncombinedRows(spec: DataFrameWriteSpec,
                             writeConfig: HoodieWriteConfig,
                             combine: Option[CopyOrder]): Option[UncombinedRows] = {
    val multipleMatches = failsOnMultipleMatches(spec, writeConfig, SparkHoodieIndexFactory.createIndex(writeConfig))
    val duplicateInserts = writeConfig.isSparkSqlMergeIntoFailingOnDuplicateInserts
    if (spec.mergeClauses.isDefined && (multipleMatches || duplicateInserts)) {
      val order = combine.getOrElse(throw new IllegalStateException("The rows of a MERGE INTO that the write checks are not combined"))
      Some(UncombinedRows(order, multipleMatches, duplicateInserts))
    } else {
      None
    }
  }

  /** Whether the global index of the write moves a key whose record comes with another partition. */
  private def updatesPartitionPath(writeConfig: HoodieWriteConfig): Boolean = writeConfig.getIndexType match {
    case HoodieIndex.IndexType.RECORD_INDEX | HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX =>
      writeConfig.getRecordIndexUpdatePartitionPath
    case HoodieIndex.IndexType.GLOBAL_BLOOM => writeConfig.getGlobalBloomIndexUpdatePartitionPath
    case _ => writeConfig.getGlobalSimpleIndexUpdatePartitionPath
  }

  private def mergeProps(writeConfig: HoodieWriteConfig, tableConfig: HoodieTableConfig): TypedProperties =
    ConfigUtils.getMergeProps(writeConfig.getProps, tableConfig)

  /** Whether the write deduplicates the incoming records of a key before writing them. */
  private def shouldCombine(spec: DataFrameWriteSpec,
                            writeConfig: HoodieWriteConfig,
                            tableConfig: HoodieTableConfig): Boolean = {
    // Keys generated for this write are unique, and rows that bring their keys in the meta
    // columns are written as they are. A MERGE into a table without record keys does combine:
    // its rows are keyed by the stored rows they matched.
    val generatesKeys = !tableConfig.getRecordKeyFields.isPresent && !spec.locationFromMetaColumns
    !spec.keysFromMetaColumns && !generatesKeys && (spec.operation match {
      case WriteOperationType.UPSERT => writeConfig.shouldCombineBeforeUpsert()
      case WriteOperationType.DELETE => writeConfig.shouldCombineBeforeDelete()
      case _ => writeConfig.shouldCombineBeforeInsert()
    })
  }

  /**
   * Whether the key generator is given rows as Avro records. The built-in key generators answer
   * the same for rows and for Avro records, so they read rows, apart from the keys and errors of
   * null and empty key fields, for which a write of Avro records gives a refused row to them as an
   * Avro record. A key generator of the user's can
   * differ between the two, so it reads what the write's records are without this path, Avro by
   * default. A key field the input does not have also goes through the Avro side, which raises
   * the errors a write of Avro records raises for it.
   */
  private def generatesKeysFromAvro(input: DataFrame,
                                    spec: DataFrameWriteSpec,
                                    writeConfig: HoodieWriteConfig,
                                    props: TypedProperties): Boolean = {
    val userProvided = KeyGeneratorExpression.keyGeneratorType(props) == KeyGeneratorType.USER_PROVIDED
    (userProvided && avroRecordsWithoutThisPath(spec, writeConfig)) ||
      !KeyGeneratorExpression.keyFields(props).forall(resolves(input, _))
  }

  /**
   * Whether the write is one of Avro records unless this path picks the record type, which it
   * does when the write names no record merger. Checks that a write of Avro records makes on
   * its input, and that a write of Spark records does not make, follow this.
   */
  private def avroRecordsWithoutThisPath(spec: DataFrameWriteSpec, writeConfig: HoodieWriteConfig): Boolean =
    !spec.parameters.contains(HoodieReaderConfig.RECORD_MERGE_IMPL_CLASSES_WRITE_CONFIG_KEY) ||
      writeConfig.getRecordMerger.getRecordType == HoodieRecordType.AVRO

  /**
   * Fails the write on a vector that does not have the dimension of its column. The file writer
   * checks this too, but there a mismatch is a failed record of the write status.
   */
  private def requireVectorDimensions(rows: DataFrame, spec: DataFrameWriteSpec): DataFrame = {
    val dimensions: Seq[(String, Int)] = spec.writerSchema.toSeq.flatMap(_.getFields.asScala).flatMap { field =>
      field.schema.getNonNullType match {
        case vector: HoodieSchema.Vector if resolves(rows, quoted(field.name)) => Some(field.name -> vector.getDimension)
        case _ => None
      }
    }
    if (dimensions.isEmpty) {
      rows
    } else {
      val requireDimension = udf((field: String, expected: Int, actual: Int) => {
        if (field != null) {
          throw new IllegalArgumentException(
            s"Vector dimension mismatch at $field: schema expects $expected elements but got $actual")
        }
        true
      }).asNondeterministic()
      dimensions.foldLeft(rows) { case (checked, (field, dimension)) =>
        val mismatched = col(quoted(field)).isNotNull && size(col(quoted(field))) =!= dimension
        // A null vector has no size to report, and a null argument would null the check itself.
        val actual = when(mismatched, size(col(quoted(field)))).otherwise(lit(dimension))
        checked.filter(requireDimension(when(mismatched, lit(field)), lit(dimension), actual))
      }
    }
  }

  private def resolves(frame: DataFrame, field: String): Boolean =
    scala.util.Try(frame.select(col(field))).isSuccess

  /** The partition columns the write keeps in the partition path only, as the write options name them. */
  private def droppedPartitionColumns(spec: DataFrameWriteSpec): Set[String] = {
    if (spec.parameters.getOrElse(DataSourceWriteOptions.DROP_PARTITION_COLUMNS.key, "false").toBoolean) {
      SparkKeyGenUtils.getPartitionColumns(TypedProperties.fromMap(spec.parameters.asJava))
        .split(",").map(_.trim).filter(_.nonEmpty).toSet
    } else {
      Set.empty
    }
  }

  private def keyGeneratorProps(writeConfig: HoodieWriteConfig, metaClient: HoodieTableMetaClient): TypedProperties =
    KeyGenUtils.withComplexKeyGenEncoding(TypedProperties.copy(writeConfig.getProps), metaClient.getTableConfig)

  /**
   * The prepare stage as projections: the record key and partition path from the table's key
   * generator (or from the meta columns of prepped rows), the remaining meta columns as
   * placeholders, the data columns, and for rows that carry their location the file group they
   * are in. Where the write keeps one copy of each key by its ordering, each row also carries its
   * position in the input, and the order the copies of a key take, the one to keep first, comes
   * with them.
   */
  private def prepareInput(input: DataFrame,
                           spec: DataFrameWriteSpec,
                           writeConfig: HoodieWriteConfig,
                           metaClient: HoodieTableMetaClient,
                           instantTime: String): PreparedRows = {
    val tableConfig = metaClient.getTableConfig
    val isDelete = spec.operation == WriteOperationType.DELETE
    // The meta columns of the input, which a streamed Hudi table brings along, are written from the keys.
    // The data files leave out the partition columns the write drops, which the keys may still read.
    // The clauses of a MERGE INTO read the columns of its source, and what they write leaves the dropped columns out.
    val leftOut = HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.asScala.toSet ++
      (if (spec.mergeClauses.isDefined) Set.empty[String] else droppedPartitionColumns(spec))
    val dataFields = if (isDelete) {
      Array.empty[StructField]
    } else {
      input.schema.fields.filterNot(field => leftOut.contains(field.name))
    }
    val dataColumns = dataFields.toSeq.map(field => col(quoted(field.name)))

    val (keyInput, keys) = if (spec.keysFromMetaColumns) {
      (input, struct(
        col(HoodieRecord.RECORD_KEY_METADATA_FIELD).as(KeyGeneratorExpression.RECORD_KEY_FIELD),
        col(HoodieRecord.PARTITION_PATH_METADATA_FIELD).as(KeyGeneratorExpression.PARTITION_PATH_FIELD)))
    } else if (joinsStoredRows(spec)) {
      keysOfJoinedRows(input, spec, writeConfig, metaClient, instantTime)
    } else {
      // The rows a MERGE INTO writes with its clauses evaluated on them are never Avro records.
      val props = keyGeneratorProps(writeConfig, metaClient)
      (input, KeyGeneratorExpression.column(input, props, instantTime, !tableConfig.getRecordKeyFields.isPresent,
        generatesKeysFromAvro(input, spec, writeConfig, props), spec.mergeClauses.isEmpty && avroRecordsWithoutThisPath(spec, writeConfig)))
    }
    val location = if (spec.locationFromMetaColumns) {
      val fileIdFromName = udf((fileName: String) => FSUtils.getFileId(fileName))
      Seq(when(col(HoodieRecord.COMMIT_TIME_METADATA_FIELD).isNotNull && col(HoodieRecord.FILENAME_METADATA_FIELD).isNotNull,
        fileIdFromName(col(HoodieRecord.FILENAME_METADATA_FIELD))).as(TAGGED_FILE_ID_COL),
        col(HoodieRecord.COMMIT_TIME_METADATA_FIELD).as(TAGGED_INSTANT_COL))
    } else {
      Seq.empty
    }
    val combinesCopies = shouldCombine(spec, writeConfig, tableConfig) && !combinesInTask(spec, writeConfig, tableConfig)
    val inputOrder = if (combinesCopies) Seq(monotonically_increasing_id().as(INPUT_ORDER_COL)) else Seq.empty
    val keyed = keyInput.select((keys.as(KEYS_COL) +: (dataColumns ++ location ++ inputOrder)): _*)
    val withMeta = (if (spec.mergeClauses.isDefined) keyed else requireVectorDimensions(keyed, spec)).select(
      (Seq(
        lit(null).cast(StringType).as(HoodieRecord.COMMIT_TIME_METADATA_FIELD),
        lit(null).cast(StringType).as(HoodieRecord.COMMIT_SEQNO_METADATA_FIELD),
        col(KEYS_COL).getField(KeyGeneratorExpression.RECORD_KEY_FIELD).as(HoodieRecord.RECORD_KEY_METADATA_FIELD),
        col(KEYS_COL).getField(KeyGeneratorExpression.PARTITION_PATH_FIELD)
          .as(HoodieRecord.PARTITION_PATH_METADATA_FIELD),
        lit(null).cast(StringType).as(HoodieRecord.FILENAME_METADATA_FIELD))
        ++ dataColumns
        ++ (if (spec.locationFromMetaColumns) Seq(col(TAGGED_FILE_ID_COL), col(TAGGED_INSTANT_COL)) else Seq.empty)
        ++ inputOrder.map(_ => col(INPUT_ORDER_COL))): _*)

    val (rows, combine) = if (!combinesCopies) {
      (withMeta, None)
    } else {
      val dedupKeys = indexKeyColumns(SparkHoodieIndexFactory.isGlobalIndex(writeConfig)).map(col)
      // The greatest ordering value wins under event-time ordering. Under commit-time ordering,
      // for deletes, and among equal ordering values, the row that comes later in the input wins.
      val orderingFields = if (writeConfig.getRecordMergeMode == RecordMergeMode.EVENT_TIME_ORDERING && !isDelete) {
        tableConfig.getOrderingFields.asScala.toSeq
      } else {
        Seq.empty
      }
      // An ordering field the input does not have is a null ordering value on every row.
      val (presentOrderingFields, missingOrderingFields) = orderingFields.partition(f => resolves(withMeta, f))
      val ordering = presentOrderingFields.map(col) :+ col(INPUT_ORDER_COL)
      // An Avro record that is combined on its ordering value has to have one. The check is not
      // deterministic to the optimizer, which would otherwise infer it for the other side of
      // the tagging join.
      val requireOrderingValue = udf((field: String, recordKey: String) => {
        if (field != null) {
          throw new IllegalArgumentException(
            s"Ordering field '$field' has null value for record key '$recordKey'. "
              + "Please ensure all records have non-null values for the ordering field, "
              + "or use a payload class that doesn't require ordering (e.g., OverwriteWithLatestAvroPayload).")
        }
        true
      }).asNondeterministic()
      val nullOrderingField = missingOrderingFields.headOption.map(lit(_)).getOrElse(
        presentOrderingFields.foldRight(lit(null).cast(StringType)) { (field, otherwise) =>
          when(col(field).isNull, lit(field)).otherwise(otherwise)
        })
      val checked = if (orderingFields.isEmpty || !avroRecordsWithoutThisPath(spec, writeConfig)) {
        withMeta
      } else {
        withMeta.filter(requireOrderingValue(nullOrderingField, col(HoodieRecord.RECORD_KEY_METADATA_FIELD)))
      }
      (checked, Some(CopyOrder(dedupKeys, ordering)))
    }
    PreparedRows(rows, StructType(dataFields),
      keyed.select(col(KEYS_COL).getField(KeyGeneratorExpression.PARTITION_PATH_FIELD)), combine)
  }

  /**
   * The keys of the rows of a MERGE INTO that come joined with the stored rows they match ([[joinsStoredRows]]): a row
   * that matches one takes the record key and partition path of the stored row from the meta columns, as
   * [[MergeIntoKeyGenerator]] does, and any other row a generated record key and the partition path the key generator
   * of the table gives its columns, or the record it inserts into another partition where it carries one in
   * [[MergeIntoKeyGenerator.MOVED_RECORD_FIELD]]. The key generator reads the rows, and only those that match no
   * stored row, once each: its keys come in a column of their own of the returned rows, which the returned keys read.
   */
  private def keysOfJoinedRows(input: DataFrame,
                               spec: DataFrameWriteSpec,
                               writeConfig: HoodieWriteConfig,
                               metaClient: HoodieTableMetaClient,
                               instantTime: String): (DataFrame, Column) = {
    val props = keyGeneratorProps(writeConfig, metaClient)
    props.setProperty(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key, classOf[SqlKeyGenerator].getName)
    val unmatched = col(HoodieRecord.RECORD_KEY_METADATA_FIELD).isNull
    val withGenerated = input.withColumn(KEYS_COL, when(unmatched, KeyGeneratorExpression.column(input, props, instantTime,
      autoGenerateRecordKeys = true, generatesKeysFromAvro(input, spec, writeConfig, props), avroKeysOfRefusedRows = false)))
    val generated = col(KEYS_COL)
    val movedPartition = input.schema.find(_.name == MergeIntoKeyGenerator.MOVED_RECORD_FIELD).map { field =>
      val record = field.dataType.asInstanceOf[StructType]
      val moved = sparkAdapter.getExpressionFromColumn(input.col(quoted(field.name)))
      val movedKeys = KeyGeneratorExpression(record.fields.indices.map(i => GetStructField(moved, i, Some(record.fields(i).name))),
        record, props, instantTime, autoGenerateRecordKeys = true,
        KeyGeneratorExpression.keyGeneratorType(props) == KeyGeneratorType.USER_PROVIDED && avroRecordsWithoutThisPath(spec, writeConfig),
        avroKeysOfRefusedRows = false)
      when(unmatched && col(quoted(field.name)).isNotNull,
        sparkAdapter.createColumnFromExpression(movedKeys).getField(KeyGeneratorExpression.PARTITION_PATH_FIELD))
    }
    (withGenerated, struct(
      coalesce(col(HoodieRecord.RECORD_KEY_METADATA_FIELD), generated.getField(KeyGeneratorExpression.RECORD_KEY_FIELD))
        .as(KeyGeneratorExpression.RECORD_KEY_FIELD),
      coalesce(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD) +: movedPartition.toSeq :+
        generated.getField(KeyGeneratorExpression.PARTITION_PATH_FIELD): _*).as(KeyGeneratorExpression.PARTITION_PATH_FIELD)))
  }

  /**
   * The rows with one row of each key, the copy `order` puts first, chosen in the stage of the tagging: the rows of a
   * key are brought together by the exchange and sort a join on the keys has them go through, which a sort-merge join
   * of the tagging on the same keys reuses.
   */
  private def firstCopies(rows: Dataset[Row], order: CopyOrder): Dataset[Row] =
    FirstRowOfKey.of(rows, order.keys.map(expressionOf(rows, _)),
      order.ordering.map(column => SortOrder(expressionOf(rows, column), Descending)))

  /** The rows with every copy of each key: the plan of `rows` without the copies kept by [[firstCopies]]. */
  private def withEveryCopy(rows: Dataset[Row]): Dataset[Row] = sparkAdapter.getUnsafeUtils.createDataFrameFrom(
    rows.sparkSession, rows.queryExecution.analyzed.transform { case first: FirstRowOfKey => first.child })

  /**
   * Whether a sort-merge join of the tagged rows takes the copies kept by [[firstCopies]], which are then kept in the
   * stage of the join. A join that broadcasts the stored keys leaves the rows where they are.
   */
  private def joinsCopiesKept(rows: Dataset[Row]): Boolean = rows.queryExecution.sparkPlan.exists {
    case join: SortMergeJoinExec => join.left.isInstanceOf[FirstRowOfKeyExec]
    case _ => false
  }

  /**
   * Whether the copies of a key can be left to the write task, which the routing brings them to: the file group the
   * key is located in, or the slot its hash takes among the inserts of its partition. A global index of a partitioned
   * table can locate the copies of a key that come with different partitions apart, and the shuffle-stats profiler
   * splits the rows of a slot over write tasks. A clause of a MERGE INTO, and a row that deletes by its content,
   * decide whether a copy is written at all, which is for the copy kept to decide.
   */
  private def combinesCopiesInWriteTask(spec: DataFrameWriteSpec,
                                        writeConfig: HoodieWriteConfig,
                                        tableConfig: HoodieTableConfig,
                                        rows: DataFrame): Boolean =
    spec.mergeClauses.isEmpty && !spec.locationFromMetaColumns &&
      spec.parameters.getOrElse(PROFILER, PROFILER_METADATA) == PROFILER_METADATA &&
      !(SparkHoodieIndexFactory.isGlobalIndex(writeConfig) && tableConfig.isTablePartitioned) &&
      deleteMarkerOf(rows, writeConfig, tableConfig).isEmpty

  /** The expression of a column over the output of `rows`. */
  private def expressionOf(rows: DataFrame, column: Column): Expression = rows.select(column).queryExecution.analyzed match {
    case Project(Seq(Alias(aliased, _)), _) => aliased
    case Project(Seq(named), _) => named
    case plan => throw new IllegalStateException(s"A column over the rows to write is not planned as a projection: $plan")
  }

  /**
   * Tags incoming rows with their target file group: by the file group of the bucket of their key
   * under a bucket index, by the record level index when the index is configured and its metadata
   * partition exists, and otherwise by a join against the meta columns of the latest base files.
   * Inserts come back with a null file id. Rows that carry their location are tagged already, and
   * inserts and overwrites never tag, apart from the inserts of a bucket index. The join brings the
   * `storedColumns` of the located rows along, null for a row it does not locate. Where the write
   * keeps one copy of each key by `combine`, the copy is kept before the tagging, in the stage of a
   * sort-merge join of the tagging where one takes it, and the record level index is asked for the
   * keys of every row. Where no sort-merge join takes the copies and the write task can combine
   * them, every copy is tagged, with its position in the input, and the write task keeps one. The
   * [[uncombinedRows]] of a MERGE INTO are all tagged, with their positions in the input.
   *
   * @return the tagged rows and, where the tagging bounds it, the number of file groups they can be located in.
   */
  private def tagRecords(spark: org.apache.spark.sql.SparkSession,
                         preparedRows: Dataset[Row],
                         incomingPartitionPaths: DataFrame,
                         spec: DataFrameWriteSpec,
                         writeConfig: HoodieWriteConfig,
                         table: HoodieTable[_, _, _, _],
                         engineContext: HoodieEngineContext,
                         instantTime: String,
                         storedColumns: Seq[StructField] = Seq.empty,
                         combine: Option[CopyOrder] = None,
                         uncombined: Option[UncombinedRows] = None,
                         tagsAgainstMergedSlices: Boolean = false): (Dataset[Row], Option[Int]) = {
    val operation = spec.operation
    val indexType = writeConfig.getIndexType
    // Under a bucket index every row carries the bucket of its key, which its file group or the new one is named by.
    val bucketIndexed = isBucketIndexed(writeConfig)
    val combined = combine.filter(_ => uncombined.isEmpty).map(firstCopies(preparedRows, _)).getOrElse(preparedRows)
    val prepared = if (bucketIndexed) withBucketIds(combined, writeConfig) else combined
    val recordIndexConfigured = indexType == HoodieIndex.IndexType.RECORD_INDEX ||
      indexType == HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX
    // The record index of a table is either global or kept per data partition.
    val partitionedRecordIndex = indexType == HoodieIndex.IndexType.RECORD_LEVEL_INDEX
    val recordIndexReady = (recordIndexConfigured || partitionedRecordIndex) &&
      table.getMetaClient.getTableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX)
    val globalIndex = recordIndexConfigured || indexType == HoodieIndex.IndexType.GLOBAL_SIMPLE ||
      indexType == HoodieIndex.IndexType.GLOBAL_BLOOM
    val deleteMarker: Column = if (operation == WriteOperationType.DELETE) {
      lit(true)
    } else if (spec.mergeClauses.isDefined) {
      // The rows are those of the source of a MERGE INTO, which write what its clauses make of them.
      lit(false)
    } else {
      deleteMarkerOf(prepared, writeConfig, table.getMetaClient.getTableConfig).getOrElse(lit(false))
    }
    // What each row does at the file group it goes to: every row of a delete removes its key.
    val rowOp: Column = lit(if (operation == WriteOperationType.DELETE) ROW_OP_DELETE else ROW_OP_UPSERT)

    // Log blocks record the positions of the rows they update in the base file.
    val withPositions = table.getMetaClient.getTableConfig.getTableType == HoodieTableType.MERGE_ON_READ &&
      writeConfig.shouldWriteRecordPositions
    // A table that does not populate the record key meta field has the key generator derive the keys of its stored rows.
    val storedKeys = if (HoodieSparkKeyGeneratorFactory.createBaseKeyGenerator(writeConfig).isPresent) {
      val props = keyGeneratorProps(writeConfig, table.getMetaClient)
      Some((stored: DataFrame) => plainKeys(stored, props, instantTime))
    } else {
      None
    }
    def located: (Dataset[Row], Option[Int]) = if (bucketIndexed) {
      tagViaBucketIndex(prepared, incomingPartitionPaths, table, writeConfig)
    } else if (recordIndexReady) {
      log.info("Tagging incoming records via the record-level index")
      (tagViaRecordIndex(prepared, preparedRows, table, engineContext, writeConfig, partitionedRecordIndex), None)
    } else {
      // A record index that is configured but not built yet tags through the base-file join,
      // with the semantics of the index: across the table for a global one.
      val mergedSlices = if (tagsAgainstMergedSlices) {
        val unlocatesKeysWithoutLiveCopy = globalIndexMergesLocatedRows(spec, writeConfig)
        Some(MergedSliceTagging(
          engineContext.getReaderContextFactoryForWrite(table.getMetaClient, HoodieRecordType.SPARK, table.getMetaClient.getTableConfig.getProps)
            .asInstanceOf[ReaderContextFactory[InternalRow]],
          insertsAtDeletedCopy(writeConfig, table.getMetaClient.getTableConfig) || unlocatesKeysWithoutLiveCopy, unlocatesKeysWithoutLiveCopy))
      } else {
        None
      }
      tagViaSimpleJoin(spark, prepared, incomingPartitionPaths, table, writeConfig, globalIndex, withPositions, storedColumns,
        storedKeys, mergedSlices, uncombined)
    }
    val duplicates = insertDuplicateHandling(spec, writeConfig, table.getMetaClient.getTableConfig)
    // The rows are checked before the table, and both before anything is written.
    if (duplicates.failsOnIncoming) {
      checkingDuplicates(instantTime)(failOnIncomingDuplicates(prepared, writeConfig))
    }

    val (tagged, locatableFileGroups) = if (spec.locationFromMetaColumns) {
      val joined = if (joinsStoredRows(spec)) withJoinedStoredRows(prepared, spec.mergeClauses.get, storedColumns, uncombined) else prepared
      (resolveTagged(joined, globalIndex = false, updatePartitionPath = false, deleteMarker, rowOp), None)
    } else if (duplicates.looksUpTable) {
      val candidates = located._1.filter(!deleteMarker)
      if (duplicates.failsOnExisting) {
        // A key the table already has fails the insert. The check is not deterministic to the
        // optimizer, which would otherwise move it across the join.
        val failOnDuplicate = udf((recordKey: String) => {
          if (recordKey != null) {
            throw DataSourceUtils.duplicateExistingKeyException(recordKey)
          }
          true
        }).asNondeterministic()
        checkingDuplicates(instantTime) {
          candidates.filter(failOnDuplicate(when(col(TAGGED_FILE_ID_COL).isNotNull, col(HoodieRecord.RECORD_KEY_METADATA_FIELD))))
            .foreach(_ => ())
        }
      }
      // Keys the table already has are dropped from the insert.
      val kept = candidates.filter(col(TAGGED_FILE_ID_COL).isNull)
      ((if (globalIndex) kept.drop(LOCATED_PARTITION_COL) else kept)
        .withColumn(TAGGED_FILE_ID_COL, lit(null).cast(StringType))
        .withColumn(ROW_OP_COL, lit(ROW_OP_UPSERT)), Some(0))
    } else if (operation != WriteOperationType.UPSERT && operation != WriteOperationType.DELETE
      && !(bucketIndexed && operation == WriteOperationType.INSERT)) {
      // Inserts never tag, apart from those of a bucket index, which update the file groups of their
      // buckets. Where the handles merge the inserts of a small file group by key, a delete-marker
      // row removes the record of its key there; anywhere else it has nothing to delete.
      ((if (writeConfig.allowDuplicateInserts) prepared.filter(!deleteMarker) else prepared)
        .withColumn(TAGGED_FILE_ID_COL, lit(null).cast(StringType))
        .withColumn(ROW_OP_COL, lit(ROW_OP_UPSERT)), Some(0))
    } else {
      val (joined, locatable) = located
      // A delete goes to wherever the key is; only an upsert can move a key to a new partition. The partition a row of
      // a MERGE INTO moves to is the one its clauses give it, and the row stays where it is located until then.
      val updatePartitionPath = globalIndex && operation == WriteOperationType.UPSERT && updatesPartitionPath(writeConfig) &&
        spec.mergeClauses.isEmpty
      val storedOrderingFields = if (writeConfig.getRecordMergeMode == RecordMergeMode.EVENT_TIME_ORDERING) {
        table.getMetaClient.getTableConfig.getOrderingFields.asScala.toSeq
      } else {
        Seq.empty
      }
      // These indexes keep an entry per stored key, which a delete in a log file takes away.
      val settleDeletes = operation == WriteOperationType.UPSERT &&
        table.getMetaClient.getTableConfig.getTableType == HoodieTableType.MERGE_ON_READ &&
        (globalIndex || indexType == HoodieIndex.IndexType.RECORD_LEVEL_INDEX)
      (resolveTagged(joined, globalIndex, updatePartitionPath, deleteMarker, rowOp, settleDeletes,
        writeConfig.getBasePath, storedOrderingFields, storedKeys), locatable)
    }
    val copiesInTask = combine.isDefined &&
      combinesCopiesInWriteTask(spec, writeConfig, table.getMetaClient.getTableConfig, prepared) && !joinsCopiesKept(tagged)
    val combinedRows = if (copiesInTask) {
      withEveryCopy(tagged)
    } else if (combine.isDefined && uncombined.isEmpty) {
      tagged.drop(INPUT_ORDER_COL)
    } else {
      tagged
    }
    (withLocationDetail(combinedRows), locatableFileGroups)
  }

  /**
   * The rows of a MERGE INTO that come joined with the stored rows they match ([[joinsStoredRows]]), with the
   * `storedColumns` the write reads in the columns the tagging of any other write gives them, taken from the columns of
   * the rows that hold them, and failing where more than one input row matches one stored row, as the `uncombined`
   * rows ask for.
   */
  private def withJoinedStoredRows(rows: Dataset[Row],
                                   clauses: MergeIntoClauses,
                                   storedColumns: Seq[StructField],
                                   uncombined: Option[UncombinedRows]): Dataset[Row] = {
    val withStored = storedColumns.zipWithIndex.foldLeft(rows) { case (stored, (field, index)) =>
      val holder = clauses.joinedStoredValues.getOrElse(field.name,
        throw new IllegalStateException(s"The rows of a MERGE INTO do not carry the stored value of ${field.name}"))
      stored.withColumn(STORED_VALUE_COL_PREFIX + index, col(quoted(holder)))
    }
    uncombined.filter(_.failsOnMultipleMatches).map { rows =>
      MultipleMatchesCheck.of(withStored, rows.order.keys.map(expressionOf(withStored, _)),
        expressionOf(withStored, col(HoodieRecord.RECORD_KEY_METADATA_FIELD)), expressionOf(withStored, col(INPUT_ORDER_COL)),
        expressionOf(withStored, col(TAGGED_FILE_ID_COL).isNotNull), expressionOf(withStored, col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)),
        expressionOf(withStored, col(TAGGED_FILE_ID_COL)))
    }.getOrElse(withStored)
  }

  /**
   * Makes sure the tagged frame carries the instant of the file slice a row is located in and
   * the row's position in its base file, null where the tagging does not know them.
   */
  private def withLocationDetail(tagged: Dataset[Row]): Dataset[Row] = {
    val withInstant = if (tagged.columns.contains(TAGGED_INSTANT_COL)) {
      tagged
    } else {
      tagged.withColumn(TAGGED_INSTANT_COL, lit(null).cast(StringType))
    }
    if (withInstant.columns.contains(TAGGED_POSITION_COL)) {
      withInstant
    } else {
      withInstant.withColumn(TAGGED_POSITION_COL, lit(null).cast(LongType))
    }
  }

  /**
   * Applies global-index semantics and the row-operation column on the tagged frame: each row
   * takes the operation `rowOp` gives it; deletes of keys that are not located are dropped; with
   * update-partition-path off, located rows route to their original partition; with it on, a key
   * that moved partitions fans out into a delete against the old file group plus an insert into
   * the new partition.
   *
   * <p>Under event-time ordering two kinds of rows are settled here against the stored row of
   * their key, which is read from the table, and are dropped when their ordering value is behind
   * it: a row that moves its key to another partition, and, with `settleDeletes`, a located row
   * that deletes by its content. A delete appended to a log is taken as one by the indexes that
   * are kept from the write, so it must not get there when the stored row outlives it.
   */
  private def resolveTagged(joined: Dataset[Row],
                            globalIndex: Boolean,
                            updatePartitionPath: Boolean,
                            deleteMarker: Column,
                            rowOp: Column,
                            settleDeletes: Boolean = false,
                            basePath: String = null,
                            orderingFields: Seq[String] = Seq.empty,
                            storedKeys: Option[DataFrame => Column] = None): Dataset[Row] = {
    val located = col(TAGGED_FILE_ID_COL).isNotNull
    // A row that deletes by its content keeps the upsert operation: whether it deletes is for the
    // write handle to find out from the record.
    val base = joined
      .withColumn(ROW_OP_COL, rowOp)
      .withColumn(DELETES_COL, deleteMarker || col(ROW_OP_COL) === ROW_OP_DELETE)
      .filter(!col(DELETES_COL) || located)
    val movesPartitions = globalIndex && updatePartitionPath
    val settled = if (orderingFields.isEmpty || !(movesPartitions || settleDeletes)) {
      base
    } else {
      val moving = if (movesPartitions) located && movedPartitions else lit(false)
      val deleting = if (settleDeletes) located && col(DELETES_COL) else lit(false)
      val storedPartition = if (globalIndex) {
        coalesce(col(LOCATED_PARTITION_COL), col(HoodieRecord.PARTITION_PATH_METADATA_FIELD))
      } else {
        col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)
      }
      base.filter(!(moving || deleting))
        .unionByName(notBehindStored(base.filter(moving || deleting), storedPartition, basePath, orderingFields, storedKeys))
    }
    resolveLocated(settled, globalIndex, updatePartitionPath).drop(DELETES_COL)
  }

  /** Whether a row is located in a partition other than the one it comes with. */
  private def movedPartitions: Column =
    col(LOCATED_PARTITION_COL).isNotNull && col(LOCATED_PARTITION_COL) =!= col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)

  /**
   * The rows whose ordering value is not behind that of the stored row of their key in
   * `storedPartition`. A row without a stored row stays, an equal ordering value lets the
   * incoming row win, and so does a delete that carries no ordering value. The stored rows give
   * their key and partition path in their meta columns, or to `storedKeys`.
   */
  private def notBehindStored(rows: Dataset[Row],
                              storedPartition: Column,
                              basePath: String,
                              orderingFields: Seq[String],
                              storedKeys: Option[DataFrame => Column]): Dataset[Row] = {
    // A table without a completed commit reads back without columns and has no stored rows.
    lazy val storedTable = rows.sparkSession.read.format("hudi").load(basePath)
    val comparedFields = orderingFields.filter(resolves(rows, _))
      .filter(field => (storedKeys.isDefined || resolves(storedTable, HoodieRecord.RECORD_KEY_METADATA_FIELD)) && resolves(storedTable, field))
    if (comparedFields.isEmpty) {
      rows
    } else {
      val (storedKey, storedKeyPartition) = storedKeys match {
        case Some(keysOf) =>
          val keys = keysOf(storedTable)
          (keys.getField(KeyGeneratorExpression.RECORD_KEY_FIELD), keys.getField(KeyGeneratorExpression.PARTITION_PATH_FIELD))
        case None => (col(HoodieRecord.RECORD_KEY_METADATA_FIELD), col(HoodieRecord.PARTITION_PATH_METADATA_FIELD))
      }
      val stored = storedTable.select(
        (Seq(storedKey.as(STORED_KEY_COL), storedKeyPartition.as(STORED_PARTITION_COL))
          ++ comparedFields.zipWithIndex.map { case (field, i) => col(field).as(STORED_ORDERING_COL_PREFIX + i) }): _*)
      // Lexicographic over the ordering fields.
      val notBehind = comparedFields.zipWithIndex.foldRight(lit(true)) { case ((field, i), rest) =>
        val storedValue = col(STORED_ORDERING_COL_PREFIX + i)
        col(field) > storedValue || (col(field) <=> storedValue && rest)
      }
      val deletesWithoutOrdering = col(DELETES_COL) && comparedFields.map(col(_).isNull).reduce(_ && _)
      rows
        .join(stored, col(HoodieRecord.RECORD_KEY_METADATA_FIELD) === col(STORED_KEY_COL)
          && storedPartition === col(STORED_PARTITION_COL), "left_outer")
        .filter(col(STORED_KEY_COL).isNull || deletesWithoutOrdering || notBehind)
        .drop((Seq(STORED_KEY_COL, STORED_PARTITION_COL)
          ++ comparedFields.indices.map(STORED_ORDERING_COL_PREFIX + _)): _*)
    }
  }

  private def resolveLocated(base: Dataset[Row], globalIndex: Boolean, updatePartitionPath: Boolean): Dataset[Row] = {
    if (!globalIndex) {
      base
    } else if (!updatePartitionPath) {
      base.withColumn(HoodieRecord.PARTITION_PATH_METADATA_FIELD,
          coalesce(col(LOCATED_PARTITION_COL), col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)))
        .drop(LOCATED_PARTITION_COL)
    } else {
      // A located row that comes with another partition moves there, and one that deletes is deleted where it is.
      val moved = col(TAGGED_FILE_ID_COL).isNotNull && movedPartitions
      splitMovedRows(base.withColumn(MOVED_PARTITION_COL, when(moved, col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)))
        .withColumn(HoodieRecord.PARTITION_PATH_METADATA_FIELD,
          when(moved, col(LOCATED_PARTITION_COL)).otherwise(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)))
        .drop(LOCATED_PARTITION_COL), !col(DELETES_COL))
    }
  }

  /** Whether the write locates and routes the rows by the simple bucket index. */
  private def isBucketIndexed(writeConfig: HoodieWriteConfig): Boolean =
    writeConfig.getIndexType == HoodieIndex.IndexType.BUCKET &&
      writeConfig.getBucketIndexEngineType == HoodieIndex.BucketIndexEngineType.SIMPLE

  /** The rows with the bucket of their key, as the simple bucket index hashes the key. */
  private def withBucketIds(rows: Dataset[Row], writeConfig: HoodieWriteConfig): Dataset[Row] = {
    val indexKeyFields = KeyGenUtils.getIndexKeyFields(writeConfig.getBucketIndexHashField)
    val numBuckets = writeConfig.getBucketIndexNumBuckets
    val bucketOf = udf((recordKey: String) => BucketIdentifier.getBucketId(recordKey, indexKeyFields, numBuckets))
    rows.withColumn(BUCKET_ID_COL, bucketOf(col(HoodieRecord.RECORD_KEY_METADATA_FIELD)))
  }

  /**
   * Simple-bucket-index tagging: a row is located in the file group of its bucket in its
   * partition where the bucket has one, whether or not the file group holds its key, as the
   * index locates it. The file groups of the buckets of the partitions of the rows are looked up
   * the way the index looks them up.
   */
  private def tagViaBucketIndex(prepared: Dataset[Row],
                                incomingPartitionPaths: DataFrame,
                                table: HoodieTable[_, _, _, _],
                                writeConfig: HoodieWriteConfig): (Dataset[Row], Option[Int]) = {
    val index = new HoodieSimpleBucketIndex(writeConfig)
    val fileGroups: Map[(String, Int), (String, String)] = incomingPartitionPaths.distinct().collect().map(_.getString(0)).toSeq
      .flatMap { partition =>
        index.loadBucketIdToFileIdMappingForPartition(table, partition).asScala.map { case (bucketId, location) =>
          ((partition, bucketId.intValue()), (location.getFileId, location.getInstantTime))
        }
      }.toMap
    val fileIdOf = udf((partition: String, bucketId: Int) => fileGroups.get((partition, bucketId)).map(_._1).orNull)
    val instantOf = udf((partition: String, bucketId: Int) => fileGroups.get((partition, bucketId)).map(_._2).orNull)
    val partition = col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)
    (prepared.withColumn(TAGGED_FILE_ID_COL, fileIdOf(partition, col(BUCKET_ID_COL)))
      .withColumn(TAGGED_INSTANT_COL, instantOf(partition, col(BUCKET_ID_COL))), Some(fileGroups.size))
  }

  /**
   * Record-level-index tagging: only thin record keys shuffle, partitioned the way the record
   * index is sharded across its file groups, so each Spark partition does point lookups against
   * exactly one index shard. Located keys join back to the input rows; the index never
   * shuffles. A global index locates a key wherever it is stored and the row keeps that
   * partition (the update-partition-path semantics of the global record index with the default
   * config); an index kept per data partition locates a key in the partition the row comes with.
   * The keys looked up are those of `keyRows`, which may repeat a key: the lookup locates each key once.
   */
  private def tagViaRecordIndex(prepared: Dataset[Row],
                                keyRows: Dataset[Row],
                                table: HoodieTable[_, _, _, _],
                                engineContext: HoodieEngineContext,
                                writeConfig: HoodieWriteConfig,
                                partitioned: Boolean): Dataset[Row] = {
    // Resolved on the driver, from the context of the client that commits, so the lookup tasks
    // carry the counters to executors and the commit publishes them.
    val lookupMetrics = RecordIndexLookupMetrics.resolveRegistry(engineContext, writeConfig)
    val shards = RecordIndexShards.of(table.getTableMetadata, partitioned, lookupMetrics)
    val keyColumns = Seq(col(HoodieRecord.RECORD_KEY_METADATA_FIELD)) ++
      (if (partitioned) Seq(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)) else Seq.empty)
    val locations = RecordIndexLookup.locate(keyRows.select(keyColumns: _*), shards,
      Seq(LOOKUP_KEY_COL, LOCATED_PARTITION_COL, TAGGED_FILE_ID_COL, TAGGED_INSTANT_COL, TAGGED_POSITION_COL))
    val keyMatches = prepared(HoodieRecord.RECORD_KEY_METADATA_FIELD) === locations(LOOKUP_KEY_COL)
    if (partitioned) {
      prepared.join(locations,
          keyMatches && prepared(HoodieRecord.PARTITION_PATH_METADATA_FIELD) === locations(LOCATED_PARTITION_COL),
          "left_outer")
        .drop(LOOKUP_KEY_COL, LOCATED_PARTITION_COL)
    } else {
      prepared.join(locations, keyMatches, "left_outer").drop(LOOKUP_KEY_COL)
    }
  }

  /**
   * Simple-index-style tagging: read only the record keys of the latest base files and left
   * join the input on (record key, partition path), producing the target file id column (null
   * for inserts). The keys of a table that does not populate the record key meta field are the
   * ones `storedKeys` derives from the columns of the files. Returns the tagged rows and the
   * number of latest base files they are matched against.
   *
   * <p>With `mergedSlices`, the stored rows are those of the latest merged file slices: a base
   * file with log files is read with them merged into its rows, one row per base row with its
   * position and whether it is live, and any other base file as it is, whose rows are live. The
   * rows are joined by a sort-merge join, whose order of the rows of a key [[LiveCopiesOfKey]]
   * keeps the copies of a key the row is written against from, for each input row of the
   * `uncombined` ones.
   */
  private def tagViaSimpleJoin(spark: org.apache.spark.sql.SparkSession,
                               prepared: Dataset[Row],
                               incomingPartitionPaths: DataFrame,
                               table: HoodieTable[_, _, _, _],
                               writeConfig: HoodieWriteConfig,
                               globalIndex: Boolean,
                               withPositions: Boolean,
                               storedColumns: Seq[StructField],
                               storedKeys: Option[DataFrame => Column],
                               mergedSlices: Option[MergedSliceTagging] = None,
                               uncombined: Option[UncombinedRows] = None): (Dataset[Row], Option[Int]) = {
    // A key is only matched within its partition unless the index is global, so only the
    // partitions of the incoming rows are scanned then, as the record path's index does. A table
    // without partitions has nothing to narrow down, and its input is not read for it.
    val partitions: Seq[String] = if (globalIndex || !table.getMetaClient.getTableConfig.isTablePartitioned) {
      table.getTableMetadata.getAllPartitionPaths.asScala.toSeq
    } else {
      incomingPartitionPaths.distinct().collect().map(_.getString(0)).toSeq
    }
    // Asked partition by partition, so the view loads what it serves: a view behind the timeline
    // server drops the partitions it had loaded when another writer's commit makes it refresh.
    val fsView = table.getHoodieView
    val latestBaseFiles: Seq[(String, HoodieBaseFile)] = partitions
      .flatMap(partition => fsView.getLatestBaseFiles(partition).iterator().asScala.map(baseFile => (partition, baseFile)))
    val tagged = if (latestBaseFiles.isEmpty) {
      log.info("Tagging skipped: no latest base files in the partitions to tag against")
      val untagged = storedColumns.zipWithIndex.foldLeft(prepared.withColumn(TAGGED_FILE_ID_COL, lit(null).cast(StringType))) {
        case (rows, (field, index)) => rows.withColumn(STORED_VALUE_COL_PREFIX + index, lit(null).cast(field.dataType))
      }.transform(rows => if (mergedSlices.isDefined) rows.withColumn(LIVE_COL, lit(null).cast(BooleanType)) else rows)
      if (globalIndex) {
        untagged.withColumn(LOCATED_PARTITION_COL, lit(null).cast(StringType))
      } else {
        untagged
      }
    } else {
      log.info(s"Tagging incoming records against ${latestBaseFiles.size} latest base files"
        + s" (${if (globalIndex) "global" else "partition-local"} key matching)")
      // The base files of a table that does not populate the record key meta field and drops its partition columns
      // do not hold every field its key generator reads, which the simple index reads the files with.
      val existing = if (mergedSlices.isDefined) {
        storedRowsOfMergedSlices(spark, table, writeConfig, partitions, latestBaseFiles, storedColumns, mergedSlices.get)
      } else if ((withPositions && !HoodieSparkUtils.gteqSpark3_5)
        || (storedKeys.isDefined && writeConfig.shouldDropPartitionColumns)) {
        keyLocationsOfBaseFiles(spark, table, writeConfig, latestBaseFiles, HoodieSparkKeyGeneratorFactory.createBaseKeyGenerator(writeConfig))
      } else {
        keyLocationsFromFileSource(spark, table, writeConfig, latestBaseFiles, withPositions, storedColumns, storedKeys)
      }
      val keyMatches = prepared(HoodieRecord.RECORD_KEY_METADATA_FIELD) === existing(EXISTING_KEY_COL)
      val condition = if (globalIndex) {
        keyMatches
      } else {
        keyMatches && prepared(HoodieRecord.PARTITION_PATH_METADATA_FIELD) === existing(LOCATED_PARTITION_COL)
      }
      val keys = indexKeyColumns(globalIndex).map(prepared(_))
      val joined = mergedSlices.map { merged =>
        // The sort-merge join brings the rows of a key together, which the stored rows of the key are kept from.
        val rows = failingOnMultipleMatches(prepared.join(existing.hint("merge"), condition, "left_outer"), prepared, existing,
          keys, merged.unlocatesKeysWithoutLiveCopy, uncombined)
        val inputRowKeys = keys ++ uncombined.map(_ => prepared(INPUT_ORDER_COL))
        val copies = LiveCopiesOfKey.of(rows, inputRowKeys.map(expressionOf(rows, _)), expressionOf(rows, existing(TAGGED_FILE_ID_COL)),
          expressionOf(rows, existing(TAGGED_POSITION_COL)), expressionOf(rows, existing(LIVE_COL)), merged.insertsAtDeletedCopy)
        if (merged.unlocatesKeysWithoutLiveCopy) {
          val live = coalesce(col(LIVE_COL), lit(false))
          Seq(TAGGED_FILE_ID_COL, TAGGED_INSTANT_COL, TAGGED_POSITION_COL, LOCATED_PARTITION_COL)
            .foldLeft(copies)((unlocated, name) => unlocated.withColumn(name, when(live, col(name))))
        } else {
          copies
        }
      }.getOrElse(failingOnMultipleMatches(prepared.join(existing, condition, "left_outer"), prepared, existing, keys,
        matchesLiveOnly = false, uncombined)).drop(EXISTING_KEY_COL)
      if (globalIndex) joined else joined.drop(LOCATED_PARTITION_COL)
    }
    (tagged, Some(latestBaseFiles.size))
  }

  /**
   * The `joined` rows of the input rows of `prepared` with the stored rows of `existing` on `keys`, which fail the write
   * where more than one input row of a key matches a stored row, as the `uncombined` rows ask for: a located one, and
   * a live one with `matchesLiveOnly`.
   */
  private def failingOnMultipleMatches(joined: DataFrame,
                                       prepared: DataFrame,
                                       existing: DataFrame,
                                       keys: Seq[Column],
                                       matchesLiveOnly: Boolean,
                                       uncombined: Option[UncombinedRows]): DataFrame = {
    if (uncombined.exists(_.failsOnMultipleMatches)) {
      val located = existing(TAGGED_FILE_ID_COL).isNotNull
      val matches = if (matchesLiveOnly) located && coalesce(existing(LIVE_COL), lit(false)) else located
      MultipleMatchesCheck.of(joined, keys.map(expressionOf(joined, _)), expressionOf(joined, prepared(HoodieRecord.RECORD_KEY_METADATA_FIELD)),
        expressionOf(joined, prepared(INPUT_ORDER_COL)), expressionOf(joined, matches),
        expressionOf(joined, existing(LOCATED_PARTITION_COL)), expressionOf(joined, existing(TAGGED_FILE_ID_COL)))
    } else {
      joined
    }
  }

  /**
   * The stored rows of the latest base files of `partitions` as of the last completed instant, with
   * whether each is live: the rows of a base file whose latest merged file slice has log files as
   * the file group reader merges them, and the rows of any other base file as they are.
   */
  private def storedRowsOfMergedSlices(spark: org.apache.spark.sql.SparkSession,
                                       table: HoodieTable[_, _, _, _],
                                       writeConfig: HoodieWriteConfig,
                                       partitions: Seq[String],
                                       latestBaseFiles: Seq[(String, HoodieBaseFile)],
                                       storedColumns: Seq[StructField],
                                       merged: MergedSliceTagging): Dataset[Row] = {
    val metaClient = table.getMetaClient
    val fsView = table.getHoodieView
    val latestInstant = metaClient.getActiveTimeline.filterCompletedInstants().lastInstant().get().requestedTime()
    val slicesWithLogs = partitions.flatMap(partition => fsView.getLatestMergedFileSlicesBeforeOrOn(partition, latestInstant).iterator().asScala
      .filter(slice => slice.hasLogFiles && slice.getBaseFile.isPresent)
      .map(slice => (partition, slice.getFileId) -> slice)).toMap
    val (merging, asTheyAre) = latestBaseFiles.partition { case (partition, baseFile) =>
      slicesWithLogs.get((partition, baseFile.getFileId)).exists(_.getBaseInstantTime == baseFile.getCommitTime)
    }
    val storedNames = storedColumns.indices.map(STORED_VALUE_COL_PREFIX + _)
    val columns = Seq(EXISTING_KEY_COL, LOCATED_PARTITION_COL, TAGGED_FILE_ID_COL, TAGGED_INSTANT_COL, TAGGED_POSITION_COL) ++ storedNames :+ LIVE_COL
    val baseRows = if (asTheyAre.nonEmpty) {
      Some(keyLocationsFromFileSource(spark, table, writeConfig, asTheyAre, withPositions = true, storedColumns, storedKeys = None)
        .withColumn(LIVE_COL, lit(true)))
    } else {
      None
    }
    val mergedRows = if (merging.nonEmpty) {
      val dataSchema = org.apache.hudi.common.schema.HoodieSchemaUtils.addMetadataFields(HoodieSchema.parse(writeConfig.getWriteSchema))
      val slices = MergedFileSlices(metaClient, merged.readerContextFactory, latestInstant,
        merging.map { case (partition, baseFile) => slicesWithLogs((partition, baseFile.getFileId)) }, dataSchema.toString,
        storedColumns.map(_.name), writeConfig.getBooleanOrDefault(HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS),
        Option(writeConfig.getInternalSchema).filter(_.nonEmpty))
      val scanned = MergedFileSliceScan.scan(spark, slices, columns)
      // The stored values take the types the tagging reads them with from the base files.
      Some(scanned.select(columns.map { name =>
        storedNames.indexOf(name) match {
          case -1 => col(name)
          case index => col(name).cast(storedColumns(index).dataType).as(name)
        }
      }: _*))
    } else {
      None
    }
    (baseRows ++ mergedRows).reduce(_ unionByName _)
  }

  /**
   * The keys of base files and where they are: the record keys are read from the files, and the
   * partition path, file id and instant of each file come with it from the file-system view.
   * The `storedColumns` of each row are read along with its key.
   */
  private def keyLocationsFromFileSource(spark: org.apache.spark.sql.SparkSession,
                                         table: HoodieTable[_, _, _, _],
                                         writeConfig: HoodieWriteConfig,
                                         baseFiles: Seq[(String, HoodieBaseFile)],
                                         withPositions: Boolean,
                                         storedColumns: Seq[StructField],
                                         storedKeys: Option[DataFrame => Column]): Dataset[Row] = {
    val files = baseFiles.map { case (partition, baseFile) =>
      val location: InternalRow = InternalRow(UTF8String.fromString(partition),
        UTF8String.fromString(baseFile.getFileId), UTF8String.fromString(baseFile.getCommitTime))
      (location, fileStatusOf(table, baseFile))
    }
    val fileIndex = new KnownFilesIndex(new Path(table.getMetaClient.getBasePath.toUri), BASE_FILE_LOCATION_SCHEMA, files)
    // Only the columns the tagging needs are read, with their schema given: the other columns of a
    // file need not be ones the file source of every Spark version can infer.
    // Stored columns are read the way a query reads them from a base file, which follows the types
    // the files were written with.
    val (dataSchema, fileFormat) = if (storedKeys.isDefined) {
      // The key generator reads the columns of its fields, which the files hold as the writer schema has them.
      (HoodieInternalRowUtils.getCachedSchema(
        org.apache.hudi.common.schema.HoodieSchemaUtils.removeMetadataFields(HoodieSchema.parse(writeConfig.getSchema))),
        new ParquetFileFormat)
    } else if (storedColumns.isEmpty) {
      (BASE_FILE_KEY_SCHEMA, new ParquetFileFormat)
    } else {
      (StructType(BASE_FILE_KEY_SCHEMA.fields ++ storedColumns.map(_.copy(nullable = true))),
        sparkAdapter.createLegacyHoodieParquetFileFormat(true).get)
    }
    val baseFileRows = spark.baseRelationToDataFrame(HadoopFsRelation(fileIndex, BASE_FILE_LOCATION_SCHEMA,
      dataSchema, None, fileFormat, Map.empty)(spark))
    // The row index is a hidden column of the file source, which not every read exposes.
    val position = if (withPositions && resolves(baseFileRows, "_metadata.row_index")) {
      col("_metadata.row_index")
    } else {
      lit(null).cast(LongType)
    }
    val recordKey = storedKeys.map(keysOf => keysOf(baseFileRows).getField(KeyGeneratorExpression.RECORD_KEY_FIELD))
      .getOrElse(col(HoodieRecord.RECORD_KEY_METADATA_FIELD))
    baseFileRows.select(
      (Seq(recordKey.as(EXISTING_KEY_COL),
        col(LOCATED_PARTITION_COL),
        col(TAGGED_FILE_ID_COL),
        col(TAGGED_INSTANT_COL),
        position.as(TAGGED_POSITION_COL))
        ++ storedColumns.zipWithIndex.map { case (field, index) => col(quoted(field.name)).as(STORED_VALUE_COL_PREFIX + index) }): _*)
  }

  private def fileStatusOf(table: HoodieTable[_, _, _, _], baseFile: HoodieBaseFile): FileStatus = {
    // A base file the view knows by its path alone is looked up.
    val pathInfo = Option(baseFile.getPathInfo)
      .orElse(if (baseFile.getFileSize < 0) Some(table.getStorage.getPathInfo(baseFile.getStoragePath)) else None)
    pathInfo match {
      case Some(info) =>
        new FileStatus(info.getLength, false, 0, info.getBlockSize, info.getModificationTime, new Path(info.getPath.toUri))
      case None =>
        new FileStatus(baseFile.getFileSize, false, 0, 0, 0, new Path(baseFile.getStoragePath.toUri))
    }
  }

  /**
   * The keys of base files and where they are, with the position of each row in its file, read
   * the way the simple index reads them: by the meta column, or by `keyGenerator` where the
   * files do not hold it. Before Spark 3.5 the file source has no row index to take the
   * positions from.
   */
  private def keyLocationsOfBaseFiles(spark: org.apache.spark.sql.SparkSession,
                                      table: HoodieTable[_, _, _, _],
                                      writeConfig: HoodieWriteConfig,
                                      baseFiles: Seq[(String, HoodieBaseFile)],
                                      keyGenerator: HOption[BaseKeyGenerator]): Dataset[Row] = {
    val serTable = table.asInstanceOf[HoodieTable[AnyRef, AnyRef, AnyRef, AnyRef]]
    val parallelism = if (writeConfig.getSimpleIndexParallelism > 0) {
      math.min(baseFiles.size, writeConfig.getSimpleIndexParallelism)
    } else {
      baseFiles.size
    }
    val locationRows = spark.sparkContext.parallelize(baseFiles, parallelism).flatMap { case (partition, baseFile) =>
      val locations = new HoodieKeyLocationFetchHandle[AnyRef, AnyRef, AnyRef, AnyRef](
        writeConfig, serTable, HoodiePair.of(partition, baseFile), keyGenerator).locations()
      new Iterator[Row] {
        override def hasNext: Boolean = {
          val more = locations.hasNext
          if (!more) {
            locations.close()
          }
          more
        }

        override def next(): Row = {
          val keyAndLocation = locations.next()
          val location = keyAndLocation.getRight
          val position: java.lang.Long =
            if (HoodieRecordLocation.isPositionValid(location.getPosition)) location.getPosition else null
          Row(keyAndLocation.getLeft.getRecordKey, keyAndLocation.getLeft.getPartitionPath, location.getFileId,
            location.getInstantTime, position)
        }
      }
    }
    spark.createDataFrame(locationRows, StructType(Seq(
      StructField(EXISTING_KEY_COL, StringType),
      StructField(LOCATED_PARTITION_COL, StringType),
      StructField(TAGGED_FILE_ID_COL, StringType),
      StructField(TAGGED_INSTANT_COL, StringType),
      StructField(TAGGED_POSITION_COL, LongType))))
  }

  /** The routing buckets `routing` gives rows of the schema of the tagged rows. */
  private def rowBuckets(schema: StructType, routing: BucketRouting): RowBuckets = RowBuckets(
    schema.fieldIndex(HoodieRecord.PARTITION_PATH_METADATA_FIELD),
    schema.fieldIndex(HoodieRecord.RECORD_KEY_METADATA_FIELD),
    schema.fieldIndex(TAGGED_FILE_ID_COL),
    (partitionPath, taggedFileId, keyHash, recordKey) => routing.bucket(partitionPath, taggedFileId, keyHash, recordKey),
    // The rows of a bucket index carry the bucket of their key, which their insert takes as its slot.
    if (schema.fieldNames.contains(BUCKET_ID_COL)) Some(schema.fieldIndex(BUCKET_ID_COL)) else None)

  /** The expression of a column over `rows`, bound to the positions of their columns. */
  private def boundTo(rows: DataFrame, column: Column): Expression = rows.select(column).queryExecution.analyzed match {
    case Project(Seq(named), child) =>
      val expression = named match {
        case Alias(aliased, _) => aliased
        case other => other
      }
      BindReferences.bindReference(expression, AttributeSeq(child.output))
    case plan => throw new IllegalStateException(s"A column over the rows to write is not planned as a projection: $plan")
  }

  /**
   * Routes the tagged rows by what they carry alone, in a map stage of its own: a located row by
   * its file group, hashed over [[fileGroupReducers]] (or `reducersOverride`), and an insert by its
   * key across as many reducers as the tagging has partitions. The map tasks count the inserts of
   * each partition and find the file groups located rows go to, which the routing plan is then
   * made from. With `distinctInsertKeys`, the inserts are the distinct keys, which a job of their
   * own counts from the insert reducers. The tagging runs once, in this map stage.
   */
  private def routeByFileGroup(spark: org.apache.spark.sql.SparkSession,
                               taggedPlan: SparkPlan,
                               schema: StructType,
                               operation: WriteOperationType,
                               locatableFileGroups: Option[Int],
                               reducersOverride: Option[Int],
                               distinctInsertKeys: Boolean): FileGroupRouting = {
    val exchange = RoutingExchangeExec(taggedPlan, mapTasks => {
      val insertReducers = math.max(1, mapTasks)
      RowRouting(
        rowBuckets(schema, new BucketRouting(InsertRoutingPlan(Map.empty, insertReducers), colocateUpdatesWithPadding = false)),
        new BucketRangePartitioner(Array.empty, insertReducers, INSERT_BUCKET_PREFIX,
          updateReducers = reducersOverride.getOrElse(fileGroupReducers(locatableFileGroups, mapTasks))))
    }, countsRows = true)
    val stats = withJobDescription(spark, s"hudi dataframe write: routing shuffle map stage by file group ($operation)") {
      exchange.runMapStage()
    }
    val insertRows = exchange.insertsByPartition
    val inserts = if (distinctInsertKeys && insertRows.values.sum > 0) {
      withJobDescription(spark, s"hudi dataframe write: distinct keys of the inserts ($operation)") {
        countDistinctKeys(spark, RoutedRowsExec(Seq(exchange), insertReads(exchange)))
      }
    } else {
      insertRows
    }
    FileGroupRouting(exchange, stats, inserts)
  }

  /**
   * The number of distinct record keys of each partition path among `rows`, whose partitions each
   * hold every row of their keys: each partition counts its keys after a sort of its own.
   */
  private def countDistinctKeys(spark: org.apache.spark.sql.SparkSession, rows: SparkPlan): Map[String, Long] = {
    val sortedKeys = HoodieSqlExecution.withActiveSession(spark) {
      val keys = Seq(HoodieRecord.PARTITION_PATH_METADATA_FIELD, HoodieRecord.RECORD_KEY_METADATA_FIELD)
        .map(name => rows.output.find(_.name == name).get)
      SortExec(keys.map(SortOrder(_, Ascending)), global = false, ProjectExec(keys, rows)).execute()
    }
    sortedKeys.mapPartitions { keys =>
      val counts = scala.collection.mutable.HashMap[String, Long]()
      var previous: InternalRow = null
      keys.foreach { key =>
        if (previous == null || key != previous) {
          val partitionPath = if (key.isNullAt(0)) null else key.getString(0)
          counts(partitionPath) = counts.getOrElse(partitionPath, 0L) + 1
          previous = key.copy()
        }
      }
      Iterator.single(counts.toMap)
    }.collect().toSeq.flatten.groupBy(_._1).map { case (partitionPath, counts) => (partitionPath, counts.map(_._2).sum) }
  }

  /**
   * The write tasks: the slices of the planned shuffle, where the updates of a file group routed
   * by file group join the pinned slice of the bucket they go to, and each other file group they
   * go to gets a task of its own, between the pinned and the insert slices. Above `maxTasks`,
   * tasks are dealt over that many, the pinned ones evenly.
   */
  private def assignWriteTasks(plannedTasks: Seq[Seq[ShuffleRead]],
                               pinned: Array[String],
                               pinnedReducers: Int,
                               located: Option[FileGroupRouting],
                               routing: BucketRouting,
                               maxTasks: Int): Seq[Seq[ShuffleRead]] = {
    val (pinnedTasks, insertTasks) = plannedTasks.partition(_.head.reducerId < pinnedReducers)
    val taskOfPinnedBucket: Map[String, Int] = pinnedTasks.zipWithIndex.collect {
      case (reads, task) if reads.head.reducerId < pinned.length => (pinned(reads.head.reducerId), task)
    }.toMap
    val joining = scala.collection.mutable.Map[Int, Seq[ShuffleRead]]()
    val ownTasks = located.toSeq.flatMap { byFileGroup =>
      byFileGroup.locatedFileGroups.toSeq.sortBy(fileGroup => (fileGroup.getPartitionPath, fileGroup.getFileId)).flatMap { fileGroup =>
        val read = byFileGroup.updateRead(fileGroup)
        taskOfPinnedBucket.get(routing.locatedBucket(fileGroup.getPartitionPath, fileGroup.getFileId)) match {
          case Some(task) =>
            joining(task) = joining.getOrElse(task, Seq.empty) :+ read
            None
          case None => Some(Seq(read))
        }
      }
    }
    val tasks = pinnedTasks.zipWithIndex.map { case (reads, task) => reads ++ joining.getOrElse(task, Seq.empty) } ++
      ownTasks ++ insertTasks
    val dealt = if (tasks.length <= maxTasks) {
      tasks
    } else {
      (0 until maxTasks).map(group => tasks.indices.filter(_ % maxTasks == group).flatMap(tasks))
    }
    if (dealt.isEmpty) Seq(Seq.empty) else dealt
  }

  private def withJobDescription[T](spark: org.apache.spark.sql.SparkSession, description: String)(body: => T): T = {
    spark.sparkContext.setJobDescription(description)
    try {
      body
    } finally {
      spark.sparkContext.setJobDescription(null)
    }
  }

  /**
   * The number of inserts of each partition, the tagged rows without a file group, by one
   * aggregation over their partition paths alone. Where the rows come with the copies of a key,
   * the inserts are the distinct keys.
   */
  private def countInserts(tagged: Dataset[Row], partitioned: Boolean, copies: Boolean = false): Map[String, Long] = {
    val untagged = tagged.filter(col(TAGGED_FILE_ID_COL).isNull)
    val inserts = untagged.select(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD))
    if (copies) {
      val distinctKeys = count_distinct(col(HoodieRecord.RECORD_KEY_METADATA_FIELD))
      if (partitioned) {
        untagged.groupBy(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)).agg(distinctKeys)
          .collect().map(row => (row.getString(0), row.getLong(1))).toMap
      } else {
        Map(BaseKeyGenerator.EMPTY_PARTITION -> untagged.agg(distinctKeys).head().getLong(0))
      }
    } else if (partitioned) {
      inserts.groupBy(col(HoodieRecord.PARTITION_PATH_METADATA_FIELD)).count()
        .collect().map(row => (row.getString(0), row.getLong(1))).toMap
    } else {
      Map(BaseKeyGenerator.EMPTY_PARTITION -> inserts.count())
    }
  }

  /** Whether the last stage of a physical plan reads a source rather than only exchanged rows. */
  private def readsSourceInLastStage(plan: SparkPlan): Boolean = plan match {
    case adaptive: AdaptiveSparkPlanExec => readsSourceInLastStage(adaptive.executedPlan)
    case _: Exchange | _: ReusedExchangeExec | _: QueryStageExec => false
    case leaf if leaf.children.isEmpty => true
    case node => node.children.exists(readsSourceInLastStage)
  }

  /**
   * The routing buckets that each get a reducer of their own, in a stable order: the small file
   * groups the inserts pad and, for a write that routes rows to the file groups they are located
   * in, the bucket every file group of the table takes its updates in.
   */
  private def pinnedBuckets(table: HoodieTable[_, _, _, _],
                            routing: BucketRouting,
                            routesLocatedRows: Boolean): Array[String] = {
    val updates = if (routesLocatedRows) {
      val fsView = table.getHoodieView
      table.getTableMetadata.getAllPartitionPaths.asScala.iterator
        .flatMap(partition => fsView.getLatestFileSlices(partition).iterator().asScala.map(slice => routing.locatedBucket(partition, slice.getFileId)))
        .toSeq
    } else {
      Seq.empty
    }
    (routing.paddingSlots.toSeq ++ updates).distinct.toArray
  }

  /**
   * Calibrates the shuffle-bytes-to-parquet-bytes ratio from recent commit metadata, so bin
   * sizes track this table's actual encoding and compression instead of a fixed guess.
   */
  private def readShuffleSizeRatio(metaClient: HoodieTableMetaClient): Double = {
    val timeline = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
    val ratio = timeline.getReverseOrderedInstants.iterator().asScala.take(5).flatMap { instant =>
      try {
        val metadata = metaClient.getActiveTimeline.readCommitMetadata(instant)
        val shuffleBytes = Option(metadata.getExtraMetadata.get(SHUFFLE_BYTES_METADATA_KEY))
          .map(_.toLong).getOrElse(0L)
        val bytesWritten = metadata.fetchTotalBytesWritten()
        if (shuffleBytes > 0 && bytesWritten > 0) {
          Some(shuffleBytes.toDouble / bytesWritten)
        } else {
          None
        }
      } catch {
        case _: Exception => None
      }
    }.toSeq.headOption.getOrElse(DEFAULT_SHUFFLE_SIZE_RATIO)
    log.info(s"Shuffle-to-parquet size ratio for bin sizing: $ratio")
    ratio
  }
}

object HoodieDataFrameWriter {

  private val PARQUET_REBASE_MODE_IN_WRITE = "spark.sql.parquet.datetimeRebaseModeInWrite"
  private val PARQUET_INT96_REBASE_MODE_IN_WRITE = "spark.sql.parquet.int96RebaseModeInWrite"
  val INSERT_BUCKETS_PER_PARTITION = "hoodie.datasource.write.dataframe.insert.buckets"
  val WRITE_TASKS = "hoodie.datasource.write.dataframe.write.tasks"
  val PROFILER = "hoodie.datasource.write.dataframe.profiler"
  val PROFILER_METADATA = "metadata"
  val PROFILER_SHUFFLE_STATS = "shuffle_stats"
  val SHUFFLE_INSERT_REDUCERS = "hoodie.datasource.write.dataframe.shuffle.insert.reducers"
  val SHUFFLE_BYTES_METADATA_KEY = "hoodie.dataframe.shuffle.bytes"
  private val DEFAULT_SHUFFLE_SIZE_RATIO = 3.0d

  private val KEYS_COL = "_hoodie_keys"
  private val INPUT_ORDER_COL = "_hoodie_input_order"
  private val DELETES_COL = "_hoodie_deletes"
  private val STORED_KEY_COL = "_hoodie_stored_key"
  private val STORED_PARTITION_COL = "_hoodie_stored_partition"
  private val STORED_ORDERING_COL_PREFIX = "_hoodie_stored_ordering_"
  private val STORED_VALUE_COL_PREFIX = "_hoodie_stored_value_"
  private val TAGGED_FILE_ID_COL = "_hoodie_tagged_file_id"
  private val TAGGED_INSTANT_COL = "_hoodie_tagged_instant"
  private val TAGGED_POSITION_COL = "_hoodie_tagged_position"
  private val LOCATED_PARTITION_COL = "_hoodie_located_partition"
  private val EXISTING_KEY_COL = "_hoodie_existing_key"
  private val ROUTING_BUCKET_COL = "_hoodie_routing_bucket"
  private val MERGE_CLAUSE_COL = "_hoodie_merge_clause"
  private val BUCKET_ID_COL = "_hoodie_bucket_id"
  private val LOOKUP_KEY_COL = "_hoodie_lookup_key"
  private val ROW_OP_COL = "_hoodie_row_op"
  private val LIVE_COL = "_hoodie_live"
  private val MOVED_PARTITION_COL = "_hoodie_moved_partition"
  private val MOVED_INSERT_COL = "_hoodie_moved_insert"
  private val FIRST_MOVE_COL = "_hoodie_first_move"
  private val ROW_OP_UPSERT = "U"
  private[dataframe] val ROW_OP_DELETE = "D"
  private[dataframe] val ROW_OP_MOVE_DELETE = "M"
  private val DELETE_MARKER_COL = HoodieRecord.HOODIE_IS_DELETED_FIELD

  /** The columns the write adds to the rows it writes, which an input column of the same name would clash with. */
  private val INTERNAL_COLUMNS = Seq(KEYS_COL, INPUT_ORDER_COL, DELETES_COL, STORED_KEY_COL, STORED_PARTITION_COL,
    TAGGED_FILE_ID_COL, TAGGED_INSTANT_COL, TAGGED_POSITION_COL, LOCATED_PARTITION_COL, EXISTING_KEY_COL, ROUTING_BUCKET_COL,
    MERGE_CLAUSE_COL, BUCKET_ID_COL, LOOKUP_KEY_COL, ROW_OP_COL, LIVE_COL, MOVED_PARTITION_COL, MOVED_INSERT_COL,
    FIRST_MOVE_COL)
  private val INTERNAL_COLUMN_PREFIXES = Seq(STORED_ORDERING_COL_PREFIX, STORED_VALUE_COL_PREFIX)

  private def isInternalColumn(name: String): Boolean = {
    val resolver = SQLConf.get.resolver
    INTERNAL_COLUMNS.exists(resolver(_, name)) ||
      INTERNAL_COLUMN_PREFIXES.exists(prefix => name.length > prefix.length && resolver(prefix, name.substring(0, prefix.length)))
  }
  private val BASE_FILE_KEY_SCHEMA = StructType(Seq(StructField(HoodieRecord.RECORD_KEY_METADATA_FIELD, StringType)))
  private val BASE_FILE_LOCATION_SCHEMA = StructType(Seq(LOCATED_PARTITION_COL, TAGGED_FILE_ID_COL, TAGGED_INSTANT_COL)
    .map(StructField(_, StringType)))
  val UPDATE_BUCKET_PREFIX = "u:"
  val MERGE_BUCKET_PREFIX = "s:"
  val INSERT_BUCKET_PREFIX = "i:"

  /**
   * The routing bucket of the rows located in the file group `fileId` of the partition `partitionPath`, which starts
   * with `prefix`. A file id names a file group only within its partition: under a bucket index the file group of a
   * bucket can have the same file id in every partition.
   */
  private[dataframe] def fileGroupBucket(prefix: String, partitionPath: String, fileId: String): String =
    prefix + fileId + "/" + partitionPath

  /** The file id of the file group whose rows a bucket of [[fileGroupBucket]] holds. A file id holds no "/". */
  private[dataframe] def fileIdOfBucket(bucket: String): String = bucket.substring(2, bucket.indexOf('/'))

  /** The start of the routing buckets of the new files of a partition, which end in their slot. */
  private def insertBucketPrefix(partitionPath: String): String = INSERT_BUCKET_PREFIX + partitionPath + ":"

  private def newFileBucket(partitionPath: String, slot: Int): String = insertBucketPrefix(partitionPath) + "%010d".format(slot)

  private val SUPPORTED_INDEX_TYPES: Set[HoodieIndex.IndexType] = Set(
    HoodieIndex.IndexType.SIMPLE,
    HoodieIndex.IndexType.GLOBAL_SIMPLE,
    HoodieIndex.IndexType.GLOBAL_BLOOM,
    HoodieIndex.IndexType.BLOOM,
    HoodieIndex.IndexType.RECORD_INDEX,
    HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX,
    HoodieIndex.IndexType.RECORD_LEVEL_INDEX,
    HoodieIndex.IndexType.BUCKET)

  private val SUPPORTED_OPERATIONS: Set[WriteOperationType] = Set(
    WriteOperationType.INSERT,
    WriteOperationType.UPSERT,
    WriteOperationType.DELETE,
    WriteOperationType.DELETE_PARTITION,
    WriteOperationType.INSERT_OVERWRITE,
    WriteOperationType.INSERT_OVERWRITE_TABLE)

  /** The operations the write client writes differently in the update-as-delete-insert mode of a merge-on-read table. */
  private val UPDATES_AS_DELETES_AND_INSERTS_OPERATIONS: Set[WriteOperationType] = Set(
    WriteOperationType.INSERT,
    WriteOperationType.UPSERT,
    WriteOperationType.DELETE)

  private val ORDERED_MERGE_REASON =
    "MERGE INTO clauses evaluated in the plan of a write that orders records by neither commit time nor event time"

  /** The merge modes under which the plan of a MERGE INTO decides whether the row a clause gives is written. */
  private val PLAN_ORDERED_MERGE_MODES: Set[RecordMergeMode] =
    Set(RecordMergeMode.COMMIT_TIME_ORDERING, RecordMergeMode.EVENT_TIME_ORDERING)

  /** The indexes under which a MERGE INTO that reads the target records of a merge-on-read table reads its merged file slices. */
  private val MERGED_FILE_SLICE_INDEX_TYPES: Set[HoodieIndex.IndexType] = Set(HoodieIndex.IndexType.SIMPLE, HoodieIndex.IndexType.BLOOM,
    HoodieIndex.IndexType.GLOBAL_SIMPLE, HoodieIndex.IndexType.GLOBAL_BLOOM)

  private val RECORD_INDEX_TYPES: Set[HoodieIndex.IndexType] = Set(
    HoodieIndex.IndexType.RECORD_INDEX,
    HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX,
    HoodieIndex.IndexType.RECORD_LEVEL_INDEX)

  /**
   * The prepared rows, the schema of the data columns they carry after the meta columns, and the
   * partition path of each input row, which reads only the columns the keys come from, and, where
   * the write keeps one copy of each key by its ordering, the order their copies take.
   */
  private case class PreparedRows(rows: DataFrame, dataSchema: StructType, partitionPaths: DataFrame,
                                  combine: Option[CopyOrder] = None)

  /**
   * How the copies of a key are combined: the rows with the same `keys` are copies of a key, and
   * the one that comes first by the `ordering` columns, each descending, is kept.
   */
  private case class CopyOrder(keys: Seq[Column], ordering: Seq[Column])

  /**
   * The rows of a key of a MERGE INTO that the write tags one by one and combines by `order` once their clauses are
   * decided, failing on more than one of them matching a stored record with `failsOnMultipleMatches`, and on more than
   * one of them inserted with `failsOnDuplicateInserts`.
   */
  private case class UncombinedRows(order: CopyOrder, failsOnMultipleMatches: Boolean, failsOnDuplicateInserts: Boolean)

  /**
   * How the tagging reads the merged file slices of a MERGE INTO that reads the target records of a merge-on-read
   * table: through readers of `readerContextFactory`, keeping a key with no live copy where `insertsAtDeletedCopy`, and
   * then with no location where `unlocatesKeysWithoutLiveCopy`.
   */
  private case class MergedSliceTagging(readerContextFactory: ReaderContextFactory[InternalRow],
                                        insertsAtDeletedCopy: Boolean,
                                        unlocatesKeysWithoutLiveCopy: Boolean)

  /** The tagged rows of a write, with what routing and writing them needs. */
  private case class TaggedWrite(spec: DataFrameWriteSpec,
                                 writeConfig: HoodieWriteConfig,
                                 engineContext: HoodieEngineContext,
                                 table: HoodieTable[_, _, _, _],
                                 instantTime: String,
                                 prepared: PreparedRows,
                                 writerSchema: HoodieSchema,
                                 tagged: Dataset[Row],
                                 locatableFileGroups: Option[Int])

  /** A failure of the write tasks, which is raised as its cause. */
  private class WriteTasksFailure(cause: Throwable) extends RuntimeException(cause)

  /** A failure of the write client to start the write, which is raised as its cause. */
  private class WriteStartFailure(cause: Throwable) extends RuntimeException(cause)

  /**
   * How an insert handles duplicate record keys.
   *
   * @param failsOnIncoming whether a record key that more than one row has fails the insert.
   * @param looksUpTable whether the record keys are looked up in the table.
   * @param failsOnExisting whether a key the lookup finds fails the insert; otherwise its row is dropped.
   */
  private case class InsertDuplicateHandling(failsOnIncoming: Boolean, looksUpTable: Boolean, failsOnExisting: Boolean)

  private val NoDuplicateHandling = InsertDuplicateHandling(failsOnIncoming = false, looksUpTable = false, failsOnExisting = false)

  /** The number of reducers rows routed by their file group hash over, in place of [[fileGroupReducers]]. */
  private[dataframe] val FILE_GROUP_REDUCERS = "hoodie.datasource.write.dataframe.file.group.reducers"

  private val MAX_FILE_GROUP_REDUCERS = 1 << 15
  private val MIN_FILE_GROUP_REDUCERS = 1 << 12
  private val FILE_GROUP_REDUCER_CELLS = 1 << 25
  private val REDUCERS_PER_LOCATABLE_FILE_GROUP = 8

  /**
   * The number of reducers rows located in a file group hash over, from the number of file groups
   * they can be located in where the tagging bounds it, and the number of map tasks.
   *
   * The write task of a file group reads its whole reducer, so a file group pays for the rows of
   * the file groups it shares a reducer with: about (touched - 1) / reducers of them. Each reducer
   * costs every map task an 8-byte index entry and a bit of its map status, and the driver sums map
   * output sizes over map tasks x reducers. Eight reducers per locatable file group keep the
   * expected share under 1/8. Map tasks x reducers stays within 2^25: 2^15 reducers (a 256KB index
   * per map task) up to 1,024 map tasks, fewer above that, but at least 2^12.
   */
  private[dataframe] def fileGroupReducers(locatableFileGroups: Option[Int], mapTasks: Int): Int = {
    val withinCost = math.min(MAX_FILE_GROUP_REDUCERS,
      math.max(MIN_FILE_GROUP_REDUCERS, FILE_GROUP_REDUCER_CELLS / math.max(1, mapTasks)))
    locatableFileGroups.map(fileGroups => math.max(1L, REDUCERS_PER_LOCATABLE_FILE_GROUP.toLong * fileGroups))
      .map(bound => math.min(withinCost.toLong, bound).toInt).getOrElse(withinCost)
  }

  /**
   * The routing bucket of a row. Tagged updates pin to their file group. Inserts hash across
   * their partition's slots: the small file groups that take inserts, whose buckets merge, and
   * the new-file buckets. Where the plan sizes the inserts of a partition, an insert goes to the
   * slot the record path's `UpsertPartitioner` picks for its key: by the MD5 hash of the key, the
   * cumulative weights of the slots' records and the same arithmetic and search. With
   * `colocateUpdatesWithPadding`, the tagged updates of a small file group that takes inserts go
   * to its padding bucket too. With `bucketIndexed`, the key hash is the bucket of the
   * key under a bucket index, and an insert goes to the new-file bucket of that slot.
   */
  private class BucketRouting(insertPlan: InsertRoutingPlan,
                              colocateUpdatesWithPadding: Boolean,
                              bucketIndexed: Boolean = false) extends Serializable {
    private val smallFileSlots = insertPlan.smallFileSlotsByPartition

    /** The buckets of the small file groups that take inserts, in a stable order. */
    val paddingSlots: Array[String] = smallFileSlots.values.flatten.toSeq.distinct.toArray

    private val paddingBuckets: Set[String] = if (colocateUpdatesWithPadding) paddingSlots.toSet else Set.empty
    private val paddingPrefix = paddingSlots.headOption.map(_.substring(0, 2)).getOrElse(UPDATE_BUCKET_PREFIX)
    private val newFileBuckets = insertPlan.newFileBuckets
    // Per sized partition, its slots, their cumulative weights and its number of inserts.
    private val sizedSlots: Map[String, (Array[String], Array[Double], Long)] = insertPlan.sizedPartitions.map { case (partition, sized) =>
      val newFileSlots = (0 until sized.newFileBuckets).map(newFileBucket(partition, _))
      val weights = (sized.paddingRecords ++ sized.newFileRecords).map(records => (1.0 * records) / sized.inserts)
      (partition, (smallFileSlots.getOrElse(partition, Array.empty[String]) ++ newFileSlots,
        weights.scanLeft(0.0)(_ + _).tail, math.max(1L, sized.inserts)))
    }

    /** The bucket of the rows located in a file group. */
    def locatedBucket(partitionPath: String, fileId: String): String = {
      val paddingBucket = fileGroupBucket(paddingPrefix, partitionPath, fileId)
      if (paddingBuckets.contains(paddingBucket)) paddingBucket else fileGroupBucket(UPDATE_BUCKET_PREFIX, partitionPath, fileId)
    }

    def bucket(partitionPath: String, taggedFileId: String, keyHash: Int, recordKey: UTF8String): String = {
      if (taggedFileId != null) {
        locatedBucket(partitionPath, taggedFileId)
      } else if (bucketIndexed) {
        newFileBucket(partitionPath, keyHash)
      } else {
        sizedSlots.get(partitionPath) match {
          case Some((slots, cumulativeWeights, inserts)) =>
            val hash = NumericUtils.getMessageDigestHash("MD5", recordKey.toString)
            val index = java.util.Arrays.binarySearch(cumulativeWeights, 1.0 * java.lang.Math.floorMod(hash, inserts) / inserts)
            val slot = if (index >= 0) index else -index - 1
            slots(if (slot < slots.length) slot else 0)
          case None =>
            // Padding-first: without the number of inserts there is no record budget per small
            // file group, so a partition's inserts fill its small file groups before any new one opens.
            val padding = smallFileSlots.getOrElse(partitionPath, Array.empty[String])
            val totalSlots = if (padding.nonEmpty) padding.length else newFileBuckets
            val slot = ((keyHash % totalSlots) + totalSlots) % totalSlots
            if (padding.nonEmpty) padding(slot) else newFileBucket(partitionPath, slot)
        }
      }
    }
  }

  /** The slices of a routing by file group that hold its inserts, one per insert reducer. */
  private def insertReads(exchange: RoutingExchangeExec): Seq[Seq[ShuffleRead]] = {
    val partitioner = exchange.routing.partitioner
    (partitioner.pinnedReducers until partitioner.numPartitions).map(reducer => Seq(ShuffleRead(0, reducer, 0, exchange.mapTasks)))
  }

  /**
   * The tagged rows routed by what they carry alone: the exchange, whose map tasks found the file
   * groups located rows go to, its map output statistics, and the inserts of each partition.
   */
  private case class FileGroupRouting(exchange: RoutingExchangeExec,
                                      stats: Option[MapStageStats],
                                      insertsByPartition: Map[String, Long]) {
    private val partitioner = exchange.routing.partitioner
    private val mapTasks = exchange.mapTasks
    val locatedFileGroups: Set[HoodieFileGroupId] = exchange.locatedFileGroups

    private def reducerOf(fileGroup: HoodieFileGroupId): Int =
      partitioner.getPartition(fileGroupBucket(UPDATE_BUCKET_PREFIX, fileGroup.getPartitionPath, fileGroup.getFileId))

    private val sharedReducers: Set[Int] =
      locatedFileGroups.groupBy(reducerOf).collect { case (reducer, fileGroups) if fileGroups.size > 1 => reducer }.toSet

    /** The slice of the exchange that holds the rows located in a file group. */
    def updateRead(fileGroup: HoodieFileGroupId): ShuffleRead = {
      val reducer = reducerOf(fileGroup)
      ShuffleRead(0, reducer, 0, mapTasks, if (sharedReducers.contains(reducer)) Some(Set(fileGroup)) else None)
    }

    /** The inserts, one partition per insert reducer, unless there are none. */
    def inserts: Option[SparkPlan] = {
      if (insertsByPartition.values.sum == 0) {
        None
      } else {
        Some(RoutedRowsExec(Seq(exchange), insertReads(exchange)))
      }
    }
  }

  private val writeCounts = new ConcurrentHashMap[String, AtomicLong]()
  private val mergeClauseWriteCounts = new ConcurrentHashMap[String, AtomicLong]()
  private val payloadWriteCounts = new ConcurrentHashMap[String, AtomicLong]()
  private val avroRecordTaskCounts = new ConcurrentHashMap[String, AtomicLong]()

  private def increment(counts: ConcurrentHashMap[String, AtomicLong], basePath: String): Unit =
    counts.computeIfAbsent(new StoragePath(basePath).toUri.getPath, (_: String) => new AtomicLong()).incrementAndGet()

  private def counted(counts: ConcurrentHashMap[String, AtomicLong], basePath: String): Long =
    Option(counts.get(new StoragePath(basePath).toUri.getPath)).map(_.get()).getOrElse(0L)

  private def countWrite(basePath: String): Unit = increment(writeCounts, basePath)

  /** Number of writes this JVM ran on the DataFrame write path to the table at `basePath`. */
  def writeCount(basePath: String): Long = counted(writeCounts, basePath)

  /** Number of those writes that evaluated the clauses of a MERGE INTO on their rows. */
  def mergeClauseWriteCount(basePath: String): Long = counted(mergeClauseWriteCounts, basePath)

  /** Number of those writes whose records merge through a payload class with behavior of its own. */
  def payloadWriteCount(basePath: String): Long = counted(payloadWriteCounts, basePath)

  private[dataframe] def countAvroRecordTask(basePath: String): Unit = increment(avroRecordTaskCounts, basePath)

  /** Number of write tasks this JVM ran for those writes that built Avro records for the write handles. */
  def avroRecordTaskCount(basePath: String): Long = counted(avroRecordTaskCounts, basePath)

  private def quoted(name: String): String = "`" + name.replace("`", "``") + "`"
}
