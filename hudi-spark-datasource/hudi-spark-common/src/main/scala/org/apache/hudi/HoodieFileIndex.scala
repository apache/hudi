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

import org.apache.hudi.DataSourceWriteOptions.{PARTITIONPATH_FIELD, RECORDKEY_FIELD}
import org.apache.hudi.HoodieFileIndex.{collectReferencedColumns, convertFilterForTimestampKeyGenerator, getConfigProperties, DataSkippingFailureMode}
import org.apache.hudi.HoodieSparkConfUtils.getConfigValue
import org.apache.hudi.common.config.{HoodieConfig, HoodieMetadataConfig, TypedProperties}
import org.apache.hudi.common.config.TimestampKeyGeneratorConfig.{TIMESTAMP_INPUT_DATE_FORMAT, TIMESTAMP_OUTPUT_DATE_FORMAT}
import org.apache.hudi.common.model.{FileSlice, HoodieBaseFile, HoodieLogFile}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.util.{ConfigUtils, StringUtils}
import org.apache.hudi.config.HoodieIndexConfig
import org.apache.hudi.core.read.BaseHoodieTableFileIndex
import org.apache.hudi.core.read.BaseHoodieTableFileIndex.PartitionPath
import org.apache.hudi.exception.HoodieException
import org.apache.hudi.index.HoodieIndex.IndexType
import org.apache.hudi.index.bucket.partition.PartitionBucketIndexUtils
import org.apache.hudi.keygen.{TimestampBasedAvroKeyGenerator, TimestampBasedKeyGenerator}
import org.apache.hudi.storage.{StoragePath, StoragePathInfo}
import org.apache.hudi.util.JFunction

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.catalog.HoodieCatalogTable
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, GetStructField, Literal}
import org.apache.spark.sql.execution.datasources.{FileIndex, FileStatusCache, NoopCache, PartitionDirectory}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import javax.annotation.concurrent.NotThreadSafe

import java.text.SimpleDateFormat
import java.util.stream.Collectors

import scala.collection.JavaConverters._
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/**
 * A file index which support partition prune for hoodie snapshot and read-optimized query.
 *
 * Main steps to get the file list for query:
 * 1、Load all files and partition values from the table path.
 * 2、Do the partition prune by the partition filter condition.
 *
 * There are 3 cases for this:
 * 1、If the partition columns size is equal to the actually partition path level, we
 * read it as partitioned table.(e.g partition column is "dt", the partition path is "2021-03-10")
 *
 * 2、If the partition columns size is not equal to the partition path level, but the partition
 * column size is "1" (e.g. partition column is "dt", but the partition path is "2021/03/10"
 * who's directory level is 3).We can still read it as a partitioned table. We will mapping the
 * partition path (e.g. 2021/03/10) to the only partition column (e.g. "dt").
 *
 * 3、Else the partition columns size is not equal to the partition directory level and the
 * size is great than "1" (e.g. partition column is "dt,hh", the partition path is "2021/03/10/12")
 * , we read it as a Non-Partitioned table because we cannot know how to mapping the partition
 * path with the partition columns in this case.
 *
 * When flag `shouldUseStringTypeForTimestampPartitionKeyType` is set to true, the schema type for timestamp partition columns
 * in custom key generator is set as STRING instead of the base schema type for that field. This makes sure that with
 * output partition format as DD/MM/YYYY, there are no incompatible schema errors while reading the table.
 * Further the partition values are also updated to string. For example if output partition format is YYYY,
 * it can be represented as integer if the base schema type is integer. But since we are upgrading the schema
 * to STRING for all output formats, we need to update the partition values to STRING format as well to avoid
 * errors.
 *
 * TODO rename to HoodieSparkSqlFileIndex
 */
@NotThreadSafe
case class HoodieFileIndex(spark: SparkSession,
                           metaClient: HoodieTableMetaClient,
                           schemaSpec: Option[StructType],
                           options: Map[String, String],
                           @transient fileStatusCache: FileStatusCache = NoopCache,
                           includeLogFiles: Boolean = false,
                           shouldEmbedFileSlices: Boolean = false)
  extends SparkHoodieTableFileIndex(
    spark = spark,
    metaClient = metaClient,
    schemaSpec = schemaSpec,
    configProperties = getConfigProperties(spark, options, metaClient.getTableConfig),
    queryPaths = HoodieFileIndex.getQueryPaths(options),
    specifiedQueryInstant = options.get(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key).map(HoodieSqlCommonUtils.formatQueryInstant),
    fileStatusCache = fileStatusCache,
    startCompletionTime = options.get(DataSourceReadOptions.START_COMMIT.key),
    endCompletionTime = options.get(DataSourceReadOptions.END_COMMIT.key)) with FileIndex {

  /**
   * Equality deliberately excludes [[fileStatusCache]].
   *
   * It is a per-call handle: FileStatusCache.getOrCreate(session) returns a fresh
   * SharedInMemoryCache view on every invocation, and the class has no equals, so it compares by
   * identity. Being a case-class parameter it would otherwise land in the generated equals
   * (@transient affects serialization, not equality), and two indexes over the same table would
   * never compare equal. Spark's CacheManager matches by plan, so that left recacheByPlan unable
   * to find an existing entry after a refresh: the old materialised dataset was stranded rather
   * than replaced, and spark.catalog.isCached reported false.
   *
   * The cache an index happens to hold is a performance detail, not part of the table's identity.
   */
  override def equals(other: Any): Boolean = other match {
    // Exact-class matching, not canEqual: HoodieIncrementalFileIndex and HoodieCDCFileIndex
    // extend this class without being case classes, so they inherit canEqual's isInstanceOf
    // check. Under that check a CDC or incremental index would compare equal to a plain
    // snapshot index over the same table, and their distinguishing state (rangeType,
    // mergeOnReadIncrementalRelation) is not compared here. HoodieTableMetaClient.equals
    // takes the same approach for the same reason.
    case that: HoodieFileIndex if that.getClass == this.getClass =>
        spark == that.spark &&
        metaClient == that.metaClient &&
        schemaSpec == that.schemaSpec &&
        options == that.options &&
        includeLogFiles == that.includeLogFiles &&
        shouldEmbedFileSlices == that.shouldEmbedFileSlices
    case _ => false
  }

  override def hashCode(): Int =
    Seq(getClass, spark, metaClient, schemaSpec, options, includeLogFiles, shouldEmbedFileSlices)
      .map(x => if (x == null) 0 else x.hashCode())
      .foldLeft(1)((acc, h) => 31 * acc + h)

  @transient protected var hasPushedDownPartitionPredicates: Boolean = false

  @transient private lazy val hoodieConfig =
    new HoodieConfig(TypedProperties.fromMap(options.filter(_._2 != null).asJava))

  /** True when any partition column is a nested field path (e.g. "nested_record.level"). */
  private val hasNestedPartitionColumns: Boolean =
    getPartitionColumns.exists(_.contains("."))

  /**
   * NOTE: [[indicesSupport]] is a transient state, since it's only relevant while logical plan
   * is handled by the Spark's driver
   * The order of elements is important as in this order indices will be applied
   * during `lookupCandidateFilesInMetadataTable`
   */
  @transient private lazy val indicesSupport: List[SparkBaseIndexSupport] = List(
    RecordLevelIndexSupport.create(spark, metadataConfig, metaClient),
    if (PartitionBucketIndexUtils.isPartitionSimpleBucketIndex(metaClient.getStorageConf, metaClient.getBasePath.toString)) {
      new PartitionBucketIndexSupport(spark, metadataConfig, metaClient,
        options.get(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key).map(HoodieSqlCommonUtils.formatQueryInstant))
    } else {
      new BucketIndexSupport(spark, metadataConfig, metaClient)
    },
    new SecondaryIndexSupport(spark, metadataConfig, metaClient),
    new ExpressionIndexSupport(spark, schema, metadataConfig, metaClient),
    new BloomFiltersIndexSupport(spark, metadataConfig, metaClient),
    new ColumnStatsIndexSupport(spark, schema, rawHoodieSchema, metadataConfig, metaClient,
      resolveColumnsById = HoodieBaseRelation.isSchemaEvolutionEnabledOnRead(options, spark),
      queryInstant = options.get(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key).map(HoodieSqlCommonUtils.formatQueryInstant))
  )

  private val enableHoodieExtension = spark.sessionState.conf.getConfString("spark.sql.extensions", "")
    .split(",")
    .map(_.trim)
    .contains("org.apache.spark.sql.hudi.HoodieSparkSessionExtension")

  override def rootPaths: Seq[Path] = getQueryPaths.asScala.map(e => new Path(e.toUri)).toSeq

  /**
   * Returns the FileStatus for all the base files (excluding log files). This should be used only for
   * cases where Spark directly fetches the list of files via HoodieFileIndex or for read optimized query logic
   * implemented internally within Hudi like HoodieBootstrapRelation. This helps avoid the use of path filter
   * to filter out log files within Spark.
   *
   * @return List of FileStatus for base files
   */
  def allBaseFiles: Seq[StoragePathInfo] = {
    getAllInputFileSlices.values.asScala.flatMap(_.asScala)
      .map(fs => fs.getBaseFile.orElse(null))
      .filter(_ != null)
      .map(_.getPathInfo)
      .toSeq
  }

  /**
   * Returns the FileStatus for all the base files and log files.
   *
   * @return List of FileStatus for base files and log files
   */
  private def allBaseFilesAndLogFiles: Seq[StoragePathInfo] = {
    getAllInputFileSlices.values.asScala.flatMap(_.asScala)
      .flatMap(fs => {
        val baseFileStatusOpt = getBaseFileInfo(Option.apply(fs.getBaseFile.orElse(null)))
        val logFilesStatus = fs.getLogFiles.map[StoragePathInfo](JFunction.toJavaFunction[HoodieLogFile, StoragePathInfo](lf => lf.getPathInfo))
        val files = logFilesStatus.collect(Collectors.toList[StoragePathInfo]).asScala
        baseFileStatusOpt.foreach(f => files.append(f))
        files
      }).toSeq
  }

  /**
   * Invoked by Spark to fetch list of latest base files per partition.
   *
   * For regular partition columns, Spark passes correct `partitionFilters` directly.
   *
   * For nested partition columns (e.g. `nested_record.level`), Spark cannot match
   * [[GetStructField]] expressions against the flat dot-path partition schema and passes
   * `partitionFilters = []`. The nested predicates land in `dataFilters` instead.
   * We re-extract them via [[extractNestedPartitionFilters]].
   *
   * Example: `SELECT * FROM t WHERE nested_record.level = 'INFO' AND int_field > 0`
   *  - Spark passes: `partitionFilters = []`, `dataFilters = [nested_record.level = 'INFO', int_field > 0]`
   *  - We extract: `effectivePartitionFilters = [nested_record.level = 'INFO']`
   *
   * This is stateless — safe under AQE re-planning, subqueries, and FileIndex reuse.
   *
   * Known limitation: for mixed flat+nested partitions (e.g. `["country", "nested_record.level"]`),
   * if Spark passes `partitionFilters = [country = 'US']`, we skip extraction and the nested
   * filter is not used for partition pruning. A future fix could merge extracted nested filters
   * with the provided `partitionFilters`.
   */
  override def listFiles(partitionFilters: Seq[Expression], dataFilters: Seq[Expression]): Seq[PartitionDirectory] = {
    val effectivePartitionFilters = if (partitionFilters.isEmpty && hasNestedPartitionColumns) {
      extractNestedPartitionFilters(dataFilters)
    } else {
      partitionFilters
    }

    val slices = filterFileSlices(dataFilters, effectivePartitionFilters).map {
      case (partitionOpt, fileSlices) =>
        (InternalRow.fromSeq(partitionOpt.get.getValues), fileSlices.filter(!_.isEmpty))
    }
    prepareFileSlices(slices)
  }

  /** Delegates to companion object with this table's partition columns. */
  private def extractNestedPartitionFilters(dataFilters: Seq[Expression]): Seq[Expression] = {
    HoodieFileIndex.extractNestedPartitionFilters(dataFilters, getPartitionColumns.toSet)
  }

  protected def prepareFileSlices(slices: Seq[(InternalRow, Seq[FileSlice])]): Seq[PartitionDirectory] = {
    hasPushedDownPartitionPredicates = true

    val prunedPartitionsAndFilteredFileSlices = slices.filter(_._2.nonEmpty).flatMap {
      case (partitionValues, fileSlices) =>
        if (shouldEmbedFileSlices) {
          PartitionDirectoryConverter.convertFileSlicesToPartitionDirectories(
            partitionValues,
            fileSlices,
            hoodieConfig)
        } else {
          val allCandidateFiles = fileSlices.flatMap { fileSlice =>
            val baseFileStatusOpt = getBaseFileInfo(Option.apply(fileSlice.getBaseFile.orElse(null)))
            val logPathInfoStream = fileSlice.getLogFiles.map[StoragePathInfo](JFunction.toJavaFunction[HoodieLogFile, StoragePathInfo](lf => lf.getPathInfo))
            val files = logPathInfoStream.collect(Collectors.toList[StoragePathInfo]).asScala
            baseFileStatusOpt.foreach(f => files.append(f))
            files.map(fileInfo => new FileStatus(fileInfo.getLength, fileInfo.isDirectory, 0, fileInfo.getBlockSize,
              fileInfo.getModificationTime, new Path(fileInfo.getPath.toUri)))
          }
          Seq(sparkAdapter.getSparkPartitionedFileUtils.newPartitionDirectory(partitionValues, allCandidateFiles))
        }
    }

    if (shouldReadAsPartitionedTable()) {
      prunedPartitionsAndFilteredFileSlices
    } else if (shouldEmbedFileSlices) {
      assert(partitionSchema.isEmpty)
      prunedPartitionsAndFilteredFileSlices
    } else {
      Seq(PartitionDirectory(InternalRow.empty, prunedPartitionsAndFilteredFileSlices.flatMap(_.files)))
    }
  }

  /**
   * Prunes partitions by `partitionFilters`, then optionally applies data skipping via metadata
   * table indices (column stats, record-level index, etc.) to filter file slices.
   *
   * @param dataFilters          data column filters (used for data skipping)
   * @param partitionFilters     partition column filters (used for partition pruning)
   * @param isPartitionPruneOnly when true, skip data skipping. Used by [[HoodiePruneFileSourcePartitions]]
   *                             during planning (data skipping runs later in [[listFiles]]).
   */
  def filterFileSlices(dataFilters: Seq[Expression], partitionFilters: Seq[Expression],
                       isPartitionPruneOnly: Boolean = false)
  : Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])] = {
    // NOTE: Index stats are byte-ordered and index keys are the values' bytes, so a filter over a string of a
    //       non-binary collation can not use any index. Spark still applies it to the rows read
    val indexableDataFilters = dataFilters.filterNot(hasNonBinaryCollation)

    val (isPruned, prunedPartitionsAndFileSlices) =
      prunePartitionsAndGetFileSlices(indexableDataFilters, partitionFilters)
    hasPushedDownPartitionPredicates = true

    // Skip data skipping when: no file slices, no data filters, or partition-prune-only mode
    // (planning phase — data skipping runs later during execution).
    if (prunedPartitionsAndFileSlices.isEmpty || indexableDataFilters.isEmpty || isPartitionPruneOnly) {
      prunedPartitionsAndFileSlices
    } else {
      // Look up candidate files names in the col-stats or record level index, if all of the following conditions are true
      //    - Data-skipping is enabled
      //    - Col-Stats Index is present
      //    - Record-level Index is present
      //    - List of predicates (filters) is present
      val candidateFilesNamesOpt: Option[Set[String]] =
        lookupCandidateFilesInMetadataTable(indexableDataFilters, prunedPartitionsAndFileSlices, isPruned) match {
        case Success(opt) => opt
        case Failure(e) =>
          logError("Failed to lookup candidate files in File Index", e)

          DataSkippingFailureMode.fromConf(spark, e) match {
            case DataSkippingFailureMode.Fallback => Option.empty
            case DataSkippingFailureMode.Strict => throw new HoodieException(e);
          }
      }

      logDebug(s"Overlapping candidate files from Column Stats or Record Level Index: ${candidateFilesNamesOpt.getOrElse(Set.empty)}")

      var totalFileSliceSize = 0
      var candidateFileSliceSize = 0

      val prunedPartitionsAndFilteredFileSlices = prunedPartitionsAndFileSlices.map {
        case (partitionOpt, fileSlices) =>
          // Filter in candidate files based on the col-stats or record level index lookup
          val candidateFileSlices: Seq[FileSlice] =
            fileSlices.filter(fs => candidateFilesNamesOpt.forall(isCandidateFileSlice(fs, _)))

          totalFileSliceSize += fileSlices.size
          candidateFileSliceSize += candidateFileSlices.size
          (partitionOpt, candidateFileSlices)
      }

      val skippingRatio =
        if (!areAllFileSlicesCached) -1
        else if (getAllFiles().nonEmpty && totalFileSliceSize > 0)
          (totalFileSliceSize - candidateFileSliceSize) / totalFileSliceSize.toDouble
        else 0

      logInfo(s"Total file slices: $totalFileSliceSize; " +
        s"candidate file slices after data skipping: $candidateFileSliceSize; " +
        s"skipping percentage $skippingRatio")

      prunedPartitionsAndFilteredFileSlices
    }
  }

  /**
   * Prunes table partitions to list if possible.
   *
   * @param dataFilters      filters based on data columns
   * @param partitionFilters filters based on partition columns
   * @return a pair of elements, with the first element indicating whether the partition pruning
   *         is applied, and the second element as a list of partition paths and file slices
   */
  def prunePartitionsAndGetFileSlices(dataFilters: Seq[Expression],
                                      partitionFilters: Seq[Expression]):
  (Boolean, Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])]) = {
    val isPartitionedTable = getPartitionColumns.length > 0
    lazy val partitionStatsIndexSupport = new PartitionStatsIndexSupport(spark, schema, rawHoodieSchema, metadataConfig, metaClient)
    val prunedPartitionsTuple: (Boolean, Seq[PartitionPath]) =
      if (isPartitionedTable && partitionFilters.nonEmpty) {
        // For partitioned table and partition filters, prune the partitions by the partition filters
        if (shouldEmbedFileSlices) {
          (true, listMatchingPartitionPaths(convertFilterForTimestampKeyGenerator(metaClient, partitionFilters)))
        } else {
          (true, listMatchingPartitionPaths(partitionFilters))
        }
      } else if (isPartitionedTable && isDataSkippingEnabled && partitionStatsIndexSupport.supportsQueryType(options)) {
        // Both PARTITION_STATS and the expression index fallback use latest-snapshot partition statistics.
        val prunedPartitionPaths = pruneWithFailureMode("partition stats") {
          partitionStatsIndexSupport.prunePartitions(this, dataFilters)
        }
        if (prunedPartitionPaths.nonEmpty) {
          try {
            (true, prunedPartitionPaths.get.map(e => convertToPartitionPath(e)).toSeq)
          } catch {
            // If the partition values cannot be parsed by [[convertToPartitionPath]],
            // fall back to listing all partitions
            case _: HoodieException => (false, listMatchingPartitionPaths(Seq.empty))
          }
        } else if (isExpressionIndexEnabled) {
          val expressionIndexSupport = getExpressionIndexSupport
          lazy val filterReferencedColumns = collectReferencedColumns(spark, dataFilters, schema)
          val exprIndexPrunedPartitionsOpt = pruneWithFailureMode("expression") {
            expressionIndexSupport.prunePartitions(this, dataFilters, filterReferencedColumns)
          }
          if (exprIndexPrunedPartitionsOpt.nonEmpty) {
            (true, exprIndexPrunedPartitionsOpt.get.map(e => convertToPartitionPath(e)).toSeq)
          } else {
            // Cannot use expression index for pruning partitions,
            // fall back to listing all partitions
            (false, listMatchingPartitionPaths(Seq.empty))
          }
        } else {
          // Both partition stats pruning and expression index pruning was not helpful
          // Falling back to listing all partitions
          (false, listMatchingPartitionPaths(Seq.empty))
        }
      } else {
        // Listing all partitions for non-partitioned table,
        // or partitioned table without partition filter or data skipping or PARTITION_STATS index
        (false, listMatchingPartitionPaths(Seq.empty))
      }

    (prunedPartitionsTuple._1, getInputFileSlices(prunedPartitionsTuple._2: _*).asScala.map(
      { case (partition, fileSlices) =>
        (Option.apply(partition), fileSlices.asScala.map(f => f.withLogFiles(includeLogFiles)).toSeq) }).toSeq)
  }

  /**
   * Applies [[DataSkippingFailureMode]] to partition pruning, as [[SparkBaseIndexSupport.computeCandidateIsStrict]]
   * does to file pruning: on a failure, no pruning (all partitions are listed) in fallback mode, and the
   * error in strict mode
   */
  private def pruneWithFailureMode(indexName: String)(prune: => Option[Set[String]]): Option[Set[String]] = {
    try {
      prune
    } catch {
      case NonFatal(e) =>
        DataSkippingFailureMode.fromConf(spark, e) match {
          case DataSkippingFailureMode.Fallback =>
            // NOTE: Partitions are pruned at planning and again when listing files, so the stack trace is
            //       logged at debug level only
            logWarning(s"Failed to prune partitions with the $indexName index, listing all partitions: $e")
            logDebug(s"Failed to prune partitions with the $indexName index", e)
            Option.empty
          case DataSkippingFailureMode.Strict => throw e
        }
    }
  }

  private def getExpressionIndexSupport: ExpressionIndexSupport = {
    indicesSupport.find(indexSupport => indexSupport.isInstanceOf[ExpressionIndexSupport]).get.asInstanceOf[ExpressionIndexSupport]
  }

  /**
   * In the fast bootstrap read code path, it gets the path info for the bootstrap base file instead of
   * skeleton file. Returns path info for the base file if available.
   */
  protected def getBaseFileInfo(baseFileOpt: Option[HoodieBaseFile]): Option[StoragePathInfo] = {
    baseFileOpt.map(baseFile => {
      if (shouldFastBootstrap) {
        if (baseFile.getBootstrapBaseFile.isPresent) {
          baseFile.getBootstrapBaseFile.get().getPathInfo
        } else {
          baseFile.getPathInfo
        }
      } else {
        baseFile.getPathInfo
      }
    })
  }

  /**
   * Computes pruned list of candidate base-files' names based on provided list of {@link dataFilters}
   * conditions, by leveraging Metadata Table's Record Level Index and Column Statistics index (hereon referred as
   * ColStats for brevity) bearing "min", "max", "num_nulls" statistics for all columns.
   *
   * NOTE: This method has to return complete set of candidate files, since only provided candidates will
   * ultimately be scanned as part of query execution. Hence, this method has to maintain the
   * invariant of conservatively including every base-file and log file's name, that is NOT referenced in its index.
   *
   * @param queryFilters list of original data filters passed down from querying engine
   * @return list of pruned (data-skipped) candidate base-files and log files' names
   */
  // scalastyle:off return
  private def lookupCandidateFilesInMetadataTable(queryFilters: Seq[Expression],
                                                  prunedPartitionsAndFileSlices: Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])],
                                                  shouldPushDownFilesFilter: Boolean): Try[Option[Set[String]]] = Try {
    // NOTE: For column stats, Data Skipping is only effective when it references columns that are indexed w/in
    //       the Column Stats Index (CSI). Following cases could not be effectively handled by Data Skipping:
    //          - Expressions on top-level column's fields (ie, for ex filters like "struct.field > 0", since
    //          CSI only contains stats for top-level columns, in this case for "struct")
    //          - Any expression not directly referencing top-level column (for ex, sub-queries, since there's
    //          nothing CSI in particular could be applied for)
    //       For record index, Data Skipping is only effective when one of the query filter is of type EqualTo
    //       or IN query on simple record keys. In such a case the record index is used to filter the file slices
    //       and candidate files are obtained from these file slices.

    lazy val queryReferencedColumns = collectReferencedColumns(spark, queryFilters, schema)
    if (isDataSkippingEnabled) {
      for(indexSupport: SparkBaseIndexSupport <- indicesSupport) {
        if (indexSupport.isIndexAvailable && indexSupport.supportsQueryType(options)) {
          val prunedFileNames = indexSupport.computeCandidateIsStrict(spark, this, queryFilters, queryReferencedColumns,
            prunedPartitionsAndFileSlices, shouldPushDownFilesFilter)
          // The lookup ends at the first index that answers. An answer that keeps every file slice prunes nothing, so
          // it is passed over: the indexes after this one, for ex column stats on the other conjuncts, still get to prune
          if (prunedFileNames.exists(!keepsEveryFileSlice(_, prunedPartitionsAndFileSlices))) {
            return Try(prunedFileNames)
          }
        }
      }
    }
    validateConfig()
    Option.empty
  }

  /**
   * A file slice is kept when any of its files is a candidate. In other words, it is filtered out when none of its
   * files, base file or log file, is a candidate: a slice whose log file is dropped but whose base file is kept is not
   * pruned.
   */
  private def isCandidateFileSlice(fileSlice: FileSlice, candidateFileNames: Set[String]): Boolean = {
    val baseFileName = getBaseFileInfo(Option.apply(fileSlice.getBaseFile.orElse(null))).map(_.getPath.getName)
    baseFileName.exists(candidateFileNames.contains) ||
      fileSlice.getLogFiles.iterator().asScala.exists(logFile => candidateFileNames.contains(logFile.getPath.getName))
  }

  /** Whether the candidate files keep every file slice, that is whether they prune nothing. */
  private def keepsEveryFileSlice(candidateFileNames: Set[String],
                                  prunedPartitionsAndFileSlices: Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])]): Boolean =
    prunedPartitionsAndFileSlices.forall { case (_, fileSlices) =>
      fileSlices.forall(fileSlice => fileSlice.isEmpty || isCandidateFileSlice(fileSlice, candidateFileNames))
    }

  override def refresh(): Unit = {
    super.refresh()
    indicesSupport.foreach(idx => idx.invalidateCaches())
    hasPushedDownPartitionPredicates = false
  }

  private def getAllFiles(): Seq[StoragePathInfo] = {
    if (includeLogFiles) allBaseFilesAndLogFiles else allBaseFiles
  }

  override def inputFiles: Array[String] =
    getAllFiles().map(_.getPath.toString).toArray

  override def sizeInBytes: Long = {
    val size = getTotalCachedFilesSize
    if (size == 0 && !enableHoodieExtension) {
      // Avoid always broadcast the hudi table if not enable HoodieExtension
      logWarning("Note: Please add 'org.apache.spark.sql.hudi.HoodieSparkSessionExtension' to the Spark SQL configuration property " +
        "'spark.sql.extensions'.\n Multiple extensions can be set using a comma-separated list.")
      Long.MaxValue
    } else {
      size
    }
  }

  def hasPredicatesPushedDown: Boolean =
    hasPushedDownPartitionPredicates

  private def isDataSkippingEnabled: Boolean = getConfigValue(options, spark.sessionState.conf,
    DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, DataSourceReadOptions.ENABLE_DATA_SKIPPING.defaultValue.toString).toBoolean

  private def isMetadataTableEnabled: Boolean = metadataConfig.isEnabled()

  private def isColumnStatsIndexEnabled: Boolean = metadataConfig.isColumnStatsIndexEnabled

  private def isRecordIndexEnabled: Boolean = indicesSupport.exists(idx =>
    idx.getIndexName == RecordLevelIndexSupport.INDEX_NAME && idx.isIndexAvailable)

  private def isExpressionIndexEnabled: Boolean = indicesSupport.exists(idx =>
    idx.getIndexName == ExpressionIndexSupport.INDEX_NAME && idx.isIndexAvailable)

  private def isBucketIndexEnabled: Boolean = indicesSupport.exists(idx =>
    idx.getIndexName == BucketIndexSupport.INDEX_NAME && idx.isIndexAvailable)

  private def isPartitionStatsIndexEnabled: Boolean = indicesSupport.exists(idx =>
    idx.getIndexName == PartitionStatsIndexSupport.INDEX_NAME && idx.isIndexAvailable)

  private def isBloomFiltersIndexEnabled: Boolean = indicesSupport.exists(idx =>
    idx.getIndexName == BloomFiltersIndexSupport.INDEX_NAME && idx.isIndexAvailable)

  private def isSecondaryIndexEnabled: Boolean = indicesSupport.exists(idx =>
    idx.getIndexName == SecondaryIndexSupport.INDEX_NAME && idx.isIndexAvailable)

  private def isIndexAvailable: Boolean = indicesSupport.exists(idx => idx.isIndexAvailable)

  private def validateConfig(): Unit = {
    if (isDataSkippingEnabled && (!isMetadataTableEnabled || !isIndexAvailable) && !metaClient.isMetadataTable) {
      logWarning("Data skipping requires Metadata Table and at least one of the indices to be enabled! "
        + s"(isMetadataTableEnabled = $isMetadataTableEnabled, isColumnStatsIndexEnabled = $isColumnStatsIndexEnabled"
        + s", isRecordIndexApplicable = $isRecordIndexEnabled, isExpressionIndexEnabled = $isExpressionIndexEnabled, " +
        s"isBucketIndexEnable = $isBucketIndexEnabled, isPartitionStatsIndexEnabled = $isPartitionStatsIndexEnabled)"
        + s", isBloomFiltersIndexEnabled = $isBloomFiltersIndexEnabled)")
    }
  }

}

object HoodieFileIndex extends Logging {

  object DataSkippingFailureMode extends Enumeration {
    val configName = "hoodie.fileIndex.dataSkippingFailureMode"

    type DataSkippingFailureMode = Value

    case class Val(value: String) extends super.Val {
      override def toString(): String = value
    }

    import scala.language.implicitConversions
    implicit def valueToVal(x: Value): DataSkippingFailureMode = x.asInstanceOf[Val]

    val Fallback: Val = Val("fallback")
    val Strict: Val   = Val("strict")

    /**
     * Returns the failure mode set in the session, matched case-insensitively. An unknown value fails with
     * `indexError`, the error of the failed index lookup, as the cause
     */
    def fromConf(spark: SparkSession, indexError: Throwable): DataSkippingFailureMode = {
      val mode = spark.sqlContext.getConf(configName, Fallback.value)
      values.find(_.toString.equalsIgnoreCase(mode)).getOrElse(throw new HoodieException(
        s"Invalid value '$mode' for $configName, expected one of: ${values.mkString(", ")}", indexError))
    }
  }

  /**
   * Extracts filters from `dataFilters` that reference nested partition columns by walking
   * [[GetStructField]] chains to reconstruct the full dot-path and matching against partition
   * column names.  We cannot match on the struct root alone because sibling fields share it
   * (e.g. `nested_record.level` and `nested_record.nested_int` both reference `nested_record`).
   *
   * Given partition column `nested_record.level` and:
   * {{{
   *   dataFilters = [nested_record.level = 'INFO', nested_record.nested_int > 0, int_field = 5]
   * }}}
   * Returns: `[nested_record.level = 'INFO']`
   *
   * Known limitations vs regular partition columns:
   *  - `(nested_record.level = 'INFO' AND d = 2) OR (nested_record.level = 'ERROR')` is excluded
   *    entirely (references both partition and data columns). A weaker predicate like
   *    `nested_record.level IN ('INFO', 'ERROR')` could be extracted but is not implemented.
   *    Spark has the same OR limitation for regular partition columns.
   *
   * @param dataFilters          filters to scan for nested partition predicates
   * @param partitionColumnNames partition column dot-paths, e.g. `Set("nested_record.level")`
   * @return only the filters whose every column reference is a partition column
   */
  private[hudi] def extractNestedPartitionFilters(dataFilters: Seq[Expression],
                                                  partitionColumnNames: Set[String]): Seq[Expression] = {
    val partitionColumnRoots = partitionColumnNames.map(_.split("\\.", 2)(0))
    dataFilters.filter { expr =>
      // Resolve all outermost GetStructField chains to their full dot-paths.
      val structFieldPaths = collectOutermostStructFieldPaths(expr)
      // The expression is a partition filter only when:
      // 1. It contains at least one GetStructField that resolves to a partition column path, AND
      // 2. ALL resolved paths are partition columns (no non-partition nested fields), AND
      // 3. ALL attribute references are roots of partition columns
      //    (guards against mixed expressions like "nested_record.level = 'INFO' AND int_field > 0")
      structFieldPaths.nonEmpty &&
        structFieldPaths.forall(partitionColumnNames.contains) &&
        expr.references.map(_.name).forall(partitionColumnRoots.contains)
    }
  }

  /**
   * Collects full dot-paths of outermost [[GetStructField]] chains in an expression.
   * `EqualTo(a.b.c, 1)` → `Seq("a.b.c")` (not intermediate `"a.b"`).
   */
  private[hudi] def collectOutermostStructFieldPaths(expr: Expression): Seq[String] = {
    expr match {
      case g: GetStructField => resolveGetStructFieldPath(g).toSeq
      case _ => expr.children.flatMap(collectOutermostStructFieldPaths)
    }
  }

  /** Resolves a [[GetStructField]] chain to its full dot-path: `attr("a").b.c` → `"a.b.c"`. */
  private[hudi] def resolveGetStructFieldPath(expr: Expression): Option[String] = expr match {
    case GetStructField(child: AttributeReference, _, Some(fieldName)) =>
      Some(child.name + "." + fieldName)
    case GetStructField(child: GetStructField, _, Some(fieldName)) =>
      resolveGetStructFieldPath(child).map(_ + "." + fieldName)
    case _ => None
  }

  def collectReferencedColumns(spark: SparkSession, queryFilters: Seq[Expression], schema: StructType): Seq[String] = {
    val resolver = spark.sessionState.analyzer.resolver
    val refs = queryFilters.flatMap(_.references)
    schema.fieldNames.filter { colName => refs.exists(r => resolver.apply(colName, r.name)) }
  }

  def getConfigProperties(spark: SparkSession, options: Map[String, String], tableConfig: HoodieTableConfig): TypedProperties = {
    val sqlConf: SQLConf = spark.sessionState.conf
    val properties = TypedProperties.fromMap(options.filter(p => p._2 != null).asJava)

    // TODO(HUDI-5361) clean up properties carry-over

    // To support metadata listing via Spark SQL we allow users to pass the config via SQL Conf in spark session. Users
    // would be able to run SET hoodie.metadata.enable=true in the spark sql session to enable metadata listing.
    val isMetadataTableEnabled = getConfigValue(options, sqlConf, HoodieMetadataConfig.ENABLE.key, null)
    if (isMetadataTableEnabled != null) {
      properties.setProperty(HoodieMetadataConfig.ENABLE.key(), String.valueOf(isMetadataTableEnabled))
    }

    val listingModeOverride = getConfigValue(options, sqlConf,
      DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key, null)
    if (listingModeOverride != null) {
      properties.setProperty(DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key, listingModeOverride)
    }

    // Check if partition value extractor class need to be used during reads.
    val usePartitionValueExtractorOnRead = getConfigValue(options, sqlConf,
      DataSourceReadOptions.USE_PARTITION_VALUE_EXTRACTOR_ON_READ.key,
      DataSourceReadOptions.USE_PARTITION_VALUE_EXTRACTOR_ON_READ.defaultValue())
    properties.setProperty(DataSourceReadOptions.USE_PARTITION_VALUE_EXTRACTOR_ON_READ.key,
      usePartitionValueExtractorOnRead)

    // Check if path filter optimized listing is enabled on reads.
    var pathFilterOptimizedListingEnabled = getConfigValue(options, sqlConf,
      DataSourceReadOptions.FILE_INDEX_LIST_FILE_STATUSES_USING_RO_PATH_FILTER.key, null)
    if (pathFilterOptimizedListingEnabled != null) {
      properties.setProperty(DataSourceReadOptions.FILE_INDEX_LIST_FILE_STATUSES_USING_RO_PATH_FILTER.key,
        pathFilterOptimizedListingEnabled)
    } else {
      // Also allow passing in the path filter config via Spark session conf for convenience
      pathFilterOptimizedListingEnabled = getConfigValue(options, sqlConf,
        "spark." + DataSourceReadOptions.FILE_INDEX_LIST_FILE_STATUSES_USING_RO_PATH_FILTER.key, null)
      if (pathFilterOptimizedListingEnabled != null) {
        properties.setProperty(DataSourceReadOptions.FILE_INDEX_LIST_FILE_STATUSES_USING_RO_PATH_FILTER.key,
          pathFilterOptimizedListingEnabled)
      }
    }

    var partitionListingViaCatalog = getConfigValue(options, sqlConf,
      DataSourceReadOptions.FILE_INDEX_PARTITION_LISTING_VIA_CATALOG.key, null)
    if (partitionListingViaCatalog != null) {
      properties.setProperty(DataSourceReadOptions.FILE_INDEX_PARTITION_LISTING_VIA_CATALOG.key,
        partitionListingViaCatalog)
    }

    if (tableConfig != null) {
      properties.setProperty(RECORDKEY_FIELD.key, tableConfig.getRecordKeyFields.orElse(Array.empty).mkString(","))
      properties.setProperty(PARTITIONPATH_FIELD.key, HoodieTableConfig.getPartitionFieldPropForKeyGenerator(tableConfig).orElse(""))
      properties.setProperty(HoodieTableConfig.PARTITION_EXTRACTOR_CLASS.key(), tableConfig.getPartitionExtractorClass.orElse(""))

      // The catalog entry only completes the simple bucket index options, which hoodie.properties does not record,
      // so it is consulted only when the read declares a bucket index and only those options are copied.
      if (isBucketIndexDeclared(properties)) {
        val database = getDatabaseName(tableConfig, spark.catalog.currentDatabase)
        val tableName = tableConfig.getTableName
        try {
          if (spark.catalog.tableExists(database, tableName)) {
            val table = HoodieCatalogTable(spark, TableIdentifier(tableName, Some(database)))
            table.catalogProperties.filter { case (key, _) => bucketIndexCatalogKeys.contains(key) }
            .foreach(kv => properties.setProperty(kv._1, kv._2))
          }
        } catch {
          case NonFatal(e) =>
            logWarning(s"Skipping catalog properties for table $tableName: lookup of $database.$tableName failed", e)
        }
      }
    }

    properties
  }

  def convertFilterForTimestampKeyGenerator(metaClient: HoodieTableMetaClient,
      partitionFilters: Seq[Expression]): Seq[Expression] = {

    val tableConfig = metaClient.getTableConfig
    val keyGenerator = tableConfig.getKeyGeneratorClassName

    if (keyGenerator != null && (keyGenerator.equals(classOf[TimestampBasedKeyGenerator].getCanonicalName) ||
        keyGenerator.equals(classOf[TimestampBasedAvroKeyGenerator].getCanonicalName))) {
      val inputFormat = tableConfig.getString(TIMESTAMP_INPUT_DATE_FORMAT)
      val outputFormat = tableConfig.getString(TIMESTAMP_OUTPUT_DATE_FORMAT)
      if (StringUtils.isNullOrEmpty(inputFormat) || StringUtils.isNullOrEmpty(outputFormat) ||
        inputFormat.equals(outputFormat)) {
        partitionFilters
      } else {
        try {
          val inDateFormat = new SimpleDateFormat(inputFormat)
          val outDateFormat = new SimpleDateFormat(outputFormat)
          partitionFilters.toArray.map {
            _.transformDown {
              case Literal(value, dataType) if dataType.isInstanceOf[StringType] =>
                try {
                  val converted = outDateFormat.format(inDateFormat.parse(value.toString))
                  Literal(UTF8String.fromString(converted), dataType)
                } catch {
                  case _: java.text.ParseException =>
                    try {
                      outDateFormat.parse(value.toString)
                    } catch {
                      case e: Exception => throw new HoodieException("Partition filter for TimestampKeyGenerator cannot be converted to format " + outDateFormat.toString, e)
                    }
                    Literal(UTF8String.fromString(value.toString), dataType)
                }
            }
          }
        } catch {
          case NonFatal(e) =>
            logWarning("Failed to convert filters for TimestampBaseAvroKeyGenerator", e)
            partitionFilters
        }
      }
    } else {
      partitionFilters
    }
  }

  private def getQueryPaths(options: Map[String, String]): Seq[StoragePath] = {
    // Treat `path` as fully-qualified (ie non-globbed) path
    val path = options.getOrElse("path",
          throw new IllegalArgumentException("'path' or 'glob paths' option required"))
    Seq(new StoragePath(path))
  }

  private val bucketIndexCatalogKeys: Set[String] = Set(
    HoodieIndexConfig.INDEX_TYPE, HoodieIndexConfig.BUCKET_INDEX_ENGINE_TYPE, HoodieIndexConfig.BUCKET_INDEX_HASH_FIELD,
    HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS, HoodieIndexConfig.BUCKET_QUERY_INDEX).map(_.key)

  private def isBucketIndexDeclared(properties: TypedProperties): Boolean =
    IndexType.BUCKET.name.equalsIgnoreCase(ConfigUtils.getStringWithAltKeys(properties, HoodieIndexConfig.INDEX_TYPE, ""))

  // if database name is not set, fall back to use 'default' instead of failing
  def getDatabaseName(tableConfig: HoodieTableConfig, defaultDatabase: String)  = {
    if (StringUtils.isNullOrEmpty(tableConfig.getDatabaseName)) {
      if (StringUtils.isNullOrEmpty(defaultDatabase)) {
        "default"
      } else {
        defaultDatabase
      }
    } else {
      tableConfig.getDatabaseName
    }
  }
}
