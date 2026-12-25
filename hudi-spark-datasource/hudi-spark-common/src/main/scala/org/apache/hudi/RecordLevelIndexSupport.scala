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

import org.apache.hudi.DataSourceReadOptions.{QUERY_TYPE, TIME_TRAVEL_AS_OF_INSTANT}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.data.HoodiePairData
import org.apache.hudi.common.model.{FileSlice, HoodieRecordGlobalLocation}
import org.apache.hudi.common.model.HoodieRecord.HoodieMetadataField
import org.apache.hudi.common.model.HoodieRecord.HoodieMetadataField.RECORD_KEY_METADATA_FIELD
import org.apache.hudi.common.model.HoodieTableQueryType.SNAPSHOT
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.common.table.timeline.InstantComparison
import org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps
import org.apache.hudi.common.util.HoodieDataUtils
import org.apache.hudi.core.index.record.HoodieRecordIndex
import org.apache.hudi.core.read.BaseHoodieTableFileIndex
import org.apache.hudi.keygen.KeyGenerator
import org.apache.hudi.metadata.HoodieTableMetadataUtil
import org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_RECORD_INDEX

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, Cast, EqualTo, Expression, In, Literal}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils
import org.apache.spark.sql.types.{BooleanType, ByteType, DateType, Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType}

import java.time.LocalDate

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try

/**
 * Base class for data skipping based on the Record Level Index (RLI) in the metadata table.
 *
 * The RLI maps a record key to the file group that stores it. The actual metadata lookup differs between
 * a global RLI ([[GlobalRecordLevelIndexSupport]]) and a partitioned RLI
 * ([[PartitionedRecordLevelIndexSupport]]); subclasses implement [[lookupCandidateFilesForRecordKeys]].
 * Use [[RecordLevelIndexSupport.create]] to instantiate the right implementation for a table.
 */
abstract class RecordLevelIndexSupport(spark: SparkSession,
                                       metadataConfig: HoodieMetadataConfig,
                                       metaClient: HoodieTableMetaClient)
  extends SparkBaseIndexSupport(spark, metadataConfig, metaClient) {

  override def getIndexName: String = RecordLevelIndexSupport.INDEX_NAME

  override def computeCandidateFileNames(fileIndex: HoodieFileIndex,
                                         queryFilters: Seq[Expression],
                                         queryReferencedColumns: Seq[String],
                                         prunedPartitionsAndFileSlices: Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])],
                                         shouldPushDownFilesFilter: Boolean
                                        ): Option[Set[String]] = {
    lazy val (_, recordKeys) = filterQueriesWithRecordKey(queryFilters)
    if (recordKeys.nonEmpty) {
      lookupCandidateFilesForRecordKeys(fileIndex, prunedPartitionsAndFileSlices, recordKeys)
    } else {
      Option.empty
    }
  }

  /**
   * Looks up the candidate files which may store the provided record keys from the record level index.
   * Implemented differently for a global vs a partitioned RLI.
   *
   * @param fileIndex                     the file index of the query
   * @param prunedPartitionsAndFileSlices already pruned partitions and file slices
   * @param recordKeys                    the record key literals extracted from the query filters
   * @return the set of candidate file names, or [[None]] if the index could not be used and pruning
   *         should be skipped (falling back to other indexes).
   */
  protected def lookupCandidateFilesForRecordKeys(fileIndex: HoodieFileIndex,
                                                  prunedPartitionsAndFileSlices: Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])],
                                                  recordKeys: List[String]): Option[Set[String]]

  override def invalidateCaches(): Unit = {
    // no caches for this index type, do nothing
  }

  /**
   * Builds a map from fileId to data-table partition path from record index lookup results.
   */
  protected def collectFileIdToPartitionMap(recordIndexData: HoodiePairData[String, HoodieRecordGlobalLocation]): mutable.Map[String, String] = {
    val recordKeyLocationsList = HoodieDataUtils.dedupeAndCollectAsList(recordIndexData)
    val fileIdToPartitionMap: mutable.Map[String, String] = mutable.Map.empty
    for (recordKeyLocation <- recordKeyLocationsList.asScala) {
      val location = recordKeyLocation.getValue
      fileIdToPartitionMap.put(location.getFileId, location.getPartitionPath)
    }
    fileIdToPartitionMap
  }

  /**
   * Returns the names of the files of the pruned file slices whose file id is present in the record index lookup
   * results. The file id is taken from the file slice rather than parsed from the file name, because a file written
   * outside Hudi keeps its own name, which does not follow Hudi's naming convention.
   */
  protected def filterCandidateFiles(prunedPartitionsAndFileSlices: Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])],
                                     fileIndex: HoodieFileIndex,
                                     fileIdToPartitionMap: mutable.Map[String, String]): Set[String] = {
    RecordLevelIndexSupport.getPrunedFileSlices(prunedPartitionsAndFileSlices, fileIndex)
      .filter(fileSlice => fileIdToPartitionMap.contains(fileSlice.getFileId))
      .flatMap(fileSlice => RecordLevelIndexSupport.getFileNames(fileSlice, fileIndex))
      .toSet
  }

  /**
   * Return true if metadata table is enabled and record index metadata partition is available.
   */
  def isIndexAvailable: Boolean = {
    metadataConfig.isEnabled && metaClient.getTableConfig.getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_RECORD_INDEX)
  }

  /**
   * Returns true if the query type is supported by the index.
   */
  override def supportsQueryType(options: Map[String, String]): Boolean = {
    if (!options.getOrElse(QUERY_TYPE.key, QUERY_TYPE.defaultValue).equalsIgnoreCase(SNAPSHOT.name)) {
      // Disallow RLI for non-snapshot query types
      false
    } else {
      // Now handle the time-travel case for snapshot queries
      options.get(TIME_TRAVEL_AS_OF_INSTANT.key)
        .fold {
          // No time travel instant specified, so allow if it's a snapshot query
          true
        } { instant =>
          // Check if the as.of.instant is greater than or equal to the last completed instant.
          // We can still use RLI for data skipping for the latest snapshot.
          compareTimestamps(HoodieSqlCommonUtils.formatQueryInstant(instant),
            InstantComparison.GREATER_THAN_OR_EQUALS, metaClient.getCommitsTimeline.filterCompletedInstants.lastInstant.get.requestedTime)
        }
    }
  }
}

object RecordLevelIndexSupport {
  val INDEX_NAME = "RECORD_LEVEL"

  /**
   * Upper bound on the number of candidate data-table partitions eligible for a partitioned RLI lookup.
   *
   * Unlike the global RLI (a single lookup over all keys), the partitioned variant performs one metadata-table read
   * per candidate partition. When a query does not filter on the partition column the candidate set can span many
   * partitions, and fanning out a lookup to each one can add latency that outweighs the skipping benefit. Once the
   * candidate partition count exceeds this threshold, pruning is skipped.
   */
  private[hudi] val MAX_PARTITIONS = 10

  /**
   * Creates the [[RecordLevelIndexSupport]] implementation matching the table's record level index:
   * [[PartitionedRecordLevelIndexSupport]] when the RLI is partitioned, otherwise
   * [[GlobalRecordLevelIndexSupport]].
   */
  def create(spark: SparkSession,
             metadataConfig: HoodieMetadataConfig,
             metaClient: HoodieTableMetaClient): RecordLevelIndexSupport = {
    val isPartitioned = metaClient.getIndexForMetadataPartition(PARTITION_NAME_RECORD_INDEX)
      .map[Boolean](indexDef => HoodieRecordIndex.isPartitioned(indexDef))
      .orElse(false)
    if (isPartitioned) {
      new PartitionedRecordLevelIndexSupport(spark, metadataConfig, metaClient)
    } else {
      new GlobalRecordLevelIndexSupport(spark, metadataConfig, metaClient)
    }
  }

  private def getDefaultAttributeFetcher(): Function1[Expression, Expression] = {
    expr => expr
  }

  /**
   * Generates the record keys to look up for a non-null literal. The result is empty if they cannot be told from the
   * literal, and the filter must not be used for pruning then.
   */
  def getSimpleLiteralGenerator(): Function2[AttributeReference, Literal, Seq[String]] = {
    (_, lit) => getRecordKeyValues(lit)
  }

  /**
   * Same as [[getSimpleLiteralGenerator]] for record keys that encode the field names, as in "field1:value1,field2:value2".
   */
  def getComplexKeyLiteralGenerator(): Function2[AttributeReference, Literal, Seq[String]] = {
    // A filter on the meta field has the whole record key and not the value of one key field
    case (attr, _) if attr.name == RECORD_KEY_METADATA_FIELD.getFieldName => Seq.empty
    case (attr, lit) => getRecordKeyValues(lit).map { value =>
      attr.name + KeyGenerator.DEFAULT_COLUMN_VALUE_SEPARATOR + (if (value.isEmpty) KeyGenerator.EMPTY_RECORDKEY_PLACEHOLDER else value)
    }
  }

  /**
   * The secondary index has the values as Spark holds them, for example the epoch day of a date, and not as they are
   * written to the record key.
   */
  def getSecondaryKeyLiteralGenerator(): Function2[AttributeReference, Literal, Seq[String]] = {
    (_, lit) => Seq(lit.value.toString)
  }

  /**
   * Returns every text that a writer may have put into the record key for the value of the literal. The writers do not
   * agree for all types and can write to the same table, and a lookup that misses one of the texts prunes files with
   * matching rows. So the result is empty for the types whose texts cannot all be told from the literal:
   *  - Timestamps are written as epoch micros or millis, or, by the Spark row writer and with
   *    hoodie.datasource.write.keygenerator.consistent.logical.timestamp.enabled, formatted in the time zone of the
   *    writer's JVM. The table config does not have that option.
   *  - Timestamps without time zone are written as epoch micros or millis, and Flink shifts all timestamps by the time
   *    zone of its JVM.
   *  - Binary values are written by the Spark row writer as the identity of the byte array.
   */
  private def getRecordKeyValues(literal: Literal): Seq[String] = (literal.value, literal.dataType) match {
    case (value, StringType | BooleanType | ByteType | ShortType | IntegerType | LongType) => Seq(value.toString)
    // 0.0 and -0.0 are equal, but written differently
    case (value, FloatType | DoubleType) if value != 0 => Seq(value.toString)
    // Spark writes the ISO date, Flink the epoch day
    case (epochDay: Int, DateType) => Seq(LocalDate.ofEpochDay(epochDay).toString, epochDay.toString)
    // Spark may use the scientific notation, Flink does not
    case (value: Decimal, _: DecimalType) => Seq(value.toString, value.toJavaBigDecimal.toPlainString).distinct
    case _ => Seq.empty
  }

  /**
   * If the input query is an EqualTo or IN query on simple record key columns, the function returns a tuple of
   * list of the query and list of record key literals present in the query otherwise returns an empty option.
   *
   * @param queryFilter The query that need to be filtered.
   * @return Tuple of filtered query and list of record key literals that need to be matched
   */
  def filterQueryWithRecordKey(queryFilter: Expression, recordKeyOpt: Option[String]): Option[(Expression, List[String])] = {
    filterQueryWithRecordKey(queryFilter, recordKeyOpt, getDefaultAttributeFetcher())
  }

  def filterQueryWithRecordKey(queryFilter: Expression, recordKeyOpt: Option[String],
                               literalGenerator: Function2[AttributeReference, Literal, Seq[String]]): Option[(Expression, List[String])] = {
    filterQueryWithRecordKey(queryFilter, recordKeyOpt, literalGenerator, getDefaultAttributeFetcher())._1
  }

  def filterQueryWithRecordKey(queryFilter: Expression, recordKeyOpt: Option[String], attributeFetcher: Function1[Expression, Expression]): Option[(Expression, List[String])] = {
    filterQueryWithRecordKey(queryFilter, recordKeyOpt, getSimpleLiteralGenerator(), attributeFetcher)._1
  }

  def filterQueryWithRecordKey(queryFilter: Expression, recordKeyOpt: Option[String], literalGenerator: Function2[AttributeReference, Literal, Seq[String]],
                               attributeFetcher: Function1[Expression, Expression]): (Option[(Expression, List[String])], Boolean) = {
    queryFilter match {
      case equalToQuery: EqualTo =>
        val attributeLiteralTuple = getAttributeLiteralTuple(attributeFetcher.apply(equalToQuery.left), attributeFetcher.apply(equalToQuery.right)).orNull
        if (attributeLiteralTuple != null) {
          val attribute = attributeLiteralTuple._1
          val literal = attributeLiteralTuple._2
          if (attribute != null && attribute.name != null && attributeMatchesRecordKey(attribute.name, recordKeyOpt)) {
            val recordKeyLiterals = if (literal.value == null) Seq.empty else literalGenerator.apply(attribute, literal)
            (Option.apply(EqualTo(attribute, literal), recordKeyLiterals.toList).filter(_._2.nonEmpty), true)
          } else {
            (Option.empty, true)
          }
        } else {
          (Option.empty, true)
        }

      case inQuery: In =>
        var validINQuery = true
        val attributeOpt = Option.apply(
          attributeFetcher.apply(inQuery.value) match {
            case attribute: AttributeReference =>
              if (!attributeMatchesRecordKey(attribute.name, recordKeyOpt)) {
                validINQuery = false
                null
              } else {
                attribute
              }
            case _ =>
              validINQuery = false
              null
          })
        var literals: List[String] = List.empty
        inQuery.list.foreach {
          // No key equals null
          case Literal(null, _) =>
          case literal: Literal if attributeOpt.isDefined =>
            val recordKeyLiterals = literalGenerator.apply(attributeOpt.get, literal)
            validINQuery &= recordKeyLiterals.nonEmpty
            literals = literals ++ recordKeyLiterals
          case _ => validINQuery = false
        }
        if (validINQuery) {
          (Option.apply(In(attributeOpt.get, inQuery.list), literals), true)
        } else {
          (Option.empty, true)
        }

      // Handle And expression (composite filter)
      case andQuery: And =>
        val leftResult = filterQueryWithRecordKey(andQuery.left, recordKeyOpt, literalGenerator, attributeFetcher)
        val rightResult = filterQueryWithRecordKey(andQuery.right, recordKeyOpt, literalGenerator, attributeFetcher)

        val isSupported = leftResult._2 && rightResult._2
        if (!isSupported) {
          (Option.empty, false)
        } else {
          // If both left and right filters are valid, concatenate their results
          (leftResult._1, rightResult._1) match {
            case (Some((leftExp, leftKeys)), Some((rightExp, rightKeys))) =>
              // Return concatenated expressions and record keys
              (Option.apply(And(leftExp, rightExp), leftKeys ++ rightKeys), true)
            case (Some((leftExp, leftKeys)), None) =>
              // Return concatenated expressions and record keys
              (Option.apply(leftExp, leftKeys), true)
            case (None, Some((rightExp, rightKeys))) =>
              // Return concatenated expressions and record keys
              (Option.apply(rightExp, rightKeys), true)
            case _ => (Option.empty, true)
          }
        }

      case _ => (Option.empty, false)
    }
  }

  /**
   * Returns the pruned file slices, or every file slice of the table when nothing was pruned.
   *
   * @param prunedPartitionsAndFileSlices - List of pruned partitions and file slices
   * @return List of file slices
   */
  def getPrunedFileSlices(prunedPartitionsAndFileSlices: Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])],
                          fileIndex: HoodieFileIndex): Seq[FileSlice] = {
    val partitionsAndFileSlices = if (prunedPartitionsAndFileSlices.isEmpty) {
      fileIndex.prunePartitionsAndGetFileSlices(Seq.empty, Seq.empty)._2
    } else {
      prunedPartitionsAndFileSlices
    }
    partitionsAndFileSlices.flatMap { case (_, fileSlices) => fileSlices }
  }

  /**
   * Returns the names of the files of the file slice as they exist on storage: the base file, and the log files
   * when the file index reads them.
   */
  def getFileNames(fileSlice: FileSlice, fileIndex: HoodieFileIndex): Seq[String] = {
    val baseFileNames = Option(fileSlice.getBaseFile.orElse(null)).map(_.getFileName).toSeq
    val logFileNames = if (fileIndex.includeLogFiles) {
      fileSlice.getLogFiles.iterator().asScala.map(_.getFileName).toSeq
    } else {
      Seq.empty
    }
    baseFileNames ++ logFileNames
  }

  /**
   * Returns the attribute and literal pair given the operands of a binary operator. The pair is returned only if one of
   * the operand is an attribute and other is literal. In other cases it returns an empty Option.
   * @param expression1 - Left operand of the binary operator
   * @param expression2 - Right operand of the binary operator
   * @return Attribute and literal pair
   */
  private def getAttributeLiteralTuple(expression1: Expression, expression2: Expression): Option[(AttributeReference, Literal)] = {
    expression1 match {
      case attr: AttributeReference => expression2 match {
        case literal: Literal =>
          Option.apply(attr, literal)
        case _ =>
          Option.empty
      }
      case literal: Literal => expression2 match {
        case attr: AttributeReference =>
          Option.apply(attr, literal)
        case cast: Cast if cast.child.isInstanceOf[AttributeReference] =>
          unwrapCast(cast, cast.child.asInstanceOf[AttributeReference], literal)
        case _ =>
          Option.empty
      }
      case cast: Cast if cast.child.isInstanceOf[AttributeReference] => expression2 match {
        case literal: Literal =>
          unwrapCast(cast, cast.child.asInstanceOf[AttributeReference], literal)
        case _ =>
          Option.empty
      }
      case _ => Option.empty
    }
  }

  /**
   * Unwraps a cast of the attribute to string by casting the literal to the type of the attribute.
   *
   * Other casts are not unwrapped, because the literal can then be equal to more than one value of the attribute. For
   * example, `cast(attribute as int) = 5` matches the strings "5" and "05". Spark's optimizer already unwraps the
   * lossless casts between numeric types.
   */
  private def unwrapCast(cast: Cast, attribute: AttributeReference, literal: Literal): Option[(AttributeReference, Literal)] = {
    (attribute.dataType, cast.dataType) match {
      case (ByteType | ShortType | IntegerType | LongType | DateType | _: DecimalType, StringType) =>
        // With ANSI enabled the cast fails for a literal which is not a value of that type
        Try(Cast(literal, attribute.dataType, cast.timeZoneId).eval()).toOption
          .map(value => (attribute, Literal(value, attribute.dataType)))
      case _ => Option.empty
    }
  }

  /**
   * Matches the configured simple record key with the input attribute name.
   * @param attributeName The attribute name provided in the query
   * @return true if input attribute name matches the configured simple record key
   */
  private def attributeMatchesRecordKey(attributeName: String, recordKeyOpt: Option[String]): Boolean = {
    if (recordKeyOpt.isDefined && recordKeyOpt.get == attributeName) {
      true
    } else {
      HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName == attributeName
    }
  }
}
