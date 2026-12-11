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

package org.apache.spark.sql.hudi.command

import org.apache.hudi.{DataFrameWritePath, DataSourceReadOptions, DataSourceWriteOptions, HoodieSchemaConversionUtils, HoodieSparkSqlWriter, HoodieSparkSqlWriterInternal, HoodieSparkUtils, HoodieWriterUtils, MergeIntoClause, MergeIntoClauses, SparkAdapterSupport}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.HoodieSchemaConversionUtils.{convertHoodieSchemaToStructType, convertStructTypeToHoodieSchema}
import org.apache.hudi.HoodieSparkSqlWriter.CANONICALIZE_SCHEMA
import org.apache.hudi.common.NativeTableFormat
import org.apache.hudi.common.avro.HoodieAvroUtils
import org.apache.hudi.common.config.{ConfigProperty, HoodieMetadataConfig, RecordMergeMode}
import org.apache.hudi.common.model.{HoodieAvroRecordMerger, HoodieRecord, HoodieRecordMerger}
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaUtils}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableVersion, PartialUpdateMode}
import org.apache.hudi.common.util.{ConfigUtils, StringUtils}
import org.apache.hudi.common.util.ConfigUtils.getStringWithAltKeys
import org.apache.hudi.config.{HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.config.HoodieWriteConfig.{AVRO_SCHEMA_VALIDATE_ENABLE, SCHEMA_ALLOW_AUTO_EVOLUTION_COLUMN_DROP, TBL_NAME, WRITE_PARTIAL_UPDATE_SCHEMA}
import org.apache.hudi.exception.{HoodieException, HoodieMultipleMatchesException, HoodieNotSupportedException}
import org.apache.hudi.hive.HiveSyncConfigHolder
import org.apache.hudi.index.{HoodieIndex, SparkMetadataTableGlobalRecordLevelIndex, SparkMetadataTableRecordLevelIndex}
import org.apache.hudi.metadata.MetadataPartitionType
import org.apache.hudi.sync.common.HoodieSyncConfig
import org.apache.hudi.util.JFunction.scalaFunction1Noop

import org.apache.spark.sql._
import org.apache.spark.sql.HoodieCatalystExpressionUtils.{attributeEquals, MatchCast}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.catalog.HoodieCatalogTable
import org.apache.spark.sql.catalyst.expressions.{Alias, And, AssertTrue, Attribute, AttributeReference, BoundReference, CaseWhen, Cast, Coalesce, CreateNamedStruct, EqualNullSafe, EqualTo, Expression, ExprId, GetStructField, GreaterThan, GreaterThanOrEqual, If, IsNotNull, IsNull, Literal, Murmur3Hash, NamedExpression, Not, Or, PredicateHelper, UnspecifiedFrame, WindowExpression, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReference
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Max}
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils._
import org.apache.spark.sql.hudi.ProvidesHoodieConfig
import org.apache.spark.sql.hudi.ProvidesHoodieConfig.{combineOptions, getPartitionPathFieldWriteConfig}
import org.apache.spark.sql.hudi.command.HoodieCommandMetrics.updateCommitMetrics
import org.apache.spark.sql.hudi.command.MergeIntoHoodieTableCommand._
import org.apache.spark.sql.hudi.command.PartialAssignmentMode.PartialAssignmentMode
import org.apache.spark.sql.hudi.command.exception.HoodieAnalysisException
import org.apache.spark.sql.hudi.command.payload.ExpressionPayload
import org.apache.spark.sql.hudi.command.payload.ExpressionPayload._
import org.apache.spark.sql.types.{BooleanType, ByteType, DataType, IntegerType, LongType, ShortType, StructField, StructType}

import java.util.Base64

import scala.collection.JavaConverters._
import scala.collection.immutable.ListMap
import scala.collection.mutable
import scala.util.Try

/**
 * Exception thrown when field resolution fails during MERGE INTO validation
 */
class MergeIntoFieldResolutionException(message: String)
  extends AnalysisException(s"MERGE INTO field resolution error: $message")

/**
 * Exception thrown when field type does not match between source and target table
 * during MERGE INTO validation
 */
class MergeIntoFieldTypeMismatchException(message: String)
  extends AnalysisException(s"MERGE INTO field type mismatch error: $message")

/**
 * Hudi's implementation of the {@code MERGE INTO} (MIT) Spark SQL statement.
 *
 * NOTE: That this implementation is restricted in a some aspects to accommodate for Hudi's crucial
 *       constraint (of requiring every record to bear unique primary-key): merging condition ([[mergeCondition]])
 *       is currently can only (and must) reference target table's primary-key columns (this is necessary to
 *       leverage Hudi's upserting capabilities including Indexes)
 *
 * Following algorithm is applied:
 *
 * <ol>
 *   <li>Incoming batch ([[sourceTable]]) is reshaped such that it bears correspondingly:
 *   a) (required) "primary-key" column as well as b) (optional) "ordering" columns; this is
 *   required since MIT statements does not restrict [[sourceTable]]s schema to be aligned w/ the
 *   [[targetTable]]s one, while Hudi's upserting flow expects such columns to be present</li>
 *
 *   <li>After reshaping we're writing [[sourceTable]] as a normal batch using Hudi's upserting
 *   sequence, where special [[ExpressionPayload]] implementation of the [[HoodieRecordPayload]]
 *   is used allowing us to execute updating, deleting and inserting clauses like following:</li>
 *
 *     <ol>
 *       <li>All the matched {@code WHEN MATCHED AND ... THEN (DELETE|UPDATE ...)} conditional clauses
 *       will produce [[(condition, expression)]] tuples that will be executed w/in the
 *       [[ExpressionPayload#combineAndGetUpdateValue]] against existing (from [[targetTable]]) and
 *       incoming (from [[sourceTable]]) records producing the updated one;</li>
 *
 *       <li>Not matched {@code WHEN NOT MATCHED AND ... THEN INSERT ...} conditional clauses
 *       will produce [[(condition, expression)]] tuples that will be executed w/in [[ExpressionPayload#getInsertValue]]
 *       against incoming records producing ones to be inserted into target table;</li>
 *     </ol>
 * </ol>
 *
 * TODO explain workflow for MOR tables
 */
case class MergeIntoHoodieTableCommand(mergeInto: MergeIntoTable) extends HoodieLeafRunnableCommand
  with SparkAdapterSupport
  with ProvidesHoodieConfig
  with PredicateHelper {

  private var sparkSession: SparkSession = _

  override lazy val metrics: Map[String, SQLMetric] = HoodieCommandMetrics.metrics

  // The id each range checked source key column is projected under, kept across derivations of the input plan.
  // It is a new id, since Spark rejects an alias that reuses the id of an attribute and would drop the projection.
  private val rangeCheckedKeyIds = mutable.Map.empty[ExprId, ExprId]

  /**
   * The target table schema without hoodie meta fields.
   */
  private lazy val targetTableSchema =
    removeMetaFields(mergeInto.targetTable.schema).fields

  private lazy val hoodieCatalogTable = sparkAdapter.resolveHoodieTable(mergeInto.targetTable) match {
    case Some(catalogTable) => HoodieCatalogTable(sparkSession, catalogTable)
    case _ =>
      throw new HoodieAnalysisException(s"Failed to resolve MERGE INTO statement into the Hudi table. Got instead: ${mergeInto.targetTable}")
  }

  private lazy val targetTableType = hoodieCatalogTable.tableTypeName

  /**
   * Whether the write reads the records the source records match and evaluates the matched clauses on both before
   * it appends to the log files of a merge-on-read table, which a statement on a table with a record key asks for
   * when a matched clause refers to a field of the target table in its condition or in an assigned value, or, when
   * it is upserted without an update clause and has a not-matched insert clause: an index that reads the keys of the
   * base files locates a key deleted in a log file, and only the read tells that such a record takes the insert
   * clauses.
   * See [[HoodieWriteConfig.SPARK_SQL_MERGE_INTO_READS_TARGET_KEY]].
   */
  private lazy val readsTargetRecordsOnWrite: Boolean = targetTableType == MOR_TABLE_TYPE_OPT_VAL && hasPrimaryKey() && (
    (upsertsWithoutUpdateClause && updatingActions.isEmpty && insertingActions.nonEmpty)
      || mergeInto.matchedActions.exists { action =>
      val assignedValues = action match {
        case update: UpdateAction => update.assignments.map(_.value)
        case _ => Seq.empty
      }
      (action.condition.toSeq ++ assignedValues).exists(_.collect {
        case attr: AttributeReference if mergeInto.targetTable.outputSet.contains(attr) => attr
      }.nonEmpty)
    })

  /**
   * Whether the write that reads the target records inserts a record at the location of a deleted copy of its key,
   * where the insert has to win over the delete: under commit time ordering, or under event time ordering without an
   * ordering field, where every record has the same ordering value and the newer one wins, on a table without a
   * partial update mode.
   */
  private lazy val insertsAtDeletedKeyLocation: Boolean = recordMergeMode == RecordMergeMode.COMMIT_TIME_ORDERING ||
    (recordMergeMode == RecordMergeMode.EVENT_TIME_ORDERING && hoodieCatalogTable.orderingFields.isEmpty
      && !hoodieCatalogTable.tableConfig.getPartialUpdateMode.isPresent)

  /**
   * Whether a statement without an update clause on a table with record key(s) is upserted, so that the index tells
   * the source records that match the table from the new ones: where an insert at the location of a deleted copy of
   * a key wins over the delete, on a table without a partial update mode, which would fill fields of the insert from
   * the deleted copy. Without an ordering field, any other such statement is inserted.
   */
  private lazy val upsertsWithoutUpdateClause: Boolean = hasPrimaryKey() && insertsAtDeletedKeyLocation &&
    !hoodieCatalogTable.tableConfig.getPartialUpdateMode.isPresent

  /**
   * The record merge mode of the write: the one of the table, inferred from its merge configs below table version eight.
   */
  private lazy val recordMergeMode: RecordMergeMode = {
    val tableConfig = hoodieCatalogTable.tableConfig
    if (tableConfig.getTableVersion.lesserThan(HoodieTableVersion.EIGHT)) {
      HoodieTableConfig.inferMergingConfigsForWrites(
        tableConfig.getRecordMergeMode,
        tableConfig.getPayloadClass,
        tableConfig.getRecordMergeStrategyId,
        tableConfig.getOrderingFieldsStr.orElse(null),
        tableConfig.getTableVersion).getLeft
    } else {
      tableConfig.getRecordMergeMode
    }
  }

  /**
   * Whether the write evaluates the matched clauses on the source record alone, as the append to the log files of
   * a merge-on-read table does unless the write reads the target records first. A copy-on-write merge has the
   * target record.
   */
  private lazy val evaluatesMatchedClausesOnSourceOnly: Boolean =
    targetTableType == MOR_TABLE_TYPE_OPT_VAL && !readsTargetRecordsOnWrite

  /**
   * Mapping of the Merge-Into-Table (MIT) command's [[targetTable]] attribute into
   * corresponding expression (involving reference from the [[sourceTable]]) from the MIT
   * [[mergeCondition]] condition. For ex,
   * <pre>MERGE INTO ... ON t.id = s.s_id AND t.name = lowercase(s.s_name)</pre>
   * will produce
   * <pre>Map("id" -> "s_id", "name" -> lowercase("s_name")</pre>
   *
   * Such mapping is used to be able to properly merge the record in the incoming batch against
   * existing table. Let's take following merge statement as an example:
   *
   * <pre>
   * MERGE INTO ... AS target USING ... AS source
   * ON target.id = lowercase(source.id) ...
   * </pre>
   *
   * To be able to leverage Hudi's engine to merge an incoming dataset against the existing table
   * we will have to make sure that both [[source]] and [[target]] tables have the *same*
   * "primary-key" and "ordering" columns. Since actual MIT condition might be leveraging an arbitrary
   * expression involving [[source]] column(s), we will have to add "phony" column matching the
   * primary-key one of the target table.
   */
  private lazy val recordKeyAttributeToConditionExpression: Seq[(Attribute, Expression)] = {
    val primaryKeyFields = hoodieCatalogTable.tableConfig.getRecordKeyFields
    val conditions = splitConjunctivePredicates(mergeInto.mergeCondition)
    if (primaryKeyFields.isPresent) {
      //pkless tables can have more complex conditions
      if (!conditions.forall(p => p.isInstanceOf[EqualTo])) {
        throw new HoodieAnalysisException(s"Currently only equality predicates are supported in MERGE INTO statement on record key table" +
          s"(provided ${mergeInto.mergeCondition.sql}")
      }
    }
    val resolver = sparkSession.sessionState.analyzer.resolver
    val partitionPathFields = hoodieCatalogTable.tableConfig.getPartitionFields
    //ensure all record key fields are part of the merge condition
    //allow partition path to be part of the merge condition but not required
    val targetAttr2ConditionExpressions = doCasting(conditions, primaryKeyFields.isPresent)
    val expressionSet = scala.collection.mutable.Set[(Attribute, Expression)](targetAttr2ConditionExpressions:_*)
    var partitionAndKeyFields: Seq[(String,String)] = Seq.empty
    if (primaryKeyFields.isPresent) {
     partitionAndKeyFields = partitionAndKeyFields ++ primaryKeyFields.get().map(pk => ("primaryKey", pk)).toSeq
    }
    if (partitionPathFields.isPresent) {
      partitionAndKeyFields = partitionAndKeyFields ++ partitionPathFields.get().map(pp => ("partitionPath", pp)).toSeq
    }
    val resolvedCols = partitionAndKeyFields.map(rk => {
      val resolving = expressionSet.collectFirst {
        case (attr, expr) if resolver(attr.name, rk._2) =>
          // NOTE: Here we validate that condition expression involving record-key column(s) is a simple
          //       attribute-reference expression (possibly wrapped into a cast). This is necessary to disallow
          //       statements like following
          //
          //         MERGE INTO ... AS t USING (
          //            SELECT ... FROM ... AS s
          //         )
          //            ON t.id = s.id + 1
          //            WHEN MATCHED THEN UPDATE *
          //
          //       Which (in the current design) could result in a record key of the record being modified,
          //       which is not allowed.
          if (!resolvesToSourceAttribute(mergeInto.sourceTable, expr)) {
            throw new HoodieAnalysisException("Only simple conditions of the form `t.id = s.id` are allowed on the " +
              s"primary-key and partition path column. Found `${attr.sql} = ${expr.sql}`")
          }
          expressionSet.remove((attr, expr))
          (attr, expr)
      }
      // A record key field nested in a struct cannot be named in the ON condition, so it is taken
      // from the source as is
      if (resolving.isEmpty && rk._1.equals("primaryKey") && !rk._2.contains(".")) {
        throw new HoodieAnalysisException(s"Hudi tables with record key are required to match on all record key columns. Column: '${rk._2}' not found")
      }
      resolving
    }).filter(_.nonEmpty).map(_.get)
    resolvedCols
  }

  private def doCasting(conditions: Seq[Expression], pkTable: Boolean): Seq[(Attribute, Expression)] = {
    val targetAttrs = mergeInto.targetTable.outputSet
    val exprUtils = sparkAdapter.getCatalystExpressionUtils
    // Here we're unraveling superfluous casting of expressions on both sides of the matched-on condition,
    // in case both of them are casted to the same type (which might be result of either explicit casting
    // from the user, or auto-casting performed by Spark for type coercion), which has potential
    // of rendering the whole operation as invalid. This is the case b/c we're leveraging Hudi's internal
    // flow of matching records and therefore will be matching source and target table's primary-key values
    // as they are w/o the ability of transforming them w/ custom expressions (unlike in vanilla Spark flow).
    //
    // Check out HUDI-4861 for more details
    val cleanedConditions = conditions.map(stripCasting)

    // Expressions of the following forms are supported:
    //    `target.id = <expr>` (or `<expr> = target.id`)
    //    `cast(target.id, ...) = <expr>` (or `<expr> = cast(target.id, ...)`)
    //
    // In the latter case, there are further restrictions: since cast will be dropped on the
    // target table side (since we're gonna be matching against primary-key column as is) expression
    // on the opposite side of the comparison should be cast-able to the primary-key column's data-type
    // t/h "up-cast" (ie w/o any loss in precision), or be of another integral type, cast so that a
    // value out of the range of the column's type fails the statement
    cleanedConditions.collect {
      case EqualTo(CoercedAttributeReference(attr), expr) if targetAttrs.exists(f => attributeEquals(f, attr)) =>
        if (exprUtils.canUpCast(expr.dataType, attr.dataType)) {
          // NOTE: It's critical we reference output attribute here and not the one from condition
          val targetAttr = targetAttrs.find(f => attributeEquals(f, attr)).get
          targetAttr -> castIfNeeded(expr, attr.dataType)
        } else if (isIntegralCast(expr.dataType, attr.dataType)) {
          targetAttrs.find(f => attributeEquals(f, attr)).get -> Cast(expr, attr.dataType, ansiEnabled = true)
        } else {
          throw new HoodieAnalysisException(s"Invalid MERGE INTO matching condition: ${expr.sql}: "
            + s"can't cast ${expr.sql} (of ${expr.dataType}) to ${attr.dataType}")
        }

      case EqualTo(expr, CoercedAttributeReference(attr)) if targetAttrs.exists(f => attributeEquals(f, attr)) =>
        if (exprUtils.canUpCast(expr.dataType, attr.dataType)) {
          // NOTE: It's critical we reference output attribute here and not the one from condition
          val targetAttr = targetAttrs.find(f => attributeEquals(f, attr)).get
          targetAttr -> castIfNeeded(expr, attr.dataType)
        } else if (isIntegralCast(expr.dataType, attr.dataType)) {
          targetAttrs.find(f => attributeEquals(f, attr)).get -> Cast(expr, attr.dataType, ansiEnabled = true)
        } else {
          throw new HoodieAnalysisException(s"Invalid MERGE INTO matching condition: ${expr.sql}: "
            + s"can't cast ${expr.sql} (of ${expr.dataType}) to ${attr.dataType}")
        }

      case expr if pkTable =>
        throw new HoodieAnalysisException(s"Invalid MERGE INTO matching condition: `${expr.sql}`: "
          + "expected condition should be 'target.id = <source-column-expr>', e.g. "
          + "`t.id = s.id` or `t.id = cast(s.id, ...)")
    }
  }

  /**
   * Please check description for [[primaryKeyAttributeToConditionExpression]]
   */
  private lazy val orderingFieldsAssociatedExpressions: Seq[(Attribute, Expression)] =
    resolveFieldAssociationsBetweenSourceAndTarget(
      sparkSession.sessionState.conf.resolver,
      mergeInto.targetTable,
      mergeInto.sourceTable,
      hoodieCatalogTable.orderingFields.asScala.toSeq,
      "ordering fields",
      updatingActions.flatMap(_.assignments))

  /**
   * Target partition columns mapped onto the [[sourceTable]] expression supplying each, resolved
   * from the `ON` condition first and then the source output. A keyed target is written from the
   * source alone, so a partition column missing from it lands in the default partition.
   *
   * NOTE: assignments are not a source - key generation runs before the payload evaluates them, so
   *       `UPDATE SET t.dt = s.new_dt` names the record's new partition, not its current one.
   */
  private lazy val partitionFieldsAssociatedExpressions: Seq[(Attribute, Expression)] =
    if (!hasPrimaryKey() || hoodieCatalogTable.partitionFields.isEmpty) {
      Seq.empty
    } else {
      val resolver = sparkSession.sessionState.conf.resolver
      // Already produced by the ON-condition path; re-adding would alias one column twice.
      val resolvedFromCondition = recordKeyAttributeToConditionExpression
      hoodieCatalogTable.partitionFields.toSeq.flatMap { partitionField =>
        if (resolvedFromCondition.exists { case (attr, _) => resolver(attr.name, partitionField) }) {
          Seq.empty
        } else {
          resolvePartitionFieldFromSource(partitionField)
        }
      }
    }

  private def resolvePartitionFieldFromSource(partitionField: String): Seq[(Attribute, Expression)] =
    try {
      resolveFieldAssociationsBetweenSourceAndTarget(
        sparkSession.sessionState.conf.resolver,
        mergeInto.targetTable,
        mergeInto.sourceTable,
        Seq(partitionField),
        "partition fields",
        Seq.empty)
    } catch {
      case _: MergeIntoFieldResolutionException =>
        throw new MergeIntoFieldResolutionException(
          s"Failed to resolve partition fields `$partitionField` within the source-table output. " +
            s"Project `$partitionField` in the source query, or match on it in the ON condition.")
    }

  /**
   * True when a global index re-keys a matched record onto the partition its existing version
   * occupies, making the incoming partition value irrelevant. Found records only, so callers must
   * also establish the statement cannot insert.
   *
   * NOTE: [[isGlobalIndexEnabled]] returns the value of `update.partition.path`, so it is true
   *       precisely when this re-keying does NOT happen - hence the negation.
   */
  private def isGlobalIndexRekeyingToExistingPartition(props: Map[String, String]): Boolean =
    props.get(HoodieIndexConfig.INDEX_TYPE.key).exists { indexType =>
      isGlobalIndexType(indexType) && !isGlobalIndexEnabled(indexType, props)
    }

  override def run(sparkSession: SparkSession): Seq[Row] = {
    this.sparkSession = sparkSession
    if (hasPrimaryKey() && matchesNoRecord && indexFindsEveryKey) {
      insertSourceRecords()
    } else {
      // TODO move to analysis phase
      // Create the write parameters
      val props = buildMergeIntoConfig(hoodieCatalogTable)
      validate(props)

      val processedInputDf: DataFrame = getProcessedInputDf(props)
      // Do the upsert
      if (!writeWithClauses(processedInputDf, props)) {
        executeUpsert(processedInputDf, props)
      }
      // Refresh the table in the catalog
      sparkSession.catalog.refreshTable(hoodieCatalogTable.table.qualifiedName)
    }
    postMetrics()

    Seq.empty[Row]
  }

  /**
   * Whether the merge condition is always false, so that no source record matches a record of the table.
   */
  private lazy val matchesNoRecord: Boolean = mergeInto.mergeCondition.foldable &&
    Try(mergeInto.mergeCondition.eval()).toOption.contains(java.lang.Boolean.FALSE)

  /**
   * Whether the index finds every record key the table holds, so that the insert of a statement whose merge
   * condition matches no record can fail on a key the table already has: a built record-level index that the write
   * does not drop with the metadata table, or an index of a copy-on-write table that reads the keys of the base
   * files, as a record-level index also does until it is built. A user-defined index class, which takes precedence
   * over the index type, is not known to.
   */
  private lazy val indexFindsEveryKey: Boolean = {
    val opts = combineOptions(hoodieCatalogTable, hoodieCatalogTable.tableConfig, sparkSession.sessionState.conf,
      defaultOpts = Map.empty)
    val indexType = opts.getOrElse(HoodieIndexConfig.INDEX_TYPE.key, HoodieIndex.IndexType.SIMPLE.name)
    def isOneOf(types: HoodieIndex.IndexType*): Boolean = types.exists(_.name.equalsIgnoreCase(indexType))
    val isRecordIndex = isOneOf(HoodieIndex.IndexType.RECORD_INDEX, HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX,
      HoodieIndex.IndexType.RECORD_LEVEL_INDEX)
    val keepsMetadataTable = opts.getOrElse(HoodieMetadataConfig.ENABLE.key, HoodieMetadataConfig.ENABLE.defaultValue.toString).toBoolean
    val findsEveryKey = if (isRecordIndex && hoodieCatalogTable.tableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX)) {
      keepsMetadataTable
    } else {
      targetTableType == COW_TABLE_TYPE_OPT_VAL && (isRecordIndex || isOneOf(HoodieIndex.IndexType.SIMPLE,
        HoodieIndex.IndexType.BLOOM, HoodieIndex.IndexType.GLOBAL_SIMPLE, HoodieIndex.IndexType.GLOBAL_BLOOM))
    }
    findsEveryKey && opts.get(HoodieIndexConfig.INDEX_CLASS_NAME.key).forall(_.isEmpty)
  }

  /**
   * Runs a statement whose merge condition matches no record as the INSERT INTO it comes to: the first
   * not-matched clause that accepts a source record inserts it, and the matched clauses apply to no record.
   * This is how a table with a record key takes such a statement, as its merge condition is otherwise an
   * equality on the record key. The insert fails on a key the table already holds, or that more than one
   * inserted source record carries, as the upsert of a not-matched clause never writes a second record for
   * one key.
   */
  private def insertSourceRecords(): Unit = {
    if (insertingActions.nonEmpty) {
      checkInsertingActions(insertingActions, buildMergeIntoConfig(hoodieCatalogTable))
      // The source has to supply the partition fields, as it does for a merge on the record key, and gives a clause
      // the ones it does not assign
      val partitionAssignments = hoodieCatalogTable.partitionFields.toSeq.flatMap(resolvePartitionFieldFromSource)
        .map { case (attr, value) => Assignment(attr, value) }
      // The first clause that accepts a source record decides it, so each condition is evaluated once per record
      val clauseIndex = Alias(CaseWhen(insertingActions.map(_.condition.getOrElse(Literal.TrueLiteral)).zipWithIndex.map {
        case (condition, index) => (condition, Literal(index))
      }), "_hoodie_merge_into_insert_clause")()
      val sourceWithClause = Project(mergeInto.sourceTable.output :+ clauseIndex, mergeInto.sourceTable)
      val values = insertingActions.map(action =>
        alignAssignments(action.assignments ++ partitionAssignments, Some(PartialAssignmentMode.NULL_VALUE),
          keepUpdatedFieldsOnly = false).map(_.value))
      val output = mergeInto.targetTable.output.filterNot(attr => isMetaField(attr.name)).zip(values.transpose).map {
        case (attr, clauseValues) =>
          Alias(CaseWhen(clauseValues.zipWithIndex.map { case (value, index) =>
            (EqualTo(clauseIndex.toAttribute, Literal(index)), castIfNeeded(value, attr.dataType))
          }), attr.name)()
      }
      val query = InsertIntoHoodieTableCommand.alignQueryOutput(
        Project(output, Filter(IsNotNull(clauseIndex.toAttribute), sourceWithClause)),
        hoodieCatalogTable, Map.empty, sparkSession.sessionState.conf)
      InsertIntoHoodieTableCommand.run(sparkSession, hoodieCatalogTable.table,
        sparkAdapter.getUnsafeUtils.createDataFrameFrom(sparkSession, query).queryExecution.executedPlan,
        Map.empty, overwrite = false, extraOptions = Map(
          OPERATION.key -> INSERT_OPERATION_OPT_VAL,
          SPARK_SQL_INSERT_INTO_OPERATION.key -> INSERT_OPERATION_OPT_VAL,
          INSERT_DUP_POLICY.key -> FAIL_INSERT_DUP_POLICY,
          // Uncombined, a key that more than one inserted source record carries fails the duplicate policy
          HoodieWriteConfig.COMBINE_BEFORE_INSERT.key -> "false",
          HoodieSparkSqlWriter.SQL_MERGE_INTO_INSERTS.key -> "true"),
        metrics = metrics)
    }
  }

  private val updatingActions: Seq[UpdateAction] = mergeInto.matchedActions.collect { case u: UpdateAction => u}
  private val insertingActions: Seq[InsertAction] = mergeInto.notMatchedActions.collect { case u: InsertAction => u}
  private val deletingActions: Seq[DeleteAction] = mergeInto.matchedActions.collect { case u: DeleteAction => u}

  /**
   * Conditions and assignments of the updating actions. The payload checks every updating action
   * before the deleting one, so an updating action written after the deleting action also requires
   * the delete condition not to hold, as only the first matched clause that holds applies. That
   * check comes first, so the update condition is not evaluated for a row the deleting action takes.
   */
  private lazy val updatingConditionsAndAssignments: Seq[(Option[Expression], Seq[Assignment])] = {
    val deletingActionIndex = mergeInto.matchedActions.indexWhere(_.isInstanceOf[DeleteAction])
    mergeInto.matchedActions.zipWithIndex.collect {
      case (update: UpdateAction, index) if deletingActionIndex >= 0 && index > deletingActionIndex =>
        val deleteCondition = deletingActions.head.condition.getOrElse(Literal.TrueLiteral)
        val notDeleted = Not(Coalesce(Seq(deleteCondition, Literal.FalseLiteral)))
        (Some(update.condition.map(And(notDeleted, _)).getOrElse(notDeleted)), update.assignments)
      case (update: UpdateAction, _) =>
        (update.condition, update.assignments)
    }
  }

  private def hasPrimaryKey(): Boolean = {
    hoodieCatalogTable.tableConfig.getRecordKeyFields.isPresent
  }

  /**
   * Here we're processing the logical plan of the source table and optionally the target
   * table to get it prepared for writing the data into the Hudi table:
   * <ul>
   * <li> For a target table with record key(s) configure, the source table
   * [[mergeInto.sourceTable]] is used.
   * <li> For a primary keyless target table, the source table [[mergeInto.sourceTable]]
   * and target table [[mergeInto.targetTable]] are left-outer joined based the on the
   * merge condition so that the record key stored in the record key meta column
   * (`_hoodie_record_key`) are attached to the input records if they are updates.
   * </ul>
   *
   * After getting the initial logical plan to precess as above, we're adjusting incoming
   * (source) dataset in case its schema is divergent from the target table, to make sure
   * it contains all the required columns for MERGE INTO (at a bare minimum)
   *
   * <ol>
   *   <li>Contains "primary-key" column (as defined by target table's config)</li>
   *   <li>Contains "ordering" columns (as defined by target table's config, if any)</li>
   * </ol>
   *
   * In cases when [[sourceTable]] doesn't contain aforementioned columns, following heuristic
   * will be applied:
   *
   * <ul>
   * <li>Expression for the "primary-key" column is extracted from the merge-on condition of the
   * MIT statement: Hudi's implementation of the statement restricts kind of merge-on condition
   * permitted to only such referencing primary-key column(s) of the target table; as such we're
   * leveraging matching side of such conditional expression (containing [[sourceTable]] attribute)
   * interpreting it as a primary-key column in the [[sourceTable]]</li>
   *
   * <li>Expression for the "ordering" columns (optional) is extracted from the matching update
   * clause ({@code WHEN MATCHED ... THEN UPDATE ...}) as right-hand side of the expression referencing
   * ordering attribute of the target column</li>
   * <ul>
   *
   * For example, w/ the following statement (primary-key column is [[id]], while ordering column is [[ts]])
   * <pre>
   * MERGE INTO target
   * USING (SELECT 1 AS sid, 'A1' AS sname, 1000 AS sts) source
   * ON target.id = source.sid
   * WHEN MATCHED THEN UPDATE SET id = source.sid, name = source.sname, ts = source.sts
   * </pre>
   *
   * We will append following columns to the source dataset:
   * <ul>
   * <li>{@code id = source.sid}</li>
   * <li>{@code ts = source.sts}</li>
   * </ul>
   */
  private def getProcessedInputDf(props: Map[String, String]): DataFrame = {
    val resolver = sparkSession.sessionState.analyzer.resolver

    // For pkless table, we need to project the meta columns by joining with the target table;
    // for a Hudi table with record key, we use the source table and rely on Hudi's tagging
    // to identify inserts, updates, and deletes to avoid the join
    val inputPlan = if (!hasPrimaryKey()) {
      // For a primary keyless target table, join the source and target tables.
      // Then we want to project the output so that we have the meta columns from the target table
      // followed by the data columns of the source table
      val tableMetaCols = mergeInto.targetTable.output.filter(a => isMetaField(a.name))
      val recordKeyCol = tableMetaCols.find(_.name == HoodieRecord.RECORD_KEY_METADATA_FIELD).get
      val joinData = sparkAdapter.getCatalystPlanUtils.createMITJoin(mergeInto.sourceTable, mergeInto.targetTable, LeftOuter, Some(mergeInto.mergeCondition), "NONE")
      val incomingDataCols = joinData.output.filterNot(mergeInto.targetTable.outputSet.contains)
      val joined = splitMovedRecords(joinData, tableMetaCols, incomingDataCols)
      // Written as an insert, a source record that matches the table would be inserted again; with
      // no matched clause there is nothing it could do, so it is dropped here.
      if (mergeInto.matchedActions.isEmpty) {
        Filter(IsNull(recordKeyCol), joined)
      } else {
        joined
      }
    } else {
      // For a target table with record key(s) configure, the source table is used
      sourceTableWithoutIgnoredRecords
    }

    val inputPlanAttributes = inputPlan.output

    // A re-keying global index places a matched record by its existing partition, so the value the
    // source carries is irrelevant. That covers found records only, hence the insert-clause check.
    val partitionAssociations =
      if (insertingActions.isEmpty && isGlobalIndexRekeyingToExistingPartition(props)) Seq.empty
      else partitionFieldsAssociatedExpressions

    // Deduped by target attribute: one column can be reached by more than one path (e.g. an
    // ordering column also matched on in the ON condition) and each entry projects its own Alias.
    val requiredAttributesMap =
      (recordKeyAttributeToConditionExpression ++ orderingFieldsAssociatedExpressions ++ partitionAssociations)
        .foldLeft(Seq.empty[(Attribute, Expression)]) { (acc, association) =>
          if (acc.exists { case (seen, _) => resolver(seen.name, association._1.name) }) acc
          else acc :+ association
        }

    // The record key is rendered from the source column named after a record key field when there is one,
    // so that column, or a source alias of it, has to be the one the merge condition matches the field on
    if (hasPrimaryKey()) {
      recordKeyAttributeToConditionExpression
        .filter { case (keyAttr, _) => hoodieCatalogTable.primaryKeys.exists(resolver(_, keyAttr.name)) }
        .foreach { case (keyAttr, expr) =>
          inputPlanAttributes.find(attr => resolver(attr.name, keyAttr.name)).foreach { sourceAttr =>
            stripCasts(expr) match {
              case attr: Attribute if attr.exprId == sourceAttr.exprId || isSourceAliasOf(attr, sourceAttr) =>
              case matchedOn =>
                throw new HoodieAnalysisException(s"Invalid MERGE INTO matching condition: the record key field " +
                  s"'${keyAttr.name}' is matched on ${matchedOn.sql}, while the source column '${sourceAttr.name}' supplies the record key")
            }
          }
        }
    }

    val (existingAttributesMap, missingAttributesMap) = requiredAttributesMap.partition {
      case (keyAttr, _) => inputPlanAttributes.exists(attr => resolver(keyAttr.name, attr.name))
    }

    // This is to handle the situation where condition is something like "s0.s_id = t0.id" so In the source table
    // we add an additional column that is an alias of "s0.s_id" named "id"
    // NOTE: Record key attribute (required) as well as ordering attributes (optional) defined
    //       in the [[targetTable]] schema has to be present in the incoming [[sourceTable]] dataset.
    //       In cases when [[sourceTable]] doesn't bear such attributes (which, for ex, could happen
    //       in case of it having different schema), we will be adding additional columns (while setting
    //       them according to aforementioned heuristic) to meet Hudi's requirements
    val additionalColumns: Seq[NamedExpression] =
      missingAttributesMap.flatMap {
        case (keyAttr, sourceExpression) if !inputPlanAttributes.exists(attr => resolver(attr.name, keyAttr.name)) =>
          Seq(Alias(sourceExpression, keyAttr.name)())

        case _ => Seq()
      }

    // In case when we're not adding new columns we need to make sure that the casing of the key attributes'
    // matches to that one of the target table. This is necessary b/c unlike Spark, Avro is case-sensitive
    // and therefore would fail downstream if case of corresponding columns don't match
    val existingAttributes = existingAttributesMap.map(_._1)
    val adjustedSourceTableOutput = inputPlanAttributes.map { attr =>
      existingAttributes.find(keyAttr => resolver(keyAttr.name, attr.name)) match {
        // To align the casing we just rename the attribute to match that one of the
        // target table
        case Some(keyAttr) => withRecordKeyRangeCheck(attr.withName(keyAttr.name))
        case _ => withRecordKeyRangeCheck(attr)
      }
    }

    val amendedPlan = Project(adjustedSourceTableOutput ++ additionalColumns, inputPlan)

    Dataset.ofRows(sparkSession, amendedPlan)
  }

  /**
   * The source records of a table without a record key, each with the meta columns of the target record it
   * matches. A matched record that takes an update clause giving a partition column another value cannot be
   * written back to the file group it was read from, so its source record holds the updated record in
   * [[MergeIntoKeyGenerator.MOVED_RECORD_FIELD]] and is split in two: one at the location of the target record,
   * which [[movedRecordClauses]] make delete it, and one without a location, which they insert into the partition
   * of its values. The update clauses are tried in the order [[ExpressionPayload]] tries them, against the joined
   * target row.
   *
   * A record is moved only when the write applies its update, which it decides by the ordering value of the
   * source record. The statement fails when that cannot be told from the merge mode, see
   * [[partitionChangeRefusal]], and when a moved record matches more than one source record, as each of them
   * would insert it again.
   */
  private def splitMovedRecords(joinData: LogicalPlan,
                                tableMetaCols: Seq[Attribute],
                                incomingDataCols: Seq[Attribute]): LogicalPlan = {
    val resolver = sparkSession.sessionState.conf.resolver
    val targetDataAttrs = mergeInto.targetTable.output.filterNot(attr => isMetaField(attr.name))
    val partitionAttrs = hoodieCatalogTable.partitionFields.toSeq.flatMap { field =>
      targetDataAttrs.find(attr => resolver(attr.name, field))
    }

    def updated(action: UpdateAction, attr: Attribute): Expression = action.assignments.collectFirst {
      case Assignment(assigned: Attribute, value) if attributeEquals(assigned, attr) => castIfNeeded(value, attr.dataType)
    }.getOrElse(attr)

    // A matched record holds the values the merge condition equates its columns to
    val equatedValues = splitConjunctivePredicates(mergeInto.mergeCondition).collect {
      case EqualTo(left, right) => Seq(left, right)
      case EqualNullSafe(left, right) => Seq(left, right)
    }

    def keepsValue(attr: Attribute, value: Expression): Boolean = value.semanticEquals(attr) ||
      equatedValues.exists(sides => sides.exists(_.semanticEquals(attr)) && sides.exists(_.semanticEquals(value)))

    val conditions = updatingConditionsAndAssignments.map(_._1.getOrElse(Literal.TrueLiteral))
    val changesPartition = updatingActions.map { action =>
      partitionAttrs.map(attr => updated(action, attr) -> attr)
        .collect { case (value, attr) if !keepsValue(attr, value) => Not(EqualNullSafe(value, attr)): Expression }
        .reduceOption(Or).getOrElse(Literal.FalseLiteral)
    }
    if (changesPartition.forall(_ == Literal.FalseLiteral)) {
      Project(tableMetaCols ++ incomingDataCols, joinData)
    } else {
      val recordKeyCol = tableMetaCols.find(_.name == HoodieRecord.RECORD_KEY_METADATA_FIELD).get
      val partitionPathCol = tableMetaCols.find(_.name == HoodieRecord.PARTITION_PATH_METADATA_FIELD).get
      def updatedByClause(attr: Attribute): Expression = CaseWhen(conditions.zip(updatingActions.map(updated(_, attr))), attr)

      // A merge that evaluates the clauses on the target record compares the ordering value of the updated record,
      // and one that does not compares that of the source record. Null when the two disagree or the merge mode does
      // not tell.
      val (targetOrdering, sourceOrdering) = orderingFieldsAssociatedExpressions.map {
        case (attr, expr) => (attr, castIfNeeded(expr, attr.dataType))
      }.unzip
      val mergeMode = hoodieCatalogTable.tableConfig.getRecordMergeMode
      val bySource = appliesUpdate(mergeMode, targetOrdering, sourceOrdering)
      val byUpdate = appliesUpdate(mergeMode, targetOrdering, targetOrdering.map(updatedByClause))
      val updateApplies = If(EqualTo(bySource, byUpdate), bySource, Literal(null, BooleanType))
      val changes = And(IsNotNull(recordKeyCol), CaseWhen(conditions.zip(changesPartition), Literal.FalseLiteral))
      val moves = Alias(And(changes, EqualNullSafe(updateApplies, Literal.TrueLiteral)), "_moves_record")()
      val withMoves = Project(joinData.output :+ moves, joinData)

      // Source records of a matched record, spreading the ones that match no record by their values
      val hashableCols = incomingDataCols.filter(col => new Murmur3Hash(Seq(col)).checkInputDataTypes().isSuccess)
      val targetRecord = Seq(recordKeyCol, partitionPathCol,
        if (hashableCols.isEmpty) Literal(0) else If(IsNull(recordKeyCol), new Murmur3Hash(hashableCols), Literal(0)))
      val window = WindowSpecDefinition(targetRecord, Seq.empty, UnspecifiedFrame)
      val matches = Alias(WindowExpression(Count(Literal(1)).toAggregateExpression(), window), "_matches")()
      val movedMatches = Alias(WindowExpression(
        Max(If(moves.toAttribute, Literal(1), Literal(0))).toAggregateExpression(), window), "_moved_matches")()
      val counted = Window(Seq(matches, movedMatches), targetRecord, Seq.empty, withMoves)

      val refused = And(changes, IsNull(updateApplies))
      val violatesCardinality = And(IsNotNull(recordKeyCol),
        And(GreaterThan(matches.toAttribute, Literal(1L)), EqualTo(movedMatches.toAttribute, Literal(1))))
      val checked = Filter(And(
        IsNull(new AssertTrue(Not(refused), Literal(partitionChangeRefusal))),
        IsNull(new AssertTrue(Not(violatesCardinality), Literal(MOVED_RECORD_CARDINALITY_VIOLATION)))), counted)

      val updatedRecord = CreateNamedStruct(targetDataAttrs.flatMap(attr => Seq(Literal(attr.name), updatedByClause(attr))))
      val movedRecord = Alias(If(moves.toAttribute, updatedRecord, Literal(null, updatedRecord.dataType)),
        MergeIntoKeyGenerator.MOVED_RECORD_FIELD)()
      val matched = Project((tableMetaCols ++ incomingDataCols) :+ movedRecord, checked)

      val insertsMovedRecord = AttributeReference("_inserts_moved_record", BooleanType, nullable = false)()
      val split = Filter(
        Or(Not(insertsMovedRecord), IsNotNull(movedRecord.toAttribute)),
        Expand(Seq(matched.output :+ Literal.FalseLiteral, matched.output :+ Literal.TrueLiteral),
          matched.output :+ insertsMovedRecord, matched))
      Project(
        tableMetaCols.map(attr => Alias(If(insertsMovedRecord, Literal(null, attr.dataType), attr), attr.name)()) ++
          incomingDataCols :+ movedRecord.toAttribute,
        split)
    }
  }

  /**
   * The failure of a statement that changes a partition column of a matched record of a table without a record key
   * when it cannot tell whether the write applies the update, so the record is neither moved nor left where it was.
   * See [[splitMovedRecords]].
   */
  private lazy val partitionChangeRefusal: String = {
    val partitionFields = hoodieCatalogTable.partitionFields.map(field => s"`$field`").mkString(", ")
    s"MERGE INTO cannot change the partition field(s) $partitionFields of a matched record in a table without a " +
      "record key when it cannot tell whether the update applies: the ordering value the update gives the record " +
      "and that of the source record must both apply it or both keep the record, under the " +
      s"${hoodieCatalogTable.tableConfig.getRecordMergeMode} merge mode"
  }

  /**
   * Whether the failure of the write comes from a check of [[splitMovedRecords]], which a task of the write raises
   * under the write failure, and the message of that check.
   */
  private def movedRecordCheckFailure(e: Throwable): Option[String] = {
    if (hasPrimaryKey()) {
      None
    } else {
      Iterator.iterate(e)(_.getCause).takeWhile(_ != null).flatMap(t => Option(t.getMessage)).collectFirst {
        case message if message.contains(partitionChangeRefusal) => partitionChangeRefusal
        case message if message.contains(MOVED_RECORD_CARDINALITY_VIOLATION) => MOVED_RECORD_CARDINALITY_VIOLATION
      }
    }
  }

  /**
   * The clauses of the statement for source records that carry [[MergeIntoKeyGenerator.MOVED_RECORD_FIELD]]. A
   * source record holding a moved record takes none of the update and insert clauses of the statement: at the
   * location of its target record it takes the delete clause, and without a location an insert clause that writes
   * the moved record.
   */
  private case class MovedRecordClauses(movedRecord: BoundReference) {
    private val moved: Expression = IsNotNull(movedRecord)

    def otherwise(condition: Option[Expression]): Option[Expression] =
      Some(And(IsNull(movedRecord), condition.getOrElse(Literal.TrueLiteral)))

    def delete(condition: Option[Option[Expression]]): Option[Expression] =
      Some(condition.map(_.map(Or(moved, _)).getOrElse(Literal.TrueLiteral)).getOrElse(moved))

    def insert: (Expression, Seq[Alias]) = {
      val fields = movedRecord.dataType.asInstanceOf[StructType].fields
      moved -> fields.indices.map(i => Alias(GetStructField(movedRecord, i, Some(fields(i).name)), fields(i).name)())
    }
  }

  /**
   * [[MovedRecordClauses]] when the source records carry [[MergeIntoKeyGenerator.MOVED_RECORD_FIELD]], referring
   * to it in the records the payload evaluates the clauses on. See [[splitMovedRecords]].
   */
  private def movedRecordClauses(props: Map[String, String]): Option[MovedRecordClauses] =
    joinedExpectedOutput(props).zipWithIndex.collectFirst {
      case (attr, ordinal) if attr.name == MergeIntoKeyGenerator.MOVED_RECORD_FIELD =>
        MovedRecordClauses(BoundReference(ordinal, attr.dataType, attr.nullable))
    }

  /**
   * Whether the source projects `attr` as an alias of `column`, as in `select id, id as sid`, so that both
   * carry the same value.
   */
  private def isSourceAliasOf(attr: Attribute, column: Attribute): Boolean = mergeInto.sourceTable.find {
    case Project(projectList, _) => projectList.exists {
      case alias @ Alias(child: Attribute, _) => alias.exprId == attr.exprId && child.exprId == column.exprId
      case _ => false
    }
    case _ => false
  }.isDefined

  /**
   * A source column of a wider integral type than its record key field renders the record key from its
   * own value. A value the record key field cannot hold must fail the statement rather than be written
   * under a record key that differs from the stored value, so the column is projected through an ANSI cast
   * to the key type and back, which fails on such a value. It is a projection rather than a filter so that
   * it is not pushed below a join in the source, onto rows the join drops. This covers every record key
   * field. The alias gets a new expression id because one that reused the source attribute's would make
   * the projection's output identical to its child's, so the optimizer would remove it as a no-op.
   */
  private def withRecordKeyRangeCheck(attr: Attribute): NamedExpression = {
    val resolver = sparkSession.sessionState.analyzer.resolver
    val keyAttrOpt = if (!hasPrimaryKey()) {
      None
    } else {
      hoodieCatalogTable.primaryKeys.find(keyField => resolver(attr.name, keyField))
        .flatMap(keyField => mergeInto.targetTable.output.find(keyAttr => resolver(keyAttr.name, keyField)))
        .filter(keyAttr => isWiderIntegralType(attr.dataType, keyAttr.dataType))
    }
    keyAttrOpt.map { keyAttr =>
      Alias(Cast(Cast(attr, keyAttr.dataType, ansiEnabled = true), attr.dataType), attr.name)(
        exprId = rangeCheckedKeyIds.getOrElseUpdate(attr.exprId, NamedExpression.newExprId), qualifier = attr.qualifier)
    }.getOrElse(attr)
  }

  /**
   * The source table of a statement with not-matched clauses only, without the records none of the
   * clauses accepts. Such a record writes nothing, but the upsert can keep a single record per record
   * key before the payload evaluates the clause conditions, where it could take the place of a record
   * with the same key that a clause accepts.
   *
   * A record on which the conditions fail to evaluate (e.g. a cast error under ANSI mode) stays, and the
   * write evaluates them after the lookup as before: a record that matches a record of the table takes no
   * clause, so its conditions are never evaluated, and only a record that matches none can fail the write.
   */
  private def sourceTableWithoutIgnoredRecords: LogicalPlan = {
    val insertConditions = insertingActions.map(_.condition)
    if (mergeInto.matchedActions.isEmpty && insertConditions.nonEmpty
      && insertConditions.forall(_.exists(_.deterministic))) {
      val accepted = Coalesce(Seq(insertConditions.flatten.reduce(Or), Literal.FalseLiteral))
      Filter(Coalesce(Seq(HoodieTryEval(accepted), Literal.TrueLiteral)), mergeInto.sourceTable)
    } else {
      mergeInto.sourceTable
    }
  }

  /**
   * The clauses of the statement as expressions over the rows of `sourceDF` and the data columns of the table, for
   * a write that evaluates them on its rows: the matched clauses in the order written, where an update clause keeps
   * the stored value of a column it does not assign, and the not-matched clauses, where an insert clause leaves
   * such a column null. None when a clause assigns anything but a column.
   */
  private def mergeIntoClauses(sourceDF: DataFrame): Option[MergeIntoClauses] = {
    val targetOutput = mergeInto.targetTable.output.filterNot(attr => isMetaField(attr.name))
    def onSourceRows(expr: Expression): Expression = expr.transform {
      case attr: AttributeReference if rangeCheckedKeyIds.contains(attr.exprId) => attr.withExprId(rangeCheckedKeyIds(attr.exprId))
    }
    def values(assignments: Seq[Assignment], unassigned: Attribute => Expression): Seq[Expression] = targetOutput.map { attr =>
      assignments.collectFirst {
        case Assignment(assigned: Attribute, value) if attributeEquals(assigned, attr) => castIfNeeded(onSourceRows(value), attr.dataType)
      }.getOrElse(unassigned(attr))
    }
    val assignsColumns = (updatingActions.flatMap(_.assignments) ++ insertingActions.flatMap(_.assignments))
      .forall(_.key.isInstanceOf[Attribute])
    if (assignsColumns) {
      Some(MergeIntoClauses(
        sourceDF.queryExecution.analyzed.output,
        targetOutput,
        mergeInto.matchedActions.map {
          case update: UpdateAction => MergeIntoClause(update.condition.map(onSourceRows), Some(values(update.assignments, attr => attr)))
          case action => MergeIntoClause(action.condition.map(onSourceRows), None)
        },
        insertingActions.map { insert =>
          MergeIntoClause(insert.condition.map(onSourceRows), Some(values(insert.assignments, attr => Literal(null, attr.dataType))))
        }))
    } else {
      None
    }
  }

  /**
   * Writes the statement with its clauses evaluated on the rows of the write, with no payload class and no record
   * merger of its own, which the DataFrame write path does for the statements it supports that way. False when
   * that path does not take the write, and nothing is written then.
   */
  private def writeWithClauses(sourceDF: DataFrame, payloadParameters: Map[String, String]): Boolean = {
    val pathEnabled = DataFrameWritePath.isAvailable && payloadParameters.getOrElse(
      DATAFRAME_WRITE_PATH_ENABLE.key, DATAFRAME_WRITE_PATH_ENABLE.defaultValue.toString).toBoolean
    val clauses = if (pathEnabled) mergeIntoClauses(sourceDF) else None
    clauses.exists { mergeClauses =>
      val parameters = buildMergeIntoConfig(hoodieCatalogTable, evaluatesClausesInPayload = false)
      val writeParams = parameters +
        (OPERATION.key -> getOperationType(parameters)) +
        (HoodieWriteConfig.WRITE_SCHEMA_OVERRIDE.key -> getTableSchema.toString) +
        (DataSourceWriteOptions.TABLE_TYPE.key -> targetTableType) +
        // The source rows of a key are combined before the clauses are evaluated: the one with the greatest ordering
        // value stays under event time ordering, and the last one of the source otherwise.
        (HoodieWriteConfig.COMBINE_BEFORE_UPSERT.key -> "true") ++
        matchedRecordOptions(parameters)
      val (structName, namespace) = HoodieSchemaConversionUtils.getRecordNameAndNamespace(hoodieCatalogTable.tableName)
      val schema = convertStructTypeToHoodieSchema(hoodieCatalogTable.tableSchema, structName, namespace)
      val written = HoodieSparkSqlWriter.writeMergeIntoClauses(sparkSession.sqlContext, writeParams, sourceDF,
        Option.apply(schema), mergeClauses)
      written.foreach { case (success, commitInstantTime, _, _, _, _) => reportCommit(success, commitInstantTime) }
      written.isDefined
    }
  }

  /**
   * The write options for the records the source records match: whether an update moves one off the partition it is
   * looked up in, and whether more than one source record matching one fails the write.
   */
  private def matchedRecordOptions(parameters: Map[String, String]): Map[String, String] = {
    val asksForCheck = asksForCardinalityCheck(parameters)
    Map(
      HoodieWriteConfig.SPARK_SQL_MERGE_INTO_MOVES_RECORDS_KEY -> movesRecordsOffLookup(parameters).toString,
      HoodieWriteConfig.UPSERT_FAIL_ON_MULTIPLE_MATCHES.key -> (asksForCheck && indexSupportsCardinalityCheck(parameters)).toString) ++
      // The check combines the source records of a key the table does not hold only with this on, which a table
      // without ordering fields leaves off. Without the check, it keeps them from becoming two rows of the key.
      (if (asksForCheck) Map(HoodieWriteConfig.COMBINE_BEFORE_UPSERT.key -> "true") else Map.empty)
  }

  private def reportCommit(success: Boolean, commitInstantTime: org.apache.hudi.common.util.Option[String]): Unit = {
    if (!success) {
      throw new HoodieException("Merge into Hoodie table command failed")
    }
    if (commitInstantTime.isPresent) {
      updateCommitMetrics(metrics, hoodieCatalogTable.metaClient, commitInstantTime.get())
    }
  }

  /** Posts the metrics of the statement, which the driver sets from its commit, to the SQL execution it runs in. */
  private def postMetrics(): Unit = SQLMetrics.postDriverMetricUpdates(sparkSession.sparkContext,
    sparkSession.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY), metrics.values.toSeq)

  /**
   * Execute the update and delete action. All the matched and not-matched actions will
   * execute in one upsert write operation. We pushed down the matched condition and assignment
   * expressions to the ExpressionPayload#combineAndGetUpdateValue and the not matched
   * expressions to the ExpressionPayload#getInsertValue.
   */
  private def executeUpsert(sourceDF: DataFrame, parameters: Map[String, String]): Unit = {
    // The payload takes the condition of a single deleting action.
    if (deletingActions.length > 1) {
      throw new HoodieAnalysisException(s"Only one deleting action is supported in MERGE INTO statement (provided ${deletingActions.length})")
    }
    // Source data doesn't carry custom Hudi logical-type metadata (hudi_type, e.g. VECTOR/BLOB);
    // restore it from the catalog schema so downstream Avro conversion emits the right branch.
    val enrichedSourceSchema = HoodieSchemaConversionUtils.alignSchemaWithCatalog(
      sourceDF.schema,
      hoodieCatalogTable.tableSchemaWithoutMetaFields,
      sparkSession.sessionState.conf.caseSensitiveAnalysis,
      alignNullability = false)
    val enrichedSourceDF = sparkAdapter.getUnsafeUtils.createDataFrameFromRDD(
      sparkSession, sourceDF.queryExecution.toRdd, enrichedSourceSchema)

    val operation: String = getOperationType(parameters)
    // Append the table schema to the parameters. In the case of merge into, the schema of projectedJoinedDF
    // may be different from the target table, because the are transform logical in the update or
    // insert actions.
    val fullSchema = getTableSchema
    var writeParams = parameters +
      (OPERATION.key -> operation) +
      (HoodieWriteConfig.WRITE_SCHEMA_OVERRIDE.key -> fullSchema.toString) +
      (DataSourceWriteOptions.TABLE_TYPE.key -> targetTableType)

    // Only enable writing partial updates to data blocks for upserts to MOR tables,
    // when ENABLE_MERGE_INTO_PARTIAL_UPDATES is set to true,
    // and not all fields are updated
    val writePartialUpdates = if (isPartialUpdateActionForMOR(parameters)) {
      val updatedFieldSet = getUpdatedFields(updatingActions.map(a => a.assignments))
      // Only enable partial updates if not all fields are updated
      if (!areAllFieldsUpdated(updatedFieldSet)) {
        val orderedUpdatedFieldSeq = getOrderedUpdatedFields(updatedFieldSet)
        writeParams ++= Seq(
          WRITE_PARTIAL_UPDATE_SCHEMA.key ->
            HoodieSchemaUtils.generateProjectionSchema(fullSchema, orderedUpdatedFieldSeq.asJava).toString
        )
        true
      } else {
        false
      }
    } else {
      false
    }

    // validate that we can support partial updates
    if (writePartialUpdates) {
      if (hoodieCatalogTable.tableConfig.getBootstrapBasePath.isPresent) {
        throw new HoodieNotSupportedException(
          "Partial updates are not supported for bootstrap tables. " + userGuideString)
      }

      if (!hoodieCatalogTable.tableConfig.populateMetaFields()) {
        throw new HoodieNotSupportedException(
          "Partial updates are not supported for virtual key tables. " + userGuideString)
      }

      if (parameters.getOrElse(DataSourceReadOptions.SCHEMA_EVOLUTION_ENABLED.key(),
        DataSourceReadOptions.SCHEMA_EVOLUTION_ENABLED.defaultValue().toString).toBoolean) {
        throw new HoodieNotSupportedException(
          "Partial updates are not supported for tables with schema on read evolution. " + userGuideString)
      }
    }

    val movedRecords = movedRecordClauses(parameters)
    def clauseCondition(condition: Option[Expression]): Option[Expression] =
      movedRecords.map(_.otherwise(condition)).getOrElse(condition)

    writeParams ++= Seq(
      // Append (encoded) updating actions
      PAYLOAD_UPDATE_CONDITION_AND_ASSIGNMENTS ->
        // NOTE: For updating clause we allow partial assignments, where only some of the fields of the target
        //       table's records are updated (w/ the missing ones keeping their existing values)
        serializeConditionalAssignments(updatingConditionsAndAssignments.map { case (condition, assignments) =>
          (clauseCondition(condition), assignments)
        },
          parameters,
          partialAssignmentMode = Some(PartialAssignmentMode.ORIGINAL_VALUE),
          keepUpdatedFieldsOnly = writePartialUpdates),
      // Append (encoded) inserting actions
      PAYLOAD_INSERT_CONDITION_AND_ASSIGNMENTS ->
        encodeAsBase64String(
          bindConditionalAssignments(insertingActions.map(a => (clauseCondition(a.condition), a.assignments)),
            parameters,
            partialAssignmentMode = Some(PartialAssignmentMode.NULL_VALUE),
            keepUpdatedFieldsOnly = false,
            validator = validateInsertingAssignmentExpression) ++ movedRecords.map(_.insert))
    )

    // Append (encoded) deleting actions
    val deleteCondition = deletingActions.headOption.map(_.condition)
    writeParams ++= movedRecords.map(clauses => Some(clauses.delete(deleteCondition))).getOrElse(deleteCondition).map { condition =>
      PAYLOAD_DELETE_CONDITION -> serializeConditionalAssignments(Seq(condition -> Seq.empty),
        parameters, keepUpdatedFieldsOnly = false)
    }.toSeq

    // Append
    //  - Original [[sourceTable]] (Avro) schema
    //  - Schema of the expected "joined" output of the [[sourceTable]] and [[targetTable]]
    writeParams ++= Seq(
      PAYLOAD_RECORD_AVRO_SCHEMA ->
        HoodieSchemaUtils.removeMetadataFields(
          HoodieSchemaConversionUtils.convertUserStructTypeToHoodieSchema(enrichedSourceDF.schema, "record", "")).toString,
      PAYLOAD_EXPECTED_COMBINED_SCHEMA -> encodeAsBase64String(toStructType(joinedExpectedOutput(parameters)))
    )

    // Append original payload class
    writeParams ++= Seq(
      PAYLOAD_ORIGINAL_AVRO_PAYLOAD -> hoodieCatalogTable.tableConfig.getPayloadClass
    )

    writeParams ++= matchedRecordOptions(parameters)

    val (structName, namespace) = HoodieSchemaConversionUtils.getRecordNameAndNamespace(hoodieCatalogTable.tableName)
    val schema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(hoodieCatalogTable.tableSchema, structName, namespace)
    val (success, commitInstantTime, _, _, _, _) = try {
      HoodieSparkSqlWriter.write(sparkSession.sqlContext, SaveMode.Append, writeParams, enrichedSourceDF,
        schemaFromCatalog = Option.apply(schema))
    } catch {
      case e: Exception if movedRecordCheckFailure(e).isDefined => throw new HoodieException(movedRecordCheckFailure(e).get, e)
      case e: Exception => throw findMultipleMatchesException(e).map { multipleMatches =>
        sparkAdapter.mergeCardinalityViolation(new HoodieMultipleMatchesException(multipleMatches.getRecordKey,
          "MERGE statement matched a single row from the target table with multiple rows of the source table, "
            + s"for record key ${multipleMatches.getRecordKey}. Set ${MERGE_INTO_CARDINALITY_CHECK.key} "
            + "to false to combine those source rows into one update instead.", e))
      }.getOrElse(e)
    }
    reportCommit(success, commitInstantTime)
  }

  /**
   * Whether more than one source row matching the same target row fails the statement. As in Spark, that applies
   * when a matched clause other than a single unconditional delete can act on the target row. Unless set, the check
   * is on only for a table of a non-native table format, as a native table combined such source rows before it. The
   * format is the one the table loads, which is native for a name that no table format implementation answers to.
   */
  private def asksForCardinalityCheck(parameters: Map[String, String]): Boolean = {
    parameters.get(MERGE_INTO_CARDINALITY_CHECK.key).map(_.toBoolean).getOrElse(
      hoodieCatalogTable.metaClient.getTableFormat.getName != NativeTableFormat.TABLE_FORMAT) &&
      (mergeInto.matchedActions match {
        case Seq() => false
        case Seq(DeleteAction(None)) => false
        case _ => true
      })
  }

  /**
   * Whether the index of the write locates a source record only at the target records it matches. The write of a table
   * without a record key takes the locations from the join. An index class takes precedence over the index type, and
   * whether it supports the check is not known. The index types listed do not, see
   * [[HoodieIndex#locatesOnlyMatchingRecords]].
   */
  private def indexSupportsCardinalityCheck(parameters: Map[String, String]): Boolean =
    !hasPrimaryKey() ||
      (indexClass(parameters).isEmpty && !Seq(HoodieIndex.IndexType.BUCKET, HoodieIndex.IndexType.RECORD_LEVEL_INDEX)
        .exists(indexType => parameters.get(HoodieIndexConfig.INDEX_TYPE.key).contains(indexType.name)))

  private def indexClass(parameters: Map[String, String]): Option[String] =
    parameters.get(HoodieIndexConfig.INDEX_CLASS_NAME.key).filter(_.nonEmpty)

  /**
   * Fails a statement that sets the check when the write cannot run it, or when the upsert that the check needs would
   * not insert a source record that matches no target record.
   */
  private def checkCardinalityCheckSupported(parameters: Map[String, String]): Unit = {
    if (parameters.get(MERGE_INTO_CARDINALITY_CHECK.key).exists(_.toBoolean) && asksForCardinalityCheck(parameters)) {
      val unsupported = if (!indexSupportsCardinalityCheck(parameters)) {
        Some(indexClass(parameters).map(name => s"with the index class $name")
          .getOrElse(s"with the index type ${parameters(HoodieIndexConfig.INDEX_TYPE.key)}"))
      } else if (upsertMissesInsertsOfDeletedKeys(parameters)) {
        Some("for a statement with insert clauses whose only matched clause is a conditional delete, on a merge-on-read table "
          + "without ordering fields and with a SIMPLE or BLOOM index")
      } else {
        None
      }
      unsupported.foreach { reason =>
        throw new HoodieNotSupportedException(s"${MERGE_INTO_CARDINALITY_CHECK.key} is not supported $reason. "
          + "Set it to false to run the MERGE INTO without the check.")
      }
    }
  }

  /**
   * Whether asking for the check makes an upsert of a statement whose upsert would not insert a source record that
   * matches no target record. On a merge-on-read table, the simple and bloom indexes locate a key deleted in a log
   * file, and the append to the log files then evaluates the matched clauses on the source record. The global indexes
   * read the located records and find the key deleted.
   */
  private def upsertMissesInsertsOfDeletedKeys(parameters: Map[String, String]): Boolean =
    targetTableType == MOR_TABLE_TYPE_OPT_VAL && hasPrimaryKey() && updatingActions.isEmpty && insertingActions.nonEmpty &&
      StringUtils.isNullOrEmpty(ConfigUtils.getOrderingFieldsStrDuringWrite(parameters.asJava)) &&
      Seq(HoodieIndex.IndexType.SIMPLE, HoodieIndex.IndexType.BLOOM).exists(
        _.name == parameters.getOrElse(HoodieIndexConfig.INDEX_TYPE.key, HoodieIndex.IndexType.SIMPLE.name))

  private def isPartialUpdateActionForMOR(parameters: Map[String, String]) = {
    (evaluatesMatchedClausesOnSourceOnly
      && UPSERT_OPERATION_OPT_VAL == getOperationType(parameters)
      && parameters.getOrElse(
      ENABLE_MERGE_INTO_PARTIAL_UPDATES.key,
      ENABLE_MERGE_INTO_PARTIAL_UPDATES.defaultValue.toString).toBoolean
      && updatingActions.nonEmpty
      // Partial update is enabled only for table version >= 8
      && (parameters.getOrElse(HoodieWriteConfig.WRITE_TABLE_VERSION.key, HoodieTableVersion.current().versionCode().toString).toInt
      >= HoodieTableVersion.EIGHT.versionCode())
      // Partial update is disabled when global index is used.
      // After HUDI-9257 is done, we can remove this limitation.
      && !useGlobalIndex(parameters)
      // Partial update is disabled when custom merge mode is set.
      && !useCustomMergeMode(parameters)
      // Partial update is disabled when partialUpdateMode is set.
      && getPartialUpdateMode(parameters).isEmpty)
  }

  /**
   * A table with record key(s) is upserted when the statement has an update clause, or as
   * [[upsertsWithoutUpdateClause]] says. A table without record key(s) is upserted when the statement has a matched
   * clause: a source record matching the table carries the location of its target record, which only the upsert
   * applies the clause to.
   */
  private def getOperationType(parameters: Map[String, String]) = {
    val upserts = if (hasPrimaryKey()) updatingActions.nonEmpty || upsertsWithoutUpdateClause else mergeInto.matchedActions.nonEmpty
    // The cardinality check runs on the records an upsert locates
    if (StringUtils.isNullOrEmpty(ConfigUtils.getOrderingFieldsStrDuringWrite(parameters.asJava))
      && !upserts && !asksForCardinalityCheck(parameters)) {
      INSERT_OPERATION_OPT_VAL
    } else {
      UPSERT_OPERATION_OPT_VAL
    }
  }

  private def getTableSchema: HoodieSchema = {
    val (structName, nameSpace) = HoodieSchemaConversionUtils
      .getRecordNameAndNamespace(hoodieCatalogTable.tableName)
    HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(
      new StructType(targetTableSchema), structName, nameSpace)
  }

  /**
   * @param conditionalAssignments Conditional assignments.
   * @return Updated fields based on the conditional assignments in the MERGE INTO statement.
   */
  private def getUpdatedFields(conditionalAssignments: Seq[Seq[Assignment]]): Set[Attribute] = {
    {
      conditionalAssignments.flatMap {
        case assignments =>
          // Extract all fields that are updated through the assignments
          if (assignments.nonEmpty) {
            assignments.map {
              case Assignment(attr: Attribute, _) => attr
              case a =>
                throw new HoodieAnalysisException(s"Only assignments of the form `t.field = ...` are supported at the moment (provided: `${a.sql}`)")
            }
          } else {
            Seq.empty
          }
      }
    }.toSet
  }

  /**
   * @param updatedFieldSet Updated fields based on the conditional assignments in the MERGE INTO statement.
   * @return {@code true} if the updated fields covers all fields in the table schema;
   *         {@code false} otherwise.
   */
  private def areAllFieldsUpdated(updatedFieldSet: Set[Attribute]): Boolean = {
    !mergeInto.targetTable.output
      .filterNot(attr => isMetaField(attr.name)).exists { tableAttr =>
      !updatedFieldSet.exists(attr => attributeEquals(attr, tableAttr))
    }
  }

  /**
   * @param updatedFieldSet Set of fields updated.
   * @return Ordered updated fields based on the target table schema.
   */
  private def getOrderedUpdatedFields(updatedFieldSet: Set[Attribute]): Seq[String] = {
    // Reorder the assignments to follow the ordering of the target table
    mergeInto.targetTable.output
      .filterNot(attr => isMetaField(attr.name))
      .filter { tableAttr =>
        updatedFieldSet.exists(attr => attributeEquals(attr, tableAttr))
      }
      .map(attr => attr.name)
  }

  /**
   * Binds and serializes sequence of [[(Expression, Seq[Expression])]] where
   * <ul>
   * <li>First [[Expression]] designates condition (in update/insert clause)</li>
   * <li>Second [[Seq[Expression] ]] designates individual column assignments (in update/insert clause)</li>
   * </ul>
   *
   * Such that
   * <ol>
   * <li>All expressions are bound against expected payload layout (and ready to be code-gen'd)</li>
   * <li>Serialized into Base64 string to be subsequently passed to [[ExpressionPayload]]</li>
   * </ol>
   *
   * When [[keepUpdatedFieldsOnly]] is false, all fields in the target table schema have
   * corresponding assignments from the generation; When [[keepUpdatedFieldsOnly]] is true,
   * i.e., for partial updates, only the fields as the assignees of the assignments have
   * corresponding assignments, so that the generated records for updates only contain
   * updated fields, to be written to the log files in a MOR table.
   */
  private def serializeConditionalAssignments(conditionalAssignments: Seq[(Option[Expression], Seq[Assignment])],
                                              props: Map[String, String],
                                              partialAssignmentMode: Option[PartialAssignmentMode] = None,
                                              keepUpdatedFieldsOnly: Boolean,
                                              validator: Expression => Unit = scalaFunction1Noop): String =
    encodeAsBase64String(
      bindConditionalAssignments(conditionalAssignments, props, partialAssignmentMode, keepUpdatedFieldsOnly, validator))

  private def bindConditionalAssignments(conditionalAssignments: Seq[(Option[Expression], Seq[Assignment])],
                                         props: Map[String, String],
                                         partialAssignmentMode: Option[PartialAssignmentMode],
                                         keepUpdatedFieldsOnly: Boolean,
                                         validator: Expression => Unit): Map[Expression, Seq[Alias]] = {
    val boundConditionalAssignments =
      conditionalAssignments.map {
        case (condition, assignments) =>
          val boundCondition = condition.map(bindReferences(_, props)).getOrElse(Literal.create(true, BooleanType))
          // NOTE: For deleting actions there's no assignments provided and no re-ordering is required.
          //       All other actions are expected to provide assignments correspondent to every field
          //       of the [[targetTable]] being assigned
          val reorderedAssignments = if (assignments.nonEmpty) {
            alignAssignments(assignments, partialAssignmentMode, keepUpdatedFieldsOnly)
          } else {
            Seq.empty
          }
          // NOTE: We need to re-order assignments to follow the ordering of the attributes
          //       of the target table, such that the resulting output produced after execution
          //       of these expressions could be inserted into the target table as is
          val boundAssignmentExprs = reorderedAssignments.map {
            case Assignment(attr: Attribute, value) =>
              val boundExpr = bindReferences(value, props)
              validator(boundExpr)
              // Alias resulting expression w/ target table's expected column name, as well as
              // do casting if necessary
              Alias(castIfNeeded(boundExpr, attr.dataType), attr.name)()
            }

          boundCondition -> boundAssignmentExprs
      }
    // The payload applies the first clause whose condition holds, so keep the clauses in the order
    // written, keeping the first of the clauses that share a condition
    boundConditionalAssignments.foldLeft(ListMap.empty[Expression, Seq[Alias]]) {
      case (clauses, (condition, assignments)) =>
        if (clauses.contains(condition)) clauses else clauses + (condition -> assignments)
    }
  }

  /**
   * Re-orders assignment expressions to adhere to the ordering of that of [[targetTable]]
   */
  private def alignAssignments(assignments: Seq[Assignment],
                               partialAssignmentMode: Option[PartialAssignmentMode],
                               keepUpdatedFieldsOnly: Boolean): Seq[Assignment] = {
    val attr2Assignments = assignments.map {
      case assign@Assignment(attr: Attribute, _) => attr -> assign
      case a =>
        throw new HoodieAnalysisException(s"Only assignments of the form `t.field = ...` are supported at the moment (provided: `${a.sql}`)")
    }

    // Reorder the assignments to follow the ordering of the target table
    if (keepUpdatedFieldsOnly) {
      mergeInto.targetTable.output
        .map(attr =>
          attr2Assignments.find(tuple => attributeEquals(tuple._1, attr))
        )
        .filter(e => e.nonEmpty)
        .map(e => e.get._2)
    } else {
      mergeInto.targetTable.output
        .filterNot(attr => isMetaField(attr.name))
        .map { attr =>
          attr2Assignments.find(tuple => attributeEquals(tuple._1, attr)) match {
            case Some((_, assignment)) => assignment
            case None =>
              // In case partial assignments are allowed and there's no corresponding conditional assignment,
              // create a self-assignment for the target table's attribute
              partialAssignmentMode match {
                case Some(mode) =>
                  mode match {
                    case PartialAssignmentMode.NULL_VALUE =>
                      Assignment(attr, Literal(null))
                    case PartialAssignmentMode.ORIGINAL_VALUE =>
                      if (evaluatesMatchedClausesOnSourceOnly) {
                        Assignment(attr, Literal(null))
                      } else {
                        Assignment(attr, attr)
                      }
                    case PartialAssignmentMode.DEFAULT_VALUE =>
                      Assignment(attr, Literal.default(attr.dataType))
                  }
                case _ =>
                  throw new HoodieAnalysisException(s"Assignment expressions have to assign every attribute of target table " +
                    s"(provided: `${assignments.map(_.sql).mkString(",")}`)")
              }
          }
        }
    }
  }

  /**
   * Binds existing [[AttributeReference]]s (converting them into [[BoundReference]]s) against
   * expected combined payload of
   *
   * <ol>
   *   <li>Source table record, joined w/</li>
   *   <li>Target table record</li>
   * </ol>
   *
   * NOTE: PLEASE READ CAREFULLY BEFORE CHANGING
   *       This has to be in sync w/ [[ExpressionPayload]] that is actually performing comnbining of the
   *       records producing final payload being persisted.
   *
   * Joining is necessary to handle the case of the records being _updated_ (when record is present in
   * both target and the source tables), since MIT statement allows resulting record to be
   * an amalgamation of both existing and incoming records (for ex, partially updated).
   *
   * For newly inserted records, since no prior record exist in the target table, we're only going to
   * use source payload to produce the resulting record -- hence, source dataset output is the left
   * prefix of this join.
   *
   * Binding is necessary for [[ExpressionPayload]] to use the code-gen to effectively perform
   * handling of the records (combining updated records, as well as producing new records to be inserted)
   */
  private def bindReferences(expr: Expression, props: Map[String, String]): Expression = {
    // NOTE: Since original source dataset could be augmented w/ additional columns (please
    //       check its corresponding java-doc for more details) we have to get up-to-date list
    //       of its output attributes
    val joinedExpectedOutputAttributes = joinedExpectedOutput(props)
    val rangeCheckedExpr = expr.transform {
      case attr: AttributeReference if rangeCheckedKeyIds.contains(attr.exprId) => attr.withExprId(rangeCheckedKeyIds(attr.exprId))
    }

    bindReference(rangeCheckedExpr, joinedExpectedOutputAttributes, allowFailures = false)
  }

  /**
   * Output of the expected (left) join of the a) [[sourceTable]] dataset (potentially amended w/ primary-key,
   * ordering columns) with b) existing [[targetTable]]
   */
  private def joinedExpectedOutput(props: Map[String, String]): Seq[Attribute] = {
    // NOTE: We're relying on [[sourceDataset]] here instead of [[mergeInto.sourceTable]],
    //       as it could be amended to add missing primary-key and/or ordering columns.
    //       Please check [[sourceDataset]] scala-doc for more details
    (getProcessedInputDf(props).queryExecution.analyzed.output ++ mergeInto.targetTable.output).filterNot(a => isMetaField(a.name))
  }

  private def validateInsertingAssignmentExpression(expr: Expression): Unit = {
    val sourceTableOutput = mergeInto.sourceTable.output
    expr.collect { case br: BoundReference => br }
      .foreach(br => {
        if (br.ordinal >= sourceTableOutput.length) {
          throw new HoodieAnalysisException(s"Expressions in insert clause of the MERGE INTO statement can only reference " +
            s"source table attributes (ordinal ${br.ordinal}, total attributes in the source table ${sourceTableOutput.length})")
        }
      })
  }

  /**
   * Create the config for hoodie writer.
   */
  private def buildMergeIntoConfig(hoodieCatalogTable: HoodieCatalogTable,
                                   evaluatesClausesInPayload: Boolean = true): Map[String, String] = {
    val tableId = hoodieCatalogTable.table.identifier
    val targetTableDb = tableId.database.getOrElse("default")
    val targetTableName = tableId.identifier
    val path = hoodieCatalogTable.tableLocation
    val tableConfig = hoodieCatalogTable.tableConfig
    val tableSchema = hoodieCatalogTable.tableSchema
    val partitionColumns = tableConfig.getPartitionFieldProp.split(",").map(_.toLowerCase)
    val partitionSchema = StructType(tableSchema.filter(f => partitionColumns.contains(f.name)))

    // NOTE: Here we fallback to "" to make sure that null value is not overridden with
    // default value ("ts")
    // TODO(HUDI-3456) clean up
    val orderingFieldsAsString = String.join(",", hoodieCatalogTable.orderingFields)
    val hiveSyncConfig = buildHiveSyncConfig(sparkSession, hoodieCatalogTable, tableConfig)
    // for pkless tables, we need to enable optimized merge
    val isPrimaryKeylessTable = !hasPrimaryKey()
    val keyGeneratorClassName = if (isPrimaryKeylessTable) {
      classOf[MergeIntoKeyGenerator].getCanonicalName
    } else {
      classOf[SqlKeyGenerator].getCanonicalName
    }

    val overridingOpts = Map(
      "path" -> path,
      RECORDKEY_FIELD.key -> tableConfig.getRawRecordKeyFieldProp,
      HoodieTableConfig.ORDERING_FIELDS.key -> orderingFieldsAsString,
      TBL_NAME.key -> hoodieCatalogTable.tableName,
      PARTITIONPATH_FIELD.key -> getPartitionPathFieldWriteConfig(
        tableConfig.getKeyGeneratorClassName, tableConfig.getPartitionFieldProp, hoodieCatalogTable),
      HIVE_STYLE_PARTITIONING.key -> tableConfig.getHiveStylePartitioningEnable,
      URL_ENCODE_PARTITIONING.key -> tableConfig.getUrlEncodePartitioning,
      KEYGENERATOR_CLASS_NAME.key -> keyGeneratorClassName,
      SqlKeyGenerator.ORIGINAL_KEYGEN_CLASS_NAME -> tableConfig.getKeyGeneratorClassName,
      HoodieSyncConfig.META_SYNC_ENABLED.key -> hiveSyncConfig.getString(HoodieSyncConfig.META_SYNC_ENABLED.key),
      HiveSyncConfigHolder.HIVE_SYNC_ENABLED.key -> hiveSyncConfig.getString(HiveSyncConfigHolder.HIVE_SYNC_ENABLED.key),
      HiveSyncConfigHolder.HIVE_SYNC_MODE.key -> hiveSyncConfig.getString(HiveSyncConfigHolder.HIVE_SYNC_MODE),
      HoodieSyncConfig.META_SYNC_DATABASE_NAME.key -> targetTableDb,
      HoodieSyncConfig.META_SYNC_TABLE_NAME.key -> targetTableName,
      HiveSyncConfigHolder.HIVE_SUPPORT_TIMESTAMP_TYPE.key -> hiveSyncConfig.getBoolean(HiveSyncConfigHolder.HIVE_SUPPORT_TIMESTAMP_TYPE).toString,
      HoodieSyncConfig.META_SYNC_PARTITION_FIELDS.key -> tableConfig.getPartitionFieldProp,
      HoodieSyncConfig.META_SYNC_PARTITION_EXTRACTOR_CLASS.key -> hiveSyncConfig.getString(HoodieSyncConfig.META_SYNC_PARTITION_EXTRACTOR_CLASS),
      SqlKeyGenerator.PARTITION_SCHEMA -> partitionSchema.toDDL,
      HoodieWriteConfig.RECORD_MERGE_MODE.key() -> recordMergeMode.name(),

      // NOTE: We have to explicitly override following configs to make sure no schema validation is performed
      //       as schema of the incoming dataset might be diverging from the table's schema (full schemas'
      //       compatibility b/w table's schema and incoming one is not necessary in this case since we can
      //       be cherry-picking only selected columns from the incoming dataset to be inserted/updated in the
      //       target table, ie partially updating)
      AVRO_SCHEMA_VALIDATE_ENABLE.key -> "false",
      RECONCILE_SCHEMA.key -> "false",
      CANONICALIZE_SCHEMA.key -> "false",
      SCHEMA_ALLOW_AUTO_EVOLUTION_COLUMN_DROP.key -> "true",
      HoodieSparkSqlWriter.SQL_MERGE_INTO_WRITES.key -> "true",
      // Only primary keyless table requires prepped keys and upsert
      HoodieWriteConfig.SPARK_SQL_MERGE_INTO_PREPPED_KEY -> isPrimaryKeylessTable.toString,
      HoodieWriteConfig.SPARK_SQL_MERGE_INTO_READS_TARGET_KEY -> readsTargetRecordsOnWrite.toString,
      HoodieWriteConfig.COMBINE_BEFORE_UPSERT.key() -> (!StringUtils.isNullOrEmpty(orderingFieldsAsString)).toString
    ) ++ (if (evaluatesClausesInPayload) {
      Map(
        PAYLOAD_CLASS_NAME.key -> classOf[ExpressionPayload].getCanonicalName,
        RECORD_MERGE_IMPL_CLASSES.key -> classOf[HoodieAvroRecordMerger].getName,
        RECORD_MERGE_STRATEGY_ID.key() -> HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID)
    } else {
      Map.empty
    })

    val opts = combineOptions(hoodieCatalogTable, tableConfig, sparkSession.sessionState.conf,
      defaultOpts = Map.empty, overridingOpts = overridingOpts)
    opts + (HoodieWriteConfig.SPARK_SQL_MERGE_INTO_FAILS_ON_DUPLICATE_INSERTS_KEY -> failsOnDuplicateInserts(opts).toString)
  }

  /**
   * Whether the write fails when more than one record that the not-matched clauses insert has a record key. A
   * statement without an update clause on a table with record key(s) and without an ordering field inserted its
   * source records with the insert operation, which checks the inserted record keys under the duplicate policy of
   * the table, so its upsert checks them the same way. A statement that is still inserted is checked by the insert.
   */
  private def failsOnDuplicateInserts(opts: Map[String, String]): Boolean = {
    lazy val hoodieConfig = HoodieWriterUtils.convertMapToHoodieConfig(opts)
    upsertsWithoutUpdateClause && updatingActions.isEmpty && insertingActions.nonEmpty &&
      StringUtils.isNullOrEmpty(ConfigUtils.getOrderingFieldsStrDuringWrite(opts.asJava)) &&
      (HoodieSparkSqlWriterInternal.shouldFailWhenDuplicatesFound(hoodieConfig) ||
        HoodieSparkSqlWriterInternal.failsOnDuplicatesByDefault(hoodieConfig, hoodieCatalogTable.metaClient))
  }

  def validate(props: Map[String, String]): Unit = {
    checkUpdatingActions(updatingActions, props)
    checkInsertingActions(insertingActions, props)
    checkDeletingActions(deletingActions, props)
    checkMatchedConditions()
    checkInsertsOfReadTargetStatement(props)
    checkPartitionAssignments(props)
    checkCardinalityCheckSupported(props)
  }

  /**
   * A write that reads the target records cannot tell a new key that the bucket index locates in an existing bucket
   * from a key deleted there, and writes neither unless records are ordered by commit time, or by event time without
   * an ordering field.
   */
  private def checkInsertsOfReadTargetStatement(props: Map[String, String]): Unit = {
    if (readsTargetRecordsOnWrite && insertingActions.nonEmpty && !insertsAtDeletedKeyLocation
      && props.get(HoodieIndexConfig.INDEX_TYPE.key).contains(HoodieIndex.IndexType.BUCKET.name)) {
      throw new HoodieNotSupportedException("A WHEN NOT MATCHED clause of a MERGE INTO whose WHEN MATCHED clauses refer to "
        + "fields of the target table is only supported with commit time ordering, or event time ordering without an "
        + "ordering field, on a merge-on-read table with the bucket index.")
    }
  }

  /**
   * A write that evaluates the matched clauses on the source record alone cannot evaluate a condition on a field
   * of the target table, which is left to a merge-on-read table without a record key: its source records are
   * written with the locations the join with the table gives them, without the records they match.
   */
  private def checkMatchedConditions(): Unit = {
    if (evaluatesMatchedClausesOnSourceOnly) {
      val targetAttrs = mergeInto.matchedActions.flatMap(_.condition).flatMap(_.collect {
        case attr: AttributeReference if mergeInto.targetTable.outputSet.contains(attr) => attr
      })
      if (targetAttrs.nonEmpty) {
        throw new HoodieAnalysisException(
          s"Target table's field(${targetAttrs.map(_.name).distinct.mkString(",")}) cannot be used in the condition of " +
            "a WHEN MATCHED clause for MOR table without a record key, as the source records are written without the " +
            "records they match. Join the target table in the source query and use the field from the source instead.")
      }
    }
  }

  /**
   * Refuses an update clause that gives a partition column of a table with a record key another value
   * than the source value its record is looked up under. A non-global index finds the record in that
   * partition only and writes it back there, holding the new value, and so does a global index that does not
   * update the partition path, which re-keys the record onto the partition it is in.
   */
  private def checkPartitionAssignments(props: Map[String, String]): Unit = {
    val movesRecordsOrCustomIndex = useGlobalIndex(props) ||
      !StringUtils.isNullOrEmpty(props.getOrElse(HoodieIndexConfig.INDEX_CLASS_NAME.key, ""))
    if (hasPrimaryKey() && hoodieCatalogTable.partitionFields.nonEmpty && !movesRecordsOrCustomIndex) {
      partitionAssignmentsOffLookup.headOption.foreach { case (attr, lookup) =>
        throw new HoodieAnalysisException(s"Detected disallowed assignment clause in MERGE INTO statement for " +
          s"partition field `${attr.name}` for table `${hoodieCatalogTable.table.qualifiedName}`: only `${lookup.sql}`, " +
          "the value the record is looked up under, can be assigned, as the index of the table does not move " +
          "records across partitions.")
      }
    }
  }

  /**
   * The partition columns that an update clause gives another value than the source value their record is looked
   * up under, each with that source value.
   */
  private def partitionAssignmentsOffLookup: Seq[(Attribute, Expression)] = {
    val partitionAssignments = updatingActions.flatMap(_.assignments).collect {
      case Assignment(attr: Attribute, value)
        if hoodieCatalogTable.partitionFields.exists(f => sparkSession.sessionState.conf.resolver(f, attr.name)) =>
        attr -> value
    }
    // The source values a record is looked up under are resolved only for a statement that assigns a partition
    // field, as a statement that does not, such as one that only deletes, need not read them from the source
    lazy val lookupExpressions = recordKeyAttributeToConditionExpression ++ partitionFieldsAssociatedExpressions
    partitionAssignments.flatMap { case (attr, value) =>
      lookupExpressions.find { case (target, _) => attributeEquals(target, attr) }
        .filter { case (_, lookup) =>
          !castIfNeeded(value, attr.dataType).semanticEquals(castIfNeeded(lookup, attr.dataType)) &&
            !value.semanticEquals(attr)
        }
        .map { case (_, lookup) => attr -> lookup }
    }
  }

  /**
   * Whether an update clause can move a record of a table with a record key to another partition than the one its
   * source record names, which a global index that updates the partition path does.
   * See [[HoodieWriteConfig.SPARK_SQL_MERGE_INTO_MOVES_RECORDS_KEY]].
   */
  private def movesRecordsOffLookup(props: Map[String, String]): Boolean =
    hasPrimaryKey() && hoodieCatalogTable.partitionFields.nonEmpty && useGlobalIndex(props) && partitionAssignmentsOffLookup.nonEmpty

  private def checkDeletingActions(deletingActions: Seq[DeleteAction], props: Map[String, String]): Unit = {
    // The delete of a merge-on-read table is written without the record it matches, and removes the key from a record
    // level index even when it loses to the record under the ordering
    if (deletingActions.nonEmpty && targetTableType == MOR_TABLE_TYPE_OPT_VAL
      && !props.get(HoodieWriteConfig.RECORD_MERGE_MODE.key).contains(RecordMergeMode.COMMIT_TIME_ORDERING.name)
      && writesRecordLevelIndex(props)) {
      throw new HoodieNotSupportedException("A WHEN MATCHED DELETE clause is only supported with commit time ordering "
        + "on a merge-on-read table that uses a record level index.")
    }
  }

  private def writesRecordLevelIndex(props: Map[String, String]): Boolean = {
    val javaProps = props.asJava.asInstanceOf[java.util.Map[String, Object]]
    props.get(HoodieIndexConfig.INDEX_TYPE.key).exists(recordLevelIndexTypes.contains) ||
      props.get(HoodieIndexConfig.INDEX_CLASS_NAME.key).exists(recordLevelIndexClasses.contains) ||
      getStringWithAltKeys(javaProps, HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP).toBoolean ||
      getStringWithAltKeys(javaProps, HoodieMetadataConfig.RECORD_LEVEL_INDEX_ENABLE_PROP).toBoolean ||
      hoodieCatalogTable.tableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX)
  }

  private def checkInsertingActions(insertActions: Seq[InsertAction], props: Map[String, String]): Unit = {
    insertActions.foreach(insert =>
      assert(insert.assignments.length <= targetTableSchema.length,
        s"The number of insert assignments[${insert.assignments.length}] must be less than or equal to the " +
          s"targetTable field size[${targetTableSchema.length}]"))
    // Ordering field and record key field must be present in the assignment clause of all insert actions for event time ordering mode.
    // Check has no effect if we don't have such fields in target table or we don't have insert actions
    // Please note we are relying on merge mode in the table config as writer merge mode is always "CUSTOM" for MIT.
    if (isEventTimeOrdering(props)) {
      insertActions.foreach(action =>
        validateTargetTableAttrExistsInAssignments(
          sparkSession.sessionState.conf.resolver,
          mergeInto.targetTable,
          hoodieCatalogTable.orderingFields.asScala.toSeq,
          "ordering field",
          action.assignments)
      )
    }
    insertActions.foreach(action =>
      validateTargetTableAttrExistsInAssignments(
        sparkSession.sessionState.conf.resolver,
        mergeInto.targetTable,
        hoodieCatalogTable.tableConfig.getRecordKeyFields.orElse(Array.empty),
        "record key field",
        action.assignments))

    val insertAssignments = insertActions.flatMap(_.assignments)
    checkSchemaMergeIntoCompatibility(insertAssignments, props)
  }

  private def isEventTimeOrdering(props: Map[String, String]) = {
    RecordMergeMode.EVENT_TIME_ORDERING.name()
      .equals(getStringWithAltKeys(props.asJava.asInstanceOf[java.util.Map[String, Object]],
        HoodieTableConfig.RECORD_MERGE_MODE))
  }

  /**
    * Check the merge into schema compatibility between the target table and the source table.
    * The merge into schema compatibility requires data type matching for the following fields:
    * 1. Partition key
    * 2. Primary key
    * 3. Ordering Fields
    *
    * @param assignments the assignment clause of the insert/update statement for figuring out
    *                    the mapping between the target table and the source table.
    */
  private def checkSchemaMergeIntoCompatibility(assignments: Seq[Assignment], props: Map[String, String]): Unit = {
    if (assignments.nonEmpty) {
      // Assert data type matching for partition key. Unresolvable is not an error here: this only
      // type-checks, per action, so a column supplied by the other clause looks unresolvable.
      // Resolvability is enforced by [[partitionFieldsAssociatedExpressions]].
      hoodieCatalogTable.partitionFields.foreach {
        partitionField => {
          try {
            val association = resolveFieldAssociationsBetweenSourceAndTarget(
              sparkSession.sessionState.conf.resolver,
              mergeInto.targetTable,
              mergeInto.sourceTable,
              Seq(partitionField),
              "partition key",
              assignments).head
            validateDataTypes(association._1, association._2, "Partition key")
          } catch {
            // Only catch AnalysisException from resolveFieldAssociationsBetweenSourceAndTarget
            case _: MergeIntoFieldResolutionException =>
          }
        }
      }
      val primaryAttributeAssociatedExpression: Array[(Attribute, Expression)] =
        resolveFieldAssociationsBetweenSourceAndTarget(
          sparkSession.sessionState.conf.resolver,
          mergeInto.targetTable,
          mergeInto.sourceTable,
          hoodieCatalogTable.primaryKeys,
          "primary key",
          assignments).toArray
      primaryAttributeAssociatedExpression.foreach { case (attr, expr) =>
        if (!isIntegralCast(expr.dataType, attr.dataType)) {
          validateDataTypes(attr, expr, "Primary key")
        }
      }
      if (isEventTimeOrdering(props)) {
        try {
          val associations = resolveFieldAssociationsBetweenSourceAndTarget(
            sparkSession.sessionState.conf.resolver,
            mergeInto.targetTable,
            mergeInto.sourceTable,
            hoodieCatalogTable.orderingFields.asScala.toSeq,
            "ordering field",
            assignments)
          associations.foreach(association => validateDataTypes(association._1, association._2, "Ordering field"))
        } catch {
          // Only catch AnalysisException from resolveFieldAssociationsBetweenSourceAndTarget
          case _: MergeIntoFieldResolutionException =>
        }
      }
    }
  }

  private def checkUpdatingActions(updateActions: Seq[UpdateAction], props: Map[String, String]): Unit = {
    if (hoodieCatalogTable.orderingFields.isEmpty && updateActions.nonEmpty) {
      logWarning(s"Updates without precombine can have nondeterministic behavior")
    }
    if (isEventTimeOrdering(props)) {
      // validate ordering fields are set for update
      updateActions.foreach(action =>
        validateTargetTableAttrExistsInAssignments(
          sparkSession.sessionState.conf.resolver,
          mergeInto.targetTable,
          hoodieCatalogTable.orderingFields.asScala.toSeq,
          "ordering field",
          action.assignments)
      )
    }
    updateActions.foreach(update =>
      assert(update.assignments.length <= targetTableSchema.length,
        s"The number of update assignments[${update.assignments.length}] must be less than or equal to the " +
          s"targetTable field size[${targetTableSchema.length}]"))

    val updateAssignments = updateActions.flatMap(_.assignments)
    checkSchemaMergeIntoCompatibility(updateAssignments, props)

    if (evaluatesMatchedClausesOnSourceOnly) {
      // For MOR table, the target table field cannot be the right-value in the update action.
      updateActions.foreach(update => {
        val targetAttrs = update.assignments.flatMap(a => a.value.collect {
          case attr: AttributeReference if mergeInto.targetTable.outputSet.contains(attr) => attr
        })
        assert(targetAttrs.isEmpty,
          s"Target table's field(${targetAttrs.map(_.name).mkString(",")}) cannot be the right-value of the update clause for MOR table.")
      })
      // Only when the partial update is enabled that record key assignment is not mandatory in update actions for MOR tables.
      if (!isPartialUpdateActionForMOR(props)) {
        // For MOR table, update assignment clause must have record key field being set explicitly even if it does not
        // change. The check has no effect if there is no updateActions or we don't have record key
        updateActions.foreach(action => validateTargetTableAttrExistsInAssignments(
          sparkSession.sessionState.conf.resolver,
          mergeInto.targetTable,
          hoodieCatalogTable.tableConfig.getRecordKeyFields.orElse(Array.empty),
          "record key field",
          action.assignments))
      }
    }
  }
}

object MergeIntoHoodieTableCommand {
  /**
   * The failure of a MERGE INTO that moves a record of a table without a record key which more than one source
   * record matches, in the words of Spark's MERGE_CARDINALITY_VIOLATION error.
   */
  val MOVED_RECORD_CARDINALITY_VIOLATION: String = "The ON search condition of the MERGE statement matched a single " +
    "row from the target table with multiple rows of the source table. This could result in the target row being " +
    "operated on more than once with an update or delete operation and is not allowed."

  /**
   * Whether the write applies an update that gives a record of ordering value `current` the ordering value `updated`
   * under `mergeMode`: under event time ordering, when the ordering value of the update is not lower than that of the
   * record. Null when the merge mode does not tell, as a custom merger decides by its own rules.
   */
  def appliesUpdate(mergeMode: RecordMergeMode, current: Seq[Expression], updated: Seq[Expression]): Expression = {
    def orderingValue(values: Seq[Expression]): Expression =
      CreateNamedStruct(values.zipWithIndex.flatMap { case (value, i) => Seq(Literal(i.toString), value) })

    Option(mergeMode) match {
      case Some(RecordMergeMode.COMMIT_TIME_ORDERING) => Literal.TrueLiteral
      case Some(RecordMergeMode.EVENT_TIME_ORDERING) if current.isEmpty => Literal.TrueLiteral
      case Some(RecordMergeMode.EVENT_TIME_ORDERING) => GreaterThanOrEqual(orderingValue(updated), orderingValue(current))
      case _ => Literal(null, BooleanType)
    }
  }

  val userGuideString: String = "To use the MERGE INTO statement on this MOR table, " +
    "please specify `UPDATE SET *` as the update statement to update all columns, " +
    "and set `" + DataSourceWriteOptions.ENABLE_MERGE_INTO_PARTIAL_UPDATES.key + "=false`."

  object CoercedAttributeReference {
    def unapply(expr: Expression): Option[AttributeReference] = {
      expr match {
        case attr: AttributeReference => Some(attr)
        case MatchCast(attr: AttributeReference, _, _, _) => Some(attr)

        case _ => None
      }
    }
  }

  private def findMultipleMatchesException(e: Throwable): Option[HoodieMultipleMatchesException] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).collectFirst { case m: HoodieMultipleMatchesException => m }

  def stripCasting(expr: Expression): Expression = expr match {
    case EqualTo(MatchCast(leftExpr, leftTargetType, _, _), MatchCast(rightExpr, rightTargetType, _, _))
      if leftTargetType.sameType(rightTargetType) => EqualTo(leftExpr, rightExpr)
    case _ => expr
  }

  private def stripCasts(expr: Expression): Expression = expr match {
    case MatchCast(child, _, _, _) => stripCasts(child)
    case _ => expr
  }

  def toStructType(attrs: Seq[Attribute]): StructType =
    StructType(attrs.map(a => StructField(a.qualifiedName.replace('.', '_'), a.dataType, a.nullable, a.metadata)))

  def encodeAsBase64String(any: Any): String =
    Base64.getEncoder.encodeToString(Serializer.toBytes(any))

  /**
   * Generic method to validate target table attributes in the assignments clause of the merge into
   * statement.
   *
   * @param resolver The resolver to use
   * @param targetTable The target table of the merge
   * @param fields The fields from the target table which should have an assignment clause
   * @param fieldType String describing the type of field (for error messages)
   * @param assignments The assignments clause of the merge into
   *
   * @throws AnalysisException if the target field from the target table is not found in the assignments.
   */
  def validateTargetTableAttrExistsInAssignments(resolver: Resolver,
                                                 targetTable: LogicalPlan,
                                                 fields: Seq[String],
                                                 fieldType: String,
                                                 assignments: Seq[Assignment]): Unit = {
    fields.foreach { field =>
      targetTable.output
        .find(attr => resolver(attr.name, field))
        .getOrElse(throw new MergeIntoFieldResolutionException(s"Failed to resolve $fieldType `$field` in target table"))

      if (!assignments.exists {
        case Assignment(attr: AttributeReference, _) if resolver(attr.name, field) => true
        case _ => false
      }) {
        throw new MergeIntoFieldResolutionException(s"No matching assignment found for target table $fieldType `$field`")
      }
    }
  }

  /**
   * Generic method to resolve field associations between target and source tables
   *
   * @param resolver The resolver to use
   * @param targetTable The target table of the merge
   * @param sourceTable The source table of the merge
   * @param fields The fields from the target table whose association with the source to be resolved
   * @param fieldType String describing the type of field (for error messages)
   * @param assignments The assignments clause of the merge into used for resolving the association
   * @return Sequence of resolved (target table attribute, source table expression)
   * mapping for target [[fields]].
   *
   * @throws AnalysisException if a field cannot be resolved
   */
  def resolveFieldAssociationsBetweenSourceAndTarget(resolver: Resolver,
                                                     targetTable: LogicalPlan,
                                                     sourceTable: LogicalPlan,
                                                     fields: Seq[String],
                                                     fieldType: String,
                                                     assignments: Seq[Assignment]
                             ): Seq[(Attribute, Expression)] = {
    fields.map { field =>
      val targetAttribute = targetTable.output
        .find(attr => resolver(attr.name, field))
        .getOrElse(throw new MergeIntoFieldResolutionException(
          s"Failed to resolve $fieldType `$field` in target table"))

      val sourceExpr = sourceTable.output
        .find(attr => resolver(attr.name, field))
        .getOrElse {
          assignments.collectFirst {
            case Assignment(attr: AttributeReference, expr)
              if resolver(attr.name, field) && resolvesToSourceAttribute(sourceTable, expr) => expr
          }.getOrElse {
            throw new MergeIntoFieldResolutionException(
              s"Failed to resolve $fieldType `$field` w/in the source-table output")
          }
        }

      (targetAttribute, sourceExpr)
    }
  }

  def resolvesToSourceAttribute(sourceTable: LogicalPlan, expr: Expression): Boolean = {
    val sourceTableOutputSet = sourceTable.outputSet
    expr match {
      case attr: AttributeReference => sourceTableOutputSet.contains(attr)
      case MatchCast(attr: AttributeReference, _, _, _) => sourceTableOutputSet.contains(attr)

      case _ => false
    }
  }

  private val integralTypeSizes: Map[DataType, Int] = Map(ByteType -> 1, ShortType -> 2, IntegerType -> 4, LongType -> 8)

  /**
   * Whether a source key of type `from` can supply a target key of type `to`: both are integral
   * types, whose values are the same in either type and render the same record key. A wider source
   * key is cast to the key type with an ANSI cast, so that a value the key column cannot hold fails
   * the statement; it needs Spark 3.5 or later, whose resolution of the assignments also casts an
   * inserted value with an ANSI cast.
   */
  def isIntegralCast(from: DataType, to: DataType): Boolean =
    (integralTypeSizes.get(from), integralTypeSizes.get(to)) match {
      case (Some(fromSize), Some(toSize)) => fromSize <= toSize || HoodieSparkUtils.gteqSpark3_5
      case _ => false
    }

  private def isWiderIntegralType(from: DataType, to: DataType): Boolean =
    (integralTypeSizes.get(from), integralTypeSizes.get(to)) match {
      case (Some(fromSize), Some(toSize)) => fromSize > toSize
      case _ => false
    }

  def validateDataTypes(attr: Attribute, expr: Expression, columnType: String): Unit = {
    if (attr.dataType != expr.dataType) {
      throw new MergeIntoFieldTypeMismatchException(
        s"$columnType data type mismatch between source table and target table. " +
          s"Target table uses ${attr.dataType} for column '${attr.name}', " +
          s"source table uses ${expr.dataType} for '${expr.sql}'"
      )
    }
  }

  // Check if global index, e.g., GLOBAL_BLOOM, is set.
  def useGlobalIndex(parameters: Map[String, String]): Boolean = {
    parameters.get(HoodieIndexConfig.INDEX_TYPE.key).exists { indexType =>
      isGlobalIndexEnabled(indexType, parameters)
    }
  }

  private val recordLevelIndexTypes: Set[String] = Set(HoodieIndex.IndexType.RECORD_INDEX.name,
    HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX.name, HoodieIndex.IndexType.RECORD_LEVEL_INDEX.name)

  private val recordLevelIndexClasses: Set[String] = Set(classOf[SparkMetadataTableGlobalRecordLevelIndex].getName,
    classOf[SparkMetadataTableRecordLevelIndex].getName)

  // Global index types mapped to the config governing whether a matched record is re-keyed onto its
  // existing partition. One map, so a type cannot be recorded as global without its config.
  // INMEMORY is excluded: its lookup is keyed by HoodieKey, so it does not span partitions.
  private val globalIndexUpdatePartitionPathConfigs: Map[String, ConfigProperty[String]] = Map(
    HoodieIndex.IndexType.GLOBAL_SIMPLE.name -> HoodieIndexConfig.SIMPLE_INDEX_UPDATE_PARTITION_PATH_ENABLE,
    HoodieIndex.IndexType.GLOBAL_BLOOM.name -> HoodieIndexConfig.BLOOM_INDEX_UPDATE_PARTITION_PATH_ENABLE,
    HoodieIndex.IndexType.RECORD_INDEX.name -> HoodieIndexConfig.RECORD_INDEX_UPDATE_PARTITION_PATH_ENABLE,
    HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX.name -> HoodieIndexConfig.RECORD_INDEX_UPDATE_PARTITION_PATH_ENABLE)

  def isGlobalIndexType(indexType: String): Boolean =
    globalIndexUpdatePartitionPathConfigs.contains(indexType)

  // Check if goal index is enabled for specific indexes.
  def isGlobalIndexEnabled(indexType: String, parameters: Map[String, String]): Boolean =
    globalIndexUpdatePartitionPathConfigs.get(indexType).exists { config =>
      parameters.getOrElse(config.key, config.defaultValue()).toBoolean
    }

  def useCustomMergeMode(parameters: Map[String, String]): Boolean = {
    val mergeModeOpt = parameters.get(DataSourceWriteOptions.RECORD_MERGE_MODE.key)
    // For table version >= 8, mergeMode should exist.
    if (mergeModeOpt.isEmpty) {
      throw new HoodieException("Merge mode cannot be null here")
    }
    mergeModeOpt.get.equals(RecordMergeMode.CUSTOM.name)
  }

  def getPartialUpdateMode(parameters: Map[String, String]): Option[PartialUpdateMode] = {
    parameters.get(HoodieTableConfig.PARTIAL_UPDATE_MODE.key).flatMap { value =>
      Try(PartialUpdateMode.valueOf(value)).toOption
    }
  }
}

object PartialAssignmentMode extends Enumeration {
  type PartialAssignmentMode = Value
  val ORIGINAL_VALUE, DEFAULT_VALUE, NULL_VALUE = Value
}
