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

package org.apache.spark.sql.hudi.analysis

import org.apache.hudi.{DataSourceReadOptions, DefaultSource, SparkAdapterSupport}
import org.apache.hudi.storage.StoragePath

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.BaseHoodieCatalystPlanUtils.MatchResolvedTable
import org.apache.spark.sql.catalyst.analysis.{DeduplicateRelations, EliminateSubqueryAliases, NamedRelation, RelationTimeTravel, ResolvedFieldName, UnresolvedAttribute, UnresolvedFieldName, UnresolvedPartitionSpec, UnresolvedRelation}
import org.apache.spark.sql.catalyst.analysis.SimpleAnalyzer.resolveExpressionByPlanChildren
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogUtils}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression, GetStructField, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.connector.catalog.{Table, V1Table}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.IdentifierHelper
import org.apache.spark.sql.execution.datasources.{DataSource, LogicalRelation}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils.{isMetaField, isNonNativeTableFormat}
import org.apache.spark.sql.hudi.ProvidesHoodieConfig
import org.apache.spark.sql.hudi.analysis.HoodieSparkBaseAnalysis.{CatalogTableRelation, HoodieV1OrV2Table, ResolvesToHudiTable}
import org.apache.spark.sql.hudi.catalog.HoodieInternalV2Table
import org.apache.spark.sql.hudi.command.{AlterHoodieTableDropPartitionCommand, ShowHoodieTablePartitionsCommand, TruncateHoodieTableCommand}
import org.apache.spark.sql.hudi.command.exception.HoodieAnalysisException
import org.apache.spark.sql.types.{ArrayType, DecimalType, DoubleType, FloatType, IntegerType, LongType}

/**
 * NOTE: PLEASE READ CAREFULLY
 *
 * Since Hudi relations don't currently implement DS V2 Read API, we have to fallback to V1 here.
 * Such fallback will have considerable performance impact, therefore it's only performed in cases
 * where V2 API have to be used. Currently only such use-case is using of Schema Evolution feature
 *
 * Check out HUDI-4178 for more details
 */

/**
 * Rule for resolve hoodie's extended syntax or rewrite some logical plan.
 */
case class ResolveReferences(spark: SparkSession) extends Rule[LogicalPlan]
  with SparkAdapterSupport with ProvidesHoodieConfig {

  def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperatorsUp {
    case TimeTravelRelation(ResolvesToHudiTable(table), timestamp, version, _) =>
      if (timestamp.isEmpty && version.nonEmpty) {
        throw new HoodieAnalysisException("Version expression is not supported for time travel")
      }
      if (timestamp.exists(_.references.nonEmpty) || timestamp.exists(SubqueryExpression.hasSubquery)) {
        throw new HoodieAnalysisException("timestamp expression cannot refer to any columns or contain subqueries")
      }

      val pathOption = table.storage.locationUri.map("path" -> CatalogUtils.URIToString(_))
      val dataSource =
        DataSource(
          spark,
          userSpecifiedSchema = if (table.schema.isEmpty) None else Some(table.schema),
          partitionColumns = table.partitionColumnNames,
          bucketSpec = table.bucketSpec,
          className = table.provider.get,
          options = table.storage.properties ++ pathOption ++ Map(
            DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key -> timestamp.get.toString()),
          catalogTable = Some(table))

      val relation = dataSource.resolveRelation(checkFilesExist = false)

      LogicalRelation(relation, table)

    // Any other catalog table, or a name only the time travel resolves: leave the time travel to Spark
    case TimeTravelRelation(CatalogTableRelation() | _: UnresolvedRelation, timestamp, version, parsedRelation) =>
      RelationTimeTravel(parsedRelation, timestamp, version)

    case HoodieQuery(args) =>
      val (tableName, opts) = HoodieQuery.parseOptions(args)

      val tableId = spark.sessionState.sqlParser.parseTableIdentifier(tableName)
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)

      val hoodieDataSource = new DefaultSource
      val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" ->
        catalogTable.location.toString))

      LogicalRelation(relation, catalogTable)

    case HoodieTableChanges(args) =>
      val (tablePath, opts) = HoodieTableChangesOptionsParser.parseOptions(args, HoodieTableChanges.FUNC_NAME)
      val hoodieDataSource = new DefaultSource
      if (tablePath.contains(StoragePath.SEPARATOR)) {
        // the first param is table path
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" -> tablePath))
        LogicalRelation(relation)
      } else {
        // the first param is table identifier
        val tableId = spark.sessionState.sqlParser.parseTableIdentifier(tablePath)
        val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" ->
          catalogTable.location.toString))
        LogicalRelation(relation, catalogTable)
      }
    case HoodieTimelineTableValuedFunction(args) =>
      val (tablePath, opts) = HoodieTimelineTableValuedFunctionOptionsParser.parseOptions(args, HoodieTimelineTableValuedFunction.FUNC_NAME)
      val hoodieDataSource = new DefaultSource
      if (tablePath.contains(StoragePath.SEPARATOR)) {
        // the first param is table path
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" -> tablePath))
        LogicalRelation(relation)
      } else {
        // the first param is table identifier
        val tableId = spark.sessionState.sqlParser.parseTableIdentifier(tablePath)
        val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" ->
          catalogTable.location.toString))
        LogicalRelation(relation, catalogTable)
      }
    case HoodieFileSystemViewTableValuedFunction(args) =>
      val (tablePath, opts) = HoodieFileSystemViewTableValuedFunctionOptionsParser.parseOptions(args, HoodieFileSystemViewTableValuedFunction.FUNC_NAME)
      val hoodieDataSource = new DefaultSource
      if (tablePath.contains(StoragePath.SEPARATOR)) {
        // the first param is table path
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" -> tablePath))
        LogicalRelation(relation)
      } else {
        // the first param is table identifier
        val tableId = spark.sessionState.sqlParser.parseTableIdentifier(tablePath)
        val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" ->
          catalogTable.location.toString))
        LogicalRelation(relation, catalogTable)
      }
    case HoodieMetadataTableValuedFunction(args) =>
      val (tablePath, opts) = HoodieMetadataTableValuedFunction.parseOptions(args, HoodieMetadataTableValuedFunction.FUNC_NAME)
      val hoodieDataSource = new DefaultSource
      if (tablePath.contains(StoragePath.SEPARATOR)) {
        // the first param is table path
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" -> (tablePath + "/.hoodie/metadata")))
        LogicalRelation(relation)
      } else {
        // the first param is table identifier
        val tableId = spark.sessionState.sqlParser.parseTableIdentifier(tablePath)
        val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
        val relation = hoodieDataSource.createRelation(spark.sqlContext, opts ++ Map("path" ->
          (catalogTable.location.toString + "/.hoodie/metadata")))
        LogicalRelation(relation, catalogTable)
      }
    case HoodieVectorSearchTableValuedFunction(args) =>
      val a = HoodieVectorSearchTableValuedFunction.parseArgs(args)
      val searchAlgorithm = HoodieVectorSearchPlanBuilder.resolveAlgorithm(a.algorithm)
      val corpusTable = resolveTableToDf(a.table, HoodieVectorSearchTableValuedFunction.FUNC_NAME)
      val queryVector = evaluateQueryVector(a.queryVectorExpr)
      searchAlgorithm.buildSingleQueryPlan(spark, corpusTable, a.embeddingCol, queryVector, a.k, a.metric, a.runtimeOptions)

    case HoodieVectorSearchBatchTableValuedFunction(args) =>
      val a = HoodieVectorSearchBatchTableValuedFunction.parseArgs(args)
      val searchAlgorithm = HoodieVectorSearchPlanBuilder.resolveAlgorithm(a.algorithm)
      val corpusTable = resolveTableToDf(a.corpusTable, HoodieVectorSearchBatchTableValuedFunction.FUNC_NAME)
      val queryTable = resolveTableToDf(a.queryTable, HoodieVectorSearchBatchTableValuedFunction.FUNC_NAME)
      searchAlgorithm.buildBatchQueryPlan(
        spark, corpusTable, a.corpusEmbeddingCol, queryTable.df, a.queryEmbeddingCol, a.k, a.metric, a.runtimeOptions)

    case mO@MatchMergeIntoTable(targetTableO, sourceTableO, _)
      // START: custom Hudi change: don't want to go to the spark mit resolution so we resolve the source and target
      // if they haven't been
      if !mO.resolved =>
      lazy val analyzer = spark.sessionState.analyzer
      val targetTable = if (targetTableO.resolved) targetTableO else analyzer.execute(targetTableO)
      EliminateSubqueryAliases(targetTable) match {
        case u: UnresolvedRelation =>
          // If target table is still unresolved after analysis, it means the table doesn't exist
          sparkAdapter.getCatalystPlanUtils.failTableNotFound(u.multipartIdentifier.mkString("."))
        case _ =>
          // Target table exists, proceed with normal resolution
      }

      val sourceTable = if (sourceTableO.resolved) sourceTableO else analyzer.execute(sourceTableO)
      // Resolved apart, a source reading the target table shares its attributes, so `t.id = s.id`
      // would compare the target with itself: give the source its own, as Spark does.
      val m = DeduplicateRelations(mO.asInstanceOf[MergeIntoTable].copy(targetTable = targetTable, sourceTable = sourceTable))
        .asInstanceOf[MergeIntoTable]
      // END: custom Hudi change
      // If the source table still has unresolved references (e.g. a non-existent
      // column in the source query, or a missing source table), return the
      // partially-resolved MIT and let Spark's CheckAnalysis surface the error.
      // Continuing into the resolve-assignments path would either lose the column
      // context or throw a less informative UnresolvedException.
      if (!sourceTable.resolved) {
        m
      } else EliminateSubqueryAliases(targetTable) match {
        case r: NamedRelation if r.skipSchemaResolution =>
          // Do not resolve the expression if the target table accepts any schema.
          // This allows data sources to customize their own resolution logic using
          // custom resolution rules.
          m

        case _ =>
          val catalystPlanUtils = sparkAdapter.getCatalystPlanUtils
          lazy val appliesStoreAssignmentPolicy =
            ResolvesToHudiTable.unapply(targetTable).exists(isNonNativeTableFormat(spark, _))
          val newMatchedActions = m.matchedActions.map {
            case DeleteAction(deleteCondition) =>
              val resolvedDeleteCondition = deleteCondition.map(
                resolveExpressionByPlanChildren(_, m))
              DeleteAction(resolvedDeleteCondition)
            case action if catalystPlanUtils.unapplyUpdateAction(action).isDefined =>
              val (updateCondition, assignments) = catalystPlanUtils.unapplyUpdateAction(action).get
              val resolvedUpdateCondition = updateCondition.map(
                resolveExpressionByPlanChildren(_, m))
              UpdateAction(
                resolvedUpdateCondition,
                // The update value can access columns from both target and source tables.
                resolveAssignments(assignments, m, resolveValuesWithSourceOnly = false, appliesStoreAssignmentPolicy))
            case UpdateStarAction(updateCondition) =>
              // START: custom Hudi change: filter out meta fields
              val assignments = targetTable.output.filter(a => !isMetaField(a.name)).map { attr =>
                Assignment(attr, UnresolvedAttribute(Seq(attr.name)))
              }
              // END: custom Hudi change
              UpdateAction(
                updateCondition.map(resolveExpressionByPlanChildren(_, m)),
                // For UPDATE *, the value must from source table.
                resolveAssignments(assignments, m, resolveValuesWithSourceOnly = true, appliesStoreAssignmentPolicy))
            case o => o
          }
          val newNotMatchedActions = m.notMatchedActions.map {
            case InsertAction(insertCondition, assignments) =>
              // The insert action is used when not matched, so its condition and value can only
              // access columns from the source table.
              val resolvedInsertCondition = insertCondition.map(
                resolveExpressionByPlanChildren(_, Project(Nil, m.sourceTable)))
              InsertAction(
                resolvedInsertCondition,
                resolveAssignments(assignments, m, resolveValuesWithSourceOnly = true, appliesStoreAssignmentPolicy))
            case InsertStarAction(insertCondition) =>
              // The insert action is used when not matched, so its condition and value can only
              // access columns from the source table.
              val resolvedInsertCondition = insertCondition.map(
                resolveExpressionByPlanChildren(_, Project(Nil, m.sourceTable)))
              // START: custom Hudi change: filter out meta fields
              val assignments = targetTable.output.filter(a => !isMetaField(a.name)).map { attr =>
                Assignment(attr, UnresolvedAttribute(Seq(attr.name)))
              }
              // END: custom Hudi change
              InsertAction(
                resolvedInsertCondition,
                resolveAssignments(assignments, m, resolveValuesWithSourceOnly = true, appliesStoreAssignmentPolicy))
            case o => o
          }
          val updateAssignments = newMatchedActions.flatMap(catalystPlanUtils.unapplyUpdateAction(_).map(_._2).getOrElse(Nil))
          // A source column already resolved when the merge comes in, as `Dataset.mergeInto` of a table into itself
          // passes it, has an attribute of the target, which Spark 4.1 and later keep through the deduplication
          // above, so it reads the target: the source fields of a nested assignment cannot be told apart from the
          // target fields
          if (targetTable.outputSet.intersect(sourceTable.outputSet).nonEmpty && mO.expressions.exists(_.exists {
            case a: Attribute => a.resolved && targetTable.outputSet.contains(a)
            case _ => false
          })) {
            updateAssignments.find(!_.key.isInstanceOf[Attribute]).foreach { a =>
              throw new HoodieAnalysisException(
                s"Nested field assignment `${a.sql}` is not supported in a MERGE INTO of a table into itself whose " +
                  "source columns are resolved through the Dataset (e.g. `src(\"v\")`), as they read the target table. " +
                  "Name the source columns through the source alias instead (e.g. `expr(\"src.v\")`)")
            }
          }
          validateNestedFieldAssignments(m.targetTable.output, updateAssignments)
          val resolvedMergeCondition = resolveExpressionByPlanChildren(m.mergeCondition, m)
          m.copy(mergeCondition = resolvedMergeCondition,
            matchedActions = newMatchedActions,
            notMatchedActions = newNotMatchedActions)
      }

    case ut@UpdateTable(ResolvesToHudiTable(_), assignments, _) if assignments.exists(isOutsideStructFieldPath) =>
      validateNestedFieldAssignments(ut.table.output, assignments)
      ut

    case ut@UpdateTable(ResolvesToHudiTable(table), assignments, _) if !ut.resolved
      && assignments.exists(a => sparkAdapter.getCatalystPlanUtils.deferAssignmentCast(a) ne a)
      && isNonNativeTableFormat(spark, table) =>
      ut.copy(assignments = assignments.map(sparkAdapter.getCatalystPlanUtils.deferAssignmentCast))

    case cmd: CreateIndex if cmd.table.resolved && cmd.columns.exists(_._1.isInstanceOf[UnresolvedFieldName]) =>
      cmd.copy(columns = cmd.columns.map {
        case (u: UnresolvedFieldName, prop) => resolveFieldNames(cmd.table, u.name, u) -> prop
        case other => other
      })
  }

  def resolveAssignments(
                          assignments: Seq[Assignment],
                          mergeInto: MergeIntoTable,
                          resolveValuesWithSourceOnly: Boolean,
                          appliesStoreAssignmentPolicy: => Boolean): Seq[Assignment] = {
    assignments.map { assign =>
      val resolvedKey = assign.key match {
        case c if !c.resolved =>
          resolveMergeExprOrFail(c, Project(Nil, mergeInto.targetTable))
        case o => o
      }
      val resolvedValue = assign.value match {
        // The update values may contain target and/or source references.
        case c if !c.resolved =>
          if (resolveValuesWithSourceOnly) {
            resolveMergeExprOrFail(c, Project(Nil, mergeInto.sourceTable))
          } else {
            resolveMergeExprOrFail(c, mergeInto)
          }
        case o => o
      }
      val resolved = Assignment(resolvedKey, resolvedValue)
      val deferred = sparkAdapter.getCatalystPlanUtils.deferAssignmentCast(resolved)
      if ((deferred ne resolved) && appliesStoreAssignmentPolicy) deferred else resolved
    }
  }

  /**
   * Refuses an assignment to a field nested in a column that is not a struct through Spark's alignment
   * of the assignments, which Spark's cast of the assigned value to the type of the key would otherwise
   * turn into a type mismatch of the value.
   */
  private def validateNestedFieldAssignments(attrs: Seq[Attribute], assignments: Seq[Assignment]): Unit = {
    val outsideStructs = assignments.filter(isOutsideStructFieldPath)
    if (outsideStructs.nonEmpty) {
      sparkAdapter.getCatalystPlanUtils.resolveRowLevelAssignments(
        attrs, outsideStructs, isInsert = false, applyStoreAssignmentPolicy = false)
    }
  }

  private def isOutsideStructFieldPath(assignment: Assignment): Boolean = {
    def isStructFieldPath(expr: Expression): Boolean = expr match {
      case _: Attribute => true
      case Alias(child, _) => isStructFieldPath(child)
      case GetStructField(child, _, _) => isStructFieldPath(child)
      case _ => false
    }
    assignment.key.resolved && !isStructFieldPath(assignment.key)
  }

  private def resolveMergeExprOrFail(e: Expression, p: LogicalPlan): Expression = {
    try {
      val resolved = resolveExpressionByPlanChildren(e, p)
      resolved.references.filter(!_.resolved).foreach { a =>
        // Note: This will throw error only on unresolved attribute issues,
        // not other resolution errors like mismatched data types.
        val cols = p.inputSet.toSeq.map(_.sql).mkString(", ")
        // START: custom Hudi change from spark because spark 3.4 constructor is different for fail analysis
        sparkAdapter.getCatalystPlanUtils.failAnalysisForMIT(a, cols)
        // END: custom Hudi change
      }
      resolved
    } catch {
      case x: AnalysisException => throw x
    }
  }

  /**
   * Returns the resolved field name if the field can be resolved, returns None if the column is
   * not found. An error will be thrown in CheckAnalysis for columns that can't be resolved.
   */
  private def resolveFieldNames(table: LogicalPlan,
                                fieldName: Seq[String],
                                context: Expression): ResolvedFieldName = {
    resolveFieldNamesOpt(table, fieldName, context)
      .getOrElse(throw missingFieldError(fieldName, table, context.origin))
  }

  private def resolveFieldNamesOpt(table: LogicalPlan,
                                   fieldName: Seq[String],
                                   context: Expression): Option[ResolvedFieldName] = {
    table.schema.findNestedField(
      fieldName, includeCollections = true, conf.resolver, context.origin
    ).map {
      case (path, field) => ResolvedFieldName(path, field)
    }
  }

  private def missingFieldError(fieldName: Seq[String], table: LogicalPlan, context: Origin): Throwable = {
    throw new HoodieAnalysisException(
      s"Missing field ${fieldName.mkString(".")} with schema:\n" +
        table.schema.treeString,
      context.line,
      context.startPosition)
  }

  private[sql] object MatchMergeIntoTable {
    def unapply(plan: LogicalPlan): Option[(LogicalPlan, LogicalPlan, Expression)] =
      sparkAdapter.getCatalystPlanUtils.unapplyMergeIntoTable(plan)
  }

  /**
   * Resolves a table reference to a DataFrame. Accepts either a table identifier
   * (including multi-part identifiers like catalog.db.table) or a file path.
   */
  private def resolveTableToDf(table: String, funcName: String): VectorSearchTable = {
    try {
      if (table.contains(StoragePath.SEPARATOR)) {
        VectorSearchTable(spark.read.format("hudi").load(table), Some(table))
      } else {
        val tableDf = spark.table(table)
        val basePathOpt = try {
          val tableId = spark.sessionState.sqlParser.parseTableIdentifier(table)
          Some(spark.sessionState.catalog.getTableMetadata(tableId).location.toString)
        } catch {
          case _: Exception => None
        }
        VectorSearchTable(tableDf, basePathOpt)
      }
    } catch {
      case e: Exception => throw new HoodieAnalysisException(
        s"$funcName: unable to resolve table '$table': ${e.getMessage}")
    }
  }

  private def evaluateQueryVector(expr: Expression): Array[Double] = {
    if (!expr.foldable) {
      throw new HoodieAnalysisException(
        s"Function '${HoodieVectorSearchTableValuedFunction.FUNC_NAME}': " +
          "query vector must be a constant expression (e.g., ARRAY(1.0, 2.0, 3.0))")
    }
    expr.dataType match {
      case _: ArrayType => // valid
      case other => throw new HoodieAnalysisException(
        s"Function '${HoodieVectorSearchTableValuedFunction.FUNC_NAME}': " +
          s"query vector must be an array type (e.g., ARRAY(1.0, 2.0, 3.0)), got $other")
    }

    val value = expr.eval(null)
    if (value == null) {
      throw new HoodieAnalysisException(
        s"Function '${HoodieVectorSearchTableValuedFunction.FUNC_NAME}': query vector cannot be null")
    }

    val arrayData = value.asInstanceOf[ArrayData]
    val numElements = arrayData.numElements()
    val elementType = expr.dataType.asInstanceOf[ArrayType].elementType

    // Resolve element extractor once, before the loop.
    // Spark SQL infers untyped decimal literals (e.g. ARRAY(1.0, 0.5)) as DecimalType,
    // not DoubleType, so DecimalType is accepted and converted.
    val getElement: Int => Double = elementType match {
      case DoubleType     => i => arrayData.getDouble(i)
      case FloatType      => i => arrayData.getFloat(i).toDouble
      case IntegerType    => i => arrayData.getInt(i).toDouble
      case LongType       => i => arrayData.getLong(i).toDouble
      case d: DecimalType => i => arrayData.getDecimal(i, d.precision, d.scale).toDouble
      case other => throw new HoodieAnalysisException(
        s"Function '${HoodieVectorSearchTableValuedFunction.FUNC_NAME}': " +
          s"query vector element type $other not supported, expected numeric array")
    }

    (0 until numElements).map { i =>
      if (arrayData.isNullAt(i)) throw new HoodieAnalysisException(
        s"Function '${HoodieVectorSearchTableValuedFunction.FUNC_NAME}': " +
          s"query vector element at index $i is null")
      getElement(i)
    }.toArray
  }

}



/**
 * Rule replacing resolved Spark's commands (not working for Hudi tables out-of-the-box) with
 * corresponding Hudi implementations
 */
case class PostAnalysisRule(sparkSession: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    plan match {
      case ShowPartitions(MatchResolvedTable(_, id, HoodieV1OrV2Table(_)), specOpt, _) =>
        ShowHoodieTablePartitionsCommand(
          id.asTableIdentifier, specOpt.map(s => s.asInstanceOf[UnresolvedPartitionSpec].spec))

      // Rewrite TruncateTableCommand to TruncateHoodieTableCommand
      case TruncateTable(MatchResolvedTable(_, id, HoodieV1OrV2Table(_))) =>
        TruncateHoodieTableCommand(id.asTableIdentifier, None)

      case TruncatePartition(MatchResolvedTable(_, id, HoodieV1OrV2Table(_)), partitionSpec: UnresolvedPartitionSpec) =>
        TruncateHoodieTableCommand(id.asTableIdentifier, Some(partitionSpec.spec))

      case DropPartitions(MatchResolvedTable(_, id, HoodieV1OrV2Table(_)), specs, ifExists, purge) =>
        AlterHoodieTableDropPartitionCommand(
          id.asTableIdentifier,
          specs.seq.map(f => f.asInstanceOf[UnresolvedPartitionSpec]).map(s => s.spec),
          ifExists,
          purge,
          retainData = true
        )

      case _ => plan
    }
  }
}

object HoodieSparkBaseAnalysis extends SparkAdapterSupport {

  private[sql] object HoodieV1OrV2Table {
    def unapply(table: Table): Option[CatalogTable] = table match {
      case V1Table(catalogTable) if sparkAdapter.isHoodieTable(catalogTable) => Some(catalogTable)
      case v2: HoodieInternalV2Table => v2.catalogTable
      case _ => None
    }
  }

  /**
   * Matches a resolved table looked up in a catalog, which is aliased by its qualified name. A CTE
   * reference does not match: handing it back to Spark after CTE substitution would look its name
   * up in the catalog.
   */
  private[sql] object CatalogTableRelation {
    def unapply(plan: LogicalPlan): Boolean = plan match {
      case SubqueryAlias(identifier, relation: LeafNode) => relation.resolved && identifier.qualifier.nonEmpty
      case _ => false
    }
  }

  // TODO dedup w/ HoodieAnalysis
  private[sql] object ResolvesToHudiTable {
    def unapply(plan: LogicalPlan): Option[CatalogTable] =
      sparkAdapter.resolveHoodieTable(plan)
  }
}


