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

package org.apache.spark.sql.hudi.command

import org.apache.hudi.{DataFrameWritePath, DataFrameWriteSpec, DataSourceWriteOptions, HoodieSchemaConversionUtils, HoodieSparkSqlWriter, MergeIntoClause, MergeIntoClauses, SparkAdapterSupport}
import org.apache.hudi.DataSourceWriteOptions.{DATAFRAME_WRITE_PATH_ENABLE, MERGE_INTO_CARDINALITY_CHECK, OPERATION}
import org.apache.hudi.common.model.WriteOperationType
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.exception.{HoodieException, HoodieMultipleMatchesException}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.HoodieCatalystExpressionUtils.attributeEquals
import org.apache.spark.sql.catalyst.catalog.HoodieCatalogTable
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, ExprId, GetStructField, IsNotNull, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, InsertAction, MergeIntoTable, UpdateAction}
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils.{castIfNeeded, isMetaField}
import org.apache.spark.sql.hudi.command.HoodieCommandMetrics.updateCommitMetrics
import org.apache.spark.sql.types.StructType

/**
 * The part of a MERGE INTO command that writes the statement with its clauses evaluated in the plan of the DataFrame
 * write path, and reports what the statement wrote as its metrics.
 */
trait MergeIntoClausesOnDataFrameWritePath extends HoodieLeafRunnableCommand with SparkAdapterSupport {

  def mergeInto: MergeIntoTable

  protected def sparkSession: SparkSession

  protected def hoodieCatalogTable: HoodieCatalogTable

  protected def targetTableType: String

  /** The id each range checked source key column of the statement is projected under in the source rows. */
  protected def rangeCheckedKeyIds: scala.collection.Map[ExprId, ExprId]

  protected def updatingActions: Seq[UpdateAction]

  protected def insertingActions: Seq[InsertAction]

  /** The write options of the statement, without a payload class or a record merger of its own. */
  protected def clauseWriteParameters: Map[String, String]

  protected def getOperationType(parameters: Map[String, String]): String

  protected def getTableSchema: HoodieSchema

  protected def asksForCardinalityCheck(parameters: Map[String, String]): Boolean

  protected def indexSupportsCardinalityCheck(parameters: Map[String, String]): Boolean

  protected def movesRecordsOffLookup(parameters: Map[String, String]): Boolean

  /** The failure the statement fails with when its write fails with `e`. */
  protected def statementFailure(e: Exception): Throwable

  override lazy val metrics: Map[String, SQLMetric] = HoodieCommandMetrics.metrics

  /**
   * The clauses of the statement as expressions over the rows of `sourceDF` and the data columns of the table, for
   * a write that evaluates them on its rows: the matched clauses in the order written, where an update clause keeps
   * the stored value of a column it does not assign, and the not-matched clauses, where an insert clause leaves
   * such a column null. None when a clause assigns anything but a column.
   *
   * Rows of `sourceDF` that come joined with the stored rows they match carry the stored values in the columns
   * [[storedValueColumn]] names. A row that carries the record an update moves to another partition in
   * [[MergeIntoKeyGenerator.MOVED_RECORD_FIELD]] takes no clause of the statement: at the location of its stored row
   * it is deleted, and without a location the record is inserted.
   */
  protected def mergeIntoClauses(sourceDF: DataFrame): Option[MergeIntoClauses] = {
    val targetOutput = mergeInto.targetTable.output.filterNot(attr => isMetaField(attr.name))
    val sourceOutput = sourceDF.queryExecution.analyzed.output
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
      val movedRecord = sourceOutput.find(_.name == MergeIntoKeyGenerator.MOVED_RECORD_FIELD)
      val movedRecordClauses = movedRecord.toSeq.map { moved =>
        val record = moved.dataType.asInstanceOf[StructType]
        (MergeIntoClause(Some(IsNotNull(moved)), None), MergeIntoClause(Some(IsNotNull(moved)), Some(record.fields.indices.map(i =>
          castIfNeeded(GetStructField(moved, i, Some(record.fields(i).name)), targetOutput(i).dataType)))))
      }
      Some(MergeIntoClauses(
        sourceOutput,
        targetOutput,
        movedRecordClauses.map(_._1) ++ mergeInto.matchedActions.map {
          case update: UpdateAction => MergeIntoClause(update.condition.map(onSourceRows), Some(values(update.assignments, attr => attr)))
          case action => MergeIntoClause(action.condition.map(onSourceRows), None)
        },
        movedRecordClauses.map(_._2) ++ insertingActions.map { insert =>
          MergeIntoClause(insert.condition.map(onSourceRows), Some(values(insert.assignments, attr => Literal(null, attr.dataType))))
        },
        targetOutput.map(_.name).flatMap(name => sourceOutput.find(_.name == storedValueColumn(name)).map(name -> _.name)).toMap))
    } else {
      None
    }
  }

  /** The column of the rows of a statement on a table without a record key that holds the stored value of `column`. */
  protected def storedValueColumn(column: String): String = "_hoodie_target_" + column

  /**
   * Writes the statement with its clauses evaluated on the rows of the write, with no payload class and no record
   * merger of its own, which the DataFrame write path does for the statements it supports that way. False when
   * that path does not take the write, and nothing is written then; with falling back disabled, the statement fails
   * with the reason instead. A statement whose clause assigns anything but a column is left to the payload path,
   * which refuses it. What the table alone keeps from that is known before the write is set up.
   */
  protected def writeWithClauses(sourceDF: DataFrame, payloadParameters: Map[String, String]): Boolean = {
    val pathEnabled = DataFrameWritePath.isAvailable && payloadParameters.getOrElse(
      DATAFRAME_WRITE_PATH_ENABLE.key, DATAFRAME_WRITE_PATH_ENABLE.defaultValue.toString).toBoolean
    val clauses = if (pathEnabled) mergeIntoClauses(sourceDF) else None
    clauses.exists { mergeClauses =>
      val parameters = clauseWriteParameters
      val writeParams = parameters +
        (OPERATION.key -> getOperationType(parameters)) +
        (HoodieWriteConfig.WRITE_SCHEMA_OVERRIDE.key -> getTableSchema.toString) +
        (DataSourceWriteOptions.TABLE_TYPE.key -> targetTableType) +
        // The source rows of a key are combined before the clauses are evaluated: the one with the greatest ordering
        // value stays under event time ordering, and the last one of the source otherwise.
        (HoodieWriteConfig.COMBINE_BEFORE_UPSERT.key -> "true") ++
        matchedRecordOptions(parameters)
      val offered = DataFrameWritePath.offersMergeClauses(DataFrameWriteSpec(WriteOperationType.fromValue(writeParams(OPERATION.key)),
        writeParams, hoodieCatalogTable.metaClient, sourceDF.schema, None, keysFromMetaColumns = false,
        locationFromMetaColumns = false, streaming = false, Some(mergeClauses)))
      offered && {
        val (structName, namespace) = HoodieSchemaConversionUtils.getRecordNameAndNamespace(hoodieCatalogTable.tableName)
        val schema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(hoodieCatalogTable.tableSchema, structName, namespace)
        val written = try {
          HoodieSparkSqlWriter.writeMergeIntoClauses(sparkSession.sqlContext, writeParams, sourceDF, Option.apply(schema), mergeClauses)
        } catch {
          case e: Exception => throw statementFailure(e)
        }
        written.foreach { case (success, commitInstantTime, _, _, _, _) => reportCommit(success, commitInstantTime) }
        written.isDefined
      }
    }
  }

  /**
   * The write options for the records the source records match: whether an update moves one off the partition it is
   * looked up in, and whether more than one source record matching one fails the write.
   */
  protected def matchedRecordOptions(parameters: Map[String, String]): Map[String, String] = {
    val asksForCheck = asksForCardinalityCheck(parameters)
    Map(
      HoodieWriteConfig.SPARK_SQL_MERGE_INTO_MOVES_RECORDS_KEY -> movesRecordsOffLookup(parameters).toString,
      HoodieWriteConfig.UPSERT_FAIL_ON_MULTIPLE_MATCHES.key -> (asksForCheck && indexSupportsCardinalityCheck(parameters)).toString) ++
      // The check combines the source records of a key the table does not hold only with this on, which a table
      // without ordering fields leaves off. Without the check, it keeps them from becoming two rows of the key.
      (if (asksForCheck) Map(HoodieWriteConfig.COMBINE_BEFORE_UPSERT.key -> "true") else Map.empty)
  }

  /**
   * The failure of the write of the statement as Spark fails a MERGE INTO on its own tables where more than one source
   * row matches one target row, with a MERGE_CARDINALITY_VIOLATION error, and `e` as it is otherwise.
   */
  protected def mergeCardinalityViolation(e: Exception): Throwable =
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collectFirst { case m: HoodieMultipleMatchesException => m }
      .map { multipleMatches =>
        sparkAdapter.mergeCardinalityViolation(new HoodieMultipleMatchesException(multipleMatches.getRecordKey,
          "MERGE statement matched a single row from the target table with multiple rows of the source table, "
            + s"for record key ${multipleMatches.getRecordKey}. Set ${MERGE_INTO_CARDINALITY_CHECK.key} "
            + "to false to combine those source rows into one update instead.", e))
      }.getOrElse(e)

  protected def reportCommit(success: Boolean, commitInstantTime: org.apache.hudi.common.util.Option[String]): Unit = {
    if (!success) {
      throw new HoodieException("Merge into Hoodie table command failed")
    }
    if (commitInstantTime.isPresent) {
      updateCommitMetrics(metrics, hoodieCatalogTable.metaClient, commitInstantTime.get())
    }
  }

  /** Posts the metrics of the statement, which the driver sets from its commit, to the SQL execution it runs in. */
  protected def postMetrics(): Unit = SQLMetrics.postDriverMetricUpdates(sparkSession.sparkContext,
    sparkSession.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY), metrics.values.toSeq)
}
