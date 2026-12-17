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

import org.apache.hudi.client.{HoodieWriteResult, SparkRDDWriteClient}
import org.apache.hudi.common.model.{HoodieCommitMetadata, HoodieRecord, WriteOperationType}
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.exception.HoodieNotSupportedException

import org.apache.spark.api.java.JavaRDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, Expression}
import org.apache.spark.sql.types.{StructField, StructType}
import org.slf4j.LoggerFactory

import java.util.concurrent.CopyOnWriteArrayList

/**
 * A datasource write resolved by the writer's control plane: the operation, the merged write
 * options, the table, and the deduced writer schema.
 *
 * @param inputSchema schema of the input rows.
 * @param writerSchema schema the rows are written with; empty for deletes, which write no rows.
 * @param keysFromMetaColumns whether the input rows carry their record key and partition path
 *                            in the Hudi meta columns, as prepped writes do.
 * @param locationFromMetaColumns whether the input rows carry their file group in the Hudi meta
 *                                columns, as SQL UPDATE, DELETE and MERGE produce them.
 * @param streaming whether the write is a micro-batch of the streaming sink.
 * @param mergeClauses the clauses of a MERGE INTO for the write to evaluate on its rows, which are
 *                     then the rows of the source of the statement.
 * @param recordWriteRecords the records the RDD write path gives the write client for the rows,
 *                           made for an instant started by the given client. The write hands them
 *                           to the pre-write validators, which the write client gives them to.
 */
case class DataFrameWriteSpec(operation: WriteOperationType,
                              parameters: Map[String, String],
                              metaClient: HoodieTableMetaClient,
                              inputSchema: StructType,
                              writerSchema: Option[HoodieSchema],
                              keysFromMetaColumns: Boolean,
                              locationFromMetaColumns: Boolean,
                              streaming: Boolean,
                              mergeClauses: Option[MergeIntoClauses] = None,
                              recordWriteRecords: Option[(SparkRDDWriteClient[_], String) => JavaRDD[HoodieRecord[_]]] = None)

/**
 * The clauses of a MERGE INTO statement as expressions the write evaluates on its input rows once
 * it has located them in the table: a row located there takes the first matched clause whose
 * condition holds, any other row the first not-matched one, and a row that takes no clause
 * writes nothing.
 *
 * @param sourceOutput the attributes of the input rows of the write, which the clauses read by name.
 * @param targetOutput the data columns of the table. A matched clause reads the stored row through them.
 * @param matched the WHEN MATCHED clauses in the order written.
 * @param notMatched the WHEN NOT MATCHED clauses in the order written.
 * @param joinedStoredValues where the input rows come joined with the stored rows they match, as those of a statement
 *                           on a table without a record key do, the input column that holds the stored value of each
 *                           data column of the table the write reads, by the name of the data column.
 */
case class MergeIntoClauses(sourceOutput: Seq[Attribute],
                            targetOutput: Seq[Attribute],
                            matched: Seq[MergeIntoClause],
                            notMatched: Seq[MergeIntoClause],
                            joinedStoredValues: Map[String, String] = Map.empty) {

  /** The schema of the rows the clauses write. */
  def outputSchema: StructType =
    StructType(targetOutput.map(attr => StructField(attr.name, attr.dataType, attr.nullable, attr.metadata)))

  /** The attributes the clauses read, in their conditions and in the values they write. */
  def references: AttributeSet =
    AttributeSet((matched ++ notMatched).flatMap(clause => clause.condition.toSeq ++ clause.values.toSeq.flatten))
}

/**
 * A clause of a MERGE INTO statement.
 *
 * @param condition the condition a row takes the clause on; none for a clause every row takes.
 * @param values the value the clause gives each data column of the table, in their order; none for a clause that deletes.
 */
case class MergeIntoClause(condition: Option[Expression], values: Option[Seq[Expression]])

/**
 * Result of the record write of the DataFrame write path.
 *
 * @param extraCommitMetadata entries the write wants recorded in the commit metadata.
 */
case class DataFrameWriteResult(writeResult: HoodieWriteResult,
                                extraCommitMetadata: Map[String, String] = Map.empty) {

  def addExtraMetadata(commitMetadata: HoodieCommitMetadata): Unit =
    extraCommitMetadata.foreach { case (key, value) => commitMetadata.addMetadata(key, value) }
}

/**
 * The record write of a datasource write as DataFrame transformations: everything between a
 * started instant and the write statuses handed to the commit. The implementation lives in the
 * hudi-spark-dataframe module, which depends on this one, so it is resolved by name.
 */
trait DataFrameWritePath {

  /** Why the write cannot run on this path, if it cannot. */
  def unsupportedReason(spec: DataFrameWriteSpec): Option[String]

  /**
   * Why the path cannot evaluate the clauses of a MERGE INTO in the plan of a write to the table, by what the table
   * alone says, if it cannot. [[unsupportedReason]] declines such a write as well.
   */
  def mergeClausesUnsupportedByTable(spec: DataFrameWriteSpec): Option[String]

  /** Options the write client must be created with for the path to write the records. */
  def clientOptions(spec: DataFrameWriteSpec): Map[String, String]

  /**
   * Writes the rows of `df` under the already started `instantTime`. The returned write statuses
   * are not committed.
   */
  def write(spec: DataFrameWriteSpec,
            client: SparkRDDWriteClient[_],
            instantTime: String,
            df: DataFrame): DataFrameWriteResult
}

object DataFrameWritePath {

  private val log = LoggerFactory.getLogger(getClass)

  val IMPLEMENTATION_CLASS = "org.apache.hudi.dataframe.HoodieDataFrameWriter"

  /** Prefix of the log line that reports a write staying on the RDD write path. */
  val FALLBACK_LOG_PREFIX = "DataFrame write path not used: "

  private lazy val implementation: Option[DataFrameWritePath] = {
    try {
      Some(getClass.getClassLoader.loadClass(IMPLEMENTATION_CLASS)
        .getDeclaredConstructor().newInstance().asInstanceOf[DataFrameWritePath])
    } catch {
      case _: ClassNotFoundException => None
    }
  }

  def isAvailable: Boolean = implementation.isDefined

  private def fallbackEnabled(spec: DataFrameWriteSpec): Boolean =
    spec.parameters.getOrElse(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key,
      DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.defaultValue.toString).toBoolean

  private val selectionListeners = new CopyOnWriteArrayList[(DataFrameWriteSpec, Option[String]) => Unit]()

  /**
   * Runs `body` with `listener` told of every write the path is enabled for and [[select]] decides
   * meanwhile, on the thread that decides it: the write, and the reason it stays on the RDD write
   * path when it does; and of every MERGE INTO whose clauses [[offersMergeClauses]] keeps from the
   * path, with the reason. Tests assert the path of a write with it.
   */
  def listeningToSelections[T](listener: (DataFrameWriteSpec, Option[String]) => Unit)(body: => T): T = {
    selectionListeners.add(listener)
    try {
      body
    } finally {
      selectionListeners.remove(listener)
    }
  }

  /**
   * Whether the clauses of the MERGE INTO of `spec` are offered to the DataFrame write path: not when what the table
   * alone says keeps the path from evaluating them, for which the listeners are told the reason as for a write the
   * path declines, and the statement fails when falling back is disabled.
   */
  def offersMergeClauses(spec: DataFrameWriteSpec): Boolean = {
    val reason = implementation.flatMap(_.mergeClausesUnsupportedByTable(spec))
    reason.foreach(r => selectionListeners.forEach(listener => listener(spec, Some(r))))
    reason match {
      case Some(r) if !fallbackEnabled(spec) => throw notSupported(r)
      case Some(r) =>
        log.warn(s"$FALLBACK_LOG_PREFIX$r")
        false
      case None => implementation.isDefined
    }
  }

  private def notSupported(reason: String): HoodieNotSupportedException = new HoodieNotSupportedException(
    s"$FALLBACK_LOG_PREFIX$reason, and ${DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key} is false")

  /**
   * The DataFrame write path for the write, when it is enabled and supports the write;
   * otherwise the write stays on the RDD write path, or fails when falling back is disabled.
   */
  def select(spec: DataFrameWriteSpec): Option[DataFrameWritePath] = {
    val enabled = spec.parameters.getOrElse(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key,
      DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.defaultValue.toString).toBoolean
    if (!enabled) {
      None
    } else {
      val reason = implementation match {
        case None => Some("the hudi-spark-dataframe module is not on the classpath")
        case Some(path) => path.unsupportedReason(spec)
      }
      selectionListeners.forEach(listener => listener(spec, reason))
      reason match {
        case Some(r) if !fallbackEnabled(spec) => throw notSupported(r)
        case Some(r) =>
          log.warn(s"$FALLBACK_LOG_PREFIX$r")
          None
        case None =>
          log.info(s"DataFrame write path used for ${spec.operation.value}")
          implementation
      }
    }
  }
}
