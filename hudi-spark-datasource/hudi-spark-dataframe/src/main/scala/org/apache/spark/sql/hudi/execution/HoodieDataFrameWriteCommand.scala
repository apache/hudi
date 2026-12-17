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


package org.apache.spark.sql.hudi.execution

import org.apache.hudi.SparkAdapterSupport

import org.apache.spark.SparkContext
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.command.DataWritingCommand
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.hudi.command.HoodieCommandMetrics

/**
 * The write of tagged rows to a Hudi table as one command of the SQL plan: its query is the plan
 * that prepares and tags the rows, and running it routes them to their file groups, sizes the
 * new files, and runs the write tasks. The jobs of those steps belong to the execution of this
 * command, which reports what was written as its metrics.
 *
 * @param table name of the table written to.
 * @param operation the write operation.
 * @param instantTime the instant the rows are written under.
 * @param write the write of the rows the physical plan of the query produces.
 */
case class HoodieDataFrameWriteCommand(query: LogicalPlan,
                                       table: String,
                                       operation: String,
                                       instantTime: String,
                                       @transient write: PlanWrite) extends HoodieDataWritingCommand {

  override def outputColumnNames: Seq[String] = query.output.map(_.name)

  override lazy val metrics: Map[String, SQLMetric] = HoodieCommandMetrics.metrics

  override def runWrite(queryPlan: SparkPlan): Seq[Row] = {
    write.run(queryPlan, metrics)
    DataWritingCommand.propogateMetrics(SparkContext.getActive.get, this, metrics)
    Seq.empty
  }

  override protected def stringArgs: Iterator[Any] = Iterator(table, operation, instantTime)

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = copy(query = newChild)
}

object HoodieDataFrameWriteCommand extends SparkAdapterSupport {

  /**
   * Runs `write` as a write command over the plan of `rows`, in a SQL execution of its own, and
   * returns what it returns. A failure of `write` is raised as it is, whatever the execution of
   * the command raises for it.
   */
  def run[T](rows: DataFrame, table: String, operation: String, instantTime: String)
            (write: (SparkPlan, Map[String, SQLMetric]) => T): T = {
    var result: Option[T] = None
    var failure: Option[Throwable] = None
    val command = HoodieDataFrameWriteCommand(rows.queryExecution.analyzed, table, operation, instantTime,
      new PlanWrite((queryPlan, metrics) => {
        try {
          result = Some(write(queryPlan, metrics))
        } catch {
          case e: Throwable =>
            failure = Some(e)
            throw e
        }
      }))
    try {
      HoodieSqlExecution.withActiveSession(rows.sparkSession) {
        sparkAdapter.getUnsafeUtils.createDataFrameFrom(rows.sparkSession, command)
      }
    } catch {
      case e: Throwable => throw failure.getOrElse(e)
    }
    result.get
  }
}

/**
 * What a [[HoodieDataFrameWriteCommand]] runs over the physical plan of its query, setting the
 * metrics of the command from what it wrote.
 */
final class PlanWrite(val run: (SparkPlan, Map[String, SQLMetric]) => Unit)
