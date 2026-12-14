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
import org.apache.hudi.table.action.commit.BaseWriteHelper

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, Expression, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, Distribution, Partitioning}
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode}

/**
 * The rows of a join of input rows with the stored rows of their keys, failing on a key that more than one input row
 * matches a stored row of, as the cardinality check of an upsert fails ([[BaseWriteHelper.multipleMatchesException]]).
 * Each input row meets every stored row of its key in the join, so two input rows that match a stored row of a key
 * match the same one.
 *
 * @param keys      the keys of the join.
 * @param recordKey the record key of the input row.
 * @param inputRow  the long that tells the input rows of a key apart.
 * @param matches   whether the input row matches the stored row it is joined with.
 * @param partition the partition path of the stored row.
 * @param fileId    the file id of the stored row.
 */
case class MultipleMatchesCheck(keys: Seq[Expression],
                                recordKey: Expression,
                                inputRow: Expression,
                                matches: Expression,
                                partition: Expression,
                                fileId: Expression,
                                child: LogicalPlan) extends UnaryNode {

  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): MultipleMatchesCheck = copy(child = newChild)
}

object MultipleMatchesCheck extends SparkAdapterSupport {

  /** [[MultipleMatchesCheck]] as a plan over the plan of `rows`. */
  def of(rows: DataFrame, keys: Seq[Expression], recordKey: Expression, inputRow: Expression, matches: Expression,
         partition: Expression, fileId: Expression): DataFrame = {
    MultipleMatchesCheckStrategy.register(rows.sparkSession)
    sparkAdapter.getUnsafeUtils.createDataFrameFrom(rows.sparkSession,
      MultipleMatchesCheck(keys, recordKey, inputRow, matches, partition, fileId, rows.queryExecution.analyzed))
  }
}

/** Plans a [[MultipleMatchesCheck]] as a [[MultipleMatchesCheckExec]]. */
object MultipleMatchesCheckStrategy extends SparkStrategy {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case check: MultipleMatchesCheck =>
      MultipleMatchesCheckExec(check.keys, check.recordKey, check.inputRow, check.matches, check.partition, check.fileId,
        planLater(check.child)) :: Nil
    case _ => Nil
  }

  /** Makes the planner of the session plan [[MultipleMatchesCheck]]. */
  def register(spark: SparkSession): Unit = {
    val experimental = spark.experimental
    experimental.synchronized {
      if (!experimental.extraStrategies.contains(this)) {
        experimental.extraStrategies = experimental.extraStrategies :+ this
      }
    }
  }
}

/**
 * Checks each run of rows with the same keys as [[MultipleMatchesCheck]] says, by the first input row of the run that
 * matches. Its child comes clustered and sorted by the keys, as a sort-merge join on the keys gives its rows, so the
 * rows of a key are one run, and the node passes the rows on as they are.
 */
case class MultipleMatchesCheckExec(keys: Seq[Expression],
                                    recordKey: Expression,
                                    inputRow: Expression,
                                    matches: Expression,
                                    partition: Expression,
                                    fileId: Expression,
                                    child: SparkPlan) extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output

  override def requiredChildDistribution: Seq[Distribution] = ClusteredDistribution(keys) :: Nil

  override def requiredChildOrdering: Seq[Seq[SortOrder]] = keys.map(SortOrder(_, Ascending)) :: Nil

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override protected def doExecute(): RDD[InternalRow] = {
    val input = child.output
    val (keys, matchColumns) = (this.keys, Seq(matches, inputRow, recordKey, partition, fileId))
    child.execute().mapPartitionsInternal { rows =>
      val keyOf = UnsafeProjection.create(keys, input)
      val matchOf = UnsafeProjection.create(matchColumns, input)
      var key: UnsafeRow = null
      // Whether an input row of the key matched, and which one did first.
      var keyMatched = false
      var matchingInputRow = 0L
      rows.map { row =>
        val rowKey = keyOf(row)
        if (key == null || key != rowKey) {
          key = rowKey.copy()
          keyMatched = false
        }
        val matched = matchOf(row)
        if (!matched.isNullAt(0) && matched.getBoolean(0)) {
          val current = matched.getLong(1)
          if (keyMatched && matchingInputRow != current) {
            throw BaseWriteHelper.multipleMatchesException(matched.getUTF8String(2).toString,
              matched.getUTF8String(3).toString, matched.getUTF8String(4).toString)
          }
          keyMatched = true
          matchingInputRow = current
        }
        row
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): MultipleMatchesCheckExec = copy(child = newChild)
}
