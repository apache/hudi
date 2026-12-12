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

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, Expression, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, Distribution, Partitioning}
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}

/**
 * The first row of each key of its child in the order `ordering` gives the rows of a key: one row
 * per key, the others dropped.
 */
case class FirstRowOfKey(keys: Seq[Expression], ordering: Seq[SortOrder], child: LogicalPlan) extends UnaryNode {

  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): FirstRowOfKey = copy(child = newChild)
}

object FirstRowOfKey extends SparkAdapterSupport {

  /** The first row of each key of `rows`, as a plan over the plan of `rows`. */
  def of(rows: DataFrame, keys: Seq[Expression], ordering: Seq[SortOrder]): DataFrame = {
    FirstRowOfKeyStrategy.register(rows.sparkSession)
    sparkAdapter.getUnsafeUtils.createDataFrameFrom(rows.sparkSession, FirstRowOfKey(keys, ordering, rows.queryExecution.analyzed))
  }
}

/** Plans a [[FirstRowOfKey]] as a [[FirstRowOfKeyExec]]. */
object FirstRowOfKeyStrategy extends SparkStrategy {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case first: FirstRowOfKey => FirstRowOfKeyExec(first.keys, first.ordering, planLater(first.child)) :: Nil
    case _ => Nil
  }

  /** Makes the planner of the session plan [[FirstRowOfKey]]. */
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
 * Keeps the first row of each run of rows with the same keys. Its child comes clustered by the
 * keys and sorted by them and then by `ordering`, so the rows of a key are one run and the row
 * `ordering` puts first leads it. A join on the keys over it takes that clustering and order as
 * they are, so the rows of a key are brought together by the exchange and sort of the join.
 */
case class FirstRowOfKeyExec(keys: Seq[Expression], ordering: Seq[SortOrder], child: SparkPlan) extends UnaryExecNode {

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override def output: Seq[Attribute] = child.output

  override def requiredChildDistribution: Seq[Distribution] = ClusteredDistribution(keys) :: Nil

  override def requiredChildOrdering: Seq[Seq[SortOrder]] = (keys.map(SortOrder(_, Ascending)) ++ ordering) :: Nil

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override protected def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val keys = this.keys
    val input = child.output
    child.execute().mapPartitionsInternal { rows =>
      val keyOf = UnsafeProjection.create(keys, input)
      var previous: UnsafeRow = null
      rows.filter { row =>
        val key = keyOf(row)
        if (previous != null && previous == key) {
          false
        } else {
          previous = key.copy()
          numOutputRows += 1
          true
        }
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): FirstRowOfKeyExec = copy(child = newChild)
}
