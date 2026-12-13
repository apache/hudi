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

import scala.collection.mutable.ArrayBuffer

/**
 * The rows of an input row of a MERGE INTO joined with each stored row of its key, reduced to the stored rows the
 * input row is written against: every live one, or, where no stored row of the key is live, the first one by file id
 * and position with `insertsAtLocation`, and none without. An input row the join locates nowhere stays as it is.
 *
 * @param keys     the record key and partition path of the input rows, one input row each.
 * @param fileId   the file id of the stored row, null for an input row the join locates nowhere.
 * @param position the position of the stored row in its base file.
 * @param live     whether the stored row is live.
 */
case class LiveCopiesOfKey(keys: Seq[Expression],
                           fileId: Expression,
                           position: Expression,
                           live: Expression,
                           insertsAtLocation: Boolean,
                           child: LogicalPlan) extends UnaryNode {

  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): LiveCopiesOfKey = copy(child = newChild)
}

object LiveCopiesOfKey extends SparkAdapterSupport {

  /** [[LiveCopiesOfKey]] as a plan over the plan of `rows`. */
  def of(rows: DataFrame, keys: Seq[Expression], fileId: Expression, position: Expression, live: Expression,
         insertsAtLocation: Boolean): DataFrame = {
    LiveCopiesOfKeyStrategy.register(rows.sparkSession)
    sparkAdapter.getUnsafeUtils.createDataFrameFrom(rows.sparkSession,
      LiveCopiesOfKey(keys, fileId, position, live, insertsAtLocation, rows.queryExecution.analyzed))
  }
}

/** Plans a [[LiveCopiesOfKey]] as a [[LiveCopiesOfKeyExec]]. */
object LiveCopiesOfKeyStrategy extends SparkStrategy {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case copies: LiveCopiesOfKey =>
      LiveCopiesOfKeyExec(copies.keys, copies.fileId, copies.position, copies.live, copies.insertsAtLocation, planLater(copies.child)) :: Nil
    case _ => Nil
  }

  /** Makes the planner of the session plan [[LiveCopiesOfKey]]. */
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
 * Reduces each run of rows with the same keys as [[LiveCopiesOfKey]] says. Its child comes clustered and sorted by
 * the keys, as a sort-merge join on the keys gives its rows, so the rows of an input row are one run, and the node
 * takes the rows as they are.
 */
case class LiveCopiesOfKeyExec(keys: Seq[Expression],
                               fileId: Expression,
                               position: Expression,
                               live: Expression,
                               insertsAtLocation: Boolean,
                               child: SparkPlan) extends UnaryExecNode {

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override def output: Seq[Attribute] = child.output

  override def requiredChildDistribution: Seq[Distribution] = ClusteredDistribution(keys) :: Nil

  override def requiredChildOrdering: Seq[Seq[SortOrder]] = keys.map(SortOrder(_, Ascending)) :: Nil

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override protected def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val input = child.output
    val (keys, fileId, position, live, insertsAtLocation) = (this.keys, this.fileId, this.position, this.live, this.insertsAtLocation)
    child.execute().mapPartitionsInternal { rows =>
      val keyOf = UnsafeProjection.create(keys, input)
      val locationOf = UnsafeProjection.create(Seq(fileId, position, live), input)
      val sorted = rows.buffered
      new Iterator[InternalRow] {
        private var kept: Iterator[InternalRow] = Iterator.empty

        override def hasNext: Boolean = {
          while (!kept.hasNext && sorted.hasNext) {
            kept = reduce(nextRun())
          }
          kept.hasNext
        }

        override def next(): InternalRow = {
          if (!hasNext) {
            throw new NoSuchElementException
          }
          numOutputRows += 1
          kept.next()
        }

        /** The rows of the next keys, each with its file id, position and live flag. */
        private def nextRun(): ArrayBuffer[(InternalRow, UnsafeRow)] = {
          val key = keyOf(sorted.head).copy()
          val run = ArrayBuffer.empty[(InternalRow, UnsafeRow)]
          while (sorted.hasNext && keyOf(sorted.head) == key) {
            val row = sorted.next().copy()
            run += ((row, locationOf(row).copy()))
          }
          run
        }

        private def reduce(run: ArrayBuffer[(InternalRow, UnsafeRow)]): Iterator[InternalRow] = {
          val located = run.filterNot(_._2.isNullAt(0))
          if (located.isEmpty) {
            run.iterator.map(_._1)
          } else {
            val liveCopies = located.filter { case (_, location) => !location.isNullAt(2) && location.getBoolean(2) }
            if (liveCopies.nonEmpty) {
              liveCopies.iterator.map(_._1)
            } else if (insertsAtLocation) {
              // The file group is picked by its file id, and then the row by its position, so a recomputation picks it again.
              val (first, location) = located.minBy { case (_, location) =>
                (location.getUTF8String(0).toString, if (location.isNullAt(1)) Long.MaxValue else location.getLong(1))
              }
              // Each input row of the keys meets the stored row at the location once, and one row alone is inserted there.
              val inputRows = located.count(_._2 == location)
              if (inputRows > 1) {
                throw new IllegalStateException(s"$inputRows input rows of one key are inserted at the location of a deleted copy " +
                  "of the key: the input rows of a key have to be combined before they are joined with its stored rows")
              }
              Iterator(first)
            } else {
              Iterator.empty
            }
          }
        }
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): LiveCopiesOfKeyExec = copy(child = newChild)
}
