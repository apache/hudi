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
import org.apache.hudi.exception.HoodieDuplicateKeyException
import org.apache.hudi.table.action.commit.HoodieWriteHelper

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, Expression, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.LazilyGeneratedOrdering
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.execution.SparkPlan

import scala.collection.mutable.ArrayBuffer

/**
 * The rows of the input row of each key that `ordering` puts first, the others dropped, as combining the input rows
 * of a key keeps one. An input row comes as one row per stored row it is written against, or as one row where it is
 * not located, and its rows share the values `ordering` reads, which tell the input rows of a key apart. With
 * `failsOnDuplicateInserts`, a key with more than one row that is not `located` fails, as the duplicate key check of
 * the inserts of a MERGE INTO fails.
 *
 * @param keys      the keys the input rows are combined by.
 * @param ordering  the order of the input rows of a key, the one to keep first.
 * @param located   whether the row is located in the table.
 * @param recordKey the record key of the row.
 */
case class FirstInputRowOfKey(keys: Seq[Expression],
                              ordering: Seq[SortOrder],
                              located: Expression,
                              recordKey: Expression,
                              failsOnDuplicateInserts: Boolean,
                              child: LogicalPlan) extends UnaryNode {

  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): FirstInputRowOfKey = copy(child = newChild)
}

object FirstInputRowOfKey extends SparkAdapterSupport {

  /** [[FirstInputRowOfKey]] as a plan over the plan of `rows`. */
  def of(rows: DataFrame, keys: Seq[Expression], ordering: Seq[SortOrder], located: Expression, recordKey: Expression,
         failsOnDuplicateInserts: Boolean): DataFrame = {
    FirstInputRowOfKeyStrategy.register(rows.sparkSession)
    sparkAdapter.getUnsafeUtils.createDataFrameFrom(rows.sparkSession,
      FirstInputRowOfKey(keys, ordering, located, recordKey, failsOnDuplicateInserts, rows.queryExecution.analyzed))
  }
}

/** Plans a [[FirstInputRowOfKey]] as a [[FirstInputRowOfKeyExec]]. */
object FirstInputRowOfKeyStrategy extends ExtraStrategy {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case first: FirstInputRowOfKey =>
      FirstInputRowOfKeyExec(first.keys, first.ordering, first.located, first.recordKey, first.failsOnDuplicateInserts,
        planLater(first.child)) :: Nil
    case _ => Nil
  }
}

/**
 * Reduces each run of rows with the same keys as [[FirstInputRowOfKey]] says, holding the rows of the first input row
 * met so far. Its child comes clustered and sorted by the keys, as a sort-merge join on the keys gives its rows, so
 * the rows of a key are one run, and the node takes the rows as they are.
 */
case class FirstInputRowOfKeyExec(keys: Seq[Expression],
                                  ordering: Seq[SortOrder],
                                  located: Expression,
                                  recordKey: Expression,
                                  failsOnDuplicateInserts: Boolean,
                                  child: SparkPlan) extends KeyRunExec {

  override protected def doExecute(): RDD[InternalRow] = {
    val input = child.output
    val (keys, ordering, located, recordKey, failsOnDuplicateInserts) =
      (this.keys, this.ordering, this.located, this.recordKey, this.failsOnDuplicateInserts)
    child.execute().mapPartitionsInternal { rows =>
      val keyOf = UnsafeProjection.create(keys, input)
      val orderOf = UnsafeProjection.create(ordering.map(_.child), input)
      val compare = new LazilyGeneratedOrdering(ordering.zipWithIndex.map { case (order, index) =>
        order.copy(child = BoundReference(index, order.child.dataType, order.child.nullable))
      })
      val locationOf = UnsafeProjection.create(Seq(located, recordKey), input)
      val sorted = rows.buffered
      new Iterator[InternalRow] {
        private var kept: Iterator[InternalRow] = Iterator.empty

        override def hasNext: Boolean = {
          while (!kept.hasNext && sorted.hasNext) {
            kept = firstInputRowOfNextKey()
          }
          kept.hasNext
        }

        override def next(): InternalRow = {
          if (!hasNext) {
            throw new NoSuchElementException
          }
          kept.next()
        }

        /** The rows of the first input row of the next keys. */
        private def firstInputRowOfNextKey(): Iterator[InternalRow] = {
          val key = keyOf(sorted.head).copy()
          var first: UnsafeRow = null
          val rowsOfFirst = ArrayBuffer.empty[InternalRow]
          var inserts = 0
          while (sorted.hasNext && keyOf(sorted.head) == key) {
            val row = sorted.next()
            if (failsOnDuplicateInserts) {
              val location = locationOf(row)
              if (!location.getBoolean(0)) {
                inserts += 1
                if (inserts > 1) {
                  throw new HoodieDuplicateKeyException(location.getUTF8String(1).toString,
                    HoodieWriteHelper.DUPLICATE_SQL_MERGE_INTO_INSERT_DETAIL)
                }
              }
            }
            val order = orderOf(row)
            val comparison = if (first == null) -1 else compare.compare(order, first)
            if (comparison < 0) {
              first = order.copy()
              rowsOfFirst.clear()
            }
            if (comparison <= 0) {
              rowsOfFirst += row.copy()
            }
          }
          rowsOfFirst.iterator
        }
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): FirstInputRowOfKeyExec = copy(child = newChild)
}
