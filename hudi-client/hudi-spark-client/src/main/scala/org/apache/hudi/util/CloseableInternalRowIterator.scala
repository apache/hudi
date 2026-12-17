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

package org.apache.hudi.util

import org.apache.hudi.common.util.collection.ClosableIterator

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.vectorized.ColumnarBatch

import java.io.Closeable

/**
 * A [[ClosableIterator]] returning [[InternalRow]] by iterating through the entries returned
 * by a Spark reader.
 *
 * @param iterator the input iterator that can either contain [[InternalRow]] (non-vectorized)
 *                 or [[ColumnarBatch]] (vectorized), as returned by the Spark reader.
 */
class CloseableInternalRowIterator(iterator: Iterator[_]) extends ClosableIterator[InternalRow] {
  private var batch: ColumnarBatch = _
  private var rowInBatch = 0
  // Projects the rows of a batch to UnsafeRows, as Spark's ColumnarToRow does, so that a caller
  // copying a row copies one buffer instead of boxing each column.
  private var toUnsafe: UnsafeProjection = _
  private var pendingRow: InternalRow = _

  override def close(): Unit = {
    iterator match {
      case iterator: Iterator[_] with Closeable => iterator.close()
      case _ =>
    }
  }

  override def hasNext: Boolean = {
    if (pendingRow != null || (batch != null && rowInBatch < batch.numRows())) {
      return true
    }
    while (iterator.hasNext) {
      iterator.next() match {
        case next: ColumnarBatch =>
          batch = next
          rowInBatch = 0
          if (next.numRows() > 0) {
            return true
          }
        case row: InternalRow =>
          batch = null
          pendingRow = row
          return true
      }
    }
    false
  }

  override def next: InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException()
    }
    if (pendingRow != null) {
      val row = pendingRow
      pendingRow = null
      row
    } else {
      if (toUnsafe == null) {
        toUnsafe = UnsafeProjection.create(
          (0 until batch.numCols()).map(i => batch.column(i).dataType()).toArray)
      }
      val row = toUnsafe(batch.getRow(rowInBatch))
      rowInBatch += 1
      row
    }
  }
}
