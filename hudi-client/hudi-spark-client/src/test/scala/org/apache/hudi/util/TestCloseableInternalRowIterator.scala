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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarBatch}
import org.apache.spark.unsafe.types.UTF8String
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows}
import org.junit.jupiter.api.Test

class TestCloseableInternalRowIterator {

  private def batch(ids: Seq[Int]): ColumnarBatch = {
    val idVector = new OnHeapColumnVector(math.max(ids.size, 1), IntegerType)
    val nameVector = new OnHeapColumnVector(math.max(ids.size, 1), StringType)
    ids.zipWithIndex.foreach { case (id, i) =>
      idVector.putInt(i, id)
      if (id % 3 == 0) {
        nameVector.putNull(i)
      } else {
        nameVector.putByteArray(i, s"name$id".getBytes("UTF-8"))
      }
    }
    new ColumnarBatch(Array[ColumnVector](idVector, nameVector), ids.size)
  }

  private def readAll(iterator: CloseableInternalRowIterator): Seq[(Int, String)] = {
    val rows = Seq.newBuilder[(Int, String)]
    while (iterator.hasNext) {
      // Rows are reused by the iterator, as a Spark reader's are, so read them before advancing.
      val row = iterator.next
      rows += ((row.getInt(0), if (row.isNullAt(1)) null else row.getUTF8String(1).toString))
    }
    rows.result()
  }

  private def expected(ids: Seq[Int]): Seq[(Int, String)] = ids.map(id => (id, if (id % 3 == 0) null else s"name$id"))

  @Test
  def testReadsEveryRowOfEveryBatch(): Unit = {
    val iterator = new CloseableInternalRowIterator(Iterator(batch(0 until 4), batch(Seq.empty), batch(4 until 9), batch(9 until 10)))
    assertEquals(expected(0 until 10), readAll(iterator))
    assertFalse(iterator.hasNext)
    assertThrows(classOf[NoSuchElementException], () => iterator.next)
  }

  @Test
  def testReadsRowsOfARowReader(): Unit = {
    val rows: Iterator[InternalRow] = (0 until 5).iterator.map(id =>
      new GenericInternalRow(Array[Any](id, if (id % 3 == 0) null else UTF8String.fromString(s"name$id"))))
    assertEquals(expected(0 until 5), readAll(new CloseableInternalRowIterator(rows)))
  }

  @Test
  def testHasNextDoesNotSkipRows(): Unit = {
    val iterator = new CloseableInternalRowIterator(Iterator(batch(Seq(1)), batch(Seq.empty), batch(Seq(2))))
    assert(iterator.hasNext && iterator.hasNext)
    assertEquals(1, iterator.next.getInt(0))
    assert(iterator.hasNext && iterator.hasNext)
    assertEquals(2, iterator.next.getInt(0))
    assertFalse(iterator.hasNext)
  }
}
