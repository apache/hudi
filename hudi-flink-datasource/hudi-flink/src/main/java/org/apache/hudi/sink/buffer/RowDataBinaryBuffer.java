/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.sink.buffer;

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.util.MutableObjectIterator;

import java.io.IOException;

/** Paged row storage owned by one write bucket. */
public interface RowDataBinaryBuffer {
  /**
   * Appends a row, returning false if the buffer runs out of pages.
   * A failed append may leave a partial row. Only previously appended rows may be read.
   * Do not write again until the buffer has been fully reset or replaced.
   */
  boolean write(RowData row) throws IOException;

  boolean isEmpty();

  MutableObjectIterator<BinaryRowData> getIterator();

  default void sortIfNeeded() {
    // Sequential buffers already have the required iteration order.
  }

  /**
   * Discards all rows, including any partial last row, and leaves the buffer ready for a new batch.
   * Existing iterators and rows backed by the buffer's pages must no longer be used.
   */
  void reset();

  /** Returns all pages to the pool. The buffer must not be used afterwards. */
  void dispose();
}
