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

import org.apache.hudi.sink.exception.MemoryPagesExhaustedException;

import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.runtime.io.disk.RandomAccessInputView;
import org.apache.flink.runtime.io.disk.SimpleCollectingOutputView;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.util.MemorySegmentPool;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.MutableObjectIterator;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;

/** Stores rows in arrival order without a per-row offset index. */
public final class SequentialRowDataBuffer implements RowDataBinaryBuffer {
  private final ArrayList<MemorySegment> pages = new ArrayList<>();
  private final MemorySegmentPool pool;
  private final RowDataSerializer serializer;
  private final SimpleCollectingOutputView output;
  private int numRecords;

  public SequentialRowDataBuffer(RowType rowType, MemorySegmentPool pool) {
    if (pool.freePages() < 1) {
      throw new MemoryPagesExhaustedException("No free page to create a sequential RowData buffer.");
    }
    this.pool = pool;
    this.serializer = new RowDataSerializer(rowType);
    this.output = new SimpleCollectingOutputView(pages, pool, pool.pageSize());
  }

  @Override
  public boolean write(RowData row) throws IOException {
    try {
      serializer.serializeToPages(row, output);
    } catch (EOFException e) {
      // A partial row can occupy several pages. Only complete rows are visible to readers.
      return false;
    }
    numRecords++;
    return true;
  }

  @Override
  public boolean isEmpty() {
    return numRecords == 0;
  }

  @Override
  public MutableObjectIterator<BinaryRowData> getIterator() {
    return new MutableObjectIterator<BinaryRowData>() {
      private final RandomAccessInputView input = new RandomAccessInputView(pages, pool.pageSize());
      private int remaining = numRecords;

      @Override
      public BinaryRowData next(BinaryRowData reuse) throws IOException {
        if (remaining == 0) {
          return null;
        }
        remaining--;
        return (BinaryRowData) serializer.mapFromPages(reuse, input);
      }

      @Override
      public BinaryRowData next() throws IOException {
        return next(new BinaryRowData(serializer.getArity()));
      }
    };
  }

  @Override
  public void reset() {
    returnPages();
    numRecords = 0;
    output.reset();
  }

  @Override
  public void dispose() {
    returnPages();
  }

  private void returnPages() {
    pool.returnAll(pages);
    pages.clear();
  }
}
