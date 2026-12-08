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

package org.apache.hudi.common.table.read.buffer;

import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.PartialUpdateMode;
import org.apache.hudi.common.table.log.KeySpec;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.HoodieReadStats;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.concurrent.TimeUnit;

class UnmergedFileGroupRecordBuffer<T> extends FileGroupRecordBuffer<T> {

  private final Deque<HoodieLogBlock> currentInstantLogBlocks;
  private final HoodieReadStats readStats;
  private ClosableIterator<T> recordIterator;
  private HoodieSchema logRecordSchema;
  // Size of the content the record iterator holds: HoodieDataBlock frees the content of a block as soon as the
  // iterator over its records exists, so the block itself no longer reports it
  private long currentBlockContentSize;
  // Nanoseconds spent reading the log blocks that do not add up to a whole millisecond yet
  private long pendingLogReadNanos;

  UnmergedFileGroupRecordBuffer(
      HoodieReaderContext<T> readerContext,
      RecordMergeMode recordMergeMode,
      Option<PartialUpdateMode> partialUpdateModeOpt,
      TypedProperties props,
      HoodieReadStats readStats) {
    super(readerContext, recordMergeMode, partialUpdateModeOpt, props, Collections.emptyList(), null);
    this.readStats = readStats;
    this.currentInstantLogBlocks = new ArrayDeque<>();
  }

  @Override
  protected boolean doHasNext() {
    ValidationUtils.checkState(baseFileIterator != null, "Base file iterator has not been set yet");

    // Output from base file first.
    if (baseFileIterator.hasNext()) {
      nextRecordAlreadyCounted = false;
      nextRecord = bufferedRecordConverter.convert(readerContext.getRecordContext().seal(readerSchema, baseFileIterator.next()));
      return true;
    }

    // The blocks are only queued while the log files are scanned: their records are read here, so the time this
    // takes is part of the time the log files are read in.
    long startTimeNanos = System.nanoTime();
    try {
      while ((recordIterator == null || !recordIterator.hasNext()) && !currentInstantLogBlocks.isEmpty()) {
        HoodieLogBlock logBlock = currentInstantLogBlocks.pop();
        if (logBlock instanceof HoodieDataBlock) {
          HoodieDataBlock dataBlock = (HoodieDataBlock) logBlock;
          // The iterator reads the records from the content of the block, which the block frees as soon as the
          // iterator exists, so the size of the content the iterator holds is taken before the iterator is created.
          currentBlockContentSize = dataBlock.getRecordsIteratorSizeInBytes();
          Pair<ClosableIterator<T>, HoodieSchema> iteratorSchemaPair = getRecordsIterator(dataBlock, Option.empty());
          if (recordIterator != null) {
            recordIterator.close();
          }
          recordIterator = iteratorSchemaPair.getLeft();
          logRecordSchema = iteratorSchemaPair.getRight();
        }
      }
      if (recordIterator == null || !recordIterator.hasNext()) {
        return false;
      }
      nextRecord = bufferedRecordConverter.convert(readerContext.getRecordContext().seal(logRecordSchema, recordIterator.next()));
      // The record comes from the content of the block being read, which this buffer already counts, unless the
      // block handed no content to its iterator (a native log block)
      nextRecordAlreadyCounted = currentBlockContentSize > 0;
      readStats.incrementNumInserts();
      return true;
    } finally {
      addLogReadTime(System.nanoTime() - startTimeNanos);
    }
  }

  private void addLogReadTime(long elapsedNanos) {
    pendingLogReadNanos += elapsedNanos;
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(pendingLogReadNanos);
    if (elapsedMs > 0) {
      pendingLogReadNanos -= TimeUnit.MILLISECONDS.toNanos(elapsedMs);
      readStats.setTotalLogReadTimeMs(readStats.getTotalLogReadTimeMs() + elapsedMs);
    }
  }

  @Override
  public long getMemoryUsageInBytes() {
    // Nothing is merged into the records map of this buffer, which stays empty: the log blocks it holds for the
    // current instant, the content of the block being read, and what the iterator over the records of that block
    // retains, are the memory of this read.
    long blocksSize = currentBlockContentSize + (recordIterator == null ? 0L : recordIterator.getRetainedSizeInBytes());
    for (HoodieLogBlock logBlock : currentInstantLogBlocks) {
      // A block that is read lazily holds no content until its records are read, but it holds its header, which can
      // be large: the positions of the records of the block are encoded in it
      blocksSize += logBlock.getRetainedSizeInBytes();
    }
    return getRecordsMemoryUsageInBytes() + nextRecordMemoryUsageInBytes() + blocksSize;
  }

  @Override
  public ClosableIterator<BufferedRecord<T>> getLogRecordIterator() {
    throw new UnsupportedOperationException("Not supported for " + this.getClass().getSimpleName());
  }

  @Override
  public BufferType getBufferType() {
    return BufferType.UNMERGED;
  }

  @Override
  public void processDataBlock(HoodieDataBlock dataBlock, Option<KeySpec> keySpecOpt) {
    this.currentInstantLogBlocks.add(dataBlock);
  }

  @Override
  public void processNextDataRecord(BufferedRecord<T> record, Serializable index) {
    // no-op
  }

  @Override
  public void processDeleteBlock(HoodieDeleteBlock deleteBlock) {
    // no-op
  }

  @Override
  public boolean containsLogRecord(String recordKey) {
    throw new UnsupportedOperationException("Not supported for " + this.getClass().getSimpleName());
  }

  @Override
  public void close() {
    if (recordIterator != null) {
      recordIterator.close();
    }
    super.close();
  }
}
