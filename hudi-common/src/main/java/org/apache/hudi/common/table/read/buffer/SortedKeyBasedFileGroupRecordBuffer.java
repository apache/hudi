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
import org.apache.hudi.common.table.PartialUpdateMode;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.UpdateProcessor;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.stream.Collectors;

/**
 * An extension of {@link KeyBasedFileGroupRecordBuffer} that sorts the log records based on the record key when joining with the base file records.
 * This assumes that the base file records are already sorted by the record key.
 */
class SortedKeyBasedFileGroupRecordBuffer<T> extends KeyBasedFileGroupRecordBuffer<T> {

  // when sorting is enabled, this will hold the base file record if it was not used in the previous iteration
  private Option<T> queuedBaseFileRecord = Option.empty();
  private Queue<String> logRecordKeysSorted = null;
  private BufferedRecord<T> lastAppliedDelete;
  // The memory of the records the map read back from disk when this buffer took the values it sorts, which the sorted
  // copy of them holds from here on; the records the map holds in memory are counted by the map itself
  private long spilledRecordsSizeInBytes;

  SortedKeyBasedFileGroupRecordBuffer(HoodieReaderContext<T> readerContext,
                                      RecordMergeMode recordMergeMode,
                                      Option<PartialUpdateMode> partialUpdateModeOpt,
                                      TypedProperties props,
                                      List<String> orderingFieldNames,
                                      UpdateProcessor<T> updateProcessor) {
    super(readerContext, recordMergeMode, partialUpdateModeOpt, props, orderingFieldNames, updateProcessor);
  }

  @Override
  protected void initializeLogRecordIterator() {
    // This buffer is only used when the base file format is HFile (requireSortedRecords()), which orders
    // keys by UTF-8 bytes, not String (UTF-16) order, so sort with the matching comparator.
    // The map reads every record it spilled to disk back into memory for this copy, so what the copy holds beyond
    // the records the map still has in memory is accounted for here.
    List<BufferedRecord<T>> values = new ArrayList<>(records.size());
    spilledRecordsSizeInBytes = 0L;
    ExternalSpillableMap.InMemoryAwareIterator<BufferedRecord<T>> iterator = records.iterator();
    while (iterator.hasNext()) {
      BufferedRecord<T> value = iterator.next();
      values.add(value);
      if (!iterator.isLastValueInMemory()) {
        spilledRecordsSizeInBytes += getRecordSizeInBytes(value);
      }
    }
    logRecordIterator = values.stream()
        .sorted(Comparator.comparing(BufferedRecord::getRecordKey, StringUtils.UTF8_LEXICOGRAPHIC_COMPARATOR))
        .iterator();
  }

  @Override
  protected boolean isLogRecordCountedByTheRecordsMap() {
    // Every record of the sorted copy is counted: the ones the map holds in memory by the map, the ones it read back
    // from disk by this buffer
    return true;
  }

  @Override
  public long getMemoryUsageInBytes() {
    return super.getMemoryUsageInBytes() + spilledRecordsSizeInBytes;
  }

  @Override
  protected boolean hasNextBaseRecord(T baseRecord) throws IOException {
    String recordKey = readerContext.getRecordContext().getRecordKey(baseRecord, readerSchema);
    int comparison = 0;
    while (!getLogRecordKeysSorted().isEmpty() && (comparison = StringUtils.compareUtf8Bytes(getLogRecordKeysSorted().peek(), recordKey)) <= 0) {
      String nextLogRecordKey = getLogRecordKeysSorted().poll();
      if (comparison == 0) {
        break; // Log record key matches the base record key, exit loop after removing the key from the queue of log record keys
      }
      // Handle the case where the next record is only present in the log records
      BufferedRecord<T> nextLogRecord = records.remove(nextLogRecordKey);
      // The record was taken out of the map, which no longer counts it
      nextRecordAlreadyCounted = false;
      nextRecord = updateProcessor.processUpdate(nextLogRecordKey, null, nextLogRecord, nextLogRecord.isDelete());
      if (nextRecord != null) {
        // If the next log record does not result in a deletion, or we are emitting deletes, we can return it
        // and queue the base record, which is already read from the iterator, for the next iteration
        queuedBaseFileRecord = Option.of(baseRecord);
        return true;
      }
      // Iterate until the next log record key is greater than or equal to the base record key
    }
    // if last comparison shows the keys are equal, we remove the log record info, otherwise we can just assume there is no log record for this key
    return mergeBaseRecord(recordKey, baseRecord, comparison == 0 ? records.remove(recordKey) : null);
  }

  /**
   * Base records with the same key are adjacent, so only the delete of the last key is kept.
   */
  @Override
  protected void putAppliedDelete(String recordKey, BufferedRecord<T> delete) {
    lastAppliedDelete = delete;
  }

  @Override
  protected BufferedRecord<T> getAppliedDelete(String recordKey) {
    return lastAppliedDelete != null && lastAppliedDelete.getRecordKey().equals(recordKey) ? lastAppliedDelete : null;
  }

  @Override
  protected boolean doHasNext() throws IOException {
    ValidationUtils.checkState(baseFileIterator != null, "Base file iterator has not been set yet");

    if (queuedBaseFileRecord.isPresent()) {
      T nextRecord = queuedBaseFileRecord.get();
      queuedBaseFileRecord = Option.empty();
      if (hasNextBaseRecord(nextRecord)) {
        return true;
      }
    }
    return super.doHasNext();
  }

  private Queue<String> getLogRecordKeysSorted() {
    if (logRecordKeysSorted == null) {
      logRecordKeysSorted = records.keySet().stream().map(Object::toString)
          .collect(Collectors.toCollection(() -> new PriorityQueue<>(StringUtils.UTF8_LEXICOGRAPHIC_COMPARATOR)));
    }
    return logRecordKeysSorted;
  }
}
