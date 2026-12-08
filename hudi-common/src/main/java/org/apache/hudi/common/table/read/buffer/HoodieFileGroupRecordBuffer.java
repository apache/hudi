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

import org.apache.hudi.common.table.log.KeySpec;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.read.BatchSupport;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;

import java.io.IOException;
import java.io.Serializable;
import java.util.Map;

public interface HoodieFileGroupRecordBuffer<T> {
  enum BufferType {
    // Merging based on record key.
    KEY_BASED_MERGE,
    // Merging based on record position.
    POSITION_BASED_MERGE,
    // No Merging at all.
    UNMERGED
  }

  /**
   * @return The merge strategy implemented.
   */
  BufferType getBufferType();

  /**
   * Process a log data block, and store the resulting records into the buffer.
   *
   * @param dataBlock
   * @param keySpecOpt
   * @throws IOException
   */
  void processDataBlock(HoodieDataBlock dataBlock, Option<KeySpec> keySpecOpt) throws IOException;

  /**
   * Process a next record in a log data block.
   *
   * @param record Buffered record
   * @param index  Record key or position
   * @throws Exception
   */
  void processNextDataRecord(BufferedRecord<T> record, Serializable index) throws IOException;

  /**
   * Process a log delete block, and store the resulting records into the buffer.
   *
   * @param deleteBlock
   * @throws IOException
   */
  void processDeleteBlock(HoodieDeleteBlock deleteBlock) throws IOException;

  /**
   * Check if a record exists in the buffered records.
   */
  boolean containsLogRecord(String recordKey);

  /**
   * @return the number of log records in the buffer.
   */
  int size();

  /**
   * @return the estimated number of bytes the buffered records occupy in memory, which an engine that accounts for
   * the memory of a read has to charge to the task reading this file group.
   */
  default long getMemoryUsageInBytes() {
    return 0L;
  }

  /**
   * @return the total number of log records processed.
   */
  long getTotalLogRecords();

  /**
   * @return An iterator on the log records.
   */
  ClosableIterator<BufferedRecord<T>> getLogRecordIterator();

  /**
   * @return The underlying data stored in the buffer.
   */
  Map<Serializable, BufferedRecord<T>> getLogRecords();

  /**
   * Link the base file iterator for consequential merge.
   *
   * @param baseFileIterator
   */
  void setBaseFileIterator(ClosableIterator<T> baseFileIterator);

  /**
   * Check if next merged record exists.
   *
   * @return true if it has, otherwise false.
   */
  boolean hasNext() throws IOException;

  /**
   *
   * @return output the next merged buffered record.
   */
  BufferedRecord<T> next();

  void close();

  /**
   * A matcher of the buffered log records to the rows of base file batches, once the log files are loaded. Empty when
   * the records cannot be matched that way: they were spilled to disk, they need partial merging, or they mix record
   * keys and positions.
   */
  default Option<BatchMatcher<T>> batchMatcher(BatchSupport<T, ?> batchSupport) {
    return Option.empty();
  }
}
