/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.sink.partitioner.index;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.sink.buffer.SequentialRowDataBuffer;
import org.apache.hudi.sink.common.AbstractStreamWriteFunction;
import org.apache.hudi.sink.event.WriteMetadataEvent;
import org.apache.hudi.table.HoodieFlinkTable;
import org.apache.hudi.util.MutableIteratorWrapperIterator;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.util.MemorySegmentPool;
import org.apache.flink.util.Collector;
import org.apache.flink.util.IOUtils;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * A Flink stream writing function that handles writing index records to the metadata table.
 *
 * <p>This function is responsible for:
 * <ul>
 *   <li>Buffering incoming index rows in memory using a binary buffer</li>
 *   <li>Converting index rows to {@link HoodieRecord} instances</li>
 *   <li>Writing index records to metadata partitions via the write client</li>
 *   <li>Coordinating checkpoint barriers and flush operations</li>
 * </ul>
 *
 * <p>The function operates as part of the Flink sink topology for Hudi tables, specifically
 * handling the index writing phase. It buffers index rows in an in-memory binary buffer and
 * flushes them during snapshot state (checkpoint) or when the memory pool is exhausted. Upon
 * the checkpoint and `endInput` invoking (indicated by {@code lastBatch=true}), it closes
 * the metadata writer for the current instant.
 */
@Slf4j
public class IndexWriteFunction extends AbstractStreamWriteFunction<RowData> {

  private static final long serialVersionUID = 1L;

  private transient MemorySegmentPool memorySegmentPool;

  private transient SequentialRowDataBuffer indexDataBuffer;

  /**
   * Hoodie Flink table.
   */
  private transient HoodieFlinkTable<?> flinkTable;

  private transient Function<RowData, String> dedupKeyExtractor;

  public IndexWriteFunction(Configuration conf) {
    super(conf, true);
  }

  @Override
  public void open(Configuration parameters) throws Exception {
    super.open(parameters);
    this.flinkTable = this.writeClient.getHoodieTable();
    this.memorySegmentPool = this.memorySegmentPoolFactory.createMemorySegmentPool(
        config,
        config.get(FlinkOptions.INDEX_RLI_WRITE_BUFFER_SIZE) * 1024 * 1024);
    this.indexDataBuffer = createIndexBuffer();
    this.dedupKeyExtractor = this.writeClient.getConfig().isRecordLevelIndexEnabled()
        ? IndexWriteFunction::getPartitionedDedupKey : IndexRowUtils::getRecordKey;
  }

  private SequentialRowDataBuffer createIndexBuffer() {
    return new SequentialRowDataBuffer(IndexRowUtils.INDEX_ROW_TYPE, memorySegmentPool);
  }

  @Override
  protected void sendWriteMetadataEvent(WriteMetadataEvent metadataEvent) {
    this.correspondent.sendWriteMetadataEvent(metadataEvent);
  }

  @Override
  public void processElement(RowData indexRow, Context ctx, Collector<RowData> out) throws Exception {
    boolean success = indexDataBuffer.write(indexRow);
    if (!success) {
      // flushes the buffer if the memory pool is full
      flushBuffer(false, false);
      // try to write index row again
      if (!indexDataBuffer.write(indexRow)) {
        throw new HoodieException("Index write buffer is too small to hold a single record.");
      }
    }
  }

  @Override
  public void snapshotState() {
    flushBuffer(true, false);
  }

  private void flushBuffer(boolean lastBatch, boolean endInput) {
    // in case of there is no index record during the checkpoint interval, request instant from coordinator.
    this.currentInstant = instantToWrite(true);
    Pair<List<HoodieRecord>, Set<String>> indexRecordsAndPartitions = prepareIndexRecordsAndPartitions();
    HoodieData<HoodieRecord> indexRecords = HoodieListData.eager(indexRecordsAndPartitions.getLeft());
    List<WriteStatus> writeStatus = this.writeClient.streamWriteToMetadataPartitions(
        flinkTable, indexRecords, indexRecordsAndPartitions.getRight(), this.currentInstant).collectAsList();

    final WriteMetadataEvent event = WriteMetadataEvent.builder()
        .taskID(taskID)
        .checkpointId(this.checkpointId)
        .instantTime(this.currentInstant)
        .writeStatus(writeStatus)
        .lastBatch(lastBatch)
        .endInput(endInput)
        .metadataTable(true)
        .build();

    this.correspondent.sendWriteMetadataEvent(event);
    this.writeStatuses.addAll(writeStatus);

    // A failed append may have left a partial index row; never append to the old buffer again.
    this.indexDataBuffer.dispose();
    this.indexDataBuffer = createIndexBuffer();
    // close the metadata writer if the current instant writing is finished.
    if (lastBatch) {
      this.writeClient.cleanResources(this.currentInstant);
    }
  }

  private Pair<List<HoodieRecord>, Set<String>> prepareIndexRecordsAndPartitions() {
    BinaryRowData reusedRow = new BinaryRowData(IndexRowUtils.INDEX_ROW_TYPE.getFieldCount());
    Iterator<BinaryRowData> rowItr = new MutableIteratorWrapperIterator<>(indexDataBuffer.getIterator(), () -> reusedRow);
    Set<String> dataPartitions = new HashSet<>();
    HoodieWriteConfig writeConfig = writeClient.getConfig();
    // deduplicate the index records using commit time ordering.
    Map<String, HoodieRecord> keyAndRecordMap = new LinkedHashMap<>();
    long currentInstantMillis = HoodieMetadataPayload.parseRecordIndexInstantTime(this.currentInstant);
    while (rowItr.hasNext()) {
      RowData indexRow = rowItr.next();
      keyAndRecordMap.put(
          dedupKeyExtractor.apply(indexRow),
          IndexRowUtils.convertToHoodieRecord(currentInstantMillis, indexRow, writeConfig));
      dataPartitions.add(IndexRowUtils.getPartition(indexRow));
    }
    return Pair.of(new ArrayList<>(keyAndRecordMap.values()), dataPartitions);
  }

  private static String getPartitionedDedupKey(RowData indexRow) {
    String recordKey = IndexRowUtils.getRecordKey(indexRow);
    return IndexRowUtils.getPartition(indexRow) + "/" + recordKey;
  }

  @Override
  public void endInput() {
    super.endInput();
    // flush index data buffer
    flushBuffer(true, true);
  }

  @Override
  public void handleOperatorEvent(OperatorEvent event) {
    // no-op
  }

  @VisibleForTesting
  @SuppressWarnings("rawtypes")
  public List<HoodieRecord> getDataBuffer() {
    return prepareIndexRecordsAndPartitions().getLeft();
  }

  @Override
  public void close() throws Exception {
    IOUtils.closeAll(
        this.indexDataBuffer == null ? null : this.indexDataBuffer::dispose,
        this.memorySegmentPool instanceof Closeable ? (Closeable) this.memorySegmentPool : null,
        super::close);
  }
}
