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

package org.apache.hudi.sink.append;

import org.apache.hudi.common.util.ObjectSizeCalculator;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.sink.StreamWriteOperatorCoordinator;
import org.apache.hudi.sink.buffer.TotalSizeTracer;
import org.apache.hudi.sink.bulk.sort.SortOperatorGen;
import org.apache.hudi.utils.RuntimeContextUtils;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.generated.GeneratedNormalizedKeyComputer;
import org.apache.flink.table.runtime.generated.GeneratedRecordComparator;
import org.apache.flink.table.runtime.generated.NormalizedKeyComputer;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Sink function to write data with continuous sorting for improved compression.
 *
 * <p>Unlike {@link AppendWriteFunctionWithBIMBufferSort} which uses batch sorting,
 * this function maintains sorted order continuously using a TreeMap, providing:
 * <ul>
 *   <li>Non-blocking inserts (O(log n) vs O(1) + periodic O(n log n))</li>
 *   <li>Incremental draining without re-sorting</li>
 *   <li>Predictable latency (no sort spikes)</li>
 * </ul>
 *
 * <p>Strategy:
 * <ol>
 *   <li>Records are inserted in sorted order (TreeMap)</li>
 *   <li>When buffer reaches max capacity, oldest record(s) are drained synchronously</li>
 *   <li>Drain size is configurable to balance latency vs. throughput vs compression ratio</li>
 * </ol>
 *
 * @param <T> Type of the input record
 * @see StreamWriteOperatorCoordinator
 */
@Slf4j
public class AppendWriteFunctionWithContinuousSort<T> extends AppendWriteFunction<T> {

  private final long maxCapacity;
  private final int drainSize;

  private transient TreeMap<SortKey, RowData> sortedRecords;
  private transient long insertionSequence;
  private transient TotalSizeTracer sizeTracer;

  // Sort key computation
  private transient NormalizedKeyComputer normalizedKeyComputer;
  private transient MemorySegment reusableKeySegment;
  private transient boolean objectReuseEnabled;
  private transient RowDataSerializer rowDataSerializer;

  // Metrics
  private transient long totalDrainOperations;
  private transient long totalDrainedRecords;
  private transient long totalInserted;
  private transient long estimatedRecordSize;

  public AppendWriteFunctionWithContinuousSort(Configuration config, RowType rowType) {
    super(config, rowType);

    // Configuration
    this.maxCapacity = config.get(FlinkOptions.WRITE_BUFFER_SIZE);
    this.drainSize = config.get(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE);

    log.info("AppendWriteFunctionWithContinuousSort created: maxCapacity={}, drainSize={}",
        maxCapacity, drainSize);
  }

  @Override
  public void open(Configuration parameters) throws Exception {
    // Validate configuration before calling super.open() which requires Flink runtime context
    if (maxCapacity <= 0) {
      throw new IllegalArgumentException(
          String.format("Buffer capacity must be positive, got: %d", maxCapacity));
    }

    if (drainSize <= 0) {
      throw new IllegalArgumentException(
          String.format("Drain size must be positive, got: %d", drainSize));
    }

    // Resolve sort keys, falling back to record key if not specified
    List<String> sortKeyList = AppendWriteFunctions.resolveSortKeys(config);

    super.open(parameters);

    log.info("Initializing continuous sort with keys: {}", sortKeyList);

    // Create sort code generator for normalized key computation and record comparison
    SortOperatorGen sortOperatorGen = new SortOperatorGen(rowType, sortKeyList.toArray(new String[0]));
    GeneratedNormalizedKeyComputer generatedKeyComputer = sortOperatorGen.generateNormalizedKeyComputer("ContinuousSortKeyComputer");
    GeneratedRecordComparator generatedComparator = sortOperatorGen.generateRecordComparator("ContinuousSortComparator");

    // Instantiate code-generated components
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    this.normalizedKeyComputer = generatedKeyComputer.newInstance(classLoader);
    RecordComparator recordComparator = generatedComparator.newInstance(classLoader);
    this.sortedRecords = new TreeMap<>(SortKey.comparator(recordComparator));
    this.insertionSequence = 0L;
    this.reusableKeySegment = SortKey.allocateBuffer(normalizedKeyComputer.getNumKeyBytes());

    // Detect object reuse mode and create serializer for copying if needed
    this.objectReuseEnabled = RuntimeContextUtils.isObjectReuseEnabled(getRuntimeContext());
    if (this.objectReuseEnabled) {
      this.rowDataSerializer = new RowDataSerializer(rowType);
    }

    // Initialize metrics
    this.totalDrainOperations = 0;
    this.totalDrainedRecords = 0;
    this.totalInserted = 0;

    // Initialize memory size tracer for bounding buffer memory footprint
    this.sizeTracer = new TotalSizeTracer(config);

    log.info("AppendWriteFunctionWithContinuousSort initialized successfully");
  }

  @Override
  public void processElement(T value, Context ctx, Collector<RowData> out) throws Exception {
    RowData data = (RowData) value;

    // Check if buffer has reached max capacity (record count) or memory limit
    if (sortedRecords.size() >= maxCapacity || sizeTracer.bufferSize > sizeTracer.maxBufferSize) {
      drainRecords(drainSize);

      // Verify there's space after draining
      if (sortedRecords.size() >= maxCapacity) {
        throw new HoodieException(
            String.format("Buffer cannot accept record after draining. "
                + "Buffer size: %d, maxCapacity: %d, drainSize: %d",
                sortedRecords.size(), maxCapacity, drainSize));
      }
    }

    // Copy RowData when object reuse is enabled to prevent mutation after insertion
    if (objectReuseEnabled) {
      data = rowDataSerializer.copy(data);
    }

    normalizedKeyComputer.putKey(data, reusableKeySegment, 0);
    sortedRecords.put(new SortKey(reusableKeySegment, data, insertionSequence++), data);
    if (estimatedRecordSize == 0) {
      estimatedRecordSize = ObjectSizeCalculator.getObjectSize(data);
    }
    sizeTracer.trace(estimatedRecordSize);

    totalInserted++;
  }

  /**
   * Drain oldest records from buffer and write to storage.
   */
  private void drainRecords(int count) throws IOException {
    if (sortedRecords.isEmpty()) {
      return;
    }

    // Initialize writer if needed
    if (this.writerHelper == null) {
      initWriterHelper();
    }

    // Drain records from TreeMap using pollFirstEntry() to avoid iterator allocation
    int actualCount = Math.min(count, sortedRecords.size());
    int drained = 0;

    while (drained < actualCount && !sortedRecords.isEmpty()) {
      Map.Entry<SortKey, RowData> entry = sortedRecords.pollFirstEntry();
      writerHelper.write(entry.getValue());
      drained++;
    }

    totalDrainOperations++;
    totalDrainedRecords += drained;
    sizeTracer.countDown(drained * estimatedRecordSize);
  }

  @Override
  public void snapshotState() {
    try {
      // Drain all remaining records and reset for next checkpoint interval
      if (!sortedRecords.isEmpty()) {
        log.info("Snapshot: draining {} remaining records", sortedRecords.size());
        drainRecords(sortedRecords.size());
        sortedRecords.clear();
        insertionSequence = 0L;
        sizeTracer.reset();
      }

      log.info("Snapshot complete: total drained={}, operations={}",
          totalDrainedRecords, totalDrainOperations);

    } catch (IOException e) {
      throw new HoodieIOException("Failed to drain buffer during snapshot", e);
    }
    super.snapshotState();
  }

  @Override
  public void endInput() {
    try {
      // Drain all remaining records and clear buffer
      if (!sortedRecords.isEmpty()) {
        log.info("EndInput: draining {} remaining records", sortedRecords.size());
        drainRecords(sortedRecords.size());
        sortedRecords.clear();
        insertionSequence = 0L;
        sizeTracer.reset();
      }

    } catch (IOException e) {
      throw new HoodieIOException("Failed to drain buffer during endInput", e);
    }
    super.endInput();
  }

  @Override
  public void close() throws Exception {
    try {
      log.info("AppendWriteFunctionWithContinuousSort closed: totalInserted={}, totalDrained={}, operations={}",
          totalInserted, totalDrainedRecords, totalDrainOperations);

    } finally {
      super.close();
    }
  }

  /**
   * Stores the first 16 normalized key bytes inline. Longer keys can share this prefix,
   * in which case the full record comparator resolves their order.
   */
  static final class SortKey {
    private static final int INLINE_PREFIX_BYTES = Long.BYTES * 2;

    private final long prefixHigh;
    private final long prefixLow;
    private final RowData record;
    private final long insertionOrder;

    SortKey(MemorySegment buffer, RowData record, long insertionOrder) {
      this.prefixHigh = buffer.getLongBigEndian(0);
      this.prefixLow = buffer.getLongBigEndian(Long.BYTES);
      this.record = record;
      this.insertionOrder = insertionOrder;
    }

    static MemorySegment allocateBuffer(int keySize) {
      // The generator writes a fixed number of bytes, so a short key's padding stays zero.
      // Give the generator room to write the entire key even if it exceeds the inline prefix.
      return MemorySegmentFactory.wrap(new byte[Math.max(keySize, INLINE_PREFIX_BYTES)]);
    }

    static Comparator<SortKey> comparator(RecordComparator recordComparator) {
      return (first, second) -> {
        int cmp = first.comparePrefix(second);
        if (cmp == 0) {
          cmp = recordComparator.compare(first.record, second.record);
        }
        return cmp != 0 ? cmp : Long.compare(first.insertionOrder, second.insertionOrder);
      };
    }

    int comparePrefix(SortKey other) {
      int cmp = Long.compareUnsigned(prefixHigh, other.prefixHigh);
      return cmp != 0 ? cmp : Long.compareUnsigned(prefixLow, other.prefixLow);
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof SortKey)) {
        return false;
      }
      return this.insertionOrder == ((SortKey) obj).insertionOrder;
    }

    @Override
    public int hashCode() {
      return Long.hashCode(insertionOrder);
    }
  }
}
