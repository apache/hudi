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

package org.apache.hudi.source.reader;

import org.apache.hudi.common.function.SerializableSupplier;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.metrics.FlinkStreamReadMetrics;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.SerializableComparator;
import org.apache.hudi.source.split.SplitRequestEvent;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.base.source.reader.SingleThreadMultiplexSourceReaderBase;
import org.apache.flink.core.io.InputStatus;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The reader implementation of Hoodie Source.
 * @param <T> record type
 */
public class HoodieSourceReader<T> extends
        SingleThreadMultiplexSourceReaderBase<HoodieRecordWithPosition<T>, T, HoodieSourceSplit, HoodieSourceSplit> {
  private final FlinkStreamReadMetrics readerMetrics;
  // Set when the source emits commit boundary watermarks.
  @Nullable
  private final CommitBoundaryWatermarkEmitter<T> watermarkEmitter;

  public HoodieSourceReader(
          String tableName,
          RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> recordEmitter,
          HoodieScanContext scanContext,
          SourceReaderContext context,
          SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
          SerializableComparator<HoodieSourceSplit> splitComparator) {
    this(tableName, recordEmitter, scanContext, context, readerFunctionSupplier, splitComparator, null);
  }

  /**
   * Creates a reader that, when {@code watermarkStrategy} is set, wraps {@code recordEmitter} in a
   * {@link CommitBoundaryWatermarkEmitter}.
   *
   * @param watermarkStrategy the strategy of commit boundary watermarks, or null to emit none
   */
  public HoodieSourceReader(
          String tableName,
          RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> recordEmitter,
          HoodieScanContext scanContext,
          SourceReaderContext context,
          SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
          SerializableComparator<HoodieSourceSplit> splitComparator,
          @Nullable WatermarkStrategy<T> watermarkStrategy) {
    this(createReaderMetrics(context, tableName), recordEmitter, scanContext, context, readerFunctionSupplier, splitComparator,
        watermarkStrategy);
  }

  @VisibleForTesting
  HoodieSourceReader(
          FlinkStreamReadMetrics readerMetrics,
          RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> recordEmitter,
          HoodieScanContext scanContext,
          SourceReaderContext context,
          SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
          SerializableComparator<HoodieSourceSplit> splitComparator,
          @Nullable WatermarkStrategy<T> watermarkStrategy) {
    this(readerMetrics, recordEmitter, scanContext, context, readerFunctionSupplier, splitComparator,
        watermarkStrategy == null ? null : CommitBoundaryWatermarkEmitter.create(recordEmitter, watermarkStrategy, context.metricGroup()));
  }

  private HoodieSourceReader(
          FlinkStreamReadMetrics readerMetrics,
          RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> recordEmitter,
          HoodieScanContext scanContext,
          SourceReaderContext context,
          SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
          SerializableComparator<HoodieSourceSplit> splitComparator,
          @Nullable CommitBoundaryWatermarkEmitter<T> watermarkEmitter) {
    super(() -> new HoodieSourceSplitReader<>(readerMetrics, readerFunctionSupplier, splitComparator,
            scanContext.getLimit() == RecordLimiter.NO_LIMIT ? Option.empty() : Option.of(new RecordLimiter(scanContext.getLimit()))),
        watermarkEmitter == null ? recordEmitter : watermarkEmitter, scanContext.getConf(), context);
    this.readerMetrics = readerMetrics;
    this.watermarkEmitter = watermarkEmitter;
  }

  private static FlinkStreamReadMetrics createReaderMetrics(SourceReaderContext context, String tableName) {
    FlinkStreamReadMetrics readerMetrics = new FlinkStreamReadMetrics(context.metricGroup(), tableName);
    readerMetrics.registerMetrics();
    return readerMetrics;
  }

  @Override
  public void start() {
    // We request a split only if we did not get splits during the checkpoint restore.
    // Otherwise, reader restarts will keep requesting more and more splits.
    if (getNumberOfCurrentlyAssignedSplits() == 0) {
      requestSplit(Collections.emptyList(), Collections.emptyList());
    }
  }

  @Override
  public List<HoodieSourceSplit> snapshotState(long checkpointId) {
    // Checkpoints the splits marked as restored, so that the watermark emitter tells them apart
    // from splits assigned by the enumerator, whether Flink adds them before or after start().
    return super.snapshotState(checkpointId).stream()
        .map(HoodieSourceSplit::restoredCopy)
        .collect(Collectors.toList());
  }

  @Override
  public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
    if (watermarkEmitter != null) {
      // Watermarks go to the reader-wide output: split outputs are combined with the minimum over
      // every split assigned to this reader, read or not.
      watermarkEmitter.setReaderOutput(output);
    }
    return super.pollNext(output);
  }

  @Override
  protected void onSplitFinished(Map<String, HoodieSourceSplit> finishedSplitIds) {
    // Called on the task thread after all records of the splits are emitted, unlike the split
    // reader, which finishes a split on the fetcher thread while its last batches are still queued.
    finishedSplitIds.keySet().forEach(readerMetrics::finishSplit);
    Collection<String> finishedSplitKeys = finishedSplitIds.values().stream()
        .map(HoodieSourceSplit::trackingKey)
        .collect(Collectors.toList());
    requestSplit(new ArrayList<>(finishedSplitIds.keySet()), finishedSplitKeys);
  }

  @Override
  protected HoodieSourceSplit initializedState(HoodieSourceSplit hoodieSourceSplit) {
    return hoodieSourceSplit;
  }

  @Override
  protected HoodieSourceSplit toSplitType(String splitId, HoodieSourceSplit hoodieSourceSplit) {
    return hoodieSourceSplit;
  }

  private void requestSplit(Collection<String> finishedSplitIds, Collection<String> finishedSplitKeys) {
    context.sendSourceEventToCoordinator(new SplitRequestEvent(finishedSplitIds, finishedSplitKeys, null));
  }
}
