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
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.metrics.FlinkStreamReadMetrics;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.RestoredSplitsEvent;
import org.apache.hudi.source.split.SerializableComparator;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.apache.hudi.source.split.TableStateEvent;

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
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
  private final HoodieScanContext scanContext;
  // Set when the source emits commit boundary watermarks.
  @Nullable
  private final CommitBoundaryWatermarkEmitter<?> watermarkEmitter;

  // Flink can restore splits with their checkpointed positions before registering this reader.
  // Hold them here until the enumerator sends the current TableState, then hand them to the fetcher.
  private final List<HoodieSourceSplit> splitsAwaitingTableState = new ArrayList<>();
  @Nullable
  private TableState tableState;
  private boolean requestedInitialSplit;
  private boolean noMoreSplits;

  public HoodieSourceReader(
          String tableName,
          RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> recordEmitter,
          HoodieScanContext scanContext,
          SourceReaderContext context,
          SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
          SerializableComparator<HoodieSourceSplit> splitComparator) {
    this(createReaderMetrics(context, tableName), recordEmitter, scanContext, context, readerFunctionSupplier, splitComparator);
  }

  @VisibleForTesting
  HoodieSourceReader(
          FlinkStreamReadMetrics readerMetrics,
          RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> recordEmitter,
          HoodieScanContext scanContext,
          SourceReaderContext context,
          SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
          SerializableComparator<HoodieSourceSplit> splitComparator) {
    super(() -> new HoodieSourceSplitReader<>(readerMetrics, readerFunctionSupplier, splitComparator,
            scanContext.getLimit() == RecordLimiter.NO_LIMIT ? Option.empty() : Option.of(new RecordLimiter(scanContext.getLimit()))),
        recordEmitter, scanContext.getConf(), context);
    this.readerMetrics = readerMetrics;
    this.scanContext = scanContext;
    this.watermarkEmitter = recordEmitter instanceof CommitBoundaryWatermarkEmitter<?>
        ? (CommitBoundaryWatermarkEmitter<?>) recordEmitter : null;
  }

  private static FlinkStreamReadMetrics createReaderMetrics(SourceReaderContext context, String tableName) {
    FlinkStreamReadMetrics readerMetrics = new FlinkStreamReadMetrics(context.metricGroup(), tableName);
    readerMetrics.registerMetrics();
    return readerMetrics;
  }

  @Override
  public void start() {
    // A restored split waiting for TableState already belongs to this reader, even if the base reader counts zero.
    if (!splitsAwaitingTableState.isEmpty()) {
      reportRestoredSplits(splitsAwaitingTableState);
    } else if (getNumberOfCurrentlyAssignedSplits() == 0) {
      requestedInitialSplit = true;
      requestSplit(Collections.emptyList(), Collections.emptyList());
    }
  }

  @Override
  public void addSplits(List<HoodieSourceSplit> splits) {
    if (watermarkEmitter != null) {
      watermarkEmitter.observeInitialSplits(splits);
    }
    // Normally the enumerator sends TableState before assigning splits. On reader failover, HybridSource
    // can restart stage A's reader and replay its splits after the coordinator has switched to stage B.
    // A's enumerator is already closed, and HybridSource routes reader requests to B's enumerator.
    // Load A's TableState once from this reader's scan context and reuse it for the replayed splits.
    if (tableState == null && requestedInitialSplit && !splits.isEmpty()) {
      tableState = scanContext.loadCurrentReaderTableState();
      reportRestoredSplits(splits);
    }
    if (tableState == null) {
      splitsAwaitingTableState.addAll(splits);
    } else {
      assignWithCurrentState(splits);
    }
  }

  private void reportRestoredSplits(List<HoodieSourceSplit> splits) {
    if (scanContext.isStreaming()) {
      context.sendSourceEventToCoordinator(new RestoredSplitsEvent(new ArrayList<>(splits)));
    }
  }

  private void assignWithCurrentState(List<HoodieSourceSplit> splits) {
    // Later pushes affect future assignments. A split already handed to the fetcher keeps its state.
    splits.forEach(split -> split.setReaderTableState(tableState));
    super.addSplits(splits);
  }

  @Override
  public void handleSourceEvents(SourceEvent event) {
    if (event instanceof TableStateEvent) {
      tableState = ((TableStateEvent) event).getTableState();
      if (!splitsAwaitingTableState.isEmpty()) {
        // The fetcher uses this list asynchronously, so give it a copy before clearing the waiting list.
        assignWithCurrentState(new ArrayList<>(splitsAwaitingTableState));
        splitsAwaitingTableState.clear();
        if (noMoreSplits) {
          super.notifyNoMoreSplits();
        }
      }
    } else {
      super.handleSourceEvents(event);
    }
  }

  @Override
  public List<HoodieSourceSplit> snapshotState(long checkpointId) {
    List<HoodieSourceSplit> splits = super.snapshotState(checkpointId);
    // The base reader only snapshots splits passed to super.addSplits. A checkpoint can arrive while others still wait.
    splits.addAll(splitsAwaitingTableState);
    return splits;
  }

  @Override
  public void notifyNoMoreSplits() {
    // Defer this signal while splits are waiting so the base reader cannot report END_OF_INPUT before it sees them.
    noMoreSplits = true;
    if (splitsAwaitingTableState.isEmpty()) {
      super.notifyNoMoreSplits();
    }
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
