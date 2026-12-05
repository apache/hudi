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
import org.apache.hudi.source.split.SerializableComparator;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.apache.hudi.source.split.TableStateEvent;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.base.source.reader.SingleThreadMultiplexSourceReaderBase;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.InstantiationUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The reader implementation of Hoodie Source.
 * @param <T> record type
 */
public class HoodieSourceReader<T> extends
        SingleThreadMultiplexSourceReaderBase<HoodieRecordWithPosition<T>, T, HoodieSourceSplit, HoodieSourceSplit> {
  private final FlinkStreamReadMetrics readerMetrics;
  // Accessed only on the mailbox thread. A split handed to the fetcher owns a strong reference.
  private final Map<Long, TableState> snapshots = new HashMap<>();
  private final Set<Long> requested = new HashSet<>();
  private final List<HoodieSourceSplit> waiting = new ArrayList<>();
  private boolean started;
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
    started = true;
    requestSnapshotsAndRelease(waiting);
    if (waiting.isEmpty() && getNumberOfCurrentlyAssignedSplits() == 0) {
      requestSplit(Collections.emptyList(), Collections.emptyList());
    }
  }

  @Override
  public void addSplits(List<HoodieSourceSplit> splits) {
    waiting.addAll(splits);
    if (started) {
      requestSnapshotsAndRelease(splits);
    }
  }

  private void requestSnapshotsAndRelease(List<HoodieSourceSplit> splits) {
    Map<Long, List<String>> missing = splits.stream()
        .filter(s -> s.getSnapshotId() != 0 && !snapshots.containsKey(s.getSnapshotId()) && !requested.contains(s.getSnapshotId()))
        .collect(Collectors.groupingBy(HoodieSourceSplit::getSnapshotId, Collectors.mapping(HoodieSourceSplit::trackingKey, Collectors.toList())));
    if (!missing.isEmpty()) {
      requested.addAll(missing.keySet());
      context.sendSourceEventToCoordinator(new TableStateEvent.Request(missing, new ArrayList<>(snapshots.keySet())));
    }
    releaseReadySplits();
  }

  @Override
  public void handleSourceEvents(SourceEvent event) {
    if (!(event instanceof TableStateEvent)) {
      super.handleSourceEvents(event);
      return;
    }
    TableStateEvent snapshot = (TableStateEvent) event;
    try {
      snapshots.put(snapshot.getSnapshotId(), InstantiationUtil.deserializeObject(snapshot.getPayload(), getClass().getClassLoader()));
    } catch (ClassNotFoundException | IOException e) {
      throw new FlinkRuntimeException("Cannot decode planning snapshot " + snapshot.getSnapshotId(), e);
    }
    requested.remove(snapshot.getSnapshotId());
    releaseReadySplits();
    snapshot.getRetired().forEach(snapshots::remove);
  }

  private void releaseReadySplits() {
    if (waiting.isEmpty() || !requested.isEmpty()) {
      return;
    }
    waiting.forEach(s -> s.setReaderTableState(snapshots.get(s.getSnapshotId())));
    super.addSplits(new ArrayList<>(waiting));
    waiting.clear();
    if (noMoreSplits) {
      super.notifyNoMoreSplits();
    }
  }

  @Override
  public List<HoodieSourceSplit> snapshotState(long checkpointId) {
    List<HoodieSourceSplit> splits = super.snapshotState(checkpointId);
    splits.addAll(waiting);
    return splits;
  }

  @Override
  public void notifyNoMoreSplits() {
    noMoreSplits = true;
    if (waiting.isEmpty()) {
      super.notifyNoMoreSplits();
    }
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
