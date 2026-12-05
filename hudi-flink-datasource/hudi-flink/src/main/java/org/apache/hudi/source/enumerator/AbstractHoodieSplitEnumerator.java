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

package org.apache.hudi.source.enumerator;

import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metrics.FlinkStreamReadMetrics;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitState;
import org.apache.hudi.source.split.HoodieSplitProvider;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.apache.hudi.source.split.TableStateEvent;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SupportsHandleExecutionAttemptSourceEvent;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Abstract class for Hoodie SourceSplit enumerator.
 */
@Slf4j
abstract class AbstractHoodieSplitEnumerator
    implements SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState>,
    SupportsHandleExecutionAttemptSourceEvent {
  // Table name
  protected final String tableName;
  // Split provider that provide Hoodie split for split request
  protected final HoodieSplitProvider splitProvider;
  // Stream Read metrics
  protected final FlinkStreamReadMetrics enumeratorMetrics;
  // Context of split enumerator
  private final SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext;
  // Registered reader task id to request host home map
  private final Map<Integer, String> readersAwaitingSplit;
  // Completable future for signal of new split readiness
  private final AtomicReference<CompletableFuture<Void>> availableFuture;

  private final EnumeratorSnapshotStore snapshotStore;

  AbstractHoodieSplitEnumerator(
      String tableName,
      SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext,
      HoodieSplitProvider splitProvider, @Nullable HoodieSplitEnumeratorState restored) {
    this.snapshotStore = new EnumeratorSnapshotStore(restored == null ? Collections.emptyMap() : restored.getSnapshots());
    this.tableName = tableName;
    this.enumeratorContext = enumeratorContext;
    // Use LinkedHashMap to make sure split request are handled in request order
    this.readersAwaitingSplit = new LinkedHashMap<>();
    this.availableFuture = new AtomicReference<>();
    this.splitProvider = splitProvider;
    if (this.enumeratorContext.metricGroup() != null) {
      // This number may not capture the entire backlog due to split discovery throttling to avoid
      // excessive memory footprint. Some pending splits may not have been discovered yet.
      this.enumeratorContext.metricGroup().setUnassignedSplitsGauge(() -> (long) splitProvider.pendingSplitCount());
      this.enumeratorMetrics = new FlinkStreamReadMetrics(this.enumeratorContext.metricGroup(), tableName);
      this.enumeratorMetrics.registerMetrics();
    } else {
      // Some test or runtime contexts can omit the metrics group.
      enumeratorMetrics = null;
    }
  }

  public void addDiscoveredSplits(Collection<HoodieSourceSplit> splits, @Nullable TableState state) {
    if (state != null) {
      snapshotStore.bind(splits, state);
    }
    splitProvider.onDiscoveredSplits(splits);
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {
    snapshotStore.notifyCheckpointComplete(checkpointId);
  }

  @Override
  public void start() {
    splitProvider.start();
  }

  @Override
  public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
    handleSplitRequest(subtaskId, requesterHostname, Collections.emptyList());
  }

  private void handleSplitRequest(int subtaskId, @Nullable String requesterHostname, Collection<String> finishedKeys) {
    snapshotStore.onSplitRequest(subtaskId, finishedKeys);
    readersAwaitingSplit.put(subtaskId, requesterHostname);
    assignSplits();
  }

  @Override
  public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
    if (sourceEvent instanceof SplitRequestEvent) {
      SplitRequestEvent splitRequestEvent = (SplitRequestEvent) sourceEvent;
      log.info("Received request split event from subtask {}", subtaskId);
      splitProvider.onCompletedSplits(splitRequestEvent.finishedSplitIds());
      handleSplitRequest(subtaskId, splitRequestEvent.requesterHostname(), splitRequestEvent.finishedSplitKeys());
    } else if (sourceEvent instanceof TableStateEvent.Request) {
      sendSnapshots(subtaskId, (TableStateEvent.Request) sourceEvent, event -> enumeratorContext.sendEventToSourceReader(subtaskId, event));
    } else {
      throw new IllegalArgumentException(
          String.format(
              Locale.ROOT,
              "Received unknown event from subtask %d: %s",
              subtaskId,
              sourceEvent.getClass().getCanonicalName()));
    }
  }

  @Override
  public void addSplitsBack(List<HoodieSourceSplit> splits, int subtaskId) {
    log.info("Add {} splits back to the split provider for failed subtask {}", splits.size(), subtaskId);
    readersAwaitingSplit.remove(subtaskId);
    snapshotStore.onReaderReset(subtaskId);
    splitProvider.onUnassignedSplits(splits);
    assignSplits();
  }

  @Override
  public void addReader(int subtaskId) {
    log.info("Add reader for subtask {}", subtaskId);
  }

  @Override
  public HoodieSplitEnumeratorState snapshotState(long checkpointId) throws Exception {
    return snapshotState(checkpointId, Option.empty(), Option.empty());
  }

  protected HoodieSplitEnumeratorState snapshotState(long checkpointId, Option<String> instant, Option<String> offset) {
    Collection<HoodieSourceSplitState> pending = splitProvider.state();
    return new HoodieSplitEnumeratorState(pending, instant, offset,
        snapshotStore.checkpoint(checkpointId, pending, enumeratorContext.currentParallelism()));
  }

  @Override
  public void close() throws IOException {
    splitProvider.close();
  }

  @Override
  public void handleSourceEvent(int subTaskId, int attemptNumber, SourceEvent sourceEvent) {
    if (sourceEvent instanceof TableStateEvent.Request) {
      sendSnapshots(subTaskId, (TableStateEvent.Request) sourceEvent,
          event -> enumeratorContext.sendEventToSourceReader(subTaskId, attemptNumber, event));
    } else {
      handleSourceEvent(subTaskId, sourceEvent);
    }
  }

  private void sendSnapshots(int subtaskId, TableStateEvent.Request request, Consumer<TableStateEvent> send) {
    List<Long> retired = snapshotStore.retiredAmong(request.getCached());
    snapshotStore.claim(subtaskId, request.getSplitKeys(), (id, payload) -> send.accept(new TableStateEvent(id, payload, retired)));
  }

  private void assignSplits() {
    log.info("Assigning splits for {} awaiting readers", readersAwaitingSplit.size());
    Iterator<Map.Entry<Integer, String>> awaitingReader =
        readersAwaitingSplit.entrySet().iterator();
    while (awaitingReader.hasNext()) {
      Map.Entry<Integer, String> nextAwaiting = awaitingReader.next();
      // if the reader that requested another split has failed in the meantime, remove
      // it from the list of waiting readers
      if (!enumeratorContext.registeredReaders().containsKey(nextAwaiting.getKey())) {
        awaitingReader.remove();
        continue;
      }

      int awaitingSubtask = nextAwaiting.getKey();
      String hostname = nextAwaiting.getValue();
      Option<HoodieSourceSplit> splitOption = splitProvider.getNext(awaitingSubtask, hostname);
      if (splitOption.isPresent()) {
        log.info("Assign split to subtask {}: {}", awaitingSubtask, splitOption.get());
        HoodieSourceSplit split = splitOption.get();
        snapshotStore.onAssignment(awaitingSubtask, split);
        enumeratorContext.assignSplit(split, awaitingSubtask);
        awaitingReader.remove();
      } else if (splitOption.isEmpty()) {
        if (shouldWaitForMoreSplits()) {
          // for continuous split provider callback
          registerCallbackFromSplitProvider();

          // don't break here to make sure every reader get the chance of split assignment
        } else {
          // for static split provider
          log.info("No more splits available for subtask {}", awaitingSubtask);
          enumeratorContext.signalNoMoreSplits(awaitingSubtask);
          awaitingReader.remove();
        }
      }
    }
  }

  abstract boolean shouldWaitForMoreSplits();

  private synchronized void registerCallbackFromSplitProvider() {
    if (availableFuture.get() != null) {
      return;
    }

    CompletableFuture<Void> future =
        splitProvider
            .isAvailable()
            .thenAccept(
                ignore ->
                    enumeratorContext.runInCoordinatorThread(
                        () -> {
                          log.debug("Executing callback of new splits from provider");
                          availableFuture.set(null);
                          assignSplits();
                        }));
    availableFuture.set(future);
    log.debug("Registered callback for future available splits");
  }
}
