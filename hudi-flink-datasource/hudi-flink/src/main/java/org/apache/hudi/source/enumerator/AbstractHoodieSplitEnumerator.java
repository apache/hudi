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
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSplitProvider;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.apache.hudi.source.split.TableStateEvent;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SupportsHandleExecutionAttemptSourceEvent;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Abstract class for Hoodie SourceSplit enumerator.
 */
@Slf4j
abstract class AbstractHoodieSplitEnumerator
    implements SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState>,
    SupportsHandleExecutionAttemptSourceEvent {
  // Delivery to the sole reader of a context that does not expose attempt numbers (e.g. HybridSource).
  private static final int SUBTASK_ONLY = -1;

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

  protected final HoodieScanContext scanContext;
  private final boolean restored;
  // Speculative attempts for the same subtask have separate readers, each of which needs the current table state once.
  // On a state change, clear the attempt sets but keep the subtask IDs so addReader can recognize a replacement.
  private final Map<Integer, Set<Integer>> attemptsWithTableState = new HashMap<>();
  // HybridSource may restore a reader to stage A after calling addSplitsBack on stage B's enumerator.
  // It forwards A's split requests to B. Ignore them until addReader registers the subtask in B,
  // so B cannot assign a split to a reader still replaying A.
  private final Set<Integer> readersAwaitingRegistration = new HashSet<>();
  private TableStateEvent currentTableState;
  private boolean supportsReaderAttempts = true;

  AbstractHoodieSplitEnumerator(
      String tableName,
      SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext,
      HoodieSplitProvider splitProvider, @Nullable HoodieScanContext scanContext, boolean restored) {
    this.scanContext = scanContext;
    this.restored = restored;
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
      updateTableState(state);
    }
    splitProvider.onDiscoveredSplits(splits);
  }

  private void updateTableState(TableState state) {
    TableStateEvent event = new TableStateEvent(state);
    if (!event.equals(currentTableState)) {
      currentTableState = event;
      attemptsWithTableState.values().forEach(Set::clear);
    }
  }

  @Override
  public void start() {
    splitProvider.start();
  }

  @Override
  public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
    readersAwaitingSplit.put(subtaskId, requesterHostname);
    if (!shouldWaitForMoreSplits()) {
      assignSplits();
      return;
    }

    // Continuous splits are pinned to a subtask. Other waiters are served when splits arrive.
    Option<HoodieSourceSplit> split = splitProvider.getNext(subtaskId, requesterHostname);
    if (split.isEmpty() && registerCallbackFromSplitProvider()) {
      // Work may have arrived between the empty poll and the first subscription.
      split = splitProvider.getNext(subtaskId, requesterHostname);
    }
    if (split.isPresent()) {
      readersAwaitingSplit.remove(subtaskId);
      if (registeredReadersBySubtask().containsKey(subtaskId)) {
        assignSplit(subtaskId, split.get());
      } else {
        splitProvider.onUnassignedSplits(Collections.singletonList(split.get()));
      }
    }
  }

  @Override
  public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
    if (sourceEvent instanceof SplitRequestEvent) {
      if (!readersAwaitingRegistration.contains(subtaskId)) {
        handleSplitRequestEvent(subtaskId, (SplitRequestEvent) sourceEvent);
      }
    } else {
      throw new IllegalArgumentException(
          String.format(
              Locale.ROOT,
              "Received unknown event from subtask %d: %s",
              subtaskId,
              sourceEvent.getClass().getCanonicalName()));
    }
  }

  protected void handleSplitRequestEvent(int subtaskId, SplitRequestEvent event) {
    log.info("Received request split event from subtask {}", subtaskId);
    splitProvider.onCompletedSplits(event.finishedSplitIds());
    handleSplitRequest(subtaskId, event.requesterHostname());
  }

  @Override
  public void addSplitsBack(List<HoodieSourceSplit> splits, int subtaskId) {
    log.info("Add {} splits back to the split provider for failed subtask {}", splits.size(), subtaskId);
    readersAwaitingRegistration.add(subtaskId);
    readersAwaitingSplit.remove(subtaskId);
    splitProvider.onUnassignedSplits(splits, subtaskId);
    assignSplits();
  }

  @Override
  public void addReader(int subtaskId) {
    // A reader that replaces a failed attempt must request its own split.
    readersAwaitingRegistration.remove(subtaskId);
    readersAwaitingSplit.remove(subtaskId);
    boolean replacement = attemptsWithTableState.remove(subtaskId) != null;
    if (restored || replacement) {
      // Flink may have restored splits directly to this reader. There may be no new assignment to trigger a push.
      // Only a restored coordinator can lack state here. A replacement reuses the last discovery's state.
      if (currentTableState == null && scanContext != null) {
        updateTableState(scanContext.loadCurrentReaderTableState());
      }
      sendTableStateToReaders(subtaskId);
    }
    log.info("Add reader for subtask {}", subtaskId);
  }

  @Override
  public HoodieSplitEnumeratorState snapshotState(long checkpointId) throws Exception {
    return new HoodieSplitEnumeratorState(splitProvider.state(), Option.empty(), Option.empty());
  }

  @Override
  public void close() throws IOException {
    splitProvider.close();
  }

  @Override
  public void handleSourceEvent(int subTaskId, int attemptNumber, SourceEvent sourceEvent) {
    // Flink can replay cached assignments to a speculative attempt without invoking addReader or assignSplit.
    if (sourceEvent instanceof SplitRequestEvent && attemptsWithTableState.containsKey(subTaskId)) {
      sendTableState(subTaskId, attemptNumber);
    }
    handleSourceEvent(subTaskId, sourceEvent);
  }

  private Map<Integer, ?> registeredReadersBySubtask() {
    if (supportsReaderAttempts) {
      try {
        // Flink exposes a view here, while registeredReaders() copies the entire registry.
        return enumeratorContext.registeredReadersOfAttempts();
      } catch (UnsupportedOperationException e) {
        // HybridSource only supports subtask-level registration.
        supportsReaderAttempts = false;
      }
    }
    return enumeratorContext.registeredReaders();
  }

  private void assignSplits() {
    if (readersAwaitingSplit.isEmpty()) {
      return;
    }
    boolean waitForMoreSplits = shouldWaitForMoreSplits();
    if (waitForMoreSplits && splitProvider.pendingSplitCount() == 0) {
      registerCallbackFromSplitProvider();
      // Recheck after subscribing in case discovery published work in the meantime.
      if (splitProvider.pendingSplitCount() == 0) {
        return;
      }
    }

    log.info("Assigning splits for {} awaiting readers", readersAwaitingSplit.size());
    Map<Integer, ?> registeredReaders = registeredReadersBySubtask();
    Iterator<Map.Entry<Integer, String>> awaitingReader =
        readersAwaitingSplit.entrySet().iterator();
    while (awaitingReader.hasNext()) {
      Map.Entry<Integer, String> nextAwaiting = awaitingReader.next();
      // if the reader that requested another split has failed in the meantime, remove
      // it from the list of waiting readers
      if (!registeredReaders.containsKey(nextAwaiting.getKey())) {
        awaitingReader.remove();
        continue;
      }

      int awaitingSubtask = nextAwaiting.getKey();
      String hostname = nextAwaiting.getValue();
      Option<HoodieSourceSplit> splitOption = splitProvider.getNext(awaitingSubtask, hostname);
      if (splitOption.isPresent()) {
        assignSplit(awaitingSubtask, splitOption.get());
        awaitingReader.remove();
      } else if (splitOption.isEmpty()) {
        if (waitForMoreSplits) {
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

  private void assignSplit(int subtaskId, HoodieSourceSplit split) {
    log.info("Assign split to subtask {}: {}", subtaskId, split);
    sendTableStateToReaders(subtaskId);
    enumeratorContext.assignSplit(split, subtaskId);
  }

  private void sendTableStateToReaders(int subtaskId) {
    if (currentTableState == null || attemptsWithTableState.getOrDefault(subtaskId, Collections.emptySet()).contains(SUBTASK_ONLY)) {
      return;
    }
    Map<Integer, Map<Integer, ReaderInfo>> readers;
    try {
      readers = enumeratorContext.registeredReadersOfAttempts();
    } catch (UnsupportedOperationException e) {
      // HybridSource's context exposes only subtask-level registration and event delivery.
      enumeratorContext.sendEventToSourceReader(subtaskId, currentTableState);
      attemptsWithTableState.computeIfAbsent(subtaskId, key -> new HashSet<>()).add(SUBTASK_ONLY);
      return;
    }
    // Flink delivers each assignment to all registered attempts of this subtask.
    readers.get(subtaskId).keySet().forEach(attempt -> sendTableState(subtaskId, attempt));
  }

  private void sendTableState(int subtaskId, int attemptNumber) {
    if (currentTableState != null && attemptsWithTableState.computeIfAbsent(subtaskId, key -> new HashSet<>()).add(attemptNumber)) {
      enumeratorContext.sendEventToSourceReader(subtaskId, attemptNumber, currentTableState);
    }
  }

  /** Returns true if this call subscribed to the provider. */
  private synchronized boolean registerCallbackFromSplitProvider() {
    if (availableFuture.get() != null) {
      return false;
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
    return true;
  }
}
