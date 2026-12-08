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

import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.metrics.FlinkStreamReadLagMetrics;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.split.HoodieContinuousSplitBatch;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitState;
import org.apache.hudi.source.split.HoodieSplitProvider;
import org.apache.hudi.source.split.SplitRequestEvent;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Continuous Hoodie enumerator that discovers Hoodie splits from new Hoodie commits of upstream Hoodie table.
 */
@Slf4j
public class HoodieContinuousSplitEnumerator extends AbstractHoodieSplitEnumerator {
  private final SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext;
  private final HoodieContinuousSplitDiscover splitDiscover;
  private final HoodieScanContext scanContext;

  /**
   * Instant for the last enumerated commit. Next incremental enumeration should be based off
   * this as the starting position.
   */
  private final AtomicReference<HoodieEnumeratorPosition> position;

  /**
   * Guards the whole lifecycle of one discovery poll.
   *
   * <p>{@code discoverSplits} runs on the async worker thread and reads {@link #position}, while
   * {@code processDiscoveredSplits} applies the result and advances the position on the coordinator
   * thread. Flink schedules the callable at a fixed rate and posts the handler to the coordinator
   * mailbox without waiting for it, so a new poll can start before the result of the previous poll
   * has been applied: both polls would read the same position and emit the same splits twice. A poll
   * that finds the guard taken is skipped, and the guard is released only after the result of the
   * poll that took it has been applied.
   */
  private final AtomicBoolean discoveryInFlight = new AtomicBoolean(false);

  // Read lag metrics, null when the context has no metric group
  private final FlinkStreamReadLagMetrics lagMetrics;

  private long nextRefresh;
  private long appliedRefresh;

  public HoodieContinuousSplitEnumerator(
      String tableName,
      SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext,
      HoodieSplitProvider splitProvider,
      HoodieContinuousSplitDiscover splitDiscover,
      HoodieScanContext scanContext,
      Option<HoodieSplitEnumeratorState> enumStateOpt) {
    super(tableName, enumeratorContext, splitProvider);
    this.enumeratorContext = enumeratorContext;
    this.splitDiscover = splitDiscover;
    this.scanContext = scanContext;
    this.position = new AtomicReference<>();

    if (enumStateOpt.isPresent()) {
      this.position.set(HoodieEnumeratorPosition.of(enumStateOpt.get().getLastEnumeratedInstant(), enumStateOpt.get().getLastEnumeratedInstantOffset()));
    } else {
      // We need to set the instantOffset as null for the first read. For first read, the start instant is inclusive,
      // while for continuous incremental read, the start instant is exclusive.
      this.position.set(HoodieEnumeratorPosition.of(Option.empty(), Option.empty()));
    }

    if (enumeratorContext.metricGroup() != null) {
      this.lagMetrics = new FlinkStreamReadLagMetrics(enumeratorContext.metricGroup(), tableName);
      this.lagMetrics.registerMetrics();
    } else {
      this.lagMetrics = null;
    }
  }

  @Override
  public void start() {
    super.start();
    if (lagMetrics != null && splitProvider.pendingSplitCount() > 0) {
      // HoodieSource already loaded the checkpoint's pending splits into the provider.
      trackSplits(splitProvider.state().stream().map(HoodieSourceSplitState::getSplit).collect(Collectors.toList()));
    }
    enumeratorContext.callAsync(
        this::discoverSplits,
        this::processDiscoveredSplits,
        0L,
        scanContext.getScanInterval().toMillis());
  }

  @Override
  boolean shouldWaitForMoreSplits() {
    return true;
  }

  @Override
  public HoodieSplitEnumeratorState snapshotState(long checkpointId) throws Exception {
    return new HoodieSplitEnumeratorState(splitProvider.state(), position.get().getIssuedInstant(), position.get().getIssuedOffset());
  }

  @Override
  public void handleSourceEvent(int subtaskId, SourceEvent event) {
    super.handleSourceEvent(subtaskId, event);
    if (lagMetrics != null && event instanceof SplitRequestEvent) {
      lagMetrics.finishSplits(((SplitRequestEvent) event).finishedSplitKeys());
    }
  }

  @Override
  public void addSplitsBack(List<HoodieSourceSplit> splits, int subtaskId) {
    super.addSplitsBack(splits, subtaskId);
    trackSplits(splits);
  }

  private void trackSplits(Collection<HoodieSourceSplit> splits) {
    if (lagMetrics == null || splits.isEmpty()) {
      return;
    }
    List<HoodieSourceSplit> added = lagMetrics.addSplits(splits);
    if (!added.isEmpty()) {
      enumeratorContext.callAsync(() -> splitDiscover.getSplitCompletionTimes(added), (times, error) -> {
        if (error != null) {
          log.warn("Failed to resolve split completion times", error);
        } else {
          lagMetrics.resolveCompletionTimes(times);
        }
      });
    }
  }

  /**
   * Discovers the splits of one poll.
   *
   * @return the discovered batch, a poll result without a batch when the discovery is paused
   *         because the assigner already holds too many pending splits, or {@link PollResult#SKIPPED}
   *         when the result of the previous poll has not been applied yet
   */
  private PollResult discoverSplits() {
    if (!discoveryInFlight.compareAndSet(false, true)) {
      log.debug("Skip split discovery: the result of the previous discovery is not applied yet");
      return PollResult.SKIPPED;
    }
    int pendingSplitNumber = splitProvider.pendingSplitCount();
    if (pendingSplitNumber > scanContext.getMaxPendingSplits()) {
      log.info(
          "Pause split discovery as the assigner already has too many pending splits: {}",
          pendingSplitNumber);
      // A paused discovery needs a fresh timeline when measuring undiscovered lag.
      return PollResult.of(null);
    }
    return PollResult.of(splitDiscover.discoverSplits(position.get().getIssuedOffset().orElse(null)));
  }

  private void refreshUndiscovered(boolean paused) {
    if (lagMetrics == null) {
      return;
    }
    String offset = position.get().getIssuedOffset().orElse(null);
    long refresh = ++nextRefresh;
    enumeratorContext.callAsync(() -> splitDiscover.getOldestUndiscovered(offset, paused), (time, error) -> {
      if (error != null) {
        log.warn("Failed to get the oldest undiscovered commit after {}", offset, error);
      } else if (refresh > appliedRefresh) {
        appliedRefresh = refresh;
        lagMetrics.setOldestUndiscovered(time);
      }
    });
  }

  private void processDiscoveredSplits(@Nullable PollResult poll, Throwable throwable) {
    if (poll != null && poll.skipped) {
      // The guard stays with the discovery whose result is not applied yet.
      return;
    }
    try {
      applyDiscoveredSplits(poll == null ? null : poll.batch, throwable);
    } finally {
      discoveryInFlight.set(false);
    }
  }

  private void applyDiscoveredSplits(@Nullable HoodieContinuousSplitBatch result, Throwable throwable) {
    if (throwable != null) {
      throw new RuntimeException("Failed to discover new splits", throwable);
    }

    if (result == null) {
      refreshUndiscovered(true);
      return;
    }
    if (!result.getSplits().isEmpty()) {
      splitProvider.onDiscoveredSplits(result.getSplits());
      if (enumeratorMetrics != null) {
        position.get().getIssuedInstant().ifPresent(enumeratorMetrics::setIssuedInstant);
      }
      log.debug(
          "Added {} splits discovered between ({}, {}] to the assigner",
          result.getSplits().size(),
          position.get().getIssuedOffset(),
          result.getOffset());
    } else {
      log.debug(
          "No new splits discovered between ({}, {}]",
          position.get().getIssuedOffset(),
          result.getOffset());
    }
    // Only advance position when there is a valid new offset from the analyzed commits.
    // An empty/null offset means either no new commits were found or split discovery was paused
    // due to too many pending splits. Preserving the current position ensures the next scan
    // resumes from the correct point, which is required for READ_COMMITS_LIMIT to work correctly.
    if (!StringUtils.isNullOrEmpty(result.getOffset())) {
      position.set(HoodieEnumeratorPosition.of(result.getEndInstant(), result.getOffset()));
      log.info("Update enumerator position to {}", position.get());
    }
    refreshUndiscovered(false);
    trackSplits(result.getSplits());
  }

  /**
   * The outcome of a discovery poll.
   */
  private static final class PollResult {
    /**
     * A poll that did not run because the result of the previous poll is not applied yet.
     */
    private static final PollResult SKIPPED = new PollResult(null, true);

    @Nullable
    private final HoodieContinuousSplitBatch batch;
    private final boolean skipped;

    private PollResult(@Nullable HoodieContinuousSplitBatch batch, boolean skipped) {
      this.batch = batch;
      this.skipped = skipped;
    }

    private static PollResult of(@Nullable HoodieContinuousSplitBatch batch) {
      return new PollResult(batch, false);
    }
  }
}
