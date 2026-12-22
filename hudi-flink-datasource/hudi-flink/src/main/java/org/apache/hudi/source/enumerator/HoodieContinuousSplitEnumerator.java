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
import org.apache.hudi.source.split.RestoredSplitsEvent;
import org.apache.hudi.source.split.SplitRequestEvent;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.BitSet;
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

  /**
   * Instant for the last enumerated commit. Next incremental enumeration should be based off
   * this as the starting position.
   */
  private final AtomicReference<HoodieEnumeratorPosition> position;

  /**
   * Guards the full discovery lifecycle from {@link #discoverSplits()} through result application
   * in {@link #processDiscoveredSplits} so an overlapping periodic tick cannot read a stale position.
   */
  private final AtomicBoolean discoveryInProgress = new AtomicBoolean(false);

  // Read lag metrics, null when the context has no metric group
  private final FlinkStreamReadLagMetrics lagMetrics;

  // A reader starts with either a restored-splits report or a request for its first split.
  private final BitSet awaitingReaders = new BitSet();
  private List<HoodieSourceSplit> restoredSplits = new ArrayList<>();

  private long nextRefresh;
  private long appliedRefresh;

  public HoodieContinuousSplitEnumerator(
      String tableName,
      SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext,
      HoodieSplitProvider splitProvider,
      HoodieContinuousSplitDiscover splitDiscover,
      HoodieScanContext scanContext,
      Option<HoodieSplitEnumeratorState> enumStateOpt) {
    // A checkpoint taken before the table exists has no discovery position or splits to resume.
    super(tableName, enumeratorContext, splitProvider, scanContext, enumStateOpt.map(state ->
        state.getLastEnumeratedInstantOffset().isPresent() || !state.getPendingSplitStates().isEmpty()).orElse(false));
    this.enumeratorContext = enumeratorContext;
    this.splitDiscover = splitDiscover;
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
      if (enumStateOpt.isPresent()) {
        awaitingReaders.set(0, enumeratorContext.currentParallelism());
      }
    } else {
      this.lagMetrics = null;
    }
  }

  @Override
  public void start() {
    super.start();
    if (lagMetrics != null && splitProvider.pendingSplitCount() > 0) {
      // HoodieSource already loaded the checkpoint's pending splits into the provider.
      trackRestoredSplits(splitProvider.state().stream().map(HoodieSourceSplitState::getSplit).collect(Collectors.toList()));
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
    if (event instanceof RestoredSplitsEvent) {
      trackRestoredSplits(((RestoredSplitsEvent) event).getSplits());
    } else {
      super.handleSourceEvent(subtaskId, event);
    }
    if (!awaitingReaders.isEmpty()) {
      awaitingReaders.clear(subtaskId);
      if (awaitingReaders.isEmpty()) {
        resolveSplits(restoredSplits);
        restoredSplits = new ArrayList<>();
      }
    }
  }

  private void trackRestoredSplits(Collection<HoodieSourceSplit> splits) {
    if (awaitingReaders.isEmpty()) {
      trackSplits(splits);
    } else {
      // Count immediately, but read each commit's write metadata just once across the checkpoint.
      restoredSplits.addAll(lagMetrics.addSplits(splits));
    }
  }

  @Override
  protected void handleSplitRequestEvent(int subtaskId, SplitRequestEvent event) {
    super.handleSplitRequestEvent(subtaskId, event);
    if (lagMetrics != null) {
      lagMetrics.finishSplits(event.finishedSplitKeys());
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
    resolveSplits(lagMetrics.addSplits(splits));
  }

  private void resolveSplits(List<HoodieSourceSplit> added) {
    if (!added.isEmpty()) {
      enumeratorContext.callAsync(() -> splitDiscover.getSplitLagInfo(added), (lagInfos, error) -> {
        if (error != null) {
          log.warn("Failed to resolve split lag info", error);
        } else {
          lagMetrics.resolveSplits(lagInfos);
        }
      });
    }
  }

  /** A paused discovery needs a fresh timeline when measuring undiscovered lag. */
  private DiscoveryResult discoverSplits() {
    if (!discoveryInProgress.compareAndSet(false, true)) {
      log.debug("Skip split discovery as a previous discovery is still in progress");
      return DiscoveryResult.SKIPPED;
    }
    int pendingSplitNumber = splitProvider.pendingSplitCount();
    if (pendingSplitNumber > scanContext.getMaxPendingSplits()) {
      log.info(
          "Pause split discovery as the assigner already has too many pending splits: {}",
          pendingSplitNumber);
      return DiscoveryResult.PAUSED;
    }
    return DiscoveryResult.of(splitDiscover.discoverSplits(position.get().getIssuedOffset().orElse(null)));
  }

  private void refreshUndiscovered(boolean paused) {
    if (lagMetrics == null) {
      return;
    }
    String offset = position.get().getIssuedOffset().orElse(null);
    long refresh = ++nextRefresh;
    enumeratorContext.callAsync(() -> splitDiscover.getUndiscoveredCommits(offset, paused), (undiscovered, error) -> {
      if (error != null) {
        log.warn("Failed to get the undiscovered commits after {}", offset, error);
      } else if (refresh > appliedRefresh) {
        appliedRefresh = refresh;
        lagMetrics.setUndiscoveredCommits(undiscovered);
      }
    });
  }

  private void processDiscoveredSplits(@Nullable DiscoveryResult result, Throwable throwable) {
    if (result == DiscoveryResult.SKIPPED && throwable == null) {
      return;
    }
    try {
      if (throwable != null) {
        throw new RuntimeException("Failed to discover new splits", throwable);
      }

      if (result == null || result == DiscoveryResult.PAUSED || result.batch == null) {
        refreshUndiscovered(true);
        return;
      }
      HoodieContinuousSplitBatch batch = result.batch;
      if (!batch.getSplits().isEmpty()) {
        addDiscoveredSplits(batch.getSplits(), batch.getReaderTableState());
        if (enumeratorMetrics != null) {
          position.get().getIssuedInstant().ifPresent(enumeratorMetrics::setIssuedInstant);
        }
        log.debug(
            "Added {} splits discovered between ({}, {}] to the assigner",
            batch.getSplits().size(),
            position.get().getIssuedOffset(),
            batch.getOffset());
      } else {
        log.debug(
            "No new splits discovered between ({}, {}]",
            position.get().getIssuedOffset(),
            batch.getOffset());
      }
      // Only advance position when there is a valid new offset from the analyzed commits.
      // An empty/null offset means either no new commits were found or split discovery was paused
      // due to too many pending splits. Preserving the current position ensures the next scan
      // resumes from the correct point, which is required for READ_COMMITS_LIMIT to work correctly.
      if (!StringUtils.isNullOrEmpty(batch.getOffset())) {
        if (lagMetrics != null && !batch.getOffset().equals(position.get().getIssuedOffset().orElse(null))) {
          // Ignore outstanding refreshes for the old offset and remove only the commits just discovered.
          appliedRefresh = nextRefresh;
          lagMetrics.advanceUndiscoveredCommits(batch.getActiveCommitCount());
        }
        position.set(HoodieEnumeratorPosition.of(batch.getEndInstant(), batch.getOffset()));
        log.info("Update enumerator position to {}", position.get());
      }
      refreshUndiscovered(false);
      trackSplits(batch.getSplits());
    } finally {
      discoveryInProgress.set(false);
    }
  }

  private static final class DiscoveryResult {
    private static final DiscoveryResult SKIPPED = new DiscoveryResult(null);
    private static final DiscoveryResult PAUSED = new DiscoveryResult(null);

    @Nullable
    private final HoodieContinuousSplitBatch batch;

    private DiscoveryResult(@Nullable HoodieContinuousSplitBatch batch) {
      this.batch = batch;
    }

    private static DiscoveryResult of(@Nullable HoodieContinuousSplitBatch batch) {
      return new DiscoveryResult(batch);
    }
  }
}
