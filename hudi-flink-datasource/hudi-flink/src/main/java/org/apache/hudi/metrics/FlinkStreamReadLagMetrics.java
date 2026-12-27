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

package org.apache.hudi.metrics;

import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.SplitLagInfo;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.UndiscoveredCommits;
import org.apache.hudi.source.split.HoodieSourceSplit;

import org.apache.flink.metrics.MetricGroup;

import javax.annotation.Nullable;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Tracks queued and assigned splits until the reader finishes emitting them. */
public class FlinkStreamReadLagMetrics extends HoodieFlinkMetrics {
  private final Clock clock;
  // A null entry means the split is already counted and its lag info is still unknown.
  private final Map<String, SplitLagInfo> pending = new HashMap<>();
  // Splits sharing lag info contribute to the commit and time indexes only once.
  private final Map<SplitLagInfo, Integer> references = new IdentityHashMap<>();
  private final Map<String, Integer> inFlightCommits = new HashMap<>();
  private final TreeMap<Instant, Integer> completionTimes = new TreeMap<>();
  private int undiscoveredCommits;
  @Nullable
  private Instant oldestUndiscovered;

  public FlinkStreamReadLagMetrics(MetricGroup metricGroup, String tableName) {
    this(metricGroup, tableName, Clock.systemUTC());
  }

  @VisibleForTesting
  FlinkStreamReadLagMetrics(MetricGroup metricGroup, String tableName, Clock clock) {
    super(metricGroup.addGroup("table", tableName));
    this.clock = clock;
  }

  @Override
  public void registerMetrics() {
    metricGroup.gauge("readLagSeconds", this::getReadLagSeconds);
    metricGroup.gauge("pendingCommits", this::getPendingCommits);
    metricGroup.gauge("pendingSplits", this::getPendingSplits);
  }

  public synchronized List<HoodieSourceSplit> addSplits(Collection<HoodieSourceSplit> splits) {
    List<HoodieSourceSplit> added = new ArrayList<>();
    for (HoodieSourceSplit split : splits) {
      String key = split.trackingKey();
      if (!pending.containsKey(key)) {
        pending.put(key, null);
        added.add(split);
      }
    }
    return added;
  }

  public synchronized void resolveSplits(Map<String, SplitLagInfo> resolved) {
    resolved.forEach((key, info) -> {
      // A reader can finish a split while the lookup is in progress.
      if (info != null && pending.replace(key, null, info) && references.merge(info, 1, Integer::sum) == 1) {
        if (info.getOldestCompletionTime() != null) {
          completionTimes.merge(info.getOldestCompletionTime(), 1, Integer::sum);
        }
        if (info.getCommits() != null) {
          info.getCommits().forEach(commit -> inFlightCommits.merge(commit, 1, Integer::sum));
        }
      }
    });
  }

  public synchronized void finishSplits(Collection<String> keys) {
    for (String key : keys) {
      SplitLagInfo info = pending.remove(key);
      if (info != null && decrement(references, info)) {
        if (info.getOldestCompletionTime() != null) {
          decrement(completionTimes, info.getOldestCompletionTime());
        }
        if (info.getCommits() != null) {
          info.getCommits().forEach(commit -> decrement(inFlightCommits, commit));
        }
      }
    }
  }

  // Keep the known remainder if the asynchronous refresh of the new offset fails.
  public synchronized void advanceUndiscoveredCommits(int discovered) {
    undiscoveredCommits = Math.max(0, undiscoveredCommits - discovered);
    // Until then, the last known oldest time provides a conservative lag estimate.
    if (undiscoveredCommits == 0) {
      oldestUndiscovered = null;
    }
  }

  public synchronized void setUndiscoveredCommits(@Nullable UndiscoveredCommits undiscovered) {
    if (undiscovered == null || undiscovered.getCount() <= 0) {
      undiscoveredCommits = 0;
      oldestUndiscovered = null;
    } else {
      undiscoveredCommits = undiscovered.getCount();
      oldestUndiscovered = undiscovered.getOldestCompletionTime();
    }
  }

  private synchronized long getPendingCommits() {
    return (long) undiscoveredCommits + inFlightCommits.size();
  }

  private synchronized long getPendingSplits() {
    return pending.size();
  }

  private synchronized long getReadLagSeconds() {
    Instant oldest = oldestUndiscovered;
    if (!completionTimes.isEmpty() && (oldest == null || completionTimes.firstKey().isBefore(oldest))) {
      oldest = completionTimes.firstKey();
    }
    return oldest == null ? 0L : Math.max(0L, Duration.between(oldest, clock.instant()).getSeconds());
  }

  /** Returns true when the last reference was removed. */
  private static <K> boolean decrement(Map<K, Integer> counts, K key) {
    return counts.computeIfPresent(key, (k, count) -> count == 1 ? null : count - 1) == null;
  }
}
