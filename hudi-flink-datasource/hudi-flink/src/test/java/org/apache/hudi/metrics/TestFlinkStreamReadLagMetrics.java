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

import org.apache.hudi.common.util.Option;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.SplitLagInfo;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.UndiscoveredCommits;
import org.apache.hudi.source.split.HoodieSourceSplit;

import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests for {@link FlinkStreamReadLagMetrics}.
 */
class TestFlinkStreamReadLagMetrics {

  private static final Instant COMPLETION_1 = Instant.parse("2026-11-09T10:00:00Z");
  private static final Instant COMPLETION_2 = Instant.parse("2026-11-09T11:00:00Z");

  private CapturingMetricGroup metricGroup;
  private MutableClock clock;
  private FlinkStreamReadLagMetrics metrics;

  @BeforeEach
  void setUp() {
    metricGroup = new CapturingMetricGroup();
    clock = new MutableClock(Instant.parse("2026-11-09T12:00:00Z"));
    metrics = new FlinkStreamReadLagMetrics(metricGroup, "test_table", clock);
    metrics.registerMetrics();
  }

  @Test
  void testLagFollowsTheOldestUnfinishedSplitOrUndiscoveredCommit() {
    assertEquals(new HashSet<>(Arrays.asList("readLagSeconds", "pendingCommits", "pendingSplits")), metricGroup.gauges.keySet());
    HoodieSourceSplit first = split(1);
    HoodieSourceSplit second = split(2);
    assertEquals(0L, gauge("readLagSeconds"));
    assertEquals(0L, gauge("pendingCommits"));
    assertEquals(0L, gauge("pendingSplits"));
    assertEquals(Arrays.asList(first, second), metrics.addSplits(Arrays.asList(first, second, first)));
    assertEquals(2L, gauge("pendingSplits"));
    assertEquals(0L, gauge("pendingCommits"));

    metrics.resolveSplits(Collections.singletonMap(first.trackingKey(), new SplitLagInfo(Collections.singleton("001"), COMPLETION_1)));
    metrics.resolveSplits(Collections.singletonMap(second.trackingKey(), new SplitLagInfo(Collections.singleton("002"), COMPLETION_2)));
    metrics.setUndiscoveredCommits(new UndiscoveredCommits(2, COMPLETION_2.plusSeconds(300)));
    assertEquals(7200L, gauge("readLagSeconds"));
    assertEquals(4L, gauge("pendingCommits"));
    clock.advance(Duration.ofSeconds(30));
    assertEquals(7230L, gauge("readLagSeconds"));

    metrics.finishSplits(Collections.singleton(first.trackingKey()));
    assertEquals(3630L, gauge("readLagSeconds"));
    assertEquals(3L, gauge("pendingCommits"));
    metrics.finishSplits(Collections.singleton(second.trackingKey()));
    assertEquals(3330L, gauge("readLagSeconds"));
    assertEquals(2L, gauge("pendingCommits"));
    assertEquals(0L, gauge("pendingSplits"));
    metrics.setUndiscoveredCommits(UndiscoveredCommits.EMPTY);
    assertEquals(0L, gauge("readLagSeconds"));
    assertEquals(0L, gauge("pendingCommits"));
    metrics.setUndiscoveredCommits(null);
    assertEquals(0L, gauge("readLagSeconds"));
    assertEquals(0L, gauge("pendingCommits"));
  }

  @Test
  void testPendingCommitsDropsOnlyWhenLastSplitOfCommitFinishes() {
    HoodieSourceSplit split1 = split(1);
    HoodieSourceSplit split2 = split(2);
    HoodieSourceSplit split3 = split(3);
    metrics.addSplits(Arrays.asList(split1, split2, split3));

    SplitLagInfo commit1And2 = new SplitLagInfo(new HashSet<>(Arrays.asList("001", "002")), COMPLETION_1);
    SplitLagInfo commit2Only = new SplitLagInfo(Collections.singleton("002"), COMPLETION_2);
    Map<String, SplitLagInfo> resolved = new HashMap<>();
    resolved.put(split1.trackingKey(), commit1And2);
    resolved.put(split2.trackingKey(), commit1And2);
    resolved.put(split3.trackingKey(), commit2Only);
    metrics.resolveSplits(resolved);
    // Duplicate resolution must not double-count.
    metrics.resolveSplits(resolved);

    assertEquals(3L, gauge("pendingSplits"));
    assertEquals(2L, gauge("pendingCommits"));
    assertEquals(7200L, gauge("readLagSeconds"));

    metrics.finishSplits(Collections.singleton(split1.trackingKey()));
    assertEquals(2L, gauge("pendingCommits"));
    assertEquals(7200L, gauge("readLagSeconds"));

    // Duplicate completion is ignored and commit 002 stays pending via split3.
    metrics.finishSplits(Arrays.asList(split1.trackingKey(), split2.trackingKey()));
    assertEquals(1L, gauge("pendingSplits"));
    assertEquals(1L, gauge("pendingCommits"));
    assertEquals(3600L, gauge("readLagSeconds"));

    metrics.finishSplits(Collections.singleton(split3.trackingKey()));
    assertEquals(0L, gauge("pendingSplits"));
    assertEquals(0L, gauge("pendingCommits"));
    assertEquals(0L, gauge("readLagSeconds"));
  }

  @Test
  void testSplitWithUnknownCompletionTimeStillCountsInPendingCommits() {
    HoodieSourceSplit split = split(1);
    metrics.addSplits(Collections.singleton(split));
    metrics.resolveSplits(Collections.singletonMap(split.trackingKey(), new SplitLagInfo(Collections.singleton("001"), null)));

    assertEquals(1L, gauge("pendingSplits"));
    assertEquals(1L, gauge("pendingCommits"));
    assertEquals(0L, gauge("readLagSeconds"));

    metrics.finishSplits(Collections.singleton(split.trackingKey()));
    assertEquals(0L, gauge("pendingSplits"));
    assertEquals(0L, gauge("pendingCommits"));
  }

  @Test
  void testFinishedSplitIsIgnoredByLateLookup() {
    HoodieSourceSplit split = split(1);
    metrics.addSplits(Collections.singleton(split));
    metrics.finishSplits(Collections.singleton(split.trackingKey()));
    metrics.resolveSplits(Collections.singletonMap(split.trackingKey(), new SplitLagInfo(Collections.singleton("001"), COMPLETION_1)));
    assertEquals(0L, gauge("pendingSplits"));
    assertEquals(0L, gauge("pendingCommits"));
    assertEquals(0L, gauge("readLagSeconds"));
  }

  private static HoodieSourceSplit split(int number) {
    return new HoodieSourceSplit(number, "file", Option.empty(), "/table", "p", "read_optimized", "001", "file", Option.empty());
  }

  private long gauge(String name) {
    return (Long) metricGroup.gauges.get(name).getValue();
  }

  private static class CapturingMetricGroup extends UnregisteredMetricsGroup {
    private final Map<String, Gauge<?>> gauges = new HashMap<>();

    @Override
    public MetricGroup addGroup(String key, String value) {
      return this;
    }

    @Override
    public <T, G extends Gauge<T>> G gauge(String name, G gauge) {
      gauges.put(name, gauge);
      return gauge;
    }
  }

  private static class MutableClock extends Clock {
    private Instant now;

    private MutableClock(Instant now) {
      this.now = now;
    }

    private void advance(Duration duration) {
      now = now.plus(duration);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      throw new UnsupportedOperationException();
    }
  }
}
