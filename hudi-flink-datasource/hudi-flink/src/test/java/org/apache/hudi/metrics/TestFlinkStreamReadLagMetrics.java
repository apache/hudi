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
    assertEquals(new HashSet<>(Arrays.asList("readLagSeconds", "pendingSplits")), metricGroup.gauges.keySet());
    HoodieSourceSplit first = split(1);
    HoodieSourceSplit second = split(2);
    assertEquals(0L, gauge("readLagSeconds"));
    assertEquals(0L, gauge("pendingSplits"));
    assertEquals(Arrays.asList(first, second), metrics.addSplits(Arrays.asList(first, second, first)));
    assertEquals(2L, gauge("pendingSplits"));

    metrics.resolveCompletionTimes(Collections.singletonMap(first.trackingKey(), COMPLETION_1));
    metrics.resolveCompletionTimes(Collections.singletonMap(second.trackingKey(), COMPLETION_2));
    metrics.setOldestUndiscovered(COMPLETION_2.plusSeconds(300));
    assertEquals(7200L, gauge("readLagSeconds"));
    clock.advance(Duration.ofSeconds(30));
    assertEquals(7230L, gauge("readLagSeconds"));

    metrics.finishSplits(Collections.singleton(first.trackingKey()));
    assertEquals(3630L, gauge("readLagSeconds"));
    metrics.finishSplits(Collections.singleton(second.trackingKey()));
    assertEquals(3330L, gauge("readLagSeconds"));
    assertEquals(0L, gauge("pendingSplits"));
    metrics.setOldestUndiscovered(null);
    assertEquals(0L, gauge("readLagSeconds"));
  }

  @Test
  void testFinishedSplitIsIgnoredByLateLookup() {
    HoodieSourceSplit split = split(1);
    metrics.addSplits(Collections.singleton(split));
    metrics.finishSplits(Collections.singleton(split.trackingKey()));
    metrics.resolveCompletionTimes(Collections.singletonMap(split.trackingKey(), COMPLETION_1));
    assertEquals(0L, gauge("pendingSplits"));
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
