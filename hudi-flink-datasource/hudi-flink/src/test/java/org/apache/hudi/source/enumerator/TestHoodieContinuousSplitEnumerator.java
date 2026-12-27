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
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.metrics.FlinkStreamReadMetrics;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.split.DefaultHoodieSplitProvider;
import org.apache.hudi.source.split.HoodieContinuousSplitBatch;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.SplitLagInfo;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.UndiscoveredCommits;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitState;
import org.apache.hudi.source.split.HoodieSourceSplitStatus;
import org.apache.hudi.source.split.RestoredSplitsEvent;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.apache.hudi.source.split.assign.HoodieSplitNumberAssigner;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.utils.TestConfigurations;

import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link HoodieContinuousSplitEnumerator}.
 */
public class TestHoodieContinuousSplitEnumerator {
  private static final String TABLE_NAME = "test-table";
  private final CapturingMetricGroup lagMetricGroup = new CapturingMetricGroup();
  private final MockSplitEnumeratorContext metricContext = new MockSplitEnumeratorContext(mockMetricGroup(lagMetricGroup));
  private MockSplitEnumeratorContext context;
  private DefaultHoodieSplitProvider splitProvider;
  private MockContinuousSplitDiscover splitDiscover;
  private HoodieScanContext scanContext;
  private HoodieContinuousSplitEnumerator enumerator;
  private FlinkStreamReadMetrics mockReaderMetrics;
  private HoodieSourceSplit split1;
  private HoodieSourceSplit split2;

  @BeforeEach
  public void setUp() {
    context = new MockSplitEnumeratorContext();
    splitProvider = new DefaultHoodieSplitProvider(new HoodieSplitNumberAssigner(1));

    Configuration conf = new Configuration();
    conf.set(FlinkOptions.PATH, "/tmp/test");
    conf.set(FlinkOptions.READ_STREAMING_CHECK_INTERVAL, 1);

    scanContext = HoodieScanContext.builder()
        .conf(conf)
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(1000)
        .build();

    mockReaderMetrics = Mockito.mock(FlinkStreamReadMetrics.class);
    splitDiscover = new MockContinuousSplitDiscover();

    split1 = createTestSplit(1, "file1");
    split2 = createTestSplit(2, "file2");
  }

  @Test
  public void testStartEnumerator() {
    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    // Verify that async task was scheduled
    assertEquals(1, context.getAsyncCallCount(), "Should schedule async split discovery");
  }

  @Test
  public void testEnumeratorWithInitialState() {
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Collections.emptyList(), Option.of("20231201120000000"), Option.of("20231201120001000"));

    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.of(state));

    assertNotNull(enumerator, "Enumerator should be created with state");
  }

  @Test
  public void testEnumeratorWithoutInitialState() {
    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());

    assertNotNull(enumerator, "Enumerator should be created without state");
  }

  @Test
  public void testShouldWaitForMoreSplits() {
    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());

    assertTrue(enumerator.shouldWaitForMoreSplits(),
        "Continuous enumerator should always wait for more splits");
  }

  @Test
  public void testSnapshotState() throws Exception {
    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));

    HoodieSplitEnumeratorState state = enumerator.snapshotState(1L);

    assertNotNull(state, "Snapshot state should not be null");
    assertNotNull(state.getPendingSplitStates(), "Split state should not be null");
  }

  @Test
  public void testDiscoverSplitsWhenBelowThreshold() {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));

    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    // Trigger async callback manually
    context.executeAsyncCallbacks();

    // Verify splits were discovered and added
    assertEquals(2, splitProvider.pendingSplitCount(),
        "Should discover and add splits when below threshold");
  }

  @Test
  public void testDiscoverSplitsPausedWhenAboveThreshold() {
    // Fill provider with many splits to exceed threshold
    List<HoodieSourceSplit> manySplits = new ArrayList<>();
    for (int i = 0; i < 1100; i++) {
      manySplits.add(createTestSplit(i, "file" + i));
    }
    splitProvider.onDiscoveredSplits(manySplits);

    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));

    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    int initialCount = splitProvider.pendingSplitCount();
    context.executeAsyncCallbacks();

    // Verify no new splits were added due to threshold
    assertEquals(initialCount, splitProvider.pendingSplitCount(),
        "Should not discover splits when above threshold");
  }

  @Test
  public void testProcessDiscoveredSplitsWithMatchingInstant() {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));

    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    context.executeAsyncCallbacks();

    assertEquals(2, splitProvider.pendingSplitCount(),
        "Should add splits when instant matches");
  }

  @Test
  public void testProcessDiscoveredSplitsWithEmptyResult() {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.emptyList(), "20231201000000000", "20231201120000000"));

    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    context.executeAsyncCallbacks();

    assertEquals(0, splitProvider.pendingSplitCount(),
        "Should handle empty split batch");
  }

  @Test
  public void testProcessDiscoveredSplitsWithException() {
    splitDiscover.setThrowException(true);

    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    try {
      context.executeAsyncCallbacks();
    } catch (RuntimeException e) {
      assertTrue(e.getMessage().contains("Failed to discover new splits"),
          "Should throw exception with correct message");
    }
  }

  @Test
  public void testHandleSplitRequest() {
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));
    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    context.registerReader(new ReaderInfo(0, "localhost"));
    enumerator.handleSplitRequest(0, "localhost");

    assertTrue(context.getAssignedSplits().containsKey(0),
        "Should assign splits to requesting reader");
  }

  @Test
  public void testSkewedRequestsOnlyPollTheRequestingReader() {
    splitProvider = Mockito.spy(new DefaultHoodieSplitProvider(new HoodieSplitNumberAssigner(3)));
    context = Mockito.spy(context);
    Map<Integer, Map<Integer, ReaderInfo>> attempts = new HashMap<>();
    for (int reader = 0; reader < 3; reader++) {
      attempts.put(reader, Collections.singletonMap(0, new ReaderInfo(reader, "localhost")));
    }
    Mockito.doReturn(attempts).when(context).registeredReadersOfAttempts();
    splitProvider.onDiscoveredSplits(Collections.singletonList(split2));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());

    enumerator.handleSplitRequest(0, "localhost");
    Mockito.clearInvocations(splitProvider);
    enumerator.handleSourceEvent(1,
        new SplitRequestEvent(Collections.emptyList(), Collections.emptyList(), "localhost"));
    Mockito.verify(splitProvider, Mockito.never()).getNext(0, "localhost");
    Mockito.verify(splitProvider).getNext(1, "localhost");
    Mockito.verify(context, Mockito.never()).registeredReadersOfAttempts();

    enumerator.handleSplitRequest(2, "localhost");
    Mockito.verify(context).registeredReadersOfAttempts();
    Mockito.verify(context, Mockito.never()).registeredReaders();
    assertEquals(Collections.singletonMap(2, Collections.singletonList(split2)), context.getAssignedSplits());
  }

  @Test
  public void testSplitDiscoveredWhileSubscribing() {
    splitProvider = Mockito.spy(splitProvider);
    Mockito.doAnswer(invocation -> {
      splitProvider.onDiscoveredSplits(Collections.singletonList(split1));
      return invocation.callRealMethod();
    }).when(splitProvider).isAvailable();
    context.registerReader(new ReaderInfo(0, "localhost"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());

    enumerator.handleSplitRequest(0, "localhost");
    assertEquals(Collections.singletonMap(0, Collections.singletonList(split1)), context.getAssignedSplits());
  }

  @Test
  public void testUnregisteredRequesterLeavesSplitForReplacement() {
    splitProvider.onDiscoveredSplits(Collections.singletonList(split1));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());

    enumerator.handleSplitRequest(0, "old-host");
    assertTrue(context.getAssignedSplits().isEmpty());
    assertEquals(1, splitProvider.pendingSplitCount());

    context.registerReader(new ReaderInfo(0, "replacement"));
    enumerator.addReader(0);
    enumerator.handleSplitRequest(0, "replacement");
    assertEquals(Collections.singletonMap(0, Collections.singletonList(split1)), context.getAssignedSplits());
  }

  @Test
  public void testReaderRegistryFallbackWhenWorkIsAvailable() {
    splitProvider = new DefaultHoodieSplitProvider(new HoodieSplitNumberAssigner(3));
    HoodieSourceSplit split0 = createTestSplit(0, "file0");
    splitProvider.onDiscoveredSplits(Arrays.asList(split0, split1, split2));
    for (int reader = 0; reader < 3; reader++) {
      assertTrue(splitProvider.getNext(reader, null).isPresent());
    }
    assertEquals(0, splitProvider.pendingSplitCount());

    List<Runnable> coordinatorCallbacks = new ArrayList<>();
    context = Mockito.spy(new MockSplitEnumeratorContext() {
      @Override
      public void runInCoordinatorThread(Runnable runnable) {
        coordinatorCallbacks.add(runnable);
      }
    });
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());

    for (int reader = 0; reader < 3; reader++) {
      context.registerReader(new ReaderInfo(reader, "localhost"));
      enumerator.handleSourceEvent(reader,
          new SplitRequestEvent(Collections.emptyList(), Collections.emptyList(), "localhost"));
    }
    context.unregisterReader(0);
    enumerator.handleSplitRequest(2, "localhost");
    Mockito.verify(context, Mockito.never()).registeredReaders();
    assertTrue(context.getNoMoreSplitsSignaled().isEmpty());

    context.registerReader(new ReaderInfo(0, "replacement"));
    enumerator.addReader(0);
    context.unregisterReader(1);
    splitProvider.onDiscoveredSplits(Collections.singletonList(split0));
    assertEquals(1, coordinatorCallbacks.size());
    coordinatorCallbacks.get(0).run();

    Mockito.verify(context).registeredReaders();
    assertTrue(context.getAssignedSplits().isEmpty());
    enumerator.handleSplitRequest(0, "replacement");
    Mockito.verify(context).registeredReadersOfAttempts();
    assertEquals(Collections.singletonMap(0, Collections.singletonList(split0)), context.getAssignedSplits());
    assertTrue(context.getNoMoreSplitsSignaled().isEmpty());
  }

  @Test
  public void testAddSplitsBack() {
    enumerator = new HoodieContinuousSplitEnumerator(
            TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    enumerator.addSplitsBack(Arrays.asList(split1), 0);

    assertEquals(1, splitProvider.pendingSplitCount(),
        "Split should be added back to provider");
  }

  /**
   * Verify that when pending splits exceed maxPendingSplits (READ_SPLITS_LIMIT), discovery
   * is paused and the enumerator position is NOT advanced.
   * This ensures that after a pause, the next scan resumes from the correct instant.
   */
  @Test
  public void testReadSplitsLimitPositionPreservedWhenDiscoveryIsPaused() throws Exception {
    // Use a small maxPendingSplits to make it easy to exceed
    Configuration conf = new Configuration();
    conf.set(FlinkOptions.PATH, "/tmp/test");
    conf.set(FlinkOptions.READ_STREAMING_CHECK_INTERVAL, 1);
    HoodieScanContext limitedScanContext = HoodieScanContext.builder()
        .conf(conf)
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(2)
        .build();

    String knownOffset = "20231201060000000";
    HoodieSplitEnumeratorState initialState = new HoodieSplitEnumeratorState(
        Collections.emptyList(),
        Option.of("20231201000000000"),
        Option.of(knownOffset));

    // Fill provider with 3 splits, exceeding the limit of 2
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2, createTestSplit(3, "file3")));

    // Configure discover to return new splits — but they should never be reached
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(createTestSplit(4, "file4")), "20231201000000000", "20231201120000000"));

    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, limitedScanContext, Option.of(initialState));
    enumerator.start();
    context.executeAsyncCallbacks();

    // Position must remain at knownOffset; discovery was paused and returned EMPTY (no new offset)
    HoodieSplitEnumeratorState state = enumerator.snapshotState(1L);
    assertTrue(state.getLastEnumeratedInstantOffset().isPresent(),
        "Position offset must not be cleared when discovery is paused by READ_SPLITS_LIMIT");
    assertEquals(knownOffset, state.getLastEnumeratedInstantOffset().get(),
        "Position offset must stay at last consumed offset when paused by READ_SPLITS_LIMIT");
  }

  /**
   * Verify that discovery proceeds when pending splits are exactly at the threshold (not exceeding).
   * The condition is strictly greater-than, so pending == limit should still allow discovery.
   */
  @Test
  public void testReadSplitsLimitDiscoveryProceedsAtExactThreshold() throws Exception {
    Configuration conf = new Configuration();
    conf.set(FlinkOptions.PATH, "/tmp/test");
    conf.set(FlinkOptions.READ_STREAMING_CHECK_INTERVAL, 1);
    HoodieScanContext limitedScanContext = HoodieScanContext.builder()
        .conf(conf)
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(2)
        .build();

    // Add exactly 2 splits — equal to limit, should NOT pause
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));

    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(createTestSplit(3, "file3")), "20231201000000000", "20231201120000000"));

    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, limitedScanContext, Option.empty());
    enumerator.start();
    context.executeAsyncCallbacks();

    // One new split should have been discovered and added
    assertEquals(3, splitProvider.pendingSplitCount(),
        "Discovery should proceed when pending splits equal (not exceed) the limit");
  }

  /**
   * Verify that discovery pauses when pending splits exceed the threshold by exactly one.
   */
  @Test
  public void testReadSplitsLimitDiscoveryPausedExceedingByOne() throws Exception {
    Configuration conf = new Configuration();
    conf.set(FlinkOptions.PATH, "/tmp/test");
    conf.set(FlinkOptions.READ_STREAMING_CHECK_INTERVAL, 1);
    HoodieScanContext limitedScanContext = HoodieScanContext.builder()
        .conf(conf)
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(2)
        .build();

    // Add 3 splits — exceeds limit by 1
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2, createTestSplit(3, "file3")));

    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(createTestSplit(4, "file4")), "20231201000000000", "20231201120000000"));

    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, limitedScanContext, Option.empty());
    enumerator.start();
    int countBeforeCallback = splitProvider.pendingSplitCount();
    context.executeAsyncCallbacks();

    assertEquals(countBeforeCallback, splitProvider.pendingSplitCount(),
        "Discovery should pause when pending splits exceed the limit by one");
  }

  /**
   * Verify that the enumerator position is NOT reset when no new commits are found
   * (i.e., when the split discover returns a batch with an empty offset).
   * This is critical for READ_COMMITS_LIMIT: after catching up to the latest commit,
   * subsequent scans must resume from the last consumed offset, not from the beginning.
   */
  @Test
  public void testPositionPreservedWhenNoNewCommits() throws Exception {
    // Initialize enumerator with a known position
    HoodieSplitEnumeratorState initialState = new HoodieSplitEnumeratorState(
        Collections.emptyList(),
        Option.of("20231201000000000"),
        Option.of("20231201120000000"));

    splitDiscover.setNextBatch(HoodieContinuousSplitBatch.EMPTY);
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.of(initialState));
    enumerator.start();
    context.executeAsyncCallbacks();

    // Position must remain at the initial offset, not be reset to empty
    HoodieSplitEnumeratorState state = enumerator.snapshotState(1L);
    assertTrue(state.getLastEnumeratedInstantOffset().isPresent(),
        "Position offset must not be cleared when no new commits are found");
    assertEquals("20231201120000000", state.getLastEnumeratedInstantOffset().get(),
        "Position offset must be preserved at the last consumed offset");
  }

  /**
   * Verify that the enumerator position advances correctly when READ_COMMITS_LIMIT constrains
   * the batch to commits that contain no data (empty commits).
   * The position must advance to the end of the limited batch so the next scan picks up
   * the subsequent commits rather than re-processing the same ones.
   */
  @Test
  public void testReadCommitsLimitPositionAdvancesWithEmptyCommitBatch() throws Exception {
    // Simulate READ_COMMITS_LIMIT returning a limited batch of empty commits:
    // splits are empty but the batch carries a valid offset from the analyzed commits.
    HoodieContinuousSplitBatch emptyCommitsBatch = new HoodieContinuousSplitBatch(
        Collections.emptyList(), "20231201000000000", "20231201120000000");
    splitDiscover.setNextBatch(emptyCommitsBatch);

    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    context.executeAsyncCallbacks();

    // Position must advance to the batch offset even though no splits were produced
    HoodieSplitEnumeratorState state = enumerator.snapshotState(1L);
    assertTrue(state.getLastEnumeratedInstantOffset().isPresent(),
        "Position offset must be set after processing a limited batch of empty commits");
    assertEquals("20231201120000000", state.getLastEnumeratedInstantOffset().get(),
        "Position offset must advance to the end of the limited commit batch");
  }

  /**
   * Verify that after READ_COMMITS_LIMIT advances the position to offset X,
   * the next discover call passes X as the lastInstant so that only subsequent
   * commits are scanned (no re-reading of already-consumed commits).
   */
  @Test
  public void testReadCommitsLimitPassesLastInstantToNextDiscover() throws Exception {
    // Initialize enumerator with a known position (simulating state after first limited batch)
    String previousOffset = "20231201120000000";
    HoodieSplitEnumeratorState initialState = new HoodieSplitEnumeratorState(
        Collections.emptyList(),
        Option.of("20231201000000000"),
        Option.of(previousOffset));

    splitDiscover.setNextBatch(HoodieContinuousSplitBatch.EMPTY);
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.of(initialState));
    enumerator.start();
    context.executeAsyncCallbacks();

    // The discover call must receive the previous batch's offset so scanning resumes
    // from after the last consumed commit, not from READ_START_COMMIT
    assertEquals(previousOffset, splitDiscover.getLastDiscoveredInstant(),
        "discover must be called with the last consumed offset to avoid re-reading commits");
  }

  /**
   * Verify that when the metricGroup is null, discovering splits with non-empty results
   * does not throw a NullPointerException.
   */
  @Test
  public void testProcessDiscoveredSplitsWithNullMetricGroup() {
    MockSplitEnumeratorContext nullMetricContext = new MockSplitEnumeratorContext(true);
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));

    HoodieContinuousSplitEnumerator enumeratorWithNullMetrics = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, nullMetricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumeratorWithNullMetrics.start();
    nullMetricContext.executeAsyncCallbacks();

    assertEquals(2, splitProvider.pendingSplitCount(),
        "Splits should be added to the provider even when enumeratorMetrics is null");
  }

  @Test
  public void testLagMetricsTrackDiscoveredSplitsUntilFinished() {
    splitDiscover.setSplitLagInfo(split1, new SplitLagInfo(Collections.singleton("c1"), Instant.parse("2023-12-01T10:00:00Z")));
    splitDiscover.setSplitLagInfo(split2, new SplitLagInfo(Collections.singleton("c1"), Instant.parse("2023-12-01T10:00:00Z")));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    metricContext.executeAsyncCallbacks();
    assertEquals(2L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(1L, lagMetricGroup.gauge("pendingCommits"));

    enumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(split1.splitId()),
        Collections.singletonList(split1.trackingKey()),
        null));

    assertEquals(1L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(1L, lagMetricGroup.gauge("pendingCommits"));

    enumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(split2.splitId()),
        Collections.singletonList(split2.trackingKey()),
        null));

    assertEquals(0L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(0L, lagMetricGroup.gauge("pendingCommits"));
  }

  @Test
  public void testDiscoveredSplitsArePublishedBeforeTheirLagInfoIsResolved() {
    splitDiscover.setSplitLagInfo(split1, new SplitLagInfo(Collections.singleton("c1"), Instant.parse("2023-12-01T10:00:00Z")));
    List<Integer> publishedSplitsOnLagInfo = new ArrayList<>();
    splitDiscover.setOnSplitLagInfoLookup(() -> publishedSplitsOnLagInfo.add(splitProvider.pendingSplitCount()));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(Collections.singletonList(2), publishedSplitsOnLagInfo, "the lag info is resolved after the splits are published");
    assertEquals(2L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(1L, lagMetricGroup.gauge("pendingCommits"));
  }

  @Test
  public void testLagMetricsReportUndiscoveredCommits() {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201000000000", "20231201120000000"));
    splitDiscover.setUndiscoveredCommits(new UndiscoveredCommits(2, Instant.parse("2023-12-01T13:00:00Z")));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(2L, lagMetricGroup.gauge("pendingCommits"));
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  @Test
  public void testUndiscoveredCommitsAreQueriedAfterTheDiscoveredOffset() {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(Collections.singletonList(Pair.of("20231201120000000", false)), splitDiscover.getUndiscoveredQueries(),
        "the timeline loaded by the discovery is reused");
  }

  @Test
  public void testUndiscoveredCommitsReloadTheTimelineWhenDiscoveryIsPaused() {
    HoodieScanContext limitedScanContext = HoodieScanContext.builder()
        .conf(scanContext.getConf())
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(1)
        .build();
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Collections.emptyList(), Option.of("20231201000000000"), Option.of("20231201120000000"));
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, limitedScanContext, Option.of(state));
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(Collections.singletonList(Pair.of("20231201120000000", true)), splitDiscover.getUndiscoveredQueries());
  }

  @Test
  public void testLagMetricsCountRestoredPendingSplits() {
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Arrays.asList(
            new HoodieSourceSplitState(split1, HoodieSourceSplitStatus.UNASSIGNED),
            new HoodieSourceSplitState(split2, HoodieSourceSplitStatus.UNASSIGNED)),
        Option.of("20231201000000000"), Option.of("20231201120000000"));

    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.of(state));

    enumerator.start();
    assertEquals(2L, lagMetricGroup.gauge("pendingSplits"));
  }

  @Test
  public void testLagInfoOfRestoredSplitsIsResolvedWhenTheEnumeratorStarts() {
    splitDiscover.setSplitLagInfo(split1, new SplitLagInfo(Collections.singleton("c1"), Instant.parse("2023-12-01T10:00:00Z")));
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Collections.singletonList(new HoodieSourceSplitState(split1, HoodieSourceSplitStatus.UNASSIGNED)),
        Option.of("20231201000000000"), Option.of("20231201120000000"));
    splitProvider.onDiscoveredSplits(Collections.singletonList(split1));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.of(state));
    enumerator.start();

    metricContext.executeAsyncCallbacks();
    assertEquals(1L, lagMetricGroup.gauge("pendingCommits"));
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  @Test
  public void testRestoreResolvesPendingAndReaderSplitsTogether() {
    for (int i = 0; i < 3; i++) {
      metricContext.registerReader(new ReaderInfo(i, "localhost"));
    }
    AtomicInteger lookups = new AtomicInteger();
    splitDiscover.setOnSplitLagInfoLookup(lookups::incrementAndGet);
    HoodieSourceSplit queued = createTestSplit(3, "file3");
    splitProvider.onDiscoveredSplits(Collections.singletonList(queued));
    for (HoodieSourceSplit split : Arrays.asList(split1, split2, queued)) {
      splitDiscover.setSplitLagInfo(split, new SplitLagInfo(Collections.singleton(split.getFileId()), Instant.EPOCH));
    }
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        splitProvider.state(), Option.of("20231201000000000"), Option.of("20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.of(state));
    enumerator.start();
    enumerator.handleSourceEvent(0, new RestoredSplitsEvent(Collections.singletonList(split1)));
    enumerator.handleSourceEvent(1, new RestoredSplitsEvent(Collections.singletonList(split2)));
    assertEquals(3L, lagMetricGroup.gauge("pendingSplits"));
    enumerator.handleSourceEvent(2, new SplitRequestEvent());
    metricContext.executeAsyncCallbacks();
    assertEquals(1, lookups.get());
    assertEquals(3L, lagMetricGroup.gauge("pendingCommits"));
  }

  @Test
  public void testRestoredSplitFinishedBeforeItsLagInfoIsResolvedIsNotCounted() {
    splitDiscover.setSplitLagInfo(split1, new SplitLagInfo(Collections.singleton("c1"), Instant.parse("2023-12-01T10:00:00Z")));
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Collections.singletonList(new HoodieSourceSplitState(split1, HoodieSourceSplitStatus.UNASSIGNED)),
        Option.of("20231201000000000"), Option.of("20231201120000000"));
    splitProvider.onDiscoveredSplits(Collections.singletonList(split1));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.of(state));
    enumerator.start();
    enumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(split1.splitId()),
        Collections.singletonList(split1.trackingKey()),
        null));

    metricContext.executeAsyncCallbacks();

    assertEquals(0L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(0L, lagMetricGroup.gauge("pendingCommits"));
  }

  @Test
  public void testDiscoveryProceedsWhenTheLagInfoFailsToResolve() {
    splitDiscover.setThrowOnSplitLagInfoLookup(true);
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(2, splitProvider.pendingSplitCount());
  }

  @Test
  public void testUndiscoveredCommitsAreRefreshedAfterSplitsArePublished() {
    AtomicInteger pendingSplitsWhenUndiscoveredRefreshed = new AtomicInteger(-1);
    splitDiscover.setOnUndiscoveredCommits(() -> pendingSplitsWhenUndiscoveredRefreshed.set(splitProvider.pendingSplitCount()));
    splitDiscover.setUndiscoveredCommits(new UndiscoveredCommits(1, Instant.parse("2023-12-01T13:00:00Z")));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(2, pendingSplitsWhenUndiscoveredRefreshed.get());
    assertEquals(1L, lagMetricGroup.gauge("pendingCommits"));
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  @Test
  public void testDiscoveryProceedsWhenUndiscoveredCommitsFail() {
    splitDiscover.setThrowOnUndiscoveredCommits(true);
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(2, splitProvider.pendingSplitCount());
  }

  @Test
  public void testLagMetricsCountSplitsAddedBack() {
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());

    enumerator.addSplitsBack(Collections.singletonList(split1), 0);

    assertEquals(1L, lagMetricGroup.gauge("pendingSplits"));
  }

  @Test
  public void testSplitsAddedBackAfterFinishResolveLagInfo() {
    AtomicInteger lagInfoCalls = new AtomicInteger(0);
    splitDiscover.setOnSplitLagInfoLookup(lagInfoCalls::incrementAndGet);
    splitDiscover.setSplitLagInfo(split1, new SplitLagInfo(Collections.singleton("c1"), Instant.parse("2023-12-01T10:00:00Z")));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    metricContext.executeAsyncCallbacks();
    assertEquals(1, lagInfoCalls.get());
    assertEquals(1L, lagMetricGroup.gauge("pendingCommits"));
    int asyncTasksAfterDiscovery = metricContext.getAsyncCallCount();

    // Adding an already-tracked split back must not schedule a redundant lag-info lookup.
    enumerator.addSplitsBack(Collections.singletonList(split1), 0);
    assertEquals(asyncTasksAfterDiscovery, metricContext.getAsyncCallCount());

    // The replacement registers before it reports the replayed split as finished.
    enumerator.addReader(0);
    enumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(split1.splitId()),
        Collections.singletonList(split1.trackingKey()),
        null));
    assertEquals(0L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(0L, lagMetricGroup.gauge("pendingCommits"));
    assertEquals(0L, lagMetricGroup.gauge("readLagSeconds"));

    enumerator.addSplitsBack(Collections.singletonList(split1), 0);
    assertEquals(asyncTasksAfterDiscovery + 1, metricContext.getAsyncCallCount());
    metricContext.executeAsyncTask(asyncTasksAfterDiscovery);

    assertEquals(2, lagInfoCalls.get());
    assertEquals(1L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(1L, lagMetricGroup.gauge("pendingCommits"));
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  @Test
  public void testCheckpointRoundTripDistinguishesRestoredAndRediscoveredSplitsWithSameSplitId() throws Exception {
    CapturingMetricGroup firstMetrics = new CapturingMetricGroup();
    MockSplitEnumeratorContext firstContext = new MockSplitEnumeratorContext(mockMetricGroup(firstMetrics));
    HoodieSourceSplit firstSplit = createTestSplit(0, "file-1", "20231201100000000");
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(firstSplit), "20231201100000000", "20231201100000001"));
    HoodieContinuousSplitEnumerator firstEnumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, firstContext, splitProvider, splitDiscover, scanContext, Option.empty());
    firstEnumerator.start();
    firstContext.executeAsyncCallbacks();
    firstContext.registerReader(new ReaderInfo(0, "localhost"));
    firstEnumerator.handleSplitRequest(0, "localhost");

    HoodieEnumeratorStateSerializer serializer = new HoodieEnumeratorStateSerializer();
    byte[] serialized = serializer.serialize(firstEnumerator.snapshotState(1L));
    HoodieSplitEnumeratorState restoredState = serializer.deserialize(serializer.getVersion(), serialized);
    assertTrue(restoredState.getPendingSplitStates().isEmpty());

    // Simulate a JobManager restart where the split-number generator resets and emits 0:file-1 again for a new commit.
    CapturingMetricGroup restoredMetrics = new CapturingMetricGroup();
    MockSplitEnumeratorContext restoredContext = new MockSplitEnumeratorContext(mockMetricGroup(restoredMetrics));
    DefaultHoodieSplitProvider restoredProvider = new DefaultHoodieSplitProvider(new HoodieSplitNumberAssigner(2));
    MockContinuousSplitDiscover restoredDiscover = new MockContinuousSplitDiscover();
    HoodieSourceSplit secondSplit = createTestSplit(0, "file-1", "20231201110000000");
    assertEquals(firstSplit.splitId(), secondSplit.splitId());
    restoredDiscover.setSplitLagInfo(firstSplit, new SplitLagInfo(Collections.singleton("20231201100000000"), Instant.parse("2023-12-01T10:00:00Z")));
    restoredDiscover.setSplitLagInfo(secondSplit, new SplitLagInfo(Collections.singleton("20231201110000000"), Instant.parse("2023-12-01T11:00:00Z")));
    restoredDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(secondSplit), "20231201110000000", "20231201110000001"));

    HoodieContinuousSplitEnumerator restoredEnumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, restoredContext, restoredProvider, restoredDiscover, scanContext, Option.of(restoredState));
    restoredEnumerator.start();
    restoredEnumerator.handleSourceEvent(0, new RestoredSplitsEvent(firstContext.getAssignedSplits().get(0)));
    assertEquals(0, restoredProvider.pendingSplitCount());
    assertEquals(1L, restoredMetrics.gauge("pendingSplits"));
    restoredContext.executeAsyncCallbacks();
    assertEquals(2L, restoredMetrics.gauge("pendingSplits"));
    assertEquals(2L, restoredMetrics.gauge("pendingCommits"));

    // Completing the restored split must leave the newly discovered split still tracked.
    restoredEnumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(firstSplit.splitId()),
        Collections.singletonList(firstSplit.trackingKey()),
        null));
    assertEquals(1L, restoredMetrics.gauge("pendingSplits"));
    assertEquals(1L, restoredMetrics.gauge("pendingCommits"));

    restoredEnumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(secondSplit.splitId()),
        Collections.singletonList(secondSplit.trackingKey()),
        null));
    assertEquals(0L, restoredMetrics.gauge("pendingSplits"));
    assertEquals(0L, restoredMetrics.gauge("pendingCommits"));
  }

  @Test
  public void testAdvancingOffsetKeepsRemainingUndiscoveredCommitsWhenRefreshFails() {
    Instant completion = Instant.parse("2023-12-01T13:00:00Z");
    splitDiscover.setUndiscoveredCommits(new UndiscoveredCommits(3, completion));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(Collections.emptyList(), "a", "a1"));
    enumerator = new HoodieContinuousSplitEnumerator(TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    metricContext.executeAsyncCallbacks();
    assertEquals(3L, lagMetricGroup.gauge("pendingCommits"));

    metricContext.executeAsyncTask(0);
    Runnable staleRefresh = metricContext.startAsyncTask(2);
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(Collections.singletonList(split1), "b", "b1"));
    splitDiscover.setSplitLagInfo(split1, new SplitLagInfo(Collections.singleton("b"), completion));
    splitDiscover.setThrowOnUndiscoveredCommits(true);
    metricContext.executeAsyncTask(0);
    metricContext.executeAsyncTask(4); // Split lookup completes before the new refresh.
    assertEquals(3L, lagMetricGroup.gauge("pendingCommits"));
    staleRefresh.run();
    metricContext.executeAsyncTask(3);
    assertEquals(3L, lagMetricGroup.gauge("pendingCommits"));
    enumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(split1.splitId()), Collections.singletonList(split1.trackingKey()), null));
    assertEquals(2L, lagMetricGroup.gauge("pendingCommits"));
  }

  @Test
  public void testOutOfOrderUndiscoveredCommitsRefreshesIgnoreStaleCallback() {
    splitDiscover.setUndiscoveredCommitsProvider((offset, reload) -> "20231201120000000".equals(offset)
        ? new UndiscoveredCommits(2, Instant.parse("2023-12-01T13:00:00Z"))
        : UndiscoveredCommits.EMPTY);
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201120000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    // Poll 1 advances to offset A and schedules refresh 1 (index 1) + lagInfo (index 2).
    metricContext.executeAsyncTask(0);
    int refresh1Task = 1;

    // Poll 2 advances to offset B and schedules refresh 2 (index 3) + lagInfo (index 4).
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split2), "20231201140000000", "20231201140000000"));
    metricContext.executeAsyncTask(0);
    int refresh2Task = 3;

    // Complete refresh 2 first, then stale refresh 1 in reverse order.
    metricContext.executeAsyncTask(refresh2Task);
    assertEquals(0L, lagMetricGroup.gauge("pendingCommits"));
    assertEquals(0L, lagMetricGroup.gauge("readLagSeconds"));

    metricContext.executeAsyncTask(refresh1Task);
    assertEquals(0L, lagMetricGroup.gauge("pendingCommits"));
    assertEquals(0L, lagMetricGroup.gauge("readLagSeconds"));
  }

  @Test
  public void testCompletedRefreshReportsLagWhileANewerPollIsPending() {
    splitDiscover.setUndiscoveredCommits(new UndiscoveredCommits(3, Instant.parse("2023-12-01T13:00:00Z")));
    enumerator = new HoodieContinuousSplitEnumerator(TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    metricContext.executeAsyncTask(0);
    metricContext.executeAsyncTask(0);
    metricContext.executeAsyncTask(1);
    assertEquals(3L, lagMetricGroup.gauge("pendingCommits"));
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  @Test
  public void testPausedPollsSharingOffsetIgnoreStaleUndiscoveredCommitsCallback() {
    HoodieScanContext limitedScanContext = HoodieScanContext.builder()
        .conf(scanContext.getConf())
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(1)
        .build();
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Collections.emptyList(), Option.of("20231201000000000"), Option.of("20231201120000000"));
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));
    AtomicInteger pollCall = new AtomicInteger(0);
    splitDiscover.setUndiscoveredCommitsProvider((offset, reload) -> pollCall.incrementAndGet() == 1
        ? new UndiscoveredCommits(2, Instant.parse("2023-12-01T13:00:00Z"))
        : UndiscoveredCommits.EMPTY);
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, limitedScanContext, Option.of(state));
    enumerator.start();

    // Both paused polls refresh the same offset.
    metricContext.executeAsyncTask(1);
    metricContext.executeAsyncTask(1);

    // Run the newer refresh before the older one.
    metricContext.executeAsyncTask(3);
    assertEquals(2L, lagMetricGroup.gauge("pendingCommits"));
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);

    metricContext.executeAsyncTask(2);
    assertEquals(2L, lagMetricGroup.gauge("pendingCommits"));
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  @Test
  public void testSkipsOverlappingDiscoveryUntilCallbackAppliesResult() throws Exception {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201120000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    // Tick 1 completes async discovery, but its coordinator callback has not run yet.
    Runnable tick1Callback = metricContext.startAsyncTask(0);
    assertEquals(Collections.singletonList((String) null), splitDiscover.getDiscoveredInstants());
    assertEquals(0, splitProvider.pendingSplitCount());

    // Tick 2 fires while tick 1's callback is still pending -> skipped without reading stale position.
    Runnable tick2Callback = metricContext.startAsyncTask(0);
    assertEquals(Collections.singletonList((String) null), splitDiscover.getDiscoveredInstants());

    // Tick 1 callback applies splits and advances position.
    tick1Callback.run();
    assertEquals(1, splitProvider.pendingSplitCount());
    HoodieSplitEnumeratorState stateAfterTick1 = enumerator.snapshotState(1L);
    assertEquals(Option.of("20231201120000000"), stateAfterTick1.getLastEnumeratedInstantOffset());
    int asyncTasksAfterTick1 = metricContext.getAsyncCallCount();

    // Tick 2 callback is a no-op and does not add duplicate splits or schedule extra refreshes.
    tick2Callback.run();
    assertEquals(1, splitProvider.pendingSplitCount());
    assertEquals(asyncTasksAfterTick1, metricContext.getAsyncCallCount());

    // Tick 3 starts after tick 1 callback completed and discovers from the advanced position.
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split2), "20231201130000000", "20231201130000000"));
    metricContext.executeAsyncTask(0);
    assertEquals(Arrays.asList(null, "20231201120000000"), splitDiscover.getDiscoveredInstants());
    assertEquals(2, splitProvider.pendingSplitCount());
  }

  @Test
  public void testSkippedCallbackDoesNotReleaseNewerDiscoveryGuard() {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201120000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    Runnable tick1Callback = context.startAsyncTask(0);
    Runnable tick2SkippedCallback = context.startAsyncTask(0);

    // Tick 1 finishes and releases the guard; tick 3 immediately acquires it before tick 2's callback drains.
    tick1Callback.run();
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split2), "20231201130000000", "20231201130000000"));
    Runnable tick3Callback = context.startAsyncTask(0);

    // Draining tick 2's SKIPPED callback must not release tick 3's in-flight guard.
    tick2SkippedCallback.run();
    Runnable tick4SkippedCallback = context.startAsyncTask(0);
    assertEquals(Arrays.asList(null, "20231201120000000"), splitDiscover.getDiscoveredInstants());

    tick3Callback.run();
    tick4SkippedCallback.run();
    assertEquals(2, splitProvider.pendingSplitCount());
  }

  @Test
  public void testSkipsOverlappingDiscoveryWhilePausedCallbackIsPending() {
    HoodieScanContext limitedScanContext = HoodieScanContext.builder()
        .conf(scanContext.getConf())
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(1)
        .build();
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, limitedScanContext, Option.empty());
    enumerator.start();

    // Task 0 is trackSplits for initial splits; task 1 is the periodic discovery task.
    int asyncCountBeforePolls = metricContext.getAsyncCallCount();
    Runnable pausedCallback = metricContext.startAsyncTask(1);
    Runnable skippedCallback = metricContext.startAsyncTask(1);

    pausedCallback.run();
    // Only the paused tick schedules refreshUndiscovered(true).
    assertEquals(asyncCountBeforePolls + 1, metricContext.getAsyncCallCount());

    skippedCallback.run();
    assertEquals(asyncCountBeforePolls + 1, metricContext.getAsyncCallCount());
    assertTrue(splitDiscover.getDiscoveredInstants().isEmpty());

    // Next tick runs normally once the paused callback has released the guard.
    metricContext.executeAsyncTask(1);
    assertEquals(asyncCountBeforePolls + 2, metricContext.getAsyncCallCount());
  }

  @Test
  public void testDiscoveryExceptionReleasesGuardForSubsequentDiscovery() {
    splitDiscover.setThrowException(true);
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    Runnable failedCallback = context.startAsyncTask(0);
    Runnable skippedCallback = context.startAsyncTask(0);
    assertEquals(Collections.singletonList((String) null), splitDiscover.getDiscoveredInstants());

    assertThrows(RuntimeException.class, failedCallback::run);
    skippedCallback.run();

    // Subsequent discovery succeeds after the failed callback released the guard.
    splitDiscover.setThrowException(false);
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201120000000", "20231201120000000"));
    context.executeAsyncTask(0);
    assertEquals(Arrays.asList(null, null), splitDiscover.getDiscoveredInstants());
    assertEquals(1, splitProvider.pendingSplitCount());
  }

  private static SplitEnumeratorMetricGroup mockMetricGroup(CapturingMetricGroup tableMetricGroup) {
    SplitEnumeratorMetricGroup metricGroup = Mockito.mock(SplitEnumeratorMetricGroup.class);
    Mockito.when(metricGroup.addGroup("table", TABLE_NAME)).thenReturn(tableMetricGroup);
    return metricGroup;
  }

  private HoodieSourceSplit createTestSplit(int splitNum, String fileId) {
    return createTestSplit(splitNum, fileId, "19700101000000000");
  }

  private HoodieSourceSplit createTestSplit(int splitNum, String fileId, String latestCommit) {
    return new HoodieSourceSplit(
        splitNum,
        "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0" + splitNum + "_20260126034717000.parquet",
        Option.empty(),
        "/table/path",
        "/table/path/partition1",
        "read_optimized",
        latestCommit,
        fileId,
        Option.empty()
    );
  }

  /**
   * Metric group that keeps the registered gauges.
   */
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

    long gauge(String name) {
      return (Long) gauges.get(name).getValue();
    }
  }

  /**
   * Mock implementation of HoodieContinuousSplitDiscover for testing.
   */
  private static class MockContinuousSplitDiscover implements HoodieContinuousSplitDiscover {
    private HoodieContinuousSplitBatch nextBatch = HoodieContinuousSplitBatch.EMPTY;
    private boolean throwException = false;
    private String lastDiscoveredInstant;
    private final List<String> discoveredInstants = new ArrayList<>();
    private UndiscoveredCommits undiscoveredCommits = UndiscoveredCommits.EMPTY;
    private BiFunction<String, Boolean, UndiscoveredCommits> undiscoveredCommitsProvider;
    private final List<Pair<String, Boolean>> undiscoveredCommitsQueries = new ArrayList<>();
    private final Map<String, SplitLagInfo> splitLagInfos = new HashMap<>();
    private boolean throwOnSplitLagInfoLookup = false;
    private Runnable onSplitLagInfoLookup = () -> { };
    private boolean throwOnUndiscoveredCommits = false;
    private Runnable onUndiscoveredCommits = () -> { };

    public void setNextBatch(HoodieContinuousSplitBatch batch) {
      this.nextBatch = batch;
    }

    public void setUndiscoveredCommits(UndiscoveredCommits undiscoveredCommits) {
      this.undiscoveredCommits = undiscoveredCommits;
    }

    public void setUndiscoveredCommitsProvider(BiFunction<String, Boolean, UndiscoveredCommits> provider) {
      this.undiscoveredCommitsProvider = provider;
    }

    public void setThrowOnUndiscoveredCommits(boolean throwOnUndiscoveredCommits) {
      this.throwOnUndiscoveredCommits = throwOnUndiscoveredCommits;
    }

    public void setOnUndiscoveredCommits(Runnable onUndiscoveredCommits) {
      this.onUndiscoveredCommits = onUndiscoveredCommits;
    }

    public List<Pair<String, Boolean>> getUndiscoveredQueries() {
      return undiscoveredCommitsQueries;
    }

    public void setSplitLagInfo(HoodieSourceSplit split, SplitLagInfo lagInfo) {
      splitLagInfos.put(split.trackingKey(), lagInfo);
    }

    public void setThrowOnSplitLagInfoLookup(boolean throwOnSplitLagInfoLookup) {
      this.throwOnSplitLagInfoLookup = throwOnSplitLagInfoLookup;
    }

    public void setOnSplitLagInfoLookup(Runnable onSplitLagInfoLookup) {
      this.onSplitLagInfoLookup = onSplitLagInfoLookup;
    }

    @Override
    public Map<String, SplitLagInfo> getSplitLagInfo(Collection<HoodieSourceSplit> splits) {
      onSplitLagInfoLookup.run();
      if (throwOnSplitLagInfoLookup) {
        throw new RuntimeException("Mock exception while resolving the lag info");
      }
      Map<String, SplitLagInfo> result = new HashMap<>();
      splits.forEach(split -> {
        String key = split.trackingKey();
        if (splitLagInfos.containsKey(key)) {
          result.put(key, splitLagInfos.get(key));
        }
      });
      return result;
    }

    public void setThrowException(boolean throwException) {
      this.throwException = throwException;
    }

    public String getLastDiscoveredInstant() {
      return lastDiscoveredInstant;
    }

    public List<String> getDiscoveredInstants() {
      return discoveredInstants;
    }

    @Override
    public HoodieContinuousSplitBatch discoverSplits(String lastInstant) {
      this.lastDiscoveredInstant = lastInstant;
      this.discoveredInstants.add(lastInstant);
      if (throwException) {
        throw new RuntimeException("Mock exception during split discovery");
      }
      return nextBatch;
    }

    @Override
    public UndiscoveredCommits getUndiscoveredCommits(String offset, boolean reloadTimeline) {
      onUndiscoveredCommits.run();
      if (throwOnUndiscoveredCommits) {
        throw new RuntimeException("Mock exception while querying undiscovered commits");
      }
      undiscoveredCommitsQueries.add(Pair.of(offset, reloadTimeline));
      return undiscoveredCommitsProvider != null ? undiscoveredCommitsProvider.apply(offset, reloadTimeline) : undiscoveredCommits;
    }
  }

  /**
   * Mock implementation of SplitEnumeratorContext for testing.
   */
  private static class MockSplitEnumeratorContext implements SplitEnumeratorContext<HoodieSourceSplit> {
    private final Map<Integer, ReaderInfo> registeredReaders = new HashMap<>();
    private final Map<Integer, List<HoodieSourceSplit>> assignedSplits = new HashMap<>();
    private final List<Integer> noMoreSplitsSignaled = new ArrayList<>();
    private final List<AsyncTask<?>> asyncTasks = new ArrayList<>();
    private final AtomicInteger asyncCallCount = new AtomicInteger(0);
    private final boolean returnNullMetricGroup;
    private final SplitEnumeratorMetricGroup metricGroup;

    MockSplitEnumeratorContext() {
      this(false);
    }

    MockSplitEnumeratorContext(boolean returnNullMetricGroup) {
      this.returnNullMetricGroup = returnNullMetricGroup;
      this.metricGroup = null;
    }

    MockSplitEnumeratorContext(SplitEnumeratorMetricGroup metricGroup) {
      this.returnNullMetricGroup = false;
      this.metricGroup = metricGroup;
    }

    public void registerReader(ReaderInfo readerInfo) {
      registeredReaders.put(readerInfo.getSubtaskId(), readerInfo);
    }

    public void unregisterReader(int subtaskId) {
      registeredReaders.remove(subtaskId);
    }

    public Map<Integer, List<HoodieSourceSplit>> getAssignedSplits() {
      return assignedSplits;
    }

    public List<Integer> getNoMoreSplitsSignaled() {
      return noMoreSplitsSignaled;
    }

    public int getAsyncCallCount() {
      return asyncCallCount.get();
    }

    @SuppressWarnings("unchecked")
    public void executeAsyncCallbacks() {
      // the handlers may schedule more tasks, which run in the same pass
      for (int i = 0; i < asyncTasks.size(); i++) {
        executeAsyncTask(i);
      }
    }

    public void executeAsyncTask(int index) {
      startAsyncTask(index).run();
    }

    @SuppressWarnings("unchecked")
    public Runnable startAsyncTask(int index) {
      AsyncTask<?> task = asyncTasks.get(index);
      try {
        Object result = task.callable.call();
        return () -> ((BiConsumer<Object, Throwable>) task.handler).accept(result, null);
      } catch (Exception e) {
        return () -> ((BiConsumer<Object, Throwable>) task.handler).accept(null, e);
      }
    }

    @Override
    public SplitEnumeratorMetricGroup metricGroup() {
      if (returnNullMetricGroup) {
        return null;
      }
      return metricGroup != null ? metricGroup : UnregisteredMetricsGroup.createSplitEnumeratorMetricGroup();
    }

    @Override
    public void sendEventToSourceReader(int subtaskId, org.apache.flink.api.connector.source.SourceEvent event) {
      // No-op for testing
    }

    @Override
    public int currentParallelism() {
      return registeredReaders.size();
    }

    @Override
    public Map<Integer, ReaderInfo> registeredReaders() {
      return new HashMap<>(registeredReaders);
    }

    @Override
    public void assignSplits(SplitsAssignment<HoodieSourceSplit> newSplitAssignments) {
      newSplitAssignments.assignment().forEach((subtask, splits) -> {
        assignedSplits.computeIfAbsent(subtask, k -> new ArrayList<>()).addAll(splits);
      });
    }

    @Override
    public void assignSplit(HoodieSourceSplit split, int subtask) {
      assignedSplits.computeIfAbsent(subtask, k -> new ArrayList<>()).add(split);
    }

    @Override
    public void signalNoMoreSplits(int subtask) {
      noMoreSplitsSignaled.add(subtask);
    }

    @Override
    public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
      asyncCallCount.incrementAndGet();
      asyncTasks.add(new AsyncTask<>(callable, handler));
    }

    @Override
    public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler, long initialDelay, long period) {
      asyncCallCount.incrementAndGet();
      asyncTasks.add(new AsyncTask<>(callable, handler));
    }

    @Override
    public void runInCoordinatorThread(Runnable runnable) {
      runnable.run();
    }

    private static class AsyncTask<T> {
      final Callable<T> callable;
      final BiConsumer<T, Throwable> handler;

      AsyncTask(Callable<T> callable, BiConsumer<T, Throwable> handler) {
        this.callable = callable;
        this.handler = handler;
      }
    }
  }

}
