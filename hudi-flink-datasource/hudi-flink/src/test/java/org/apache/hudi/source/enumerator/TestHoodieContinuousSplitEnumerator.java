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
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitState;
import org.apache.hudi.source.split.HoodieSourceSplitStatus;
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
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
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
    for (int reader = 0; reader < 3; reader++) {
      context.registerReader(new ReaderInfo(reader, "localhost"));
    }
    splitProvider.onDiscoveredSplits(Collections.singletonList(split2));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());

    enumerator.handleSplitRequest(0, "localhost");
    Mockito.clearInvocations(splitProvider);
    enumerator.handleSourceEvent(1,
        new SplitRequestEvent(Collections.emptyList(), Collections.emptyList(), "localhost"));
    Mockito.verify(splitProvider, Mockito.never()).getNext(0, "localhost");
    Mockito.verify(splitProvider).getNext(1, "localhost");
    Mockito.verify(context, Mockito.never()).registeredReaders();

    enumerator.handleSplitRequest(2, "localhost");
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
  public void testCopyReaderRegistryOnlyWhenWorkIsAvailable() {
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
    splitDiscover.setSplitCompletionTime(split1, Instant.parse("2023-12-01T10:00:00Z"));
    splitDiscover.setSplitCompletionTime(split2, Instant.parse("2023-12-01T10:00:00Z"));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    metricContext.executeAsyncCallbacks();

    enumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(split1.splitId()),
        Collections.singletonList(split1.trackingKey()),
        null));

    assertEquals(1L, lagMetricGroup.gauge("pendingSplits"));
  }

  @Test
  public void testDiscoveredSplitsArePublishedBeforeTheirLagInfoIsResolved() {
    splitDiscover.setSplitCompletionTime(split1, Instant.parse("2023-12-01T10:00:00Z"));
    List<Integer> publishedSplitsOnLagInfo = new ArrayList<>();
    splitDiscover.setOnSplitTimeLookup(() -> publishedSplitsOnLagInfo.add(splitProvider.pendingSplitCount()));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(Collections.singletonList(2), publishedSplitsOnLagInfo, "the lag info is resolved after the splits are published");
    assertEquals(2L, lagMetricGroup.gauge("pendingSplits"));
  }

  @Test
  public void testLagMetricsReportUndiscoveredCommits() {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201000000000", "20231201120000000"));
    splitDiscover.setUndiscoveredTime(Instant.parse("2023-12-01T13:00:00Z"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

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
    splitDiscover.setSplitCompletionTime(split1, Instant.parse("2023-12-01T10:00:00Z"));
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Collections.singletonList(new HoodieSourceSplitState(split1, HoodieSourceSplitStatus.UNASSIGNED)),
        Option.of("20231201000000000"), Option.of("20231201120000000"));
    splitProvider.onDiscoveredSplits(Collections.singletonList(split1));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.of(state));
    enumerator.start();

    metricContext.executeAsyncCallbacks();
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  @Test
  public void testRestoredSplitFinishedBeforeItsLagInfoIsResolvedIsNotCounted() {
    splitDiscover.setSplitCompletionTime(split1, Instant.parse("2023-12-01T10:00:00Z"));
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
  }

  @Test
  public void testDiscoveryProceedsWhenTheLagInfoFailsToResolve() {
    splitDiscover.setThrowOnSplitTimeLookup(true);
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
    splitDiscover.setUndiscoveredTime(Instant.parse("2023-12-01T13:00:00Z"));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    metricContext.executeAsyncCallbacks();

    assertEquals(2, pendingSplitsWhenUndiscoveredRefreshed.get());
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
    splitDiscover.setOnSplitTimeLookup(lagInfoCalls::incrementAndGet);
    splitDiscover.setSplitCompletionTime(split1, Instant.parse("2023-12-01T10:00:00Z"));
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    metricContext.executeAsyncCallbacks();
    assertEquals(1, lagInfoCalls.get());
    int asyncTasksAfterDiscovery = metricContext.getAsyncCallCount();

    // Adding an already-tracked split back must not schedule a redundant lag-info lookup.
    enumerator.addSplitsBack(Collections.singletonList(split1), 0);
    assertEquals(asyncTasksAfterDiscovery, metricContext.getAsyncCallCount());

    // Finish the split, then simulate reader rollback returning it for replay.
    enumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(split1.splitId()),
        Collections.singletonList(split1.trackingKey()),
        null));
    assertEquals(0L, lagMetricGroup.gauge("pendingSplits"));
    assertEquals(0L, lagMetricGroup.gauge("readLagSeconds"));

    enumerator.addSplitsBack(Collections.singletonList(split1), 0);
    assertEquals(asyncTasksAfterDiscovery + 1, metricContext.getAsyncCallCount());
    metricContext.executeAsyncTask(asyncTasksAfterDiscovery);

    assertEquals(2, lagInfoCalls.get());
    assertEquals(1L, lagMetricGroup.gauge("pendingSplits"));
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

    HoodieEnumeratorStateSerializer serializer = new HoodieEnumeratorStateSerializer();
    byte[] serialized = serializer.serialize(firstEnumerator.snapshotState(1L));
    HoodieSplitEnumeratorState restoredState = serializer.deserialize(serializer.getVersion(), serialized);

    // Simulate a JobManager restart where the split-number generator resets and emits 0:file-1 again for a new commit.
    CapturingMetricGroup restoredMetrics = new CapturingMetricGroup();
    MockSplitEnumeratorContext restoredContext = new MockSplitEnumeratorContext(mockMetricGroup(restoredMetrics));
    DefaultHoodieSplitProvider restoredProvider = new DefaultHoodieSplitProvider(new HoodieSplitNumberAssigner(2));
    restoredProvider.onDiscoveredSplits(Collections.singletonList(firstSplit));
    MockContinuousSplitDiscover restoredDiscover = new MockContinuousSplitDiscover();
    HoodieSourceSplit secondSplit = createTestSplit(0, "file-1", "20231201110000000");
    assertEquals(firstSplit.splitId(), secondSplit.splitId());
    restoredDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(secondSplit), "20231201110000000", "20231201110000001"));

    HoodieContinuousSplitEnumerator restoredEnumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, restoredContext, restoredProvider, restoredDiscover, scanContext, Option.of(restoredState));
    restoredEnumerator.start();
    assertEquals(1L, restoredMetrics.gauge("pendingSplits"));
    restoredContext.executeAsyncCallbacks();
    assertEquals(2L, restoredMetrics.gauge("pendingSplits"));

    // Completing the restored split must leave the newly discovered split still tracked.
    restoredEnumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(firstSplit.splitId()),
        Collections.singletonList(firstSplit.trackingKey()),
        null));
    assertEquals(1L, restoredMetrics.gauge("pendingSplits"));

    restoredEnumerator.handleSourceEvent(0, new SplitRequestEvent(
        Collections.singletonList(secondSplit.splitId()),
        Collections.singletonList(secondSplit.trackingKey()),
        null));
    assertEquals(0L, restoredMetrics.gauge("pendingSplits"));
  }

  @Test
  public void testOutOfOrderUndiscoveredCommitsRefreshesIgnoreStaleCallback() {
    splitDiscover.setUndiscoveredTimeProvider((offset, reload) -> "20231201120000000".equals(offset)
        ? Instant.parse("2023-12-01T13:00:00Z")
        : null);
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
    assertEquals(0L, lagMetricGroup.gauge("readLagSeconds"));

    metricContext.executeAsyncTask(refresh1Task);
    assertEquals(0L, lagMetricGroup.gauge("readLagSeconds"));
  }

  @Test
  public void testCompletedRefreshReportsLagWhileANewerPollIsPending() {
    splitDiscover.setUndiscoveredTime(Instant.parse("2023-12-01T13:00:00Z"));
    enumerator = new HoodieContinuousSplitEnumerator(TABLE_NAME, metricContext, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();
    metricContext.executeAsyncTask(0);
    metricContext.executeAsyncTask(0);
    metricContext.executeAsyncTask(1);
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
    splitDiscover.setUndiscoveredTimeProvider((offset, reload) -> pollCall.incrementAndGet() == 1
        ? Instant.parse("2023-12-01T13:00:00Z")
        : null);
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, metricContext, splitProvider, splitDiscover, limitedScanContext, Option.of(state));
    enumerator.start();

    // Both paused polls refresh the same offset.
    metricContext.executeAsyncTask(1);
    metricContext.executeAsyncTask(1);

    // Run the newer refresh before the older one.
    metricContext.executeAsyncTask(3);
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);

    metricContext.executeAsyncTask(2);
    assertTrue(lagMetricGroup.gauge("readLagSeconds") > 0L);
  }

  /**
   * A poll must not start a new discovery before the result of the previous poll has been applied,
   * otherwise both polls read the same position and emit the same splits twice.
   */
  @Test
  public void testDiscoveryIsSkippedWhileThePreviousResultIsNotApplied() throws Exception {
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    // The first poll discovers splits, the coordinator thread is busy and has not applied the result yet.
    context.executeAsyncCallable(0);
    assertEquals(1, splitDiscover.getDiscoverCallCount());

    // The next poll becomes due before that result is applied: it must not discover again.
    context.executeAsyncCallable(0);
    assertEquals(1, splitDiscover.getDiscoverCallCount(),
        "A poll must not discover while the result of the previous poll is not applied");

    // The handlers run in order: the result of the first poll is applied, the skipped poll does nothing.
    context.executeAsyncHandler(0);
    context.executeAsyncHandler(0);
    assertEquals(2, splitProvider.pendingSplitCount(), "The splits must be published exactly once");
    assertEquals("20231201120000000",
        enumerator.snapshotState(1L).getLastEnumeratedInstantOffset().orElse(null));

    // The next poll discovers again, from the advanced position.
    context.executeAsyncTask(0);
    assertEquals(2, splitDiscover.getDiscoverCallCount());
    assertEquals("20231201120000000", splitDiscover.getLastDiscoveredInstant());
  }

  /**
   * A paused poll must release the guard, otherwise the discovery would stay blocked forever.
   */
  @Test
  public void testPausedDiscoveryDoesNotBlockTheNextPoll() {
    HoodieScanContext limitedScanContext = HoodieScanContext.builder()
        .conf(scanContext.getConf())
        .path(new StoragePath("/tmp/test"))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant("20231201000000000")
        .maxPendingSplits(1)
        .build();
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Collections.singletonList(split1), "20231201000000000", "20231201120000000"));
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, limitedScanContext, Option.empty());
    enumerator.start();

    // The assigner holds more pending splits than the limit, so the poll is paused.
    splitProvider.onDiscoveredSplits(Arrays.asList(split1, split2));
    context.executeAsyncTask(0);
    assertEquals(0, splitDiscover.getDiscoverCallCount(),
        "Discovery must be paused while the assigner holds too many pending splits");

    // Drain one split so that the pending count no longer exceeds the limit.
    assertTrue(splitProvider.getNext(0, null).isPresent());

    context.executeAsyncTask(0);
    assertEquals(1, splitDiscover.getDiscoverCallCount(), "A paused poll must not block the next poll");
  }

  /**
   * A failed poll must release the guard, otherwise the discovery would stay blocked forever.
   */
  @Test
  public void testFailedDiscoveryDoesNotBlockTheNextPoll() {
    splitDiscover.setThrowException(true);
    enumerator = new HoodieContinuousSplitEnumerator(
        TABLE_NAME, context, splitProvider, splitDiscover, scanContext, Option.empty());
    enumerator.start();

    assertThrows(RuntimeException.class, () -> context.executeAsyncTask(0));
    assertEquals(1, splitDiscover.getDiscoverCallCount());

    splitDiscover.setThrowException(false);
    splitDiscover.setNextBatch(new HoodieContinuousSplitBatch(
        Arrays.asList(split1, split2), "20231201000000000", "20231201120000000"));
    context.executeAsyncTask(0);

    assertEquals(2, splitDiscover.getDiscoverCallCount(), "A failed poll must not block the next poll");
    assertEquals(2, splitProvider.pendingSplitCount());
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
    private final AtomicInteger discoverCalls = new AtomicInteger(0);
    private Instant undiscoveredTime;
    private BiFunction<String, Boolean, Instant> undiscoveredTimeProvider;
    private final List<Pair<String, Boolean>> undiscoveredCommitsQueries = new ArrayList<>();
    private final Map<String, Instant> splitTimes = new HashMap<>();
    private boolean throwOnSplitTimeLookup = false;
    private Runnable onSplitTimeLookup = () -> { };
    private boolean throwOnUndiscoveredCommits = false;
    private Runnable onUndiscoveredCommits = () -> { };

    public void setNextBatch(HoodieContinuousSplitBatch batch) {
      this.nextBatch = batch;
    }

    public void setUndiscoveredTime(Instant undiscoveredTime) {
      this.undiscoveredTime = undiscoveredTime;
    }

    public void setUndiscoveredTimeProvider(BiFunction<String, Boolean, Instant> provider) {
      this.undiscoveredTimeProvider = provider;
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

    public void setSplitCompletionTime(HoodieSourceSplit split, Instant lagInfo) {
      splitTimes.put(split.trackingKey(), lagInfo);
    }

    public void setThrowOnSplitTimeLookup(boolean throwOnSplitTimeLookup) {
      this.throwOnSplitTimeLookup = throwOnSplitTimeLookup;
    }

    public void setOnSplitTimeLookup(Runnable onSplitTimeLookup) {
      this.onSplitTimeLookup = onSplitTimeLookup;
    }

    @Override
    public Map<String, Instant> getSplitCompletionTimes(Collection<HoodieSourceSplit> splits) {
      onSplitTimeLookup.run();
      if (throwOnSplitTimeLookup) {
        throw new RuntimeException("Mock exception while resolving the lag info");
      }
      Map<String, Instant> result = new HashMap<>();
      splits.forEach(split -> {
        String key = split.trackingKey();
        if (splitTimes.containsKey(key)) {
          result.put(key, splitTimes.get(key));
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

    @Override
    public HoodieContinuousSplitBatch discoverSplits(String lastInstant) {
      discoverCalls.incrementAndGet();
      this.lastDiscoveredInstant = lastInstant;
      if (throwException) {
        throw new RuntimeException("Mock exception during split discovery");
      }
      return nextBatch;
    }

    public int getDiscoverCallCount() {
      return discoverCalls.get();
    }

    @Override
    public Instant getOldestUndiscovered(String offset, boolean reloadTimeline) {
      onUndiscoveredCommits.run();
      if (throwOnUndiscoveredCommits) {
        throw new RuntimeException("Mock exception while querying undiscovered commits");
      }
      undiscoveredCommitsQueries.add(Pair.of(offset, reloadTimeline));
      return undiscoveredTimeProvider != null ? undiscoveredTimeProvider.apply(offset, reloadTimeline) : undiscoveredTime;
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
    private final Map<Integer, Queue<PendingResult>> pendingResults = new HashMap<>();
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

    /**
     * Runs the callable of an async task and keeps its result for {@link #executeAsyncHandler(int)},
     * so that a test can delay the handler the way a busy coordinator thread does.
     */
    @SuppressWarnings("unchecked")
    public <T> T executeAsyncCallable(int index) {
      AsyncTask<T> task = (AsyncTask<T>) asyncTasks.get(index);
      try {
        T result = task.callable.call();
        pendingResults.computeIfAbsent(index, k -> new LinkedList<>()).add(new PendingResult(result, null));
        return result;
      } catch (Exception e) {
        pendingResults.computeIfAbsent(index, k -> new LinkedList<>()).add(new PendingResult(null, e));
        return null;
      }
    }

    /**
     * Applies the oldest pending result of an async task to its handler.
     */
    @SuppressWarnings("unchecked")
    public void executeAsyncHandler(int index) {
      AsyncTask<Object> task = (AsyncTask<Object>) asyncTasks.get(index);
      Queue<PendingResult> pending = pendingResults.get(index);
      PendingResult result = pending == null ? null : pending.poll();
      if (result == null) {
        throw new IllegalStateException("No pending result for async task " + index);
      }
      task.handler.accept(result.result, result.error);
    }

    public void executeAsyncTask(int index) {
      executeAsyncCallable(index);
      executeAsyncHandler(index);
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

    private static class PendingResult {
      final Object result;
      final Throwable error;

      PendingResult(Object result, Throwable error) {
        this.result = result;
        this.error = error;
      }
    }
  }

}
