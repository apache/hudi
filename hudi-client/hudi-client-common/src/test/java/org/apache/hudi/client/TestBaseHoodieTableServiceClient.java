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

package org.apache.hudi.client;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.avro.model.HoodieCleanerPlan;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.avro.model.HoodieRequestedReplaceMetadata;
import org.apache.hudi.client.embedded.EmbeddedTimelineService;
import org.apache.hudi.client.transaction.lock.InProcessLockProvider;
import org.apache.hudi.common.HoodiePendingRollbackInfo;
import org.apache.hudi.common.config.metrics.HoodieMetricsConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.table.timeline.versioning.v2.InstantComparatorV2;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.InProcessTimeGenerator;
import org.apache.hudi.common.testutils.MockHoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieCompactionAlreadyRunningException;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metrics.MetricsReporterType;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestUtils.getDefaultStorageConf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestBaseHoodieTableServiceClient extends HoodieCommonTestHarness {

  @Test
  void compactionRejectsFreshHeartbeatBeforeExecution() throws IOException {
    initMetaClient();
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .build();
    HoodieTable<String, String, String, String> table = mock(HoodieTable.class);
    when(table.getMetaClient()).thenReturn(metaClient);
    try (TestTableServiceClient client = createSimpleTestClient(config)) {
      client.heartbeatClient.start("001");
      assertThrows(HoodieCompactionAlreadyRunningException.class, () -> client.compact(table, "001", false));
      verify(table, never()).compact(any(), eq("001"));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cleanRollsBackFailedWritesWithLazyPolicy(boolean rollbackOccurred) throws IOException {
    String cleanInstantTime = "001";
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .build();
    HoodieTable<String, String, String, String> firstTable = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    HoodieTable<String, String, String, String> secondTable = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    HoodieActiveTimeline timeline = mock(HoodieActiveTimeline.class, RETURNS_DEEP_STUBS);
    HoodieTableMetaClient mockMetaClient = mock(HoodieTableMetaClient.class, RETURNS_DEEP_STUBS);
    when(firstTable.getMetaClient()).thenReturn(mockMetaClient);
    Map<String, Option<HoodiePendingRollbackInfo>> expectedRollbackInfo;
    if (rollbackOccurred) {
      // mock rollback setup
      String newInstantTime = InProcessTimeGenerator.createNewInstantTime();
      HoodieTimeline pendingTimeline = new MockHoodieTimeline(Stream.empty(), Stream.of(newInstantTime));
      when(mockMetaClient.getCommitsTimeline().filterPendingExcludingCompaction()).thenReturn(pendingTimeline);
      when(mockMetaClient.getActiveTimeline().filterInflightsAndRequested()).thenReturn(pendingTimeline);
      when(mockMetaClient.getActiveTimeline().filterPendingRollbackTimeline().getInstants()).thenReturn(Collections.emptyList());
      expectedRollbackInfo = Collections.singletonMap(newInstantTime, Option.empty());
      when(secondTable.getActiveTimeline()).thenReturn(timeline);
    } else {
      HoodieTimeline pendingTimeline = new MockHoodieTimeline(Stream.empty(), Stream.empty());
      when(mockMetaClient.getCommitsTimeline().filterPendingExcludingCompaction()).thenReturn(pendingTimeline);
      when(mockMetaClient.getActiveTimeline().filterInflightsAndRequested()).thenReturn(pendingTimeline);
      when(mockMetaClient.getActiveTimeline().filterPendingRollbackTimeline().getInstants()).thenReturn(Collections.emptyList());
      expectedRollbackInfo = Collections.emptyMap();
      when(firstTable.getActiveTimeline()).thenReturn(timeline);
    }

    // mock no inflight cleaning
    when(timeline.getCleanerTimeline().filterInflightsAndRequested().firstInstant()).thenReturn(Option.empty());

    // create empty clean plan
    if (rollbackOccurred) {
      when(secondTable.clean(any(), eq(cleanInstantTime))).thenReturn(null);
    } else {
      when(firstTable.clean(any(), eq(cleanInstantTime))).thenReturn(null);
    }

    TestTableServiceClient tableServiceClient = new TestTableServiceClient(writeConfig, Arrays.asList(firstTable, secondTable).iterator(), Option.empty(), expectedRollbackInfo,
        Collections.singletonList(cleanInstantTime).iterator());
    tableServiceClient.clean(Option.empty(), false);
  }

  @Test
  void cleanerPlanIsSkippedIfHasInflightClean() throws IOException {
    String cleanInstantTime = "001";
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .build();
    HoodieTable<String, String, String, String> firstTable = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    HoodieActiveTimeline timeline = mock(HoodieActiveTimeline.class, RETURNS_DEEP_STUBS);
    HoodieTableMetaClient mockMetaClient = mock(HoodieTableMetaClient.class, RETURNS_DEEP_STUBS);
    when(firstTable.getMetaClient()).thenReturn(mockMetaClient);
    Map<String, Option<HoodiePendingRollbackInfo>> expectedRollbackInfo;

    HoodieTimeline pendingTimeline = new MockHoodieTimeline(Stream.empty(), Stream.empty());
    when(mockMetaClient.getCommitsTimeline().filterPendingExcludingCompaction()).thenReturn(pendingTimeline);
    when(mockMetaClient.getActiveTimeline().filterPendingRollbackTimeline().getInstants()).thenReturn(Collections.emptyList());
    expectedRollbackInfo = Collections.emptyMap();
    when(firstTable.getActiveTimeline()).thenReturn(timeline);

    // mock inflight cleaning
    HoodieInstant inflightCleaning = new HoodieInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLEAN_ACTION, cleanInstantTime, InstantComparatorV2.COMPLETION_TIME_BASED_COMPARATOR);
    when(firstTable.getActiveTimeline().getCleanerTimeline().filterInflightsAndRequested().firstInstant()).thenReturn(Option.of(inflightCleaning));

    // create default clean metadata
    HoodieCleanMetadata metadata = new HoodieCleanMetadata();
    when(firstTable.clean(any(), eq(cleanInstantTime))).thenReturn(metadata);

    TestTableServiceClient tableServiceClient = new TestTableServiceClient(writeConfig, Collections.singletonList(firstTable).iterator(), Option.empty(), expectedRollbackInfo,
        Collections.emptyIterator());
    assertSame(metadata, tableServiceClient.clean(Option.empty(), true));
    verify(mockMetaClient).reloadActiveTimeline();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void cleanerPlanIsCalledWithoutInflightClean(boolean generatesPlan) throws IOException {
    String cleanInstantTime = "001";
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .build();
    HoodieTable<String, String, String, String> mockTable = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    HoodieActiveTimeline timeline = mock(HoodieActiveTimeline.class, RETURNS_DEEP_STUBS);
    HoodieTableMetaClient mockMetaClient = mock(HoodieTableMetaClient.class, RETURNS_DEEP_STUBS);
    when(mockTable.getMetaClient()).thenReturn(mockMetaClient);
    Map<String, Option<HoodiePendingRollbackInfo>> expectedRollbackInfo;

    HoodieTimeline pendingTimeline = new MockHoodieTimeline(Stream.empty(), Stream.empty());
    when(mockMetaClient.getCommitsTimeline().filterPendingExcludingCompaction()).thenReturn(pendingTimeline);
    when(mockMetaClient.getActiveTimeline().filterPendingRollbackTimeline().getInstants()).thenReturn(Collections.emptyList());
    expectedRollbackInfo = Collections.emptyMap();
    when(mockTable.getActiveTimeline()).thenReturn(timeline);

    // mock no inflight cleaning
    when(mockTable.getActiveTimeline().getCleanerTimeline().filterInflightsAndRequested().firstInstant()).thenReturn(Option.empty());
    // mock planning
    HoodieCleanMetadata metadata;
    if (generatesPlan) {
      HoodieCleanerPlan plan = new HoodieCleanerPlan();
      when(mockTable.createCleanerPlan(any(), eq(Option.empty()))).thenReturn(Option.of(plan));
      // create default clean metadata
      metadata = new HoodieCleanMetadata();
      when(mockTable.clean(any(), eq(cleanInstantTime))).thenReturn(metadata);
    } else {
      when(mockTable.createCleanerPlan(any(), eq(Option.empty()))).thenReturn(Option.empty());
      metadata = null;
    }

    TestTableServiceClient tableServiceClient = new TestTableServiceClient(writeConfig, Collections.singletonList(mockTable).iterator(), Option.empty(), expectedRollbackInfo,
        Collections.singletonList(cleanInstantTime).iterator());
    assertEquals(metadata, tableServiceClient.clean(Option.empty(), true));
    if (generatesPlan) {
      verify(mockMetaClient).reloadActiveTimeline();
    } else {
      verify(mockMetaClient, never()).reloadActiveTimeline();
      verify(mockTable, never()).clean(any(), any());
    }
  }

  @Test
  void cleanerPlanIsCalledWithInflightCleanAndAllowMultipleCleans() throws IOException {
    String inflightInstant = "001";
    String cleanInstantTime = "002";
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withMetricsConfig(HoodieMetricsConfig.newBuilder()
            .on(true)
            .withReporterType(MetricsReporterType.INMEMORY.name())
            .build())
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .allowMultipleCleans(true)
            .build())
        .build();
    HoodieTable<String, String, String, String> mockTable = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    HoodieActiveTimeline timeline = mock(HoodieActiveTimeline.class, RETURNS_DEEP_STUBS);
    HoodieTableMetaClient mockMetaClient = mock(HoodieTableMetaClient.class, RETURNS_DEEP_STUBS);
    when(mockTable.getMetaClient()).thenReturn(mockMetaClient);
    Map<String, Option<HoodiePendingRollbackInfo>> expectedRollbackInfo;

    HoodieTimeline pendingTimeline = new MockHoodieTimeline(Stream.empty(), Stream.empty());
    when(mockMetaClient.getCommitsTimeline().filterPendingExcludingCompaction()).thenReturn(pendingTimeline);
    when(mockMetaClient.getActiveTimeline().filterPendingRollbackTimeline().getInstants()).thenReturn(Collections.emptyList());
    expectedRollbackInfo = Collections.emptyMap();
    when(mockTable.getActiveTimeline()).thenReturn(timeline);

    // mock inflight cleaning
    HoodieInstant inflightCleaning = new HoodieInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLEAN_ACTION, inflightInstant, InstantComparatorV2.COMPLETION_TIME_BASED_COMPARATOR);
    when(mockTable.getActiveTimeline().getCleanerTimeline().filterInflightsAndRequested().firstInstant()).thenReturn(Option.of(inflightCleaning));
    // mock planning
    HoodieCleanerPlan plan = new HoodieCleanerPlan();
    when(mockTable.createCleanerPlan(any(), eq(Option.empty()))).thenReturn(Option.of(plan));
    // create default clean metadata
    HoodieCleanMetadata metadata = new HoodieCleanMetadata();
    when(mockTable.clean(any(), eq(cleanInstantTime))).thenReturn(metadata);

    TestTableServiceClient tableServiceClient = new TestTableServiceClient(writeConfig, Collections.singletonList(mockTable).iterator(), Option.empty(), expectedRollbackInfo,
        Collections.singletonList(cleanInstantTime).iterator());
    assertEquals(metadata, tableServiceClient.clean(Option.empty(), true));
    verify(mockMetaClient).reloadActiveTimeline();
  }

  // --- Tests for clustering expiration logic ---

  @Test
  void isClusteringInstantEligibleForRollback_returnsFalseWhenConfigDisabled() throws IOException {
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .build();
    assertFalse(writeConfig.isExpirationOfClusteringEnabled());

    TestTableServiceClient client = createSimpleTestClient(writeConfig);
    HoodieInstant clusteringInstant = metaClient.getInstantGenerator()
        .createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, createOldInstantTime());

    assertFalse(BaseHoodieTableServiceClient.isClusteringInstantEligibleForRollback(
        metaClient, clusteringInstant, writeConfig, client.getHeartbeatClient()));
  }

  // preTableVersion8=true → v6 (replacecommit), false → v9 (clustering)
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void isClusteringInstantEligibleForRollback_returnsFalseWhenInstantTooRecent(boolean preTableVersion8) throws IOException {
    initMetaClient(preTableVersion8);
    String clusteringAction = preTableVersion8 ? HoodieTimeline.REPLACE_COMMIT_ACTION : HoodieTimeline.CLUSTERING_ACTION;
    Properties props = new Properties();
    props.setProperty(HoodieClusteringConfig.ENABLE_EXPIRATIONS.key(), "true");
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withProperties(props)
        .build();

    TestTableServiceClient client = createSimpleTestClient(writeConfig);

    String recentTime = InProcessTimeGenerator.createNewInstantTime();
    createClusteringInstant(recentTime, clusteringAction);
    HoodieInstant inflightInstant = metaClient.getInstantGenerator()
        .createNewInstant(HoodieInstant.State.INFLIGHT, clusteringAction, recentTime);

    assertFalse(BaseHoodieTableServiceClient.isClusteringInstantEligibleForRollback(
        metaClient, inflightInstant, writeConfig, client.getHeartbeatClient()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void isClusteringInstantEligibleForRollback_returnsTrueWhenEligible(boolean preTableVersion8) throws IOException {
    initMetaClient(preTableVersion8);
    String clusteringAction = preTableVersion8 ? HoodieTimeline.REPLACE_COMMIT_ACTION : HoodieTimeline.CLUSTERING_ACTION;
    HoodieWriteConfig writeConfig = buildConfigWithClusteringExpiration(0L);

    TestTableServiceClient client = createSimpleTestClient(writeConfig);

    String oldTime = createOldInstantTime();
    createClusteringInstant(oldTime, clusteringAction);
    HoodieInstant inflightInstant = metaClient.getInstantGenerator()
        .createNewInstant(HoodieInstant.State.INFLIGHT, clusteringAction, oldTime);

    assertTrue(BaseHoodieTableServiceClient.isClusteringInstantEligibleForRollback(
        metaClient, inflightInstant, writeConfig, client.getHeartbeatClient()));
  }

  @Test
  void isClusteringInstantEligibleForRollback_returnsFalseWhenExpirationDisabled() throws IOException {
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .build();

    TestTableServiceClient client = createSimpleTestClient(writeConfig);

    String oldTime = createOldInstantTime();
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    HoodieInstant requestedInstant = metaClient.getInstantGenerator()
        .createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.CLUSTERING_ACTION, oldTime);
    timeline.createNewInstant(requestedInstant);
    HoodieInstant inflightInstant = metaClient.getInstantGenerator()
        .createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, oldTime);
    timeline.transitionClusterRequestedToInflight(requestedInstant, Option.empty());
    metaClient.reloadActiveTimeline();

    assertFalse(BaseHoodieTableServiceClient.isClusteringInstantEligibleForRollback(
        metaClient, inflightInstant, writeConfig, client.getHeartbeatClient()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void getInstantsToRollback_includesEligibleClusteringInstantsWithExpiredHeartbeat(boolean preTableVersion8) throws IOException {
    initMetaClient(preTableVersion8);
    String clusteringAction = preTableVersion8 ? HoodieTimeline.REPLACE_COMMIT_ACTION : HoodieTimeline.CLUSTERING_ACTION;
    HoodieWriteConfig writeConfig = buildConfigWithClusteringExpirationAndLazy(0L);

    TestTableServiceClient client = createSimpleTestClient(writeConfig);

    String oldClusteringTime = createOldInstantTime();
    createClusteringInstant(oldClusteringTime, clusteringAction);

    List<String> instants = client.getInstantsToRollback(
        metaClient, HoodieFailedWritesCleaningPolicy.LAZY, Option.empty());

    assertTrue(instants.contains(oldClusteringTime),
        "Old clustering instant with expired heartbeat should be rolled back");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void getInstantsToRollback_skipsClusteringInstantsWithActiveHeartbeat(boolean preTableVersion8) throws IOException {
    initMetaClient(preTableVersion8);
    String clusteringAction = preTableVersion8 ? HoodieTimeline.REPLACE_COMMIT_ACTION : HoodieTimeline.CLUSTERING_ACTION;
    HoodieWriteConfig writeConfig = buildConfigWithClusteringExpirationAndLazy(0L);

    TestTableServiceClient client = createSimpleTestClient(writeConfig);

    String oldClusteringTime = createOldInstantTime();
    createClusteringInstant(oldClusteringTime, clusteringAction);

    client.getHeartbeatClient().start(oldClusteringTime);

    List<String> instants = client.getInstantsToRollback(
        metaClient, HoodieFailedWritesCleaningPolicy.LAZY, Option.empty());

    assertFalse(instants.contains(oldClusteringTime),
        "Clustering instant with active heartbeat should NOT be rolled back");

    client.getHeartbeatClient().stop(oldClusteringTime);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void getInstantsToRollback_skipsRecentClusteringInstants(boolean preTableVersion8) throws IOException {
    initMetaClient(preTableVersion8);
    String clusteringAction = preTableVersion8 ? HoodieTimeline.REPLACE_COMMIT_ACTION : HoodieTimeline.CLUSTERING_ACTION;
    HoodieWriteConfig writeConfig = buildConfigWithClusteringExpirationAndLazy(60L);

    TestTableServiceClient client = createSimpleTestClient(writeConfig);

    String recentTime = InProcessTimeGenerator.createNewInstantTime();
    createClusteringInstant(recentTime, clusteringAction);

    List<String> instants = client.getInstantsToRollback(
        metaClient, HoodieFailedWritesCleaningPolicy.LAZY, Option.empty());

    assertFalse(instants.contains(recentTime),
        "Recent clustering instant should NOT be rolled back (wait minutes guardrail)");
  }

  @Test
  void getInstantsToRollback_skipsClusteringInstantsWhenConfigDisabled() throws IOException {
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .build();
    assertFalse(writeConfig.isExpirationOfClusteringEnabled());

    TestTableServiceClient client = createSimpleTestClient(writeConfig);

    String oldClusteringTime = createOldInstantTime();
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    HoodieInstant requestedInstant = metaClient.getInstantGenerator()
        .createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.CLUSTERING_ACTION, oldClusteringTime);
    timeline.createNewInstant(requestedInstant);
    timeline.transitionClusterRequestedToInflight(requestedInstant, Option.empty());
    metaClient.reloadActiveTimeline();

    List<String> instants = client.getInstantsToRollback(
        metaClient, HoodieFailedWritesCleaningPolicy.LAZY, Option.empty());

    assertFalse(instants.contains(oldClusteringTime),
        "Clustering instants should NOT be rolled back when config is disabled");
  }

  @Test
  void completeCompactionAbortsWhenHeartbeatExpired() throws Exception {
    initMetaClient();
    HoodieTable<String, String, String, String> table = mockTableForCompactionCommit();
    TestTableServiceClient client = new TestTableServiceClient(buildLazyConfigWithShortHeartbeat(), Collections.singletonList(table).iterator(),
        Option.empty(), Collections.emptyMap(), Collections.emptyIterator());
    String compactionTime = InProcessTimeGenerator.createNewInstantTime();

    // the job executing the compaction stops heartbeating (e.g. infra issue) until the heartbeat expires,
    // at which point a concurrent writer may roll the compaction back
    client.getHeartbeatClient().start(compactionTime);
    client.getHeartbeatClient().stopHeartbeatTimers();
    Thread.sleep(1500);
    assertTrue(client.getHeartbeatClient().isHeartbeatExpired(compactionTime));

    HoodieException e = assertThrows(HoodieException.class,
        () -> client.completeCompaction(mock(HoodieCommitMetadata.class), table, compactionTime, Collections.emptyList()));
    assertTrue(e.getMessage().contains("Heartbeat for instant " + compactionTime + " has expired"), e.getMessage());
    // the compaction must not be transitioned to completed
    verify(table.getActiveTimeline(), never()).transitionCompactionInflightToComplete(anyBoolean(), any(), any(), any());
  }

  @Test
  void completeCompactionWithoutHeartbeatSucceeds() throws Exception {
    initMetaClient();
    HoodieTable<String, String, String, String> table = mockTableForCompactionCommit();
    TestTableServiceClient client = new TestTableServiceClient(buildLazyConfigWithShortHeartbeat(), Collections.singletonList(table).iterator(),
        Option.empty(), Collections.emptyMap(), Collections.emptyIterator());

    // no heartbeat was started by this client for the instant, so there is nothing to check
    client.completeCompaction(mock(HoodieCommitMetadata.class), table, InProcessTimeGenerator.createNewInstantTime(), Collections.emptyList());
    verify(table.getActiveTimeline()).transitionCompactionInflightToComplete(anyBoolean(), any(), any(), any());
  }

  @Test
  void completeCompactionWithLiveHeartbeatSucceeds() throws Exception {
    initMetaClient();
    HoodieTable<String, String, String, String> table = mockTableForCompactionCommit();
    // a wide heartbeat window so a late scheduler tick cannot expire the heartbeat mid-test
    HoodieWriteConfig liveHeartbeatConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .withHeartbeatIntervalInMs(60 * 1000)
        .withHeartbeatTolerableMisses(2)
        .build();
    TestTableServiceClient client = new TestTableServiceClient(liveHeartbeatConfig, Collections.singletonList(table).iterator(),
        Option.empty(), Collections.emptyMap(), Collections.emptyIterator());
    String compactionTime = InProcessTimeGenerator.createNewInstantTime();

    client.getHeartbeatClient().start(compactionTime);
    try {
      assertFalse(client.getHeartbeatClient().isHeartbeatExpired(compactionTime));
      client.completeCompaction(mock(HoodieCommitMetadata.class), table, compactionTime, Collections.emptyList());
      verify(table.getActiveTimeline()).transitionCompactionInflightToComplete(anyBoolean(), any(), any(), any());
    } finally {
      client.getHeartbeatClient().stop(compactionTime);
    }
  }

  @Test
  void completeCompactionWithExpiredHeartbeatSucceedsForEagerPolicy() throws Exception {
    initMetaClient();
    HoodieTable<String, String, String, String> table = mockTableForCompactionCommit();
    HoodieWriteConfig eagerConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.EAGER)
            .build())
        .withHeartbeatIntervalInMs(1000)
        .withHeartbeatTolerableMisses(1)
        .build();
    TestTableServiceClient client = new TestTableServiceClient(eagerConfig, Collections.singletonList(table).iterator(),
        Option.empty(), Collections.emptyMap(), Collections.emptyIterator());
    String compactionTime = InProcessTimeGenerator.createNewInstantTime();

    // heartbeat expiry only fences the commit under the LAZY failed-writes policy
    client.getHeartbeatClient().start(compactionTime);
    client.getHeartbeatClient().stopHeartbeatTimers();
    Thread.sleep(1500);
    assertTrue(client.getHeartbeatClient().isHeartbeatExpired(compactionTime));

    client.completeCompaction(mock(HoodieCommitMetadata.class), table, compactionTime, Collections.emptyList());
    verify(table.getActiveTimeline()).transitionCompactionInflightToComplete(anyBoolean(), any(), any(), any());
  }

  private HoodieTable<String, String, String, String> mockTableForCompactionCommit() {
    HoodieTable<String, String, String, String> table = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    when(table.getMetaClient().getBasePath()).thenReturn(new StoragePath(basePath));
    when(table.getMetaClient().getMarkerFolderPath(any())).thenReturn(basePath + "/.hoodie/.temp/marker");
    return table;
  }

  private HoodieWriteConfig buildLazyConfigWithShortHeartbeat() {
    return HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .withHeartbeatIntervalInMs(1000)
        .withHeartbeatTolerableMisses(1)
        .build();
  }

  private void createClusteringInstant(String instantTime, String clusteringAction) {
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    HoodieInstant requestedInstant = metaClient.getInstantGenerator()
        .createNewInstant(HoodieInstant.State.REQUESTED, clusteringAction, instantTime);
    if (HoodieTimeline.REPLACE_COMMIT_ACTION.equals(clusteringAction)) {
      HoodieRequestedReplaceMetadata metadata = HoodieRequestedReplaceMetadata.newBuilder()
          .setOperationType(WriteOperationType.CLUSTER.name())
          .setExtraMetadata(Collections.emptyMap())
          .setClusteringPlan(HoodieClusteringPlan.newBuilder()
              .setInputGroups(Collections.emptyList())
              .setExtraMetadata(Collections.emptyMap())
              .setVersion(1)
              .build())
          .build();
      timeline.saveToPendingClusterCommit(requestedInstant, metadata);
    } else {
      timeline.createNewInstant(requestedInstant);
    }
    timeline.transitionClusterRequestedToInflight(requestedInstant, Option.empty());
    metaClient.reloadActiveTimeline();
  }

  private String createOldInstantTime() {
    Date oldDate = new Date(System.currentTimeMillis() - 2 * 60 * 60 * 1000);
    return TimelineUtils.formatDate(oldDate);
  }

  private HoodieWriteConfig buildConfigWithClusteringExpiration(long expirationMins) {
    Properties props = new Properties();
    props.setProperty(HoodieClusteringConfig.ENABLE_EXPIRATIONS.key(), "true");
    props.setProperty(HoodieClusteringConfig.EXPIRATION_THRESHOLD_MINS.key(), String.valueOf(expirationMins));
    return HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withProperties(props)
        .build();
  }

  private HoodieWriteConfig buildConfigWithClusteringExpirationAndLazy(long expirationMins) {
    Properties props = new Properties();
    props.setProperty(HoodieClusteringConfig.ENABLE_EXPIRATIONS.key(), "true");
    props.setProperty(HoodieClusteringConfig.EXPIRATION_THRESHOLD_MINS.key(), String.valueOf(expirationMins));
    return HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withProperties(props)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .build();
  }

  private TestTableServiceClient createSimpleTestClient(HoodieWriteConfig writeConfig) {
    return new TestTableServiceClient(
        writeConfig,
        Collections.emptyIterator(),
        Option.empty(),
        Collections.emptyMap(),
        Collections.emptyIterator());
  }

  // --- End clustering expiration tests ---

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void preCommitBuildsTableOnlyToResolveConflictsOrMergeRollingMetadata(boolean executeConflictResolution) throws IOException {
    initMetaClient();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder().withPath(basePath).build();
    HoodieTable<String, String, String, String> table = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    Iterator<HoodieTable<String, String, String, String>> tables = Collections.singletonList(table).iterator();
    TestTableServiceClient tableServiceClient = new TestTableServiceClient(writeConfig, tables, Option.empty(),
        Collections.emptyMap(), Collections.emptyIterator());

    tableServiceClient.preCommit(new HoodieCommitMetadata(), executeConflictResolution);

    // Without conflict resolution and rolling metadata keys, committing a table service builds no table in the transaction.
    assertEquals(!executeConflictResolution, tables.hasNext());
  }

  private static class TestTableServiceClient extends BaseHoodieTableServiceClient<String, String, String> {
    private final Iterator<HoodieTable<String, String, String, String>> tables;
    // specify the expected rollback map
    private final Map<String, Option<HoodiePendingRollbackInfo>> expectedRollbackInfo;
    private final Iterator<String> instantTimes;

    public TestTableServiceClient(HoodieWriteConfig writeConfig, Iterator<HoodieTable<String, String, String, String>> tables,
                                  Option<EmbeddedTimelineService> timelineService, Map<String, Option<HoodiePendingRollbackInfo>> expectedRollbackInfo,
                                  Iterator<String> instantTimes) {
      super(new HoodieLocalEngineContext(getDefaultStorageConf()), writeConfig, timelineService);
      this.tables = tables;
      this.expectedRollbackInfo = expectedRollbackInfo;
      this.instantTimes = instantTimes;
    }

    @Override
    public String createNewInstantTime(boolean shouldLock) {
      return instantTimes.next();
    }

    @Override
    protected TableWriteStats triggerWritesAndFetchWriteStats(HoodieWriteMetadata<String> writeMetadata) {
      return null;
    }

    @Override
    protected HoodieWriteMetadata<String> convertToOutputMetadata(HoodieWriteMetadata<String> writeMetadata) {
      return null;
    }

    @Override
    protected HoodieTable<?, String, ?, String> createTable(HoodieWriteConfig config, StorageConfiguration<?> storageConf, boolean skipValidation) {
      return tables.next();
    }

    @Override
    protected void rollbackFailedWrites(Map<String, Option<HoodiePendingRollbackInfo>> instantsToRollback) {
      assertEquals(expectedRollbackInfo, instantsToRollback);
    }
  }
}
