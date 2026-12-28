/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.table.action.index;

import org.apache.hudi.avro.model.HoodieIndexCommitMetadata;
import org.apache.hudi.avro.model.HoodieIndexPartitionInfo;
import org.apache.hudi.avro.model.HoodieIndexPlan;
import org.apache.hudi.avro.model.HoodieRestoreMetadata;
import org.apache.hudi.client.heartbeat.HoodieHeartbeatClient;
import org.apache.hudi.client.transaction.TransactionManager;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieArchivedTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.transaction.lock.InProcessLockProvider;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieIndexException;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.HoodieTableMetadataWriter;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.common.testutils.HoodieTestUtils.getDefaultStorageConf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestIndexActionExecutors {

  private HoodieEngineContext context;
  private HoodieTable table;
  private HoodieTableMetaClient metaClient;
  private HoodieTableConfig tableConfig;
  private HoodieActiveTimeline activeTimeline;
  private HoodieStorage storage;

  @BeforeEach
  void setUp() {
    context = mock(HoodieEngineContext.class);
    table = mock(HoodieTable.class);
    metaClient = mock(HoodieTableMetaClient.class);
    tableConfig = mock(HoodieTableConfig.class);
    activeTimeline = mock(HoodieActiveTimeline.class);
    storage = mock(HoodieStorage.class);
    when(table.getMetaClient()).thenReturn(metaClient);
    when(table.getActiveTimeline()).thenReturn(activeTimeline);
    when(table.getInstantGenerator()).thenReturn(INSTANT_GENERATOR);
    when(table.getStorage()).thenReturn(storage);
    doReturn(getDefaultStorageConf()).when(storage).getConf();
    doReturn(getDefaultStorageConf()).when(context).getStorageConf();
    when(metaClient.getTableConfig()).thenReturn(tableConfig);
    when(metaClient.getInstantGenerator()).thenReturn(INSTANT_GENERATOR);
    when(metaClient.getActiveTimeline()).thenReturn(activeTimeline);
    when(metaClient.reloadActiveTimeline()).thenReturn(activeTimeline);
    HoodieTimeline emptyRestoreTimeline = restoreTimeline();
    when(activeTimeline.getRestoreTimeline()).thenReturn(emptyRestoreTimeline);
    when(tableConfig.getMetadataPartitions()).thenReturn(Collections.emptySet());
    when(tableConfig.getMetadataPartitionsInflight()).thenReturn(Collections.emptySet());
  }

  @Test
  void testScheduleRejectsPendingRestore() {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant pendingRestore = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.INFLIGHT, HoodieTimeline.RESTORE_ACTION, "001");
    HoodieTimeline pendingRestoreTimeline = restoreTimeline(pendingRestore);
    when(activeTimeline.getRestoreTimeline()).thenReturn(pendingRestoreTimeline);
    ScheduleIndexActionExecutor executor = new ScheduleIndexActionExecutor(
        context, config, table, "002", Collections.singletonList(MetadataPartitionType.COLUMN_STATS), Collections.emptyList());

    assertThrows(HoodieIndexException.class, executor::execute);
    verify(activeTimeline, never()).saveToPendingIndexAction(any(HoodieInstant.class), any(HoodieIndexPlan.class));
  }

  @Test
  void testScheduleRejectsSingleWriterConfiguration() {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withPath("/table").build();
    ScheduleIndexActionExecutor executor = new ScheduleIndexActionExecutor(
        context, config, table, "002", Collections.singletonList(MetadataPartitionType.COLUMN_STATS), Collections.emptyList());

    HoodieIndexException exception = assertThrows(HoodieIndexException.class, executor::execute);
    assertTrue(exception.getMessage().contains(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key()));
  }

  @Test
  void testScheduleCreatesPlanAndIsIdempotent() {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant completed = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "001");
    HoodieTimeline completedTimeline = mock(HoodieTimeline.class);
    when(activeTimeline.getContiguousCompletedWriteTimeline()).thenReturn(completedTimeline);
    when(completedTimeline.lastInstant()).thenReturn(Option.of(completed));
    ScheduleIndexActionExecutor executor = new ScheduleIndexActionExecutor(
        context, config, table, "002", Collections.singletonList(MetadataPartitionType.COLUMN_STATS), Collections.emptyList());

    Option<HoodieIndexPlan> plan = executor.execute();

    assertTrue(plan.isPresent());
    assertEquals(1, plan.get().getIndexPartitionInfos().size());
    assertEquals(MetadataPartitionType.COLUMN_STATS.getPartitionPath(),
        plan.get().getIndexPartitionInfos().get(0).getMetadataPartitionPath());
    assertEquals("001", plan.get().getIndexPartitionInfos().get(0).getIndexUptoInstant());
    verify(activeTimeline).saveToPendingIndexAction(any(HoodieInstant.class), any(HoodieIndexPlan.class));

    when(tableConfig.getMetadataPartitions()).thenReturn(Set.of(MetadataPartitionType.COLUMN_STATS.getPartitionPath()));
    assertFalse(executor.execute().isPresent());
  }

  @Test
  void testScheduleAbortsWhenPendingPlanCannotBeSaved() {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant completed = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "001");
    HoodieTimeline completedTimeline = mock(HoodieTimeline.class);
    when(activeTimeline.getContiguousCompletedWriteTimeline()).thenReturn(completedTimeline);
    when(completedTimeline.lastInstant()).thenReturn(Option.of(completed));
    doThrow(new HoodieIOException("write failed"))
        .when(activeTimeline).saveToPendingIndexAction(any(HoodieInstant.class), any(HoodieIndexPlan.class));

    try (MockedStatic<HoodieTableMetadataUtil> metadataUtil = mockStatic(HoodieTableMetadataUtil.class)) {
      metadataUtil.when(() -> HoodieTableMetadataUtil.getInflightAndCompletedMetadataPartitions(tableConfig))
          .thenReturn(Collections.emptySet());
      metadataUtil.when(() -> HoodieTableMetadataUtil.metadataPartitionExists(
          metaClient.getBasePath(), context, MetadataPartitionType.COLUMN_STATS.getPartitionPath())).thenReturn(false);

      Option<HoodieIndexPlan> result = new ScheduleIndexActionExecutor(
          context, config, table, "002", Collections.singletonList(MetadataPartitionType.COLUMN_STATS), Collections.emptyList()).execute();

      assertFalse(result.isPresent());
      verify(activeTimeline).deleteInstantFileIfExists(INSTANT_GENERATOR.getIndexRequestedInstant("002"));
    }
  }

  @Test
  void testRunRejectsInvalidConfigurationAndMissingInstant() {
    RunIndexActionExecutor invalidExecutor = new RunIndexActionExecutor(
        context, HoodieWriteConfig.newBuilder().withPath("/table").build(), table, "002");
    assertThrows(HoodieIndexException.class, invalidExecutor::execute);

    HoodieWriteConfig config = multiWriterConfig();
    when(activeTimeline.filterPendingIndexTimeline()).thenReturn(activeTimeline);
    when(activeTimeline.filter(any())).thenReturn(activeTimeline);
    when(activeTimeline.lastInstant()).thenReturn(Option.empty());
    assertThrows(HoodieIndexException.class,
        () -> new RunIndexActionExecutor(context, config, table, "002").execute());
  }

  @Test
  void testRunRejectsUnreadableAndEmptyPlans() throws IOException {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    doThrow(new IOException("read failed")).when(activeTimeline).readIndexPlan(requested);
    assertThrows(HoodieIndexException.class,
        () -> new RunIndexActionExecutor(context, config, table, "002").execute());

    doReturn(new HoodieIndexPlan(1, Collections.emptyList())).when(activeTimeline).readIndexPlan(requested);
    assertThrows(HoodieIndexException.class,
        () -> new RunIndexActionExecutor(context, config, table, "002").execute());
  }

  @Test
  void testRunRejectsPartitionThatAlreadyExists() throws IOException {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(
        1, MetadataPartitionType.COLUMN_STATS.getPartitionPath(), "001", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    when(tableConfig.getMetadataPartitions()).thenReturn(Set.of(MetadataPartitionType.COLUMN_STATS.getPartitionPath()));

    assertThrows(HoodieIndexException.class,
        () -> new RunIndexActionExecutor(context, config, table, "002").execute());
  }

  @Test
  void testRunInitializesFilesPartitionAndCompletesIndexInstant() throws Exception {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(
        1, MetadataPartitionType.FILES.getPartitionPath(), "001", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    HoodieTableMetadataWriter writer = mock(HoodieTableMetadataWriter.class);
    when(table.getIndexingMetadataWriter("002")).thenReturn(Option.of(writer));

    Option<HoodieIndexCommitMetadata> result;
    try (MockedConstruction<TransactionManager> ignored = mockConstruction(TransactionManager.class)) {
      result = new RunIndexActionExecutor(context, config, table, "002").execute();
    }

    assertTrue(result.isPresent());
    List<HoodieIndexPartitionInfo> completedPartitions = result.get().getIndexPartitionInfos();
    assertEquals(1, completedPartitions.size());
    assertEquals("001", completedPartitions.get(0).getIndexUptoInstant());
    verify(activeTimeline).transitionIndexRequestedToInflight(requested);
    verify(tableConfig).setMetadataPartitionState(metaClient, MetadataPartitionType.FILES.getPartitionPath(), true);
    verify(activeTimeline).saveAsComplete(any(Boolean.class), any(HoodieInstant.class), any(Option.class));
    verify(writer).close();
  }

  @Test
  void testRunBuildsPartitionAndCatchesUpConcurrentCommits() throws Exception {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(
        1, MetadataPartitionType.COLUMN_STATS.getPartitionPath(), "001", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    HoodieTableMetadataWriter writer = mock(HoodieTableMetadataWriter.class);
    when(table.getIndexingMetadataWriter("002")).thenReturn(Option.of(writer));
    when(table.getConfig()).thenReturn(config);
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/table"));

    HoodieTimeline emptyTimeline = mock(HoodieTimeline.class);
    when(emptyTimeline.filterInflightsAndRequested()).thenReturn(emptyTimeline);
    when(emptyTimeline.findInstantsBefore("001")).thenReturn(emptyTimeline);
    when(emptyTimeline.firstInstant()).thenReturn(Option.empty());
    when(emptyTimeline.filterCompletedInstants()).thenReturn(emptyTimeline);
    when(emptyTimeline.getInstantsAsStream()).thenAnswer(ignored -> java.util.stream.Stream.empty());
    when(activeTimeline.getTimelineOfActions(any())).thenReturn(emptyTimeline);
    HoodieInstant completedCommit = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "002");
    HoodieTimeline catchupTimeline = mock(HoodieTimeline.class);
    when(catchupTimeline.getInstantsAsStream()).thenAnswer(ignored -> java.util.stream.Stream.of(completedCommit));
    when(activeTimeline.findInstantsAfter("001")).thenReturn(catchupTimeline);
    HoodieArchivedTimeline archivedTimeline = mock(HoodieArchivedTimeline.class);
    when(archivedTimeline.getInstantsAsStream()).thenAnswer(ignored -> java.util.stream.Stream.empty());
    when(metaClient.getArchivedTimeline()).thenReturn(archivedTimeline);
    HoodieCommitMetadata commitMetadata = mock(HoodieCommitMetadata.class);
    when(activeTimeline.readCommitMetadata(completedCommit)).thenReturn(commitMetadata);

    HoodieTableMetaClient metadataMetaClient = mock(HoodieTableMetaClient.class);
    HoodieArchivedTimeline metadataArchivedTimeline = mock(HoodieArchivedTimeline.class);
    when(metadataArchivedTimeline.filterCompletedInstants()).thenReturn(metadataArchivedTimeline);
    when(metadataArchivedTimeline.findInstantsAfter("001")).thenReturn(metadataArchivedTimeline);
    when(metadataArchivedTimeline.getInstantsAsStream()).thenAnswer(ignored -> java.util.stream.Stream.empty());
    when(metadataMetaClient.getArchivedTimeline()).thenReturn(metadataArchivedTimeline);
    HoodieActiveTimeline metadataActiveTimeline = mock(HoodieActiveTimeline.class);
    when(metadataActiveTimeline.filterCompletedInstants()).thenReturn(metadataActiveTimeline);
    when(metadataActiveTimeline.findInstantsAfter("001")).thenReturn(metadataActiveTimeline);
    when(metadataActiveTimeline.getInstantsAsStream()).thenAnswer(ignored -> java.util.stream.Stream.empty());
    when(metadataActiveTimeline.filter(any())).thenReturn(metadataActiveTimeline);
    when(metadataActiveTimeline.firstInstant()).thenReturn(Option.empty());
    when(metadataMetaClient.reloadActiveTimeline()).thenReturn(metadataActiveTimeline);
    HoodieTableMetaClient.Builder builder = mock(HoodieTableMetaClient.Builder.class, Mockito.RETURNS_SELF);
    when(builder.build()).thenReturn(metadataMetaClient);

    Option<HoodieIndexCommitMetadata> result;
    try (MockedStatic<HoodieTableMetaClient> metaClientStatic = mockStatic(HoodieTableMetaClient.class);
         MockedConstruction<TransactionManager> ignoredTxn = mockConstruction(TransactionManager.class);
         MockedConstruction<HoodieHeartbeatClient> ignoredHeartbeat = mockConstruction(HoodieHeartbeatClient.class)) {
      metaClientStatic.when(HoodieTableMetaClient::builder).thenReturn(builder);

      result = new RunIndexActionExecutor(context, config, table, "002").execute();
    }

    assertTrue(result.isPresent());
    assertEquals("002", result.get().getIndexPartitionInfos().get(0).getIndexUptoInstant());
    verify(writer).buildMetadataPartitions(context, Collections.singletonList(info), "002");
    verify(writer).update(commitMetadata, "002");
    verify(writer).close();
  }

  @Test
  void testRunAbortsAndCleansPartialIndexOnTimelineFailure() throws Exception {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    String partition = MetadataPartitionType.FILES.getPartitionPath();
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(1, partition, "001", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    HoodieTableMetadataWriter writer = mock(HoodieTableMetadataWriter.class);
    when(table.getIndexingMetadataWriter("002")).thenReturn(Option.of(writer));
    doAnswer(ignored -> {
      throw new IOException("timeline failure");
    })
        .when(activeTimeline).saveAsComplete(any(Boolean.class), any(HoodieInstant.class), any(Option.class));
    when(tableConfig.getMetadataPartitionsInflight()).thenReturn(new HashSet<>(Collections.singleton(partition)));
    when(tableConfig.getMetadataPartitions()).thenReturn(new HashSet<>(Collections.singleton(partition)));
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/table"));

    try (MockedStatic<HoodieTableConfig> tableConfigStatic = mockStatic(HoodieTableConfig.class);
         MockedStatic<HoodieTableMetadataUtil> metadataUtil = mockStatic(HoodieTableMetadataUtil.class);
         MockedConstruction<TransactionManager> ignored = mockConstruction(TransactionManager.class)) {
      metadataUtil.when(() -> HoodieTableMetadataUtil.metadataPartitionExists(
          metaClient.getBasePath(), context, partition)).thenReturn(true);

      assertThrows(HoodieIndexException.class,
          () -> new RunIndexActionExecutor(context, config, table, "002").execute());

      metadataUtil.verify(() -> HoodieTableMetadataUtil.deleteMetadataPartition(metaClient.getBasePath(), context, partition));
      tableConfigStatic.verify(() -> HoodieTableConfig.update(storage, metaClient.getMetaPath(), tableConfig.getProps()));
    }
    verify(writer).close();
    verify(activeTimeline).deleteInstantFileIfExists(INSTANT_GENERATOR.getIndexInflightInstant("002"));
  }

  @Test
  void testRunRejectsPendingRestoreBeforeBuilding() throws IOException {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(
        1, MetadataPartitionType.COLUMN_STATS.getPartitionPath(), "001", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    HoodieInstant pendingRestore = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.INFLIGHT, HoodieTimeline.RESTORE_ACTION, "002");
    HoodieTimeline pendingRestoreTimeline = restoreTimeline(pendingRestore);
    when(activeTimeline.getRestoreTimeline()).thenReturn(pendingRestoreTimeline);

    assertThrows(HoodieIndexException.class,
        () -> new RunIndexActionExecutor(context, config, table, "002").execute());
    verify(activeTimeline, never()).transitionIndexRequestedToInflight(requested);
    verify(table, never()).getIndexingMetadataWriter(any());
  }

  @Test
  void testRunSkipsRestoreCompletedBeforeBuildEvenWithEarlierPendingClean() throws Exception {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = INSTANT_GENERATOR.getIndexRequestedInstant("005");
    when(activeTimeline.filterPendingIndexTimeline()).thenReturn(activeTimeline);
    when(activeTimeline.filter(any())).thenReturn(activeTimeline);
    when(activeTimeline.lastInstant()).thenReturn(Option.of(requested));
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(
        1, MetadataPartitionType.COLUMN_STATS.getPartitionPath(), "004", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    HoodieTableMetadataWriter writer = mock(HoodieTableMetadataWriter.class);
    when(table.getIndexingMetadataWriter("005")).thenReturn(Option.of(writer));
    when(table.getConfig()).thenReturn(config);
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/table"));

    HoodieInstant pendingClean = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.INFLIGHT, HoodieTimeline.CLEAN_ACTION, "001");
    HoodieInstant archivedCompletedRestore = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.RESTORE_ACTION, "002");
    HoodieInstant completedRestore = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.RESTORE_ACTION, "003");
    HoodieInstant commitAfterRestore = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "004");
    HoodieTimeline completedRestoreTimeline = restoreTimeline(completedRestore);
    when(activeTimeline.getRestoreTimeline()).thenReturn(completedRestoreTimeline);

    HoodieTimeline pendingActionTimeline = mock(HoodieTimeline.class);
    when(pendingActionTimeline.filterInflightsAndRequested()).thenReturn(pendingActionTimeline);
    when(pendingActionTimeline.findInstantsBefore("004")).thenReturn(pendingActionTimeline);
    when(pendingActionTimeline.firstInstant()).thenReturn(Option.of(pendingClean));
    when(activeTimeline.getTimelineOfActions(any())).thenReturn(pendingActionTimeline);

    HoodieTimeline catchupTimeline = mock(HoodieTimeline.class);
    when(catchupTimeline.getInstantsAsStream())
        .thenAnswer(ignored -> Stream.of(completedRestore, commitAfterRestore));
    when(activeTimeline.findInstantsAfter("001")).thenReturn(catchupTimeline);
    HoodieArchivedTimeline archivedTimeline = mock(HoodieArchivedTimeline.class);
    when(archivedTimeline.getInstantsAsStream()).thenAnswer(ignored -> Stream.of(archivedCompletedRestore));
    when(metaClient.getArchivedTimeline()).thenReturn(archivedTimeline);
    HoodieCommitMetadata commitMetadata = mock(HoodieCommitMetadata.class);
    when(activeTimeline.readCommitMetadata(commitAfterRestore)).thenReturn(commitMetadata);

    HoodieTableMetaClient metadataMetaClient = stubEmptyMetadataMetaClient("004");
    HoodieTableMetaClient.Builder builder = mock(HoodieTableMetaClient.Builder.class, Mockito.RETURNS_SELF);
    when(builder.build()).thenReturn(metadataMetaClient);

    Option<HoodieIndexCommitMetadata> result;
    try (MockedStatic<HoodieTableMetaClient> metaClientStatic = mockStatic(HoodieTableMetaClient.class);
         MockedConstruction<TransactionManager> ignoredTxn = mockConstruction(TransactionManager.class);
         MockedConstruction<HoodieHeartbeatClient> ignoredHeartbeat = mockConstruction(HoodieHeartbeatClient.class)) {
      metaClientStatic.when(HoodieTableMetaClient::builder).thenReturn(builder);

      result = new RunIndexActionExecutor(context, config, table, "005").execute();
    }

    assertTrue(result.isPresent());
    assertEquals("004", result.get().getIndexPartitionInfos().get(0).getIndexUptoInstant());
    verify(writer).buildMetadataPartitions(context, Collections.singletonList(info), "005");
    verify(writer, never()).update(any(HoodieRestoreMetadata.class), any());
    verify(writer).update(commitMetadata, "004");
    verify(metaClient).reloadTableConfig();
    verify(writer).close();
  }

  @ParameterizedTest
  @EnumSource(value = HoodieInstant.State.class, names = {"INFLIGHT", "COMPLETED"})
  void testRunAbortsWhenRestoreOverlapsBuild(HoodieInstant.State restoreState) throws Exception {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    String partition = MetadataPartitionType.COLUMN_STATS.getPartitionPath();
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(1, partition, "001", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    HoodieTableMetadataWriter writer = mock(HoodieTableMetadataWriter.class);
    when(table.getIndexingMetadataWriter("002")).thenReturn(Option.of(writer));
    when(table.getConfig()).thenReturn(config);
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/table"));
    HoodieArchivedTimeline archivedTimeline = mock(HoodieArchivedTimeline.class);
    when(archivedTimeline.getInstantsAsStream()).thenAnswer(ignored -> Stream.empty());
    when(metaClient.getArchivedTimeline()).thenReturn(archivedTimeline);

    HoodieInstant overlappingRestore = INSTANT_GENERATOR.createNewInstant(
        restoreState, HoodieTimeline.RESTORE_ACTION, "003");
    HoodieTimeline emptyRestoreTimeline = restoreTimeline();
    HoodieTimeline overlappingRestoreTimeline = restoreTimeline(overlappingRestore);
    when(activeTimeline.getRestoreTimeline())
        .thenReturn(emptyRestoreTimeline)
        .thenReturn(overlappingRestoreTimeline);
    when(tableConfig.getMetadataPartitionsInflight()).thenReturn(new HashSet<>(Collections.singleton(partition)));
    when(tableConfig.getMetadataPartitions()).thenReturn(new HashSet<>(Collections.singleton(partition)));

    try (MockedStatic<HoodieTableConfig> tableConfigStatic = mockStatic(HoodieTableConfig.class);
         MockedStatic<HoodieTableMetadataUtil> metadataUtil = mockStatic(HoodieTableMetadataUtil.class);
         MockedConstruction<TransactionManager> ignoredTxn = mockConstruction(TransactionManager.class)) {
      metadataUtil.when(() -> HoodieTableMetadataUtil.getInflightAndCompletedMetadataPartitions(tableConfig))
          .thenReturn(Collections.emptySet());
      metadataUtil.when(() -> HoodieTableMetadataUtil.getInflightMetadataPartitions(tableConfig))
          .thenReturn(new HashSet<>(Collections.singleton(partition)));
      metadataUtil.when(() -> HoodieTableMetadataUtil.metadataPartitionExists(
          metaClient.getBasePath(), context, partition)).thenReturn(true);

      assertThrows(HoodieIndexException.class,
          () -> new RunIndexActionExecutor(context, config, table, "002").execute());

      metadataUtil.verify(() -> HoodieTableMetadataUtil.deleteMetadataPartition(metaClient.getBasePath(), context, partition));
      tableConfigStatic.verify(() -> HoodieTableConfig.update(storage, metaClient.getMetaPath(), tableConfig.getProps()));
    }

    verify(writer, never()).update(any(HoodieRestoreMetadata.class), any());
    verify(activeTimeline, never()).saveAsComplete(any(Boolean.class), any(HoodieInstant.class), any(Option.class));
    verify(activeTimeline).deleteInstantFileIfExists(INSTANT_GENERATOR.getIndexInflightInstant("002"));
    verify(activeTimeline).deleteInstantFileIfExists(INSTANT_GENERATOR.getIndexRequestedInstant("002"));
    verify(metaClient).reloadTableConfig();
    verify(writer).close();
  }

  @Test
  void testRunAbortsWhenRestoreOverlapsBeforeCommit() throws Exception {
    HoodieWriteConfig config = multiWriterConfig();
    HoodieInstant requested = requestedIndexInstant();
    stubRequestedIndexInstant(requested);
    String partition = MetadataPartitionType.COLUMN_STATS.getPartitionPath();
    HoodieIndexPartitionInfo info = new HoodieIndexPartitionInfo(1, partition, "001", Collections.emptyMap());
    when(activeTimeline.readIndexPlan(requested)).thenReturn(new HoodieIndexPlan(1, Collections.singletonList(info)));
    HoodieTableMetadataWriter writer = mock(HoodieTableMetadataWriter.class);
    when(table.getIndexingMetadataWriter("002")).thenReturn(Option.of(writer));
    when(table.getConfig()).thenReturn(config);
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/table"));

    HoodieTimeline emptyTimeline = mock(HoodieTimeline.class);
    when(emptyTimeline.filterInflightsAndRequested()).thenReturn(emptyTimeline);
    when(emptyTimeline.findInstantsBefore("001")).thenReturn(emptyTimeline);
    when(emptyTimeline.firstInstant()).thenReturn(Option.empty());
    when(emptyTimeline.getInstantsAsStream()).thenAnswer(ignored -> Stream.empty());
    when(activeTimeline.getTimelineOfActions(any())).thenReturn(emptyTimeline);
    when(activeTimeline.findInstantsAfter("001")).thenReturn(emptyTimeline);
    HoodieArchivedTimeline archivedTimeline = mock(HoodieArchivedTimeline.class);
    when(archivedTimeline.getInstantsAsStream()).thenAnswer(ignored -> Stream.empty());
    when(metaClient.getArchivedTimeline()).thenReturn(archivedTimeline);

    HoodieInstant overlappingRestore = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.RESTORE_ACTION, "003");
    HoodieTimeline emptyRestoreTimeline = restoreTimeline();
    HoodieTimeline overlappingRestoreTimeline = restoreTimeline(overlappingRestore);
    // 1st call: before build; 2nd call: before catch-up; 3rd call: inside updateTableConfigAndTimeline lock.
    when(activeTimeline.getRestoreTimeline())
        .thenReturn(emptyRestoreTimeline)
        .thenReturn(emptyRestoreTimeline)
        .thenReturn(overlappingRestoreTimeline);
    when(tableConfig.getMetadataPartitionsInflight()).thenReturn(new HashSet<>(Collections.singleton(partition)));
    when(tableConfig.getMetadataPartitions()).thenReturn(new HashSet<>(Collections.singleton(partition)));

    HoodieTableMetaClient metadataMetaClient = stubEmptyMetadataMetaClient("001");
    HoodieTableMetaClient.Builder builder = mock(HoodieTableMetaClient.Builder.class, Mockito.RETURNS_SELF);
    when(builder.build()).thenReturn(metadataMetaClient);

    try (MockedStatic<HoodieTableMetaClient> metaClientStatic = mockStatic(HoodieTableMetaClient.class);
         MockedStatic<HoodieTableConfig> tableConfigStatic = mockStatic(HoodieTableConfig.class);
         MockedStatic<HoodieTableMetadataUtil> metadataUtil = mockStatic(HoodieTableMetadataUtil.class);
         MockedConstruction<TransactionManager> ignoredTxn = mockConstruction(TransactionManager.class);
         MockedConstruction<HoodieHeartbeatClient> ignoredHeartbeat = mockConstruction(HoodieHeartbeatClient.class)) {
      metaClientStatic.when(HoodieTableMetaClient::builder).thenReturn(builder);
      metadataUtil.when(() -> HoodieTableMetadataUtil.getInflightAndCompletedMetadataPartitions(tableConfig))
          .thenReturn(Collections.emptySet());
      metadataUtil.when(() -> HoodieTableMetadataUtil.getInflightMetadataPartitions(tableConfig))
          .thenReturn(new HashSet<>(Collections.singleton(partition)));
      metadataUtil.when(() -> HoodieTableMetadataUtil.metadataPartitionExists(
          metaClient.getBasePath(), context, partition)).thenReturn(true);

      assertThrows(HoodieIndexException.class,
          () -> new RunIndexActionExecutor(context, config, table, "002").execute());

      metadataUtil.verify(() -> HoodieTableMetadataUtil.deleteMetadataPartition(metaClient.getBasePath(), context, partition));
      tableConfigStatic.verify(() -> HoodieTableConfig.update(storage, metaClient.getMetaPath(), tableConfig.getProps()));
    }

    verify(activeTimeline, never()).saveAsComplete(any(Boolean.class), any(HoodieInstant.class), any(Option.class));
    verify(activeTimeline).deleteInstantFileIfExists(INSTANT_GENERATOR.getIndexInflightInstant("002"));
    verify(activeTimeline).deleteInstantFileIfExists(INSTANT_GENERATOR.getIndexRequestedInstant("002"));
    verify(writer).close();
  }

  private HoodieTimeline restoreTimeline(HoodieInstant... restores) {
    List<HoodieInstant> restoreList = Arrays.asList(restores);
    HoodieTimeline timeline = mock(HoodieTimeline.class);
    HoodieTimeline pendingTimeline = mock(HoodieTimeline.class);
    HoodieTimeline completedTimeline = mock(HoodieTimeline.class);
    when(timeline.getInstantsAsStream()).thenAnswer(ignored -> restoreList.stream());
    when(timeline.filterInflightsAndRequested()).thenReturn(pendingTimeline);
    when(timeline.filterCompletedInstants()).thenReturn(completedTimeline);
    when(pendingTimeline.empty()).thenAnswer(ignored -> restoreList.stream().allMatch(HoodieInstant::isCompleted));
    when(pendingTimeline.getInstantsAsStream()).thenAnswer(ignored -> restoreList.stream().filter(i -> !i.isCompleted()));
    when(completedTimeline.getInstantsAsStream()).thenAnswer(ignored -> restoreList.stream().filter(HoodieInstant::isCompleted));
    return timeline;
  }

  private HoodieTableMetaClient stubEmptyMetadataMetaClient(String afterInstant) {
    HoodieTableMetaClient metadataMetaClient = mock(HoodieTableMetaClient.class);
    HoodieArchivedTimeline metadataArchivedTimeline = mock(HoodieArchivedTimeline.class);
    when(metadataArchivedTimeline.filterCompletedInstants()).thenReturn(metadataArchivedTimeline);
    when(metadataArchivedTimeline.findInstantsAfter(afterInstant)).thenReturn(metadataArchivedTimeline);
    when(metadataArchivedTimeline.getInstantsAsStream()).thenAnswer(ignored -> Stream.empty());
    when(metadataMetaClient.getArchivedTimeline()).thenReturn(metadataArchivedTimeline);
    HoodieActiveTimeline metadataActiveTimeline = mock(HoodieActiveTimeline.class);
    when(metadataActiveTimeline.filterCompletedInstants()).thenReturn(metadataActiveTimeline);
    when(metadataActiveTimeline.findInstantsAfter(afterInstant)).thenReturn(metadataActiveTimeline);
    when(metadataActiveTimeline.getInstantsAsStream()).thenAnswer(ignored -> Stream.empty());
    when(metadataActiveTimeline.filter(any())).thenReturn(metadataActiveTimeline);
    when(metadataActiveTimeline.firstInstant()).thenReturn(Option.empty());
    when(metadataMetaClient.reloadActiveTimeline()).thenReturn(metadataActiveTimeline);
    return metadataMetaClient;
  }

  private HoodieWriteConfig multiWriterConfig() {
    return HoodieWriteConfig.newBuilder()
        .withPath("/table")
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .build();
  }

  private HoodieInstant requestedIndexInstant() {
    return INSTANT_GENERATOR.getIndexRequestedInstant("002");
  }

  private void stubRequestedIndexInstant(HoodieInstant requested) {
    when(activeTimeline.filterPendingIndexTimeline()).thenReturn(activeTimeline);
    when(activeTimeline.filter(any())).thenReturn(activeTimeline);
    when(activeTimeline.lastInstant()).thenReturn(Option.of(requested));
  }
}
