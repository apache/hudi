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

package org.apache.hudi.client;

import org.apache.hudi.avro.model.HoodieClusteringGroup;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.avro.model.HoodieClusteringStrategy;
import org.apache.hudi.avro.model.HoodieRequestedReplaceMetadata;
import org.apache.hudi.avro.model.HoodieSliceInfo;
import org.apache.hudi.client.heartbeat.HoodieHeartbeatClient;
import org.apache.hudi.client.transaction.lock.InProcessLockProvider;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.model.TableServiceType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.testutils.HoodieFlinkClientTestHarness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class TestFlinkWriteClient extends HoodieFlinkClientTestHarness {

  @BeforeEach
  void setup() throws IOException {
    initPath();
    initFileSystem();
    initMetaClient();
  }

  @AfterEach
  void teardown() throws IOException {
    cleanupResources();
  }

  @Test
  void testTablePropertyValidationRunsOnlyInPreTxn() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEngineType(EngineType.FLINK)
        .withMetaFieldsMode(MetaFieldsMode.NONE)
        .withEmbeddedTimelineServerEnabled(false)
        .build();
    writeClient = new HoodieFlinkWriteClient(context, writeConfig);

    // Per-bucket table initialization defers validation to the coordinator.
    writeClient.initTable(WriteOperationType.UPSERT, Option.empty());
    HoodieException exception = assertThrows(HoodieException.class,
        () -> writeClient.preTxn(WriteOperationType.UPSERT, metaClient));
    assertTrue(exception.getMessage().contains(HoodieTableConfig.META_FIELDS_MODE.key()));
  }

  @Test
  void testPreTxnSkipsSchemaValidationForMetadataTableDeletePrepped() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEngineType(EngineType.FLINK)
        .withEmbeddedTimelineServerEnabled(false)
        .build();
    writeClient = spy(new HoodieFlinkWriteClient(context, writeConfig));
    HoodieTableMetaClient metadataMetaClient = spy(metaClient);
    doReturn(true).when(metadataMetaClient).isMetadataTable();
    writeClient.preTxn(WriteOperationType.DELETE_PREPPED, metadataMetaClient);

    verify(writeClient, never()).createTable(writeConfig, metadataMetaClient);
  }

  @ParameterizedTest
  @EnumSource(value = WriteOperationType.class, names = {"UPSERT_PREPPED", "BULK_INSERT_PREPPED"})
  void testPreppedSchemaValidationRunsOnlyInPreTxn(WriteOperationType operationType) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEngineType(EngineType.FLINK)
        .withEmbeddedTimelineServerEnabled(false)
        .build();
    writeClient = spy(new HoodieFlinkWriteClient(context, writeConfig));
    HoodieTable table = spy(writeClient.getHoodieTable(false));
    doReturn(table).when(writeClient).createTable(eq(writeConfig), any(HoodieTableMetaClient.class));

    writeClient.preTxn(operationType, metaClient);
    verify(writeClient).validateAgainstTableProperties(metaClient, writeConfig, operationType);
    verify(table).validateSchema(operationType);

    clearInvocations(table, writeClient);
    if (operationType == WriteOperationType.UPSERT_PREPPED) {
      writeClient.upsertPreppedRecords(Collections.emptyList(), "001");
    } else {
      writeClient.bulkInsertPreppedRecords(Collections.emptyList(), "001", Option.empty());
    }
    verify(table, never()).validateSchema(any());
    verify(writeClient, never()).validateAgainstTableProperties(any(), any(), any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testWriteClientAndTableServiceClientWithTimelineServer(
      boolean enableEmbeddedTimelineServer) throws IOException {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEmbeddedTimelineServerEnabled(enableEmbeddedTimelineServer)
        .build();

    HoodieFlinkWriteClient writeClient = new HoodieFlinkWriteClient(context, writeConfig);
    // Only one timeline server should be instantiated, and the same timeline server
    // should be used by both the write client and the table service client.
    assertEquals(
        writeClient.getTimelineServer(),
        writeClient.getTableServiceClient().getTimelineServer());
    if (!enableEmbeddedTimelineServer) {
      assertFalse(writeClient.getTimelineServer().isPresent());
    }

    writeClient.close();
  }

  @Test
  public void testReleaseAndPostCommitResourcesForLazyFailedWrites() throws IOException {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEngineType(EngineType.FLINK)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .build();

    AtomicBoolean failTableCreation = new AtomicBoolean(false);
    writeClient = new HoodieFlinkWriteClient(context, writeConfig) {
      @Override
      protected HoodieTable createTable(HoodieWriteConfig config) {
        if (failTableCreation.get()) {
          throw new HoodieException("Expected table creation failure");
        }
        return super.createTable(config);
      }
    };
    String instantTime = "20260709120000000";
    writeClient.restartHeartbeat(instantTime);

    assertTrue(HoodieHeartbeatClient.heartbeatExists(
        metaClient.getStorage(), metaClient.getBasePath().toString(), instantTime));

    writeClient.releaseResources(instantTime);
    assertTrue(HoodieHeartbeatClient.heartbeatExists(
        metaClient.getStorage(), metaClient.getBasePath().toString(), instantTime));

    writeClient.postCommit(instantTime);
    assertFalse(HoodieHeartbeatClient.heartbeatExists(
        metaClient.getStorage(), metaClient.getBasePath().toString(), instantTime));

    String failedPostCommitInstantTime = "20260709120000001";
    writeClient.restartHeartbeat(failedPostCommitInstantTime);
    failTableCreation.set(true);
    assertThrows(HoodieException.class, () -> writeClient.postCommit(failedPostCommitInstantTime));
    assertFalse(HoodieHeartbeatClient.heartbeatExists(
        metaClient.getStorage(), metaClient.getBasePath().toString(), failedPostCommitInstantTime));
  }

  @Test
  public void testCleanResourcesCleansMetadataTableHeartbeatForStreamingMetadataWrites() throws IOException {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEngineType(EngineType.FLINK)
        .withIndexConfig(HoodieIndexConfig.newBuilder()
            .withIndexType(HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX)
            .build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .enable(true)
            .withStreamingWriteEnabled(true)
            .withEnableGlobalRecordLevelIndex(true)
            .build())
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .build())
        .build();

    writeClient = new HoodieFlinkWriteClient(context, writeConfig, true);
    String instantTime = "20260709120000000";
    writeClient.restartHeartbeat(instantTime);

    String metadataTableBasePath = metaClient.getBasePath()
        + "/" + HoodieTableMetaClient.METADATA_TABLE_FOLDER_PATH;
    assertTrue(HoodieHeartbeatClient.heartbeatExists(
        metaClient.getStorage(), metadataTableBasePath, instantTime));

    writeClient.cleanResources(instantTime);
    assertFalse(HoodieHeartbeatClient.heartbeatExists(
        metaClient.getStorage(), metaClient.getBasePath().toString(), instantTime));
    assertFalse(HoodieHeartbeatClient.heartbeatExists(
        metaClient.getStorage(), metadataTableBasePath, instantTime));
  }

  @Test
  void testUnsupportedWriteEntryPointsAndInvalidTableServiceFailFast() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEngineType(EngineType.FLINK)
        .withEmbeddedTimelineServerEnabled(false)
        .build();
    writeClient = new HoodieFlinkWriteClient(context, writeConfig);

    assertThrows(HoodieNotSupportedException.class, () -> writeClient.bootstrap(Option.empty()));
    assertThrows(HoodieNotSupportedException.class,
        () -> writeClient.insertPreppedRecords(Collections.emptyList(), "001"));
    assertThrows(HoodieNotSupportedException.class,
        () -> writeClient.bulkInsert(Collections.emptyList(), "001"));
    assertThrows(HoodieNotSupportedException.class,
        () -> writeClient.bulkInsert(Collections.emptyList(), "001", Option.empty()));
    assertThrows(HoodieNotSupportedException.class,
        () -> writeClient.cluster("001", false));
    assertThrows(HoodieException.class,
        () -> writeClient.delete(Collections.singletonList(new HoodieKey("id", "partition")), "001"));
    assertThrows(HoodieException.class,
        () -> writeClient.deletePrepped(Collections.emptyList(), "001"));
    assertThrows(IllegalArgumentException.class,
        () -> writeClient.completeTableService(TableServiceType.CLEAN, null, null, "001"));
    assertFalse(writeClient.loadActiveTimelineOnTableInit());
    writeClient.waitForCleaningFinish();
    writeClient.cleanHandles();
    assertNotNull(writeClient.getHoodieTable(false));
  }

  /**
   * An update that is committed while clustering is running must not be hidden by it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testClusteringThatMissedAnUpdateIsNotCommitted(boolean check) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath())
        .withEngineType(EngineType.FLINK)
        .withEmbeddedTimelineServerEnabled(false)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .withClusteringConfig(HoodieClusteringConfig.newBuilder().withClusteringCommitCheck(check).build())
        .build();
    writeClient = new HoodieFlinkWriteClient(context, writeConfig);
    String clusteringInstant = metaClient.createNewInstantTime(false);
    HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.CLUSTERING_ACTION, clusteringInstant);
    HoodieSliceInfo slice = HoodieSliceInfo.newBuilder().setPartitionPath("p").setFileId("f1")
        .setDataFilePath(metaClient.getBasePath() + "/p/f1_1-0-1_001.parquet").setDeltaFilePaths(Collections.emptyList()).build();
    HoodieClusteringPlan plan = HoodieClusteringPlan.newBuilder()
        .setInputGroups(Collections.singletonList(HoodieClusteringGroup.newBuilder().setSlices(Collections.singletonList(slice))
            .setNumOutputFileGroups(1).setExtraMetadata(Collections.emptyMap()).build()))
        .setStrategy(HoodieClusteringStrategy.newBuilder().build()).setExtraMetadata(Collections.emptyMap()).setVersion(1).build();
    metaClient.getActiveTimeline().saveToPendingClusterCommit(requested, HoodieRequestedReplaceMetadata.newBuilder()
        .setOperationType(WriteOperationType.CLUSTER.name()).setExtraMetadata(Collections.emptyMap()).setClusteringPlan(plan).build());
    metaClient.getActiveTimeline().transitionClusterRequestedToInflight(requested, Option.empty());

    String updateInstant = metaClient.createNewInstantTime(false);
    HoodieInstant update = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.COMMIT_ACTION, updateInstant);
    metaClient.reloadActiveTimeline().createNewInstant(update);
    metaClient.getActiveTimeline().transitionRequestedToInflight(update, Option.empty());
    HoodieCommitMetadata updateMetadata = new HoodieCommitMetadata();
    updateMetadata.addWriteStat("p", writeStat("f1", "p/f1_1-0-1_" + updateInstant + ".parquet"));
    metaClient.getActiveTimeline().saveAsComplete(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, updateInstant), Option.of(updateMetadata));

    HoodieReplaceCommitMetadata clusteringMetadata = new HoodieReplaceCommitMetadata();
    clusteringMetadata.setOperationType(WriteOperationType.CLUSTER);
    clusteringMetadata.addWriteStat("p", writeStat("f2", "p/f2_1-0-1_" + clusteringInstant + ".parquet"));
    clusteringMetadata.setPartitionToReplaceFileIds(Collections.singletonMap("p", Collections.singletonList("f1")));
    Executable commit = () -> writeClient.completeTableService(TableServiceType.CLUSTER, clusteringMetadata, writeClient.getHoodieTable(), clusteringInstant);
    if (check) {
      assertThrows(HoodieWriteConflictException.class, commit);
    } else {
      assertDoesNotThrow(commit);
    }
    metaClient.reloadActiveTimeline();
    assertEquals(check ? 0 : 1, metaClient.getActiveTimeline().getCompletedReplaceTimeline().countInstants());
    // The plan is removed, so that it is not run again
    assertEquals(0, metaClient.getActiveTimeline().filterPendingReplaceOrClusteringTimeline().countInstants());
  }

  private static HoodieWriteStat writeStat(String fileId, String path) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setPartitionPath("p");
    stat.setFileId(fileId);
    stat.setPath(path);
    return stat;
  }
}
