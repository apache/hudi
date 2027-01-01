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

package org.apache.hudi.client.transaction;

import org.apache.hudi.client.WriteClientTestUtils;
import org.apache.hudi.client.heartbeat.HoodieHeartbeatClient;
import org.apache.hudi.common.config.LockConfiguration;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstant.State;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.transaction.lock.InProcessLockProvider;
import org.apache.hudi.exception.HoodieWriteConflictException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createCluster;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createClusterInflight;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createClusterRequested;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createCommit;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createCommitMetadata;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createCompaction;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createCompactionRequested;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createInflightCommit;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createReplace;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createRollbackInflight;
import static org.apache.hudi.client.transaction.TestConflictResolutionStrategyUtil.createRollbackRequested;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;

public class TestPreferWriterConflictResolutionStrategy extends HoodieCommonTestHarness {

  @BeforeEach
  public void init() throws IOException {
    initMetaClient();
  }

  @Test
  public void testConcurrentWritesWithInterleavingScheduledCompaction() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    // consider commits before this are all successful
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();
    // writer 1 starts
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);
    // compaction 1 gets scheduled
    String newInstantTime = WriteClientTestUtils.createNewInstantTime();
    createCompactionRequested(newInstantTime, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());
    // writer 1 does not have a conflict with scheduled compaction plan 1
    // Since, scheduled compaction plan is given lower priority compared ingestion commit.
    Assertions.assertEquals(0, candidateInstants.size());
  }

  @Test
  public void testConcurrentWritesWithInterleavingSuccessfulCompaction() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    // consider commits before this are all successful
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();
    // writer 1 starts
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);
    // compaction 1 gets scheduled and finishes
    String newInstantTime = WriteClientTestUtils.createNewInstantTime();
    createCompaction(newInstantTime, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    HoodieCommitMetadata currentMetadata = createCommitMetadata(currentWriterInstant);
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());
    // writer 1 conflicts with compaction 1
    Assertions.assertEquals(1, candidateInstants.size());
    Assertions.assertEquals(newInstantTime, candidateInstants.get(0).requestedTime());
    ConcurrentOperation thatCommitOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
    ConcurrentOperation thisCommitOperation = new ConcurrentOperation(currentInstant.get(), currentMetadata);
    Assertions.assertTrue(strategy.hasConflict(thisCommitOperation, thatCommitOperation));
    try {
      strategy.resolveConflict(null, thisCommitOperation, thatCommitOperation);
      Assertions.fail("Cannot reach here, should have thrown a conflict");
    } catch (HoodieWriteConflictException e) {
      // expected
    }
  }

  @Test
  public void testConcurrentWritesWithInterleavingCompaction() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    // consider commits before this are all successful
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();
    // writer 1 starts
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);
    // compaction 1 gets scheduled and finishes
    String newInstantTime = WriteClientTestUtils.createNewInstantTime();
    createCompactionRequested(newInstantTime, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMPACTION_ACTION, newInstantTime));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    // TODO Create method to create compactCommitMetadata
    //    HoodieCommitMetadata currentMetadata = createCommitMetadata(newInstantTime);
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());
    // writer 1 conflicts with compaction 1
    Assertions.assertEquals(1, candidateInstants.size());
    Assertions.assertEquals(currentWriterInstant, candidateInstants.get(0).requestedTime());
    // TODO: Once compactCommitMetadata is created use that to verify resolveConflict method.
  }

  /**
   * This method is verifying if a conflict exists for already commit compaction commit with current running ingestion commit.
   */
  @Test
  public void testConcurrentWriteAndCompactionScheduledEarlier() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    // consider commits before this are all successful
    // compaction 1 gets scheduled
    String newInstantTime = WriteClientTestUtils.createNewInstantTime();
    createCompaction(newInstantTime, metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();
    // writer 1 starts
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());
    // writer 1 should not conflict with an earlier scheduled compaction 1 with the same file ids
    Assertions.assertEquals(0, candidateInstants.size());
  }

  /**
   * This method confirms that ingestion commit when completing only looks at the completed commits.
   */
  @Test
  public void testConcurrentWritesWithInterleavingScheduledCluster() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    // consider commits before this are all successful
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();
    // writer 1 starts
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);
    // clustering 1 gets scheduled
    String newInstantTime = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(newInstantTime, metaClient);
    createClusterInflight(newInstantTime, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());
    // Since we give preference to ingestion over clustering, there won't be a conflict with replacecommit.
    Assertions.assertEquals(0, candidateInstants.size());
  }

  /**
   * This method confirms ingestion commit failing due to already present replacecommit.
   * Here the replacecommit is allowed to commit. Ideally replacecommit cannot be committed when there is an ingestion inflight.
   * The following case can occur, during transition phase of ingestion commit from Requested to Inflight,
   * during that time replacecommit can be completed.
   */
  @Test
  public void testConcurrentWritesWithInterleavingSuccessfulCluster() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    // consider commits before this are all successful
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();
    // writer 1 starts
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);
    // clustering writer starts and complete before ingestion commit.
    String replaceWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createCluster(replaceWriterInstant, WriteOperationType.CLUSTER, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    metaClient.reloadActiveTimeline();
    List<HoodieInstant> candidateInstants = strategy
        .getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant)
        .collect(Collectors.toList());
    Assertions.assertEquals(1, candidateInstants.size());
    Assertions.assertEquals(replaceWriterInstant, candidateInstants.get(0).requestedTime());
    HoodieCommitMetadata currentMetadata = createCommitMetadata(currentWriterInstant);
    ConcurrentOperation thatCommitOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
    ConcurrentOperation thisCommitOperation = new ConcurrentOperation(currentInstant.get(), currentMetadata);
    Assertions.assertTrue(strategy.hasConflict(thisCommitOperation, thatCommitOperation));
    try {
      strategy.resolveConflict(null, thisCommitOperation, thatCommitOperation);
      Assertions.fail("Cannot reach here, should have thrown a conflict");
    } catch (HoodieWriteConflictException e) {
      // expected
    }
  }

  @Test
  public void testConcurrentWritesWithInterleavingSuccessfulReplace() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    // consider commits before this are all successful
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();
    // writer 1 starts
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);
    // replace 1 gets scheduled and finished
    String newInstantTime = WriteClientTestUtils.createNewInstantTime();
    createReplace(newInstantTime, WriteOperationType.INSERT_OVERWRITE, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    HoodieCommitMetadata currentMetadata = createCommitMetadata(currentWriterInstant);
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());
    // writer 1 conflicts with replace 1
    Assertions.assertEquals(1, candidateInstants.size());
    ConcurrentOperation thatCommitOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
    ConcurrentOperation thisCommitOperation = new ConcurrentOperation(currentInstant.get(), currentMetadata);
    Assertions.assertTrue(strategy.hasConflict(thisCommitOperation, thatCommitOperation));
    try {
      strategy.resolveConflict(null, thisCommitOperation, thatCommitOperation);
      Assertions.fail("Cannot reach here, should have thrown a conflict");
    } catch (HoodieWriteConflictException e) {
      // expected
    }
  }

  /**
   * Confirms that when {@code hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution}
   * is enabled, clustering will detect a conflict with an ingestion .requested instant
   * that has an active heartbeat, via hasConflict/resolveConflict.
   */
  @Test
  public void testClusterConflictingWithIngestionRequestedInstantWithActiveHeartbeat() throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(true)
        .withHeartbeatIntervalInMs(60 * 1000)
        .withHeartbeatTolerableMisses(2)
        .build();

    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // clustering gets scheduled and goes inflight
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    // ingestion writer creates a .requested instant with active heartbeat
    String activeIngestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieTestTable.of(metaClient).addRequestedCommit(activeIngestionInstantTime);
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(),
        (long) (1000 * 60), 5);
    heartbeatClient.start(activeIngestionInstantTime);

    Option<HoodieInstant> currentInstant = Option.of(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();

    try {
      List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
          metaClient, currentInstant.get(), lastSuccessfulInstant, Option.of(writeConfig))
          .collect(Collectors.toList());
      // The .requested instant with active heartbeat should be returned as a candidate
      Assertions.assertEquals(1, candidateInstants.size());
      Assertions.assertEquals(activeIngestionInstantTime, candidateInstants.get(0).requestedTime());

      HoodieReplaceCommitMetadata clusteringMetadata = new HoodieReplaceCommitMetadata();
      clusteringMetadata.setOperationType(WriteOperationType.CLUSTER);
      ConcurrentOperation thisOperation = new ConcurrentOperation(currentInstant.get(), clusteringMetadata);
      ConcurrentOperation otherOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);

      // hasConflict should detect the conflict
      Assertions.assertTrue(strategy.hasConflict(thisOperation, otherOperation));

      // resolveConflict should throw with TABLE_SERVICE_VS_INGESTION category
      HoodieWriteConflictException thrown = Assertions.assertThrows(
          HoodieWriteConflictException.class,
          () -> strategy.resolveConflict(null, thisOperation, otherOperation));
      Assertions.assertTrue(thrown.getCategory().isPresent());
      Assertions.assertEquals(HoodieWriteConflictException.ConflictCategory.TABLE_SERVICE_VS_INGESTION,
          thrown.getCategory().get());
    } finally {
      heartbeatClient.stop(activeIngestionInstantTime);
      heartbeatClient.close();
    }
  }

  /**
   * Confirms that clustering does NOT fail for pending ingestion .requested instants
   * when {@code hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution}
   * is disabled (default behavior).
   */
  @Test
  public void testClusterDoesNotBlockWithoutConfigEnabled() throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(false)
        .build();

    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // clustering gets scheduled and goes inflight
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    // ingestion writer creates a .requested instant with active heartbeat
    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieTestTable.of(metaClient).addRequestedCommit(ingestionInstantTime);
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(),
        (long) (1000 * 60), 5);
    heartbeatClient.start(ingestionInstantTime);

    Option<HoodieInstant> currentInstant = Option.of(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();

    // With hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution disabled,
    // clustering should NOT fail even though there's an active heartbeat
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant.get(), lastSuccessfulInstant, Option.of(writeConfig))
        .collect(Collectors.toList());
    Assertions.assertEquals(0, candidateInstants.size());

    heartbeatClient.stop(ingestionInstantTime);
    heartbeatClient.close();
  }

  /**
   * Confirms that when getCandidateInstants is called without a write config,
   * it delegates properly and uses defaults
   * ({@code hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution}
   * disabled by default).
   */
  @Test
  public void testClusterOldMethodDoesNotBlockByDefault() throws Exception {
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // clustering gets scheduled and goes inflight
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    // ingestion writer creates a .requested instant with active heartbeat
    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieTestTable.of(metaClient).addRequestedCommit(ingestionInstantTime);
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(),
        (long) (1000 * 60), 5);
    heartbeatClient.start(ingestionInstantTime);

    Option<HoodieInstant> currentInstant = Option.of(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();

    // Without write config, should NOT throw since the default is
    // hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution = false
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant.get(), lastSuccessfulInstant)
        .collect(Collectors.toList());
    Assertions.assertEquals(0, candidateInstants.size());

    heartbeatClient.stop(ingestionInstantTime);
    heartbeatClient.close();
  }

  /**
   * Confirms that when {@code hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution}
   * is enabled and there is an inflight ingestion instant, it is returned as a candidate
   * (exercises the i.isInflight() return path in the filter).
   */
  @Test
  public void testClusterWithBlockingEnabledAndInflightIngestion() throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(true)
        .withHeartbeatIntervalInMs(60 * 1000)
        .withHeartbeatTolerableMisses(2)
        .build();

    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // clustering gets scheduled and goes inflight
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    // ingestion writer creates an inflight commit
    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(ingestionInstantTime, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();

    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant.get(), lastSuccessfulInstant, Option.of(writeConfig))
        .collect(Collectors.toList());
    // The inflight ingestion instant should be returned as a candidate
    Assertions.assertEquals(1, candidateInstants.size());
    Assertions.assertEquals(ingestionInstantTime, candidateInstants.get(0).requestedTime());
  }

  /**
   * Confirms that when {@code hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution}
   * is enabled and there is both an inflight and an expired-heartbeat requested ingestion instant,
   * only the inflight is returned as a candidate.
   */
  @Test
  public void testClusterWithBlockingEnabledInflightAndExpiredRequested() throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(true)
        .withHeartbeatIntervalInMs(60 * 1000)
        .withHeartbeatTolerableMisses(2)
        .build();

    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // clustering gets scheduled and goes inflight
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    // expired requested ingestion instant (no heartbeat)
    String expiredInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieTestTable.of(metaClient).addRequestedCommit(expiredInstantTime);

    // active inflight ingestion instant
    String inflightInstantTime = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(inflightInstantTime, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();

    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant.get(), lastSuccessfulInstant, Option.of(writeConfig))
        .collect(Collectors.toList());
    // Only the inflight should be returned; expired requested should be filtered out
    Assertions.assertEquals(1, candidateInstants.size());
    Assertions.assertEquals(inflightInstantTime, candidateInstants.get(0).requestedTime());
  }

  /**
   * Confirms that when the .requested instant has an expired heartbeat (no heartbeat file),
   * clustering does NOT treat it as a conflict even when
   * {@code hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution} is enabled.
   */
  @Test
  public void testClusterWithBlockingEnabledAndExpiredHeartbeatRequested() throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(true)
        .withHeartbeatIntervalInMs(60 * 1000)
        .withHeartbeatTolerableMisses(2)
        .build();

    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // clustering gets scheduled and goes inflight
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    // ingestion writer creates a .requested instant but never starts a heartbeat (simulates expired/dead writer)
    String expiredIngestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieTestTable.of(metaClient).addRequestedCommit(expiredIngestionInstantTime);

    Option<HoodieInstant> currentInstant = Option.of(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();

    // The .requested instant with expired heartbeat should be filtered out
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant.get(), lastSuccessfulInstant, Option.of(writeConfig))
        .collect(Collectors.toList());
    Assertions.assertEquals(0, candidateInstants.size());
  }

  @ParameterizedTest
  @ValueSource(strings = {HoodieTimeline.COMMIT_ACTION, HoodieTimeline.DELTA_COMMIT_ACTION})
  void testClusterConflictingWithMarkedInflightIngestionInstantWithActiveHeartbeat(String action) throws Exception {
    HoodieWriteConfig writeConfig = blockingWriteConfig();
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    Option<HoodieInstant> lastSuccessfulInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant();
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    createInflightPendingWorkloadProfile(action, ingestionInstantTime);
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(), (long) (1000 * 60), 5);
    heartbeatClient.start(ingestionInstantTime);

    HoodieInstant currentInstant =
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant);
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    try {
      List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
          metaClient, currentInstant, lastSuccessfulInstant, Option.of(writeConfig)).collect(Collectors.toList());
      Assertions.assertEquals(1, candidateInstants.size());
      Assertions.assertEquals(ingestionInstantTime, candidateInstants.get(0).requestedTime());
      Assertions.assertEquals(action, candidateInstants.get(0).getAction());
      Assertions.assertTrue(candidateInstants.get(0).isInflight());

      ConcurrentOperation thisOperation = new ConcurrentOperation(currentInstant, clusteringMetadata());
      ConcurrentOperation otherOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
      Assertions.assertTrue(otherOperation.isWorkloadProfilePending(), "the writer's marker is read from the inflight file");
      Assertions.assertTrue(otherOperation.getMutatedPartitionAndFileIds().isEmpty(), "the marked inflight names no file group");

      Assertions.assertTrue(strategy.hasConflict(thisOperation, otherOperation));
      HoodieWriteConflictException thrown = Assertions.assertThrows(
          HoodieWriteConflictException.class, () -> strategy.resolveConflict(null, thisOperation, otherOperation));
      Assertions.assertEquals(HoodieWriteConflictException.ConflictCategory.TABLE_SERVICE_VS_INGESTION, thrown.getCategory().get());
    } finally {
      heartbeatClient.stop(ingestionInstantTime);
      heartbeatClient.close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {HoodieTimeline.COMMIT_ACTION, HoodieTimeline.DELTA_COMMIT_ACTION})
  void testClusterWithBlockingEnabledAndExpiredHeartbeatMarkedInflight(String action) throws Exception {
    HoodieWriteConfig writeConfig = blockingWriteConfig();
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    Option<HoodieInstant> lastSuccessfulInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant();
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    createInflightPendingWorkloadProfile(action, WriteClientTestUtils.createNewInstantTime());

    HoodieInstant currentInstant =
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant);
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant, lastSuccessfulInstant, Option.of(writeConfig)).collect(Collectors.toList());
    Assertions.assertEquals(1, candidateInstants.size(), candidateInstants.toString());
    ConcurrentOperation otherOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
    Assertions.assertFalse(strategy.hasConflict(new ConcurrentOperation(currentInstant, clusteringMetadata()), otherOperation));
  }

  @Test
  void testClusterWithBlockingEnabledDoesNotBlockOnMarkedInflightReplaceCommit() throws Exception {
    HoodieWriteConfig writeConfig = blockingWriteConfig();
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    Option<HoodieInstant> lastSuccessfulInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant();
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieReplaceCommitMetadata markedReplaceMetadata = new HoodieReplaceCommitMetadata();
    markedReplaceMetadata.setOperationType(WriteOperationType.INSERT_OVERWRITE);
    markedReplaceMetadata.addMetadata(ConcurrentOperation.WORKLOAD_PROFILE_PENDING_KEY, Boolean.TRUE.toString());
    HoodieTestTable.of(metaClient).addRequestedReplace(ingestionInstantTime, Option.empty())
        .addInflightReplace(ingestionInstantTime, Option.of(markedReplaceMetadata));
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(), (long) (1000 * 60), 5);
    heartbeatClient.start(ingestionInstantTime);

    HoodieInstant currentInstant =
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant);
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    try {
      List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
          metaClient, currentInstant, lastSuccessfulInstant, Option.of(writeConfig)).collect(Collectors.toList());
      Assertions.assertEquals(1, candidateInstants.size(), candidateInstants.toString());
      HoodieInstant inflightReplace = candidateInstants.get(0);
      Assertions.assertEquals(HoodieTimeline.REPLACE_COMMIT_ACTION, inflightReplace.getAction());
      Assertions.assertTrue(inflightReplace.isInflight());

      ConcurrentOperation thisOperation = new ConcurrentOperation(currentInstant, clusteringMetadata());
      ConcurrentOperation fromTimeline = new ConcurrentOperation(inflightReplace, metaClient);
      ConcurrentOperation marked = new ConcurrentOperation(inflightReplace, markedReplaceMetadata);
      Assertions.assertEquals(WriteOperationType.INSERT_OVERWRITE, marked.getOperationType());
      Assertions.assertTrue(marked.isWorkloadProfilePending());
      Assertions.assertTrue(marked.getMutatedPartitionAndFileIds().isEmpty());
      Assertions.assertFalse(strategy.hasConflict(thisOperation, fromTimeline));
      Assertions.assertFalse(strategy.hasConflict(thisOperation, marked), "a marked inflight replacecommit does not block clustering");
    } finally {
      heartbeatClient.stop(ingestionInstantTime);
      heartbeatClient.close();
    }
  }

  @Test
  void testClusterWithBlockingEnabledDoesNotBlockOnUnmarkedEmptyInflight() throws Exception {
    HoodieWriteConfig writeConfig = blockingWriteConfig();
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    Option<HoodieInstant> lastSuccessfulInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant();
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieTestTable.of(metaClient).addInflightCommit(ingestionInstantTime);
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(), (long) (1000 * 60), 5);
    heartbeatClient.start(ingestionInstantTime);

    HoodieInstant currentInstant =
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant);
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    try {
      List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
          metaClient, currentInstant, lastSuccessfulInstant, Option.of(writeConfig)).collect(Collectors.toList());
      Assertions.assertEquals(1, candidateInstants.size(), candidateInstants.toString());
      ConcurrentOperation otherOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
      Assertions.assertFalse(otherOperation.isWorkloadProfilePending());
      Assertions.assertFalse(strategy.hasConflict(new ConcurrentOperation(currentInstant, clusteringMetadata()), otherOperation),
          "an unmarked empty inflight does not block clustering");
    } finally {
      heartbeatClient.stop(ingestionInstantTime);
      heartbeatClient.close();
    }
  }

  @Test
  void testClusterWithBlockingEnabledResolvesInflightWithWorkloadProfileByFileGroups() throws Exception {
    HoodieWriteConfig writeConfig = blockingWriteConfig();
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    Option<HoodieInstant> lastSuccessfulInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant();
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(currentWriterInstant, metaClient);
    createClusterInflight(currentWriterInstant, metaClient);

    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    createInflightCommitWithWorkloadProfile(ingestionInstantTime, "file-not-clustered");

    HoodieInstant currentInstant =
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, currentWriterInstant);
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant, lastSuccessfulInstant, Option.of(writeConfig)).collect(Collectors.toList());
    Assertions.assertEquals(1, candidateInstants.size());

    ConcurrentOperation thisOperation = new ConcurrentOperation(currentInstant, clusteringMetadata());
    ConcurrentOperation otherOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
    Assertions.assertFalse(otherOperation.getMutatedPartitionAndFileIds().isEmpty());
    Assertions.assertFalse(otherOperation.isWorkloadProfilePending());
    Assertions.assertFalse(strategy.hasConflict(thisOperation, otherOperation));
  }

  @ParameterizedTest
  @ValueSource(strings = {HoodieTimeline.COMMIT_ACTION, HoodieTimeline.DELTA_COMMIT_ACTION})
  void testMarkedInflightOverwrittenWithItsWorkloadProfileResolvesByFileGroups(String action) throws Exception {
    HoodieWriteConfig writeConfig = blockingWriteConfig();
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    Option<HoodieInstant> lastSuccessfulInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant();
    String clusteringInstantTime = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(clusteringInstantTime, metaClient);
    createClusterInflight(clusteringInstantTime, metaClient);
    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    createInflightPendingWorkloadProfile(action, ingestionInstantTime);
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(), (long) (1000 * 60), 5);
    heartbeatClient.start(ingestionInstantTime);

    HoodieInstant clusteringInstant =
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, clusteringInstantTime);
    HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, action, ingestionInstantTime);
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    try {
      ConcurrentOperation clustering = new ConcurrentOperation(clusteringInstant, metaClient);
      Assertions.assertTrue(strategy.hasConflict(clustering,
          pendingIngestion(strategy, clusteringInstant, lastSuccessfulInstant, writeConfig)));

      metaClient.getActiveTimeline().transitionRequestedToInflight(requested, Option.of(createCommitMetadata(ingestionInstantTime, "file-1")), true);
      ConcurrentOperation overlapping = pendingIngestion(strategy, clusteringInstant, lastSuccessfulInstant, writeConfig);
      Assertions.assertFalse(overlapping.isWorkloadProfilePending());
      Assertions.assertTrue(strategy.hasConflict(clustering, overlapping), "the profile writes the file group clustering rewrites");

      metaClient.getActiveTimeline().transitionRequestedToInflight(requested, Option.of(createCommitMetadata(ingestionInstantTime, "file-2")), true);
      ConcurrentOperation disjoint = pendingIngestion(strategy, clusteringInstant, lastSuccessfulInstant, writeConfig);
      Assertions.assertFalse(disjoint.isWorkloadProfilePending());
      Assertions.assertFalse(strategy.hasConflict(clustering, disjoint), "the profile writes only file groups clustering keeps");
    } finally {
      heartbeatClient.stop(ingestionInstantTime);
      heartbeatClient.close();
    }
  }

  /**
   * Clustering resolves conflicts under the table lock, so a same-instant transition to inflight waits for that lock: the
   * in-place write of the inflight file, a first transition or an overwrite of the marker, exposes an empty file, which reads
   * as an unmarked inflight that names no file group.
   */
  @ParameterizedTest
  @CsvSource({"commit,true", "commit,false", "deltacommit,true", "deltacommit,false"})
  void testSameInstantInflightWriteWaitsForTheLockClusteringHolds(String action, boolean marked) throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(true)
        .withHeartbeatIntervalInMs(60 * 1000)
        .withHeartbeatTolerableMisses(2)
        .withAllowMultiWriteOnSameInstant(true)
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .build();
    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    Option<HoodieInstant> lastSuccessfulInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant();
    String clusteringInstantTime = WriteClientTestUtils.createNewInstantTime();
    createClusterRequested(clusteringInstantTime, metaClient);
    createClusterInflight(clusteringInstantTime, metaClient);
    String ingestionInstantTime = WriteClientTestUtils.createNewInstantTime();
    HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, action, ingestionInstantTime);
    if (marked) {
      createInflightPendingWorkloadProfile(action, ingestionInstantTime);
    } else {
      metaClient.getActiveTimeline().createNewInstant(requested);
    }
    HoodieHeartbeatClient heartbeatClient = new HoodieHeartbeatClient(
        metaClient.getStorage(), metaClient.getBasePath().toString(), (long) (1000 * 60), 5);
    heartbeatClient.start(ingestionInstantTime);

    HoodieInstant clusteringInstant =
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, clusteringInstantTime);
    HoodieTableMetaClient writerMetaClient = HoodieTableMetaClient.reload(metaClient);
    ReentrantReadWriteLock tableLock = new InProcessLockProvider(new LockConfiguration(writeConfig.getProps()), metaClient.getStorageConf()).getLock();
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    AtomicReference<Throwable> writerFailure = new AtomicReference<>();
    Thread writer = new Thread(() -> {
      try {
        TransactionUtils.transitionRequestedToInflight(writeConfig, writerMetaClient, requested,
            Option.of(createCommitMetadata(ingestionInstantTime, "file-1")));
      } catch (Throwable t) {
        writerFailure.set(t);
      }
    });
    TransactionManager clusteringTransaction = new TransactionManager(writeConfig, metaClient.getStorage());
    try {
      clusteringTransaction.beginStateChange(Option.of(clusteringInstant), Option.empty());
      try {
        writer.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!tableLock.hasQueuedThread(writer)) {
          Assertions.assertTrue(writer.isAlive() && System.nanoTime() < deadline, "the inflight write must wait for the table lock");
          Thread.sleep(10);
        }
        ConcurrentOperation clustering = new ConcurrentOperation(clusteringInstant, metaClient);
        ConcurrentOperation pending = pendingIngestion(strategy, clusteringInstant, lastSuccessfulInstant, writeConfig);
        Assertions.assertEquals(marked ? "INFLIGHT" : "REQUESTED", pending.getInstantActionState());
        Assertions.assertEquals(marked, pending.isWorkloadProfilePending());
        Assertions.assertTrue(strategy.hasConflict(clustering, pending));
      } finally {
        clusteringTransaction.endStateChange(Option.of(clusteringInstant));
      }
      writer.join(TimeUnit.SECONDS.toMillis(30));
      Assertions.assertFalse(writer.isAlive());
      Assertions.assertNull(writerFailure.get());
      ConcurrentOperation profiled = pendingIngestion(strategy, clusteringInstant, lastSuccessfulInstant, writeConfig);
      Assertions.assertFalse(profiled.isWorkloadProfilePending());
      Assertions.assertTrue(strategy.hasConflict(new ConcurrentOperation(clusteringInstant, metaClient), profiled));
    } finally {
      clusteringTransaction.close();
      heartbeatClient.stop(ingestionInstantTime);
      heartbeatClient.close();
    }
  }

  private ConcurrentOperation pendingIngestion(PreferWriterConflictResolutionStrategy strategy, HoodieInstant clusteringInstant,
                                               Option<HoodieInstant> lastSuccessfulInstant, HoodieWriteConfig writeConfig) throws IOException {
    metaClient.reloadActiveTimeline();
    List<HoodieInstant> candidates = strategy.getCandidateInstants(
        metaClient, clusteringInstant, lastSuccessfulInstant, Option.of(writeConfig)).collect(Collectors.toList());
    Assertions.assertEquals(1, candidates.size(), candidates.toString());
    return new ConcurrentOperation(candidates.get(0), metaClient);
  }

  private static HoodieReplaceCommitMetadata clusteringMetadata() {
    HoodieReplaceCommitMetadata clusteringMetadata = new HoodieReplaceCommitMetadata();
    clusteringMetadata.setOperationType(WriteOperationType.CLUSTER);
    return clusteringMetadata;
  }

  private void createInflightPendingWorkloadProfile(String action, String instantTime) throws Exception {
    HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, action, instantTime);
    metaClient.getActiveTimeline().createNewInstant(requested);
    metaClient.getActiveTimeline().transitionRequestedToInflight(requested,
        Option.of(ConcurrentOperation.pendingWorkloadProfileMetadata(WriteOperationType.INSERT)));
  }

  private HoodieWriteConfig blockingWriteConfig() {
    return HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(true)
        .withHeartbeatIntervalInMs(60 * 1000)
        .withHeartbeatTolerableMisses(2)
        .build();
  }

  private void createInflightCommitWithWorkloadProfile(String instantTime, String fileId) throws Exception {
    HoodieTestTable.of(metaClient).addRequestedCommit(instantTime);
    metaClient.getActiveTimeline().transitionRequestedToInflight(
        INSTANT_GENERATOR.createNewInstant(State.REQUESTED, HoodieTimeline.COMMIT_ACTION, instantTime),
        Option.of(createCommitMetadata(instantTime, fileId)));
  }

  /**
   * Confirms that compaction (non-clustering table service) when write config is provided
   * still picks up inflight ingestion instants as candidates.
   */
  @Test
  public void testCompactionWithInflightIngestionViaNewOverload() throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withClusteringBlockForPendingIngestion(true)
        .build();

    createCommit(WriteClientTestUtils.createNewInstantTime(), metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // writer 1 starts (inflight ingestion)
    String currentWriterInstant = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(currentWriterInstant, metaClient);

    // compaction gets scheduled
    String compactionInstantTime = WriteClientTestUtils.createNewInstantTime();
    createCompactionRequested(compactionInstantTime, metaClient);

    Option<HoodieInstant> currentInstant = Option.of(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMPACTION_ACTION, compactionInstantTime));
    PreferWriterConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();

    // Compaction is not clustering, so .requested instants are not included even when
    // hoodie.clustering.fail.on.pending.ingestion.during.conflict.resolution is enabled
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(
        metaClient, currentInstant.get(), lastSuccessfulInstant, Option.of(writeConfig))
        .collect(Collectors.toList());
    Assertions.assertEquals(1, candidateInstants.size());
    Assertions.assertEquals(currentWriterInstant, candidateInstants.get(0).requestedTime());
  }

  /**
   * Positive testcase, ensures that conflict is flagged for an on-going rollback that is targetting the inflight commit.
   * @param rollbackRequestedOnly - if true, cretes .rollback.requested only, otherwise creates .rollback.inflight
   * @throws Exception
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testConcurrentRollbackAndCommitConflict(boolean rollbackRequestedOnly) throws Exception {
    // Create a base commit that the rollback will target
    String targetCommitTime = WriteClientTestUtils.createNewInstantTime();
    createCommit(targetCommitTime, metaClient);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();

    // Consider commits before this are all successful
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // Start a new commit (inflight ingestion commit)
    String inflightCommitTime = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(inflightCommitTime, metaClient);

    // Start a rollback operation targeting the same commit timestamp as the inflight commit
    String rollbackInstantTime = WriteClientTestUtils.createNewInstantTime();
    if (rollbackRequestedOnly) {
      createRollbackRequested(rollbackInstantTime, inflightCommitTime, metaClient);
    } else {
      createRollbackInflight(rollbackInstantTime, inflightCommitTime, metaClient);
    }

    // Set up the conflict resolution strategy
    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, inflightCommitTime));
    SimpleConcurrentFileWritesConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    HoodieCommitMetadata currentMetadata = createCommitMetadata(inflightCommitTime);

    metaClient.reloadActiveTimeline();
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());

    // The rollback operation should be detected as a candidate instant
    Assertions.assertTrue(candidateInstants.size() == 1);
    ConcurrentOperation rollbackOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
    ConcurrentOperation commitOperation = new ConcurrentOperation(currentInstant.get(), currentMetadata);

    // The strategy should detect a conflict between the rollback and commit operations
    Assertions.assertTrue(strategy.hasConflict(commitOperation, rollbackOperation));

    // Attempting to resolve the conflict should throw an exception
    try {
      strategy.resolveConflict(null, commitOperation, rollbackOperation);
      Assertions.fail("Cannot reach here, rollback and commit should have thrown a conflict");
    } catch (HoodieWriteConflictException e) {
      // expected
    }
  }

  /**
   * Negative testcase, ensures that conflict is not flagged for an on-going rollback that is targetting
   * a different inflight commit.
   * @param rollbackRequestedOnly - if true, cretes .rollback.requested only, otherwise creates .rollback.inflight
   * @throws Exception
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testConcurrentRollbackAndCommitNoConflict(boolean rollbackRequestedOnly) throws Exception {
    // Create two different commits
    String targetCommitTime = WriteClientTestUtils.createNewInstantTime();
    createCommit(targetCommitTime, metaClient);
    String differentCommitTime = WriteClientTestUtils.createNewInstantTime();
    createCommit(differentCommitTime, metaClient);

    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    Option<HoodieInstant> lastSuccessfulInstant = timeline.getCommitsTimeline().filterCompletedInstants().lastInstant();

    // Start a new commit (inflight ingestion commit)
    String inflightCommitTime = WriteClientTestUtils.createNewInstantTime();
    createInflightCommit(inflightCommitTime, metaClient);

    // Start a rollback operation targeting a different commit (not the inflight one)
    String rollbackInstantTime = WriteClientTestUtils.createNewInstantTime();
    if (rollbackRequestedOnly) {
      createRollbackRequested(rollbackInstantTime, targetCommitTime, metaClient);
    } else {
      createRollbackInflight(rollbackInstantTime, targetCommitTime, metaClient);
    }

    // Set up the conflict resolution strategy
    Option<HoodieInstant> currentInstant = Option.of(INSTANT_GENERATOR.createNewInstant(State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, inflightCommitTime));
    SimpleConcurrentFileWritesConflictResolutionStrategy strategy = new PreferWriterConflictResolutionStrategy();
    HoodieCommitMetadata currentMetadata = createCommitMetadata(inflightCommitTime);

    metaClient.reloadActiveTimeline();
    List<HoodieInstant> candidateInstants = strategy.getCandidateInstants(metaClient, currentInstant.get(), lastSuccessfulInstant).collect(
        Collectors.toList());

    // The rollback operation should be detected as a candidate instant
    Assertions.assertTrue(candidateInstants.size() == 1);
    ConcurrentOperation rollbackOperation = new ConcurrentOperation(candidateInstants.get(0), metaClient);
    ConcurrentOperation commitOperation = new ConcurrentOperation(currentInstant.get(), currentMetadata);

    // The strategy should NOT detect a conflict since the rollback targets a different commit
    Assertions.assertFalse(strategy.hasConflict(commitOperation, rollbackOperation));
  }
}
