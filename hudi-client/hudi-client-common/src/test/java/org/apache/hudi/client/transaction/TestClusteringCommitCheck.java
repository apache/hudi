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

import org.apache.hudi.avro.model.HoodieClusteringGroup;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.avro.model.HoodieClusteringStrategy;
import org.apache.hudi.avro.model.HoodieRequestedReplaceMetadata;
import org.apache.hudi.avro.model.HoodieSliceInfo;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstant.State;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.table.action.cluster.strategy.BaseConsistentHashingBucketClusteringPlanStrategy;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the cases of {@link ClusteringCommitCheck} that need a timeline which is hard to get by writing data. File group f1 is
 * written by the first commit in all tests.
 */
class TestClusteringCommitCheck extends HoodieCommonTestHarness {

  private static final String PARTITION = "2020/06/27";
  private static final String BASE_FILE = "f1_1-0-1_%s.parquet";

  private String firstCommit;
  private String firstFile;

  @BeforeEach
  void setUp() throws IOException {
    initMetaClient();
    firstCommit = metaClient.createNewInstantTime(false);
    firstFile = String.format(BASE_FILE, firstCommit);
    complete(start(HoodieTimeline.COMMIT_ACTION, firstCommit), write(HoodieWriteStat.NULL_COMMIT, "f1", firstFile));
  }

  @AfterEach
  void tearDown() {
    cleanMetaClient();
  }

  @Override
  protected HoodieTableType getTableType() {
    return HoodieTableType.MERGE_ON_READ;
  }

  /**
   * While buckets are resized, writers also write to the new file groups, so both sides can commit.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testConsistentHashingResizeIsExempt(boolean resize) {
    Map<String, String> groupMetadata = resize
        ? Collections.singletonMap(BaseConsistentHashingBucketClusteringPlanStrategy.METADATA_CHILD_NODE_KEY, "[]") : Collections.emptyMap();
    String clustering = metaClient.createNewInstantTime(false);
    HoodieInstant inflightClustering = planClustering(clustering, groupMetadata, firstFile);
    String writer = metaClient.createNewInstantTime(false);
    String writtenFile = String.format(BASE_FILE, writer);
    HoodieCommitMetadata write = write(firstCommit, "f1", writtenFile);
    HoodieInstant inflightWrite = start(HoodieTimeline.COMMIT_ACTION, writer);
    complete(inflightWrite, write);
    assertEquals(resize ? Collections.emptyList() : Collections.singletonList(PARTITION + "/" + writtenFile), missedBy(clustering));

    String laterWriter = metaClient.createNewInstantTime(false);
    completeClustering(inflightClustering, WriteOperationType.CLUSTER);
    if (resize) {
      assertDoesNotThrow(() -> checkWriter(laterWriter, write));
    } else {
      assertThrows(HoodieWriteConflictException.class, () -> checkWriter(laterWriter, write));
    }
  }

  @Test
  void testWriterIgnoresFileGroupsReplacedBeforeItStarted() {
    HoodieInstant inflightClustering = planClustering(metaClient.createNewInstantTime(false), Collections.emptyMap(), firstFile);
    String earlierWriter = metaClient.createNewInstantTime(false);
    completeClustering(inflightClustering, WriteOperationType.CLUSTER);
    String laterWriter = metaClient.createNewInstantTime(false);

    HoodieCommitMetadata write = write(firstCommit, "f1", "any.parquet");
    assertThrows(HoodieWriteConflictException.class, () -> checkWriter(earlierWriter, write));
    assertDoesNotThrow(() -> checkWriter(laterWriter, write));
  }

  /**
   * Replacing data on purpose, as insert_overwrite does, is not a conflict with clustering.
   */
  @Test
  void testWriterIgnoresOtherReplaceCommits() {
    HoodieInstant inflightReplace = planClustering(metaClient.createNewInstantTime(false), Collections.emptyMap(), firstFile);
    String writer = metaClient.createNewInstantTime(false);
    completeClustering(inflightReplace, WriteOperationType.INSERT_OVERWRITE);
    assertDoesNotThrow(() -> checkWriter(writer, write(firstCommit, "f1", "any.parquet")));
  }

  /**
   * Such a commit does not need to load the timeline.
   */
  @Test
  void testNewFileGroupsAreNotUpdates() {
    HoodieCommitMetadata onlyNewFileGroups = write(HoodieWriteStat.NULL_COMMIT, "f2", "any.parquet");
    assertFalse(ClusteringCommitCheck.updatesFileGroups(onlyNewFileGroups));
    onlyNewFileGroups.addWriteStat(PARTITION, stat(firstCommit, "f1", "any.parquet"));
    assertTrue(ClusteringCommitCheck.updatesFileGroups(onlyNewFileGroups));
    // Unknown, so it has to be checked
    assertTrue(ClusteringCommitCheck.updatesFileGroups(write(null, "f1", "any.parquet")));
  }

  /**
   * The instant time of such a writer is smaller than the one of clustering, so only the completion time tells that it is missed.
   */
  @Test
  void testWriterThatStartedBeforeClusteringIsMissed() {
    String writer = metaClient.createNewInstantTime(false);
    HoodieInstant inflightWrite = start(HoodieTimeline.COMMIT_ACTION, writer);
    String clustering = metaClient.createNewInstantTime(false);
    planClustering(clustering, Collections.emptyMap(), firstFile);
    assertEquals(Collections.emptyList(), missedBy(clustering));

    HoodieCommitMetadata write = write(firstCommit, "f1", String.format(BASE_FILE, writer));
    write.addWriteStat(PARTITION, stat(firstCommit, "f2", "f2_1-0-1_" + writer + ".parquet"));
    complete(inflightWrite, write);
    // Clustering does not replace f2
    assertEquals(Collections.singletonList(PARTITION + "/" + String.format(BASE_FILE, writer)), missedBy(clustering));
  }

  /**
   * A base file that is older than the planned one is not read with or without clustering. A log file of the same writer is read.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testFilesOlderThanThePlannedBaseFile(boolean logFile) {
    String olderWriter = metaClient.createNewInstantTime(false);
    HoodieInstant olderWrite = start(HoodieTimeline.DELTA_COMMIT_ACTION, olderWriter);
    String newerWriter = metaClient.createNewInstantTime(false);
    String newerFile = String.format(BASE_FILE, newerWriter);
    complete(start(HoodieTimeline.COMMIT_ACTION, newerWriter), write(firstCommit, "f1", newerFile));
    String clustering = metaClient.createNewInstantTime(false);
    planClustering(clustering, Collections.emptyMap(), newerFile);

    String olderFile = logFile ? ".f1_" + olderWriter + ".log.1_1-0-1" : String.format(BASE_FILE, olderWriter);
    complete(olderWrite, write(firstCommit, "f1", olderFile));
    assertEquals(logFile ? Collections.singletonList(PARTITION + "/" + olderFile) : Collections.emptyList(), missedBy(clustering));
  }

  /**
   * Without a lock, a log file can be committed between creating the clustering instant and planning. The plan then lists the file,
   * but clustering skips the log blocks because they are newer than its own instant.
   */
  @Test
  void testPlannedLogFileOfNewerWriterIsMissed() {
    String olderWriter = metaClient.createNewInstantTime(false);
    HoodieInstant olderWrite = start(HoodieTimeline.DELTA_COMMIT_ACTION, olderWriter);
    String clustering = metaClient.createNewInstantTime(false);
    String newerWriter = metaClient.createNewInstantTime(false);
    HoodieInstant newerWrite = start(HoodieTimeline.DELTA_COMMIT_ACTION, newerWriter);
    String olderLog = ".f1_" + olderWriter + ".log.1_1-0-1";
    String newerLog = ".f1_" + newerWriter + ".log.1_1-0-1";
    complete(olderWrite, write(firstCommit, "f1", olderLog));
    complete(newerWrite, write(firstCommit, "f1", newerLog));
    planClustering(clustering, Collections.emptyMap(), firstFile, olderLog, newerLog);

    assertEquals(Collections.singletonList(PARTITION + "/" + newerLog), missedBy(clustering));
  }

  private void checkWriter(String instantTime, HoodieCommitMetadata metadata) {
    ClusteringCommitCheck.checkNotReplacedByClustering(metaClient.reloadActiveTimeline(), metaClient.getInstantGenerator(), instantTime, metadata);
  }

  private List<String> missedBy(String clusteringInstant) {
    return ClusteringCommitCheck.findWritesMissedByClustering(metaClient, metaClient.reloadActiveTimeline(), clusteringInstant)
        .values().stream().flatMap(List::stream).collect(Collectors.toList());
  }

  private static HoodieWriteStat stat(String prevCommit, String fileId, String fileName) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setPartitionPath(PARTITION);
    stat.setFileId(fileId);
    stat.setPath(PARTITION + "/" + fileName);
    stat.setPrevCommit(prevCommit);
    return stat;
  }

  private static HoodieCommitMetadata write(String prevCommit, String fileId, String fileName) {
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.addWriteStat(PARTITION, stat(prevCommit, fileId, fileName));
    return metadata;
  }

  private HoodieInstant start(String action, String instantTime) {
    HoodieActiveTimeline timeline = metaClient.reloadActiveTimeline();
    HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, action, instantTime);
    timeline.createNewInstant(requested);
    timeline.transitionRequestedToInflight(requested, Option.empty());
    return INSTANT_GENERATOR.createNewInstant(State.INFLIGHT, action, instantTime);
  }

  private void complete(HoodieInstant inflight, HoodieCommitMetadata metadata) {
    metaClient.reloadActiveTimeline().saveAsComplete(inflight, Option.of(metadata));
  }

  private HoodieInstant planClustering(String instantTime, Map<String, String> groupMetadata, String... files) {
    String path = metaClient.getBasePath() + "/" + PARTITION + "/";
    HoodieSliceInfo slice = HoodieSliceInfo.newBuilder().setPartitionPath(PARTITION).setFileId("f1").setDataFilePath(path + files[0])
        .setDeltaFilePaths(Arrays.stream(files).skip(1).map(file -> path + file).collect(Collectors.toList())).build();
    HoodieClusteringPlan plan = HoodieClusteringPlan.newBuilder()
        .setInputGroups(Collections.singletonList(HoodieClusteringGroup.newBuilder().setSlices(Collections.singletonList(slice))
            .setNumOutputFileGroups(1).setExtraMetadata(groupMetadata).build()))
        .setStrategy(HoodieClusteringStrategy.newBuilder().build())
        .setExtraMetadata(Collections.emptyMap()).setVersion(1).setPreserveHoodieMetadata(true).build();
    HoodieActiveTimeline timeline = metaClient.reloadActiveTimeline();
    HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, HoodieTimeline.CLUSTERING_ACTION, instantTime);
    timeline.saveToPendingClusterCommit(requested, HoodieRequestedReplaceMetadata.newBuilder()
        .setOperationType(WriteOperationType.CLUSTER.name()).setExtraMetadata(Collections.emptyMap()).setClusteringPlan(plan).build());
    return timeline.transitionClusterRequestedToInflight(requested, Option.empty());
  }

  private void completeClustering(HoodieInstant inflight, WriteOperationType operationType) {
    HoodieReplaceCommitMetadata metadata = new HoodieReplaceCommitMetadata();
    metadata.setOperationType(operationType);
    metadata.setPartitionToReplaceFileIds(Collections.singletonMap(PARTITION, Collections.singletonList("f1")));
    metaClient.reloadActiveTimeline().transitionClusterInflightToComplete(true, inflight, metadata);
  }
}
