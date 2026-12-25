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

package org.apache.hudi.common.table.view;

import org.apache.hudi.avro.model.HoodieClusteringGroup;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.avro.model.HoodieClusteringStrategy;
import org.apache.hudi.avro.model.HoodieRequestedReplaceMetadata;
import org.apache.hudi.avro.model.HoodieSliceInfo;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstant.State;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.util.CommitUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.exception.HoodieReplacedFileGroupLostWriteException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests {@link LostWriteDetector} through the file system views that use it.
 */
class TestLostWriteDetector extends HoodieCommonTestHarness {

  private static final String PARTITION = "2020/06/27";
  private static final String WRITE_TOKEN = "1-0-1";
  private static final String T0 = "20260906000000000";
  private static final String T1 = "20260906000000001";
  private static final String T2 = "20260906000000002";
  private static final String T3 = "20260906000000003";
  private static final String T4 = "20260906000000004";

  private FileSystemViewManager viewManager;

  @BeforeEach
  void setUp() throws IOException {
    initMetaClient();
    Files.createDirectories(Paths.get(basePath, PARTITION));
  }

  @AfterEach
  void tearDown() {
    closeViews();
    cleanMetaClient();
  }

  @Override
  protected HoodieTableType getTableType() {
    return HoodieTableType.MERGE_ON_READ;
  }

  /**
   * The writer starts before clustering and commits after it, so comparing instant times cannot find the lost write.
   */
  @ParameterizedTest
  @EnumSource(value = FileSystemViewStorageType.class, names = {"MEMORY", "SPILLABLE_DISK", "EMBEDDED_KV_STORE"})
  void testWriterThatStartedBeforeClustering(FileSystemViewStorageType storageType) throws IOException {
    String superseded = createBaseFile("f2", T0);
    commit(HoodieTimeline.COMMIT_ACTION, T0, "f2", superseded);
    String base1 = createBaseFile("f1", T1);
    String base2 = createBaseFile("f2", T1);
    createBaseFile("f3", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base1);
    String lateLog = createLogFile("f1", T2);
    cluster(T3, slice("f1", base1), slice("f2", base2));
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T2, "f1", lateLog);

    AbstractTableFileSystemView view = createView(storageType, LostWriteCheckMode.WARN, false);
    assertEquals(Collections.singleton("f3"), latestFileIds(view.getLatestFileSlices(PARTITION)));
    assertLost(view, "f1", lateLog);

    AbstractTableFileSystemView failingView = createView(storageType, LostWriteCheckMode.FAIL, false);
    // the second access must fail as well
    for (int i = 0; i < 2; i++) {
      HoodieReplacedFileGroupLostWriteException e = assertThrows(HoodieReplacedFileGroupLostWriteException.class,
          () -> failingView.getLatestFileSlices(PARTITION));
      assertEquals(true, e.getMessage().contains(lateLog));
    }
  }

  @Test
  void testOffByDefault() throws IOException {
    String base = createBaseFile("f1", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base);
    cluster(T2, slice("f1", base));
    commit(HoodieTimeline.COMMIT_ACTION, T3, "f1", createBaseFile("f1", T3));

    assertEquals(LostWriteCheckMode.OFF, FileSystemViewStorageConfig.newBuilder().build().getLostWriteCheckMode());
    AbstractTableFileSystemView view = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.OFF, false);
    assertEquals(0, view.getLatestFileSlices(PARTITION).count());
    assertEquals(Collections.emptyMap(), view.getLostFiles());
  }

  @Test
  void testWritesReadByClusteringAndUncommittedWritesAreNotLost() throws IOException {
    String base = createBaseFile("f1", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base);
    String log = createLogFile("f1", T2);
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T2, "f1", log);
    cluster(T3, slice("f1", base, log));
    createLogFile("f1", T4);

    assertNothingLost();
  }

  @Test
  void testFileGroupWithOnlyLogFiles() throws IOException {
    String log = createLogFile("f1", T1);
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T1, "f1", log);
    cluster(T2, slice("f1", log));
    assertNothingLost();

    String lateLog = createLogFile("f1", T3);
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T3, "f1", lateLog);
    AbstractTableFileSystemView view = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.WARN, false);
    view.getLatestFileSlices(PARTITION);
    assertLost(view, "f1", lateLog);
  }

  @Test
  void testPlannedLogFileNewerThanClusteringIsLost() throws IOException {
    String base = createBaseFile("f1", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base);
    String log = createLogFile("f1", T3);
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T3, "f1", log);
    cluster(T2, slice("f1", base, log));

    AbstractTableFileSystemView view = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.WARN, false);
    view.getLatestFileSlices(PARTITION);
    assertLost(view, "f1", log);
  }

  /**
   * Before table version 8, a log file has the instant time of the base file, even if its writer failed.
   */
  @Test
  void testOnlyBaseFilesAreCheckedBeforeTableVersionEight() throws IOException {
    metaClient.getTableConfig().setTableVersion(HoodieTableVersion.SIX);
    String base = createBaseFile("f1", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base);
    cluster(T2, slice("f1", base));
    createLogFile("f1", T1);
    assertNothingLost();

    String lateBase = createBaseFile("f1", T3);
    commit(HoodieTimeline.COMMIT_ACTION, T3, "f1", lateBase);
    AbstractTableFileSystemView view = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.WARN, false);
    view.getLatestFileSlices(PARTITION);
    assertLost(view, "f1", lateBase);
  }

  @Test
  void testInsertOverwriteAndConsistentHashingAreSkipped() throws IOException {
    String base1 = createBaseFile("f1", T1);
    String base2 = createBaseFile("f2", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base1);
    replace(T2, WriteOperationType.INSERT_OVERWRITE, null, "f1");
    cluster(T3, Collections.singletonMap("clustering.group.child.node", "[]"), slice("f2", base2));
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T4, "f2", createLogFile("f2", T4));
    createLogFile("f1", T4);

    assertNothingLost();
  }

  @Test
  void testIncrementalSyncAndStatelessReadsOnlyWarn() throws IOException {
    String base1 = createBaseFile("f1", T1);
    String base2 = createBaseFile("f2", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base1);
    String log2 = createLogFile("f2", T2);
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T2, "f2", log2);
    AbstractTableFileSystemView view = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.FAIL, true);
    assertEquals(2, view.getLatestFileSlices(PARTITION).count());

    // the view already holds the write to f2, and sees the write to f1 only after the file group was replaced
    cluster(T3, slice("f1", base1), slice("f2", base2));
    String log1 = createLogFile("f1", T4);
    commit(HoodieTimeline.DELTA_COMMIT_ACTION, T4, "f1", log1);
    view.sync();
    assertEquals(0, view.getLatestFileSlices(PARTITION).count());
    assertLost(view, "f1", log1);
    assertLost(view, "f2", log2);

    AbstractTableFileSystemView statelessView = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.FAIL, false);
    assertEquals(0, statelessView.getLatestFileSlicesStateless(PARTITION).count());
    assertLost(statelessView, "f1", log1);
  }

  @Test
  void testUnreadablePlan() throws IOException {
    String base = createBaseFile("f1", T1);
    commit(HoodieTimeline.COMMIT_ACTION, T1, "f1", base);
    cluster(T2, slice("f1", base));
    try (Stream<Path> files = Files.walk(Paths.get(basePath, ".hoodie"))) {
      Path plan = files.filter(file -> file.getFileName().toString().equals(T2 + ".clustering.requested")).findFirst().get();
      Files.write(plan, "not avro".getBytes(StandardCharsets.UTF_8));
    }

    assertNothingLost();
    AbstractTableFileSystemView failingView = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.FAIL, false);
    assertThrows(HoodieReplacedFileGroupLostWriteException.class, () -> failingView.getLatestFileSlices(PARTITION));
  }

  private void assertNothingLost() {
    AbstractTableFileSystemView view = createView(FileSystemViewStorageType.MEMORY, LostWriteCheckMode.WARN, false);
    view.getLatestFileSlices(PARTITION);
    assertEquals(Collections.emptyMap(), view.getLostFiles());
  }

  private static void assertLost(AbstractTableFileSystemView view, String fileId, String fileName) {
    assertEquals(Collections.singletonList(fileName), view.getLostFiles().get(new HoodieFileGroupId(PARTITION, fileId)));
  }

  private static Set<String> latestFileIds(Stream<FileSlice> slices) {
    return slices.map(FileSlice::getFileId).collect(Collectors.toSet());
  }

  private AbstractTableFileSystemView createView(FileSystemViewStorageType storageType, LostWriteCheckMode mode, boolean incrementalSync) {
    closeViews();
    metaClient.reloadActiveTimeline();
    viewManager = FileSystemViewManager.createViewManager(getEngineContext(), HoodieMetadataConfig.newBuilder().enable(false).build(),
        FileSystemViewStorageConfig.newBuilder().withStorageType(storageType).withLostWriteCheckMode(mode)
            .withIncrementalTimelineSync(incrementalSync).withRocksDBPath(tempDir.resolve("rocksdb").toString()).build(),
        HoodieCommonConfig.newBuilder().build());
    return (AbstractTableFileSystemView) viewManager.getFileSystemView(metaClient);
  }

  private void closeViews() {
    if (viewManager != null) {
      viewManager.close();
      viewManager = null;
    }
  }

  private String createBaseFile(String fileId, String instantTime) throws IOException {
    return createFile(FSUtils.makeBaseFileName(instantTime, WRITE_TOKEN, fileId, BASE_FILE_EXTENSION));
  }

  private String createLogFile(String fileId, String instantTime) throws IOException {
    return createFile(FSUtils.makeInlineLogFileName(fileId, HoodieLogFile.DELTA_EXTENSION, instantTime, 1, WRITE_TOKEN));
  }

  private String createFile(String name) throws IOException {
    Files.createFile(Paths.get(basePath, PARTITION, name));
    return name;
  }

  private void commit(String action, String instantTime, String fileId, String fileName) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setPartitionPath(PARTITION);
    stat.setFileId(fileId);
    stat.setPath(PARTITION + "/" + fileName);
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.addWriteStat(PARTITION, stat);
    HoodieActiveTimeline timeline = metaClient.reloadActiveTimeline();
    HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, action, instantTime);
    timeline.createNewInstant(requested);
    timeline.transitionRequestedToInflight(requested, Option.empty());
    timeline.saveAsComplete(INSTANT_GENERATOR.createNewInstant(State.INFLIGHT, action, instantTime), Option.of(metadata));
  }

  private HoodieSliceInfo slice(String fileId, String... files) {
    String partitionPath = basePath + "/" + PARTITION + "/";
    // clustering plans use an empty path if there is no base file
    String basePathOrEmpty = Arrays.stream(files).filter(file -> file.endsWith(BASE_FILE_EXTENSION)).map(file -> partitionPath + file)
        .findFirst().orElse(StringUtils.EMPTY_STRING);
    List<String> logPaths = Arrays.stream(files).filter(file -> !file.endsWith(BASE_FILE_EXTENSION)).map(file -> partitionPath + file)
        .collect(Collectors.toList());
    return HoodieSliceInfo.newBuilder().setPartitionPath(PARTITION).setFileId(fileId)
        .setDataFilePath(basePathOrEmpty).setDeltaFilePaths(logPaths).build();
  }

  private void cluster(String instantTime, HoodieSliceInfo... slices) {
    cluster(instantTime, Collections.emptyMap(), slices);
  }

  private void cluster(String instantTime, Map<String, String> groupMetadata, HoodieSliceInfo... slices) {
    HoodieClusteringPlan plan = HoodieClusteringPlan.newBuilder()
        .setInputGroups(Collections.singletonList(HoodieClusteringGroup.newBuilder()
            .setSlices(new ArrayList<>(Arrays.asList(slices))).setNumOutputFileGroups(1).setExtraMetadata(groupMetadata).build()))
        .setStrategy(HoodieClusteringStrategy.newBuilder().build())
        .setExtraMetadata(Collections.emptyMap()).setVersion(1).setPreserveHoodieMetadata(true).build();
    replace(instantTime, WriteOperationType.CLUSTER, plan, Arrays.stream(slices).map(HoodieSliceInfo::getFileId).toArray(String[]::new));
  }

  private void replace(String instantTime, WriteOperationType operation, HoodieClusteringPlan plan, String... fileIds) {
    HoodieReplaceCommitMetadata metadata = (HoodieReplaceCommitMetadata) CommitUtils.buildMetadata(Collections.emptyList(),
        Collections.singletonMap(PARTITION, Arrays.asList(fileIds)), Option.empty(), operation, "", HoodieTimeline.REPLACE_COMMIT_ACTION);
    HoodieActiveTimeline timeline = metaClient.reloadActiveTimeline();
    HoodieRequestedReplaceMetadata requestedMetadata = HoodieRequestedReplaceMetadata.newBuilder()
        .setOperationType(operation.name()).setExtraMetadata(Collections.emptyMap()).setClusteringPlan(plan).build();
    if (operation == WriteOperationType.CLUSTER) {
      HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, HoodieTimeline.CLUSTERING_ACTION, instantTime);
      timeline.saveToPendingClusterCommit(requested, requestedMetadata);
      HoodieInstant inflight = timeline.transitionClusterRequestedToInflight(requested, Option.empty());
      timeline.transitionClusterInflightToComplete(true, inflight, metadata);
    } else {
      HoodieInstant requested = INSTANT_GENERATOR.createNewInstant(State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, instantTime);
      timeline.saveToPendingReplaceCommit(requested, requestedMetadata);
      HoodieInstant inflight = timeline.transitionReplaceRequestedToInflight(requested, Option.empty());
      timeline.transitionReplaceInflightToComplete(true, inflight, metadata);
    }
  }
}
