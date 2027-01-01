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

package org.apache.hudi.common.util;

import org.apache.hudi.avro.model.HoodieCompactionOperation;
import org.apache.hudi.avro.model.HoodieCompactionPlan;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.CompactionOperation;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.LogExtensions;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineMetadataUtils;
import org.apache.hudi.common.table.timeline.versioning.compaction.CompactionPlanMigrator;
import org.apache.hudi.common.table.timeline.versioning.v2.ActiveTimelineV2;
import org.apache.hudi.common.testutils.CompactionTestUtils.DummyHoodieBaseFile;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.storage.StoragePath;

import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.CompactionTestUtils.createCompactionPlan;
import static org.apache.hudi.common.testutils.CompactionTestUtils.scheduleCompaction;
import static org.apache.hudi.common.testutils.CompactionTestUtils.setupAndValidateCompactionOperations;
import static org.apache.hudi.common.testutils.HoodieTestUtils.DEFAULT_PARTITION_PATHS;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.common.testutils.HoodieTestUtils.createMetaClient;
import static org.apache.hudi.common.util.CompactionUtils.COMPACTION_METADATA_VERSION_1;
import static org.apache.hudi.common.util.CompactionUtils.LATEST_COMPACTION_METADATA_VERSION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link CompactionUtils}.
 */
public class TestCompactionUtils extends HoodieCommonTestHarness {

  private static String TEST_WRITE_TOKEN = "1-0-1";

  private static final Map<String, Double> METRICS = new HashMap<String, Double>() {
    {
      put("key1", 1.0);
      put("key2", 3.0);
    }
  };
  private Function<Pair<String, FileSlice>, Map<String, Double>> metricsCaptureFn = (partitionFileSlice) -> METRICS;

  @BeforeEach
  public void init() throws IOException {
    initMetaClient();
  }

  @Test
  public void testUpgradeDowngrade() {
    Pair<List<Pair<String, FileSlice>>, HoodieCompactionPlan> inputAndPlan = buildCompactionPlan();
    testFileSlicesCompactionPlanEquality(inputAndPlan.getKey(), inputAndPlan.getValue());

    CompactionPlanMigrator migrator = new CompactionPlanMigrator(metaClient);
    HoodieCompactionPlan plan = inputAndPlan.getRight();
    assertEquals(LATEST_COMPACTION_METADATA_VERSION, plan.getVersion());
    HoodieCompactionPlan oldPlan = migrator.migrateToVersion(plan, plan.getVersion(), COMPACTION_METADATA_VERSION_1);
    // Check with older version of compaction plan
    assertEquals(COMPACTION_METADATA_VERSION_1, oldPlan.getVersion());
    testFileSlicesCompactionPlanEquality(inputAndPlan.getKey(), oldPlan);
    HoodieCompactionPlan newPlan = migrator.upgradeToLatest(plan, plan.getVersion());
    assertEquals(LATEST_COMPACTION_METADATA_VERSION, newPlan.getVersion());
    testFileSlicesCompactionPlanEquality(inputAndPlan.getKey(), newPlan);
    HoodieCompactionPlan latestPlan = migrator.migrateToVersion(oldPlan, oldPlan.getVersion(), newPlan.getVersion());
    testFileSlicesCompactionPlanEquality(inputAndPlan.getKey(), latestPlan);
  }

  @Test
  public void testBuildFromFileSlice() {
    String extension = metaClient.getTableConfig().getBaseFileFormat().getFileExtension();

    // Empty File-Slice with no data and log files
    FileSlice emptyFileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "empty1");
    HoodieCompactionOperation op =
        CompactionUtils.buildFromFileSlice(DEFAULT_PARTITION_PATHS[0], emptyFileSlice, Option.of(metricsCaptureFn));
    testFileSliceCompactionOpEquality(emptyFileSlice, op, DEFAULT_PARTITION_PATHS[0],
        LATEST_COMPACTION_METADATA_VERSION);

    // File Slice with data-file but no log files
    FileSlice noLogFileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "noLog1");
    noLogFileSlice.setBaseFile(new DummyHoodieBaseFile("/tmp/noLog_1_000" + extension));
    op = CompactionUtils.buildFromFileSlice(DEFAULT_PARTITION_PATHS[0], noLogFileSlice,
        Option.of(metricsCaptureFn));
    testFileSliceCompactionOpEquality(noLogFileSlice, op, DEFAULT_PARTITION_PATHS[0],
        LATEST_COMPACTION_METADATA_VERSION);
    // File Slice with no data-file but log files present
    FileSlice noDataFileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "noData1");
    noDataFileSlice.addLogFile(
        new HoodieLogFile(new StoragePath(FSUtils.makeInlineLogFileName("noData1", ".log", "000", 1,
            TEST_WRITE_TOKEN))));
    noDataFileSlice.addLogFile(
        new HoodieLogFile(new StoragePath(
            FSUtils.makeInlineLogFileName("noData1", ".log", "000", 2, TEST_WRITE_TOKEN))));
    op = CompactionUtils.buildFromFileSlice(DEFAULT_PARTITION_PATHS[0], noDataFileSlice,
        Option.of(metricsCaptureFn));
    testFileSliceCompactionOpEquality(noDataFileSlice, op, DEFAULT_PARTITION_PATHS[0],
        LATEST_COMPACTION_METADATA_VERSION);

    // File Slice with data-file and log files present
    FileSlice fileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "noData1");
    fileSlice.setBaseFile(new DummyHoodieBaseFile("/tmp/noLog_1_000" + extension));
    fileSlice.addLogFile(
        new HoodieLogFile(new StoragePath(
            FSUtils.makeInlineLogFileName("noData1", ".log", "000", 1, TEST_WRITE_TOKEN))));
    fileSlice.addLogFile(
        new HoodieLogFile(new StoragePath(
            FSUtils.makeInlineLogFileName("noData1", ".log", "000", 2, TEST_WRITE_TOKEN))));
    op = CompactionUtils.buildFromFileSlice(DEFAULT_PARTITION_PATHS[0], fileSlice,
        Option.of(metricsCaptureFn));
    testFileSliceCompactionOpEquality(fileSlice, op, DEFAULT_PARTITION_PATHS[0],
        LATEST_COMPACTION_METADATA_VERSION);
  }

  /**
   * Generate input for compaction plan tests.
   */
  private Pair<List<Pair<String, FileSlice>>, HoodieCompactionPlan> buildCompactionPlan() {
    String extension = metaClient.getTableConfig().getBaseFileFormat().getFileExtension();

    StoragePath fullPartitionPath =
        new StoragePath(metaClient.getBasePath(), DEFAULT_PARTITION_PATHS[0]);
    FileSlice emptyFileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "empty1");
    FileSlice fileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "noData1");
    fileSlice.setBaseFile(
        new DummyHoodieBaseFile(fullPartitionPath.toString() + "/data1_1_000" + extension));
    fileSlice.addLogFile(new HoodieLogFile(
        new StoragePath(fullPartitionPath,
            FSUtils.makeInlineLogFileName("noData1", ".log", "000", 1, TEST_WRITE_TOKEN))));
    fileSlice.addLogFile(new HoodieLogFile(
        new StoragePath(fullPartitionPath,
            FSUtils.makeInlineLogFileName("noData1", ".log", "000", 2, TEST_WRITE_TOKEN))));
    FileSlice noLogFileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "noLog1");
    noLogFileSlice.setBaseFile(
        new DummyHoodieBaseFile(fullPartitionPath.toString() + "/noLog_1_000" + extension));
    FileSlice noDataFileSlice = new FileSlice(DEFAULT_PARTITION_PATHS[0], "000", "noData1");
    noDataFileSlice.addLogFile(new HoodieLogFile(
        new StoragePath(fullPartitionPath,
            FSUtils.makeInlineLogFileName("noData1", ".log", "000", 1, TEST_WRITE_TOKEN))));
    noDataFileSlice.addLogFile(new HoodieLogFile(
        new StoragePath(fullPartitionPath,
            FSUtils.makeInlineLogFileName("noData1", ".log", "000", 2, TEST_WRITE_TOKEN))));
    List<FileSlice> fileSliceList = Arrays.asList(emptyFileSlice, noDataFileSlice, fileSlice, noLogFileSlice);
    List<Pair<String, FileSlice>> input =
        fileSliceList.stream().map(f -> Pair.of(DEFAULT_PARTITION_PATHS[0], f)).collect(Collectors.toList());
    return Pair.of(input, CompactionUtils.buildFromFileSlices(input, Option.empty(), Option.of(metricsCaptureFn)));
  }

  @Test
  public void testBuildFromFileSlices() {
    Pair<List<Pair<String, FileSlice>>, HoodieCompactionPlan> inputAndPlan = buildCompactionPlan();
    testFileSlicesCompactionPlanEquality(inputAndPlan.getKey(), inputAndPlan.getValue());
  }

  /**
   * Native log file sizes survive plan serialization and are attached to the log files to compact; inline log files
   * and plans without sizes leave the size unknown.
   */
  @Test
  void testLogFileSizesFromCompactionPlan() throws IOException {
    StoragePath partitionDir = new StoragePath(metaClient.getBasePath(), DEFAULT_PARTITION_PATHS[0]);
    HoodieLogFile nativeDataLog = new HoodieLogFile(new StoragePath(partitionDir, FSUtils.makeNativeLogFileName(
        "fg1", TEST_WRITE_TOKEN, "001", 1, LogExtensions.DATA_LOG_EXTENSION, HoodieFileFormat.PARQUET)), 1234L);
    HoodieLogFile nativeDeleteLog = new HoodieLogFile(new StoragePath(partitionDir, FSUtils.makeNativeLogFileName(
        "fg1", TEST_WRITE_TOKEN, "002", 1, LogExtensions.DELETE_LOG_EXTENSION, HoodieFileFormat.PARQUET)), 56L);
    HoodieLogFile inlineLog = new HoodieLogFile(new StoragePath(partitionDir,
        FSUtils.makeInlineLogFileName("fg1", ".log", "000", 1, TEST_WRITE_TOKEN)), 789L);
    List<HoodieLogFile> logFiles = Arrays.asList(nativeDataLog, nativeDeleteLog, inlineLog);
    CompactionOperation operation = new CompactionOperation(Option.empty(), DEFAULT_PARTITION_PATHS[0], logFiles, METRICS);
    HoodieCompactionPlan plan = HoodieCompactionPlan.newBuilder()
        .setOperations(Collections.singletonList(CompactionUtils.buildHoodieCompactionOperation(operation)))
        .setVersion(LATEST_COMPACTION_METADATA_VERSION).build();
    HoodieCompactionPlan deserializedPlan = TimelineMetadataUtils.deserializeAvroMetadata(
        new ByteArrayInputStream(TimelineMetadataUtils.serializeAvroMetadata(plan, HoodieCompactionPlan.class).get()),
        HoodieCompactionPlan.class);
    HoodieCompactionOperation deserializedOp = deserializedPlan.getOperations().get(0);
    assertEquals(Arrays.asList(1234L, 56L, 789L), deserializedOp.getDeltaFileSizes());

    String basePath = metaClient.getBasePath().toString();
    assertLogFiles(logFiles, Arrays.asList(1234L, 56L, -1L),
        CompactionUtils.buildCompactionOperation(deserializedOp).getLogFiles(basePath));
    deserializedOp.setDeltaFileSizes(null);
    assertLogFiles(logFiles, Arrays.asList(-1L, -1L, -1L),
        CompactionUtils.buildCompactionOperation(deserializedOp).getLogFiles(basePath));
    deserializedOp.setDeltaFileSizes(Arrays.asList(1234L, 56L));
    assertLogFiles(logFiles, Arrays.asList(-1L, -1L, -1L),
        CompactionUtils.buildCompactionOperation(deserializedOp).getLogFiles(basePath));
  }

  private static void assertLogFiles(List<HoodieLogFile> expectedFiles, List<Long> expectedSizes, Stream<HoodieLogFile> actual) {
    List<HoodieLogFile> actualFiles = actual.collect(Collectors.toList());
    assertEquals(expectedFiles.stream().map(HoodieLogFile::getPath).collect(Collectors.toList()),
        actualFiles.stream().map(HoodieLogFile::getPath).collect(Collectors.toList()));
    assertEquals(expectedSizes, actualFiles.stream().map(HoodieLogFile::getFileSize).collect(Collectors.toList()));
  }

  @Test
  public void testCompactionTransformation() {
    // check HoodieCompactionOperation <=> CompactionOperation transformation function
    Pair<List<Pair<String, FileSlice>>, HoodieCompactionPlan> inputAndPlan = buildCompactionPlan();
    HoodieCompactionPlan plan = inputAndPlan.getRight();
    List<HoodieCompactionOperation> originalOps = plan.getOperations();
    // Convert to CompactionOperation
    // Convert back to HoodieCompactionOperation and check for equality
    List<HoodieCompactionOperation> regeneratedOps = originalOps.stream()
        .map(CompactionUtils::buildCompactionOperation)
        .map(CompactionUtils::buildHoodieCompactionOperation)
        .collect(Collectors.toList());
    assertTrue(originalOps.size() > 0, "Transformation did get tested");
    assertEquals(originalOps, regeneratedOps, "All fields set correctly in transformations");
  }

  @Test
  public void testGetAllPendingCompactionOperationsWithDupFileId() throws IOException {
    // Case where there is duplicate fileIds in compaction requests
    HoodieCompactionPlan plan1 = createCompactionPlan(metaClient, "000", "001", 10, true, true);
    HoodieCompactionPlan plan2 = createCompactionPlan(metaClient, "002", "003", 0, false, false);
    scheduleCompaction(metaClient, "001", plan1);
    scheduleCompaction(metaClient, "003", plan2);
    // schedule similar plan again so that there will be duplicates
    plan1.getOperations().get(0).setDataFilePath("bla");
    scheduleCompaction(metaClient, "005", plan1);
    metaClient = createMetaClient(metaClient.getStorageConf(), basePath);
    assertThrows(IllegalStateException.class, () -> {
      CompactionUtils.getAllPendingCompactionOperations(metaClient);
    });
  }

  @Test
  public void testGetAllPendingCompactionOperationsWithFullDupFileId() throws IOException {
    // Case where there is duplicate fileIds in compaction requests
    HoodieCompactionPlan plan1 = createCompactionPlan(metaClient, "000", "001", 10, true, true);
    HoodieCompactionPlan plan2 = createCompactionPlan(metaClient, "002", "003", 0, false, false);
    scheduleCompaction(metaClient, "001", plan1);
    scheduleCompaction(metaClient, "003", plan2);
    // schedule same plan again so that there will be duplicates. It should not fail as it is a full duplicate
    scheduleCompaction(metaClient, "005", plan1);
    metaClient = createMetaClient(metaClient.getStorageConf().newInstance(), basePath);
    Map<HoodieFileGroupId, Pair<String, HoodieCompactionOperation>> res =
        CompactionUtils.getAllPendingCompactionOperations(metaClient);
  }

  @Test
  public void testGetAllPendingCompactionOperations() throws IOException {
    // Case where there are 4 compaction requests where 1 is empty.
    setupAndValidateCompactionOperations(metaClient, false, 10, 10, 10, 0);
  }

  @Test
  public void testGetAllPendingInflightCompactionOperations() throws IOException {
    // Case where there are 4 compaction requests where 1 is empty. All of them are marked inflight
    setupAndValidateCompactionOperations(metaClient, true, 10, 10, 10, 0);
  }

  @Test
  public void testGetAllPendingCompactionOperationsForEmptyCompactions() throws IOException {
    // Case where there are 4 compaction requests and all are empty.
    setupAndValidateCompactionOperations(metaClient, false, 0, 0, 0, 0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetDeltaCommitsSinceLatestCompaction(boolean hasCompletedCompaction) {
    HoodieActiveTimeline timeline = prepareTimeline(hasCompletedCompaction);
    Pair<HoodieTimeline, HoodieInstant> actual = CompactionUtils.getDeltaCommitsSinceLatestCompaction(timeline).get();
    if (hasCompletedCompaction) {
      assertEquals(
          Stream.of(
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "700"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "800"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "900"))
              .collect(Collectors.toList()),
          actual.getLeft().getInstants());
      assertEquals(
          INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "600"),
          actual.getRight());
    } else {
      assertEquals(
          Stream.of(
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "100"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "200"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "300"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "400"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "500"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "700"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "800"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "900"))
              .collect(Collectors.toList()),
          actual.getLeft().getInstants());
      assertEquals(
          INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "100"),
          actual.getRight());
    }
  }

  @Test
  public void testGetDeltaCommitsSinceLastCompactionWithCompletedReplaceCommits() {
    // 4th replace commit.
    HoodieActiveTimeline timeline = new MockHoodieActiveTimeline(
        Stream.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "04"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09")).collect(Collectors.toList()));

    Pair<HoodieTimeline, HoodieInstant> actual =
        CompactionUtils.getDeltaCommitsSinceLatestCompaction(timeline).get();
    assertEquals(
        Stream.of(
                INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
                INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
                INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
            .collect(Collectors.toList()),
        actual.getLeft().getInstants());
    assertEquals(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "06"),
        actual.getRight());

    // mix of compaction commit and replace commit.
    timeline = new MockHoodieActiveTimeline(
        Stream.of(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "04"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.REPLACE_COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.CLUSTERING_ACTION, "10")).collect(Collectors.toList()));

    actual =
        CompactionUtils.getDeltaCommitsSinceLatestCompaction(timeline).get();
    assertEquals(
        Stream.of(
                INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
                INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
                INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
            .collect(Collectors.toList()),
        actual.getLeft().getInstants());
    assertEquals(
        INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
        actual.getRight());
  }

  @Test
  public void testGetDeltaCommitsSinceLatestCompactionWithEmptyDeltaCommits() {
    HoodieActiveTimeline timeline = new MockHoodieActiveTimeline();
    assertEquals(Option.empty(), CompactionUtils.getDeltaCommitsSinceLatestCompaction(timeline));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetDeltaCommitsSinceLatestCompletedLogCompaction(boolean hasCompletedLogCompaction) {
    if (hasCompletedLogCompaction) {
      // Delta commit timeline: completed delta commits 01-05, 07-08, plus inflight 09
      HoodieActiveTimeline deltaCommitTimeline = new MockHoodieActiveTimeline(
          Stream.of(
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "04"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
              .collect(Collectors.toList()));

      // Raw timeline includes a log compaction instant at "05" (inflight) plus inflight delta commit "09"
      HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline(
          Stream.of(
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "04"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.LOG_COMPACTION_ACTION, "05"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
              .collect(Collectors.toList()));

      Pair<HoodieTimeline, HoodieInstant> actual =
          CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
              deltaCommitTimeline.getDeltaCommitTimeline(), rawActiveTimeline).get();
      assertEquals(
          Stream.of(
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
              .collect(Collectors.toList()),
          actual.getLeft().getInstants());
      assertEquals(
          INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
          actual.getRight());
    } else {
      // No log compaction instants: raw timeline is same as delta commit timeline
      HoodieActiveTimeline deltaCommitTimeline = new MockHoodieActiveTimeline(
          Stream.of(
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "04"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
              INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
              .collect(Collectors.toList()));
      HoodieActiveTimeline rawActiveTimeline = deltaCommitTimeline;

      Pair<HoodieTimeline, HoodieInstant> actual =
          CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
              deltaCommitTimeline.getDeltaCommitTimeline(), rawActiveTimeline).get();
      assertEquals(
          Stream.of(
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "04"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
                  INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
              .collect(Collectors.toList()),
          actual.getLeft().getInstants());
      assertEquals(
          INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
          actual.getRight());
    }
  }

  @Test
  public void testGetDeltaCommitsSinceLatestCompletedLogCompactionWithEmptyDeltaCommits() {
    HoodieActiveTimeline timeline = new MockHoodieActiveTimeline();
    assertEquals(Option.empty(), CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
        timeline.getDeltaCommitTimeline(), timeline));
  }

  @Test
  public void testGetLastLogCompactionWithCompletedLogCompaction() {
    // Raw timeline: completed delta commit at "05" + inflight log compaction at "05"
    HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.LOG_COMPACTION_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"))
            .collect(Collectors.toList()));

    Option<HoodieInstant> result = CompactionUtils.getLastLogCompaction(rawActiveTimeline);
    assertTrue(result.isPresent());
    assertTrue(result.get().isCompleted());
    assertEquals("05", result.get().requestedTime());
  }

  @Test
  public void testGetLastLogCompactionWithPendingLogCompaction() {
    // Raw timeline: inflight log compaction at "05" with no corresponding completed delta commit at "05"
    HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.LOG_COMPACTION_ACTION, "05"))
            .collect(Collectors.toList()));

    Option<HoodieInstant> result = CompactionUtils.getLastLogCompaction(rawActiveTimeline);
    assertTrue(result.isPresent());
    assertFalse(result.get().isCompleted());
    assertEquals(HoodieTimeline.LOG_COMPACTION_ACTION, result.get().getAction());
    assertEquals("05", result.get().requestedTime());
  }

  @Test
  public void testGetLastLogCompactionWithNoLogCompaction() {
    HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"))
            .collect(Collectors.toList()));

    assertEquals(Option.empty(), CompactionUtils.getLastLogCompaction(rawActiveTimeline));
  }

  @Test
  public void testGetLastLogCompactionWithEmptyTimeline() {
    HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline();
    assertEquals(Option.empty(), CompactionUtils.getLastLogCompaction(rawActiveTimeline));
  }

  @Test
  public void testGetDeltaCommitsSinceLatestCompletedLogCompactionWithPendingLogCompaction() {
    // Delta commit timeline: completed delta commits 01-03, plus inflight 05
    HoodieActiveTimeline deltaCommitTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "05"))
            .collect(Collectors.toList()));

    // Raw timeline: log compaction at "04" is pending (no completed delta commit at "04")
    HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "01"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "02"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "03"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.LOG_COMPACTION_ACTION, "04"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "05"))
            .collect(Collectors.toList()));

    assertEquals(Option.empty(), CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
        deltaCommitTimeline.getDeltaCommitTimeline(), rawActiveTimeline));
  }

  @Test
  public void testLogCompactionSchedulingBelowThreshold() {
    int logCompactionBlocksThreshold = 3;
    // 2 delta commits since compaction at "05", no prior log compaction
    HoodieActiveTimeline activeTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"))
            .collect(Collectors.toList()));

    int deltasSinceCompaction = CompactionUtils.getCompletedDeltaCommitsSinceLatestCompaction(activeTimeline)
        .get().getLeft().countInstants();
    Option<Pair<HoodieTimeline, HoodieInstant>> logCompactionInfo =
        CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
            activeTimeline.getDeltaCommitTimeline(), activeTimeline);
    int deltasSinceLogCompaction = logCompactionInfo.isPresent() ? logCompactionInfo.get().getLeft().countInstants() : 0;

    int numDeltaCommitsSince = Math.min(deltasSinceCompaction, deltasSinceLogCompaction);
    assertFalse(numDeltaCommitsSince >= logCompactionBlocksThreshold,
        "Log compaction should not be scheduled when delta commits < threshold");
  }

  @Test
  public void testLogCompactionSchedulingAtThreshold() {
    int logCompactionBlocksThreshold = 3;
    // 3 delta commits since compaction at "05", no prior log compaction
    HoodieActiveTimeline activeTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"))
            .collect(Collectors.toList()));

    int deltasSinceCompaction = CompactionUtils.getCompletedDeltaCommitsSinceLatestCompaction(activeTimeline)
        .get().getLeft().countInstants();
    Option<Pair<HoodieTimeline, HoodieInstant>> logCompactionInfo =
        CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
            activeTimeline.getDeltaCommitTimeline(), activeTimeline);
    int deltasSinceLogCompaction = logCompactionInfo.isPresent() ? logCompactionInfo.get().getLeft().countInstants() : 0;

    int numDeltaCommitsSince = Math.min(deltasSinceCompaction, deltasSinceLogCompaction);
    assertTrue(numDeltaCommitsSince >= logCompactionBlocksThreshold,
        "Log compaction should be scheduled when delta commits >= threshold");
  }

  @Test
  public void testLogCompactionSchedulingResetsAfterCompletedLogCompaction() {
    int logCompactionBlocksThreshold = 3;
    // 4 delta commits since compaction, but only 1 since completed log compaction at "08"
    HoodieActiveTimeline activeTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
            .collect(Collectors.toList()));
    HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.LOG_COMPACTION_ACTION, "08"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "09"))
            .collect(Collectors.toList()));

    int deltasSinceCompaction = CompactionUtils.getCompletedDeltaCommitsSinceLatestCompaction(activeTimeline)
        .get().getLeft().countInstants();
    Option<Pair<HoodieTimeline, HoodieInstant>> logCompactionInfo =
        CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
            activeTimeline.getDeltaCommitTimeline(), rawActiveTimeline);
    int deltasSinceLogCompaction = logCompactionInfo.isPresent() ? logCompactionInfo.get().getLeft().countInstants() : 0;

    int numDeltaCommitsSince = Math.min(deltasSinceCompaction, deltasSinceLogCompaction);
    assertFalse(numDeltaCommitsSince >= logCompactionBlocksThreshold,
        "Log compaction should not be scheduled after reset when delta commits < threshold");
  }

  @Test
  public void testLogCompactionSchedulingWithPendingLogCompaction() {
    int logCompactionBlocksThreshold = 3;
    // 5 delta commits since compaction (above threshold), but pending log compaction blocks scheduling
    HoodieActiveTimeline activeTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "09"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "10"))
            .collect(Collectors.toList()));
    HoodieActiveTimeline rawActiveTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.LOG_COMPACTION_ACTION, "08"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "09"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "10"))
            .collect(Collectors.toList()));

    int deltasSinceCompaction = CompactionUtils.getCompletedDeltaCommitsSinceLatestCompaction(activeTimeline)
        .get().getLeft().countInstants();
    Option<Pair<HoodieTimeline, HoodieInstant>> logCompactionInfo =
        CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
            activeTimeline.getDeltaCommitTimeline(), rawActiveTimeline);
    int deltasSinceLogCompaction = logCompactionInfo.isPresent() ? logCompactionInfo.get().getLeft().countInstants() : 0;

    assertEquals(5, deltasSinceCompaction);
    assertFalse(logCompactionInfo.isPresent(),
        "Pending log compaction should return empty");
    int numDeltaCommitsSince = Math.min(deltasSinceCompaction, deltasSinceLogCompaction);
    assertFalse(numDeltaCommitsSince >= logCompactionBlocksThreshold,
        "Log compaction should not be scheduled when there is a pending log compaction");
  }

  @Test
  public void testLogCompactionSchedulingWithPendingCompactionAndThresholdNotMet() {
    int logCompactionBlocksThreshold = 5;
    // Completed compaction at "03", pending (inflight) compaction at "06",
    // 2 delta commits ("04", "05") between completed and pending compaction,
    // plus 2 more ("07", "08") after pending compaction. No prior log compaction.
    // Delta commits since last *completed* compaction = 4, which is below threshold of 5.
    HoodieActiveTimeline activeTimeline = new MockHoodieActiveTimeline(
        Stream.of(
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "03"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "04"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "05"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMPACTION_ACTION, "06"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "07"),
            INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "08"))
            .collect(Collectors.toList()));
    HoodieActiveTimeline rawActiveTimeline = activeTimeline;

    int deltasSinceCompaction = CompactionUtils.getCompletedDeltaCommitsSinceLatestCompaction(activeTimeline)
        .get().getLeft().countInstants();
    Option<Pair<HoodieTimeline, HoodieInstant>> logCompactionInfo =
        CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
            activeTimeline.getDeltaCommitTimeline(), rawActiveTimeline);
    int deltasSinceLogCompaction = logCompactionInfo.isPresent() ? logCompactionInfo.get().getLeft().countInstants() : 0;

    assertEquals(4, deltasSinceCompaction);
    int numDeltaCommitsSince = Math.min(deltasSinceCompaction, deltasSinceLogCompaction);
    assertFalse(numDeltaCommitsSince >= logCompactionBlocksThreshold,
        "Log compaction should not be scheduled with pending compaction and delta commits < threshold");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetOldestInstantToKeepForCompaction(boolean hasCompletedCompaction) {
    HoodieActiveTimeline timeline = prepareTimeline(hasCompletedCompaction);
    Option<HoodieInstant> actual = CompactionUtils.getEarliestInstantToRetainForCompaction(timeline, 20);

    if (hasCompletedCompaction) {
      assertEquals(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "600"), actual.get());
    } else {
      assertEquals(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "100"), actual.get());
    }

    actual = CompactionUtils.getEarliestInstantToRetainForCompaction(timeline, 3);
    assertEquals(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "700"), actual.get());

    actual = CompactionUtils.getEarliestInstantToRetainForCompaction(timeline, 2);
    assertEquals(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "800"), actual.get());
  }

  @Test
  public void testGetOldestInstantToKeepForCompactionWithEmptyDeltaCommits() {
    HoodieActiveTimeline timeline = new MockHoodieActiveTimeline();
    assertEquals(Option.empty(), CompactionUtils.getEarliestInstantToRetainForCompaction(timeline, 20));
  }

  private HoodieActiveTimeline prepareTimeline(boolean hasCompletedCompaction) {
    List<HoodieInstant> instants = new ArrayList<>();
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "100", "110"));
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "200", "210"));
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "300", "310"));
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "400", "410"));
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "500", "510"));
    if (hasCompletedCompaction) {
      instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "600", "610"));
    }
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "700", "710"));
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "800", "810"));
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, "900", "910"));
    return new MockHoodieActiveTimeline(instants);
  }

  /**
   * Validates if generated compaction plan matches with input file-slices.
   *
   * @param input File Slices with partition-path
   * @param plan  Compaction Plan
   */
  private void testFileSlicesCompactionPlanEquality(List<Pair<String, FileSlice>> input, HoodieCompactionPlan plan) {
    assertEquals(input.size(), plan.getOperations().size(), "All file-slices present");
    IntStream.range(0, input.size()).boxed().forEach(idx -> testFileSliceCompactionOpEquality(input.get(idx).getValue(),
        plan.getOperations().get(idx), input.get(idx).getKey(), plan.getVersion()));
  }

  /**
   * Validates if generated compaction operation matches with input file slice and partition path.
   *
   * @param slice            File Slice
   * @param op               HoodieCompactionOperation
   * @param expPartitionPath Partition path
   */
  private void testFileSliceCompactionOpEquality(FileSlice slice, HoodieCompactionOperation op, String expPartitionPath,
                                                 int version) {
    assertEquals(expPartitionPath, op.getPartitionPath(), "Partition path is correct");
    assertEquals(slice.getBaseInstantTime(), op.getBaseInstantTime(), "Same base-instant");
    assertEquals(slice.getFileId(), op.getFileId(), "Same file-id");
    if (slice.getBaseFile().isPresent()) {
      HoodieBaseFile baseFile = slice.getBaseFile().get();
      assertEquals(version == COMPACTION_METADATA_VERSION_1 ? baseFile.getPath() : baseFile.getFileName(),
          op.getDataFilePath(), "Same data-file");
    }
    List<String> paths = slice.getLogFiles().map(l -> l.getPath().toString()).collect(Collectors.toList());
    IntStream.range(0, paths.size()).boxed().forEach(idx -> assertEquals(
        version == COMPACTION_METADATA_VERSION_1 ? paths.get(idx) : new Path(paths.get(idx)).getName(),
        op.getDeltaFilePaths().get(idx), "Log File Index " + idx));
    assertEquals(METRICS, op.getMetrics(), "Metrics set");
  }

  @Override
  protected HoodieTableType getTableType() {
    return HoodieTableType.MERGE_ON_READ;
  }

  class MockHoodieActiveTimeline extends ActiveTimelineV2 {

    public MockHoodieActiveTimeline() {
      super();
      this.setInstants(new ArrayList<>());
    }

    public MockHoodieActiveTimeline(List<HoodieInstant> instants) {
      super();
      this.setInstants(instants);
    }
  }
}
