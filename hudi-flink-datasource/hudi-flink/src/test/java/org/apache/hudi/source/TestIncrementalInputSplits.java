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

package org.apache.hudi.source;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.cdc.HoodieCDCFileSplit;
import org.apache.hudi.common.table.cdc.HoodieCDCInferenceCase;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.IncrementalQueryAnalyzer;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.testutils.FileCreateUtils;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.CommitUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.PartitionPathEncodeUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.sink.partitioner.profile.WriteProfiles;
import org.apache.hudi.source.prune.ColumnStatsProbe;
import org.apache.hudi.source.prune.PartitionPruners;
import org.apache.hudi.source.split.HoodieContinuousSplitBatch;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.table.format.cdc.CdcInputSplit;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestUtils;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionIdentifier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Test cases for {@link IncrementalInputSplits}.
 */
public class TestIncrementalInputSplits extends HoodieCommonTestHarness {
  // for RowData write function: to trigger buffer flush with batch size exceeded by 3 rows, each record is 48 bytes
  private static final double BATCH_SIZE_MB = 0.00013;

  @BeforeEach
  void init() {
    initPath();
  }

  @Test
  void testFilterInstantsWithRange() throws IOException {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_CLUSTERING, true);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_MERGE_ON_READ);
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.MERGE_ON_READ);

    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    HoodieInstant commit1 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "1");
    HoodieInstant commit2 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "2");
    HoodieInstant commit3 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "3");
    timeline.createCompleteInstant(commit1);
    timeline.createCompleteInstant(commit2);
    timeline.createCompleteInstant(commit3);
    timeline = metaClient.reloadActiveTimeline();

    Map<String, String> completionTimeMap = timeline.filterCompletedInstants().getInstantsAsStream()
        .collect(Collectors.toMap(HoodieInstant::requestedTime, HoodieInstant::getCompletionTime));

    IncrementalQueryAnalyzer analyzer1 = IncrementalQueryAnalyzer.builder()
        .metaClient(metaClient)
        .rangeType(InstantRange.RangeType.OPEN_CLOSED)
        .startCompletionTime(completionTimeMap.get("1"))
        .skipClustering(true)
        .build();
    // previous read iteration read till instant time "1", next read iteration should return ["2", "3"]
    List<HoodieInstant> activeInstants1 = analyzer1.analyze().getActiveInstants();
    assertEquals(2, activeInstants1.size());
    assertIterableEquals(Arrays.asList(commit2, commit3), activeInstants1);

    // simulate first iteration cycle with read from the LATEST commit
    IncrementalQueryAnalyzer analyzer2 = IncrementalQueryAnalyzer.builder()
        .metaClient(metaClient)
        .rangeType(InstantRange.RangeType.CLOSED_CLOSED)
        .skipClustering(true)
        .build();
    List<HoodieInstant> activeInstants2 = analyzer2.analyze().getActiveInstants();
    assertEquals(1, activeInstants2.size());
    assertIterableEquals(Collections.singletonList(commit3), activeInstants2);

    // specifying a start and end commit
    IncrementalQueryAnalyzer analyzer3 = IncrementalQueryAnalyzer.builder()
        .metaClient(metaClient)
        .rangeType(InstantRange.RangeType.CLOSED_CLOSED)
        .startCompletionTime(completionTimeMap.get("1"))
        .endCompletionTime(completionTimeMap.get("3"))
        .skipClustering(true)
        .build();
    List<HoodieInstant> activeInstants3 = analyzer3.analyze().getActiveInstants();
    assertEquals(3, activeInstants3.size());
    assertIterableEquals(Arrays.asList(commit1, commit2, commit3), activeInstants3);

    // add an inflight instant which should be excluded
    HoodieInstant commit4 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMPACTION_ACTION, "4");
    timeline.createNewInstant(commit4);
    timeline = metaClient.reloadActiveTimeline();
    assertEquals(4, timeline.getInstants().size());
    List<HoodieInstant> activeInstants4 = analyzer3.analyze().getActiveInstants();
    assertEquals(3, activeInstants4.size());
  }

  @Test
  void testFilterInstantsByConditionForMOR() throws IOException {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.MERGE_ON_READ);
    HoodieActiveTimeline timelineMOR = metaClient.getActiveTimeline();

    // commit1: delta commit
    HoodieInstant commit1 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "1");
    timelineMOR.createCompleteInstant(commit1);
    // commit2: delta commit
    HoodieInstant commit2 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "2");
    // commit3: clustering
    timelineMOR.createCompleteInstant(commit2);
    HoodieInstant commit3 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.CLUSTERING_ACTION, "3");
    timelineMOR.createNewInstant(commit3);
    commit3 = timelineMOR.transitionClusterRequestedToInflight(commit3, Option.empty());
    HoodieCommitMetadata commitMetadata = CommitUtils.buildMetadata(
            new ArrayList<>(),
            new HashMap<>(),
            Option.empty(),
            WriteOperationType.CLUSTER,
            "",
            HoodieTimeline.REPLACE_COMMIT_ACTION);
    timelineMOR.transitionClusterInflightToComplete(true, INSTANT_GENERATOR.getClusteringCommitInflightInstant(commit3.requestedTime()),
        (HoodieReplaceCommitMetadata) commitMetadata);
    // commit4: insert overwrite
    HoodieInstant commit4 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, "4");
    timelineMOR.createNewInstant(commit4);
    commit4 = timelineMOR.transitionReplaceRequestedToInflight(commit4, Option.empty());
    commitMetadata = CommitUtils.buildMetadata(
            new ArrayList<>(),
            new HashMap<>(),
            Option.empty(),
            WriteOperationType.INSERT_OVERWRITE,
            "",
            HoodieTimeline.REPLACE_COMMIT_ACTION);
    timelineMOR.transitionReplaceInflightToComplete(true, INSTANT_GENERATOR.getReplaceCommitInflightInstant(commit4.requestedTime()),
        (HoodieReplaceCommitMetadata) commitMetadata);
    // commit5: insert overwrite table
    HoodieInstant commit5 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, "5");
    timelineMOR.createNewInstant(commit5);
    commit5 = timelineMOR.transitionReplaceRequestedToInflight(commit5, Option.empty());
    commitMetadata = CommitUtils.buildMetadata(
            new ArrayList<>(),
            new HashMap<>(),
            Option.empty(),
            WriteOperationType.INSERT_OVERWRITE_TABLE,
            "",
            HoodieTimeline.REPLACE_COMMIT_ACTION);
    timelineMOR.transitionReplaceInflightToComplete(true, INSTANT_GENERATOR.getReplaceCommitInflightInstant(commit5.requestedTime()),
        (HoodieReplaceCommitMetadata) commitMetadata);
    // commit6:  compaction
    HoodieInstant commit6 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.COMPACTION_ACTION, "6");
    timelineMOR.createNewInstant(commit6);
    commit6 = timelineMOR.transitionCompactionRequestedToInflight(commit6);
    commit6 = timelineMOR.transitionCompactionInflightToComplete(false, commit6, new HoodieCommitMetadata());
    timelineMOR.createCompleteInstant(commit6);
    timelineMOR = timelineMOR.reload();

    // will not filter commits by default
    HoodieTimeline resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineMOR, false, false, false);
    assertEquals(6, resTimeline.getInstants().size());

    // filter cluster commits
    resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineMOR, false, true, false);
    assertEquals(5, resTimeline.getInstants().size());
    assertFalse(resTimeline.containsInstant(commit3));

    // filter compaction commits for mor table
    resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineMOR, true, false, false);
    assertFalse(resTimeline.containsInstant(commit6));

    // filter insert overwriter commits
    resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineMOR, false, false, true);
    assertEquals(4, resTimeline.getInstants().size());
    assertFalse(resTimeline.containsInstant(commit4));
    assertFalse(resTimeline.containsInstant(commit5));
  }

  @Test
  void testFilterInstantsByConditionForCOW() throws IOException {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    HoodieActiveTimeline timelineCOW = metaClient.getActiveTimeline();

    // commit1: commit
    HoodieInstant commit1 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "1");
    timelineCOW.createCompleteInstant(commit1);
    // commit2: commit
    HoodieInstant commit2 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "2");
    // commit3: clustering
    timelineCOW.createCompleteInstant(commit2);
    HoodieInstant commit3 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.CLUSTERING_ACTION, "3");
    timelineCOW.createNewInstant(commit3);
    commit3 = timelineCOW.transitionClusterRequestedToInflight(commit3, Option.empty());
    HoodieCommitMetadata commitMetadata = CommitUtils.buildMetadata(
            new ArrayList<>(),
            new HashMap<>(),
            Option.empty(),
            WriteOperationType.CLUSTER,
            "",
            HoodieTimeline.REPLACE_COMMIT_ACTION);
    timelineCOW.transitionClusterInflightToComplete(true,
            INSTANT_GENERATOR.getClusteringCommitInflightInstant(commit3.requestedTime()),
            (HoodieReplaceCommitMetadata) commitMetadata);
    // commit4: insert overwrite
    HoodieInstant commit4 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, "4");
    timelineCOW.createNewInstant(commit4);
    commit4 = timelineCOW.transitionReplaceRequestedToInflight(commit4, Option.empty());
    commitMetadata = CommitUtils.buildMetadata(
            new ArrayList<>(),
            new HashMap<>(),
            Option.empty(),
            WriteOperationType.INSERT_OVERWRITE,
            "",
            HoodieTimeline.REPLACE_COMMIT_ACTION);
    timelineCOW.transitionReplaceInflightToComplete(true, INSTANT_GENERATOR.getReplaceCommitInflightInstant(commit4.requestedTime()),
        (HoodieReplaceCommitMetadata) commitMetadata);
    // commit5: insert overwrite table
    HoodieInstant commit5 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, "5");
    timelineCOW.createNewInstant(commit5);
    commit5 = timelineCOW.transitionReplaceRequestedToInflight(commit5, Option.empty());
    commitMetadata = CommitUtils.buildMetadata(
            new ArrayList<>(),
            new HashMap<>(),
            Option.empty(),
            WriteOperationType.INSERT_OVERWRITE_TABLE,
            "",
            HoodieTimeline.REPLACE_COMMIT_ACTION);
    timelineCOW.transitionReplaceInflightToComplete(true, INSTANT_GENERATOR.getReplaceCommitInflightInstant(commit5.requestedTime()),
        (HoodieReplaceCommitMetadata) commitMetadata);

    timelineCOW = timelineCOW.reload();

    // will not filter commits by default
    HoodieTimeline resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineCOW, false, false, false);
    assertEquals(5, resTimeline.getInstants().size());

    // filter cluster commits
    resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineCOW, false, true, false);
    assertEquals(4, resTimeline.getInstants().size());
    assertFalse(resTimeline.containsInstant(commit3));

    // cow table skip-compact does not take effect (because if it take effect will affect normal commits)
    resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineCOW, true, false, false);
    assertEquals(5, resTimeline.getInstants().size());

    // filter insert overwriter commits
    resTimeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(metaClient, timelineCOW, false, false, true);
    assertEquals(3, resTimeline.getInstants().size());
    assertFalse(resTimeline.containsInstant(commit4));
    assertFalse(resTimeline.containsInstant(commit5));
  }

  @Test
  void testInputSplitsSortedByPartition() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);

    // To enable a full table scan
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();
    IncrementalInputSplits.Result result = iis.inputSplits(metaClient, null, false);
    List<String> partitions = getFilteredPartitions(result);
    assertEquals(Arrays.asList("par1", "par2", "par3", "par4", "par5", "par6"), partitions);
  }

  @ParameterizedTest
  @MethodSource("partitionEvaluators")
  void testInputSplitsWithPartitionPruner(
      ExpressionEvaluators.Evaluator partitionEvaluator,
      List<String> expectedPartitions) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);

    List<RowData> testData = new ArrayList<>();
    testData.addAll(TestData.DATA_SET_INSERT.stream().collect(Collectors.toList()));
    testData.addAll(TestData.DATA_SET_INSERT_PARTITION_IS_NULL.stream().collect(Collectors.toList()));
    TestData.writeData(testData, conf);
    PartitionPruners.PartitionPruner partitionPruner =
        PartitionPruners.builder()
            .partitionEvaluators(Collections.singletonList(partitionEvaluator))
            .partitionKeys(Collections.singletonList("partition"))
            .partitionTypes(Collections.singletonList(DataTypes.STRING()))
            .defaultParName(PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH)
            .hivePartition(false)
            .build();
    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .partitionPruner(partitionPruner)
        .build();
    IncrementalInputSplits.Result result = iis.inputSplits(metaClient, null, false);
    List<String> partitions = getFilteredPartitions(result);
    assertEquals(expectedPartitions, partitions);
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testIncrementalLookupChecksOnlySelectedPartitions(HoodieTableType tableType) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());
    metaClient = HoodieTestUtils.init(basePath, tableType);
    // The split planner only needs completed commit metadata and existing file statuses.
    String olderInstant = "001";
    StoragePath olderFile = new StoragePath(
        FileCreateUtils.createBaseFile(metaClient, "par1", olderInstant, "file-par1", 100L));
    HoodieCommitMetadata olderMetadata = new HoodieCommitMetadata();
    olderMetadata.setOperationType(WriteOperationType.INSERT);
    addFileToCommit(olderMetadata, "par1", "file-par1", olderFile);
    String untouchedFileId = "file-par1-untouched";
    StoragePath untouchedFile = new StoragePath(
        FileCreateUtils.createBaseFile(metaClient, "par1", olderInstant, untouchedFileId, 100L));
    addFileToCommit(olderMetadata, "par1", untouchedFileId, untouchedFile);
    writeFixtureCommit(tableType, olderInstant, olderMetadata);

    String instant = "002";
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.setOperationType(WriteOperationType.INSERT);
    for (String partition : Arrays.asList("par1", "par2")) {
      String fileId = "file-" + partition;
      StoragePath file = new StoragePath(FileCreateUtils.createBaseFile(metaClient, partition, instant, fileId, 100L));
      new HoodiePartitionMetadata(metaClient.getStorage(), instant, metaClient.getBasePath(),
          file.getParent(), Option.empty()).trySave(partition);
      addFileToCommit(metadata, partition, fileId, file);
    }
    writeFixtureCommit(tableType, instant, metadata);
    HoodieInstant commit = metaClient.reloadActiveTimeline().getCommitsTimeline()
        .filterCompletedInstants().lastInstant().get();
    conf.set(FlinkOptions.READ_START_COMMIT, commit.getCompletionTime());

    IncrementalInputSplits all = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE).build();
    IncrementalInputSplits selected = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE)
        .partitionPruner(partitions -> partitions.contains("par1") ? Collections.singleton("par1") : Collections.emptySet())
        .build();

    List<StoragePath> probes = new ArrayList<>();
    try (MockedStatic<StreamerUtil> streamerUtil = mockStatic(StreamerUtil.class, CALLS_REAL_METHODS)) {
      streamerUtil.when(() -> StreamerUtil.fileExists(any(), any())).thenAnswer(invocation -> {
        StoragePath file = invocation.getArgument(1);
        probes.add(file);
        return invocation.callRealMethod();
      });

      assertEquals(Arrays.asList("par1", "par2"), getFilteredPartitions(all.inputSplits(metaClient, false))
          .stream().sorted().collect(Collectors.toList()));
      assertEquals(Arrays.asList("par1", "par2"), getFilteredPartitions(all.inputSplits(metaClient, null, false))
          .stream().sorted().collect(Collectors.toList()));
      List<StoragePath> excludedFiles = probes.stream().distinct()
          .filter(file -> file.getParent().getName().equals("par2")).collect(Collectors.toList());
      assertFalse(excludedFiles.isEmpty());
      for (StoragePath file : excludedFiles) {
        assertTrue(metaClient.getStorage().deleteFile(file));
      }

      probes.clear();
      assertEquals(Collections.singletonList("par1"), getFilteredPartitions(selected.inputSplits(metaClient, false)));
      assertEquals(Collections.singletonList("par1"), getFilteredPartitions(selected.inputSplits(metaClient, null, false)));
      assertFalse(probes.isEmpty());
      assertTrue(probes.stream().allMatch(file -> file.getParent().getName().equals("par1")), probes::toString);

      List<StoragePath> selectedFiles = probes.stream().distinct().collect(Collectors.toList());
      for (StoragePath file : selectedFiles) {
        assertTrue(metaClient.getStorage().deleteFile(file));
      }
      probes.clear();
      List<MergeOnReadInputSplit> bounded = selected.inputSplits(metaClient, false).getInputSplits();
      assertEquals(Stream.of(olderFile.getName(), untouchedFile.getName()).sorted().collect(Collectors.toList()),
          bounded.stream().map(split -> new StoragePath(split.getBasePath().get()).getName()).sorted().collect(Collectors.toList()));
      assertTrue(selected.inputSplits(metaClient, null, false).isEmpty());
      assertFalse(probes.isEmpty());
      assertTrue(probes.stream().allMatch(file -> file.getParent().getName().equals("par1")), probes::toString);
    }
  }

  @Test
  void testIncrementalLookupPreservesMultipleMorLogsForOneFileGroup() throws Exception {
    String partition = "par1";
    String fileId = "file-par1";
    HoodieTableType tableType = HoodieTableType.MERGE_ON_READ;
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());
    metaClient = HoodieTestUtils.init(basePath, tableType);
    List<String> expectedNames = new ArrayList<>();
    for (String instant : Arrays.asList("001", "002")) {
      StoragePath log = new StoragePath(FileCreateUtils.createLogFile(metaClient, partition, instant, fileId, 1, 100));
      new HoodiePartitionMetadata(metaClient.getStorage(), instant, metaClient.getBasePath(),
          log.getParent(), Option.empty()).trySave(partition);
      expectedNames.add(log.getName());
      HoodieCommitMetadata metadata = new HoodieCommitMetadata();
      metadata.setOperationType(WriteOperationType.UPSERT);
      addFileToCommit(metadata, partition, fileId, log);
      writeFixtureCommit(tableType, instant, metadata);
      metaClient.reloadActiveTimeline();
    }
    String firstCompletionTime = metaClient.getActiveTimeline().getCommitsTimeline()
        .filterCompletedInstants().firstInstant().get().getCompletionTime();
    conf.set(FlinkOptions.READ_START_COMMIT, firstCompletionTime);
    IncrementalInputSplits selected = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE)
        .partitionPruner(partitions -> Collections.singleton(partition))
        .build();
    for (IncrementalInputSplits.Result result :
        Arrays.asList(selected.inputSplits(metaClient, false), selected.inputSplits(metaClient, null, false))) {
      List<MergeOnReadInputSplit> splits = result.getInputSplits();
      assertEquals(1, splits.size());
      assertEquals(expectedNames.stream().sorted().collect(Collectors.toList()),
          splits.get(0).getLogPaths().get().stream().map(path -> new StoragePath(path).getName())
              .sorted().collect(Collectors.toList()));
    }
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testIncrementalSplitsExcludeCdcLogs(HoodieTableType tableType) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.TEN.versionCode());
    conf.set(FlinkOptions.CDC_ENABLED, true);
    metaClient = StreamerUtil.initTableIfNotExists(conf);

    String partition = "par1";
    String instant = "001";
    String fileId = "file-1";
    StoragePath baseFile = new StoragePath(FileCreateUtils.createBaseFile(metaClient, partition, instant, fileId));
    StoragePath partitionPath = baseFile.getParent();
    HoodieStorage storage = metaClient.getStorage();
    new HoodiePartitionMetadata(storage, instant, metaClient.getBasePath(), partitionPath, Option.empty()).trySave(partition);
    String inlineCdc = "." + fileId + "_" + instant + ".log.1_1-0-1.cdc";
    String logPrefix = fileId + "_1-0-1_" + instant + "_1";
    storage.createNewFile(new StoragePath(partitionPath, inlineCdc));
    storage.createNewFile(new StoragePath(partitionPath, logPrefix + ".cdc.parquet"));
    List<String> expectedLogs = tableType == HoodieTableType.MERGE_ON_READ
        ? List.of(logPrefix + ".log.parquet", logPrefix + ".deletes.parquet") : Collections.emptyList();
    for (String log : expectedLogs) {
      storage.createNewFile(new StoragePath(partitionPath, log));
    }
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.setOperationType(tableType == HoodieTableType.MERGE_ON_READ ? WriteOperationType.COMPACT : WriteOperationType.UPSERT);
    addFileToCommit(metadata, partition, fileId, baseFile);
    FileCreateUtils.createCommit(metaClient, metaClient.getCommitMetadataSerDe(), instant, Option.of(metadata));
    metaClient.reloadActiveTimeline();

    conf.set(FlinkOptions.CDC_ENABLED, false);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    IncrementalInputSplits planner = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE).build();
    for (HoodieContinuousSplitBatch batch : List.of(planner.batchHoodieSourceSplits(metaClient, false),
        planner.inputHoodieSourceSplits(metaClient, null, false))) {
      assertEquals(1, batch.getSplits().size());
      HoodieSourceSplit split = batch.getSplits().iterator().next();
      assertEquals(baseFile.getName(), new StoragePath(split.getBasePath().get()).getName());
      assertEquals(expectedLogs, split.getLogPaths().get().stream()
          .map(path -> new StoragePath(path).getName()).collect(Collectors.toList()));
    }
  }

  private static void addFileToCommit(HoodieCommitMetadata metadata, String partition, String fileId, StoragePath file) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setFileId(fileId);
    stat.setPartitionPath(partition);
    stat.setPath(partition + "/" + file.getName());
    stat.setFileSizeInBytes(100L);
    metadata.addWriteStat(partition, stat);
  }

  private void writeFixtureCommit(HoodieTableType tableType, String instant, HoodieCommitMetadata metadata) throws Exception {
    if (tableType == HoodieTableType.COPY_ON_WRITE) {
      FileCreateUtils.createCommit(metaClient, metaClient.getCommitMetadataSerDe(), instant, Option.of(metadata));
    } else {
      FileCreateUtils.createDeltaCommit(metaClient, metaClient.getCommitMetadataSerDe(), instant, Option.empty(), metadata);
    }
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableType.class)
  void testInputSplitsWithPartitionStatsPruner(HoodieTableType tableType) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      // enable CSI for MOR table to collect col stats for delta write stats,
      // which will be used to construct partition stats then.
      conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    }
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient = StreamerUtil.createMetaClient(conf);

    // uuid > 'id5' and age < 30, only column stats of 'par3' matches the filter.
    ColumnStatsProbe columnStatsProbe =
        ColumnStatsProbe.newInstance(Arrays.asList(
            CallExpression.permanent(
                FunctionIdentifier.of("greaterThan"),
                BuiltInFunctionDefinitions.GREATER_THAN,
                Arrays.asList(
                    new FieldReferenceExpression("uuid", DataTypes.STRING(), 0, 0),
                    new ValueLiteralExpression("id5", DataTypes.STRING().notNull())
                ),
                DataTypes.BOOLEAN()),
            CallExpression.permanent(
                FunctionIdentifier.of("lessThan"),
                BuiltInFunctionDefinitions.LESS_THAN,
                Arrays.asList(
                    new FieldReferenceExpression("age", DataTypes.INT(), 2, 2),
                    new ValueLiteralExpression(30, DataTypes.INT().notNull())
                ),
                DataTypes.BOOLEAN())));

    PartitionPruners.PartitionPruner partitionPruner =
        PartitionPruners.builder().rowType(TestConfigurations.ROW_TYPE).basePath(basePath).metaClient(metaClient).conf(conf).columnStatsProbe(columnStatsProbe).build();
    assertEquals(Collections.singleton("par3"), partitionPruner.filter(Arrays.asList("par1", "par2", "par3", "par4")));
    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .partitionPruner(partitionPruner)
        .build();
    IncrementalInputSplits.Result result = iis.inputSplits(metaClient, null, false);
    List<String> partitions = getFilteredPartitions(result);
    assertEquals(Collections.singletonList("par3"), partitions);

    PartitionPruners.PartitionPruner chainedPruner = PartitionPruners.builder()
        .rowType(TestConfigurations.ROW_TYPE).basePath(basePath).metaClient(metaClient).conf(conf)
        .columnStatsProbe(columnStatsProbe).candidatePartitions(Arrays.asList("par1", "par3")).build();
    IncrementalInputSplits chainedSplits = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE).partitionPruner(chainedPruner).build();
    assertEquals(Collections.singletonList("par3"), getFilteredPartitions(chainedSplits.inputSplits(metaClient, null, false)));
  }

  @Test
  void testInputSplitsWithSpeedLimit() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_CLUSTERING, true);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_COMPACT, true);
    conf.set(FlinkOptions.READ_COMMITS_LIMIT, 1);
    // insert data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieTimeline commitsTimeline = metaClient.reloadActiveTimeline()
            .filter(hoodieInstant -> hoodieInstant.getAction().equals(HoodieTimeline.COMMIT_ACTION));
    HoodieInstant firstInstant = commitsTimeline.firstInstant().get();
    IncrementalInputSplits iis = IncrementalInputSplits.builder()
            .conf(conf)
            .path(new Path(basePath))
            .rowType(TestConfigurations.ROW_TYPE)
            .partitionPruner(null)
            .build();
    IncrementalInputSplits.Result result = iis.inputSplits(metaClient, firstInstant.getCompletionTime(), false);

    String minStartCommit = result.getInputSplits().stream()
            .map(split -> split.getInstantRange().get().getStartInstantOpt().get())
            .min((commit1,commit2) -> compareTimestamps(commit1, LESSER_THAN, commit2) ? 1 : 0)
            .orElse(null);
    String maxEndCommit = result.getInputSplits().stream()
            .map(split -> split.getInstantRange().get().getEndInstantOpt().get())
            .max((commit1,commit2) -> compareTimestamps(commit1, GREATER_THAN, commit2) ? 1 : 0)
            .orElse(null);
    assertEquals(0, intervalBetween2Instants(commitsTimeline, minStartCommit, maxEndCommit), "Should read 1 instant");
  }

  @Test
  void testInputSplitsForSplitLastCommit() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_CLUSTERING, true);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_COMPACT, true);
    conf.set(FlinkOptions.OPERATION, WriteOperationType.INSERT.value());

    // insert data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieTimeline commitsTimeline =
        metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    List<HoodieInstant> instants = commitsTimeline.getInstants();
    String lastInstant = commitsTimeline.lastInstant().map(HoodieInstant::requestedTime).get();
    List<HoodieCommitMetadata> metadataList = instants.stream()
        .map(instant -> WriteProfiles.getCommitMetadata(tableName, new Path(basePath), instant,
            commitsTimeline)).collect(Collectors.toList());
    List<StoragePathInfo> pathInfoList = WriteProfiles.getFilesFromMetadata(
        new Path(basePath), (org.apache.hadoop.conf.Configuration) metaClient.getStorageConf().unwrap(),
        metadataList, metaClient.getTableType());
    HoodieTableFileSystemView fileSystemView =
        new HoodieTableFileSystemView(metaClient, commitsTimeline, pathInfoList);
    Map<String, String> fileIdToBaseInstant = fileSystemView.getAllFileSlices("par1")
        .collect(Collectors.toMap(FileSlice::getFileId, FileSlice::getBaseInstantTime));

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
            .conf(conf)
            .path(new Path(basePath))
            .rowType(TestConfigurations.ROW_TYPE)
            .partitionPruner(null)
            .build();
    IncrementalInputSplits.Result result = iis.inputSplits(metaClient, null, false);
    result.getInputSplits().stream().filter(split -> fileIdToBaseInstant.containsKey(split.getFileId()))
            .forEach(split -> assertEquals(fileIdToBaseInstant.get(split.getFileId()), split.getLatestCommit()));
    assertTrue(result.getInputSplits().stream().anyMatch(split -> split.getLatestCommit().equals(lastInstant)),
            "Some input splits' latest commit time should equal to the last instant");
    assertTrue(result.getInputSplits().stream().anyMatch(split -> !split.getLatestCommit().equals(lastInstant)),
            "The input split latest commit time does not always equal to last instant");
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private static Stream<Arguments> partitionEvaluators() {
    FieldReferenceExpression partitionFieldRef = new FieldReferenceExpression("partition", DataTypes.STRING(), 0, 0);
    // `partition` != 'par3'
    ExpressionEvaluators.Evaluator notEqualTo = ExpressionEvaluators.NotEqualTo.getInstance()
        .bindVal(new ValueLiteralExpression("par3"))
        .bindFieldReference(partitionFieldRef);

    // `partition` >= 'par2'
    ExpressionEvaluators.Evaluator greaterThan = ExpressionEvaluators.GreaterThanOrEqual.getInstance()
        .bindVal(new ValueLiteralExpression("par2"))
        .bindFieldReference(partitionFieldRef);

    // `partition` != 'par3' and `partition` >= 'par2'
    ExpressionEvaluators.Evaluator and = ExpressionEvaluators.And.getInstance()
        .bindEvaluator(greaterThan, notEqualTo);

    // `partition` in ('par1', 'par4')
    ExpressionEvaluators.In in = ExpressionEvaluators.In.getInstance();
    in.bindFieldReference(partitionFieldRef);
    in.bindVals("par1", "par4");

    // `partition` is not null
    ExpressionEvaluators.IsNotNull isNotNull = ExpressionEvaluators.IsNotNull.getInstance();
    isNotNull.bindFieldReference(partitionFieldRef);

    // `partition` is null
    ExpressionEvaluators.IsNull isNull = ExpressionEvaluators.IsNull.getInstance();
    isNull.bindFieldReference(partitionFieldRef);

    Object[][] data = new Object[][] {
        {notEqualTo, Arrays.asList("par1", "par2", "par4")},
        {greaterThan, Arrays.asList("par2", "par3", "par4")},
        {and, Arrays.asList("par2", "par4")},
        {in, Arrays.asList("par1", "par4")},
        {isNotNull, Arrays.asList("par1", "par2", "par3", "par4")},
        {isNull, Arrays.asList(PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH)}};
    return Stream.of(data).map(Arguments::of);
  }

  private List<String> getFilteredPartitions(IncrementalInputSplits.Result result) {
    List<String> partitions = new ArrayList<>();
    result.getInputSplits().forEach(split -> {
      split.getBasePath().map(path -> {
        String[] pathParts = path.split("/");
        partitions.add(pathParts[pathParts.length - 2]);
        return null;
      });
      split.getLogPaths().map(paths -> {
        paths.forEach(path -> {
          String[] pathParts = path.split("/");
          partitions.add(pathParts[pathParts.length - 2]);
        });
        return null;
      });
    });
    return partitions;
  }

  private Integer intervalBetween2Instants(HoodieTimeline timeline, String instant1, String instant2) {
    Integer idxInstant1 = getInstantIdxInTimeline(timeline, instant1);
    Integer idxInstant2 = getInstantIdxInTimeline(timeline, instant2);
    return (idxInstant1 != -1 && idxInstant2 != -1) ? Math.abs(idxInstant1 - idxInstant2) : -1;
  }

  private Integer getInstantIdxInTimeline(HoodieTimeline timeline, String instant) {
    List<HoodieInstant> instants = timeline.getInstants();
    return IntStream.range(0, instants.size())
            .filter(i -> instants.get(i).requestedTime().equals(instant))
            .findFirst()
            .orElse(-1);
  }

  @Test
  void testInputHoodieSourceSplits() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    metaClient.reloadActiveTimeline();
    HoodieTimeline commitsTimeline = metaClient.getActiveTimeline()
        .filter(hoodieInstant -> hoodieInstant.getAction().equals(HoodieTimeline.COMMIT_ACTION));
    HoodieInstant firstInstant = commitsTimeline.firstInstant().get();

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    // Test inputHoodieSourceSplits method
    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.inputHoodieSourceSplits(metaClient, firstInstant.getCompletionTime(), false);

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getSplits(), "Splits should not be null");
    assertNotNull(result.getOffset(), "To instant should not be null");
  }

  @Test
  void testInputHoodieSourceSplitsWithNullStartInstant() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    // Test with null start instant (should read from earliest)
    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.inputHoodieSourceSplits(metaClient, null, false);

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getSplits(), "Splits should not be null");
  }

  @Test
  void testInputHoodieSourceSplitsWithNoNewInstants() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    metaClient.reloadActiveTimeline();
    HoodieTimeline commitsTimeline = metaClient.getActiveTimeline()
        .filter(hoodieInstant -> hoodieInstant.getAction().equals(HoodieTimeline.COMMIT_ACTION));
    String lastInstant = commitsTimeline.lastInstant().get().getCompletionTime();

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    // Query with the last instant - should return empty since there's nothing new
    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.inputHoodieSourceSplits(metaClient, lastInstant, false);

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getSplits(), "Splits should not be null");
  }

  @Test
  void testInputHoodieSourceSplitsConvertToHoodieSourceSplit() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.inputHoodieSourceSplits(metaClient, null, false);

    // Verify that splits are converted to HoodieSourceSplit type
    result.getSplits().forEach(split -> {
      assertTrue(split instanceof org.apache.hudi.source.split.HoodieSourceSplit,
          "Split should be of type HoodieSourceSplit");
      assertNotNull(split.splitId(), "Split ID should not be null");
    });
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableType.class)
  void testInputHoodieSourceSplitsWithDifferentTableTypes(HoodieTableType tableType) throws Exception {
    metaClient = HoodieTestUtils.init(basePath, tableType);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.inputHoodieSourceSplits(metaClient, null, false);

    assertNotNull(result, "Result should not be null for table type: " + tableType);
    assertNotNull(result.getSplits(), "Splits should not be null for table type: " + tableType);
  }

  @Test
  void testBatchHoodieSourceSplitsWithCDCEnabled() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    conf.set(FlinkOptions.CHANGELOG_ENABLED, true);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.batchHoodieSourceSplits(metaClient, true);

    assertNotNull(result, "Batch result with CDC should not be null");
    assertNotNull(result.getSplits(), "Batch splits with CDC should not be null");
  }

  @ParameterizedTest
  @MethodSource("cdcPartitionSelections")
  void testCdcPrunesPartitionsBeforeListing(List<String> candidates, Map<String, HoodieCDCInferenceCase> expectedChanges,
                                           Set<String> expectedListings) throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    HoodieCommitMetadata insert = new HoodieCommitMetadata();
    insert.setOperationType(WriteOperationType.INSERT);
    StoragePath oldFile = new StoragePath(FileCreateUtils.createBaseFile(metaClient, "replaced", "001", "old"));
    addFileToCommit(insert, "replaced", "old", oldFile);
    writeFixtureCommit(HoodieTableType.COPY_ON_WRITE, "001", insert);

    // Only the replace commit is in range. Its write stats do not mention the replaced partition.
    HoodieReplaceCommitMetadata replace = new HoodieReplaceCommitMetadata();
    replace.setOperationType(WriteOperationType.INSERT_OVERWRITE_TABLE);
    replace.addReplaceFileId("replaced", "old");
    StoragePath newFile = new StoragePath(FileCreateUtils.createBaseFile(metaClient, "inserted", "002", "new"));
    addFileToCommit(replace, "inserted", "new", newFile);
    FileCreateUtils.createReplaceCommit(metaClient, metaClient.getCommitMetadataSerDe(), "002", replace);
    HoodieInstant last = metaClient.reloadActiveTimeline().filterCompletedInstants().lastInstant().get();
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_START_COMMIT, last.getCompletionTime());

    // Return the same metadata instance so mutations during extraction remain visible to the caller.
    String metadataBeforePlanning = replace.toJsonString();
    HoodieActiveTimeline timeline = spy(metaClient.getActiveTimeline());
    doReturn(replace).when(timeline).readReplaceCommitMetadata(last);
    HoodieStorage storage = spy(metaClient.getStorage());
    metaClient = spy(metaClient);
    doReturn(storage).when(metaClient).getStorage();
    doReturn(timeline).when(metaClient).getActiveTimeline();
    IncrementalInputSplits planner = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE)
        .partitionPruner(PartitionPruners.builder().candidatePartitions(candidates).build())
        .build();
    IncrementalInputSplits.Result result = planner.inputSplits(metaClient, true);
    verify(timeline, atLeastOnce()).readReplaceCommitMetadata(last);
    assertEquals(metadataBeforePlanning, replace.toJsonString());
    assertEquals(last.requestedTime(), result.getEndInstant());
    Map<String, HoodieCDCInferenceCase> changes = new HashMap<>();
    for (MergeOnReadInputSplit split : result.getInputSplits()) {
      HoodieCDCFileSplit[] fileChanges = ((CdcInputSplit) split).getChanges();
      assertEquals(1, fileChanges.length);
      changes.put(split.getPartitionPath(), fileChanges[0].getCdcInferCase());
    }
    assertEquals(expectedChanges.size(), result.getInputSplits().size());
    assertEquals(expectedChanges, changes);
    for (String partition : Arrays.asList("inserted", "replaced")) {
      verify(storage, times(expectedListings.contains(partition) ? 1 : 0))
          .listDirectEntries(new StoragePath(metaClient.getBasePath(), partition));
    }
  }

  private static Stream<Arguments> cdcPartitionSelections() {
    HoodieCDCInferenceCase insert = HoodieCDCInferenceCase.BASE_FILE_INSERT;
    HoodieCDCInferenceCase replace = HoodieCDCInferenceCase.REPLACE_COMMIT;
    return Stream.of(
        Arguments.of(null, Map.of("inserted", insert, "replaced", replace), Set.of("inserted", "replaced")),
        Arguments.of(List.of("replaced"), Map.of("replaced", replace), Set.of("replaced")),
        Arguments.of(List.of("inserted"), Map.of("inserted", insert), Collections.emptySet()),
        Arguments.of(List.of("missing"), Collections.emptyMap(), Collections.emptySet()));
  }

  @Test
  void testOrderingOfCDCInputSplitsWithEagerFlushing() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.MERGE_ON_READ);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.WRITE_BATCH_SIZE, BATCH_SIZE_MB);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT_DUPLICATES, 1, conf);

    String firstCommit = TestUtils.getFirstCompleteInstant(basePath);
    conf.set(FlinkOptions.READ_START_COMMIT, firstCommit);

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    List<MergeOnReadInputSplit> splits = iis.inputSplits(metaClient, true).getInputSplits();
    assertEquals(1, splits.size());
    assertInstanceOf(CdcInputSplit.class, splits.get(0));
    CdcInputSplit cdcInputSplit = (CdcInputSplit) splits.get(0);

    // there are two cdc file splits since eager flushing happens.
    HoodieCDCFileSplit[] cdcFileSplits = cdcInputSplit.getChanges();
    assertEquals(2, cdcFileSplits.length);
    // instant fields for these two splits are the same
    assertEquals(cdcFileSplits[0].getInstant(), cdcFileSplits[1].getInstant());
    assertEquals(HoodieCDCInferenceCase.LOG_FILE, cdcFileSplits[0].getCdcInferCase());
    assertEquals(HoodieCDCInferenceCase.LOG_FILE, cdcFileSplits[1].getCdcInferCase());
    // validate the order of splits with same instant
    assertTrue(cdcFileSplits[0].getBeforeFileSlice().isPresent());
    assertTrue(cdcFileSplits[1].getBeforeFileSlice().isPresent());
    assertTrue(cdcFileSplits[0].getCdcFiles().get(0).compareTo(cdcFileSplits[1].getCdcFiles().get(0)) < 0);
  }

  @Test
  void testBatchHoodieSourceSplitsWithEmptyTable() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);

    // Don't write any data - test with empty table
    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.batchHoodieSourceSplits(metaClient, false);

    assertNotNull(result, "Batch result for empty table should not be null");
    assertNotNull(result.getSplits(), "Batch splits for empty table should not be null");
    assertTrue(result.getSplits().isEmpty(), "Batch splits for empty table should be empty");
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableType.class)
  void testBatchHoodieSourceSplitsWithDifferentTableTypes(HoodieTableType tableType) throws Exception {
    metaClient = HoodieTestUtils.init(basePath, tableType);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    IncrementalInputSplits iis = IncrementalInputSplits.builder()
        .conf(conf)
        .path(new Path(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .build();

    org.apache.hudi.source.split.HoodieContinuousSplitBatch result =
        iis.batchHoodieSourceSplits(metaClient, false);

    assertNotNull(result, "Batch result should not be null for table type: " + tableType);
    assertNotNull(result.getSplits(), "Batch splits should not be null for table type: " + tableType);
    assertFalse(result.getSplits().isEmpty(), "Batch splits should not be empty for table type: " + tableType);
  }

  @Test
  @SuppressWarnings("unchecked")
  void testMergeListHandlesEmptyAndPopulatedInputs() throws Exception {
    Method mergeList = IncrementalInputSplits.class.getDeclaredMethod("mergeList", List.class, List.class);
    mergeList.setAccessible(true);

    assertEquals(List.of(1), mergeList.invoke(null, Collections.emptyList(), List.of(1)));
    assertEquals(List.of(1), mergeList.invoke(null, List.of(1), Collections.emptyList()));
    assertEquals(List.of(1, 2), mergeList.invoke(null, List.of(1), List.of(2)));
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableType.class)
  void testInputSplitsWithDirectoryBatchedExistenceCheck(HoodieTableType tableType) throws Exception {
    metaClient = HoodieTestUtils.init(basePath, tableType);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();
    String firstCommitCompletionTime = metaClient.getActiveTimeline().getCommitsTimeline()
        .filterCompletedInstants().firstInstant().get().getCompletionTime();
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    metaClient.reloadActiveTimeline();

    Configuration batchedConf = conf.clone();
    batchedConf.set(FlinkOptions.READ_FILE_EXISTENCE_CHECK_LIST_THRESHOLD, 1);
    batchedConf.set(FlinkOptions.READ_FILE_EXISTENCE_CHECK_PARALLELISM, 2);

    // Streaming incremental path (ignoreMissingFiles = true)
    IncrementalInputSplits defaultSplits = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE).build();
    IncrementalInputSplits batchedSplits = IncrementalInputSplits.builder()
        .conf(batchedConf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE).build();

    IncrementalInputSplits.Result defaultStreaming = defaultSplits.inputSplits(metaClient, firstCommitCompletionTime, false);
    IncrementalInputSplits.Result batchedStreaming = batchedSplits.inputSplits(metaClient, firstCommitCompletionTime, false);
    assertFalse(defaultStreaming.getInputSplits().isEmpty());
    assertEquals(splitDescriptors(defaultStreaming.getInputSplits()), splitDescriptors(batchedStreaming.getInputSplits()));

    // Bounded incremental path (ignoreMissingFiles = false)
    conf.set(FlinkOptions.READ_START_COMMIT, firstCommitCompletionTime);
    batchedConf.set(FlinkOptions.READ_START_COMMIT, firstCommitCompletionTime);
    IncrementalInputSplits defaultBatchSplits = IncrementalInputSplits.builder()
        .conf(conf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE).build();
    IncrementalInputSplits batchedBatchSplits = IncrementalInputSplits.builder()
        .conf(batchedConf).path(new Path(basePath)).rowType(TestConfigurations.ROW_TYPE).build();

    IncrementalInputSplits.Result defaultBatch = defaultBatchSplits.inputSplits(metaClient, false);
    IncrementalInputSplits.Result batchedBatch = batchedBatchSplits.inputSplits(metaClient, false);
    assertFalse(defaultBatch.getInputSplits().isEmpty());
    assertEquals(splitDescriptors(defaultBatch.getInputSplits()), splitDescriptors(batchedBatch.getInputSplits()));
  }

  private static List<String> splitDescriptors(List<MergeOnReadInputSplit> splits) {
    return splits.stream()
        .map(split -> split.getFileId()
            + "|" + split.getBasePath().orElse("")
            + "|" + split.getLogPaths()
                .map(paths -> paths.stream().sorted().collect(Collectors.joining(",")))
                .orElse(""))
        .sorted()
        .collect(Collectors.toList());
  }
}
