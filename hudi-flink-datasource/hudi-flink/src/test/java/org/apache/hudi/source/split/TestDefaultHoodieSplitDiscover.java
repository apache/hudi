/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.source.split;

import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.client.common.HoodieFlinkEngineContext;
import org.apache.hudi.client.timeline.TimelineArchiverV2;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieTimelineTimeZone;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.Types;
import org.apache.hudi.common.schema.internal.io.FileBasedInternalSchemaStorageManager;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.cdc.HoodieCDCFileSplit;
import org.apache.hudi.common.table.cdc.HoodieCDCInferenceCase;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.timeline.HoodieArchivedTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstantTimeGenerator;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.SplitLagInfo;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.UndiscoveredCommits;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestUtils;

import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import java.io.File;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test cases for {@link DefaultHoodieSplitDiscover}.
 */
public class TestDefaultHoodieSplitDiscover extends HoodieCommonTestHarness {

  @BeforeEach
  void init() {
    initPath();
  }

  @Test
  void testDiscoverSplitsWithNoNewInstants() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    metaClient.reloadActiveTimeline();
    HoodieTimeline commitsTimeline = metaClient.getActiveTimeline()
        .filter(hoodieInstant -> hoodieInstant.getAction().equals(HoodieTimeline.COMMIT_ACTION));
    String lastInstant = commitsTimeline.lastInstant().get().getCompletionTime();

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    // Query with the last instant - should return empty or minimal splits
    HoodieContinuousSplitBatch result = discover.discoverSplits(lastInstant);

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getSplits(), "Splits should not be null");
  }

  @Test
  void testDiscoverSplitsWithNewInstants() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);

    // Insert initial data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    metaClient.reloadActiveTimeline();
    HoodieTimeline commitsTimeline = metaClient.getActiveTimeline()
        .filter(hoodieInstant -> hoodieInstant.getAction().equals(HoodieTimeline.COMMIT_ACTION));
    HoodieInstant firstInstant = commitsTimeline.firstInstant().get();

    // Insert more data to create new instants
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    metaClient.reloadActiveTimeline();

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    // Discover splits after the first instant
    HoodieContinuousSplitBatch result = discover.discoverSplits(firstInstant.getCompletionTime());

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getSplits(), "Splits should not be null");
    assertNotNull(result.getOffset(), "To instant should not be null");
  }

  @Test
  void testDiscoverSplitsFromEarliest() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    // Discover splits from null (earliest)
    HoodieContinuousSplitBatch result = discover.discoverSplits(null);

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getSplits(), "Splits should not be null");
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableType.class)
  void testDiscoverSplitsWithDifferentTableTypes(HoodieTableType tableType) throws Exception {
    metaClient = HoodieTestUtils.init(basePath, tableType);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    HoodieContinuousSplitBatch result = discover.discoverSplits(null);

    assertNotNull(result, "Result should not be null for table type: " + tableType);
    assertNotNull(result.getSplits(), "Splits should not be null for table type: " + tableType);
  }

  @Test
  void testDiscoverSplitsReturnsCorrectInstantRange() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);

    // Insert multiple commits
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    metaClient.reloadActiveTimeline();
    HoodieTimeline commitsTimeline = metaClient.getActiveTimeline()
        .filter(hoodieInstant -> hoodieInstant.getAction().equals(HoodieTimeline.COMMIT_ACTION));
    HoodieInstant firstInstant = commitsTimeline.firstInstant().get();
    String firstCompletionTime = firstInstant.getCompletionTime();

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    HoodieContinuousSplitBatch result = discover.discoverSplits(firstCompletionTime);

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getOffset(), "To instant should not be null");
  }

  @Test
  void testDiscoverSplitsWithSkipOptions() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.MERGE_ON_READ);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_MERGE_ON_READ);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_COMPACT, true);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_CLUSTERING, true);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieScanContext scanContext = createScanContextWithSkipOptions(conf, true, true, false);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    HoodieContinuousSplitBatch result = discover.discoverSplits(scanContext.getStartInstant());

    assertNotNull(result, "Result should not be null");
    assertNotNull(result.getSplits(), "Splits should not be null");
  }

  @Test
  void testDiscoverSplitsConstructor() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    assertNotNull(discover, "Discover instance should not be null");
  }

  @Test
  void testDiscoverSplitsWhenTableIsCreatedAfterFirstPoll() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

    HoodieContinuousSplitBatch beforeWrite = discover.discoverSplits(null);
    assertTrue(beforeWrite.getSplits().isEmpty());
    assertTrue(beforeWrite.getOffset().isEmpty());
    assertNull(beforeWrite.getReaderTableState());

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    HoodieContinuousSplitBatch afterWrite = discover.discoverSplits(null);
    assertFalse(afterWrite.getSplits().isEmpty());
    assertEquals(TestUtils.getLastCompleteInstant(basePath), afterWrite.getEndInstant());
    assertEquals(conf.get(FlinkOptions.TABLE_NAME), afterWrite.getReaderTableState().getTableConfig().getTableName());
    HoodieContinuousSplitBatch noNewData = discover.discoverSplits(afterWrite.getOffset());
    assertTrue(noNewData.getSplits().isEmpty());
    assertNull(noNewData.getReaderTableState());
  }

  @ParameterizedTest
  @CsvSource({", true", "false, true", "true, false"})
  void testSkipsUnusedSchemaHistory(String schemaOnRead, boolean resolvesSchemaVersions) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    if (schemaOnRead != null) {
      conf.setString(HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key(), schemaOnRead);
    }
    HoodieTableMetaClient planningClient = Mockito.spy(HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE));
    HoodieScanContext.builder().conf(conf).resolvesSchemaVersions(resolvesSchemaVersions).build().captureReaderTableState(planningClient);
    verify(planningClient, never()).getStorage();
  }

  @Test
  void testBaseFileSchemaHistoryIsFrozenAtDiscovery() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.setString(HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key(), "true");
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    // DataStream callers can supply a schema-aware reader without explicitly requesting history.
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(HoodieScanContext.builder()
        .conf(conf).path(new StoragePath(basePath)).rowType(TestConfigurations.ROW_TYPE).build());
    FileBasedInternalSchemaStorageManager history = new FileBasedInternalSchemaStorageManager(metaClient);

    HoodieTestTable table = HoodieTestTable.of(metaClient);
    String firstCommit = "20240101000000000";
    table.doWriteOperation(firstCommit, WriteOperationType.INSERT, List.of("par1"), 1);
    InternalSchema initial = schemaAt(firstCommit, "old_name");
    history.persistHistorySchemaStr(firstCommit, SerDeHelper.toJson(Collections.singletonList(initial)));
    HoodieContinuousSplitBatch first = discover.discoverSplits(null);

    String secondCommit = "20240101000001000";
    table.doWriteOperation(secondCommit, WriteOperationType.INSERT, List.of("par2"), 1);
    InternalSchema renamed = schemaAt(secondCommit, "new_name");
    history.persistHistorySchemaStr(secondCommit, SerDeHelper.toJson(Arrays.asList(initial, renamed)));
    HoodieContinuousSplitBatch second = discover.discoverSplits(first.getOffset());

    long version = Long.parseLong(secondCommit);
    assertEquals(initial, first.getReaderTableState().getInternalSchema(version));
    assertEquals(renamed, second.getReaderTableState().getInternalSchema(version));
  }

  private static InternalSchema schemaAt(String commit, String fieldName) {
    return new InternalSchema(Long.parseLong(commit), Types.RecordType.get(
        Collections.singletonList(Types.Field.get(1, true, fieldName, Types.LongType.get()))));
  }

  @Test
  void testLazyMetaClientInitialization() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);

    // Insert test data
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    // First call should initialize metaClient and discover splits
    HoodieContinuousSplitBatch result1 = discover.discoverSplits(null);
    assertNotNull(result1, "First result should not be null");

    // Second call should reuse the same metaClient
    HoodieContinuousSplitBatch result2 = discover.discoverSplits(null);
    assertNotNull(result2, "Second result should not be null");
  }

  @Test
  void testDiscoverSplitsHandlesNullMetaClientGracefully() throws Exception {
    // Use a directory that exists but is not a Hudi table
    String emptyPath = basePath + "/empty_dir";
    new File(emptyPath).mkdirs();

    Configuration conf = TestConfigurations.getDefaultConf(emptyPath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);

    HoodieScanContext scanContext = createScanContext(conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        scanContext);

    // Should handle null metaClient gracefully and return empty batch
    HoodieContinuousSplitBatch result = discover.discoverSplits("20230101000000");

    assertNotNull(result, "Result should not be null even with null metaClient");
    assertNotNull(result.getSplits(), "Splits should not be null");
  }

  @Test
  void testLagInfoComesFromTheCommitsThatWroteTheFileGroup() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    // the second commit only writes par1
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT.subList(0, 2), conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    HoodieContinuousSplitBatch batch = discover.discoverSplits(commits.get(0).getCompletionTime());
    assertEquals(2, batch.getActiveCommitCount());
    Collection<HoodieSourceSplit> splits = batch.getSplits();

    Map<String, SplitLagInfo> lagInfos = discover.getSplitLagInfo(splits);

    assertFalse(splits.isEmpty());
    for (HoodieSourceSplit split : splits) {
      SplitLagInfo lagInfo = lagInfos.get(split.trackingKey());
      boolean par1 = split.getPartitionPath().equals("par1");
      assertEquals(toInstant((par1 ? commits.get(1) : commits.get(2)).getCompletionTime()), lagInfo.getOldestCompletionTime());
      Set<String> expectedCommits = par1
          ? new HashSet<>(Arrays.asList(commits.get(1).requestedTime(), commits.get(2).requestedTime()))
          : Collections.singleton(commits.get(2).requestedTime());
      assertEquals(expectedCommits, lagInfo.getCommits());
    }
  }

  @Test
  void testLagInfoOfSplitsOfTheSameFileGroupFromSeveralBatches() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_COMMITS_LIMIT, 1);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    HoodieContinuousSplitBatch firstBatch = discover.discoverSplits(commits.get(0).getCompletionTime());
    HoodieContinuousSplitBatch secondBatch = discover.discoverSplits(firstBatch.getOffset());
    List<HoodieSourceSplit> splits = new ArrayList<>(firstBatch.getSplits());
    splits.addAll(secondBatch.getSplits());

    Map<String, SplitLagInfo> lagInfos = discover.getSplitLagInfo(splits);

    for (HoodieSourceSplit split : firstBatch.getSplits()) {
      assertEquals(
          new SplitLagInfo(Collections.singleton(commits.get(1).requestedTime()), toInstant(commits.get(1).getCompletionTime())),
          lagInfos.get(split.trackingKey()));
    }
    for (HoodieSourceSplit split : secondBatch.getSplits()) {
      assertEquals(
          new SplitLagInfo(Collections.singleton(commits.get(2).requestedTime()), toInstant(commits.get(2).getCompletionTime())),
          lagInfos.get(split.trackingKey()));
    }
  }

  @Test
  void testLagInfoOfSnapshotSplitsReadTheirLatestCommit() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    HoodieInstant commit = getCompletedCommits().get(0);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    Collection<HoodieSourceSplit> splits = discover.discoverSplits(null).getSplits();

    Map<String, SplitLagInfo> lagInfos = discover.getSplitLagInfo(splits);

    assertFalse(splits.isEmpty());
    for (HoodieSourceSplit split : splits) {
      assertEquals(
          new SplitLagInfo(Collections.singleton(commit.requestedTime()), toInstant(commit.getCompletionTime())),
          lagInfos.get(split.trackingKey()));
    }
  }

  @Test
  void testGetUndiscoveredCommitsAfterACommitsLimitedDiscovery() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_COMMITS_LIMIT, 1);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    HoodieContinuousSplitBatch result = discover.discoverSplits(commits.get(0).getCompletionTime());

    UndiscoveredCommits undiscovered = discover.getUndiscoveredCommits(result.getOffset(), false);

    assertEquals(commits.get(1).getCompletionTime(), result.getOffset());
    assertEquals(1, result.getActiveCommitCount());
    assertEquals(
        new UndiscoveredCommits(1, toInstant(commits.get(2).getCompletionTime())),
        undiscovered);
  }

  @Test
  void testGetUndiscoveredCommitsReloadsTheTimeline() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    String offset = getCompletedCommits().get(0).getCompletionTime();
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();

    UndiscoveredCommits undiscovered = discover.getUndiscoveredCommits(offset, true);

    assertEquals(
        new UndiscoveredCommits(2, toInstant(commits.get(1).getCompletionTime())),
        undiscovered);
  }

  @Test
  void testGetUndiscoveredCommitsStopAtTheEndCommit() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    conf.set(FlinkOptions.READ_END_COMMIT, commits.get(1).getCompletionTime());
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

    assertEquals(
        new UndiscoveredCommits(1, toInstant(commits.get(1).getCompletionTime())),
        discover.getUndiscoveredCommits(commits.get(0).getCompletionTime(), true));
    assertEquals(
        UndiscoveredCommits.EMPTY,
        discover.getUndiscoveredCommits(commits.get(1).getCompletionTime(), false),
        "the commits after the end commit are never read");
  }

  @ParameterizedTest
  @CsvSource({"par1, 1", "par2, 2"})
  void testLagUsesKnownCompletionWhenMetadataIsMissing(String partition, int firstWrite) throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT.subList(0, 2), conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    HoodieSourceSplit discovered = discover.discoverSplits(commits.get(0).getCompletionTime()).getSplits().stream()
        .filter(split -> split.getPartitionPath().equals(partition)).findFirst().get();
    String unknownCommit = "20000101000000000";
    Set<String> range = new HashSet<>(((InstantRange.ExactMatchRange) discovered.getInstantRange().get()).getInstants());
    range.add(unknownCommit);
    HoodieSourceSplit split = new HoodieSourceSplit(discovered.getSplitNum(), discovered.getBasePath().get(), discovered.getLogPaths(),
        discovered.getTablePath(), discovered.getPartitionPath(), discovered.getMergeType(), discovered.getLatestCommit(),
        discovered.getFileId(), Option.of(new InstantRange.ExactMatchRange(range)));

    SplitLagInfo lagInfo = discover.getSplitLagInfo(Collections.singletonList(split)).get(split.trackingKey());

    // Only par1 was written by the second commit. Both partitions must include the unknown commit.
    Set<String> expected = firstWrite == 1 ? range : new HashSet<>(Arrays.asList(unknownCommit, commits.get(2).requestedTime()));
    assertEquals(toInstant(commits.get(firstWrite).getCompletionTime()), lagInfo.getOldestCompletionTime());
    assertEquals(expected, lagInfo.getCommits());
  }

  @Test
  void testCompletionTimesUseTableTimezoneWhenTableIsCreatedAfterDiscoverStarts() throws Exception {
    TimeZone defaultZone = TimeZone.getDefault();
    try {
      Configuration conf = TestConfigurations.getDefaultConf(basePath);
      conf.set(FlinkOptions.READ_AS_STREAMING, true);
      DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

      // First poll before the table exists.
      assertTrue(discover.discoverSplits(null).getSplits().isEmpty());

      metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
      TestData.writeData(TestData.DATA_SET_INSERT, conf);
      TestData.writeData(TestData.DATA_SET_INSERT, conf);
      useUtcTimeline();
      TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
      List<HoodieInstant> commits = getCompletedCommits();

      UndiscoveredCommits undiscovered =
          discover.getUndiscoveredCommits(commits.get(0).getCompletionTime(), true);
      Instant expectedUtc = toInstant(commits.get(1).getCompletionTime(), HoodieTimelineTimeZone.UTC.getZoneId());
      assertEquals(new UndiscoveredCommits(1, expectedUtc), undiscovered);

      Collection<HoodieSourceSplit> splits = discover.discoverSplits(commits.get(0).getCompletionTime()).getSplits();
      Map<String, SplitLagInfo> lagInfos = discover.getSplitLagInfo(splits);
      assertFalse(splits.isEmpty());
      for (HoodieSourceSplit split : splits) {
        assertEquals(new SplitLagInfo(Collections.singleton(commits.get(1).requestedTime()), expectedUtc), lagInfos.get(split.trackingKey()));
      }
    } finally {
      TimeZone.setDefault(defaultZone);
    }
  }

  @Test
  void testCdcSplitLagStartsAtOldestChange() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    assertEquals(2, commits.size());

    HoodieCDCFileSplit[] changes = new HoodieCDCFileSplit[] {
        new HoodieCDCFileSplit(commits.get(0).requestedTime(), HoodieCDCInferenceCase.BASE_FILE_INSERT, "file1.parquet"),
        new HoodieCDCFileSplit(commits.get(1).requestedTime(), HoodieCDCInferenceCase.AS_IS, "file2.log")
    };
    HoodieCdcSourceSplit cdcSplit = new HoodieCdcSourceSplit(
        1, basePath, 1024L, "file-1", "par1", changes, "read_optimized", commits.get(1).requestedTime());

    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    HoodieCdcSourceSplit other = new HoodieCdcSourceSplit(
        2, basePath, 1024L, "file-2", "par1", changes, "read_optimized", commits.get(1).requestedTime());
    Map<String, SplitLagInfo> infos = discover.getSplitLagInfo(Arrays.asList(cdcSplit, other));
    SplitLagInfo lagInfo = infos.get(cdcSplit.trackingKey());
    assertSame(lagInfo, infos.get(other.trackingKey()));

    assertEquals(
        new SplitLagInfo(
            new HashSet<>(Arrays.asList(commits.get(0).requestedTime(), commits.get(1).requestedTime())),
            toInstant(commits.get(0).getCompletionTime())),
        lagInfo);
  }

  @Test
  void testSnapshotSplitUsesCompletionTimeQueryViewWithoutLoadingArchivedTimeline() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    conf.set(FlinkOptions.CLEAN_RETAIN_COMMITS, 1);
    conf.set(FlinkOptions.ARCHIVE_MIN_COMMITS, 2);
    conf.set(FlinkOptions.ARCHIVE_MAX_COMMITS, 3);

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    HoodieInstant firstCommit = getCompletedCommits().get(0);
    String firstFileId = metaClient.getActiveTimeline().readCommitMetadata(firstCommit).getWriteStats().get(0).getFileId();
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    try (HoodieFlinkWriteClient writeClient = FlinkWriteClients.createWriteClient(conf)) {
      writeClient.getHoodieTable().getMetaClient().reloadActiveTimeline();
      new TimelineArchiverV2(writeClient.getConfig(), writeClient.getHoodieTable())
          .archiveIfRequired(HoodieFlinkEngineContext.DEFAULT, true);
    }
    metaClient.reloadActiveTimeline();
    assertFalse(metaClient.getActiveTimeline().containsInstant(firstCommit.requestedTime()),
        "first commit should have been archived");

    HoodieTableMetaClient spyMetaClient = Mockito.spy(metaClient);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf)) {
      @Override
      HoodieTableMetaClient getOrCreateMetaClient() {
        return spyMetaClient;
      }
    };

    HoodieSourceSplit snapshotSplit = new HoodieSourceSplit(
        0, "base.parquet", Option.empty(), basePath, "par1", "read_optimized",
        firstCommit.requestedTime(), firstFileId, Option.empty());

    SplitLagInfo snapshotLagInfo =
        discover.getSplitLagInfo(Collections.singletonList(snapshotSplit)).get(snapshotSplit.trackingKey());

    SplitLagInfo expected = new SplitLagInfo(Collections.singleton(firstCommit.requestedTime()), toInstant(firstCommit.getCompletionTime()));
    assertEquals(expected, snapshotLagInfo);
    verify(spyMetaClient, never()).getArchivedTimeline(anyString(), anyBoolean());

    // A single-commit range also needs only the completion time.
    HoodieSourceSplit incrementalSplit = new HoodieSourceSplit(
        1, "base.parquet", Option.empty(), basePath, "par1", "read_optimized",
        firstCommit.requestedTime(), firstFileId,
        Option.of(new InstantRange.ExactMatchRange(Collections.singleton(firstCommit.requestedTime()))));

    HoodieSourceSplitSerializer serializer = new HoodieSourceSplitSerializer();
    HoodieSourceSplit restored = serializer.deserialize(serializer.getVersion(), serializer.serialize(incrementalSplit));
    Map<String, SplitLagInfo> infos = discover.getSplitLagInfo(Arrays.asList(snapshotSplit, restored));
    assertEquals(expected, infos.get(restored.trackingKey()));
    assertSame(infos.get(snapshotSplit.trackingKey()), infos.get(restored.trackingKey()));
    verify(spyMetaClient, never()).getArchivedTimeline(anyString(), anyBoolean());
  }

  @Test
  void testGetUndiscoveredCommitsWithoutOffsetReturnsNothing() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

    UndiscoveredCommits undiscovered = discover.getUndiscoveredCommits(null, true);

    assertEquals(UndiscoveredCommits.EMPTY, undiscovered);
  }

  @Test
  void testGetUndiscoveredCommitsFiltersByOffsetBeforeReadingReplaceCommitMetadata() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    assertEquals(2, commits.size());

    // Create an already-consumed replacecommit with unreadable metadata before commits.get(0)'s completion time.
    // Filtering by offset first must avoid reading its metadata even when clustering/insert-overwrite skipping is on.
    HoodieInstant consumedReplace = metaClient.getInstantGenerator().createNewInstant(
        HoodieInstant.State.COMPLETED,
        HoodieTimeline.REPLACE_COMMIT_ACTION,
        "20000101000000000",
        "20000101000000001");
    StoragePath replaceFile = new StoragePath(
        metaClient.getTimelinePath(),
        metaClient.getInstantFileNameGenerator().getFileName(consumedReplace));
    try (OutputStream out = metaClient.getStorage().create(replaceFile, true)) {
      out.write("corrupt-metadata".getBytes(StandardCharsets.UTF_8));
    }

    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(
        createScanContextWithSkipOptions(conf, false, true, true));

    UndiscoveredCommits undiscovered =
        discover.getUndiscoveredCommits(commits.get(0).getCompletionTime(), true);

    assertEquals(
        new UndiscoveredCommits(1, toInstant(commits.get(1).getCompletionTime())),
        undiscovered);
  }

  @Test
  void testUndiscoveredCommitsRespectChangelogOnlyCdc() throws Exception {
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.CDC_ENABLED.key(), "true");
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.MERGE_ON_READ, properties);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_CDC_FROM_CHANGELOG, true);
    File delta = new File(metaClient.getTimelinePath().toUri().getPath(), "20261109120000000_20261109130000000.deltacommit");
    assertTrue(delta.createNewFile());
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    assertEquals(0, discover.getUndiscoveredCommits("20261109110000000", true).getCount());
    conf.set(FlinkOptions.READ_CDC_FROM_CHANGELOG, false);
    assertEquals(1, discover.getUndiscoveredCommits("20261109110000000", false).getCount());
  }

  @Test
  void testGetUndiscoveredCommitsHandlesLegacyAndModernInstants() throws Exception {
    TimeZone defaultZone = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
    try {
      metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
      useUtcTimeline();
      Configuration conf = TestConfigurations.getDefaultConf(basePath);
      conf.set(FlinkOptions.READ_AS_STREAMING, true);

      // Legacy commit filename (no completion-time suffix) uses file mtime formatted in the JVM timezone (20:00+08 == 12:00Z).
      Instant legacyMtime = Instant.parse("2026-11-09T12:00:00Z");
      File legacyFile = new File(metaClient.getTimelinePath().toUri().getPath(), "20261109120000000.commit");
      assertTrue(legacyFile.createNewFile());
      assertTrue(legacyFile.setLastModified(legacyMtime.toEpochMilli()));

      // Modern commit filename encodes UTC completion time (13:00Z), which is later than 12:00Z even though "1300" < "2000".
      File modernFile = new File(metaClient.getTimelinePath().toUri().getPath(), "20261109130000000_20261109130000000.commit");
      assertTrue(modernFile.createNewFile());

      DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
      UndiscoveredCommits undiscovered = discover.getUndiscoveredCommits("20261109110000000", true);

      assertEquals(new UndiscoveredCommits(2, legacyMtime), undiscovered);
    } finally {
      TimeZone.setDefault(defaultZone);
    }
  }

  @Test
  void testDiscoverInterfaceDefaultsReturnEmpty() {
    HoodieContinuousSplitDiscover minimal = lastInstant -> HoodieContinuousSplitBatch.EMPTY;
    assertEquals(UndiscoveredCommits.EMPTY, minimal.getUndiscoveredCommits("20261109110000000", false));
    assertEquals(Collections.emptyMap(), minimal.getSplitLagInfo(Collections.emptyList()));
  }

  @Test
  void testLagSkipsUnselectedPartitionsOnActiveAndArchivedTimelines() throws Exception {
    HoodieInstant c1 = HoodieTestUtils.INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "20240101000001000", "20240101000001100");
    HoodieInstant c2 = HoodieTestUtils.INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "20240101000002000", "20240101000002100");
    HoodieInstant c3 = HoodieTestUtils.INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "20240101000003000", "20240101000003100");

    Set<String> accessed = new HashSet<>();
    HoodieCommitMetadata meta1 = new HoodieCommitMetadata();
    meta1.getPartitionToWriteStats().put("par1", trackingStats(accessed, "c1:par1", createWriteStat("par1", "fg-shared")));
    meta1.getPartitionToWriteStats().put("par3", trackingStats(accessed, "c1:par3", createWriteStat("par3", "fg-shared")));
    meta1.getPartitionToWriteStats().put("par4", trackingStats(accessed, "c1:par4", createWriteStat("par4", "fg-snap")));

    HoodieCommitMetadata meta2 = new HoodieCommitMetadata();
    meta2.getPartitionToWriteStats().put("par2", trackingStats(accessed, "c2:par2", createWriteStat("par2", "fg-shared")));
    meta2.getPartitionToWriteStats().put("par3", trackingStats(accessed, "c2:par3", createWriteStat("par3", "fg-shared")));
    meta2.getPartitionToWriteStats().put("par4", trackingStats(accessed, "c2:par4", createWriteStat("par4", "fg-snap")));

    HoodieCommitMetadata meta3 = new HoodieCommitMetadata();
    meta3.getPartitionToWriteStats().put("par1", trackingStats(accessed, "c3:par1", createWriteStat("par1", "fg-shared")));
    meta3.getPartitionToWriteStats().put("par2", trackingStats(accessed, "c3:par2", createWriteStat("par2", "fg-shared")));
    meta3.getPartitionToWriteStats().put("par3", trackingStats(accessed, "c3:par3", createWriteStat("par3", "fg-shared")));
    meta3.getPartitionToWriteStats().put("par4", trackingStats(accessed, "c3:par4", createWriteStat("par4", "fg-snap")));

    HoodieTimeline activeTimeline = mock(HoodieTimeline.class);
    when(activeTimeline.filterCompletedInstants()).thenReturn(activeTimeline);
    when(activeTimeline.getInstants()).thenReturn(Arrays.asList(c2, c3));
    when(activeTimeline.readCommitMetadata(c2)).thenReturn(meta2);
    when(activeTimeline.readCommitMetadata(c3)).thenReturn(meta3);

    HoodieTimeline archivedCommits = mock(HoodieTimeline.class);
    when(archivedCommits.filterCompletedInstants()).thenReturn(archivedCommits);
    when(archivedCommits.getInstants()).thenReturn(Collections.singletonList(c1));
    when(archivedCommits.readCommitMetadata(c1)).thenReturn(meta1);

    HoodieArchivedTimeline archivedTimeline = mock(HoodieArchivedTimeline.class);
    when(archivedTimeline.getCommitsTimeline()).thenReturn(archivedCommits);

    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getTimelineTimezone()).thenReturn(HoodieTimelineTimeZone.UTC);

    HoodieTableMetaClient client = mock(HoodieTableMetaClient.class);
    when(client.getTableConfig()).thenReturn(tableConfig);
    when(client.getCommitsTimeline()).thenReturn(activeTimeline);
    when(client.getArchivedTimeline(c1.requestedTime(), false)).thenReturn(archivedTimeline);

    InstantRange.ExactMatchRange sharedRange = new InstantRange.ExactMatchRange(
        new HashSet<>(Arrays.asList(c1.requestedTime(), c2.requestedTime(), c3.requestedTime())));
    HoodieSourceSplit par1Split = new HoodieSourceSplit(
        0, "base1.parquet", Option.empty(), basePath, "par1", "read_optimized",
        c3.requestedTime(), "fg-shared", Option.of(sharedRange));
    HoodieSourceSplit par2Split = new HoodieSourceSplit(
        1, "base2.parquet", Option.empty(), basePath, "par2", "read_optimized",
        c3.requestedTime(), "fg-shared", Option.of(sharedRange));

    HoodieSourceSplitSerializer serializer = new HoodieSourceSplitSerializer();
    HoodieSourceSplit overlappingSplit = new HoodieSourceSplit(
        2, "base3.parquet", Option.empty(), basePath, "par1", "read_optimized",
        c3.requestedTime(), "fg-shared",
        Option.of(new InstantRange.ExactMatchRange(new HashSet<>(Arrays.asList(c2.requestedTime(), c3.requestedTime())))));
    HoodieSourceSplit restoredOverlapping =
        serializer.deserialize(serializer.getVersion(), serializer.serialize(overlappingSplit));
    HoodieSourceSplit snapshotPar4 = new HoodieSourceSplit(
        3, "base4.parquet", Option.empty(), basePath, "par4", "read_optimized",
        c3.requestedTime(), "fg-snap", Option.empty());

    Map<String, SplitLagInfo> lagInfos = SplitReadLagUtils.getSplitLagInfo(
        client, Arrays.asList(par1Split, par2Split, restoredOverlapping, snapshotPar4));

    ZoneId utc = HoodieTimelineTimeZone.UTC.getZoneId();
    assertEquals(
        new SplitLagInfo(new HashSet<>(Arrays.asList(c1.requestedTime(), c3.requestedTime())), toInstant(c1.getCompletionTime(), utc)),
        lagInfos.get(par1Split.trackingKey()));
    assertEquals(
        new SplitLagInfo(new HashSet<>(Arrays.asList(c2.requestedTime(), c3.requestedTime())), toInstant(c2.getCompletionTime(), utc)),
        lagInfos.get(par2Split.trackingKey()));
    assertEquals(
        new SplitLagInfo(Collections.singleton(c3.requestedTime()), toInstant(c3.getCompletionTime(), utc)),
        lagInfos.get(restoredOverlapping.trackingKey()));
    assertEquals(
        new SplitLagInfo(Collections.singleton(c3.requestedTime()), toInstant(c3.getCompletionTime(), utc)),
        lagInfos.get(snapshotPar4.trackingKey()));
    assertEquals(new HashSet<>(Arrays.asList("c1:par1", "c2:par2", "c3:par1", "c3:par2")), accessed);
    verify(archivedCommits, times(1)).readCommitMetadata(c1);
    verify(activeTimeline, times(1)).readCommitMetadata(c2);
    verify(activeTimeline, times(1)).readCommitMetadata(c3);
  }

  @Test
  void testLagResolvesNonPartitionedTableWithEmptyPartitionPath() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    HoodieTestTable testTable = HoodieTestTable.of(metaClient);
    String c1 = "20240101000001000";
    String t1 = "20240101000001100";
    String c2 = "20240101000002000";
    String t2 = "20240101000002100";

    HoodieCommitMetadata meta1 = new HoodieCommitMetadata();
    meta1.addWriteStat("", createWriteStat("", "fg-1"));
    testTable.addCommit(c1, Option.of(t1), Option.of(meta1));

    HoodieCommitMetadata meta2 = new HoodieCommitMetadata();
    meta2.addWriteStat("", createWriteStat("", "fg-1"));
    meta2.addWriteStat("", createWriteStat("", "fg-2"));
    testTable.addCommit(c2, Option.of(t2), Option.of(meta2));

    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

    InstantRange.ExactMatchRange sharedRange = new InstantRange.ExactMatchRange(new HashSet<>(Arrays.asList(c1, c2)));
    HoodieSourceSplit split1 = new HoodieSourceSplit(
        0, "base1.parquet", Option.empty(), basePath, "", "read_optimized", c2, "fg-1", Option.of(sharedRange));
    HoodieSourceSplit split2 = new HoodieSourceSplit(
        1, "base2.parquet", Option.empty(), basePath, "", "read_optimized", c2, "fg-2", Option.of(sharedRange));

    Map<String, SplitLagInfo> lagInfos = discover.getSplitLagInfo(Arrays.asList(split1, split2));

    assertEquals(new SplitLagInfo(new HashSet<>(Arrays.asList(c1, c2)), toInstant(t1)), lagInfos.get(split1.trackingKey()));
    assertEquals(new SplitLagInfo(Collections.singleton(c2), toInstant(t2)), lagInfos.get(split2.trackingKey()));
  }

  @Test
  void testLagResolvesArchivedCommitsForRestoredSplitsAcrossPartitions() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    conf.set(FlinkOptions.CLEAN_RETAIN_COMMITS, 1);
    conf.set(FlinkOptions.ARCHIVE_MIN_COMMITS, 2);
    conf.set(FlinkOptions.ARCHIVE_MAX_COMMITS, 3);

    HoodieTestTable testTable = HoodieTestTable.of(metaClient);
    String c1 = "20240101000001000";
    String t1 = "20240101000001100";
    String c2 = "20240101000002000";
    String t2 = "20240101000002100";
    String c3 = "20240101000003000";
    String t3 = "20240101000003100";
    String c4 = "20240101000004000";
    String t4 = "20240101000004100";

    HoodieCommitMetadata meta1 = new HoodieCommitMetadata();
    meta1.addWriteStat("par1", createWriteStat("par1", "fg-same"));
    meta1.addWriteStat("par3", createWriteStat("par3", "fg-same"));
    testTable.addCommit(c1, Option.of(t1), Option.of(meta1));

    HoodieCommitMetadata meta2 = new HoodieCommitMetadata();
    meta2.addWriteStat("par2", createWriteStat("par2", "fg-same"));
    meta2.addWriteStat("par3", createWriteStat("par3", "fg-same"));
    testTable.addCommit(c2, Option.of(t2), Option.of(meta2));

    HoodieCommitMetadata meta3 = new HoodieCommitMetadata();
    meta3.addWriteStat("par1", createWriteStat("par1", "fg-same"));
    meta3.addWriteStat("par2", createWriteStat("par2", "fg-same"));
    meta3.addWriteStat("par3", createWriteStat("par3", "fg-same"));
    testTable.addCommit(c3, Option.of(t3), Option.of(meta3));

    HoodieCommitMetadata meta4 = new HoodieCommitMetadata();
    meta4.addWriteStat("par3", createWriteStat("par3", "fg-same"));
    testTable.addCommit(c4, Option.of(t4), Option.of(meta4));

    try (HoodieFlinkWriteClient writeClient = FlinkWriteClients.createWriteClient(conf, false, false)) {
      writeClient.getHoodieTable().getMetaClient().reloadActiveTimeline();
      new TimelineArchiverV2(writeClient.getConfig(), writeClient.getHoodieTable())
          .archiveIfRequired(HoodieFlinkEngineContext.DEFAULT, true);
    }
    metaClient.reloadActiveTimeline();
    assertFalse(metaClient.getActiveTimeline().containsInstant(c1), "c1 should have been archived");

    HoodieSourceSplitSerializer serializer = new HoodieSourceSplitSerializer();
    Set<String> threeCommits = new HashSet<>(Arrays.asList(c1, c2, c3));
    HoodieSourceSplit restoredPar1 = serializer.deserialize(serializer.getVersion(), serializer.serialize(
        new HoodieSourceSplit(0, "base1.parquet", Option.empty(), basePath, "par1", "read_optimized",
            c3, "fg-same", Option.of(new InstantRange.ExactMatchRange(threeCommits)))));
    HoodieSourceSplit restoredPar2 = serializer.deserialize(serializer.getVersion(), serializer.serialize(
        new HoodieSourceSplit(1, "base2.parquet", Option.empty(), basePath, "par2", "read_optimized",
            c3, "fg-same", Option.of(new InstantRange.ExactMatchRange(threeCommits)))));
    HoodieSourceSplit restoredPar2Overlap = serializer.deserialize(serializer.getVersion(), serializer.serialize(
        new HoodieSourceSplit(2, "base3.parquet", Option.empty(), basePath, "par2", "read_optimized",
            c2, "fg-same", Option.of(new InstantRange.ExactMatchRange(new HashSet<>(Arrays.asList(c1, c2)))))));

    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    Map<String, SplitLagInfo> lagInfos =
        discover.getSplitLagInfo(Arrays.asList(restoredPar1, restoredPar2, restoredPar2Overlap));

    assertEquals(new SplitLagInfo(new HashSet<>(Arrays.asList(c1, c3)), toInstant(t1)), lagInfos.get(restoredPar1.trackingKey()));
    assertEquals(new SplitLagInfo(new HashSet<>(Arrays.asList(c2, c3)), toInstant(t2)), lagInfos.get(restoredPar2.trackingKey()));
    assertEquals(new SplitLagInfo(Collections.singleton(c2), toInstant(t2)), lagInfos.get(restoredPar2Overlap.trackingKey()));
  }

  @Test
  void testLagKeepsConservativeFallbackWhenCommitMetadataIsUnreadable() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    HoodieTestTable testTable = HoodieTestTable.of(metaClient);
    String c1 = "20240101000001000";
    String t1 = "20240101000001100";
    String c2 = "20240101000002000";
    String t2 = "20240101000002100";
    String c3 = "20240101000003000";
    String t3 = "20240101000003100";

    HoodieInstant corruptInstant = metaClient.getInstantGenerator().createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, c1, t1);
    StoragePath corruptFile = new StoragePath(
        metaClient.getTimelinePath(),
        metaClient.getInstantFileNameGenerator().getFileName(corruptInstant));
    try (OutputStream out = metaClient.getStorage().create(corruptFile, true)) {
      out.write("corrupt-metadata".getBytes(StandardCharsets.UTF_8));
    }

    HoodieCommitMetadata meta2 = new HoodieCommitMetadata();
    meta2.addWriteStat("par2", createWriteStat("par2", "fg-1"));
    meta2.addWriteStat("par3", createWriteStat("par3", "fg-1"));
    testTable.addCommit(c2, Option.of(t2), Option.of(meta2));

    HoodieCommitMetadata meta3 = new HoodieCommitMetadata();
    meta3.addWriteStat("par1", createWriteStat("par1", "fg-1"));
    meta3.addWriteStat("par2", createWriteStat("par2", "fg-1"));
    testTable.addCommit(c3, Option.of(t3), Option.of(meta3));

    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

    Set<String> rangeCommits = new HashSet<>(Arrays.asList(c1, c2, c3));
    InstantRange.ExactMatchRange sharedRange = new InstantRange.ExactMatchRange(rangeCommits);
    HoodieSourceSplit par1Split = new HoodieSourceSplit(
        0, "base1.parquet", Option.empty(), basePath, "par1", "read_optimized", c3, "fg-1", Option.of(sharedRange));
    HoodieSourceSplit nullPartitionSplit = new HoodieSourceSplit(
        1, "base2.parquet", Option.empty(), basePath, null, "read_optimized", c3, "fg-null", Option.of(sharedRange));

    Map<String, SplitLagInfo> lagInfos = discover.getSplitLagInfo(Arrays.asList(par1Split, nullPartitionSplit));

    assertEquals(new SplitLagInfo(new HashSet<>(Arrays.asList(c1, c3)), toInstant(t1)), lagInfos.get(par1Split.trackingKey()));
    assertEquals(new SplitLagInfo(Collections.singleton(c1), toInstant(t1)), lagInfos.get(nullPartitionSplit.trackingKey()));
  }

  // Helper methods

  private static HoodieWriteStat createWriteStat(String partition, String fileId) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setPartitionPath(partition);
    stat.setFileId(fileId);
    stat.setPath(partition.isEmpty() ? fileId + ".parquet" : partition + "/" + fileId + ".parquet");
    return stat;
  }

  private static List<HoodieWriteStat> trackingStats(Set<String> accessed, String key, HoodieWriteStat... stats) {
    List<HoodieWriteStat> delegate = Arrays.asList(stats);
    return new AbstractList<HoodieWriteStat>() {
      @Override
      public HoodieWriteStat get(int index) {
        accessed.add(key);
        return delegate.get(index);
      }

      @Override
      public int size() {
        accessed.add(key);
        return delegate.size();
      }
    };
  }

  private void useUtcTimeline() {
    // Setting the timezone during table creation also changes the JVM-wide instant generator.
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.TIMELINE_TIMEZONE.key(), HoodieTimelineTimeZone.UTC.name());
    HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), properties);
  }

  private Instant toInstant(String completionTime) {
    return toInstant(completionTime, metaClient.getTableConfig().getTimelineTimezone().getZoneId());
  }

  private static Instant toInstant(String completionTime, ZoneId zoneId) {
    return LocalDateTime.parse(
        HoodieInstantTimeGenerator.fixInstantTimeCompatibility(completionTime),
        HoodieInstantTimeGenerator.MILLIS_INSTANT_TIME_FORMATTER).atZone(zoneId).toInstant();
  }

  private List<HoodieInstant> getCompletedCommits() {
    metaClient.reloadActiveTimeline();
    return metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().getInstants();
  }

  private HoodieScanContext createScanContext(Configuration conf) throws Exception {
    return createScanContextWithSkipOptions(conf, false, false, false);
  }

  private HoodieScanContext createScanContextWithSkipOptions(
      Configuration conf,
      boolean skipCompaction,
      boolean skipClustering,
      boolean skipInsertOverwrite) throws Exception {
    return HoodieScanContext.builder()
        .conf(conf)
        .path(new StoragePath(basePath))
        .rowType(TestConfigurations.ROW_TYPE)
        .startInstant(conf.get(FlinkOptions.READ_START_COMMIT))
        .endInstant("")
        .maxCompactionMemoryInBytes(100 * 1024 * 1024)
        .maxPendingSplits(1000)
        .skipCompaction(skipCompaction)
        .skipClustering(skipClustering)
        .skipInsertOverwrite(skipInsertOverwrite)
        .cdcEnabled(false)
        .build();
  }
}
