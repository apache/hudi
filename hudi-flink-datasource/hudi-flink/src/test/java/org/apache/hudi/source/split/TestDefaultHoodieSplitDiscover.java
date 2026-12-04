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
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieTimelineTimeZone;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.Types;
import org.apache.hudi.common.schema.internal.io.FileBasedInternalSchemaStorageManager;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.cdc.HoodieCDCFileSplit;
import org.apache.hudi.common.table.cdc.HoodieCDCInferenceCase;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstantTimeGenerator;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestUtils;

import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import java.io.File;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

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

  @Test
  void testDiscoveryFreezesPreV8LogVisibilityAndTableConfig() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.SIX.versionCode());
    conf.setString(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), HoodieTableConfig.TableStorageLayout.DEFAULT.configValue());
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

    HoodieTestTable table = HoodieTestTable.of(StreamerUtil.initTableIfNotExists(conf));
    table.doWriteOperation("20240101000000000", WriteOperationType.UPSERT, List.of("par1"), 1);
    HoodieContinuousSplitBatch first = discover.discoverSplits(null);
    assertTrue(first.getReaderTableState().isCommitted(first.getEndInstant()));

    // V6 derives the first batch's completion offset from the instant file's modification time.
    String nextCommit = HoodieInstantTimeGenerator.instantTimePlusMillis(first.getOffset(), 1);
    table.doWriteOperation(nextCommit, WriteOperationType.UPSERT, List.of("par1"), 1);
    HoodieTableMetaClient client = discover.getOrCreateMetaClient();
    Properties updated = new Properties();
    updated.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "age");
    HoodieTableConfig.update(client.getStorage(), client.getMetaPath(), updated);
    HoodieContinuousSplitBatch second = discover.discoverSplits(first.getOffset());

    assertEquals(nextCommit, second.getEndInstant());
    assertTrue(second.getReaderTableState().isCommitted(nextCommit));
    assertFalse(first.getReaderTableState().isCommitted(nextCommit));
    assertEquals(Option.of("age"), second.getReaderTableState().getTableConfig().getOrderingFieldsStr());
    assertEquals(Option.of("ts"), first.getReaderTableState().getTableConfig().getOrderingFieldsStr());
  }

  @Test
  void testBaseFileSchemaHistoryIsFrozenAtDiscovery() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(HoodieScanContext.builder()
        .conf(conf).path(new StoragePath(basePath)).rowType(TestConfigurations.ROW_TYPE).resolvesSchemaVersions(true).build());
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
    Collection<HoodieSourceSplit> splits = discover.discoverSplits(commits.get(0).getCompletionTime()).getSplits();

    Map<String, Instant> lagInfos = discover.getSplitCompletionTimes(splits);

    assertFalse(splits.isEmpty());
    for (HoodieSourceSplit split : splits) {
      Instant lagInfo = lagInfos.get(split.trackingKey());
      boolean par1 = split.getPartitionPath().equals("par1");
      assertEquals(toInstant((par1 ? commits.get(1) : commits.get(2)).getCompletionTime()), lagInfo);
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

    Map<String, Instant> lagInfos = discover.getSplitCompletionTimes(splits);

    for (HoodieSourceSplit split : firstBatch.getSplits()) {
      assertEquals(toInstant(commits.get(1).getCompletionTime()), lagInfos.get(split.trackingKey()));
    }
    for (HoodieSourceSplit split : secondBatch.getSplits()) {
      assertEquals(toInstant(commits.get(2).getCompletionTime()), lagInfos.get(split.trackingKey()));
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

    Map<String, Instant> lagInfos = discover.getSplitCompletionTimes(splits);

    assertFalse(splits.isEmpty());
    for (HoodieSourceSplit split : splits) {
      assertEquals(
          toInstant(commit.getCompletionTime()),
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

    Instant undiscovered = discover.getOldestUndiscovered(result.getOffset(), false);

    assertEquals(commits.get(1).getCompletionTime(), result.getOffset());
    assertEquals(
        toInstant(commits.get(2).getCompletionTime()),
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

    Instant undiscovered = discover.getOldestUndiscovered(offset, true);

    assertEquals(
        toInstant(commits.get(1).getCompletionTime()),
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
        toInstant(commits.get(1).getCompletionTime()),
        discover.getOldestUndiscovered(commits.get(0).getCompletionTime(), true));
    assertEquals(
        null,
        discover.getOldestUndiscovered(commits.get(1).getCompletionTime(), false),
        "the commits after the end commit are never read");
  }

  @Test
  void testLagUsesKnownCompletionWhenMetadataIsMissing() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT.subList(0, 2), conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    List<HoodieInstant> commits = getCompletedCommits();
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));
    HoodieSourceSplit discovered = discover.discoverSplits(commits.get(0).getCompletionTime()).getSplits().stream()
        .filter(split -> split.getPartitionPath().equals("par1")).findFirst().get();
    String unknownCommit = "20000101000000000";
    Set<String> range = new HashSet<>(((InstantRange.ExactMatchRange) discovered.getInstantRange().get()).getInstants());
    range.add(unknownCommit);
    HoodieSourceSplit split = new HoodieSourceSplit(discovered.getSplitNum(), discovered.getBasePath().get(), discovered.getLogPaths(),
        discovered.getTablePath(), discovered.getPartitionPath(), discovered.getMergeType(), discovered.getLatestCommit(),
        discovered.getFileId(), Option.of(new InstantRange.ExactMatchRange(range)));

    Instant lagInfo = discover.getSplitCompletionTimes(Collections.singletonList(split)).get(split.trackingKey());

    assertEquals(toInstant(commits.get(1).getCompletionTime()), lagInfo);
  }

  @Test
  void testCompletionTimesUseTableTimezoneWhenTableIsCreatedAfterDiscoverStarts() throws Exception {
    TimeZone defaultZone = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
    try {
      Configuration conf = TestConfigurations.getDefaultConf(basePath);
      conf.set(FlinkOptions.READ_AS_STREAMING, true);
      DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

      // First poll before the table exists.
      assertTrue(discover.discoverSplits(null).getSplits().isEmpty());

      // Create the table later with UTC timeline timezone.
      Properties properties = new Properties();
      properties.setProperty(HoodieTableConfig.TIMELINE_TIMEZONE.key(), HoodieTimelineTimeZone.UTC.name());
      metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE, properties);
      TestData.writeData(TestData.DATA_SET_INSERT, conf);
      TestData.writeData(TestData.DATA_SET_INSERT, conf);
      List<HoodieInstant> commits = getCompletedCommits();

      Instant undiscovered =
          discover.getOldestUndiscovered(commits.get(0).getCompletionTime(), true);
      Instant expectedUtc = toInstant(commits.get(1).getCompletionTime(), HoodieTimelineTimeZone.UTC.getZoneId());
      assertEquals(expectedUtc, undiscovered);

      Collection<HoodieSourceSplit> splits = discover.discoverSplits(commits.get(0).getCompletionTime()).getSplits();
      Map<String, Instant> lagInfos = discover.getSplitCompletionTimes(splits);
      assertFalse(splits.isEmpty());
      for (HoodieSourceSplit split : splits) {
        assertEquals(expectedUtc, lagInfos.get(split.trackingKey()));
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
    Instant lagInfo =
        discover.getSplitCompletionTimes(Collections.singletonList(cdcSplit)).get(cdcSplit.trackingKey());

    assertEquals(toInstant(commits.get(0).getCompletionTime()), lagInfo);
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

    Instant snapshotLagInfo =
        discover.getSplitCompletionTimes(Collections.singletonList(snapshotSplit)).get(snapshotSplit.trackingKey());

    assertEquals(toInstant(firstCommit.getCompletionTime()), snapshotLagInfo);
    verify(spyMetaClient, never()).getArchivedTimeline(anyString(), anyBoolean());

    // A single-commit range also needs only the completion time.
    HoodieSourceSplit incrementalSplit = new HoodieSourceSplit(
        1, "base.parquet", Option.empty(), basePath, "par1", "read_optimized",
        firstCommit.requestedTime(), firstFileId,
        Option.of(new InstantRange.ExactMatchRange(Collections.singleton(firstCommit.requestedTime()))));

    Instant incrementalLagInfo =
        discover.getSplitCompletionTimes(Collections.singletonList(incrementalSplit)).get(incrementalSplit.trackingKey());

    assertEquals(toInstant(firstCommit.getCompletionTime()), incrementalLagInfo);
    verify(spyMetaClient, never()).getArchivedTimeline(anyString(), anyBoolean());
  }

  @Test
  void testGetUndiscoveredCommitsWithoutOffsetReturnsNothing() throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.COPY_ON_WRITE);
    Configuration conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    DefaultHoodieSplitDiscover discover = new DefaultHoodieSplitDiscover(createScanContext(conf));

    Instant undiscovered = discover.getOldestUndiscovered(null, true);

    assertEquals(null, undiscovered);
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

    Instant undiscovered =
        discover.getOldestUndiscovered(commits.get(0).getCompletionTime(), true);

    assertEquals(
        toInstant(commits.get(1).getCompletionTime()),
        undiscovered);
  }

  // Helper methods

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
