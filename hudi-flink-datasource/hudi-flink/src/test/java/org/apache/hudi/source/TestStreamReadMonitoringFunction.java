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

package org.apache.hudi.source;

import org.apache.hudi.adapter.SourceFunctionAdapter;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.index.bucket.BucketIdentifier;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestUtils;

import lombok.Getter;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.io.network.api.writer.ResultPartitionWriter;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Test cases for {@link StreamReadMonitoringFunction}.
 */
public class TestStreamReadMonitoringFunction {
  private static final long WAIT_TIME_MILLIS = 10 * 1000L;

  private Configuration conf;

  @TempDir
  File tempFile;

  @BeforeEach
  public void before() throws Exception {
    final String basePath = tempFile.getAbsolutePath();
    conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_MERGE_ON_READ);
    conf.set(FlinkOptions.READ_STREAMING_CHECK_INTERVAL, 2); // check every 2 seconds

    StreamerUtil.initTableIfNotExists(conf);
  }

  @Test
  public void testConsumeFromLatestCommit() throws Exception {
    // write 2 commits first， and all the splits should come from the second commit.
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);

      runAsync(sourceContext, function);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));

      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All the instants should have range limit");
      String latestCommit = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getLatestCommit().equals(latestCommit)),
          "All the splits should be with latestCommit instant time");

      // Stop the stream task.
      function.close();
    }
  }

  @Test
  public void testConsumeFromLastCommit() throws Exception {
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);

      runAsync(sourceContext, function);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All instants should have range limit");

      Thread.sleep(1000L);

      // reset the source context
      latch = new CountDownLatch(4);
      sourceContext.reset(latch);

      // write another instant and validate
      TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All the instants should have range limit");

      // Stop the stream task.
      function.close();
    }
  }

  @Test
  public void testConsumeForSpeedLimitWhenEmptyCommitExists() throws Exception {
    // Step1 : create 4 empty commit
    Configuration conf = new Configuration(this.conf);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    conf.setString(HoodieWriteConfig.ALLOW_EMPTY_COMMIT.key(), "true");

    TestData.writeData(Collections.EMPTY_LIST, conf);
    TestData.writeData(Collections.EMPTY_LIST, conf);
    TestData.writeData(Collections.EMPTY_LIST, conf);
    TestData.writeData(Collections.EMPTY_LIST, conf);

    HoodieTableMetaClient metaClient = HoodieTestUtils.init(conf.get(FlinkOptions.PATH), HoodieTableType.COPY_ON_WRITE);
    HoodieTimeline commitsTimeline = metaClient.reloadActiveTimeline()
        .filter(hoodieInstant -> hoodieInstant.getAction().equals(HoodieTimeline.COMMIT_ACTION));
    HoodieInstant firstInstant = commitsTimeline.firstInstant().get();

    // Step2: trigger streaming read from first instant and set READ_COMMITS_LIMIT 2
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_CLUSTERING, true);
    conf.set(FlinkOptions.READ_STREAMING_SKIP_COMPACT, true);
    conf.set(FlinkOptions.READ_COMMITS_LIMIT, 2);
    conf.set(FlinkOptions.READ_START_COMMIT, String.valueOf((Long.valueOf(firstInstant.requestedTime()) - 100)));
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      CountDownLatch latch = new CountDownLatch(0);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);
      function.monitorDirAndForwardSplits(sourceContext);
      assertEquals(0, sourceContext.splits.size(), "There should be no inputSplits");

      // Step3: assert current IssuedOffset couldn't be null.
      // Base on "IncrementalInputSplits#inputSplits => .startCompletionTime(issuedOffset != null ? issuedOffset : this.conf.getString(FlinkOptions.READ_START_COMMIT))"
      // If IssuedOffset still was null, hudi would take FlinkOptions.READ_START_COMMIT again, which means streaming read is blocked.
      assertNotNull(function.getIssuedOffset());
      // Stop the stream task.
      function.close();
    }
  }

  @Test
  public void testConsumeFromSpecifiedCommit() throws Exception {
    // write 2 commits first, use the second commit time as the specified start instant,
    // all the splits should come from the second commit.
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    String specifiedCommit = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.READ_START_COMMIT, specifiedCommit);
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);

      runAsync(sourceContext, function);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All the instants should have range limit");
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getLatestCommit().equals(specifiedCommit)),
          "All the splits should be with specified instant time");

      // Stop the stream task.
      function.close();
    }
  }

  @Test
  public void testConsumeFromEarliestCommit() throws Exception {
    // write 2 commits first, then specify the start commit as 'earliest',
    // all the splits should come from the earliest commit.
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    String specifiedCommit = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);

      runAsync(sourceContext, function);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().noneMatch(split -> split.getInstantRange().isPresent()),
          "No instants should have range limit");
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getLatestCommit().equals(specifiedCommit)),
          "All the splits should be with specified instant time");

      // Stop the stream task.
      function.close();
    }
  }

  @Test
  public void testConsumingHollowInstants() throws Exception {
    // write 4 commits
    conf.setString("hoodie.parquet.small.file.limit", "0"); // invalidate the small file strategy
    for (int i = 0; i < 8; i += 2) {
      List<RowData> dataset = TestData.dataSetInsert(i + 1, i + 2);
      TestData.writeData(dataset, conf);
    }

    // we got 4 commits on the timeline: c1, c2, c3, c4
    // re-create the metadata file for c2 and c3 so that they have greater completion time than c4.
    // the completion time sequence become: c1, c4, c2, c3,
    // we will test with the same consumption sequence.
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    List<HoodieInstant> oriInstants = metaClient.getCommitsTimeline().filterCompletedInstants().getInstants();
    assertThat(oriInstants.size(), is(4));
    List<HoodieCommitMetadata> metadataList = new ArrayList<>();
    // timeline: c1, c2.inflight, c3.inflight, c4
    for (int i = 1; i <= 2; i++) {
      HoodieInstant instant = oriInstants.get(i);
      metadataList.add(TestUtils.deleteInstantFile(metaClient, instant));
    }

    List<HoodieInstant> instants = metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants().getInstants();
    assertThat(instants.size(), is(2));

    String c2 = oriInstants.get(1).requestedTime();
    String c3 = oriInstants.get(2).requestedTime();
    String c4 = instants.get(1).requestedTime();

    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      // timeline: c1, c2.inflight, c3.inflight, c4
      // -> c1
      CountDownLatch latch = new CountDownLatch(2);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);

      runAsync(sourceContext, function);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1"));
      assertTrue(sourceContext.splits.stream().noneMatch(split -> split.getInstantRange().isPresent()),
          "No instants should have range limit");
      assertTrue(sourceContext.splits.stream().anyMatch(split -> split.getLatestCommit().equals(c4)),
          "At least one input split's latest commit time should be equal to the specified instant time.");

      // reset the source context
      latch = new CountDownLatch(1);
      sourceContext.reset(latch);

      // timeline: c1, c2, c3.inflight, c4
      // c4 -> c2
      TestUtils.saveInstantAsComplete(metaClient, oriInstants.get(1), metadataList.get(0)); // complete c2
      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All instants should have range limit");
      assertTrue(sourceContext.splits.stream().allMatch(split -> isPointInstantRange(split.getInstantRange().get(), c2)),
          "All the splits should have point instant range");
      assertTrue(sourceContext.splits.stream().anyMatch(split -> split.getLatestCommit().equals(c2)),
          "At least one input split's latest commit time should be equal to the specified instant time.");

      // reset the source context
      latch = new CountDownLatch(1);
      sourceContext.reset(latch);

      // timeline: c1, c2, c3, c4
      // c4 -> c3
      TestUtils.saveInstantAsComplete(metaClient, oriInstants.get(2), metadataList.get(1)); // complete c3
      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All instants should have range limit");
      assertTrue(sourceContext.splits.stream().allMatch(split -> isPointInstantRange(split.getInstantRange().get(), c3)),
          "All the splits should have point instant range");
      assertTrue(sourceContext.splits.stream().anyMatch(split -> split.getLatestCommit().equals(c3)),
          "At least one input split's latest commit time should be equal to the specified instant time.");

      // Stop the stream task.
      function.close();
    }
  }

  @Test
  public void testCheckpointRestore() throws Exception {
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    OperatorSubtaskState state;
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);
      runAsync(sourceContext, function);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      Thread.sleep(1000L);

      state = harness.snapshot(1, 1);

      // Stop the stream task.
      function.close();

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All instants should have range limit");

    }

    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    StreamReadMonitoringFunction function2 = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function2)) {
      harness.setup();
      // Recover to process the remaining snapshots.
      harness.initializeState(state);
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);
      runAsync(sourceContext, function2);

      // Stop the stream task.
      function.close();

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All the instants should have range limit");
    }
  }

  /**
   * When stopping with savepoint, these interface methods are called:
   * <ul>
   * <li>cancel()</li>
   * <li>snapshotState()</li>
   * <li>close()</li>
   * </ul>
   * This test ensured that the state is saved properly when these 3 methods are called in the order listed above.
   */
  @Test
  public void testStopWithSavepointAndRestore() throws Exception {
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    OperatorSubtaskState state;
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.setup();
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);
      runAsync(sourceContext, function);

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      Thread.sleep(1000L);

      // Simulate a stop-with-savepoint
      function.cancel();

      state = harness.snapshot(1, 1);

      // Stop the stream task.
      function.close();

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().noneMatch(split -> split.getInstantRange().isPresent()),
          "All instants should have range limit");

    }

    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    StreamReadMonitoringFunction function2 = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function2)) {
      harness.setup();
      // Recover to process the remaining snapshots.
      harness.initializeState(state);
      harness.open();

      CountDownLatch latch = new CountDownLatch(4);
      CollectingSourceContext sourceContext = new CollectingSourceContext(latch);
      runAsync(sourceContext, function2);

      // Stop the stream task.
      function.close();

      assertTrue(latch.await(WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS), "Should finish splits generation");
      assertThat("Should produce the expected splits",
          sourceContext.getPartitionPaths(), is("par1,par2,par3,par4"));
      assertTrue(sourceContext.splits.stream().allMatch(split -> split.getInstantRange().isPresent()),
          "All the instants should have range limit");
    }
  }

  @Test
  void testReloadTableConfigOncePerDiscovery() throws Exception {
    conf.set(FlinkOptions.PATH, new File(tempFile, "created-later").getAbsolutePath());
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.SIX.versionCode());
    conf.set(FlinkOptions.READ_SPLITS_LIMIT, 1);
    conf.setString(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), HoodieTableConfig.TableStorageLayout.DEFAULT.configValue());
    Configuration reader = new Configuration(conf);
    reader.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.FILE_IMPL_KEY, RecordingLocalFileSystem.class.getName());
    reader.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.DISABLE_CACHE_KEY, "true");
    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(reader);
    try {
      assertTrue(pollBatches(monitor).isEmpty());
      TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
      List<SplitBatch> first = pollBatches(monitor);
      assertEquals(1, first.size());
      assertNull(first.get(0).getSerializedTableState());

      // The same monitor must switch to the new timeline layout before discovering the next commit.
      conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.EIGHT.versionCode());
      TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
      RecordingLocalFileSystem.reset();
      List<SplitBatch> next = pollBatches(monitor);
      assertEquals(1, next.size());
      assertEquals(HoodieTableVersion.EIGHT, next.get(0).getSerializedTableState().deserializeValue(getClass().getClassLoader())
          .getTableConfig().getTableVersion());
      // Draining the second split uses the same discovery. The following idle poll starts a new one.
      assertEquals(1, pollBatches(monitor).size());
      assertEquals(1, RecordingLocalFileSystem.count(Call.operation("open").and(Call.pathEndsWith("/.hoodie/hoodie.properties"))));
      assertTrue(pollBatches(monitor).isEmpty());
      assertEquals(2, RecordingLocalFileSystem.count(Call.operation("open").and(Call.pathEndsWith("/.hoodie/hoodie.properties"))));
    } finally {
      RecordingLocalFileSystem.reset();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"insert", "upsert"})
  void testBatchSizeAndOrderPerReader(String operation) throws Exception {
    int limit = StreamReadMonitoringFunction.MAX_SPLITS_PER_BATCH;
    int splitCount = 2 * (limit + 1);
    conf.set(FlinkOptions.OPERATION, operation);
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, splitCount);
    conf.set(FlinkOptions.READ_TASKS, 4);
    List<MergeOnReadInputSplit> splits = new ArrayList<>();
    // Both append and bucket routing can fill a reader's batch across commit boundaries.
    for (int i = 0; i < splitCount; i++) {
      MergeOnReadInputSplit split = newSplit(i, Option.empty(), i < limit ? "001" : "002");
      split.setFileId(BucketIdentifier.newBucketFileIdPrefix(i, true));
      splits.add(split);
    }
    CollectingSourceContext context = new CollectingSourceContext();
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function, 2, 128)) {
      harness.open();
      function.forwardSplits(context, StreamerUtil.createMetaClient(conf), splits);
    }

    assertEquals(4, context.batches.size());
    assertNotNull(context.batches.get(0).getSerializedTableState());
    for (int reader : List.of(0, 1)) {
      List<SplitBatch> batches = context.batches.stream()
          .filter(batch -> Objects.equals(batch.getReaderId(), reader)).collect(Collectors.toList());
      assertEquals(List.of(limit, 1), batches.stream().map(batch -> batch.getSplits().size()).collect(Collectors.toList()));
      assertEquals(splits.stream().filter(split -> split.getSplitNumber() % 2 == reader).collect(Collectors.toList()),
          batches.stream().flatMap(batch -> batch.getSplits().stream()).collect(Collectors.toList()));
      batches.forEach(batch -> assertSame(context.batches.get(0).getSerializedTableState(), batch.getSerializedTableState()));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {128, 256})
  void testAlignedFileIdBatchesFillAcrossCommitsPerReader(int maxParallelism) throws Exception {
    int readers = 4;
    conf.set(FlinkOptions.READ_TASKS, 2);
    // A backlog of small commits used to send nearly one copy of the snapshot per split.
    List<MergeOnReadInputSplit> splits = IntStream.range(0, 1024)
        .mapToObj(i -> newSplit(i, Option.empty(), String.valueOf(1000 + i / 8)))
        .collect(Collectors.toList());
    CollectingSourceContext context = new CollectingSourceContext();
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function, readers, maxParallelism)) {
      harness.open();
      function.forwardSplits(context, StreamerUtil.createMetaClient(conf), splits);
    }

    int limit = StreamReadMonitoringFunction.MAX_SPLITS_PER_BATCH;
    IntStream.range(0, readers).forEach(reader -> {
      List<MergeOnReadInputSplit> expected = splits.stream()
          .filter(split -> KeyGroupRangeAssignment.assignKeyToParallelOperator(split.getFileId(), maxParallelism, readers) == reader)
          .collect(Collectors.toList());
      List<SplitBatch> batches = context.batches.stream()
          .filter(batch -> KeyGroupRangeAssignment.assignKeyToParallelOperator(batch.getRoutingFileId(), maxParallelism, readers) == reader)
          .collect(Collectors.toList());
      assertEquals((expected.size() + limit - 1) / limit, batches.size());
      for (int i = 0; i < batches.size(); i++) {
        SplitBatch batch = batches.get(i);
        assertNull(batch.getReaderId());
        assertEquals(expected.subList(i * limit, Math.min((i + 1) * limit, expected.size())), batch.getSplits());
      }
    });
  }

  @ParameterizedTest
  @ValueSource(ints = {128, 256})
  void testUnalignedFileIdBatchesUseRuntimeKeyGroups(int maxParallelism) throws Exception {
    conf.set(FlinkOptions.READ_TASKS, 4);
    List<MergeOnReadInputSplit> splits = IntStream.range(0, 512)
        .mapToObj(i -> newSplit(i, Option.empty())).collect(Collectors.toList());
    CollectingSourceContext context = new CollectingSourceContext();
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    // Two readers default to 128 key groups, but a restored checkpoint can retain 256.
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function, 2, maxParallelism)) {
      CheckpointConfig checkpoints = new CheckpointConfig();
      checkpoints.setCheckpointInterval(1000);
      checkpoints.enableUnalignedCheckpoints();
      // Flink 2.2 moved this setting from the stream configuration to the job configuration.
      harness.getStreamConfig().getConfiguration().addAll(checkpoints.toConfiguration());
      harness.getEnvironment().getJobConfiguration().addAll(checkpoints.toConfiguration());
      harness.open();
      function.forwardSplits(context, StreamerUtil.createMetaClient(conf), splits);
    }

    assertEquals(splits.size(), context.splits.size());
    assertTrue(context.batches.stream().anyMatch(batch -> batch.getSplits().size() > 1));
    for (SplitBatch batch : context.batches) {
      String key = batch.getRoutingFileId();
      int group = KeyGroupRangeAssignment.assignToKeyGroup(key, maxParallelism);
      assertNull(batch.getReaderId());
      for (MergeOnReadInputSplit split : batch.getSplits()) {
        assertEquals(group, KeyGroupRangeAssignment.assignToKeyGroup(split.getFileId(), maxParallelism));
        for (int parallelism : new int[] {2, 8}) {
          assertEquals(KeyGroupRangeAssignment.assignKeyToParallelOperator(split.getFileId(), maxParallelism, parallelism),
              KeyGroupRangeAssignment.assignKeyToParallelOperator(key, maxParallelism, parallelism));
        }
      }
    }
  }

  @Test
  void testUnalignedFileIdBatchesPreserveCommitOrderAcrossKeyGroups() throws IOException {
    conf.set(FlinkOptions.READ_TASKS, 4);
    // At max parallelism 128, file2 and file7 share group 112. Group 119 also belongs to reader 3.
    List<MergeOnReadInputSplit> splits = List.of(
        newSplit(2, Option.empty(), "001"),
        newSplit(5, Option.empty(), "002"),
        newSplit(7, Option.empty(), "003"));
    CollectingSourceContext context = new CollectingSourceContext();
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    function.initializeSplitAssigner(4, 128, true);
    function.forwardSplits(context, StreamerUtil.createMetaClient(conf), splits);

    assertEquals(splits, context.splits);
    assertEquals(3, context.batches.size());
    assertNotNull(context.batches.get(0).getSerializedTableState());
    assertSame(context.batches.get(0).getSerializedTableState(), context.batches.get(2).getSerializedTableState());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPreV8BatchesWithoutTableState(boolean append) throws IOException {
    conf.set(FlinkOptions.PATH, new File(tempFile, "v6").getAbsolutePath());
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.SIX.versionCode());
    conf.set(FlinkOptions.OPERATION, append ? "insert" : "upsert");
    conf.set(FlinkOptions.READ_TASKS, 1);
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    int limit = StreamReadMonitoringFunction.MAX_SPLITS_PER_BATCH;
    List<MergeOnReadInputSplit> splits = IntStream.rangeClosed(0, limit)
        .mapToObj(i -> newSplit(i, i % 2 == 0 ? Option.empty() : Option.of(List.of("log" + i))))
        .collect(Collectors.toList());
    CollectingSourceContext context = new CollectingSourceContext();
    TestUtils.getMonitorFunc(conf, 1).forwardSplits(context, metaClient, splits);

    assertEquals(splits, context.splits);
    assertEquals(List.of(limit, 1), context.batches.stream().map(batch -> batch.getSplits().size()).collect(Collectors.toList()));
    context.batches.forEach(batch -> {
      assertEquals(append ? 0 : null, batch.getReaderId());
      assertNull(batch.getSerializedTableState());
    });
  }

  private MergeOnReadInputSplit newSplit(int number, Option<List<String>> logs) {
    return newSplit(number, logs, "002");
  }

  private MergeOnReadInputSplit newSplit(int number, Option<List<String>> logs, String latestCommit) {
    return new MergeOnReadInputSplit(number, null, logs, latestCommit, conf.get(FlinkOptions.PATH),
        1024, "payload_combine", null, "file" + number, "par1");
  }

  @Test
  public void testCheckpointRestoreWithLimit() throws Exception {
    conf.set(FlinkOptions.READ_SPLITS_LIMIT, 2);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    HoodieInstant firstCommit = metaClient.getCommitsTimeline().filterCompletedInstants().lastInstant().get();
    // Use one key group so only read.splits.limit determines the batch boundaries.
    StreamReadMonitoringFunction function = TestUtils.getMonitorFunc(conf);
    List<SplitBatch> first;
    OperatorSubtaskState state;
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(function)) {
      harness.open();
      first = pollBatches(function);
      assertEquals(1, first.size());
      assertEquals(2, first.get(0).getSplits().size());
      assertEquals(firstCommit.getCompletionTime(), function.getIssuedOffset());
      state = harness.snapshot(1, 1);
      first.addAll(pollBatches(function));
      assertEquals(2, first.size());
      assertSame(first.get(0).getSerializedTableState(), first.get(1).getSerializedTableState());
      assertDiscovery(first, firstCommit);
      assertEquals("par1,par2,par3,par4", partitionPaths(first));
    }

    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    HoodieInstant secondCommit = metaClient.reloadActiveTimeline().getCommitsTimeline()
        .filterCompletedInstants().lastInstant().get();
    StreamReadMonitoringFunction restored = TestUtils.getMonitorFunc(conf);
    try (AbstractStreamOperatorTestHarness<SplitBatch> harness = createHarness(restored)) {
      harness.setup();
      harness.initializeState(state);
      harness.open();
      List<SplitBatch> pending = pollBatches(restored);
      assertDiscovery(pending, firstCommit);
      assertEquals(1, pending.size());
      assertEquals(first.get(1).getSplits().stream().map(MergeOnReadInputSplit::getFileId).collect(Collectors.toList()),
          pending.get(0).getSplits().stream().map(MergeOnReadInputSplit::getFileId).collect(Collectors.toList()));
      assertNotSame(first.get(0).getSerializedTableState(), pending.get(0).getSerializedTableState());
      assertEquals(firstCommit.getCompletionTime(), restored.getIssuedOffset());

      List<SplitBatch> next = pollBatches(restored);
      assertDiscovery(next, secondCommit);
      assertEquals("par5,par6", partitionPaths(next));
      assertNotSame(pending.get(0).getSerializedTableState(), next.get(0).getSerializedTableState());
      assertEquals(secondCommit.getCompletionTime(), restored.getIssuedOffset());
      assertTrue(pollBatches(restored).isEmpty(), "The next poll must not replay either discovery");
    }
  }

  private static List<SplitBatch> pollBatches(StreamReadMonitoringFunction monitor) throws IOException {
    CollectingSourceContext context = new CollectingSourceContext();
    monitor.monitorDirAndForwardSplits(context);
    return context.batches;
  }

  private static String partitionPaths(List<SplitBatch> batches) {
    return batches.stream().flatMap(batch -> batch.getSplits().stream())
        .map(TestUtils::getSplitPartitionPath).sorted().collect(Collectors.joining(","));
  }

  private static void assertDiscovery(List<SplitBatch> batches, HoodieInstant commit) {
    for (SplitBatch batch : batches) {
      assertNotNull(batch.getSerializedTableState());
      for (MergeOnReadInputSplit split : batch.getSplits()) {
        assertEquals(commit.requestedTime(), split.getLatestCommit());
        assertTrue(split.getInstantRange().isPresent());
      }
    }
  }

  private static boolean isPointInstantRange(InstantRange instantRange, String timestamp) {
    return instantRange != null
        && Objects.equals(timestamp, instantRange.getStartInstantOpt().get())
        && Objects.equals(timestamp, instantRange.getEndInstantOpt().get());
  }

  private AbstractStreamOperatorTestHarness<SplitBatch> createHarness(
      StreamReadMonitoringFunction function) throws Exception {
    return createHarness(function, 1, 1);
  }

  private AbstractStreamOperatorTestHarness<SplitBatch> createHarness(
      StreamReadMonitoringFunction function, int readerParallelism, int maxParallelism) throws Exception {
    ResultPartitionWriter writer = mock(ResultPartitionWriter.class);
    when(writer.getNumberOfSubpartitions()).thenReturn(readerParallelism);
    when(writer.getNumTargetKeyGroups()).thenReturn(maxParallelism);
    AbstractStreamOperatorTestHarness<SplitBatch> harness =
        new AbstractStreamOperatorTestHarness<>(new StreamReadMonitoringOperator(function), 1, 1, 0);
    harness.getEnvironment().addOutputs(Collections.singletonList(writer));
    return harness;
  }

  private void runAsync(
      CollectingSourceContext sourceContext,
      StreamReadMonitoringFunction function) {
    Thread task = new Thread(() -> {
      try {
        function.run(sourceContext);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
    task.start();
  }

  /**
   * Source context that collects the outputs in to a list.
   */
  private static class CollectingSourceContext implements SourceFunctionAdapter.SourceContext<SplitBatch> {
    private final List<SplitBatch> batches = new ArrayList<>();
    private final List<MergeOnReadInputSplit> splits = new ArrayList<>();
    @Getter
    private final Object checkpointLock = new Object();
    private volatile CountDownLatch latch;

    CollectingSourceContext() {
      this(new CountDownLatch(0));
    }

    CollectingSourceContext(CountDownLatch latch) {
      this.latch = latch;
    }

    @Override
    public void collect(SplitBatch element) {
      batches.add(element);
      for (MergeOnReadInputSplit split : element.getSplits()) {
        splits.add(split);
        latch.countDown();
      }
    }

    @Override
    public void collectWithTimestamp(SplitBatch element, long timestamp) {
      collect(element);
    }

    @Override
    public void emitWatermark(Watermark mark) {

    }

    @Override
    public void markAsTemporarilyIdle() {

    }

    @Override
    public void close() {

    }

    public void reset(CountDownLatch latch) {
      this.latch = latch;
      this.batches.clear();
      this.splits.clear();
    }

    public String getPartitionPaths() {
      return this.splits.stream()
          .map(TestUtils::getSplitPartitionPath)
          .distinct()
          .sorted(Comparator.naturalOrder())
          .collect(Collectors.joining(","));
    }
  }
}
