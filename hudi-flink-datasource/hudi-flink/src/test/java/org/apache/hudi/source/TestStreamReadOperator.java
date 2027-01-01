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

import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.table.format.mor.MergeOnReadInputFormat;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;
import org.apache.hudi.table.format.mor.MergeOnReadTableState;
import org.apache.hudi.util.HoodieSchemaConverter;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestUtils;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.serialization.TypeInformationSerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.flink.streaming.runtime.tasks.StreamTaskActionExecutor;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxDefaultAction;
import org.apache.flink.streaming.runtime.tasks.mailbox.SteppingMailboxProcessor;
import org.apache.flink.streaming.util.CollectingSourceContext;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.CompressedSerializedValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness.repackageState;
import static org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness.repartitionOperatorState;
import static org.apache.hudi.configuration.FlinkOptions.TABLE_TYPE;
import static org.apache.hudi.configuration.FlinkOptions.TABLE_TYPE_MERGE_ON_READ;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Test cases for {@link StreamReadOperator}.
 */
public class TestStreamReadOperator {
  private static final Map<String, String> EXPECTED = new HashMap<>();
  private static final String TIME_CHARACTERISTIC = "timechar";
  private static final int MINI_BATCH_SIZE = 2048;

  static {
    EXPECTED.put("par1", "+I[id1, Danny, 23, 1970-01-01T00:00:00.001, par1], +I[id2, Stephen, 33, 1970-01-01T00:00:00.002, par1]");
    EXPECTED.put("par2", "+I[id3, Julian, 53, 1970-01-01T00:00:00.003, par2], +I[id4, Fabian, 31, 1970-01-01T00:00:00.004, par2]");
    EXPECTED.put("par3", "+I[id5, Sophia, 18, 1970-01-01T00:00:00.005, par3], +I[id6, Emma, 20, 1970-01-01T00:00:00.006, par3]");
    EXPECTED.put("par4", "+I[id7, Bob, 44, 1970-01-01T00:00:00.007, par4], +I[id8, Han, 56, 1970-01-01T00:00:00.008, par4]");
  }

  private final TypeInformationSerializationSchema<SplitBatch> wire = new TypeInformationSerializationSchema<>(
      TypeInformation.of(SplitBatch.class), new ExecutionConfig());
  private Configuration conf;

  @TempDir
  File tempFile;

  @BeforeEach
  public void before() {
    final String basePath = tempFile.getAbsolutePath();
    conf = TestConfigurations.getDefaultConf(basePath);
    conf.set(TABLE_TYPE, TABLE_TYPE_MERGE_ON_READ);
  }

  @Test
  void testWriteRecords() throws Exception {
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> harness = createReader()) {
      harness.setup();
      harness.open();

      SteppingMailboxProcessor processor = createLocalMailbox(harness);
      StreamReadMonitoringFunction func = TestUtils.getMonitorFunc(conf);

      SplitBatch batch = generateBatch(func);
      assertEquals(4, batch.getSplits().size());
      harness.processElement(batch, -1);
      for (int i = 0; i < 4; i++) {
        assertTrue(processor.runMailboxStep());
      }
      // Assert the output has expected elements.
      TestData.assertRowDataEquals(harness.extractOutputValues(), TestData.DATA_SET_INSERT);

      TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
      harness.processElement(generateBatch(func), -1);
      for (int i = 0; i < 4; i++) {
        assertTrue(processor.runMailboxStep());
      }
      // The result sets behaves like append only: DATA_SET_ONE + DATA_SET_TWO
      List<RowData> expected = new ArrayList<>(TestData.DATA_SET_INSERT);
      expected.addAll(TestData.DATA_SET_UPDATE_INSERT);
      TestData.assertRowDataEquals(harness.extractOutputValues(), expected);
    }
  }

  @Test
  public void testCheckpoint() throws Exception {
    // Received emitted splits: split1, split2, split3, split4, checkpoint request is triggered
    // when reading records from split1.
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> harness = createReader()) {
      harness.setup();
      harness.open();

      SteppingMailboxProcessor processor = createLocalMailbox(harness);
      StreamReadMonitoringFunction func = TestUtils.getMonitorFunc(conf);

      SplitBatch batch = generateBatch(func);
      List<MergeOnReadInputSplit> splits = batch.getSplits();
      assertEquals(4, splits.size());
      harness.processElement(batch, 1);

      // Trigger snapshot state, it will start to work once all records from split0 are read.
      processor.getMainMailboxExecutor()
          .execute(() -> harness.snapshot(1, 3), "Trigger snapshot");

      assertTrue(processor.runMailboxStep(), "Should have processed the split0");
      assertTrue(processor.runMailboxStep(), "Should have processed the snapshot state action");

      assertThat(TestData.rowDataToString(harness.extractOutputValues()),
          is(getSplitExpected(Collections.singletonList(splits.get(0)), EXPECTED)));

      // Read records from split1.
      assertTrue(processor.runMailboxStep(), "Should have processed the split1");

      // Read records from split2.
      assertTrue(processor.runMailboxStep(), "Should have processed the split2");

      // Read records from split3.
      assertTrue(processor.runMailboxStep(), "Should have processed the split3");

      // Assert the output has expected elements.
      TestData.assertRowDataEquals(harness.extractOutputValues(), TestData.DATA_SET_INSERT);
    }
  }

  @Test
  public void testCheckpointRestoreWithRawSplits() throws Exception {
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    OperatorSubtaskState state;
    final List<MergeOnReadInputSplit> splits;
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> harness = createReader()) {
      harness.setup();
      harness.open();

      StreamReadMonitoringFunction func = TestUtils.getMonitorFunc(conf);

      SplitBatch batch = generateBatch(func);
      splits = batch.getSplits();
      assertEquals(4, splits.size());

      // Checkpoints still store the original splits directly in the operator's list state.
      harness.processElement(batch, -1);

      // Read all records from the first 2 splits.
      SteppingMailboxProcessor localMailbox = createLocalMailbox(harness);
      for (int i = 0; i < 2; i++) {
        assertTrue(localMailbox.runMailboxStep(), "Should have processed the split#" + i);
      }

      assertThat(TestData.rowDataToString(harness.extractOutputValues()),
          is(getSplitExpected(splits.subList(0, 2), EXPECTED)));

      // Snapshot state now,  there are 2 splits left in the state.
      state = harness.snapshot(1, 1);
    }

    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> harness = createReader()) {
      harness.setup();
      // Recover to process the remaining splits.
      harness.initializeState(state);
      harness.open();

      SteppingMailboxProcessor localMailbox = createLocalMailbox(harness);

      for (int i = 2; i < 4; i++) {
        assertTrue(localMailbox.runMailboxStep(), "Should have processed one split#" + i);
      }

      // expect to output the left data
      assertThat(TestData.rowDataToString(harness.extractOutputValues()),
          is(getSplitExpected(splits.subList(2, 4), EXPECTED)));
    }
  }

  @Test
  void testRestoreQueuedSplitsAndReceiveNewSplitsAfterScaleDown() throws Exception {
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    Configuration parallel = new Configuration(conf);
    parallel.set(FlinkOptions.READ_TASKS, 2);
    parallel.set(FlinkOptions.OPERATION, "insert");
    List<SplitBatch> queued = generateBatches(TestUtils.getMonitorFunc(parallel));
    queued.sort(Comparator.comparingInt(SplitBatch::getReaderId));
    OperatorSubtaskState[] states = new OperatorSubtaskState[2];
    assertEquals(states.length, queued.size());
    for (int subtask = 0; subtask < states.length; subtask++) {
      try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader(2, subtask)) {
        reader.setup(TestConfigurations.SERIALIZER);
        reader.open();
        SplitBatch delivered = wire.deserialize(wire.serialize(queued.get(subtask)));
        assertEquals(subtask, delivered.getReaderId());
        reader.processElement(delivered, -1);
        states[subtask] = reader.snapshot(1, 1);
      }
    }

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    SplitBatch next = generateBatch(TestUtils.getMonitorFunc(conf));
    assertEquals(4, next.getSplits().size());
    MergeOnReadInputFormat format = spy(createInputFormat());
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> restored = createReader(format, 1, 0)) {
      SteppingMailboxProcessor mailbox = restoreReader(restored, repartitionOperatorState(repackageState(states), 2, 2, 1, 0));
      // Queue another discovery before the restored splits open.
      SplitBatch delivered = wire.deserialize(wire.serialize(next));
      assertEquals(0, delivered.getReaderId());
      restored.processElement(delivered, -1);
      assertTrue(mailbox.runMailboxStep());
      assertTrue(mailbox.runMailboxStep());
      TestData.assertRowDataEquals(restored.extractOutputValues(), TestData.DATA_SET_INSERT_SEPARATE_PARTITION);
      restored.getOutput().clear();

      for (int i = 0; i < delivered.getSplits().size(); i++) {
        assertTrue(mailbox.runMailboxStep());
      }
      TestData.assertRowDataEquals(restored.extractOutputValues(), TestData.DATA_SET_INSERT);

      ArgumentCaptor<TableState> snapshots = ArgumentCaptor.forClass(TableState.class);
      verify(format, times(queued.size() + delivered.getSplits().size())).open(any(), snapshots.capture());
      List<TableState> opened = snapshots.getAllValues();
      assertNotNull(opened.get(0));
      assertSame(opened.get(0), opened.get(1));
      assertNotSame(opened.get(1), opened.get(2));
      assertEquals(tempFile.getAbsolutePath(), opened.get(2).getBasePath().toString());
      opened.subList(2, opened.size()).forEach(state -> assertSame(opened.get(2), state));
    }
  }

  @Test
  void testDecodeOnceWhenFirstSplitOfEachBatchOpens() throws Exception {
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    SplitBatch first = generateBatch(monitor);
    assertEquals(2, first.getSplits().size());
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
    SplitBatch next = generateBatch(monitor);
    CompressedSerializedValue<TableState> firstState = spy(first.getSerializedTableState());
    CompressedSerializedValue<TableState> nextState = spy(next.getSerializedTableState());
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      reader.setup(TestConfigurations.SERIALIZER);
      reader.open();
      reader.processElement(new SplitBatch(first.getReaderId(), first.getSplits(), firstState), -1);
      reader.processElement(new SplitBatch(next.getReaderId(), next.getSplits(), nextState), -1);
      assertEquals(1, reader.getTaskMailbox().size(), "Queued batches should share a single scheduled read");
      reader.snapshot(1, 1);
      verify(firstState, never()).deserializeValue(any());

      SteppingMailboxProcessor mailbox = createLocalMailbox(reader);
      assertTrue(mailbox.runMailboxStep());
      assertTrue(mailbox.runMailboxStep());
      verify(firstState).deserializeValue(any());
      verify(nextState, never()).deserializeValue(any());
      assertTrue(mailbox.runMailboxStep());
      verify(nextState).deserializeValue(any());
      assertFalse(reader.getTaskMailbox().hasMail(), "No read should remain scheduled after the last split");
    }
  }

  private HoodieTableMetaClient writeFullScan(List<RowData> rows, HoodieTableVersion version) throws Exception {
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, version.versionCode());
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    conf.set(FlinkOptions.CHANGELOG_ENABLED, true);
    conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 1);
    TestData.writeData(rows.subList(0, 1), conf);
    TestData.writeData(rows.subList(1, 2), conf);
    TestData.writeData(rows.subList(2, rows.size()), conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    assertEquals(version, metaClient.getTableConfig().getTableVersion());
    return metaClient;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPreV8BatchKeepsSnapshotWhenCommitCompletesBetweenSplits(boolean restore) throws Exception {
    List<RowData> rows = TestData.DATA_SET_INSERT.subList(0, 4);
    HoodieTableMetaClient metaClient = writeFullScan(rows, HoodieTableVersion.SIX);
    HoodieInstant middle = metaClient.getCommitsTimeline().filterCompletedInstants().nthInstant(1).get();
    HoodieCommitMetadata metadata = TestUtils.deleteInstantFile(metaClient, middle);

    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    SplitBatch batch = generateBatch(monitor);
    assertEquals(2, batch.getSplits().size());
    assertFalse(batch.getSerializedTableState().deserializeValue(getClass().getClassLoader()).isCommitted(middle.requestedTime()));
    // Read par2 first, while the second write to par1 is still inflight.
    batch.getSplits().sort(Comparator.comparing(MergeOnReadInputSplit::getPartitionPath).reversed());
    SplitBatch delivered = wire.deserialize(wire.serialize(batch));
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      SteppingMailboxProcessor mailbox;
      if (restore) {
        mailbox = restoreReader(reader, snapshotQueuedBatch(delivered));
      } else {
        reader.open();
        reader.processElement(delivered, -1);
        mailbox = createLocalMailbox(reader);
      }
      assertTrue(mailbox.runMailboxStep());
      TestUtils.saveInstantAsComplete(metaClient, middle, metadata);
      assertTrue(mailbox.runMailboxStep());
      // Both splits use the same snapshot even though the middle write has since completed.
      TestData.assertRowDataEquals(reader.extractOutputValues(), List.of(rows.get(0), rows.get(2), rows.get(3)));
      // The v1 timeline filters by requested time, so it cannot rediscover this earlier write.
      assertTrue(generateBatches(monitor).isEmpty());
    }
  }

  @Test
  void testV10DiscoversLateCommitOnNextPoll() throws Exception {
    List<RowData> rows = TestData.DATA_SET_INSERT.subList(0, 4);
    HoodieTableMetaClient metaClient = writeFullScan(rows, HoodieTableVersion.TEN);
    HoodieInstant middle = metaClient.getCommitsTimeline().filterCompletedInstants().nthInstant(1).get();
    HoodieCommitMetadata metadata = TestUtils.deleteInstantFile(metaClient, middle);

    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    SplitBatch first = generateBatch(monitor);
    assertNotNull(first.getSerializedTableState());
    TestUtils.saveInstantAsComplete(metaClient, middle, metadata);

    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      reader.open();
      SteppingMailboxProcessor mailbox = createLocalMailbox(reader);
      reader.processElement(wire.deserialize(wire.serialize(first)), -1);
      for (int i = 0; i < first.getSplits().size(); i++) {
        assertTrue(mailbox.runMailboxStep());
      }
      TestData.assertRowDataEquals(reader.extractOutputValues(), List.of(rows.get(0), rows.get(2), rows.get(3)));

      // The write started before the discovery offset but completed after it.
      SplitBatch next = generateBatch(monitor);
      assertEquals(1, next.getSplits().size());
      assertTrue(next.getSplits().get(0).getInstantRange().get().isInRange(middle.requestedTime()));
      reader.processElement(wire.deserialize(wire.serialize(next)), -1);
      assertTrue(mailbox.runMailboxStep());
      TestData.assertRowDataEquals(reader.extractOutputValues(), rows);
      assertTrue(generateBatches(monitor).isEmpty());
    }
  }

  private OperatorSubtaskState snapshotQueuedBatch(SplitBatch batch) throws Exception {
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      reader.open();
      reader.processElement(batch, -1);
      return reader.snapshot(1, 1);
    }
  }

  @Test
  void testRestoreFullScanUsesCurrentMetadataForRawSplits() throws Exception {
    List<RowData> expected = CollectionUtils.combine(TestData.dataSetInsert(1, 2), largeBatch());
    HoodieTableMetaClient metaClient = writeFullScan(expected, HoodieTableVersion.SIX);
    HoodieInstant middle = metaClient.getCommitsTimeline().filterCompletedInstants().nthInstant(1).get();
    HoodieCommitMetadata metadata = TestUtils.deleteInstantFile(metaClient, middle);

    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    SplitBatch split = generateBatch(monitor);
    assertFalse(split.getSerializedTableState().deserializeValue(getClass().getClassLoader()).isCommitted(middle.requestedTime()));
    assertTrue(split.getSplits().get(0).getInstantRange().isEmpty());
    assertPreV8RangePlanning(split.getSplits().get(0).getLatestCommit(), middle.requestedTime());

    // Only raw splits are checkpointed. A restored batch captures the timeline again.
    OperatorSubtaskState queued = snapshotQueuedBatch(wire.deserialize(wire.serialize(split)));
    TestUtils.saveInstantAsComplete(metaClient, middle, metadata);
    OperatorSubtaskState checkpoint;
    List<RowData> rows;
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      SteppingMailboxProcessor mailbox = restoreReader(reader, queued);
      assertTrue(mailbox.runMailboxStep());
      rows = reader.extractOutputValues();
      assertEquals(MINI_BATCH_SIZE, rows.size());
      checkpoint = reader.snapshot(1, 1);
    }
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      SteppingMailboxProcessor mailbox = restoreReader(reader, checkpoint);
      assertTrue(mailbox.runMailboxStep());
      rows.addAll(reader.extractOutputValues());
      TestData.assertRowDataEquals(rows, expected);
      // Pre-v8 discovery uses requested times, so the late commit is already behind the cursor.
      assertTrue(generateBatches(monitor).isEmpty());
    }
  }

  private void assertPreV8RangePlanning(String end, String pending) throws Exception {
    Configuration incremental = new Configuration(conf);
    incremental.set(FlinkOptions.READ_END_COMMIT, end);
    SplitBatch ranged = generateBatch(TestUtils.getMonitorFunc(incremental));
    assertFalse(ranged.getSerializedTableState().deserializeValue(getClass().getClassLoader()).isCommitted(pending));
    assertTrue(ranged.getSplits().get(0).getInstantRange().get().isInRange(pending));
    // Start before the pending write so the numeric bounds still include it.
    incremental.set(FlinkOptions.READ_START_COMMIT, "001");
    SplitBatch exact = generateBatch(TestUtils.getMonitorFunc(incremental));
    assertEquals(InstantRange.RangeType.EXACT_MATCH, exact.getSplits().get(0).getInstantRange().get().getRangeType());
    assertFalse(exact.getSplits().get(0).getInstantRange().get().isInRange(pending));
    assertFalse(exact.getSerializedTableState().deserializeValue(getClass().getClassLoader()).isCommitted(pending));
  }

  private static List<RowData> largeBatch() {
    return TestData.dataSetInsert(IntStream.range(100, 100 + MINI_BATCH_SIZE + 23).toArray());
  }

  @Test
  void testCheckpointPartialSplitAndQueuedBatch() throws Exception {
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    List<RowData> rows = largeBatch();
    TestData.writeData(rows, conf);
    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    SplitBatch first = generateBatch(monitor);
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    SplitBatch next = generateBatch(monitor);
    CompressedSerializedValue<TableState> queuedState = spy(next.getSerializedTableState());

    OperatorSubtaskState checkpoint;
    List<RowData> consumed;
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      reader.setup(TestConfigurations.SERIALIZER);
      reader.open();
      reader.processElement(first, -1);
      assertTrue(createLocalMailbox(reader).runMailboxStep());
      consumed = reader.extractOutputValues();
      assertEquals(MINI_BATCH_SIZE, consumed.size());
      reader.processElement(new SplitBatch(next.getReaderId(), next.getSplits(), queuedState), -1);
      checkpoint = reader.snapshot(1, 1);
      verify(queuedState, never()).deserializeValue(any());
    }

    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      SteppingMailboxProcessor mailbox = restoreReader(reader, checkpoint);
      assertTrue(mailbox.runMailboxStep());
      consumed.addAll(reader.extractOutputValues());
      TestData.assertRowDataEquals(consumed, rows);
      reader.getOutput().clear();
      assertTrue(mailbox.runMailboxStep());
      assertTrue(mailbox.runMailboxStep());
      TestData.assertRowDataEquals(reader.extractOutputValues(), TestData.DATA_SET_INSERT_SEPARATE_PARTITION);
    }
  }

  @Test
  void testRestorePartialSplitWithNewerDiscoveryQueued() throws Exception {
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, 6);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    conf.set(FlinkOptions.READ_SPLITS_LIMIT, 1);
    TestData.writeData(largeBatch(), conf);
    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    SplitBatch first = generateBatch(monitor);
    assertTrue(first.getSplits().get(0).getLogPaths().map(paths -> !paths.isEmpty()).orElse(false));

    OperatorSubtaskState checkpoint;
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      reader.setup(TestConfigurations.SERIALIZER);
      reader.open();
      reader.processElement(first, -1);
      assertTrue(createLocalMailbox(reader).runMailboxStep());
      assertEquals(MINI_BATCH_SIZE, reader.extractOutputValues().size());

      TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
      reader.processElement(generateBatch(monitor), -1);
      checkpoint = reader.snapshot(1, 1);
    }

    // The restored first split sees the current timeline, just as a raw legacy split does.
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    HoodieInstant firstCommit = metaClient.getCommitsTimeline().filterCompletedInstants().firstInstant().get();
    metaClient.getActiveTimeline().revertToInflight(firstCommit);
    conf.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.FILE_IMPL_KEY, RecordingLocalFileSystem.class.getName());
    conf.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.DISABLE_CACHE_KEY, "true");
    try (OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader = createReader()) {
      SteppingMailboxProcessor mailbox = restoreReader(reader, checkpoint);
      SplitBatch next = generateBatch(monitor);
      assertNotNull(next.getSerializedTableState());
      reader.processElement(next, -1);
      RecordingLocalFileSystem.reset(); // Count only the metadata reads at split open.
      assertTrue(mailbox.runMailboxStep());
      assertTrue(reader.extractOutputValues().isEmpty(), "The first commit is now inflight");
      assertTrue(mailbox.runMailboxStep());
      assertTrue(mailbox.runMailboxStep());
      TestData.assertRowDataEquals(reader.extractOutputValues(), TestData.DATA_SET_INSERT_SEPARATE_PARTITION);
      assertTrue(RecordingLocalFileSystem.count(Call.operation("open").and(Call.underMetaFolder().negate())) > 0);
      // Restored splits share one metadata load. The new batch carries its discovery snapshot.
      assertEquals(1, RecordingLocalFileSystem.count(Call.operation("open").and(Call.pathEndsWith("/.hoodie/hoodie.properties"))));
      assertEquals(1, RecordingLocalFileSystem.count(Call.operation("listStatus", "listLocatedStatus").and(Call.pathEndsWith("/.hoodie"))));
    } finally {
      RecordingLocalFileSystem.reset();
    }
  }

  private SteppingMailboxProcessor restoreReader(
      OneInputStreamOperatorTestHarness<SplitBatch, RowData> reader, OperatorSubtaskState checkpoint) throws Exception {
    reader.setup(TestConfigurations.SERIALIZER);
    reader.initializeState(checkpoint);
    reader.open();
    return createLocalMailbox(reader);
  }

  private static String getSplitExpected(List<MergeOnReadInputSplit> splits, Map<String, String> expected) {
    return splits.stream()
        .map(MergeOnReadInputSplit::getPartitionPath)
        .map(expected::get)
        .sorted(Comparator.naturalOrder())
        .collect(Collectors.toList()).toString();
  }

  private SplitBatch generateBatch(StreamReadMonitoringFunction func) throws Exception {
    List<SplitBatch> batches = generateBatches(func);
    assertEquals(1, batches.size());
    return batches.get(0);
  }

  private List<SplitBatch> generateBatches(StreamReadMonitoringFunction func) throws Exception {
    final List<SplitBatch> splits = new ArrayList<>();
    func.open(conf);
    func.monitorDirAndForwardSplits(new CollectingSourceContext<>(new Object(), splits));
    return splits;
  }

  private OneInputStreamOperatorTestHarness<SplitBatch, RowData> createReader() throws Exception {
    return createReader(1, 0);
  }

  private OneInputStreamOperatorTestHarness<SplitBatch, RowData> createReader(int parallelism, int subtask) throws Exception {
    return createReader(createInputFormat(), parallelism, subtask);
  }

  private MergeOnReadInputFormat createInputFormat() {
    final HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);

    // This input format is used to opening the emitted split.
    TableSchemaResolver schemaResolver = new TableSchemaResolver(metaClient);
    final HoodieSchema tableSchema;
    try {
      tableSchema = schemaResolver.getTableSchema();
    } catch (Exception e) {
      throw new HoodieException("Get table avro schema error", e);
    }
    final DataType rowDataType = HoodieSchemaConverter.convertToDataType(tableSchema);
    final RowType rowType = (RowType) rowDataType.getLogicalType();
    final MergeOnReadTableState<MergeOnReadInputSplit> hoodieTableState = new MergeOnReadTableState(
        rowType,
        TestConfigurations.ROW_TYPE,
        tableSchema.toString(),
        HoodieSchemaConverter.convertToSchema(TestConfigurations.ROW_TYPE).toString(),
        Collections.emptyList());
    return MergeOnReadInputFormat.builder()
        .config(conf)
        .tableState(hoodieTableState)
        .fieldTypes(rowDataType.getChildren())
        .emitDelete(true)
        .build();
  }

  private OneInputStreamOperatorTestHarness<SplitBatch, RowData> createReader(
      MergeOnReadInputFormat inputFormat, int parallelism, int subtask) throws Exception {
    OneInputStreamOperatorFactory<SplitBatch, RowData> factory = StreamReadOperator.factory(inputFormat);
    OneInputStreamOperatorTestHarness<SplitBatch, RowData> harness = new OneInputStreamOperatorTestHarness<>(
            factory, 2, parallelism, subtask);
    harness.getStreamConfig().getConfiguration().setString(TIME_CHARACTERISTIC, "0");

    return harness;
  }

  private SteppingMailboxProcessor createLocalMailbox(
      OneInputStreamOperatorTestHarness<SplitBatch, RowData> harness) {
    return new SteppingMailboxProcessor(
        MailboxDefaultAction.Controller::suspendDefaultAction,
        harness.getTaskMailbox(),
        StreamTaskActionExecutor.IMMEDIATE);
  }
}
