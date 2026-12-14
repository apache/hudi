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
import org.apache.hudi.common.table.TableSchemaResolver;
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
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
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

  private final TypeInformationSerializationSchema<MergeOnReadInputSplit> wire = new TypeInformationSerializationSchema<>(
      TypeInformation.of(MergeOnReadInputSplit.class), new ExecutionConfig());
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
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> harness = createReader()) {
      harness.setup();
      harness.open();

      SteppingMailboxProcessor processor = createLocalMailbox(harness);
      StreamReadMonitoringFunction func = TestUtils.getMonitorFunc(conf);

      List<MergeOnReadInputSplit> splits = generateSplits(func);
      assertThat("Should have 4 splits", splits.size(), is(4));
      for (MergeOnReadInputSplit split : splits) {
        // Process this element to enqueue to mail-box.
        harness.processElement(split, -1);

        // Run the mail-box once to read all records from the given split.
        assertThat("Should process 1 split", processor.runMailboxStep());
      }
      // Assert the output has expected elements.
      TestData.assertRowDataEquals(harness.extractOutputValues(), TestData.DATA_SET_INSERT);

      TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
      final List<MergeOnReadInputSplit> splits2 = generateSplits(func);
      assertThat("Should have 4 splits", splits2.size(), is(4));
      for (MergeOnReadInputSplit split : splits2) {
        // Process this element to enqueue to mail-box.
        harness.processElement(split, -1);

        // Run the mail-box once to read all records from the given split.
        assertThat("Should processed 1 split", processor.runMailboxStep());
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
    long timestamp = 0;
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> harness = createReader()) {
      harness.setup();
      harness.open();

      SteppingMailboxProcessor processor = createLocalMailbox(harness);
      StreamReadMonitoringFunction func = TestUtils.getMonitorFunc(conf);

      List<MergeOnReadInputSplit> splits = generateSplits(func);
      assertThat("Should have 4 splits", splits.size(), is(4));

      for (MergeOnReadInputSplit split : splits) {
        harness.processElement(split, ++timestamp);
      }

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
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> harness = createReader()) {
      harness.setup();
      harness.open();

      StreamReadMonitoringFunction func = TestUtils.getMonitorFunc(conf);

      splits = generateSplits(func);
      assertThat("Should have 4 splits", splits.size(), is(4));

      // Older checkpoints stored the original splits directly in the operator's list state.
      for (MergeOnReadInputSplit split : splits) {
        harness.processElement(((SplitWithTableState) split).getSplit(), -1);
      }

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

    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> harness = createReader()) {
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
    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    List<MergeOnReadInputSplit> queued = generateSplits(monitor);
    OperatorSubtaskState[] states = new OperatorSubtaskState[2];
    assertEquals(states.length, queued.size());
    for (int subtask = 0; subtask < states.length; subtask++) {
      try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader(2, subtask)) {
        reader.setup(TestConfigurations.SERIALIZER);
        reader.open();
        reader.processElement(queued.get(subtask), -1);
        states[subtask] = reader.snapshot(1, 1);
      }
    }

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<MergeOnReadInputSplit> next = generateSplits(monitor);
    assertEquals(4, next.size());
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> restored = createReader()) {
      SteppingMailboxProcessor mailbox = restoreReader(restored, repartitionOperatorState(repackageState(states), 2, 2, 1, 0));
      assertTrue(mailbox.runMailboxStep());
      assertTrue(mailbox.runMailboxStep());
      TestData.assertRowDataEquals(restored.extractOutputValues(), TestData.DATA_SET_INSERT_SEPARATE_PARTITION);
      restored.getOutput().clear();

      // Deliver the new splits independently, starting with the last split from discovery.
      Collections.reverse(next);
      List<MergeOnReadInputSplit> accepted = new ArrayList<>();
      for (MergeOnReadInputSplit split : next) {
        SplitWithTableState delivered = (SplitWithTableState) wire.deserialize(wire.serialize(split));
        restored.processElement(delivered, -1);
        accepted.add(delivered.getSplit());
        assertTrue(mailbox.runMailboxStep());
      }
      assertEquals(tempFile.getAbsolutePath(), accepted.get(0).getTableState().getBasePath().toString());
      for (MergeOnReadInputSplit split : accepted) {
        assertSame(accepted.get(0).getTableState(), split.getTableState());
      }
      assertNull(InstantiationUtil.clone(accepted.get(0)).getTableState());
      TestData.assertRowDataEquals(restored.extractOutputValues(), TestData.DATA_SET_INSERT);
    }
  }

  @Test
  void testDecodeOnceWhenFirstSplitOfEachDiscoveryOpens() throws Exception {
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, 6);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    List<MergeOnReadInputSplit> first = generateSplits(monitor);
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
    SplitWithTableState next = (SplitWithTableState) generateSplits(monitor).get(0);
    CompressedSerializedValue<TableState> firstState = spy(((SplitWithTableState) first.get(0)).getSerializedTableState());
    CompressedSerializedValue<TableState> nextState = spy(next.getSerializedTableState());
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader()) {
      reader.setup(TestConfigurations.SERIALIZER);
      reader.open();
      for (MergeOnReadInputSplit split : first) {
        reader.processElement(new SplitWithTableState(((SplitWithTableState) split).getSplit(), firstState), -1);
      }
      reader.processElement(new SplitWithTableState(next.getSplit(), nextState), -1);
      reader.snapshot(1, 1);
      verify(firstState, never()).deserializeValue(any());

      SteppingMailboxProcessor mailbox = createLocalMailbox(reader);
      assertTrue(mailbox.runMailboxStep());
      assertTrue(mailbox.runMailboxStep());
      verify(firstState).deserializeValue(any());
      verify(nextState, never()).deserializeValue(any());
      assertTrue(mailbox.runMailboxStep());
      verify(nextState).deserializeValue(any());
    }
  }

  private HoodieTableMetaClient writePreV8FullScan(List<RowData> rows) throws Exception {
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, 6);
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
    return StreamerUtil.createMetaClient(conf);
  }

  @Test
  void testCommitCompletesBetweenRestoredFullScanSplits() throws Exception {
    List<RowData> rows = TestData.DATA_SET_INSERT.subList(0, 4);
    HoodieTableMetaClient metaClient = writePreV8FullScan(rows);
    HoodieInstant middle = metaClient.getCommitsTimeline().filterCompletedInstants().nthInstant(1).get();
    HoodieCommitMetadata metadata = TestUtils.deleteInstantFile(metaClient, middle);

    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    List<MergeOnReadInputSplit> splits = generateSplits(monitor);
    assertEquals(2, splits.size());
    // Read par2 first, while the second write to par1 is still inflight.
    splits.sort(Comparator.comparing(MergeOnReadInputSplit::getPartitionPath).reversed());
    OperatorSubtaskState checkpoint;
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader()) {
      reader.open();
      reader.processElement(splits.get(0), -1);
      reader.processElement(splits.get(1), -1);
      checkpoint = reader.snapshot(1, 1);
    }
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader()) {
      SteppingMailboxProcessor mailbox = restoreReader(reader, checkpoint);
      assertTrue(mailbox.runMailboxStep());
      TestUtils.saveInstantAsComplete(metaClient, middle, metadata);
      assertTrue(mailbox.runMailboxStep());
      TestData.assertRowDataEquals(reader.extractOutputValues(), rows);
      assertTrue(generateSplits(monitor).isEmpty());
    }
  }

  @Test
  void testRestoreFullScanAfterCommitCompletesBeforeFirstOpen() throws Exception {
    List<RowData> expected = CollectionUtils.combine(TestData.dataSetInsert(1, 2), largeBatch());
    HoodieTableMetaClient metaClient = writePreV8FullScan(expected);
    HoodieInstant middle = metaClient.getCommitsTimeline().filterCompletedInstants().nthInstant(1).get();
    HoodieCommitMetadata metadata = TestUtils.deleteInstantFile(metaClient, middle);

    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    List<MergeOnReadInputSplit> planned = generateSplits(monitor);
    assertEquals(1, planned.size());
    MergeOnReadInputSplit split = planned.get(0);
    assertEquals(MergeOnReadInputSplit.class, split.getClass());
    assertPreV8RangePlanning(split.getLatestCommit(), middle.requestedTime());

    OperatorSubtaskState checkpoint;
    List<RowData> rows;
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader()) {
      reader.setup(TestConfigurations.SERIALIZER);
      reader.open();
      reader.processElement(wire.deserialize(wire.serialize(split)), -1);
      // The split is already queued. Visibility must be decided when the mailbox opens it.
      TestUtils.saveInstantAsComplete(metaClient, middle, metadata);
      assertTrue(createLocalMailbox(reader).runMailboxStep());
      rows = reader.extractOutputValues();
      assertEquals(MINI_BATCH_SIZE, rows.size());
      checkpoint = reader.snapshot(1, 1);
    }
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader()) {
      SteppingMailboxProcessor mailbox = restoreReader(reader, checkpoint);
      assertTrue(mailbox.runMailboxStep());
      rows.addAll(reader.extractOutputValues());
      TestData.assertRowDataEquals(rows, expected);
      // Pre-v8 discovery uses requested times, so the late commit is already behind the cursor.
      assertTrue(generateSplits(monitor).isEmpty());
    }
  }

  private void assertPreV8RangePlanning(String end, String pending) throws Exception {
    // A pre-v8 writer may append an inflight block to a selected log. Only an exact set excludes it.
    Configuration incremental = new Configuration(conf);
    incremental.set(FlinkOptions.READ_END_COMMIT, end);
    MergeOnReadInputSplit ranged = generateSplits(TestUtils.getMonitorFunc(incremental)).get(0);
    assertEquals(MergeOnReadInputSplit.class, ranged.getClass());
    assertTrue(ranged.getInstantRange().get().isInRange(pending));
    incremental.set(FlinkOptions.READ_START_COMMIT, end);
    assertTrue(generateSplits(TestUtils.getMonitorFunc(incremental)).get(0) instanceof SplitWithTableState);
  }

  private static List<RowData> largeBatch() {
    return TestData.dataSetInsert(IntStream.range(100, 100 + MINI_BATCH_SIZE + 23).toArray());
  }

  @Test
  void testRestorePartialSplitWithNewerDiscoveryQueued() throws Exception {
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, 6);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    TestData.writeData(largeBatch(), conf);
    StreamReadMonitoringFunction monitor = TestUtils.getMonitorFunc(conf);
    List<MergeOnReadInputSplit> first = generateSplits(monitor);
    assertEquals(1, first.size());
    assertTrue(((SplitWithTableState) first.get(0)).getSplit().getLogPaths().isPresent());

    List<MergeOnReadInputSplit> second;
    OperatorSubtaskState checkpoint;
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader()) {
      reader.setup(TestConfigurations.SERIALIZER);
      reader.open();
      reader.processElement(first.get(0), -1);
      assertTrue(createLocalMailbox(reader).runMailboxStep());
      assertEquals(MINI_BATCH_SIZE, reader.extractOutputValues().size());

      TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
      second = generateSplits(monitor);
      assertEquals(2, second.size());
      reader.processElement(second.get(0), -1);
      checkpoint = reader.snapshot(1, 1);
    }

    // The restored first split sees the current timeline, just as a raw legacy split does.
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    HoodieInstant firstCommit = metaClient.getCommitsTimeline().filterCompletedInstants().firstInstant().get();
    metaClient.getActiveTimeline().revertToInflight(firstCommit);
    conf.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.FILE_IMPL_KEY, RecordingLocalFileSystem.class.getName());
    conf.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.DISABLE_CACHE_KEY, "true");
    try (OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader = createReader()) {
      RecordingLocalFileSystem.reset(); // Exclude schema resolution during format construction.
      SteppingMailboxProcessor mailbox = restoreReader(reader, checkpoint);
      // A new discovery must not change the state bound to restored splits.
      reader.processElement(second.get(1), -1);
      assertTrue(mailbox.runMailboxStep());
      assertTrue(reader.extractOutputValues().isEmpty(), "The first commit is now inflight");
      assertTrue(mailbox.runMailboxStep());
      assertTrue(mailbox.runMailboxStep());
      TestData.assertRowDataEquals(reader.extractOutputValues(), TestData.DATA_SET_INSERT_SEPARATE_PARTITION);
      assertTrue(RecordingLocalFileSystem.count(Call.operation("open").and(Call.underMetaFolder().negate())) > 0);
      // The two restored splits shared one refresh. The newly delivered split used its planned table state.
      assertEquals(1, RecordingLocalFileSystem.count(Call.operation("open").and(Call.pathEndsWith("/.hoodie/hoodie.properties"))));
      assertEquals(1, RecordingLocalFileSystem.count(Call.operation("listStatus", "listLocatedStatus").and(Call.pathEndsWith("/.hoodie"))));
    } finally {
      RecordingLocalFileSystem.reset();
    }
  }

  private SteppingMailboxProcessor restoreReader(
      OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> reader, OperatorSubtaskState checkpoint) throws Exception {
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

  private List<MergeOnReadInputSplit> generateSplits(StreamReadMonitoringFunction func) throws Exception {
    final List<MergeOnReadInputSplit> splits = new ArrayList<>();
    func.open(conf);
    func.monitorDirAndForwardSplits(new CollectingSourceContext<>(new Object(), splits));
    return splits;
  }

  private OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> createReader() throws Exception {
    return createReader(1, 0);
  }

  private OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> createReader(int parallelism, int subtask) throws Exception {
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
    MergeOnReadInputFormat inputFormat = MergeOnReadInputFormat.builder()
        .config(conf)
        .tableState(hoodieTableState)
        .fieldTypes(rowDataType.getChildren())
        .emitDelete(true)
        .build();

    OneInputStreamOperatorFactory<MergeOnReadInputSplit, RowData> factory = StreamReadOperator.factory(inputFormat);
    OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> harness = new OneInputStreamOperatorTestHarness<>(
            factory, 2, parallelism, subtask);
    harness.getStreamConfig().getConfiguration().setString(TIME_CHARACTERISTIC, "0");

    return harness;
  }

  private SteppingMailboxProcessor createLocalMailbox(
      OneInputStreamOperatorTestHarness<MergeOnReadInputSplit, RowData> harness) {
    return new SteppingMailboxProcessor(
        MailboxDefaultAction.Controller::suspendDefaultAction,
        harness.getTaskMailbox(),
        StreamTaskActionExecutor.IMMEDIATE);
  }
}
