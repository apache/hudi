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

import org.apache.hudi.common.function.SerializableSupplier;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.source.reader.BatchRecords;
import org.apache.hudi.source.reader.HoodieRecordEmitter;
import org.apache.hudi.source.reader.RecordLimiter;
import org.apache.hudi.source.reader.function.HoodieSplitReaderFunction;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitComparator;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.table.format.InternalSchemaManager;
import org.apache.hudi.util.HoodieSchemaConverter;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.FlinkMiniCluster;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.hybrid.HybridSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for commit boundary watermarks of {@link HoodieSource}.
 *
 * <p>The table has {@link #COMMITS} commits. Commit {@code k} writes one file to each of
 * {@link #PARTITIONS} partitions, with event times spread over the first 50 minutes of hour
 * {@code k}, in an order that is not the order of the files. The spread inside a commit is larger
 * than the 15 minutes of out-of-orderness, so a watermark that advanced with every record would
 * drop rows, while the data is in order within the lateness across commits.
 */
@ExtendWith(FlinkMiniCluster.class)
public class ITTestHoodieSourceCommitBoundaryWatermarks {
  private static final long HOUR = Duration.ofHours(1).toMillis();
  private static final long MINUTE = Duration.ofMinutes(1).toMillis();
  private static final long START = 1_767_225_600_000L; // 2026-01-01T00:00:00Z
  private static final Duration LATENESS = Duration.ofMinutes(15);
  private static final int COMMITS = 6;
  private static final int PARTITIONS = 4;
  private static final int ROWS_PER_FILE = 5;

  @TempDir
  File tempDir;

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void testEventTimeWindowsDropNoRowsInOrderWithinLateness(int parallelism) throws Exception {
    Configuration conf = writeTable();

    Map<Long, Long> counts = new TreeMap<>();
    TreeSet<Long> firedBeforeEnd = new TreeSet<>();
    for (Tuple3<Long, Long, Long> window : readWindows(conf, parallelism)) {
      counts.put(window.f0, window.f1);
      if (window.f2 != Long.MAX_VALUE) {
        firedBeforeEnd.add(window.f0);
      }
    }

    Map<Long, Long> expected = new TreeMap<>();
    for (int k = 0; k < COMMITS; k++) {
      expected.put(START + k * HOUR, (long) PARTITIONS * ROWS_PER_FILE);
    }
    assertEquals(expected, counts);

    if (parallelism == 1) {
      // A single reader reads the commits in order, so windows fire before end of input at known
      // watermarks. After commit k is read, the next commit releases (max event time of commits
      // <= k) - lateness, i.e. k h + 34 min. Window k ends at (k + 1) h, so it fires when commit
      // k + 2 starts; the last two windows can only fire at end of input.
      TreeSet<Long> expectedFiredBeforeEnd = new TreeSet<>();
      for (int k = 0; k < COMMITS - 2; k++) {
        expectedFiredBeforeEnd.add(START + k * HOUR);
      }
      assertEquals(expectedFiredBeforeEnd, firedBeforeEnd);
    }
  }

  @Test
  @Timeout(120)
  void testBoundedHudiStagesInHybridSource() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempDir.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    TestData.writeData(TestData.DATA_SET_INSERT.subList(0, 1), conf);
    RowType rowType = TestConfigurations.ROW_TYPE;
    HoodieSource<RowData> source = createSource(conf, rowType, null);
    HybridSource<RowData> hybrid = HybridSource.builder(source).addSource(source).build();
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
    env.setParallelism(1);
    List<String> ids = env.fromSource(hybrid, WatermarkStrategy.noWatermarks(), "hybrid", InternalTypeInfo.of(rowType))
        .map(row -> row.getString(0).toString()).returns(Types.STRING).executeAndCollect(3);
    assertEquals(List.of("id1", "id1"), ids);
  }

  @Test
  @Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void testReplaysHudiSplitsAfterHybridSourceSwitch() throws Exception {
    File checkpoint = new File(tempDir, "checkpoint-in-a");
    File failed = new File(tempDir, "failed-in-b");
    Configuration conf = TestConfigurations.getDefaultConf(new File(tempDir, "a").getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    // Two file groups: the checkpoint contains the first split, and Flink returns the second to HybridSource on failover.
    TestData.writeData(TestData.DATA_SET_INSERT.subList(0, 3), conf);
    RowType type = TestConfigurations.ROW_TYPE;
    HoodieSource<RowData> first = createSource(conf, type, null, checkpoint);
    Configuration secondConf = TestConfigurations.getDefaultConf(new File(tempDir, "b").getAbsolutePath());
    secondConf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    TestData.writeData(TestData.DATA_SET_INSERT.subList(3, 4), secondConf);
    HoodieSource<RowData> second = createSource(secondConf, type, null);

    Configuration execution = new Configuration();
    execution.setString("restart-strategy.type", "fixed-delay");
    execution.setString("restart-strategy.fixed-delay.attempts", "1");
    execution.setString("restart-strategy.fixed-delay.delay", "1 ms");
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.configure(execution);
    env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
    env.setParallelism(1);
    env.enableCheckpointing(250);
    env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);
    HybridSource<RowData> hybrid = HybridSource.builder(first).addSource(context -> {
      assertFalse(failed.exists(), "The coordinator must stay in stage B across reader failover");
      return second;
    }, second.getBoundedness()).build();
    DataStream<Tuple2<String, Boolean>> rows = env.fromSource(hybrid, WatermarkStrategy.noWatermarks(), "hybrid", InternalTypeInfo.of(type))
        .map(row -> {
          String id = row.getString(0).toString();
          if ("id4".equals(id) && failed.createNewFile()) {
            throw new IOException("Fail the reader after the coordinator switched to stage B");
          }
          return Tuple2.of(id, failed.exists());
        }).returns(Types.TUPLE(Types.STRING, Types.BOOLEAN));
    List<String> ids = new ArrayList<>();
    try (CloseableIterator<Tuple2<String, Boolean>> it = rows.executeAndCollect()) {
      // Exactly-once collect exposes the first A row only after its checkpoint completes.
      Tuple2<String, Boolean> firstRow = it.next();
      assertFalse(firstRow.f1);
      ids.add(firstRow.f0);
      assertTrue(checkpoint.createNewFile());
      it.forEachRemaining(row -> {
        assertTrue(row.f1, "Every remaining row must be emitted by the replacement reader");
        ids.add(row.f0);
      });
    }
    assertEquals("id4", ids.get(ids.size() - 1), "The reader must finish replaying A before it returns to B");
    Collections.sort(ids);
    assertEquals(List.of("id1", "id2", "id3", "id4"), ids);
  }

  private Configuration writeTable() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempDir.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    // Append mode writes new files in every commit instead of packing rows into existing files.
    conf.set(FlinkOptions.OPERATION, "insert");
    conf.set(FlinkOptions.READ_AS_STREAMING, false);
    for (int k = 0; k < COMMITS; k++) {
      List<RowData> rows = new ArrayList<>();
      for (int p = 0; p < PARTITIONS; p++) {
        for (int i = 0; i < ROWS_PER_FILE; i++) {
          // par1 holds the latest event times of the commit, par4 the earliest.
          long eventTime = START + k * HOUR + (PARTITIONS - 1 - p) * 15 * MINUTE + i * MINUTE;
          rows.add(TestData.insertRow(
              StringData.fromString("id_" + k + "_" + p + "_" + i), StringData.fromString("n"), 1,
              TimestampData.fromEpochMillis(eventTime), StringData.fromString("par" + (p + 1))));
        }
      }
      TestData.writeData(rows, conf);
    }
    return conf;
  }

  /**
   * Reads the table and counts rows per one-hour event-time window. Returns (window start, count,
   * watermark when the window fired) per window, after checking that every row carried its event
   * time as record timestamp and arrived ahead of the watermark.
   */
  private List<Tuple3<Long, Long, Long>> readWindows(Configuration conf, int parallelism) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

    WatermarkStrategy<RowData> strategy = WatermarkStrategy
        .<RowData>forBoundedOutOfOrderness(LATENESS)
        .withTimestampAssigner((row, ts) -> row.getTimestamp(3, 3).getMillisecond());
    RowType rowType = TestConfigurations.ROW_TYPE;
    DataStream<Long> eventTimes = env
        .fromSource(createSource(conf, rowType, strategy), WatermarkStrategy.noWatermarks(), "hudi_source", InternalTypeInfo.of(rowType))
        .map(row -> row.getTimestamp(3, 3).getMillisecond())
        .returns(Types.LONG);

    List<Tuple3<Long, Long, Long>> results = new ArrayList<>();
    try (CloseableIterator<Tuple3<Long, Long, Long>> it = eventTimes
        .keyBy(ts -> 0, Types.INT)
        .process(new HourlyCount())
        .returns(Types.TUPLE(Types.LONG, Types.LONG, Types.LONG))
        .setParallelism(1)
        .executeAndCollect()) {
      it.forEachRemaining(results::add);
    }
    return results;
  }

  private static HoodieSource<RowData> createSource(Configuration conf, RowType rowType, WatermarkStrategy<RowData> strategy) {
    return createSource(conf, rowType, strategy, null);
  }

  private static HoodieSource<RowData> createSource(Configuration conf, RowType rowType, WatermarkStrategy<RowData> strategy, File checkpoint) {
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    HoodieScanContext scanContext = HoodieScanContext.builder()
        .conf(conf)
        .path(new StoragePath(conf.get(FlinkOptions.PATH)))
        .rowType(rowType)
        .maxCompactionMemoryInBytes(conf.get(FlinkOptions.COMPACTION_MAX_MEMORY))
        .maxPendingSplits(1000)
        .isStreaming(false)
        .limit(RecordLimiter.NO_LIMIT)
        .build();
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(rowType);
    InternalSchemaManager internalSchemaManager = InternalSchemaManager.get(
        new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), metaClient);
    String mergeType = conf.get(FlinkOptions.MERGE_TYPE);
    SerializableSupplier<SplitReaderFunction<RowData>> readerFunction = () -> new HoodieSplitReaderFunction(
        conf, schema, schema, internalSchemaManager, mergeType, Collections.emptyList(), false);
    if (checkpoint != null) {
      readerFunction = () -> new HoodieSplitReaderFunction(conf, schema, schema, internalSchemaManager, mergeType, Collections.emptyList(), false) {
        private boolean readFirstRow;

        @Override
        public BatchRecords<RowData> readBatch(HoodieSourceSplit split, int size, BooleanSupplier wakeup) {
          // Keep the first split at offset one until the test collects its checkpointed row.
          while (readFirstRow && !checkpoint.exists() && !wakeup.getAsBoolean()) {
            LockSupport.parkNanos(Duration.ofMillis(10).toNanos());
          }
          BatchRecords<RowData> records = super.readBatch(split, 1, wakeup);
          readFirstRow |= records != null;
          return records;
        }
      };
    }
    return new HoodieSource<>(
        scanContext, readerFunction, new HoodieSourceSplitComparator(), metaClient, new HoodieRecordEmitter<>(), strategy);
  }

  /**
   * A one-hour tumbling event-time window count, written as a process function so that it compiles
   * against every supported Flink version. Check lateness on arrival because a late row can
   * still fall inside an open window.
   */
  private static class HourlyCount extends KeyedProcessFunction<Integer, Long, Tuple3<Long, Long, Long>> {
    private static final MapStateDescriptor<Long, Long> COUNTS =
        new MapStateDescriptor<>("counts", Types.LONG, Types.LONG);

    @Override
    public void processElement(Long eventTime, Context ctx, Collector<Tuple3<Long, Long, Long>> out) throws Exception {
      assertEquals(eventTime, ctx.timestamp(), "The record timestamp must match the event time");
      long watermark = ctx.timerService().currentWatermark();
      assertTrue(eventTime > watermark, () -> "Row at " + eventTime + " arrived behind or at watermark " + watermark);
      long windowStart = eventTime - Math.floorMod(eventTime, HOUR);
      long windowMaxTimestamp = windowStart + HOUR - 1;
      MapState<Long, Long> counts = getRuntimeContext().getMapState(COUNTS);
      Long count = counts.get(windowStart);
      counts.put(windowStart, count == null ? 1L : count + 1);
      ctx.timerService().registerEventTimeTimer(windowMaxTimestamp);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Tuple3<Long, Long, Long>> out) throws Exception {
      long windowStart = timestamp + 1 - HOUR;
      MapState<Long, Long> counts = getRuntimeContext().getMapState(COUNTS);
      out.collect(Tuple3.of(windowStart, counts.get(windowStart), ctx.timerService().currentWatermark()));
      counts.remove(windowStart);
    }
  }
}
