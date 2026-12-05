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

import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.source.split.DefaultHoodieSplitDiscover;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.FlinkMiniCluster;
import org.apache.hudi.utils.RuntimeContextUtils;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.fetcher.SplitFetcher;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.SourceOperator;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;

import static java.util.stream.Collectors.toList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end tests for the table metadata distributed to Source V2 readers. */
@ExtendWith(FlinkMiniCluster.class)
@Isolated("RecordingLocalFileSystem records calls for the entire JVM")
@Timeout(180)
class ITTestHoodieSourceTableState {
  private static final int READERS = 2;
  private static final int ROW_COUNT = 240;
  private static final Predicate<Call> OPEN_PROPERTIES = Call.operation("open").and(Call.pathEndsWith("/.hoodie/hoodie.properties"));
  private static final Predicate<Call> LIST_TIMELINE = Call.operation("listStatus", "listLocatedStatus").and(Call.pathEndsWith("/.hoodie/timeline"));

  @TempDir
  File tableDir;

  @AfterEach
  void clearCalls() {
    RecordingLocalFileSystem.reset();
  }

  @ParameterizedTest(name = "streaming={0}, splits={1}")
  @CsvSource({"false, 4", "false, 24", "true, 4", "true, 24"})
  void testMetadataIoWithManySplits(boolean streaming, int splits) throws Exception {
    Configuration writerConf = TestConfigurations.getDefaultConf(tableDir.getAbsolutePath());
    writerConf.set(FlinkOptions.METADATA_ENABLED, false);
    // Append mode assigns streaming splits by split number, so both readers get work at either size.
    writerConf.set(FlinkOptions.OPERATION, "insert");
    List<RowData> expected = new ArrayList<>();
    for (int i = 0; i < ROW_COUNT; i++) {
      expected.add(TestData.insertRow(StringData.fromString("id" + i), StringData.fromString("name" + i), i,
          TimestampData.fromEpochMillis(i), StringData.fromString("par" + (i % splits))));
    }
    TestData.writeData(expected, writerConf);

    Configuration conf = readerConf(writerConf, streaming);
    RecordingLocalFileSystem.reset();
    try (RecordingLocalFileSystem.Scope ignored = RecordingLocalFileSystem.withScope(ITTestHoodieSourceTableState::inReader)) {
      DataStream<Row> rows = sourceRows(conf);
      // Ask for one extra bounded row to also check end-of-input. A streaming source does not end.
      List<Tuple2<Integer, Row>> records = rows.map(new TagReader())
          .returns(Types.TUPLE(Types.INT, rows.getType())).executeAndCollect(streaming ? ROW_COUNT : ROW_COUNT + 1);
      TestData.assertRowsEquals(records.stream().map(record -> record.f1).collect(toList()), expected);
      assertEquals(READERS, records.stream().map(record -> record.f0).distinct().count());

      Predicate<Call> dataOpen = Call.inScope().and(Call.operation("open")).and(Call.pathEndsWith(".parquet"))
          .and(Call.underMetaFolder().negate());
      assertEquals(splits, RecordingLocalFileSystem.getCalls(dataOpen).stream().map(Call::getPath).distinct().count(),
          "Every planned file group should have a recorded reader-side data open");
      for (Predicate<Call> metadata : Arrays.asList(OPEN_PROPERTIES, LIST_TIMELINE)) {
        assertTrue(RecordingLocalFileSystem.count(Call.inScope().negate().and(metadata)) > 0, "Expected planning/discovery I/O");
        Predicate<Call> readerIo = Call.inScope().and(metadata);
        assertEquals(0, RecordingLocalFileSystem.count(readerIo), () -> RecordingLocalFileSystem.describe(readerIo));
      }
    }
  }

  @ParameterizedTest(name = "cdc={0}")
  @ValueSource(booleans = {false, true})
  void testStreamingDiscoveryBeforeAndAfterTableCreation(boolean cdc) throws Exception {
    Configuration writerConf = TestConfigurations.getDefaultConf(tableDir.getAbsolutePath());
    writerConf.set(FlinkOptions.CDC_ENABLED, cdc);
    Configuration conf = readerConf(writerConf, true);
    conf.set(FlinkOptions.READ_STREAMING_CHECK_INTERVAL, 1);
    try (RecordingLocalFileSystem.Scope ignored = RecordingLocalFileSystem.withScope(() -> onStack(DefaultHoodieSplitDiscover.class.getName()));
         CloseableIterator<Row> output = sourceRows(conf).executeAndCollect()) {
      // Two polls prove the enumerator has completed at least one discovery against a missing table.
      Predicate<Call> tableExists = Call.inScope().and(Call.operation("exists")).and(Call.pathEndsWith("/.hoodie"));
      CommonTestUtils.waitUtil(() -> RecordingLocalFileSystem.count(tableExists) >= 2,
          Duration.ofSeconds(30), "The enumerator did not poll the missing table");
      for (List<RowData> batch : Arrays.asList(TestData.DATA_SET_INSERT, TestData.DATA_SET_INSERT_SEPARATE_PARTITION)) {
        TestData.writeData(batch, writerConf);
        List<Row> actual = new ArrayList<>();
        for (int i = 0; i < batch.size(); i++) {
          actual.add(output.next());
        }
        TestData.assertRowsEquals(actual, batch);
      }
    }
  }

  @ParameterizedTest(name = "streaming={0}")
  @ValueSource(booleans = {false, true})
  void testPreV8UncommittedLogBlock(boolean streaming) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tableDir.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_MERGE_ON_READ);
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.SIX.versionCode());
    conf.setString(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), HoodieTableConfig.TableStorageLayout.DEFAULT.configValue());
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    conf.set(FlinkOptions.COMPACTION_SCHEDULE_ENABLED, false);
    RowData original = TestData.DATA_SET_INSERT.get(0);
    RowData otherPartition = TestData.DATA_SET_INSERT.get(2);
    TestData.writeData(Collections.singletonList(original), conf);
    TestData.writeData(Collections.singletonList(TestData.DATA_SET_UPDATE_INSERT.get(0)), conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    HoodieInstant update = metaClient.getCommitsTimeline().filterCompletedInstants().lastInstant().get();
    String updatedLog = metaClient.getActiveTimeline().readCommitMetadata(update).getWriteStats().get(0).getPath();
    assertTrue(updatedLog.contains(".log."), "The update must be a log block");
    // Advance the scan's upper bound past the update. Keep its physical block but mark it inflight:
    // checking only the split's latest commit, rather than its committed instants, would emit age 24.
    TestData.writeData(Collections.singletonList(otherPartition), conf);
    metaClient.reloadActiveTimeline().revertToInflight(update);

    try (RecordingLocalFileSystem.Scope ignored = RecordingLocalFileSystem.withScope(ITTestHoodieSourceTableState::inReader)) {
      List<Row> actual = sourceRows(readerConf(conf, streaming)).executeAndCollect(streaming ? 2 : 3);
      TestData.assertRowsEquals(actual, Arrays.asList(original, otherPartition));
      assertTrue(RecordingLocalFileSystem.count(Call.inScope().and(Call.operation("open")).and(Call.pathEndsWith(updatedLog))) > 0,
          "The reader must open the log containing the uncommitted update");
      Predicate<Call> listTimeline = Call.inScope().and(Call.operation("listStatus", "listLocatedStatus")).and(Call.pathEndsWith("/.hoodie"));
      assertEquals(0, RecordingLocalFileSystem.count(listTimeline), () -> RecordingLocalFileSystem.describe(listTimeline));
    }
  }

  @Test
  void testReadRenamedColumnFromOlderFiles() throws Exception {
    DataType schema = DataTypes.ROW(DataTypes.FIELD("uuid", DataTypes.STRING()), DataTypes.FIELD("name", DataTypes.STRING()),
        DataTypes.FIELD("ts", DataTypes.BIGINT()), DataTypes.FIELD("partition", DataTypes.STRING())).notNull();
    Configuration conf = TestConfigurations.getDefaultConf(tableDir.getAbsolutePath(), schema);
    conf.setString(HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key(), "true");
    RowType rowType = (RowType) schema.getLogicalType();
    TestData.writeData(Arrays.asList(
        TestData.insertRow(rowType, StringData.fromString("id1"), StringData.fromString("Alice"), 1L, StringData.fromString("par1")),
        TestData.insertRow(rowType, StringData.fromString("id2"), StringData.fromString("Bob"), 2L, StringData.fromString("par2"))), conf);
    try (HoodieFlinkWriteClient<?> writer = FlinkWriteClients.createWriteClient(conf)) {
      writer.renameColumn("name", "display_name");
    }

    conf.set(FlinkOptions.READ_TASKS, READERS);
    // Compare both readers against the same original files; the rename did not rewrite them.
    for (boolean sourceV2 : Arrays.asList(false, true)) {
      conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, sourceV2);
      String ddl = TestConfigurations.getCreateHoodieTableDDL("t1",
          Arrays.asList("uuid string", "display_name string", "ts bigint", "`partition` string"),
          conf.toMap(), true, "uuid", "partition");
      TestData.assertRowsEquals(sourceRows(ddl).executeAndCollect(3), "[+I[id1, Alice, 1, par1], +I[id2, Bob, 2, par2]]");
    }
  }

  private static Configuration readerConf(Configuration writerConf, boolean streaming) {
    Configuration conf = new Configuration(writerConf);
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, true);
    conf.set(FlinkOptions.READ_AS_STREAMING, streaming);
    conf.set(FlinkOptions.READ_TASKS, READERS);
    if (streaming) {
      conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);
    }
    conf.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.FILE_IMPL_KEY, RecordingLocalFileSystem.class.getName());
    conf.setString(HadoopConfigurations.HADOOP_PREFIX + RecordingLocalFileSystem.DISABLE_CACHE_KEY, "true");
    return conf;
  }

  private static DataStream<Row> sourceRows(Configuration conf) {
    return sourceRows(TestConfigurations.getCreateHoodieTableDDL("t1", conf.toMap()));
  }

  private static DataStream<Row> sourceRows(String ddl) {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment().setParallelism(READERS);
    StreamTableEnvironment tables = StreamTableEnvironment.create(env);
    tables.executeSql(ddl);
    return tables.toChangelogStream(tables.from("t1"));
  }

  // Reader initialization and snapshot delivery run on the source operator thread. Split I/O runs
  // on a Flink fetcher. Capture both without depending on thread names or the order of discovery.
  private static boolean inReader() {
    return onStack(SourceOperator.class.getName()) || onStack(SplitFetcher.class.getName());
  }

  private static boolean onStack(String className) {
    for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
      if (frame.getClassName().equals(className)) {
        return true;
      }
    }
    return false;
  }

  private static class TagReader extends RichMapFunction<Row, Tuple2<Integer, Row>> {
    @Override
    public Tuple2<Integer, Row> map(Row row) {
      return Tuple2.of(RuntimeContextUtils.getIndexOfThisSubtask(getRuntimeContext()), row);
    }
  }
}
