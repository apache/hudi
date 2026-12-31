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

package org.apache.hudi.table;

import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.PartitionBucketIndexHashingConfig;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.index.bucket.partition.PartitionBucketIndexUtils;
import org.apache.hudi.keygen.ComplexAvroKeyGenerator;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.sink.utils.MockStreamingRuntimeContext;
import org.apache.hudi.source.ExpressionPredicates;
import org.apache.hudi.source.SplitBatch;
import org.apache.hudi.source.SplitBatchPartitioner;
import org.apache.hudi.source.StreamReadMonitoringOperator;
import org.apache.hudi.source.prune.ColumnStatsProbe;
import org.apache.hudi.source.stats.PartitionStatsIndex;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.format.mor.MergeOnReadInputFormat;
import org.apache.hudi.util.SerializableSchema;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestUtils;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.FlinkVersion;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.io.FileInputFormat;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.configuration.BatchExecutionOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.runtime.checkpoint.MappingBasedRepartitioner;
import org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.util.CompressedSerializedValue;
import org.apache.flink.util.InstantiationUtil;
import org.apache.hadoop.fs.Path;
import org.hamcrest.CoreMatchers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingSupplier;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.io.File;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.adapter.Utils.ENABLE_UNALIGNED;
import static org.apache.hudi.keygen.constant.KeyGeneratorOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * Test cases for HoodieTableSource.
 */
@Slf4j
public class TestHoodieTableSource {

  private Configuration conf;

  @TempDir
  File tempFile;

  void beforeEach() throws Exception {
    final String path = tempFile.getAbsolutePath();
    conf = TestConfigurations.getDefaultConf(path);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testGetReadPaths(boolean isSourceV2) throws Exception {
    beforeEach();
    HoodieTableSource tableSource = getEmptyStreamingSource(isSourceV2);
    List<FileSlice> fileSlices = tableSource.getBaseFileOnlyFileSlices(tableSource.getMetaClient());
    assertNotNull(fileSlices);
    assertThat(fileSlices.size(), is(4));
    // apply partition pruning
    FieldReferenceExpression partRef = new FieldReferenceExpression("partition", DataTypes.STRING(), 4, 4);
    ValueLiteralExpression partLiteral = new ValueLiteralExpression("par1", DataTypes.STRING().notNull());
    CallExpression partFilter = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(partRef, partLiteral),
        DataTypes.BOOLEAN());
    HoodieTableSource tableSource2 = getEmptyStreamingSource(isSourceV2);
    tableSource2.applyFilters(Arrays.asList(partFilter));

    List<FileSlice> fileSlices2 = tableSource2.getBaseFileOnlyFileSlices(tableSource2.getMetaClient());
    assertNotNull(fileSlices2);
    assertThat(fileSlices2.size(), is(1));
  }

  @Test
  void testGetInputFormat() throws Exception {
    beforeEach();
    // write some data to let the TableSchemaResolver get the right instant
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieTableSource tableSource = new HoodieTableSource(
        SerializableSchema.create(TestConfigurations.TABLE_SCHEMA),
        new StoragePath(tempFile.getPath()),
        Arrays.asList(conf.get(FlinkOptions.PARTITION_PATH_FIELD).split(",")),
        "default-par",
        conf);
    InputFormat<RowData, ?> inputFormat = tableSource.getInputFormat();
    assertThat(inputFormat, is(instanceOf(FileInputFormat.class)));
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_MERGE_ON_READ);
    inputFormat = tableSource.getInputFormat();
    assertThat(inputFormat, is(instanceOf(MergeOnReadInputFormat.class)));
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_INCREMENTAL);
    assertDoesNotThrow(
        (ThrowingSupplier<? extends InputFormat<RowData, ?>>) tableSource::getInputFormat,
        "Query type: 'incremental' should be supported");
  }

  @Test
  void testStreamingSchemaOnReadRequiresExistingTable() throws Exception {
    String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.setString(HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key(), "true");

    IllegalStateException error = assertThrows(IllegalStateException.class, () -> createHoodieTableSource(conf));
    assertTrue(error.getMessage().contains(path));
    assertTrue(error.getMessage().contains(HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key()));

    StreamerUtil.initTableIfNotExists(conf);
    assertNotNull(createHoodieTableSource(conf).getMetaClient());
  }

  @Test
  void testStreamingInputFormatPlanning() {
    HoodieTableSource tableSource = getEmptyStreamingSource(false);

    assertThat(tableSource.getInputFormat(true), is(instanceOf(MergeOnReadInputFormat.class)));

    tableSource.getConf().set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_READ_OPTIMIZED);
    assertThrows(HoodieException.class, () -> tableSource.getInputFormat(true));
  }

  @ParameterizedTest(name = "read.source-v2.enabled={0}")
  @ValueSource(booleans = {false, true})
  void testStreamingSourcePlanningBeforeFirstWrite(boolean isSourceV2) {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, isSourceV2);
    conf.set(FlinkOptions.INDEX_TYPE, HoodieIndex.IndexType.BUCKET.name());
    HoodieTableSource tableSource = createHoodieTableSource(conf);
    tableSource.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1")));
    assertTrue(tableSource.getDataBucketFunc().isPresent());

    DataStreamScanProvider provider = (DataStreamScanProvider)
        tableSource.getScanRuntimeProvider(mock(ScanTableSource.ScanContext.class));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

    assertNotNull(provider.produceDataStream(mock(ProviderContext.class), env));

    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_READ_OPTIMIZED);
    assertThrows(HoodieException.class, () -> provider.produceDataStream(mock(ProviderContext.class), env));
  }

  @ParameterizedTest
  @CsvSource({"upsert, FLINK_STATE, -1", "insert, FLINK_STATE, 256", "upsert, BUCKET, 256"})
  void testLegacySplitBatchRoutingWithUnalignedCheckpoints(String operation, String indexType, int maxParallelism) {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, false);
    conf.set(FlinkOptions.READ_TASKS, 4);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_MERGE_ON_READ);
    conf.set(FlinkOptions.OPERATION, operation);
    conf.set(FlinkOptions.INDEX_TYPE, indexType);
    DataStreamScanProvider provider = (DataStreamScanProvider) createHoodieTableSource(conf)
        .getScanRuntimeProvider(mock(ScanTableSource.ScanContext.class));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    if (maxParallelism > 0) {
      env.setMaxParallelism(maxParallelism);
    }
    env.enableCheckpointing(1000);
    env.getCheckpointConfig().enableUnalignedCheckpoints();
    DataStream<RowData> reader = provider.produceDataStream(mock(ProviderContext.class), env);
    DataStream<RowData> downstream = reader.keyBy(row -> row.getString(0).toString()).map(row -> row).returns(reader.getType());
    StreamGraph graph = env.getStreamGraph();
    assertNotNull(graph.getJobGraph());
    assertTrue(graph.getCheckpointConfig().isUnalignedCheckpointsEnabled());
    assertTrue(graph.getStreamNode(downstream.getId()).getInEdges().get(0).supportsUnalignedCheckpoints());
    assertEquals(maxParallelism, reader.getTransformation().getMaxParallelism());
    StreamEdge edge = graph.getStreamNode(reader.getId()).getInEdges().get(0);
    assertThat(graph.getSourceVertex(edge).getOperator(), is(instanceOf(StreamReadMonitoringOperator.class)));
    assertEquals(1, graph.getSourceVertex(edge).getParallelism());
    assertFalse(edge.supportsUnalignedCheckpoints());
    SplitBatchPartitioner partitioner = (SplitBatchPartitioner) edge.getPartitioner();
    assertTrue(partitioner.isPointwise());
    SerializationDelegate<StreamRecord<SplitBatch>> record = new SerializationDelegate<>(null);
    for (int readers : new int[] {1, 2, 4, 8}) {
      partitioner.setup(readers);
      for (int readerId = 0; readerId < readers; readerId++) {
        SplitBatch batch = new SplitBatch(readerId, Collections.emptyList(), CompressedSerializedValue.fromBytes(new byte[] {1}));
        record.setInstance(new StreamRecord<>(batch));
        assertEquals(readerId, partitioner.selectChannel(record));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testGetTableAvroSchema(boolean isSourceV2) {
    HoodieTableSource tableSource = getEmptyStreamingSource(isSourceV2);
    assertNull(tableSource.getMetaClient(), "Streaming source with empty table path is allowed");
    final String schemaFields = tableSource.getTableSchema().getFields().stream()
        .map(HoodieSchemaField::name)
        .collect(Collectors.joining(","));
    final String expected = "_hoodie_commit_time,"
        + "_hoodie_commit_seqno,"
        + "_hoodie_record_key,"
        + "_hoodie_partition_path,"
        + "_hoodie_file_name,"
        + "uuid,name,age,ts,partition";
    assertThat(schemaFields, is(expected));
  }

  @Test
  void testLookupRuntimeProvider() {
    HoodieTableSource tableSource = getEmptyStreamingSource(true);
    LookupTableSource.LookupContext lookupContext = mock(LookupTableSource.LookupContext.class);
    when(lookupContext.getKeys()).thenReturn(new int[][] {{0}});

    assertThat(
        tableSource.getLookupRuntimeProvider(lookupContext),
        is(instanceOf(LookupFunctionProvider.class)));

    tableSource.getConf().set(FlinkOptions.LOOKUP_ASYNC, true);
    assertThat(
        tableSource.getLookupRuntimeProvider(lookupContext),
        is(instanceOf(AsyncLookupFunctionProvider.class)));

    LookupTableSource.LookupContext nestedLookupContext = mock(LookupTableSource.LookupContext.class);
    when(nestedLookupContext.getKeys()).thenReturn(new int[][] {{0, 1}});
    assertThrows(
        UnsupportedOperationException.class,
        () -> tableSource.getLookupRuntimeProvider(nestedLookupContext));
  }

  @ParameterizedTest
  @CsvSource({"COPY_ON_WRITE, heap", "COPY_ON_WRITE, rocksdb", "MERGE_ON_READ, heap", "MERGE_ON_READ, rocksdb"})
  void testLookupCacheRefreshAfterCommit(String tableType, String cacheType) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(new File(tempFile, "table").getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, tableType);
    conf.set(FlinkOptions.INDEX_BOOTSTRAP_ENABLED, true);
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TYPE, cacheType);
    conf.set(FlinkOptions.LOOKUP_JOIN_ROCKSDB_PATH, new File(tempFile, "rocksdb").getAbsolutePath());
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);

    LookupFunction function = createLookupFunction(conf);
    RowData existingKey = GenericRowData.of(StringData.fromString("id1"));
    RowData newKey = GenericRowData.of(StringData.fromString("id9"));
    function.open(null);
    try {
      assertLookupAge(function.lookup(existingKey), 23);
      assertNull(function.lookup(newKey));

      TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
      assertAll(
          () -> assertLookupAge(function.lookup(existingKey), 24),
          () -> assertLookupAge(function.lookup(newKey), 19));
    } finally {
      function.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"COPY_ON_WRITE, false", "MERGE_ON_READ, false", "COPY_ON_WRITE, true", "MERGE_ON_READ, true"})
  void testLookupCacheRefreshAfterOutOfOrderCompletion(String tableType, boolean sameCompletionTime) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, tableType);
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    if (sameCompletionTime) {
      conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.SIX.versionCode());
      conf.setString(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), HoodieTableConfig.TableStorageLayout.DEFAULT.configValue());
    }
    // Use separate partitions so the last write does not rewrite the earlier records.
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_PART3, conf);
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);

    HoodieTableMetaClient client = StreamerUtil.createMetaClient(conf);
    HoodieTimeline commits = client.getCommitsTimeline().filterCompletedInstants();
    HoodieInstant lateCommit = commits.nthInstant(1).get();
    HoodieCommitMetadata metadata = TestUtils.deleteInstantFile(client, lateCommit);
    RowData lateKey = GenericRowData.of(StringData.fromString("id3"));
    RowData lastKey = GenericRowData.of(StringData.fromString("id12"));
    LookupFunction function = createLookupFunction(conf);
    function.open(null);
    try {
      assertLookupAge(function.lookup(lastKey), 27);
      assertNull(function.lookup(lateKey));

      // Complete the middle commit without changing the last requested instant.
      TestUtils.saveInstantAsComplete(client, lateCommit, metadata);
      if (sameCompletionTime) {
        // V6 derives completion times from the modification times of the instant files.
        HoodieInstant lastCommit = commits.lastInstant().get();
        StoragePath lateFile = new StoragePath(client.getTimelinePath(),
            client.getInstantFileNameGenerator().getFileName(lateCommit));
        StoragePath lastFile = new StoragePath(client.getTimelinePath(),
            client.getInstantFileNameGenerator().getFileName(lastCommit));
        client.getStorage().setModificationTime(lateFile, client.getStorage().getPathInfo(lastFile).getModificationTime());
        HoodieTimeline updated = client.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants();
        assertEquals(lastCommit.getCompletionTime(), updated.nthInstant(1).get().getCompletionTime());
      }
      assertLookupAge(function.lookup(lateKey), 53);
      assertLookupAge(function.lookup(lastKey), 27);
    } finally {
      function.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testLookupTableCreatedAfterPlanning(boolean createBeforeOpen) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    Configuration readConf = new Configuration(conf);
    readConf.set(FlinkOptions.READ_AS_STREAMING, true);
    LookupFunction function = createLookupFunction(readConf);
    RowData key = GenericRowData.of(StringData.fromString("id1"));
    if (createBeforeOpen) {
      TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
    }
    function.open(null);
    try {
      if (!createBeforeOpen) {
        assertNull(function.lookup(key));
        TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
      }
      assertLookupAge(function.lookup(key), 23);
    } finally {
      function.close();
    }
  }

  @Test
  void testLookupTableUpgradedAfterPlanning() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.SIX.versionCode());
    conf.setString(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), HoodieTableConfig.TableStorageLayout.DEFAULT.configValue());
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
    assertEquals(HoodieTableVersion.SIX, StreamerUtil.createMetaClient(conf).getTableConfig().getTableVersion());
    LookupFunction function = createLookupFunction(conf);

    // The upgrade moves the active timeline from .hoodie to .hoodie/timeline before open().
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.EIGHT.versionCode());
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    assertEquals(HoodieTableVersion.EIGHT, StreamerUtil.createMetaClient(conf).getTableConfig().getTableVersion());

    function.open(null);
    try {
      assertAll(
          () -> assertLookupAge(function.lookup(GenericRowData.of(StringData.fromString("id1"))), 23),
          () -> assertLookupAge(function.lookup(GenericRowData.of(StringData.fromString("id12"))), 27));
    } finally {
      function.close();
    }
  }

  private LookupFunction createLookupFunction(Configuration conf) throws Exception {
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TTL, Duration.ZERO);
    HoodieTableSource tableSource = createHoodieTableSource(conf);
    LookupTableSource.LookupContext context = mock(LookupTableSource.LookupContext.class);
    when(context.getKeys()).thenReturn(new int[][] {{0}});
    LookupFunctionProvider provider = (LookupFunctionProvider) tableSource.getLookupRuntimeProvider(context);
    return InstantiationUtil.clone(provider.createLookupFunction());
  }

  private static void assertLookupAge(Collection<RowData> rows, int expectedAge) {
    assertNotNull(rows);
    assertEquals(1, rows.size());
    assertEquals(expectedAge, rows.iterator().next().getInt(2));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testLookupProviderProbesSkipBucketLayoutChecks(boolean async) throws Exception {
    assumeTrue(FlinkVersion.current().toString().compareTo("2.0") >= 0);
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 8);
    conf.set(FlinkOptions.LOOKUP_ASYNC, async);
    conf.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
    conf.set(BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_ENABLED, false);
    StreamerUtil.initTableIfNotExists(conf);
    HoodieTableSource source = createHoodieTableSource(conf);
    ShuffleLookupContext context = mock(ShuffleLookupContext.class);
    when(context.getKeys()).thenReturn(new int[][] {{0}});
    when(context.preferCustomShuffle()).thenReturn(true);
    try (MockedStatic<PartitionBucketIndexUtils> layout = mockStatic(PartitionBucketIndexUtils.class)) {
      // The planner probes the provider type before requesting the actual function.
      source.getLookupRuntimeProvider(context);
      LookupTableSource.LookupRuntimeProvider provider = source.getLookupRuntimeProvider(context);
      layout.verifyNoInteractions();
      if (async) {
        ((AsyncLookupFunctionProvider) provider).createAsyncLookupFunction();
      } else {
        ((LookupFunctionProvider) provider).createLookupFunction();
      }
      assertTrue(source.getPartitioner().isPresent());
      HoodieTableMetaClient metaClient = source.getMetaClient();
      layout.verify(() -> PartitionBucketIndexUtils.isPartitionSimpleBucketIndex(
          metaClient.getStorageConf(), metaClient.getBasePath().toString()));
    }
  }

  private LookupTableSource.LookupRuntimeProvider lookupProviderForReplay(ConfigOption<Boolean> option) throws Exception {
    assumeTrue(FlinkVersion.current().toString().compareTo("2.0") >= 0);
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 8);
    conf.set(option, true);
    conf.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.STREAMING);
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);
    ShuffleLookupContext context = mock(ShuffleLookupContext.class);
    when(context.getKeys()).thenReturn(new int[][] {{0}});
    when(context.preferCustomShuffle()).thenReturn(true);
    return createHoodieTableSource(conf).getLookupRuntimeProvider(context);
  }

  @Test
  void testUnalignedLookupReplayAfterRescaling() throws Exception {
    LookupFunctionProvider provider = (LookupFunctionProvider) lookupProviderForReplay(ENABLE_UNALIGNED);
    // Flink's custom partitioner restores channel state with ARBITRARY. Scaling from 2 to 3
    // leaves id1 on subtask 1 even though its bucket (5) moves to subtask 2.
    RowData key = GenericRowData.of(StringData.fromString("id1"));
    List<List<RowData>> pending = Arrays.asList(Collections.emptyList(), Collections.singletonList(key));
    List<List<RowData>> restored = new MappingBasedRepartitioner<RowData>(
        SubtaskStateMapper.ARBITRARY.getNewToOldSubtasksMapping(2, 3)).repartitionState(pending, 2, 3);
    assertEquals(Collections.singletonList(key), restored.get(1));
    LookupFunction function = provider.createLookupFunction();
    function.open(new FunctionContext(new MockStreamingRuntimeContext(true, 3, 1)));
    try {
      Collection<RowData> matches = function.lookup(restored.get(1).get(0));
      assertNotNull(matches);
      assertEquals(1, matches.size());
    } finally {
      function.close();
    }
  }

  @Test
  void testAsyncLookupReplayAfterRescaling() throws Exception {
    AsyncLookupFunctionProvider provider = (AsyncLookupFunctionProvider) lookupProviderForReplay(FlinkOptions.LOOKUP_ASYNC);

    // After rescaling from one to two subtasks, either subtask can replay id1 without a shuffle.
    // Only subtask 1 would own bucket 5 with a pruned cache.
    for (int task = 0; task < 2; task++) {
      AsyncLookupFunction function = provider.createAsyncLookupFunction();
      function.open(new FunctionContext(new MockStreamingRuntimeContext(true, 2, task)));
      try {
        Collection<RowData> matches = function.asyncLookup(GenericRowData.of(StringData.fromString("id1"))).get();
        assertNotNull(matches);
        assertEquals(1, matches.size());
      } finally {
        function.close();
      }
    }
  }

  @Test
  void testBucketLookupWithProjectedKeys() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 8);
    StreamerUtil.initTableIfNotExists(conf);
    HoodieTableSource source = createHoodieTableSource(conf);
    source.applyProjection(new int[][] {{2}, {0}}, DataTypes.ROW(
        DataTypes.FIELD("age", DataTypes.INT()), DataTypes.FIELD("uuid", DataTypes.VARCHAR(20))));
    ShuffleLookupContext context = mock(ShuffleLookupContext.class);
    when(context.preferCustomShuffle()).thenReturn(true);
    when(context.getKeys()).thenReturn(new int[][] {{1}});
    source.getLookupRuntimeProvider(context);
    assertEquals(FlinkVersion.current().toString().compareTo("2.0") >= 0, source.getPartitioner().isPresent());
    HoodieTableSource copy = (HoodieTableSource) source.copy();
    assertFalse(copy.getPartitioner().isPresent());
    copy.getLookupRuntimeProvider(context);
    assertEquals(source.getPartitioner().isPresent(), copy.getPartitioner().isPresent());

    // Adding name before uuid in the lookup row must still route by uuid.
    source.applyProjection(new int[][] {{1}, {0}}, DataTypes.ROW(
        DataTypes.FIELD("name", DataTypes.VARCHAR(10)), DataTypes.FIELD("uuid", DataTypes.VARCHAR(20))));
    when(context.getKeys()).thenReturn(new int[][] {{0}, {1}});
    source.getLookupRuntimeProvider(context);
    StringData id = StringData.fromString("id1");
    assertEquals(copy.getPartitioner().map(p -> p.partition(GenericRowData.of(id), 8)),
        source.getPartitioner().map(p -> p.partition(GenericRowData.of(StringData.fromString("Danny"), id), 8)));

    // A lookup on name no longer covers the bucket key.
    when(context.getKeys()).thenReturn(new int[][] {{0}});
    source.getLookupRuntimeProvider(context);
    assertFalse(source.getPartitioner().isPresent());
  }

  private interface ShuffleLookupContext extends LookupTableSource.LookupContext {
    boolean preferCustomShuffle();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testDataSkippingFilterShouldBeNotNullWhenTableSourceIsCopied(boolean isSourceV2) {
    HoodieTableSource tableSource = getEmptyStreamingSource(isSourceV2);
    FieldReferenceExpression ref = new FieldReferenceExpression("uuid", DataTypes.STRING(), 0, 0);
    ValueLiteralExpression literal = new ValueLiteralExpression("1", DataTypes.STRING().notNull());
    ResolvedExpression filterExpr = CallExpression.permanent(
        BuiltInFunctionDefinitions.IN,
        Arrays.asList(ref, literal),
        DataTypes.BOOLEAN());
    List<ResolvedExpression> expectedFilters = Collections.singletonList(filterExpr);
    tableSource.applyFilters(expectedFilters);
    HoodieTableSource copiedSource = (HoodieTableSource) tableSource.copy();
    ColumnStatsProbe columnStatsProbe = copiedSource.getColumnStatsProbe();
    assertNotNull(columnStatsProbe);
  }

  @ParameterizedTest
  @MethodSource("filtersAndResults")
  void testDataSkippingWithPartitionStatsPruning(List<ResolvedExpression> filters, List<String> expectedPartitions,
                                                List<List<String>> expectedReadScopes, int expectedStatsRows) throws Exception {
    final String path = tempFile.getAbsolutePath();
    conf = TestConfigurations.getDefaultConf(path);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    List<List<String>> readScopes = new ArrayList<>();
    List<RowData> statsRows = new ArrayList<>();
    try (PartitionStatsIndex index = new PartitionStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf)) {
      @Override
      public List<RowData> readColumnStatsIndexByColumns(String[] columns, List<String> partitions) {
        readScopes.add(partitions.stream().sorted().collect(Collectors.toList()));
        List<RowData> rows = super.readColumnStatsIndexByColumns(columns, partitions);
        statsRows.addAll(rows);
        return rows;
      }
    }; MockedConstruction<PartitionStatsIndex> ignored = mockConstruction(PartitionStatsIndex.class, withSettings().defaultAnswer(delegatesTo(index)))) {
      HoodieTableSource hoodieTableSource = createHoodieTableSource(conf);
      hoodieTableSource.applyFilters(filters);
      assertEquals(expectedPartitions, hoodieTableSource.getReadPartitions());
      assertEquals(expectedReadScopes, readScopes);
      assertEquals(expectedStatsRows, statsRows.size());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"snapshot", "read_optimized", "incremental", "streaming"})
  void testPartitionStatsPrunerForReadMode(String readMode) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), "true");
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    if ("streaming".equals(readMode)) {
      conf.set(FlinkOptions.READ_AS_STREAMING, true);
    } else {
      conf.set(FlinkOptions.QUERY_TYPE, readMode);
    }

    HoodieTableSource tableSource = createHoodieTableSource(conf);
    tableSource.applyFilters(Arrays.asList(
        createLitEquivalenceExpr("age", 2, DataTypes.INT().notNull(), 18),
        createLitEquivalenceExpr("partition", 4, DataTypes.STRING().notNull(), "par1")));
    assertNotNull(tableSource.getColumnStatsProbe());
    if ("incremental".equals(readMode) || "streaming".equals(readMode)) {
      assertEquals(Collections.singletonList("par1"), tableSource.getReadPartitions());
    } else {
      assertTrue(tableSource.getReadPartitions().isEmpty());
    }
  }

  @Test
  void testDataSkippingWithMetaColumns() throws Exception {
    final String path = tempFile.getAbsolutePath();
    conf = TestConfigurations.getDefaultConf(path);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    // first insert
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    String firstCommitTime = TestUtils.getLastCompleteInstant(tempFile.toURI().toString());
    // second insert
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);

    HoodieTableSource hoodieTableSource = createHoodieTableSource(conf, TestConfigurations.TABLE_SCHEMA_WITH_META_COLUMNS);
    CallExpression filter1 =
        CallExpression.permanent(
            BuiltInFunctionDefinitions.GREATER_THAN,
            Arrays.asList(
                new FieldReferenceExpression("_hoodie_commit_time", DataTypes.STRING(), 0, 5),
                new ValueLiteralExpression(firstCommitTime, DataTypes.STRING().notNull())),
            DataTypes.BOOLEAN());

    hoodieTableSource.applyFilters(Collections.singletonList(filter1));
    List<FileSlice> fileSlices = hoodieTableSource.getBaseFileOnlyFileSlices(hoodieTableSource.getMetaClient());
    assertThat("There should be 2 file slices in the second insert.", fileSlices.size(), CoreMatchers.is(2));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testBucketPruning(boolean hiveStylePartitioning) throws Exception {
    String tablePath1 = new Path(tempFile.getAbsolutePath(), "tbl1").toString();
    Configuration conf1 = TestConfigurations.getDefaultConf(tablePath1);
    conf1.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf1.set(FlinkOptions.HIVE_STYLE_PARTITIONING, hiveStylePartitioning);

    // test single primary key filtering
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf1);
    HoodieTableSource tableSource1 = createHoodieTableSource(conf1);
    tableSource1.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1")));

    int numBuckets = (int)FlinkOptions.BUCKET_INDEX_NUM_BUCKETS.defaultValue();

    assertThat(tableSource1.getDataBucketFunc().get().apply(numBuckets), is(1));
    List<FileSlice> fileSlices = tableSource1.getBaseFileOnlyFileSlices(tableSource1.getMetaClient());
    assertThat("Files should be pruned by bucket id 1", fileSlices.size(), CoreMatchers.is(2));

    // test multiple primary keys filtering
    Configuration conf2 = conf1.clone();
    String tablePath2 = new Path(tempFile.getAbsolutePath(), "tbl2").toString();
    conf2.set(FlinkOptions.PATH, tablePath2);
    conf2.set(FlinkOptions.RECORD_KEY_FIELD, "uuid,name");
    conf2.set(FlinkOptions.KEYGEN_TYPE, "COMPLEX");
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf2);
    HoodieTableSource tableSource2 = createHoodieTableSource(conf2);
    tableSource2.applyFilters(Arrays.asList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1"),
        createLitEquivalenceExpr("name", 1, DataTypes.STRING().notNull(), "Danny")));
    assertThat(tableSource2.getDataBucketFunc().get().apply(numBuckets), is(3));
    List<FileSlice> fileSlices2 = tableSource2.getBaseFileOnlyFileSlices(tableSource2.getMetaClient());
    assertThat("Files should be pruned by bucket id 3", fileSlices2.size(), CoreMatchers.is(3));

    // apply the filters in different order and test again.
    tableSource2.reset();
    tableSource2.applyFilters(Arrays.asList(
        createLitEquivalenceExpr("name", 1, DataTypes.STRING().notNull(), "Danny"),
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1")));
    assertThat(tableSource2.getDataBucketFunc().get().apply(numBuckets), is(3));
    assertThat("Files should be pruned by bucket id 3",
        tableSource2.getBaseFileOnlyFileSlices(tableSource2.getMetaClient()).size(),
        CoreMatchers.is(3));

    // test partial primary keys filtering
    Configuration conf3 = conf1.clone();
    String tablePath3 = new Path(tempFile.getAbsolutePath(), "tbl3").toString();
    conf3.set(FlinkOptions.PATH, tablePath3);
    conf3.set(FlinkOptions.RECORD_KEY_FIELD, "uuid,name");
    conf3.set(FlinkOptions.KEYGEN_TYPE, "COMPLEX");
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf3);
    HoodieTableSource tableSource3 = createHoodieTableSource(conf3);
    tableSource3.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1")));

    assertTrue(tableSource3.getDataBucketFunc().isEmpty());
    List<FileSlice> fileSlices3 = tableSource3.getBaseFileOnlyFileSlices(tableSource3.getMetaClient());
    assertThat("Partial pk filtering does not prune any files", fileSlices3.size(),
        CoreMatchers.is(7));

    // test single primary keys filtering together with non-primary key predicate
    Configuration conf4 = conf1.clone();
    String tablePath4 = new Path(tempFile.getAbsolutePath(), "tbl4").toString();
    conf4.set(FlinkOptions.PATH, tablePath4);
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf4);
    HoodieTableSource tableSource4 = createHoodieTableSource(conf4);
    tableSource4.applyFilters(Arrays.asList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1"),
        createLitEquivalenceExpr("name", 1, DataTypes.STRING().notNull(), "Danny")));

    assertThat(tableSource4.getDataBucketFunc().get().apply(numBuckets), is(1));
    List<FileSlice> fileSlices4 = tableSource4.getBaseFileOnlyFileSlices(tableSource4.getMetaClient());
    assertThat("Files should be pruned by bucket id 1", fileSlices4.size(), CoreMatchers.is(2));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testBucketPruningSpecialKeyDataType(boolean logicalTimestamp) throws Exception {
    String tablePath1 = new Path(tempFile.getAbsolutePath(), "tbl1").toString();
    Configuration conf1 = TestConfigurations.getDefaultConf(tablePath1, TestConfigurations.ROW_DATA_TYPE_HOODIE_KEY_SPECIAL_DATA_TYPE);
    final String f1 = "f_timestamp";
    conf1.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf1.set(FlinkOptions.RECORD_KEY_FIELD, f1);
    conf1.set(FlinkOptions.ORDERING_FIELDS, f1);
    conf1.removeConfig(FlinkOptions.PARTITION_PATH_FIELD);
    conf1.setString(KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key(), logicalTimestamp + "");
    int numBuckets = (int)FlinkOptions.BUCKET_INDEX_NUM_BUCKETS.defaultValue();

    // test timestamp filtering
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT_HOODIE_KEY_SPECIAL_DATA_TYPE, conf1);
    HoodieTableSource tableSource1 = createHoodieTableSource(conf1, TestConfigurations.TABLE_SCHEMA_KEY_SPECIAL_DATA_TYPE);
    tableSource1.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr(f1, 0, DataTypes.TIMESTAMP(3).notNull(),
            LocalDateTime.ofInstant(Instant.ofEpochMilli(1), ZoneId.of("UTC")))));

    assertThat(tableSource1.getDataBucketFunc().get().apply(numBuckets), is(logicalTimestamp ? 1 : 0));
    List<FileSlice> fileSlices = tableSource1.getBaseFileOnlyFileSlices(tableSource1.getMetaClient());
    assertThat("Files should be pruned", fileSlices.size(), CoreMatchers.is(1));

    // test date filtering
    Configuration conf2 = conf1.clone();
    final String f2 = "f_date";
    String tablePath2 = new Path(tempFile.getAbsolutePath(), "tbl2").toString();
    conf2.set(FlinkOptions.PATH, tablePath2);
    conf2.set(FlinkOptions.RECORD_KEY_FIELD, f2);
    conf2.set(FlinkOptions.ORDERING_FIELDS, f2);
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT_HOODIE_KEY_SPECIAL_DATA_TYPE, conf2);
    HoodieTableSource tableSource2 = createHoodieTableSource(conf2, TestConfigurations.TABLE_SCHEMA_KEY_SPECIAL_DATA_TYPE);
    tableSource2.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr(f2, 1, DataTypes.DATE().notNull(), LocalDate.ofEpochDay(1))));

    assertThat(tableSource2.getDataBucketFunc().get().apply(numBuckets), is(1));
    List<FileSlice> fileSlices2 = tableSource2.getBaseFileOnlyFileSlices(tableSource2.getMetaClient());
    assertThat("Files should be pruned", fileSlices2.size(), CoreMatchers.is(1));

    // test decimal filtering
    Configuration conf3 = conf1.clone();
    final String f3 = "f_decimal";
    String tablePath3 = new Path(tempFile.getAbsolutePath(), "tbl3").toString();
    conf3.set(FlinkOptions.PATH, tablePath3);
    conf3.set(FlinkOptions.RECORD_KEY_FIELD, f3);
    conf3.set(FlinkOptions.ORDERING_FIELDS, f3);
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT_HOODIE_KEY_SPECIAL_DATA_TYPE, conf3);
    HoodieTableSource tableSource3 = createHoodieTableSource(conf3, TestConfigurations.TABLE_SCHEMA_KEY_SPECIAL_DATA_TYPE);

    tableSource3.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr(f3, 1, DataTypes.DECIMAL(3, 2).notNull(),
            new BigDecimal("1.11"))));

    assertThat(tableSource3.getDataBucketFunc().get().apply(numBuckets), is(0));
    List<FileSlice> fileSlices3 = tableSource3.getBaseFileOnlyFileSlices(tableSource3.getMetaClient());
    assertThat("Files should be pruned", fileSlices3.size(), CoreMatchers.is(1));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testHoodieSourceCachedMetaClient(boolean isSourceV2) {
    HoodieTableSource tableSource = getEmptyStreamingSource(isSourceV2);
    HoodieTableMetaClient metaClient = tableSource.getMetaClient();
    HoodieTableSource tableSourceCopy = (HoodieTableSource) tableSource.copy();
    assertThat(metaClient, is(tableSourceCopy.getMetaClient()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testFilterPushDownWithParquetPredicates(boolean isSourceV2) {
    HoodieTableSource tableSource = getEmptyStreamingSource(isSourceV2);
    List<ResolvedExpression> expressions = new ArrayList<>();
    expressions.add(new FieldReferenceExpression("f_int", DataTypes.INT(), 0, 0));
    expressions.add(new ValueLiteralExpression(10));
    ResolvedExpression equalsExpression = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS, expressions, DataTypes.BOOLEAN());
    CallExpression greaterThanExpression = CallExpression.permanent(
        BuiltInFunctionDefinitions.GREATER_THAN, expressions, DataTypes.BOOLEAN());
    CallExpression orExpression = CallExpression.permanent(
        BuiltInFunctionDefinitions.OR,
        Arrays.asList(equalsExpression, greaterThanExpression),
        DataTypes.BOOLEAN());
    List<ResolvedExpression> expectedFilters = Arrays.asList(equalsExpression, greaterThanExpression, orExpression);
    tableSource.applyFilters(expectedFilters);
    String actualPredicates = tableSource.getPredicates().toString();
    assertEquals(ExpressionPredicates.fromExpression(expectedFilters).toString(), actualPredicates);
  }

  /**
   * test single primary key filtering
   * @throws Exception
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testPartitionBucketPruningWithSinglePK(boolean isSourceV2) throws Exception {
    String tablePath1 = new Path(tempFile.getAbsolutePath(), "tbl1").toString();
    int bucketNumber = 10000;
    String expression = "par1|par2|par3|par4,4";
    String rule = "regex";
    Configuration conf1 = TestConfigurations.getDefaultConf(tablePath1);
    conf1.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf1.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, bucketNumber);
    conf1.set(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS, expression);
    conf1.set(FlinkOptions.BUCKET_INDEX_PARTITION_RULE, rule);
    conf1.set(FlinkOptions.READ_SOURCE_V2_ENABLED, isSourceV2);

    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf1);
    PartitionBucketIndexHashingConfig.saveHashingConfig(metaClient, expression, rule, bucketNumber, null);

    // test single primary key filtering
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf1);
    HoodieTableSource tableSource1 = createHoodieTableSource(conf1);
    tableSource1.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1")));

    assertThat(tableSource1.getDataBucketFunc().get().apply(4), is(1));
    List<FileSlice> fileSlices = tableSource1.getBaseFileOnlyFileSlices(tableSource1.getMetaClient());
    assertThat("Files should be pruned by bucket id 1", fileSlices.size(), CoreMatchers.is(2));
  }

  /**
   * test multiple primary keys filtering
   * @throws Exception
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testPartitionBucketPruningWithMultiPK(boolean isSourceV2) throws Exception {
    String tablePath = new Path(tempFile.getAbsolutePath(), "tbl1").toString();
    int bucketNumber = 10000;
    String expression = "par1|par2|par3|par4,4";
    String rule = "regex";
    Configuration conf = TestConfigurations.getDefaultConf(tablePath);
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, bucketNumber);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS, expression);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_RULE, rule);
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "uuid,name");
    conf.set(FlinkOptions.KEYGEN_TYPE, "COMPLEX");
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, isSourceV2);

    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    PartitionBucketIndexHashingConfig.saveHashingConfig(metaClient, expression, rule, bucketNumber, null);
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf);
    HoodieTableSource tableSource = createHoodieTableSource(conf);
    tableSource.applyFilters(Arrays.asList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1"),
        createLitEquivalenceExpr("name", 1, DataTypes.STRING().notNull(), "Danny")));
    assertThat(tableSource.getDataBucketFunc().get().apply(4), is(3));
    List<FileSlice> fileSlices = tableSource.getBaseFileOnlyFileSlices(tableSource.getMetaClient());
    assertThat("Files should be pruned by bucket id 3", fileSlices.size(), CoreMatchers.is(3));
  }

  /**
   * test partial primary keys filtering
   * @throws Exception
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testPartialPartitionBucketPruningWithMultiPK(boolean isSourceV2) throws Exception {
    String tablePath = new Path(tempFile.getAbsolutePath(), "tbl1").toString();
    int bucketNumber = 10000;
    String expression = "par1|par2|par3|par4,4";
    String rule = "regex";
    Configuration conf = TestConfigurations.getDefaultConf(tablePath);
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, bucketNumber);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS, expression);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_RULE, rule);
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "uuid,name");
    conf.set(FlinkOptions.KEYGEN_TYPE, "COMPLEX");
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, isSourceV2);

    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    PartitionBucketIndexHashingConfig.saveHashingConfig(metaClient, expression, rule, bucketNumber, null);
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf);
    HoodieTableSource tableSource = createHoodieTableSource(conf);
    tableSource.applyFilters(Collections.singletonList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1")));

    assertTrue(tableSource.getDataBucketFunc().isEmpty());
    List<FileSlice> fileSlices = tableSource.getBaseFileOnlyFileSlices(tableSource.getMetaClient());
    assertThat("Partial pk filtering does not prune any files", fileSlices.size(),
        CoreMatchers.is(7));
  }

  /**
   * test single primary keys filtering together with non-primary key predicate
   * @throws Exception
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testPartitionBucketPruningWithMixedFilter(boolean isSourceV2) throws Exception {
    String tablePath = new Path(tempFile.getAbsolutePath(), "tbl1").toString();
    int bucketNumber = 10000;
    String expression = "par1|par2|par3|par4,4";
    String rule = "regex";
    Configuration conf = TestConfigurations.getDefaultConf(tablePath);
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, bucketNumber);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS, expression);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_RULE, rule);
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, isSourceV2);

    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    PartitionBucketIndexHashingConfig.saveHashingConfig(metaClient, expression, rule, bucketNumber, null);
    TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf);
    HoodieTableSource tableSource = createHoodieTableSource(conf);
    tableSource.applyFilters(Arrays.asList(
        createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1"),
        createLitEquivalenceExpr("name", 1, DataTypes.STRING().notNull(), "Danny")));

    assertThat(tableSource.getDataBucketFunc().get().apply(4), is(1));
    List<FileSlice> fileSlices = tableSource.getBaseFileOnlyFileSlices(tableSource.getMetaClient());
    assertThat("Files should be pruned by bucket id 1", fileSlices.size(), CoreMatchers.is(2));
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private static Stream<Arguments> filtersAndResults() {
    CallExpression filter1 =
        CallExpression.permanent(
            BuiltInFunctionDefinitions.GREATER_THAN,
            Arrays.asList(
                new FieldReferenceExpression("uuid", DataTypes.STRING(), 0, 0),
                new ValueLiteralExpression("id5", DataTypes.STRING().notNull())),
            DataTypes.BOOLEAN());

    CallExpression filter2 =
        CallExpression.permanent(
            BuiltInFunctionDefinitions.LESS_THAN,
            Arrays.asList(
                new FieldReferenceExpression("partition", DataTypes.STRING(), 4, 4),
                new ValueLiteralExpression("par4", DataTypes.STRING().notNull())),
            DataTypes.BOOLEAN());

    CallExpression ageFilter = CallExpression.permanent(BuiltInFunctionDefinitions.IS_NOT_NULL,
        Collections.singletonList(new FieldReferenceExpression("age", DataTypes.INT(), 0, 2)), DataTypes.BOOLEAN());
    CallExpression allPartitions = CallExpression.permanent(BuiltInFunctionDefinitions.IS_NOT_NULL,
        Collections.singletonList(new FieldReferenceExpression("partition", DataTypes.STRING(), 0, 4)), DataTypes.BOOLEAN());
    CallExpression noPartitions = createLitEquivalenceExpr("partition", 4, DataTypes.STRING().notNull(), "unknown");
    List<String> firstThree = Arrays.asList("par1", "par2", "par3");
    List<List<String>> allFour = Collections.singletonList(Arrays.asList("par1", "par2", "par3", "par4"));
    Object[][] data = new Object[][] {
        {Arrays.asList(filter1, ageFilter), Arrays.asList("par3", "par4"), allFour, 8},
        {Arrays.asList(filter1, ageFilter, allPartitions), Arrays.asList("par3", "par4"), allFour, 8},
        {Collections.singletonList(filter2), firstThree, Collections.emptyList(), 0},
        {Arrays.asList(filter1, ageFilter, filter2), Collections.singletonList("par3"), Collections.singletonList(firstThree), 6},
        {Arrays.asList(filter1, ageFilter, noPartitions), Collections.emptyList(), Collections.emptyList(), 0},
    };
    return Stream.of(data).map(Arguments::of);
  }

  private HoodieTableSource getEmptyStreamingSource(boolean isSourceV2) {
    final String path = tempFile.getAbsolutePath();
    conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, isSourceV2);

    return createHoodieTableSource(conf);
  }

  /**
   * A record key point lookup on a single-field complex keygen table prunes with the encoding the table stores,
   * whether the property is recorded or, on a legacy table, deduced from the data.
   */
  @ParameterizedTest
  @EnumSource(ComplexKeyGenEncoding.class)
  void testRecordLevelIndexPruningHonorsRecordedEncoding(ComplexKeyGenEncoding encoding) throws Exception {
    final String path = tempFile.getAbsolutePath();
    conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.KEYGEN_CLASS_NAME, ComplexAvroKeyGenerator.class.getName());
    conf.setString(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key(), encoding.name());
    if (encoding == ComplexKeyGenEncoding.VALUE_ONLY) {
      // Bare record keys belong to legacy tables; new tables at version 9 and above must use FIELD_PREFIXED.
      conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.EIGHT.versionCode());
    }
    conf.set(FlinkOptions.INDEX_TYPE, HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX.name());
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.setString(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    assertThat(metaClient.getTableConfig().getComplexKeyGenEncoding().get(), is(encoding));

    ResolvedExpression pointLookup = createLitEquivalenceExpr("uuid", 0, DataTypes.STRING().notNull(), "id1");
    HoodieTableSource recordedSource = createHoodieTableSource(conf);
    recordedSource.applyFilters(Collections.singletonList(pointLookup));
    assertThat("the lookup must keep only the file holding id1",
        recordedSource.getBaseFileOnlyFileSlices(recordedSource.getMetaClient()).size(), is(1));

    // a legacy table without the property: the reader deduces the encoding from the data
    HoodieTableConfig.delete(metaClient.getStorage(), metaClient.getMetaPath(),
        Collections.singleton(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key()));
    conf.removeConfig(ConfigOptions.key(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key()).stringType().noDefaultValue());
    HoodieTableSource legacySource = createHoodieTableSource(conf);
    legacySource.applyFilters(Collections.singletonList(pointLookup));
    assertThat("the lookup must keep only the file holding id1 on a legacy table",
        legacySource.getBaseFileOnlyFileSlices(legacySource.getMetaClient()).size(), is(1));
  }

  private HoodieTableSource createHoodieTableSource(Configuration conf) {
    return createHoodieTableSource(conf, TestConfigurations.TABLE_SCHEMA);
  }

  private HoodieTableSource createHoodieTableSource(Configuration conf, ResolvedSchema resolvedSchema) {
    return new HoodieTableSource(
        SerializableSchema.create(resolvedSchema),
        new StoragePath(conf.get(FlinkOptions.PATH)),
        Arrays.asList(conf.get(FlinkOptions.PARTITION_PATH_FIELD).split(",")),
        "default-par",
        conf);
  }

  private static CallExpression createLitEquivalenceExpr(String fieldName, int fieldIdx, DataType dataType, Object val) {
    FieldReferenceExpression ref = new FieldReferenceExpression(fieldName, dataType, fieldIdx, fieldIdx);
    ValueLiteralExpression literal = new ValueLiteralExpression(val, dataType);
    return CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(ref, literal),
        DataTypes.BOOLEAN());
  }
}
