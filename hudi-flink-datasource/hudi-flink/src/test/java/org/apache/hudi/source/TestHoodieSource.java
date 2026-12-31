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

import org.apache.hudi.adapter.DataStreamScanProviderAdapter;
import org.apache.hudi.client.model.PartialUpdateFlinkRecordMerger;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.function.SerializableSupplier;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.PartitionPathEncodeUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.index.bucket.BucketIdentifier;
import org.apache.hudi.source.enumerator.HoodieSplitEnumeratorState;
import org.apache.hudi.source.enumerator.HoodieStaticSplitEnumerator;
import org.apache.hudi.source.prune.ColumnStatsProbe;
import org.apache.hudi.source.prune.PartitionPruners;
import org.apache.hudi.source.reader.HoodieRecordEmitter;
import org.apache.hudi.source.reader.function.HoodieSplitReaderFunction;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitComparator;
import org.apache.hudi.source.split.SerializableComparator;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.table.HoodieTableSource;
import org.apache.hudi.table.format.InternalSchemaManager;
import org.apache.hudi.util.HoodieSchemaConverter;
import org.apache.hudi.util.SerializableSchema;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionIdentifier;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Test cases for {@link HoodieSource}.
 */
public class TestHoodieSource {

  @TempDir
  File tempDir;

  private HoodieTableMetaClient metaClient;
  private Configuration conf;
  private StoragePath tablePath;

  @BeforeEach
  public void setUp() {
    conf = TestConfigurations.getDefaultConf(tempDir.getAbsolutePath());
    tablePath = new StoragePath(tempDir.getAbsolutePath());
  }

  @Test
  public void testGetBoundednessForBatchMode() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.READ_AS_STREAMING, false);

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    assertEquals(Boundedness.BOUNDED, source.getBoundedness(),
        "Batch mode should return BOUNDED");
  }

  @Test
  public void testGetBoundednessForStreamingMode() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.MERGE_ON_READ);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    conf.set(FlinkOptions.READ_AS_STREAMING, true);

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    assertEquals(Boundedness.CONTINUOUS_UNBOUNDED, source.getBoundedness(),
        "Streaming mode should return CONTINUOUS_UNBOUNDED");
  }

  @Test
  public void testCreateBatchHoodieSplitsWithReadOptimizedQuery() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.MERGE_ON_READ);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_READ_OPTIMIZED);

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();

    assertNotNull(splits, "Splits should not be null");
    // Read optimized query only reads base files
    splits.forEach(split -> {
      assertNotNull(split.getBasePath(), "Base path should not be null");
      assertFalse(split.getLogPaths().isPresent() && !split.getLogPaths().get().isEmpty(),
          "Read optimized should not have log files");
    });
  }

  @Test
  public void testCreateBatchHoodieSplitsWithIncrementalQuery() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_INCREMENTAL);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    metaClient.reloadActiveTimeline();

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();

    assertNotNull(splits, "Splits should not be null for incremental query");
  }

  @ParameterizedTest
  @ValueSource(ints = {100, 256})
  void testCdcSplitCompactionMemoryInBytes(int memoryMiB) throws Exception {
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.CDC_ENABLED, true);
    conf.set(FlinkOptions.READ_SOURCE_V2_ENABLED, true);
    conf.set(FlinkOptions.COMPACTION_MAX_MEMORY, memoryMiB);
    TestData.writeData(Collections.singletonList(TestData.DATA_SET_INSERT.get(0)), conf);

    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_INCREMENTAL);
    HoodieTableSource tableSource = new HoodieTableSource(
        SerializableSchema.create(TestConfigurations.TABLE_SCHEMA), tablePath,
        Collections.singletonList(conf.get(FlinkOptions.PARTITION_PATH_FIELD)), "default-par", conf);
    DataStreamScanProviderAdapter provider = (DataStreamScanProviderAdapter) tableSource.getScanRuntimeProvider(null);
    SourceTransformation<?, ?, ?> transformation = (SourceTransformation<?, ?, ?>)
        provider.produceDataStream(StreamExecutionEnvironment.getExecutionEnvironment()).getTransformation();
    HoodieSource<?> source = (HoodieSource<?>) transformation.getSource();

    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();
    assertEquals(1, splits.size());
    HoodieCdcSourceSplit split = assertInstanceOf(HoodieCdcSourceSplit.class, splits.get(0));
    assertEquals(memoryMiB * 1024L * 1024, split.getMaxCompactionMemoryInBytes());
  }

  @Test
  public void testCreateBatchHoodieSplitsWithEmptyTable() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());

    // Don't write any data
    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();

    assertNotNull(splits, "Splits should not be null even for empty table");
    assertTrue(splits.isEmpty(), "Splits should be empty for empty table");
  }

  @Test
  public void testCreateBatchHoodieSplitsWithPartitionPruner() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    // Create partition pruner that filters partition = 'par1'
    FieldReferenceExpression partitionFieldRef = new FieldReferenceExpression(
        "partition", DataTypes.STRING(), 0, 0);
    ExpressionEvaluators.Evaluator equalToEvaluator = ExpressionEvaluators.EqualTo.getInstance()
        .bindVal(new ValueLiteralExpression("par1"))
        .bindFieldReference(partitionFieldRef);

    PartitionPruners.PartitionPruner partitionPruner =
        PartitionPruners.builder()
            .partitionEvaluators(Collections.singletonList(equalToEvaluator))
            .partitionKeys(Collections.singletonList("partition"))
            .partitionTypes(Collections.singletonList(DataTypes.STRING()))
            .defaultParName(PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH)
            .hivePartition(false)
            .build();

    HoodieSource<RowData> source = createHoodieSourceWithPruner(conf, metaClient, partitionPruner);
    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();

    assertNotNull(splits, "Splits should not be null");
    // Verify that only par1 partition is included
    splits.forEach(split -> {
      assertTrue(split.getBasePath().get().contains("par1") || split.getTablePath().contains("par1"),
          "Split should be from par1 partition");
    });
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableType.class)
  public void testCreateBatchHoodieSplitsWithDifferentTableTypes(HoodieTableType tableType) throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), tableType);
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_SNAPSHOT);

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();

    assertNotNull(splits, "Splits should not be null for table type: " + tableType);
    assertFalse(splits.isEmpty(), "Splits should not be empty for table type: " + tableType);
    splits.forEach(split -> {
      assertNotNull(split.getBasePath(), "Base path should not be null for: " + tableType);
      assertNotNull(split.getFileId(), "File ID should not be null for: " + tableType);
    });
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  public void testCreateBatchHoodieSplitsWithColumnStatsPruner(HoodieTableType tableType) throws Exception {
    conf.set(FlinkOptions.TABLE_TYPE, tableType.name());
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");

    if (tableType == HoodieTableType.MERGE_ON_READ) {
      conf.set(FlinkOptions.RECORD_MERGER_IMPLS, PartialUpdateFlinkRecordMerger.class.getName());
      conf.set(FlinkOptions.INDEX_TYPE, HoodieIndex.IndexType.BUCKET.name());
      conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 1);
      conf.set(FlinkOptions.COMPACTION_DELTA_COMMITS, 1);
      TestData.writeDataAsBatch(TestData.DATA_SET_INSERT, conf);
      conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_READ_OPTIMIZED);
    } else {
      TestData.writeData(TestData.DATA_SET_INSERT, conf);
    }
    metaClient = StreamerUtil.createMetaClient(conf);

    // Create column stats probe with uuid > 'id5' filter
    ColumnStatsProbe columnStatsProbe = ColumnStatsProbe.newInstance(Arrays.asList(
        CallExpression.permanent(
            FunctionIdentifier.of("greaterThan"),
            BuiltInFunctionDefinitions.GREATER_THAN,
            Arrays.asList(
                new FieldReferenceExpression("uuid", DataTypes.STRING(), 0, 0),
                new ValueLiteralExpression("id5", DataTypes.STRING().notNull())
            ),
            DataTypes.BOOLEAN())));

    PartitionPruners.PartitionPruner partitionPruner =
        PartitionPruners.builder()
            .rowType(TestConfigurations.ROW_TYPE)
            .basePath(tempDir.getAbsolutePath())
            .metaClient(metaClient)
            .conf(conf)
            .columnStatsProbe(columnStatsProbe)
            .build();

    // get full splits
    HoodieSource<RowData> source1 = createHoodieSourceWithPruner(conf, metaClient, null, null);
    List<HoodieSourceSplit> fullSplits = source1.createBatchHoodieSplits();
    assertEquals(4, fullSplits.size());

    // pruned by partition stats
    HoodieSource<RowData> source2 = createHoodieSourceWithPruner(conf, metaClient, partitionPruner, null);
    List<HoodieSourceSplit> splits2 = source2.createBatchHoodieSplits();
    assertTrue(splits2.size() < fullSplits.size());

    // pruned by column stats
    HoodieSource<RowData> source3 = createHoodieSourceWithPruner(conf, metaClient, null, columnStatsProbe);
    List<HoodieSourceSplit> splits3 = source3.createBatchHoodieSplits();
    assertThat(splits3).extracting(HoodieSourceSplit::getPartitionPath).containsExactlyInAnyOrder("par3", "par4");

    if (tableType == HoodieTableType.MERGE_ON_READ) {
      // A compacted snapshot can prune the same base files as a read-optimized query.
      conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_SNAPSHOT);
      HoodieSource<RowData> snapshot = createHoodieSourceWithPruner(conf, metaClient, null, columnStatsProbe);
      assertThat(snapshot.createBatchHoodieSplits()).extracting(HoodieSourceSplit::getPartitionPath)
          .containsExactlyInAnyOrder("par3", "par4");

      // Only par1 now has a log. Keep that slice while still pruning the base file in par2.
      conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
      TestData.writeData(Collections.singletonList(TestData.DATA_SET_UPDATE_INSERT.get(0)), conf);
      metaClient = StreamerUtil.createMetaClient(conf);
      snapshot = createHoodieSourceWithPruner(conf, metaClient, null, columnStatsProbe);
      assertThat(snapshot.createBatchHoodieSplits()).extracting(HoodieSourceSplit::getPartitionPath)
          .containsExactlyInAnyOrder("par1", "par3", "par4");
    }
  }

  @Test
  public void testCreateBatchHoodieSplitsWithBucketPruner() throws Exception {
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.INDEX_TYPE, HoodieIndex.IndexType.BUCKET.name());
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient = StreamerUtil.createMetaClient(conf);

    HoodieSource<RowData> source1 = createHoodieSourceWithPruner(conf, metaClient, null, null);
    List<HoodieSourceSplit> fullSplits = source1.createBatchHoodieSplits();

    int targetBucketId = 1;
    String targetBucketIdStr = BucketIdentifier.bucketIdStr(targetBucketId);
    HoodieSource<RowData> source = createHoodieSourceWithPruner(
        conf, metaClient, null, null, partitionPath -> targetBucketId);
    List<HoodieSourceSplit> prunedSplits = source.createBatchHoodieSplits();

    assertTrue(prunedSplits.size() < fullSplits.size());
    prunedSplits.forEach(split -> assertTrue(
        split.getFileId().contains(targetBucketIdStr),
        "Pruned split should belong to bucket " + targetBucketId));
  }

  @Test
  public void testGetOrBuildFileIndexInternal() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    FileIndex fileIndex = source.getOrBuildFileIndex();

    assertNotNull(fileIndex, "File index should not be null");
    assertNotNull(fileIndex.getOrBuildPartitionPaths(), "Partition paths should not be null");
    assertFalse(fileIndex.getOrBuildPartitionPaths().isEmpty(),
        "Partition paths should not be empty");
  }

  @Test
  public void testGetOrBuildFileIndexWithPartitionPruner() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    metaClient.reloadActiveTimeline();

    // Create partition pruner
    FieldReferenceExpression partitionFieldRef = new FieldReferenceExpression(
        "partition", DataTypes.STRING(), 0, 0);
    ExpressionEvaluators.Evaluator greaterThanEvaluator = ExpressionEvaluators.GreaterThanOrEqual.getInstance()
        .bindVal(new ValueLiteralExpression("par2"))
        .bindFieldReference(partitionFieldRef);

    PartitionPruners.PartitionPruner partitionPruner =
        PartitionPruners.builder()
            .partitionEvaluators(Collections.singletonList(greaterThanEvaluator))
            .partitionKeys(Collections.singletonList("partition"))
            .partitionTypes(Collections.singletonList(DataTypes.STRING()))
            .defaultParName(PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH)
            .hivePartition(false)
            .build();

    HoodieSource<RowData> source = createHoodieSourceWithPruner(conf, metaClient, partitionPruner);
    FileIndex fileIndex = source.getOrBuildFileIndex();

    assertNotNull(fileIndex, "File index should not be null");
    List<String> partitionPaths = fileIndex.getOrBuildPartitionPaths();
    assertNotNull(partitionPaths, "Partition paths should not be null");
    // Verify that only partitions >= par2 are included (par2, par3, par4)
    partitionPaths.forEach(path -> {
      assertTrue(path.compareTo("par2") >= 0,
          "Partition path should be >= par2: " + path);
    });
  }

  @Test
  public void testSplitSerializerNotNull() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    assertNotNull(source.getSplitSerializer(), "Split serializer should not be null");
  }

  @Test
  public void testEnumeratorCheckpointSerializerNotNull() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    assertNotNull(source.getEnumeratorCheckpointSerializer(),
        "Enumerator checkpoint serializer should not be null");
  }

  @Test
  public void testCreateBatchHoodieSplitsWithMultiplePartitions() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());

    // Write data to multiple partitions
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_INSERT_SEPARATE_PARTITION, conf);
    metaClient.reloadActiveTimeline();

    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();

    assertNotNull(splits, "Splits should not be null");
    assertFalse(splits.isEmpty(), "Splits should not be empty");

    // Verify splits from different partitions exist
    long distinctPartitions = splits.stream()
        .map(split -> split.getPartitionPath())
        .distinct()
        .count();
    assertTrue(distinctPartitions > 1, "Should have splits from multiple partitions");
  }

  @Test
  public void testIncrementalQueryWithPartitionPruner() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_INCREMENTAL);
    conf.set(FlinkOptions.READ_START_COMMIT, FlinkOptions.START_COMMIT_EARLIEST);

    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.writeData(TestData.DATA_SET_UPDATE_INSERT, conf);
    metaClient.reloadActiveTimeline();

    // Create partition pruner for partition = 'par1'
    FieldReferenceExpression partitionFieldRef = new FieldReferenceExpression(
        "partition", DataTypes.STRING(), 0, 0);
    ExpressionEvaluators.Evaluator equalToEvaluator = ExpressionEvaluators.EqualTo.getInstance()
        .bindVal(new ValueLiteralExpression("par1"))
        .bindFieldReference(partitionFieldRef);

    PartitionPruners.PartitionPruner partitionPruner =
        PartitionPruners.builder()
            .partitionEvaluators(Collections.singletonList(equalToEvaluator))
            .partitionKeys(Collections.singletonList("partition"))
            .partitionTypes(Collections.singletonList(DataTypes.STRING()))
            .defaultParName(PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH)
            .hivePartition(false)
            .build();

    HoodieSource<RowData> source = createHoodieSourceWithPruner(conf, metaClient, partitionPruner);
    List<HoodieSourceSplit> splits = source.createBatchHoodieSplits();

    assertNotNull(splits, "Incremental splits with pruner should not be null");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testConstructorRejectsNullCollaborators() {
    HoodieScanContext scanContext = mock(HoodieScanContext.class);
    SerializableSupplier<SplitReaderFunction<RowData>> readerSupplier = mock(SerializableSupplier.class);
    SerializableComparator<HoodieSourceSplit> comparator = mock(SerializableComparator.class);
    HoodieTableMetaClient client = mock(HoodieTableMetaClient.class);
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    HoodieRecordEmitter<RowData> emitter = mock(HoodieRecordEmitter.class);
    when(client.getTableConfig()).thenReturn(tableConfig);
    when(tableConfig.getTableName()).thenReturn("test_table");

    assertThrows(IllegalArgumentException.class,
        () -> new HoodieSource<>(null, readerSupplier, comparator, client, emitter));
    assertThrows(IllegalArgumentException.class,
        () -> new HoodieSource<>(scanContext, null, comparator, client, emitter));
    assertThrows(IllegalArgumentException.class,
        () -> new HoodieSource<>(scanContext, readerSupplier, null, client, emitter));
    assertThrows(IllegalArgumentException.class,
        () -> new HoodieSource<>(scanContext, readerSupplier, comparator, null, emitter));
    assertThrows(IllegalArgumentException.class,
        () -> new HoodieSource<>(scanContext, readerSupplier, comparator, client, null));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCreateAndRestoreStaticEnumerator() throws Exception {
    metaClient = HoodieTestUtils.init(tempDir.getAbsolutePath(), HoodieTableType.COPY_ON_WRITE);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    HoodieSource<RowData> source = createHoodieSource(conf, metaClient);
    SplitEnumeratorContext<HoodieSourceSplit> context = mock(SplitEnumeratorContext.class);
    when(context.currentParallelism()).thenReturn(1);

    SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> created =
        source.createEnumerator(context);
    HoodieSplitEnumeratorState state = new HoodieSplitEnumeratorState(
        Collections.emptyList(), Option.empty(), Option.empty());
    SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> restored =
        source.restoreEnumerator(context, state);

    assertInstanceOf(HoodieStaticSplitEnumerator.class, created);
    assertInstanceOf(HoodieStaticSplitEnumerator.class, restored);
  }

  @Test
  public void testCommitBoundaryWatermarksAcceptBaseFileOnlyBoundedReads() {
    conf.set(FlinkOptions.READ_AS_STREAMING, false);
    createHoodieSourceWithWatermarks(conf, HoodieTableType.COPY_ON_WRITE, new HoodieSourceSplitComparator());
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_INCREMENTAL);
    createHoodieSourceWithWatermarks(conf, HoodieTableType.COPY_ON_WRITE, new HoodieSourceSplitComparator());

    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_READ_OPTIMIZED);
    createHoodieSourceWithWatermarks(conf, HoodieTableType.MERGE_ON_READ, new HoodieSourceSplitComparator());
  }

  @Test
  public void testCommitBoundaryWatermarksRejectStreamingReads() {
    conf.set(FlinkOptions.READ_AS_STREAMING, true);
    assertThrows(IllegalArgumentException.class,
        () -> createHoodieSourceWithWatermarks(conf, HoodieTableType.COPY_ON_WRITE, new HoodieSourceSplitComparator()));
  }

  @Test
  public void testCommitBoundaryWatermarksRejectCdcReads() {
    conf.set(FlinkOptions.READ_AS_STREAMING, false);
    conf.set(FlinkOptions.CDC_ENABLED, true);
    assertThrows(IllegalArgumentException.class,
        () -> createHoodieSourceWithWatermarks(conf, HoodieTableType.COPY_ON_WRITE, new HoodieSourceSplitComparator()));
  }

  @ParameterizedTest
  @ValueSource(strings = {FlinkOptions.QUERY_TYPE_SNAPSHOT, FlinkOptions.QUERY_TYPE_INCREMENTAL})
  public void testCommitBoundaryWatermarksRejectSplitsWithLogFiles(String queryType) {
    conf.set(FlinkOptions.READ_AS_STREAMING, false);
    conf.set(FlinkOptions.QUERY_TYPE, queryType);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    assertThrows(IllegalArgumentException.class,
        () -> createHoodieSourceWithWatermarks(conf, HoodieTableType.MERGE_ON_READ, new HoodieSourceSplitComparator()));

    // The table type of the meta client decides: a DataStream caller can leave the table.type
    // option at its copy-on-write default for a merge-on-read table.
    conf.removeConfig(FlinkOptions.TABLE_TYPE);
    assertThrows(IllegalArgumentException.class,
        () -> createHoodieSourceWithWatermarks(conf, HoodieTableType.MERGE_ON_READ, new HoodieSourceSplitComparator()));
  }

  @Test
  public void testCommitBoundaryWatermarksRequireCommitOrder() {
    conf.set(FlinkOptions.READ_AS_STREAMING, false);
    SerializableComparator<HoodieSourceSplit> byPartition =
        (s1, s2) -> s1.getPartitionPath().compareTo(s2.getPartitionPath());
    assertThrows(IllegalArgumentException.class,
        () -> createHoodieSourceWithWatermarks(conf, HoodieTableType.COPY_ON_WRITE, byPartition));
  }

  @Test
  public void testCommitBoundaryWatermarksRejectWatermarkAlignment() {
    // Flink reads the alignment parameters from the strategy passed to fromSource only, so an
    // aligned strategy here would silently run unaligned.
    conf.set(FlinkOptions.READ_AS_STREAMING, false);
    WatermarkStrategy<RowData> aligned = WatermarkStrategy.<RowData>forMonotonousTimestamps()
        .withTimestampAssigner((row, ts) -> 0L)
        .withWatermarkAlignment("hudi", Duration.ofMinutes(1));
    assertThrows(IllegalArgumentException.class,
        () -> createHoodieSourceWithWatermarks(conf, HoodieTableType.COPY_ON_WRITE, new HoodieSourceSplitComparator(), aligned));
  }

  // Helper methods

  private HoodieSource<RowData> createHoodieSourceWithWatermarks(
      Configuration conf, HoodieTableType tableType, SerializableComparator<HoodieSourceSplit> comparator) {
    return createHoodieSourceWithWatermarks(conf, tableType, comparator,
        WatermarkStrategy.<RowData>forMonotonousTimestamps().withTimestampAssigner((row, ts) -> 0L));
  }

  private HoodieSource<RowData> createHoodieSourceWithWatermarks(
      Configuration conf,
      HoodieTableType tableType,
      SerializableComparator<HoodieSourceSplit> comparator,
      WatermarkStrategy<RowData> strategy) {
    HoodieScanContext scanContext = HoodieScanContext.builder()
        .conf(conf)
        .path(tablePath)
        .rowType(TestConfigurations.ROW_TYPE)
        .maxPendingSplits(1000)
        .cdcEnabled(conf.get(FlinkOptions.CDC_ENABLED))
        .isStreaming(conf.get(FlinkOptions.READ_AS_STREAMING))
        .build();
    HoodieTableMetaClient client = mock(HoodieTableMetaClient.class);
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(client.getTableType()).thenReturn(tableType);
    when(client.getTableConfig()).thenReturn(tableConfig);
    when(tableConfig.getTableName()).thenReturn("test_table");
    SerializableSupplier<SplitReaderFunction<RowData>> readerSupplier = () -> {
      throw new UnsupportedOperationException("not read in this test");
    };
    return new HoodieSource<>(scanContext, readerSupplier, comparator, client, new HoodieRecordEmitter<>(), strategy);
  }

  private HoodieSource<RowData> createHoodieSource(Configuration conf, HoodieTableMetaClient metaClient) {
    return createHoodieSourceWithPruner(conf, metaClient, null);
  }

  private HoodieSource<RowData> createHoodieSourceWithPruner(
      Configuration conf,
      HoodieTableMetaClient metaClient,
      PartitionPruners.PartitionPruner partitionPruner) {
    return createHoodieSourceWithPruner(conf, metaClient, partitionPruner, null);
  }

  private HoodieSource<RowData> createHoodieSourceWithPruner(
      Configuration conf,
      HoodieTableMetaClient metaClient,
      PartitionPruners.PartitionPruner partitionPruner,
      ColumnStatsProbe columnStatsProbe) {
    return createHoodieSourceWithPruner(conf, metaClient, partitionPruner, columnStatsProbe, null);
  }

  private HoodieSource<RowData> createHoodieSourceWithPruner(
      Configuration conf,
      HoodieTableMetaClient metaClient,
      PartitionPruners.PartitionPruner partitionPruner,
      ColumnStatsProbe columnStatsProbe,
      Function<String, Integer> partitionBucketIdFunc) {
    RowType rowType = TestConfigurations.ROW_TYPE;
    HoodieScanContext scanContext = HoodieScanContext.builder()
        .conf(conf)
        .path(tablePath)
        .rowType(rowType)
        .startInstant(conf.get(FlinkOptions.READ_START_COMMIT))
        .endInstant(conf.get(FlinkOptions.READ_END_COMMIT))
        .maxCompactionMemoryInBytes(conf.get(FlinkOptions.COMPACTION_MAX_MEMORY))
        .maxPendingSplits(1000)
        .skipCompaction(conf.get(FlinkOptions.READ_STREAMING_SKIP_COMPACT))
        .skipClustering(conf.get(FlinkOptions.READ_STREAMING_SKIP_CLUSTERING))
        .skipInsertOverwrite(conf.get(FlinkOptions.READ_STREAMING_SKIP_INSERT_OVERWRITE))
        .cdcEnabled(conf.get(FlinkOptions.CDC_ENABLED))
        .isStreaming(conf.get(FlinkOptions.READ_AS_STREAMING))
        .partitionPruner(partitionPruner)
        .columnStatsProbe(columnStatsProbe)
        .partitionBucketIdFunc(partitionBucketIdFunc)
        .build();
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(rowType);
    HadoopStorageConfiguration hadoopConf = new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf));
    InternalSchemaManager internalSchemaManager = InternalSchemaManager.get(hadoopConf, this.metaClient);

    return new HoodieSource<>(
        scanContext,
        () -> new HoodieSplitReaderFunction(
            conf,
            schema, // schema will be resolved from table
            schema, // required schema
            internalSchemaManager,
            conf.get(FlinkOptions.MERGE_TYPE),
            Collections.emptyList(),
            false),
        new HoodieSourceSplitComparator(),
        metaClient,
        new HoodieRecordEmitter<>());
  }
}
