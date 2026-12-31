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

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.keygen.NonpartitionedAvroKeyGenerator;
import org.apache.hudi.source.prune.ColumnStatsProbe;
import org.apache.hudi.source.prune.PartitionPruners;
import org.apache.hudi.source.stats.BaseRecordLevelIndex;
import org.apache.hudi.source.stats.FileStatsIndex;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionIdentifier;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.File;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.configuration.FlinkOptions.HIVE_STYLE_PARTITIONING;
import static org.apache.hudi.configuration.FlinkOptions.KEYGEN_CLASS_NAME;
import static org.apache.hudi.configuration.FlinkOptions.METADATA_ENABLED;
import static org.apache.hudi.configuration.FlinkOptions.PARTITION_DEFAULT_NAME;
import static org.apache.hudi.configuration.FlinkOptions.PARTITION_PATH_FIELD;
import static org.apache.hudi.configuration.FlinkOptions.READ_DATA_SKIPPING_ENABLED;
import static org.apache.hudi.configuration.FlinkOptions.TABLE_TYPE;
import static org.apache.hudi.utils.TestData.insertRow;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test cases for {@link FileIndex}.
 */
public class TestFileIndex {
  @TempDir
  File tempFile;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testFileListingUsingMetadata(boolean hiveStylePartitioning) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(METADATA_ENABLED, true);
    conf.set(HIVE_STYLE_PARTITIONING, hiveStylePartitioning);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).build();
    List<String> partitionKeys = Collections.singletonList("partition");
    List<Map<String, String>> partitions =
        fileIndex.getPartitions(partitionKeys, PARTITION_DEFAULT_NAME.defaultValue(),
            hiveStylePartitioning);
    assertTrue(partitions.stream().allMatch(m -> m.size() == 1));
    String partitionPaths = partitions.stream()
        .map(Map::values).flatMap(Collection::stream).sorted().collect(Collectors.joining(","));
    assertThat("should have 4 partitions", partitionPaths, is("par1,par2,par3,par4"));

    List<FileSlice> fileSlices = getFilteredFileSlices(metaClient, fileIndex);
    assertThat(fileSlices.size(), is(4));
    assertTrue(fileSlices.stream().allMatch(fileSlice -> fileSlice.getBaseFile().isPresent() && fileSlice.getLogFiles().count() == 0));
  }

  @Test
  void testFileListingUsingMetadataNonPartitionedTable() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(PARTITION_PATH_FIELD, "");
    conf.set(KEYGEN_CLASS_NAME, NonpartitionedAvroKeyGenerator.class.getName());
    conf.set(METADATA_ENABLED, true);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).build();
    List<String> partitionKeys = Collections.singletonList("");
    List<Map<String, String>> partitions =
        fileIndex.getPartitions(partitionKeys, PARTITION_DEFAULT_NAME.defaultValue(), false);
    assertThat(partitions.size(), is(0));

    List<FileSlice> fileSlices = getFilteredFileSlices(metaClient, fileIndex);

    assertThat(fileSlices.size(), is(1));
    assertTrue(fileSlices.get(0).getBaseFile().isPresent() && fileSlices.get(0).getLogFiles().count() == 0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testFileListingEmptyTable(boolean enableMetadata) {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(METADATA_ENABLED, enableMetadata);
    FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE).build();
    List<String> partitionKeys = Collections.singletonList("partition");
    List<Map<String, String>> partitions =
        fileIndex.getPartitions(partitionKeys, PARTITION_DEFAULT_NAME.defaultValue(), false);
    assertThat(partitions.size(), is(0));
  }

  @Test
  void testFilterFileSlicesWithoutColumnStatsProbe() {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE).build();
    FileSlice fileSlice = mock(FileSlice.class);
    List<FileSlice> fileSlices = Collections.singletonList(fileSlice);

    assertEquals(fileSlices, fileIndex.filterFileSlices(fileSlices));
    verify(fileSlice, never()).getAllFileNames();
  }

  @ParameterizedTest
  @CsvSource({"'', NONE", "'', BUCKET", "'', RECORD_INDEX", "files, NONE", "files, BUCKET", "files, RECORD_INDEX"})
  void testFilterFileSlicesWithoutColumnStatsIndex(String metadataPartitions, String priorPruning) throws Exception {
    Configuration conf = dataSkippingConf();
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    metaClient.getTableConfig().setValue(HoodieTableConfig.TABLE_METADATA_PARTITIONS, metadataPartitions);
    List<FileSlice> slices = baseOnlyLogOnlyAndMixedSlices().stream().map(Mockito::spy).collect(Collectors.toList());
    List<FileSlice> expected = priorPruning.equals("NONE") ? slices : slices.subList(1, 3);

    BaseRecordLevelIndex recordIndex = mock(BaseRecordLevelIndex.class);
    when(recordIndex.computeCandidateFileSlices(slices)).thenReturn(expected);
    try (MockedStatic<BaseRecordLevelIndex> recordIndexes = mockStatic(BaseRecordLevelIndex.class)) {
      recordIndexes.when(() -> BaseRecordLevelIndex.create(any(), any(), any(), any(), any()))
          .thenReturn(priorPruning.equals("RECORD_INDEX") ? Option.of(recordIndex) : Option.empty());
      try (FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
          .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).columnStatsProbe(mock(ColumnStatsProbe.class))
          .partitionBucketIdFunc(priorPruning.equals("BUCKET") ? partition -> 1 : null).build()) {
        assertEquals(expected, fileIndex.filterFileSlices(slices));
      }
    }
    for (FileSlice slice : slices) {
      verify(slice, never()).getAllFileNames();
      verify(slice, times(priorPruning.equals("BUCKET") ? 1 : 0)).getPartitionPath();
    }
  }

  @Test
  void testFilterFileSlicesWithColumnStatsIndex() throws Exception {
    Configuration conf = dataSkippingConf();
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    List<FileSlice> slices = baseOnlyLogOnlyAndMixedSlices();
    List<String> allFiles = slices.stream().flatMap(slice -> slice.getAllFileNames().stream()).collect(Collectors.toList());
    String logOfLogOnlySlice = slices.get(1).getLatestLogFile().get().getFileName();
    String logOfMixedSlice = slices.get(2).getLatestLogFile().get().getFileName();

    try (MockedConstruction<FileStatsIndex> ignored = mockConstruction(FileStatsIndex.class, (index, context) -> {
      when(index.isIndexAvailable()).thenReturn(true);
      when(index.computeCandidateFiles(any(), eq(allFiles), anyList())).thenReturn(new HashSet<>(Arrays.asList(logOfMixedSlice, logOfLogOnlySlice)));
    }); FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).columnStatsProbe(mock(ColumnStatsProbe.class)).build()) {
      // One candidate file is enough to keep a slice.
      assertEquals(slices.subList(1, 3), fileIndex.filterFileSlices(slices));
    }
  }

  @Test
  void testFilterFileSlicesWithColumnStatsLookupError() throws Exception {
    Configuration conf = dataSkippingConf();
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    metaClient.getTableConfig().setValue(HoodieTableConfig.TABLE_METADATA_PARTITIONS, "files,column_stats");
    ColumnStatsProbe probe = mock(ColumnStatsProbe.class);
    when(probe.getReferencedCols()).thenThrow(new IllegalStateException("expected lookup failure"));
    List<FileSlice> slices = baseOnlyLogOnlyAndMixedSlices();

    try (FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).columnStatsProbe(probe).build()) {
      assertEquals(slices, fileIndex.filterFileSlices(slices));
      verify(probe).getReferencedCols();
    }
  }

  private Configuration dataSkippingConf() {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(METADATA_ENABLED, true);
    conf.set(READ_DATA_SKIPPING_ENABLED, true);
    return conf;
  }

  /**
   * Returns a base-only slice of bucket 0, then a log-only and a mixed slice of bucket 1.
   */
  private static List<FileSlice> baseOnlyLogOnlyAndMixedSlices() {
    return Arrays.asList(
        new FileSlice(new HoodieFileGroupId("par1", "00000000-a"), "001",
            new HoodieBaseFile("/par1/00000000-a_1-0-1_001.parquet"), Collections.emptyList()),
        new FileSlice(new HoodieFileGroupId("par2", "00000001-b"), "001",
            null, Collections.singletonList(new HoodieLogFile("/par2/.00000001-b_001.log.1_1-0-1"))),
        new FileSlice(new HoodieFileGroupId("par1", "00000001-c"), "001",
            new HoodieBaseFile("/par1/00000001-c_1-0-1_001.parquet"),
            Collections.singletonList(new HoodieLogFile("/par1/.00000001-c_001.log.1_1-0-1"))));
  }

  @Test
  void testColumnStatsPruningForPartialUpdates() {
    String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(METADATA_ENABLED, true);
    conf.set(READ_DATA_SKIPPING_ENABLED, true);
    ColumnStatsProbe probe = mock(ColumnStatsProbe.class);
    FileSlice withLogs = mock(FileSlice.class);
    when(withLogs.hasLogFiles()).thenReturn(true);
    when(withLogs.getPartitionPath()).thenReturn("par2");
    when(withLogs.getAllFileNames()).thenReturn(Collections.singletonList("delta.log"));
    FileSlice baseOnly = mock(FileSlice.class);
    when(baseOnly.getPartitionPath()).thenReturn("par1");
    when(baseOnly.getAllFileNames()).thenReturn(Collections.singletonList("base.parquet"));

    try (MockedConstruction<FileStatsIndex> indexes = mockConstruction(FileStatsIndex.class);
         FileIndex fileIndex = FileIndex.builder().path(new StoragePath(path)).conf(conf)
             .rowType(TestConfigurations.ROW_TYPE).columnStatsProbe(probe).build()) {
      FileStatsIndex stats = indexes.constructed().get(0);
      when(stats.canPruneSlicesWithLogs()).thenReturn(false);
      List<FileSlice> logsOnly = Collections.singletonList(withLogs);
      List<FileSlice> mixed = Arrays.asList(baseOnly, withLogs);

      // Even when column stats rule out every file, the slice with logs can match after merging.
      when(stats.computeCandidateFiles(any(), anyList(), anyList())).thenReturn(Collections.emptySet());
      assertEquals(logsOnly, fileIndex.filterFileSlices(logsOnly));
      assertEquals(logsOnly, fileIndex.filterFileSlices(mixed));

      when(stats.computeCandidateFiles(any(), anyList(), anyList())).thenReturn(Collections.singleton("base.parquet"));
      assertEquals(mixed, fileIndex.filterFileSlices(mixed));
      when(stats.computeCandidateFiles(any(), anyList(), anyList())).thenReturn(null);
      assertEquals(mixed, fileIndex.filterFileSlices(mixed));
    }
  }

  @Test
  void testBucketPruningResolvesOncePerPartitionPerInvocation() {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    Map<String, Integer> resolutions = new HashMap<>();
    AtomicInteger hash = new AtomicInteger(7);
    try (FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE)
        .partitionBucketIdFunc(partition -> {
          resolutions.merge(partition, 1, Integer::sum);
          int bucketCount = partition.equals("par1") ? 4 : 3;
          return hash.get() % bucketCount;
        }).build()) {
      FileSlice p1Bucket3 = new FileSlice("par1", "001", "prefix-00000003-a");
      FileSlice p1Bucket2 = new FileSlice("par1", "001", "00000002-a");
      FileSlice p2Bucket1 = new FileSlice("par2", "001", "00000001-a");
      FileSlice p2Bucket0 = new FileSlice("par2", "001", "00000000-a");
      FileSlice p1Bucket3Second = new FileSlice("par1", "001", "00000003-b");
      List<FileSlice> slices = Arrays.asList(p1Bucket3, p2Bucket1, p1Bucket2, p2Bucket0, p1Bucket3Second);

      List<FileSlice> firstResult = fileIndex.filterFileSlices(slices);
      Map<String, Integer> firstResolutions = new HashMap<>(resolutions);
      hash.set(6);
      List<FileSlice> secondResult = fileIndex.filterFileSlices(slices);

      assertEquals(Arrays.asList(p1Bucket3, p2Bucket1, p1Bucket3Second), firstResult);
      assertEquals(Arrays.asList(p1Bucket2, p2Bucket0), secondResult);
      assertEquals(Map.of("par1", 1, "par2", 1), firstResolutions);
      assertEquals(Map.of("par1", 2, "par2", 2), resolutions);
    }
  }

  @Test
  void testBucketPruningUnpartitionedAndEmptyInput() {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    AtomicInteger resolutions = new AtomicInteger();
    try (FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
        .rowType(TestConfigurations.ROW_TYPE)
        .partitionBucketIdFunc(partition -> {
          assertEquals("", partition);
          resolutions.incrementAndGet();
          return 0;
        }).build()) {
      FileSlice bucket0 = new FileSlice("", "001", "00000000-a");
      FileSlice bucket1 = new FileSlice("", "001", "00000001-a");
      assertEquals(Collections.emptyList(), fileIndex.filterFileSlices(Collections.emptyList()));
      assertEquals(0, resolutions.get());
      assertEquals(Collections.emptyList(), fileIndex.filterFileSlices(Collections.singletonList(bucket1)));
      assertEquals(1, resolutions.get());
      assertEquals(Collections.singletonList(bucket0), fileIndex.filterFileSlices(Arrays.asList(bucket0, bucket1)));
      assertEquals(2, resolutions.get());
    }
  }

  @ParameterizedTest
  @CsvSource({
      "true, uuid, 2",
      // the filter column has no stats
      "true, age, 4",
      // the column stats index does not exist
      "false, uuid, 4"})
  void testFileListingWithDataSkipping(boolean columnStatsEnabled, String indexedColumn, int expectedSlices) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath(), TestConfigurations.ROW_DATA_TYPE_BIGINT);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), String.valueOf(columnStatsEnabled));
    conf.setString(HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key(), indexedColumn);

    writeBigintDataset(conf);

    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    FileIndex fileIndex =
        FileIndex.builder()
            .path(new StoragePath(tempFile.getAbsolutePath()))
            .conf(conf)
            .rowType(TestConfigurations.ROW_TYPE_BIGINT)
            .metaClient(metaClient)
            .columnStatsProbe(ColumnStatsProbe.newInstance(Collections.singletonList(CallExpression.permanent(
                FunctionIdentifier.of("greaterThan"),
                BuiltInFunctionDefinitions.GREATER_THAN,
                Arrays.asList(
                    new FieldReferenceExpression("uuid", DataTypes.BIGINT(), 0, 0),
                    new ValueLiteralExpression((byte) 5, DataTypes.TINYINT().notNull())),
                DataTypes.BOOLEAN()
            ))))
            .partitionPruner(null)
            .build();

    List<FileSlice> fileSlices = getFilteredFileSlices(metaClient, fileIndex);
    assertThat(fileSlices.size(), is(expectedSlices));
  }

  @ParameterizedTest
  @MethodSource("columnStatsPartitionScopes")
  void testColumnStatsPartitionScope(List<String> allPartitions, List<String> selectedPartitions,
                                    List<String> filePartitions, List<String> expectedScope) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(METADATA_ENABLED, true);
    conf.set(READ_DATA_SKIPPING_ENABLED, true);
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    ColumnStatsProbe probe = mock(ColumnStatsProbe.class);

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class);
         MockedConstruction<FileStatsIndex> statsIndexes = mockConstruction(FileStatsIndex.class, (index, context) -> {
           when(index.isIndexAvailable()).thenReturn(true);
           when(index.computeCandidateFiles(any(), anyList(), anyList())).thenReturn(null);
         })) {
      fsUtils.when(() -> FSUtils.getAllPartitionPaths(any(), eq(metaClient), any(HoodieMetadataConfig.class))).thenReturn(allPartitions);
      try (FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
          .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).columnStatsProbe(probe)
          .partitionPruner(partitions -> new HashSet<>(selectedPartitions)).build()) {
        assertEquals(new HashSet<>(selectedPartitions), new HashSet<>(fileIndex.getOrBuildPartitionPaths()));
        List<FileSlice> slices = filePartitions.stream().map(partition -> new FileSlice(partition, "001", "file1")).collect(Collectors.toList());
        assertEquals(slices, fileIndex.filterFileSlices(slices));
        verify(statsIndexes.constructed().get(0)).computeCandidateFiles(eq(probe), anyList(), eq(expectedScope));
        // Choosing prefixes must reuse the partition listing, not request another one.
        fsUtils.verify(() -> FSUtils.getAllPartitionPaths(any(), eq(metaClient), any(HoodieMetadataConfig.class)), times(1));
      }
    }
  }

  private static Stream<Arguments> columnStatsPartitionScopes() {
    List<String> allPartitions = Arrays.asList("par1", "par2");
    List<String> onePartition = Collections.singletonList("par1");
    List<String> nonPartitioned = Collections.singletonList("");
    return Stream.of(
        // A partition pruner that retains every partition must still use column-only prefixes.
        Arguments.of(allPartitions, allPartitions, Arrays.asList("par1", "par1", "par2"), Collections.emptyList()),
        Arguments.of(allPartitions, onePartition, onePartition, onePartition),
        // Incremental reads may contain files from fewer partitions than the partition listing.
        Arguments.of(allPartitions, allPartitions, onePartition, onePartition),
        Arguments.of(nonPartitioned, nonPartitioned, nonPartitioned, Collections.emptyList()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testColumnStatsPartitionScopeAfterBucketPruning(boolean removesPartition) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(METADATA_ENABLED, true);
    conf.set(READ_DATA_SKIPPING_ENABLED, true);
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    ColumnStatsProbe probe = mock(ColumnStatsProbe.class);

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class);
         MockedConstruction<FileStatsIndex> statsIndexes = mockConstruction(FileStatsIndex.class, (index, context) -> {
           when(index.isIndexAvailable()).thenReturn(true);
           when(index.computeCandidateFiles(any(), anyList(), anyList())).thenReturn(null);
         })) {
      fsUtils.when(() -> FSUtils.getAllPartitionPaths(any(), eq(metaClient), any(HoodieMetadataConfig.class)))
          .thenReturn(Arrays.asList("par1", "par2"));
      try (FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
          .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).columnStatsProbe(probe)
          .partitionBucketIdFunc(partition -> removesPartition && partition.equals("par2") ? 2 : 0).build()) {
        fileIndex.getOrBuildPartitionPaths();
        List<FileSlice> slices = Arrays.asList(
            new FileSlice("par1", "001", "00000000-file1"), new FileSlice("par1", "001", "00000001-file2"),
            new FileSlice("par2", "001", "00000000-file3"), new FileSlice("par2", "001", "00000001-file4"));
        assertEquals(removesPartition ? 1 : 2, fileIndex.filterFileSlices(slices).size());
        verify(statsIndexes.constructed().get(0)).computeCandidateFiles(eq(probe), anyList(),
            eq(removesPartition ? Collections.singletonList("par1") : Collections.emptyList()));
      }
    }
  }

  @Test
  void testColumnStatsPartitionScopeAfterReset() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(METADATA_ENABLED, true);
    conf.set(READ_DATA_SKIPPING_ENABLED, true);
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    ColumnStatsProbe probe = mock(ColumnStatsProbe.class);
    List<String> onePartition = Collections.singletonList("par1");
    List<FileSlice> slices = Collections.singletonList(new FileSlice("par1", "001", "file1"));

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class);
         MockedConstruction<FileStatsIndex> statsIndexes = mockConstruction(FileStatsIndex.class, (index, context) -> {
           when(index.isIndexAvailable()).thenReturn(true);
           when(index.computeCandidateFiles(any(), anyList(), anyList())).thenReturn(null);
         })) {
      fsUtils.when(() -> FSUtils.getAllPartitionPaths(any(), eq(metaClient), any(HoodieMetadataConfig.class)))
          .thenReturn(onePartition, Arrays.asList("par1", "par2"));
      try (FileIndex fileIndex = FileIndex.builder().path(new StoragePath(tempFile.getAbsolutePath())).conf(conf)
          .rowType(TestConfigurations.ROW_TYPE).metaClient(metaClient).columnStatsProbe(probe).build()) {
        fileIndex.getOrBuildPartitionPaths();
        fileIndex.filterFileSlices(slices);
        verify(statsIndexes.constructed().get(0)).computeCandidateFiles(eq(probe), anyList(), eq(Collections.emptyList()));

        fileIndex.reset();
        // Until the next listing, do not assume the cached partition count is still valid.
        fileIndex.filterFileSlices(slices);
        fileIndex.getOrBuildPartitionPaths();
        fileIndex.filterFileSlices(slices);
        verify(statsIndexes.constructed().get(0), times(2)).computeCandidateFiles(eq(probe), anyList(), eq(onePartition));
        fsUtils.verify(() -> FSUtils.getAllPartitionPaths(any(), eq(metaClient), any(HoodieMetadataConfig.class)), times(2));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableType.class)
  void testFileListingWithPartitionStatsPruning(HoodieTableType tableType) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(READ_DATA_SKIPPING_ENABLED, true);
    conf.set(METADATA_ENABLED, true);
    conf.set(TABLE_TYPE, tableType.name());
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      // enable CSI for MOR table to collect col stats for delta write stats,
      // which will be used to construct partition stats then.
      conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    }

    TestData.writeData(TestData.DATA_SET_INSERT, conf);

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

    FileIndex fileIndex =
        FileIndex.builder()
            .path(new StoragePath(tempFile.getAbsolutePath()))
            .conf(conf)
            .rowType(TestConfigurations.ROW_TYPE)
            .metaClient(StreamerUtil.createMetaClient(conf))
            .partitionPruner(PartitionPruners.builder().rowType(TestConfigurations.ROW_TYPE).basePath(tempFile.getAbsolutePath()).conf(conf).columnStatsProbe(columnStatsProbe).build())
            .build();

    List<String> p = fileIndex.getOrBuildPartitionPaths();
    assertEquals(Arrays.asList("par3"), p);
  }

  @Test
  void testRecordLevelIndexRespectsDataSkipping() throws Exception {
    DataType dataType = TestConfigurations.ROW_DATA_TYPE_WITH_ATOMIC_TYPES;
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath(), dataType);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "f_str");
    conf.setString(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");
    TestData.writeData(TestData.DATA_SET_WITH_ATOMIC_TYPES, conf);

    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    CallExpression filter = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_str", DataTypes.STRING(), 0, 0),
            new ValueLiteralExpression("str1", DataTypes.STRING().notNull())),
        DataTypes.BOOLEAN());
    ColumnStatsProbe probe = ColumnStatsProbe.newInstance(Collections.singletonList(filter));

    for (boolean dataSkipping : new boolean[] {true, false}) {
      conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, dataSkipping);
      try (FileIndex fileIndex = FileIndex.builder()
          .path(new StoragePath(tempFile.getAbsolutePath()))
          .conf(conf)
          .rowType((RowType) dataType.getLogicalType())
          .metaClient(metaClient)
          .columnStatsProbe(probe)
          .build()) {
        assertThat(getFilteredFileSlices(metaClient, fileIndex).size(), is(dataSkipping ? 1 : 3));
      }
    }

    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    try (MockedStatic<BaseRecordLevelIndex> recordIndex = mockStatic(BaseRecordLevelIndex.class, CALLS_REAL_METHODS);
         FileIndex fileIndex = FileIndex.builder()
             .path(new StoragePath(tempFile.getAbsolutePath()))
             .conf(conf)
             .rowType((RowType) dataType.getLogicalType())
             .metaClient(metaClient)
             .columnStatsProbe(probe)
             .build()) {
      recordIndex.verify(() -> BaseRecordLevelIndex.create(
          eq(tempFile.getAbsolutePath()), eq(conf), eq(metaClient), eq(Collections.emptyList()), eq((RowType) dataType.getLogicalType())));
      assertThat(getFilteredFileSlices(metaClient, fileIndex).size(), is(3));
    }
  }

  @ParameterizedTest
  @MethodSource("filtersAndResults")
  void testFileListingWithRecordLevelIndex(String recordFields, ColumnStatsProbe probe, int maxKeyCnt, int expectedCnt) throws Exception {
    DataType dataType = TestConfigurations.ROW_DATA_TYPE_WITH_ATOMIC_TYPES;
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath(), dataType);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.set(FlinkOptions.RECORD_KEY_FIELD, recordFields);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_RLI_KEYS_MAX_NUM, maxKeyCnt);
    // Enable record level index specifically for this test
    conf.setString(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");

    // Write test data
    TestData.writeData(TestData.DATA_SET_WITH_ATOMIC_TYPES, conf);

    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    // Create a filter on the record key 'uuid' with EQUALS operator to trigger record-level index
    FileIndex fileIndex =
        FileIndex.builder()
            .path(new StoragePath(tempFile.getAbsolutePath()))
            .conf(conf)
            .rowType((RowType) dataType.getLogicalType())
            .metaClient(metaClient)
            .columnStatsProbe(probe)
            .build();

    // Get filtered file slices - this should use record-level index data skipping
    List<FileSlice> fileSlices = getFilteredFileSlices(metaClient, fileIndex);
    assertThat(fileSlices.size(), is(expectedCnt));
  }

  @ParameterizedTest
  @MethodSource("filtersAndResults")
  void testFileListingWithPartitionedRecordLevelIndex(String recordFields, ColumnStatsProbe probe, int maxKeyCnt, int expectedCnt) throws Exception {
    DataType dataType = TestConfigurations.ROW_DATA_TYPE_WITH_ATOMIC_TYPES;
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath(), dataType);
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.set(FlinkOptions.RECORD_KEY_FIELD, recordFields);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_RLI_KEYS_MAX_NUM, maxKeyCnt);
    // Enable partitioned record level index specifically for this test
    conf.setString(HoodieMetadataConfig.RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");

    // Write test data
    TestData.writeData(TestData.DATA_SET_WITH_ATOMIC_TYPES, conf);

    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    // Create a filter on the record key 'uuid' with EQUALS operator to trigger record-level index
    FileIndex fileIndex =
        FileIndex.builder()
            .path(new StoragePath(tempFile.getAbsolutePath()))
            .conf(conf)
            .rowType((RowType) dataType.getLogicalType())
            .metaClient(metaClient)
            .columnStatsProbe(probe)
            .build();

    // Get filtered file slices - this should use partitioned record-level index data skipping
    List<FileSlice> fileSlices = getFilteredFileSlices(metaClient, fileIndex);
    assertThat(fileSlices.size(), is(expectedCnt));
  }

  @Test
  void testFileListingWithPartitionedRecordLevelIndexExceedingMaxPartitions() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_COPY_ON_WRITE);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "uuid");
    conf.setString(HoodieMetadataConfig.RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");

    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    // record predicate `f_str` = 'str1' would normally prune to a single file slice
    CallExpression equalExpr = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("uuid", DataTypes.STRING(), 0, 0),
            new ValueLiteralExpression("id1", DataTypes.STRING().notNull())
        ),
        DataTypes.BOOLEAN());
    ColumnStatsProbe probe = ColumnStatsProbe.newInstance(Collections.singletonList(equalExpr));
    FileIndex fileIndex =
        FileIndex.builder()
            .path(new StoragePath(tempFile.getAbsolutePath()))
            .conf(conf)
            .rowType(TestConfigurations.ROW_TYPE)
            .metaClient(metaClient)
            .columnStatsProbe(probe)
            .build();

    // the number of candidate partitions (4) exceeds the configured threshold (3),
    // so partitioned record level index pruning is skipped and all file slices are returned
    List<FileSlice> fileSlices = getFilteredFileSlices(metaClient, fileIndex);
    assertThat(fileSlices.size(), is(4));
  }

  private static Stream<Arguments> filtersAndResults() {
    CallExpression equalTinyInt = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_tinyint", DataTypes.TINYINT(), 0, 0),
            new ValueLiteralExpression((byte) 1, DataTypes.TINYINT().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression equalSmallInt = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_smallint", DataTypes.SMALLINT(), 0, 0),
            new ValueLiteralExpression((short) 11, DataTypes.SMALLINT().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression equalInt = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_int", DataTypes.INT(), 0, 0),
            new ValueLiteralExpression(111, DataTypes.INT().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression equalBigInt = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_bigint", DataTypes.BIGINT(), 0, 0),
            new ValueLiteralExpression(1111L, DataTypes.BIGINT().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression equalFloat = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_float", DataTypes.FLOAT(), 0, 0),
            new ValueLiteralExpression(10.11f, DataTypes.FLOAT().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression equalDouble = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_double", DataTypes.DOUBLE(), 0, 0),
            new ValueLiteralExpression(11.111, DataTypes.DOUBLE().notNull())
        ),
        DataTypes.BOOLEAN());

    CallExpression equalExpr = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_str", DataTypes.STRING(), 0, 0),
            new ValueLiteralExpression("str1", DataTypes.STRING().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression inExpr = CallExpression.permanent(
        BuiltInFunctionDefinitions.IN,
        Arrays.asList(
            new FieldReferenceExpression("f_str", DataTypes.STRING(), 0, 0),
            new ValueLiteralExpression("str2", DataTypes.STRING().notNull()),
            new ValueLiteralExpression("str3", DataTypes.STRING().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression orExpression = CallExpression.permanent(BuiltInFunctionDefinitions.OR, Arrays.asList(inExpr, equalExpr), DataTypes.BOOLEAN());

    CallExpression equalExpr1 = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_int", DataTypes.INT(), 0, 0),
            new ValueLiteralExpression(111, DataTypes.INT().notNull())
        ),
        DataTypes.BOOLEAN());
    CallExpression inExpr1 = CallExpression.permanent(
        BuiltInFunctionDefinitions.IN,
        Arrays.asList(
            new FieldReferenceExpression("f_int", DataTypes.INT(), 0, 0),
            new ValueLiteralExpression(333, DataTypes.INT().notNull()),
            new ValueLiteralExpression(222, DataTypes.INT().notNull())
        ),
        DataTypes.BOOLEAN());

    // record predicate with IN, number of filtered file slices is 1.
    ColumnStatsProbe probe1 = ColumnStatsProbe.newInstance(Collections.singletonList(equalExpr));
    // record predicate with EQUALS, number of filtered file slices is 2.
    ColumnStatsProbe probe2 = ColumnStatsProbe.newInstance(Collections.singletonList(inExpr));
    // record predicate with OR, number of filtered file slices is 3.
    ColumnStatsProbe probe3 = ColumnStatsProbe.newInstance(Collections.singletonList(orExpression));

    // predicate for two record keys
    // id = id3 and name in ('Bob', 'Han'), number of filtered file slices is 0.
    ColumnStatsProbe probe4 = ColumnStatsProbe.newInstance(Arrays.asList(equalExpr, inExpr1));
    // id = id3 and name = 'Julian', number of filtered file slices is 1.
    ColumnStatsProbe probe5 = ColumnStatsProbe.newInstance(Arrays.asList(equalExpr, equalExpr1));
    // id in (id1, id7) and name in ('Bob', 'Danny'), number of filtered file slices is 2.
    ColumnStatsProbe probe6 = ColumnStatsProbe.newInstance(Arrays.asList(inExpr, inExpr1));

    ColumnStatsProbe probeTinyInt = ColumnStatsProbe.newInstance(Collections.singletonList(equalTinyInt));
    ColumnStatsProbe probeSmallInt = ColumnStatsProbe.newInstance(Collections.singletonList(equalSmallInt));
    ColumnStatsProbe probeInt = ColumnStatsProbe.newInstance(Collections.singletonList(equalInt));
    ColumnStatsProbe probeBigInt = ColumnStatsProbe.newInstance(Collections.singletonList(equalBigInt));
    ColumnStatsProbe probeFloat = ColumnStatsProbe.newInstance(Collections.singletonList(equalFloat));
    ColumnStatsProbe probeDouble = ColumnStatsProbe.newInstance(Collections.singletonList(equalDouble));

    // TIMESTAMP data type tests - using the special data type config with f_timestamp as record key
    CallExpression equalExprTimestamp = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_timestamp", DataTypes.TIMESTAMP(3), 0, 0),
            new ValueLiteralExpression(LocalDateTime.ofInstant(Instant.ofEpochMilli(1), ZoneId.of("UTC")), DataTypes.TIMESTAMP(3).notNull())
        ),
        DataTypes.BOOLEAN());
    ColumnStatsProbe probeTimestamp = ColumnStatsProbe.newInstance(Collections.singletonList(equalExprTimestamp));

    // TIME data type tests - using the TIME config with appropriate record key
    CallExpression equalExprTime = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_time", DataTypes.TIME(), 0, 0),
            new ValueLiteralExpression(LocalTime.ofSecondOfDay(1), DataTypes.TIME().notNull())
        ),
        DataTypes.BOOLEAN());
    ColumnStatsProbe probeTime = ColumnStatsProbe.newInstance(Collections.singletonList(equalExprTime));

    // DATE data type tests - using the date config with appropriate record key
    CallExpression equalExprDate = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_date", DataTypes.DATE(), 0, 0),
            new ValueLiteralExpression(LocalDate.ofEpochDay(1), DataTypes.DATE().notNull())
        ),
        DataTypes.BOOLEAN());
    ColumnStatsProbe probeDate = ColumnStatsProbe.newInstance(Collections.singletonList(equalExprDate));

    // DECIMAL data type tests - using decimal ordering config
    CallExpression equalExprDecimal = CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(
            new FieldReferenceExpression("f_decimal", DataTypes.DECIMAL(38, 18), 2, 2),
            new ValueLiteralExpression(new BigDecimal("1.11"), DataTypes.DECIMAL(38, 18).notNull())
        ),
        DataTypes.BOOLEAN());
    ColumnStatsProbe probeDecimal = ColumnStatsProbe.newInstance(Collections.singletonList(equalExprDecimal));

    Object[][] data = new Object[][] {
        {"f_str", probe1, 8, 1},
        {"f_str", probe2, 8, 2},
        {"f_str", probe3, 8, 3},
        {"f_str,f_int", probe4, 8, 0},
        {"f_str,f_int", probe5, 8, 1},
        {"f_str,f_int", probe6, 8, 2},
        // the number of hoodie keys inferred from query predicate is 2, which exceed the configured max
        // number of hoodie keys for record index, thus fallback to not using record index.
        {"f_str,f_int", probe2, 1, 3},
        // key type is TINYINT
        {"f_tinyint", probeTinyInt, 8, 1},
        // key type is SMALLINT
        {"f_smallint", probeSmallInt, 8, 1},
        // key type is INT
        {"f_int", probeInt, 8, 1},
        // key type is BIGINT
        {"f_bigint", probeBigInt, 8, 1},
        // key type is FLOAT
        {"f_float", probeFloat, 8, 1},
        // key type is DOUBLE
        {"f_double", probeDouble, 8, 1},
        // key type is TIMESTAMP
        {"f_timestamp", probeTimestamp, 8, 1},
        // key type is TIME
        {"f_time", probeTime, 8, 1},
        // key type is DATE
        {"f_date", probeDate, 8, 1},
        // key type is DECIMAL
        {"f_decimal", probeDecimal, 8, 1},
    };
    return Stream.of(data).map(Arguments::of);
  }

  private List<FileSlice> getFilteredFileSlices(HoodieTableMetaClient metaClient, FileIndex fileIndex) {
    List<String> relPartitionPaths = fileIndex.getOrBuildPartitionPaths();
    List<StoragePathInfo> pathInfoList = fileIndex.getFilesInPartitions();
    HoodieTimeline timeline = metaClient.getCommitsAndCompactionTimeline();
    List<FileSlice> allFileSlices;
    try (HoodieTableFileSystemView fsView = new HoodieTableFileSystemView(metaClient, timeline, pathInfoList)) {
      if (timeline.lastInstant().isPresent()) {
        allFileSlices = relPartitionPaths.stream()
            .flatMap(par -> fsView.getLatestMergedFileSlicesBeforeOrOn(par, timeline.lastInstant().get().requestedTime())).collect(Collectors.toList());
      } else {
        return Collections.emptyList();
      }
    }
    return fileIndex.filterFileSlices(allFileSlices);
  }

  private void writeBigintDataset(Configuration conf) throws Exception {
    List<RowData> dataset = Arrays.asList(
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 1L, StringData.fromString("Danny"), 23,
            TimestampData.fromEpochMillis(1), StringData.fromString("par1")),
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 2L, StringData.fromString("Stephen"), 33,
            TimestampData.fromEpochMillis(2), StringData.fromString("par1")),
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 3L, StringData.fromString("Julian"), 53,
            TimestampData.fromEpochMillis(3), StringData.fromString("par2")),
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 4L, StringData.fromString("Fabian"), 31,
            TimestampData.fromEpochMillis(4), StringData.fromString("par2")),
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 5L, StringData.fromString("Sophia"), 18,
            TimestampData.fromEpochMillis(5), StringData.fromString("par3")),
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 6L, StringData.fromString("Emma"), 20,
            TimestampData.fromEpochMillis(6), StringData.fromString("par3")),
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 7L, StringData.fromString("Bob"), 44,
            TimestampData.fromEpochMillis(7), StringData.fromString("par4")),
        insertRow(TestConfigurations.ROW_TYPE_BIGINT, 8L, StringData.fromString("Han"), 56,
            TimestampData.fromEpochMillis(8), StringData.fromString("par4"))
    );

    TestData.writeData(dataset, conf);
  }
}
