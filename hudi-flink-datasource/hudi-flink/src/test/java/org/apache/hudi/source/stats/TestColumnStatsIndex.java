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

package org.apache.hudi.source.stats;

import org.apache.hudi.client.model.PartialUpdateFlinkRecordMerger;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.AWSDmsAvroPayload;
import org.apache.hudi.common.model.EventTimeAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.OverwriteNonDefaultsWithLatestAvroPayload;
import org.apache.hudi.common.model.OverwriteWithLatestAvroPayload;
import org.apache.hudi.common.model.PartialUpdateAvroPayload;
import org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.keygen.NonpartitionedAvroKeyGenerator;
import org.apache.hudi.source.prune.ColumnStatsProbe;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Test cases for {@link ColumnStatsIndex}.
 */
public class TestColumnStatsIndex {
  @TempDir
  File tempFile;

  @ParameterizedTest
  @MethodSource("mergeModes")
  void testLogSlicePruningByMergeMode(HoodieTableType tableType, int version, Class<?> payload,
                                     boolean canPruneLogs, boolean canPruneLogsWithPartialReader) {
    HoodieTableConfig tableConfig = new HoodieTableConfig();
    tableConfig.setAll(HoodieTableMetaClient.newTableBuilder().setTableName("t").setTableType(tableType)
        .setTableVersion(version).setOrderingFields("ts").setPayloadClassName(payload.getName()).build());
    tableConfig.setValue(HoodieTableConfig.TABLE_METADATA_PARTITIONS, "files,column_stats,partition_stats");
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    when(metaClient.getTableConfig()).thenReturn(tableConfig);

    String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    try (FileStatsIndex files = new FileStatsIndex(path, TestConfigurations.ROW_TYPE, conf, metaClient);
         PartitionStatsIndex partitions = new PartitionStatsIndex(path, TestConfigurations.ROW_TYPE, conf, metaClient)) {
      assertTrue(files.isIndexAvailable());
      assertTrue(partitions.isIndexAvailable());
      assertEquals(canPruneLogs, files.canPruneSlicesWithLogs());

      conf.set(FlinkOptions.RECORD_MERGER_IMPLS, PartialUpdateFlinkRecordMerger.class.getName());
      assertEquals(canPruneLogsWithPartialReader, files.canPruneSlicesWithLogs());
    }
  }

  private static Stream<Arguments> mergeModes() {
    return Stream.of(
        Arguments.of(HoodieTableType.MERGE_ON_READ, 6, EventTimeAvroPayload.class, true, true),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 6, PartialUpdateAvroPayload.class, false, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 6, AWSDmsAvroPayload.class, true, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 8, EventTimeAvroPayload.class, true, true),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 8, PartialUpdateAvroPayload.class, false, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 8, OverwriteNonDefaultsWithLatestAvroPayload.class, false, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 8, AWSDmsAvroPayload.class, true, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 8, PostgresDebeziumAvroPayload.class, true, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 9, PostgresDebeziumAvroPayload.class, false, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 10, PartialUpdateAvroPayload.class, false, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, 10, OverwriteWithLatestAvroPayload.class, true, true),
        Arguments.of(HoodieTableType.COPY_ON_WRITE, 10, PartialUpdateAvroPayload.class, true, true));
  }

  @Test
  void testEmptyPartitionCandidatesSkipMetadata() {
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    try (PartitionStatsIndex index = new PartitionStatsIndex(tempFile.getAbsolutePath(), TestConfigurations.ROW_TYPE, new Configuration(), metaClient)) {
      assertEquals(Collections.emptySet(), index.computeCandidatePartitions(mock(ColumnStatsProbe.class), Collections.emptyList()));
      verifyNoInteractions(metaClient);
    }
  }

  @Test
  void testPartitionStatsPrefixLookupThreshold() throws Exception {
    String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), "true");
    List<RowData> rows = IntStream.rangeClosed(1, 12).mapToObj(i -> TestData.insertRow(
        StringData.fromString("id" + i), StringData.fromString("name"), i,
        TimestampData.fromEpochMillis(i), StringData.fromString("par" + i))).collect(Collectors.toList());
    TestData.writeData(rows, conf);

    ColumnStatsProbe probe = ColumnStatsProbe.newInstance(Collections.singletonList(CallExpression.permanent(
        BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(new FieldReferenceExpression("age", DataTypes.INT(), 0, 2), new ValueLiteralExpression(5)), DataTypes.BOOLEAN())));
    List<String> partitions = rows.stream().map(row -> row.getString(4).toString()).collect(Collectors.toList());
    List<Integer> statsRowCounts = new ArrayList<>();
    try (PartitionStatsIndex index = new PartitionStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf)) {
      @Override
      public List<RowData> readColumnStatsIndexByColumns(String[] columns, List<String> scope) {
        List<RowData> stats = super.readColumnStatsIndexByColumns(columns, scope);
        statsRowCounts.add(stats.size());
        return stats;
      }
    }) {
      assertEquals(Collections.singleton("par5"), index.computeCandidatePartitions(probe, new ArrayList<>(partitions.subList(0, 10))));
      // Even though one partition was filtered out, eleven candidates use a column-only prefix.
      assertEquals(Collections.singleton("par5"), index.computeCandidatePartitions(probe, new ArrayList<>(partitions.subList(0, 11))));
      assertEquals(Arrays.asList(10, 12), statsRowCounts);
    }
  }

  @Test
  void testReadPartitionStatsIndex() throws Exception {
    final String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.setString("hoodie.metadata.index.partition.stats.enable", "true");
    conf.setString("hoodie.metadata.index.column.stats.enable", "true");
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    String[] queryColumns = {"uuid", "age"};
    PartitionStatsIndex indexSupport = new PartitionStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf));
    List<RowData> indexRows = indexSupport.readColumnStatsIndexByColumns(queryColumns, Collections.emptyList());
    List<String> results = indexRows.stream().map(Object::toString).sorted(String::compareTo).collect(Collectors.toList());
    List<String> expected = Arrays.asList(
        "+I(par1,+I(23),+I(33),0,2,age)",
        "+I(par1,+I(id1),+I(id2),0,2,uuid)",
        "+I(par2,+I(31),+I(53),0,2,age)",
        "+I(par2,+I(id3),+I(id4),0,2,uuid)",
        "+I(par3,+I(18),+I(20),0,2,age)",
        "+I(par3,+I(id5),+I(id6),0,2,uuid)",
        "+I(par4,+I(44),+I(56),0,2,age)",
        "+I(par4,+I(id7),+I(id8),0,2,uuid)");
    assertEquals(expected, results);

    Pair<List<RowData>, String[]> transposedIndexTable = indexSupport.transposeColumnStatsIndex(indexRows, queryColumns);
    List<String> transposed = transposedIndexTable.getLeft().stream().map(Object::toString).sorted(String::compareTo).collect(Collectors.toList());
    assertThat(transposed.size(), is(4));
    assertArrayEquals(new String[] {"age", "uuid"}, transposedIndexTable.getRight());
    List<String> expected1 = Arrays.asList(
        "+I(par1,2,23,33,0,id1,id2,0)",
        "+I(par2,2,31,53,0,id3,id4,0)",
        "+I(par3,2,18,20,0,id5,id6,0)",
        "+I(par4,2,44,56,0,id7,id8,0)");
    assertEquals(expected1, transposed);
  }

  @Test
  void testTransposeColumnStatsIndex() throws Exception {
    final String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.setString(HoodieMetadataConfig.ENABLE.key(), "true");
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");

    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    // explicit query columns
    String[] queryColumns1 = {"uuid", "age"};
    FileStatsIndex indexSupport = new FileStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf));
    // An empty partition list reads column statistics across all partitions.
    List<RowData> indexRows1 = indexSupport.readColumnStatsIndexByColumns(queryColumns1, Collections.emptyList());
    Pair<List<RowData>, String[]> transposedIndexTable1 = indexSupport.transposeColumnStatsIndex(indexRows1, queryColumns1);
    assertThat("The schema columns should sort by natural order",
        Arrays.toString(transposedIndexTable1.getRight()), is("[age, uuid]"));
    List<RowData> transposed1 = filterOutFileNames(transposedIndexTable1.getLeft());
    assertThat(transposed1.size(), is(4));
    final String expected = "["
        + "+I(2,18,20,0,id5,id6,0), "
        + "+I(2,23,33,0,id1,id2,0), "
        + "+I(2,31,53,0,id3,id4,0), "
        + "+I(2,44,56,0,id7,id8,0)]";
    assertThat(transposed1.toString(), is(expected));

    List<RowData> scopedRows = indexSupport.readColumnStatsIndexByColumns(queryColumns1, Arrays.asList("par1", "par3"));
    assertEquals(4, scopedRows.size());
    assertEquals("[+I(2,18,20,0,id5,id6,0), +I(2,23,33,0,id1,id2,0)]",
        filterOutFileNames(indexSupport.transposeColumnStatsIndex(scopedRows, queryColumns1).getLeft()).toString());

    // no query columns, only for tests
    assertThrows(IllegalArgumentException.class,
        () -> indexSupport.readColumnStatsIndexByColumns(new String[0], Collections.emptyList()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"par1", "partition=par1", ""})
  void testReadColumnStatsForCandidatePartitions(String partition) throws Exception {
    final String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.set(FlinkOptions.HIVE_STYLE_PARTITIONING, partition.startsWith("partition="));
    if (partition.isEmpty()) {
      conf.set(FlinkOptions.PARTITION_PATH_FIELD, "");
      conf.set(FlinkOptions.KEYGEN_CLASS_NAME, NonpartitionedAvroKeyGenerator.class.getName());
    }
    TestData.writeData(TestData.DATA_SET_INSERT, conf);

    String[] columns = {"uuid", "age"};
    try (FileStatsIndex index = new FileStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf))) {
      // Repeated candidate partitions must not duplicate statistics during transposition.
      List<RowData> rows = index.readColumnStatsIndexByColumns(columns, Arrays.asList(partition, partition));
      assertEquals(2, rows.size());
      List<RowData> transposed = filterOutFileNames(index.transposeColumnStatsIndex(rows, columns).getLeft());
      assertEquals(partition.isEmpty() ? "[+I(8,18,56,0,id1,id8,0)]" : "[+I(2,23,33,0,id1,id2,0)]", transposed.toString());

      // Reject all indexed files, but retain candidates with no statistics.
      ColumnStatsProbe probe = mock(ColumnStatsProbe.class);
      when(probe.getReferencedCols()).thenReturn(columns);
      List<String> files = rows.stream().map(row -> row.getString(0).toString()).distinct().collect(Collectors.toList());
      files.add("missing-stats.parquet");
      assertEquals(Collections.singleton("missing-stats.parquet"),
          index.computeCandidateFiles(probe, files, Collections.singletonList(partition)));
      assertTrue(index.readColumnStatsIndexByColumns(columns, Collections.singletonList("unknown-partition")).isEmpty());
    }
  }

  @Test
  void testCandidateFilesWithMissingColumnStatsAfterIndexExpansion() throws Exception {
    final String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.TABLE_TYPE, "COPY_ON_WRITE");
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), "false");
    conf.setString(HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key(), "age");

    // The old file contains a non-null name, but only age has column statistics.
    TestData.writeData(Collections.singletonList(TestData.insertRow(
        StringData.fromString("id1"), StringData.fromString("alice"), 25,
        TimestampData.fromEpochMillis(1), StringData.fromString("par1"))), conf);

    // Write a different partition so expanding the index does not rewrite the old file.
    conf.setString(HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key(), "age,name");
    TestData.writeData(Collections.singletonList(TestData.insertRow(
        StringData.fromString("id2"), StringData.fromString("bob"), 30,
        TimestampData.fromEpochMillis(2), StringData.fromString("par2"))), conf);

    try (FileStatsIndex index = new FileStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf))) {
      String[] columns = {"age", "name"};
      List<RowData> oldStats = index.readColumnStatsIndexByColumns(columns, Collections.singletonList("par1"));
      assertEquals(1, oldStats.size());
      assertEquals("age", oldStats.get(0).getString(ColumnStatsSchemas.ORD_COL_NAME).toString());
      String oldFile = oldStats.get(0).getString(ColumnStatsSchemas.ORD_FILE_NAME).toString();

      List<RowData> allStats = index.readColumnStatsIndexByColumns(columns, Collections.emptyList());
      assertEquals(3, allStats.size());
      List<String> allFiles = allStats.stream()
          .map(row -> row.getString(ColumnStatsSchemas.ORD_FILE_NAME).toString()).distinct().collect(Collectors.toList());
      assertEquals(2, allFiles.size());

      CallExpression ageFilter = CallExpression.permanent(
          BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
          Arrays.asList(new FieldReferenceExpression("age", DataTypes.INT(), 0, 2), new ValueLiteralExpression(0)),
          DataTypes.BOOLEAN());
      CallExpression nameFilter = CallExpression.permanent(
          BuiltInFunctionDefinitions.EQUALS,
          Arrays.asList(new FieldReferenceExpression("name", DataTypes.STRING(), 0, 1), new ValueLiteralExpression("alice")),
          DataTypes.BOOLEAN());

      // With only name referenced, the old file is retained by the unindexed-file fallback.
      assertEquals(Collections.singleton(oldFile), index.computeCandidateFiles(
          ColumnStatsProbe.newInstance(Collections.singletonList(nameFilter)), new ArrayList<>(allFiles), Collections.emptyList()));

      // Adding a matching age predicate must not turn missing name statistics into all-null data.
      assertEquals(Collections.singleton(oldFile), index.computeCandidateFiles(
          ColumnStatsProbe.newInstance(Arrays.asList(ageFilter, nameFilter)), new ArrayList<>(allFiles), Collections.emptyList()));

      CallExpression nonMatchingAgeFilter = CallExpression.permanent(
          BuiltInFunctionDefinitions.GREATER_THAN,
          Arrays.asList(new FieldReferenceExpression("age", DataTypes.INT(), 0, 2), new ValueLiteralExpression(100)),
          DataTypes.BOOLEAN());
      assertEquals(Collections.emptySet(), index.computeCandidateFiles(
          ColumnStatsProbe.newInstance(Collections.singletonList(nonMatchingAgeFilter)), new ArrayList<>(allFiles), Collections.emptyList()));
      // Age alone excludes both files, whether or not they have name statistics.
      assertEquals(Collections.emptySet(), index.computeCandidateFiles(
          ColumnStatsProbe.newInstance(Arrays.asList(nonMatchingAgeFilter, nameFilter)), new ArrayList<>(allFiles), Collections.emptyList()));
    }
  }

  @Test
  void testCandidateFilesWithStringWithoutColumnStats() throws Exception {
    final String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.TABLE_TYPE, "COPY_ON_WRITE");
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), "false");
    conf.setString(HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key(), "name");

    // Parquet writes no statistics for a chunk whose min and max reach 4 KB together
    TestData.writeData(Arrays.asList(
        TestData.insertRow(StringData.fromString("id1"), StringData.fromString("alice"), 25,
            TimestampData.fromEpochMillis(1), StringData.fromString("par1")),
        TestData.insertRow(StringData.fromString("id2"), StringData.fromString(String.join("", Collections.nCopies(4096, "b"))), 30,
            TimestampData.fromEpochMillis(2), StringData.fromString("par1")),
        TestData.insertRow(StringData.fromString("id3"), StringData.fromString("carol"), 35,
            TimestampData.fromEpochMillis(3), StringData.fromString("par2"))), conf);

    try (FileStatsIndex index = new FileStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf))) {
      List<RowData> stats = index.readColumnStatsIndexByColumns(new String[] {"name"}, Collections.emptyList());
      assertEquals(2, stats.size());
      // The file in par1 holds no statistics for name: no min / max
      Map<Boolean, String> fileByHasStats = stats.stream().collect(Collectors.toMap(
          row -> !row.isNullAt(ColumnStatsSchemas.ORD_MIN_VAL), row -> row.getString(ColumnStatsSchemas.ORD_FILE_NAME).toString()));
      assertEquals(2, fileByHasStats.size());

      CallExpression nameFilter = equalTo("name", DataTypes.STRING(), 1, "alice");
      // The file without statistics is kept, the bounds of the file in par2 prune it
      assertEquals(Collections.singleton(fileByHasStats.get(false)), index.computeCandidateFiles(
          ColumnStatsProbe.newInstance(Collections.singletonList(nameFilter)), new ArrayList<>(fileByHasStats.values()), Collections.emptyList()));
    }
  }

  /**
   * Writers stored column stats without min / max but with the real null count for column chunks Parquet gives no
   * min / max for, for ex INT96 or legacy binary statistics. Such a record is read as no statistics, rather than as
   * a file whose every value is null.
   */
  @Test
  void testCandidateFilesWithNullBoundsForNonNullValues() {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    List<RowData> stats = Arrays.asList(
        statsRow("bounded.parquet", GenericRowData.of(23), GenericRowData.of(25), 0L, 2L),
        statsRow("null-bounds.parquet", null, null, 0L, 2L),
        statsRow("some-null.parquet", null, null, 1L, 2L),
        statsRow("all-null.parquet", null, null, 2L, 2L));
    CallExpression ageFilter = equalTo("age", DataTypes.INT(), 2, 30);
    try (FileStatsIndex index = new FileStatsIndex(tempFile.getAbsolutePath(), TestConfigurations.ROW_TYPE, conf, null)) {
      List<String> files = stats.stream().map(row -> row.getString(0).toString()).collect(Collectors.toList());
      // The bounded file and the one whose every value is null are pruned
      assertEquals(new HashSet<>(Arrays.asList("null-bounds.parquet", "some-null.parquet")),
          index.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Collections.singletonList(ageFilter)), stats, files));
    }
  }

  @Test
  void testTransposeAlignsSparseAndOutOfOrderStats() {
    String path = tempFile.getAbsolutePath();
    RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()), DataTypes.FIELD("b", DataTypes.INT())).getLogicalType();
    List<RowData> stats = Arrays.asList(
        statsRow("dense", "b", GenericRowData.of(10), GenericRowData.of(20), 1L, 3L),
        statsRow("sparse", "b", GenericRowData.of(10), GenericRowData.of(20), 0L, 2L),
        statsRow("dense", "a", GenericRowData.of(1), GenericRowData.of(5), 0L, 3L),
        statsRow("all-null", "a", null, null, 2L, 2L),
        statsRow("unknown", "a", null, null, null, 2L));
    try (FileStatsIndex index = new FileStatsIndex(path, rowType, TestConfigurations.getDefaultConf(path), null)) {
      Pair<List<RowData>, String[]> result = index.transposeColumnStatsIndex(stats, new String[] {"b", "a", "b", "unindexed"});
      assertArrayEquals(new String[] {"a", "b"}, result.getRight());
      assertEquals(Arrays.asList(
          "+I(all-null,2,null,null,2,null,null,null)",
          "+I(dense,3,1,5,0,10,20,1)",
          "+I(sparse,2,null,null,null,10,20,0)",
          "+I(unknown,2,null,null,null,null,null,null)"),
          result.getLeft().stream().map(Object::toString).sorted().collect(Collectors.toList()));

      ColumnStatsProbe probe = ColumnStatsProbe.newInstance(Arrays.asList(
          equalTo("b", DataTypes.INT(), 1, 15), equalTo("a", DataTypes.INT(), 0, 8)));
      List<String> files = new ArrayList<>(Arrays.asList("dense", "sparse", "all-null", "unknown"));
      assertEquals(new HashSet<>(Arrays.asList("sparse", "unknown")), index.candidatesInMetadataTable(probe, stats, files));
    }
  }

  @Test
  void testDuplicateStatsRejectedEvenWithMissingNullCount() {
    String path = tempFile.getAbsolutePath();
    List<RowData> stats = Arrays.asList(
        statsRow("file", "age", null, null, null, 2L),
        statsRow("file", "age", GenericRowData.of(20), GenericRowData.of(25), 0L, 2L));
    try (FileStatsIndex index = new FileStatsIndex(path, TestConfigurations.ROW_TYPE, TestConfigurations.getDefaultConf(path), null)) {
      assertThrows(IllegalStateException.class, () -> index.transposeColumnStatsIndex(stats, new String[] {"age"}));
    }
  }

  private static RowData statsRow(String fileName, RowData min, RowData max, long nullCount, long valueCount) {
    return statsRow(fileName, "age", min, max, nullCount, valueCount);
  }

  private static RowData statsRow(String fileName, String column, RowData min, RowData max, Long nullCount, long valueCount) {
    return GenericRowData.of(StringData.fromString(fileName), min, max, nullCount, valueCount, StringData.fromString(column));
  }

  private static CallExpression equalTo(String column, DataType type, int index, Object value) {
    return CallExpression.permanent(BuiltInFunctionDefinitions.EQUALS,
        Arrays.asList(new FieldReferenceExpression(column, type, index, index), new ValueLiteralExpression(value)), DataTypes.BOOLEAN());
  }

  /**
   * Writers below table version 10 can have stored wrong column stats for FLOAT, DOUBLE, string and binary columns:
   * below version 10 they are ignored, while those of other columns still prune.
   */
  @ParameterizedTest
  @ValueSource(ints = {9, 10})
  void testCandidateFilesByTableVersion(int tableVersion) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, tableVersion);
    StreamerUtil.initTableIfNotExists(conf);
    List<RowData> stats = Arrays.asList(
        statsRow("f1.parquet", "name", GenericRowData.of("alice"), GenericRowData.of("alice"), 0L, 2L),
        statsRow("f2.parquet", "name", GenericRowData.of("bob"), GenericRowData.of("bob"), 0L, 2L),
        statsRow("f1.parquet", "age", GenericRowData.of(20), GenericRowData.of(25), 0L, 2L),
        statsRow("f2.parquet", "age", GenericRowData.of(30), GenericRowData.of(35), 0L, 2L));
    List<String> files = Arrays.asList("f1.parquet", "f2.parquet");
    CallExpression nameFilter = equalTo("name", DataTypes.STRING(), 1, "alice");
    CallExpression ageFilter = equalTo("age", DataTypes.INT(), 2, 30);
    try (FileStatsIndex index = new FileStatsIndex(tempFile.getAbsolutePath(), TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf))) {
      assertEquals(tableVersion, index.getMetaClient().getTableConfig().getTableVersion().versionCode());
      assertEquals(tableVersion < 10 ? new HashSet<>(files) : Collections.singleton("f1.parquet"),
          index.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Collections.singletonList(nameFilter)), stats, new ArrayList<>(files)));
      assertEquals(Collections.singleton("f2.parquet"),
          index.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Collections.singletonList(ageFilter)), stats, new ArrayList<>(files)));
      // The age filter excludes f1, also next to a filter on name. The name filter only excludes f2 from version 10 on.
      assertEquals(tableVersion < 10 ? Collections.singleton("f2.parquet") : Collections.emptySet(),
          index.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Arrays.asList(nameFilter, ageFilter)), stats, new ArrayList<>(files)));
      // Either side of an OR can match, so it cannot exclude a file while name is ignored
      CallExpression nameOrAge = CallExpression.permanent(BuiltInFunctionDefinitions.OR,
          Arrays.asList(equalTo("name", DataTypes.STRING(), 1, "carol"), equalTo("age", DataTypes.INT(), 2, 30)), DataTypes.BOOLEAN());
      assertEquals(tableVersion < 10 ? new HashSet<>(files) : Collections.singleton("f2.parquet"),
          index.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Collections.singletonList(nameOrAge)), stats, new ArrayList<>(files)));
    }
  }

  @Test
  void testTypesWithUnreliableStats() {
    // A record key can be long enough for Parquet to leave out its statistics, unlike the values of other meta columns
    assertTrue(FileStatsIndex.isTypeWithUnreliableStats("name", DataTypes.STRING().getLogicalType()));
    assertTrue(FileStatsIndex.isTypeWithUnreliableStats(HoodieRecord.RECORD_KEY_METADATA_FIELD, DataTypes.STRING().getLogicalType()));
    assertFalse(FileStatsIndex.isTypeWithUnreliableStats(HoodieRecord.COMMIT_TIME_METADATA_FIELD, DataTypes.STRING().getLogicalType()));
    assertFalse(FileStatsIndex.isTypeWithUnreliableStats("age", DataTypes.INT().getLogicalType()));
  }

  /**
   * Files of a table created below version 9 can label the millis of a timestamp column as micros. From version V2 on, the
   * index converts partition bounds by that label, so the partition stats of such a column are ignored. Its column stats
   * still prune.
   */
  @ParameterizedTest
  @CsvSource({
      // table version, initial version, whether the timestamp prunes partitions
      "8,  8,  true",
      "10, 8,  false",
      "10, 10, true",
  })
  void testCandidatesWithTimestampMillis(int tableVersion, int initialVersion, boolean prunesPartitions) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, tableVersion);
    StreamerUtil.initTableIfNotExists(conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    metaClient.getTableConfig().setInitialVersion(HoodieTableVersion.fromVersionCode(initialVersion));
    List<RowData> stats = Arrays.asList(
        statsRow("f1.parquet", "ts", GenericRowData.of(1000L), GenericRowData.of(2000L), 0L, 2L),
        statsRow("f2.parquet", "ts", GenericRowData.of(3000L), GenericRowData.of(4000L), 0L, 2L),
        statsRow("f1.parquet", "age", GenericRowData.of(20), GenericRowData.of(25), 0L, 2L),
        statsRow("f2.parquet", "age", GenericRowData.of(30), GenericRowData.of(35), 0L, 2L));
    List<String> files = Arrays.asList("f1.parquet", "f2.parquet");
    CallExpression tsFilter = equalTo("ts", DataTypes.TIMESTAMP(3), 3, LocalDateTime.ofEpochSecond(1, 0, ZoneOffset.UTC));
    CallExpression ageFilter = equalTo("age", DataTypes.INT(), 2, 30);
    // The partition stats have the same layout, with the partition in place of the file
    try (FileStatsIndex fileIndex = new FileStatsIndex(tempFile.getAbsolutePath(), TestConfigurations.ROW_TYPE, conf, metaClient);
         PartitionStatsIndex partitionIndex = new PartitionStatsIndex(tempFile.getAbsolutePath(), TestConfigurations.ROW_TYPE, conf, metaClient)) {
      assertEquals(Collections.singleton("f1.parquet"),
          fileIndex.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Collections.singletonList(tsFilter)), stats, new ArrayList<>(files)));
      assertEquals(prunesPartitions ? Collections.singleton("f1.parquet") : new HashSet<>(files),
          partitionIndex.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Collections.singletonList(tsFilter)), stats, new ArrayList<>(files)));
      assertEquals(Collections.singleton("f2.parquet"),
          partitionIndex.candidatesInMetadataTable(ColumnStatsProbe.newInstance(Collections.singletonList(ageFilter)), stats, new ArrayList<>(files)));
    }
  }

  @Test
  void testCandidatePartitionsWithMissingColumnStatsAfterIndexExpansion() throws Exception {
    final String path = tempFile.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.TABLE_TYPE, "COPY_ON_WRITE");
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.READ_DATA_SKIPPING_ENABLED, true);
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    conf.setString(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), "true");
    conf.setString(HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key(), "age");
    TestData.writeData(Collections.singletonList(TestData.insertRow(
        StringData.fromString("id1"), StringData.fromString("alice"), 25,
        TimestampData.fromEpochMillis(1), StringData.fromString("par1"))), conf);

    conf.setString(HoodieMetadataConfig.COLUMN_STATS_INDEX_FOR_COLUMNS.key(), "age,name");
    TestData.writeData(Collections.singletonList(TestData.insertRow(
        StringData.fromString("id2"), StringData.fromString("bob"), 30,
        TimestampData.fromEpochMillis(2), StringData.fromString("par2"))), conf);

    try (PartitionStatsIndex index = new PartitionStatsIndex(path, TestConfigurations.ROW_TYPE, conf, StreamerUtil.createMetaClient(conf))) {
      List<RowData> stats = index.readColumnStatsIndexByColumns(new String[] {"age", "name"}, Collections.emptyList());
      List<String> actualStats = stats.stream().map(Object::toString).sorted().collect(Collectors.toList());
      // Verify the old partition is partially indexed, rather than entirely absent from the index.
      assertEquals(Arrays.asList(
          "+I(par1,+I(25),+I(25),0,1,age)",
          "+I(par2,+I(30),+I(30),0,1,age)",
          "+I(par2,+I(bob),+I(bob),0,1,name)"), actualStats);

      CallExpression ageFilter = CallExpression.permanent(
          BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
          Arrays.asList(new FieldReferenceExpression("age", DataTypes.INT(), 0, 2), new ValueLiteralExpression(0)),
          DataTypes.BOOLEAN());
      CallExpression nameFilter = CallExpression.permanent(
          BuiltInFunctionDefinitions.EQUALS,
          Arrays.asList(new FieldReferenceExpression("name", DataTypes.STRING(), 0, 1), new ValueLiteralExpression("alice")),
          DataTypes.BOOLEAN());
      // Partition pruning must retain the matching old partition before file pruning runs.
      assertEquals(Collections.singleton("par1"), index.computeCandidatePartitions(
          ColumnStatsProbe.newInstance(Arrays.asList(ageFilter, nameFilter)), new ArrayList<>(Arrays.asList("par1", "par2"))));
    }
  }

  private static List<RowData> filterOutFileNames(List<RowData> indexRows) {
    return indexRows.stream().map(row -> {
      GenericRowData gr = (GenericRowData) row;
      GenericRowData converted = new GenericRowData(gr.getArity() - 1);
      for (int i = 1; i < gr.getArity(); i++) {
        converted.setField(i - 1, gr.getField(i));
      }
      return converted;
    })
        // sort by age min values
        .sorted(Comparator.comparingInt(r -> r.getInt(1)))
        .collect(Collectors.toList());
  }
}
