/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.sink.append;

import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.sink.buffer.BufferType;
import org.apache.hudi.sink.bulk.sort.SortOperatorGen;
import org.apache.hudi.sink.utils.TestWriteBase;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.avro.generic.GenericRecord;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.generated.GeneratedNormalizedKeyComputer;
import org.apache.flink.table.runtime.generated.GeneratedRecordComparator;
import org.apache.flink.table.runtime.generated.NormalizedKeyComputer;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link AppendWriteFunctionWithContinuousSort}.
 */
public class ITTestAppendWriteFunctionWithContinuousSort extends TestWriteBase {
  private Configuration conf;
  private RowType rowType;

  @TempDir
  protected File tempFile;

  @BeforeEach
  public void before(@TempDir File tempDir) throws Exception {
    this.conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    this.conf.set(FlinkOptions.WRITE_BUFFER_TYPE, BufferType.CONTINUOUS_SORT.name());
    this.conf.set(FlinkOptions.OPERATION, "insert");
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_KEYS, "name,age");
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 100L);
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 1);

    // Define the row type with fields: name (STRING), age (INT), partition (STRING)
    List<RowType.RowField> fields = new ArrayList<>();
    fields.add(new RowType.RowField("uuid", VarCharType.STRING_TYPE));
    fields.add(new RowType.RowField("name", VarCharType.STRING_TYPE));
    fields.add(new RowType.RowField("age", new IntType()));
    fields.add(new RowType.RowField("ts", new TimestampType()));
    fields.add(new RowType.RowField("partition", VarCharType.STRING_TYPE));
    this.rowType = new RowType(fields);
  }

  @Test
  public void testBufferFlushOnRecordNumberLimit() throws Exception {
    // Create test data that exceeds buffer size
    List<RowData> inputData = new ArrayList<>();
    for (int i = 0; i < 150; i++) {
      inputData.add(createRowData("uuid" + i, "Name" + i, i, "1970-01-01 00:00:01.123", "p1"));
    }

    // Write the data
    TestWriteBase.TestHarness.instance()
        .preparePipeline(tempFile, conf)
        .consume(inputData)
        .endInput();

    // Verify all data was written
    List<GenericRecord> actualData = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(150, actualData.size());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testBufferFlush(boolean flushOnCheckpoint) throws Exception {
    // Create test data
    List<RowData> inputData = Arrays.asList(
        createRowData("uuid1", "Bob", 30, "1970-01-01 00:00:01.123", "p1"),
        createRowData("uuid2", "Alice", 25, "1970-01-01 00:00:01.124", "p1")
    );

    // Write the data and wait for timer
    TestHarness testHarness =
        TestWriteBase.TestHarness.instance()
            .preparePipeline(tempFile, conf)
            .consume(inputData);
    if (flushOnCheckpoint) {
      testHarness.checkpoint(1);
    } else {
      testHarness.endInput();
    }

    // Verify data was written
    List<GenericRecord> actualData = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(2, actualData.size());
  }

  @Test
  public void testBufferFlushOnBufferSizeLimit() throws Exception {
    // enlarge the write buffer record size
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 10000L);
    // use a very small buffer memory size here
    this.conf.set(FlinkOptions.WRITE_TASK_MAX_SIZE, 200.1D);

    // Create test data that exceeds buffer size
    List<RowData> inputData = new ArrayList<>();
    for (int i = 0; i < 2000; i++) {
      inputData.add(createRowData("uuid" + i, "Name" + i, i, "1970-01-01 00:00:01.123", "p1"));
    }

    // Write the data
    TestWriteBase.TestHarness.instance()
        .preparePipeline(tempFile, conf)
        .consume(inputData)
        .endInput();

    // Verify all data was written
    List<GenericRecord> actualData = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(2000, actualData.size());
  }

  @Test
  public void testSortedResult() throws Exception {
    // Create test data in unsorted order
    List<RowData> inputData = Arrays.asList(
        createRowData("uuid1", "Bob", 30, "1970-01-01 00:00:01.123", "p1"),
        createRowData("uuid2", "Alice", 25, "1970-01-01 00:00:01.124", "p1"),
        createRowData("uuid3", "Bob", 21, "1970-01-01 00:00:31.124", "p1")
    );

    // Expected result after sorting by name, then age
    List<String> expected = Arrays.asList(
        "uuid2,Alice,25,1970-01-01 00:00:01.124,p1",
        "uuid3,Bob,21,1970-01-01 00:00:31.124,p1",
        "uuid1,Bob,30,1970-01-01 00:00:01.123,p1");

    // Write the data and wait for timer
    TestWriteBase.TestHarness.instance()
        .preparePipeline(tempFile, conf)
        .consume(inputData)
        .checkpoint(1)
        .endInput();

    // Verify data was written
    List<GenericRecord> result = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(3, result.size());

    List<String> filteredResult =
        result.stream().map(TestData::filterOutVariablesWithoutHudiMetadata).collect(Collectors.toList());

    assertArrayEquals(expected.toArray(), filteredResult.toArray());
  }

  @Test
  public void testContinuousDrainBehavior() throws Exception {
    // Set buffer size to 10 records
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 10L);
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 2);

    // Create test data that will trigger drain
    List<RowData> inputData = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      inputData.add(createRowData("uuid" + i, "Name" + i, i, "1970-01-01 00:00:01.123", "p1"));
    }

    // Write the data - should trigger continuous draining
    TestWriteBase.TestHarness.instance()
        .preparePipeline(tempFile, conf)
        .consume(inputData)
        .endInput();

    // Verify all data was written despite buffer size limit
    List<GenericRecord> actualData = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(12, actualData.size());
  }

  @Test
  public void testDrainSizeConfiguration() throws Exception {
    // Set buffer size to 10 and drain size to 5
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 10L);
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 5);

    // Create test data that will trigger multiple drains
    List<RowData> inputData = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      inputData.add(createRowData("uuid" + i, "Name" + i, i, "1970-01-01 00:00:01.123", "p1"));
    }

    // Write the data - should trigger draining in batches of 5
    TestWriteBase.TestHarness.instance()
        .preparePipeline(tempFile, conf)
        .consume(inputData)
        .endInput();

    // Verify all data was written
    List<GenericRecord> actualData = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(20, actualData.size());
  }

  @Test
  public void testSortedResultWithContinuousDrain() throws Exception {
    // Set smaller buffer to force continuous draining
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 5L);
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 1);

    // Create test data with various names and ages
    List<RowData> inputData = Arrays.asList(
        createRowData("uuid1", "Charlie", 35, "1970-01-01 00:00:01.123", "p1"),
        createRowData("uuid2", "Alice", 25, "1970-01-01 00:00:01.124", "p1"),
        createRowData("uuid3", "Bob", 30, "1970-01-01 00:00:01.125", "p1"),
        createRowData("uuid4", "Alice", 20, "1970-01-01 00:00:01.126", "p1"),
        createRowData("uuid5", "Bob", 28, "1970-01-01 00:00:01.127", "p1"),
        createRowData("uuid6", "Charlie", 40, "1970-01-01 00:00:01.128", "p1")
    );

    // Expected result after sorting by name, then age
    List<String> expected = Arrays.asList(
        "uuid4,Alice,20,1970-01-01 00:00:01.126,p1",
        "uuid2,Alice,25,1970-01-01 00:00:01.124,p1",
        "uuid5,Bob,28,1970-01-01 00:00:01.127,p1",
        "uuid3,Bob,30,1970-01-01 00:00:01.125,p1",
        "uuid1,Charlie,35,1970-01-01 00:00:01.123,p1",
        "uuid6,Charlie,40,1970-01-01 00:00:01.128,p1"
    );

    // Write the data
    TestWriteBase.TestHarness.instance()
        .preparePipeline(tempFile, conf)
        .consume(inputData)
        .checkpoint(1)
        .endInput();

    // Verify data was written in sorted order
    List<GenericRecord> result = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(6, result.size());

    List<String> filteredResult =
        result.stream().map(TestData::filterOutVariablesWithoutHudiMetadata).collect(Collectors.toList());

    assertArrayEquals(expected.toArray(), filteredResult.toArray());
  }

  @Test
  public void testLargeDrainSize() throws Exception {
    // Set larger drain size to test batch draining
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 20L);
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 5);

    // Create test data
    List<RowData> inputData = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      inputData.add(createRowData("uuid" + i, "Name" + i, i, "1970-01-01 00:00:01.123", "p1"));
    }

    // Write the data
    TestWriteBase.TestHarness.instance()
        .preparePipeline(tempFile, conf)
        .consume(inputData)
        .endInput();

    // Verify all data was written
    List<GenericRecord> actualData = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(30, actualData.size());
  }

  @Test
  public void testInvalidDrainSizeZero() {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 0);

    AppendWriteFunctionWithContinuousSort<RowData> function =
        new AppendWriteFunctionWithContinuousSort<>(conf, rowType);

    assertThrows(IllegalArgumentException.class, () -> {
      function.open(conf);
    });
  }

  @Test
  public void testInvalidDrainSizeNegative() {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, -5);

    AppendWriteFunctionWithContinuousSort<RowData> function =
        new AppendWriteFunctionWithContinuousSort<>(conf, rowType);

    assertThrows(IllegalArgumentException.class, () -> {
      function.open(conf);
    });
  }

  @Test
  public void testInvalidBufferSizeZero() {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 0L);

    AppendWriteFunctionWithContinuousSort<RowData> function =
        new AppendWriteFunctionWithContinuousSort<>(conf, rowType);

    assertThrows(IllegalArgumentException.class, () -> {
      function.open(conf);
    });
  }

  @Test
  public void testInvalidBufferSizeNegative() {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, -100L);

    AppendWriteFunctionWithContinuousSort<RowData> function =
        new AppendWriteFunctionWithContinuousSort<>(conf, rowType);

    assertThrows(IllegalArgumentException.class, () -> {
      function.open(conf);
    });
  }

  @Test
  public void testInvalidSortKeysOnlyCommas() {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_KEYS, " , , ");

    AppendWriteFunctionWithContinuousSort<RowData> function =
        new AppendWriteFunctionWithContinuousSort<>(conf, rowType);

    assertThrows(IllegalArgumentException.class, () -> {
      function.open(conf);
    });
  }

  @Test
  public void testObjectReuseEnabled() throws Exception {
    // All expected records (order may vary due to file read ordering)
    List<String> expected = Arrays.asList(
        "uuid1,Bob,30,1970-01-01 00:00:01.123,p1",
        "uuid2,Alice,25,1970-01-01 00:00:01.124,p1",
        "uuid3,Bob,21,1970-01-01 00:00:31.124,p1");

    // Create a reusable row to simulate Flink object reuse behavior
    GenericRowData reusableRow = new GenericRowData(5);

    // Write data using a single reused RowData instance (mimicking object reuse)
    TestWriteBase.TestHarness harness = TestWriteBase.TestHarness.instance()
        .preparePipelineWithObjectReuse(tempFile, conf);

    // Record 1: Bob, 30
    reusableRow.setField(0, StringData.fromString("uuid1"));
    reusableRow.setField(1, StringData.fromString("Bob"));
    reusableRow.setField(2, 30);
    reusableRow.setField(3, TimestampData.fromTimestamp(Timestamp.valueOf("1970-01-01 00:00:01.123")));
    reusableRow.setField(4, StringData.fromString("p1"));
    harness.consume(Arrays.asList(reusableRow));

    // Record 2: Alice, 25 (mutating the same row)
    reusableRow.setField(0, StringData.fromString("uuid2"));
    reusableRow.setField(1, StringData.fromString("Alice"));
    reusableRow.setField(2, 25);
    reusableRow.setField(3, TimestampData.fromTimestamp(Timestamp.valueOf("1970-01-01 00:00:01.124")));
    reusableRow.setField(4, StringData.fromString("p1"));
    harness.consume(Arrays.asList(reusableRow));

    // Record 3: Bob, 21 (mutating the same row again)
    reusableRow.setField(0, StringData.fromString("uuid3"));
    reusableRow.setField(1, StringData.fromString("Bob"));
    reusableRow.setField(2, 21);
    reusableRow.setField(3, TimestampData.fromTimestamp(Timestamp.valueOf("1970-01-01 00:00:31.124")));
    reusableRow.setField(4, StringData.fromString("p1"));
    harness.consume(Arrays.asList(reusableRow));

    harness.checkpoint(1).endInput();

    // Verify all 3 records are distinct and not corrupted by object reuse
    // (without object reuse safety, all records would be the same - the last mutation)
    List<GenericRecord> result = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(3, result.size());

    List<String> filteredResult =
        result.stream().map(TestData::filterOutVariablesWithoutHudiMetadata)
            .sorted().collect(Collectors.toList());
    List<String> sortedExpected = expected.stream().sorted().collect(Collectors.toList());

    assertArrayEquals(sortedExpected.toArray(), filteredResult.toArray());
  }

  @Test
  public void testInvalidSortKeysOnlyWhitespace() {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_KEYS, "   ");

    AppendWriteFunctionWithContinuousSort<RowData> function =
        new AppendWriteFunctionWithContinuousSort<>(conf, rowType);

    assertThrows(IllegalArgumentException.class, () -> {
      function.open(conf);
    });
  }

  @Test
  public void testGeneratedPrefixOrderingWithInlineStorage() throws Exception {
    RowType sortRowType = new RowType(Arrays.asList(
        new RowType.RowField("id", VarCharType.STRING_TYPE),
        new RowType.RowField("name", VarCharType.STRING_TYPE),
        new RowType.RowField("age", new IntType()),
        new RowType.RowField("b1", new BigIntType()),
        new RowType.RowField("b2", new BigIntType())));

    List<RowData> rows = Arrays.asList(
        inlineRow("uuid1", "customer_prefix_B", 10, Long.MIN_VALUE, 1L),
        inlineRow("uuid2", "customer_prefix_A", 10, 0L, 1L),
        inlineRow("uuid3", "customer_prefix_A", 10, 0L, 1L),
        inlineRow("uuid4", null, 10, 0L, 1L),
        inlineRow("uuid5", "customer_prefix_AA", 20, Long.MAX_VALUE, 1L),
        inlineRow("uuid6", "customer_prefix_A", 5, -5L, 7L),
        inlineRow("uuid7", "custom", 1, 5L, 7L));

    // Variable-length string prefix (short, truncated prefixes).
    assertEquals(
        Arrays.asList("uuid7", "uuid2", "uuid3", "uuid6", "uuid5", "uuid1", "uuid4"),
        sortWithGeneratedKeys(sortRowType, new String[] {"name"}, rows));

    // Short fixed-length INT prefix with nulls and ties.
    assertEquals(
        Arrays.asList("uuid7", "uuid6", "uuid1", "uuid2", "uuid3", "uuid4", "uuid5"),
        sortWithGeneratedKeys(sortRowType, new String[] {"age"}, rows));

    // Full 16-byte prefix (two BIGINT fields) with signed extremes and truncated second key.
    assertEquals(
        Arrays.asList("uuid1", "uuid6", "uuid2", "uuid3", "uuid4", "uuid7", "uuid5"),
        sortWithGeneratedKeys(sortRowType, new String[] {"b1", "b2"}, rows));
  }

  private List<String> sortWithGeneratedKeys(RowType sortRowType, String[] sortKeys, List<RowData> rows)
      throws Exception {
    SortOperatorGen gen = new SortOperatorGen(sortRowType, sortKeys);
    GeneratedNormalizedKeyComputer generatedComputer = gen.generateNormalizedKeyComputer("InlineKeyComputer");
    NormalizedKeyComputer keyComputer = generatedComputer.newInstance(
        Thread.currentThread().getContextClassLoader());
    GeneratedRecordComparator generatedComparator = gen.generateRecordComparator("InlineComparator");
    RecordComparator recordComparator = generatedComparator.newInstance(
        Thread.currentThread().getContextClassLoader());
    int keySize = keyComputer.getNumKeyBytes();
    assertTrue(AppendWriteFunctionWithContinuousSort.SortKey.isInline(keySize));

    MemorySegment scratch = MemorySegmentFactory.wrap(
        new byte[Math.max(keySize, AppendWriteFunctionWithContinuousSort.SortKey.INLINE_PREFIX_BYTES)]);
    TreeMap<AppendWriteFunctionWithContinuousSort.SortKey, RowData> sorted = new TreeMap<>((first, second) -> {
      int cmp = AppendWriteFunctionWithContinuousSort.SortKey.compare(first, second, keySize);
      if (cmp != 0) {
        return cmp;
      }
      cmp = recordComparator.compare(first.record, second.record);
      if (cmp != 0) {
        return cmp;
      }
      return Long.compare(first.insertionOrder, second.insertionOrder);
    });
    long insertionOrder = 0L;
    for (RowData row : rows) {
      keyComputer.putKey(row, scratch, 0);
      sorted.put(AppendWriteFunctionWithContinuousSort.SortKey.create(
          scratch, keySize, row, insertionOrder++), row);
    }
    assertNull(sorted.firstEntry().getKey().keySegment);
    List<String> ordered = new ArrayList<>();
    while (!sorted.isEmpty()) {
      Map.Entry<AppendWriteFunctionWithContinuousSort.SortKey, RowData> entry = sorted.pollFirstEntry();
      ordered.add(entry.getKey().record.getString(0).toString());
    }
    return ordered;
  }

  private GenericRowData inlineRow(String id, String name, int age, long b1, long b2) {
    GenericRowData row = new GenericRowData(5);
    row.setField(0, StringData.fromString(id));
    row.setField(1, name == null ? null : StringData.fromString(name));
    row.setField(2, age);
    row.setField(3, b1);
    row.setField(4, b2);
    return row;
  }

  @Test
  public void testInlinePrefixKeyStorageAndComparison() {
    RowData record = createRowData("uuid", "name", 1, "1970-01-01 00:00:01.123", "p1");
    AppendWriteFunctionWithContinuousSort.SortKey zeroLength =
        AppendWriteFunctionWithContinuousSort.SortKey.create(
            MemorySegmentFactory.wrap(new byte[16]), 0, record, 0L);
    AppendWriteFunctionWithContinuousSort.SortKey zeroLengthOther =
        AppendWriteFunctionWithContinuousSort.SortKey.create(
            MemorySegmentFactory.wrap(new byte[16]), 0, record, 1L);
    assertEquals(0, AppendWriteFunctionWithContinuousSort.SortKey.compare(zeroLength, zeroLengthOther, 0));
    assertNull(zeroLength.keySegment);

    // Short prefix (5 bytes) compared as unsigned values.
    byte[] low = new byte[16];
    low[0] = (byte) 0x7F;
    low[4] = (byte) 0x01;
    byte[] high = new byte[16];
    high[0] = (byte) 0x80;
    AppendWriteFunctionWithContinuousSort.SortKey shortLow =
        AppendWriteFunctionWithContinuousSort.SortKey.create(MemorySegmentFactory.wrap(low), 5, record, 0L);
    AppendWriteFunctionWithContinuousSort.SortKey shortHigh =
        AppendWriteFunctionWithContinuousSort.SortKey.create(MemorySegmentFactory.wrap(high), 5, record, 1L);
    assertTrue(AppendWriteFunctionWithContinuousSort.SortKey.isInline(5));
    assertTrue(AppendWriteFunctionWithContinuousSort.SortKey.compare(shortLow, shortHigh, 5) < 0);
    assertTrue(AppendWriteFunctionWithContinuousSort.SortKey.compare(shortHigh, shortLow, 5) > 0);

    // Full 16-byte prefix: first 8 bytes equal, compare the second long.
    byte[] fullA = new byte[16];
    byte[] fullB = new byte[16];
    for (int i = 0; i < 8; i++) {
      fullA[i] = (byte) 0xFF;
      fullB[i] = (byte) 0xFF;
    }
    fullA[8] = 0x7F;
    fullB[8] = (byte) 0x80;
    AppendWriteFunctionWithContinuousSort.SortKey keyA =
        AppendWriteFunctionWithContinuousSort.SortKey.create(MemorySegmentFactory.wrap(fullA), 16, record, 0L);
    AppendWriteFunctionWithContinuousSort.SortKey keyB =
        AppendWriteFunctionWithContinuousSort.SortKey.create(MemorySegmentFactory.wrap(fullB), 16, record, 1L);
    assertTrue(AppendWriteFunctionWithContinuousSort.SortKey.compare(keyA, keyB, 16) < 0);

    // Truncated prefixes that are equal: the full row comparator resolves the tie later.
    byte[] samePrefix = new byte[16];
    Arrays.fill(samePrefix, (byte) 0x11);
    AppendWriteFunctionWithContinuousSort.SortKey truncatedA =
        AppendWriteFunctionWithContinuousSort.SortKey.create(
            MemorySegmentFactory.wrap(samePrefix.clone()), 16, record, 2L);
    AppendWriteFunctionWithContinuousSort.SortKey truncatedB =
        AppendWriteFunctionWithContinuousSort.SortKey.create(
            MemorySegmentFactory.wrap(samePrefix.clone()), 16, record, 3L);
    assertEquals(0, AppendWriteFunctionWithContinuousSort.SortKey.compare(truncatedA, truncatedB, 16));

    // Keys longer than 16 bytes keep the copied byte-array fallback.
    assertFalse(AppendWriteFunctionWithContinuousSort.SortKey.isInline(17));
    byte[] longA = new byte[17];
    byte[] longB = new byte[17];
    longA[16] = 0x01;
    longB[16] = 0x02;
    AppendWriteFunctionWithContinuousSort.SortKey fallbackA =
        AppendWriteFunctionWithContinuousSort.SortKey.create(MemorySegmentFactory.wrap(longA), 17, record, 0L);
    AppendWriteFunctionWithContinuousSort.SortKey fallbackB =
        AppendWriteFunctionWithContinuousSort.SortKey.create(MemorySegmentFactory.wrap(longB), 17, record, 1L);
    assertNotNull(fallbackA.keySegment);
    assertTrue(AppendWriteFunctionWithContinuousSort.SortKey.compare(fallbackA, fallbackB, 17) < 0);
  }

  @ParameterizedTest
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  public void testEqualPrefixesNullsAndTies(boolean objectReuse, boolean flushOnCheckpoint) throws Exception {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_KEYS, "name");
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 5L);
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 2);

    List<RowData> inputData = Arrays.asList(
        createRowData("uuid1", "customer_prefix_B", 10, "1970-01-01 00:00:01.123", "p1"),
        createRowData("uuid2", "customer_prefix_A", 10, "1970-01-01 00:00:01.124", "p1"),
        createRowData("uuid3", "customer_prefix_A", 10, "1970-01-01 00:00:01.125", "p1"),
        createNullableRowData("uuid4", null, 10, "1970-01-01 00:00:01.126", "p1"),
        createRowData("uuid5", "customer_prefix_AA", 20, "1970-01-01 00:00:01.127", "p1"),
        createRowData("uuid6", "customer_prefix_A", 5, "1970-01-01 00:00:01.128", "p1"),
        createRowData("uuid7", "custom", 1, "1970-01-01 00:00:01.129", "p1"));

    writeAndCommit(objectReuse, flushOnCheckpoint, inputData);

    List<GenericRecord> result = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(7, result.size());
    List<String> actualUuids = result.stream().map(record -> record.get("uuid").toString())
        .collect(Collectors.toList());
    // With capacity 5 the writer drains uuid2/uuid3 when uuid6 arrives, so the smaller
    // key of uuid7 can only lead the remaining batch. Both flush paths end with the same
    // drain order; checkpoint(1) and endInput() only differ in when the tail is flushed.
    List<String> expectedUuids = Arrays.asList(
        "uuid2", "uuid3", "uuid7", "uuid6", "uuid5", "uuid1", "uuid4");
    assertEquals(expectedUuids, actualUuids);
  }

  @ParameterizedTest
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  public void testShortPrefixWithNullsAndTies(boolean objectReuse, boolean flushOnCheckpoint) throws Exception {
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_KEYS, "age");
    this.conf.set(FlinkOptions.WRITE_BUFFER_SIZE, 4L);
    this.conf.set(FlinkOptions.WRITE_BUFFER_SORT_CONTINUOUS_DRAIN_SIZE, 2);

    List<RowData> inputData = Arrays.asList(
        createRowData("uuid1", "Name1", 5, "1970-01-01 00:00:01.123", "p1"),
        createNullableAgeRowData("uuid2", "Name2", null, "1970-01-01 00:00:01.124", "p1"),
        createRowData("uuid3", "Name3", 3, "1970-01-01 00:00:01.125", "p1"),
        createRowData("uuid4", "Name4", 5, "1970-01-01 00:00:01.126", "p1"),
        createRowData("uuid5", "Name5", 3, "1970-01-01 00:00:01.127", "p1"),
        createRowData("uuid6", "Name6", 1, "1970-01-01 00:00:01.128", "p1"));

    writeAndCommit(objectReuse, flushOnCheckpoint, inputData);

    List<GenericRecord> result = TestData.readAllData(new File(conf.get(FlinkOptions.PATH)), rowType, 1);
    assertEquals(6, result.size());
    List<String> actualUuids = result.stream().map(record -> record.get("uuid").toString())
        .collect(Collectors.toList());
    // With capacity 4 the writer drains uuid3 (age 3) and uuid1 (age 5, ahead of uuid4 by
    // insertion order) before uuid5/uuid6 arrive; the remaining rows flush at the end.
    List<String> expectedUuids = Arrays.asList(
        "uuid3", "uuid1", "uuid6", "uuid5", "uuid4", "uuid2");
    assertEquals(expectedUuids, actualUuids);
  }

  private void writeAndCommit(boolean objectReuse, boolean flushOnCheckpoint, List<RowData> inputData)
      throws Exception {
    TestWriteBase.TestHarness harness = objectReuse
        ? TestWriteBase.TestHarness.instance().preparePipelineWithObjectReuse(tempFile, conf)
        : TestWriteBase.TestHarness.instance().preparePipeline(tempFile, conf);
    if (objectReuse) {
      GenericRowData reusableRow = new GenericRowData(rowType.getFieldCount());
      for (RowData row : inputData) {
        for (int i = 0; i < row.getArity(); i++) {
          RowData.FieldGetter getter = RowData.createFieldGetter(rowType.getTypeAt(i), i);
          reusableRow.setField(i, getter.getFieldOrNull(row));
        }
        harness.consume(Arrays.asList(reusableRow));
      }
    } else {
      harness.consume(inputData);
    }
    // checkpoint(1) drains the whole tree; endInput() flushes pending rows. Exercise the
    // two flush paths independently of object reuse.
    if (flushOnCheckpoint) {
      harness.checkpoint(1).endInput();
    } else {
      harness.endInput();
    }
  }

  private GenericRowData createNullableRowData(
      String uuid, String name, int age, String timestamp, String partition) {
    GenericRowData row = new GenericRowData(5);
    row.setField(0, StringData.fromString(uuid));
    row.setField(1, name == null ? null : StringData.fromString(name));
    row.setField(2, age);
    row.setField(3, TimestampData.fromTimestamp(Timestamp.valueOf(timestamp)));
    row.setField(4, StringData.fromString(partition));
    return row;
  }

  private GenericRowData createNullableAgeRowData(
      String uuid, String name, Integer age, String timestamp, String partition) {
    GenericRowData row = new GenericRowData(5);
    row.setField(0, StringData.fromString(uuid));
    row.setField(1, StringData.fromString(name));
    row.setField(2, age);
    row.setField(3, TimestampData.fromTimestamp(Timestamp.valueOf(timestamp)));
    row.setField(4, StringData.fromString(partition));
    return row;
  }

  private GenericRowData createRowData(String uuid, String name, int age, String timestamp, String partition) {
    return GenericRowData.of(StringData.fromString(uuid), StringData.fromString(name),
        age, TimestampData.fromTimestamp(Timestamp.valueOf(timestamp)), StringData.fromString(partition));
  }
}
