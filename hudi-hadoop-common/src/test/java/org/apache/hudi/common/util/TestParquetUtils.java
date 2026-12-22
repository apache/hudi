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

package org.apache.hudi.common.util;

import org.apache.hudi.avro.HoodieAvroWriteSupport;
import org.apache.hudi.common.bloom.BloomFilter;
import org.apache.hudi.common.bloom.BloomFilterFactory;
import org.apache.hudi.common.bloom.BloomFilterTypeCode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.keygen.BaseKeyGenerator;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.schema.HoodieSchemaUtils.METADATA_FIELD_SCHEMA;
import static org.apache.hudi.metadata.HoodieIndexVersion.V1;
import static org.apache.hudi.metadata.HoodieIndexVersion.V2;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests parquet utils.
 */
public class TestParquetUtils extends HoodieCommonTestHarness {

  // AvroReadSupport.AVRO_READ_SCHEMA is private in the parquet-avro versions Hudi builds against.
  private static final String AVRO_READ_SCHEMA_KEY = "parquet.avro.read.schema";

  private ParquetUtils parquetUtils;

  public static List<Arguments> bloomFilterTypeCodes() {
    return Arrays.asList(
        Arguments.of(BloomFilterTypeCode.SIMPLE.name()),
        Arguments.of(BloomFilterTypeCode.DYNAMIC_V0.name())
    );
  }

  @BeforeEach
  public void setup() {
    initPath();
    parquetUtils = new ParquetUtils();
  }

  @ParameterizedTest
  @MethodSource("bloomFilterTypeCodes")
  public void testHoodieWriteSupport(String typeCode) throws Exception {
    List<String> rowKeys = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
      rowKeys.add(UUID.randomUUID().toString());
    }

    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    writeParquetFile(typeCode, filePath, rowKeys);

    // Read and verify
    List<String> rowKeysInFile = new ArrayList<>(parquetUtils.readRowKeys(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath)));
    Collections.sort(rowKeysInFile);
    Collections.sort(rowKeys);

    assertEquals(rowKeys, rowKeysInFile, "Did not read back the expected list of keys");
    BloomFilter filterInFile = parquetUtils.readBloomFilterFromMetadata(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath));
    for (String rowKey : rowKeys) {
      assertTrue(filterInFile.mightContain(rowKey), "key should be found in bloom filter");
    }
  }

  @Test
  void testReadColumnStatsAndCodecs() throws Exception {
    String filePath = Paths.get(basePath, "codecs.parquet").toUri().toString();
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, Arrays.asList("a", "b", "c"));
    HoodieStorage storage = HoodieTestUtils.getStorage(filePath);
    Pair<List<HoodieColumnRangeMetadata<Comparable>>, Set<String>> statsAndCodecs = parquetUtils.readColumnStatsAndCodecs(
        storage, new StoragePath(filePath), HoodieRecord.RECORD_KEY_METADATA_FIELD, V1);
    assertEquals(Collections.singleton("GZIP"), statsAndCodecs.getRight());
    assertEquals(1, statsAndCodecs.getLeft().size());
    HoodieColumnRangeMetadata<Comparable> keyStats = statsAndCodecs.getLeft().get(0);
    assertEquals(HoodieRecord.RECORD_KEY_METADATA_FIELD, keyStats.getColumnName());
    assertEquals("a", keyStats.getMinValue().toString());
    assertEquals("c", keyStats.getMaxValue().toString());
    assertEquals(3, keyStats.getValueCount());
    // the stats match those read on their own
    assertEquals(parquetUtils.readColumnStatsFromMetadata(storage, new StoragePath(filePath),
        Collections.singletonList(HoodieRecord.RECORD_KEY_METADATA_FIELD), V1), statsAndCodecs.getLeft());
    Pair<List<HoodieColumnRangeMetadata<Comparable>>, Set<String>> missing = parquetUtils.readColumnStatsAndCodecs(
        storage, new StoragePath(filePath), "missing_column", V1);
    assertTrue(missing.getLeft().isEmpty());
    assertTrue(missing.getRight().isEmpty());
  }

  @Test
  public void testReadRowKeysFromFileWithoutRecordKeys() throws Exception {
    // a file written outside Hudi has no record key column, so each row is keyed by the relative file path and row position
    List<String> rowKeys = Arrays.asList("a", "b", "c");
    HoodieSchema schema = getSchemaWithFields(Collections.singletonList("id"));
    String filePath = Paths.get(basePath, "2024", "external.parquet").toUri().toString();
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, rowKeys, schema, false, "", false, "id", null);

    Set<String> generatedKeys = parquetUtils.readRowKeys(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath), new StoragePath(basePath));
    assertEquals(new HashSet<>(Arrays.asList("2024/external.parquet_0", "2024/external.parquet_1", "2024/external.parquet_2")), generatedKeys);

    // the keys stream out in row order
    List<String> streamedKeys = new ArrayList<>();
    try (ClosableIterator<String> rowKeyIterator = parquetUtils.getRowKeyIterator(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath), new StoragePath(basePath))) {
      rowKeyIterator.forEachRemaining(streamedKeys::add);
    }
    assertEquals(Arrays.asList("2024/external.parquet_0", "2024/external.parquet_1", "2024/external.parquet_2"), streamedKeys);

    Set<Pair<String, Long>> filtered = parquetUtils.filterRowKeys(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath), new StoragePath(basePath), Collections.singleton("2024/external.parquet_1"));
    assertEquals(Collections.singleton(Pair.of("2024/external.parquet_1", 1L)), filtered);

    // without the table base path the missing record key is an error
    HoodieException missingKey = assertThrows(HoodieException.class,
        () -> parquetUtils.readRowKeys(HoodieTestUtils.getStorage(filePath), new StoragePath(filePath)));
    assertTrue(missingKey.getMessage().startsWith("Record key is missing in row 0 of "));
  }

  /**
   * The reads given the file length return what the reads given only the file path return, also when the recorded
   * length is wrong.
   */
  @ParameterizedTest
  @ValueSource(doubles = {1.0, 2.0, 0.9})
  void testReadsWithKnownFileLength(double recordedLengthRatio) throws Exception {
    List<String> rowKeys = new ArrayList<>();
    Set<String> filter = new HashSet<>();
    for (int i = 0; i < 100; i++) {
      String rowKey = String.format("key%03d", i);
      rowKeys.add(rowKey);
      if (i % 10 == 0) {
        filter.add(rowKey);
      }
    }
    filter.add("missing");
    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    writeParquetFile(BloomFilterTypeCode.DYNAMIC_V0.name(), filePath, rowKeys);
    HoodieStorage storage = HoodieTestUtils.getStorage(filePath);
    StoragePath path = new StoragePath(filePath);
    StoragePathInfo actualPathInfo = storage.getPathInfo(path);
    StoragePathInfo pathInfo = new StoragePathInfo(path, (long) (actualPathInfo.getLength() * recordedLengthRatio),
        false, (short) 0, 0, 0);

    assertEquals(parquetUtils.readBloomFilterFromMetadata(storage, path).serializeToString(),
        parquetUtils.readBloomFilterFromMetadata(storage, pathInfo).serializeToString());
    assertArrayEquals(new String[] {"key000", "key099"}, parquetUtils.readMinMaxRecordKeys(storage, pathInfo));
    Set<Pair<String, Long>> filtered = parquetUtils.filterRowKeys(storage, pathInfo, filter);
    assertEquals(parquetUtils.filterRowKeys(storage, path, filter), filtered);
    assertEquals(filter.size() - 1, filtered.size());
    assertEquals(readKeysWithPositions(parquetUtils.fetchRecordKeysWithPositions(storage, path, Option.empty(), Option.of("p1"))),
        readKeysWithPositions(parquetUtils.fetchRecordKeysWithPositions(storage, pathInfo, Option.empty(), Option.of("p1"))));
  }

  private static List<Pair<HoodieKey, Long>> readKeysWithPositions(ClosableIterator<Pair<HoodieKey, Long>> iterator) {
    List<Pair<HoodieKey, Long>> keys = new ArrayList<>();
    try (ClosableIterator<Pair<HoodieKey, Long>> it = iterator) {
      it.forEachRemaining(keys::add);
    }
    assertEquals(100, keys.size());
    return keys;
  }

  @ParameterizedTest
  @MethodSource("bloomFilterTypeCodes")
  public void testFilterParquetRowKeys(String typeCode) throws Exception {
    List<String> rowKeys = new ArrayList<>();
    Set<String> filter = new HashSet<>();
    for (int i = 0; i < 1000; i++) {
      String rowKey = UUID.randomUUID().toString();
      rowKeys.add(rowKey);
      if (i % 100 == 0) {
        filter.add(rowKey);
      }
    }

    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    writeParquetFile(typeCode, filePath, rowKeys);

    // Read and verify
    Set<Pair<String, Long>> filtered = parquetUtils.filterRowKeys(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath), filter);

    assertEquals(filter.size(), filtered.size(), "Filtered count does not match");

    for (Pair<String, Long> rowKeyAndPosition : filtered) {
      assertTrue(filter.contains(rowKeyAndPosition.getLeft()), "filtered key must be in the given filter");
    }
  }

  @ParameterizedTest
  @MethodSource("bloomFilterTypeCodes")
  public void testFetchRecordKeyPartitionPathFromParquet(String typeCode) throws Exception {
    List<String> rowKeys = new ArrayList<>();
    List<HoodieKey> expected = new ArrayList<>();
    String partitionPath = "path1";
    for (int i = 0; i < 1000; i++) {
      String rowKey = UUID.randomUUID().toString();
      rowKeys.add(rowKey);
      expected.add(new HoodieKey(rowKey, partitionPath));
    }

    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    HoodieSchema schema = HoodieSchemaUtils.getRecordKeyPartitionPathSchema();
    writeParquetFile(typeCode, filePath, rowKeys, schema, true, partitionPath);

    // Read and verify
    List<Pair<HoodieKey, Long>> fetchedRows = new ArrayList<>();
    try (ClosableIterator<Pair<HoodieKey, Long>> iter = parquetUtils.fetchRecordKeysWithPositions(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath))) {
      while (iter.hasNext()) {
        fetchedRows.add(iter.next());
      }
    }
    assertEquals(rowKeys.size(), fetchedRows.size(), "Total count does not match");

    for (Pair<HoodieKey, Long> entry : fetchedRows) {
      assertTrue(expected.contains(entry.getLeft()), "Record key must be in the given filter");
    }
  }

  @Test
  public void testFetchRecordKeyPartitionPathVirtualKeysFromParquet() throws Exception {
    List<String> rowKeys = new ArrayList<>();
    List<HoodieKey> expected = new ArrayList<>();
    String partitionPath = "path1";
    for (int i = 0; i < 1000; i++) {
      String rowKey = UUID.randomUUID().toString();
      rowKeys.add(rowKey);
      expected.add(new HoodieKey(rowKey, partitionPath));
    }

    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    HoodieSchema schema = getSchemaWithFields(Arrays.asList(new String[] {"abc", "def"}));
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, rowKeys, schema, true, partitionPath,
        false, "abc", "def");

    // Read and verify
    List<Pair<HoodieKey, Long>> fetchedRows = new ArrayList<>();
    try (ClosableIterator<Pair<HoodieKey, Long>> iter = parquetUtils.fetchRecordKeysWithPositions(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath),
        Option.of(new TestBaseKeyGen("abc", "def")), Option.empty())) {
      while (iter.hasNext()) {
        fetchedRows.add(iter.next());
      }
    }
    assertEquals(rowKeys.size(), fetchedRows.size(), "Total count does not match");

    for (Pair<HoodieKey, Long> entry : fetchedRows) {
      assertTrue(expected.contains(entry.getLeft()), "Record key must be in the given filter");
    }
  }

  @Test
  public void testReadCounts() throws Exception {
    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    List<String> rowKeys = new ArrayList<>();
    for (int i = 0; i < 123; i++) {
      rowKeys.add(UUID.randomUUID().toString());
    }
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, rowKeys);

    assertEquals(123, parquetUtils.getRowCount(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath)));
  }

  @Test
  public void testReadAvroRecordsLeavesCallerConfUntouched() throws Exception {
    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    HoodieSchema fileSchema = getSchemaWithFields(
        Arrays.asList(HoodieRecord.RECORD_KEY_METADATA_FIELD, HoodieRecord.PARTITION_PATH_METADATA_FIELD));
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, Arrays.asList("k1", "k2"), fileSchema, true, "p1");
    HoodieSchema evolvedSchema = getSchemaWithFields(
        Arrays.asList(HoodieRecord.RECORD_KEY_METADATA_FIELD, HoodieRecord.PARTITION_PATH_METADATA_FIELD, "extra_field"));
    HoodieSchema keyOnlySchema = getSchemaWithFields(Collections.singletonList(HoodieRecord.RECORD_KEY_METADATA_FIELD));

    // One storage, so every read sees the same Configuration, like readers sharing a SparkContext's.
    HoodieStorage storage = HoodieTestUtils.getStorage(filePath);
    StoragePath storagePath = new StoragePath(filePath);
    Configuration conf = storage.getConf().unwrapAs(Configuration.class);

    // A read with a schema applies it to its own records only.
    List<GenericRecord> evolved = parquetUtils.readAvroRecords(storage, storagePath, evolvedSchema);
    assertEquals(2, evolved.size());
    assertEquals(3, evolved.get(0).getSchema().getFields().size());
    assertNull(conf.get(AVRO_READ_SCHEMA_KEY));

    // A schema-less read uses the file schema even if another caller left a read schema or projection behind.
    AvroReadSupport.setAvroReadSchema(conf, keyOnlySchema.toAvroSchema());
    AvroReadSupport.setRequestedProjection(conf, keyOnlySchema.toAvroSchema());
    List<GenericRecord> full = parquetUtils.readAvroRecords(storage, storagePath);
    assertEquals(2, full.size());
    assertEquals(2, full.get(0).getSchema().getFields().size());
    assertEquals("p1", String.valueOf(full.get(0).get(HoodieRecord.PARTITION_PATH_METADATA_FIELD)));
    assertEquals(keyOnlySchema.toAvroSchema().toString(), conf.get(AVRO_READ_SCHEMA_KEY));

    // A read with a schema ignores the stale projection too, so stored fields are read rather than defaulted.
    List<GenericRecord> evolvedAfterStale = parquetUtils.readAvroRecords(storage, storagePath, evolvedSchema);
    assertEquals(2, evolvedAfterStale.size());
    assertEquals(3, evolvedAfterStale.get(0).getSchema().getFields().size());
    assertEquals("p1", String.valueOf(evolvedAfterStale.get(0).get(HoodieRecord.PARTITION_PATH_METADATA_FIELD)));
  }

  @Test
  public void testReadColumnStatsFromMetadata() throws Exception {
    List<Pair<Pair<String, String>, Boolean>> valueList = new ArrayList<>();
    String minKey = "z";
    String maxKey = "0";
    String minValue = "z";
    String maxValue = "0";
    int nullValueCount = 0;
    int totalCount = 1000;
    String partitionPath = "path1";
    for (int i = 0; i < totalCount; i++) {
      boolean nullifyData = i % 3 == 0;
      String rowKey = UUID.randomUUID().toString();
      String value = String.valueOf(i);
      valueList.add(Pair.of(Pair.of(rowKey, value), nullifyData));
      minKey = (minKey.compareTo(rowKey) > 0) ? rowKey : minKey;
      maxKey = (maxKey.compareTo(rowKey) < 0) ? rowKey : maxKey;

      if (nullifyData) {
        nullValueCount++;
      } else {
        minValue = (minValue.compareTo(value) > 0) ? value : minValue;
        maxValue = (maxValue.compareTo(value) < 0) ? value : maxValue;
      }
    }

    String fileName = "test.parquet";
    String filePath = new StoragePath(basePath, fileName).toString();
    String recordKeyField = "id";
    String partitionPathField = "partition";
    String dataField = "data";
    HoodieSchema schema = getSchema(recordKeyField, partitionPathField, dataField);

    BloomFilter filter = BloomFilterFactory
        .createBloomFilter(1000, 0.0001, 10000, BloomFilterTypeCode.SIMPLE.name());
    HoodieAvroWriteSupport writeSupport =
        new HoodieAvroWriteSupport(new AvroSchemaConverter().convert(schema.toAvroSchema()), schema, Option.of(filter), new Properties());
    try (ParquetWriter writer = new ParquetWriter(new Path(filePath), writeSupport, CompressionCodecName.GZIP,
        120 * 1024 * 1024, ParquetWriter.DEFAULT_PAGE_SIZE)) {
      valueList.forEach(entry -> {
        GenericRecord rec = new GenericData.Record(schema.toAvroSchema());
        rec.put(recordKeyField, entry.getLeft().getLeft());
        rec.put(partitionPathField, partitionPath);
        if (entry.getRight()) {
          rec.put(dataField, null);
        } else {
          rec.put(dataField, entry.getLeft().getRight());
        }
        try {
          writer.write(rec);
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
        writeSupport.add(entry.getLeft().getLeft());
      });
    }

    List<String> columnList = new ArrayList<>();
    columnList.add(recordKeyField);
    columnList.add(partitionPathField);
    columnList.add(dataField);

    List<HoodieColumnRangeMetadata<Comparable>> columnRangeMetadataList = parquetUtils.readColumnStatsFromMetadata(
            HoodieTestUtils.getStorage(filePath), new StoragePath(filePath), columnList, V1)
        .stream()
        .sorted(Comparator.comparing(HoodieColumnRangeMetadata::getColumnName))
        .collect(Collectors.toList());
    assertEquals(3, columnRangeMetadataList.size(), "Should return column stats of 3 columns");
    validateColumnRangeMetadata(columnRangeMetadataList.get(0),
        fileName, dataField, minValue, maxValue, nullValueCount, totalCount);
    validateColumnRangeMetadata(columnRangeMetadataList.get(1),
        fileName, recordKeyField, minKey, maxKey, 0, totalCount);
    validateColumnRangeMetadata(columnRangeMetadataList.get(2),
        fileName, partitionPathField, partitionPath, partitionPath, 0, totalCount);
  }

  /**
   * Parquet reads no min / max for a FLOAT / DOUBLE chunk holding NaN, and writes no statistics at all, null count
   * included, for a chunk whose min and max reach 4 KB together. The values of such a chunk are unknown.
   */
  @ParameterizedTest
  @MethodSource("columnChunksWithoutStatistics")
  public void testReadColumnStatsOfChunkWithoutStatistics(HoodieSchemaType type, List<Object> values) throws Exception {
    HoodieColumnRangeMetadata<Comparable> range = writeAndReadColumnStats(type, values);
    assertFalse(range.hasStats());
    assertNull(range.getMinValue());
    assertNull(range.getMaxValue());
    assertEquals(values.size(), range.getValueCount());
  }

  private static Stream<Arguments> columnChunksWithoutStatistics() {
    String longValue = String.join("", Collections.nCopies(4095, "Y"));
    return Stream.of(
        Arguments.of(HoodieSchemaType.DOUBLE, Arrays.asList(300.0, Double.NaN, 301.0)),
        Arguments.of(HoodieSchemaType.DOUBLE, Arrays.asList(Double.NaN, Double.NaN)),
        Arguments.of(HoodieSchemaType.FLOAT, Arrays.asList(1.0f, null, Float.NaN)),
        Arguments.of(HoodieSchemaType.STRING, Arrays.asList("Y", longValue)),
        Arguments.of(HoodieSchemaType.STRING, Arrays.asList("Y", null, longValue)));
  }

  /**
   * Parquet keeps the null count but drops the min / max of a column with an undefined sort order, for ex INT96:
   * the values of a chunk holding a non-null value are unknown.
   */
  @Test
  public void testReadColumnStatsOfChunkWithUndefinedSortOrder() throws Exception {
    String filePath = writeInt96File("message rec { optional int96 v; }",
        groups -> Arrays.asList(
            groups.newGroup().append("v", new NanoTime(2460000, 1L)),
            groups.newGroup(),
            groups.newGroup().append("v", new NanoTime(2460001, 2L))));
    HoodieColumnRangeMetadata<Comparable> range = readColumnStats(filePath);
    assertFalse(range.hasStats());
    assertNull(range.getMinValue());
    assertNull(range.getMaxValue());
    assertEquals(3L, range.getValueCount());
  }

  /**
   * Index version 2 has no value type for INT96: the column is left out, and the other columns keep their statistics.
   */
  @Test
  public void testReadColumnStatsWithInt96ColumnAtIndexVersion2() throws Exception {
    String filePath = writeInt96File("message rec { optional int96 v; optional int32 w; }",
        groups -> Arrays.asList(
            groups.newGroup().append("v", new NanoTime(2460000, 1L)).append("w", 2),
            groups.newGroup().append("v", new NanoTime(2460001, 2L)).append("w", 5)));
    List<HoodieColumnRangeMetadata<Comparable>> ranges = parquetUtils.readColumnStatsFromMetadata(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath), Arrays.asList("v", "w"), V2);
    assertEquals(1, ranges.size());
    assertEquals("w", ranges.get(0).getColumnName());
    assertEquals(2, ranges.get(0).getMinValue());
    assertEquals(5, ranges.get(0).getMaxValue());
  }

  @Test
  public void testReadColumnStatsOfBoundedOrNullOnlyChunk() throws Exception {
    // Still bounded: min "Y" and max together stay below 4 KB
    HoodieColumnRangeMetadata<Comparable> strings = writeAndReadColumnStats(HoodieSchemaType.STRING,
        Arrays.asList("Y", null, String.join("", Collections.nCopies(4094, "Y"))));
    assertTrue(strings.hasStats());
    assertEquals("Y", strings.getMinValue());
    assertEquals(String.join("", Collections.nCopies(4094, "Y")), strings.getMaxValue());
    assertEquals(1L, strings.getNullCount());

    for (HoodieSchemaType type : Arrays.asList(HoodieSchemaType.DOUBLE, HoodieSchemaType.STRING)) {
      HoodieColumnRangeMetadata<Comparable> nulls = writeAndReadColumnStats(type, Arrays.asList(null, null));
      assertTrue(nulls.hasStats());
      assertNull(nulls.getMinValue());
      assertNull(nulls.getMaxValue());
      assertEquals(2L, nulls.getNullCount());
      assertEquals(2L, nulls.getValueCount());
    }
  }

  private String writeInt96File(String messageType, Function<SimpleGroupFactory, List<Group>> rows) throws Exception {
    MessageType schema = MessageTypeParser.parseMessageType(messageType);
    String filePath = new StoragePath(basePath, UUID.randomUUID() + ".parquet").toString();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(filePath)).withType(schema).build()) {
      for (Group row : rows.apply(new SimpleGroupFactory(schema))) {
        writer.write(row);
      }
    }
    return filePath;
  }

  private HoodieColumnRangeMetadata<Comparable> writeAndReadColumnStats(HoodieSchemaType type, List<Object> values) throws Exception {
    HoodieSchema schema = HoodieSchema.createRecord("rec", "", "", false, Collections.singletonList(
        HoodieSchemaField.of("v", HoodieSchema.createNullable(type), "", HoodieSchema.NULL_VALUE)));
    String filePath = new StoragePath(basePath, UUID.randomUUID() + ".parquet").toString();
    HoodieAvroWriteSupport writeSupport = new HoodieAvroWriteSupport(
        new AvroSchemaConverter().convert(schema.toAvroSchema()), schema, Option.empty(), new Properties());
    try (ParquetWriter writer = new ParquetWriter(new Path(filePath), writeSupport, CompressionCodecName.GZIP,
        120 * 1024 * 1024, ParquetWriter.DEFAULT_PAGE_SIZE)) {
      for (Object value : values) {
        GenericRecord rec = new GenericData.Record(schema.toAvroSchema());
        rec.put("v", value);
        writer.write(rec);
      }
    }
    return readColumnStats(filePath);
  }

  private HoodieColumnRangeMetadata<Comparable> readColumnStats(String filePath) {
    List<HoodieColumnRangeMetadata<Comparable>> ranges = parquetUtils.readColumnStatsFromMetadata(
        HoodieTestUtils.getStorage(filePath), new StoragePath(filePath), Collections.singletonList("v"), V1);
    assertEquals(1, ranges.size());
    return ranges.get(0);
  }

  private HoodieSchema getSchema(String recordKeyField, String partitionPathField, String dataField) {
    List<HoodieSchemaField> toBeAddedFields = new ArrayList<>(3);

    HoodieSchemaField recordKeySchemaField =
        HoodieSchemaField.of(recordKeyField, HoodieSchema.createNullable(HoodieSchemaType.STRING), "", HoodieSchema.NULL_VALUE);
    HoodieSchemaField partitionPathSchemaField =
        HoodieSchemaField.of(partitionPathField, HoodieSchema.createNullable(HoodieSchemaType.STRING), "", HoodieSchema.NULL_VALUE);
    HoodieSchemaField dataSchemaField =
        HoodieSchemaField.of(dataField, HoodieSchema.createNullable(HoodieSchemaType.STRING), "", HoodieSchema.NULL_VALUE);

    toBeAddedFields.add(recordKeySchemaField);
    toBeAddedFields.add(partitionPathSchemaField);
    toBeAddedFields.add(dataSchemaField);
    return HoodieSchema.createRecord("HoodieRecord", "", "", false, toBeAddedFields);
  }

  private void validateColumnRangeMetadata(HoodieColumnRangeMetadata metadata,
                                           String filePath,
                                           String columnName,
                                           String minValue,
                                           String maxValue,
                                           long nullCount,
                                           long valueCount) {
    assertEquals(filePath, metadata.getFilePath(), "File path does not match");
    assertEquals(columnName, metadata.getColumnName(), "Column name does not match");
    assertEquals(minValue, metadata.getMinValue(), "Min value does not match");
    assertEquals(maxValue, metadata.getMaxValue(), "Max value does not match");
    assertEquals(nullCount, metadata.getNullCount(), "Null count does not match");
    assertEquals(valueCount, metadata.getValueCount(), "Value count does not match");
  }

  private void writeParquetFile(String typeCode, String filePath, List<String> rowKeys) throws Exception {
    writeParquetFile(typeCode, filePath, rowKeys, HoodieSchemaUtils.getRecordKeySchema(), false, "");
  }

  private void writeParquetFile(String typeCode, String filePath, List<String> rowKeys, HoodieSchema schema, boolean addPartitionPathField, String partitionPath) throws Exception {
    writeParquetFile(typeCode, filePath, rowKeys, schema, addPartitionPathField, partitionPath,
        true, null, null);
  }

  private void writeParquetFile(String typeCode, String filePath, List<String> rowKeys, HoodieSchema schema, boolean addPartitionPathField, String partitionPathValue,
                                boolean useMetaFields, String recordFieldName, String partitionFieldName) throws Exception {
    // Write out a parquet file
    BloomFilter filter = BloomFilterFactory
        .createBloomFilter(1000, 0.0001, 10000, typeCode);
    HoodieAvroWriteSupport writeSupport =
        new HoodieAvroWriteSupport(new AvroSchemaConverter().convert(schema.toAvroSchema()), schema, Option.of(filter), new Properties());
    ParquetWriter writer = new ParquetWriter(new Path(filePath), writeSupport, CompressionCodecName.GZIP,
        120 * 1024 * 1024, ParquetWriter.DEFAULT_PAGE_SIZE);
    for (String rowKey : rowKeys) {
      GenericRecord rec = new GenericData.Record(schema.toAvroSchema());
      rec.put(useMetaFields ? HoodieRecord.RECORD_KEY_METADATA_FIELD : recordFieldName, rowKey);
      if (addPartitionPathField) {
        rec.put(useMetaFields ? HoodieRecord.PARTITION_PATH_METADATA_FIELD : partitionFieldName, partitionPathValue);
      }
      writer.write(rec);
      writeSupport.add(rowKey);
    }
    writer.close();
  }

  private static HoodieSchema getSchemaWithFields(List<String> fields) {
    List<HoodieSchemaField> toBeAddedFields = new ArrayList<>(fields.size());
    for (String field: fields) {
      HoodieSchemaField schemaField =
          HoodieSchemaField.of(field, METADATA_FIELD_SCHEMA, "", HoodieSchema.NULL_VALUE);
      toBeAddedFields.add(schemaField);
    }
    return HoodieSchema.createRecord("HoodieRecordKey", "", "", false, toBeAddedFields);
  }

  class TestBaseKeyGen extends BaseKeyGenerator {

    private String recordKeyField;
    private String partitionField;

    public TestBaseKeyGen(String recordKeyField, String partitionField) {
      super(new TypedProperties());
      this.recordKeyField = recordKeyField;
      this.partitionField = partitionField;
    }

    @Override
    public String getRecordKey(GenericRecord record) {
      return record.get(recordKeyField).toString();
    }

    @Override
    public String getPartitionPath(GenericRecord record) {
      return record.get(partitionField).toString();
    }

    @Override
    public List<String> getRecordKeyFieldNames() {
      return Arrays.asList(new String[]{recordKeyField});
    }

    @Override
    public List<String> getPartitionPathFields() {
      return Arrays.asList(new String[]{partitionField});
    }
  }

  @Test
  public void testReadMessageTypeHash() throws Exception {
    // Given: Create a parquet file with a specific schema
    List<String> rowKeys = Arrays.asList("row1", "row2", "row3");
    String filePath = Paths.get(basePath, "test_schema_hash.parquet").toUri().toString();
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, rowKeys);
    
    StoragePath storagePath = new StoragePath(filePath);
    
    // When: Reading schema hash
    Integer schemaHash = ParquetUtils.readSchemaHash(HoodieTestUtils.getStorage(filePath), storagePath);
    
    // Then: Should return a valid hash
    assertTrue(schemaHash != null, "Schema hash should not be null");
    assertTrue(schemaHash != 0, "Schema hash should not be zero (default error value)");
    
    // Verify consistency - reading same file should return same hash
    Integer secondRead = ParquetUtils.readSchemaHash(HoodieTestUtils.getStorage(filePath), storagePath);
    assertEquals(schemaHash, secondRead, "Schema hash should be consistent across reads");
  }

  @Test
  public void testReadMessageTypeHash_DifferentSchemas() throws Exception {
    // Given: Create two parquet files with different schemas
    List<String> rowKeys = Arrays.asList("row1", "row2");
    
    // File 1 with original schema
    String filePath1 = Paths.get(basePath, "test_schema1.parquet").toUri().toString();
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath1, rowKeys);
    
    // File 2 with extended schema (add a field)
    String filePath2 = Paths.get(basePath, "test_schema2.parquet").toUri().toString();
    writeParquetFileWithExtendedSchema(filePath2, rowKeys);
    
    // When: Reading schema hashes from both files
    Integer hash1 = ParquetUtils.readSchemaHash(HoodieTestUtils.getStorage(filePath1), new StoragePath(filePath1));
    Integer hash2 = ParquetUtils.readSchemaHash(HoodieTestUtils.getStorage(filePath2), new StoragePath(filePath2));
    
    // Then: Should have different hashes for different schemas
    assertTrue(hash1 != null && hash2 != null, "Both schema hashes should be valid");
    assertTrue(!hash1.equals(hash2), "Different schemas should have different hash codes");
  }

  @Test
  public void testReadMessageTypeHash_NonExistentFile() throws Exception {
    // Given: Non-existent file path
    StoragePath nonExistentPath = new StoragePath("/non/existent/file.parquet");
    
    // When: Reading schema hash from non-existent file
    Integer schemaHash = ParquetUtils.readSchemaHash(HoodieTestUtils.getStorage(basePath), nonExistentPath);
    
    // Then: Should return 0 (error default value)
    assertEquals(Integer.valueOf(0), schemaHash, "Non-existent file should return default error value 0");
  }

  @Test
  public void testReadSchemaHash_MatchesDirectSchemaRead() throws Exception {
    // Given: Create a parquet file
    List<String> rowKeys = Arrays.asList("row1", "row2", "row3");
    String filePath = Paths.get(basePath, "test_direct_schema.parquet").toUri().toString();
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, rowKeys);
    
    StoragePath storagePath = new StoragePath(filePath);
    
    // When: Reading schema hash vs direct schema read
    Integer schemaHashFromUtils = ParquetUtils.readSchemaHash(HoodieTestUtils.getStorage(filePath), storagePath);
    MessageType directSchema = parquetUtils.readMessageType(HoodieTestUtils.getStorage(filePath), storagePath);
    Integer directSchemaHash = directSchema.hashCode();
    
    // Then: Hash from utility method should match direct schema hash
    assertEquals(directSchemaHash, schemaHashFromUtils, 
        "Schema hash from utility should match direct schema.hashCode()");
  }

  private void writeParquetFileWithExtendedSchema(String filePath, List<String> rowKeys) throws Exception {
    // Create an extended schema with an additional field
    List<HoodieSchemaField> fields = new ArrayList<>(4);
    fields.add(HoodieSchemaField.of("_row_key", HoodieSchema.create(HoodieSchemaType.STRING), "", (Object) null));
    fields.add(HoodieSchemaField.of("time", HoodieSchema.create(HoodieSchemaType.LONG), "", (Object) null));
    fields.add(HoodieSchemaField.of("number", HoodieSchema.create(HoodieSchemaType.LONG), "", (Object) null));
    fields.add(HoodieSchemaField.of("extra_field", HoodieSchema.createNullable(HoodieSchemaType.STRING), "", HoodieSchema.NULL_VALUE)); // Additional field
    HoodieSchema extendedSchema = HoodieSchema.createRecord("record", "", "", false, fields);

    BloomFilter filter = BloomFilterFactory.createBloomFilter(1000, 0.0001, -1, BloomFilterTypeCode.SIMPLE.name());

    HoodieAvroWriteSupport writeSupport = new HoodieAvroWriteSupport(
        new AvroSchemaConverter().convert(extendedSchema.toAvroSchema()), extendedSchema, Option.of(filter), new Properties());

    ParquetWriter writer = new ParquetWriter(new Path(filePath), writeSupport, CompressionCodecName.GZIP,
        120 * 1024 * 1024, ParquetWriter.DEFAULT_PAGE_SIZE);

    for (String rowKey : rowKeys) {
      GenericRecord record = new GenericData.Record(extendedSchema.toAvroSchema());
      record.put("_row_key", rowKey);
      record.put("time", 1234567L);
      record.put("number", 12345L);
      record.put("extra_field", "extra_value"); // Set the extra field
      writer.write(record);
      writeSupport.add(rowKey);
    }
    writer.close();
  }

  @Test
  public void testReadParquetMetadata() throws Exception {
    List<String> rowKeys = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
      rowKeys.add(UUID.randomUUID().toString());
    }

    String filePath = Paths.get(basePath, "test.parquet").toUri().toString();
    writeParquetFile(BloomFilterTypeCode.SIMPLE.name(), filePath, rowKeys);

    ParquetMetadata metadata = parquetUtils.readMetadata(HoodieTestUtils.getStorage(filePath), new StoragePath(filePath));
    ParquetMetadata metadataWithSkipRowGroups = parquetUtils.readFileMetadataOnly(HoodieTestUtils.getStorage(filePath), new StoragePath(filePath));
    assertTrue(metadata.getFileMetaData() != null);
    assertTrue(metadataWithSkipRowGroups.getFileMetaData() != null);
    assertFalse(metadata.getBlocks().isEmpty());
    assertTrue(metadataWithSkipRowGroups.getBlocks().isEmpty());
  }
}
