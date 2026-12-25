/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.utilities.deltastreamer;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieSparkRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.OverwriteWithLatestAvroPayload;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness;
import org.apache.hudi.utilities.config.HoodieStreamerConfig;
import org.apache.hudi.utilities.streamer.SparkSampleWritesUtils;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.hudi.common.table.HoodieTableMetaClient.SAMPLE_WRITES_FOLDER_PATH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestSparkSampleWritesUtils extends SparkClientFunctionalTestHarness {

  private HoodieTestDataGenerator dataGen;
  private HoodieTableMetaClient metaClient;

  @BeforeEach
  public void setUp() throws IOException {
    dataGen = new HoodieTestDataGenerator(0xDEED);
    metaClient = getHoodieMetaClient(HoodieTableType.COPY_ON_WRITE);
  }

  @AfterEach
  public void tearDown() {
    dataGen.close();
  }

  /*
   * TODO remove this and fix parent class (HUDI-6042)
   */
  @Override
  public String basePath() {
    return tempDir.toAbsolutePath().toString();
  }

  @Test
  public void skipOverwriteRecordSizeEstimateWhenTimelineNonEmpty() throws Exception {
    String commitTime = HoodieTestTable.makeNewCommitTime();
    HoodieTestTable.of(metaClient).addCommit(commitTime);
    int originalRecordSize = 100;
    TypedProperties props = new TypedProperties();
    props.put(HoodieStreamerConfig.SAMPLE_WRITES_ENABLED.key(), "true");
    props.put(HoodieCompactionConfig.COPY_ON_WRITE_RECORD_SIZE_ESTIMATE.key(), String.valueOf(originalRecordSize));
    HoodieWriteConfig originalWriteConfig = HoodieWriteConfig.newBuilder()
        .withProperties(props)
        .withPath(basePath())
        .build();
    JavaRDD<HoodieRecord> records = jsc().parallelize(dataGen.generateInserts(commitTime, 1), 1);
    Option<HoodieWriteConfig> writeConfigOpt = SparkSampleWritesUtils.getWriteConfigWithRecordSizeEstimate(jsc(), Option.of(records), originalWriteConfig);
    assertFalse(writeConfigOpt.isPresent());
    assertEquals(originalRecordSize, originalWriteConfig.getCopyOnWriteRecordSizeEstimate(), "Original record size estimate should not be changed.");
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SIX", "NINE"})
  void overwriteRecordSizeEstimateForEmptyTable(HoodieTableVersion tableVersion) throws IOException {
    int originalRecordSize = 100;
    TypedProperties props = new TypedProperties();
    props.put(HoodieStreamerConfig.SAMPLE_WRITES_ENABLED.key(), "true");
    props.put(HoodieCompactionConfig.COPY_ON_WRITE_RECORD_SIZE_ESTIMATE.key(), String.valueOf(originalRecordSize));
    props.put(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), String.valueOf(tableVersion.versionCode()));
    HoodieWriteConfig originalWriteConfig = HoodieWriteConfig.newBuilder()
        .withProperties(props)
        .forTable("foo")
        .withPath(basePath())
        .withSchema(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA)
        .withWriteTableVersion(tableVersion.versionCode())
        .build();

    String commitTime = HoodieTestDataGenerator.getCommitTimeAtUTC(1);
    // Input spans multiple source partitions; the sample-writes table must still be non-partitioned.
    JavaRDD<HoodieRecord> records = jsc().parallelize(dataGen.generateInserts(commitTime, 2000), 2);
    Option<HoodieWriteConfig> writeConfigOpt = SparkSampleWritesUtils.getWriteConfigWithRecordSizeEstimate(jsc(), Option.of(records), originalWriteConfig);
    assertTrue(writeConfigOpt.isPresent());
    assertEquals(337.0, writeConfigOpt.get().getCopyOnWriteRecordSizeEstimate(), 10.0);
    assertSampleWritesNonPartitioned();
    assertSampleWritesShadowTableVersion(tableVersion);
  }

  @Test
  void byteLimitAdmitsOnlyTheFirstRecordWhenTiny() {
    List<HoodieRecord> input = dataGen.generateInserts(HoodieTestDataGenerator.getCommitTimeAtUTC(1), 2000);
    HoodieWriteConfig writeConfig = sampleWritesConfig(2000, 1L);

    List<HoodieRecord> samples = SparkSampleWritesUtils.takeSamples(jsc().parallelize(input, 2), writeConfig);

    assertEquals(recordKeys(input.subList(0, 1)), recordKeys(samples),
        "A 1-byte limit should still admit the first record and stop right after it.");
  }

  @Test
  void byteLimitStopsSamplingBeforeCountLimit() {
    List<HoodieRecord> input = dataGen.generateInserts(HoodieTestDataGenerator.getCommitTimeAtUTC(1), 2000);
    HoodieWriteConfig writeConfig = sampleWritesConfig(2000, 64 * 1024L);

    List<HoodieRecord> samples = SparkSampleWritesUtils.takeSamples(jsc().parallelize(input, 2), writeConfig);

    assertTrue(samples.size() > 1 && samples.size() < input.size(),
        "A 64 KB limit should stop sampling between 1 and 2000 records, but took " + samples.size() + ".");
    assertEquals(recordKeys(input.subList(0, samples.size())), recordKeys(samples),
        "Samples should be the leading records of the input, in order.");
  }

  @Test
  void byteLimitSamplesAboutMaxBytesOverRowSizeForLargeBinaryRows() {
    int rowBytes = 1024 * 1024;
    List<HoodieRecord> input = largeBinaryRecords(32, rowBytes);
    HoodieWriteConfig writeConfig = sampleWritesConfig(25000, 8L * rowBytes);

    List<HoodieRecord> samples = SparkSampleWritesUtils.takeSamples(jsc().parallelize(input, 2), writeConfig);

    // Each row is a little over 1 MB in memory, so the limit is crossed on the 8th row.
    assertTrue(samples.size() >= 7 && samples.size() <= 8,
        "An 8 MB limit over ~1 MB rows should sample about 8 records, but took " + samples.size() + ".");
    assertEquals(recordKeys(input.subList(0, samples.size())), recordKeys(samples));
  }

  @Test
  void defaultByteLimitBoundsLargeBinaryRows() {
    int rowBytes = 1024 * 1024;
    List<HoodieRecord> input = largeBinaryRecords(80, rowBytes);
    TypedProperties props = new TypedProperties();
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withProperties(props)
        .forTable("foo")
        .withPath(basePath())
        .build();

    List<HoodieRecord> samples = SparkSampleWritesUtils.takeSamples(jsc().parallelize(input, 2), writeConfig);

    // With nothing configured, the 64 MB default is crossed on the 64th ~1 MB row.
    assertTrue(samples.size() >= 63 && samples.size() <= 64,
        "The default limit should sample about 64 records of ~1 MB, but took " + samples.size() + ".");
  }

  @Test
  void countLimitStillAppliesWithByteLimit() {
    List<HoodieRecord> input = dataGen.generateInserts(HoodieTestDataGenerator.getCommitTimeAtUTC(1), 2000);
    HoodieWriteConfig writeConfig = sampleWritesConfig(300, Long.MAX_VALUE);

    List<HoodieRecord> samples = SparkSampleWritesUtils.takeSamples(jsc().parallelize(input, 2), writeConfig);

    assertEquals(recordKeys(input.subList(0, 300)), recordKeys(samples));
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, -1L})
  void byteLimitDisabledWhenNotPositive(long maxBytes) {
    List<HoodieRecord> input = dataGen.generateInserts(HoodieTestDataGenerator.getCommitTimeAtUTC(1), 2000);
    HoodieWriteConfig writeConfig = sampleWritesConfig(500, maxBytes);

    List<HoodieRecord> samples = SparkSampleWritesUtils.takeSamples(jsc().parallelize(input, 2), writeConfig);

    assertEquals(recordKeys(input.subList(0, 500)), recordKeys(samples),
        "A non-positive byte limit must leave sampling count-based.");
  }

  @Test
  void overwriteRecordSizeEstimateWithByteLimit() throws IOException {
    int originalRecordSize = 100;
    TypedProperties props = new TypedProperties();
    props.put(HoodieStreamerConfig.SAMPLE_WRITES_ENABLED.key(), "true");
    props.put(HoodieStreamerConfig.SAMPLE_WRITES_MAX_BYTES.key(), String.valueOf(512 * 1024));
    props.put(HoodieCompactionConfig.COPY_ON_WRITE_RECORD_SIZE_ESTIMATE.key(), String.valueOf(originalRecordSize));
    HoodieWriteConfig originalWriteConfig = HoodieWriteConfig.newBuilder()
        .withProperties(props)
        .forTable("foo")
        .withPath(basePath())
        .withSchema(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA)
        .build();

    String commitTime = HoodieTestDataGenerator.getCommitTimeAtUTC(1);
    JavaRDD<HoodieRecord> records = jsc().parallelize(dataGen.generateInserts(commitTime, 2000), 2);
    Option<HoodieWriteConfig> writeConfigOpt = SparkSampleWritesUtils.getWriteConfigWithRecordSizeEstimate(jsc(), Option.of(records), originalWriteConfig);
    assertTrue(writeConfigOpt.isPresent(), "A byte-limited sample should still produce a record size estimate.");
    // Not 337 as in the 2000-record test: the sample file's fixed footer (mostly the bloom filter) is spread over fewer records.
    assertTrue(writeConfigOpt.get().getCopyOnWriteRecordSizeEstimate() > originalRecordSize,
        "Estimated record size should be greater than original size.");
    assertSampleWritesNonPartitioned();
  }

  @Test
  void sharedAvroSchemaIsCountedOnce() {
    Schema schema = wideAvroSchema(500);
    List<HoodieRecord> input = wideAvroRecords(schema, 0, 1000);

    // Measured alone, each record is ~340 KB, mostly the shared schema, so 64 MB would stop near 200 records.
    List<HoodieRecord> samples = takeAll(input, 64L * 1024 * 1024);

    assertEquals(input.size(), samples.size(), "The shared schema should be counted once, not once per record.");
  }

  @Test
  void sharedSparkSchemaIsCountedOnce() {
    StructType schema = wideStructType(500);
    UnsafeProjection toUnsafeRow = UnsafeProjection.create(schema);
    List<HoodieRecord> input = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
      Object[] values = new Object[schema.size()];
      for (int c = 0; c < values.length; c++) {
        values[c] = UTF8String.fromString("v" + i + "_" + c);
      }
      input.add(new HoodieSparkRecord(new HoodieKey("key-" + i, ""), toUnsafeRow.apply(new GenericInternalRow(values)).copy(), schema, false));
    }

    List<HoodieRecord> samples = takeAll(input, 64L * 1024 * 1024);

    assertEquals(input.size(), samples.size(), "The shared StructType should be counted once, not once per record.");
  }

  @Test
  void sameShapeSchemaPerBlockIsCountedPerRecordOnlyOnce() {
    // coalesce(1) reads upstream partitions in turn, and each may decode with its own copy of the same schema.
    List<HoodieRecord> input = new ArrayList<>(wideAvroRecords(wideAvroSchema(500), 0, 500));
    input.addAll(wideAvroRecords(wideAvroSchema(500), 500, 500));

    List<HoodieRecord> samples = takeAll(input, 64L * 1024 * 1024);

    assertEquals(input.size(), samples.size());
  }

  @Test
  void sharedSchemaDoesNotHideRowData() {
    int rowBytes = 1024 * 1024;
    Schema schema = SchemaBuilder.record("blob_row").fields()
        .requiredString("key")
        .requiredBytes("contents")
        .endRecord();
    List<HoodieRecord> input = new ArrayList<>();
    for (int i = 0; i < 32; i++) {
      GenericRecord row = new GenericData.Record(schema);
      row.put("key", "key-" + i);
      row.put("contents", ByteBuffer.wrap(new byte[rowBytes]));
      input.add(new HoodieAvroIndexedRecord(new HoodieKey("key-" + i, ""), row));
    }

    List<HoodieRecord> samples = takeAll(input, 8L * rowBytes);

    assertTrue(samples.size() >= 7 && samples.size() <= 8,
        "An 8 MB limit over ~1 MB rows should sample about 8 records, but took " + samples.size() + ".");
  }

  private static List<HoodieRecord> takeAll(List<HoodieRecord> input, long maxBytes) {
    List<HoodieRecord> samples = new ArrayList<>();
    SparkSampleWritesUtils.takeWithinLimits(input.iterator(), 25000, maxBytes).forEachRemaining(samples::add);
    return samples;
  }

  private static Schema wideAvroSchema(int columns) {
    SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record("wide_row").fields();
    for (int c = 0; c < columns; c++) {
      fields = fields.optionalString("column_" + c);
    }
    return fields.endRecord();
  }

  private static List<HoodieRecord> wideAvroRecords(Schema schema, int firstKey, int count) {
    List<HoodieRecord> records = new ArrayList<>(count);
    for (int i = firstKey; i < firstKey + count; i++) {
      GenericRecord row = new GenericData.Record(schema);
      for (int c = 0; c < schema.getFields().size(); c++) {
        row.put(c, "v" + i + "_" + c);
      }
      records.add(new HoodieAvroIndexedRecord(new HoodieKey("key-" + i, ""), row));
    }
    return records;
  }

  private static StructType wideStructType(int columns) {
    StructField[] fields = new StructField[columns];
    for (int c = 0; c < columns; c++) {
      fields[c] = DataTypes.createStructField("column_" + c, DataTypes.StringType, true);
    }
    return DataTypes.createStructType(fields);
  }

  private HoodieWriteConfig sampleWritesConfig(int maxRecords, long maxBytes) {
    TypedProperties props = new TypedProperties();
    props.put(HoodieStreamerConfig.SAMPLE_WRITES_SIZE.key(), String.valueOf(maxRecords));
    props.put(HoodieStreamerConfig.SAMPLE_WRITES_MAX_BYTES.key(), String.valueOf(maxBytes));
    return HoodieWriteConfig.newBuilder()
        .withProperties(props)
        .forTable("foo")
        .withPath(basePath())
        .build();
  }

  /**
   * Rows shaped like the tables this limit protects: a key plus one large binary column.
   */
  private static List<HoodieRecord> largeBinaryRecords(int count, int rowBytes) {
    Schema schema = SchemaBuilder.record("blob_row").fields()
        .requiredString("key")
        .requiredBytes("contents")
        .endRecord();
    List<HoodieRecord> records = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      GenericRecord row = new GenericData.Record(schema);
      row.put("key", "key-" + i);
      row.put("contents", ByteBuffer.wrap(new byte[rowBytes]));
      records.add(new HoodieAvroRecord<>(new HoodieKey("key-" + i, ""), new OverwriteWithLatestAvroPayload(Option.of(row))));
    }
    return records;
  }

  private static List<String> recordKeys(List<HoodieRecord> records) {
    return records.stream().map(HoodieRecord::getRecordKey).collect(Collectors.toList());
  }

  @Test
  void sampleWritesAreNonPartitionedEvenForManyPartitionInput() throws IOException {
    int recordsPerPartition = 50;
    String[] partitionPaths = IntStream.range(0, 20)
        .mapToObj(i -> String.format("year=2024/month=01/day=%02d", i + 1))
        .toArray(String[]::new);
    HoodieTestDataGenerator manyPartitionGen = new HoodieTestDataGenerator(partitionPaths);

    TypedProperties props = new TypedProperties();
    props.put(HoodieStreamerConfig.SAMPLE_WRITES_ENABLED.key(), "true");
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withProperties(props)
        .forTable("foo")
        .withPath(basePath())
        .withSchema(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA)
        .build();

    String commitTime = HoodieTestDataGenerator.getCommitTimeAtUTC(1);
    List<HoodieRecord> allRecords = new ArrayList<>();
    for (String partition : partitionPaths) {
      allRecords.addAll(manyPartitionGen.generateInsertsForPartition(commitTime, recordsPerPartition, partition));
    }
    JavaRDD<HoodieRecord> records = jsc().parallelize(allRecords, 4);

    Option<HoodieWriteConfig> writeConfigOpt = SparkSampleWritesUtils.getWriteConfigWithRecordSizeEstimate(jsc(), Option.of(records), writeConfig);
    assertTrue(writeConfigOpt.isPresent(), "Sample write should produce a record-size estimate.");
    assertSampleWritesNonPartitioned();
  }

  /**
   * Fails if the sample-writes folder contains any source-partition subdirectory, i.e. the
   * sample write was not flattened into a single non-partitioned file.
   */
  private void assertSampleWritesNonPartitioned() throws IOException {
    Path sampleWritesPath = new Path(basePath(), SAMPLE_WRITES_FOLDER_PATH);
    FileSystem fs = sampleWritesPath.getFileSystem(jsc().hadoopConfiguration());
    assertTrue(fs.exists(sampleWritesPath), "Sample-writes folder should exist after a sample write.");
    FileStatus[] runs = fs.listStatus(sampleWritesPath);
    assertTrue(runs.length > 0, "Sample-writes folder should contain at least one run.");
    for (FileStatus run : runs) {
      List<String> partitionDirs = new ArrayList<>();
      for (FileStatus entry : fs.listStatus(run.getPath())) {
        if (entry.isDirectory() && !entry.getPath().getName().equals(".hoodie")) {
          partitionDirs.add(entry.getPath().getName());
        }
      }
      assertTrue(partitionDirs.isEmpty(),
          "Sample-writes run at " + run.getPath() + " should have no source partition subdirectories, but found: "
              + partitionDirs);
    }
  }

  /**
   * Fails if any sample-writes shadow table on disk was not created at the expected table version,
   * i.e. verifies the configured write version was routed into the shadow table instead of
   * defaulting to the current version.
   */
  private void assertSampleWritesShadowTableVersion(HoodieTableVersion expected) throws IOException {
    Path sampleWritesPath = new Path(basePath(), SAMPLE_WRITES_FOLDER_PATH);
    FileSystem fs = sampleWritesPath.getFileSystem(jsc().hadoopConfiguration());
    assertTrue(fs.exists(sampleWritesPath), "Sample-writes folder should exist after a sample write.");
    FileStatus[] runs = fs.listStatus(sampleWritesPath);
    assertTrue(runs.length > 0, "Sample-writes folder should contain at least one run.");
    for (FileStatus run : runs) {
      HoodieTableMetaClient sampleMetaClient = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConfWithCopy(jsc().hadoopConfiguration()))
          .setBasePath(run.getPath().toString())
          .build();
      assertEquals(expected, sampleMetaClient.getTableConfig().getTableVersion(),
          "Sample-writes shadow table at " + run.getPath() + " should be created at the configured write version.");
    }
  }
}
