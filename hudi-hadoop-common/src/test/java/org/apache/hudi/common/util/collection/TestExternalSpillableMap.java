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

package org.apache.hudi.common.util.collection;

import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.model.HoodieRecordPayload;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.serialization.DefaultSerializer;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.InProcessTimeGenerator;
import org.apache.hudi.common.testutils.SchemaTestUtil;
import org.apache.hudi.common.testutils.SpillableMapTestUtils;
import org.apache.hudi.common.util.DefaultSizeEstimator;
import org.apache.hudi.common.util.HoodieRecordSizeEstimator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.SizeEstimator;
import org.apache.hudi.exception.HoodieException;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.Alphanumeric;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/**
 * Tests external spillable map {@link ExternalSpillableMap}.
 */
@TestMethodOrder(Alphanumeric.class)
public class TestExternalSpillableMap extends HoodieCommonTestHarness {

  private static final String TEST_LOGGING_CONTEXT = "test_logging_context";
  private static String failureOutputPath;

  @BeforeEach
  public void setUp() {
    initPath();
    failureOutputPath = basePath + "/test_fail";
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void simpleInsertTest(ExternalSpillableMap.DiskMapType diskMapType, boolean isCompressionEnabled) throws IOException, URISyntaxException {
    HoodieSchema schema = HoodieSchemaUtils.addMetadataFields(SchemaTestUtil.getSimpleSchema());

    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
        new ExternalSpillableMap<>(16L, basePath, new DefaultSizeEstimator(),
            new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) { // 16B

      SchemaTestUtil testUtil = new SchemaTestUtil();
      List<IndexedRecord> iRecords = testUtil.generateHoodieTestRecords(0, 100);
      List<String> recordKeys = SpillableMapTestUtils.upsertRecords(iRecords, records);
      assert (recordKeys.size() == 100);

      // Test iterator
      Iterator<HoodieRecord<? extends HoodieRecordPayload>> itr = records.iterator();
      int cntSize = 0;
      while (itr.hasNext()) {
        HoodieRecord<? extends HoodieRecordPayload> rec = itr.next();
        cntSize++;
        assert recordKeys.contains(rec.getRecordKey());
      }
      assertEquals(recordKeys.size(), cntSize);

      // Test value stream
      List<HoodieRecord<? extends HoodieRecordPayload>> values = records.valueStream().collect(Collectors.toList());
      cntSize = 0;
      for (HoodieRecord value : values) {
        assert recordKeys.contains(value.getRecordKey());
        cntSize++;
      }
      assertEquals(recordKeys.size(), cntSize);
    }
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void testSimpleUpsert(ExternalSpillableMap.DiskMapType diskMapType, boolean isCompressionEnabled) throws IOException, URISyntaxException {
    HoodieSchema schema = HoodieSchemaUtils.addMetadataFields(SchemaTestUtil.getSimpleSchema());

    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
        new ExternalSpillableMap<>(16L, basePath, new DefaultSizeEstimator(),
            new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) { // 16B

      SchemaTestUtil testUtil = new SchemaTestUtil();
      List<IndexedRecord> iRecords = testUtil.generateHoodieTestRecords(0, 100);
      List<String> recordKeys = SpillableMapTestUtils.upsertRecords(iRecords, records);
      assert (recordKeys.size() == 100);
      Iterator<HoodieRecord<? extends HoodieRecordPayload>> itr = records.iterator();
      while (itr.hasNext()) {
        HoodieRecord<? extends HoodieRecordPayload> rec = itr.next();
        assert recordKeys.contains(rec.getRecordKey());
      }

      List<IndexedRecord> updatedRecords = SchemaTestUtil.updateHoodieTestRecords(recordKeys,
          testUtil.generateHoodieTestRecords(0, 100), InProcessTimeGenerator.createNewInstantTime());

      // update records already inserted
      SpillableMapTestUtils.upsertRecords(updatedRecords, records);

      // make sure we have records spilled to disk
      assertTrue(records.getDiskBasedMapNumEntries() > 0);

      // iterate over the updated records and compare the value from Map
      updatedRecords.forEach(record -> {
        HoodieRecord rec = records.get(((GenericRecord) record).get(HoodieRecord.RECORD_KEY_METADATA_FIELD));
        try {
          assertEquals(((HoodieAvroRecord) rec).getData().getInsertValue(schema.toAvroSchema()).get(), record);
        } catch (IOException io) {
          throw new UncheckedIOException(io);
        }
      });
    }
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void testAllMapOperations(ExternalSpillableMap.DiskMapType diskMapType, boolean isCompressionEnabled) throws IOException, URISyntaxException {

    HoodieSchema schema = HoodieSchemaUtils.addMetadataFields(SchemaTestUtil.getSimpleSchema());
    String payloadClazz = HoodieAvroPayload.class.getName();

    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
        new ExternalSpillableMap<>(16L, basePath, new DefaultSizeEstimator(),
            new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) { // 16B

      SchemaTestUtil testUtil = new SchemaTestUtil();
      List<IndexedRecord> iRecords = testUtil.generateHoodieTestRecords(0, 100);
      // insert a bunch of records so that values spill to disk too
      List<String> recordKeys = SpillableMapTestUtils.upsertRecords(iRecords, records);
      IndexedRecord inMemoryRecord = iRecords.get(0);
      String ikey = ((GenericRecord) inMemoryRecord).get(HoodieRecord.RECORD_KEY_METADATA_FIELD).toString();
      String iPartitionPath = ((GenericRecord) inMemoryRecord).get(HoodieRecord.PARTITION_PATH_METADATA_FIELD).toString();
      HoodieRecord inMemoryHoodieRecord = new HoodieAvroRecord<>(new HoodieKey(ikey, iPartitionPath),
          new HoodieAvroPayload(Option.of((GenericRecord) inMemoryRecord)));

      IndexedRecord onDiskRecord = iRecords.get(99);
      String dkey = ((GenericRecord) onDiskRecord).get(HoodieRecord.RECORD_KEY_METADATA_FIELD).toString();
      String dPartitionPath = ((GenericRecord) onDiskRecord).get(HoodieRecord.PARTITION_PATH_METADATA_FIELD).toString();
      HoodieRecord onDiskHoodieRecord = new HoodieAvroRecord<>(new HoodieKey(dkey, dPartitionPath),
          new HoodieAvroPayload(Option.of((GenericRecord) onDiskRecord)));
      // assert size
      assert records.size() == 100;
      // get should return the same HoodieKey, same location and same value
      assert inMemoryHoodieRecord.getKey().equals(records.get(ikey).getKey());
      assert onDiskHoodieRecord.getKey().equals(records.get(dkey).getKey());
      // compare the member variables of HoodieRecord not set by the constructor
      assert records.get(ikey).getCurrentLocation().getFileId().equals(SpillableMapTestUtils.DUMMY_FILE_ID);
      assert records.get(ikey).getCurrentLocation().getInstantTime().equals(SpillableMapTestUtils.DUMMY_COMMIT_TIME);

      // test contains
      assertTrue(records.containsKey(ikey));
      assertTrue(records.containsKey(dkey));

      // test isEmpty
      assertFalse(records.isEmpty());

      // test containsAll
      assertTrue(records.keySet().containsAll(recordKeys));

      // remove (from inMemory and onDisk)
      HoodieRecord removedRecord = records.remove(ikey);
      assertTrue(removedRecord != null);
      assertFalse(records.containsKey(ikey));

      removedRecord = records.remove(dkey);
      assertTrue(removedRecord != null);
      assertFalse(records.containsKey(dkey));

      // test clear
      records.clear();
      assertTrue(records.size() == 0);
    }
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void simpleTestWithException(ExternalSpillableMap.DiskMapType diskMapType, boolean isCompressionEnabled) throws IOException, URISyntaxException {
    HoodieSchema schema = HoodieSchemaUtils.addMetadataFields(SchemaTestUtil.getSimpleSchema());

    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records = new ExternalSpillableMap<>(16L,
        failureOutputPath, new DefaultSizeEstimator(),
        new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) { // 16B

      SchemaTestUtil testUtil = new SchemaTestUtil();
      List<IndexedRecord> iRecords = testUtil.generateHoodieTestRecords(0, 100);
      List<String> recordKeys = SpillableMapTestUtils.upsertRecords(iRecords, records);
      assert (recordKeys.size() == 100);
      Iterator<HoodieRecord<? extends HoodieRecordPayload>> itr = records.iterator();
      assertThrows(IOException.class, () -> {
        while (itr.hasNext()) {
          throw new IOException("Testing failures...");
        }
      });
    }
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void testDataCorrectnessWithUpsertsToDataInMapAndOnDisk(ExternalSpillableMap.DiskMapType diskMapType,
                                                                 boolean isCompressionEnabled) throws IOException,
      URISyntaxException {

    HoodieSchema schema = HoodieSchemaUtils.addMetadataFields(SchemaTestUtil.getSimpleSchema());

    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
        new ExternalSpillableMap<>(16L, basePath, new DefaultSizeEstimator(),
            new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) { // 16B

      List<String> recordKeys = new ArrayList<>();
      // Ensure we spill to disk
      while (records.getDiskBasedMapNumEntries() < 1) {
        SchemaTestUtil testUtil = new SchemaTestUtil();
        List<IndexedRecord> iRecords = testUtil.generateHoodieTestRecords(0, 100);
        recordKeys.addAll(SpillableMapTestUtils.upsertRecords(iRecords, records));
      }

      // Get a record from the in-Memory map
      String key = recordKeys.get(0);
      HoodieAvroRecord record = (HoodieAvroRecord) records.get(key);
      List<IndexedRecord> recordsToUpdate = new ArrayList<>();
      recordsToUpdate.add((IndexedRecord) record.getData().getInsertValue(schema.toAvroSchema()).get());

      String newCommitTime = InProcessTimeGenerator.createNewInstantTime();
      List<String> keysToBeUpdated = new ArrayList<>();
      keysToBeUpdated.add(key);
      // Update the instantTime for this record
      List<IndexedRecord> updatedRecords =
          SchemaTestUtil.updateHoodieTestRecords(keysToBeUpdated, recordsToUpdate, newCommitTime);
      // Upsert this updated record
      SpillableMapTestUtils.upsertRecords(updatedRecords, records);
      GenericRecord gRecord = (GenericRecord) records.get(key).getData().getInsertValue(schema.toAvroSchema()).get();
      // The record returned for this key should have the updated commitTime
      assert newCommitTime.contentEquals(gRecord.get(HoodieRecord.COMMIT_TIME_METADATA_FIELD).toString());

      // Get a record from the disk based map
      key = recordKeys.get(recordKeys.size() - 1);
      record = (HoodieAvroRecord) records.get(key);
      recordsToUpdate = new ArrayList<>();
      recordsToUpdate.add((IndexedRecord) record.getData().getInsertValue(schema.toAvroSchema()).get());

      newCommitTime = InProcessTimeGenerator.createNewInstantTime();
      keysToBeUpdated = new ArrayList<>();
      keysToBeUpdated.add(key);
      // Update the commitTime for this record
      updatedRecords = SchemaTestUtil.updateHoodieTestRecords(keysToBeUpdated, recordsToUpdate, newCommitTime);
      // Upsert this updated record
      SpillableMapTestUtils.upsertRecords(updatedRecords, records);
      gRecord = (GenericRecord) records.get(key).getData().getInsertValue(schema.toAvroSchema()).get();
      // The record returned for this key should have the updated instantTime
      assert newCommitTime.contentEquals(gRecord.get(HoodieRecord.COMMIT_TIME_METADATA_FIELD).toString());
    }
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void testDataCorrectnessWithoutHoodieMetadata(ExternalSpillableMap.DiskMapType diskMapType,
                                                       boolean isCompressionEnabled) throws IOException,
      URISyntaxException {

    HoodieSchema schema = SchemaTestUtil.getSimpleSchema();

    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
        new ExternalSpillableMap<>(16L, basePath, new DefaultSizeEstimator(),
            new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) { // 16B

      SchemaTestUtil testUtil = new SchemaTestUtil();
      List<String> recordKeys = new ArrayList<>();

      // Ensure we spill to disk
      while (records.getDiskBasedMapNumEntries() < 1) {
        List<HoodieRecord> hoodieRecords = testUtil.generateHoodieTestRecordsWithoutHoodieMetadata(0, 100);
        hoodieRecords.stream().forEach(r -> {
          records.put(r.getRecordKey(), r);
          recordKeys.add(r.getRecordKey());
        });
      }

      // Get a record from the in-Memory map
      String key = recordKeys.get(0);
      HoodieRecord record = records.get(key);
      // Get the field we want to update
      String fieldName = schema.getFields().stream().filter(field -> field.schema().getType() == HoodieSchemaType.STRING)
          .findAny().get().name();
      // Use a new value to update this field
      String newValue = "update1";
      List<HoodieRecord> recordsToUpdate = new ArrayList<>();
      recordsToUpdate.add(record);

      List<HoodieRecord> updatedRecords =
          SchemaTestUtil.updateHoodieTestRecordsWithoutHoodieMetadata(recordsToUpdate, schema, fieldName, newValue);

      // Upsert this updated record
      updatedRecords.forEach(r -> {
        records.put(r.getRecordKey(), r);
      });
      GenericRecord gRecord = (GenericRecord) records.get(key).getData().getInsertValue(schema.toAvroSchema()).get();
      // The record returned for this key should have the updated value for the field name
      assertEquals(gRecord.get(fieldName).toString(), newValue);

      // Get a record from the disk based map
      key = recordKeys.get(recordKeys.size() - 1);
      record = records.get(key);
      // Get the field we want to update
      fieldName = schema.getFields().stream().filter(field -> field.schema().getType() == HoodieSchemaType.STRING).findAny()
          .get().name();
      // Use a new value to update this field
      newValue = "update2";
      recordsToUpdate = new ArrayList<>();
      recordsToUpdate.add(record);

      updatedRecords =
          SchemaTestUtil.updateHoodieTestRecordsWithoutHoodieMetadata(recordsToUpdate, schema, fieldName, newValue);

      // Upsert this updated record
      updatedRecords.forEach(r -> {
        records.put(r.getRecordKey(), r);
      });
      gRecord = (GenericRecord) records.get(key).getData().getInsertValue(schema.toAvroSchema()).get();
      // The record returned for this key should have the updated value for the field name
      assertEquals(gRecord.get(fieldName).toString(), newValue);
    }
  }

  @Test
  public void testEstimationWithEmptyMap() throws IOException, URISyntaxException {
    final ExternalSpillableMap.DiskMapType diskMapType = ExternalSpillableMap.DiskMapType.BITCASK;
    final boolean isCompressionEnabled = false;
    final HoodieSchema schema = SchemaTestUtil.getSimpleSchema();

    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
        new ExternalSpillableMap<>(16L, basePath, new DefaultSizeEstimator(),
            new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) {

      List<String> recordKeys = new ArrayList<>();
      SchemaTestUtil testUtil = new SchemaTestUtil();

      // Put a single record. Payload size estimation happens as part of this initial put.
      HoodieRecord seedRecord = testUtil.generateHoodieTestRecordsWithoutHoodieMetadata(0, 1).get(0);
      records.put(seedRecord.getRecordKey(), seedRecord);

      // Remove the key immediately to make the map empty again.
      records.remove(seedRecord.getRecordKey());

      // Verify payload size re-estimation does not throw exception
      SchemaTestUtil testUtilx = new SchemaTestUtil();
      List<HoodieRecord> hoodieRecords = testUtil.generateHoodieTestRecordsWithoutHoodieMetadata(0, 250);
      hoodieRecords.stream().forEach(hoodieRecord -> {
        assertDoesNotThrow(() -> {
          records.put(hoodieRecord.getRecordKey(), hoodieRecord);
        }, "ExternalSpillableMap put() should not throw exception!");
        recordKeys.add(hoodieRecord.getRecordKey());
      });
    }
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void testDataCorrectnessWithRecordExistsInDiskMapAndThenUpsertToMem(ExternalSpillableMap.DiskMapType diskMapType,
                                                  boolean isCompressionEnabled) throws IOException, URISyntaxException {
    HoodieSchema schema = HoodieSchemaUtils.addMetadataFields(SchemaTestUtil.getSimpleSchema());

    SizeEstimator keyEstimator = new DefaultSizeEstimator();
    SizeEstimator valEstimator = new HoodieRecordSizeEstimator(schema);
    SchemaTestUtil testUtil = new SchemaTestUtil();
    List<IndexedRecord> iRecords = testUtil.generateHoodieTestRecords(0, 100);

    // Get the first record
    IndexedRecord firstRecord = iRecords.get(0);
    String key = ((GenericRecord) firstRecord).get(HoodieRecord.RECORD_KEY_METADATA_FIELD).toString();
    String partitionPath = ((GenericRecord) firstRecord).get(HoodieRecord.PARTITION_PATH_METADATA_FIELD).toString();
    HoodieRecord record =
        new HoodieAvroRecord<>(new HoodieKey(key, partitionPath), new HoodieAvroPayload(Option.of((GenericRecord) firstRecord)));
    record.setCurrentLocation(new HoodieRecordLocation(SpillableMapTestUtils.DUMMY_COMMIT_TIME, SpillableMapTestUtils.DUMMY_FILE_ID));
    record.seal();

    // Estimate the first record size and calculate the total memory size that the in-memory map can only contain 100 records.
    long estimatedPayloadSize = keyEstimator.sizeEstimate(key) + valEstimator.sizeEstimate(record);
    long totalEstimatedSizeWith100Records = (long) ((estimatedPayloadSize * 100) / 0.8);
    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
        new ExternalSpillableMap<>(totalEstimatedSizeWith100Records, basePath, new DefaultSizeEstimator(),
            new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, TEST_LOGGING_CONTEXT)) {

      // Insert 100 records and then in-memory map will contain 100 records.
      SpillableMapTestUtils.upsertRecords(iRecords, records);

      // Generate one record and it will be spilled to disk
      List<IndexedRecord> singleRecord = testUtil.generateHoodieTestRecords(0, 1);
      List<String> singleRecordKey = SpillableMapTestUtils.upsertRecords(singleRecord, records);

      // Get the field we want to update
      String fieldName = schema.getFields().stream().filter(field -> field.schema().getType() == HoodieSchemaType.STRING).findAny()
          .get().name();
      HoodieRecord hoodieRecord = records.get(singleRecordKey.get(0));
      // Use a new value to update this field, the estimate size of this record will be less than the first record.
      String newValue = "";
      HoodieRecord updatedRecord =
          SchemaTestUtil.updateHoodieTestRecordsWithoutHoodieMetadata(Arrays.asList(hoodieRecord), schema, fieldName, newValue).get(0);
      records.put(updatedRecord.getRecordKey(), updatedRecord);

      assertEquals(records.size(), 101);
    }
  }

  /**
   * Each entry is estimated at 10 bytes and the in-memory budget is 40 bytes (50 * 0.8), so exactly four keys fit in memory.
   */
  private ExternalSpillableMap<String, String> newFixedSizeMap(ExternalSpillableMap.DiskMapType diskMapType) throws IOException {
    SizeEstimator<String> fiveBytes = s -> 5L;
    return new ExternalSpillableMap<>(50L, basePath, fiveBytes, fiveBytes, diskMapType, new DefaultSerializer<>(), false, TEST_LOGGING_CONTEXT);
  }

  @ParameterizedTest
  @EnumSource(value = ExternalSpillableMap.DiskMapType.class, names = {"BITCASK", "ROCKS_DB"})
  void testReplaceInMemoryKeyKeepsSizeAccounting(ExternalSpillableMap.DiskMapType diskMapType) throws IOException {
    try (ExternalSpillableMap<String, String> map = newFixedSizeMap(diskMapType)) {
      map.put("k0", "v0");
      map.put("k1", "v1");
      map.put("k2", null);
      assertEquals(30L, map.getCurrentInMemoryMapSize());

      map.put("k0", "v0-new");
      map.put("k1", "v1-new");
      map.put("k2", "v2");
      assertEquals(30L, map.getCurrentInMemoryMapSize());
      assertEquals(3, map.getInMemoryMapNumEntries());
      assertEquals(0, map.getDiskBasedMapNumEntries());
      assertEquals("v0-new", map.get("k0"));
      assertEquals("v1-new", map.get("k1"));
      assertEquals("v2", map.get("k2"));

      map.put("k2", null);
      assertEquals(30L, map.getCurrentInMemoryMapSize());
      assertTrue(map.containsKey("k2"));
      assertNull(map.get("k2"));

      // The fourth key fills the budget; replacing an in-memory key past the budget keeps it in memory
      map.put("k3", "v3");
      assertEquals(40L, map.getCurrentInMemoryMapSize());
      map.put("k0", "v0-newer");
      assertEquals(40L, map.getCurrentInMemoryMapSize());
      assertEquals(4, map.getInMemoryMapNumEntries());
      assertEquals(0, map.getDiskBasedMapNumEntries());
      assertEquals("v0-newer", map.get("k0"));
    }
  }

  @Test
  void testPayloadSizeReEstimationCountsNewKeysOnly() throws IOException {
    AtomicInteger estimates = new AtomicInteger();
    SizeEstimator<String> keyEstimator = s -> {
      estimates.incrementAndGet();
      return 5L;
    };
    SizeEstimator<String> valueEstimator = s -> s.startsWith("large") ? 25L : 5L;
    try (ExternalSpillableMap<String, String> map = new ExternalSpillableMap<>(1_000_000L, basePath, keyEstimator, valueEstimator,
        ExternalSpillableMap.DiskMapType.BITCASK, new DefaultSerializer<>(), false, TEST_LOGGING_CONTEXT)) {
      for (int i = 0; i < 100; i++) {
        map.put("k" + i, "small" + i);
      }
      assertEquals(1, estimates.get());
      assertEquals(1000L, map.getCurrentInMemoryMapSize());

      // Replacing keys never estimates or charges a payload
      for (int i = 0; i < 100; i++) {
        map.put("k" + i, "large" + i);
      }
      assertEquals(1, estimates.get());
      assertEquals(1000L, map.getCurrentInMemoryMapSize());

      // The 101st key re-estimates the payload as 0.9 * 10 + 0.1 * 30 = 12 and resizes the map to 100 * 12 + 12
      map.put("k100", "large100");
      assertEquals(2, estimates.get());
      assertEquals(1212L, map.getCurrentInMemoryMapSize());
      map.put("k101", "large101");
      assertEquals(2, estimates.get());
      assertEquals(1224L, map.getCurrentInMemoryMapSize());
    }
  }

  @ParameterizedTest
  @EnumSource(value = ExternalSpillableMap.DiskMapType.class, names = {"BITCASK", "ROCKS_DB"})
  void testGetAndReplaceKeyOnDisk(ExternalSpillableMap.DiskMapType diskMapType) throws IOException {
    try (ExternalSpillableMap<String, String> map = newFixedSizeMap(diskMapType)) {
      for (int i = 0; i < 6; i++) {
        map.put("k" + i, "v" + i);
      }
      assertEquals(4, map.getInMemoryMapNumEntries());
      assertEquals(2, map.getDiskBasedMapNumEntries());
      assertEquals("v4", map.get("k4"));
      assertEquals("v5", map.get("k5"));
      assertNull(map.get("missing"));

      // Past the budget, a key on disk is replaced on disk
      map.put("k4", "v4-new");
      assertEquals(4, map.getInMemoryMapNumEntries());
      assertEquals(2, map.getDiskBasedMapNumEntries());
      assertEquals("v4-new", map.get("k4"));
      assertEquals(40L, map.getCurrentInMemoryMapSize());

      // Under the budget again, a key on disk moves to memory and leaves the disk map
      map.remove("k0");
      assertEquals(30L, map.getCurrentInMemoryMapSize());
      map.put("k5", "v5-new");
      assertEquals(40L, map.getCurrentInMemoryMapSize());
      assertEquals(4, map.getInMemoryMapNumEntries());
      assertEquals(1, map.getDiskBasedMapNumEntries());
      assertEquals(5, map.size());
      assertEquals("v5-new", map.get("k5"));
      assertEquals("v4-new", map.get("k4"));
    }
  }

  @ParameterizedTest
  @EnumSource(value = ExternalSpillableMap.DiskMapType.class, names = {"BITCASK", "ROCKS_DB"})
  void testFailedSizeEstimateLeavesMapUnchanged(ExternalSpillableMap.DiskMapType diskMapType) throws IOException {
    AtomicBoolean failNextEstimate = new AtomicBoolean(true);
    SizeEstimator<String> keyEstimator = s -> {
      if (failNextEstimate.getAndSet(false)) {
        throw new IllegalStateException("estimate failed");
      }
      return 5L;
    };
    SizeEstimator<String> fiveBytes = s -> 5L;
    // A 10 byte budget (13 * 0.8) holds one key in memory
    try (ExternalSpillableMap<String, String> map = new ExternalSpillableMap<>(13L, basePath, keyEstimator, fiveBytes,
        diskMapType, new DefaultSerializer<>(), false, TEST_LOGGING_CONTEXT)) {
      assertThrows(IllegalStateException.class, () -> map.put("k0", "v0"));
      assertEquals(0, map.size());
      assertEquals(0L, map.getCurrentInMemoryMapSize());
      map.put("k0", "v0");
      assertEquals(10L, map.getCurrentInMemoryMapSize());

      // k1 spills, then the budget frees up and the next new key in memory re-estimates the payload size
      map.put("k1", "v1");
      assertEquals(1, map.getDiskBasedMapNumEntries());
      map.remove("k0");
      failNextEstimate.set(true);
      assertThrows(IllegalStateException.class, () -> map.put("k1", "v1-new"));
      assertEquals(0, map.getInMemoryMapNumEntries());
      assertEquals(1, map.getDiskBasedMapNumEntries());
      assertEquals("v1", map.get("k1"));

      map.put("k1", "v1-new");
      assertEquals(1, map.getInMemoryMapNumEntries());
      assertEquals(0, map.getDiskBasedMapNumEntries());
      assertEquals(1, map.size());
      assertEquals(10L, map.getCurrentInMemoryMapSize());
      assertEquals(Collections.singletonList("v1-new"), new ArrayList<>(map.values()));
    }
  }

  @Test
  void testClosingShortCircuitedStreamReleasesRocksDbIterator() throws Exception {
    try (ExternalSpillableMap<String, String> map = newFixedSizeMap(ExternalSpillableMap.DiskMapType.ROCKS_DB)) {
      for (int i = 0; i < 6; i++) {
        map.put("k" + i, "v" + i);
      }
      Object diskMap = readField(map, ExternalSpillableMap.class, "diskBasedMap");
      Object dao = readField(diskMap, RocksDbDiskMap.class, "rocksDb");
      Set<?> iterators = (Set<?>) readField(dao, RocksDBDAO.class, "openIterators");
      try (Stream<String> values = map.valueStream()) {
        assertTrue(values.skip(map.getInMemoryMapNumEntries()).findFirst().isPresent());
        assertEquals(1, iterators.size());
      }
      assertTrue(iterators.isEmpty());
    }
  }

  @Test
  void testFailedDiskDeleteKeepsKeyOnDisk() throws Exception {
    try (ExternalSpillableMap<String, String> map = newFixedSizeMap(ExternalSpillableMap.DiskMapType.ROCKS_DB)) {
      for (int i = 0; i < 5; i++) {
        map.put("k" + i, "v" + i);
      }
      assertEquals(1, map.getDiskBasedMapNumEntries());
      map.remove("k0");

      // Fail the next RocksDB delete, which the put of k4 into memory issues to drop the copy on disk
      Object diskMap = readField(map, ExternalSpillableMap.class, "diskBasedMap");
      RocksDBDAO dao = spy((RocksDBDAO) readField(diskMap, RocksDbDiskMap.class, "rocksDb"));
      doThrow(new HoodieException("delete failed")).doCallRealMethod().when(dao).delete(anyString(), any(Serializable.class));
      writeField(diskMap, RocksDbDiskMap.class, "rocksDb", dao);

      assertThrows(HoodieException.class, () -> map.put("k4", "v4-new"));
      assertEquals(4, map.size());
      assertEquals(1, map.getDiskBasedMapNumEntries());
      assertEquals("v4", map.get("k4"));

      map.put("k4", "v4-new");
      assertEquals(4, map.size());
      assertEquals(0, map.getDiskBasedMapNumEntries());
      assertEquals(Arrays.asList("v1", "v2", "v3", "v4-new"), map.values().stream().sorted().collect(Collectors.toList()));
    }
  }

  private static Object readField(Object target, Class<?> declaringClass, String name) throws ReflectiveOperationException {
    Field field = declaringClass.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private static void writeField(Object target, Class<?> declaringClass, String name, Object value) throws ReflectiveOperationException {
    Field field = declaringClass.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  @ParameterizedTest
  @EnumSource(value = ExternalSpillableMap.DiskMapType.class)
  void assertEmptyMapOperations(ExternalSpillableMap.DiskMapType diskMapType) throws IOException {
    // validate that operations on an empty map work as expected
    try (ExternalSpillableMap<String, HoodieRecord<? extends HoodieRecordPayload>> records =
             new ExternalSpillableMap<>(10, basePath, new DefaultSizeEstimator(),
                 new DefaultSizeEstimator<>(), diskMapType, new DefaultSerializer<>(),false, TEST_LOGGING_CONTEXT)) {
      assertTrue(records.isEmpty());
      assertFalse(records.containsKey("key"));
      assertFalse(records.containsValue("value"));
      assertTrue(records.keySet().isEmpty());
      assertTrue(records.values().isEmpty());
      assertTrue(records.entrySet().isEmpty());
      assertEquals(0, records.valueStream().count());
      assertEquals(0, records.size());
      assertFalse(records.iterator().hasNext());
    }
  }

  private static Stream<Arguments> testArguments() {
    // Arguments : 1. Disk Map Type 2. isCompressionEnabled for BitCaskMap
    return Stream.of(
        arguments(ExternalSpillableMap.DiskMapType.BITCASK, false),
        arguments(ExternalSpillableMap.DiskMapType.ROCKS_DB, false),
        arguments(ExternalSpillableMap.DiskMapType.UNKNOWN, false),
        arguments(ExternalSpillableMap.DiskMapType.BITCASK, true)
    );
  }
}
