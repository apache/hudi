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

package org.apache.hudi.table.lookup;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.PartitionBucketIndexHashingConfig;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.index.bucket.BucketIdentifier;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.keygen.constant.KeyGeneratorType;
import org.apache.hudi.sink.bulk.RowDataKeyGens;
import org.apache.hudi.sink.utils.MockTaskInfo;
import org.apache.hudi.util.RowDataProjection;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.BatchExecutionOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.MathUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.hudi.adapter.Utils.ENABLE_UNALIGNED;
import static org.apache.hudi.keygen.constant.KeyGeneratorOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Bucket selection must agree with both the writer and the lookup input partitioner. */
class TestBucketLookupPartitioner {
  private static final int NUM_BUCKETS = 97;
  private static final RowData ROW = TestData.DATA_SET_SINGLE_INSERT.get(0);

  @TempDir
  File tempDir;

  private Configuration conf;

  @BeforeEach
  void setUp() {
    conf = TestConfigurations.getDefaultConf(tempDir.getAbsolutePath());
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, NUM_BUCKETS);
  }

  @ParameterizedTest
  @CsvSource({"8,4", "7,4", "3,5", "2,7", "4,4", "8,1"})
  void testBucketOwnership(int buckets, int parallelism) throws Exception {
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, buckets);
    BucketLookupPartitioner shuffle = InstantiationUtil.clone(create(0));
    List<FileSlice> slices = new ArrayList<>();
    for (int bucket = 0; bucket < buckets; bucket++) {
      for (String partition : Arrays.asList("p1", "p2")) {
        slices.add(new FileSlice(partition, "001", BucketIdentifier.newBucketFileIdPrefix(bucket)));
      }
    }
    List<List<FileSlice>> assigned = new ArrayList<>();
    for (int task = 0; task < parallelism; task++) {
      List<FileSlice> selected = shuffle.select(slices, new MockTaskInfo(parallelism, task, 0));
      int expectedBuckets = buckets < parallelism ? 1 : (buckets - 1 - task) / parallelism + 1;
      assertEquals(2 * expectedBuckets, selected.size());
      assigned.add(selected);
    }
    for (int i = 0; i < 256; i++) {
      String value = "id" + i;
      RowData key = GenericRowData.of(StringData.fromString(value));
      int target = shuffle.partition(key, parallelism);
      key.setRowKind(RowKind.DELETE);
      assertEquals(target, shuffle.partition(key, parallelism));
      int bucket = BucketIdentifier.getBucketId(value, Collections.singletonList("uuid"), buckets);
      assertTrue(assigned.get(target).containsAll(slices.subList(2 * bucket, 2 * bucket + 2)));
      if (parallelism > buckets) {
        // A single key selects a replica by the encoded string's hash, independent of its row representation.
        List<Integer> replicas = new ArrayList<>();
        for (int task = bucket; task < parallelism; task += buckets) {
          replicas.add(task);
        }
        assertEquals(replicas.get(MathUtils.murmurHash(value.hashCode()) % replicas.size()), target);
      }
    }
    StringData empty = StringData.fromString("");
    assertEquals(MathUtils.murmurHash(0) % parallelism, shuffle.partition(new GenericRowData(1), parallelism));
    assertEquals(MathUtils.murmurHash(empty.hashCode()) % parallelism, shuffle.partition(GenericRowData.of(empty), parallelism));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testTimestampBucketUsesWriterEncoding(boolean logicalTimestamp) throws Exception {
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "ts");
    conf.setString(KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key(), Boolean.toString(logicalTimestamp));
    assertMatchesWriter(ROW, 3);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testCompositeKeyWithSubsetAndReorderedFields(boolean logicalTimestamp) throws Exception {
    conf.setString(KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key(), Boolean.toString(logicalTimestamp));
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "ts,name,uuid");
    conf.set(FlinkOptions.INDEX_KEY_FIELD, "uuid,ts");
    // Flink projects an extra column and a different key order. Only ts and uuid are hashed.
    assertMatchesWriter(row("user1", "a:b"), 0, 1, 2, 3);
    // Covering both hash fields is insufficient when a record key field is missing.
    assertNull(create(0, 2, 3));
    assertNull(create(0, 2));
  }

  @Test
  void testCompositeKeyWithDelimitersUsesEncodedRecordKey() throws Exception {
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "uuid,name");
    assertMatchesWriter(row("id1,city:seattle", "Danny"), 1, 0);
  }

  @Test
  void testEmptyBucketKeyInCompositeRecordKey() throws Exception {
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "uuid,name");
    conf.set(FlinkOptions.INDEX_KEY_FIELD, "name");
    StringData empty = StringData.fromString("");
    BucketLookupPartitioner shuffle = assertMatchesWriter(row("id1", ""), 0, 1);
    int emptyHash = empty.hashCode();
    assertEquals(MathUtils.murmurHash(31 * emptyHash + emptyHash) % NUM_BUCKETS,
        shuffle.partition(GenericRowData.of(empty, empty), NUM_BUCKETS));
    assertEquals(MathUtils.murmurHash(emptyHash) % NUM_BUCKETS, shuffle.partition(GenericRowData.of(null, empty), NUM_BUCKETS));
    assertEquals(MathUtils.murmurHash(0) % NUM_BUCKETS, shuffle.partition(new GenericRowData(2), NUM_BUCKETS));
  }

  @Test
  void testNullBucketKeySpreadsProbesByRemainingRecordKey() throws Exception {
    conf.set(FlinkOptions.RECORD_KEY_FIELD, "uuid,name");
    conf.set(FlinkOptions.INDEX_KEY_FIELD, "name");
    BucketLookupPartitioner shuffle = InstantiationUtil.clone(create(1, 0));
    Set<Integer> targets = new HashSet<>();
    for (int i = 0; i < 64; i++) {
      RowData key = GenericRowData.of(null, StringData.fromString("id" + i));
      int target = shuffle.partition(key, 4);
      targets.add(target);
      for (RowKind kind : RowKind.values()) {
        key.setRowKind(kind);
        assertEquals(target, shuffle.partition(key, 4));
      }
    }
    assertEquals(4, targets.size());
  }

  @ParameterizedTest
  @ValueSource(strings = {"org.apache.hudi.keygen.CustomAvroKeyGenerator", "com.example.CustomKeyGenerator"})
  void testBucketMatchesFlinkWriterWithCustomKeyGenerator(String className) throws Exception {
    conf.set(FlinkOptions.KEYGEN_CLASS_NAME, className);
    assertMatchesWriter(ROW, 0);
  }

  @ParameterizedTest
  @EnumSource(value = KeyGeneratorType.class, names = {"CUSTOM_AVRO", "COMPLEX_AVRO"})
  void testSingleKeyUsesDefaultEncoding(KeyGeneratorType type) throws Exception {
    conf.set(FlinkOptions.PARTITION_PATH_FIELD, "partition,name");
    conf.set(FlinkOptions.KEYGEN_CLASS_NAME, type.getClassName());
    StreamerUtil.checkKeygenGenerator(true, conf);
    assertEquals(BucketIdentifier.getBucketId("uuid:id1", "uuid", NUM_BUCKETS),
        create(0).partition(GenericRowData.of(StringData.fromString("id1")), NUM_BUCKETS));
  }

  @ParameterizedTest
  @CsvSource({"partition, VALUE_ONLY",
      "'partition,name', FIELD_PREFIXED", "'partition,name', VALUE_ONLY"})
  void testExplicitSingleKeyEncoding(String partitions, ComplexKeyGenEncoding encoding) throws Exception {
    conf.set(FlinkOptions.KEYGEN_CLASS_NAME, KeyGeneratorType.COMPLEX_AVRO.getClassName());
    conf.set(FlinkOptions.PARTITION_PATH_FIELD, partitions);
    conf.setString(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key(), encoding.name());
    StreamerUtil.checkKeygenGenerator(partitions.contains(","), conf);
    assertMatchesWriter(ROW, 0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testProjectedRecordKeyUsesPartitionFieldsForEncoding(boolean useNewEncoding) throws Exception {
    conf.set(FlinkOptions.PARTITION_PATH_FIELD, "partition,name");
    conf.setString(HoodieWriteConfig.COMPLEX_KEYGEN_NEW_ENCODING.key(), Boolean.toString(useNewEncoding));
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    String writerKey = RowDataKeyGens.instance(conf, TestConfigurations.ROW_TYPE).getRecordKey(ROW);
    conf.setString(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key(), "");
    RowType lookupType = (RowType) Projection.of(new int[] {0}).project(TestConfigurations.ROW_TYPE);
    // Reordering the partition fields is safe. Changing the field count disables shuffle.
    conf.set(FlinkOptions.PARTITION_PATH_FIELD, "name,partition");
    BucketKeyProjection lookup = BucketKeyProjection.create(conf, metaClient, lookupType, Collections.singletonList("uuid"));
    assertEquals(writerKey, lookup.project(GenericRowData.of(ROW.getString(0))));
    for (String fields : Arrays.asList("partition", "partition,name,age")) {
      conf.set(FlinkOptions.PARTITION_PATH_FIELD, fields);
      assertNull(BucketKeyProjection.create(conf, metaClient, lookupType, Collections.singletonList("uuid")));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"partition", "partition,name"})
  void testUnresolvedSingleKeyEncodingDisablesShuffle(String partitions) throws Exception {
    conf.set(FlinkOptions.KEYGEN_CLASS_NAME, KeyGeneratorType.COMPLEX_AVRO.getClassName());
    conf.set(FlinkOptions.PARTITION_PATH_FIELD, partitions);
    conf.set(FlinkOptions.WRITE_TABLE_VERSION, HoodieTableVersion.EIGHT.versionCode());
    conf.setString(HoodieTableConfig.META_FIELDS_MODE.key(), "NONE");
    assertNull(create(0));
  }

  @Test
  void testUnstableRecordKeyTypesDisableShuffle() throws Exception {
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    for (DataType type : Arrays.asList(DataTypes.BINARY(3), DataTypes.BYTES(), DataTypes.ARRAY(DataTypes.INT()))) {
      RowType lookupType = (RowType) DataTypes.ROW(DataTypes.FIELD("uuid", type)).getLogicalType();
      assertNull(BucketLookupPartitioner.create(conf, metaClient, lookupType));
    }
  }

  @Test
  void testEmptyPartitionExpressionUsesFixedBuckets() throws Exception {
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS, "");
    assertMatchesWriter(ROW, 0);
  }

  @Test
  void testBatchShuffleRequiresFixedParallelism() throws Exception {
    conf.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
    assertNull(create(0));
    conf.set(BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_ENABLED, false);
    conf.set(ENABLE_UNALIGNED, true);
    assertMatchesWriter(ROW, 0);
  }

  @Test
  void testShuffleRequiresFixedBuckets() throws Exception {
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 1);
    assertNull(create(0));
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, NUM_BUCKETS);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS, "p1,4");
    assertNull(create(0));
  }

  @Test
  void testUnknownLayoutDisablesPruning() throws Exception {
    BucketLookupPartitioner shuffle = create(0);
    MockTaskInfo task = new MockTaskInfo(2, 0, 0);
    for (String fileId : Arrays.asList("not-a-bucket", "00000098-0")) {
      List<FileSlice> slices = Arrays.asList(new FileSlice("p", "001", "00000001-0"), new FileSlice("p", "001", fileId));
      assertSame(slices, shuffle.select(slices, task));
    }

    conf.set(FlinkOptions.BUCKET_INDEX_ENGINE_TYPE, "CONSISTENT_HASHING");
    assertNull(create(0));
    conf.set(FlinkOptions.BUCKET_INDEX_ENGINE_TYPE, "SIMPLE");
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_INCREMENTAL);
    assertNull(create(0));
    conf.set(FlinkOptions.QUERY_TYPE, FlinkOptions.QUERY_TYPE_SNAPSHOT);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    PartitionBucketIndexHashingConfig.saveHashingConfig(metaClient, "p1,8", "regex", NUM_BUCKETS, null);
    assertNull(create(0));
  }

  private static RowData row(String uuid, String name) {
    return GenericRowData.of(StringData.fromString(uuid), StringData.fromString(name), 18,
        TimestampData.fromEpochMillis(123456789), StringData.fromString("p"));
  }

  private BucketLookupPartitioner assertMatchesWriter(RowData row, int... keys) throws Exception {
    BucketLookupPartitioner shuffle = InstantiationUtil.clone(create(keys));
    assertNotNull(shuffle);
    String recordKey = RowDataKeyGens.instance(conf, TestConfigurations.ROW_TYPE).getRecordKey(row);
    int bucket = BucketIdentifier.getBucketId(recordKey, OptionsResolver.getIndexKeyFields(conf), NUM_BUCKETS);
    RowData lookupRow = RowDataProjection.instanceV2(TestConfigurations.ROW_TYPE, keys).project(row);
    assertEquals(bucket, shuffle.partition(lookupRow, NUM_BUCKETS));
    return shuffle;
  }

  private BucketLookupPartitioner create(int... keys) throws Exception {
    RowType lookupType = (RowType) Projection.of(keys).project(TestConfigurations.ROW_TYPE);
    return BucketLookupPartitioner.create(conf, StreamerUtil.initTableIfNotExists(conf), lookupType);
  }
}
