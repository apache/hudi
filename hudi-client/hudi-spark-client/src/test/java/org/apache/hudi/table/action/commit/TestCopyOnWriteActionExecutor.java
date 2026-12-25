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

package org.apache.hudi.table.action.commit;

import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.bloom.BloomFilter;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.TableFileSystemView.BaseFileOnlyView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.testutils.Transformations;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieLayoutConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.data.HoodieJavaRDD;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.hadoop.HoodieParquetInputFormat;
import org.apache.hudi.hadoop.utils.HoodieHiveUtils;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.io.HoodieCreateHandle;
import org.apache.hudi.io.HoodieMergeHandle;
import org.apache.hudi.io.HoodieWriteMergeHandle;
import org.apache.hudi.io.MergeContext;
import org.apache.hudi.keygen.BaseKeyGenerator;
import org.apache.hudi.keygen.KeyGeneratorInterface;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieSparkCopyOnWriteTable;
import org.apache.hudi.table.HoodieSparkTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.storage.HoodieStorageLayout;
import org.apache.hudi.testutils.HoodieClientTestBase;
import org.apache.hudi.testutils.MetadataMergeWriteStatus;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.JobConf;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.Serializable;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.table.timeline.HoodieTimeline.COMMIT_ACTION;
import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA;
import static org.apache.hudi.common.testutils.HoodieTestTable.makeNewCommitTime;
import static org.apache.hudi.common.testutils.HoodieTestUtils.createSimpleRecord;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Slf4j
public class TestCopyOnWriteActionExecutor extends HoodieClientTestBase implements Serializable {
  private static final Stream<Arguments> indexType() {
    HoodieIndex.IndexType[] data = new HoodieIndex.IndexType[] {
        HoodieIndex.IndexType.BLOOM,
        HoodieIndex.IndexType.BUCKET
    };
    return Stream.of(data).map(Arguments::of);
  }

  @Test
  public void testMakeNewPath() {
    String fileName = UUID.randomUUID().toString();
    String partitionPath = "2016/05/04";

    String instantTime = makeNewCommitTime();
    HoodieWriteConfig config = makeHoodieClientConfig();
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieTable table = HoodieSparkTable.create(config, context, metaClient);

    Pair<StoragePath, String> newPathWithWriteToken = jsc.parallelize(Arrays.asList(1)).map(x -> {
      HoodieRecord record = mock(HoodieRecord.class);
      when(record.getPartitionPath()).thenReturn(partitionPath);
      String writeToken = FSUtils.makeWriteToken(TaskContext.getPartitionId(), TaskContext.get().stageId(),
          TaskContext.get().taskAttemptId());
      HoodieCreateHandle io = new HoodieCreateHandle(config, instantTime, table, partitionPath, fileName, supplier);
      Pair<StoragePath, String> result = Pair.of(io.makeNewPath(record.getPartitionPath()), writeToken);
      io.close();
      return result;
    }).collect().get(0);

    assertEquals(newPathWithWriteToken.getKey().toString(), Paths.get(this.basePath, partitionPath,
        FSUtils.makeBaseFileName(instantTime, newPathWithWriteToken.getRight(), fileName, BASE_FILE_EXTENSION)).toString());
  }

  private HoodieWriteConfig makeHoodieClientConfig() {
    return makeHoodieClientConfigBuilder().build();
  }

  private HoodieWriteConfig.Builder makeHoodieClientConfigBuilder() {
    // Prepare the AvroParquetIO
    return HoodieWriteConfig.newBuilder().withPath(basePath).withSchema(HoodieTestUtils.SIMPLE_RECORD_SCHEMA.toString())
        .withFileSystemViewConfig(FileSystemViewStorageConfig.newBuilder()
            .withRemoteServerPort(timelineServicePort).build());
  }

  private Properties makeIndexConfig(HoodieIndex.IndexType indexType) {
    Properties props = new Properties();
    HoodieIndexConfig.Builder indexConfig = HoodieIndexConfig.newBuilder()
        .withIndexType(indexType);
    if (indexType.equals(HoodieIndex.IndexType.BUCKET)) {
      props.setProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "_row_key");
      indexConfig.fromProperties(props)
          .withIndexKeyField("_row_key")
          .withBucketNum("1")
          .withBucketIndexEngineType(HoodieIndex.BucketIndexEngineType.SIMPLE);
      props.putAll(HoodieLayoutConfig.newBuilder().fromProperties(props)
          .withLayoutType(HoodieStorageLayout.LayoutType.BUCKET.name())
          .withLayoutPartitioner(SparkBucketIndexPartitioner.class.getName()).build().getProps());
    }
    props.putAll(indexConfig.build().getProps());
    return props;
  }

  // TODO (weiy): Add testcases for crossing file writing.
  @ParameterizedTest
  @MethodSource("indexType")
  public void testUpdateRecords(HoodieIndex.IndexType indexType) throws Exception {
    // Prepare the AvroParquetIO
    HoodieWriteConfig config = makeHoodieClientConfigBuilder()
        .withProps(makeIndexConfig(indexType)).build();
    SparkRDDWriteClient writeClient = getHoodieWriteClient(config);
    String firstCommitTime = writeClient.startCommit();
    metaClient = HoodieTableMetaClient.reload(metaClient);

    String partitionPath = "2016/01/31";
    HoodieSparkCopyOnWriteTable table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    // Get some records belong to the same partition (2016/01/31)
    List<HoodieRecord> records = new ArrayList<>();
    records.add(createSimpleRecord("8eb5b87a-1feh-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 12));
    records.add(createSimpleRecord("8eb5b87b-1feu-4edd-87b4-6ec96dc405a0", "2016-01-31T03:20:41.415Z", 100));
    records.add(createSimpleRecord("8eb5b87c-1fej-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 15));

    // Insert new records
    final HoodieSparkCopyOnWriteTable cowTable = table;
    JavaRDD<WriteStatus> writeStatusJavaRDD = writeClient.insert(jsc.parallelize(records, 1), firstCommitTime);
    writeClient.commit(firstCommitTime, writeStatusJavaRDD, Option.empty(), COMMIT_ACTION, Collections.emptyMap(), Option.empty());

    FileStatus[] allFiles = getIncrementalFiles(partitionPath, "0", -1);
    assertEquals(1, allFiles.length);

    // Read out the bloom filter and make sure filter can answer record exist or not
    Path filePath = allFiles[0].getPath();
    BloomFilter filter = HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(table.getBaseFileFormat())
        .readBloomFilterFromMetadata(storage, new StoragePath(filePath.toUri()));
    for (HoodieRecord record : records) {
      assertTrue(filter.mightContain(record.getRecordKey()));
    }

    // Read the base file, check the record content
    List<GenericRecord> fileRecords = HoodieIOFactory.getIOFactory(storage)
        .getFileFormatUtils(table.getBaseFileFormat())
        .readAvroRecords(storage, new StoragePath(filePath.toUri()));
    GenericRecord newRecord;
    int index = 0;
    for (GenericRecord record : fileRecords) {
      assertEquals(records.get(index).getRecordKey(), record.get("_row_key").toString());
      index++;
    }

    // We update the 1st record & add a new record
    HoodieRecord updatedRecord1 = createSimpleRecord("8eb5b87a-1feh-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 15);
    HoodieRecord insertedRecord1 = createSimpleRecord("8eb5b87d-1fej-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 51);
    List<HoodieRecord> updatedRecords = Arrays.asList(updatedRecord1, insertedRecord1);

    metaClient = HoodieTableMetaClient.reload(metaClient);
    String newCommitTime = writeClient.startCommit();
    writeStatusJavaRDD = writeClient.upsert(jsc.parallelize(updatedRecords), newCommitTime);
    writeClient.commit(newCommitTime, writeStatusJavaRDD, Option.empty(), COMMIT_ACTION, Collections.emptyMap(), Option.empty());

    allFiles = getIncrementalFiles(partitionPath, firstCommitTime, -1);
    assertEquals(1, allFiles.length);
    // verify new incremental file group is same as the previous one
    assertEquals(FSUtils.getFileId(filePath.getName()), FSUtils.getFileId(allFiles[0].getPath().getName()));

    // Check whether the record has been updated
    Path updatedFilePath = allFiles[0].getPath();
    BloomFilter updatedFilter = getFileUtilsInstance(metaClient)
        .readBloomFilterFromMetadata(storage, new StoragePath(updatedFilePath.toUri()));
    for (HoodieRecord record : records) {
      // No change to the _row_key
      assertTrue(updatedFilter.mightContain(record.getRecordKey()));
    }

    assertTrue(updatedFilter.mightContain(insertedRecord1.getRecordKey()));
    records.add(insertedRecord1);// add this so it can further check below

    ParquetReader updatedReader = ParquetReader.builder(new AvroReadSupport<>(), updatedFilePath).build();
    index = 0;
    while ((newRecord = (GenericRecord) updatedReader.read()) != null) {
      assertEquals(newRecord.get("_row_key").toString(), records.get(index).getRecordKey());
      if (index == 0) {
        assertEquals("15", newRecord.get("number").toString());
      }
      index++;
    }
    updatedReader.close();
    // Also check the numRecordsWritten
    List<WriteStatus> statuses = writeStatusJavaRDD.collect();
    WriteStatus writeStatus = statuses.get(0);
    assertEquals(1, statuses.size(), "Should be only one file generated");
    assertEquals(4, writeStatus.getStat().getNumWrites());// 3 rewritten records + 1 new record
  }

  @Test
  public void testUpsertPropagatesProfiledNumUpdatesToMergeHandle() throws Exception {
    // End-to-end check of the numUpdates plumbing: workload profile -> UpsertPartitioner ->
    // BucketInfo -> handleUpdate -> MergeContext -> HoodieMergeHandleFactory -> merge handle.
    // Also exercises the factory reflection against the MergeContext constructor signature for
    // a custom merge handle class in a real upsert.
    HoodieWriteConfig config = makeHoodieClientConfigBuilder()
        .withProps(Collections.singletonMap(
            HoodieWriteConfig.MERGE_HANDLE_CLASS_NAME.key(),
            NumUpdatesRecordingMergeHandle.class.getName()))
        .build();
    SparkRDDWriteClient writeClient = getHoodieWriteClient(config);
    String firstCommitTime = writeClient.startCommit();
    metaClient = HoodieTableMetaClient.reload(metaClient);

    List<HoodieRecord> records = new ArrayList<>();
    records.add(createSimpleRecord("aeb5b87a-1feh-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 12));
    records.add(createSimpleRecord("aeb5b87b-1feu-4edd-87b4-6ec96dc405a0", "2016-01-31T03:20:41.415Z", 100));
    records.add(createSimpleRecord("aeb5b87c-1fej-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 15));
    JavaRDD<WriteStatus> writeStatuses = writeClient.insert(jsc.parallelize(records, 1), firstCommitTime);
    writeClient.commit(firstCommitTime, writeStatuses, Option.empty(), COMMIT_ACTION, Collections.emptyMap(), Option.empty());

    // Update two existing records and insert a new one. The tagged update count for the single
    // file group must be exactly 2, no matter how the new insert is routed.
    List<HoodieRecord> secondBatch = Arrays.asList(
        createSimpleRecord("aeb5b87a-1feh-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 15),
        createSimpleRecord("aeb5b87b-1feu-4edd-87b4-6ec96dc405a0", "2016-01-31T03:20:41.415Z", 101),
        createSimpleRecord("aeb5b87d-1fej-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 51));
    NumUpdatesRecordingMergeHandle.RECORDED_NUM_UPDATES.set(Long.MIN_VALUE);
    String secondCommitTime = writeClient.startCommit();
    writeStatuses = writeClient.upsert(jsc.parallelize(secondBatch, 1), secondCommitTime);
    writeClient.commit(secondCommitTime, writeStatuses, Option.empty(), COMMIT_ACTION, Collections.emptyMap(), Option.empty());

    assertEquals(2L, NumUpdatesRecordingMergeHandle.RECORDED_NUM_UPDATES.get(),
        "The merge handle must receive the tagged update count from workload profiling");
  }

  private FileStatus[] getIncrementalFiles(String partitionPath, String startCommitTime, int numCommitsToPull)
          throws Exception {
    // initialize parquet input format
    HoodieParquetInputFormat hoodieInputFormat = new HoodieParquetInputFormat();
    JobConf jobConf = new JobConf(storageConf.unwrap());
    hoodieInputFormat.setConf(jobConf);
    HoodieTestUtils.init(storageConf, basePath, HoodieTableType.COPY_ON_WRITE);
    setupIncremental(jobConf, startCommitTime, numCommitsToPull);
    FileInputFormat.setInputPaths(jobConf, Paths.get(basePath, partitionPath).toString());
    return hoodieInputFormat.listStatus(jobConf);
  }

  private void setupIncremental(JobConf jobConf, String startCommit, int numberOfCommitsToPull) {
    String modePropertyName =
            String.format(HoodieHiveUtils.HOODIE_CONSUME_MODE_PATTERN, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(modePropertyName, HoodieHiveUtils.INCREMENTAL_SCAN_MODE);

    String startCommitTimestampName =
            String.format(HoodieHiveUtils.HOODIE_START_COMMIT_PATTERN, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(startCommitTimestampName, startCommit);

    String maxCommitPulls =
            String.format(HoodieHiveUtils.HOODIE_MAX_COMMIT_PATTERN, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.setInt(maxCommitPulls, numberOfCommitsToPull);
  }

  private List<HoodieRecord> newHoodieRecords(int n, String time) {
    List<HoodieRecord> records = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      records.add(createSimpleRecord(UUID.randomUUID().toString(), time, i));
    }
    return records;
  }

  // Check if record level metadata is aggregated properly at the end of write.
  @Test
  public void testMetadataAggregateFromWriteStatus() {
    // Prepare the AvroParquetIO
    HoodieWriteConfig config =
        makeHoodieClientConfigBuilder().withWriteStatusClass(MetadataMergeWriteStatus.class).build();
    String firstCommitTime = makeNewCommitTime();
    metaClient = HoodieTableMetaClient.reload(metaClient);

    HoodieSparkCopyOnWriteTable table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    // Get some records belong to the same partition (2016/01/31)
    HoodieRecord record1 = createSimpleRecord("8eb5b87a-1feh-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 12);
    HoodieRecord record2 = createSimpleRecord("8eb5b87b-1feu-4edd-87b4-6ec96dc405a0", "2016-01-31T03:20:41.415Z", 100);
    HoodieRecord record3 = createSimpleRecord("8eb5b87c-1fej-4edd-87b4-6ec96dc405a0", "2016-01-31T03:16:41.415Z", 15);

    List<HoodieRecord> records = Arrays.asList(record1, record2, record3);
    // Insert new records
    BaseSparkCommitActionExecutor actionExecutor = new SparkInsertCommitActionExecutor(context, config, table,
        firstCommitTime, context.parallelize(records));
    List<WriteStatus> writeStatuses = jsc.parallelize(Arrays.asList(1)).map(x -> {
      return actionExecutor.handleInsert(FSUtils.createNewFileIdPfx(), records.iterator());
    }).flatMap(Transformations::flattenAsIterator).collect();

    Map<String, String> allWriteStatusMergedMetadataMap =
        MetadataMergeWriteStatus.mergeMetadataForWriteStatuses(writeStatuses);
    assertTrue(allWriteStatusMergedMetadataMap.containsKey("InputRecordCount_1506582000"));
    // For metadata key InputRecordCount_1506582000, value is 2 for each record. So sum of this
    // should be 2 * 3
    assertEquals("6", allWriteStatusMergedMetadataMap.get("InputRecordCount_1506582000"));
  }

  private void verifyStatusResult(List<WriteStatus> statuses, Map<String, Long> expectedPartitionNumRecords) {
    Map<String, Long> actualPartitionNumRecords = new HashMap<>();

    for (int i = 0; i < statuses.size(); i++) {
      WriteStatus writeStatus = statuses.get(i);
      String partitionPath = writeStatus.getPartitionPath();
      actualPartitionNumRecords.put(
          partitionPath,
          actualPartitionNumRecords.getOrDefault(partitionPath, 0L) + writeStatus.getTotalRecords());
      assertEquals(0, writeStatus.getFailedRecords().size());
    }

    assertEquals(expectedPartitionNumRecords, actualPartitionNumRecords);
  }

  @Test
  public void testInsertRecords() {
    HoodieWriteConfig config = makeHoodieClientConfig();
    String instantTime = makeNewCommitTime();
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieSparkCopyOnWriteTable table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    // Case 1:
    // 10 records for partition 1, 1 record for partition 2.
    List<HoodieRecord> records = newHoodieRecords(10, "2016-01-31T03:16:41.415Z");
    records.addAll(newHoodieRecords(1, "2016-02-01T03:16:41.415Z"));

    // Insert new records
    final List<HoodieRecord> recs2 = records;
    BaseSparkCommitActionExecutor actionExecutor = new SparkInsertPreppedCommitActionExecutor(context, config, table,
        instantTime, context.parallelize(recs2));
    List<WriteStatus> returnedStatuses = jsc.parallelize(Arrays.asList(1)).map(x -> {
      return actionExecutor.handleInsert(FSUtils.createNewFileIdPfx(), recs2.iterator());
    }).flatMap(Transformations::flattenAsIterator).collect();

    // TODO: check the actual files and make sure 11 records, total were written.
    assertEquals(2, returnedStatuses.size());
    Map<String, Long> expectedPartitionNumRecords = new HashMap<>();
    expectedPartitionNumRecords.put("2016/01/31", 10L);
    expectedPartitionNumRecords.put("2016/02/01", 1L);
    verifyStatusResult(returnedStatuses, expectedPartitionNumRecords);

    // Case 2:
    // 1 record for partition 1, 5 record for partition 2, 1 records for partition 3.
    records = newHoodieRecords(1, "2016-01-31T03:16:41.415Z");
    records.addAll(newHoodieRecords(5, "2016-02-01T03:16:41.415Z"));
    records.addAll(newHoodieRecords(1, "2016-02-02T03:16:41.415Z"));

    // Insert new records
    final List<HoodieRecord> recs3 = records;
    BaseSparkCommitActionExecutor newActionExecutor = new SparkUpsertPreppedCommitActionExecutor(context, config, table,
        instantTime, context.parallelize(recs3));
    returnedStatuses = jsc.parallelize(Arrays.asList(1)).map(x -> {
      return newActionExecutor.handleInsert(FSUtils.createNewFileIdPfx(), recs3.iterator());
    }).flatMap(Transformations::flattenAsIterator).collect();

    assertEquals(3, returnedStatuses.size());
    expectedPartitionNumRecords.clear();
    expectedPartitionNumRecords.put("2016/01/31", 1L);
    expectedPartitionNumRecords.put("2016/02/01", 5L);
    expectedPartitionNumRecords.put("2016/02/02", 1L);
    verifyStatusResult(returnedStatuses, expectedPartitionNumRecords);
  }

  @Test
  public void testFileSizeUpsertRecords() {
    HoodieWriteConfig config = makeHoodieClientConfigBuilder().withStorageConfig(HoodieStorageConfig.newBuilder()
        .parquetMaxFileSize(64 * 1024).hfileMaxFileSize(64 * 1024)
        .parquetBlockSize(64 * 1024).parquetPageSize(64 * 1024).build()).build();
    String instantTime = makeNewCommitTime();
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieSparkCopyOnWriteTable table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    List<HoodieRecord> records = new ArrayList<>();
    // Approx 1150 records are written for block size of 64KB
    for (int i = 0; i < 2050; i++) {
      records.add(createSimpleRecord(UUID.randomUUID().toString(), "2016-01-31T03:16:41.415Z", i));
    }

    // Insert new records
    BaseSparkCommitActionExecutor actionExecutor = new SparkUpsertCommitActionExecutor(context, config, table,
        instantTime, context.parallelize(records));
    jsc.parallelize(Arrays.asList(1))
        .map(i -> actionExecutor.handleInsert(FSUtils.createNewFileIdPfx(), records.iterator()))
        .map(Transformations::flatten).collect();

    // Check the updated file
    int counts = 0;
    for (File file : Paths.get(basePath, "2016/01/31").toFile().listFiles()) {
      if (file.getName().endsWith(table.getBaseFileExtension()) && FSUtils.getCommitTime(file.getName()).equals(instantTime)) {
        log.info("{}-{}", file.getName(), file.length());
        counts++;
      }
    }
    // we check canWrite only once every 1000 records. and so 2 files with 1000 records and 3rd file with 50 records.
    assertEquals(3, counts, "If the number of records are more than 1150, then there should be a new file");
  }

  @Test
  public void testInsertUpsertWithHoodieAvroPayload() throws Exception {
    HoodieWriteConfig config =
        HoodieWriteConfig.newBuilder().withPath(basePath).withSchema(TRIP_EXAMPLE_SCHEMA)
            .withFileSystemViewConfig(FileSystemViewStorageConfig.newBuilder()
                .withRemoteServerPort(timelineServicePort).build())
            .withStorageConfig(HoodieStorageConfig.newBuilder()
                .parquetMaxFileSize(1000 * 1024).hfileMaxFileSize(1000 * 1024).build()).build();
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieSparkCopyOnWriteTable table =
        (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);
    String instantTime = "000";
    // Perform inserts of 100 records to test CreateHandle and BufferedExecutor
    final List<HoodieRecord> inserts = dataGen.generateInserts(instantTime, 100);
    BaseSparkCommitActionExecutor actionExecutor =
        new SparkInsertCommitActionExecutor(context, config, table,
            instantTime, context.parallelize(inserts));
    final List<List<WriteStatus>> ws = jsc.parallelize(Arrays.asList(1))
        .map(x -> (Iterator<List<WriteStatus>>)
            actionExecutor.handleInsert(UUID.randomUUID().toString(), inserts.iterator()))
        .map(Transformations::flatten).collect();

    WriteStatus writeStatus = ws.get(0).get(0);
    String fileId = writeStatus.getFileId();
    metaClient.getStorage().create(
        new StoragePath(Paths.get(basePath, ".hoodie/timeline", "000.commit").toString())).close();
    String partitionPath = writeStatus.getPartitionPath();
    final List<HoodieRecord> updates =
        dataGen.generateUpdatesWithHoodieAvroPayload(instantTime, inserts)
            .stream().filter(record -> record.getPartitionPath().equals(partitionPath)).collect(Collectors.toList());

    long numRecordsInPartition =
        updates.stream().filter(u -> u.getPartitionPath().equals(partitionPath)).count();
    table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context,
        HoodieTableMetaClient.reload(metaClient));
    BaseSparkCommitActionExecutor newActionExecutor =
        new SparkUpsertCommitActionExecutor(context, config, table,
            instantTime, context.parallelize(updates));
    final List<List<WriteStatus>> updateStatus = jsc.parallelize(Arrays.asList(1))
        .map(x -> (Iterator<List<WriteStatus>>)
            newActionExecutor.handleUpdate(
                partitionPath, fileId, updates.size(), updates.iterator()))
        .map(Transformations::flatten).collect();
    assertEquals(updates.size() - numRecordsInPartition,
        updateStatus.get(0).get(0).getTotalErrorRecords());
  }

  private void testBulkInsertRecords(String bulkInsertMode) {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath).withSchema(TRIP_EXAMPLE_SCHEMA)
        .withBulkInsertParallelism(2).withBulkInsertSortMode(bulkInsertMode).build();
    SparkRDDWriteClient writeClient = getHoodieWriteClient(config);
    String instantTime = writeClient.startCommit();
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieSparkCopyOnWriteTable table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    // Insert new records
    final JavaRDD<HoodieRecord> inputRecords = generateTestRecordsForBulkInsert(jsc);
    SparkBulkInsertCommitActionExecutor bulkInsertExecutor = new SparkBulkInsertCommitActionExecutor(
        context, config, table, instantTime, HoodieJavaRDD.of(inputRecords), Option.empty());
    List<WriteStatus> returnedStatuses = ((HoodieData<WriteStatus>) bulkInsertExecutor.execute().getWriteStatuses()).collectAsList();
    verifyStatusResult(returnedStatuses, generateExpectedPartitionNumRecords(inputRecords));
  }

  @ParameterizedTest(name = "[{index}] {0}")
  @ValueSource(strings = {"global_sort", "partition_sort", "none"})
  public void testBulkInsertRecordsWithGlobalSort(String bulkInsertMode) throws Exception {
    testBulkInsertRecords(bulkInsertMode);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testPartitionMetafileFormat(boolean partitionMetafileUseBaseFormat) throws Exception {
    // By default there is no format specified for partition metafile
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath).withSchema(TRIP_EXAMPLE_SCHEMA).build();
    HoodieSparkCopyOnWriteTable table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);
    assertFalse(table.getPartitionMetafileFormat().isPresent());

    if (partitionMetafileUseBaseFormat) {
      // Add the setting to use datafile format
      Properties properties = new Properties();
      properties.setProperty(HoodieTableConfig.PARTITION_METAFILE_USE_BASE_FORMAT.key(), "true");
      initMetaClient(HoodieTableType.COPY_ON_WRITE, properties);
      metaClient = HoodieTableMetaClient.reload(metaClient);
      assertTrue(metaClient.getTableConfig().getPartitionMetafileFormat().isPresent());
      table = (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);
      assertTrue(table.getPartitionMetafileFormat().isPresent());
    }

    SparkRDDWriteClient writeClient = getHoodieWriteClient(config);
    String instantTime = writeClient.startCommit();

    // Insert new records
    final JavaRDD<HoodieRecord> inputRecords = generateTestRecordsForBulkInsert(jsc, 50);
    JavaRDD<WriteStatus> writeStatusJavaRDD = writeClient.bulkInsert(inputRecords, instantTime);
    writeClient.commit(instantTime, writeStatusJavaRDD, Option.empty(), COMMIT_ACTION, Collections.emptyMap(), Option.empty());

    // Partition metafile should be created
    StoragePath partitionPath = new StoragePath(
        basePath, HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH);
    assertTrue(HoodiePartitionMetadata.hasPartitionMetadata(storage, partitionPath));
    Option<StoragePath> metafilePath =
        HoodiePartitionMetadata.getPartitionMetafilePath(storage, partitionPath);
    if (partitionMetafileUseBaseFormat) {
      // Extension should be the same as the data file format of the table
      assertTrue(metafilePath.get().toString().endsWith(table.getBaseFileExtension()));
    } else {
      // No extension as it is in properties file format
      assertTrue(metafilePath.get().toString()
          .endsWith(HoodiePartitionMetadata.HOODIE_PARTITION_METAFILE_PREFIX));
    }

    // Validate contents of the partition metafile
    HoodiePartitionMetadata partitionMetadata = new HoodiePartitionMetadata(storage, partitionPath);
    partitionMetadata.readFromFS();
    assertTrue(partitionMetadata.getPartitionDepth() == 3);
    assertTrue(partitionMetadata.readPartitionCreatedCommitTime().get().equals(instantTime));
  }

  @Test
  public void testCompactionIsNotSupportedOnCopyOnWrite() {
    HoodieWriteConfig config = makeHoodieClientConfig();
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieSparkCopyOnWriteTable table =
        (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    assertThrows(HoodieNotSupportedException.class,
        () -> table.scheduleCompaction(context, makeNewCommitTime(), Option.empty()));
    assertThrows(HoodieNotSupportedException.class, () -> table.compact(context, makeNewCommitTime()));
  }

  /**
   * {@link org.apache.hudi.table.HoodieCompactionHandler#handleInsert} is the map-based entry point used by the
   * compactor, so it is not reached by a regular insert through the write client.
   */
  @Test
  public void testHandleInsertThroughTheCompactionHandler() throws Exception {
    HoodieWriteConfig config = makeHoodieClientConfig();
    SparkRDDWriteClient writeClient = getHoodieWriteClient(config);
    String instantTime = writeClient.startCommit();
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieSparkCopyOnWriteTable table =
        (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    // The write handle needs a live Spark TaskContext to build its write token, so drive it from inside a task.
    // The records are built there too: they carry their schema by reference and do not survive a round trip.
    int numRecords = 3;
    List<WriteStatus> statuses = jsc.parallelize(Arrays.asList(1), 1)
        .map(x -> {
          Map<String, HoodieRecord<?>> recordMap = new HashMap<>();
          for (int i = 0; i < numRecords; i++) {
            HoodieRecord record = createSimpleRecord("key-" + i, "2016-01-31T03:16:41.415Z", i);
            recordMap.put(record.getRecordKey(), record);
          }
          return table.handleInsert(instantTime, "2016/01/31", FSUtils.createNewFileIdPfx(), recordMap);
        })
        .flatMap(Transformations::flattenAsIterator).collect();

    assertEquals(1, statuses.size());
    assertFalse(statuses.get(0).hasErrors());
    assertEquals(numRecords, statuses.get(0).getStat().getNumWrites());
  }

  /**
   * {@link org.apache.hudi.table.HoodieCompactionHandler#handleUpdate} builds the merge handle through
   * {@link org.apache.hudi.table.HoodieSparkCopyOnWriteTable#getUpdateHandle}, which rejects key generators that do
   * not extend BaseKeyGenerator once the meta fields are switched off.
   */
  @Test
  public void testGetUpdateHandleRejectsNonBaseKeyGeneratorWhenMetaFieldsAreDisabled() throws Exception {
    Properties props = new Properties();
    props.setProperty(HoodieWriteConfig.MERGE_HANDLE_CLASS_NAME.key(), HoodieWriteMergeHandle.class.getName());
    props.setProperty(HoodieTableConfig.POPULATE_META_FIELDS.key(), "false");
    props.setProperty(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key(), NonBaseKeyGenerator.class.getName());
    HoodieWriteConfig config = makeHoodieClientConfigBuilder().withProps(props).build();

    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieSparkCopyOnWriteTable table =
        (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);

    HoodieRecord updated = createSimpleRecord("key-0", "2016-01-31T03:16:41.415Z", 99);
    Map<String, HoodieRecord<?>> keyToNewRecords =
        Collections.singletonMap(updated.getRecordKey(), updated);

    assertThrows(HoodieException.class, () -> table.handleUpdate(
        makeNewCommitTime(), "2016/01/31", FSUtils.createNewFileIdPfx(), keyToNewRecords, null));
  }

  @Test
  public void testRollbackBootstrapRestoresTableToInitialState() throws Exception {
    // The metadata table is rebuilt by a bootstrap re-attempt, and restoring it back past its own first base file
    // is not supported, so keep it out of this test.
    Properties props = new Properties();
    props.setProperty(HoodieMetadataConfig.ENABLE.key(), "false");
    HoodieWriteConfig config = makeHoodieClientConfigBuilder().withProps(props).build();
    SparkRDDWriteClient writeClient = getHoodieWriteClient(config);

    String instantTime = writeClient.startCommit();
    List<HoodieRecord> records = Collections.singletonList(
        createSimpleRecord("key-0", "2016-01-31T03:16:41.415Z", 10));
    JavaRDD<WriteStatus> writeStatuses = writeClient.insert(jsc.parallelize(records, 1), instantTime);
    writeClient.commit(instantTime, writeStatuses, Option.empty(), COMMIT_ACTION,
        Collections.emptyMap(), Option.empty());

    metaClient = HoodieTableMetaClient.reload(metaClient);
    assertFalse(metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().empty());

    HoodieSparkCopyOnWriteTable table =
        (HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient);
    table.rollbackBootstrap(context, makeNewCommitTime());

    metaClient = HoodieTableMetaClient.reload(metaClient);
    assertTrue(metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().empty());
  }

  /**
   * A merge handle that records the numUpdates it receives, to assert the end-to-end propagation
   * from workload profiling. Only valid in local-mode tests where the executor shares the JVM.
   */
  public static class NumUpdatesRecordingMergeHandle<T, I, K, O> extends HoodieWriteMergeHandle<T, I, K, O> {
    public static final AtomicLong RECORDED_NUM_UPDATES = new AtomicLong(Long.MIN_VALUE);

    public NumUpdatesRecordingMergeHandle(HoodieWriteConfig config, String instantTime, HoodieTable<T, I, K, O> hoodieTable,
                                          MergeContext<T> mergeContext, String partitionPath, String fileId,
                                          TaskContextSupplier taskContextSupplier, Option<BaseKeyGenerator> keyGeneratorOpt) {
      super(config, instantTime, hoodieTable, mergeContext, partitionPath, fileId, taskContextSupplier, keyGeneratorOpt);
      RECORDED_NUM_UPDATES.set(mergeContext.getNumUpdates());
    }
  }

  /**
   * A key generator that deliberately does not extend {@link org.apache.hudi.keygen.BaseKeyGenerator}, which is the
   * only shape supported when the meta fields are turned off.
   */
  public static class NonBaseKeyGenerator implements KeyGeneratorInterface {

    public NonBaseKeyGenerator(TypedProperties props) {
      // The config only has to be loadable; it is rejected before it is ever used.
    }

    @Override
    public HoodieKey getKey(GenericRecord record) {
      return new HoodieKey(record.get("_row_key").toString(), "2016/01/31");
    }

    @Override
    public List<String> getRecordKeyFieldNames() {
      return Collections.singletonList("_row_key");
    }
  }

  /**
   * For any index other than BUCKET, handleUpdate must route straight to the merge handle without looking up the
   * latest base file: on executors that lookup is a remote file-system-view call, and only the bucket-index
   * fallback to insert consults it.
   */
  @ParameterizedTest
  @EnumSource(value = HoodieIndex.IndexType.class, names = {"BLOOM", "SIMPLE"})
  public void testHandleUpdateSkipsBaseFileLookupForNonBucketIndex(HoodieIndex.IndexType indexType) {
    HoodieWriteConfig config = makeHoodieClientConfigBuilder().withProps(makeIndexConfig(indexType)).build();
    HoodieSparkCopyOnWriteTable table = spy((HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient));
    UpdateRoutingRecordingExecutor executor = new UpdateRoutingRecordingExecutor(context, config, table, makeNewCommitTime());
    clearInvocations(table);

    String fileId = UUID.randomUUID().toString();
    HoodieRecord record = createSimpleRecord("key-0", "2016-01-31T03:16:41.415Z", 0);
    assertThrows(MergeHandleRequestedException.class,
        () -> executor.handleUpdate(record.getPartitionPath(), fileId, 1, Collections.singletonList(record).iterator()));

    assertEquals(Collections.singletonList(fileId), executor.mergedFileIds);
    assertEquals(Collections.emptyList(), executor.insertedFileIdPrefixes);
    verify(table, never()).getBaseFileOnlyView();
  }

  /**
   * With the bucket index, handleUpdate must still fall back to insert when the file group has no base file yet,
   * and merge when it has one.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testHandleUpdateWithBucketIndexChecksBaseFile(boolean baseFileExists) throws Exception {
    HoodieWriteConfig config = makeHoodieClientConfigBuilder().withProps(makeIndexConfig(HoodieIndex.IndexType.BUCKET)).build();
    HoodieSparkCopyOnWriteTable table = spy((HoodieSparkCopyOnWriteTable) HoodieSparkTable.create(config, context, metaClient));
    String fileId = UUID.randomUUID().toString();
    HoodieRecord record = createSimpleRecord("key-0", "2016-01-31T03:16:41.415Z", 0);
    String partitionPath = record.getPartitionPath();
    if (baseFileExists) {
      BaseFileOnlyView baseFileOnlyView = mock(BaseFileOnlyView.class);
      when(baseFileOnlyView.getLatestBaseFile(partitionPath, fileId)).thenReturn(Option.of(mock(HoodieBaseFile.class)));
      doReturn(baseFileOnlyView).when(table).getBaseFileOnlyView();
    }
    UpdateRoutingRecordingExecutor executor = new UpdateRoutingRecordingExecutor(context, config, table, makeNewCommitTime());
    clearInvocations(table);

    if (baseFileExists) {
      assertThrows(MergeHandleRequestedException.class,
          () -> executor.handleUpdate(partitionPath, fileId, 1, Collections.singletonList(record).iterator()));
      assertEquals(Collections.singletonList(fileId), executor.mergedFileIds);
      assertEquals(Collections.emptyList(), executor.insertedFileIdPrefixes);
    } else {
      executor.handleUpdate(partitionPath, fileId, 1, Collections.singletonList(record).iterator());
      assertEquals(Collections.emptyList(), executor.mergedFileIds);
      assertEquals(Collections.singletonList(fileId), executor.insertedFileIdPrefixes);
    }
    verify(table).getBaseFileOnlyView();
  }

  /**
   * Thrown by {@link UpdateRoutingRecordingExecutor} in place of creating a merge handle, so a test can observe that
   * handleUpdate chose the merge path without writing any file.
   */
  private static class MergeHandleRequestedException extends RuntimeException {
  }

  /**
   * Upsert executor that records whether handleUpdate routed a file group to the merge handle or fell back to
   * insert, instead of performing the write.
   */
  private static class UpdateRoutingRecordingExecutor extends SparkUpsertCommitActionExecutor {
    private final List<String> mergedFileIds = new ArrayList<>();
    private final List<String> insertedFileIdPrefixes = new ArrayList<>();

    UpdateRoutingRecordingExecutor(HoodieSparkEngineContext context, HoodieWriteConfig config, HoodieTable table, String instantTime) {
      super(context, config, table, instantTime, context.emptyHoodieData());
    }

    @Override
    protected HoodieMergeHandle getUpdateHandle(String partitionPath, String fileId, long numUpdates, Iterator recordItr) {
      mergedFileIds.add(fileId);
      throw new MergeHandleRequestedException();
    }

    @Override
    public Iterator<List<WriteStatus>> handleInsert(String idPfx, Iterator recordItr) {
      insertedFileIdPrefixes.add(idPfx);
      return Collections.emptyIterator();
    }
  }

  // methods below were copied from [[TestBulkInsertInternalPartitioner]]
  public static JavaRDD<HoodieRecord> generateTestRecordsForBulkInsert(JavaSparkContext jsc) {
    HoodieTestDataGenerator dataGenerator = new HoodieTestDataGenerator();
    // RDD partition 1
    List<HoodieRecord> records1 = dataGenerator.generateInserts("0", 100);
    // RDD partition 2
    List<HoodieRecord> records2 = dataGenerator.generateInserts("0", 150);
    return jsc.parallelize(records1, 1).union(jsc.parallelize(records2, 1));
  }

  public static JavaRDD<HoodieRecord> generateTestRecordsForBulkInsert(JavaSparkContext jsc, int count) {
    HoodieTestDataGenerator dataGenerator = new HoodieTestDataGenerator();
    List<HoodieRecord> records = dataGenerator.generateInserts("0", count);
    return jsc.parallelize(records, 1);
  }

  public static Map<String, Long> generateExpectedPartitionNumRecords(JavaRDD<HoodieRecord> records) {
    return records.map(record -> record.getPartitionPath()).countByValue();
  }
}
