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

package org.apache.hudi.client.functional;

import org.apache.hudi.callback.common.HoodieWriteCommitCallbackMessage;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteClientTestUtils;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.clustering.plan.strategy.JavaSizeBasedClusteringPlanStrategy;
import org.apache.hudi.client.clustering.run.strategy.JavaSortAndSizeExecutionStrategy;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.util.CompactionUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteCommitCallbackConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieJavaTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.testutils.GenericRecordValidationTestUtils;
import org.apache.hudi.testutils.HoodieJavaClientTestHarness;
import org.apache.hudi.testutils.RecordingCommitCallback;

import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.common.testutils.HoodieTestUtils.TIMELINE_FACTORY;
import static org.apache.hudi.testutils.GenericRecordValidationTestUtils.assertDataInMORTable;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestHoodieJavaClientOnMergeOnReadStorage extends HoodieJavaClientTestHarness {

  @BeforeEach
  public void setUpTestTable() {
    testTable = HoodieTestTable.of(metaClient);
  }

  @Test
  public void testReadingMORTableWithoutBaseFile() throws Exception {
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(2).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    // Do insert and updates thrice one after the other.
    // Insert
    String commitTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, commitTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);
    // check that only log files exist
    try (SyncableFileSystemView fileSystemView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      Arrays.stream(dataGen.getPartitionPaths())
          .forEach(partition -> fileSystemView.getLatestFileSlices(partition).forEach(fileSlice -> assertTrue(fileSlice.getBaseFile().isEmpty())));
    }

    // Update
    String commitTimeBetweenPrevAndNew = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    updateBatch(config, client, commitTime, commitTimeBetweenPrevAndNew,
        Option.of(Arrays.asList(commitTimeBetweenPrevAndNew)), "000", 50, HoodieJavaWriteClient::upsert,
        false, false, 50, 100, 2, config.populateMetaFields(), INSTANT_GENERATOR);

    // Delete 5 records
    String prevCommitTime = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    deleteBatch(config, client, commitTime, prevCommitTime, "000", 25, false, false,
        0, 100, TIMELINE_FACTORY, INSTANT_GENERATOR);

    // Verify all the records.
    metaClient.reloadActiveTimeline();
    Map<String, GenericRecord> recordMap = GenericRecordValidationTestUtils.getRecordsMap(config, storageConf, dataGen);
    assertEquals(75, recordMap.size());
  }

  @Test
  void testCompactionMergesRecordsWithSkipMergeInWriteConfig() throws Exception {
    HoodieWriteConfig config = skipMergeConfig();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);
    Map<String, String> expected = writeInsertsUpdatesAndDeletes(client);

    compact(client);

    assertEquals(expected, readBaseFileRows());
  }

  @Test
  void testClusteringMergesRecordsWithSkipMergeInWriteConfig() throws Exception {
    HoodieWriteConfig config = skipMergeConfig();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);
    Map<String, String> expected = writeInsertsUpdatesAndDeletes(client);

    Option<String> clusteringTime = client.scheduleClustering(Option.empty());
    assertTrue(clusteringTime.isPresent());
    client.cluster(clusteringTime.get(), true);

    assertEquals(expected, readBaseFileRows());
  }

  private HoodieWriteConfig skipMergeConfig() {
    Properties mergeType = new Properties();
    mergeType.setProperty(HoodieReaderConfig.MERGE_TYPE.key(), HoodieReaderConfig.REALTIME_SKIP_MERGE);
    return getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.SIMPLE)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(1).build())
        .withClusteringConfig(HoodieClusteringConfig.newBuilder()
            .withClusteringSortColumns("_row_key")
            .withClusteringTargetPartitions(0)
            .withClusteringPlanStrategyClass(JavaSizeBasedClusteringPlanStrategy.class.getName())
            .withClusteringExecutionStrategyClass(JavaSortAndSizeExecutionStrategy.class.getName())
            .build())
        .withProps(mergeType)
        .build();
  }

  private Map<String, String> writeInsertsUpdatesAndDeletes(HoodieJavaWriteClient client) throws Exception {
    Map<String, String> riders = new TreeMap<>();
    String insertTime = client.startCommit();
    List<HoodieRecord> inserts = dataGen.generateInserts(insertTime, 20);
    inserts.forEach(record -> riders.put(record.getRecordKey(), "rider-" + insertTime));
    client.commit(insertTime, client.insert(inserts, insertTime));

    String updateTime = client.startCommit();
    List<HoodieRecord> updates = dataGen.generateUniqueUpdates(updateTime, 10);
    updates.forEach(record -> riders.put(record.getRecordKey(), "rider-" + updateTime));
    client.commit(updateTime, client.upsert(updates, updateTime));

    String deleteTime = client.startCommit();
    List<HoodieKey> deletes = dataGen.generateUniqueDeletes(5);
    deletes.forEach(key -> riders.remove(key.getRecordKey()));
    client.commit(deleteTime, client.delete(deletes, deleteTime));
    return riders;
  }

  private void compact(HoodieJavaWriteClient client) {
    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());
    client.commitCompaction(compactionTime.get(), client.compact(compactionTime.get()), Option.empty());
  }

  private Map<String, String> readBaseFileRows() throws Exception {
    metaClient.reloadActiveTimeline();
    Map<String, String> riders = new TreeMap<>();
    try (SyncableFileSystemView fileSystemView = getFileSystemView(metaClient)) {
      for (String partition : dataGen.getPartitionPaths()) {
        fileSystemView.getLatestBaseFiles(partition).forEach(baseFile ->
            HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(HoodieFileFormat.PARQUET)
                .readAvroRecords(storage, baseFile.getStoragePath())
                .forEach(row -> assertNull(riders.put(row.get("_row_key").toString(), row.get("rider").toString()),
                    "duplicate row for key " + row.get("_row_key"))));
      }
    }
    return riders;
  }

  @Test
  public void testCompactionOnMORTable() throws Exception {
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(2).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    // Do insert and updates thrice one after the other.
    // Insert
    String commitTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, commitTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);

    // Update
    String commitTimeBetweenPrevAndNew = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    updateBatch(config, client, commitTime, commitTimeBetweenPrevAndNew,
        Option.of(Arrays.asList(commitTimeBetweenPrevAndNew)), "000", 50, HoodieJavaWriteClient::upsert,
        false, false, 5, 100, 2, config.populateMetaFields(), INSTANT_GENERATOR);

    // Schedule and execute compaction.
    Option<String> timeStamp = client.scheduleCompaction(Option.empty());
    assertTrue(timeStamp.isPresent());
    HoodieWriteMetadata writeMetadata = client.compact(timeStamp.get());
    client.commitCompaction(timeStamp.get(), writeMetadata, Option.empty());
    assertTrue(metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(timeStamp.get()));
    // Verify all the records.
    metaClient.reloadActiveTimeline();
    assertDataInMORTable(config, commitTime, timeStamp.get(), storageConf, Arrays.asList(dataGen.getPartitionPaths()));
  }

  /**
   * Compaction reads native log files with the sizes recorded in the compaction plan instead of looking them up.
   */
  @Test
  void testCompactionTakesNativeLogFileSizesFromPlan() throws Exception {
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(2).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);
    String commitTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, commitTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);
    String prevCommitTime = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    updateBatch(config, client, commitTime, prevCommitTime,
        Option.of(Arrays.asList(prevCommitTime)), "000", 50, HoodieJavaWriteClient::upsert,
        false, false, 5, 100, 2, config.populateMetaFields(), INSTANT_GENERATOR);
    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());
    List<StoragePath> logPaths = CompactionUtils.getCompactionPlan(metaClient, compactionTime.get()).getOperations().stream()
        .flatMap(op -> op.getDeltaFilePaths().stream()
            .map(name -> new StoragePath(FSUtils.constructAbsolutePath(basePath, op.getPartitionPath()), name)))
        .collect(Collectors.toList());
    assertFalse(logPaths.isEmpty());
    assertTrue(logPaths.stream().allMatch(path -> FSUtils.isNativeLogFile(path.getName())), "native log files expected: " + logPaths);

    StorageConfiguration<Configuration> recordingConf = HadoopFSUtils.getStorageConfWithCopy(storageConf.unwrapAs(Configuration.class));
    RecordingLocalFileSystem.register(recordingConf.unwrap());
    HoodieTableMetaClient recordingMetaClient = HoodieTableMetaClient.builder().setConf(recordingConf).setBasePath(basePath).build();
    RecordingLocalFileSystem.reset();
    HoodieWriteMetadata<List<WriteStatus>> writeMetadata;
    try (RecordingLocalFileSystem.Scope ignored = RecordingLocalFileSystem.withScope(() -> true)) {
      writeMetadata = HoodieJavaTable.create(config, context, recordingMetaClient).compact(context, compactionTime.get());
    }
    client.commitCompaction(compactionTime.get(), writeMetadata, Option.empty());
    for (StoragePath logPath : logPaths) {
      Predicate<Call> onLogFile = Call.pathEndsWith("/" + logPath.getName());
      assertTrue(RecordingLocalFileSystem.count(onLogFile.and(Call.operation("open"))) > 0,
          "compaction must read " + logPath + " through the recording file system");
      // Only the two Parquet footer reads (block header, schema) and the Parquet record reader look up the status.
      Predicate<Call> statusLookup = onLogFile.and(Call.operation("getFileStatus", "exists"));
      assertEquals(3, RecordingLocalFileSystem.count(statusLookup), () -> RecordingLocalFileSystem.describe(statusLookup));
    }
    metaClient.reloadActiveTimeline();
    assertDataInMORTable(config, commitTime, compactionTime.get(), storageConf, Arrays.asList(dataGen.getPartitionPaths()));
  }

  @Test
  public void testAsyncCompactionOnMORTable() throws Exception {
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(2).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    // Do insert and updates thrice one after the other.
    // Insert
    String commitTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, commitTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);

    // Update
    String commitTimeBetweenPrevAndNew = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    updateBatch(config, client, commitTime, commitTimeBetweenPrevAndNew,
        Option.of(Arrays.asList(commitTimeBetweenPrevAndNew)), "000", 50, HoodieJavaWriteClient::upsert,
        false, false, 5, 100, 2, config.populateMetaFields(), INSTANT_GENERATOR);

    // Schedule compaction but do not run it
    Option<String> timeStamp = client.scheduleCompaction(Option.empty());
    assertTrue(timeStamp.isPresent());

    commitTimeBetweenPrevAndNew = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    updateBatch(config, client, commitTime, commitTimeBetweenPrevAndNew,
        Option.of(Arrays.asList(commitTimeBetweenPrevAndNew)), "000", 50, HoodieJavaWriteClient::upsert,
        false, false, 5, 150, 2, config.populateMetaFields(), INSTANT_GENERATOR);
    // Verify all the records.
    metaClient.reloadActiveTimeline();
    assertDataInMORTable(config, commitTime, timeStamp.get(), storageConf, Arrays.asList(dataGen.getPartitionPaths()));

    // now run compaction
    HoodieWriteMetadata writeMetadata = client.compact(timeStamp.get());
    client.commitCompaction(timeStamp.get(), writeMetadata, Option.empty());
    assertTrue(metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(timeStamp.get()));

    // Verify all the records.
    metaClient.reloadActiveTimeline();
    assertDataInMORTable(config, commitTime, timeStamp.get(), storageConf, Arrays.asList(dataGen.getPartitionPaths()));

    commitTimeBetweenPrevAndNew = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    updateBatch(config, client, commitTime, commitTimeBetweenPrevAndNew,
        Option.of(Arrays.asList(commitTimeBetweenPrevAndNew)), "000", 50, HoodieJavaWriteClient::upsert,
        false, false, 5, 200, 2, config.populateMetaFields(), INSTANT_GENERATOR);
    // Verify all the records.
    metaClient.reloadActiveTimeline();
    assertDataInMORTable(config, commitTime, timeStamp.get(), storageConf, Arrays.asList(dataGen.getPartitionPaths()));
  }

  @Override
  protected HoodieTableType getTableType() {
    return HoodieTableType.MERGE_ON_READ;
  }

  /**
   * Each delta commit records its own operation type, also when the same client ran a compaction
   * between the write and its commit, or right before the write.
   */
  @Test
  void testDeltaCommitsRecordTheirOwnOperationTypeAroundCompaction() throws Exception {
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(1).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    String insertTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, insertTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);
    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());

    String upsertTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, upsertTime);
    List<WriteStatus> statuses = client.upsert(dataGen.generateUniqueUpdates(upsertTime, 10), upsertTime);
    client.commitCompaction(compactionTime.get(), client.compact(compactionTime.get()), Option.empty());
    client.commit(upsertTime, statuses);

    String nextUpsertTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, nextUpsertTime);
    client.commit(nextUpsertTime, client.upsert(dataGen.generateUniqueUpdates(nextUpsertTime, 10), nextUpsertTime));

    assertEquals(WriteOperationType.COMPACT, operationTypeOf(compactionTime.get()));
    assertEquals(WriteOperationType.UPSERT, operationTypeOf(upsertTime));
    assertEquals(WriteOperationType.UPSERT, operationTypeOf(nextUpsertTime));
  }

  /**
   * A delta commit records its own operation type when a compaction of the same client starts with a meta client whose
   * timeline was loaded before the write started.
   */
  @Test
  void testDeltaCommitRecordsItsOwnOperationTypeAfterCompactionWithStaleTimeline() throws Exception {
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(1).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    String insertTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, insertTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);
    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());
    HoodieTableMetaClient staleMetaClient = HoodieTableMetaClient.reload(metaClient);
    staleMetaClient.reloadActiveTimeline();

    String upsertTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, upsertTime);
    List<WriteStatus> statuses = client.upsert(dataGen.generateUniqueUpdates(upsertTime, 10), upsertTime);
    client.preWrite(compactionTime.get(), WriteOperationType.COMPACT, staleMetaClient);
    assertEquals(Collections.singletonMap(upsertTime, WriteOperationType.UPSERT), client.getOperationTypesByInstant());
    client.commitCompaction(compactionTime.get(), client.compact(compactionTime.get()), Option.empty());
    client.commit(upsertTime, statuses);

    assertEquals(WriteOperationType.COMPACT, operationTypeOf(compactionTime.get()));
    assertEquals(WriteOperationType.UPSERT, operationTypeOf(upsertTime));
    assertEquals(Collections.emptyMap(), client.getOperationTypesByInstant());
  }

  /**
   * The client forgets the operation type of a write once it commits, auto-commits, fails or has its resources
   * released, and tracks none for a compaction.
   */
  @Test
  void testOperationTypesAreReleasedAfterEachWrite() throws Exception {
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(1).build())
        .withProps(Collections.singletonMap(HoodieWriteConfig.ALLOW_EMPTY_COMMIT.key(), "false"))
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    String insertTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, insertTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);
    assertEquals(Collections.emptyMap(), client.getOperationTypesByInstant());

    String emptyTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, emptyTime);
    client.commit(emptyTime, client.upsert(Collections.emptyList(), emptyTime));
    assertEquals(Collections.emptyMap(), client.getOperationTypesByInstant(), "after a skipped empty commit");

    String failedCommitTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, failedCommitTime);
    List<WriteStatus> statuses = client.upsert(dataGen.generateUniqueUpdates(failedCommitTime, 10), failedCommitTime);
    BiConsumer<HoodieTableMetaClient, HoodieCommitMetadata> failingPreCommit = (tableMetaClient, metadata) -> {
      throw new HoodieException("failing the commit");
    };
    assertThrows(HoodieException.class, () -> client.commit(failedCommitTime, statuses, Option.empty(),
        HoodieTimeline.DELTA_COMMIT_ACTION, Collections.emptyMap(), Option.of(failingPreCommit), Option.empty()));
    assertEquals(Collections.emptyMap(), client.getOperationTypesByInstant(), "after a failed commit");

    String uncommittedTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, uncommittedTime);
    client.upsert(dataGen.generateUniqueUpdates(uncommittedTime, 10), uncommittedTime);
    assertEquals(Collections.singletonMap(uncommittedTime, WriteOperationType.UPSERT), client.getOperationTypesByInstant());
    String nextTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, nextTime);
    client.commit(nextTime, client.upsert(dataGen.generateUniqueUpdates(nextTime, 10), nextTime));
    assertEquals(Collections.singletonMap(uncommittedTime, WriteOperationType.UPSERT), client.getOperationTypesByInstant(),
        "a pending write keeps its operation type across another write");
    client.releaseResources(uncommittedTime);
    assertEquals(Collections.emptyMap(), client.getOperationTypesByInstant(), "after releasing the resources of a write");
    client.rollback(failedCommitTime);
    client.rollback(uncommittedTime);

    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());
    client.commitCompaction(compactionTime.get(), client.compact(compactionTime.get()), Option.empty());
    assertEquals(Collections.emptyMap(), client.getOperationTypesByInstant(), "after a compaction");

    String autoCommitTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, autoCommitTime);
    client.preWrite(autoCommitTime, WriteOperationType.DELETE_PARTITION, metaClient);
    assertEquals(Collections.singletonMap(autoCommitTime, WriteOperationType.DELETE_PARTITION), client.getOperationTypesByInstant());
    HoodieWriteMetadata<List<WriteStatus>> autoCommitResult = new HoodieWriteMetadata<>();
    autoCommitResult.setWriteStatuses(Collections.emptyList());
    autoCommitResult.setCommitMetadata(Option.of(new HoodieCommitMetadata()));
    autoCommitResult.setCommitted(true);
    client.postWrite(autoCommitResult, autoCommitTime, HoodieJavaTable.create(config, context, metaClient));
    assertEquals(Collections.emptyMap(), client.getOperationTypesByInstant(), "after an auto-committed write");
  }

  private WriteOperationType operationTypeOf(String instantTime) throws Exception {
    HoodieTimeline completedTimeline = metaClient.reloadActiveTimeline().filterCompletedInstants();
    HoodieInstant instant = completedTimeline.getInstantsAsStream()
        .filter(i -> i.requestedTime().equals(instantTime)).findFirst().get();
    return completedTimeline.readCommitMetadata(instant).getOperationType();
  }

  @Test
  public void testWriteCommitCallbackFiresOnCompaction() throws Exception {
    RecordingCommitCallback.reset();
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(2).build())
        .withCallbackConfig(HoodieWriteCommitCallbackConfig.newBuilder()
            .writeCommitCallbackOn("true")
            .withCallbackClass(RecordingCommitCallback.class.getName())
            .build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    // Two delta commits through the auto-commit path.
    String commitTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, commitTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);
    String prevCommit = commitTime;
    commitTime = WriteClientTestUtils.createNewInstantTime();
    updateBatch(config, client, commitTime, prevCommit,
        Option.of(Arrays.asList(prevCommit)), "000", 50, HoodieJavaWriteClient::upsert,
        false, false, 5, 100, 2, config.populateMetaFields(), INSTANT_GENERATOR);

    // The callback must fire for the auto-committed delta commits with the deltacommit action.
    assertTrue(RecordingCommitCallback.messages().stream().anyMatch(m ->
            HoodieTimeline.DELTA_COMMIT_ACTION.equals(m.getCommitActionType().orElse(null))),
        "callback must fire for delta commits");

    // Schedule, execute and commit compaction.
    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());
    HoodieWriteMetadata writeMetadata = client.compact(compactionTime.get());
    client.commitCompaction(compactionTime.get(), writeMetadata, Option.empty());
    assertTrue(metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(compactionTime.get()));

    // The callback must fire exactly once for the compaction completion, reporting the completed
    // timeline action (commit).
    List<HoodieWriteCommitCallbackMessage> compactionMessages = RecordingCommitCallback.messages().stream()
        .filter(m -> m.getCommitTime().equals(compactionTime.get()))
        .collect(Collectors.toList());
    assertEquals(1, compactionMessages.size(), "callback must fire once for the compaction commit");
    assertEquals(HoodieTimeline.COMMIT_ACTION, compactionMessages.get(0).getCommitActionType().orElse(null));
    assertNotNull(compactionMessages.get(0).getPrevFilePaths(), "prevFilePaths must never be null");
  }

  @Test
  public void testWriteCommitCallbackFiresOnClustering() throws Exception {
    RecordingCommitCallback.reset();
    HoodieClusteringConfig clusteringConfig = HoodieClusteringConfig.newBuilder()
        .withClusteringMaxNumGroups(10)
        .withClusteringSortColumns("_row_key")
        .withClusteringTargetPartitions(0)
        .withClusteringPlanStrategyClass(JavaSizeBasedClusteringPlanStrategy.class.getName())
        .withClusteringExecutionStrategyClass(JavaSortAndSizeExecutionStrategy.class.getName())
        .build();
    HoodieWriteConfig config = getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA,
        HoodieIndex.IndexType.INMEMORY)
        .withClusteringConfig(clusteringConfig)
        .withCallbackConfig(HoodieWriteCommitCallbackConfig.newBuilder()
            .writeCommitCallbackOn("true")
            .withCallbackClass(RecordingCommitCallback.class.getName())
            .build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    // Two inserts create base-file groups that clustering can rewrite.
    String commitTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, commitTime, "000", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 100, 1, Option.empty(), INSTANT_GENERATOR);
    commitTime = WriteClientTestUtils.createNewInstantTime();
    insertBatch(config, client, commitTime, "001", 100, HoodieJavaWriteClient::insert,
        false, false, 100, 200, 2, Option.empty(), INSTANT_GENERATOR);

    // Schedule and execute clustering inline (shouldComplete = true completes the commit).
    Option<String> clusteringTime = client.scheduleClustering(Option.empty());
    assertTrue(clusteringTime.isPresent(), "expected a clustering plan to be scheduled");
    client.cluster(clusteringTime.get(), true);
    assertTrue(metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(clusteringTime.get()));

    // The callback must fire once for the clustering completion, reporting the action actually on
    // the timeline (replacecommit).
    List<HoodieWriteCommitCallbackMessage> clusteringMessages = RecordingCommitCallback.messages().stream()
        .filter(m -> m.getCommitTime().equals(clusteringTime.get()))
        .collect(Collectors.toList());
    assertEquals(1, clusteringMessages.size(), "callback must fire once for the clustering commit");
    assertEquals(HoodieTimeline.REPLACE_COMMIT_ACTION, clusteringMessages.get(0).getCommitActionType().orElse(null));
    // Clustering writes new file groups, so every stat carries NULL_COMMIT and no prev path resolves.
    assertTrue(clusteringMessages.get(0).getPrevFilePaths().isEmpty());
  }

}
