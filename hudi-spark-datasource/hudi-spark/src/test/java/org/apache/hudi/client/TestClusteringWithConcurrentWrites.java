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

package org.apache.hudi.client;

import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.client.clustering.run.strategy.SparkSortAndSizeExecutionStrategy;
import org.apache.hudi.client.transaction.lock.InProcessLockProvider;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.FileSystemViewStorageType;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Row;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH;
import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH;
import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A writer and clustering work on the same file groups, in both orders and without optimistic concurrency control.
 *
 * <p>The tests compare the value of each key, because a hidden update does not change the number of rows. They also run without
 * the check and expect the write to be lost, to make sure that the scenario needs the check.
 */
class TestClusteringWithConcurrentWrites extends SparkClientFunctionalTestHarness {

  private static final int NUM_INSERTS = 60;
  private static final int NUM_CHANGES = 20;

  private final HoodieTestDataGenerator dataGen =
      new HoodieTestDataGenerator(new String[] {DEFAULT_FIRST_PARTITION_PATH, DEFAULT_SECOND_PARTITION_PATH});
  private List<HoodieKey> keys;
  private HoodieTableMetaClient metaClient;
  private int tableVersion;

  @ParameterizedTest
  @CsvSource({
      // table type, table version, operation, whether the writer starts before clustering is planned, check
      "COPY_ON_WRITE, CURRENT, UPSERT, false, true", "COPY_ON_WRITE, CURRENT, UPSERT, false, false",
      "COPY_ON_WRITE, CURRENT, DELETE, true, true", "COPY_ON_WRITE, CURRENT, DELETE, true, false",
      "MERGE_ON_READ, CURRENT, UPSERT, false, true", "MERGE_ON_READ, CURRENT, UPSERT, false, false",
      "MERGE_ON_READ, CURRENT, UPSERT, true, true", "MERGE_ON_READ, CURRENT, UPSERT, true, false",
      "MERGE_ON_READ, SIX, UPSERT, false, true", "MERGE_ON_READ, SIX, UPSERT, false, false",
      "MERGE_ON_READ, SIX, UPSERT, true, true", "MERGE_ON_READ, SIX, UPSERT, true, false"})
  void testWriterCommitsFirst(HoodieTableType tableType, String version, WriteOperationType operation, boolean startsBeforePlanning,
                              boolean check) throws Exception {
    initTable(tableType, version);
    HoodieWriteConfig config = writeConfig(check).build();
    try (SparkRDDWriteClient writer = getHoodieWriteClient(config);
         SparkRDDWriteClient clustering = getHoodieWriteClient(separateJobConfig(check))) {
      Map<String, String> before = insert(writer);
      List<Change> changes = new ArrayList<>();
      if (startsBeforePlanning) {
        changes.add(write(writer, operation));
      }
      String clusteringInstant = scheduleClustering(clustering);

      ClusteringWithConcurrentWrite.write = () -> {
        if (!startsBeforePlanning) {
          changes.add(write(writer, operation));
        }
        assertTrue(commit(writer, changes.get(0)));
        assertEquals(changes.get(0).applyTo(before), snapshot());
      };
      HoodieWriteMetadata<JavaRDD<WriteStatus>> result = clustering.cluster(clusteringInstant);
      assertEquals(1, changes.size());
      assertNull(ClusteringWithConcurrentWrite.write);
      Change change = changes.get(0);
      Map<String, String> expected = change.applyTo(before);
      if (!check) {
        assertTrue(result.getCommitMetadata().isPresent());
        assertLost(change, before, snapshot());
        return;
      }
      assertFalse(result.getCommitMetadata().isPresent());
      assertEquals(expected, snapshot());
      assertClusteringRemoved(clusteringInstant);

      // The next plan reads the write
      String nextClusteringInstant = scheduleClustering(clustering);
      assertTrue(clustering.cluster(nextClusteringInstant).getCommitMetadata().isPresent());
      assertEquals(Collections.singletonList(nextClusteringInstant), completedClusterings());
      assertEquals(expected, snapshot());
      assertCanUpdateAllKeys(writer, expected);
    }
  }

  @ParameterizedTest
  @CsvSource({
      // table type, table version, operation, whether clustering is planned before the writer starts, check
      "COPY_ON_WRITE, CURRENT, UPSERT, false, true", "COPY_ON_WRITE, CURRENT, UPSERT, false, false",
      "COPY_ON_WRITE, CURRENT, UPSERT, true, true", "COPY_ON_WRITE, CURRENT, UPSERT, true, false",
      "MERGE_ON_READ, CURRENT, DELETE, false, true", "MERGE_ON_READ, CURRENT, DELETE, false, false",
      "MERGE_ON_READ, SIX, UPSERT, false, true", "MERGE_ON_READ, SIX, UPSERT, false, false"})
  void testClusteringCommitsFirst(HoodieTableType tableType, String version, WriteOperationType operation, boolean plannedBeforeWrite,
                                  boolean check) throws Exception {
    initTable(tableType, version);
    HoodieWriteConfig config = writeConfig(check).build();
    try (SparkRDDWriteClient writer = getHoodieWriteClient(config); SparkRDDWriteClient clustering = getHoodieWriteClient(config)) {
      Map<String, String> before = insert(writer);
      String clusteringInstant = plannedBeforeWrite ? scheduleClustering(clustering) : null;
      Change change = write(writer, operation);
      if (!plannedBeforeWrite) {
        clusteringInstant = scheduleClustering(clustering);
      }
      // A commit prepares its table before it writes the files, so clustering can commit in between
      HoodieTable tableOfCommit = writer.createTable(config);
      // The writer has not committed, so clustering can
      assertTrue(clustering.cluster(clusteringInstant).getCommitMetadata().isPresent());
      assertEquals(before, snapshot());

      if (!check) {
        assertTrue(commit(writer, change, tableOfCommit));
        assertLost(change, before, snapshot());
        return;
      }
      HoodieWriteConflictException e = assertThrows(HoodieWriteConflictException.class, () -> commit(writer, change, tableOfCommit));
      assertTrue(e.getMessage().contains(clusteringInstant), e.getMessage());
      assertEquals(before, snapshot());

      Change retry = write(writer, operation);
      assertTrue(commit(writer, retry));
      Map<String, String> expected = retry.applyTo(before);
      assertEquals(expected, snapshot());
      assertCanUpdateAllKeys(writer, expected);
    }
  }

  /**
   * Writes that clustering does not hide do not conflict with it: to other file groups, to new file groups, and uncommitted ones.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testUnrelatedWritesDoNotConflict(HoodieTableType tableType) throws Exception {
    initTable(tableType, "CURRENT");
    HoodieWriteConfig config = writeConfig(true).build();
    HoodieWriteConfig clusteringConfig = writeConfig(true, DEFAULT_FIRST_PARTITION_PATH).build();
    try (SparkRDDWriteClient writer = getHoodieWriteClient(config); SparkRDDWriteClient otherWriter = getHoodieWriteClient(config);
         SparkRDDWriteClient clustering = getHoodieWriteClient(clusteringConfig)) {
      Map<String, String> before = insert(writer);
      String clusteringInstant = scheduleClustering(clustering);

      // Commits before clustering: an update of the other partition, and new file groups in the clustered partition
      Change update = upsert(writer, keysOf(DEFAULT_SECOND_PARTITION_PATH));
      assertTrue(commit(writer, update));
      String insertInstant = writer.startCommit();
      List<HoodieRecord> inserts = dataGen.generateInsertsForPartition(insertInstant, NUM_CHANGES, DEFAULT_FIRST_PARTITION_PATH);
      Change bulkInsert = new Change(insertInstant, inserts, Collections.emptyList(),
          writer.bulkInsert(jsc().parallelize(inserts, 1), insertInstant).collect());
      assertTrue(commit(writer, bulkInsert));
      Map<String, String> expected = bulkInsert.applyTo(update.applyTo(before));

      // Commits after clustering, but updates the other partition
      Change laterUpdate = upsert(writer, keysOf(DEFAULT_SECOND_PARTITION_PATH));
      // Never commits, but has written to the clustered file groups
      Change uncommitted = upsert(otherWriter, keysOf(DEFAULT_FIRST_PARTITION_PATH));
      assertFalse(uncommitted.statuses.isEmpty());

      assertTrue(clustering.cluster(clusteringInstant).getCommitMetadata().isPresent());
      assertEquals(Collections.singletonList(clusteringInstant), completedClusterings());
      assertEquals(expected, snapshot());
      assertTrue(commit(writer, laterUpdate));
      assertEquals(laterUpdate.applyTo(expected), snapshot());
    }
  }

  /**
   * The async clustering service must go on, since its failure stops a streaming writer.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testAsyncClusteringServiceDoesNotFail(HoodieTableType tableType) throws Exception {
    initTable(tableType, "CURRENT");
    HoodieWriteConfig config = writeConfig(true).build();
    try (SparkRDDWriteClient writer = getHoodieWriteClient(config); SparkRDDWriteClient clustering = getHoodieWriteClient(config)) {
      Map<String, String> before = insert(writer);
      String clusteringInstant = scheduleClustering(clustering);
      Change change = write(writer, WriteOperationType.UPSERT);
      assertTrue(commit(writer, change));

      new HoodieSparkClusteringClient<>(clustering).cluster(clusteringInstant);
      assertEquals(change.applyTo(before), snapshot());
      assertClusteringRemoved(clusteringInstant);
    }
  }

  /**
   * Runs a write once, while clustering is running.
   */
  public static class ClusteringWithConcurrentWrite<T> extends SparkSortAndSizeExecutionStrategy<T> {

    private static Runnable write = null;

    public ClusteringWithConcurrentWrite(HoodieTable table, HoodieEngineContext engineContext, HoodieWriteConfig writeConfig) {
      super(table, engineContext, writeConfig);
    }

    @Override
    public HoodieWriteMetadata<HoodieData<WriteStatus>> performClustering(HoodieClusteringPlan plan, HoodieSchema schema, String instantTime) {
      HoodieWriteMetadata<HoodieData<WriteStatus>> result = super.performClustering(plan, schema, instantTime);
      Runnable concurrentWrite = write;
      write = null;
      if (concurrentWrite != null) {
        concurrentWrite.run();
      }
      return result;
    }
  }

  private void initTable(HoodieTableType tableType, String version) throws IOException {
    tableVersion = version.equals("CURRENT") ? HoodieTableVersion.current().versionCode() : HoodieTableVersion.valueOf(version).versionCode();
    Properties props = getPropertiesForKeyGen(true);
    props.put(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), String.valueOf(tableVersion));
    props.put(HoodieTableConfig.VERSION.key(), String.valueOf(tableVersion));
    metaClient = getHoodieMetaClient(storageConf(), URI.create(basePath()).getPath(), props, tableType);
    assertEquals(tableVersion, metaClient.getTableConfig().getTableVersion().versionCode());
  }

  /**
   * A separate clustering job lists the files itself, and so sees files that are not committed yet.
   */
  private HoodieWriteConfig separateJobConfig(boolean check) {
    return writeConfig(check).withEmbeddedTimelineServerEnabled(false).withFileSystemViewConfig(
        FileSystemViewStorageConfig.newBuilder().withStorageType(FileSystemViewStorageType.MEMORY).build()).build();
  }

  private HoodieWriteConfig.Builder writeConfig(boolean check) {
    return writeConfig(check, null);
  }

  private HoodieWriteConfig.Builder writeConfig(boolean check, String clusteredPartition) {
    boolean recordIndex = tableVersion == HoodieTableVersion.current().versionCode();
    HoodieClusteringConfig.Builder clusteringConfig = HoodieClusteringConfig.newBuilder()
        .withClusteringMaxNumGroups(10).withClusteringTargetPartitions(0)
        .withClusteringExecutionStrategyClass(ClusteringWithConcurrentWrite.class.getName())
        .withClusteringUpdatesStrategy("org.apache.hudi.client.clustering.update.strategy.SparkAllowUpdateStrategy")
        .withClusteringCommitCheck(check);
    if (clusteredPartition != null) {
      clusteringConfig.withClusteringPartitionSelected(clusteredPartition);
    }
    return getConfigBuilder(true).withPath(metaClient.getBasePath())
        .withProps(getPropertiesForKeyGen(true))
        // An update of a small file is written to a new base file, and not to a log file, if the index does not support log files
        .withProps(Collections.singletonMap(HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key(), "0"))
        .withWriteTableVersion(tableVersion).withAutoUpgradeVersion(false)
        .withWriteConcurrencyMode(WriteConcurrencyMode.SINGLE_WRITER)
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .withCleanConfig(HoodieCleanConfig.newBuilder().withAutoClean(false)
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(recordIndex).withEnableGlobalRecordLevelIndex(recordIndex).build())
        .withIndexConfig(HoodieIndexConfig.newBuilder()
            .withIndexType(recordIndex ? HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX : HoodieIndex.IndexType.SIMPLE).build())
        .withClusteringConfig(clusteringConfig.build());
  }

  /**
   * A write that has written its files but is not committed.
   */
  private static class Change {
    private final String instantTime;
    private final List<HoodieRecord> upserts;
    private final List<HoodieKey> deletes;
    private final List<WriteStatus> statuses;

    Change(String instantTime, List<HoodieRecord> upserts, List<HoodieKey> deletes, List<WriteStatus> statuses) {
      this.instantTime = instantTime;
      this.upserts = upserts;
      this.deletes = deletes;
      this.statuses = statuses;
      assertNoWriteErrors(statuses);
      assertFalse(statuses.isEmpty());
    }

    Map<String, String> applyTo(Map<String, String> table) {
      Map<String, String> result = new TreeMap<>(table);
      upserts.forEach(record -> result.put(record.getRecordKey(), "rider-" + instantTime));
      deletes.forEach(key -> result.remove(key.getRecordKey()));
      return result;
    }
  }

  private Map<String, String> insert(SparkRDDWriteClient client) {
    String instantTime = client.startCommit();
    List<HoodieRecord> records = dataGen.generateInserts(instantTime, NUM_INSERTS);
    keys = records.stream().map(HoodieRecord::getKey).collect(Collectors.toList());
    Change inserts = new Change(instantTime, records, Collections.emptyList(),
        client.insert(jsc().parallelize(records, 1), instantTime).collect());
    assertTrue(commit(client, inserts));
    Map<String, String> expected = inserts.applyTo(Collections.emptyMap());
    assertEquals(NUM_INSERTS, expected.size());
    assertEquals(expected, snapshot());
    return expected;
  }

  /**
   * Changes the same keys on each call, so that a second call is a retry.
   */
  private Change write(SparkRDDWriteClient client, WriteOperationType operation) {
    List<HoodieKey> changedKeys = keys.subList(0, NUM_CHANGES);
    Change change;
    if (operation == WriteOperationType.UPSERT) {
      change = upsert(client, changedKeys);
    } else {
      String instantTime = client.startCommit();
      change = new Change(instantTime, Collections.emptyList(), changedKeys,
          client.delete(jsc().parallelize(changedKeys, 1), instantTime).collect());
    }
    // Changes of a merge-on-read table have to be in log files, which are checked differently
    boolean mergeOnRead = metaClient.getTableType() == HoodieTableType.MERGE_ON_READ;
    change.statuses.forEach(status -> assertEquals(mergeOnRead, FSUtils.isLogFile(new StoragePath(status.getStat().getPath()).getName())));
    return change;
  }

  private Change upsert(SparkRDDWriteClient client, List<HoodieKey> updatedKeys) {
    String instantTime = client.startCommit();
    List<HoodieRecord> updates = new ArrayList<>();
    for (HoodieKey key : updatedKeys) {
      try {
        updates.add(dataGen.generateUpdateRecord(key, instantTime));
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }
    return new Change(instantTime, updates, Collections.emptyList(), client.upsert(jsc().parallelize(updates, 1), instantTime).collect());
  }

  private List<HoodieKey> keysOf(String partition) {
    return keys.stream().filter(key -> key.getPartitionPath().equals(partition)).limit(NUM_CHANGES).collect(Collectors.toList());
  }

  private boolean commit(SparkRDDWriteClient client, Change change) {
    return client.commit(change.instantTime, jsc().parallelize(change.statuses, 1));
  }

  private boolean commit(SparkRDDWriteClient client, Change change, HoodieTable table) {
    TableWriteStats stats = new TableWriteStats(change.statuses.stream().map(WriteStatus::getStat).collect(Collectors.toList()));
    return client.commitStats(change.instantTime, stats, Option.empty(), metaClient.getCommitActionType(), Collections.emptyMap(), Option.empty(),
        true, Option.of(table));
  }

  private static String scheduleClustering(SparkRDDWriteClient client) {
    return ((Option<String>) client.scheduleClustering(Option.empty())).get();
  }

  /**
   * Reads the value of each key, and fails if a key has more than one row.
   */
  private Map<String, String> snapshot() {
    Map<String, String> result = new TreeMap<>();
    List<Row> rows = spark().read().format("hudi").load(metaClient.getBasePath().toString()).select("_row_key", "rider").collectAsList();
    rows.forEach(row -> assertNull(result.put(row.getString(0), row.getString(1)), "Duplicate key " + row.getString(0)));
    return result;
  }

  /**
   * The table is as before the write, although the write is committed.
   */
  private static void assertLost(Change change, Map<String, String> before, Map<String, String> actual) {
    assertFalse(change.upserts.isEmpty() && change.deletes.isEmpty());
    assertEquals(before, actual);
  }

  private void assertClusteringRemoved(String clusteringInstant) throws IOException {
    metaClient.reloadActiveTimeline();
    assertEquals(0, metaClient.getActiveTimeline().filterPendingReplaceOrClusteringTimeline().countInstants());
    assertEquals(Collections.emptyList(), completedClusterings());
    try (Stream<Path> files = Files.walk(Paths.get(metaClient.getBasePath().toString()))) {
      List<Path> dataFiles = files.filter(path -> !path.toString().contains("/.hoodie/") && path.getFileName().toString().contains(clusteringInstant))
          .collect(Collectors.toList());
      assertEquals(Collections.emptyList(), dataFiles, "Clustering left files behind");
    }
  }

  private List<String> completedClusterings() {
    return metaClient.reloadActiveTimeline().getCompletedReplaceTimeline().getInstantsAsStream().map(instant -> instant.requestedTime())
        .collect(Collectors.toList());
  }

  /**
   * Updates every key, which fails or leaves duplicates if the index still points to files that are gone.
   */
  private void assertCanUpdateAllKeys(SparkRDDWriteClient client, Map<String, String> table) {
    Change change = upsert(client, keys.stream().filter(key -> table.containsKey(key.getRecordKey())).collect(Collectors.toList()));
    assertEquals(table.size(), change.upserts.size());
    assertTrue(commit(client, change));
    assertEquals(change.applyTo(table), snapshot());
  }
}
