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

import org.apache.hudi.AvroConversionUtils;
import org.apache.hudi.DefaultSparkRecordMerger;
import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieEmptyRecord;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType;
import org.apache.hudi.common.model.HoodieSparkRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.SerializableIndexedRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.table.HoodieSparkTable;
import org.apache.hudi.tableformat.TestTableFormat;
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness;

import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.HoodieInternalRowUtils;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.NO_ROW_LINEAGE;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.assertNewRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.assertRowLineageChangesWithCommitSeqNo;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.assertUpdatedRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.deriveRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.hasRowLineageColumns;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.readStoredRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.storedOnUpdate;
import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Functional test for the row lineage columns of an external table format, see
 * {@link org.apache.hudi.common.HoodieTableFormat#getFormatMetaColumns()}, on a copy-on-write table written
 * with the Spark write client, on a merge-on-read table in the update-as-delete-insert write mode, and for a record a
 * global index moves to another partition. Reading and writing Spark records needs the Spark version adapter of the
 * Spark datasource modules, where a subclass runs this test with Spark records.
 */
@Tag("functional")
public class TestSparkCopyOnWriteRowLineageForTestFormat extends SparkClientFunctionalTestHarness {

  private static final String PARTITION = HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH;
  private static final String OTHER_PARTITION = HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH;

  @AfterAll
  static void tearDownTableFormat() {
    TestTableFormat.tearDown();
  }

  /**
   * Returns the type of the records the merge reads and writes.
   */
  protected HoodieRecordType getRecordType() {
    return HoodieRecordType.AVRO;
  }

  protected HoodieTableMetaClient initTable() throws IOException {
    return initTable(HoodieTableType.COPY_ON_WRITE);
  }

  protected HoodieTableMetaClient initTable(HoodieTableType tableType) throws IOException {
    HoodieTableMetaClient metaClient = TestTableFormat.setTableFormatConfigs(HoodieTableMetaClient.newTableBuilder()
        .setTableName("test-trip-table")
        .setTableType(tableType)
        .setTableFormat("test-format")
        .initTable(storageConf().newInstance(), basePath()), Collections.singletonMap(TestTableFormat.ROW_LINEAGE_ENABLED, "true"));
    assertEquals(2, metaClient.getTableFormat().getFormatMetaColumns().size());
    return metaClient;
  }

  protected HoodieWriteConfig buildConfig(HoodieTableMetaClient metaClient, HoodieRecordType recordType, long smallFileSize,
                                          HoodieClusteringConfig clusteringConfig) {
    return buildConfig(metaClient, recordType, smallFileSize, clusteringConfig, Collections.emptyMap());
  }

  protected HoodieWriteConfig buildConfig(HoodieTableMetaClient metaClient, HoodieRecordType recordType, long smallFileSize,
                                          HoodieClusteringConfig clusteringConfig, Map<String, String> props) {
    HoodieWriteConfig.Builder configBuilder = getConfigBuilder(true, false, HoodieIndex.IndexType.SIMPLE, smallFileSize, clusteringConfig)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withEmbeddedTimelineServerEnabled(false)
        .withProps(props);
    if (recordType == HoodieRecordType.SPARK) {
      configBuilder.withRecordMergeImplClasses(DefaultSparkRecordMerger.class.getName());
    }
    HoodieWriteConfig config = configBuilder.build();
    // The merge reads and writes records of the given type
    assertEquals(recordType, HoodieSparkTable.create(config, context(), metaClient).getRecordContextForWrite().getEngineRecordType());
    return config;
  }

  @Test
  void testUpsertKeepsRowLineageOfUnchangedRecords() throws IOException {
    HoodieRecordType recordType = getRecordType();
    HoodieTableMetaClient metaClient = initTable();
    // The table format keeps the row lineage it assigns by the base path of the meta client
    String tableBasePath = metaClient.getBasePath().toString();
    HoodieWriteConfig config = buildConfig(metaClient, recordType, 1024 * 1024 * 1024L, HoodieClusteringConfig.newBuilder().build());
    HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(new String[] {PARTITION});
    try (SparkRDDWriteClient client = getHoodieWriteClient(config)) {
      List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 20, PARTITION);
      write(client, toRecordType(inserts, recordType));
      HoodieBaseFile baseFile1 = getOnlyLatestBaseFile(metaClient);
      assertFalse(hasRowLineageColumns(storageConf(), baseFile1));
      Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf(), tableBasePath, baseFile1);
      assertEquals(keys(inserts), rowLineage1.keySet());

      // The rewrite updates and deletes records in the middle of the base file, and adds new records
      List<HoodieRecord> updates = Arrays.asList(inserts.get(1), inserts.get(7), inserts.get(13));
      List<HoodieRecord> deletes = Arrays.asList(inserts.get(4), inserts.get(10));
      List<HoodieRecord> newInserts = dataGen.generateInsertsForPartition("002", 4, PARTITION);
      List<HoodieRecord> records = new ArrayList<>(dataGen.generateUpdates("002", updates));
      records.addAll(dataGen.generateDeletesFromExistingRecords(deletes));
      records.addAll(newInserts);
      write(client, toRecordType(records, recordType));
      HoodieBaseFile baseFile2 = getOnlyLatestBaseFile(metaClient);
      assertEquals(baseFile1.getFileId(), baseFile2.getFileId());
      assertNotEquals(baseFile1.getFileName(), baseFile2.getFileName());

      Map<String, Pair<Long, Long>> expectedStored = new LinkedHashMap<>(rowLineage1);
      expectedStored.keySet().removeAll(keys(deletes));
      keys(updates).forEach(key -> expectedStored.put(key, storedOnUpdate(rowLineage1.get(key))));
      keys(newInserts).forEach(key -> expectedStored.put(key, NO_ROW_LINEAGE));
      assertEquals(expectedStored, readStoredRowLineage(storageConf(), baseFile2));
      Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf(), tableBasePath, baseFile2);
      assertNewRowLineage(tableBasePath, baseFile2, rowLineage2, keys(newInserts), rowLineage1.values());
      assertUpdatedRowLineage(tableBasePath, baseFile2, rowLineage2, keys(updates), rowLineage1);
      assertRowLineageChangesWithCommitSeqNo(storageConf(), tableBasePath, baseFile1, baseFile2, 15, 3);
    }
  }

  /**
   * An insert of new records only into the existing small base file goes through the concat handle, which carries
   * the records of the base file over unchanged and appends the new ones.
   */
  @Test
  void testInsertIntoSmallFileKeepsRowLineageOfExistingRecords() throws IOException {
    HoodieRecordType recordType = getRecordType();
    HoodieTableMetaClient metaClient = initTable();
    String tableBasePath = metaClient.getBasePath().toString();
    HoodieWriteConfig config = buildConfig(metaClient, recordType, 1024 * 1024 * 1024L, HoodieClusteringConfig.newBuilder().build());
    HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(new String[] {PARTITION});
    try (SparkRDDWriteClient client = getHoodieWriteClient(config)) {
      List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
      write(client, toRecordType(inserts, recordType), false);
      HoodieBaseFile baseFile1 = getOnlyLatestBaseFile(metaClient);
      Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf(), tableBasePath, baseFile1);

      List<HoodieRecord> newInserts = dataGen.generateInsertsForPartition("002", 5, PARTITION);
      write(client, toRecordType(newInserts, recordType), false);
      HoodieBaseFile baseFile2 = getOnlyLatestBaseFile(metaClient);
      assertEquals(baseFile1.getFileId(), baseFile2.getFileId());
      assertNotEquals(baseFile1.getFileName(), baseFile2.getFileName());

      Map<String, Pair<Long, Long>> expectedStored = new LinkedHashMap<>(rowLineage1);
      keys(newInserts).forEach(key -> expectedStored.put(key, NO_ROW_LINEAGE));
      assertEquals(expectedStored, readStoredRowLineage(storageConf(), baseFile2));
      assertNewRowLineage(tableBasePath, baseFile2, deriveRowLineage(storageConf(), tableBasePath, baseFile2), keys(newInserts), rowLineage1.values());
      assertRowLineageChangesWithCommitSeqNo(storageConf(), tableBasePath, baseFile1, baseFile2, 10, 0);
    }
  }

  /**
   * The update-as-delete-insert write mode moves the new version of an updated row of a merge-on-read table to a new
   * file group, where it keeps the row ID of the row it replaces, whether that row derives its row ID from its
   * position or stores it, and gets the sequence number of its new base file.
   */
  @Test
  void testMergeOnReadUpdatesAsDeletesAndInsertsKeepRowIds() throws IOException {
    HoodieRecordType recordType = getRecordType();
    HoodieTableMetaClient metaClient = initTable(HoodieTableType.MERGE_ON_READ);
    String tableBasePath = metaClient.getBasePath().toString();
    Map<String, String> props = new HashMap<>();
    props.put(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "_row_key");
    props.put(HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key(), "true");
    HoodieWriteConfig config = buildConfig(metaClient, recordType, 1024 * 1024 * 1024L, HoodieClusteringConfig.newBuilder().build(), props);
    assertTrue(config.shouldWriteUpdatesAsDeletesAndInserts());
    HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(new String[] {PARTITION});
    try (SparkRDDWriteClient client = getHoodieWriteClient(config)) {
      List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
      write(client, toRecordType(inserts, recordType));
      HoodieBaseFile baseFile1 = getOnlyLatestBaseFile(metaClient);
      Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf(), tableBasePath, baseFile1);

      List<HoodieRecord> updates2 = Arrays.asList(inserts.get(1), inserts.get(4), inserts.get(8));
      write(client, toRecordType(dataGen.generateUpdates("002", updates2), recordType));
      HoodieBaseFile baseFile2 = getOnlyNewBaseFile(metaClient, Collections.singleton(baseFile1.getFileId()));
      Map<String, Pair<Long, Long>> expectedStored2 = new HashMap<>();
      keys(updates2).forEach(key -> expectedStored2.put(key, storedOnUpdate(rowLineage1.get(key))));
      assertEquals(expectedStored2, new HashMap<>(readStoredRowLineage(storageConf(), baseFile2)));
      Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf(), tableBasePath, baseFile2);
      assertUpdatedRowLineage(tableBasePath, baseFile2, rowLineage2, keys(updates2), rowLineage1);

      List<HoodieRecord> updates3 = Arrays.asList(inserts.get(4), inserts.get(6));
      write(client, toRecordType(dataGen.generateUpdates("003", updates3), recordType));
      HoodieBaseFile baseFile3 = getOnlyNewBaseFile(metaClient, new HashSet<>(Arrays.asList(baseFile1.getFileId(), baseFile2.getFileId())));
      Map<String, Pair<Long, Long>> rowLineageBefore3 = new HashMap<>(rowLineage1);
      rowLineageBefore3.putAll(rowLineage2);
      Map<String, Pair<Long, Long>> expectedStored3 = new HashMap<>();
      keys(updates3).forEach(key -> expectedStored3.put(key, storedOnUpdate(rowLineageBefore3.get(key))));
      assertEquals(expectedStored3, new HashMap<>(readStoredRowLineage(storageConf(), baseFile3)));
      assertUpdatedRowLineage(tableBasePath, baseFile3, deriveRowLineage(storageConf(), tableBasePath, baseFile3), keys(updates3), rowLineageBefore3);
    }
  }

  /**
   * Table type, global index type, whether updates are written as deletes and inserts, and the small file size, which
   * routes the records inserted into a partition to its existing base file when it is not 0.
   */
  private static Stream<Arguments> partitionMoveCases() {
    long smallFileSize = 1024 * 1024 * 1024L;
    return Stream.of(
        // A move into a new file group of the other partition, through the create handle
        Arguments.of(HoodieTableType.COPY_ON_WRITE, HoodieIndex.IndexType.GLOBAL_SIMPLE, false, 0L),
        Arguments.of(HoodieTableType.MERGE_ON_READ, HoodieIndex.IndexType.GLOBAL_BLOOM, false, 0L),
        Arguments.of(HoodieTableType.MERGE_ON_READ, HoodieIndex.IndexType.GLOBAL_SIMPLE, true, 0L),
        // A move into the existing base file of the other partition, through its merge handle
        Arguments.of(HoodieTableType.COPY_ON_WRITE, HoodieIndex.IndexType.GLOBAL_BLOOM, false, smallFileSize));
  }

  /**
   * A row that an update moves to another partition under a global index keeps the row ID of the row it replaces and
   * gets the sequence number of its new base file, whether the replaced row derives its row ID from its position or
   * stores it. A new row gets a new row lineage.
   */
  @ParameterizedTest
  @MethodSource("partitionMoveCases")
  void testRowMovedToAnotherPartitionKeepsRowId(HoodieTableType tableType, HoodieIndex.IndexType indexType,
                                                boolean updatesAsDeletesAndInserts, long smallFileSize) throws IOException {
    HoodieRecordType recordType = getRecordType();
    HoodieTableMetaClient metaClient = TestTableFormat.setTableFormatConfigs(HoodieTableMetaClient.newTableBuilder()
        .setTableName("test-trip-table")
        .setTableType(tableType)
        .setTableFormat("test-format")
        .setPartitionFields("partition_path")
        .initTable(storageConf().newInstance(), basePath()), Collections.singletonMap(TestTableFormat.ROW_LINEAGE_ENABLED, "true"));
    String tableBasePath = metaClient.getBasePath().toString();
    Map<String, String> props = new HashMap<>();
    props.put(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "_row_key");
    props.put(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key(), "partition_path");
    HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(new String[] {PARTITION, OTHER_PARTITION});
    List<HoodieRecord> inserts = new ArrayList<>(dataGen.generateInsertsForPartition("001", 3, PARTITION));
    inserts.addAll(dataGen.generateInsertsForPartition("001", 3, OTHER_PARTITION));
    // The inserts are written with the simple index, so their base files store no row lineage
    try (SparkRDDWriteClient client = getHoodieWriteClient(buildConfig(metaClient, recordType, smallFileSize,
        HoodieClusteringConfig.newBuilder().build(), props))) {
      write(client, toRecordType(inserts, recordType), false);
    }
    Map<String, Pair<Long, Long>> rowLineage1 = new HashMap<>();
    for (HoodieBaseFile baseFile : concat(getLatestBaseFiles(metaClient, PARTITION), getLatestBaseFiles(metaClient, OTHER_PARTITION))) {
      assertFalse(hasRowLineageColumns(storageConf(), baseFile));
      rowLineage1.putAll(deriveRowLineage(storageConf(), tableBasePath, baseFile));
    }

    props.put(HoodieIndexConfig.INDEX_TYPE.key(), indexType.name());
    props.put(HoodieIndexConfig.SIMPLE_INDEX_UPDATE_PARTITION_PATH_ENABLE.key(), "true");
    props.put(HoodieIndexConfig.BLOOM_INDEX_UPDATE_PARTITION_PATH_ENABLE.key(), "true");
    props.put(HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key(), String.valueOf(updatesAsDeletesAndInserts));
    HoodieWriteConfig config = buildConfig(metaClient, recordType, smallFileSize, HoodieClusteringConfig.newBuilder().build(), props);
    assertEquals(indexType, config.getIndexType());
    try (SparkRDDWriteClient client = getHoodieWriteClient(config)) {
      // The replaced row derives its row ID from its position in the base file of the inserts
      HoodieRecord moved = inserts.get(1);
      List<HoodieRecord> newInserts = dataGen.generateInsertsForPartition("002", 1, PARTITION);
      List<HoodieRecord> batch2 = new ArrayList<>(dataGen.generateUpdatesForDifferentPartition("002",
          Collections.singletonList(moved), System.currentTimeMillis() + 1000, OTHER_PARTITION));
      batch2.addAll(newInserts);
      write(client, toRecordType(batch2, recordType));
      HoodieBaseFile baseFile2 = getBaseFileOfLiveCopy(metaClient, moved.getRecordKey(), OTHER_PARTITION);
      assertEquals(storedOnUpdate(rowLineage1.get(moved.getRecordKey())), readStoredRowLineage(storageConf(), baseFile2).get(moved.getRecordKey()));
      Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf(), tableBasePath, baseFile2);
      assertUpdatedRowLineage(tableBasePath, baseFile2, rowLineage2, Collections.singleton(moved.getRecordKey()), rowLineage1);
      HoodieBaseFile newInsertBaseFile = getBaseFileOfLiveCopy(metaClient, newInserts.get(0).getRecordKey(), PARTITION);
      assertEquals(NO_ROW_LINEAGE, readStoredRowLineage(storageConf(), newInsertBaseFile).get(newInserts.get(0).getRecordKey()));
      assertNewRowLineage(tableBasePath, newInsertBaseFile, deriveRowLineage(storageConf(), tableBasePath, newInsertBaseFile),
          keys(newInserts), rowLineage1.values());

      // The replaced row stores its row ID in the base file of the first move
      write(client, toRecordType(dataGen.generateUpdatesForDifferentPartition("003",
          batch2.subList(0, 1), System.currentTimeMillis() + 2000, PARTITION), recordType));
      HoodieBaseFile baseFile3 = getBaseFileOfLiveCopy(metaClient, moved.getRecordKey(), PARTITION);
      assertEquals(storedOnUpdate(rowLineage2.get(moved.getRecordKey())), readStoredRowLineage(storageConf(), baseFile3).get(moved.getRecordKey()));
      assertUpdatedRowLineage(tableBasePath, baseFile3, deriveRowLineage(storageConf(), tableBasePath, baseFile3),
          Collections.singleton(moved.getRecordKey()), rowLineage2);
    }
  }

  /**
   * Returns the latest base file with the live copy of the record, the copy with the latest commit time when a
   * merge-on-read table keeps older copies that log files delete, and asserts that it is in the given partition.
   */
  private HoodieBaseFile getBaseFileOfLiveCopy(HoodieTableMetaClient metaClient, String recordKey, String expectedPartition) throws IOException {
    String latestCommitTime = null;
    Pair<String, HoodieBaseFile> liveBaseFile = null;
    for (String partition : Arrays.asList(PARTITION, OTHER_PARTITION)) {
      for (HoodieBaseFile baseFile : getLatestBaseFiles(metaClient, partition)) {
        String commitTime = readCommitTimes(baseFile).get(recordKey);
        if (commitTime != null && (latestCommitTime == null || commitTime.compareTo(latestCommitTime) > 0)) {
          latestCommitTime = commitTime;
          liveBaseFile = Pair.of(partition, baseFile);
        }
      }
    }
    assertNotNull(liveBaseFile, () -> "No copy of record " + recordKey);
    assertEquals(expectedPartition, liveBaseFile.getLeft());
    return liveBaseFile.getRight();
  }

  private Map<String, String> readCommitTimes(HoodieBaseFile baseFile) throws IOException {
    Map<String, String> commitTimes = new HashMap<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
        .withConf(storageConf().unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        commitTimes.put(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0), row.getString(HoodieRecord.COMMIT_TIME_METADATA_FIELD, 0));
      }
    }
    return commitTimes;
  }

  private HoodieBaseFile getOnlyNewBaseFile(HoodieTableMetaClient metaClient, Set<String> existingFileIds) {
    List<HoodieBaseFile> newBaseFiles = getLatestBaseFiles(metaClient).stream()
        .filter(baseFile -> !existingFileIds.contains(baseFile.getFileId())).collect(Collectors.toList());
    assertEquals(1, newBaseFiles.size(), "The updated rows are expected in one new file group");
    return newBaseFiles.get(0);
  }

  protected void write(SparkRDDWriteClient client, List<HoodieRecord> records) {
    write(client, records, true);
  }

  protected void write(SparkRDDWriteClient client, List<HoodieRecord> records, boolean upsert) {
    String instantTime = client.startCommit();
    JavaRDD<HoodieRecord> recordRDD = jsc().parallelize(records, 1);
    List<WriteStatus> statuses = ((JavaRDD<WriteStatus>) (upsert ? client.upsert(recordRDD, instantTime) : client.insert(recordRDD, instantTime))).collect();
    assertNoWriteErrors(statuses);
    assertTrue(client.commit(instantTime, jsc().parallelize(statuses, 1)));
  }

  protected static List<HoodieRecord> toRecordType(List<HoodieRecord> records, HoodieRecordType recordType) {
    if (recordType == HoodieRecordType.AVRO) {
      return records;
    }
    HoodieSchema schema = HoodieSchema.parse(TRIP_EXAMPLE_SCHEMA);
    StructType structType = HoodieInternalRowUtils.getCachedSchema(schema);
    scala.Function1<GenericRecord, scala.Option<InternalRow>> converter = AvroConversionUtils.createAvroToInternalRowConverter(schema, structType);
    return records.stream().map(record -> record instanceof HoodieEmptyRecord
        ? new HoodieEmptyRecord<>(record.getKey(), HoodieRecordType.SPARK)
        : new HoodieSparkRecord(record.getKey(), converter.apply((GenericRecord) ((SerializableIndexedRecord) record.getData()).getData()).get().copy(),
            structType, false)).collect(Collectors.toList());
  }

  protected static Set<String> keys(List<HoodieRecord> records) {
    return records.stream().map(HoodieRecord::getRecordKey).collect(Collectors.toSet());
  }

  protected HoodieBaseFile getOnlyLatestBaseFile(HoodieTableMetaClient metaClient) {
    List<HoodieBaseFile> baseFiles = getLatestBaseFiles(metaClient);
    assertEquals(1, baseFiles.size(), "The records of every write are expected in one file group");
    return baseFiles.get(0);
  }

  protected List<HoodieBaseFile> getLatestBaseFiles(HoodieTableMetaClient metaClient) {
    return getLatestBaseFiles(metaClient, PARTITION);
  }

  protected List<HoodieBaseFile> getLatestBaseFiles(HoodieTableMetaClient metaClient, String partition) {
    HoodieTableFileSystemView fsView = HoodieTableFileSystemView.fileListingBasedFileSystemView(
        context(), metaClient, metaClient.reloadActiveTimeline().filterCompletedInstants());
    try {
      return fsView.getLatestFileSlices(partition).map(fileSlice -> fileSlice.getBaseFile().get()).collect(Collectors.toList());
    } finally {
      fsView.close();
    }
  }

  private static <E> List<E> concat(List<E> first, List<E> second) {
    List<E> result = new ArrayList<>(first);
    result.addAll(second);
    return result;
  }
}
