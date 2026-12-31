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

import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteClientTestUtils;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.clustering.plan.strategy.JavaSizeBasedClusteringPlanStrategy;
import org.apache.hudi.client.clustering.run.strategy.JavaExecutionStrategy;
import org.apache.hudi.client.clustering.run.strategy.JavaSortAndSizeExecutionStrategy;
import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.model.BaseFileRowLineage;
import org.apache.hudi.common.model.CompactionOperation;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordMerger;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.PartialUpdateMode;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.BufferedRecords;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.OrderingValues;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodiePayloadConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.io.CreateHandleFactory;
import org.apache.hudi.io.HoodieMergeHandleWithChangeLog;
import org.apache.hudi.io.HoodieSortedMergeHandle;
import org.apache.hudi.io.HoodieSortedMergeHandleWithChangeLog;
import org.apache.hudi.io.HoodieWriteMergeHandle;
import org.apache.hudi.io.LsmFileGroupReaderBasedMergeHandle;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieJavaTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.table.action.commit.JavaBulkInsertHelper;
import org.apache.hudi.tableformat.TestTableFormat;
import org.apache.hudi.testutils.HoodieJavaClientTestHarness;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.NO_ROW_LINEAGE;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.assertNewRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.assertRowLineageChangesWithCommitSeqNo;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.assertUpdatedRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.deriveRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.hasRowLineageColumns;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.readParquetSchema;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.readStoredRowLineage;
import static org.apache.hudi.common.testutils.RowLineageTestUtils.storedOnUpdate;
import static org.apache.hudi.tableformat.TestTableFormat.LAST_UPDATED_SEQUENCE_NUMBER_COLUMN;
import static org.apache.hudi.tableformat.TestTableFormat.ROW_ID_COLUMN;
import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Functional tests for the row lineage columns of an external table format, see
 * {@link org.apache.hudi.common.HoodieTableFormat#getFormatMetaColumns()}: a record that a rewrite carries over
 * unchanged into a new base file keeps its row lineage, and a new or updated record gets a new one.
 *
 * <p>The tests read the row lineage columns straight from the parquet files, and derive the row lineage of a
 * record that stores none the way the table format does, from the values {@link TestTableFormat} assigned to the
 * base file and the position of the record in the file.
 */
public class TestHoodieJavaClientRowLineageForTestFormat extends HoodieJavaClientTestHarness {

  private static final String PARTITION = HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH;
  private static final String OTHER_PARTITION = HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH;

  @Override
  protected void initMetaClient() {
    // Each test creates its table through initTable
  }

  @AfterAll
  public static void tearDownAll() throws IOException {
    TestTableFormat.tearDown();
    FileSystem.closeAll();
  }

  private void initTable(HoodieTableType tableType, HoodieTableVersion tableVersion, boolean rowLineageEnabled) throws IOException {
    initTable(tableType, tableVersion, rowLineageEnabled, Collections.emptyMap());
  }

  private void initTable(HoodieTableType tableType, HoodieTableVersion tableVersion, boolean rowLineageEnabled,
                         Map<String, String> extraTableProps) throws IOException {
    storageConf.set(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "false");
    storageConf.set(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    storageConf.set(HoodieMetadataConfig.ENABLE.key(), "false");
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    properties.setProperty(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), String.valueOf(tableVersion.versionCode()));
    properties.putAll(extraTableProps);
    metaClient = TestTableFormat.setTableFormatConfigs(HoodieTestUtils.getMetaClientBuilder(tableType, properties, null)
        .initTable(storageConf.newInstance(), basePath), Collections.singletonMap(TestTableFormat.ROW_LINEAGE_ENABLED, String.valueOf(rowLineageEnabled)));
    assertEquals(tableVersion, metaClient.getTableConfig().getTableVersion());
    assertEquals(rowLineageEnabled ? 2 : 0, metaClient.getTableFormat().getFormatMetaColumns().size());
  }

  private HoodieWriteConfig buildConfig(HoodieTableVersion tableVersion) {
    return buildConfigBuilder(tableVersion).build();
  }

  private HoodieWriteConfig.Builder buildConfigBuilder(HoodieTableVersion tableVersion) {
    return getConfigBuilder(TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.SIMPLE)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder()
            .compactionSmallFileSize(1024 * 1024).withMaxNumDeltaCommitsBeforeCompaction(1).build())
        .withWriteTableVersion(tableVersion.versionCode())
        .withAutoUpgradeVersion(false);
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"NINE", "TEN"})
  void testCopyOnWriteUpsertKeepsRowLineageOfUnchangedRecords(HoodieTableVersion tableVersion) throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE, tableVersion, true);
    HoodieWriteConfig config = buildConfig(tableVersion);
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 20, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    // A base file with new records only has no row lineage columns, so the table format derives the row lineage
    assertFalse(hasRowLineageColumns(storageConf, baseFile1));
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);
    assertEquals(keys(inserts), rowLineage1.keySet());
    assertEquals(20, new HashSet<>(rowLineage1.values()).size());

    // The first rewrite updates and deletes records in the middle of the base file, and adds new records
    List<HoodieRecord> updates1 = Arrays.asList(inserts.get(1), inserts.get(7), inserts.get(13));
    List<HoodieRecord> deletes1 = Arrays.asList(inserts.get(4), inserts.get(10));
    List<HoodieRecord> inserts1 = dataGen.generateInsertsForPartition("002", 4, PARTITION);
    write(client, concat(dataGen.generateUpdates("002", updates1), dataGen.generateDeletesFromExistingRecords(deletes1), inserts1), true);
    HoodieBaseFile baseFile2 = getOnlyLatestBaseFile();
    assertEquals(baseFile1.getFileId(), baseFile2.getFileId());
    assertNotEquals(baseFile1.getFileName(), baseFile2.getFileName());

    Map<String, Pair<Long, Long>> expectedStored2 = new LinkedHashMap<>(rowLineage1);
    expectedStored2.keySet().removeAll(keys(deletes1));
    keys(updates1).forEach(key -> expectedStored2.put(key, storedOnUpdate(rowLineage1.get(key))));
    keys(inserts1).forEach(key -> expectedStored2.put(key, NO_ROW_LINEAGE));
    assertEquals(expectedStored2, readStoredRowLineage(storageConf, baseFile2));
    Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf, basePath, baseFile2);
    assertNewRowLineage(basePath, baseFile2, rowLineage2, keys(inserts1), rowLineage1.values());
    assertUpdatedRowLineage(basePath, baseFile2, rowLineage2, keys(updates1), rowLineage1);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile1, baseFile2, 15, 3);

    // The second rewrite of the file group carries over records that store their row lineage in the base file
    // and records that do not: the ones the first rewrite updated and inserted
    List<HoodieRecord> updates2 = Arrays.asList(inserts.get(0), inserts.get(1), inserts1.get(0));
    List<HoodieRecord> deletes2 = Arrays.asList(inserts.get(2));
    List<HoodieRecord> inserts2 = dataGen.generateInsertsForPartition("003", 2, PARTITION);
    write(client, concat(dataGen.generateUpdates("003", updates2), dataGen.generateDeletesFromExistingRecords(deletes2), inserts2), true);
    HoodieBaseFile baseFile3 = getOnlyLatestBaseFile();
    assertEquals(baseFile1.getFileId(), baseFile3.getFileId());

    Map<String, Pair<Long, Long>> expectedStored3 = new LinkedHashMap<>(rowLineage2);
    expectedStored3.keySet().removeAll(keys(deletes2));
    keys(updates2).forEach(key -> expectedStored3.put(key, storedOnUpdate(rowLineage2.get(key))));
    keys(inserts2).forEach(key -> expectedStored3.put(key, NO_ROW_LINEAGE));
    Map<String, Pair<Long, Long>> stored3 = readStoredRowLineage(storageConf, baseFile3);
    assertEquals(expectedStored3, stored3);
    // A record no write has changed still has the row lineage it got when it was inserted
    String unchangedKey = inserts.get(19).getRecordKey();
    assertEquals(rowLineage1.get(unchangedKey), stored3.get(unchangedKey));
    // A record the first rewrite updated keeps its row ID with the sequence number derived from the second base file
    String updatedOnceKey = inserts.get(7).getRecordKey();
    assertEquals(rowLineage2.get(updatedOnceKey), stored3.get(updatedOnceKey));
    assertEquals(rowLineage1.get(updatedOnceKey).getLeft(), stored3.get(updatedOnceKey).getLeft());
    assertNotEquals(rowLineage1.get(updatedOnceKey), stored3.get(updatedOnceKey));
    Map<String, Pair<Long, Long>> rowLineage3 = deriveRowLineage(storageConf, basePath, baseFile3);
    assertNewRowLineage(basePath, baseFile3, rowLineage3, keys(inserts2), rowLineage2.values());
    assertUpdatedRowLineage(basePath, baseFile3, rowLineage3, keys(updates2), rowLineage2);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile2, baseFile3, 18, 3);

    assertRowLineageColumnsNotInTable(23);
  }

  /**
   * New records are routed into the existing small base file. An upsert merges them into the file with the file
   * group reader based merge handle, an insert appends them to the records of the file with the concat handle.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testInsertIntoSmallFileKeepsRowLineageOfExistingRecords(boolean upsert) throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE, HoodieTableVersion.current(), true);
    HoodieWriteConfig config = buildConfig(HoodieTableVersion.current());
    assertTrue(config.allowDuplicateInserts());
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);

    List<HoodieRecord> newInserts = dataGen.generateInsertsForPartition("002", 5, PARTITION);
    write(client, newInserts, upsert);
    HoodieBaseFile baseFile2 = getOnlyLatestBaseFile();
    assertEquals(baseFile1.getFileId(), baseFile2.getFileId());
    assertNotEquals(baseFile1.getFileName(), baseFile2.getFileName());

    Map<String, Pair<Long, Long>> expectedStored = new LinkedHashMap<>(rowLineage1);
    keys(newInserts).forEach(key -> expectedStored.put(key, NO_ROW_LINEAGE));
    assertEquals(expectedStored, readStoredRowLineage(storageConf, baseFile2));
    Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf, basePath, baseFile2);
    assertNewRowLineage(basePath, baseFile2, rowLineage2, keys(newInserts), rowLineage1.values());
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile1, baseFile2, 10, 0);

    // The second rewrite carries over records that store their row lineage in the base file and records that do not
    List<HoodieRecord> newInserts2 = dataGen.generateInsertsForPartition("003", 3, PARTITION);
    write(client, newInserts2, upsert);
    HoodieBaseFile baseFile3 = getOnlyLatestBaseFile();
    assertEquals(baseFile1.getFileId(), baseFile3.getFileId());
    Map<String, Pair<Long, Long>> expectedStored3 = new LinkedHashMap<>(rowLineage2);
    keys(newInserts2).forEach(key -> expectedStored3.put(key, NO_ROW_LINEAGE));
    assertEquals(expectedStored3, readStoredRowLineage(storageConf, baseFile3));
    assertNewRowLineage(basePath, baseFile3, deriveRowLineage(storageConf, basePath, baseFile3), keys(newInserts2), rowLineage2.values());
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile2, baseFile3, 15, 0);
  }

  /**
   * With the partial update mode, the merge builds an updated record out of the record in the log and the
   * record in the base file, which has a row lineage.
   */
  @ParameterizedTest
  @CsvSource({"NINE,", "TEN,", "TEN,IGNORE_DEFAULTS"})
  void testCompactionKeepsRowLineageOfUnchangedRecords(HoodieTableVersion tableVersion, PartialUpdateMode partialUpdateMode) throws Exception {
    initTable(HoodieTableType.MERGE_ON_READ, tableVersion, true);
    if (partialUpdateMode != null) {
      Properties partialUpdateProperties = new Properties();
      partialUpdateProperties.setProperty(HoodieTableConfig.PARTIAL_UPDATE_MODE.key(), partialUpdateMode.name());
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), partialUpdateProperties);
      metaClient = HoodieTestUtils.createMetaClient(storageConf, basePath);
      assertEquals(Option.of(partialUpdateMode), metaClient.getTableConfig().getPartialUpdateMode());
    }
    HoodieWriteConfig config = buildConfig(tableVersion);
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 20, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    assertFalse(hasRowLineageColumns(storageConf, baseFile1));
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);
    assertEquals(keys(inserts), rowLineage1.keySet());

    // The updates and deletes go to the log files of the file group and compaction merges them into a new base file
    List<HoodieRecord> updates1 = Arrays.asList(inserts.get(1), inserts.get(7), inserts.get(13));
    List<HoodieRecord> deletes1 = Arrays.asList(inserts.get(4), inserts.get(10));
    write(client, concat(dataGen.generateUpdates("002", updates1), dataGen.generateDeletesFromExistingRecords(deletes1)), true);
    assertEquals(baseFile1.getFileName(), getOnlyLatestBaseFile().getFileName());
    compact(client);
    HoodieBaseFile baseFile2 = getOnlyLatestBaseFile();
    assertEquals(baseFile1.getFileId(), baseFile2.getFileId());
    assertNotEquals(baseFile1.getFileName(), baseFile2.getFileName());

    Map<String, Pair<Long, Long>> expectedStored2 = new LinkedHashMap<>(rowLineage1);
    expectedStored2.keySet().removeAll(keys(deletes1));
    keys(updates1).forEach(key -> expectedStored2.put(key, storedOnUpdate(rowLineage1.get(key))));
    assertEquals(expectedStored2, readStoredRowLineage(storageConf, baseFile2));
    Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf, basePath, baseFile2);
    assertUpdatedRowLineage(basePath, baseFile2, rowLineage2, keys(updates1), rowLineage1);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile1, baseFile2, 15, 3);

    // The second compaction carries over records that store their row lineage in the base file and records
    // that do not: the ones the first compaction merged an update into
    List<HoodieRecord> updates2 = Arrays.asList(inserts.get(0), inserts.get(1));
    List<HoodieRecord> deletes2 = Arrays.asList(inserts.get(2));
    write(client, concat(dataGen.generateUpdates("003", updates2), dataGen.generateDeletesFromExistingRecords(deletes2)), true);
    compact(client);
    HoodieBaseFile baseFile3 = getOnlyLatestBaseFile();
    assertNotEquals(baseFile2.getFileName(), baseFile3.getFileName());

    Map<String, Pair<Long, Long>> expectedStored3 = new LinkedHashMap<>(rowLineage2);
    expectedStored3.keySet().removeAll(keys(deletes2));
    keys(updates2).forEach(key -> expectedStored3.put(key, storedOnUpdate(rowLineage2.get(key))));
    Map<String, Pair<Long, Long>> stored3 = readStoredRowLineage(storageConf, baseFile3);
    assertEquals(expectedStored3, stored3);
    String updatedOnceKey = inserts.get(7).getRecordKey();
    assertEquals(rowLineage2.get(updatedOnceKey), stored3.get(updatedOnceKey));
    assertEquals(rowLineage1.get(updatedOnceKey).getLeft(), stored3.get(updatedOnceKey).getLeft());
    assertNotEquals(rowLineage1.get(updatedOnceKey), stored3.get(updatedOnceKey));
    assertUpdatedRowLineage(basePath, baseFile3, deriveRowLineage(storageConf, basePath, baseFile3), keys(updates2), rowLineage2);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile2, baseFile3, 15, 2);

    assertRowLineageColumnsNotInTable(17);
  }

  /**
   * Clustering carries the records of several file groups over unchanged into a new base file, so every record keeps
   * its row lineage, whether its base file stores it or not. A record that a log file of a merge-on-read file slice
   * updates keeps its row ID and gets the sequence number of the new base file.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testClusteringKeepsRowLineage(HoodieTableType tableType) throws Exception {
    initTable(tableType, HoodieTableVersion.current(), true);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withProperties(buildConfig(HoodieTableVersion.current()).getProps())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().compactionSmallFileSize(0).withInlineCompaction(false).build())
        .withClusteringConfig(HoodieClusteringConfig.newBuilder()
            .withClusteringPlanStrategyClass(JavaSizeBasedClusteringPlanStrategy.class.getName())
            .withClusteringExecutionStrategyClass(JavaSortAndSizeExecutionStrategy.class.getName()).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    // Three file groups; the base file of the first one stores the row lineage of some records after an upsert on
    // copy-on-write, and has a log file with the updates on merge-on-read
    List<HoodieRecord> inserts = new ArrayList<>();
    for (String instant : Arrays.asList("001", "002", "003")) {
      List<HoodieRecord> batch = dataGen.generateInsertsForPartition(instant, 5, PARTITION);
      write(client, batch, false);
      inserts.addAll(batch);
    }
    List<HoodieRecord> updates = Arrays.asList(inserts.get(1), inserts.get(3));
    write(client, dataGen.generateUpdates("004", updates), true);
    List<FileSlice> fileSlices = getLatestFileSlices();
    assertEquals(3, fileSlices.size());
    assertEquals(tableType == HoodieTableType.MERGE_ON_READ, fileSlices.stream().anyMatch(fileSlice -> fileSlice.getLogFiles().count() > 0));
    Map<String, Pair<Long, Long>> rowLineageBefore = new LinkedHashMap<>();
    for (FileSlice fileSlice : fileSlices) {
      rowLineageBefore.putAll(deriveRowLineage(storageConf, basePath, fileSlice.getBaseFile().get()));
    }
    assertEquals(15, new HashSet<>(rowLineageBefore.values()).size());

    Option<String> clusteringTime = client.scheduleClustering(Option.empty());
    assertTrue(clusteringTime.isPresent());
    client.cluster(clusteringTime.get(), true);
    HoodieBaseFile clusteredBaseFile = getOnlyLatestBaseFile();

    Map<String, Pair<Long, Long>> expectedStored = new HashMap<>(rowLineageBefore);
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      keys(updates).forEach(key -> expectedStored.put(key, storedOnUpdate(rowLineageBefore.get(key))));
    }
    assertEquals(expectedStored, new HashMap<>(readStoredRowLineage(storageConf, clusteredBaseFile)));
    for (FileSlice fileSlice : fileSlices) {
      boolean hasUpdates = fileSlice.getLogFiles().count() > 0;
      assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, fileSlice.getBaseFile().get(), clusteredBaseFile,
          hasUpdates ? 3 : 5, hasUpdates ? 2 : 0);
    }
    assertRowLineageColumnsNotInTable(15);
  }

  /**
   * A clustering strategy that does not declare that it writes the format meta columns of the records it clusters
   * is refused before it writes a file, as it may write the records without the format meta columns.
   */
  @Test
  void testClusteringStrategyWithoutFormatMetaColumnsIsRefused() throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE, HoodieTableVersion.current(), true);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withProperties(buildConfig(HoodieTableVersion.current()).getProps())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().compactionSmallFileSize(0).build())
        .withClusteringConfig(HoodieClusteringConfig.newBuilder()
            .withClusteringPlanStrategyClass(JavaSizeBasedClusteringPlanStrategy.class.getName())
            .withClusteringExecutionStrategyClass(TableSchemaJavaExecutionStrategy.class.getName()).build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);
    for (String instant : Arrays.asList("001", "002", "003")) {
      write(client, dataGen.generateInsertsForPartition(instant, 5, PARTITION), false);
    }
    List<String> dataFiles = listDataFiles();
    assertEquals(3, dataFiles.size());

    Option<String> clusteringTime = client.scheduleClustering(Option.empty());
    assertTrue(clusteringTime.isPresent());
    Throwable failure = assertThrows(Exception.class, () -> client.cluster(clusteringTime.get(), true));
    assertTrue(exceptionChainContains(failure, refusalMessage(TableSchemaJavaExecutionStrategy.class)), () -> "Unexpected failure: " + failure);
    assertEquals(dataFiles, listDataFiles());
  }

  /**
   * Writes the records it clusters with the schema of the table.
   */
  public static class TableSchemaJavaExecutionStrategy<T> extends JavaExecutionStrategy<T> {
    public TableSchemaJavaExecutionStrategy(HoodieTable table, HoodieEngineContext engineContext, HoodieWriteConfig writeConfig) {
      super(table, engineContext, writeConfig);
    }

    @Override
    public List<WriteStatus> performClusteringWithRecordList(List<HoodieRecord<T>> inputRecords, int numOutputGroups, String instantTime,
                                                             Map<String, String> strategyParams, HoodieSchema schema,
                                                             List<HoodieFileGroupId> fileGroupIdList, boolean preserveHoodieMetadata) {
      return (List<WriteStatus>) JavaBulkInsertHelper.newInstance().bulkInsert(inputRecords, instantTime, getHoodieTable(), getWriteConfig(),
          false, getPartitioner(strategyParams, schema), true, numOutputGroups, new CreateHandleFactory(preserveHoodieMetadata));
    }
  }

  @Test
  void testRewriteFailsWithoutRowLineageOfBaseFile() throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE, HoodieTableVersion.current(), true);
    HoodieWriteConfig config = buildConfig(HoodieTableVersion.current());
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();

    TestTableFormat.forgetBaseFileRowLineage(basePath);
    String instantTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, instantTime);
    Throwable failure = assertThrows(Exception.class,
        () -> client.upsert(dataGen.generateUpdates("002", inserts.subList(0, 2)), instantTime));
    String expectedMessage = "Table format test-format declares row lineage columns but has no row lineage for base file "
        + baseFile1.getPath();
    assertTrue(exceptionChainContains(failure, expectedMessage), () -> "Unexpected failure: " + failure);
    assertEquals(1, metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants().countInstants());
  }

  /**
   * The merge handle class config selects the legacy merge handle, which does not keep the row lineage of the
   * records it carries over. It refuses the write, and with the fallback to the default merge handle enabled, the
   * default handle rewrites the base file and keeps the row lineage.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testLegacyMergeHandleIsRefused(boolean fallback) throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE, HoodieTableVersion.current(), true);
    Map<String, String> handleProps = new HashMap<>();
    handleProps.put(HoodieWriteConfig.MERGE_HANDLE_CLASS_NAME.key(), HoodieWriteMergeHandle.class.getName());
    handleProps.put(HoodieWriteConfig.MERGE_HANDLE_PERFORM_FALLBACK.key(), String.valueOf(fallback));
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withProperties(buildConfig(HoodieTableVersion.current()).getProps())
        .withProps(handleProps).build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);
    List<HoodieRecord> updates = inserts.subList(0, 2);
    if (fallback) {
      write(client, dataGen.generateUpdates("002", updates), true);
      Map<String, Pair<Long, Long>> expectedStored = new LinkedHashMap<>(rowLineage1);
      keys(updates).forEach(key -> expectedStored.put(key, storedOnUpdate(rowLineage1.get(key))));
      assertEquals(expectedStored, readStoredRowLineage(storageConf, getOnlyLatestBaseFile()));
      return;
    }
    String instantTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, instantTime);
    Throwable failure = assertThrows(Exception.class, () -> client.upsert(dataGen.generateUpdates("002", updates), instantTime));
    assertTrue(exceptionChainContains(failure, refusalMessage(HoodieWriteMergeHandle.class)), () -> "Unexpected failure: " + failure);
    assertEquals(1, metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants().countInstants());
    assertEquals(Collections.singletonList(baseFile1.getFileName()), listDataFiles());
  }

  /**
   * Every merge handle that does not keep the row lineage of the records it carries over refuses a table format
   * that declares row lineage columns when it is created, before it writes a file.
   */
  @Test
  void testMergeHandlesWithoutRowLineageAreRefused() throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE, HoodieTableVersion.current(), true);
    HoodieWriteConfig config = buildConfig(HoodieTableVersion.current());
    HoodieJavaWriteClient client = getHoodieWriteClient(config);
    write(client, dataGen.generateInsertsForPartition("001", 10, PARTITION), false);
    HoodieBaseFile baseFile = getOnlyLatestBaseFile();
    HoodieJavaTable table = HoodieJavaTable.create(config, context, metaClient);
    String instantTime = WriteClientTestUtils.createNewInstantTime();

    // The handles of the compaction path without the file group reader, and of the merge handle class config
    Class<?>[] compactionConstructorTypes = new Class<?>[] {HoodieWriteConfig.class, String.class, HoodieTable.class, Map.class,
        String.class, String.class, HoodieBaseFile.class, TaskContextSupplier.class, Option.class};
    for (Class<?> handleClass : Arrays.asList(HoodieWriteMergeHandle.class, HoodieSortedMergeHandle.class,
        HoodieMergeHandleWithChangeLog.class, HoodieSortedMergeHandleWithChangeLog.class)) {
      Throwable failure = assertThrows(Exception.class, () -> ReflectionUtils.loadClass(handleClass.getName(), compactionConstructorTypes,
          config, instantTime, table, Collections.emptyMap(), PARTITION, baseFile.getFileId(), baseFile, table.getTaskContextSupplier(), Option.empty()));
      assertTrue(exceptionChainContains(failure, refusalMessage(handleClass)), () -> "Unexpected failure: " + failure);
    }
    // The handle of the LSM tree storage layout
    CompactionOperation operation = new CompactionOperation(baseFile.getFileId(), PARTITION, baseFile.getCommitTime(), Option.of(baseFile.getCommitTime()),
        Collections.emptyList(), Option.of(baseFile.getFileName()), Option.empty(), Collections.emptyMap());
    Throwable failure = assertThrows(Exception.class, () -> new LsmFileGroupReaderBasedMergeHandle(
        config, instantTime, table, operation, table.getTaskContextSupplier(), null, instantTime, HoodieRecord.HoodieRecordType.AVRO));
    assertTrue(exceptionChainContains(failure, refusalMessage(LsmFileGroupReaderBasedMergeHandle.class)), () -> "Unexpected failure: " + failure);
    assertEquals(Collections.singletonList(baseFile.getFileName()), listDataFiles());
  }

  private static String refusalMessage(Class<?> handleClass) {
    return "Table format test-format declares format meta columns, but " + handleClass.getSimpleName()
        + " does not carry them over to the base files it rewrites";
  }

  private List<String> listDataFiles() throws IOException {
    return metaClient.getStorage().listDirectEntries(new StoragePath(basePath, PARTITION)).stream()
        .map(pathInfo -> pathInfo.getPath().getName()).filter(name -> !name.startsWith(".")).collect(Collectors.toList());
  }

  @Test
  void testRewrittenBaseFileIsUnchangedWithoutRowLineageColumns() throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE, HoodieTableVersion.current(), false);
    HoodieWriteConfig config = buildConfig(HoodieTableVersion.current());
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    write(client, concat(dataGen.generateUpdates("002", inserts.subList(0, 3)), dataGen.generateInsertsForPartition("002", 2, PARTITION)), true);
    HoodieBaseFile baseFile2 = getOnlyLatestBaseFile();
    assertEquals(baseFile1.getFileId(), baseFile2.getFileId());
    assertNotEquals(baseFile1.getFileName(), baseFile2.getFileName());

    List<String> tableColumns = HoodieSchemaUtils.addMetadataFields(HoodieSchema.parse(TRIP_EXAMPLE_SCHEMA)).getFields().stream()
        .map(HoodieSchemaField::name).collect(Collectors.toList());
    MessageType rewrittenFileSchema = readParquetSchema(storageConf, baseFile2);
    assertEquals(tableColumns, rewrittenFileSchema.getFields().stream().map(Type::getName).collect(Collectors.toList()));
    assertEquals(readParquetSchema(storageConf, baseFile1), rewrittenFileSchema);
  }

  /**
   * The write mode that writes updates as deletes and inserts moves the new version of an updated row to a new file
   * group, where it keeps the row ID of the row it replaces and gets the sequence number of its new base file, whether
   * the replaced row derives its row ID from its position or stores it. Compaction then carries the rows the updates
   * left in place over with their row IDs. The same table without row lineage takes the writes without the columns.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testUpdatesAsDeletesAndInsertsKeepRowIds(boolean rowLineageEnabled) throws Exception {
    initTable(HoodieTableType.MERGE_ON_READ, HoodieTableVersion.current(), rowLineageEnabled);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withProperties(buildConfig(HoodieTableVersion.current()).getProps())
        .withProps(Collections.singletonMap(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "_row_key"))
        .withWriteUpdatesAsDeletesAndInserts(true).build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);
    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
    write(client, inserts, true);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    assertEquals(rowLineageEnabled, hasRowLineageColumns(storageConf, baseFile1));
    if (!rowLineageEnabled) {
      write(client, dataGen.generateUpdates("002", inserts.subList(0, 3)), true);
      // The updates are positional deletes in the log of the file group of the inserts plus inserts into a new one
      List<FileSlice> fileSlices = getLatestFileSlices();
      assertEquals(2, fileSlices.size());
      assertEquals(1, fileSlices.stream().filter(fileSlice -> fileSlice.getLogFiles().findAny().isPresent()).count());
      for (FileSlice fileSlice : fileSlices) {
        assertFalse(hasRowLineageColumns(storageConf, fileSlice.getBaseFile().get()));
      }
      return;
    }
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);
    assertEquals(Collections.singleton(NO_ROW_LINEAGE), new HashSet<>(readStoredRowLineage(storageConf, baseFile1).values()));

    // The replaced rows derive their row IDs from their positions in the first base file
    List<HoodieRecord> updates2 = Arrays.asList(inserts.get(1), inserts.get(4), inserts.get(8));
    write(client, dataGen.generateUpdates("002", updates2), true);
    HoodieBaseFile baseFile2 = getOnlyNewBaseFile(Collections.singleton(baseFile1.getFileId()));
    Map<String, Pair<Long, Long>> expectedStored2 = new LinkedHashMap<>();
    keys(updates2).forEach(key -> expectedStored2.put(key, storedOnUpdate(rowLineage1.get(key))));
    assertEquals(expectedStored2, new HashMap<>(readStoredRowLineage(storageConf, baseFile2)));
    Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf, basePath, baseFile2);
    assertUpdatedRowLineage(basePath, baseFile2, rowLineage2, keys(updates2), rowLineage1);

    // One replaced row stores its row ID in the second base file and the other derives it in the first one
    List<HoodieRecord> updates3 = Arrays.asList(inserts.get(4), inserts.get(6));
    write(client, dataGen.generateUpdates("003", updates3), true);
    HoodieBaseFile baseFile3 = getOnlyNewBaseFile(new HashSet<>(Arrays.asList(baseFile1.getFileId(), baseFile2.getFileId())));
    Map<String, Pair<Long, Long>> rowLineageBefore3 = new HashMap<>(rowLineage1);
    rowLineageBefore3.putAll(rowLineage2);
    Map<String, Pair<Long, Long>> expectedStored3 = new LinkedHashMap<>();
    keys(updates3).forEach(key -> expectedStored3.put(key, storedOnUpdate(rowLineageBefore3.get(key))));
    assertEquals(expectedStored3, new HashMap<>(readStoredRowLineage(storageConf, baseFile3)));
    Map<String, Pair<Long, Long>> rowLineage3 = deriveRowLineage(storageConf, basePath, baseFile3);
    assertUpdatedRowLineage(basePath, baseFile3, rowLineage3, keys(updates3), rowLineageBefore3);

    // Compaction drops the replaced rows of the first two file groups and carries the others over
    compact(client);
    Map<String, Long> rowIds = new HashMap<>();
    for (FileSlice fileSlice : getLatestFileSlices()) {
      assertFalse(fileSlice.getLogFiles().findAny().isPresent());
      deriveRowLineage(storageConf, basePath, fileSlice.getBaseFile().get())
          .forEach((key, rowLineage) -> assertNull(rowIds.put(key, rowLineage.getLeft()), () -> "Duplicate record " + key));
    }
    // Every row keeps the row ID it got when it was inserted
    Map<String, Long> insertedRowIds = new HashMap<>();
    rowLineage1.forEach((key, rowLineage) -> insertedRowIds.put(key, rowLineage.getLeft()));
    assertEquals(insertedRowIds, rowIds);
  }

  /**
   * A base file of a merge-on-read table holds a key in its first two rows, and a delete removes the key: by position
   * in the update-as-delete-insert write mode, and by key otherwise, which the file group reader applies to both rows
   * and reports once. The rows after the key that an update moves to another partition under a global index keep the
   * row IDs of their own positions.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRowsMovedAfterDeletedDuplicateKeepRowIds(boolean updatesAsDeletesAndInserts) throws Exception {
    initTable(HoodieTableType.MERGE_ON_READ, HoodieTableVersion.current(), true);
    List<HoodieRecord> inserts = new ArrayList<>(dataGen.generateInsertsForPartition("001", 5, PARTITION));
    inserts.sort(Comparator.comparing(HoodieRecord::getRecordKey));
    HoodieRecord duplicated = inserts.get(0);
    List<HoodieRecord> batch = new ArrayList<>(dataGen.generateUpdates("001", Collections.singletonList(duplicated)));
    batch.addAll(inserts);
    // A bulk insert neither combines nor reorders the batch, and the duplicated key is the first one in key order
    HoodieJavaWriteClient insertClient = getHoodieWriteClient(buildConfig(HoodieTableVersion.current()));
    String insertTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(insertClient, insertTime);
    List<WriteStatus> statuses = insertClient.bulkInsert(batch, insertTime);
    assertNoWriteErrors(statuses);
    assertTrue(insertClient.commit(insertTime, statuses));
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    List<String> keysInFileOrder = readKeysInFileOrder(baseFile1);
    assertEquals(Arrays.asList(duplicated.getRecordKey(), duplicated.getRecordKey()), keysInFileOrder.subList(0, 2), keysInFileOrder::toString);
    BaseFileRowLineage baseFileRowLineage1 = TestTableFormat.getBaseFileRowLineage(basePath, baseFile1.getFileName()).get();
    Map<String, Pair<Long, Long>> rowLineage1 = new HashMap<>();
    for (int position = 2; position < keysInFileOrder.size(); position++) {
      rowLineage1.put(keysInFileOrder.get(position), Pair.of(baseFileRowLineage1.getFirstRowId() + position, baseFileRowLineage1.getSequenceNumber()));
    }

    Properties props = new Properties();
    props.setProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "_row_key");
    props.setProperty(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key(), "partition_path");
    HoodieJavaWriteClient client = getHoodieWriteClient(getConfigBuilder(TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.GLOBAL_SIMPLE)
        .withProperties(props)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withIndexConfig(HoodieIndexConfig.newBuilder().withIndexType(HoodieIndex.IndexType.GLOBAL_SIMPLE)
            .withGlobalSimpleIndexUpdatePartitionPath(true).build())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().compactionSmallFileSize(0).withInlineCompaction(false).build())
        .withWriteUpdatesAsDeletesAndInserts(updatesAsDeletesAndInserts)
        .build());
    write(client, dataGen.generateDeletesFromExistingRecords(Collections.singletonList(duplicated)), true);

    List<HoodieRecord> moved = inserts.subList(1, 5);
    write(client, dataGen.generateUpdatesForDifferentPartition("002", moved, System.currentTimeMillis() + 1000, OTHER_PARTITION), true);
    HoodieBaseFile movedBaseFile;
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      List<FileSlice> fileSlices = fsView.getLatestFileSlices(OTHER_PARTITION).collect(Collectors.toList());
      assertEquals(1, fileSlices.size());
      movedBaseFile = fileSlices.get(0).getBaseFile().get();
    }
    Map<String, Pair<Long, Long>> expectedStored = new HashMap<>();
    keys(moved).forEach(key -> expectedStored.put(key, storedOnUpdate(rowLineage1.get(key))));
    assertEquals(expectedStored, new HashMap<>(readStoredRowLineage(storageConf, movedBaseFile)));
    assertUpdatedRowLineage(basePath, movedBaseFile, deriveRowLineage(storageConf, basePath, movedBaseFile), keys(moved), rowLineage1);
    // A snapshot read, merging the positional deletes by position, gives neither the deleted key nor the moved rows in
    // their old partition
    assertEquals(Collections.emptySet(), readSnapshotKeys(PARTITION, updatesAsDeletesAndInserts));
    assertEquals(keys(moved), readSnapshotKeys(OTHER_PARTITION, updatesAsDeletesAndInserts));
  }

  /**
   * Under event-time ordering, an update with a lower ordering value loses to the base record, so the rewrite
   * carries the base record over unchanged and keeps both its row ID and its last updated sequence number, whether
   * the base file derives them or stores them. A winning update keeps its row ID and gets the sequence number of the
   * rewritten base file.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testLosingUpdateUnderEventTimeOrderingKeepsRowLineage(HoodieTableType tableType) throws Exception {
    Map<String, String> tableProps = new HashMap<>();
    tableProps.put(HoodieTableConfig.RECORD_MERGE_MODE.key(), RecordMergeMode.EVENT_TIME_ORDERING.name());
    tableProps.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    initTable(tableType, HoodieTableVersion.current(), true, tableProps);
    assertEquals(RecordMergeMode.EVENT_TIME_ORDERING, metaClient.getTableConfig().getRecordMergeMode());
    assertEquals(Collections.singletonList("timestamp"), metaClient.getTableConfig().getOrderingFields());

    HoodieWriteConfig config = buildConfigBuilder(HoodieTableVersion.current())
        .withRecordMergeMode(RecordMergeMode.EVENT_TIME_ORDERING)
        .withPayloadConfig(HoodiePayloadConfig.newBuilder().withPayloadOrderingFields("timestamp").build())
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 6, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);
    Map<String, Long> timestamps1 = readLongColumn(baseFile1, "timestamp");

    // Round 1: base file derives row lineage; losing update keeps both values, winning update gets a new sequence number
    HoodieRecord losing1 = inserts.get(1);
    HoodieRecord winning1 = inserts.get(3);
    long baseTimestamp = timestamps1.get(losing1.getRecordKey());
    long lowerTimestamp1 = baseTimestamp - 10_000L;
    long higherTimestamp1 = baseTimestamp + 10_000L;
    List<HoodieRecord> batch1 = concat(
        dataGen.generateUpdatesWithTimestamp("002", Collections.singletonList(losing1), lowerTimestamp1),
        dataGen.generateUpdatesWithTimestamp("002", Collections.singletonList(winning1), higherTimestamp1));
    write(client, batch1, true);
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      assertEquals(baseFile1.getFileName(), getOnlyLatestBaseFile().getFileName());
      compact(client);
    }
    HoodieBaseFile baseFile2 = getOnlyLatestBaseFile();
    Map<String, Pair<Long, Long>> expectedStored2 = new LinkedHashMap<>(rowLineage1);
    expectedStored2.put(winning1.getRecordKey(), storedOnUpdate(rowLineage1.get(winning1.getRecordKey())));
    assertEquals(expectedStored2, readStoredRowLineage(storageConf, baseFile2));
    Map<String, Long> timestamps2 = readLongColumn(baseFile2, "timestamp");
    assertEquals(baseTimestamp, timestamps2.get(losing1.getRecordKey()));
    assertEquals(higherTimestamp1, timestamps2.get(winning1.getRecordKey()));
    Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf, basePath, baseFile2);
    assertUpdatedRowLineage(basePath, baseFile2, rowLineage2, keys(Collections.singletonList(winning1)), rowLineage1);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile1, baseFile2, 5, 1);

    // Round 2: base file stores row lineage; losing updates on both previously-updated and unchanged rows keep both values
    HoodieRecord winning2 = inserts.get(4);
    long higherTimestamp2 = higherTimestamp1 + 10_000L;
    List<HoodieRecord> batch2 = concat(
        dataGen.generateUpdatesWithTimestamp("003", Collections.singletonList(winning1), baseTimestamp),
        dataGen.generateUpdatesWithTimestamp("003", Collections.singletonList(losing1), lowerTimestamp1 - 10_000L),
        dataGen.generateUpdatesWithTimestamp("003", Collections.singletonList(winning2), higherTimestamp2));
    write(client, batch2, true);
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      assertEquals(baseFile2.getFileName(), getOnlyLatestBaseFile().getFileName());
      compact(client);
    }
    HoodieBaseFile baseFile3 = getOnlyLatestBaseFile();
    Map<String, Pair<Long, Long>> expectedStored3 = new LinkedHashMap<>(rowLineage2);
    expectedStored3.put(winning2.getRecordKey(), storedOnUpdate(rowLineage2.get(winning2.getRecordKey())));
    assertEquals(expectedStored3, readStoredRowLineage(storageConf, baseFile3));
    Map<String, Long> timestamps3 = readLongColumn(baseFile3, "timestamp");
    assertEquals(baseTimestamp, timestamps3.get(losing1.getRecordKey()));
    assertEquals(higherTimestamp1, timestamps3.get(winning1.getRecordKey()));
    assertEquals(higherTimestamp2, timestamps3.get(winning2.getRecordKey()));
    assertUpdatedRowLineage(basePath, baseFile3, deriveRowLineage(storageConf, basePath, baseFile3),
        keys(Collections.singletonList(winning2)), rowLineage2);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile2, baseFile3, 5, 1);
  }

  /**
   * Positional and key-based deletes in the middle of a base file remove the targeted rows under compaction without
   * shifting the base-file row positions used to resolve the row IDs of surviving rows before, between and after the
   * deletes, or of a row immediately following a deleted position that is updated in the same compaction.
   */
  @ParameterizedTest
  @CsvSource({"NINE,true", "NINE,false", "TEN,true", "TEN,false"})
  void testCompactionWithMidFileDeletesKeepsRowLineage(HoodieTableVersion tableVersion, boolean positionalDeletes) throws Exception {
    initTable(HoodieTableType.MERGE_ON_READ, tableVersion, true);
    HoodieWriteConfig config = buildConfigBuilder(tableVersion)
        .withWriteRecordPositionsEnabled(positionalDeletes)
        .withProps(Collections.singletonMap(HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS.key(), String.valueOf(positionalDeletes)))
        .build();
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 10, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    List<String> keysInOrder1 = readKeysInFileOrder(baseFile1);
    assertEquals(10, keysInOrder1.size());
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);

    // Round 1: delete rows strictly inside baseFile1, whose row IDs are derived from file position
    List<Long> midPositions1 = Arrays.asList(2L, 5L, 7L);
    List<HoodieKey> deleteKeys1 = midPositions1.stream()
        .map(pos -> new HoodieKey(keysInOrder1.get(pos.intValue()), PARTITION)).collect(Collectors.toList());
    delete(client, deleteKeys1);
    assertDeleteLogPositions(config, baseFile1, positionalDeletes ? midPositions1 : Collections.emptyList());

    compact(client);
    HoodieBaseFile baseFile2 = getOnlyLatestBaseFile();
    assertNotEquals(baseFile1.getFileName(), baseFile2.getFileName());
    Map<String, Pair<Long, Long>> expectedStored2 = new LinkedHashMap<>(rowLineage1);
    deleteKeys1.forEach(key -> expectedStored2.remove(key.getRecordKey()));
    assertEquals(expectedStored2, readStoredRowLineage(storageConf, baseFile2));
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile1, baseFile2, 7, 0);

    // Round 2: delete rows in the middle of baseFile2 (which stores row lineage) and update the row right after a delete
    List<String> keysInOrder2 = readKeysInFileOrder(baseFile2);
    assertEquals(7, keysInOrder2.size());
    Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf, basePath, baseFile2);
    List<Long> midPositions2 = Arrays.asList(1L, 4L);
    List<HoodieKey> deleteKeys2 = midPositions2.stream()
        .map(pos -> new HoodieKey(keysInOrder2.get(pos.intValue()), PARTITION)).collect(Collectors.toList());
    delete(client, deleteKeys2);
    assertDeleteLogPositions(config, baseFile2, positionalDeletes ? midPositions2 : Collections.emptyList());

    String updatedKey = keysInOrder2.get(2);
    HoodieRecord updateAfterDelete = dataGen.generateUpdateRecord(new HoodieKey(updatedKey, PARTITION), "003");
    write(client, Collections.singletonList(updateAfterDelete), true);

    compact(client);
    HoodieBaseFile baseFile3 = getOnlyLatestBaseFile();
    assertNotEquals(baseFile2.getFileName(), baseFile3.getFileName());
    Map<String, Pair<Long, Long>> expectedStored3 = new LinkedHashMap<>(rowLineage2);
    deleteKeys2.forEach(key -> expectedStored3.remove(key.getRecordKey()));
    expectedStored3.put(updatedKey, storedOnUpdate(rowLineage2.get(updatedKey)));
    assertEquals(expectedStored3, readStoredRowLineage(storageConf, baseFile3));
    assertUpdatedRowLineage(basePath, baseFile3, deriveRowLineage(storageConf, basePath, baseFile3),
        Collections.singleton(updatedKey), rowLineage2);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile2, baseFile3, 4, 1);
  }

  /**
   * With a custom {@link HoodieRecordMerger} under {@link RecordMergeMode#CUSTOM}, returning the base record
   * unchanged keeps both row lineage values, returning the incoming record or a newly merged record (built in either
   * the base record's schema with resolved format meta columns or the incoming schema) keeps the row ID with a new
   * sequence number, and returning a delete removes the row without affecting later rows' row IDs.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testCustomRecordMergerKeepsRowLineage(HoodieTableType tableType) throws Exception {
    Map<String, String> tableProps = new HashMap<>();
    tableProps.put(HoodieTableConfig.RECORD_MERGE_MODE.key(), RecordMergeMode.CUSTOM.name());
    tableProps.put(HoodieTableConfig.RECORD_MERGE_STRATEGY_ID.key(), CustomRiderRecordMerger.STRATEGY_ID);
    initTable(tableType, HoodieTableVersion.current(), true, tableProps);
    assertEquals(RecordMergeMode.CUSTOM, metaClient.getTableConfig().getRecordMergeMode());
    assertEquals(CustomRiderRecordMerger.STRATEGY_ID, metaClient.getTableConfig().getRecordMergeStrategyId());
    assertTrue(metaClient.getTableConfig().getPayloadClassIfPresent().isEmpty());

    HoodieWriteConfig config = buildConfigBuilder(HoodieTableVersion.current())
        .withRecordMergeMode(RecordMergeMode.CUSTOM)
        .withRecordMergeStrategyId(CustomRiderRecordMerger.STRATEGY_ID)
        .withRecordMergeImplClasses(CustomRiderRecordMerger.class.getName())
        .build();
    assertEquals(CustomRiderRecordMerger.class, config.getRecordMerger().getClass());
    HoodieJavaWriteClient client = getHoodieWriteClient(config);

    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 7, PARTITION);
    write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestBaseFile();
    Map<String, Pair<Long, Long>> rowLineage1 = deriveRowLineage(storageConf, basePath, baseFile1);
    Map<String, String> riders1 = readStringColumn(baseFile1, "rider");
    Map<String, String> drivers1 = readStringColumn(baseFile1, "driver");

    // Round 1: exercise every custom merger outcome on a base file that derives row lineage
    HoodieRecord keepOlder = inserts.get(1);
    HoodieRecord deletedByMerger = inserts.get(2);
    HoodieRecord useNewer = inserts.get(3);
    HoodieRecord combineOlderSchema = inserts.get(4);
    HoodieRecord combineNewerSchema = inserts.get(5);
    List<HoodieRecord> batch1 = new ArrayList<>(Arrays.asList(
        updateWithRider(keepOlder.getKey(), "002", CustomRiderRecordMerger.KEEP_OLDER),
        updateWithRider(deletedByMerger.getKey(), "002", CustomRiderRecordMerger.DELETE_BY_MERGER),
        updateWithRider(useNewer.getKey(), "002", CustomRiderRecordMerger.USE_NEWER),
        updateWithRider(combineOlderSchema.getKey(), "002", CustomRiderRecordMerger.COMBINE_OLDER_SCHEMA),
        updateWithRider(combineNewerSchema.getKey(), "002", CustomRiderRecordMerger.COMBINE_NEWER_SCHEMA)));
    // On copy-on-write, also include a new insert in the same small-file merge; on merge-on-read, keep only updates
    // to existing keys so they land in a log file and are merged by compaction
    HoodieRecord newInsert = tableType == HoodieTableType.COPY_ON_WRITE
        ? dataGen.generateInsertsForPartition("002", 1, PARTITION).get(0) : null;
    if (newInsert != null) {
      batch1.add(newInsert);
    }
    write(client, batch1, true);
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      assertEquals(baseFile1.getFileName(), getOnlyLatestBaseFile().getFileName());
      compact(client);
    }
    HoodieBaseFile baseFile2 = getOnlyLatestBaseFile();
    List<HoodieRecord> updated1 = Arrays.asList(useNewer, combineOlderSchema, combineNewerSchema);
    Map<String, Pair<Long, Long>> expectedStored2 = new LinkedHashMap<>(rowLineage1);
    expectedStored2.remove(deletedByMerger.getRecordKey());
    keys(updated1).forEach(key -> expectedStored2.put(key, storedOnUpdate(rowLineage1.get(key))));
    if (newInsert != null) {
      expectedStored2.put(newInsert.getRecordKey(), NO_ROW_LINEAGE);
    }
    assertEquals(expectedStored2, readStoredRowLineage(storageConf, baseFile2));

    Map<String, String> riders2 = readStringColumn(baseFile2, "rider");
    Map<String, String> drivers2 = readStringColumn(baseFile2, "driver");
    assertEquals(riders1.get(keepOlder.getRecordKey()), riders2.get(keepOlder.getRecordKey()));
    assertFalse(riders2.containsKey(deletedByMerger.getRecordKey()));
    assertEquals(CustomRiderRecordMerger.USE_NEWER, riders2.get(useNewer.getRecordKey()));
    assertEquals("driver-002", drivers2.get(useNewer.getRecordKey()));
    assertEquals(CustomRiderRecordMerger.COMBINE_OLDER_SCHEMA, riders2.get(combineOlderSchema.getRecordKey()));
    assertEquals(drivers1.get(combineOlderSchema.getRecordKey()), drivers2.get(combineOlderSchema.getRecordKey()));
    assertEquals(CustomRiderRecordMerger.COMBINE_NEWER_SCHEMA, riders2.get(combineNewerSchema.getRecordKey()));
    assertEquals(drivers1.get(combineNewerSchema.getRecordKey()), drivers2.get(combineNewerSchema.getRecordKey()));

    Map<String, Pair<Long, Long>> rowLineage2 = deriveRowLineage(storageConf, basePath, baseFile2);
    if (newInsert != null) {
      assertNewRowLineage(basePath, baseFile2, rowLineage2, Collections.singleton(newInsert.getRecordKey()), rowLineage1.values());
    }
    assertUpdatedRowLineage(basePath, baseFile2, rowLineage2, keys(updated1), rowLineage1);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile1, baseFile2, 3, 3);

    // Round 2: base file now stores row lineage; keep-older on a previously updated row preserves its derived seqno
    List<HoodieRecord> batch2 = Arrays.asList(
        updateWithRider(useNewer.getKey(), "003", CustomRiderRecordMerger.KEEP_OLDER),
        updateWithRider(keepOlder.getKey(), "003", CustomRiderRecordMerger.COMBINE_NEWER_SCHEMA));
    write(client, batch2, true);
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      assertEquals(baseFile2.getFileName(), getOnlyLatestBaseFile().getFileName());
      compact(client);
    }
    HoodieBaseFile baseFile3 = getOnlyLatestBaseFile();
    Map<String, Pair<Long, Long>> expectedStored3 = new LinkedHashMap<>(rowLineage2);
    expectedStored3.put(keepOlder.getRecordKey(), storedOnUpdate(rowLineage2.get(keepOlder.getRecordKey())));
    assertEquals(expectedStored3, readStoredRowLineage(storageConf, baseFile3));
    Map<String, String> riders3 = readStringColumn(baseFile3, "rider");
    Map<String, String> drivers3 = readStringColumn(baseFile3, "driver");
    assertEquals(CustomRiderRecordMerger.USE_NEWER, riders3.get(useNewer.getRecordKey()));
    assertEquals(CustomRiderRecordMerger.COMBINE_NEWER_SCHEMA, riders3.get(keepOlder.getRecordKey()));
    assertEquals(drivers1.get(keepOlder.getRecordKey()), drivers3.get(keepOlder.getRecordKey()));
    assertUpdatedRowLineage(basePath, baseFile3, deriveRowLineage(storageConf, basePath, baseFile3),
        Collections.singleton(keepOlder.getRecordKey()), rowLineage2);
    assertRowLineageChangesWithCommitSeqNo(storageConf, basePath, baseFile2, baseFile3, newInsert != null ? 6 : 5, 1);
  }

  /**
   * Custom Avro record merger driven by the incoming {@code rider} value so one merger exercises keeping the base
   * record unchanged, picking the incoming record, combining fields into a new record in either schema, and deleting.
   */
  public static class CustomRiderRecordMerger implements HoodieRecordMerger {
    static final String STRATEGY_ID = "f4b8e2c1-7a9d-4e3b-8c5f-1a2b3c4d5e6f";
    static final String KEEP_OLDER = "keep-older";
    static final String USE_NEWER = "use-newer";
    static final String COMBINE_OLDER_SCHEMA = "combine-older-schema";
    static final String COMBINE_NEWER_SCHEMA = "combine-newer-schema";
    static final String DELETE_BY_MERGER = "delete-by-merger";

    @Override
    @SuppressWarnings("unchecked")
    public <T> BufferedRecord<T> merge(BufferedRecord<T> older, BufferedRecord<T> newer,
                                       RecordContext<T> recordContext, TypedProperties props) {
      if (newer.isDelete()) {
        return newer;
      }
      HoodieSchema newerSchema = recordContext.getSchemaFromBufferRecord(newer);
      GenericRecord newerRecord = recordContext.convertToAvroRecord(newer.getRecord(), newerSchema);
      String rider = newerRecord.get("rider").toString();
      if (KEEP_OLDER.equals(rider)) {
        return older;
      }
      if (DELETE_BY_MERGER.equals(rider)) {
        return BufferedRecords.createDelete(newer.getRecordKey(), OrderingValues.getDefault());
      }
      if (USE_NEWER.equals(rider)) {
        return newer;
      }
      HoodieSchema olderSchema = recordContext.getSchemaFromBufferRecord(older);
      GenericRecord olderRecord = recordContext.convertToAvroRecord(older.getRecord(), olderSchema);
      if (COMBINE_OLDER_SCHEMA.equals(rider)) {
        GenericRecord merged = new GenericData.Record(olderSchema.toAvroSchema());
        for (Schema.Field field : olderSchema.toAvroSchema().getFields()) {
          // Take Hudi meta fields from newer when present (MOR compaction), keeping older's data and format meta columns
          if (HoodieRecord.HOODIE_META_COLUMNS.contains(field.name()) && newerSchema.getField(field.name()).isPresent()) {
            merged.put(field.pos(), newerRecord.get(field.name()));
          } else {
            merged.put(field.pos(), olderRecord.get(field.pos()));
          }
        }
        merged.put("rider", rider);
        return BufferedRecords.fromEngineRecord((T) merged, olderSchema, recordContext,
            newer.getOrderingValue(), newer.getRecordKey(), false);
      }
      if (COMBINE_NEWER_SCHEMA.equals(rider)) {
        GenericRecord merged = new GenericData.Record(newerSchema.toAvroSchema());
        for (Schema.Field field : newerSchema.toAvroSchema().getFields()) {
          merged.put(field.pos(), newerRecord.get(field.pos()));
        }
        merged.put("driver", olderRecord.get("driver"));
        return BufferedRecords.fromEngineRecord((T) merged, newerSchema, recordContext,
            newer.getOrderingValue(), newer.getRecordKey(), false);
      }
      return newer;
    }

    @Override
    public HoodieRecord.HoodieRecordType getRecordType() {
      return HoodieRecord.HoodieRecordType.AVRO;
    }

    @Override
    public String getMergingStrategy() {
      return STRATEGY_ID;
    }
  }

  /**
   * Returns the keys of the records a snapshot read of the latest file slices of the partition gives, merging the
   * positional deletes of the log files by position if {@code usePositions}.
   */
  private Set<String> readSnapshotKeys(String partition, boolean usePositions) throws Exception {
    String latestCommitTime = metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant().get().requestedTime();
    HoodieSchema tableSchema = new TableSchemaResolver(metaClient).getTableSchema();
    Set<String> keys = new HashSet<>();
    List<FileSlice> fileSlices;
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      fileSlices = fsView.getLatestFileSlices(partition).collect(Collectors.toList());
    }
    for (FileSlice fileSlice : fileSlices) {
      try (HoodieFileGroupReader<IndexedRecord> reader = HoodieFileGroupReader.<IndexedRecord>builder()
          .withReaderContext(new HoodieAvroReaderContext(storageConf, metaClient.getTableConfig(), Option.empty(), Option.empty()))
          .withHoodieTableMetaClient(metaClient).withLatestCommitTime(latestCommitTime)
          .withPartitionPath(partition).withBaseFileOption(fileSlice.getBaseFile()).withLogFiles(fileSlice.getLogFiles())
          .withDataSchema(tableSchema).withRequestedSchema(tableSchema).withProps(new TypedProperties())
          .withShouldUseRecordPosition(usePositions).build();
           ClosableIterator<IndexedRecord> records = reader.getClosableIterator()) {
        while (records.hasNext()) {
          IndexedRecord record = records.next();
          assertTrue(keys.add(record.get(record.getSchema().getField(HoodieRecord.RECORD_KEY_METADATA_FIELD).pos()).toString()), "Duplicate record");
        }
      }
    }
    return keys;
  }

  private List<String> readKeysInFileOrder(HoodieBaseFile baseFile) throws IOException {
    List<String> keys = new ArrayList<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
        .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        keys.add(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0));
      }
    }
    return keys;
  }

  private HoodieBaseFile getOnlyNewBaseFile(Set<String> existingFileIds) throws IOException {
    List<HoodieBaseFile> newBaseFiles = getLatestFileSlices().stream()
        .filter(fileSlice -> !existingFileIds.contains(fileSlice.getFileId()))
        .map(fileSlice -> fileSlice.getBaseFile().get()).collect(Collectors.toList());
    assertEquals(1, newBaseFiles.size(), "The updated rows are expected in one new file group");
    return newBaseFiles.get(0);
  }

  private HoodieRecord updateWithRider(HoodieKey key, String instantTime, String rider) {
    GenericRecord record = (GenericRecord) dataGen.generateRandomValue(key, instantTime);
    record.put("rider", rider);
    return new HoodieAvroIndexedRecord(key, record);
  }

  private void delete(HoodieJavaWriteClient client, List<HoodieKey> keys) {
    String instantTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, instantTime);
    List<WriteStatus> statuses = client.delete(keys, instantTime);
    assertNoWriteErrors(statuses);
    assertTrue(client.commit(instantTime, statuses));
  }

  private void assertDeleteLogPositions(HoodieWriteConfig config, HoodieBaseFile baseFile, List<Long> expectedPositions) throws Exception {
    List<FileSlice> fileSlices = getLatestFileSlices();
    assertEquals(1, fileSlices.size());
    List<HoodieLogFile> logFiles = fileSlices.get(0).getLogFiles().collect(Collectors.toList());
    assertFalse(logFiles.isEmpty(), "Expected at least one delete log file");
    HoodieSchema schema = HoodieSchema.parse(config.getSchema());
    List<Long> actualPositions = new ArrayList<>();
    int deleteBlocks = 0;
    for (HoodieLogFile logFile : logFiles) {
      try (HoodieLogFormat.Reader reader = HoodieLogFormat.newReader(metaClient, logFile, schema)) {
        while (reader.hasNext()) {
          HoodieLogBlock block = reader.next();
          assertTrue(block instanceof HoodieDeleteBlock, "Expected a delete block but got " + block.getClass().getSimpleName());
          HoodieDeleteBlock deleteBlock = (HoodieDeleteBlock) block;
          List<Long> blockPositions = deleteBlock.getRecordPositionList();
          if (!expectedPositions.isEmpty()) {
            assertEquals(baseFile.getCommitTime(), deleteBlock.getBaseFileInstantTimeOfPositions());
          }
          actualPositions.addAll(blockPositions);
          deleteBlocks++;
        }
      }
    }
    assertTrue(deleteBlocks > 0, "Expected at least one delete block");
    Collections.sort(actualPositions);
    assertEquals(expectedPositions, actualPositions);
  }

  private Map<String, Long> readLongColumn(HoodieBaseFile baseFile, String column) throws IOException {
    Map<String, Long> values = new LinkedHashMap<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
        .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        values.put(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0), row.getLong(column, 0));
      }
    }
    return values;
  }

  private Map<String, String> readStringColumn(HoodieBaseFile baseFile, String column) throws IOException {
    Map<String, String> values = new LinkedHashMap<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
        .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        values.put(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0), row.getString(column, 0));
      }
    }
    return values;
  }

  private void write(HoodieJavaWriteClient client, List<HoodieRecord> records, boolean upsert) {
    String instantTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, instantTime);
    List<WriteStatus> statuses = upsert ? client.upsert(records, instantTime) : client.insert(records, instantTime);
    assertNoWriteErrors(statuses);
    assertTrue(client.commit(instantTime, statuses));
  }

  private void compact(HoodieJavaWriteClient client) {
    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());
    HoodieWriteMetadata writeMetadata = client.compact(compactionTime.get());
    client.commitCompaction(compactionTime.get(), writeMetadata, Option.empty());
  }

  @SafeVarargs
  private static <E> List<E> concat(List<? extends E>... lists) {
    List<E> result = new ArrayList<>();
    Arrays.stream(lists).forEach(result::addAll);
    return result;
  }

  private static Set<String> keys(List<HoodieRecord> records) {
    return records.stream().map(HoodieRecord::getRecordKey).collect(Collectors.toSet());
  }

  private HoodieBaseFile getOnlyLatestBaseFile() throws IOException {
    List<FileSlice> fileSlices = getLatestFileSlices();
    assertEquals(1, fileSlices.size(), "The records of every write are expected in one file group");
    return fileSlices.get(0).getBaseFile().get();
  }

  private List<FileSlice> getLatestFileSlices() throws IOException {
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      List<FileSlice> fileSlices = Arrays.stream(dataGen.getPartitionPaths())
          .flatMap(fsView::getLatestFileSlices).collect(Collectors.toList());
      fileSlices.forEach(fileSlice -> assertEquals(PARTITION, fileSlice.getPartitionPath()));
      return fileSlices;
    }
  }

  /**
   * Asserts that the row lineage columns of the rewritten base files are not columns of the table: the table
   * schema, the schema in the commit metadata and the records a reader returns do not have them.
   */
  private void assertRowLineageColumnsNotInTable(int expectedRecords) throws Exception {
    assertTrue(hasRowLineageColumns(storageConf, getOnlyLatestBaseFile()));
    metaClient.reloadActiveTimeline();
    TableSchemaResolver schemaResolver = new TableSchemaResolver(metaClient);
    for (HoodieSchema schema : Arrays.asList(schemaResolver.getTableSchema(), schemaResolver.getTableSchemaFromDataFile())) {
      assertTrue(schema.getField(HoodieRecord.RECORD_KEY_METADATA_FIELD).isPresent());
      assertFalse(schema.getField(ROW_ID_COLUMN).isPresent(), schema::toString);
      assertFalse(schema.getField(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN).isPresent(), schema::toString);
    }
    List<HoodieInstant> commits = metaClient.getCommitsTimeline().filterCompletedInstants().getInstants();
    assertFalse(commits.isEmpty());
    for (HoodieInstant commit : commits) {
      String schema = metaClient.getActiveTimeline().readCommitMetadata(commit).getMetadata(HoodieCommitMetadata.SCHEMA_KEY);
      assertFalse(schema.contains(ROW_ID_COLUMN) || schema.contains(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN), schema);
    }
    HoodieSchema tableSchema = schemaResolver.getTableSchema();
    HoodieBaseFile baseFile = getOnlyLatestBaseFile();
    int records = 0;
    try (HoodieFileGroupReader<IndexedRecord> reader = HoodieFileGroupReader.<IndexedRecord>builder()
        .withReaderContext(new HoodieAvroReaderContext(storageConf, metaClient.getTableConfig(), Option.empty(), Option.empty()))
        .withHoodieTableMetaClient(metaClient).withLatestCommitTime(commits.get(commits.size() - 1).requestedTime())
        .withPartitionPath(PARTITION).withBaseFileOption(Option.of(baseFile))
        .withDataSchema(tableSchema).withRequestedSchema(tableSchema).withProps(new TypedProperties()).build();
         ClosableIterator<IndexedRecord> iterator = reader.getClosableIterator()) {
      while (iterator.hasNext()) {
        IndexedRecord record = iterator.next();
        assertEquals(tableSchema.getFields().size(), record.getSchema().getFields().size());
        assertNull(record.getSchema().getField(ROW_ID_COLUMN));
        assertNull(record.getSchema().getField(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN));
        records++;
      }
    }
    assertEquals(expectedRecords, records);
  }

  private static boolean exceptionChainContains(Throwable throwable, String text) {
    for (Throwable current = throwable; current != null; current = current.getCause()) {
      if (current.getMessage() != null && current.getMessage().contains(text)) {
        return true;
      }
    }
    return false;
  }
}
