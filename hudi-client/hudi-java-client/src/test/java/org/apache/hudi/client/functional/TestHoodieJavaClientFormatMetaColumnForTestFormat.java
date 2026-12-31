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
import org.apache.hudi.client.clustering.run.strategy.JavaSortAndSizeExecutionStrategy;
import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordGlobalLocation;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.PartialUpdateMode;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieUpsertException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.index.HoodieIndexUtils;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.table.HoodieJavaTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.table.action.commit.ReplacedFormatMetaColumns;
import org.apache.hudi.tableformat.TestTableFormat;
import org.apache.hudi.testutils.HoodieJavaClientTestHarness;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.table.HoodieTableConfig.PARTIAL_UPDATE_UNAVAILABLE_VALUE;
import static org.apache.hudi.common.table.HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX;
import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA;
import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA_EVOLVED_1;
import static org.apache.hudi.tableformat.TestTableFormat.FIRST_INSTANT_TIME_COLUMN;
import static org.apache.hudi.tableformat.TestTableFormat.INSTANT_TIME_COLUMN;
import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Functional test of format meta columns with a value on write, see
 * {@link org.apache.hudi.common.HoodieTableFormat#getFormatMetaColumns()}: the instant time columns of
 * {@link TestTableFormat}. A record written as new or changed into a base file gets the instant time of the write,
 * and a record carried over unchanged keeps the value its base file stores, or gets the instant time of that file.
 * The first instant time column has a value on update, so a changed version of a record of the base file keeps the
 * value of that record.
 */
public class TestHoodieJavaClientFormatMetaColumnForTestFormat extends HoodieJavaClientTestHarness {

  private static final String PARTITION = HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH;
  private static final String OTHER_PARTITION = HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH;

  @Override
  protected void initMetaClient() {
    // The test creates its table through initTable
  }

  @AfterAll
  public static void tearDownAll() throws IOException {
    TestTableFormat.tearDown();
    FileSystem.closeAll();
  }

  /**
   * Two file groups. On copy-on-write, an upsert rewrites each of them with the merge handle; on merge-on-read, the
   * first one is compacted after an upsert, and the second one has a log file with an update when the clustering
   * merges both into one base file.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testInstantTimeColumnThroughUpsertCompactionAndClustering(HoodieTableType tableType) throws Exception {
    initTable(tableType);
    HoodieJavaWriteClient client = getHoodieWriteClient(buildConfig());

    List<HoodieRecord> inserts1 = dataGen.generateInsertsForPartition("001", 5, PARTITION);
    String insertTime1 = write(client, inserts1, false);
    List<HoodieRecord> inserts2 = dataGen.generateInsertsForPartition("002", 5, PARTITION);
    String insertTime2 = write(client, inserts2, false);
    Map<String, String> fileIds = getFileIdsByRecordKey();
    String fileId1 = fileIds.get(inserts1.get(0).getRecordKey());
    String fileId2 = fileIds.get(inserts2.get(0).getRecordKey());

    // Rewrite the first file group: the updated records get the instant time of the rewrite, the others the one of
    // the base file that stores no values
    // The batch updates one of the records twice, which the write combines into one update
    List<HoodieRecord> updates1 = Arrays.asList(inserts1.get(1), inserts1.get(3));
    List<HoodieRecord> batch1 = new ArrayList<>(dataGen.generateUpdates("003", updates1));
    batch1.addAll(dataGen.generateUpdates("003", updates1.subList(0, 1)));
    String updateTime1 = write(client, batch1, true);
    String rewriteTime1 = tableType == HoodieTableType.MERGE_ON_READ ? compact(client) : updateTime1;
    Map<String, Long> expected = expectedValues(inserts1, insertTime1);
    Map<String, Long> expectedFirst = new HashMap<>(expected);
    keys(updates1).forEach(key -> expected.put(key, Long.parseLong(rewriteTime1)));
    assertEquals(expected, readColumn(getLatestBaseFile(fileId1), INSTANT_TIME_COLUMN));
    assertEquals(expectedFirst, readColumn(getLatestBaseFile(fileId1), FIRST_INSTANT_TIME_COLUMN));

    // Update the second file group: copy-on-write rewrites it, merge-on-read writes the update to a log file
    List<HoodieRecord> updates2 = Collections.singletonList(inserts2.get(2));
    String updateTime2 = write(client, dataGen.generateUpdates("004", updates2), true);
    Map<String, Long> expected2 = expectedValues(inserts2, insertTime2);
    expectedFirst.putAll(expected2);
    if (tableType == HoodieTableType.COPY_ON_WRITE) {
      keys(updates2).forEach(key -> expected2.put(key, Long.parseLong(updateTime2)));
      assertEquals(expected2, readColumn(getLatestBaseFile(fileId2), INSTANT_TIME_COLUMN));
    } else {
      assertTrue(readColumn(getLatestBaseFile(fileId2), INSTANT_TIME_COLUMN).values().stream().allMatch(Objects::isNull));
    }

    // Clustering carries every record over with its value; a record a log file updates gets the clustering instant time
    Option<String> clusteringTime = client.scheduleClustering(Option.empty());
    assertTrue(clusteringTime.isPresent());
    client.cluster(clusteringTime.get(), true);
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      keys(updates2).forEach(key -> expected2.put(key, Long.parseLong(clusteringTime.get())));
    }
    expected.putAll(expected2);
    List<FileSlice> fileSlices = getLatestFileSlices();
    assertEquals(1, fileSlices.size());
    assertEquals(expected, readColumn(fileSlices.get(0).getBaseFile().get(), INSTANT_TIME_COLUMN));
    assertEquals(expectedFirst, readColumn(fileSlices.get(0).getBaseFile().get(), FIRST_INSTANT_TIME_COLUMN));

    metaClient.reloadActiveTimeline();
    TableSchemaResolver schemaResolver = new TableSchemaResolver(metaClient);
    assertFalse(schemaResolver.getTableSchemaFromDataFile().getField(INSTANT_TIME_COLUMN).isPresent());
    assertFalse(schemaResolver.getTableSchema().getField(INSTANT_TIME_COLUMN).isPresent());
    assertFalse(schemaResolver.getTableSchema().getField(FIRST_INSTANT_TIME_COLUMN).isPresent());
  }

  /**
   * Table type, whether updates are written as deletes and inserts, and the small file size, which routes the records
   * inserted into a partition to its existing base file when it is not 0.
   */
  private static Stream<Arguments> partitionMoveCases() {
    long smallFileSize = 1024 * 1024 * 1024L;
    return Stream.of(
        // A move into a new file group of the other partition, through the create handle
        Arguments.of(HoodieTableType.COPY_ON_WRITE, false, 0L),
        Arguments.of(HoodieTableType.MERGE_ON_READ, false, 0L),
        Arguments.of(HoodieTableType.MERGE_ON_READ, true, 0L),
        // A move into the existing base file of the other partition, through its merge handle
        Arguments.of(HoodieTableType.COPY_ON_WRITE, false, smallFileSize),
        Arguments.of(HoodieTableType.MERGE_ON_READ, false, smallFileSize));
  }

  /**
   * A record that an update moves to another partition under the global simple index keeps the first instant time of the
   * record it replaces and gets the instant time of the write, whether the replaced record derives its values from its
   * base file or stores them, also when the batch updates it twice and when a second write moves it back before any
   * compaction. So does a record updated in its partition, and a new record gets the instant time of its write in both
   * columns.
   */
  @ParameterizedTest
  @MethodSource("partitionMoveCases")
  void testRecordMovedToAnotherPartitionKeepsFirstInstantTime(HoodieTableType tableType, boolean updatesAsDeletesAndInserts,
                                                              long smallFileSize) throws Exception {
    initTable(tableType);
    // The inserts of each partition are written by a write of its own with the simple index, so their base files store
    // no format meta columns and give the rows of each partition another first instant time
    List<HoodieRecord> inserts = new ArrayList<>(dataGen.generateInsertsForPartition("001", 3, PARTITION));
    String insertTime = write(getHoodieWriteClient(buildConfig()), inserts, false);
    List<HoodieRecord> otherInserts = dataGen.generateInsertsForPartition("001", 3, OTHER_PARTITION);
    String otherInsertTime = write(getHoodieWriteClient(buildConfig()), otherInserts, false);
    Map<String, Pair<Long, Long>> expected = new HashMap<>();
    inserts.forEach(record -> expected.put(record.getRecordKey(), Pair.of(Long.parseLong(insertTime), Long.parseLong(insertTime))));
    otherInserts.forEach(record -> expected.put(record.getRecordKey(), Pair.of(Long.parseLong(otherInsertTime), Long.parseLong(otherInsertTime))));
    assertEquals(expected, readLiveFirstAndInstantTimes());

    HoodieJavaWriteClient client = getHoodieWriteClient(buildGlobalSimpleIndexConfig(updatesAsDeletesAndInserts, smallFileSize));

    // The replaced record derives its values from the base file of the insert
    HoodieRecord moved = inserts.get(1);
    List<HoodieRecord> batch1 = new ArrayList<>(dataGen.generateUpdatesForDifferentPartition("002",
        Arrays.asList(moved, moved), System.currentTimeMillis() + 1000, OTHER_PARTITION));
    List<HoodieRecord> newInserts = dataGen.generateInsertsForPartition("002", 1, PARTITION);
    batch1.addAll(newInserts);
    // An update in place goes to a base file unless a merge-on-read table appends it to a log file
    HoodieRecord updated = inserts.get(0);
    boolean updateInBaseFile = tableType == HoodieTableType.COPY_ON_WRITE || updatesAsDeletesAndInserts;
    if (updateInBaseFile) {
      batch1.addAll(dataGen.generateUpdatesWithTimestamp("002", Collections.singletonList(updated), System.currentTimeMillis() + 1000));
    }
    String moveTime1 = write(client, batch1, true);
    expected.put(moved.getRecordKey(), Pair.of(Long.parseLong(insertTime), Long.parseLong(moveTime1)));
    if (updateInBaseFile) {
      expected.put(updated.getRecordKey(), Pair.of(Long.parseLong(insertTime), Long.parseLong(moveTime1)));
    }
    expected.put(newInserts.get(0).getRecordKey(), Pair.of(Long.parseLong(moveTime1), Long.parseLong(moveTime1)));
    assertEquals(expected, readLiveFirstAndInstantTimes());

    // The replaced record stores its values in the base file of the first move
    String moveTime2 = write(client, dataGen.generateUpdatesForDifferentPartition("003",
        batch1.subList(0, 1), System.currentTimeMillis() + 2000, PARTITION), true);
    expected.put(moved.getRecordKey(), Pair.of(Long.parseLong(insertTime), Long.parseLong(moveTime2)));
    assertEquals(expected, readLiveFirstAndInstantTimes());
  }

  /**
   * Whether the delete is a delete operation rather than an upsert of a delete record, whether updates are written as
   * deletes and inserts, whether the update moves the records to the other partition rather than updating them in
   * place, and whether the index updates partition paths, which makes it look the records up merged with their current
   * versions.
   */
  private static Stream<Arguments> deletedDuplicateCases() {
    return Stream.of(
        Arguments.of(false, false, true, true),
        Arguments.of(true, false, true, true),
        Arguments.of(true, true, true, true),
        Arguments.of(true, true, false, true),
        Arguments.of(true, true, false, false));
  }

  /**
   * A base file holds a key in its first two rows, and a delete removes the key: by key from a log file, which the file
   * group reader applies to both rows and reports once, or by position in the update-as-delete-insert write mode. The
   * rows after the key that an update then moves to the other partition, or updates in place, get the values of their
   * own rows, and a snapshot read gives neither the deleted key nor the replaced rows, merging the deletes by position
   * when they are positional.
   */
  @ParameterizedTest
  @MethodSource("deletedDuplicateCases")
  void testRecordUpdatedAfterDeletedDuplicateKeepsFirstInstantTime(boolean deleteOperation, boolean updatesAsDeletesAndInserts,
                                                                    boolean moveToOtherPartition, boolean updatePartitionPath) throws Exception {
    initTable(HoodieTableType.MERGE_ON_READ);
    List<HoodieRecord> inserts = new ArrayList<>(dataGen.generateInsertsForPartition("001", 5, PARTITION));
    inserts.sort(Comparator.comparing(HoodieRecord::getRecordKey));
    HoodieRecord duplicated = inserts.get(0);
    List<HoodieRecord> batch = new ArrayList<>(dataGen.generateUpdates("001", Collections.singletonList(duplicated)));
    batch.addAll(inserts);
    // A bulk insert neither combines nor reorders the batch, and the duplicated key is the first one in key order, so
    // the base file holds the key in its first two rows
    String insertTime = WriteClientTestUtils.createNewInstantTime();
    HoodieJavaWriteClient insertClient = getHoodieWriteClient(buildConfig());
    WriteClientTestUtils.startCommitWithTime(insertClient, insertTime);
    List<WriteStatus> statuses = insertClient.bulkInsert(batch, insertTime);
    assertNoWriteErrors(statuses);
    assertTrue(insertClient.commit(insertTime, statuses));
    List<String> keysInFileOrder = readKeysInFileOrder(getOnlyLatestFileSlice(PARTITION).getBaseFile().get());
    assertEquals(Arrays.asList(duplicated.getRecordKey(), duplicated.getRecordKey()), keysInFileOrder.subList(0, 2), keysInFileOrder::toString);
    assertEquals(6, keysInFileOrder.size());

    HoodieJavaWriteClient client = getHoodieWriteClient(buildGlobalSimpleIndexConfig(updatesAsDeletesAndInserts, 0L, updatePartitionPath));
    if (deleteOperation) {
      String deleteTime = WriteClientTestUtils.createNewInstantTime();
      WriteClientTestUtils.startCommitWithTime(client, deleteTime);
      List<WriteStatus> deleteStatuses = client.delete(Collections.singletonList(duplicated.getKey()), deleteTime);
      assertNoWriteErrors(deleteStatuses);
      assertTrue(client.commit(deleteTime, deleteStatuses));
    } else {
      write(client, dataGen.generateDeletesFromExistingRecords(Collections.singletonList(duplicated)), true);
    }
    assertTrue(getOnlyLatestFileSlice(PARTITION).getLogFiles().findAny().isPresent(), "The delete is expected in a log file");
    assertFalse(readSnapshotKeys(PARTITION, updatesAsDeletesAndInserts).contains(duplicated.getRecordKey()));

    // The rows after the deleted duplicate are read at their own positions
    List<HoodieRecord> updated = inserts.subList(1, 5);
    String updateTime = write(client, moveToOtherPartition
        ? dataGen.generateUpdatesForDifferentPartition("002", updated, System.currentTimeMillis() + 1000, OTHER_PARTITION)
        : dataGen.generateUpdatesWithTimestamp("002", updated, System.currentTimeMillis() + 1000), true);
    Map<String, Pair<Long, Long>> liveValues = readLiveFirstAndInstantTimes();
    for (HoodieRecord record : updated) {
      assertEquals(Pair.of(Long.parseLong(insertTime), Long.parseLong(updateTime)), liveValues.get(record.getRecordKey()));
    }
    Set<String> updatedKeys = updated.stream().map(HoodieRecord::getRecordKey).collect(Collectors.toSet());
    assertEquals(moveToOtherPartition ? Collections.emptySet() : updatedKeys, readSnapshotKeys(PARTITION, updatesAsDeletesAndInserts));
    assertEquals(moveToOtherPartition ? updatedKeys : Collections.emptySet(), readSnapshotKeys(OTHER_PARTITION, updatesAsDeletesAndInserts));
  }

  /**
   * Whether the index updates partition paths, which makes the merged lookup read the values of the format meta
   * columns with the existing records, and whether the update of the record that only a log file holds moves it to
   * the other partition.
   */
  private static Stream<Arguments> recordOnlyInLogFileCases() {
    return Stream.of(
        Arguments.of(false, false),
        Arguments.of(true, false),
        Arguments.of(true, true));
  }

  /**
   * A file group holds a record only in a log file, next to the rows of its base file, as a writer that indexes log
   * files leaves it, and the record index is the one index that locates such a record. In the update-as-delete-insert
   * write mode, the merged lookup of a global index tags the update of the record without a position, as no row of the
   * base file holds it, whether or not the lookup reads the values of the format meta columns, and the new version it
   * moves to the other partition gets no such values. A record of the base file updated in place is tagged with the
   * position of its row, and carries the values the lookup read at it, which the write then does not read again.
   */
  @ParameterizedTest
  @MethodSource("recordOnlyInLogFileCases")
  void testMergedLookupTagsRecordOnlyInLogFileWithoutPosition(boolean updatePartitionPath, boolean moveToOtherPartition) throws Exception {
    initTable(HoodieTableType.MERGE_ON_READ);
    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 3, PARTITION);
    String insertTime = write(getHoodieWriteClient(buildConfig()), inserts, false);
    FileSlice insertedFileSlice = getOnlyLatestFileSlice(PARTITION);
    // A new record tagged with the file group is appended to its log file
    HoodieRecord logOnly = dataGen.generateInsertsForPartition("002", 1, PARTITION).get(0);
    HoodieIndexUtils.tagRecord(logOnly, new HoodieRecordLocation(insertedFileSlice.getBaseInstantTime(), insertedFileSlice.getFileId()));
    HoodieJavaWriteClient appendClient = getHoodieWriteClient(buildConfig());
    String appendTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(appendClient, appendTime);
    // The merge-on-read prepped executor expects the caller to move the instant to inflight
    appendClient.transitionInflight(appendTime);
    List<WriteStatus> statuses = appendClient.upsertPreppedRecords(Collections.singletonList(logOnly), appendTime);
    assertNoWriteErrors(statuses);
    assertTrue(appendClient.commit(appendTime, statuses));
    FileSlice fileSlice = getOnlyLatestFileSlice(PARTITION);
    assertTrue(fileSlice.getLogFiles().findAny().isPresent(), "The record is expected in a log file");
    List<String> keysInFileOrder = readKeysInFileOrder(fileSlice.getBaseFile().get());
    assertEquals(3, keysInFileOrder.size());
    assertFalse(keysInFileOrder.contains(logOnly.getRecordKey()));

    HoodieWriteConfig config = buildGlobalSimpleIndexConfig(true, 0L, updatePartitionPath);
    metaClient.reloadActiveTimeline();
    HoodieTable table = HoodieJavaTable.create(config, context, metaClient);
    HoodieReaderContext readerContext = context.getReaderContextFactoryForWrite(
        metaClient, config.getRecordMerger().getRecordType(), config.getProps()).getContext();
    readerContext.initRecordMergerForIngestion(config.getProps());
    // The global simple index reads the keys of base files, so the record is located here as the record index would
    HoodieRecord updatedInPlace = inserts.get(1);
    long timestamp = System.currentTimeMillis() + 1000;
    List<HoodieRecord> updates = new ArrayList<>(dataGen.generateUpdatesWithTimestamp("003", Collections.singletonList(updatedInPlace), timestamp));
    updates.addAll(moveToOtherPartition
        ? dataGen.generateUpdatesForDifferentPartition("003", Collections.singletonList(logOnly), timestamp, OTHER_PARTITION)
        : dataGen.generateUpdatesWithTimestamp("003", Collections.singletonList(logOnly), timestamp));
    HoodieRecordGlobalLocation location = new HoodieRecordGlobalLocation(PARTITION, fileSlice.getBaseInstantTime(), fileSlice.getFileId());
    List<Pair<HoodieRecord, Option<HoodieRecordGlobalLocation>>> updatesAndLocations = updates.stream()
        .map(update -> Pair.of(update, Option.of(location))).collect(Collectors.toList());
    List<HoodieRecord> tagged = HoodieIndexUtils.mergeForPartitionUpdatesAndDeletionsIfNeeded(
        (HoodieData) HoodieListData.eager(updatesAndLocations), updatePartitionPath, config, table, readerContext,
        HoodieSchema.parse(config.getWriteSchema())).collectAsList();

    List<HoodieRecord> taggedLogOnly = tagged.stream()
        .filter(record -> record.getRecordKey().equals(logOnly.getRecordKey())).collect(Collectors.toList());
    assertEquals(moveToOtherPartition ? 2 : 1, taggedLogOnly.size());
    for (HoodieRecord record : taggedLogOnly) {
      if (record.isCurrentLocationKnown()) {
        assertEquals(PARTITION, record.getPartitionPath());
        assertEquals(fileSlice.getFileId(), record.getCurrentLocation().getFileId());
        assertFalse(HoodieRecordLocation.isPositionValid(record.getCurrentLocation().getPosition()),
            () -> "The record no row of the base file holds is tagged with " + record.getCurrentLocation());
      } else {
        assertEquals(OTHER_PARTITION, record.getPartitionPath());
      }
      assertNull(record.getReplacedFormatMetaColumnValues());
    }
    assertEquals(moveToOtherPartition ? 1 : 0, taggedLogOnly.stream().filter(record -> !record.isCurrentLocationKnown()).count());
    List<HoodieRecord> taggedInPlace = tagged.stream()
        .filter(record -> record.getRecordKey().equals(updatedInPlace.getRecordKey())).collect(Collectors.toList());
    assertEquals(1, taggedInPlace.size());
    assertEquals(fileSlice.getFileId(), taggedInPlace.get(0).getCurrentLocation().getFileId());
    assertEquals(keysInFileOrder.indexOf(updatedInPlace.getRecordKey()), taggedInPlace.get(0).getCurrentLocation().getPosition());
    assertArrayEquals(updatePartitionPath ? new Object[] {Long.parseLong(insertTime), Long.parseLong(insertTime)} : null,
        taggedInPlace.get(0).getReplacedFormatMetaColumnValues());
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

  /**
   * The reader of the values of the format meta columns of a base file fails for a position where the file holds
   * another record key, and gives no values for a position out of the records of the file.
   */
  @Test
  void testBaseFileValuesCheckRecordKeyAtPosition() throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE);
    HoodieWriteConfig config = buildConfig();
    String insertTime = write(getHoodieWriteClient(config), dataGen.generateInsertsForPartition("001", 3, PARTITION), false);
    HoodieBaseFile baseFile = getOnlyLatestFileSlice(PARTITION).getBaseFile().get();
    List<String> keys = readKeysInFileOrder(baseFile);
    metaClient.reloadActiveTimeline();
    HoodieTable table = HoodieJavaTable.create(config, context, metaClient);
    try (ReplacedFormatMetaColumns.BaseFileValues values = new ReplacedFormatMetaColumns.BaseFileValues(table, baseFile)) {
      assertArrayEquals(new Object[] {Long.parseLong(insertTime), Long.parseLong(insertTime)}, values.valuesAt(0, keys.get(0)));
      HoodieUpsertException e = assertThrows(HoodieUpsertException.class, () -> values.valuesAt(1, keys.get(0)));
      assertTrue(e.getMessage().contains("is not at position 1"), e.getMessage());
      assertNull(values.valuesAt(3, keys.get(2)));
    }
  }

  /**
   * On copy-on-write, a partial update merges the incoming record (in the write schema without format meta columns)
   * with the base record and emits the merged record in the write schema. The file group reader's
   * {@code setValuesOnWriteIfChanged} finds no format meta columns in that schema, so the merge handle appends them
   * and populates both non-null columns through {@code FormatMetaColumnHandler#setNonNullValuesOnWrite}: the
   * partially updated row keeps its first instant time and gets the write instant time, whether the replaced row
   * derives its values from its base file or stores them.
   */
  @ParameterizedTest
  @EnumSource(PartialUpdateMode.class)
  void testPartialUpdateThroughMergeHandleSetsFormatMetaColumns(PartialUpdateMode partialUpdateMode) throws Exception {
    initTable(HoodieTableType.COPY_ON_WRITE);
    String unavailableMarker = "__unavailable__";
    Properties partialProps = new Properties();
    partialProps.setProperty(HoodieTableConfig.PARTIAL_UPDATE_MODE.key(), partialUpdateMode.name());
    if (partialUpdateMode == PartialUpdateMode.FILL_UNAVAILABLE) {
      partialProps.setProperty(RECORD_MERGE_PROPERTY_PREFIX + PARTIAL_UPDATE_UNAVAILABLE_VALUE, unavailableMarker);
    }
    HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), partialProps);
    metaClient = HoodieTestUtils.createMetaClient(storageConf, basePath);
    assertEquals(Option.of(partialUpdateMode), metaClient.getTableConfig().getPartialUpdateMode());

    String schema = TRIP_EXAMPLE_SCHEMA_EVOLVED_1;
    HoodieWriteConfig.Builder configBuilder = getConfigBuilder(schema, HoodieIndex.IndexType.SIMPLE)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder()
            .compactionSmallFileSize(1024 * 1024).withInlineCompaction(false).build());
    if (partialUpdateMode == PartialUpdateMode.FILL_UNAVAILABLE) {
      configBuilder.withProps(Collections.singletonMap(RECORD_MERGE_PROPERTY_PREFIX + PARTIAL_UPDATE_UNAVAILABLE_VALUE, unavailableMarker));
    }
    HoodieJavaWriteClient client = getHoodieWriteClient(configBuilder.build());

    // Round 1: initial insert into one base file (no stored format meta columns)
    List<HoodieRecord> inserts = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      inserts.add(generateEvolvedRecord(new HoodieKey("key-" + i, PARTITION), "001"));
    }
    String insertTime = write(client, inserts, false);
    HoodieBaseFile baseFile1 = getOnlyLatestFileSlice(PARTITION).getBaseFile().get();
    String preservedColumn = partialUpdateMode == PartialUpdateMode.IGNORE_DEFAULTS ? "extra_column1" : "driver";
    Map<String, String> preserved1 = readStringColumn(baseFile1, preservedColumn);

    // Partial update of inserts.get(1) plus a new insert into the same small base file
    HoodieRecord updated = inserts.get(1);
    HoodieRecord partialUpdate1 = generatePartialUpdate(updated.getKey(), "002", partialUpdateMode, unavailableMarker);
    HoodieRecord newInsert = generateEvolvedRecord(new HoodieKey("key-new", PARTITION), "002");
    String updateTime1 = write(client, Arrays.asList(partialUpdate1, newInsert), true);
    HoodieBaseFile baseFile2 = getOnlyLatestFileSlice(PARTITION).getBaseFile().get();
    assertEquals(baseFile1.getFileId(), baseFile2.getFileId());

    Map<String, String> preserved2 = readStringColumn(baseFile2, preservedColumn);
    Map<String, String> riders2 = readStringColumn(baseFile2, "rider");
    assertEquals(preserved1.get(updated.getRecordKey()), preserved2.get(updated.getRecordKey()));
    assertEquals("rider-002", riders2.get(updated.getRecordKey()));

    Map<String, Long> expectedInstant2 = expectedValues(inserts, insertTime);
    Map<String, Long> expectedFirst2 = new HashMap<>(expectedInstant2);
    expectedInstant2.put(updated.getRecordKey(), Long.parseLong(updateTime1));
    expectedInstant2.put(newInsert.getRecordKey(), Long.parseLong(updateTime1));
    expectedFirst2.put(newInsert.getRecordKey(), Long.parseLong(updateTime1));
    assertEquals(expectedInstant2, readColumn(baseFile2, INSTANT_TIME_COLUMN));
    assertEquals(expectedFirst2, readColumn(baseFile2, FIRST_INSTANT_TIME_COLUMN));

    // Round 2: base file now stores both format meta columns; partial-update both updated and newly inserted rows
    String updateTime2 = write(client, Arrays.asList(
        generatePartialUpdate(updated.getKey(), "003", partialUpdateMode, unavailableMarker),
        generatePartialUpdate(newInsert.getKey(), "003", partialUpdateMode, unavailableMarker)), true);
    HoodieBaseFile baseFile3 = getOnlyLatestFileSlice(PARTITION).getBaseFile().get();
    assertEquals(baseFile1.getFileId(), baseFile3.getFileId());

    Map<String, String> preserved3 = readStringColumn(baseFile3, preservedColumn);
    Map<String, String> riders3 = readStringColumn(baseFile3, "rider");
    assertEquals(preserved1.get(updated.getRecordKey()), preserved3.get(updated.getRecordKey()));
    assertEquals("rider-003", riders3.get(updated.getRecordKey()));
    assertEquals(preserved2.get(newInsert.getRecordKey()), preserved3.get(newInsert.getRecordKey()));
    assertEquals("rider-003", riders3.get(newInsert.getRecordKey()));

    Map<String, Long> expectedInstant3 = new HashMap<>(expectedInstant2);
    expectedInstant3.put(updated.getRecordKey(), Long.parseLong(updateTime2));
    expectedInstant3.put(newInsert.getRecordKey(), Long.parseLong(updateTime2));
    assertEquals(expectedInstant3, readColumn(baseFile3, INSTANT_TIME_COLUMN));
    assertEquals(expectedFirst2, readColumn(baseFile3, FIRST_INSTANT_TIME_COLUMN));
  }

  private HoodieRecord generateEvolvedRecord(HoodieKey key, String instantTime) throws IOException {
    IndexedRecord record = dataGen.generateRandomValueAsPerSchema(
        TRIP_EXAMPLE_SCHEMA_EVOLVED_1, key, instantTime, false, false, System.currentTimeMillis());
    return new HoodieAvroIndexedRecord(key, record);
  }

  private HoodieRecord generatePartialUpdate(HoodieKey key, String instantTime,
                                             PartialUpdateMode partialUpdateMode, String unavailableMarker) throws IOException {
    GenericRecord record = (GenericRecord) dataGen.generateRandomValueAsPerSchema(
        TRIP_EXAMPLE_SCHEMA_EVOLVED_1, key, instantTime, false, false, System.currentTimeMillis());
    if (partialUpdateMode == PartialUpdateMode.IGNORE_DEFAULTS) {
      record.put("extra_column1", null);
    } else {
      record.put("driver", unavailableMarker);
    }
    return new HoodieAvroIndexedRecord(key, record);
  }

  private Map<String, String> readStringColumn(HoodieBaseFile baseFile, String column) throws IOException {
    Map<String, String> values = new HashMap<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
        .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        boolean present = row.getType().containsField(column) && row.getFieldRepetitionCount(column) > 0;
        values.put(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0), present ? row.getString(column, 0) : null);
      }
    }
    return values;
  }

  private HoodieWriteConfig buildGlobalSimpleIndexConfig(boolean updatesAsDeletesAndInserts, long smallFileSize) {
    return buildGlobalSimpleIndexConfig(updatesAsDeletesAndInserts, smallFileSize, true);
  }

  private HoodieWriteConfig buildGlobalSimpleIndexConfig(boolean updatesAsDeletesAndInserts, long smallFileSize, boolean updatePartitionPath) {
    Properties props = new Properties();
    props.setProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "_row_key");
    props.setProperty(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key(), "partition_path");
    return getConfigBuilder(TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.GLOBAL_SIMPLE)
        .withProperties(props)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withIndexConfig(HoodieIndexConfig.newBuilder().withIndexType(HoodieIndex.IndexType.GLOBAL_SIMPLE)
            .withGlobalSimpleIndexUpdatePartitionPath(updatePartitionPath).build())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().compactionSmallFileSize(smallFileSize).withInlineCompaction(false).build())
        .withWriteUpdatesAsDeletesAndInserts(updatesAsDeletesAndInserts)
        .build();
  }

  private FileSlice getOnlyLatestFileSlice(String partition) throws IOException {
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      List<FileSlice> fileSlices = fsView.getLatestFileSlices(partition).collect(Collectors.toList());
      assertEquals(1, fileSlices.size());
      return fileSlices.get(0);
    }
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

  /**
   * Returns the first instant time and the instant time of the live copy of each record of the latest base files of
   * both partitions, which is the copy with the latest commit time when a merge-on-read table keeps older copies that
   * log files delete. A base file that stores no value for a record gives the instant time of the file, as the table
   * format resolves it.
   */
  private Map<String, Pair<Long, Long>> readLiveFirstAndInstantTimes() throws IOException {
    Map<String, Pair<String, Pair<Long, Long>>> liveCopies = new HashMap<>();
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      for (String partition : Arrays.asList(PARTITION, OTHER_PARTITION)) {
        for (FileSlice fileSlice : fsView.getLatestFileSlices(partition).collect(Collectors.toList())) {
          HoodieBaseFile baseFile = fileSlice.getBaseFile().get();
          Map<String, Long> firstInstantTimes = readColumn(baseFile, FIRST_INSTANT_TIME_COLUMN);
          Map<String, Long> instantTimes = readColumn(baseFile, INSTANT_TIME_COLUMN);
          Map<String, String> commitTimes = readCommitTimes(baseFile);
          Long baseFileInstantTime = Long.parseLong(baseFile.getCommitTime());
          commitTimes.forEach((key, commitTime) -> liveCopies.merge(key,
              Pair.of(commitTime, Pair.of(orElse(firstInstantTimes.get(key), baseFileInstantTime), orElse(instantTimes.get(key), baseFileInstantTime))),
              (copy1, copy2) -> copy1.getLeft().compareTo(copy2.getLeft()) >= 0 ? copy1 : copy2));
        }
      }
    }
    return liveCopies.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().getRight()));
  }

  private static Long orElse(Long value, Long defaultValue) {
    return value != null ? value : defaultValue;
  }

  private Map<String, String> readCommitTimes(HoodieBaseFile baseFile) throws IOException {
    Map<String, String> commitTimes = new HashMap<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
        .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        commitTimes.put(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0), row.getString(HoodieRecord.COMMIT_TIME_METADATA_FIELD, 0));
      }
    }
    return commitTimes;
  }

  private void initTable(HoodieTableType tableType) throws IOException {
    storageConf.set(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "false");
    storageConf.set(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    storageConf.set(HoodieMetadataConfig.ENABLE.key(), "false");
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    metaClient = TestTableFormat.setTableFormatConfigs(HoodieTestUtils.getMetaClientBuilder(tableType, properties, null)
        .initTable(storageConf.newInstance(), basePath), Collections.singletonMap(TestTableFormat.INSTANT_TIME_COLUMN_ENABLED, "true"));
    assertEquals(2, metaClient.getTableFormat().getFormatMetaColumns().size());
  }

  private HoodieWriteConfig buildConfig() {
    return getConfigBuilder(TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.SIMPLE)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder()
            .compactionSmallFileSize(0).withInlineCompaction(false).withMaxNumDeltaCommitsBeforeCompaction(1).build())
        .withClusteringConfig(HoodieClusteringConfig.newBuilder()
            .withClusteringPlanStrategyClass(JavaSizeBasedClusteringPlanStrategy.class.getName())
            .withClusteringExecutionStrategyClass(JavaSortAndSizeExecutionStrategy.class.getName()).build())
        .build();
  }

  private String write(HoodieJavaWriteClient client, List<HoodieRecord> records, boolean upsert) {
    String instantTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, instantTime);
    List<WriteStatus> statuses = upsert ? client.upsert(records, instantTime) : client.insert(records, instantTime);
    assertNoWriteErrors(statuses);
    assertTrue(client.commit(instantTime, statuses));
    return instantTime;
  }

  private String compact(HoodieJavaWriteClient client) {
    Option<String> compactionTime = client.scheduleCompaction(Option.empty());
    assertTrue(compactionTime.isPresent());
    HoodieWriteMetadata writeMetadata = client.compact(compactionTime.get());
    client.commitCompaction(compactionTime.get(), writeMetadata, Option.empty());
    return compactionTime.get();
  }

  private static Map<String, Long> expectedValues(List<HoodieRecord> records, String instantTime) {
    Map<String, Long> values = new HashMap<>();
    records.forEach(record -> values.put(record.getRecordKey(), Long.parseLong(instantTime)));
    return values;
  }

  private static List<String> keys(List<HoodieRecord> records) {
    return records.stream().map(HoodieRecord::getRecordKey).collect(Collectors.toList());
  }

  private List<FileSlice> getLatestFileSlices() throws IOException {
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      return fsView.getLatestFileSlices(PARTITION).collect(Collectors.toList());
    }
  }

  private HoodieBaseFile getLatestBaseFile(String fileId) throws IOException {
    return getLatestFileSlices().stream().filter(fileSlice -> fileSlice.getFileId().equals(fileId))
        .findFirst().get().getBaseFile().get();
  }

  private Map<String, String> getFileIdsByRecordKey() throws IOException {
    Map<String, String> fileIds = new HashMap<>();
    for (FileSlice fileSlice : getLatestFileSlices()) {
      readColumn(fileSlice.getBaseFile().get(), INSTANT_TIME_COLUMN).keySet().forEach(key -> fileIds.put(key, fileSlice.getFileId()));
    }
    assertEquals(2, fileIds.values().stream().distinct().count());
    return fileIds;
  }

  /**
   * Returns the value of the column the base file stores for each of its records by record key, null for a record
   * that stores none.
   */
  private Map<String, Long> readColumn(HoodieBaseFile baseFile, String column) throws IOException {
    Map<String, Long> values = new HashMap<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
        .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        boolean stored = row.getType().containsField(column) && row.getFieldRepetitionCount(column) > 0;
        values.put(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0), stored ? row.getLong(column, 0) : null);
      }
    }
    return values;
  }
}
