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

package org.apache.hudi.utilities.functional;

import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.testutils.HoodieSparkClientTestBase;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDataSideReader;
import org.apache.hudi.utilities.util.recordindex.RecordIndexLayout;
import org.apache.hudi.utilities.util.recordindex.RecordIndexRliSideReader;
import org.apache.hudi.utilities.util.recordindex.RecordIndexRow;
import org.apache.hudi.utilities.util.recordindex.RecordIndexValidInstants;

import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.common.model.HoodieRecord.FILENAME_METADATA_FIELD;
import static org.apache.hudi.common.model.HoodieRecord.PARTITION_PATH_METADATA_FIELD;
import static org.apache.hudi.common.model.HoodieRecord.RECORD_KEY_METADATA_FIELD;
import static org.apache.hudi.metadata.MetadataPartitionType.RECORD_INDEX;
import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reads real local tables with the record index side readers, called in-process on the driver.
 */
class TestRecordIndexSideReaders extends HoodieSparkClientTestBase {

  private static final RecordIndexLayout GLOBAL = RecordIndexLayout.of(Collections.emptyList());

  @Test
  void dataSideCowEmitsEveryKeyOnce() throws Exception {
    HoodieWriteConfig cfg = getConfigBuilder().build();
    Map<String, String> keyToPartition = new HashMap<>();
    List<HoodieRecord> records = insert(cfg, 200, keyToPartition);
    upsert(cfg, dataGen.generateUpdates("002", records.subList(0, 50)));

    List<RecordIndexRow> rows = readDataSide(GLOBAL);
    assertEachKeyOnce(rows, keyToPartition);
    rows.forEach(r -> assertEquals("", r.getKeyScopePartition()));
    assertEquals(snapshotLocations(), locations(rows));
  }

  @Test
  void dataSideCarriesPartitionForPartitionedLayout() throws Exception {
    HoodieWriteConfig cfg = getConfigBuilder().build();
    Map<String, String> keyToPartition = new HashMap<>();
    insert(cfg, 100, keyToPartition);
    RecordIndexLayout partitioned = RecordIndexLayout.of(Collections.singletonList(new FileSlice(RECORD_INDEX.getPartitionPath(), "001",
        HoodieTableMetadataUtil.getFileIDForFileGroup(RECORD_INDEX, 0, RECORD_INDEX.getPartitionPath(), Option.of("p")))));

    List<RecordIndexRow> rows = readDataSide(partitioned);
    assertEachKeyOnce(rows, keyToPartition);
    rows.forEach(r -> assertEquals(r.getPartition(), r.getKeyScopePartition()));
  }

  @Test
  void dataSideMorAppliesLogDeletes() throws Exception {
    HoodieWriteConfig cfg = getConfigBuilder().build();
    initMetaClient(HoodieTableType.MERGE_ON_READ, cfg.getProps());
    Map<String, String> keyToPartition = new HashMap<>();
    List<HoodieRecord> records = insert(cfg, 100, keyToPartition);
    List<HoodieRecord> deleted = records.subList(0, 10);
    delete(cfg, deleted);
    deleted.forEach(r -> keyToPartition.remove(r.getRecordKey()));
    upsert(cfg, dataGen.generateUpdates("003", records.subList(10, 30)));

    List<Pair<String, FileSlice>> slices = latestSlices();
    assertTrue(slices.stream().anyMatch(s -> s.getRight().getBaseFile().isPresent() && s.getRight().hasLogFiles()),
        "the deletes must sit in log files over base files");
    List<RecordIndexRow> rows = readDataSide(GLOBAL);
    assertEquals(90, rows.size());
    assertEachKeyOnce(rows, keyToPartition);
  }

  @Test
  void dataSideLogOnlySlice() throws Exception {
    HoodieWriteConfig cfg = getConfigBuilder(HoodieIndex.IndexType.INMEMORY)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build()).build();
    initMetaClient(HoodieTableType.MERGE_ON_READ, cfg.getProps());
    Map<String, String> keyToPartition = new HashMap<>();
    List<HoodieRecord> records = insert(cfg, 50, keyToPartition);
    upsert(cfg, dataGen.generateUpdates("002", records.subList(0, 10)));

    List<Pair<String, FileSlice>> slices = latestSlices();
    assertFalse(slices.isEmpty());
    slices.forEach(s -> assertFalse(s.getRight().getBaseFile().isPresent(), "inserts must go to log files: " + s.getRight()));
    List<RecordIndexRow> rows = readDataSide(GLOBAL);
    assertEquals(50, rows.size());
    assertEachKeyOnce(rows, keyToPartition);
  }

  @Test
  void dataSideEmptyPartitionEmitsNothing() throws Exception {
    HoodieWriteConfig cfg = getConfigBuilder().build();
    initMetaClient(HoodieTableType.MERGE_ON_READ, cfg.getProps());
    Map<String, String> keyToPartition = new HashMap<>();
    List<HoodieRecord> records = insert(cfg, 60, keyToPartition);
    String emptied = records.get(0).getPartitionPath();
    delete(cfg, records.stream().filter(r -> r.getPartitionPath().equals(emptied)).collect(Collectors.toList()));

    List<FileSlice> emptiedSlices = latestSlices().stream().filter(s -> s.getLeft().equals(emptied))
        .map(Pair::getRight).collect(Collectors.toList());
    assertFalse(emptiedSlices.isEmpty());
    for (FileSlice slice : emptiedSlices) {
      assertTrue(readDataSlice(slice, emptied, GLOBAL).isEmpty());
    }
    assertTrue(readDataSlice(new FileSlice(emptied, "001", "no-files-0"), emptied, GLOBAL).isEmpty());
  }

  @Test
  void rliSideGlobalMatchesTable() throws Exception {
    insert(getConfigBuilder().withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build()).build(), 100, new HashMap<>());
    HoodieWriteConfig cfg = getConfigBuilder().withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(true)
        .withEnableGlobalRecordLevelIndex(true).withRecordIndexFileGroupCount(3, 3).build()).build();
    List<HoodieRecord> records = insert(cfg, 100, new HashMap<>());
    upsert(cfg, dataGen.generateUpdates("003", records.subList(0, 20)));
    delete(cfg, records.subList(20, 30));

    HoodieTableMetaClient mdtClient = metadataMetaClient();
    List<FileSlice> slices = rliSlices(mdtClient);
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    assertFalse(layout.isPartitioned());
    assertTrue(slices.stream().anyMatch(FileSlice::hasLogFiles), "the later writes must sit in RLI log blocks");

    List<RecordIndexRow> rows = readRliSide(mdtClient, slices, layout, validInstants(mdtClient));
    rows.forEach(r -> {
      assertEquals("", r.getKeyScopePartition());
      assertFalse(r.isMisplaced(), r.toString());
    });
    assertEquals(rows.size(), rows.stream().map(RecordIndexRow::getRecordKey).distinct().count());
    assertEquals(snapshotLocations(), locations(rows));
  }

  @Test
  void rliSidePartitionedCarriesPartition() throws Exception {
    insert(getConfigBuilder().withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build()).build(), 150, new HashMap<>());
    Properties props = new Properties();
    props.setProperty(HoodieMetadataConfig.RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "3");
    HoodieWriteConfig cfg = getConfigBuilder().withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(true)
        .withEnableRecordLevelIndex(true).withProperties(props).build()).build();
    insert(cfg, 100, new HashMap<>());

    HoodieTableMetaClient mdtClient = metadataMetaClient();
    List<FileSlice> slices = rliSlices(mdtClient);
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    assertTrue(layout.isPartitioned());

    List<RecordIndexRow> rows = readRliSide(mdtClient, slices, layout, validInstants(mdtClient));
    assertEquals(250, rows.size());
    rows.forEach(r -> {
      assertEquals(r.getPartition(), r.getKeyScopePartition());
      assertFalse(r.isMisplaced(), r.toString());
    });
    assertEquals(snapshotLocations(), locations(rows));
  }

  @Test
  void rliSideExcludesBlocksOutsideValidSet() throws Exception {
    Map<String, String> before = new HashMap<>();
    insert(getConfigBuilder().withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build()).build(), 80, before);
    HoodieWriteConfig cfg = getConfigBuilder().withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(true)
        .withEnableGlobalRecordLevelIndex(true).withRecordIndexFileGroupCount(2, 2).build()).build();
    Map<String, String> later = new HashMap<>();
    insert(cfg, 40, later);
    String laterInstant = metaClient.reloadActiveTimeline().filterCompletedInstants().lastInstant().get().requestedTime();

    HoodieTableMetaClient mdtClient = metadataMetaClient();
    List<FileSlice> slices = rliSlices(mdtClient);
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    Set<String> valid = validInstants(mdtClient);
    assertTrue(valid.contains(laterInstant));

    Set<String> allKeys = new HashSet<>(before.keySet());
    allKeys.addAll(later.keySet());
    assertEquals(allKeys, keys(readRliSide(mdtClient, slices, layout, valid)));

    Set<String> withoutLater = new HashSet<>(valid);
    withoutLater.remove(laterInstant);
    assertEquals(before.keySet(), keys(readRliSide(mdtClient, slices, layout, withoutLater)));
  }

  private List<HoodieRecord> insert(HoodieWriteConfig cfg, int n, Map<String, String> keyToPartition) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<HoodieRecord> records = dataGen.generateInserts(instant, n);
      records.forEach(r -> keyToPartition.put(r.getRecordKey(), r.getPartitionPath()));
      List<WriteStatus> statuses = client.insert(jsc.parallelize(records, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
      return records;
    }
  }

  private void upsert(HoodieWriteConfig cfg, List<HoodieRecord> records) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<WriteStatus> statuses = client.upsert(jsc.parallelize(records, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
    }
  }

  private void delete(HoodieWriteConfig cfg, List<HoodieRecord> records) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<HoodieKey> keys = records.stream().map(HoodieRecord::getKey).collect(Collectors.toList());
      List<WriteStatus> statuses = client.delete(jsc.parallelize(keys, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
    }
  }

  private String latestCompleted() {
    return metaClient.reloadActiveTimeline().filterCompletedInstants().lastInstant().map(HoodieInstant::requestedTime).get();
  }

  private List<Pair<String, FileSlice>> latestSlices() {
    metaClient.reloadActiveTimeline();
    String latest = latestCompleted();
    List<Pair<String, FileSlice>> slices = new ArrayList<>();
    try (HoodieTableFileSystemView view = HoodieTableFileSystemView.fileListingBasedFileSystemView(
        context, metaClient, metaClient.getActiveTimeline().filterCompletedAndCompactionInstants())) {
      for (String partition : dataGen.getPartitionPaths()) {
        view.getLatestMergedFileSlicesBeforeOrOn(partition, latest).forEach(s -> slices.add(Pair.of(partition, s)));
      }
    }
    return slices;
  }

  private List<RecordIndexRow> readDataSide(RecordIndexLayout layout) throws Exception {
    List<RecordIndexRow> rows = new ArrayList<>();
    for (Pair<String, FileSlice> slice : latestSlices()) {
      rows.addAll(readDataSlice(slice.getRight(), slice.getLeft(), layout));
    }
    return rows;
  }

  private List<RecordIndexRow> readDataSlice(FileSlice slice, String partition, RecordIndexLayout layout) throws Exception {
    HoodieSchema tableSchema = new TableSchemaResolver(metaClient).getTableSchema();
    try (ClosableIterator<RecordIndexRow> it = RecordIndexDataSideReader.read(slice, partition, metaClient,
        context.getReaderContextFactory(metaClient), tableSchema, latestCompleted(), layout, new Properties())) {
      return drain(it);
    }
  }

  private HoodieTableMetaClient metadataMetaClient() {
    metaClient.reloadActiveTimeline();
    return HoodieTableMetaClient.builder()
        .setConf(metaClient.getStorageConf().newInstance())
        .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath()))
        .build();
  }

  private static List<FileSlice> rliSlices(HoodieTableMetaClient mdtClient) {
    try (HoodieTableFileSystemView fsView = HoodieTableMetadataUtil.getFileSystemViewForMetadataTable(mdtClient)) {
      return HoodieTableMetadataUtil.getPartitionLatestFileSlices(mdtClient, Option.of(fsView), RECORD_INDEX.getPartitionPath());
    }
  }

  private Set<String> validInstants(HoodieTableMetaClient mdtClient) {
    return RecordIndexValidInstants.forPinnedDataTimeline(metaClient.reloadActiveTimeline(), metaClient, mdtClient);
  }

  private static List<RecordIndexRow> readRliSide(HoodieTableMetaClient mdtClient, List<FileSlice> slices, RecordIndexLayout layout,
                                                  Set<String> validInstants) {
    String latestMetadataInstant = mdtClient.reloadActiveTimeline().filterCompletedInstants().lastInstant()
        .map(HoodieInstant::requestedTime).get();
    List<RecordIndexRow> rows = new ArrayList<>();
    for (FileSlice slice : slices) {
      try (ClosableIterator<RecordIndexRow> it = RecordIndexRliSideReader.read(slice, mdtClient, validInstants,
          latestMetadataInstant, new TypedProperties(), layout)) {
        rows.addAll(drain(it));
      }
    }
    return rows;
  }

  private static List<RecordIndexRow> drain(ClosableIterator<RecordIndexRow> it) {
    List<RecordIndexRow> rows = new ArrayList<>();
    it.forEachRemaining(rows::add);
    return rows;
  }

  private static void assertEachKeyOnce(List<RecordIndexRow> rows, Map<String, String> keyToPartition) {
    Map<String, String> read = new HashMap<>();
    for (RecordIndexRow row : rows) {
      assertTrue(row.isData());
      assertEquals(null, read.put(row.getRecordKey(), row.getPartition()), "key read twice: " + row);
    }
    assertEquals(keyToPartition, read);
  }

  private static Set<String> keys(List<RecordIndexRow> rows) {
    return rows.stream().map(RecordIndexRow::getRecordKey).collect(Collectors.toSet());
  }

  private static Map<String, String> locations(List<RecordIndexRow> rows) {
    return rows.stream().collect(Collectors.toMap(RecordIndexRow::getRecordKey, RecordIndexRow::location));
  }

  // Where the table's snapshot read finds each key, as partition/fileId.
  private Map<String, String> snapshotLocations() {
    Map<String, String> locations = new HashMap<>();
    for (Row row : sparkSession.read().format("hudi").load(basePath)
        .select(RECORD_KEY_METADATA_FIELD, PARTITION_PATH_METADATA_FIELD, FILENAME_METADATA_FIELD).collectAsList()) {
      locations.put(row.getString(0), row.getString(1) + "/" + FSUtils.getFileId(row.getString(2)));
    }
    return locations;
  }
}
