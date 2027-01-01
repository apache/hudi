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

import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteClientTestUtils;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.index.HoodieIndexUtils;
import org.apache.hudi.table.HoodieJavaTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.tableformat.TestTableFormat;
import org.apache.hudi.testutils.HoodieJavaClientTestHarness;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA;
import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link ReplacedFormatMetaColumns#set} on a table of {@link TestTableFormat} with its instant time columns.
 */
public class TestReplacedFormatMetaColumns extends HoodieJavaClientTestHarness {

  private static final String PARTITION = HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH;

  @Override
  protected void initMetaClient() {
    // The test creates its table
  }

  @AfterAll
  public static void tearDownAll() throws IOException {
    TestTableFormat.tearDown();
    FileSystem.closeAll();
  }

  /**
   * A located record that carries the values of the format meta columns, as the merged lookup of a global index reads
   * them, keeps them, and the values of a located record without them are read at its position. A record the write
   * keeps as it is gets none.
   */
  @Test
  void testSetKeepsTheValuesARecordCarries() throws Exception {
    storageConf.set(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "false");
    storageConf.set(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    storageConf.set(HoodieMetadataConfig.ENABLE.key(), "false");
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    metaClient = TestTableFormat.setTableFormatConfigs(HoodieTestUtils.getMetaClientBuilder(HoodieTableType.MERGE_ON_READ, properties, null)
        .initTable(storageConf.newInstance(), basePath), Collections.singletonMap(TestTableFormat.INSTANT_TIME_COLUMN_ENABLED, "true"));
    HoodieWriteConfig config = getConfigBuilder(TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.SIMPLE)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().compactionSmallFileSize(0).withInlineCompaction(false).build())
        .build();
    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 3, PARTITION);
    HoodieJavaWriteClient client = getHoodieWriteClient(config);
    String insertTime = WriteClientTestUtils.createNewInstantTime();
    WriteClientTestUtils.startCommitWithTime(client, insertTime);
    List<WriteStatus> statuses = client.insert(inserts, insertTime);
    assertNoWriteErrors(statuses);
    assertTrue(client.commit(insertTime, statuses));

    metaClient.reloadActiveTimeline();
    HoodieTable table = HoodieJavaTable.create(config, context, metaClient);
    FileSlice fileSlice;
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.getActiveTimeline())) {
      fileSlice = fsView.getLatestFileSlices(PARTITION).collect(Collectors.toList()).get(0);
    }
    // The positions of the records in the base file, as the index reads them
    List<String> keysInFileOrder = new ArrayList<>();
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(fileSlice.getBaseFile().get().getPath()))
        .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
      Group row;
      while ((row = reader.read()) != null) {
        keysInFileOrder.add(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0));
      }
    }
    List<HoodieRecord> updates = dataGen.generateUpdatesWithTimestamp("002", inserts, System.currentTimeMillis() + 1000);
    updates.forEach(update -> HoodieIndexUtils.tagRecord(update,
        new HoodieRecordLocation(fileSlice.getBaseInstantTime(), fileSlice.getFileId(), keysInFileOrder.indexOf(update.getRecordKey()))));
    HoodieRecord carriesValues = updates.get(0);
    Object[] carriedValues = new Object[] {1L, 2L};
    carriesValues.unseal();
    carriesValues.setReplacedFormatMetaColumnValues(carriedValues);
    carriesValues.seal();
    HoodieRecord readsValues = updates.get(1);
    HoodieRecord keptAsIs = updates.get(2);

    List<Pair<HoodieRecord, Boolean>> result = (List) ReplacedFormatMetaColumns.set(
        (HoodieListData) HoodieListData.eager(Arrays.asList(Pair.of(carriesValues, true), Pair.of(readsValues, true), Pair.of(keptAsIs, false))), table)
        .collectAsList();
    assertEquals(3, result.size());
    assertEquals(Arrays.asList(carriesValues, readsValues, keptAsIs).stream().map(HoodieRecord::getRecordKey).collect(Collectors.toSet()),
        result.stream().map(recordAndNewVersion -> recordAndNewVersion.getLeft().getRecordKey()).collect(Collectors.toSet()));
    assertSame(carriedValues, carriesValues.getReplacedFormatMetaColumnValues());
    assertArrayEquals(new Object[] {Long.parseLong(insertTime), Long.parseLong(insertTime)}, readsValues.getReplacedFormatMetaColumnValues());
    assertNull(keptAsIs.getReplacedFormatMetaColumnValues());
  }
}
