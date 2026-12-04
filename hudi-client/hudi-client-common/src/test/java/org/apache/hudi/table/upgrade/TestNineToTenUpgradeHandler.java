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

package org.apache.hudi.table.upgrade;

import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.testutils.FileCreateUtils;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_FILES;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Version 9 tables predate {@code hoodie.meta.fields.mode}, so the upgrade records the value
 * derived from the deprecated {@code hoodie.populate.meta.fields} boolean. This makes an upgraded
 * table describe its meta-field layout the same way a freshly created version 10 table does,
 * instead of relying on the legacy fallback at every read.
 */
class TestNineToTenUpgradeHandler {

  private static SupportsUpgradeDowngrade helperFor(MetaFieldsMode resolvedMode) {
    HoodieTable table = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class, RETURNS_DEEP_STUBS);
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getMetaFieldsMode()).thenReturn(resolvedMode);
    when(metaClient.getTableConfig()).thenReturn(tableConfig);
    when(table.getMetaClient()).thenReturn(metaClient);

    SupportsUpgradeDowngrade helper = mock(SupportsUpgradeDowngrade.class);
    when(helper.getTable(any(HoodieWriteConfig.class), any(HoodieEngineContext.class))).thenReturn(table);
    return helper;
  }

  @ParameterizedTest
  @CsvSource({"ALL", "NONE"})
  void upgradeRecordsTheModeDerivedFromTheLegacyBoolean(String modeName) {
    MetaFieldsMode expected = MetaFieldsMode.valueOf(modeName);
    UpgradeDowngrade.TableConfigChangeSet changeSet = new NineToTenUpgradeHandler().upgrade(
        mock(HoodieWriteConfig.class), mock(HoodieEngineContext.class), "001", helperFor(expected));

    assertEquals(Collections.singleton(HoodieTableConfig.POPULATE_META_FIELDS),
        changeSet.propertiesToDelete());
    assertEquals(1, changeSet.propertiesToUpdate().size());
    assertEquals(expected.name(),
        changeSet.propertiesToUpdate().get(HoodieTableConfig.META_FIELDS_MODE));
  }

  @ParameterizedTest
  @CsvSource({
      // partitioned, recorded, expected
      "true,  false, false",
      // a recorded value, kept by an earlier downgrade, stays
      "true,  true,  ",
      "false, false, ",
  })
  void upgradeRecordsThatTimestampPartitionPathsAreTruncated(boolean partitioned, boolean recorded, String expected) {
    // A writer below version 10 truncates a TIMESTAMP partition value to whole seconds, and the upgraded table has to
    // keep doing so: without a recorded value, initializing the table again would take a new table's default.
    HoodieTable table = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getMetaFieldsMode()).thenReturn(MetaFieldsMode.ALL);
    when(tableConfig.isTablePartitioned()).thenReturn(partitioned);
    when(tableConfig.contains(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS)).thenReturn(recorded);
    when(table.getMetaClient().getTableConfig()).thenReturn(tableConfig);
    SupportsUpgradeDowngrade helper = mock(SupportsUpgradeDowngrade.class);
    when(helper.getTable(any(HoodieWriteConfig.class), any(HoodieEngineContext.class))).thenReturn(table);

    UpgradeDowngrade.TableConfigChangeSet changeSet = new NineToTenUpgradeHandler().upgrade(
        mock(HoodieWriteConfig.class), mock(HoodieEngineContext.class), "001", helper);

    assertEquals(expected, changeSet.propertiesToUpdate().get(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS));
  }

  @ParameterizedTest
  @CsvSource({
      // indexed columns, dropped
      "'_hoodie_commit_time,_hoodie_record_key,id,l', false",
      "'_hoodie_record_key,id,d',                     true",
      "'id,s',                                        true",
  })
  void upgradeDropsColumnStatsAndPartitionStatsThatIndexAColumnWithUnreliableStats(String indexedColumns, boolean dropped,
                                                                                   @TempDir Path basePath) throws Exception {
    // Writers below version 10 can have stored wrong statistics for FLOAT, DOUBLE, string and binary columns, which
    // readers trust from version 10 on: such indexes are dropped for the next write to rebuild them
    HoodieTableMetaClient metaClient = tableWithColumnStatsAndPartitionStats(basePath, HoodieTableVersion.NINE, Arrays.asList(indexedColumns.split(",")));
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder().withPath(basePath.toString()).build();
    new NineToTenUpgradeHandler().upgrade(writeConfig, new HoodieLocalEngineContext(metaClient.getStorageConf()), "002", helperFor(metaClient));

    assertColumnStatsAndPartitionStats(!dropped, metaClient);
  }

  /**
   * Returns a table at the given version with a completed commit, the files, column stats and partition stats
   * partitions in its metadata table, and a column stats index definition with the given columns. Its schema has
   * an INT column id, a LONG column l, a DOUBLE column d and a STRING column s.
   */
  static HoodieTableMetaClient tableWithColumnStatsAndPartitionStats(Path basePath, HoodieTableVersion tableVersion,
                                                                    List<String> indexedColumns) throws IOException {
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("test_table")
        .setTableVersion(tableVersion)
        .setRecordKeyFields("id")
        .setTableCreateSchema("{\"type\":\"record\",\"name\":\"rec\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},"
            + "{\"name\":\"l\",\"type\":\"long\"},{\"name\":\"d\",\"type\":[\"null\",\"double\"],\"default\":null},"
            + "{\"name\":\"s\",\"type\":[\"null\",\"string\"],\"default\":null}]}")
        .initTable(HoodieTestUtils.getDefaultStorageConf(), basePath.toString());
    FileCreateUtils.createCommit(metaClient, "001");
    for (String partition : Arrays.asList(PARTITION_NAME_FILES, PARTITION_NAME_COLUMN_STATS, PARTITION_NAME_PARTITION_STATS)) {
      metaClient.getStorage().createDirectory(new StoragePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath()), partition));
      metaClient.getTableConfig().setMetadataPartitionState(metaClient, partition, true);
    }
    metaClient.buildIndexDefinition(HoodieIndexDefinition.newBuilder()
        .withIndexName(PARTITION_NAME_COLUMN_STATS)
        .withIndexType(PARTITION_NAME_COLUMN_STATS)
        .withIndexFunction(PARTITION_NAME_COLUMN_STATS)
        .withSourceFields(indexedColumns)
        .withVersion(HoodieIndexVersion.V2)
        .withIndexOptions(Collections.emptyMap())
        .build());
    return HoodieTableMetaClient.reload(metaClient);
  }

  static SupportsUpgradeDowngrade helperFor(HoodieTableMetaClient metaClient) {
    HoodieTable table = mock(HoodieTable.class);
    when(table.getMetaClient()).thenReturn(metaClient);
    SupportsUpgradeDowngrade helper = mock(SupportsUpgradeDowngrade.class);
    when(helper.getTable(any(HoodieWriteConfig.class), any(HoodieEngineContext.class))).thenReturn(table);
    return helper;
  }

  /**
   * Asserts whether the column stats and partition stats partitions, and the column stats index definition, are there,
   * while the files partition is kept.
   */
  static void assertColumnStatsAndPartitionStats(boolean present, HoodieTableMetaClient metaClient) throws IOException {
    HoodieTableMetaClient reloaded = HoodieTableMetaClient.reload(metaClient);
    StoragePath metadataBasePath = HoodieTableMetadata.getMetadataTableBasePath(reloaded.getBasePath());
    for (String partition : Arrays.asList(PARTITION_NAME_COLUMN_STATS, PARTITION_NAME_PARTITION_STATS)) {
      assertEquals(present, reloaded.getTableConfig().getMetadataPartitions().contains(partition), partition);
      assertEquals(present, reloaded.getStorage().exists(new StoragePath(metadataBasePath, partition)), partition);
    }
    assertEquals(present, reloaded.getIndexForMetadataPartition(PARTITION_NAME_COLUMN_STATS).isPresent());
    assertTrue(reloaded.getTableConfig().getMetadataPartitions().contains(PARTITION_NAME_FILES));
    assertTrue(reloaded.getStorage().exists(new StoragePath(metadataBasePath, PARTITION_NAME_FILES)));
  }

  @Test
  void upgradeRemovesTheLegacyBoolean() {
    UpgradeDowngrade.TableConfigChangeSet changeSet = new NineToTenUpgradeHandler().upgrade(
        mock(HoodieWriteConfig.class), mock(HoodieEngineContext.class), "001",
        helperFor(MetaFieldsMode.NONE));

    assertFalse(changeSet.propertiesToUpdate().containsKey(HoodieTableConfig.POPULATE_META_FIELDS));
    assertTrue(changeSet.propertiesToDelete().contains(HoodieTableConfig.POPULATE_META_FIELDS));
  }
}
