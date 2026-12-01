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

import org.apache.hudi.client.common.HoodieJavaEngineContext;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.testutils.FileCreateUtils;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieUpgradeDowngradeException;
import org.apache.hudi.metadata.HoodieTableMetadata;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestJavaTenToNineDowngrade {

  private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"rec\",\"fields\":["
      + "{\"name\":\"id\",\"type\":\"string\"},"
      + "{\"name\":\"ts\",\"type\":[\"null\",{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}]}]}";
  private static final String FRACTIONAL_SECONDS_KEY = HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key();

  private static HoodieTableMetaClient createTable(Path basePath, HoodieTableVersion tableVersion) throws Exception {
    return HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("test_table")
        .setTableVersion(tableVersion)
        .setRecordKeyFields("id")
        .setPartitionFields("ts")
        .setTableCreateSchema(SCHEMA)
        .initTable(HoodieTestUtils.getDefaultStorageConf(), basePath.toString());
  }

  private static void run(HoodieTableMetaClient metaClient, HoodieTableVersion toVersion) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(metaClient.getBasePath().toString()).withSchema(SCHEMA).forTable("test_table").build();
    new UpgradeDowngrade(metaClient, writeConfig, new HoodieJavaEngineContext(HoodieTestUtils.getDefaultStorageConf()),
        JavaUpgradeDowngradeHelper.getInstance()).run(toVersion, null);
  }

  @Test
  void refusedDowngradeLeavesTheMetadataTableAtItsVersion(@TempDir Path basePath) throws Exception {
    HoodieTableMetaClient metaClient = createTable(basePath, HoodieTableVersion.TEN);
    FileCreateUtils.createPartitionMetaFile(basePath.toString(), "ts=2024-02-29 10%3A30%3A00.123456");
    String metadataTablePath = HoodieTableMetadata.getMetadataTableBasePath(basePath.toString());
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.MERGE_ON_READ)
        .setTableName("test_table_metadata")
        .setTableVersion(HoodieTableVersion.TEN)
        .initTable(HoodieTestUtils.getDefaultStorageConf(), metadataTablePath);

    HoodieUpgradeDowngradeException ex = assertThrows(HoodieUpgradeDowngradeException.class,
        () -> run(metaClient, HoodieTableVersion.NINE));
    assertTrue(ex.getMessage().contains(FRACTIONAL_SECONDS_KEY), "the message must name the property: " + ex.getMessage());
    assertEquals(HoodieTableVersion.TEN, HoodieTestUtils.createMetaClient(basePath.toString()).getTableConfig().getTableVersion());
    assertEquals(HoodieTableVersion.TEN, HoodieTestUtils.createMetaClient(metadataTablePath).getTableConfig().getTableVersion());
  }

  @Test
  void downgradedTableKeepsTruncatingAfterItIsUpgradedAgain(@TempDir Path basePath) throws Exception {
    // No partition path keeps fractional seconds, so a version 9 writer produces the paths the table has
    HoodieTableMetaClient metaClient = createTable(basePath, HoodieTableVersion.TEN);
    assertEquals("true", metaClient.getTableConfig().getString(FRACTIONAL_SECONDS_KEY));
    FileCreateUtils.createPartitionMetaFile(basePath.toString(), "ts=2024-02-29 10%3A30%3A00");

    run(metaClient, HoodieTableVersion.NINE);
    HoodieTableMetaClient downgraded = HoodieTestUtils.createMetaClient(basePath.toString());
    assertEquals(HoodieTableVersion.NINE, downgraded.getTableConfig().getTableVersion());
    assertEquals("false", downgraded.getTableConfig().getString(FRACTIONAL_SECONDS_KEY));

    // The version 9 writer may have truncated a value with fractional seconds since
    run(downgraded, HoodieTableVersion.TEN);
    HoodieTableMetaClient upgraded = HoodieTestUtils.createMetaClient(basePath.toString());
    assertEquals(HoodieTableVersion.TEN, upgraded.getTableConfig().getTableVersion());
    assertEquals("false", upgraded.getTableConfig().getString(FRACTIONAL_SECONDS_KEY));
  }

  @Test
  void upgradeRecordsThatATableWithoutThePropertyTruncates(@TempDir Path basePath) throws Exception {
    // As a table created by a release that predates the property
    HoodieTableMetaClient metaClient = createTable(basePath, HoodieTableVersion.NINE);
    HoodieTableConfig.delete(metaClient.getStorage(), metaClient.getMetaPath(), Collections.singleton(FRACTIONAL_SECONDS_KEY));

    run(HoodieTestUtils.createMetaClient(basePath.toString()), HoodieTableVersion.TEN);
    HoodieTableMetaClient upgraded = HoodieTestUtils.createMetaClient(basePath.toString());
    assertEquals(HoodieTableVersion.TEN, upgraded.getTableConfig().getTableVersion());
    assertEquals("false", upgraded.getTableConfig().getString(FRACTIONAL_SECONDS_KEY));
  }
}
