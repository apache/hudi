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

import org.apache.hudi.common.config.ConfigProperty;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.config.HoodieWriteConfig;

import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Version 10 enables native log format by default for new writes. Existing version 9
 * inline log files remain readable by version 10 readers, so there is no table metadata
 * rewrite required for the upgrade.
 *
 * <p>Version 10 also introduced {@code hoodie.meta.fields.mode}. Version 9 tables predate it and
 * resolve to {@code ALL} / {@code NONE} from the deprecated {@code hoodie.populate.meta.fields}
 * boolean. The upgrade records that derived value explicitly so upgraded tables describe their
 * meta-field layout the same way newly created version 10 tables do, rather than depending on the
 * legacy fallback. Once the mode is persisted, the deprecated boolean is redundant and is removed.
 * A later downgrade derives and restores the boolean from the mode before removing the mode.
 *
 * <p>Readers trust the column stats and partition stats of every column from version 10 on, while writers below it can
 * have stored wrong ones for FLOAT, DOUBLE, string and binary columns. The upgrade drops both indexes, so that a writer
 * with them enabled, or the indexer with async indexing, builds them again from the latest files.
 */
@Slf4j
public class NineToTenUpgradeHandler implements UpgradeHandler {

  @Override
  public UpgradeDowngrade.TableConfigChangeSet upgrade(
      HoodieWriteConfig config,
      HoodieEngineContext context,
      String instantTime,
      SupportsUpgradeDowngrade upgradeDowngradeHelper) {
    HoodieTableMetaClient metaClient = upgradeDowngradeHelper.getTable(config, context).getMetaClient();
    dropColumnStatsAndPartitionStats(context, metaClient);
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    // Resolves from the legacy boolean for a version 9 table, since the mode property is absent.
    MetaFieldsMode metaFieldsMode = tableConfig.getMetaFieldsMode();
    Map<ConfigProperty, String> propertiesToUpdate = new HashMap<>();
    propertiesToUpdate.put(HoodieTableConfig.META_FIELDS_MODE, metaFieldsMode.name());
    if (tableConfig.isTablePartitioned() && !tableConfig.contains(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS)) {
      // A writer below version 10 truncates a TIMESTAMP partition value to whole seconds. Recording that layout
      // keeps the upgraded table from ever taking the default of a table created at version 10.
      propertiesToUpdate.put(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS, "false");
    }
    return new UpgradeDowngrade.TableConfigChangeSet(propertiesToUpdate,
        Collections.singleton(HoodieTableConfig.POPULATE_META_FIELDS));
  }

  /**
   * Drops the column stats and partition stats indexes, whatever columns they index now: they keep the records of
   * columns that were indexed earlier, which readers would use once such a column is indexed again.
   */
  private static void dropColumnStatsAndPartitionStats(HoodieEngineContext context, HoodieTableMetaClient metaClient) {
    List<String> partitions = UpgradeDowngradeUtils.getColumnStatsAndPartitionStats(metaClient);
    if (!partitions.isEmpty()) {
      UpgradeDowngradeUtils.dropMetadataPartitions(context, metaClient, partitions);
      log.info("Dropped {} of {} while upgrading to version 10: writers below version 10 may have stored wrong statistics. "
          + "The next write that enables these indexes, or the indexer with async indexing, rebuilds them from all latest files.", partitions, metaClient.getBasePath());
    }
  }
}
