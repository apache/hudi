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
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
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
 * have stored wrong ones for FLOAT, DOUBLE, string and binary columns. If the indexes cover such a column they are
 * dropped, so that a writer with them enabled builds them again from the latest files on its next commit.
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
    dropColumnStatsWithUnreliableColumns(config, context, metaClient);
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
   * Drops the column stats and partition stats indexes if they cover a column that writers below version 10 can have
   * stored wrong statistics for, see {@link HoodieColumnRangeMetadata#isTypeWithUnreliableStats}, so that the next
   * write with the indexes enabled builds them again. The indexed columns are those of the column stats index
   * definition, which the writer updates on every commit, or else those the write config selects.
   */
  private static void dropColumnStatsWithUnreliableColumns(HoodieWriteConfig config, HoodieEngineContext context, HoodieTableMetaClient metaClient) {
    List<String> partitions = UpgradeDowngradeUtils.getColumnStatsAndPartitionStats(metaClient);
    if (partitions.isEmpty()) {
      return;
    }
    Option<HoodieSchema> schemaOpt;
    try {
      schemaOpt = HoodieTableMetadataUtil.tryResolveSchemaForTable(metaClient);
    } catch (HoodieException e) {
      log.warn("Failed to resolve the schema of {}", metaClient.getBasePath(), e);
      schemaOpt = Option.empty();
    }
    if (!schemaOpt.isPresent()) {
      UpgradeDowngradeUtils.dropMetadataPartitions(context, metaClient, partitions);
      log.warn("Dropped {} of {} while upgrading to version 10: cannot resolve the table schema to tell whether they index a FLOAT, "
          + "DOUBLE, string or binary column, so they are rebuilt as if they did. The next write rebuilds them from all latest files.",
          partitions, metaClient.getBasePath());
      return;
    }
    List<String> columns = metaClient.getIndexForMetadataPartition(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS)
        .map(HoodieIndexDefinition::getSourceFields)
        .orElse(Collections.emptyList());
    if (columns.isEmpty()) {
      columns = new ArrayList<>(HoodieTableMetadataUtil.getColumnsToIndex(metaClient.getTableConfig(), config.getMetadataConfig(), Lazy.eagerly(schemaOpt),
          false, HoodieTableMetadataUtil.existingIndexVersionOrDefault(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS, metaClient)).keySet());
      log.warn("The column stats index definition of {} names no columns, using the columns the write config selects instead: {}",
          metaClient.getBasePath(), columns);
    }
    List<String> unresolvedColumns = new ArrayList<>();
    List<String> unreliableColumns = new ArrayList<>();
    for (String column : columns) {
      Option<Pair<String, HoodieSchemaField>> field = HoodieSchemaUtils.getNestedField(schemaOpt.get(), column);
      if (!field.isPresent()) {
        if (!HoodieRecord.HOODIE_META_COLUMNS.contains(column)) {
          unresolvedColumns.add(column);
        }
      } else if (HoodieColumnRangeMetadata.isTypeWithUnreliableStats(column, field.get().getValue().schema())) {
        unreliableColumns.add(column);
      }
    }
    if (!unresolvedColumns.isEmpty()) {
      log.warn("Indexed columns {} of {} are not in the table schema, treating them as FLOAT, DOUBLE, string or binary columns",
          unresolvedColumns, metaClient.getBasePath());
      unreliableColumns.addAll(unresolvedColumns);
    }
    if (unreliableColumns.isEmpty()) {
      log.info("Kept {} of {} while upgrading to version 10: indexed columns {} include no FLOAT, DOUBLE, string or binary column.",
          partitions, metaClient.getBasePath(), columns);
      return;
    }
    UpgradeDowngradeUtils.dropMetadataPartitions(context, metaClient, partitions);
    log.info("Dropped {} of {} while upgrading to version 10: writers below version 10 may have stored wrong statistics for indexed "
        + "columns {}. The next write that enables these indexes rebuilds them from all latest files.", partitions, metaClient.getBasePath(), unreliableColumns);
  }
}
