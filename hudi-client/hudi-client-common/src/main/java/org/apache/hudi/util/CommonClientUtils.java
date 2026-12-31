/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one
 *  * or more contributor license agreements.  See the NOTICE file
 *  * distributed with this work for additional information
 *  * regarding copyright ownership.  The ASF licenses this file
 *  * to you under the Apache License, Version 2.0 (the
 *  * "License"); you may not use this file except in compliance
 *  * with the License.  You may obtain a copy of the License at
 *  *
 *  *      http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

package org.apache.hudi.util;

import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.util.ClusteringUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.table.action.HoodieWriteMetadata;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
public class CommonClientUtils {

  public static void validateTableVersion(HoodieTableConfig tableConfig, HoodieWriteConfig writeConfig) {
    // mismatch of table versions.
    if (!areTableVersionsCompatible(tableConfig.getTableVersion(), writeConfig.getWriteVersion())) {
      // if table version is greater than 6, while writer version is 6, we can still allow it for upgrade
      throw new HoodieNotSupportedException(String.format("Table version (%s) and Writer version (%s) do not match for table at: %s.",
          tableConfig.getTableVersion(), writeConfig.getWriteVersion(), writeConfig.getBasePath()));
    }
    // incompatible configurations.
    if (tableConfig.getTableVersion().lesserThan(HoodieTableVersion.EIGHT) && writeConfig.shouldWritePartialUpdates()) {
      throw new HoodieNotSupportedException("Partial updates are not supported for table versions < 8. "
          + "Please unset " + HoodieWriteConfig.WRITE_PARTIAL_UPDATE_SCHEMA.key());
    }

    if (tableConfig.getTableVersion().lesserThan(HoodieTableVersion.EIGHT) && writeConfig.isNonBlockingConcurrencyControl()) {
      throw new HoodieNotSupportedException("Non-blocking concurrency control is not supported for table versions < 8.");
    }

    // The LSM-tree storage layout depends on the native (v2) log format, which is only written for
    // writer versions >= TEN (see #shouldWriteNativeLogFormat). Reject an LSM-tree table whose writer
    // version is below TEN, otherwise writes would silently fall back to the inline log format.
    if (tableConfig.isLSMTreeStorageLayout()
        && writeConfig.getWriteVersion().lesserThan(HoodieTableVersion.TEN)) {
      throw new HoodieNotSupportedException(String.format(
          "LSM-tree storage layout requires writer version >= %s (found writer version %s).",
          HoodieTableVersion.TEN, writeConfig.getWriteVersion()));
    }
  }

  public static boolean areTableVersionsCompatible(HoodieTableVersion tableVersion, HoodieTableVersion writeVersion) {
    // Trivial case.
    if (tableVersion.equals(writeVersion)) {
      return true;
    }
    // Upgrade is always allowed.
    if (tableVersion.lesserThan(writeVersion)) {
      return true;
    }
    // Downgrade requirements:
    // 1. Table version > 6.
    // 2. Writer version < table version.
    // 3. Writer version >= 6.
    if (tableVersion.greaterThan(HoodieTableVersion.SIX)
        && writeVersion.versionCode() < tableVersion.versionCode()
        && writeVersion.greaterThanOrEquals(HoodieTableVersion.SIX)) {
      log.info("Table version is greater than 6, and writer version is lower than table version and must be >= 6.");
      return true;
    }
    return false;
  }

  /**
   * Returns the base file format.
   */
  public static HoodieFileFormat getBaseFileFormat(HoodieWriteConfig writeConfig, HoodieTableConfig tableConfig) {
    HoodieFileFormat format;
    if (tableConfig.isMultipleBaseFileFormatsEnabled() && writeConfig.contains(HoodieWriteConfig.BASE_FILE_FORMAT)) {
      format = writeConfig.getBaseFileFormat();
    } else {
      format = tableConfig.getBaseFileFormat();
    }
    if (tableConfig.isMultipleBaseFileFormatsEnabled() && format == HoodieFileFormat.HFILE) {
      throw new HoodieNotSupportedException(
          "HFILE base file format is not supported when "
              + HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE.key()
              + " is enabled. Use PARQUET, ORC, LANCE, or VORTEX for data tables.");
    }
    return format;
  }

  /**
   * Returns the log block type..
   */
  public static HoodieLogBlock.HoodieLogBlockType getLogBlockType(HoodieWriteConfig writeConfig, HoodieTableConfig tableConfig) {
    Option<HoodieLogBlock.HoodieLogBlockType> logBlockTypeOpt = writeConfig.getLogDataBlockFormat();
    if (logBlockTypeOpt.isPresent()) {
      return logBlockTypeOpt.get();
    }
    HoodieFileFormat baseFileFormat = getBaseFileFormat(writeConfig, tableConfig);
    switch (baseFileFormat) {
      case LANCE:
      case VORTEX:
      case PARQUET:
      case ORC:
        return HoodieLogBlock.HoodieLogBlockType.AVRO_DATA_BLOCK;
      case HFILE:
        return HoodieLogBlock.HoodieLogBlockType.HFILE_DATA_BLOCK;
      default:
        throw new HoodieException("Base file format " + baseFileFormat
            + " does not have associated log block type");
    }
  }

  /**
   * Whether log blocks should be written in the native (v2) log format (standalone native
   * files written via {@code HoodieNativeLogFormatWriter}) instead of the legacy inline
   * log format. The native format is the default for write version &gt;= {@link HoodieTableVersion#TEN}.
   *
   * <p>This decision is keyed on the effective write version (i.e. {@code HoodieWriteConfig#getWriteVersion()}),
   * so that the on-disk format follows what the writer is targeting during upgrade/downgrade windows.
   *
   * @param writeConfig the writer configuration.
   */
  public static boolean shouldWriteNativeLogs(HoodieWriteConfig writeConfig) {
    return writeConfig.getWriteVersion().greaterThanOrEquals(HoodieTableVersion.TEN);
  }

  /**
   * Returns the config of the file writers of a write: the write config, naming the table format of the table when
   * the write config does not, as a file writer derives defaults of a non-native table format from it.
   */
  public static HoodieConfig getFileWriterConfig(HoodieWriteConfig writeConfig, HoodieTableConfig tableConfig) {
    if (writeConfig.contains(HoodieTableConfig.TABLE_FORMAT) || !tableConfig.contains(HoodieTableConfig.TABLE_FORMAT)) {
      return writeConfig;
    }
    HoodieConfig fileWriterConfig = new HoodieConfig(TypedProperties.copy(writeConfig.getProps()));
    fileWriterConfig.setValue(HoodieTableConfig.TABLE_FORMAT, tableConfig.getString(HoodieTableConfig.TABLE_FORMAT));
    return fileWriterConfig;
  }

  public static <O> HoodieWriteMetadata stitchCompactionHoodieWriteStats(HoodieWriteMetadata<O> writeMetadata, List<HoodieWriteStat> writeStats) {
    // Fetch commit metadata from HoodieWriteMetadata and update HoodieWriteStat
    HoodieCommitMetadata commitMetadata = writeMetadata.getCommitMetadata().get();
    commitMetadata.setCompacted(true);
    for (HoodieWriteStat stat : writeStats) {
      commitMetadata.addWriteStat(stat.getPartitionPath(), stat);
    }
    writeMetadata.setCommitted(true);
    writeMetadata.setCommitMetadata(Option.of(commitMetadata));
    return writeMetadata;
  }

  public static Map<String, List<String>> getPartitionToReplacedFileIds(HoodieClusteringPlan clusteringPlan, HoodieWriteMetadata<?> writeMetadata, HoodieWriteConfig config) {
    Set<HoodieFileGroupId> newFilesWritten = writeMetadata.getWriteStats().get().stream()
        .map(s -> new HoodieFileGroupId(s.getPartitionPath(), s.getFileId())).collect(Collectors.toSet());

    return ClusteringUtils.getFileGroupsFromClusteringPlan(clusteringPlan)
        .filter(fg -> "org.apache.hudi.client.clustering.run.strategy.SparkSingleFileSortExecutionStrategy"
            .equals(config.getClusteringExecutionStrategyClass())
            || !newFilesWritten.contains(fg))
        .collect(Collectors.groupingBy(HoodieFileGroupId::getPartitionPath, Collectors.mapping(HoodieFileGroupId::getFileId, Collectors.toList())));
  }
}
