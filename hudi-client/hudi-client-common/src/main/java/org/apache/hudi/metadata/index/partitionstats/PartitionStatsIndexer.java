/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.metadata.index.partitionstats;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.data.HoodieBroadcast;
import org.apache.hudi.common.data.HoodieBroadcastScope;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodiePairData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.metadata.index.BaseIndexer;
import org.apache.hudi.metadata.index.model.IndexCleanContext;
import org.apache.hudi.metadata.index.model.IndexInitializationContext;
import org.apache.hudi.metadata.index.model.IndexInitializationPlan;
import org.apache.hudi.metadata.index.model.IndexPartitionAndRecords;
import org.apache.hudi.metadata.index.model.IndexUpdateContext;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toList;
import static org.apache.hudi.common.util.StringUtils.isNullOrEmpty;
import static org.apache.hudi.common.util.ValidationUtils.checkState;
import static org.apache.hudi.metadata.HoodieMetadataWriteUtils.getFilesToFetchColumnStats;
import static org.apache.hudi.metadata.HoodieMetadataWriteUtils.getMaxInstantTime;
import static org.apache.hudi.metadata.HoodieMetadataWriteUtils.readColumnStatsOfFiles;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.existingIndexVersionOrDefault;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.getColumnsToIndex;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.translateWriteStatToFileStats;
import static org.apache.hudi.metadata.MetadataPartitionType.PARTITION_STATS;

/**
 * Implementation of {@link MetadataPartitionType#PARTITION_STATS} metadata
 */
@Slf4j
public class PartitionStatsIndexer extends BaseIndexer {
  public PartitionStatsIndexer(HoodieEngineContext engineContext, HoodieWriteConfig dataTableWriteConfig,
                                  HoodieTableMetaClient dataTableMetaClient) {
    super(engineContext, dataTableWriteConfig, dataTableMetaClient);
  }

  @Override
  public List<IndexInitializationPlan> buildInitialization(IndexInitializationContext context) throws IOException {
    // Partition stats index cannot be enabled for a non-partitioned table
    if (!dataTableMetaClient.getTableConfig().isTablePartitioned()) {
      return Collections.emptyList();
    }

    // For PARTITION_STATS, COLUMN_STATS should also be enabled
    if (!dataTableWriteConfig.isMetadataColumnStatsIndexEnabled()) {
      log.debug("Skipping partition stats initialization as column stats index is not enabled. Please enable {}",
          HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key());
      return Collections.emptyList();
    }

    HoodieData<HoodieRecord> records = HoodieTableMetadataUtil.convertFilesToPartitionStatsRecords(
        engineContext, context.latestFileSlices().get(), dataTableWriteConfig.getMetadataConfig(),
        dataTableMetaClient, context.tableSchema(), Option.of(dataTableWriteConfig.getRecordMerger().getRecordType()));
    final int fileGroupCount = dataTableWriteConfig.getMetadataConfig().getPartitionStatsIndexFileGroupCount();

    return Collections.singletonList(IndexInitializationPlan.of(fileGroupCount, PARTITION_STATS.getPartitionPath(), records));
  }

  @Override
  public List<IndexPartitionAndRecords> buildUpdate(IndexUpdateContext context) {
    checkState(MetadataPartitionType.COLUMN_STATS.isMetadataPartitionAvailable(dataTableMetaClient),
        "Column stats partition must be enabled to generate partition stats. Please enable: " + HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key());
    // Generate Hoodie Pair data of partition name and list of column range metadata for all the files in that partition
    boolean isDeletePartition = WriteOperationType.DELETE_PARTITION.equals(context.commitMetadata().getOperationType());
    final HoodieData<HoodieRecord> records = convertMetadataToPartitionStatsRecords(
        context.commitMetadata(), context.instantTime(), engineContext, dataTableWriteConfig,
        dataTableMetaClient, context.tableMetadata(), dataTableWriteConfig.getMetadataConfig(),
        Option.of(dataTableWriteConfig.getRecordMerger().getRecordType()), isDeletePartition, broadcastScope(context));
    return Collections.singletonList(IndexPartitionAndRecords.of(PARTITION_STATS.getPartitionPath(), records));
  }

  @Override
  public List<IndexPartitionAndRecords> buildClean(IndexCleanContext context) {
    return Collections.emptyList();
  }

  @VisibleForTesting
  public static HoodieData<HoodieRecord> convertMetadataToPartitionStatsRecords(HoodieCommitMetadata commitMetadata, String instantTime,
                                                                                HoodieEngineContext engineContext, HoodieWriteConfig dataWriteConfig,
                                                                                HoodieTableMetaClient dataMetaClient,
                                                                                HoodieTableMetadata tableMetadata, HoodieMetadataConfig metadataConfig,
                                                                                Option<HoodieRecord.HoodieRecordType> recordTypeOpt, boolean isDeletePartition) {
    return convertMetadataToPartitionStatsRecords(commitMetadata, instantTime, engineContext, dataWriteConfig, dataMetaClient, tableMetadata,
        metadataConfig, recordTypeOpt, isDeletePartition, new HoodieBroadcastScope(engineContext));
  }

  /**
   * Converts the commit metadata to partition stats records, with the broadcasts made in the given scope.
   */
  public static HoodieData<HoodieRecord> convertMetadataToPartitionStatsRecords(HoodieCommitMetadata commitMetadata, String instantTime,
                                                                                HoodieEngineContext engineContext, HoodieWriteConfig dataWriteConfig,
                                                                                HoodieTableMetaClient dataMetaClient,
                                                                                HoodieTableMetadata tableMetadata, HoodieMetadataConfig metadataConfig,
                                                                                Option<HoodieRecord.HoodieRecordType> recordTypeOpt, boolean isDeletePartition,
                                                                                HoodieBroadcastScope broadcastScope) {
    try {
      Option<HoodieSchema> writerSchema =
          Option.ofNullable(commitMetadata.getMetadata(HoodieCommitMetadata.SCHEMA_KEY))
              .flatMap(writerSchemaStr ->
                  isNullOrEmpty(writerSchemaStr)
                      ? Option.empty()
                      : Option.of(HoodieSchema.parse(writerSchemaStr)));
      HoodieTableConfig tableConfig = dataMetaClient.getTableConfig();
      Option<HoodieSchema> tableSchema = writerSchema.map(schema -> tableConfig.populateMetaFields() ? HoodieSchemaUtils.addMetadataFields(schema) : schema);

      if (tableSchema.isEmpty()) {
        return engineContext.emptyHoodieData();
      }
      HoodieIndexVersion partitionStatsIndexVersion = existingIndexVersionOrDefault(PARTITION_NAME_PARTITION_STATS, dataMetaClient);
      Lazy<Option<HoodieSchema>> writerSchemaOpt = Lazy.eagerly(tableSchema);
      Map<String, HoodieSchema> columnsToIndexSchemaMap = getColumnsToIndex(dataMetaClient.getTableConfig(), metadataConfig, writerSchemaOpt, false, recordTypeOpt, partitionStatsIndexVersion);
      if (columnsToIndexSchemaMap.isEmpty()) {
        return engineContext.emptyHoodieData();
      }

      // if this is DELETE_PARTITION, then create delete metadata payload for all columns for partition_stats
      if (isDeletePartition) {
        HoodieReplaceCommitMetadata replaceCommitMetadata = (HoodieReplaceCommitMetadata) commitMetadata;
        Map<String, List<String>> partitionToReplaceFileIds = replaceCommitMetadata.getPartitionToReplaceFileIds();
        List<String> partitionsToDelete = new ArrayList<>(partitionToReplaceFileIds.keySet());
        if (partitionToReplaceFileIds.isEmpty()) {
          return engineContext.emptyHoodieData();
        }
        return engineContext.parallelize(partitionsToDelete, partitionsToDelete.size()).flatMap(partition -> {
          Stream<HoodieRecord> columnRangeMetadata = columnsToIndexSchemaMap.keySet().stream()
              .flatMap(column -> HoodieMetadataPayload.createPartitionStatsRecords(
                  partition,
                  Collections.singletonList(HoodieColumnRangeMetadata.stub("", column, partitionStatsIndexVersion)),
                  true, true, Option.empty()));
          return columnRangeMetadata.iterator();
        });
      }

      // Gather statistics and the expected file inventory independently for each affected partition.
      // Missing file/column records must invalidate that column's partition statistics.
      List<HoodieWriteStat> allWriteStats = commitMetadata.getPartitionToWriteStats().values().stream()
          .flatMap(Collection::stream).collect(Collectors.toList());
      if (allWriteStats.isEmpty()) {
        return engineContext.emptyHoodieData();
      }

      List<String> colsToIndex = new ArrayList<>(columnsToIndexSchemaMap.keySet());
      log.debug("Indexing following columns for partition stats index: {}", columnsToIndexSchemaMap.keySet());
      // Group by partitionPath and then gather write stats lists,
      // where each inner list contains HoodieWriteStat objects that have the same partitionPath.
      Map<String, List<HoodieWriteStat>> writeStatsByPartition = allWriteStats.stream()
          .collect(Collectors.groupingBy(HoodieWriteStat::getPartitionPath));
      List<List<HoodieWriteStat>> partitionedWriteStats = new ArrayList<>(writeStatsByPartition.values());
      Map<String, Set<String>> fileGroupIdsToReplaceMap = (commitMetadata instanceof HoodieReplaceCommitMetadata)
          ? ((HoodieReplaceCommitMetadata) commitMetadata).getPartitionToReplaceFileIds()
          .entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> new HashSet<>(e.getValue())))
          : Collections.emptyMap();

      int parallelism = Math.max(Math.min(partitionedWriteStats.size(), metadataConfig.getPartitionStatsIndexParallelism()), 1);
      String maxInstantTime = getMaxInstantTime(dataMetaClient, instantTime);
      checkState(tableMetadata != null, "tableMetadata should not be null when scanning metadata table");
      // Files of the latest merged file slices before the current instant time whose stats are not in the commit metadata
      Map<String, Set<String>> filesToFetchColumnStats = getFilesToFetchColumnStats(writeStatsByPartition, dataMetaClient, tableMetadata,
          dataWriteConfig, maxInstantTime, instantTime, fileGroupIdsToReplaceMap);
      Map<String, Set<String>> writtenFileNames = writeStatsByPartition.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey,
          entry -> entry.getValue().stream().map(stat -> new StoragePath(stat.getPath()).getName()).collect(Collectors.toSet())));
      HoodieBroadcast<HoodieTableMetaClient> metaClientBroadcast = broadcastScope.broadcast(dataMetaClient);
      HoodieBroadcast<Map<String, Set<String>>> filesToFetchColumnStatsBroadcast = broadcastScope.broadcast(filesToFetchColumnStats);
      HoodieBroadcast<Map<String, Set<String>>> writtenFileNamesBroadcast = broadcastScope.broadcast(writtenFileNames);
      // Collect column metadata for each file of the current commit
      HoodiePairData<String, List<HoodieColumnRangeMetadata<Comparable>>> commitFileColumnMetadata =
          engineContext.parallelize(partitionedWriteStats, parallelism).mapToPair(partitionedWriteStat -> Pair.of(
              partitionedWriteStat.get(0).getPartitionPath(),
              partitionedWriteStat.stream()
                  .flatMap(writeStat -> translateWriteStatToFileStats(writeStat, metaClientBroadcast.value(), colsToIndex, partitionStatsIndexVersion).stream())
                  .collect(toList())));
      // Fetch the metadata table COLUMN_STATS partition records of the committed files
      HoodiePairData<String, List<HoodieColumnRangeMetadata<Comparable>>> committedFileColumnMetadata = readColumnStatsOfFiles(
          engineContext, broadcastScope, tableMetadata, MetadataPartitionType.COLUMN_STATS.getPartitionPath(), filesToFetchColumnStats, colsToIndex)
          .mapValues(Collections::singletonList);
      return commitFileColumnMetadata.union(committedFileColumnMetadata)
          .groupByKey()
          .map(partitionAndColumnMetadata -> {
            final String partitionName = partitionAndColumnMetadata.getKey();
            List<HoodieColumnRangeMetadata<Comparable>> fileColumnMetadata = new ArrayList<>();
            partitionAndColumnMetadata.getValue().forEach(fileColumnMetadata::addAll);
            Set<String> expectedFileNames = new HashSet<>(filesToFetchColumnStatsBroadcast.value().get(partitionName));
            expectedFileNames.addAll(writtenFileNamesBroadcast.value().get(partitionName));
            return HoodieTableMetadataUtil.convertMetadataToPartitionStatsRecords(
                partitionName, fileColumnMetadata, expectedFileNames, columnsToIndexSchemaMap, partitionStatsIndexVersion);
          })
          .flatMap(recordStream -> recordStream.iterator());
    } catch (Exception e) {
      throw new HoodieException("Failed to generate partition stats records for metadata table", e);
    }
  }
}
