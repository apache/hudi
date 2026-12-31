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

package org.apache.hudi.metadata.index.secondary;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.data.HoodieBroadcastScope;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieIndexException;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.metadata.HoodieSecondaryIndexEntrySizeEstimator;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.metadata.index.BaseIndexer;
import org.apache.hudi.metadata.index.model.IndexCleanContext;
import org.apache.hudi.metadata.index.model.IndexInitializationContext;
import org.apache.hudi.metadata.index.model.IndexInitializationPlan;
import org.apache.hudi.metadata.index.model.IndexPartitionAndRecords;
import org.apache.hudi.metadata.index.model.IndexUpdateContext;
import org.apache.hudi.metadata.model.FileSliceAndPartition;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX_PREFIX;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.RECORD_INDEX_AVERAGE_RECORD_SIZE;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.getSecondaryIndexPartitionsToInit;
import static org.apache.hudi.metadata.MetadataPartitionType.SECONDARY_INDEX;
import static org.apache.hudi.metadata.SecondaryIndexRecordGenerationUtils.convertWriteStatsIncludingLogInsertsToSecondaryIndexRecords;
import static org.apache.hudi.metadata.SecondaryIndexRecordGenerationUtils.convertWriteStatsToSecondaryIndexRecords;
import static org.apache.hudi.metadata.SecondaryIndexRecordGenerationUtils.getPreviousFileSlices;
import static org.apache.hudi.metadata.SecondaryIndexRecordGenerationUtils.readSecondaryKeysFromFileSlices;

/**
 * Implementation of {@link MetadataPartitionType#SECONDARY_INDEX} index
 */
@Slf4j
public class SecondaryIndexer extends BaseIndexer {

  public SecondaryIndexer(
      HoodieEngineContext engineContext,
      HoodieWriteConfig dataTableWriteConfig,
      HoodieTableMetaClient dataTableMetaClient) {
    super(engineContext, dataTableWriteConfig, dataTableMetaClient);
  }

  @Override
  public List<IndexInitializationPlan> buildInitialization(IndexInitializationContext context) throws IOException {
    Set<String> secondaryIndexPartitionsToInit = getSecondaryIndexPartitionsToInit(SECONDARY_INDEX, dataTableWriteConfig.getMetadataConfig(), dataTableMetaClient);
    if (secondaryIndexPartitionsToInit.size() > 1) {
      log.warn("Skipping secondary index initialization as only one secondary index bootstrap at a time is supported for now. Provided: {}", secondaryIndexPartitionsToInit);
      return Collections.emptyList();
    }
    if (secondaryIndexPartitionsToInit.isEmpty()) {
      return Collections.emptyList();
    }

    String indexName = secondaryIndexPartitionsToInit.iterator().next();
    HoodieIndexDefinition indexDefinition = HoodieTableMetadataUtil.getHoodieIndexDefinition(indexName, dataTableMetaClient);
    ValidationUtils.checkState(indexDefinition != null, "Secondary Index definition is not present for index " + indexName);

    List<FileSliceAndPartition> fileSlices = context.latestFileSlices().get();

    int parallelism = Math.min(fileSlices.size(), dataTableWriteConfig.getMetadataConfig().getSecondaryIndexParallelism());
    HoodieData<HoodieRecord> records = readSecondaryKeysFromFileSlices(
        engineContext,
        fileSlices,
        parallelism,
        this.getClass().getSimpleName(),
        dataTableMetaClient,
        indexDefinition,
        dataTableWriteConfig.getProps());

    // Initialize the file groups with the bounds of the global record index
    final int fileGroupCount = estimateFileGroupCount(indexName, records);

    return Collections.singletonList(IndexInitializationPlan.of(fileGroupCount, indexName, records));
  }

  /**
   * Estimates the file group count from the records the index is initialized with, when it is not fixed. Entries take
   * the size set by {@link HoodieMetadataConfig#INDEX_ENTRY_SIZE_BYTES} when set. Otherwise the pass that counts the
   * records also samples their keys, from which the size of an entry is estimated; an estimate that fails
   * falls back to {@link HoodieTableMetadataUtil#RECORD_INDEX_AVERAGE_RECORD_SIZE} bytes.
   */
  private int estimateFileGroupCount(String indexName, HoodieData<HoodieRecord> records) {
    int minFileGroupCount = dataTableWriteConfig.getGlobalRecordLevelIndexMinFileGroupCount();
    int maxFileGroupCount = dataTableWriteConfig.getGlobalRecordLevelIndexMaxFileGroupCount();
    Supplier<Long> recordCount = records::count;
    int averageRecordSize = RECORD_INDEX_AVERAGE_RECORD_SIZE;
    // a fixed file group count needs no entry size
    if (!HoodieTableMetadataUtil.isFixedFileGroupCount(minFileGroupCount, maxFileGroupCount)) {
      Option<Integer> configuredEntrySize = dataTableWriteConfig.getIndexEntrySizeBytes();
      if (configuredEntrySize.isPresent()) {
        averageRecordSize = configuredEntrySize.get();
      } else {
        // the pass reads the records, so its failures are those of the initialization, not of the estimate
        HoodieSecondaryIndexEntrySizeEstimator.KeySample sample = HoodieSecondaryIndexEntrySizeEstimator.countAndSampleKeys(records);
        recordCount = sample::getCount;
        try {
          averageRecordSize = HoodieSecondaryIndexEntrySizeEstimator.estimateEntrySize(sample.getKeys());
        } catch (Exception e) {
          log.warn("Failed to estimate the entry size of secondary index {}, using {} bytes", indexName,
              RECORD_INDEX_AVERAGE_RECORD_SIZE, e);
        }
      }
    }
    return HoodieTableMetadataUtil.estimateFileGroupCount(SECONDARY_INDEX, recordCount, averageRecordSize, minFileGroupCount,
        maxFileGroupCount, dataTableWriteConfig.getRecordIndexGrowthFactor(), dataTableWriteConfig.getRecordIndexMaxFileGroupSizeBytes());
  }

  @Override
  public List<IndexPartitionAndRecords> buildUpdate(IndexUpdateContext context) {
    // the secondary index partitions of the table config are read only when the commit updates the index
    return buildUpdateOfPartitions(context, () -> dataTableMetaClient.getTableConfig().getMetadataPartitions()
        .stream()
        .filter(partition -> partition.startsWith(PARTITION_NAME_SECONDARY_INDEX_PREFIX))
        .collect(Collectors.toSet()), false);
  }

  /**
   * Builds the updates of the given secondary index partitions from the commit metadata.
   *
   * @param context         shared metadata index update context
   * @param indexPartitions secondary index partitions to update
   * @param allowLogInserts whether to index log files with inserts, e.g. the log file that a bucket index writes for a new
   *                        bucket of a merge-on-read table, see
   *                        {@link org.apache.hudi.metadata.SecondaryIndexRecordGenerationUtils#convertWriteStatsIncludingLogInsertsToSecondaryIndexRecords}.
   *                        Otherwise such a log file fails the update.
   */
  public List<IndexPartitionAndRecords> buildUpdate(IndexUpdateContext context, Set<String> indexPartitions, boolean allowLogInserts) {
    return buildUpdateOfPartitions(context, () -> indexPartitions, allowLogInserts);
  }

  private List<IndexPartitionAndRecords> buildUpdateOfPartitions(IndexUpdateContext context, Supplier<Set<String>> indexPartitions,
                                                                 boolean allowLogInserts) {
    if (!SECONDARY_INDEX.isMetadataPartitionAvailable(dataTableMetaClient)) {
      return Collections.emptyList();
    }
    // If write operation type based on commit metadata is COMPACT or CLUSTER then no need to update,
    // because these operations do not change the secondary key - record key mapping.
    WriteOperationType operationType = context.commitMetadata().getOperationType();
    if (operationType != null && operationType.isInsertOverwriteOrDeletePartition()) {
      throw new HoodieIndexException(String.format("Can not perform operation %s on secondary index", operationType));
    } else if (operationType == WriteOperationType.COMPACT || operationType == WriteOperationType.CLUSTER) {
      return Collections.emptyList();
    }

    List<HoodieWriteStat> allWriteStats = context.commitMetadata().getPartitionToWriteStats().values().stream()
        .flatMap(Collection::stream).collect(Collectors.toList());
    // the previous file slices of the written file groups are the same for every secondary index of the table
    HoodieBroadcastScope broadcastScope = broadcastScope(context);
    Lazy<Map<HoodieFileGroupId, FileSlice>> previousFileSlices = Lazy.lazily(() -> getPreviousFileSlices(
        allWriteStats, context.instantTime(), dataTableMetaClient, dataTableWriteConfig, context.commitMetadata()));
    return indexPartitions.get().stream()
        .map(partition -> {
          HoodieData<HoodieRecord> secondaryIndexRecords;
          try {
            secondaryIndexRecords = getSecondaryIndexUpdates(context.commitMetadata(), allWriteStats, partition, context.instantTime(), allowLogInserts,
                previousFileSlices, broadcastScope);
          } catch (Exception e) {
            throw new HoodieMetadataException("Failed to get secondary index updates for partition " + partition, e);
          }
          return IndexPartitionAndRecords.of(partition, secondaryIndexRecords);
        }).collect(Collectors.toList());
  }

  @Override
  public List<IndexPartitionAndRecords> buildClean(IndexCleanContext context) {
    return Collections.emptyList();
  }

  private HoodieData<HoodieRecord> getSecondaryIndexUpdates(HoodieCommitMetadata commitMetadata, List<HoodieWriteStat> allWriteStats, String indexPartition,
                                                            String instantTime, boolean allowLogInserts,
                                                            Lazy<Map<HoodieFileGroupId, FileSlice>> previousFileSlices,
                                                            HoodieBroadcastScope broadcastScope) {
    // Return early if there are no write stats, or if this helper is reached for a table-service operation.
    // A replace commit without a known operation type on a table without a record key, e.g. one that only drops files
    // written outside Hudi, has no write stats but still removes the records of the replaced file groups from the index.
    boolean dropsReplacedFileGroups = commitMetadata instanceof HoodieReplaceCommitMetadata
        && WriteOperationType.isUnknown(commitMetadata.getOperationType())
        && !dataTableMetaClient.getTableConfig().hasRecordKey()
        && !((HoodieReplaceCommitMetadata) commitMetadata).getPartitionToReplaceFileIds().isEmpty();
    if ((allWriteStats.isEmpty() && !dropsReplacedFileGroups) || WriteOperationType.isCompactionOrClustering(commitMetadata.getOperationType())) {
      return engineContext.emptyHoodieData();
    }
    HoodieIndexDefinition indexDefinition = HoodieTableMetadataUtil.getHoodieIndexDefinition(indexPartition, dataTableMetaClient);
    if (allowLogInserts) {
      return convertWriteStatsIncludingLogInsertsToSecondaryIndexRecords(allWriteStats, instantTime, indexDefinition,
          dataTableWriteConfig.getMetadataConfig(), dataTableMetaClient, engineContext, dataTableWriteConfig, commitMetadata, previousFileSlices,
          broadcastScope);
    }
    return convertWriteStatsToSecondaryIndexRecords(allWriteStats, instantTime, indexDefinition,
        dataTableWriteConfig.getMetadataConfig(), dataTableMetaClient, engineContext, dataTableWriteConfig, commitMetadata, previousFileSlices, broadcastScope);
  }
}
