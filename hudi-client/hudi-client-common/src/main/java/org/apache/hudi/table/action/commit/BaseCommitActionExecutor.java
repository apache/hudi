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

import org.apache.hudi.avro.model.HoodieClusteringGroup;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.transaction.TransactionManager;
import org.apache.hudi.client.transaction.TransactionUtils;
import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.internal.HoodieSchemaException;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstant.State;
import org.apache.hudi.common.table.timeline.InstantGenerator;
import org.apache.hudi.common.util.ClusteringUtils;
import org.apache.hudi.common.util.CommitUtils;
import org.apache.hudi.common.util.Functions;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieClusteringException;
import org.apache.hudi.exception.HoodieCommitException;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.metadata.HoodieMetadataWriteUtils;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.WorkloadProfile;
import org.apache.hudi.table.WorkloadStat;
import org.apache.hudi.table.action.BaseActionExecutor;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.table.action.TableServiceDeletionVectors;
import org.apache.hudi.table.action.cluster.strategy.ClusteringExecutionStrategy;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.config.HoodieWriteConfig.WRITE_STATUS_STORAGE_LEVEL_VALUE;

@Slf4j
public abstract class BaseCommitActionExecutor<T, I, K, O, R>
    extends BaseActionExecutor<T, I, K, O, R> {

  protected final Option<Map<String, String>> extraMetadata;
  protected final WriteOperationType operationType;
  protected final TaskContextSupplier taskContextSupplier;

  protected Option<TransactionManager> txnManagerOption;
  protected Option<Pair<HoodieInstant, Map<String, String>>> lastCompletedTxn = Option.empty();
  protected Set<String> pendingInflightAndRequestedInstants = Collections.emptySet();
  // Of the base files the write deletes from, see resolveDeletionVectors
  protected Option<ResolvedDeletionVectors> deletionVectors = Option.empty();

  public BaseCommitActionExecutor(HoodieEngineContext context, HoodieWriteConfig config,
                                  HoodieTable<T, I, K, O> table, String instantTime, WriteOperationType operationType,
                                  Option<Map<String, String>> extraMetadata) {
    super(context, config, table, instantTime);
    this.operationType = operationType;
    this.extraMetadata = extraMetadata;
    this.taskContextSupplier = context.getTaskContextSupplier();
    this.txnManagerOption = Option.empty();
    initializeLastCompletedTnxAndPendingInstants();
    if (!table.getStorageLayout().writeOperationSupported(operationType)) {
      throw new UnsupportedOperationException("Executor " + this.getClass().getSimpleName()
          + " is not compatible with table layout " + table.getStorageLayout().getClass().getSimpleName());
    }
  }

  private void initializeLastCompletedTnxAndPendingInstants() {
    if (this.txnManagerOption.isPresent() && this.txnManagerOption.get().isLockRequired()) {
      // these txn metadata are only needed for auto commit when optimistic concurrent control is also enabled
      this.lastCompletedTxn = TransactionUtils.getLastCompletedTxnInstantAndMetadata(table.getMetaClient());
      this.pendingInflightAndRequestedInstants = TransactionUtils.getInflightAndRequestedInstants(table.getMetaClient());
      this.pendingInflightAndRequestedInstants.remove(instantTime);
    } else {
      this.lastCompletedTxn = Option.empty();
      this.pendingInflightAndRequestedInstants = Collections.emptySet();
    }
  }

  public abstract HoodieWriteMetadata<O> execute(I inputRecords);

  public HoodieWriteMetadata<O> execute(I inputRecords, Option<HoodieTimer> sourceReadAndIndexTimer) {
    return this.execute(inputRecords);
  }

  /**
   * Refuses a write in the {@link HoodieWriteConfig#WRITE_UPDATES_AS_DELETES_AND_INSERTS} write mode that
   * locates a record in a file group with a pending compaction. The record becomes a positional delete
   * appended to the file slice of the compaction, while its positions point into the base file the
   * compaction rewrites, so they would mark the wrong rows of the compacted base file.
   */
  protected void validateNoPositionalDeletesUnderPendingCompaction(WorkloadProfile profile) {
    if (!config.shouldWriteUpdatesAsDeletesAndInserts()
        || table.getMetaClient().getTableType() != HoodieTableType.MERGE_ON_READ) {
      return;
    }
    Map<HoodieFileGroupId, String> pendingCompactionInstants = table.getFileSystemView().getPendingCompactionOperations()
        .collect(Collectors.toMap(operation -> operation.getValue().getFileGroupId(), Pair::getKey));
    if (pendingCompactionInstants.isEmpty()) {
      return;
    }
    for (String partitionPath : profile.getPartitionPaths()) {
      for (String fileId : profile.getWorkloadStat(partitionPath).getUpdateLocationToCount().keySet()) {
        HoodieFileGroupId fileGroupId = new HoodieFileGroupId(partitionPath, fileId);
        String compactionInstant = pendingCompactionInstants.get(fileGroupId);
        if (compactionInstant != null) {
          throw new HoodieNotSupportedException(HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key()
              + " cannot update or delete records of file group " + fileGroupId + " while compaction " + compactionInstant
              + " is pending on it, since the record positions of the deletes refer to the base file being compacted. "
              + "Retry the write after the compaction completes.");
        }
      }
    }
  }

  /**
   * Resolves the deletion vectors of the base files of the file groups the write deletes from, on a table that keeps
   * its deletes in deletion vectors. The append handles of the write then replace them.
   *
   * @throws HoodieNotSupportedException if such a file group has log files, as a table that had them before deletion
   *                                     vectors were enabled can: a deletion vector does not delete the rows in them
   */
  protected void resolveDeletionVectors(WorkloadProfile profile) {
    if (!table.getMetaClient().getTableConfig().isDeletionVectorsEnabled() || table.isMetadataTable()) {
      return;
    }
    Map<String, List<HoodieBaseFile>> baseFiles = profile.getPartitionPaths().stream().collect(Collectors.toMap(partitionPath -> partitionPath,
        partitionPath -> profile.getWorkloadStat(partitionPath).getUpdateLocationToCount().keySet().stream()
            .map(fileId -> getBaseFileToDeleteFrom(partitionPath, fileId))
            .collect(Collectors.toList())));
    deletionVectors = TableServiceDeletionVectors.resolve(table.getMetaClient(), baseFiles);
  }

  private HoodieBaseFile getBaseFileToDeleteFrom(String partitionPath, String fileId) {
    Option<FileSlice> fileSlice = table.getSliceView().getLatestFileSlice(partitionPath, fileId);
    // Change data files hold no rows of the table, and a compaction can leave one next to its base file
    if (fileSlice.isPresent() && fileSlice.get().getLogFiles().anyMatch(logFile -> !logFile.isCDC())) {
      throw new HoodieNotSupportedException("Cannot update or delete records of file group " + fileId + " of partition " + partitionPath
          + " with deletion vectors, since it has log files. Roll back instant " + instantTime + ", compact the table on its own with Spark, "
          + "for example with the run_compaction procedure and " + HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key()
          + " set to 1, and retry the write.");
    }
    return fileSlice.flatMap(FileSlice::getBaseFile).orElseThrow(() -> new HoodieException(
        "File group " + fileId + " of partition " + partitionPath + " has no base file to delete rows from"));
  }

  /**
   * Save the workload profile in an intermediate file (here re-using commit files) This is useful when performing
   * rollback for MOR tables. Only updates are recorded in the workload profile metadata since updates to log blocks
   * are unknown across batches Inserts (which are new parquet files) are rolled back based on commit time. // TODO :
   * Create a new WorkloadProfile metadata file instead of using HoodieCommitMetadata
   */
  protected void saveWorkloadProfileMetadataToInflight(WorkloadProfile profile, String instantTime)
      throws HoodieCommitException {
    try {
      HoodieCommitMetadata metadata = new HoodieCommitMetadata();
      profile.getOutputPartitionPaths().forEach(path -> {
        WorkloadStat partitionStat = profile.getOutputWorkloadStat(path);
        HoodieWriteStat insertStat = new HoodieWriteStat();
        insertStat.setNumInserts(partitionStat.getNumInserts());
        insertStat.setFileId("");
        insertStat.setPrevCommit(HoodieWriteStat.NULL_COMMIT);
        metadata.addWriteStat(path, insertStat);
        Map<String, Pair<String, Long>> updateLocationMap = partitionStat.getUpdateLocationToCount();
        Map<String, Pair<String, Long>> insertLocationMap = partitionStat.getInsertLocationToCount();
        Stream.concat(updateLocationMap.keySet().stream(), insertLocationMap.keySet().stream())
            .distinct()
            .forEach(fileId -> {
              HoodieWriteStat writeStat = new HoodieWriteStat();
              writeStat.setFileId(fileId);
              Pair<String, Long> updateLocation = updateLocationMap.get(fileId);
              Pair<String, Long> insertLocation = insertLocationMap.get(fileId);
              // TODO : Write baseCommitTime is possible here ?
              writeStat.setPrevCommit(updateLocation != null ? updateLocation.getKey() : insertLocation.getKey());
              if (updateLocation != null) {
                writeStat.setNumUpdateWrites(updateLocation.getValue());
              }
              if (insertLocation != null) {
                writeStat.setNumInserts(insertLocation.getValue());
              }
              metadata.addWriteStat(path, writeStat);
            });
      });
      metadata.setOperationType(operationType);

      String commitActionType = getCommitActionType();
      HoodieInstant requested = table.getMetaClient().createNewInstant(State.REQUESTED, commitActionType, instantTime);
      TransactionUtils.transitionRequestedToInflight(config, table.getMetaClient(), requested, Option.of(metadata));
    } catch (HoodieIOException io) {
      throw new HoodieCommitException("Failed to commit " + instantTime + " unable to save inflight metadata ", io);
    }
  }

  protected String getCommitActionType() {
    return table.getMetaClient().getCommitActionType();
  }

  /**
   * Check if any validators are configured and run those validations. If any of the validations fail, throws HoodieValidationException.
   */
  protected void runPrecommitValidators(HoodieWriteMetadata<O> writeMetadata) {
    if (StringUtils.isNullOrEmpty(config.getPreCommitValidators())) {
      return;
    }
    throw new HoodieIOException("Precommit validation not implemented for all engines yet");
  }

  protected void completeCommit(HoodieWriteMetadata result) {
    if (!this.txnManagerOption.isPresent()) {
      this.txnManagerOption = Option.of(new TransactionManager(config, table.getStorage()));
      initializeLastCompletedTnxAndPendingInstants();
    }
    autoCommit(result);
    log.info("Completed commit for {}", instantTime);
  }

  protected void autoCommit(HoodieWriteMetadata<O> result) {
    InstantGenerator factory = table.getMetaClient().getInstantGenerator();
    final Option<HoodieInstant> inflightInstant = Option.of(factory.createNewInstant(State.INFLIGHT,
        getCommitActionType(), instantTime));
    ValidationUtils.checkState(this.txnManagerOption.isPresent(), "The transaction manager has not been initialized");
    TransactionManager txnManager = this.txnManagerOption.get();
    txnManager.beginStateChange(inflightInstant,
        lastCompletedTxn.isPresent() ? Option.of(lastCompletedTxn.get().getLeft()) : Option.empty());
    try {
      setCommitMetadata(result);
      // table instance is created outside the transaction boundary so setting `timelineRefreshedWithinTransaction` to false below
      TransactionUtils.resolveWriteConflictIfAny(table, txnManager.getCurrentTransactionOwner(),
          result.getCommitMetadata(), config, txnManager.getLastCompletedTransactionOwner(), false, pendingInflightAndRequestedInstants);
      commit(result);
    } finally {
      txnManager.endStateChange(inflightInstant);
    }
  }

  protected abstract void setCommitMetadata(HoodieWriteMetadata<O> result);

  protected abstract void commit(HoodieWriteMetadata<O> result);

  protected void commit(HoodieWriteMetadata<O> result, List<HoodieWriteStat> writeStats) {
    String actionType = getCommitActionType();
    log.info("Committing {}, action Type {}, operation Type {}", instantTime, actionType, operationType);
    result.setCommitted(true);
    result.setWriteStats(writeStats);
    // Finalize write
    finalizeWrite(instantTime, writeStats, result);
    try {
      HoodieActiveTimeline activeTimeline = table.getActiveTimeline();
      HoodieCommitMetadata metadata = CommitMetadataResolverFactory.get(
              table.getMetaClient().getTableConfig().getTableVersion(), config.getEngineType(),
              table.getMetaClient().getTableType(), getCommitActionType())
          .reconcileMetadataForMissingFiles(
              config, context, table, instantTime, result.getCommitMetadata().get());
      writeTableMetadata(metadata, actionType);
      // cannot serialize maps with null values
      metadata.getExtraMetadata().entrySet().removeIf(entry -> entry.getValue() == null);
      activeTimeline.saveAsComplete(false,
          table.getMetaClient().createNewInstant(State.INFLIGHT, actionType, instantTime), Option.of(metadata),
          completedInstant -> table.getMetaClient().getTableFormat().commit(metadata, completedInstant, table.getContext(), table.getMetaClient(), table.getViewManager()));
      log.info("Committed {}", instantTime);
      result.setCommitMetadata(Option.of(metadata));
      // update cols to Index as applicable
      HoodieMetadataWriteUtils.updateColsToIndex(table, config, metadata, actionType,
          (Functions.Function2<HoodieTableMetaClient, List<String>, Void>) (metaClient, columnsToIndex) -> {
            updateColumnsToIndexForColumnStats(metaClient, columnsToIndex);
            return null;
          });
    } catch (HoodieIOException e) {
      throw new HoodieCommitException("Failed to complete commit " + config.getBasePath() + " at time " + instantTime,
          e);
    }
  }

  /**
   * Updates the list of columns indexed with col stats index in Metadata table.
   * @param metaClient instance of {@link HoodieTableMetaClient} of interest.
   * @param columnsToIndex list of columns to index.
   */
  protected abstract void updateColumnsToIndexForColumnStats(HoodieTableMetaClient metaClient, List<String> columnsToIndex);

  /**
   * Finalize Write operation.
   * @param instantTime Instant Time
   * @param stats Hoodie Write Stat
   */
  protected void finalizeWrite(String instantTime, List<HoodieWriteStat> stats, HoodieWriteMetadata<O> result) {
    try {
      Instant start = Instant.now();
      table.finalizeWrite(context, instantTime, stats);
      result.setFinalizeDuration(Duration.between(start, Instant.now()));
    } catch (HoodieIOException ioe) {
      throw new HoodieCommitException("Failed to complete commit " + instantTime + " due to finalize errors.", ioe);
    }
  }

  /**
   * By default, return the writer schema in Write Config for storing in commit.
   */
  protected String getSchemaToStoreInCommit() {
    return config.getSchema();
  }

  protected abstract Iterator<List<WriteStatus>> handleInsert(String idPfx,
                                                              Iterator<HoodieRecord<T>> recordItr) throws Exception;

  protected abstract Iterator<List<WriteStatus>> handleUpdate(String partitionPath, String fileId,
                                                              long numUpdates,
                                                              Iterator<HoodieRecord<T>> recordItr) throws IOException;

  protected HoodieWriteMetadata<HoodieData<WriteStatus>> executeClustering(HoodieClusteringPlan clusteringPlan) {
    context.setJobStatus(this.getClass().getSimpleName(), "Clustering records for " + config.getTableName());
    HoodieInstant instant = ClusteringUtils.getRequestedClusteringInstant(instantTime, table.getActiveTimeline(),
        table.getMetaClient().getInstantGenerator()).get();
    // Mark instant as clustering inflight
    ClusteringUtils.transitionClusteringOrReplaceRequestedToInflight(instant, Option.empty(), table.getActiveTimeline());
    table.getMetaClient().reloadActiveTimeline();

    Option<HoodieSchema> schema;
    try {
      schema = new TableSchemaResolver(table.getMetaClient()).getTableSchemaIfPresent(false);
    } catch (Exception ex) {
      throw new HoodieSchemaException(ex);
    }
    ClusteringExecutionStrategy<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> strategy =
        (ClusteringExecutionStrategy<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>>)
            ReflectionUtils.loadClass(config.getClusteringExecutionStrategyClass(),
                new Class<?>[] {HoodieTable.class, HoodieEngineContext.class, HoodieWriteConfig.class}, table, context, config);
    HoodieWriteMetadata<HoodieData<WriteStatus>> writeMetadata = strategy.performClustering(clusteringPlan, schema.get(), instantTime);
    HoodieData<WriteStatus> writeStatusList = writeMetadata.getWriteStatuses();
    HoodieData<WriteStatus> statuses = updateIndex(writeStatusList, writeMetadata);
    statuses.persist(config.getString(WRITE_STATUS_STORAGE_LEVEL_VALUE), context, HoodieData.HoodieDataCacheKey.of(config.getBasePath(), instantTime));

    writeMetadata.setWriteStatuses(statuses);

    log.debug("Create place holder commit metadata for clustering with instant time {}", instantTime);
    HoodieCommitMetadata commitMetadata = CommitUtils.buildMetadata(Collections.emptyList(), Collections.emptyMap(),
        extraMetadata, operationType, schema.get().toString(), getCommitActionType());
    strategy.getDeletionVectorStateId().ifPresent(commitMetadata::setDeletionVectorStateId);
    writeMetadata.setCommitMetadata(Option.of(commitMetadata));

    return writeMetadata;
  }

  private HoodieData<WriteStatus> updateIndex(HoodieData<WriteStatus> writeStatuses, HoodieWriteMetadata<HoodieData<WriteStatus>> result) {
    Instant indexStartTime = Instant.now();
    // Update the index back
    HoodieData<WriteStatus> statuses = table.getIndex().updateLocation(writeStatuses, context, table, instantTime);
    result.setIndexUpdateDuration(Duration.between(indexStartTime, Instant.now()));
    result.setWriteStatuses(statuses);
    return statuses;
  }

  /**
   * Validate actions taken by clustering. In the first implementation, we validate at least one new file is written.
   * But we can extend this to add more validation. E.g. number of records read = number of records written etc.
   * We can also make these validations in BaseCommitActionExecutor to reuse pre-commit hooks for multiple actions.
   */
  private void validateWriteResult(HoodieClusteringPlan clusteringPlan, HoodieWriteMetadata<HoodieData<WriteStatus>> writeMetadata) {
    if (writeMetadata.getWriteStatuses().isEmpty()) {
      throw new HoodieClusteringException("Clustering plan produced 0 WriteStatus for " + instantTime
          + " #groups: " + clusteringPlan.getInputGroups().size() + " expected at least "
          + clusteringPlan.getInputGroups().stream().mapToInt(HoodieClusteringGroup::getNumOutputFileGroups).sum()
          + " write statuses");
    }
  }
}
