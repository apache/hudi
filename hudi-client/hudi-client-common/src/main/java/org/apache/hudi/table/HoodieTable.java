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

package org.apache.hudi.table;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.avro.model.HoodieCleanerPlan;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.avro.model.HoodieCompactionPlan;
import org.apache.hudi.avro.model.HoodieIndexCommitMetadata;
import org.apache.hudi.avro.model.HoodieIndexPlan;
import org.apache.hudi.avro.model.HoodieRestoreMetadata;
import org.apache.hudi.avro.model.HoodieRestorePlan;
import org.apache.hudi.avro.model.HoodieRollbackMetadata;
import org.apache.hudi.avro.model.HoodieRollbackPlan;
import org.apache.hudi.avro.model.HoodieSavepointMetadata;
import org.apache.hudi.client.transaction.TransactionManager;
import org.apache.hudi.common.FormatMetaColumn;
import org.apache.hudi.common.HoodiePendingRollbackInfo;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.ReaderContextFactory;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.ConsistencyGuard;
import org.apache.hudi.common.fs.ConsistencyGuard.FileVisibility;
import org.apache.hudi.common.fs.ConsistencyGuardConfig;
import org.apache.hudi.common.fs.FailSafeConsistencyGuard;
import org.apache.hudi.common.fs.OptimisticConsistencyGuard;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieIndexMetadata;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaComparatorForSchemaEvolution;
import org.apache.hudi.common.schema.HoodieSchemaCompatibility;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantFileNameGenerator;
import org.apache.hudi.common.table.timeline.InstantFileNameParser;
import org.apache.hudi.common.table.timeline.InstantGenerator;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.table.view.TableFileSystemView;
import org.apache.hudi.common.table.view.TableFileSystemView.BaseFileOnlyView;
import org.apache.hudi.common.table.view.TableFileSystemView.SliceView;
import org.apache.hudi.common.util.Functions;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.TablePathUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.common.util.collection.Triple;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieDuplicateDataFileDetectedException;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieInsertException;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.exception.HoodieUpsertException;
import org.apache.hudi.exception.SchemaCompatibilityException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.metadata.HoodieMetadataWriteUtils;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataWriter;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.table.action.bootstrap.HoodieBootstrapWriteMetadata;
import org.apache.hudi.table.marker.WriteMarkers;
import org.apache.hudi.table.marker.WriteMarkersFactory;
import org.apache.hudi.table.storage.HoodieLayoutFactory;
import org.apache.hudi.table.storage.HoodieStorageLayout;
import org.apache.hudi.util.CommonClientUtils;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy.EAGER;
import static org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy.LAZY;
import static org.apache.hudi.common.table.HoodieTableConfig.TABLE_METADATA_PARTITIONS;
import static org.apache.hudi.common.util.StringUtils.EMPTY_STRING;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.deleteMetadataPartition;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.deleteMetadataTable;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.getMetadataPartitionsNeedingWriteStatusTracking;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.metadataPartitionExists;

/**
 * Abstract implementation of a HoodieTable.
 *
 * @param <T> Sub type of HoodieRecordPayload
 * @param <I> Type of inputs
 * @param <K> Type of keys
 * @param <O> Type of outputs
 */
@Slf4j
public abstract class HoodieTable<T, I, K, O> implements Serializable {

  @Getter
  protected final HoodieWriteConfig config;
  @Getter
  protected final HoodieTableMetaClient metaClient;
  private transient HoodieIndex<?, ?> index;
  @Getter
  protected final TaskContextSupplier taskContextSupplier;
  private transient HoodieTableMetadata metadata;
  private transient HoodieStorageLayout storageLayout;
  @Getter
  private final InstantGenerator instantGenerator;
  @Getter
  private final InstantFileNameGenerator instantFileNameGenerator;
  @Getter
  private final InstantFileNameParser instantFileNameParser;
  @Getter
  private final boolean isMetadataTable;

  private transient FileSystemViewManager viewManager;
  protected final transient HoodieEngineContext context;

  protected HoodieTable(HoodieWriteConfig config, HoodieEngineContext context, HoodieTableMetaClient metaClient) {
    this.config = config;
    this.context = context;
    this.isMetadataTable = metaClient.isMetadataTable();
    this.instantGenerator = metaClient.getInstantGenerator();
    this.instantFileNameGenerator = metaClient.getInstantFileNameGenerator();
    this.instantFileNameParser = metaClient.getInstantFileNameParser();
    this.viewManager = getViewManager();
    this.metaClient = metaClient;
    this.taskContextSupplier = context.getTaskContextSupplier();
  }

  protected HoodieTable(HoodieWriteConfig config, HoodieEngineContext context, HoodieTableMetaClient metaClient, FileSystemViewManager viewManager, TaskContextSupplier supplier) {
    // TODO clean up constructors
    this.config = config;
    this.context = context;
    this.isMetadataTable = HoodieTableMetadata.isMetadataTable(config.getBasePath());
    this.instantGenerator = metaClient.getInstantGenerator();
    this.instantFileNameGenerator = metaClient.getInstantFileNameGenerator();
    this.instantFileNameParser = metaClient.getInstantFileNameParser();
    this.viewManager = viewManager;
    this.metaClient = metaClient;
    this.taskContextSupplier = supplier;
  }

  public HoodieTableVersion version() {
    return metaClient.getTableConfig().getTableVersion();
  }

  protected abstract HoodieIndex<?, ?> getIndex(HoodieWriteConfig config, HoodieEngineContext context);

  public synchronized FileSystemViewManager getViewManager() {
    if (null == viewManager) {
      viewManager = FileSystemViewManager.createViewManager(getContext(), config.getMetadataConfig(), config.getViewStorageConfig(), config.getCommonConfig(), unused -> getTableMetadata());
    }
    return viewManager;
  }

  /**
   * Upsert a batch of new records into Hoodie table at the supplied instantTime.
   * @param context    HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param records  hoodieRecords to upsert
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> upsert(HoodieEngineContext context, String instantTime, I records);

  /**
   * Insert a batch of new records into Hoodie table at the supplied instantTime.
   * @param context    HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param records  hoodieRecords to upsert
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> insert(HoodieEngineContext context, String instantTime, I records);

  /**
   * Bulk Insert a batch of new records into Hoodie table at the supplied instantTime.
   * @param context    HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param records  hoodieRecords to upsert
   * @param bulkInsertPartitioner User Defined Partitioner
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> bulkInsert(HoodieEngineContext context, String instantTime,
      I records, Option<BulkInsertPartitioner> bulkInsertPartitioner);

  /**
   * Deletes a list of {@link HoodieKey}s from the Hoodie table, at the supplied instantTime {@link HoodieKey}s will be
   * de-duped and non existent keys will be removed before deleting.
   *
   * @param context    HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param keys   {@link List} of {@link HoodieKey}s to be deleted
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> delete(HoodieEngineContext context, String instantTime, K keys);

  /**
   * Delete records from Hoodie table based on {@link HoodieKey} and {@link org.apache.hudi.common.model.HoodieRecordLocation} specified in
   * preppedRecords.
   *
   * @param context {@link HoodieEngineContext}.
   * @param instantTime Instant Time for the action.
   * @param preppedRecords Empty records with key and locator set.
   * @return {@link HoodieWriteMetadata}
   */
  public abstract HoodieWriteMetadata<O> deletePrepped(HoodieEngineContext context, String instantTime, I preppedRecords);

  /**
   * Deletes all data of partitions.
   * @param context HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param partitions {@link List} of partition to be deleted
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> deletePartitions(HoodieEngineContext context, String instantTime, List<String> partitions);

  /**
   * Upserts the given prepared records into the Hoodie table, at the supplied instantTime.
   * <p>
   * This implementation requires that the input records are already tagged, and de-duped if needed.
   * @param context    HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param preppedRecords  hoodieRecords to upsert
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> upsertPrepped(HoodieEngineContext context, String instantTime,
      I preppedRecords);

  /**
   * Inserts the given prepared records into the Hoodie table, at the supplied instantTime.
   * <p>
   * This implementation requires that the input records are already tagged, and de-duped if needed.
   * @param context    HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param preppedRecords  hoodieRecords to upsert
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> insertPrepped(HoodieEngineContext context, String instantTime,
      I preppedRecords);

  /**
   * Bulk Insert the given prepared records into the Hoodie table, at the supplied instantTime.
   * <p>
   * This implementation requires that the input records are already tagged, and de-duped if needed.
   * @param context    HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @param preppedRecords  hoodieRecords to upsert
   * @param bulkInsertPartitioner User Defined Partitioner
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> bulkInsertPrepped(HoodieEngineContext context, String instantTime,
      I preppedRecords, Option<BulkInsertPartitioner> bulkInsertPartitioner);

  /**
   * Replaces all the existing records and inserts the specified new records into Hoodie table at the supplied instantTime,
   * for the partition paths contained in input records.
   *
   * @param context HoodieEngineContext
   * @param instantTime Instant time for the replace action
   * @param records input records
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> insertOverwrite(HoodieEngineContext context, String instantTime, I records);

  /**
   * Delete all the existing records of the Hoodie table and inserts the specified new records into Hoodie table at the supplied instantTime,
   * for the partition paths contained in input records.
   *
   * @param context HoodieEngineContext
   * @param instantTime Instant time for the replace action
   * @param records input records
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> insertOverwriteTable(HoodieEngineContext context, String instantTime, I records);

  /**
   * Delete expired partition by config
   * @param context HoodieEngineContext
   * @param instantTime Instant Time for the action
   * @return HoodieWriteMetadata
   */
  public abstract HoodieWriteMetadata<O> managePartitionTTL(HoodieEngineContext context, String instantTime);

  /**
   * @return if the table is physically partitioned, based on the partition fields stored in the table config.
   */
  public boolean isPartitioned() {
    return getMetaClient().getTableConfig().isTablePartitioned();
  }

  public StorageConfiguration<?> getStorageConf() {
    return metaClient.getStorageConf();
  }

  public HoodieStorage getStorage() {
    return metaClient.getStorage();
  }

  /**
   * Get the view of the file system for this table.
   */
  public TableFileSystemView getFileSystemView() {
    return HoodieTableFileSystemView.fileListingBasedFileSystemView(getContext(), metaClient, getCompletedCommitsTimeline());
  }

  /**
   * Get the base file only view of the file system for this table.
   */
  public BaseFileOnlyView getBaseFileOnlyView() {
    return getViewManager().getFileSystemView(metaClient);
  }

  /**
   * Get the full view of the file system for this table.
   */
  public SliceView getSliceView() {
    return getViewManager().getFileSystemView(metaClient);
  }

  /**
   * Get complete view of the file system for this table with ability to force sync.
   */
  public SyncableFileSystemView getHoodieView() {
    return getViewManager().getFileSystemView(metaClient);
  }

  /**
   * Get only the completed (no-inflights) commit + deltacommit timeline.
   */
  public HoodieTimeline getCompletedCommitsTimeline() {
    return metaClient.getCommitsTimeline().filterCompletedInstants();
  }

  /**
   * Get only the completed (no-inflights) commit timeline.
   */
  public HoodieTimeline getCompletedCommitTimeline() {
    return metaClient.getCommitTimeline().filterCompletedInstants();
  }

  /**
   * Get only the inflights (no-completed) commit timeline.
   */
  public HoodieTimeline getPendingCommitsTimeline() {
    return metaClient.getCommitsTimeline().filterInflightsAndRequested();
  }

  /**
   * Get only the completed (no-inflights) clean timeline.
   */
  public HoodieTimeline getCompletedCleanTimeline() {
    return getActiveTimeline().getCleanerTimeline().filterCompletedInstants();
  }

  /**
   * Get clean timeline.
   */
  public HoodieTimeline getCleanTimeline() {
    return getActiveTimeline().getCleanerTimeline();
  }

  /**
   * Get rollback timeline.
   */
  public HoodieTimeline getRollbackTimeline() {
    return getActiveTimeline().getRollbackTimeline();
  }

  /**
   * Get restore timeline.
   */
  public HoodieTimeline getRestoreTimeline() {
    return getActiveTimeline().getRestoreTimeline();
  }

  /**
   * Get only the completed (no-inflights) savepoint timeline.
   */
  public HoodieTimeline getCompletedSavepointTimeline() {
    return getActiveTimeline().getSavePointTimeline().filterCompletedInstants();
  }

  /**
   * Get the list of savepoint timestamps in this table.
   */
  public Set<String> getSavepointTimestamps() {
    return getCompletedSavepointTimeline().getInstantsAsStream().map(HoodieInstant::requestedTime).collect(Collectors.toSet());
  }

  public HoodieActiveTimeline getActiveTimeline() {
    return metaClient.getActiveTimeline();
  }

  /**
   * Return the index.
   */
  public HoodieIndex<?, ?> getIndex() {
    if (index == null) {
      index = getIndex(config, context);
    }
    return index;
  }

  public HoodieStorageLayout getStorageLayout() {
    if (storageLayout == null) {
      storageLayout = HoodieLayoutFactory.createLayout(config);
    }
    return storageLayout;
  }

  /**
   * Schedule compaction for the instant time.
   *
   * @param context HoodieEngineContext
   * @param instantTime Instant Time for scheduling compaction
   * @param extraMetadata additional metadata to write into plan
   * @return
   */
  public abstract Option<HoodieCompactionPlan> scheduleCompaction(HoodieEngineContext context,
                                                                  String instantTime,
                                                                  Option<Map<String, String>> extraMetadata);

  /**
   * Run Compaction on the table. Compaction arranges the data so that it is optimized for data access.
   *
   * @param context               HoodieEngineContext
   * @param compactionInstantTime Instant Time
   */
  public abstract HoodieWriteMetadata<O> compact(HoodieEngineContext context,
                                                 String compactionInstantTime);

  /**
   * Schedule log compaction for the instant time.
   *
   * @param context HoodieEngineContext
   * @param instantTime Instant Time for scheduling log compaction
   * @param extraMetadata additional metadata to write into plan
   * @return
   */
  public Option<HoodieCompactionPlan> scheduleLogCompaction(HoodieEngineContext context,
                                                            String instantTime,
                                                            Option<Map<String, String>> extraMetadata) {
    throw new UnsupportedOperationException("Log compaction is not supported for this table type");
  }

  /**
   * Run Log Compaction on the table. Log Compaction arranges the data so that it is optimized for data access.
   *
   * @param context               HoodieEngineContext
   * @param logCompactionInstantTime Instant Time
   */
  public HoodieWriteMetadata<O> logCompact(HoodieEngineContext context,
                                           String logCompactionInstantTime) {
    throw new UnsupportedOperationException("Log compaction is not supported for this table type");
  }

  /**
   * Schedule clustering for the instant time.
   *
   * @param context HoodieEngineContext
   * @param instantTime Instant Time for scheduling clustering
   * @param extraMetadata additional metadata to write into plan
   * @return HoodieClusteringPlan, if there is enough data for clustering.
   */
  public abstract Option<HoodieClusteringPlan> scheduleClustering(HoodieEngineContext context,
                                                                  String instantTime,
                                                                  Option<Map<String, String>> extraMetadata);

  /**
   * Execute Clustering on the table. Clustering re-arranges the data so that it is optimized for data access.
   *
   * @param context HoodieEngineContext
   * @param clusteringInstantTime Instant Time
   */
  public abstract HoodieWriteMetadata<O> cluster(HoodieEngineContext context, String clusteringInstantTime);

  /**
   * Perform metadata/full bootstrap of a Hudi table.
   * @param context HoodieEngineContext
   * @param extraMetadata Additional Metadata for storing in commit file.
   * @return HoodieBootstrapWriteMetadata
   */
  public abstract HoodieBootstrapWriteMetadata<O> bootstrap(HoodieEngineContext context, Option<Map<String, String>> extraMetadata);

  /**
   * Perform rollback of bootstrap of a Hudi table.
   * @param context HoodieEngineContext
   */
  public abstract void rollbackBootstrap(HoodieEngineContext context, String instantTime);

  /**
   * Generates a cleaner plan if required.
   *
   * @param context       HoodieEngineContext
   * @param extraMetadata additional metadata to write into plan
   * @return HoodieCleanerPlan, if there is anything to clean.
   */
  public abstract Option<HoodieCleanerPlan> createCleanerPlan(HoodieEngineContext context,
                                                              Option<Map<String, String>> extraMetadata);

  /**
   * Executes a new clean action.
   *
   * @return information on cleaned file slices
   */
  @Deprecated
  public HoodieCleanMetadata clean(HoodieEngineContext context, String cleanInstantTime, boolean skipLocking) {
    return clean(context, cleanInstantTime);
  }

  /**
   * Executes a new clean action.
   *
   * @return information on cleaned file slices
   */
  public abstract HoodieCleanMetadata clean(HoodieEngineContext context, String cleanInstantTime);

  /**
   * Schedule rollback for the instant time.
   *
   * @param context HoodieEngineContext
   * @param instantTime Instant Time for scheduling rollback
   * @param instantToRollback instant to be rolled back
   * @param shouldRollbackUsingMarkers uses marker based rollback strategy when set to true. uses list based rollback when false.
   * @return HoodieRollbackPlan containing info on rollback.
   */
  public abstract Option<HoodieRollbackPlan> scheduleRollback(HoodieEngineContext context,
                                                              String instantTime,
                                                              HoodieInstant instantToRollback,
                                                              boolean skipTimelinePublish, boolean shouldRollbackUsingMarkers,
                                                              boolean isRestore);

  /**
   * Rollback the (inflight/committed) record changes with the given commit time.
   * <pre>
   *   Three steps:
   *   (1) Atomically unpublish this commit
   *   (2) clean indexing data
   *   (3) clean new generated parquet files.
   *   (4) Finally delete .commit or .inflight file, if deleteInstants = true
   * </pre>
   */
  public abstract HoodieRollbackMetadata rollback(HoodieEngineContext context,
                                                  String rollbackInstantTime,
                                                  HoodieInstant commitInstant,
                                                  boolean deleteInstants,
                                                  boolean skipLocking);

  /**
   * Schedules Indexing for the table to the given instant.
   *
   * @param context HoodieEngineContext
   * @param indexInstantTime Instant time for scheduling index action.
   * @param partitionsToIndex List of {@link MetadataPartitionType} that should be indexed.
   * @return HoodieIndexPlan containing metadata partitions and instant upto which they should be indexed.
   */
  public abstract Option<HoodieIndexPlan> scheduleIndexing(HoodieEngineContext context, String indexInstantTime,
                                                           List<MetadataPartitionType> partitionsToIndex,
                                                           List<String> partitionPaths);

  /**
   * Execute requested index action.
   *
   * @param context HoodieEngineContext
   * @param indexInstantTime Instant time for which index action was scheduled.
   * @return HoodieIndexCommitMetadata containing write stats for each metadata partition.
   */
  public abstract Option<HoodieIndexCommitMetadata> index(HoodieEngineContext context, String indexInstantTime);

  /**
   * Create a savepoint at the specified instant, so that the table can be restored
   * to this point-in-timeline later if needed.
   */
  public abstract HoodieSavepointMetadata savepoint(HoodieEngineContext context,
                                                    String instantToSavepoint,
                                                    String user,
                                                    String comment);

  /**
   * Restore the table to the given instant. Note that this is a admin table recovery operation
   * that would cause any running queries that are accessing file slices written after the instant to fail.
   */
  public abstract HoodieRestoreMetadata restore(HoodieEngineContext context,
                                                String restoreInstantTimestamp,
                                                String savepointToRestoreTimestamp);

  /**
   * Schedules Restore for the table to the given instant.
   */
  public abstract Option<HoodieRestorePlan> scheduleRestore(HoodieEngineContext context,
                                                    String restoreInstantTimestamp,
                                                    String savepointToRestoreTimestamp);

  public void rollbackInflightCompaction(HoodieInstant inflightInstant, TransactionManager transactionManager) {
    rollbackInflightCompaction(inflightInstant, s -> Option.empty(), transactionManager);
  }

  public void rollbackInflightLogCompaction(HoodieInstant inflightInstant, TransactionManager transactionManager) {
    rollbackInflightLogCompaction(inflightInstant, s -> Option.empty(), transactionManager);
  }

  /**
   * Rollback failed compactions. Inflight rollbacks for compactions revert the .inflight file
   * to the .requested file.
   *
   * @param inflightInstant Inflight Compaction Instant
   */
  public void rollbackInflightCompaction(HoodieInstant inflightInstant,
                                         Function<String, Option<HoodiePendingRollbackInfo>> getPendingRollbackInstantFunc,
                                         TransactionManager transactionManager) {
    ValidationUtils.checkArgument(inflightInstant.getAction().equals(HoodieTimeline.COMPACTION_ACTION));
    rollbackInflightInstant(inflightInstant, getPendingRollbackInstantFunc, transactionManager);
  }

  /**
   * Rollback inflight clustering instant to requested clustering instant
   *
   * @param inflightInstant               Inflight clustering instant
   * @param getPendingRollbackInstantFunc Function to get rollback instant
   */
  public void rollbackInflightClustering(HoodieInstant inflightInstant,
                                         Function<String, Option<HoodiePendingRollbackInfo>> getPendingRollbackInstantFunc,
                                         TransactionManager transactionManager) {
    rollbackInflightClustering(inflightInstant, getPendingRollbackInstantFunc, false, transactionManager);
  }

  /**
   * Rollback inflight clustering instant to requested clustering instant
   *
   * @param inflightInstant               Inflight clustering instant
   * @param getPendingRollbackInstantFunc Function to get rollback instant
   */
  public void rollbackInflightClustering(HoodieInstant inflightInstant,
                                         Function<String, Option<HoodiePendingRollbackInfo>> getPendingRollbackInstantFunc, boolean deleteInstants,
                                         TransactionManager transactionManager) {
    ValidationUtils.checkArgument(inflightInstant.getAction().equals(HoodieTimeline.CLUSTERING_ACTION)
        || inflightInstant.getAction().equals(HoodieTimeline.REPLACE_COMMIT_ACTION),
        String.format("Expected replace or clustering action instant but got %s", inflightInstant));
    rollbackInflightInstant(inflightInstant, getPendingRollbackInstantFunc, transactionManager);
    if (deleteInstants) {
      // above rollback would still keep requested in the timeline. so, lets delete it if if are looking to purge the pending clustering fully.
      getActiveTimeline().deletePending(instantGenerator.createNewInstant(HoodieInstant.State.REQUESTED, inflightInstant.getAction(), inflightInstant.requestedTime()));
    }
  }

  /**
   * Rollback inflight instant to requested instant
   *
   * @param inflightInstant               Inflight instant
   * @param getPendingRollbackInstantFunc Function to get rollback instant
   */
  void rollbackInflightInstant(HoodieInstant inflightInstant,
                               Function<String, Option<HoodiePendingRollbackInfo>> getPendingRollbackInstantFunc,
                               TransactionManager transactionManager) {
    // Retrieve the rollback information using the provided function.
    final Option<HoodiePendingRollbackInfo> rollbackInfo = getPendingRollbackInstantFunc.apply(inflightInstant.requestedTime());
    // If a rollback has not scheduled, schedule it.
    String instantTime;
    if (rollbackInfo.isEmpty()) {
      transactionManager.beginStateChange(Option.empty(), Option.empty());
      try {
        instantTime = getMetaClient().createNewInstantTime(false);
        scheduleRollback(context, instantTime, inflightInstant, false, config.shouldRollbackUsingMarkers(), false);
      } finally {
        transactionManager.endStateChange(Option.empty());
      }
    } else {
      instantTime = rollbackInfo.get().getRollbackInstant().requestedTime();
    }
    // Perform the rollback.
    rollback(context, instantTime, inflightInstant, false, false);
    // Revert the inflight instant to requested state in the timeline.
    getActiveTimeline().revertInstantFromInflightToRequested(inflightInstant);
  }

  /**
   * Rollback failed compactions. Inflight rollbacks for compactions revert the .inflight file
   * to the .requested file.
   *
   * @param inflightInstant Inflight Compaction Instant
   */
  public void rollbackInflightLogCompaction(HoodieInstant inflightInstant, Function<String, Option<HoodiePendingRollbackInfo>> getPendingRollbackInstantFunc,
                                            TransactionManager transactionManager) {
    transactionManager.beginStateChange(Option.empty(), Option.empty());
    final String commitTime;
    try {
      commitTime = getPendingRollbackInstantFunc.apply(inflightInstant.requestedTime()).map(entry
              -> entry.getRollbackInstant().requestedTime())
          .orElseGet(() -> getMetaClient().createNewInstantTime(false));
      scheduleRollback(context, commitTime, inflightInstant, false, config.shouldRollbackUsingMarkers(),
          false);
    } finally {
      transactionManager.endStateChange(Option.empty());
    }
    rollback(context, commitTime, inflightInstant, true, false);
  }

  /**
   * Finalize the written data onto storage. Perform any final cleanups.
   *
   * @param context HoodieEngineContext
   * @param stats   List of HoodieWriteStats
   * @throws HoodieIOException if some paths can't be finalized on storage
   */
  public void finalizeWrite(HoodieEngineContext context, String instantTs, List<HoodieWriteStat> stats) throws HoodieIOException {
    reconcileAgainstMarkers(context, instantTs, stats, config.getConsistencyGuardConfig().isConsistencyCheckEnabled(), config.shouldFailOnDuplicateDataFileDetection(),
        WriteMarkersFactory.get(config.getMarkersType(), this, instantTs));
  }

  private void deleteInvalidFilesByPartitions(HoodieEngineContext context, Map<String, List<Pair<String, String>>> invalidFilesByPartition) {
    // Now delete partially written files
    context.setJobStatus(this.getClass().getSimpleName(), "Delete invalid files generated during the write operation: " + config.getTableName());
    context.map(invalidFilesByPartition.values().stream()
            .flatMap(Collection::stream)
            .collect(Collectors.toList()),
        partitionFilePair -> {
          final HoodieStorage storage = metaClient.getStorage();
          log.info("Deleting invalid data file={}", partitionFilePair);
          // Delete
          try {
            StoragePath pathToDelete = new StoragePath(partitionFilePair.getValue());
            boolean deletionSuccess = storage.deleteFile(pathToDelete);
            if (!deletionSuccess && storage.exists(pathToDelete)) {
              throw new HoodieIOException("Failed to delete invalid path during marker reconciliaton " + pathToDelete);
            }
          } catch (FileNotFoundException fnfe) {
            // no op
          } catch (IOException e) {
            throw new HoodieIOException(e.getMessage(), e);
          }
          return true;
        }, config.getFinalizeWriteParallelism());
  }

  /**
   * Returns the possible invalid data file name with given marker files.
   * A marked file under the meta folder is never one: its writer owns it once the instant commits.
   */
  protected Set<String> getInvalidDataPaths(WriteMarkers markers) throws IOException {
    return markers.createdAndMergedDataPaths(context, config.getFinalizeWriteParallelism()).stream()
        .filter(path -> !TablePathUtils.isRelativePathUnderMetaFolder(path))
        .collect(Collectors.toSet());
  }

  /**
   * Reconciles WriteStats and marker files to detect and safely delete duplicate data files created because of Spark
   * retries.
   *
   * @param context HoodieEngineContext
   * @param instantTs Instant Timestamp
   * @param stats Hoodie Write Stat
   * @param consistencyCheckEnabled Consistency Check Enabled
   * @throws HoodieIOException
   */
  void reconcileAgainstMarkers(HoodieEngineContext context,
                               String instantTs,
                               List<HoodieWriteStat> stats,
                               boolean consistencyCheckEnabled,
                               boolean shouldFailOnDuplicateDataFileDetection,
                               WriteMarkers markers) throws HoodieIOException {
    try {
      // Reconcile marker and data files with WriteStats so that partially written data-files due to failed
      // (but succeeded on retry) tasks are removed.
      String basePath = getMetaClient().getBasePath().toString();

      if (!markers.doesMarkerDirExist()) {
        // can happen if it was an empty write say.
        return;
      }

      // Ignores log file appended for update, since they are already fail-safe.
      // but new created log files should be included.
      Set<String> invalidDataPaths = getInvalidDataPaths(markers);
      Set<String> validDataPaths = stats.stream()
          .map(HoodieWriteStat::getPath)
          .collect(Collectors.toSet());
      Set<String> validCdcDataPaths = stats.stream()
          .map(HoodieWriteStat::getCdcStats)
          .filter(Objects::nonNull)
          .flatMap(cdcStat -> cdcStat.keySet().stream())
          .collect(Collectors.toSet());

      // Contains list of partially created files. These needs to be cleaned up.
      invalidDataPaths.removeAll(validDataPaths);
      invalidDataPaths.removeAll(validCdcDataPaths);

      if (!invalidDataPaths.isEmpty()) {
        if (shouldFailOnDuplicateDataFileDetection) {
          throw new HoodieDuplicateDataFileDetectedException("Duplicate data files detected " + invalidDataPaths);
        }

        log.info("Removing duplicate files created due to task retries before committing. Paths={}", invalidDataPaths);
        Map<String, List<Pair<String, String>>> invalidPathsByPartition = invalidDataPaths.stream()
            .map(dp ->
                Pair.of(new StoragePath(basePath, dp).getParent().toString(),
                    new StoragePath(basePath, dp).toString()))
            .collect(Collectors.groupingBy(Pair::getKey));

        // Ensure all files in delete list is actually present. This is mandatory for an eventually consistent FS.
        // Otherwise, we may miss deleting such files. If files are not found even after retries, fail the commit
        if (consistencyCheckEnabled) {
          // This will either ensure all files to be deleted are present.
          waitForAllFiles(context, invalidPathsByPartition, FileVisibility.APPEAR);
        }

        // Now delete partially written files
        context.setJobStatus(this.getClass().getSimpleName(), "Delete all partially written files: " + config.getTableName());
        deleteInvalidFilesByPartitions(context, invalidPathsByPartition);

        // Now ensure the deleted files disappear
        if (consistencyCheckEnabled) {
          // This will either ensure all files to be deleted are absent.
          waitForAllFiles(context, invalidPathsByPartition, FileVisibility.DISAPPEAR);
        }
      }
    } catch (IOException ioe) {
      throw new HoodieIOException(ioe.getMessage(), ioe);
    }
  }

  /**
   * Ensures all files passed either appear or disappear.
   *
   * @param context HoodieEngineContext
   * @param groupByPartition Files grouped by partition
   * @param visibility Appear/Disappear
   */
  private void waitForAllFiles(HoodieEngineContext context, Map<String, List<Pair<String, String>>> groupByPartition, FileVisibility visibility) {
    // This will either ensure all files to be deleted are present.
    context.setJobStatus(this.getClass().getSimpleName(), "Wait for all files to appear/disappear: " + config.getTableName());
    boolean checkPassed =
        context.map(new ArrayList<>(groupByPartition.entrySet()), partitionWithFileList -> waitForCondition(partitionWithFileList.getKey(),
            partitionWithFileList.getValue().stream(), visibility), config.getFinalizeWriteParallelism())
            .stream().allMatch(x -> x);
    if (!checkPassed) {
      throw new HoodieIOException("Consistency check failed to ensure all files " + visibility);
    }
  }

  private boolean waitForCondition(String partitionPath, Stream<Pair<String, String>> partitionFilePaths, FileVisibility visibility) {
    final HoodieStorage storage = metaClient.getRawStorage();
    List<String> fileList = partitionFilePaths.map(Pair::getValue).collect(Collectors.toList());
    try {
      getConsistencyGuard(storage, config.getConsistencyGuardConfig())
          .waitTill(partitionPath, fileList, visibility);
    } catch (IOException | TimeoutException ioe) {
      log.error("Got exception while waiting for files to show up", ioe);
      return false;
    }
    return true;
  }

  /**
   * Instantiate {@link ConsistencyGuard} based on configs.
   * <p>
   * Default consistencyGuard class is {@link OptimisticConsistencyGuard}.
   */
  public static ConsistencyGuard getConsistencyGuard(HoodieStorage storage,
                                                     ConsistencyGuardConfig consistencyGuardConfig)
      throws IOException {
    try {
      return consistencyGuardConfig.shouldEnableOptimisticConsistencyGuard()
          ? new OptimisticConsistencyGuard(storage, consistencyGuardConfig)
          : new FailSafeConsistencyGuard(storage, consistencyGuardConfig);
    } catch (Throwable e) {
      throw new IOException("Could not load ConsistencyGuard ", e);
    }
  }

  /**
   * Ensure that the current writerSchema is compatible with the latest schema of this dataset.
   *
   * When inserting/updating data, we read records using the last used schema and convert them to the
   * GenericRecords with writerSchema. Hence, we need to ensure that this conversion can take place without errors.
   */
  public void validateSchema() throws HoodieUpsertException, HoodieInsertException {
    validateSchema(WriteOperationType.UNKNOWN);
  }

  /**
   * Same as {@link #validateSchema()}, for a write of the given operation type. The type of an ordering field is not
   * checked for {@link WriteOperationType#INSERT_OVERWRITE_TABLE}, which replaces every file group of the table, so
   * no record of the old type is read with records of the new type.
   *
   * @param operationType the type of the write operation
   */
  public void validateSchema(WriteOperationType operationType) throws HoodieUpsertException, HoodieInsertException {
    validateFormatMetaColumnNames();
    boolean checkCompatibility = config.shouldValidateAvroSchema() || !config.shouldAllowAutoEvolutionColumnDrop();
    List<String> orderingFields = operationType == WriteOperationType.INSERT_OVERWRITE_TABLE
        ? Collections.emptyList()
        : getOrderingFieldsWithImmutableType();
    validateWriterSchema(checkCompatibility, orderingFields);
  }

  /**
   * Validates the writer schema of a write against the latest schema of this dataset.
   *
   * @param checkCompatibility whether the writer schema is checked for compatibility, including the columns with a
   *                           secondary index
   * @param orderingFields     the ordering fields whose type must not change
   */
  private void validateWriterSchema(boolean checkCompatibility, List<String> orderingFields) throws SchemaCompatibilityException {
    if ((!checkCompatibility && orderingFields.isEmpty())
        || getActiveTimeline().getCommitsTimeline().filterCompletedInstants().empty()
        || StringUtils.isNullOrEmpty(config.getSchema())
    ) {
      // Check not required
      return;
    }

    try {
      TableSchemaResolver schemaResolver = new TableSchemaResolver(getMetaClient());
      Option<HoodieSchema> existingTableSchemaOpt = schemaResolver.getTableSchemaIfPresent(false);
      if (existingTableSchemaOpt.isEmpty()) {
        return;
      }

      HoodieSchema writerSchema = HoodieSchemaUtils.createHoodieWriteSchema(config.getSchema(), false);
      HoodieSchema tableSchema = HoodieSchemaUtils.addMetadataFields(existingTableSchemaOpt.get());
      if (checkCompatibility) {
        HoodieSchemaCompatibility.checkSchemaCompatible(tableSchema, writerSchema, config.shouldValidateAvroSchema(),
            config.shouldAllowAutoEvolutionColumnDrop(), getDropPartitionColNames());

        // Check secondary index column compatibility
        Option<HoodieIndexMetadata> indexMetadata = metaClient.getIndexMetadata();
        if (indexMetadata.isPresent()) {
          validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata.get());
        }
      }

      // The type of an ordering field is checked regardless of the column drop config, against the schema that is
      // committed, which differs from the writer schema when the write schema is overridden, e.g. by MERGE INTO
      if (!orderingFields.isEmpty()) {
        String committedSchemaStr = config.getWriteSchema();
        HoodieSchema committedSchema = StringUtils.isNullOrEmpty(committedSchemaStr) || committedSchemaStr.equals(config.getSchema())
            ? writerSchema
            : HoodieSchemaUtils.createHoodieWriteSchema(committedSchemaStr, false);
        validateOrderingFieldSchemaEvolution(tableSchema, committedSchema, orderingFields, true);
      }
    } catch (SchemaCompatibilityException e) {
      throw e;
    } catch (Exception e) {
      throw new SchemaCompatibilityException("Failed to read schema/check compatibility for base path " + metaClient.getBasePath(), e);
    }
  }

  /**
   * Ensure that the current writerSchema, the new schema of an explicit schema change such as {@code ALTER TABLE},
   * does not evolve, rename or drop a column that has a secondary index, and does not change the type of an
   * ordering field.
   *
   * Unlike {@link #validateSchema()}, the writerSchema is not checked for compatibility with the latest schema of
   * this dataset: a schema change renames or drops columns on purpose. So this check does not depend on
   * {@link HoodieWriteConfig#SCHEMA_ALLOW_AUTO_EVOLUTION_COLUMN_DROP} or {@link HoodieWriteConfig#AVRO_SCHEMA_VALIDATE_ENABLE}.
   */
  public void validateAlterSchema() throws SchemaCompatibilityException {
    if (StringUtils.isNullOrEmpty(config.getSchema())) {
      // Check not required
      return;
    }
    validateSchemaChange(() -> HoodieSchema.parse(config.getSchema()));
  }

  /**
   * Same as {@link #validateAlterSchema()}, with the new schema of the schema change passed in instead of
   * taken from the write config.
   *
   * @param newSchema the schema of the table after the schema change
   */
  public void validateAlterSchema(HoodieSchema newSchema) throws SchemaCompatibilityException {
    validateSchemaChange(() -> newSchema);
  }

  /**
   * Implements {@link #validateAlterSchema()} and {@link #validateAlterSchema(HoodieSchema)}. The new schema is only
   * obtained once the check is known to be required.
   *
   * @param newSchemaSupplier supplies the schema of the table after the schema change
   */
  private void validateSchemaChange(Supplier<HoodieSchema> newSchemaSupplier) throws SchemaCompatibilityException {
    Lazy<HoodieSchema> newSchema = Lazy.lazily(newSchemaSupplier);
    List<FormatMetaColumn> columns = metaClient.getTableFormat().getFormatMetaColumns();
    if (!columns.isEmpty()) {
      FormatMetaColumn.validateSchema(newSchema.get(), columns);
    }
    Option<HoodieIndexMetadata> indexMetadata = metaClient.getIndexMetadata();
    List<String> orderingFields = getOrderingFieldsWithImmutableType();
    if ((indexMetadata.isEmpty() && orderingFields.isEmpty())
        || getActiveTimeline().getCommitsTimeline().filterCompletedInstants().empty()
    ) {
      // Check not required
      return;
    }

    try {
      TableSchemaResolver schemaResolver = new TableSchemaResolver(getMetaClient());
      Option<HoodieSchema> existingTableSchemaOpt = schemaResolver.getTableSchemaIfPresent(false);
      if (existingTableSchemaOpt.isEmpty()) {
        return;
      }

      HoodieSchema writerSchema = HoodieSchemaUtils.addMetadataFields(newSchema.get());
      HoodieSchema tableSchema = HoodieSchemaUtils.addMetadataFields(existingTableSchemaOpt.get());
      if (indexMetadata.isPresent()) {
        validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata.get(), false);
      }
      validateOrderingFieldSchemaEvolution(tableSchema, writerSchema, orderingFields, false);
    } catch (SchemaCompatibilityException e) {
      throw e;
    } catch (Exception e) {
      throw new SchemaCompatibilityException("Failed to read schema/check compatibility for base path " + metaClient.getBasePath(), e);
    }
  }

  private void validateFormatMetaColumnNames() {
    List<FormatMetaColumn> columns = metaClient.getTableFormat().getFormatMetaColumns();
    if (!columns.isEmpty() && !StringUtils.isNullOrEmpty(config.getSchema())) {
      FormatMetaColumn.validateSchema(HoodieSchema.parse(config.getSchema()), columns);
    }
  }

  /**
   * Returns the ordering fields whose type must not change. There are none under commit time ordering, which
   * never compares ordering values. A table of a version before {@link HoodieTableVersion#EIGHT} may have no merge
   * mode in its table config, which is then inferred the same way as the file group reader does.
   */
  private List<String> getOrderingFieldsWithImmutableType() {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    RecordMergeMode recordMergeMode = tableConfig.getRecordMergeMode();
    HoodieTableVersion tableVersion = tableConfig.getTableVersion();
    if (tableVersion.lesserThan(HoodieTableVersion.EIGHT)) {
      Triple<RecordMergeMode, String, String> mergingConfigs = HoodieTableConfig.inferMergingConfigsForPreV9Table(
          recordMergeMode, tableConfig.getPayloadClass(), tableConfig.getRecordMergeStrategyId(),
          tableConfig.getOrderingFieldsStr().orElse(null), tableVersion);
      recordMergeMode = mergingConfigs.getLeft();
    }
    return recordMergeMode == RecordMergeMode.COMMIT_TIME_ORDERING
        ? Collections.emptyList()
        : tableConfig.getOrderingFields();
  }

  /**
   * Same as {@link #validateOrderingFieldSchemaEvolution(HoodieSchema, HoodieSchema, List, boolean)}, with ordering
   * fields allowed to be missing from the writer schema.
   */
  static void validateOrderingFieldSchemaEvolution(
      HoodieSchema tableSchema,
      HoodieSchema writerSchema,
      List<String> orderingFields) throws SchemaCompatibilityException {
    validateOrderingFieldSchemaEvolution(tableSchema, writerSchema, orderingFields, true);
  }

  /**
   * Validates that the type of an ordering field does not change. The file group reader compares the ordering
   * values of records written before and after a schema change, which requires them to have the same type.
   *
   * <p>A change of nullability is allowed. An ordering field missing from the table schema is not checked.
   *
   * @param tableSchema the current table schema
   * @param writerSchema the new writer schema
   * @param orderingFields the ordering fields of the table, which may be nested fields in dot notation
   * @param allowMissingFields whether an ordering field may be missing from the writer schema. A writer may omit
   *                           columns, while a schema change that renames or drops an ordering field would let a
   *                           later schema change add it back with another type.
   * @throws SchemaCompatibilityException if the type of an ordering field changes, or if an ordering field is
   *                                      missing from the writer schema and that is not allowed
   */
  static void validateOrderingFieldSchemaEvolution(
      HoodieSchema tableSchema,
      HoodieSchema writerSchema,
      List<String> orderingFields,
      boolean allowMissingFields) throws SchemaCompatibilityException {
    for (String orderingField : orderingFields) {
      Option<Pair<String, HoodieSchemaField>> tableFieldOpt = HoodieSchemaUtils.getNestedField(tableSchema, orderingField);
      if (tableFieldOpt.isEmpty()) {
        continue;
      }
      Option<Pair<String, HoodieSchemaField>> writerFieldOpt = HoodieSchemaUtils.getNestedField(writerSchema, orderingField);
      if (writerFieldOpt.isEmpty()) {
        if (allowMissingFields) {
          continue;
        }
        throw new SchemaCompatibilityException(String.format("Ordering field '%s' cannot be renamed or dropped.", orderingField));
      }
      HoodieSchema tableFieldType = tableFieldOpt.get().getRight().schema().getNonNullType();
      HoodieSchema writerFieldType = writerFieldOpt.get().getRight().schema().getNonNullType();
      if (!isSameOrderingFieldType(tableFieldType, writerFieldType)) {
        throw new SchemaCompatibilityException(String.format(
            "Ordering field '%s' cannot change type from '%s' to '%s'. "
            + "The type of an ordering field cannot be changed after the table is created.",
            orderingField, toTypeName(tableFieldType), toTypeName(writerFieldType)));
      }
    }
  }

  /**
   * Compares the types, including logical types and their parameters, but not custom properties or docs.
   */
  private static boolean isSameOrderingFieldType(HoodieSchema tableFieldType, HoodieSchema writerFieldType) {
    if (tableFieldType.getType() != writerFieldType.getType()) {
      return false;
    }
    switch (tableFieldType.getType()) {
      case DECIMAL:
        // Whether a decimal is stored as bytes or as fixed does not affect its values
        HoodieSchema.Decimal tableDecimal = (HoodieSchema.Decimal) tableFieldType;
        HoodieSchema.Decimal writerDecimal = (HoodieSchema.Decimal) writerFieldType;
        return tableDecimal.getPrecision() == writerDecimal.getPrecision() && tableDecimal.getScale() == writerDecimal.getScale();
      case FIXED:
        // The name of a fixed type does not affect its values
        return tableFieldType.getFixedSize() == writerFieldType.getFixedSize();
      default:
        return HoodieSchemaComparatorForSchemaEvolution.schemaEquals(tableFieldType, writerFieldType);
    }
  }

  /**
   * Renders a type for an error message, e.g. {@code int}, {@code decimal(10,2)} or {@code timestamp-micros}.
   */
  private static String toTypeName(HoodieSchema schema) {
    if (schema.getType() == HoodieSchemaType.DECIMAL) {
      HoodieSchema.Decimal decimal = (HoodieSchema.Decimal) schema;
      return String.format("decimal(%d,%d)", decimal.getPrecision(), decimal.getScale());
    }
    if (schema.getAvroSchema().getLogicalType() != null) {
      return schema.getAvroSchema().getLogicalType().getName();
    }
    if (schema.getType() == HoodieSchemaType.FIXED) {
      return String.format("fixed(%d)", schema.getFixedSize());
    }
    if (schema.getType() == HoodieSchemaType.ENUM) {
      return "enum";
    }
    if (schema.getType().isComplex()) {
      return schema.toString();
    }
    return schema.getType().name().toLowerCase(Locale.ROOT);
  }

  /**
   * Same as {@link #validateSecondaryIndexSchemaEvolution(HoodieSchema, HoodieSchema, HoodieIndexMetadata, boolean)},
   * with secondary index columns allowed to be missing from the writer schema.
   */
  static void validateSecondaryIndexSchemaEvolution(
      HoodieSchema tableSchema,
      HoodieSchema writerSchema,
      HoodieIndexMetadata indexMetadata) throws SchemaCompatibilityException {
    validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata, true);
  }

  /**
   * Validates that columns with secondary indexes are not evolved in an incompatible way.
   *
   * @param tableSchema the current table schema
   * @param writerSchema the new writer schema
   * @param indexMetadata the index metadata containing all index definitions
   * @param allowMissingColumns whether a secondary index column may be missing from the writer schema
   * @throws SchemaCompatibilityException if a secondary index column has incompatible evolution
   */
  static void validateSecondaryIndexSchemaEvolution(
      HoodieSchema tableSchema,
      HoodieSchema writerSchema,
      HoodieIndexMetadata indexMetadata,
      boolean allowMissingColumns) throws SchemaCompatibilityException {
    
    // Filter for secondary index definitions
    List<HoodieIndexDefinition> secondaryIndexDefs = indexMetadata.getIndexDefinitions().values().stream()
        .filter(indexDef -> MetadataPartitionType.fromPartitionPath(indexDef.getIndexName()).equals(MetadataPartitionType.SECONDARY_INDEX))
        .collect(Collectors.toList());
    
    if (secondaryIndexDefs.isEmpty()) {
      return;
    }
    
    // Create a map from source field to index name for efficient lookup
    Map<String, String> columnToIndexName = new HashMap<>();
    for (HoodieIndexDefinition indexDef : secondaryIndexDefs) {
      String indexName = indexDef.getIndexName();
      for (String sourceField : indexDef.getSourceFields()) {
        // Note: If a column is part of multiple indexes, this will use the last one
        // This is fine since we just need any index name for error reporting
        columnToIndexName.put(sourceField, indexName);
      }
    }
    
    // Check each indexed column for schema evolution
    for (Map.Entry<String, String> entry : columnToIndexName.entrySet()) {
      String columnName = entry.getKey();
      String indexName = entry.getValue();

      Option<HoodieSchemaField> tableFieldOpt = tableSchema.getField(columnName);
      
      if (tableFieldOpt.isEmpty()) {
        // This shouldn't happen as indexed columns should exist in table schema
        log.warn("Secondary index '{}' references non-existent column: {}", indexName, columnName);
        continue;
      }

      HoodieSchemaField tableField = tableFieldOpt.get();

      // Use HoodieSchemaCompatibility's field lookup logic to handle aliases
      HoodieSchemaField writerField = HoodieSchemaCompatibility.lookupWriterField(writerSchema, tableField);
      
      if (writerField == null && !allowMissingColumns) {
        throw new SchemaCompatibilityException(String.format(
            "Column '%s' has secondary index '%s' and cannot be renamed or dropped. "
            + "Please drop the secondary index before renaming or dropping the column.",
            columnName, indexName));
      }

      // A change of nullability, custom properties or docs is safe from SI perspective
      if (writerField != null && !HoodieSchemaComparatorForSchemaEvolution.schemaEquals(
          tableField.schema().getNonNullType(), writerField.schema().getNonNullType())) {
        String errorMessage = String.format(
            "Column '%s' has secondary index '%s' and cannot evolve from schema '%s' to '%s'. "
            + "Please drop the secondary index before changing the column type.",
            columnName, indexName, tableField.schema(), writerField.schema());
        throw new SchemaCompatibilityException(errorMessage);
      }
    }
  }

  public void validateUpsertSchema() throws HoodieUpsertException {
    if (isMetadataTable) {
      return;
    }
    // validate only for data table.
    try {
      validateSchema();
    } catch (HoodieException e) {
      throw new HoodieUpsertException("Failed upsert schema compatibility check", e);
    }
  }

  public void validateInsertSchema() throws HoodieInsertException {
    validateInsertSchema(WriteOperationType.UNKNOWN);
  }

  /**
   * Same as {@link #validateInsertSchema()}, for an insert of the given operation type, see
   * {@link #validateSchema(WriteOperationType)}.
   *
   * @param operationType the type of the write operation
   */
  public void validateInsertSchema(WriteOperationType operationType) throws HoodieInsertException {
    if (isMetadataTable) {
      return;
    }
    // validate only for data table
    try {
      validateSchema(operationType);
    } catch (HoodieException e) {
      throw new HoodieInsertException("Failed insert schema compatibility check", e);
    }
  }

  /**
   * Validates the writer schema of a delete, which is committed as the table schema. Only the type of the ordering
   * fields is checked, see {@link #validateOrderingFieldSchemaEvolution(HoodieSchema, HoodieSchema, List)}, so that
   * a delete cannot commit another type of an ordering field. The compatibility checks of {@link #validateSchema()}
   * are not run for a delete.
   */
  public void validateDeleteSchema() throws HoodieUpsertException {
    if (isMetadataTable) {
      return;
    }
    // validate only for data table
    try {
      validateWriterSchema(false, getOrderingFieldsWithImmutableType());
    } catch (HoodieException e) {
      throw new HoodieUpsertException("Failed delete schema compatibility check", e);
    }
  }

  public HoodieFileFormat getBaseFileFormat() {
    return CommonClientUtils.getBaseFileFormat(config, metaClient.getTableConfig());
  }

  public Option<HoodieFileFormat> getPartitionMetafileFormat() {
    return metaClient.getTableConfig().getPartitionMetafileFormat();
  }

  public String getBaseFileExtension() {
    return getBaseFileFormat().getFileExtension();
  }

  public boolean requireSortedRecords() {
    return getBaseFileFormat() == HoodieFileFormat.HFILE
        || getMetaClient().getTableConfig().isLSMTreeStorageLayout();
  }

  public HoodieEngineContext getContext() {
    // This is to handle scenarios where this is called at the executor tasks which do not have access
    // to engine context, and it ends up being null (as its not serializable and marked transient here).
    return context == null ? new HoodieLocalEngineContext(metaClient.getStorageConf()) : context;
  }

  /**
   * Get Table metadata writer.
   *
   * @param triggeringInstantTimestamp - The instant that is triggering this metadata write
   * @return instance of {@link HoodieTableMetadataWriter}
   */
  public final Option<HoodieTableMetadataWriter> getMetadataWriter(String triggeringInstantTimestamp) {
    return getMetadataWriter(triggeringInstantTimestamp, false, true);
  }

  /**
   * Get Table metadata writer.
   *
   * @param triggeringInstantTimestamp - The instant that is triggering this metadata write
   * @return instance of {@link HoodieTableMetadataWriter}
   */
  public final Option<HoodieTableMetadataWriter> getMetadataWriter(String triggeringInstantTimestamp, boolean streamingWrites, boolean autoDetectAndDeleteMetadataPartitions) {
    return getMetadataWriter(triggeringInstantTimestamp, EAGER, streamingWrites, autoDetectAndDeleteMetadataPartitions);
  }

  /**
   * Gets the metadata writer for async indexer.
   *
   * @param triggeringInstantTimestamp The instant that is triggering this metadata write.
   * @return An instance of {@link HoodieTableMetadataWriter}.
   */
  public Option<HoodieTableMetadataWriter> getIndexingMetadataWriter(String triggeringInstantTimestamp) {
    return getMetadataWriter(triggeringInstantTimestamp, LAZY, false, false);
  }

  /**
   * Get Table metadata writer.
   * <p>
   * Note:
   * Get the metadata writer for the conf. If the metadata table doesn't exist,
   * this wil trigger the creation of the table and the initial bootstrapping.
   * Since this call is under the transaction lock, other concurrent writers
   * are blocked from doing the similar initial metadata table creation and
   * the bootstrapping.
   *
   * @param triggeringInstantTimestamp The instant that is triggering this metadata write
   * @param failedWritesCleaningPolicy Cleaning policy on failed writes
   * @param streamingWrites            Whether streaming write is enabled
   * @param autoDetectAndDeleteMetadataPartitions true when metadata partitions could be deleted based on incoming write config properties.
   * @return instance of {@link HoodieTableMetadataWriter}
   */
  protected Option<HoodieTableMetadataWriter> getMetadataWriter(
      String triggeringInstantTimestamp,
      HoodieFailedWritesCleaningPolicy failedWritesCleaningPolicy,
      boolean streamingWrites,
      boolean autoDetectAndDeleteMetadataPartitions) {
    // Each engine is expected to override this and
    // provide the actual metadata writer, if enabled.
    return Option.empty();
  }

  /**
   * Deletes the metadata table if the writer disables metadata table with hoodie.metadata.enable=false.
   * This operation is a no-op if hoodie.metadata.auto.delete.partitions is set to false.
   */
  public void maybeDeleteMetadataTable() {
    if (!config.isAutoDeleteMdtPartitionsEnabled()) {
      return;
    }
    if (shouldExecuteMetadataTableDeletion()) {
      try {
        log.info("Deleting metadata table because it is disabled in writer.");
        deleteMetadataTable(config.getBasePath(), context);
      } catch (HoodieMetadataException e) {
        throw new HoodieException("Failed to delete metadata table.", e);
      }
    }
  }

  /**
   * Deletes the metadata partition if the writer disables any metadata index.
   * This operation is a no-op if hoodie.metadata.auto.delete.partitions is set to false.
   */
  public void deleteMetadataIndexIfNecessary() {
    if (!config.isAutoDeleteMdtPartitionsEnabled()) {
      return;
    }
    Stream.of(MetadataPartitionType.getValidValues(metaClient.getTableConfig().getTableVersion())).forEach(partitionType -> {
      if (shouldDeleteMetadataPartition(partitionType)) {
        try {
          log.info("Deleting metadata partition because it is disabled in writer: {}", partitionType.name());
          if (metadataPartitionExists(metaClient.getBasePath(), context, partitionType.getPartitionPath())) {
            deleteMetadataPartition(metaClient.getBasePath(), context, partitionType.getPartitionPath());
          }
          if (partitionType == MetadataPartitionType.COLUMN_STATS) {
            // delete index definition as well
            HoodieMetadataWriteUtils.deleteColumnStatsIndexDefinition(getMetaClient());
          }
          clearMetadataTablePartitionsConfig(Option.of(partitionType), false);
        } catch (HoodieMetadataException e) {
          throw new HoodieException("Failed to delete metadata partition: " + partitionType.name(), e);
        }
      }
    });
  }

  private boolean shouldDeleteMetadataPartition(MetadataPartitionType partitionType) {
    // Only delete metadata table partition when all the following conditions are met:
    // (1) This is data table.
    // (2) This metadata partition does NOT exist on storage.
    // (3) The completed metadata partitions in table config contains this partition.
    // NOTE: Inflight metadata partitions are not considered as they could have been inflight due to async indexer.
    if (isMetadataTable() || !config.isMetadataTableEnabled()) {
      return false;
    }
    boolean metadataIndexDisabled = isMetadataIndexDisabled(partitionType);
    return metadataIndexDisabled && metaClient.getTableConfig().getMetadataPartitions().contains(partitionType.getPartitionPath());
  }

  private boolean isMetadataIndexDisabled(MetadataPartitionType partitionType) {
    boolean metadataIndexDisabled;
    switch (partitionType) {
      // NOTE: FILES partition type is always considered in sync with hoodie.metadata.enable.
      //       It cannot be the case that metadata is enabled but FILES is disabled.
      case COLUMN_STATS:
        metadataIndexDisabled = !config.isMetadataColumnStatsIndexEnabled();
        break;
      case BLOOM_FILTERS:
        metadataIndexDisabled = !config.isMetadataBloomFilterIndexEnabled();
        break;
      case RECORD_INDEX:
        metadataIndexDisabled = !config.isGlobalRecordLevelIndexEnabled() && !config.isRecordLevelIndexEnabled();
        break;
      // PARTITION_STATS should have same behavior as COLUMN_STATS
      case PARTITION_STATS:
        metadataIndexDisabled = !config.isPartitionStatsIndexEnabled();
        break;
      // Expression and Secondary index can be in different partitions for different keys,
      // and do not delete unless DROP INDEX is called.
      case EXPRESSION_INDEX:
      case SECONDARY_INDEX:
        metadataIndexDisabled = !partitionType.isMetadataPartitionAvailable(metaClient);
        break;
      default:
        log.debug("Not a valid metadata partition type: {}", partitionType.name());
        return false;
    }
    return metadataIndexDisabled;
  }

  private boolean shouldExecuteMetadataTableDeletion() {
    // Only execute metadata table deletion when all the following conditions are met
    // (1) This is data table
    // (2) Metadata table is disabled in HoodieWriteConfig for the writer
    // (3) if mdt is already enabled.
    return !metaClient.isMetadataTable()
        && !config.isMetadataTableEnabled()
        && !metaClient.getTableConfig().getMetadataPartitions().isEmpty();
  }

  /**
   * Clears hoodie.table.metadata.partitions in hoodie.properties
   */
  private void clearMetadataTablePartitionsConfig(Option<MetadataPartitionType> partitionType, boolean clearAll) {
    Set<String> partitions = metaClient.getTableConfig().getMetadataPartitions();
    if (clearAll && partitions.size() > 0) {
      log.info("Clear hoodie.table.metadata.partitions in hoodie.properties");
      metaClient.getTableConfig().setValue(TABLE_METADATA_PARTITIONS.key(), EMPTY_STRING);
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), metaClient.getTableConfig().getProps());
    } else if (partitionType.isPresent() && partitions.remove(partitionType.get().getPartitionPath())) {
      metaClient.getTableConfig().setValue(HoodieTableConfig.TABLE_METADATA_PARTITIONS.key(), String.join(",", partitions));
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), metaClient.getTableConfig().getProps());
    }
  }

  public HoodieTableMetadata getTableMetadata() {
    if (metadata == null) {
      metadata = refreshAndGetTableMetadata();
    }
    return metadata;
  }

  public HoodieTableMetadata refreshAndGetTableMetadata() {
    HoodieMetadataConfig metadataConfig = HoodieMetadataConfig.newBuilder()
        .fromProperties(config.getMetadataConfig().getProps())
        .build();
    return metaClient.getTableFormat().getMetadataFactory().create(context, metaClient.getStorage(), metadataConfig, config.getBasePath());
  }

  /**
   * When {@link HoodieTableConfig#POPULATE_META_FIELDS} is enabled,
   * we need to track written records within WriteStatus in two cases:
   * <ol>
   *   <li> When the HoodieIndex being used is not implicit with storage
   *   <li> If any of the metadata table partitions (record index, etc) which require written record tracking are enabled
   * </ol>
   */
  public boolean shouldTrackSuccessRecords() {
    return config.populateMetaFields()
        && (!getIndex().isImplicitWithStorage()
        || getMetadataPartitionsNeedingWriteStatusTracking(config.getMetadataConfig(), getMetaClient()));
  }

  public Runnable getPreExecuteRunnable() {
    return Functions.noop();
  }

  private Set<String> getDropPartitionColNames() {
    boolean shouldDropPartitionColumns = metaClient.getTableConfig().shouldDropPartitionColumns();
    if (!shouldDropPartitionColumns) {
      return Collections.emptySet();
    }
    Option<String[]> partitionFields = metaClient.getTableConfig().getPartitionFields();
    if (!partitionFields.isPresent()) {
      return Collections.emptySet();
    }
    return new HashSet<>(Arrays.asList(partitionFields.get()));
  }

  public ReaderContextFactory<T> getReaderContextFactoryForWrite() {
    // question: should we just return null when context is serialized as null? the mismatch reader context would throw anyway.
    return (ReaderContextFactory<T>) getContext().getReaderContextFactoryForWrite(metaClient, config.getRecordMerger().getRecordType(),
        config.getProps());
  }

  /**
   * Returns the record context used by the write path.
   */
  public RecordContext<?> getRecordContextForWrite() {
    return getReaderContextFactoryForWrite().getContext().getRecordContext();
  }
}
