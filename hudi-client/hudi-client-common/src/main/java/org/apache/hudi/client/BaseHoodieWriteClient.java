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

package org.apache.hudi.client;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.avro.model.HoodieIndexCommitMetadata;
import org.apache.hudi.avro.model.HoodieIndexPlan;
import org.apache.hudi.avro.model.HoodieRestoreMetadata;
import org.apache.hudi.avro.model.HoodieRestorePlan;
import org.apache.hudi.avro.model.HoodieRollbackMetadata;
import org.apache.hudi.callback.common.WriteStatusValidator;
import org.apache.hudi.client.bootstrap.ZeroCopyBootstrapPartitionRegistrar;
import org.apache.hudi.client.embedded.EmbeddedTimelineService;
import org.apache.hudi.client.heartbeat.WriterHeartbeatUtils;
import org.apache.hudi.client.transaction.TransactionManager;
import org.apache.hudi.client.transaction.TransactionUtils;
import org.apache.hudi.client.validator.PreWriteValidatorUtils;
import org.apache.hudi.common.HoodiePendingRollbackInfo;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.ActionType;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodiePreWriteCleanerPolicy;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.model.TableServiceType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.Type;
import org.apache.hudi.common.schema.internal.action.InternalSchemaChangeApplier;
import org.apache.hudi.common.schema.internal.action.TableChange;
import org.apache.hudi.common.schema.internal.convert.InternalSchemaConverter;
import org.apache.hudi.common.schema.internal.io.FileBasedInternalSchemaStorageManager;
import org.apache.hudi.common.schema.internal.utils.AvroSchemaEvolutionUtils;
import org.apache.hudi.common.schema.internal.utils.InternalSchemaUtils;
import org.apache.hudi.common.schema.internal.utils.SchemaChangeUtils;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstant.State;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimeGenerator;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.util.CleanerUtils;
import org.apache.hudi.common.util.ClusteringUtils;
import org.apache.hudi.common.util.CommitUtils;
import org.apache.hudi.common.util.Functions;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieArchivalConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieCommitException;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.exception.HoodieRestoreException;
import org.apache.hudi.exception.HoodieRollbackException;
import org.apache.hudi.exception.HoodieSavepointException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.keygen.KeyGenUtils;
import org.apache.hudi.keygen.constant.KeyGeneratorType;
import org.apache.hudi.metadata.HoodieMetadataWriteUtils;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.HoodieTableMetadataWriter;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.metrics.HoodieMetrics;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.BulkInsertPartitioner;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.table.action.bootstrap.HoodieBootstrapWriteMetadata;
import org.apache.hudi.table.action.commit.BaseWriteHelper;
import org.apache.hudi.table.action.commit.CommitMetadataResolverFactory;
import org.apache.hudi.table.action.restore.RestoreUtils;
import org.apache.hudi.table.action.savepoint.SavepointHelpers;
import org.apache.hudi.table.marker.WriteMarkersFactory;
import org.apache.hudi.table.upgrade.SupportsUpgradeDowngrade;
import org.apache.hudi.table.upgrade.UpgradeDowngrade;
import org.apache.hudi.util.CommonClientUtils;

import com.codahale.metrics.Timer;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

import static org.apache.hudi.common.model.HoodieCommitMetadata.SCHEMA_KEY;
import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN_OR_EQUALS;
import static org.apache.hudi.metadata.HoodieTableMetadata.getMetadataTableBasePath;

/**
 * Abstract Write Client providing functionality for performing commit, index updates and rollback
 * Reused for regular write operations like upsert/insert/bulk-insert as well as bootstrap
 *
 * @param <T> Type of data
 * @param <I> Type of inputs
 * @param <K> Type of keys
 * @param <O> Type of outputs
 */
@Slf4j
public abstract class BaseHoodieWriteClient<T, I, K, O> extends BaseHoodieClient implements RunsTableService {

  protected static final String LOOKUP_STR = "lookup";
  private static final long serialVersionUID = 1L;

  @Getter
  private final transient HoodieIndex<?, ?> index;
  private final SupportsUpgradeDowngrade upgradeDowngradeHelper;
  @Getter
  @Setter
  private transient WriteOperationType operationType;
  // The operation type of each instant started by preWrite, since table services and other writes of
  // this client can run between a write and its commit
  private final transient Map<String, WriteOperationType> operationTypesByInstant = new ConcurrentHashMap<>();

  protected transient Timer.Context writeTimer = null;

  protected Option<Pair<HoodieInstant, Map<String, String>>> lastCompletedTxnAndMetadata = Option.empty();
  protected Set<String> pendingInflightAndRequestedInstants = Collections.emptySet();

  @Getter
  protected BaseHoodieTableServiceClient<?, ?, O> tableServiceClient;

  /**
   * Create a write client, with new hudi index.
   * @param context HoodieEngineContext
   * @param writeConfig instance of HoodieWriteConfig
   * @param upgradeDowngradeHelper engine-specific instance of {@link SupportsUpgradeDowngrade}
   */
  @Deprecated
  public BaseHoodieWriteClient(HoodieEngineContext context,
                               HoodieWriteConfig writeConfig,
                               SupportsUpgradeDowngrade upgradeDowngradeHelper) {
    this(context, writeConfig, Option.empty(), upgradeDowngradeHelper);
  }

  /**
   * Create a write client, allows to specify all parameters.
   *
   * @param context         HoodieEngineContext
   * @param writeConfig     instance of HoodieWriteConfig
   * @param timelineService Timeline Service that runs as part of write client.
   */
  @Deprecated
  public BaseHoodieWriteClient(HoodieEngineContext context,
                               HoodieWriteConfig writeConfig,
                               Option<EmbeddedTimelineService> timelineService,
                               SupportsUpgradeDowngrade upgradeDowngradeHelper) {
    super(context, writeConfig, timelineService);
    this.index = createIndex(writeConfig);
    this.upgradeDowngradeHelper = upgradeDowngradeHelper;
    this.metrics.emitVersionMetrics();
    this.metrics.emitIndexTypeMetrics(config.getIndexType().ordinal());
  }

  @VisibleForTesting
  BaseHoodieWriteClient(HoodieEngineContext context,
                        HoodieWriteConfig writeConfig,
                        Option<EmbeddedTimelineService> timelineService,
                        SupportsUpgradeDowngrade upgradeDowngradeHelper,
                        TransactionManager transactionManager,
                        TimeGenerator timeGenerator) {
    super(context, writeConfig, timelineService, transactionManager, timeGenerator);
    this.index = createIndex(writeConfig);
    this.upgradeDowngradeHelper = upgradeDowngradeHelper;
    this.metrics.emitIndexTypeMetrics(config.getIndexType().ordinal());
  }

  protected abstract HoodieIndex<?, ?> createIndex(HoodieWriteConfig writeConfig);

  /**
   * Commit changes performed at the given instantTime marker.
   */
  public boolean commit(String instantTime, O writeStatuses) {
    return commit(instantTime, writeStatuses, Option.empty());
  }

  /**
   *
   * Commit changes performed at the given instantTime marker.
   */
  public boolean commit(String instantTime, O writeStatuses, Option<Map<String, String>> extraMetadata) {
    HoodieTableMetaClient metaClient = createMetaClient(false);
    String actionType = metaClient.getCommitActionType();
    return commit(instantTime, writeStatuses, extraMetadata, actionType, Collections.emptyMap());
  }

  public boolean commit(String instantTime, O writeStatuses, Option<Map<String, String>> extraMetadata,
                        String commitActionType, Map<String, List<String>> partitionToReplacedFileIds) {
    return commit(instantTime, writeStatuses, extraMetadata, commitActionType, partitionToReplacedFileIds,
        Option.empty(), Option.empty());
  }

  public abstract boolean commit(String instantTime, O writeStatuses, Option<Map<String, String>> extraMetadata,
                                 String commitActionType, Map<String, List<String>> partitionToReplacedFileIds,
                                 Option<BiConsumer<HoodieTableMetaClient, HoodieCommitMetadata>> extraPreCommitFunc,
                                 Option<WriteStatusValidator> writeStatusValidatorOpt);

  public boolean commitStats(String instantTime, List<HoodieWriteStat> stats, Option<Map<String, String>> extraMetadata,
                             String commitActionType) {
    return commitStats(instantTime, stats, extraMetadata, commitActionType, Collections.emptyMap(), Option.empty());
  }

  public boolean commitStats(String instantTime, List<HoodieWriteStat> stats,
                             Option<Map<String, String>> extraMetadata,
                             String commitActionType, Map<String, List<String>> partitionToReplaceFileIds,
                             Option<BiConsumer<HoodieTableMetaClient, HoodieCommitMetadata>> extraPreCommitFunc) {
    return commitStats(instantTime, new TableWriteStats(stats), extraMetadata, commitActionType, partitionToReplaceFileIds, extraPreCommitFunc,
        false, Option.empty());
  }

  public boolean commitStats(String instantTime, TableWriteStats tableWriteStats,
                             Option<Map<String, String>> extraMetadata,
                             String commitActionType, Map<String, List<String>> partitionToReplaceFileIds,
                             Option<BiConsumer<HoodieTableMetaClient, HoodieCommitMetadata>> extraPreCommitFunc,
                             boolean skipStreamingWritesToMetadataTable,
                             Option<HoodieTable> hoodieTableOpt) {
    try {
      return commitStatsAndRunPostCommit(instantTime, tableWriteStats, extraMetadata, commitActionType, partitionToReplaceFileIds,
          extraPreCommitFunc, skipStreamingWritesToMetadataTable, hoodieTableOpt);
    } finally {
      operationTypesByInstant.remove(instantTime);
    }
  }

  private boolean commitStatsAndRunPostCommit(String instantTime, TableWriteStats tableWriteStats,
                                              Option<Map<String, String>> extraMetadata,
                                              String commitActionType, Map<String, List<String>> partitionToReplaceFileIds,
                                              Option<BiConsumer<HoodieTableMetaClient, HoodieCommitMetadata>> extraPreCommitFunc,
                                              boolean skipStreamingWritesToMetadataTable,
                                              Option<HoodieTable> hoodieTableOpt) {
    // Skip the empty commit if not allowed
    if (!config.allowEmptyCommit() && tableWriteStats.isEmptyDataTableWriteStats()) {
      return true;
    }
    extraMetadata = updateExtraMetadata(extraMetadata);
    log.info("Committing {} action {}", instantTime, commitActionType);
    // Create a Hoodie table which encapsulated the commits and files visible
    HoodieTable table = hoodieTableOpt.orElseGet(() -> createTable(config));
    HoodieCommitMetadata metadata = CommitMetadataResolverFactory.get(
            table.getMetaClient().getTableConfig().getTableVersion(), config.getEngineType(),
            table.getMetaClient().getTableType(), commitActionType)
        .reconcileMetadataForMissingFiles(config, context, table, instantTime,
            CommitUtils.buildMetadata(tableWriteStats.getDataTableWriteStats(), partitionToReplaceFileIds,
                extraMetadata, operationTypesByInstant.getOrDefault(instantTime, operationType), config.getWriteSchema(), commitActionType));
    HoodieInstant inflightInstant = table.getMetaClient().createNewInstant(State.INFLIGHT, commitActionType, instantTime);
    WriterHeartbeatUtils.abortIfHeartbeatExpired(instantTime, table, heartbeatClient, config);
    this.txnManager.beginStateChange(Option.of(inflightInstant),
        lastCompletedTxnAndMetadata.isPresent() ? Option.of(lastCompletedTxnAndMetadata.get().getLeft()) : Option.empty());
    try {
      preCommit(table, metadata);
      if (config.shouldWriteUpdatesAsDeletesAndInserts() && HoodieTimeline.DELTA_COMMIT_ACTION.equals(commitActionType)) {
        BaseWriteHelper.validateNoCompactionRequestedAfterDeletes(createMetaClient(true), instantTime, metadata);
      }
      if (extraPreCommitFunc.isPresent()) {
        extraPreCommitFunc.get().accept(table.getMetaClient(), metadata);
      }
      commit(table, commitActionType, instantTime, metadata, tableWriteStats, skipStreamingWritesToMetadataTable);
      log.info("Committed {}", instantTime);
    } catch (IOException e) {
      throw new HoodieCommitException("Failed to complete commit " + config.getBasePath() + " at time " + instantTime, e);
    } finally {
      this.txnManager.endStateChange(Option.of(inflightInstant));
      releaseResources(instantTime);
    }

    // trigger clean and archival.
    // Each internal call should ensure to lock if required.
    boolean postCommitStatus = true;
    HoodieTimer postCommitTimer = HoodieTimer.start();
    try {
      postCommit(table, metadata, instantTime, commitActionType, extraMetadata);
      mayBeCleanAndArchive(table);
      runTableServicesInline(table, metadata, extraMetadata);
    } catch (Exception e) {
      postCommitStatus = false;
      if (config.canIgnorePostCommitFailures()) {
        LOG.error("Ignoring exception during post-commit or inline table service processing", e);
      } else {
        throw e;
      }
    } finally {
      long duration = postCommitTimer.endTimer();
      metrics.updatePostCommitMetrics(postCommitStatus, duration);
    }

    emitCommitMetrics(instantTime, metadata, commitActionType);
    return true;
  }

  protected void commit(HoodieTable table,
                        String commitActionType,
                        String instantTime,
                        HoodieCommitMetadata metadata,
                        TableWriteStats tableWriteStats,
                        boolean skipStreamingWritesToMetadataTable) throws IOException {
    log.info("Committing {} action {}", instantTime, commitActionType);
    HoodieActiveTimeline activeTimeline = table.getActiveTimeline();
    // Finalize write
    finalizeWrite(table, instantTime, tableWriteStats.getDataTableWriteStats());
    // do save internal schema to support Implicitly add columns in write process
    if (!metadata.getExtraMetadata().containsKey(SerDeHelper.LATEST_SCHEMA)
        && metadata.getExtraMetadata().containsKey(SCHEMA_KEY) && table.getConfig().getSchemaEvolutionEnable()) {
      saveInternalSchema(table, instantTime, metadata);
    }
    // update Metadata table
    writeToMetadataTable(skipStreamingWritesToMetadataTable, table, instantTime, tableWriteStats.getMetadataTableWriteStats(), metadata);
    activeTimeline.saveAsComplete(false,
        table.getMetaClient().createNewInstant(HoodieInstant.State.INFLIGHT, commitActionType, instantTime), Option.of(metadata),
        completedInstant -> table.getMetaClient().getTableFormat().commit(metadata, completedInstant, getEngineContext(), table.getMetaClient(), table.getViewManager())
    );
    // update cols to Index as applicable
    HoodieMetadataWriteUtils.updateColsToIndex(table, config, metadata, commitActionType,
        (Functions.Function2<HoodieTableMetaClient, List<String>, Void>) (metaClient, columnsToIndex) -> {
          updateColumnsToIndexWithColStats(metaClient, columnsToIndex);
          return null;
        });
  }

  protected void writeToMetadataTable(boolean skipStreamingWritesToMetadataTable,
                                      HoodieTable table,
                                      String instantTime,
                                      List<HoodieWriteStat> partialMetadataTableWriteStats,
                                      HoodieCommitMetadata metadata) {
    if (config.isMetadataTableEnabled()) {
      writeTableMetadata(table, instantTime, metadata);
    }
  }

  // Save internal schema
  private void saveInternalSchema(HoodieTable table, String instantTime, HoodieCommitMetadata metadata) {
    TableSchemaResolver schemaUtil = new TableSchemaResolver(table.getMetaClient());
    String historySchemaStr = schemaUtil.getTableHistorySchemaStrFromCommitMetadata().orElse("");
    FileBasedInternalSchemaStorageManager schemasManager = new FileBasedInternalSchemaStorageManager(table.getMetaClient());
    if (!historySchemaStr.isEmpty() || Boolean.parseBoolean(config.getString(HoodieCommonConfig.RECONCILE_SCHEMA.key()))) {
      InternalSchema internalSchema;
      HoodieSchema schema = HoodieSchemaUtils.createHoodieWriteSchema(config.getSchema(), config.allowOperationMetadataField());
      if (historySchemaStr.isEmpty()) {
        internalSchema = SerDeHelper.fromJson(config.getInternalSchema()).orElseGet(() -> InternalSchemaConverter.convert(schema));
        internalSchema.setSchemaId(Long.parseLong(instantTime));
      } else {
        internalSchema = InternalSchemaUtils.searchSchema(Long.parseLong(instantTime),
            SerDeHelper.parseSchemas(historySchemaStr));
      }
      InternalSchema evolvedSchema = AvroSchemaEvolutionUtils.reconcileSchema(schema, internalSchema,
          config.getBooleanOrDefault(HoodieCommonConfig.SET_NULL_FOR_MISSING_COLUMNS),
          SchemaChangeUtils.parseTimestampLogicalTypeOverrides(
              config.getStringOrDefault(HoodieCommonConfig.TIMESTAMP_LOGICAL_TYPE_OVERRIDES)));
      if (evolvedSchema.equals(internalSchema)) {
        metadata.addMetadata(SerDeHelper.LATEST_SCHEMA, SerDeHelper.toJson(evolvedSchema));
        //TODO save history schema by metaTable
        schemasManager.persistHistorySchemaStr(instantTime, historySchemaStr.isEmpty() ? SerDeHelper.inheritSchemas(evolvedSchema, "") : historySchemaStr);
      } else {
        evolvedSchema.setSchemaId(Long.parseLong(instantTime));
        String newSchemaStr = SerDeHelper.toJson(evolvedSchema);
        metadata.addMetadata(SerDeHelper.LATEST_SCHEMA, newSchemaStr);
        schemasManager.persistHistorySchemaStr(instantTime, SerDeHelper.inheritSchemas(evolvedSchema, historySchemaStr));
      }
      // update SCHEMA_KEY
      metadata.addMetadata(SCHEMA_KEY, InternalSchemaConverter.convert(evolvedSchema, schema.getFullName()).toString());
    }
  }

  protected HoodieTable createTableAndValidate(HoodieWriteConfig writeConfig,
                                               BiFunction<HoodieWriteConfig, HoodieEngineContext, HoodieTable> createTableFn) {
    HoodieTable table = createTableFn.apply(writeConfig, context);
    CommonClientUtils.validateTableVersion(table.getMetaClient().getTableConfig(), writeConfig);
    return table;
  }

  @FunctionalInterface
  protected interface TriFunction<T, U, V, R> {
    R apply(T t, U u, V v);
  }

  protected HoodieTable createTableAndValidate(HoodieWriteConfig writeConfig,
                                               HoodieTableMetaClient metaClient,
                                               TriFunction<HoodieWriteConfig, HoodieEngineContext,
                                                   HoodieTableMetaClient, HoodieTable> createTableFn) {
    HoodieTable table = createTableFn.apply(writeConfig, context, metaClient);
    CommonClientUtils.validateTableVersion(table.getMetaClient().getTableConfig(), writeConfig);
    return table;
  }

  protected abstract HoodieTable<T, I, K, O> createTable(HoodieWriteConfig config);

  protected abstract HoodieTable<T, I, K, O> createTable(HoodieWriteConfig config, HoodieTableMetaClient metaClient);

  void emitCommitMetrics(String instantTime, HoodieCommitMetadata metadata, String actionType) {
    if (writeTimer != null) {
      long durationInMs = metrics.getDurationInMs(writeTimer.stop());
      // instantTime could be a non-standard value, so use `parseDateFromInstantTimeSafely`
      // e.g. INIT_INSTANT_TS, METADATA_BOOTSTRAP_INSTANT_TS and FULL_BOOTSTRAP_INSTANT_TS in HoodieTimeline
      TimelineUtils.parseDateFromInstantTimeSafely(instantTime).ifPresent(parsedInstant ->
          metrics.updateCommitMetrics(parsedInstant.getTime(), durationInMs, metadata, actionType)
      );
      writeTimer = null;
    }
  }

  /**
   * Any pre-commit actions like conflict resolution goes here.
   * @param commitTable the table the commit was prepared with, created before the transaction started.
   * @param metadata commit metadata for which pre commit is being invoked.
   */
  protected void preCommit(HoodieTable commitTable, HoodieCommitMetadata metadata) {
    // Create a Hoodie table after startTxn which encapsulated the commits and files visible.
    // Important to create this after the lock to ensure the latest commits show up in the timeline without need for reload.
    // Only conflict resolution, rolling metadata and the check of registered partitions read the timeline of this table.
    boolean readsTimeline = config.needResolveWriteConflict(metadata.getOperationType(), commitTable.isMetadataTable(), config,
        commitTable.getMetaClient().getTableConfig()) || (!commitTable.isMetadataTable() && !config.getRollingMetadataKeys().isEmpty())
        || commitTable.getMetaClient().getTableConfig().isRegisterOnlyBootstrapEnabled();
    HoodieTable table = readsTimeline ? createTable(config) : commitTable;
    resolveWriteConflict(table, metadata, this.pendingInflightAndRequestedInstants);
    ZeroCopyBootstrapPartitionRegistrar.validateWrite(table.getMetaClient(), config, metadata);

    // Merge rolling metadata after conflict resolution, still within the lock
    mergeRollingMetadata(table, metadata);
  }

  /**
   * Filter out HoodieRecords that already exists in the output folder. This is useful in deduplication.
   *
   * @param hoodieRecords Input Hoodie records.
   * @return A subset of hoodieRecords, with existing records filtered out.
   */
  public abstract I filterExists(I hoodieRecords);

  /**
   * Main API to run bootstrap to hudi.
   */
  public void bootstrap(Option<Map<String, String>> extraMetadata) {
    if (config.getWriteConcurrencyMode().supportsMultiWriter()) {
      throw new HoodieException("Cannot bootstrap the table in multi-writer mode");
    }
    validateRegisterOnlyBootstrapConfig();
    HoodieTable<T, I, K, O> table = initTable(WriteOperationType.UPSERT, Option.ofNullable(HoodieTimeline.METADATA_BOOTSTRAP_INSTANT_TS));
    if (!(ZeroCopyBootstrapPartitionRegistrar.isRegisterOnlySelector(config)
        && !table.getMetaClient().getCommitsTimeline().filterCompletedInstants().findInstantsAfter(HoodieTimeline.FULL_BOOTSTRAP_INSTANT_TS).empty())) {
      // Registering more partitions into a table with data keeps its metadata table.
      tableServiceClient.rollbackFailedBootstrap();
    }
    registerOnlyBootstrapPartitions(table.bootstrap(context, extraMetadata), extraMetadata);
  }

  /**
   * Checks the write config of a register-only bootstrap. Call before {@link #initTable}, which initializes the metadata
   * table with the configured indexes: an unsupported one would then stay in the table, and fail every retry.
   */
  protected void validateRegisterOnlyBootstrapConfig() {
    if (ZeroCopyBootstrapPartitionRegistrar.isRegisterOnlySelector(config)) {
      HoodieTableMetaClient metaClient = createMetaClient(false);
      ZeroCopyBootstrapPartitionRegistrar.validateOnlyFilesMetadataPartition(metaClient);
      ZeroCopyBootstrapPartitionRegistrar.validateWriteConfig(config, metaClient);
    }
  }

  /**
   * Checks that the write schema can be committed to the table as an insert would.
   */
  public void validateInsertSchema(HoodieTableMetaClient metaClient) {
    createTable(config, metaClient).validateInsertSchema();
  }

  /**
   * Registers in place the partitions bootstrap selected for {@link org.apache.hudi.client.bootstrap.BootstrapMode#REGISTER_ONLY}.
   */
  protected void registerOnlyBootstrapPartitions(HoodieBootstrapWriteMetadata<?> bootstrapResult, Option<Map<String, String>> extraMetadata) {
    if (bootstrapResult != null && bootstrapResult.getRegisterOnlyPartitions() != null && !bootstrapResult.getRegisterOnlyPartitions().isEmpty()) {
      ZeroCopyBootstrapPartitionRegistrar.register(this, Option.ofNullable(config.getBootstrapSourceBasePath()),
          bootstrapResult.getRegisterOnlyPartitions(), extraMetadata);
    }
  }

  /**
   * Upsert a batch of new records into Hoodie table at the supplied instantTime.
   *
   * @param records hoodieRecords to upsert
   * @param instantTime Instant time of the commit
   * @return WriteStatus to inspect errors and counts
   */
  public abstract O upsert(I records, final String instantTime);

  /**
   * Upserts the given prepared records into the Hoodie table, at the supplied instantTime.
   * <p>
   * This implementation requires that the input records are already tagged, and de-duped if needed.
   *
   * @param preppedRecords Prepared HoodieRecords to upsert
   * @param instantTime Instant time of the commit
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public abstract O upsertPreppedRecords(I preppedRecords, final String instantTime);

  /**
   * Inserts the given HoodieRecords, into the table. This API is intended to be used for normal writes.
   * <p>
   * This implementation skips the index check and is able to leverage benefits such as small file handling/blocking
   * alignment, as with upsert(), by profiling the workload
   *
   * @param records HoodieRecords to insert
   * @param instantTime Instant time of the commit
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public abstract O insert(I records, final String instantTime);

  /**
   * Inserts the given prepared records into the Hoodie table, at the supplied instantTime.
   * <p>
   * This implementation skips the index check, skips de-duping and is able to leverage benefits such as small file
   * handling/blocking alignment, as with insert(), by profiling the workload. The prepared HoodieRecords should be
   * de-duped if needed.
   *
   * @param preppedRecords HoodieRecords to insert
   * @param instantTime Instant time of the commit
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public abstract O insertPreppedRecords(I preppedRecords, final String instantTime);

  /**
   * Loads the given HoodieRecords, as inserts into the table. This is suitable for doing big bulk loads into a Hoodie
   * table for the very first time (e.g: converting an existing table to Hoodie).
   * <p>
   * This implementation uses sortBy (which does range partitioning based on reservoir sampling) and attempts to control
   * the numbers of files with less memory compared to the {@link BaseHoodieWriteClient#insert(I, String)}
   *
   * @param records HoodieRecords to insert
   * @param instantTime Instant time of the commit
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public abstract O bulkInsert(I records, final String instantTime);

  /**
   * Loads the given HoodieRecords, as inserts into the table. This is suitable for doing big bulk loads into a Hoodie
   * table for the very first time (e.g: converting an existing table to Hoodie).
   * <p>
   * This implementation uses sortBy (which does range partitioning based on reservoir sampling) and attempts to control
   * the numbers of files with less memory compared to the {@link BaseHoodieWriteClient#insert(I, String)}. Optionally
   * it allows users to specify their own partitioner. If specified then it will be used for repartitioning records. See
   * {@link BulkInsertPartitioner}.
   *
   * @param records HoodieRecords to insert
   * @param instantTime Instant time of the commit
   * @param userDefinedBulkInsertPartitioner If specified then it will be used to partition input records before they are inserted
   * into hoodie.
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public abstract O bulkInsert(I records, final String instantTime,
                               Option<BulkInsertPartitioner> userDefinedBulkInsertPartitioner);

  /**
   * Loads the given HoodieRecords, as inserts into the table. This is suitable for doing big bulk loads into a Hoodie
   * table for the very first time (e.g: converting an existing table to Hoodie). The input records should contain no
   * duplicates if needed.
   * <p>
   * This implementation uses sortBy (which does range partitioning based on reservoir sampling) and attempts to control
   * the numbers of files with less memory compared to the {@link BaseHoodieWriteClient#insert(I, String)}. Optionally
   * it allows users to specify their own partitioner. If specified then it will be used for repartitioning records. See
   * {@link BulkInsertPartitioner}.
   *
   * @param preppedRecords HoodieRecords to insert
   * @param instantTime Instant time of the commit
   * @param bulkInsertPartitioner If specified then it will be used to partition input records before they are inserted
   * into hoodie.
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public abstract O bulkInsertPreppedRecords(I preppedRecords, final String instantTime,
                                             Option<BulkInsertPartitioner> bulkInsertPartitioner);

  /**
   * Deletes a list of {@link HoodieKey}s from the Hoodie table, at the supplied instantTime {@link HoodieKey}s will be
   * de-duped and non-existent keys will be removed before deleting.
   *
   * @param keys        {@link List} of {@link HoodieKey}s to be deleted
   * @param instantTime Commit time handle
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public abstract O delete(K keys, final String instantTime);

  /**
   * Delete records from Hoodie table based on {@link HoodieKey} and {@link org.apache.hudi.common.model.HoodieRecordLocation} specified in
   * preppedRecords.
   *
   * @param preppedRecords Empty records with key and locator set.
   * @param instantTime Commit time handle.
   * @return Collection of WriteStatus to inspect errors and counts.
   */
  public abstract O deletePrepped(I preppedRecords, final String instantTime);

  /**
   * Common method containing steps to be performed before write (upsert/insert/...)
   * @param instantTime
   * @param writeOperationType
   * @param metaClient
   */
  public void preWrite(String instantTime, WriteOperationType writeOperationType,
                       HoodieTableMetaClient metaClient) {
    preWrite(instantTime, writeOperationType, metaClient, Option.empty());
  }

  /**
   * Common method containing steps to be performed before write (upsert/insert/...) with records.
   * @param instantTime
   * @param writeOperationType
   * @param metaClient
   * @param recordsOpt Option of HoodieData of records to be written, empty for operations
   *                   without input records (e.g., compact, cluster, delete)
   */
  public void preWrite(String instantTime, WriteOperationType writeOperationType,
                       HoodieTableMetaClient metaClient, Option<HoodieData<HoodieRecord<T>>> recordsOpt) {
    boolean preppedWrite = writeOperationType == WriteOperationType.UPSERT_PREPPED || writeOperationType == WriteOperationType.INSERT_PREPPED
        || writeOperationType == WriteOperationType.DELETE_PREPPED;
    if (preppedWrite && !writesPreppedRecordsAsDeletesAndInserts(writeOperationType) && config.shouldWriteUpdatesAsDeletesAndInserts()
        && metaClient.getTableType() == HoodieTableType.MERGE_ON_READ) {
      // Prepped records skip the index and the write helper that splits updates, so they reach the log
      // writer with the caller's locations: updates land in logs as data blocks and deletes lack positions
      throw new HoodieNotSupportedException("Prepped writes (" + writeOperationType + ") are not supported on "
          + "merge-on-read tables when " + HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key() + " is enabled");
    }
    if ((preppedWrite || writeOperationType == WriteOperationType.UPSERT || writeOperationType == WriteOperationType.INSERT
        || writeOperationType == WriteOperationType.DELETE) && config.shouldWriteUpdatesAsDeletesAndInserts()
        && metaClient.getTableType() == HoodieTableType.MERGE_ON_READ) {
      BaseWriteHelper.validateUpdatesAsDeletesAndInserts(config, metaClient, writeOperationType);
    }
    setOperationType(writeOperationType);
    this.lastCompletedTxnAndMetadata = txnManager.isLockRequired()
        ? TransactionUtils.getLastCompletedTxnInstantAndMetadata(metaClient) : Option.empty();
    this.pendingInflightAndRequestedInstants = TransactionUtils.getInflightAndRequestedInstants(metaClient);
    // Drops only the operation types of completed instants, since the timeline of the given meta client can be loaded
    // before a write of this client started and then does not list that write as pending
    if (!operationTypesByInstant.isEmpty()) {
      HoodieTimeline completedTimeline = metaClient.getActiveTimeline().filterCompletedInstants();
      operationTypesByInstant.keySet().removeIf(completedTimeline::containsInstant);
    }
    if (!WriteOperationType.isTableService(writeOperationType)) {
      // A table service commits through the table service client, which sets its own operation type
      operationTypesByInstant.put(instantTime, writeOperationType);
    }
    this.pendingInflightAndRequestedInstants.remove(instantTime);
    tableServiceClient.setLastCompletedTxnAndMetadata(this.lastCompletedTxnAndMetadata);
    tableServiceClient.setPendingInflightAndRequestedInstants(this.pendingInflightAndRequestedInstants);
    tableServiceClient.startAsyncCleanerService(this);
    tableServiceClient.startAsyncArchiveService(this);

    runPreWriteValidators(instantTime, writeOperationType, metaClient, recordsOpt);
  }

  /**
   * Whether this client writes the located records of the given prepped operation on a merge-on-read table the way
   * {@link HoodieWriteConfig#WRITE_UPDATES_AS_DELETES_AND_INSERTS} asks for: an update as a positional delete at its
   * location plus an insert, and a delete with its record position.
   */
  protected boolean writesPreppedRecordsAsDeletesAndInserts(WriteOperationType writeOperationType) {
    return false;
  }

  /**
   * Runs configured pre-write validators.
   * Pre-write validators are invoked before the write operation to validate
   * conditions that must be met before proceeding with the write.
   *
   * @param instantTime        The instant time for the write operation
   * @param writeOperationType The type of write operation being performed
   * @param metaClient         The HoodieTableMetaClient for accessing table metadata
   * @param recordsOpt         Option of HoodieData of records to be written, empty for operations
   *                           without input records (e.g., compact, cluster, delete)
   */
  protected void runPreWriteValidators(String instantTime, WriteOperationType writeOperationType,
      HoodieTableMetaClient metaClient, Option<HoodieData<HoodieRecord<T>>> recordsOpt) {
    PreWriteValidatorUtils.runValidators(config, instantTime, writeOperationType, metaClient, context, recordsOpt);
  }

  /**
   * Common method containing steps to be performed after write (upsert/insert/..) operations including auto-commit.
   * @param result  Commit Action Result
   * @param instantTime Instant Time
   * @param hoodieTable Hoodie Table
   * @return Write Status
   */
  public O postWrite(HoodieWriteMetadata<O> result, String instantTime, HoodieTable hoodieTable) {
    if (result.isCommitted()) {
      // Perform post commit operations.
      if (result.getFinalizeDuration().isPresent()) {
        metrics.updateFinalizeWriteMetrics(result.getFinalizeDuration().get().toMillis(),
            result.getWriteStats().get().size());
      }

      boolean postCommitStatus = true;
      HoodieTimer postCommitTimer = HoodieTimer.start();
      try {
        String commitActionType = CommitUtils.getCommitActionType(operationType, hoodieTable.getMetaClient().getTableType());
        postCommit(hoodieTable, result.getCommitMetadata().get(), instantTime,
            commitActionType, Option.empty());
        mayBeCleanAndArchive(hoodieTable);
      } catch (Exception e) {
        postCommitStatus = false;
        if (config.canIgnorePostCommitFailures()) {
          LOG.error("Ignoring exception during post-commit or inline table service processing", e);
        } else {
          throw e;
        }
      } finally {
        long duration = postCommitTimer.endTimer();
        metrics.updatePostCommitMetrics(postCommitStatus, duration);
      }

      emitCommitMetrics(instantTime, result.getCommitMetadata().get(), hoodieTable.getMetaClient().getCommitActionType());
    }
    return result.getWriteStatuses();
  }

  /**
   * Post Commit Hook. Derived classes use this method to perform post-commit processing
   *
   * @param table         table to commit on
   * @param metadata      Commit Metadata corresponding to committed instant
   * @param instantTime   Instant Time
   * @param extraMetadata Additional Metadata passed by user
   */
  protected void postCommit(HoodieTable table, HoodieCommitMetadata metadata, String instantTime, String commitActionType, Option<Map<String, String>> extraMetadata) {
    try {
      context.setJobStatus(this.getClass().getSimpleName(), "Cleaning up marker directories for commit " + instantTime + " in table "
          + config.getTableName());
      // Delete the marker directory for the instant.
      WriteMarkersFactory.get(config.getMarkersType(), table, instantTime)
          .quietDeleteMarkerDir(context, config.getMarkersDeleteParallelism());
      metrics.updateTableServiceInstantMetrics(table.getActiveTimeline());
      // Fire write commit callback if a callback class is registered. postCommit() is reached
      // by both auto-commit and explicit-commit paths; compaction and clustering have their own
      // explicit fireCommitCallbackIfNecessary call sites in BaseHoodieTableServiceClient.
      List<HoodieWriteStat> stats = metadata.getWriteStats();
      fireCommitCallbackIfNecessary(instantTime, commitActionType, stats,
          table::getBaseFileOnlyView, extraMetadata);
    } finally {
      this.heartbeatClient.stop(instantTime);
      operationTypesByInstant.remove(instantTime);
    }
  }

  /**
   * Performs post-commit cleanup when the instant is already completed and commit metadata is not
   * available to invoke the regular post-commit hook. This can happen while recovering a streaming
   * metadata-table write after failover. The table is recreated from the write configuration so its
   * marker directory can still be removed, and the heartbeat is always stopped even if marker cleanup
   * fails.
   *
   * @param instantTime the completed instant to clean up
   */
  public void postCommit(String instantTime) {
    try {
      HoodieTable table = createTable(config);
      context.setJobStatus(this.getClass().getSimpleName(), "Cleaning up marker directories for commit " + instantTime + " in table "
          + config.getTableName());
      // Delete the marker directory for the instant.
      WriteMarkersFactory.get(config.getMarkersType(), table, instantTime)
          .quietDeleteMarkerDir(context, config.getMarkersDeleteParallelism());
      metrics.updateTableServiceInstantMetrics(table.getActiveTimeline());
    } finally {
      this.heartbeatClient.stop(instantTime);
    }
  }

  /**
   * Triggers cleaning and archival for the table of interest. This method is called outside of locks. So, internal callers should ensure they acquire lock whereever applicable.
   * @param table instance of {@link HoodieTable} of interest.
   */
  protected void mayBeCleanAndArchive(HoodieTable table) {
    try {
      autoCleanOnCommit();
      autoArchiveOnCommit(table);
    } catch (Throwable t) {
      log.error("Inline cleaning or clustering failed for {}", table.getConfig().getBasePath(), t);
      throw t;
    }
  }

  protected void runTableServicesInline(HoodieTable table, HoodieCommitMetadata metadata, Option<Map<String, String>> extraMetadata) {
    // We don't want to fail the commit if hoodie.fail.writes.on.inline.table.service.exception is false. We catch warn if false
    try {
      // do this outside of lock since compaction, clustering can be time taking and we don't need a lock for the entire execution period
      runTableServicesInlineInternal(table, metadata, extraMetadata);
    } catch (Throwable t) {
      // Throw if this is exception and the exception is configured to throw or if it is something else like Error.
      if (config.isFailOnInlineTableServiceExceptionEnabled() || !(t instanceof Exception)) {
        log.error("Inline compaction or clustering failed for table {}.", table.getConfig().getBasePath(), t);
        throw t;
      }
      log.warn("Inline compaction or clustering failed for table {}. Moving further since "
          + "\"hoodie.fail.writes.on.inline.table.service.exception\" is set to false.", table.getConfig().getBasePath(), t);
    }
  }

  protected void runTableServicesInlineInternal(HoodieTable table, HoodieCommitMetadata metadata, Option<Map<String, String>> extraMetadata) {
    tableServiceClient.runTableServicesInline(table, metadata, extraMetadata);
  }

  protected void autoCleanOnCommit() {
    if (!config.isAutoClean()) {
      return;
    }

    if (config.isAsyncClean()) {
      log.info("Async cleaner has been spawned. Waiting for it to finish");
      tableServiceClient.asyncClean();
      log.info("Async cleaner has finished");
    } else {
      log.info("Start to clean synchronously.");
      // Do not reuse instantTime for clean as metadata table requires all changes to have unique instant timestamps.
      clean();
    }
  }

  protected void autoArchiveOnCommit(HoodieTable table) {
    if (!config.isAutoArchive()) {
      return;
    }

    if (config.isAsyncArchive()) {
      log.info("Async archiver has been spawned. Waiting for it to finish");
      tableServiceClient.asyncArchive();
      log.info("Async archiver has finished");
    } else {
      log.info("Start to archive synchronously.");
      // Reload table timeline to reflect the latest commits,
      // there are some table services (for e.g, the cleaning) that executed right before the archiving.
      table.getMetaClient().reloadActiveTimeline();
      archive(table);
    }
  }

  /**
   * Run any pending compactions.
   */
  public void runAnyPendingCompactions() {
    tableServiceClient.runAnyPendingCompactions(createTable(config));
  }

  /**
   * Run any pending log compactions.
   */
  public void runAnyPendingLogCompactions() {
    tableServiceClient.runAnyPendingLogCompactions(createTable(config));
  }

  /**
   * Create a savepoint based on the latest commit action on the timeline.
   *
   * @param user    User creating the savepoint
   * @param comment Comment for the savepoint
   */
  public void savepoint(String user, String comment) {
    HoodieTable<T, I, K, O> table = createTable(config);
    if (table.getCompletedCommitsTimeline().empty()) {
      throw new HoodieSavepointException("Could not savepoint. Commit timeline is empty");
    }

    String latestCommit = table.getCompletedCommitsTimeline().lastInstant().get().requestedTime();
    log.info("Savepointing latest commit {}", latestCommit);
    savepoint(latestCommit, user, comment);
  }

  /**
   * Savepoint a specific commit instant time. Latest version of data files as of the passed in instantTime
   * will be referenced in the savepoint and will never be cleaned. The savepointed commit will never be rolledback or archived.
   * <p>
   * This gives an option to rollback the state to the savepoint anytime. Savepoint needs to be manually created and
   * deleted.
   * <p>
   * Savepoint should be on a commit that could not have been cleaned.
   *
   * @param instantTime Commit that should be savepointed
   * @param user        User creating the savepoint
   * @param comment     Comment for the savepoint
   */
  public void savepoint(String instantTime, String user, String comment) {
    HoodieTable<T, I, K, O> table = createTable(config);
    table.savepoint(context, instantTime, user, comment);
  }

  /**
   * Delete a savepoint based on the latest commit action on the savepoint timeline.
   */
  public void deleteSavepoint() {
    HoodieTable<T, I, K, O> table = createTable(config);
    HoodieTimeline savePointTimeline = table.getActiveTimeline().getSavePointTimeline();
    if (savePointTimeline.empty()) {
      throw new HoodieSavepointException("Could not delete savepoint. Savepoint timeline is empty");
    }

    String savepointTime = savePointTimeline.lastInstant().get().requestedTime();
    log.info("Deleting latest savepoint time {}", savepointTime);
    deleteSavepoint(savepointTime);
  }

  /**
   * Delete a savepoint that was created. Once the savepoint is deleted, the commit can be rolledback and cleaner may
   * clean up data files.
   *
   * @param savepointTime Savepoint time to delete
   */
  public void deleteSavepoint(String savepointTime) {
    HoodieTable<T, I, K, O> table = createTable(config);
    SavepointHelpers.deleteSavepoint(table, savepointTime);
  }

  /**
   * Restore the data to a savepoint based on the latest commit action on the savepoint timeline.
   */
  public void restoreToSavepoint() {
    HoodieTable<T, I, K, O> table = createTable(config);
    HoodieTimeline savePointTimeline = table.getActiveTimeline().getSavePointTimeline();
    if (savePointTimeline.empty()) {
      throw new HoodieSavepointException("Could not restore to savepoint. Savepoint timeline is empty");
    }

    String savepointTime = savePointTimeline.lastInstant().get().requestedTime();
    log.info("Restoring to latest savepoint time {}", savepointTime);
    restoreToSavepoint(savepointTime);
  }

  /**
   * Restore the data to the savepoint.
   *
   * WARNING: This rolls back recent commits and deleted data files and also pending compactions after savepoint time.
   * Queries accessing the files will mostly fail. This is expected to be a manual operation and no concurrent write or
   * compaction is expected to be running
   *
   * @param savepointTime Savepoint time to rollback to
   */
  public void restoreToSavepoint(String savepointTime) {
    validateConfigForRestore(savepointTime);
    boolean initializeMetadataTableIfNecessary = config.isMetadataTableEnabled();
    if (initializeMetadataTableIfNecessary && shouldDeleteMdtBeforeRestore(savepointTime)) {
      HoodieTableMetadataUtil.deleteMetadataTable(config.getBasePath(), context);
      // rollbackToSavepoint action will try to bootstrap MDT at first but sync to MDT will fail at the current scenario.
      // so that we need to disable metadata initialized here.
      initializeMetadataTableIfNecessary = false;
    }

    HoodieTable<T, I, K, O> table = initTable(WriteOperationType.UNKNOWN, Option.empty(), initializeMetadataTableIfNecessary);
    SavepointHelpers.validateSavepointPresence(table, savepointTime);
    ValidationUtils.checkArgument(!config.shouldArchiveBeyondSavepoint(), "Restore is not supported when " + HoodieArchivalConfig.ARCHIVE_BEYOND_SAVEPOINT.key()
        + " is enabled");
    restoreToInstant(savepointTime, initializeMetadataTableIfNecessary);
    SavepointHelpers.validateSavepointRestore(table, savepointTime);
  }

  /**
   * Rejects a config that partitions registered by zero copy bootstrap do not support if the restore brings some back.
   * Call before anything is rolled back. Metadata indexes that the table has and the config disables are dropped when the
   * restore updates the metadata table.
   */
  private void validateConfigForRestore(String targetInstant) {
    HoodieTableMetaClient metaClient = createMetaClient(true);
    if (ZeroCopyBootstrapPartitionRegistrar.restoresRegisteredPartitions(metaClient, targetInstant)) {
      ZeroCopyBootstrapPartitionRegistrar.validateWriteConfig(config, metaClient);
    }
  }

  /**
   * Decides whether the metadata table (MDT) must be deleted before restoring the data table to
   * {@code targetInstant}. Returns true when restoring would leave the MDT in an inconsistent
   * state, specifically when any of the following holds:
   * <ol>
   *   <li>The target is at or before the oldest completed compaction. We cannot restore to before
   *       the oldest compaction because we don't have base files before that time.</li>
   *   <li>The target is before the MDT timeline start (the relevant history was archived away).</li>
   * </ol>
   * Returns false when the MDT directory does not exist or is not readable (nothing to delete or
   * worry about). Wraps genuine IO failures ({@link IOException}) in a {@link HoodieException}
   * so permission / network errors surface to the caller.
   */
  protected boolean shouldDeleteMdtBeforeRestore(String targetInstant) {
    String mdtBasePath = getMetadataTableBasePath(config.getBasePath());
    try {
      // Cheap existence check first to avoid constructing an MDT meta client when there is no MDT.
      if (!storage.exists(new StoragePath(mdtBasePath))) {
        return false;
      }
      HoodieTableMetaClient mdtMetaClient = HoodieTableMetaClient.builder()
          .setConf(storageConf.newInstance())
          .setBasePath(mdtBasePath).build();
      List<HoodieInstant> completedCompactions = mdtMetaClient.getCommitTimeline()
          .filterCompletedInstants().getInstants();
      Option<HoodieInstant> oldestMdtCompaction = completedCompactions.isEmpty()
          ? Option.empty() : Option.of(completedCompactions.get(0));
      if (oldestMdtCompaction.isPresent()
          && LESSER_THAN_OR_EQUALS.test(targetInstant, oldestMdtCompaction.get().requestedTime())) {
        log.warn("Deleting MDT before restore to {}: target is at or before oldest MDT compaction {}",
            targetInstant, oldestMdtCompaction.get().requestedTime());
        return true;
      }
      if (mdtMetaClient.getCommitsTimeline().isBeforeTimelineStarts(targetInstant)) {
        log.warn("Deleting MDT before restore to {}: target is before MDT timeline start", targetInstant);
        return true;
      }
      return false;
    } catch (IOException e) {
      throw new HoodieException(
          "Failed to inspect MDT at " + mdtBasePath + " before restore to " + targetInstant
              + " - refusing to silently proceed without an MDT integrity check.", e);
    } catch (HoodieException e) {
      // MDT directory exists but is not usable (e.g. TableNotFoundException from a partially
      // initialized MDT). Treat as absent: no deletion needed, let the restore proceed.
      log.warn("MDT at {} is present but could not be read ({}); skipping pre-check.",
          mdtBasePath, e.getMessage());
      return false;
    }
  }

  /**
   * Deletes the metadata table (MDT) if it would be left in an inconsistent state by a restore
   * to {@code targetInstant}, and returns whether the MDT was actually deleted.
   *
   * <p>Callers that drive restore via {@link #restoreToInstant} directly (e.g. the
   * {@code restore_to_instant} stored procedure) should call this method before invoking
   * {@code restoreToInstant} and suppress MDT initialization when it returns {@code true}:
   *
   * <pre>{@code
   * boolean mdtDeleted = client.deleteMdtIfNecessaryBeforeRestore(targetInstant);
   * client.restoreToInstant(targetInstant, !mdtDeleted && enableMetadata);
   * }</pre>
   *
   * @param targetInstant the instant the data table will be restored to
   * @return {@code true} if the MDT was deleted (caller must not re-initialize it);
   *         {@code false} otherwise (MDT either did not need deletion or does not exist)
   */
  public boolean deleteMdtIfNecessaryBeforeRestore(String targetInstant) {
    if (shouldDeleteMdtBeforeRestore(targetInstant)) {
      HoodieTableMetadataUtil.deleteMetadataTable(config.getBasePath(), context);
      return true;
    }
    return false;
  }

  @Deprecated
  public boolean rollback(final String commitInstantTime) throws HoodieRollbackException {
    HoodieTable<T, I, K, O> table = initTable(WriteOperationType.UNKNOWN, Option.empty());
    Option<HoodiePendingRollbackInfo> pendingRollbackInfo = tableServiceClient.getPendingRollbackInfo(table.getMetaClient(), commitInstantTime);
    return tableServiceClient.rollback(commitInstantTime, pendingRollbackInfo, false, false);
  }

  @Deprecated
  public boolean rollback(final String commitInstantTime, String rollbackInstantTimestamp) throws HoodieRollbackException {
    HoodieTable<T, I, K, O> table = initTable(WriteOperationType.UNKNOWN, Option.empty());
    Option<HoodiePendingRollbackInfo> pendingRollbackInfo = tableServiceClient.getPendingRollbackInfo(table.getMetaClient(), commitInstantTime);
    return tableServiceClient.rollback(commitInstantTime, pendingRollbackInfo, Option.of(rollbackInstantTimestamp), false, false);
  }

  /**
   * NOTE : This action requires all writers (ingest and compact) to a table to be stopped before proceeding. Revert
   * the (inflight/committed) record changes for all commits after the provided instant time.
   *
   * @param savepointToRestoreTimestamp savepoint instant time to which restoration is requested
   */
  public HoodieRestoreMetadata restoreToInstant(final String savepointToRestoreTimestamp, boolean initialMetadataTableIfNecessary) throws HoodieRestoreException {
    log.info("Begin restore to instant {}", savepointToRestoreTimestamp);
    Timer.Context timerContext = metrics.getRollbackCtx();
    validateConfigForRestore(savepointToRestoreTimestamp);
    try {
      HoodieTable<T, I, K, O> table = initTable(WriteOperationType.UNKNOWN, Option.empty(), initialMetadataTableIfNecessary);
      Pair<String, Option<HoodieRestorePlan>> timestampAndRestorePlan = scheduleAndGetRestorePlan(savepointToRestoreTimestamp, table);
      final String restoreInstantTimestamp = timestampAndRestorePlan.getLeft();
      Option<HoodieRestorePlan> restorePlanOption = timestampAndRestorePlan.getRight();

      if (restorePlanOption.isPresent()) {
        HoodieRestoreMetadata restoreMetadata = table.restore(context, restoreInstantTimestamp, savepointToRestoreTimestamp);
        if (timerContext != null) {
          final long durationInMs = metrics.getDurationInMs(timerContext.stop());
          final long totalFilesDeleted = restoreMetadata.getHoodieRestoreMetadata().values().stream()
              .flatMap(Collection::stream)
              .mapToLong(HoodieRollbackMetadata::getTotalFilesDeleted)
              .sum();
          metrics.updateRollbackMetrics(durationInMs, totalFilesDeleted);
        }
        return restoreMetadata;
      } else {
        throw new HoodieRestoreException("Failed to restore " + config.getBasePath() + " to commit " + savepointToRestoreTimestamp);
      }
    } catch (Exception e) {
      throw new HoodieRestoreException("Failed to restore to " + savepointToRestoreTimestamp, e);
    }
  }

  /**
   * Check if there is a failed restore with the same savepointToRestoreTimestamp. Reusing the commit instead of
   * creating a new one will prevent causing some issues with the metadata table.
   * */
  private Pair<String, Option<HoodieRestorePlan>> scheduleAndGetRestorePlan(final String savepointToRestoreTimestamp, HoodieTable<T, I, K, O> table) throws IOException {
    Option<HoodieInstant> failedRestore = table.getRestoreTimeline().filterInflightsAndRequested().lastInstant();
    if (failedRestore.isPresent() && savepointToRestoreTimestamp.equals(RestoreUtils.getSavepointToRestoreTimestamp(table, failedRestore.get()))) {
      return Pair.of(failedRestore.get().requestedTime(), Option.of(RestoreUtils.getRestorePlan(table.getMetaClient(), failedRestore.get())));
    }
    txnManager.beginStateChange(Option.empty(), Option.empty());
    try {
      final String restoreInstantTimestamp = createNewInstantTime(false);
      return Pair.of(restoreInstantTimestamp, table.scheduleRestore(context, restoreInstantTimestamp, savepointToRestoreTimestamp));
    } finally {
      txnManager.endStateChange(Option.empty());
    }
  }

  /**
   * Clean up any stale/old files/data lying around (either on file storage or index storage) based on the
   * configurations and CleaningPolicy used. (typically files that no longer can be used by a running query can be
   * cleaned)
   */
  @Deprecated
  public HoodieCleanMetadata clean(String cleanInstantTime) throws HoodieIOException {
    return tableServiceClient.clean(Option.of(cleanInstantTime), true);
  }

  /**
   * Clean up any stale/old files/data lying around (either on file storage or index storage) based on the
   * configurations and CleaningPolicy used. (typically files that no longer can be used by a running query can be
   * cleaned)
   *
   * @param scheduleInline true if needs to be scheduled inline. false otherwise.
   * @return the metadata generated by the clean operation
   */
  public HoodieCleanMetadata clean(boolean scheduleInline) {
    return tableServiceClient.clean(Option.empty(), scheduleInline);
  }

  /**
   * Clean up any stale/old files/data lying around (either on file storage or index storage) based on the
   * configurations and CleaningPolicy used. (typically files that no longer can be used by a running query can be
   * cleaned)
   *
   * @return the metadata generated by the clean operation
   */
  public HoodieCleanMetadata clean() {
    return tableServiceClient.clean(Option.empty(), true);
  }

  /**
   * Trigger archival for the table. This ensures that the number of commits do not explode
   * and keep increasing unbounded over time.
   * @param table table to commit on.
   */
  protected void archive(HoodieTable table) {
    tableServiceClient.archive(table);
  }

  /**
   * Trigger archival for the table. This ensures that the number of commits do not explode
   * and keep increasing unbounded over time.
   */
  public void archive() {
    // Create a Hoodie table which encapsulated the commits and files visible
    HoodieTable table = createTable(config);
    archive(table);
  }

  /**
   * Provides a new commit time for a write operation (insert/update/delete).
   */
  public String startCommit() {
    HoodieTableMetaClient metaClient = createMetaClient(true);
    return startCommit(metaClient.getCommitActionType(), metaClient);
  }

  /**
   * Provides a new commit time for the provided action.
   */
  public String startCommit(String actionType) {
    HoodieTableMetaClient metaClient = createMetaClient(true);
    return startCommit(actionType, metaClient);
  }

  /**
   * Provides a new commit time for a write operation (insert/update/delete/insert_overwrite/insert_overwrite_table) with specified action.
   */
  public String startCommit(String actionType, HoodieTableMetaClient metaClient) {
    return startCommit(Option.empty(), actionType, metaClient);
  }

  /**
   * Starts a new commit time for a write operation against the metadata table with the provided instant and action type.
   */
  public void startCommitForMetadataTable(HoodieTableMetaClient metadataMetaClient, String instantTime, String actionType) {
    ValidationUtils.checkArgument(metadataMetaClient.isMetadataTable(), "Attempting to create an instant with a predetermined time on a non-metadata table.");
    startCommit(Option.of(instantTime), actionType, metadataMetaClient);
  }

  /**
   * Starts a new commit for deleting partitions from the table.
   * @return the instant generated for the delete partition commit
   */
  public String startDeletePartitionCommit() {
    return startDeletePartitionCommit(createMetaClient(false));
  }

  /**
   * Starts a new commit for deleting partitions from the table.
   * @param metaClient a meta client for the table
   * @return the instant generated for the delete partition commit
   */
  public String startDeletePartitionCommit(HoodieTableMetaClient metaClient) {
    ZeroCopyBootstrapPartitionRegistrar.removeIfEverythingUnregistered(txnManager, metaClient);
    ZeroCopyBootstrapPartitionRegistrar.validateBeforeCommitStarts(metaClient, config);
    String instantTime = tableServiceClient.startDeletePartitionCommit(metaClient).requestedTime();
    if (config.getFailedWritesCleanPolicy().isLazy()) {
      this.heartbeatClient.start(instantTime);
    }
    return instantTime;
  }

  /**
   * Starts a new commit time for a write operation (insert/update/delete) with specified action.
   *
   * @param providedInstantTime an optional argument that should only be provided for writes to the metadata table or for testing purposes.
   *                            If not provided, a new instant time will be generated and returned to the caller.
   * @param actionType the type of commit
   * @param metaClient a meta client for the table
   * @return the requested instant time for the commit that was started
   */
  @VisibleForTesting
  String startCommit(Option<String> providedInstantTime, String actionType, HoodieTableMetaClient metaClient) {
    ZeroCopyBootstrapPartitionRegistrar.removeIfEverythingUnregistered(txnManager, metaClient);
    ZeroCopyBootstrapPartitionRegistrar.validateBeforeCommitStarts(metaClient, config);
    if (needsUpgradeOrBackfill(metaClient)) {
      // unclear what instant to use, since upgrade does have a given instant.
      executeUsingTxnManager(Option.empty(), () -> tryUpgrade(metaClient, Option.empty()));
    }
    runPreWriteCleanerPolicy(metaClient);
    CleanerUtils.rollbackFailedWrites(config.getFailedWritesCleanPolicy(),
        HoodieTimeline.COMMIT_ACTION, () -> tableServiceClient.rollbackFailedWrites(metaClient));

    txnManager.beginStateChange(Option.empty(), lastCompletedTxnAndMetadata.map(Pair::getLeft));
    String instantTime = null;
    HoodieInstant instant = null;
    try {
      instantTime = providedInstantTime.orElseGet(() -> createNewInstantTime(false));
      // check there are no inflight restore before starting a new commit.
      HoodieTimeline inflightRestoreTimeline = metaClient.getActiveTimeline().getRestoreTimeline().filterInflightsAndRequested();
      ValidationUtils.checkArgument(inflightRestoreTimeline.countInstants() == 0,
          () -> "Found pending restore in active timeline. Please complete the restore fully before proceeding. As of now, "
              + "table could be in an inconsistent state. Pending restores: "
              + Arrays.toString(inflightRestoreTimeline.getInstantsAsStream().map(HoodieInstant::requestedTime).toArray()));

      if (config.getFailedWritesCleanPolicy().isLazy()) {
        this.heartbeatClient.start(instantTime);
      }

      if (ClusteringUtils.isClusteringOrReplaceCommitAction(actionType)) {
        instant = metaClient.getActiveTimeline().createRequestedCommitWithReplaceMetadata(instantTime, actionType);
      } else {
        instant = metaClient.createNewInstant(State.REQUESTED, actionType, instantTime);
        metaClient.getActiveTimeline().createNewInstant(instant);
      }
    } catch (RuntimeException | Error failure) {
      // The caller does not know the allocated instant until startCommit returns. In particular, a
      // failed timeline write must not leave its heartbeat running on a client reused by streaming.
      if (instantTime != null && config.getFailedWritesCleanPolicy().isLazy()) {
        try {
          heartbeatClient.stop(instantTime);
        } catch (RuntimeException cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
      }
      throw failure;
    } finally {
      txnManager.endStateChange(Option.ofNullable(instant));
    }
    return instantTime;
  }

  /**
   * Schedules a new compaction instant.
   * @param extraMetadata Extra Metadata to be stored
   */
  public Option<String> scheduleCompaction(Option<Map<String, String>> extraMetadata) throws HoodieIOException {
    return scheduleTableService(Option.empty(), extraMetadata, TableServiceType.COMPACT);
  }

  /**
   * Schedules a new compaction instant with passed-in instant time.
   * @param instantTime Compaction Instant Time
   * @param extraMetadata Extra Metadata to be stored
   * @deprecated As of release 1.1.0, use {@link #scheduleCompaction(Option)} instead.
   * The instant time must be generated within the same lock as the plan for proper consistency guarantees.
   */
  @Deprecated
  public boolean scheduleCompactionAtInstant(String instantTime, Option<Map<String, String>> extraMetadata) throws HoodieIOException {
    return scheduleTableService(Option.of(instantTime), extraMetadata, TableServiceType.COMPACT).isPresent();
  }

  /**
   * Schedules INDEX action.
   *
   * @param partitionTypes - list of {@link MetadataPartitionType} which needs to be indexed
   * @return instant time for the requested INDEX action
   */
  public Option<String> scheduleIndexing(List<MetadataPartitionType> partitionTypes, List<String> partitionPaths) {
    txnManager.beginStateChange(Option.empty(), Option.empty());
    try {
      String instantTime = createNewInstantTime(false);
      Option<HoodieIndexPlan> indexPlan = createTable(config)
          .scheduleIndexing(context, instantTime, partitionTypes, partitionPaths);
      return indexPlan.map(plan -> instantTime);
    } finally {
      txnManager.endStateChange(Option.empty());
    }
  }

  /**
   * Runs INDEX action to build out the metadata partitions as planned for the given instant time.
   *
   * @param indexInstantTime - instant time for the requested INDEX action
   * @return {@link Option<HoodieIndexCommitMetadata>} after successful indexing.
   */
  public Option<HoodieIndexCommitMetadata> index(String indexInstantTime) {
    return createTable(config).index(context, indexInstantTime);
  }

  /**
   * Drops the index and removes the metadata partitions.
   *
   * @param metadataPartitions - list of metadata partitions which need to be dropped
   */
  public void dropIndex(List<String> metadataPartitions) {
    this.txnManager.beginStateChange(Option.empty(), Option.empty());
    HoodieTable table = createTable(config);
    String dropInstant = createNewInstantTime(false);
    HoodieInstant ownerInstant = table.getMetaClient().createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.INDEXING_ACTION, dropInstant);
    try {
      context.setJobStatus(this.getClass().getSimpleName(), "Dropping partitions from metadata table: " + config.getTableName());
      HoodieTableMetaClient metaClient = table.getMetaClient();
      // For secondary index and expression index with wrong parameters, index definition for the MDT partition is
      // removed so that such indices are not recreated while initializing the writer.
      // Also remove index definitions for col stats and partition stats when they are dropped (e.g., during downgrade).
      metadataPartitions.forEach(partition -> {
        metaClient.getIndexForMetadataPartition(partition).ifPresent(indexDef -> {
          metaClient.deleteIndexDefinition(partition);
        });
      });

      Option<HoodieTableMetadataWriter> metadataWriterOpt = table.getMetadataWriter(dropInstant, false, false);
      // first update table config. Metadata writer initializes the inflight metadata
      // partitions so we need to first remove the metadata before creating the writer
      // Also the partitions need to be removed after creating the metadata writer since the writer
      // recreates enabled partitions
      metadataPartitions.forEach(partition -> {
        metaClient.getTableConfig().setMetadataPartitionState(metaClient, partition, false);
      });

      if (metadataWriterOpt.isPresent()) {
        try (HoodieTableMetadataWriter metadataWriter = metadataWriterOpt.get()) {
          metadataWriter.dropMetadataPartitions(metadataPartitions);
        } catch (Exception e) {
          if (e instanceof HoodieException) {
            throw (HoodieException) e;
          } else {
            throw new HoodieException("Failed to drop partitions from metadata", e);
          }
        }
      }
    } finally {
      this.txnManager.endStateChange(Option.of(ownerInstant));
    }
  }

  /**
   * Performs Clustering for the workload stored in instant-time.
   *
   * @param clusteringInstantTime Clustering Instant Time
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public HoodieWriteMetadata<O> cluster(String clusteringInstantTime) {
    if (shouldDelegateToTableServiceManager(config, ActionType.clustering)) {
      throw new UnsupportedOperationException("Clustering should be delegated to table service manager instead of direct run.");
    }
    return cluster(clusteringInstantTime, true);
  }

  /**
   * Performs Compaction for the workload stored in instant-time.
   * By default compaction may not complete. Callers are expected to call {@link #commitCompaction(String, HoodieWriteMetadata, Option)}.
   * If callers prefer to commit the log compaction, recommendation is to use {@link #compact(String, boolean)} by setting the second arg to true.
   *
   * @param compactionInstantTime Compaction Instant Time
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public HoodieWriteMetadata<O> compact(String compactionInstantTime) {
    if (shouldDelegateToTableServiceManager(config, ActionType.compaction)) {
      throw new UnsupportedOperationException("Compaction should be delegated to table service manager instead of direct run.");
    }
    return compact(compactionInstantTime, false);
  }

  /**
   * Commit Compaction and track metrics.
   */
  public void completeCompaction(HoodieCommitMetadata metadata, HoodieTable table, String compactionCommitTime) {
    tableServiceClient.completeCompaction(metadata, table, compactionCommitTime, Collections.emptyList());
  }

  public void commitCompaction(String compactionInstantTime, HoodieWriteMetadata<O> compactionWriteMetadata, Option<HoodieTable> tableOpt) {
    tableServiceClient.commitCompaction(compactionInstantTime, compactionWriteMetadata, tableOpt);
  }

  /**
   * Schedules a new log compaction instant.
   * @param extraMetadata Extra Metadata to be stored
   */
  public Option<String> scheduleLogCompaction(Option<Map<String, String>> extraMetadata) throws HoodieIOException {
    return scheduleTableService(Option.empty(), extraMetadata, TableServiceType.LOG_COMPACT);
  }

  /**
   * Schedules a new log compaction instant with passed-in instant time.
   * @param instantTime Log Compaction Instant Time
   * @param extraMetadata Extra Metadata to be stored
   * @deprecated As of release 1.1.0, use {@link #scheduleLogCompaction(Option)} instead.
   * The instant time must be generated within the same lock as the plan for proper consistency guarantees.
   */
  @Deprecated
  public boolean scheduleLogCompactionAtInstant(String instantTime, Option<Map<String, String>> extraMetadata) throws HoodieIOException {
    return scheduleTableService(Option.of(instantTime), extraMetadata, TableServiceType.LOG_COMPACT).isPresent();
  }

  /**
   * Performs Log Compaction for the workload stored in instant-time.
   * By default log compaction may not complete. Callers are expected to call {@link #commitCompaction(String, HoodieWriteMetadata, Option)}.
   * If callers prefer to commit the log compaction, recommendation is to use {@link #logCompact(String, boolean)} by setting the second arg to true.
   *
   * @param logCompactionInstantTime Log Compaction Instant Time
   * @return Collection of WriteStatus to inspect errors and counts
   */
  public HoodieWriteMetadata<O> logCompact(String logCompactionInstantTime) {
    return logCompact(logCompactionInstantTime, false);
  }

  public void commitLogCompaction(String compactionInstantTime, HoodieWriteMetadata<O> compactionWriteMetadata, Option<HoodieTable> tableOpt) {
    tableServiceClient.commitLogCompaction(compactionInstantTime, compactionWriteMetadata, tableOpt);
  }

  /**
   * Ensures compaction instant is in expected state and performs Compaction for the workload stored in instant-time.
   *
   * @param compactionInstantTime Compaction Instant Time
   * @return Collection of Write Status
   */
  public HoodieWriteMetadata<O> compact(String compactionInstantTime, boolean shouldComplete) {
    HoodieTable table = createTable(config);
    preWrite(compactionInstantTime, WriteOperationType.COMPACT, table.getMetaClient());
    return tableServiceClient.compact(table, compactionInstantTime, shouldComplete);
  }

  /**
   * Schedules compaction inline.
   * @param extraMetadata extra metadata to be used.
   * @return compaction instant if scheduled.
   */
  protected Option<String> inlineScheduleCompaction(Option<Map<String, String>> extraMetadata) {
    return scheduleCompaction(extraMetadata);
  }

  /**
   * Ensures compaction instant is in expected state and performs Log Compaction for the workload stored in instant-time.s
   *
   * @param logCompactionInstantTime Compaction Instant Time
   * @return Collection of Write Status
   */
  public HoodieWriteMetadata<O> logCompact(String logCompactionInstantTime, boolean shouldComplete) {
    HoodieTable table = createTable(config);
    preWrite(logCompactionInstantTime, WriteOperationType.LOG_COMPACT, table.getMetaClient());
    return tableServiceClient.logCompact(logCompactionInstantTime, shouldComplete);
  }

  /**
   * Schedules a new clustering instant.
   * @param extraMetadata Extra Metadata to be stored
   */
  public Option<String> scheduleClustering(Option<Map<String, String>> extraMetadata) throws HoodieIOException {
    return scheduleTableService(Option.empty(), extraMetadata, TableServiceType.CLUSTER);
  }

  /**
   * Schedules a new clustering instant with passed-in instant time.
   * @param instantTime clustering Instant Time
   * @param extraMetadata Extra Metadata to be stored
   * @deprecated As of release 1.1.0, use {@link #scheduleClustering(Option)} instead.
   * The instant time must be generated within the same lock as the plan for proper consistency guarantees.
   */
  @Deprecated
  public boolean scheduleClusteringAtInstant(String instantTime, Option<Map<String, String>> extraMetadata) throws HoodieIOException {
    return scheduleTableService(Option.of(instantTime), extraMetadata, TableServiceType.CLUSTER).isPresent();
  }

  /**
   * Ensures clustering instant is in expected state and performs clustering for the plan stored in metadata.
   * @param clusteringInstant Clustering Instant Time
   * @return Collection of Write Status
   */
  public HoodieWriteMetadata<O> cluster(String clusteringInstant, boolean shouldComplete) {
    HoodieTable table = createTable(config);
    preWrite(clusteringInstant, WriteOperationType.CLUSTER, table.getMetaClient());
    return tableServiceClient.cluster(clusteringInstant, shouldComplete);
  }

  public boolean purgePendingClustering(String clusteringInstant) {
    HoodieTable table = createTable(config);
    preWrite(clusteringInstant, WriteOperationType.CLUSTER, table.getMetaClient());
    return tableServiceClient.purgePendingClustering(clusteringInstant);
  }

  /**
   * Schedule table services such as clustering, compaction & cleaning.
   *
   * @param extraMetadata Metadata to pass onto the scheduled service instant
   * @param tableServiceType Type of table service to schedule
   *
   * @return The given instant time option or empty if no table service plan is scheduled
   */
  public Option<String> scheduleTableService(Option<Map<String, String>> extraMetadata, TableServiceType tableServiceType) {
    return scheduleTableService(Option.empty(), extraMetadata, tableServiceType);
  }

  /**
   * Schedule table services such as clustering, compaction & cleaning.
   *
   * @param instantTime optional instant time to use for scheduling the table service.
   *                    Should only be used for testing or metadata table management which is tied to particular commits in the data table
   * @param extraMetadata Metadata to pass onto the scheduled service instant
   * @param tableServiceType Type of table service to schedule
   *
   * @return The given instant time option or empty if no table service plan is scheduled
   */
  @VisibleForTesting
  Option<String> scheduleTableService(Option<String> instantTime, Option<Map<String, String>> extraMetadata, TableServiceType tableServiceType) {
    return tableServiceClient.scheduleTableServiceInternal(instantTime, extraMetadata, tableServiceType);
  }

  public HoodieMetrics getMetrics() {
    return metrics;
  }

  /**
   * Performs necessary bootstrapping operations and validates the table properties.
   *
   * <p>Upgrade and metadata table initialization execute under lock. Table properties are validated afterward.
   *
   * @param metaClient instance of {@link HoodieTableMetaClient}
   * @param instantTime current inflight instant time
   */
  protected void doInitTable(WriteOperationType operationType, HoodieTableMetaClient metaClient, Option<String> instantTime) {
    Option<HoodieInstant> ownerInstant = Option.empty();
    if (instantTime.isPresent()) {
      ownerInstant = Option.of(metaClient.createNewInstant(HoodieInstant.State.INFLIGHT, CommitUtils.getCommitActionType(operationType,
          metaClient.getTableType()), instantTime.get()));
    }
    boolean requiresInitTable = needsUpgradeOrBackfill(metaClient) || config.isMetadataTableEnabled();
    if (requiresInitTable) {
      executeUsingTxnManager(ownerInstant, () -> {
        tryUpgrade(metaClient, instantTime);
        // TODO: this also does MT table management..
        initMetadataTable(instantTime, metaClient);
      });
    }
    validateAgainstTableProperties(metaClient, config, operationType);
  }

  /**
   * Bootstrap the metadata table.
   *
   * @param instantTime current inflight instant time
   */
  protected void initMetadataTable(Option<String> instantTime, HoodieTableMetaClient metaClient) {
    // by default do nothing.
  }

  // TODO: this method will be removed with restore/rollback changes  in MDT
  protected final HoodieTable initTable(WriteOperationType operationType, Option<String> instantTime, boolean initMetadataTable) {
    return initTable(operationType, instantTime);
  }

  /**
   * Instantiates and initializes instance of {@link HoodieTable}, performing crucial bootstrapping
   * operations such as:
   *
   * NOTE: This method is engine-agnostic and SHOULD NOT be overloaded, please check on
   * {@link #doInitTable(WriteOperationType, HoodieTableMetaClient, Option)} instead
   *
   * <ul>
   *   <li>Checking whether upgrade/downgrade is required</li>
   *   <li>Bootstrapping Metadata Table (if required)</li>
   *   <li>Initializing metrics contexts</li>
   * </ul>
   */
  public final HoodieTable initTable(WriteOperationType operationType, Option<String> instantTime) {
    HoodieTableMetaClient metaClient = createMetaClient(loadActiveTimelineOnTableInit());
    // Setup write schemas for deletes
    if (WriteOperationType.isDelete(operationType)) {
      setWriteSchemaForDeletes(metaClient);
    }

    doInitTable(operationType, metaClient, instantTime);
    HoodieTable table = createTable(config, metaClient);

    switch (operationType) {
      case INSERT:
      case INSERT_PREPPED:
      case UPSERT:
      case UPSERT_PREPPED:
      case BULK_INSERT:
      case BULK_INSERT_PREPPED:
      case INSERT_OVERWRITE:
      case INSERT_OVERWRITE_TABLE:
        setWriteTimer(table.getMetaClient().getCommitActionType());
        break;
      case CLUSTER:
      case COMPACT:
      case LOG_COMPACT:
        tableServiceClient.setTableServiceTimer(operationType);
        break;
      default:
    }

    return table;
  }

  protected boolean loadActiveTimelineOnTableInit() {
    return true;
  }

  /**
   * A write that keys records needs {@link HoodieTableConfig#COMPLEX_KEYGEN_ENCODING} recorded before it keys them.
   * Engines that key records outside the client (Spark, the streamer) record it when ingestion is set up, before
   * this client exists, so the default only checks; a client whose callers hand it keyed records may record it here.
   */
  protected void ensureComplexKeyGenEncodingRecorded(HoodieTableMetaClient metaClient) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    if (KeyGenUtils.requireComplexKeyGenEncodingTracked(tableConfig) && !tableConfig.getComplexKeyGenEncoding().isPresent()) {
      throw new HoodieException(KeyGenUtils.getComplexKeygenEncodingMissingMessage());
    }
  }

  /**
   * Validates the write configuration against the table properties. For writes that key records,
   * ensures the complex key generator encoding is recorded; engines may record a missing encoding.
   *
   * <p>Nothing reconciles the write config against the table beforehand. That is deliberate: the mode
   * is read further down the write path by handles and writer factories, some of which hold no table
   * config at all, so the write config has to be correct on its own rather than corrected on the way
   * in. This gate is what makes that true, by refusing writes whose meta-field settings do not already
   * agree with the table.
   */
  public void validateAgainstTableProperties(HoodieTableMetaClient metaClient, HoodieWriteConfig writeConfig, WriteOperationType operationType) {
    if (WriteOperationType.isInsert(operationType) || WriteOperationType.isChangingRecords(operationType)) {
      ensureComplexKeyGenEncodingRecorded(metaClient);
    }
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    // mismatch of table versions.
    CommonClientUtils.validateTableVersion(tableConfig, writeConfig);

    // Meta-field population is physical, so a writer must not disagree with the table about which
    // meta columns hold values. Compare the full enum rather than the legacy booleans: those collapse
    // every selective mode to false, so a writer claiming COMMIT_TIME_ONLY against a NONE table would
    // slip through and advertise commit times that were never written.
    //
    // hoodie.meta.fields.mode is a table property, changeable only via hudi-cli or an upgrade -- never
    // as a side effect of a write.
    MetaFieldsMode tableMetaFieldsMode = tableConfig.getMetaFieldsMode();

    // The writer's resolved mode must equal the table's. Both directions are wrong, for different
    // reasons: widening would leave earlier commits missing a column later ones have, and readers
    // cannot tell the two apart; narrowing would leave rows the table still advertises as populated,
    // which incremental queries then silently skip. Only hudi-cli or an upgrade may change the mode.
    //
    // HoodieWriteConfig normalizes legacy input into hoodie.meta.fields.mode as its last defaulting
    // step. Consequently this comparison has one source of truth on both sides, including when the
    // caller supplied only the deprecated boolean or no meta-field option at all.
    MetaFieldsMode writeMetaFieldsMode = writeConfig.getMetaFieldsMode();
    if (writeMetaFieldsMode != tableMetaFieldsMode) {
      throw new HoodieException(String.format(
          "%s mismatch: table is %s but the writer requests %s. Meta columns are physical, so the writer must "
              + "match the table%s. Set %s=%s on the writer, or change the table's mode through "
              + "hudi-cli.",
          HoodieTableConfig.META_FIELDS_MODE.key(), tableMetaFieldsMode, writeMetaFieldsMode,
          writeMetaFieldsMode.isWiderThan(tableMetaFieldsMode)
              ? " -- enabling a column now would leave earlier commits without it"
              : " -- writing fewer of them leaves rows the table still advertises as populated",
          HoodieTableConfig.META_FIELDS_MODE.key(), tableMetaFieldsMode));
    }

    // Meta fields can be disabled only when either {@code SimpleKeyGenerator}, {@code ComplexKeyGenerator},
    // {@code NonpartitionedKeyGenerator} is used
    if (!tableConfig.populateMetaFields()) {
      String keyGenClass = KeyGeneratorType.getKeyGeneratorClassName(writeConfig);
      if (StringUtils.isNullOrEmpty(keyGenClass)) {
        keyGenClass = "org.apache.hudi.keygen.SimpleKeyGenerator";
      }
      if (!KeyGeneratorType.isKeyGenValidForDisabledMetaFields(keyGenClass)) {
        throw new HoodieException("Only simple, non-partitioned or complex key generator are supported when meta-fields are disabled. Used: " + keyGenClass);
      }
    }

    // A bloom index needs the record key on disk. Without it the writer never builds a bloom filter
    // (enableBloomFilter is gated on the same flag), so the reader finds no filter in the footer,
    // HoodieKeyLookupHandle#getBloomFilter returns null, and addKey NPEs on the first upsert. Reject
    // the combination here rather than let it fail mid-write with an unattributable
    // NullPointerException.
    if (!tableConfig.isRecordKeyPopulated()) {
      HoodieIndex.IndexType indexType = writeConfig.getIndexType();
      if (indexType == HoodieIndex.IndexType.BLOOM || indexType == HoodieIndex.IndexType.GLOBAL_BLOOM) {
        throw new HoodieException(String.format(
            "%s index requires the %s meta column, which %s=%s does not populate. The bloom filter is "
                + "never written, so lookups would fail on the first upsert. Use SIMPLE, GLOBAL_SIMPLE, "
                + "BUCKET or RECORD_INDEX instead, or use a mode that populates the record key.",
            indexType, HoodieRecord.RECORD_KEY_METADATA_FIELD,
            HoodieTableConfig.META_FIELDS_MODE.key(), tableConfig.getMetaFieldsMode()));
      }
    }
    //Check to make sure it's not a COW table with consistent hashing bucket index
    if (tableConfig.getTableType() == HoodieTableType.COPY_ON_WRITE) {
      HoodieIndex.IndexType indexType = writeConfig.getIndexType();
      if (indexType != null && indexType.equals(HoodieIndex.IndexType.BUCKET)) {
        String bucketEngine = writeConfig.getString("hoodie.index.bucket.engine");
        if (bucketEngine != null && bucketEngine.equals("CONSISTENT_HASHING")) {
          throw new HoodieException("Consistent hashing bucket index does not work with COW table. Use simple bucket index or an MOR table.");
        }
      }
    }
  }

  /**
   * Sets write schema from last instant since deletes may not have schema set in the config.
   */
  protected void setWriteSchemaForDeletes(HoodieTableMetaClient metaClient) {
    HoodieTimeline timeline = metaClient.getActiveTimeline().getCommitsTimeline();
    if (timeline.empty()) {
      throw new HoodieIOException("Deletes issued without any prior commits");
    }
    if (StringUtils.isNullOrEmpty(config.getSchema())) {
      // get schema from lastInstant (replacecommit or commit).
      TableSchemaResolver tableSchemaResolver = new TableSchemaResolver(metaClient);
      Option<HoodieSchema> schema = tableSchemaResolver.getTableSchemaIfPresent(false);
      if (!schema.isPresent() || StringUtils.isNullOrEmpty(schema.get().toString())) {
        throw new HoodieIOException("Latest commit/replacecommit does not have any schema in commit metadata");
      }
      config.setSchema(schema.get().toString());
    }
  }

  /**
   * Called after each write, to release any resources used.
   */
  public void releaseResources(String instantTime) {
    // stop heartbeat for instant
    heartbeatClient.stop(instantTime);
    operationTypesByInstant.remove(instantTime);
  }

  @VisibleForTesting
  public Map<String, WriteOperationType> getOperationTypesByInstant() {
    return Collections.unmodifiableMap(operationTypesByInstant);
  }

  @Override
  public void close() {
    // Stop timeline-server if running
    super.close();
    // Calling this here releases any resources used by your index, so make sure to finish any related operations
    // before this point
    this.index.close();
    this.tableServiceClient.close();
  }

  public void setWriteTimer(String commitType) {
    if (commitType.equals(HoodieTimeline.COMMIT_ACTION)) {
      writeTimer = metrics.getCommitCtx();
    } else if (commitType.equals(HoodieTimeline.DELTA_COMMIT_ACTION)) {
      writeTimer = metrics.getDeltaCommitCtx();
    }
  }

  /**
   * Upgrades the hoodie table if need be when moving to a new Hudi version, and backfills the table configs
   * that readers of the table version need but the table does not carry.
   * This method is called within a lock, except when the Flink stream write coordinator calls it on start.
   * Try to avoid double locking from within this method.
   * @param metaClient instance of {@link HoodieTableMetaClient} to use.
   * @param instantTime instant time of interest if we have one.
   */
  protected void tryUpgrade(HoodieTableMetaClient metaClient, Option<String> instantTime) {
    UpgradeDowngrade upgradeDowngrade =
        new UpgradeDowngrade(metaClient, config, context, upgradeDowngradeHelper);

    if (upgradeDowngrade.needsUpgrade(config.getWriteVersion())) {
      // Ensure no inflight commits by setting EAGER policy and explicitly cleaning all failed commits
      List<String> instantsToRollback = tableServiceClient.getInstantsToRollback(metaClient, HoodieFailedWritesCleaningPolicy.EAGER, instantTime);

      if (!instantsToRollback.isEmpty()) {
        Map<String, Option<HoodiePendingRollbackInfo>> pendingRollbacks = tableServiceClient.getPendingRollbackInfos(metaClient);
        instantsToRollback.forEach(entry -> pendingRollbacks.putIfAbsent(entry, Option.empty()));
        // already called within a lock.
        tableServiceClient.rollbackFailedWrites(pendingRollbacks, true, true);
      }

      new UpgradeDowngrade(metaClient, config, context, upgradeDowngradeHelper)
          .run(config.getWriteVersion(), instantTime.orElse(null));

      metaClient.reloadTableConfig();
      metaClient.reloadActiveTimeline();
    }

    backfillTableConfigs(metaClient);
  }

  private void backfillTableConfigs(HoodieTableMetaClient metaClient) {
    if (!HoodieTableConfig.getMissingKeyGeneratorClass(metaClient.getTableConfig()).isPresent()) {
      return;
    }
    // another writer may have backfilled the table since this meta client loaded its config
    metaClient.reloadTableConfig();
    Option<String> missingKeyGeneratorClass = HoodieTableConfig.getMissingKeyGeneratorClass(metaClient.getTableConfig());
    if (missingKeyGeneratorClass.isPresent()) {
      log.info("Backfilling {}={} for table {}", HoodieTableConfig.KEY_GENERATOR_CLASS_NAME.key(),
          missingKeyGeneratorClass.get(), metaClient.getBasePath());
      Properties updatedProps = new Properties();
      updatedProps.setProperty(HoodieTableConfig.KEY_GENERATOR_CLASS_NAME.key(), missingKeyGeneratorClass.get());
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), updatedProps);
      metaClient.reloadTableConfig();
    }
  }

  private boolean needsUpgradeOrBackfill(HoodieTableMetaClient metaClient) {
    UpgradeDowngrade upgradeDowngrade = new UpgradeDowngrade(metaClient, config, context, upgradeDowngradeHelper);
    return upgradeDowngrade.needsUpgrade(config.getWriteVersion())
        || HoodieTableConfig.getMissingKeyGeneratorClass(metaClient.getTableConfig()).isPresent();
  }

  /**
   * Rolls back the failed delta commits corresponding to the indexing action.
   * <p>
   * TODO(HUDI-5733): This should be cleaned up once the proper fix of rollbacks
   *  in the metadata table is landed.
   *
   * @return {@code true} if rollback happens; {@code false} otherwise.
   */
  public boolean lazyRollbackFailedIndexing() {
    return tableServiceClient.rollbackFailedIndexingCommits();
  }

  /**
   * Rollback failed writes if any.
   *
   * @return true if rollback happened. false otherwise.
   */
  public boolean rollbackFailedWrites(HoodieTableMetaClient metaClient) {
    return tableServiceClient.rollbackFailedWrites(metaClient);
  }

  /**
   * add columns to table.
   *
   * @param colName      col name to be added. if we want to add col to a nested filed, the fullName should be specified
   * @param schema       col type to be added.
   * @param doc          col doc to be added.
   * @param position     col position to be added
   * @param positionType col position change type. now support three change types: first/after/before
   */
  public void addColumn(String colName, HoodieSchema schema, String doc, String position, TableChange.ColumnPositionChange.ColumnPositionType positionType) {
    Pair<InternalSchema, HoodieTableMetaClient> pair = getInternalSchemaAndMetaClient();
    InternalSchema newSchema = new InternalSchemaChangeApplier(pair.getLeft())
        .applyAddChange(colName, InternalSchemaConverter.convertToField(schema), doc, position, positionType);
    commitTableChange(newSchema, pair.getRight());
  }

  public void addColumn(String colName, HoodieSchema schema) {
    addColumn(colName, schema, null, "", TableChange.ColumnPositionChange.ColumnPositionType.NO_OPERATION);
  }

  /**
   * delete columns to table.
   *
   * @param colNames col name to be deleted. if we want to delete col from a nested filed, the fullName should be specified
   */
  public void deleteColumns(String... colNames) {
    Pair<InternalSchema, HoodieTableMetaClient> pair = getInternalSchemaAndMetaClient();
    InternalSchema newSchema = new InternalSchemaChangeApplier(pair.getLeft()).applyDeleteChange(colNames);
    commitTableChange(newSchema, pair.getRight());
  }

  /**
   * rename col name for hudi table.
   *
   * @param colName col name to be renamed. if we want to rename col from a nested filed, the fullName should be specified
   * @param newName new name for current col. no need to specify fullName.
   */
  public void renameColumn(String colName, String newName) {
    Pair<InternalSchema, HoodieTableMetaClient> pair = getInternalSchemaAndMetaClient();
    InternalSchema newSchema = new InternalSchemaChangeApplier(pair.getLeft()).applyRenameChange(colName, newName);
    commitTableChange(newSchema, pair.getRight());
  }

  /**
   * update col nullable attribute for hudi table.
   *
   * @param colName  col name to be changed. if we want to change col from a nested filed, the fullName should be specified
   * @param nullable .
   */
  public void updateColumnNullability(String colName, boolean nullable) {
    Pair<InternalSchema, HoodieTableMetaClient> pair = getInternalSchemaAndMetaClient();
    InternalSchema newSchema = new InternalSchemaChangeApplier(pair.getLeft()).applyColumnNullabilityChange(colName, nullable);
    commitTableChange(newSchema, pair.getRight());
  }

  /**
   * update col Type for hudi table.
   * only support update primitive type to primitive type.
   * cannot update nest type to nest type or primitive type eg: RecordType -> MapType, MapType -> LongType.
   *
   * @param colName col name to be changed. if we want to change col from a nested filed, the fullName should be specified
   * @param newType .
   */
  public void updateColumnType(String colName, Type newType) {
    Pair<InternalSchema, HoodieTableMetaClient> pair = getInternalSchemaAndMetaClient();
    InternalSchema newSchema = new InternalSchemaChangeApplier(pair.getLeft()).applyColumnTypeChange(colName, newType);
    commitTableChange(newSchema, pair.getRight());
  }

  /**
   * update col comment for hudi table.
   *
   * @param colName col name to be changed. if we want to change col from a nested filed, the fullName should be specified
   * @param doc     .
   */
  public void updateColumnComment(String colName, String doc) {
    Pair<InternalSchema, HoodieTableMetaClient> pair = getInternalSchemaAndMetaClient();
    InternalSchema newSchema = new InternalSchemaChangeApplier(pair.getLeft()).applyColumnCommentChange(colName, doc);
    commitTableChange(newSchema, pair.getRight());
  }

  /**
   * reorder the position of col.
   *
   * @param colName column which need to be reordered. if we want to change col from a nested filed, the fullName should be specified.
   * @param referColName reference position.
   * @param orderType col position change type. now support three change types: first/after/before
   */
  public void reOrderColPosition(String colName, String referColName, TableChange.ColumnPositionChange.ColumnPositionType orderType) {
    if (colName == null || orderType == null || referColName == null) {
      return;
    }
    //get internalSchema
    Pair<InternalSchema, HoodieTableMetaClient> pair = getInternalSchemaAndMetaClient();
    InternalSchema newSchema = new InternalSchemaChangeApplier(pair.getLeft())
        .applyReOrderColPositionChange(colName, referColName, orderType);
    commitTableChange(newSchema, pair.getRight());
  }

  public Pair<InternalSchema, HoodieTableMetaClient> getInternalSchemaAndMetaClient() {
    HoodieTableMetaClient metaClient = createMetaClient(true);
    TableSchemaResolver schemaUtil = new TableSchemaResolver(metaClient);
    return Pair.of(getInternalSchema(schemaUtil), metaClient);
  }

  public void commitTableChange(InternalSchema newSchema, HoodieTableMetaClient metaClient) {
    ZeroCopyBootstrapPartitionRegistrar.validateSchemaOnReadChange(metaClient);
    TableSchemaResolver schemaUtil = new TableSchemaResolver(metaClient);
    String historySchemaStr = schemaUtil.getTableHistorySchemaStrFromCommitMetadata().orElseGet(
        () -> SerDeHelper.inheritSchemas(getInternalSchema(schemaUtil), ""));
    HoodieSchema schema = InternalSchemaConverter.convert(newSchema, HoodieSchemaUtils.getRecordQualifiedName(config.getTableName()));
    // Validate before the commit starts, so that a rejected change leaves no instant on the timeline
    createTable(config, metaClient).validateAlterSchema(schema);
    String commitActionType = CommitUtils.getCommitActionType(WriteOperationType.ALTER_SCHEMA, metaClient.getTableType());
    String instantTime = startCommit(commitActionType, metaClient);
    config.setSchema(schema.toString());
    HoodieActiveTimeline timeLine = metaClient.getActiveTimeline();
    HoodieInstant requested = metaClient.createNewInstant(State.REQUESTED, commitActionType, instantTime);
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.setOperationType(WriteOperationType.ALTER_SCHEMA);
    try {
      timeLine.transitionRequestedToInflight(requested, Option.of(metadata));
    } catch (HoodieIOException io) {
      throw new HoodieCommitException("Failed to commit " + instantTime + " unable to save inflight metadata ", io);
    }
    Map<String, String> extraMeta = new HashMap<>();
    extraMeta.put(SerDeHelper.LATEST_SCHEMA, SerDeHelper.toJson(newSchema.setSchemaId(Long.parseLong(instantTime))));
    // try to save history schemas
    FileBasedInternalSchemaStorageManager schemasManager = new FileBasedInternalSchemaStorageManager(metaClient);
    schemasManager.persistHistorySchemaStr(instantTime, SerDeHelper.inheritSchemas(newSchema, historySchemaStr));
    commitStats(instantTime, Collections.emptyList(), Option.of(extraMeta), commitActionType);
  }

  private InternalSchema getInternalSchema(TableSchemaResolver schemaUtil) {
    return schemaUtil.getTableInternalSchemaFromCommitMetadata().orElseGet(() -> {
      try {
        return InternalSchemaConverter.convert(schemaUtil.getTableSchema());
      } catch (Exception e) {
        throw new HoodieException(String.format("cannot find schema for current table: %s", config.getBasePath()));
      }
    });
  }

  private void runPreWriteCleanerPolicy(HoodieTableMetaClient metaClient) {
    if (!config.areTableServicesEnabled()) {
      log.info("Skipping pre-write cleaner policy since table services are disabled");
      return;
    }
    HoodiePreWriteCleanerPolicy policy = config.getPreWriteCleanerPolicy();
    if (policy.isNone()) {
      return;
    }
    switch (policy) {
      case CLEAN:
        clean();
        break;
      case ROLLBACK_FAILED_WRITES:
        rollbackFailedWrites(metaClient);
        break;
      default:
        break;
    }
  }
}
