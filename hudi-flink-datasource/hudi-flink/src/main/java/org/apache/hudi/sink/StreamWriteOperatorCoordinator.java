/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.sink;

import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.CommitUtils;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hive.HiveSyncTool;
import org.apache.hudi.metrics.FlinkHiveSyncMetrics;
import org.apache.hudi.sink.common.AbstractStreamWriteFunction;
import org.apache.hudi.sink.event.Correspondent;
import org.apache.hudi.sink.event.WriteMetadataEvent;
import org.apache.hudi.sink.utils.CoordinationResponseSerDe;
import org.apache.hudi.sink.utils.EventBuffers;
import org.apache.hudi.sink.utils.ExplicitClassloaderThreadFactory;
import org.apache.hudi.sink.utils.HiveSyncContext;
import org.apache.hudi.sink.utils.NonThrownExecutor;
import org.apache.hudi.sink.utils.PendingTransaction;
import org.apache.hudi.sink.utils.WriteTransactionManager;
import org.apache.hudi.sink.validator.FlinkValidatorUtils;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.util.ClientIds;
import org.apache.hudi.util.ClusteringUtil;
import org.apache.hudi.util.CompactionUtil;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.util.StreamerUtil;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationRequestHandler;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ThreadFactory;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN_OR_EQUALS;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;
import static org.apache.hudi.util.StreamerUtil.initTableIfNotExists;

/**
 * {@link OperatorCoordinator} for {@link StreamWriteFunction}.
 *
 * <p>This coordinator starts a new instant when a new checkpoint starts. It commits the instant when all the
 * operator tasks write the buffer successfully for a round of checkpoint.
 *
 * <p>If there is no data for a round of checkpointing,
 * the coordinator will either commit the instant or rolls back it in LAZY cleaning
 * based on the user configuration.
 *
 * <p><h2>Insurance of Exactly Once Semantics</h2></p>
 *
 * <p>Task failover workflow:
 * <pre>
 *                task failover
 *                     |
 *       restored pending instant event ?
 *               /(yes)     \(no)
 *              /            \
 *       resend metadata     |
 *       on every attempt    |
 *              \           /
 *               \         /
 *               attempt > 0 ?
 *               /(yes)     \(no)
 *              /           \
 *       send an empty      no-op
 *       bootstrap event
 *       to clear legacy events
 * </pre>
 *
 * @see StreamWriteFunction         for the data inputs checkpointing and semantics
 * @see AbstractStreamWriteFunction for the bootstrap event sending workflow
 */
@Slf4j
public class StreamWriteOperatorCoordinator
    implements OperatorCoordinator, CoordinationRequestHandler {

  /**
   * Flink sink configuration used to initialize the table, clients and write policies.
   */
  private final Configuration conf;

  /**
   * Copy of the Hadoop configuration, including Hive settings, used for metastore sync.
   */
  private final StorageConfiguration<org.apache.hadoop.conf.Configuration> storageConf;

  /**
   * Flink context for subtask parallelism, metrics, the user code class loader and job failure reporting.
   */
  protected final Context context;

  /**
   * Gateway for each writer subtask, indexed by subtask ID. A slot is null until an attempt
   * is ready and is cleared when that attempt fails.
   */
  private transient SubtaskGateway[] gateways;

  /**
   * Data table client used to create instants, commit writer results and schedule table services.
   */
  private transient HoodieFlinkWriteClient writeClient;

  /**
   * Client for scheduling metadata table compaction. Created only when the coordinator schedules it.
   */
  private transient HoodieFlinkWriteClient metadataWriteClient;

  /**
   * Data table metadata and timeline used to refresh table properties and check for completed instants.
   */
  private transient HoodieTableMetaClient metaClient;

  /**
   * Most recent instant created by the instant request executor. Starts at
   * {@link WriteMetadataEvent#BOOTSTRAP_INSTANT} and is visible to the event and Hive sync threads.
   */
  private volatile String instant = WriteMetadataEvent.BOOTSTRAP_INSTANT;

  /**
   * Pending writes keyed by the previous checkpoint ID reported by each writer.
   * Coordinator snapshots include only transactions with all final batches.
   */
  private transient EventBuffers eventBuffers;

  /**
   * Applies writer reports and checkpoint or recovery decisions to the same pending writes.
   */
  private transient WriteTransactionManager transactions;

  /**
   * Number of data writer subtasks in the current execution. Restored transactions retain
   * the writer counts from their original execution.
   */
  private final int parallelism;

  /**
   * Serializes writer reports, commits, checkpoint snapshots and recovery.
   */
  protected NonThrownExecutor executor;

  /** Creates instants independently so writers can still look up existing instants. */
  protected NonThrownExecutor instantRequestExecutor;

  /**
   * Runs Hive syncs serially after checkpoint commits. Bounded writes sync inline before returning.
   */
  private NonThrownExecutor hiveSyncExecutor;

  /**
   * Hive configuration and sync tool factory shared by checkpoint and end-of-input syncs.
   */
  private HiveSyncContext hiveSyncContext;

  /**
   * Hive sync timing and failure metrics registered with Flink when Hive sync is enabled.
   */
  private FlinkHiveSyncMetrics hiveSyncMetrics;

  /**
   * Write operation, timeline action and service settings resolved once at coordinator startup.
   */
  private transient TableState tableState;

  /**
   * Heartbeat service that keeps this writer's client ID active in multi-writer mode.
   */
  private ClientIds clientIds;

  /**
   * Constructs a StreamingSinkOperatorCoordinator.
   *
   * @param conf    The config options
   * @param context The coordinator context
   */
  public StreamWriteOperatorCoordinator(
      Configuration conf,
      Context context) {
    this.conf = conf;
    this.context = context;
    this.parallelism = context.currentParallelism();
    this.storageConf = HadoopFSUtils.getStorageConfWithCopy(HadoopConfigurations.getHiveConf(conf));
  }

  @Override
  public void start() throws Exception {
    // setup classloader for APIs that use reflection without taking ClassLoader param
    // reference: https://stackoverflow.com/questions/1771679/difference-between-threads-context-class-loader-and-normal-classloader
    Thread.currentThread().setContextClassLoader(getClass().getClassLoader());
    initEventBufferIfNecessary();
    this.tableState = TableState.create(conf);
    this.gateways = new SubtaskGateway[this.parallelism];
    try {
      // init table, create if not exists.
      this.metaClient = initTableIfNotExists(this.conf);
      // a job checks it before its submission, but the table can enable deletion vectors before the job starts again
      StreamerUtil.checkWriteSupported(this.metaClient.getTableConfig(), this.metaClient.getBasePath().toString());
      // the write client must create after the table creation
      this.writeClient = FlinkWriteClients.createWriteClient(conf);
      this.writeClient.tryUpgrade(instant, this.metaClient);
      initMetadataTable(this.writeClient);

      if (tableState.scheduleMdtCompaction) {
        this.metadataWriteClient = StreamerUtil.createMetadataWriteClient(writeClient);
      }

      // start the executor
      this.executor = NonThrownExecutor.builder(log)
          .threadFactory(getThreadFactory("meta-event-handle"))
          .exceptionHook((errMsg, t) -> this.context.failJob(new HoodieException(errMsg, t)))
          .waitForTasksFinish(true).build();
      this.instantRequestExecutor = NonThrownExecutor.builder(log)
          .threadFactory(getThreadFactory("instant-request"))
          .exceptionHook((errMsg, t) -> this.context.failJob(new HoodieException(errMsg, t)))
          .build();
      // start the executor if required
      if (tableState.syncHive) {
        initHiveSync();
      }
      // start client id heartbeats for optimistic concurrency control
      if (OptionsResolver.isMultiWriter(conf)) {
        initClientIds(conf);
      }
      restoreEvents(Long.MAX_VALUE);
    } catch (Exception exception) {
      // Rethrow instead of context.failJob(): failJob triggers an in-graph global failover that
      // keeps this same coordinator instance alive without calling start() again, leaving the
      // half-initialized null fields (executor, writeClient, metaClient ...) to be reused and NPE
      // later. Rethrowing surfaces the failure as a JobMaster start failure so the partially
      // initialized instance is discarded rather than kept serving.
      throw new HoodieException("Failed to start operator coordinator.", exception);
    }
  }

  @Override
  public void close() throws Exception {
    // teardown the resource
    if (executor != null) {
      executor.close();
    }
    if (instantRequestExecutor != null) {
      instantRequestExecutor.close();
    }
    if (hiveSyncExecutor != null) {
      hiveSyncExecutor.close();
    }
    // the write client must close after the executor service
    // because the task in the service may send requests to the embedded timeline service.
    if (writeClient != null) {
      writeClient.close();
    }
    if (metadataWriteClient != null) {
      metadataWriteClient.close();
    }
    this.eventBuffers = null;
    this.transactions = null;
    if (this.clientIds != null) {
      this.clientIds.close();
    }
  }

  @Override
  public void checkpointCoordinator(long checkpointId, CompletableFuture<byte[]> result) {
    executor.execute(
        () -> {
          try {
            result.complete(eventBuffers.snapshot());
          } catch (Throwable throwable) {
            // when a checkpoint fails, throws directly.
            result.completeExceptionally(
                new CompletionException(
                    String.format("Failed to checkpoint Instant %s for source %s",
                        this.instant, this.getClass().getSimpleName()), throwable));
          }
        }, "taking checkpoint %d", checkpointId
    );
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) {
    executor.execute(
        () -> {
          boolean committed = transactions.commitBefore(checkpointId);
          scheduleTableServices(committed);
          if (committed) {
            syncHiveAsync();
          }
        }, "commits the instant %s", this.instant
    );
  }

  @Override
  public void resetToCheckpoint(long checkpointID, byte[] checkpointData) {
    if (checkpointData != null) {
      // resetToCheckpoint() is called in two cases:
      // 1. The job is restarted from state, start() will be called later.
      // 2. The job is recovered from global failover. The coordinator is already started, and start() will not be called again.
      if (this.eventBuffers == null) {
        // case1: the events restore is moved to start() since it requires the write/meta client instantiation.
        initEventBuffer();
        eventBuffers.restore(checkpointData);
      } else {
        // case2: wait for queued events and commits before restoring, and finish recovery before returning.
        executor.executeSync(() -> restoreEvents(checkpointID), "restore events for checkpoint %d", checkpointID);
      }
    }
  }

  @Override
  public void handleEventFromOperator(int subtask, int attemptNumber, OperatorEvent operatorEvent) {
    handleEventFromOperator(subtask, operatorEvent);
  }

  @VisibleForTesting
  public void handleEventFromOperator(int subtask, OperatorEvent operatorEvent) {
    ValidationUtils.checkState(operatorEvent instanceof WriteMetadataEvent,
        "The coordinator can only handle WriteMetaEvent");
    WriteMetadataEvent event = (WriteMetadataEvent) operatorEvent;

    if (event.isEndInput()) {
      // Flink can finish a bounded job as soon as the last end-of-input callback returns.
      executor.executeSync(() -> handleEndInputEvent(event), "handle end input event for instant %s", this.instant);
    } else {
      executor.execute(
          () -> {
            if (event.isBootstrap()) {
              handleBootstrapEvent(event);
            } else {
              handleWriteMetaEvent(event);
            }
          }, "handle write metadata event for instant %s", this.instant
      );
    }
  }

  @VisibleForTesting
  public void subtaskFailed(int i, @Nullable Throwable throwable) {
    // no operation
  }

  @Override
  public void subtaskReset(int i, long resetCkpId) {
    // There exists pending instants waiting for recommiting.
    if (tableState.isRecordLevelIndex && eventBuffers.hasTransactionsBefore(resetCkpId)) {
      // use sync execution here to make sure the recommitting finishes before RLI bootstrapping
      executor.executeSync(() -> transactions.commitBefore(resetCkpId), "Recommit pending instants on resetting subtask %s to checkpoint: %s.", i, resetCkpId);
    }
  }

  @VisibleForTesting
  public void subtaskReady(int i, SubtaskGateway subtaskGateway) {
    this.gateways[i] = subtaskGateway;
  }

  @Override
  public void executionAttemptFailed(int i, int attemptNumber, Throwable reason) {
    subtaskReady(i, null);
  }

  @Override
  public void executionAttemptReady(int i, int attemptNumber, SubtaskGateway gateway) {
    subtaskReady(i, gateway);
  }

  @Override
  public CompletableFuture<CoordinationResponse> handleCoordinationRequest(CoordinationRequest request) {
    if (request instanceof Correspondent.InstantTimeRequest) {
      return handleInstantRequest((Correspondent.InstantTimeRequest) request);
    }
    if (request instanceof Correspondent.InflightInstantsRequest) {
      return handleInFlightInstantsRequest((Correspondent.InflightInstantsRequest) request);
    }
    throw new HoodieException("Unexpected coordination request type: " + request.getClass().getSimpleName());
  }

  private CompletableFuture<CoordinationResponse> handleInstantRequest(Correspondent.InstantTimeRequest request) {
    long checkpointId = request.getCheckpointId();
    // Existing instants must remain available while another checkpoint's creation is blocked.
    PendingTransaction transaction = eventBuffers.getTransaction(checkpointId);
    if (transaction == null && !isInstantCreationBlocked(checkpointId) && !instantRequestExecutor.hasRunningTasks()) {
      instantRequestExecutor.execute(() -> {
        if (eventBuffers.getTransaction(checkpointId) == null && !isInstantCreationBlocked(checkpointId)) {
          eventBuffers.startTransaction(checkpointId, startInstant());
        }
      }, "request instant time");
      transaction = eventBuffers.getTransaction(checkpointId);
    }
    String instantTime = transaction == null ? null : transaction.getInstantTime();
    return CompletableFuture.completedFuture(CoordinationResponseSerDe.wrap(Correspondent.InstantTimeResponse.getInstance(instantTime)));
  }

  /**
   * Defers new instant creation while an earlier checkpoint has a pending instant, even without write metadata events.
   * Later checkpoints belong to an abandoned attempt when a writer requests an earlier checkpoint after recovery.
   */
  private boolean isInstantCreationBlocked(long checkpointId) {
    return OptionsResolver.isBlockingInstantGeneration(conf) && eventBuffers.hasTransactionsBefore(checkpointId);
  }

  private CompletableFuture<CoordinationResponse> handleInFlightInstantsRequest(Correspondent.InflightInstantsRequest request) {
    CoordinationResponse coordinationResponse = Correspondent.InflightInstantsResponse.getInstance(eventBuffers.getAllCheckpointIdAndInstants());
    return CompletableFuture.completedFuture(CoordinationResponseSerDe.wrap(coordinationResponse));
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private void restoreEvents(long checkpointId) {
    if (eventBuffers.hasEvents()) {
      HoodieTimeline completedTimeline = metaClient.reloadActiveTimeline().filterCompletedInstants();
      transactions.restoreBefore(checkpointId, completedTimeline::containsInstant);
      metaClient.reloadActiveTimeline();
    }
  }

  private ThreadFactory getThreadFactory(String threadName) {
    return new ExplicitClassloaderThreadFactory(threadName, context.getUserCodeClassloader());
  }

  private void initHiveSync() {
    this.hiveSyncExecutor = NonThrownExecutor.builder(log)
        .threadFactory(getThreadFactory("hive-sync"))
        .waitForTasksFinish(true).build();
    this.hiveSyncContext = HiveSyncContext.create(conf, this.storageConf);
    this.hiveSyncMetrics = FlinkHiveSyncMetrics.register(context.metricGroup(), hiveSyncContext.isDetailedMetricsEnabled());
  }

  private void syncHiveAsync() {
    if (tableState.syncHive) {
      this.hiveSyncExecutor.execute(this::doSyncHive, "sync hive metadata for instant %s", this.instant);
    }
  }

  private void syncHive() {
    if (tableState.syncHive) {
      doSyncHive();
      log.info("Sync hive metadata for instant {} success!", this.instant);
    }
  }

  /**
   * Sync hoodie table metadata to Hive metastore.
   */
  public void doSyncHive() {
    HoodieTimer timer = HoodieTimer.start();
    try (HiveSyncTool syncTool = createHiveSyncTool()) {
      if (!syncTool.isSyncClientInitialized()) {
        hiveSyncMetrics.markSyncFailed(timer.endTimer());
        return;
      }
      try {
        syncTool.syncHoodieTable();
      } finally {
        hiveSyncMetrics.updateSyncMetrics(syncTool.getSyncMetrics());
      }
    } catch (Throwable t) {
      hiveSyncMetrics.markSyncFailed(timer.endTimer());
      throw t;
    }
    hiveSyncMetrics.markSyncSucceeded(timer.endTimer());
  }

  /**
   * Builds the sync tool. With detailed metrics enabled, records how long that took even when it
   * fails, as when the metastore cannot be reached.
   */
  private HiveSyncTool createHiveSyncTool() {
    if (!hiveSyncContext.isDetailedMetricsEnabled()) {
      return hiveSyncContext.hiveSyncTool();
    }
    HoodieTimer timer = HoodieTimer.start();
    try {
      return hiveSyncContext.hiveSyncTool();
    } finally {
      hiveSyncMetrics.updateInitDuration(timer.endTimer());
    }
  }

  private void scheduleTableServices(boolean committed) {
    // if compaction is on, schedule the compaction
    if (tableState.scheduleCompaction) {
      CompactionUtil.scheduleCompaction(writeClient, tableState.isDeltaTimeCompaction, committed);
    }
    if (tableState.scheduleMdtCompaction) {
      // schedule compaction for the metadata table
      CompactionUtil.scheduleMetadataCompaction(metadataWriteClient, committed);
    }
    // if clustering is on, schedule the clustering
    if (tableState.scheduleClustering) {
      ClusteringUtil.scheduleClustering(conf, writeClient, committed);
    }
  }

  private static void initMetadataTable(HoodieFlinkWriteClient<?> writeClient) {
    writeClient.initMetadataTable();
  }

  private void initClientIds(Configuration conf) {
    this.clientIds = ClientIds.builder().conf(conf).build();
    this.clientIds.start();
  }

  private void initEventBufferIfNecessary() {
    if (this.eventBuffers != null) {
      return;
    }
    initEventBuffer();
  }

  private void initEventBuffer() {
    this.eventBuffers = EventBuffers.getInstance(conf, parallelism);
    this.transactions = new WriteTransactionManager(eventBuffers, conf, new TableCommitter());
  }

  private String startInstant() {
    // Refresh table properties and the timeline before validating the new write.
    this.metaClient.reload();
    // Validate the write and refresh the last txn metadata.
    this.writeClient.preTxn(tableState.operationType, this.metaClient);
    // put the assignment in front of metadata generation,
    // because the instant request from write task is asynchronous.
    this.instant = this.writeClient.startCommit(tableState.commitAction, this.metaClient);
    this.metaClient.getActiveTimeline().transitionRequestedToInflight(tableState.commitAction, this.instant);
    // start commit for MDT if streaming writes to MDT is enabled
    if (tableState.isStreamingIndexWriteEnabled) {
      this.writeClient.startCommitForMetadataTable(this.instant, this.writeClient.getHoodieTable());
    }
    this.writeClient.setWriteTimer(tableState.commitAction);
    log.info("Create instant [{}] for table [{}] with type [{}]", this.instant,
        this.conf.get(FlinkOptions.TABLE_NAME), conf.get(FlinkOptions.TABLE_TYPE));
    return this.instant;
  }

  private void handleBootstrapEvent(WriteMetadataEvent event) {
    boolean committed = transactions.handleBootstrap(event);
    if (committed && tableState.isRecordLevelIndex) {
      context.failJob(new HoodieException("There are pending instants recommitted on job restart,"
          + "triggering a global failover so that RLI bootstrap operator can load the record level index completely."));
    }
  }

  private void handleEndInputEvent(WriteMetadataEvent event) {
    if (transactions.handleEndInput(event)) {
      syncHive();
      scheduleTableServices(true);
    }
  }

  private void handleWriteMetaEvent(WriteMetadataEvent event) {
    // A writer may have flushed an older instant before the next instant was created.
    ValidationUtils.checkState(compareTimestamps(instant, GREATER_THAN_OR_EQUALS, event.getInstantTime()),
        () -> String.format("Receive an unexpected event for instant %s from task %d", event.getInstantTime(), event.getTaskID()));
    transactions.addFlush(event);
  }

  /** Performs storage operations for the transaction manager using the coordinator's clients. */
  private final class TableCommitter implements WriteTransactionManager.Committer {
    @Override
    public boolean isCompletedAfterRefresh(String instantTime) {
      return metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(instantTime);
    }

    @Override
    public boolean isCompleted(String instantTime) {
      return metaClient.getActiveTimeline().filterCompletedInstants().containsInstant(instantTime);
    }

    @Override
    public void restartHeartbeat(String instantTime) {
      writeClient.restartHeartbeat(instantTime);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void commit(long checkpointId, String instantTime, List<WriteStatus> data, List<WriteStatus> index) {
      HashMap<String, String> checkpointCommitMetadata = new HashMap<>();
      StreamerUtil.addFlinkCheckpointIdIntoMetaData(conf, checkpointCommitMetadata, checkpointId);
      StreamerUtil.addKafkaOffsetMetaData(conf, checkpointCommitMetadata, checkpointId);
      Map<String, List<String>> partitionToReplacedFileIds = tableState.isOverwrite
          ? writeClient.getPartitionToReplacedFileIds(tableState.operationType, data)
          : Collections.emptyMap();
      List<WriteStatus> allWriteStatuses = Stream.concat(data.stream(), index.stream()).collect(Collectors.toList());

      FlinkValidatorUtils.runValidators(conf, instantTime, allWriteStatuses,
          checkpointCommitMetadata, () -> StreamerUtil.getPreviousCommitMetadata(metaClient));

      boolean success = writeClient.commit(instantTime, allWriteStatuses, Option.of(checkpointCommitMetadata),
          tableState.commitAction, partitionToReplacedFileIds);
      if (!success) {
        throw new HoodieException(String.format("Commit instant [%s] failed!", instantTime));
      }
    }

    @Override
    public void cleanResources(String instantTime) {
      writeClient.cleanResources(instantTime);
    }
  }

  @VisibleForTesting
  public PendingTransaction getPendingTransaction() {
    return this.eventBuffers.getTransaction(this.instant);
  }

  @VisibleForTesting
  public PendingTransaction getPendingTransaction(long checkpointId) {
    return this.eventBuffers.getTransaction(checkpointId);
  }

  @VisibleForTesting
  public String getInstant() {
    return instant;
  }

  @VisibleForTesting
  public Context getContext() {
    return context;
  }

  @VisibleForTesting
  public HoodieFlinkWriteClient getWriteClient() {
    return writeClient;
  }

  @VisibleForTesting
  public void setExecutor(NonThrownExecutor executor) throws Exception {
    if (this.executor != null) {
      this.executor.close();
    }
    this.executor = executor;
  }

  @VisibleForTesting
  public void setInstantRequestExecutor(NonThrownExecutor executor) throws Exception {
    if (this.instantRequestExecutor != null) {
      this.instantRequestExecutor.close();
    }
    this.instantRequestExecutor = executor;
  }

  // -------------------------------------------------------------------------
  //  Inner Class
  // -------------------------------------------------------------------------

  /**
   * Provider for {@link StreamWriteOperatorCoordinator}.
   */
  @AllArgsConstructor
  public static class Provider implements OperatorCoordinator.Provider {
    @Getter
    private final OperatorID operatorId;
    private final Configuration conf;

    @Override
    public OperatorCoordinator create(Context context) {
      return new StreamWriteOperatorCoordinator(this.conf, context);
    }
  }

  /**
   * Write and table service settings derived from the sink configuration.
   */
  private static class TableState implements Serializable {
    /** Serialization version of the resolved table settings. */
    private static final long serialVersionUID = 1L;

    /** Write operation used to prepare transactions and identify replaced file groups. */
    final WriteOperationType operationType;

    /** Timeline action derived from the write operation and table type. */
    final String commitAction;

    /** Whether commits must include the file IDs replaced by an overwrite. */
    final boolean isOverwrite;

    /** Whether the coordinator schedules compaction for the data table. */
    final boolean scheduleCompaction;

    /** Whether the coordinator schedules compaction for the metadata table. */
    final boolean scheduleMdtCompaction;

    /** Whether the coordinator schedules clustering for the data table. */
    final boolean scheduleClustering;

    /** Whether to sync committed table changes to the Hive metastore. */
    final boolean syncHive;

    /** Whether the Hudi metadata table is enabled. */
    final boolean syncMetadata;

    /** Whether elapsed time can trigger compaction even when a checkpoint produces no commit. */
    final boolean isDeltaTimeCompaction;

    /** Whether each new data instant also starts a metadata table instant for streaming index writes. */
    final boolean isStreamingIndexWriteEnabled;

    /** Whether recovery must finish recommitting writes before record-level index readers start. */
    final boolean isRecordLevelIndex;

    private TableState(Configuration conf) {
      this.operationType = WriteOperationType.fromValue(conf.get(FlinkOptions.OPERATION));
      this.commitAction = CommitUtils.getCommitActionType(this.operationType,
          HoodieTableType.valueOf(conf.get(FlinkOptions.TABLE_TYPE).toUpperCase(Locale.ROOT)));
      this.isOverwrite = WriteOperationType.isOverwrite(this.operationType);
      this.scheduleCompaction = OptionsResolver.needsScheduleCompaction(conf);
      this.scheduleClustering = OptionsResolver.needsScheduleClustering(conf);
      this.scheduleMdtCompaction = OptionsResolver.needsScheduleMdtCompaction(conf);
      this.syncHive = conf.get(FlinkOptions.HIVE_SYNC_ENABLED);
      this.syncMetadata = conf.get(FlinkOptions.METADATA_ENABLED);
      this.isDeltaTimeCompaction = OptionsResolver.isDeltaTimeCompaction(conf);
      this.isStreamingIndexWriteEnabled = OptionsResolver.isStreamingIndexWriteEnabled(conf);
      this.isRecordLevelIndex = OptionsResolver.isGlobalRecordLevelIndex(conf) || OptionsResolver.isRecordLevelIndex(conf);
    }

    public static TableState create(Configuration conf) {
      return new TableState(conf);
    }
  }
}
