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
import org.apache.hudi.common.model.HoodiePreWriteCleanerPolicy;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.CommitUtils;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.SerializationUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.Pair;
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
import org.apache.hudi.sink.utils.EventBuffers.EventBuffer;
import org.apache.hudi.sink.utils.ExplicitClassloaderThreadFactory;
import org.apache.hudi.sink.utils.HiveSyncContext;
import org.apache.hudi.sink.utils.NonThrownExecutor;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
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
   * Config options.
   */
  private final Configuration conf;

  /**
   * Hive config options.
   */
  private final StorageConfiguration<org.apache.hadoop.conf.Configuration> storageConf;

  /**
   * Coordinator context.
   */
  protected final Context context;

  /**
   * Gateways for sending events to sub-tasks.
   */
  private transient SubtaskGateway[] gateways;

  /**
   * Write client.
   */
  private transient HoodieFlinkWriteClient writeClient;

  /**
   * Write client for the metadata table.
   */
  private transient HoodieFlinkWriteClient metadataWriteClient;

  /**
   * Meta client.
   */
  private transient HoodieTableMetaClient metaClient;

  /**
   * Current REQUESTED instant, for validation.
   */
  private volatile String instant = WriteMetadataEvent.BOOTSTRAP_INSTANT;

  /**
   * Event buffers for checkpointing.
   *
   * <p>It's a map of {checkpointId -> (instant, events)}.
   *
   * <p>A checkpoint ack event of one instant implies
   * that the instant write succeed then we can commit it.
   */
  private transient EventBuffers eventBuffers;

  /**
   * Task number of the operator.
   */
  private final int parallelism;

  /**
   * A single-thread executor to handle all the write metadata events.
   */
  protected NonThrownExecutor executor;

  /**
   * A single-thread executor to handle the coordination request from operators.
   */
  protected NonThrownExecutor instantRequestExecutor;

  /**
   * A single-thread executor to handle asynchronous hive sync.
   */
  private NonThrownExecutor hiveSyncExecutor;

  /**
   * A single-thread executor that rolls back failed writes off the instant request path.
   *
   * <p>Only instantiated when the pre-write cleaner policy is
   * {@link HoodiePreWriteCleanerPolicy#ASYNC_ROLLBACK_FAILED_WRITES}, in which case the inline
   * rollback inside {@code startCommit} is a no-op and this executor drives it instead.
   *
   * <p>A plain executor with a daemon thread rather than a {@link NonThrownExecutor}: closing the
   * latter awaits termination, and {@link #close()} runs on the JobManager main thread, where any
   * wait stalls every JobMaster RPC.
   */
  private ExecutorService rollbackExecutor;

  /**
   * A dedicated write client for the asynchronous rollback.
   *
   * <p>It must not be shared with {@link #writeClient}: the rollback runs through the table service
   * client whose {@code TransactionManager} tracks a single state-change owner, so driving it from
   * two threads can leave the table lock held after the losing thread ends its state change.
   */
  private HoodieFlinkWriteClient<?> rollbackWriteClient;

  /**
   * Guards {@link #rollbackWriteClient} against a double close: on shutdown the client is closed by
   * whichever of {@link #close()} and the abandoned rollback task gets there last.
   */
  private final AtomicBoolean rollbackWriteClientClosed = new AtomicBoolean();

  /**
   * Flag that keeps at most one asynchronous rollback in flight; a skipped round is retried on the
   * next checkpoint rather than queued.
   */
  private volatile boolean rollbackInFlight;

  /**
   * Context that holds variables for asynchronous hive sync.
   */
  private HiveSyncContext hiveSyncContext;

  /**
   * Metrics for hive sync, registered on the coordinator's metric group when hive sync is enabled.
   */
  private FlinkHiveSyncMetrics hiveSyncMetrics;

  /**
   * The table state.
   */
  private transient TableState tableState;

  /**
   * The client id heartbeats.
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
      if (this.writeClient.getConfig().getPreWriteCleanerPolicy().isAsyncRollbackFailedWrites()) {
        // A daemon thread, so an abandoned rollback never holds up JVM exit. A rollback failure is
        // logged and retried on the next checkpoint, the same way the clean sink treats a failed
        // clean, so the task swallows its own errors rather than failing the job.
        this.rollbackExecutor = Executors.newSingleThreadExecutor(
            daemonThreadFactory("prewrite-rollback"));
        this.rollbackWriteClient = FlinkWriteClients.createWriteClient(conf);
        // Roll back leftovers from a previous run right away rather than waiting for the first
        // checkpoint to complete; this is the case the pre-write rollback exists for.
        scheduleAsyncRollback();
      }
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
    if (rollbackExecutor != null) {
      // Deliberately no awaitTermination: close() runs on the JobManager main thread, so waiting for
      // an in-flight rollback stalls every JobMaster RPC and can fail the application during a
      // restart. Rollback is idempotent and marker based, so abandoning one is safe: whatever is
      // left behind is picked up by the next coordinator that starts.
      // shutdown() rather than shutdownNow(): an interrupt lands inside the listing and deletion
      // the rollback is doing, where a ClosedByInterruptException aborts the cleanup half way and
      // leaves the rollback heartbeat behind, blocking the retry until that heartbeat expires.
      // There is nothing to gain by interrupting: the thread is a daemon and nothing waits on it.
      rollbackExecutor.shutdown();
    }
    // the write client must close after the executor service
    // because the task in the service may send requests to the embedded timeline service.
    if (writeClient != null) {
      writeClient.close();
    }
    if (metadataWriteClient != null) {
      metadataWriteClient.close();
    }
    if (!rollbackInFlight) {
      // An in-flight rollback is still using the client; it closes the client itself when it ends.
      closeRollbackWriteClient();
    }
    this.eventBuffers = null;
    if (this.clientIds != null) {
      this.clientIds.close();
    }
  }

  @Override
  public void checkpointCoordinator(long checkpointId, CompletableFuture<byte[]> result) {
    executor.execute(
        () -> {
          try {
            byte[] eventBytes = SerializationUtils.serialize(this.eventBuffers.getAllCompletedEvents());
            result.complete(eventBytes);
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
          // for streaming mode, commits the ever received events anyway,
          // the stream write task snapshot and flush the data buffer synchronously in sequence,
          // so a successful checkpoint subsumes the old one(follows the checkpoint subsuming contract)
          final boolean committed = commitInstants(checkpointId);
          // schedules the compaction or clustering if it is enabled in stream execution mode
          scheduleTableServices(committed);

          if (committed) {
            // sync Hive if is enabled
            syncHiveAsync();
          }
          // rolls back failed writes off the instant request path
          scheduleAsyncRollback();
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
        this.eventBuffers.addEventsToBuffer(SerializationUtils.deserialize(checkpointData));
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
      // handle end input event synchronously
      // wrap handleEndInputEvent in executeSync to preserve the order of events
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
    if (tableState.isRecordLevelIndex && !eventBuffers.getPendingInstantsBefore(resetCkpId).isEmpty()) {
      // use sync execution here to make sure the recommitting finishes before RLI bootstrapping
      executor.executeSync(() -> commitInstants(resetCkpId), "Recommit pending instants on resetting subtask %s to checkpoint: %s.", i, resetCkpId);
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
    Pair<String, EventBuffer> instantTimeAndEventBuffer = this.eventBuffers.getInstantAndEventBuffer(checkpointId);
    if (instantTimeAndEventBuffer == null && !isInstantCreationBlocked(checkpointId) && !instantRequestExecutor.hasRunningTasks()) {
      instantRequestExecutor.execute(() -> {
        if (this.eventBuffers.getInstantAndEventBuffer(checkpointId) == null && !isInstantCreationBlocked(checkpointId)) {
          this.eventBuffers.initNewEventBuffer(checkpointId, startInstant());
        }
      }, "request instant time");
      instantTimeAndEventBuffer = this.eventBuffers.getInstantAndEventBuffer(checkpointId);
    }
    String instantTime = instantTimeAndEventBuffer == null ? null : instantTimeAndEventBuffer.getLeft();
    return CompletableFuture.completedFuture(CoordinationResponseSerDe.wrap(Correspondent.InstantTimeResponse.getInstance(instantTime)));
  }

  /**
   * Defers new instant creation while an earlier checkpoint has a pending instant, even without write metadata events.
   * Later checkpoints belong to an abandoned attempt when a writer requests an earlier checkpoint after recovery.
   */
  private boolean isInstantCreationBlocked(long checkpointId) {
    return OptionsResolver.isBlockingInstantGeneration(conf) && !eventBuffers.getPendingInstantsBefore(checkpointId).isEmpty();
  }

  private CompletableFuture<CoordinationResponse> handleInFlightInstantsRequest(Correspondent.InflightInstantsRequest request) {
    CoordinationResponse coordinationResponse = Correspondent.InflightInstantsResponse.getInstance(eventBuffers.getAllCheckpointIdAndInstants());
    return CompletableFuture.completedFuture(CoordinationResponseSerDe.wrap(coordinationResponse));
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private void restoreEvents(long checkpointId) {
    if (this.eventBuffers.nonEmpty()) {
      final HoodieTimeline completedTimeline = this.metaClient.reloadActiveTimeline().filterCompletedInstants();
      this.eventBuffers.getEventBufferStream()
          .filter(entry -> entry.getKey() < checkpointId)
          .forEach(entry -> recommitInstant(completedTimeline, entry.getKey(), entry.getValue().getLeft(), entry.getValue().getRight()));
      this.metaClient.reloadActiveTimeline();
    }
  }

  private ThreadFactory getThreadFactory(String threadName) {
    return new ExplicitClassloaderThreadFactory(threadName, context.getUserCodeClassloader());
  }

  private ThreadFactory daemonThreadFactory(String threadName) {
    final ThreadFactory delegate = getThreadFactory(threadName);
    return runnable -> {
      Thread thread = delegate.newThread(runnable);
      thread.setDaemon(true);
      return thread;
    };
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

  private void scheduleTableServices(Boolean committed) {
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
    // initialize event buffer
    this.eventBuffers = EventBuffers.getInstance(conf, this.parallelism);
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

  /**
   * Submits a rollback of failed writes to the dedicated rollback executor, if one is configured.
   *
   * <p>This is deliberately fire-and-forget: nothing on the instant request path or the checkpoint
   * path ever waits for it. When a rollback is still running, this round is skipped and the next
   * checkpoint retries, so slow rollbacks cannot queue up behind each other.
   *
   * <p>Under the LAZY failed writes cleaning policy the instants picked up here are selected by
   * expired heartbeat, so an instant that is still being written by a live writer is never a
   * candidate and running late is harmless. For the same reason {@link #close()} abandons a running
   * rollback instead of waiting for it.
   */
  private void scheduleAsyncRollback() {
    if (rollbackExecutor == null || rollbackInFlight) {
      return;
    }
    rollbackInFlight = true;
    rollbackExecutor.execute(() -> {
      try {
        rollbackWriteClient.rollbackFailedWrites(rollbackWriteClient.getHoodieTable().getMetaClient());
      } catch (Throwable throwable) {
        // The thread factory installs a fatal uncaught exception handler, so the task must not let
        // anything escape: a failed rollback is retried on the next checkpoint instead.
        log.error("Error rolling back failed writes for table {}",
            conf.get(FlinkOptions.TABLE_NAME), throwable);
      } finally {
        rollbackInFlight = false;
        if (rollbackExecutor.isShutdown()) {
          // The coordinator closed while this rollback was running and left the client to us.
          closeRollbackWriteClient();
        }
      }
    });
  }

  /**
   * Closes the rollback write client at most once, whichever of {@link #close()} and an abandoned
   * rollback task reaches it last.
   */
  private void closeRollbackWriteClient() {
    if (rollbackWriteClient != null && rollbackWriteClientClosed.compareAndSet(false, true)) {
      rollbackWriteClient.close();
    }
  }

  /**
   * Recommits the last inflight instant if the write metadata checkpoint successfully
   * but was not committed due to some rare cases.
   */
  private boolean recommitInstant(long checkpointId, String instant, EventBuffer bootstrapBuffer) {
    HoodieTimeline completedTimeline = this.metaClient.getActiveTimeline().filterCompletedInstants();
    return recommitInstant(completedTimeline, checkpointId, instant, bootstrapBuffer);
  }

  /**
   * Recommits the last inflight instant if the write metadata checkpoint successfully
   * but was not committed due to some rare cases.
   */
  private boolean recommitInstant(HoodieTimeline completedTimeline, long checkpointId, String instant, EventBuffer bootstrapBuffer) {
    if (!completedTimeline.containsInstant(instant)) {
      log.info("Recommit instant {}", instant);
      // Recommit should start heartbeat for lazy failed writes clean policy to avoid aborting for heartbeat expired;
      // The following up checkpoints would recommit the instant.
      writeClient.restartHeartbeat(instant);
      return commitInstant(checkpointId, instant, bootstrapBuffer);
    } else {
      // clean the corresponding event buffer if the instant is already committed.
      eventBuffers.reset(checkpointId);
      writeClient.cleanResources(instant);
      return false;
    }
  }

  private void handleBootstrapEvent(WriteMetadataEvent event) {
    if (event.getInstantTime().equals(WriteMetadataEvent.BOOTSTRAP_INSTANT)) {
      this.eventBuffers.cleanLegacyEvents(event);
      return;
    }
    // The writer may have observed a pending instant before its normal commit finished.
    // Do not recreate the committed buffer when that bootstrap event arrives later.
    if (this.eventBuffers.getEventBuffer(event.getCheckpointId()) == null
        && this.metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(event.getInstantTime())) {
      return;
    }
    EventBuffer bootstrapBuffer = this.eventBuffers.getOrCreateBootstrapBuffer(event);
    bootstrapBuffer.addBootstrapEvent(event);
    if (bootstrapBuffer.allBootstrapEventsReceived()) {
      // start to recommit the instant.
      boolean committed = recommitInstant(event.getCheckpointId(), event.getInstantTime(), bootstrapBuffer);
      if (committed && tableState.isRecordLevelIndex) {
        context.failJob(new HoodieException("There are pending instants recommitted on job restart,"
            + "triggering a global failover so that RLI bootstrap operator can load the record level index completely."));
      }
    }
  }

  private void handleEndInputEvent(WriteMetadataEvent event) {
    EventBuffer eventBuffer = this.eventBuffers.addEventToBuffer(event);
    if (eventBuffer.allEventsReceived()) {
      // start to commit the instant.
      boolean committed = commitInstant(event.getCheckpointId(), event.getInstantTime(), eventBuffer);
      if (committed) {
        // sync Hive synchronously if it is enabled in batch mode.
        syncHive();
        // schedules the compaction or clustering if it is enabled in batch execution mode
        scheduleTableServices(true);
      }
    }
  }

  private void handleWriteMetaEvent(WriteMetadataEvent event) {
    // the write task does not block after checkpointing(and before it receives a checkpoint success event),
    // if it checkpoints succeed then flushes the data buffer again before this coordinator receives a checkpoint
    // success event, the data buffer would flush with an older instant time.
    ValidationUtils.checkState(
        compareTimestamps(this.instant, GREATER_THAN_OR_EQUALS, event.getInstantTime()),
        String.format("Receive an unexpected event for instant %s from task %d",
            event.getInstantTime(), event.getTaskID()));

    this.eventBuffers.addEventToBuffer(event);
  }

  /**
   * Commits the instant.
   */
  private boolean commitInstants(long checkpointId) {
    // use < instead of <= because the write metadata event sends the last known checkpoint id which is smaller than the current one.
    List<Boolean> result = this.eventBuffers.getEventBufferStream().filter(entry -> entry.getKey() < checkpointId)
        .map(entry -> commitInstant(entry.getKey(), entry.getValue().getLeft(), entry.getValue().getRight())).collect(Collectors.toList());
    return result.stream().anyMatch(i -> i);
  }

  /**
   * Commits the instant.
   *
   * @return true if the write statuses are committed successfully.
   */
  private boolean commitInstant(long checkpointId, String instant, EventBuffer eventBuffer) {
    if (eventBuffer.isEmptyDataWriteBuffer()) {
      // all the data write tasks are reset by failover, reset the while buffer and returns early.
      this.eventBuffers.reset(checkpointId);
      // stop the heart beat for lazy cleaning
      writeClient.cleanResources(instant);
      return false;
    }

    List<WriteStatus> dataWriteResults = eventBuffer.collectDataWriteStatuses();
    if (dataWriteResults.isEmpty() && !OptionsResolver.allowCommitOnEmptyBatch(conf)) {
      // No data has written, reset the buffer and returns early
      this.eventBuffers.reset(checkpointId);
      // stop the heart beat for lazy cleaning
      writeClient.cleanResources(instant);
      return false;
    }
    doCommit(checkpointId, instant, dataWriteResults, eventBuffer.collectIndexWriteStatuses());
    return true;
  }

  /**
   * Performs the actual commit action.
   */
  @SuppressWarnings("unchecked")
  private void doCommit(long checkpointId, String instant, List<WriteStatus> dataWriteResults, List<WriteStatus> indexWriteResults) {
    // commit and error logging
    HashMap<String, String> checkpointCommitMetadata = new HashMap<>();
    StreamerUtil.addFlinkCheckpointIdIntoMetaData(conf, checkpointCommitMetadata, checkpointId);
    StreamerUtil.addKafkaOffsetMetaData(conf, checkpointCommitMetadata, checkpointId);
    final Map<String, List<String>> partitionToReplacedFileIds = tableState.isOverwrite
        ? writeClient.getPartitionToReplacedFileIds(tableState.operationType, dataWriteResults)
        : Collections.emptyMap();
    List<WriteStatus> allWriteStatus = Stream.concat(dataWriteResults.stream(), indexWriteResults.stream()).collect(Collectors.toList());

    // Run pre-commit validators (if configured) before finalizing the commit
    FlinkValidatorUtils.runValidators(conf, instant, allWriteStatus,
        checkpointCommitMetadata, () -> StreamerUtil.getPreviousCommitMetadata(this.metaClient));

    boolean success = writeClient.commit(instant, allWriteStatus, Option.of(checkpointCommitMetadata),
        tableState.commitAction, partitionToReplacedFileIds);
    if (success) {
      this.eventBuffers.reset(checkpointId);
      log.info("Commit instant [{}] success!", instant);
    } else {
      throw new HoodieException(String.format("Commit instant [%s] failed!", instant));
    }

    long totalErrorRecords = dataWriteResults.stream().map(WriteStatus::getTotalErrorRecords).reduce(Long::sum).orElse(0L);
    long totalRecords = dataWriteResults.stream().map(WriteStatus::getTotalRecords).reduce(Long::sum).orElse(0L);
    boolean hasErrors = totalErrorRecords > 0;

    if (hasErrors && log.isErrorEnabled()) {
      log.error("Error when writing. Errors/Total={}/{}", totalErrorRecords, totalRecords);
      log.error("The first 10 files with write errors:");
      dataWriteResults.stream().filter(WriteStatus::hasErrors).limit(10).forEach(ws -> {
        if (ws.getGlobalError() != null) {
          log.error("Global error for partition path {} and fileID {}: ",
              ws.getPartitionPath(), ws.getFileId(), ws.getGlobalError());
        }
        if (!ws.getErrors().isEmpty()) {
          log.error("The first 100 records-level errors for partition path {} and fileID {}:",
              ws.getPartitionPath(), ws.getFileId());
          ws.getErrors().entrySet().stream().limit(100).forEach(entry ->
              log.error("Error for key {}: ", entry.getKey(), entry.getValue()));
        }
      });
    }
  }

  @VisibleForTesting
  public EventBuffer getEventBuffer() {
    return this.eventBuffers.getLatestEventBuffer(this.instant);
  }

  @VisibleForTesting
  public EventBuffer getEventBuffer(long checkpointId) {
    return this.eventBuffers.getEventBuffer(checkpointId);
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
   * Remember some table state variables.
   */
  private static class TableState implements Serializable {
    private static final long serialVersionUID = 1L;

    final WriteOperationType operationType;
    final String commitAction;
    final boolean isOverwrite;
    final boolean scheduleCompaction;
    final boolean scheduleMdtCompaction;
    final boolean scheduleClustering;
    final boolean syncHive;
    final boolean syncMetadata;
    final boolean isDeltaTimeCompaction;
    final boolean isStreamingIndexWriteEnabled;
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
