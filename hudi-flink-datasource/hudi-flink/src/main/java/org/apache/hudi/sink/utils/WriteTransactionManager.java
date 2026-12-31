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

package org.apache.hudi.sink.utils;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.sink.event.WriteMetadataEvent;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;

import java.util.List;
import java.util.function.Predicate;

/**
 * Orders the pending writes in {@link EventBuffers}. The coordinator replays restored writes
 * synchronously at startup. After startup, its event executor serializes writer reports,
 * commits, snapshots and resets.
 *
 * <p>Writers label each batch with the previous checkpoint ID. A successful checkpoint covers
 * all earlier buffers, even when some writers missed an aborted barrier. Bounded input and
 * bootstrap can finish once every writer has reported for the same checkpoint ID.
 */
@Slf4j(topic = "org.apache.hudi.sink.StreamWriteOperatorCoordinator")
public final class WriteTransactionManager {
  /** Storage operations provided by the coordinator. */
  public interface Committer {
    /** Refreshes the timeline before accepting a bootstrap report for an unknown checkpoint. */
    boolean isCompletedAfterRefresh(String instant);

    /** Checks the active timeline without performing another storage read. */
    boolean isCompleted(String instant);

    void restartHeartbeat(String instant);

    void commit(long checkpointId, String instant, List<WriteStatus> data, List<WriteStatus> index);

    void cleanResources(String instant);
  }

  private final EventBuffers buffers;
  private final Configuration conf;
  private final Committer committer;

  public WriteTransactionManager(EventBuffers buffers, Configuration conf, Committer committer) {
    this.buffers = buffers;
    this.conf = conf;
    this.committer = committer;
  }

  /** Accumulates a writer's results without triggering a commit. */
  public PendingTransaction addFlush(WriteMetadataEvent event) {
    PendingTransaction transaction = buffers.getTransaction(event.getCheckpointId());
    transaction.addFlush(event);
    return transaction;
  }

  /** Records a bounded writer's final flush and commits once all writers have reported. */
  public boolean handleEndInput(WriteMetadataEvent event) {
    PendingTransaction transaction = addFlush(event);
    return transaction.hasAllLastBatches() && commit(transaction, event.getInstantTime());
  }

  /**
   * Recommits once all writers have reported their recovered results for a checkpoint.
   * After rescaling, the reports can carry different instants. The final report supplies
   * the instant for this recommit while the checkpoint keeps its original instant mapping.
   * An empty bootstrap only clears results from the failed attempt.
   */
  public boolean handleBootstrap(WriteMetadataEvent event) {
    if (WriteMetadataEvent.BOOTSTRAP_INSTANT.equals(event.getInstantTime())) {
      buffers.cleanLegacyEvents(event);
      return false;
    }

    // A writer may have observed a pending instant just before its normal commit finished.
    if (buffers.getTransaction(event.getCheckpointId()) == null && committer.isCompletedAfterRefresh(event.getInstantTime())) {
      return false;
    }
    PendingTransaction transaction = buffers.getOrCreateBootstrapTransaction(event);
    transaction.recordBootstrap(event);
    return transaction.hasAllBootstrapEvents() && recommit(transaction, event.getInstantTime(), committer::isCompleted);
  }

  /**
   * Commits all writes covered by a checkpoint in order. A duplicate notification finds
   * no work unless a writer has since restored an earlier write, as can happen on RLI reset.
   *
   * @return whether any transaction was published
   */
  public boolean commitBefore(long checkpointId) {
    // Visit every covered transaction even after the first successful commit.
    return buffers.transactionsBefore(checkpointId)
        .map(txn -> commit(txn, txn.getInstantTime()))
        .reduce(false, Boolean::logicalOr);
  }

  /** Replays earlier writes against one completed timeline captured at startup or live reset. */
  public void restoreBefore(long checkpointId, Predicate<String> isCompleted) {
    buffers.transactionsBefore(checkpointId)
        .forEach(txn -> recommit(txn, txn.getInstantTime(), isCompleted));
  }

  private boolean recommit(PendingTransaction transaction, String instant, Predicate<String> isCompleted) {
    if (isCompleted.test(instant)) {
      discard(transaction, instant);
      return false;
    }
    log.info("Recommit instant {}", instant);
    committer.restartHeartbeat(instant);
    return commit(transaction, instant);
  }

  /**
   * No data reports means the write was abandoned. An explicit empty report instead follows
   * the empty-commit policy. Retain the buffer if publication throws so reset can reconcile it.
   */
  private boolean commit(PendingTransaction transaction, String instant) {
    if (!transaction.hasDataWriteEvents()) {
      discard(transaction, instant);
      return false;
    }
    List<WriteStatus> data = transaction.collectDataWriteStatuses();
    if (data.isEmpty() && !OptionsResolver.allowCommitOnEmptyBatch(conf)) {
      discard(transaction, instant);
      return false;
    }
    committer.commit(transaction.getCheckpointId(), instant, data, transaction.collectIndexWriteStatuses());
    // Instant requests run concurrently and must see the commit before error reporting starts.
    buffers.reset(transaction.getCheckpointId());
    log.info("Commit instant [{}] success!", instant);
    logWriteErrors(data);
    return true;
  }

  private static void logWriteErrors(List<WriteStatus> dataWriteResults) {
    long totalErrorRecords = dataWriteResults.stream().mapToLong(WriteStatus::getTotalErrorRecords).sum();
    if (totalErrorRecords > 0 && log.isErrorEnabled()) {
      long totalRecords = dataWriteResults.stream().mapToLong(WriteStatus::getTotalRecords).sum();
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

  private void discard(PendingTransaction transaction, String instant) {
    buffers.reset(transaction.getCheckpointId());
    committer.cleanResources(instant);
  }
}
