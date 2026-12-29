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

package org.apache.hudi.common;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.TimelineFactory;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metadata.TableMetadataFactory;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.function.Supplier;

/**
 * External Table Format needs to implement this interface
 */
public interface HoodieTableFormat extends Serializable {

  /**
   * Returns the name of the table format.
   */
  String getName();

  /**
   * Initializes the table format implementation with the properties supplied from {@link org.apache.hudi.common.table.HoodieTableConfig}
   */
  default void init(Properties properties) {
  }

  /**
   * Called before a compaction or clustering commit, or a delta commit with deletion vectors, is written to the
   * metadata table and completed in the Hudi timeline, under the transaction lock. A table format with deletion vectors
   * rejects the commit here when it rewrites, or replaces the deletion vector of, a base file that was removed or whose
   * deletion vector changed after {@link HoodieCommitMetadata#getDeletionVectorStateId}, as that would bring back
   * deleted rows. A commit rejected here stays inflight.
   *
   * @param commitMetadata the metadata of the commit, with the state of the table format its deletion vectors were
   *                       resolved against
   * @param instantTime    the requested time of the commit
   * @param metaClient     the meta client of the table
   */
  default void validateCommit(HoodieCommitMetadata commitMetadata, String instantTime, HoodieTableMetaClient metaClient) {
  }

  /**
   * Called just after marking the write action as complete in hoodie timeline. Implementation expected to save additional state needed in
   * extraMetadata.
   *
   * @param commitMetadata HoodieCommitMetadata for commit or clustering action.
   * @param completedInstant completed instant in hoodie timeline
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void commit(
      HoodieCommitMetadata commitMetadata,
      HoodieInstant completedInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking the clean action as complete in hoodie timeline.
   *
   * @param cleanMetadata HoodieCleanMetadata for clean action.
   * @param completedInstant completed instant in hoodie timeline
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void clean(
      HoodieCleanMetadata cleanMetadata,
      HoodieInstant completedInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after archiving the instants in hoodie timeline.
   *
   * @param archivedInstants List of instants archived in hoodie timeline
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager  viewManager from HoodieTable.
   */
  default void archive(
      Supplier<List<HoodieInstant>> archivedInstants,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called before rolling back the instant in hoodie timeline.
   *
   * @param instantToRollback instant to be rolled back in hoodie timeline.
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void rollback(
      HoodieInstant instantToRollback,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking a rollback action as complete in hoodie timeline.
   *
   * @param rollbackInstant The completed rollback instant in hoodie timeline.
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient  metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void completedRollback(
      HoodieInstant rollbackInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking a complete write action as "savepoint" in the hoodie timeline.
   *
   * @param savepointInstant The completed instant to be marked as savepoint.
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void savepoint(
      HoodieInstant savepointInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking a "restore" action as complete in the hoodie timeline.
   *
   * @param restoreCompletedInstant The completed restore instant in hoodie timeline.
   * @param engineContext           engine context used for execution - local,spark or flink etc.
   * @param metaClient              metaClient from HoodieTable.
   * @param viewManager             viewManager from HoodieTable.
   */

  default void restore(
      HoodieInstant restoreCompletedInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Returns the per-row metadata columns this table format declares for base files, see {@link FormatMetaColumn},
   * or an empty list, the default. A rewrite of a base file stores them after the columns of the table, in this
   * order, and fails if it cannot carry them over.
   *
   * <p>The names of the columns are reserved: a rewrite fails if the table has a column with one of them. The Flink
   * writers refuse to rewrite the base files of a table whose format declares columns. The write mode
   * {@code hoodie.write.updates.as.deletes.and.inserts} gives the new version of an updated row, which it inserts into
   * another file group, the values on update of the columns for the row it replaces; with an index that reads only
   * base files, a row deleted and written again before compaction counts as such an update. A row that a partition
   * path update under a global index moves to another partition is written as a new row, with the values on write of
   * the columns.
   * A table format that declares columns should verify at {@link #commit} that the base files the commit adds carry
   * them, which also covers a custom merge handle or clustering strategy that does not.
   */
  default List<FormatMetaColumn> getFormatMetaColumns() {
    return Collections.emptyList();
  }

  /**
   * Returns the deletion vectors of the table format, or empty, the default, for a table format that does not store
   * the deletes of a base file as deletion vectors.
   */
  default Option<DeletionVectorSupport> getDeletionVectorSupport() {
    return Option.empty();
  }

  /**
   * Return the timeline factory for table format.
   */
  TimelineFactory getTimelineFactory();

  /**
   * Return the table metadata factory for table format.
   */
  TableMetadataFactory getMetadataFactory();
}
