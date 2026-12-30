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

package org.apache.hudi.table.action;

import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorSupport;
import org.apache.hudi.common.HoodieTableFormat;
import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.ClusteringUtils;
import org.apache.hudi.common.util.CompactionUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

/**
 * Resolves the deletion vectors of the base files a table service rewrites, a metadata table index is initialized from,
 * or a write reads the existing records of, as of the completed instant that completed last. The rows they delete are
 * then not written to the new base files or the index, nor taken for existing records. Also validates the commit of a
 * table service with the table format before it completes.
 */
public final class TableServiceDeletionVectors {

  private TableServiceDeletionVectors() {
  }

  /**
   * Resolves the deletion vectors of the given base files, once per partition, as of the instant of the commits
   * timeline that completed last. Only a table whose deletes may live only in deletion vectors needs them: on any other
   * table the log files hold the deletes too.
   *
   * @param metaClient           the meta client of the table, with its active timeline loaded
   * @param baseFilesByPartition the base files to resolve, by partition path
   * @return the deletion vectors of all the base files and the state they were resolved for, or empty when the table
   * does not keep its deletes only in deletion vectors or there is no base file
   * @throws HoodieException if the partitions were resolved for different states of the table format
   */
  public static Option<ResolvedDeletionVectors> resolve(HoodieTableMetaClient metaClient, Map<String, List<HoodieBaseFile>> baseFilesByPartition) {
    Option<DeletionVectorSupport> deletionVectorSupport = metaClient.getTableFormat().getDeletionVectorSupport();
    if (!deletionVectorSupport.isPresent() || !metaClient.getTableConfig().isDeletionVectorsEnabled() || metaClient.isMetadataTable()
        || baseFilesByPartition.values().stream().allMatch(List::isEmpty)) {
      return Option.empty();
    }
    HoodieTimeline completed = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    HoodieInstant instant = completed.lastInstant()
        .flatMap(last -> DeletionVectorSupport.getResolveInstant(completed, last.requestedTime()))
        .orElseThrow(() -> new HoodieException("Table " + metaClient.getBasePath() + " has base files and no completed commit"));
    Map<String, Option<DeletionVectorRef>> refs = new HashMap<>();
    String stateId = null;
    for (Map.Entry<String, List<HoodieBaseFile>> partition : baseFilesByPartition.entrySet()) {
      if (partition.getValue().isEmpty()) {
        continue;
      }
      ResolvedDeletionVectors resolved = deletionVectorSupport.get().resolve(partition.getKey(), partition.getValue(), instant);
      if (stateId != null && !stateId.equals(resolved.getStateId())) {
        throw new HoodieException("The table format resolved the deletion vectors of instant " + instant.requestedTime()
            + " for different states: " + stateId + " and " + resolved.getStateId());
      }
      stateId = resolved.getStateId();
      refs.putAll(resolved.getRefs());
    }
    return Option.of(new ResolvedDeletionVectors(refs, stateId));
  }

  /**
   * Refuses to schedule a compaction or clustering on a table whose deletes may live only in deletion vectors on an
   * engine whose table service does not apply them, before the plan is saved to the timeline. Called by the table of
   * the engine that schedules, and by a job that runs the plans of other engines before it takes one.
   *
   * @throws HoodieNotSupportedException if the table keeps its deletes only in deletion vectors and the engine is not
   *                                     Spark
   */
  public static void checkSchedulable(HoodieTableMetaClient metaClient, EngineType engineType, String tableService) {
    if (metaClient.getTableConfig().isDeletionVectorsEnabled() && engineType != EngineType.SPARK) {
      throw new HoodieNotSupportedException(tableService + " on " + engineType + " is not supported when "
          + HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " is enabled, as it does not apply deletion vectors");
    }
  }

  /**
   * Validates a compaction commit with the table format, see {@link #validateCommit}.
   */
  public static void validateCompactionCommit(HoodieTableMetaClient metaClient, HoodieCommitMetadata commitMetadata, String instantTime) {
    validateCommit(metaClient, commitMetadata, instantTime, () -> CompactionUtils.getCompactionPlan(metaClient, instantTime).getOperations().stream()
        .anyMatch(operation -> !StringUtils.isNullOrEmpty(operation.getDataFilePath())));
  }

  /**
   * Validates a clustering commit with the table format, see {@link #validateCommit}.
   */
  public static void validateClusteringCommit(HoodieTableMetaClient metaClient, HoodieCommitMetadata commitMetadata, HoodieInstant clusteringInstant) {
    validateCommit(metaClient, commitMetadata, clusteringInstant.requestedTime(), () -> ClusteringUtils.getClusteringPlan(metaClient, clusteringInstant)
        .map(plan -> plan.getRight().getInputGroups().stream().flatMap(group -> group.getSlices().stream())
            .anyMatch(slice -> !StringUtils.isNullOrEmpty(slice.getDataFilePath())))
        .orElseThrow(() -> new HoodieException("No clustering plan for instant " + clusteringInstant.requestedTime())));
  }

  /**
   * Validates a compaction or clustering commit with the table format before the commit is written to the metadata
   * table and completed, see {@link HoodieTableFormat#validateCommit}. On a table whose deletes may live only in
   * deletion vectors, a commit that read a base file must carry the state its deletion vectors were resolved for.
   *
   * @param readsBaseFiles whether the operation read a base file, evaluated only when the commit carries no state
   * @throws HoodieException if the table keeps its deletes only in deletion vectors and the commit read a base file
   *                         without resolving its deletion vector
   */
  private static void validateCommit(HoodieTableMetaClient metaClient, HoodieCommitMetadata commitMetadata, String instantTime,
                                     BooleanSupplier readsBaseFiles) {
    if (metaClient.getTableConfig().isDeletionVectorsEnabled() && !metaClient.isMetadataTable()
        && commitMetadata.getDeletionVectorStateId() == null && readsBaseFiles.getAsBoolean()) {
      throw new HoodieException("Instant " + instantTime + " of table " + metaClient.getBasePath()
          + " rewrites base files without resolving their deletion vectors");
    }
    metaClient.getTableFormat().validateCommit(commitMetadata, instantTime, metaClient);
  }
}
