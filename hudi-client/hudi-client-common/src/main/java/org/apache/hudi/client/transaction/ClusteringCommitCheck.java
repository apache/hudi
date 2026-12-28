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

package org.apache.hudi.client.transaction;

import org.apache.hudi.avro.model.HoodieClusteringGroup;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.avro.model.HoodieSliceInfo;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.InstantGenerator;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.util.ClusteringUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.exception.HoodieWriteConflictException.ConflictCategory;
import org.apache.hudi.storage.StoragePath;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;
import static org.apache.hudi.table.action.cluster.strategy.BaseConsistentHashingBucketClusteringPlanStrategy.METADATA_CHILD_NODE_KEY;

/**
 * Checks at commit that clustering does not hide a write (RFC-111).
 *
 * <p>Clustering replaces a file group as a whole, and readers skip a replaced file group. So a write to the file group is
 * lost if it commits after clustering, or if it commits before clustering but clustering has not read it. Whoever commits
 * second finds the other one: {@link #checkNotReplacedByClustering} is for writers, {@link #findWritesMissedByClustering}
 * is for clustering. Both have to be called while holding the table lock, with a timeline loaded after taking it.
 *
 * <p>The resizing of consistent hashing buckets is exempt, because writers also write to the new file groups there.
 */
public class ClusteringCommitCheck {

  private ClusteringCommitCheck() {
  }

  /**
   * Whether the write added files to file groups that existed before it. Only those can have been replaced by clustering.
   */
  public static boolean updatesFileGroups(HoodieCommitMetadata metadata) {
    return metadata.getWriteStats().stream().anyMatch(ClusteringCommitCheck::isUpdate);
  }

  private static boolean isUpdate(HoodieWriteStat stat) {
    return !HoodieWriteStat.NULL_COMMIT.equals(stat.getPrevCommit());
  }

  /**
   * Fails the commit of a writer if clustering replaced a file group it wrote to.
   *
   * @param timeline    active timeline, loaded after taking the lock
   * @param instantTime instant time of the writer
   * @param metadata    commit metadata of the writer
   */
  public static void checkNotReplacedByClustering(HoodieActiveTimeline timeline, InstantGenerator instantGenerator,
                                                  String instantTime, HoodieCommitMetadata metadata) {
    Set<HoodieFileGroupId> updated = metadata.getWriteStats().stream().filter(ClusteringCommitCheck::isUpdate)
        .map(stat -> new HoodieFileGroupId(stat.getPartitionPath(), stat.getFileId())).collect(Collectors.toSet());
    if (updated.isEmpty()) {
      return;
    }
    // A writer does not see file groups that were replaced before it started
    for (HoodieInstant instant : timeline.getCompletedReplaceTimeline().findInstantsModifiedAfterByCompletionTime(instantTime).getInstants()) {
      Set<HoodieFileGroupId> replaced = getFileGroupsReplacedByClustering(timeline, instant);
      replaced.retainAll(updated);
      if (!replaced.isEmpty() && !isConsistentHashingResize(timeline, instantGenerator, instant)) {
        throw new HoodieWriteConflictException(ConflictCategory.INGESTION_VS_TABLE_SERVICE, String.format(
            "Cannot commit %s: clustering %s replaced file groups that it updated, so the updates would never be read. "
                + "Retry the write. File groups: %s", instantTime, instant, replaced));
      }
    }
  }

  private static Set<HoodieFileGroupId> getFileGroupsReplacedByClustering(HoodieActiveTimeline timeline, HoodieInstant instant) {
    try {
      HoodieReplaceCommitMetadata metadata = timeline.readReplaceCommitMetadata(instant);
      Set<HoodieFileGroupId> replaced = new HashSet<>();
      if (metadata.getOperationType() == WriteOperationType.CLUSTER) {
        metadata.getPartitionToReplaceFileIds().forEach((partition, fileIds) ->
            fileIds.forEach(fileId -> replaced.add(new HoodieFileGroupId(partition, fileId))));
      }
      return replaced;
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read the replaced file groups of " + instant, e);
    }
  }

  private static boolean isConsistentHashingResize(HoodieActiveTimeline timeline, InstantGenerator instantGenerator, HoodieInstant instant) {
    return ClusteringUtils.getClusteringPlan(timeline, instant, instantGenerator)
        .map(instantAndPlan -> isConsistentHashingResize(instantAndPlan.getRight())).orElse(false);
  }

  private static boolean isConsistentHashingResize(HoodieClusteringPlan plan) {
    return plan.getInputGroups().stream()
        .anyMatch(group -> group.getExtraMetadata() != null && group.getExtraMetadata().containsKey(METADATA_CHILD_NODE_KEY));
  }

  /**
   * Finds the committed files in the input file groups of a pending clustering that the clustering has not read.
   *
   * <p>The files are taken from the metadata of the commits that completed after the clustering instant, and not from a listing:
   * before table version 8, the name of a log file has the instant time of the base file, which does not tell whether its writer
   * committed. For the same reason, the plan of such a table can list a log file that is not committed yet. Clustering skips its
   * log blocks, so the file is missed if it is committed later.
   *
   * @param metaClient     meta client of the table
   * @param timeline       active timeline, loaded after taking the lock
   * @param clusteringTime instant time of the pending clustering
   * @return paths of the files relative to the table, by the instant that wrote them
   */
  public static Map<HoodieInstant, List<String>> findWritesMissedByClustering(HoodieTableMetaClient metaClient, HoodieActiveTimeline timeline,
                                                                              String clusteringTime) {
    HoodieInstant pendingInstant = ClusteringUtils.getInflightClusteringInstant(clusteringTime, timeline, metaClient.getInstantGenerator()).get();
    Option<HoodieClusteringPlan> plan = ClusteringUtils.getClusteringPlan(timeline, pendingInstant, metaClient.getInstantGenerator()).map(Pair::getRight);
    Map<HoodieInstant, List<String>> missed = new HashMap<>();
    if (!plan.isPresent() || isConsistentHashingResize(plan.get())) {
      return missed;
    }
    Map<HoodieFileGroupId, Set<String>> plannedFiles = getPlannedFiles(plan.get());
    boolean plansUncommittedLogFiles = metaClient.getTableConfig().getTableVersion().lesserThan(HoodieTableVersion.EIGHT);
    for (HoodieInstant instant : timeline.getCommitsTimeline().filterCompletedInstants()
        .findInstantsModifiedAfterByCompletionTime(clusteringTime).getInstants()) {
      List<String> files = getWriteStats(timeline, instant).stream()
          .filter(stat -> stat.getPath() != null && isMissed(stat, plannedFiles,
              // Clustering skips log blocks that are newer than its own instant, even if the plan lists the file
              plansUncommittedLogFiles || compareTimestamps(instant.requestedTime(), GREATER_THAN, clusteringTime)))
          .map(HoodieWriteStat::getPath).collect(Collectors.toList());
      if (!files.isEmpty()) {
        missed.put(instant, files);
      }
    }
    return missed;
  }

  private static boolean isMissed(HoodieWriteStat stat, Map<HoodieFileGroupId, Set<String>> plannedFiles, boolean skipsPlannedLogFile) {
    Set<String> planned = plannedFiles.get(new HoodieFileGroupId(stat.getPartitionPath(), stat.getFileId()));
    if (planned == null) {
      return false;
    }
    String fileName = new StoragePath(stat.getPath()).getName();
    if (FSUtils.isLogFile(fileName)) {
      return skipsPlannedLogFile || !planned.contains(fileName);
    }
    // Readers only use the newest base file, so clustering does not hide a base file that is older than the one it has read
    boolean superseded = planned.stream().filter(file -> !FSUtils.isLogFile(file))
        .anyMatch(file -> compareTimestamps(FSUtils.getCommitTime(fileName), LESSER_THAN, FSUtils.getCommitTime(file)));
    return !superseded && !planned.contains(fileName);
  }

  private static List<HoodieWriteStat> getWriteStats(HoodieActiveTimeline timeline, HoodieInstant instant) {
    try {
      return TimelineUtils.getCommitMetadata(instant, timeline).getWriteStats();
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read the files written by " + instant, e);
    }
  }

  private static Map<HoodieFileGroupId, Set<String>> getPlannedFiles(HoodieClusteringPlan plan) {
    Map<HoodieFileGroupId, Set<String>> plannedFiles = new HashMap<>();
    for (HoodieClusteringGroup group : plan.getInputGroups()) {
      for (HoodieSliceInfo slice : group.getSlices()) {
        Set<String> files = new HashSet<>();
        if (!StringUtils.isNullOrEmpty(slice.getDataFilePath())) {
          files.add(new StoragePath(slice.getDataFilePath()).getName());
        }
        if (slice.getDeltaFilePaths() != null) {
          slice.getDeltaFilePaths().forEach(path -> files.add(new StoragePath(path).getName()));
        }
        plannedFiles.put(new HoodieFileGroupId(slice.getPartitionPath(), slice.getFileId()), files);
      }
    }
    return plannedFiles;
  }
}
