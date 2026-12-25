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

package org.apache.hudi.common.table.view;

import org.apache.hudi.avro.model.HoodieClusteringGroup;
import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.avro.model.HoodieSliceInfo;
import org.apache.hudi.common.model.HoodieFileGroup;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.CompletionTimeQueryView;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.util.ClusteringUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieReplacedFileGroupLostWriteException;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/**
 * Finds committed writes hidden by clustering (RFC-111).
 *
 * <p>A file of a replaced file group is lost if it is committed and clustering did not read it. The clustering plan lists
 * the files that clustering read, so the check compares files, not instant times: a writer that started before clustering
 * and committed after it has the smaller instant time.
 *
 * <p>File groups replaced by other operations are skipped, because those replace the data on purpose. So is the resizing
 * of consistent hashing buckets, where writers also write to the new file groups. Before table version 8, log files have the
 * instant time of the base file, which does not tell whether their writer committed, so only base files are checked.
 */
@Slf4j
class LostWriteDetector implements Serializable {

  private static final long serialVersionUID = 1L;

  // BaseConsistentHashingBucketClusteringPlanStrategy.METADATA_CHILD_NODE_KEY, which is in hudi-client-common
  private static final String CONSISTENT_HASHING_CHILD_NODE_KEY = "clustering.group.child.node";

  private final LostWriteCheckMode mode;
  // Files read by clustering, by clustering instant. Empty if the instant should not be checked.
  private final Map<String, Option<Map<HoodieFileGroupId, Set<String>>>> plannedFiles = new ConcurrentHashMap<>();
  // What was found so far, to warn only once
  private final Map<HoodieFileGroupId, List<String>> lostFiles = new ConcurrentHashMap<>();
  private final Set<String> unreadablePlans = ConcurrentHashMap.newKeySet();

  LostWriteDetector(LostWriteCheckMode mode) {
    this.mode = mode;
  }

  boolean isEnabled() {
    return mode != LostWriteCheckMode.OFF;
  }

  /**
   * Forgets the plans and the lost files, when the replaced file groups are loaded again.
   */
  void reset() {
    plannedFiles.clear();
    lostFiles.clear();
    unreadablePlans.clear();
  }

  /**
   * Returns the names of the lost files found so far.
   */
  Map<HoodieFileGroupId, List<String>> getLostFiles() {
    return Collections.unmodifiableMap(lostFiles);
  }

  /**
   * Checks a replaced file group.
   *
   * @param canFail whether {@link LostWriteCheckMode#FAIL} may throw here, or only warn
   */
  void check(HoodieFileGroup fileGroup, HoodieInstant replaceInstant, HoodieTableMetaClient metaClient,
             CompletionTimeQueryView completionTimeQueryView, boolean canFail) {
    HoodieFileGroupId id = fileGroup.getFileGroupId();
    Option<Map<HoodieFileGroupId, Set<String>>> planned;
    try {
      planned = getPlannedFiles(replaceInstant, metaClient);
    } catch (Exception e) {
      report("Cannot check for lost writes: failed to read the clustering plan of " + replaceInstant, e,
          unreadablePlans.add(replaceInstant.requestedTime()), canFail);
      return;
    }
    if (!planned.isPresent()) {
      return;
    }
    List<String> lost = findLostFiles(fileGroup, planned.get().getOrDefault(id, Collections.emptySet()),
        replaceInstant.requestedTime(), completionTimeQueryView,
        metaClient.getTableConfig().getTableVersion().greaterThanOrEquals(HoodieTableVersion.EIGHT));
    if (!lost.isEmpty()) {
      report(String.format("Clustering %s replaced file group %s without reading its committed files %s. Queries do not return "
          + "these writes.", replaceInstant, id, lost), null, lostFiles.put(id, lost) == null, canFail);
    }
  }

  private void report(String message, Exception cause, boolean isNew, boolean canFail) {
    if (canFail && mode == LostWriteCheckMode.FAIL) {
      throw new HoodieReplacedFileGroupLostWriteException(message, cause);
    }
    if (isNew) {
      log.warn(message, cause);
    }
  }

  private static List<String> findLostFiles(HoodieFileGroup fileGroup, Set<String> planned, String clusteringTime,
                                            CompletionTimeQueryView completionTimeQueryView, boolean checkLogFiles) {
    // Older file slices are not in the plan either, but they were superseded before clustering was planned
    Option<String> plannedSlice = Option.fromJavaOptional(fileGroup.getAllFileSlices()
        .filter(slice -> slice.getBaseFile().map(baseFile -> planned.contains(baseFile.getFileName())).orElse(false)
            || slice.getLogFiles().anyMatch(logFile -> planned.contains(logFile.getFileName())))
        .map(slice -> slice.getBaseInstantTime())
        .findFirst());
    List<String> lost = new ArrayList<>();
    fileGroup.getAllFileSlices()
        .filter(slice -> !plannedSlice.isPresent() || !compareTimestamps(slice.getBaseInstantTime(), LESSER_THAN, plannedSlice.get()))
        .forEach(slice -> {
          slice.getBaseFile().ifPresent(baseFile -> {
            if (!planned.contains(baseFile.getFileName()) && completionTimeQueryView.isCompleted(baseFile.getCommitTime())) {
              lost.add(baseFile.getFileName());
            }
          });
          slice.getLogFiles()
              .filter(logFile -> checkLogFiles && completionTimeQueryView.isCompleted(logFile.getDeltaCommitTime()))
              // clustering skips log blocks that are newer than its own instant, even if the plan lists the file
              .filter(logFile -> !planned.contains(logFile.getFileName())
                  || compareTimestamps(logFile.getDeltaCommitTime(), GREATER_THAN, clusteringTime))
              .forEach(logFile -> lost.add(logFile.getFileName()));
        });
    return lost;
  }

  private Option<Map<HoodieFileGroupId, Set<String>>> getPlannedFiles(HoodieInstant replaceInstant, HoodieTableMetaClient metaClient) {
    // not computeIfAbsent, which would hold a lock of the map while reading from storage
    Option<Map<HoodieFileGroupId, Set<String>>> planned = plannedFiles.get(replaceInstant.requestedTime());
    if (planned == null) {
      planned = readPlannedFiles(replaceInstant, metaClient);
      plannedFiles.put(replaceInstant.requestedTime(), planned);
    }
    return planned;
  }

  private static Option<Map<HoodieFileGroupId, Set<String>>> readPlannedFiles(HoodieInstant replaceInstant, HoodieTableMetaClient metaClient) {
    Option<HoodieClusteringPlan> plan = ClusteringUtils.getClusteringPlan(metaClient, replaceInstant).map(Pair::getRight);
    if (!plan.isPresent() || plan.get().getInputGroups() == null) {
      return Option.empty();
    }
    Map<HoodieFileGroupId, Set<String>> planned = new HashMap<>();
    for (HoodieClusteringGroup group : plan.get().getInputGroups()) {
      if (group.getExtraMetadata() != null && group.getExtraMetadata().containsKey(CONSISTENT_HASHING_CHILD_NODE_KEY)) {
        return Option.empty();
      }
      for (HoodieSliceInfo slice : group.getSlices()) {
        Set<String> files = new HashSet<>();
        if (!StringUtils.isNullOrEmpty(slice.getDataFilePath())) {
          files.add(new StoragePath(slice.getDataFilePath()).getName());
        }
        if (slice.getDeltaFilePaths() != null) {
          slice.getDeltaFilePaths().forEach(path -> files.add(new StoragePath(path).getName()));
        }
        planned.put(new HoodieFileGroupId(slice.getPartitionPath(), slice.getFileId()), files);
      }
    }
    return Option.of(planned);
  }
}
