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

package org.apache.hudi.utilities.util;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;

import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;
import static org.apache.hudi.metadata.HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP;

/**
 * The metadata-table instants whose log blocks the record-index dimension may read for a data
 * timeline pinned at {@code T_prev}.
 *
 * <p>Mirrors {@link HoodieTableMetadataUtil#getValidInstantTimestamps} except for one rule: that
 * utility admits a completed metadata deltacommit unless its data instant is pending, which lets in
 * writes requested after the pin. Here a deltacommit is admitted only if its data instant is
 * complete in the pinned timeline, or it is metadata-only (solo-family or an index-initialisation
 * deltacommit), or it predates the pinned timeline.
 *
 * <p>A second, deliberate consequence on table version 8+: MDT log-compaction deltacommits, which the
 * utility admits, are excluded. A compacted block can fold in post-pin blocks, and the blocks it
 * replaced stay readable. On version 6 the {@code <ts>005} log-compaction instant matches the
 * index-initialisation suffix rule and is admitted.
 */
public final class RecordIndexValidInstants {

  // Width of the suffix a table-version-6 writer appends to a data instant to initialise an index.
  private static final int INDEX_INIT_SUFFIX_LENGTH = 3;

  private RecordIndexValidInstants() {
  }

  /**
   * Builds the strict valid-instant set. Every data-timeline read goes through
   * {@code dataTimelineAtPin}; {@code dataMetaClient} supplies only the instant generator.
   */
  public static Set<String> strict(HoodieTimeline dataTimelineAtPin,
                                   HoodieTableMetaClient dataMetaClient,
                                   HoodieTableMetaClient metadataMetaClient) {
    HoodieTimeline completedAtPin = dataTimelineAtPin.filterCompletedInstants();
    Set<String> pendingAtPin = dataTimelineAtPin.filterInflightsAndRequested().getInstantsAsStream()
        .map(HoodieInstant::requestedTime).collect(Collectors.toSet());
    Set<String> validInstantTimestamps = completedAtPin.getInstantsAsStream()
        .map(HoodieInstant::requestedTime).collect(Collectors.toSet());

    HoodieActiveTimeline metadataTimeline = metadataMetaClient.getActiveTimeline();
    validInstantTimestamps.addAll(
        metadataTimeline
            .filter(instant -> instant.isCompleted()
                && instant.getAction().equals(HoodieTimeline.DELTA_COMMIT_ACTION)
                && isAdmitted(instant.requestedTime(), dataTimelineAtPin, completedAtPin, pendingAtPin))
            .getInstantsAsStream()
            .map(HoodieInstant::requestedTime)
            .collect(Collectors.toList()));

    // Rollback/restore handling, MDT rollback/restore and solo commits: identical to the utility.
    final String earliestInstantTime = validInstantTimestamps.isEmpty() ? SOLO_COMMIT_TIMESTAMP : Collections.min(validInstantTimestamps);
    final String latestMdtCompactionTime = metadataTimeline
        .getCommitTimeline()
        .filterCompletedInstants()
        .lastInstant()
        .map(HoodieInstant::requestedTime)
        .orElse(earliestInstantTime);
    final String rollbackFilterThreshold = compareTimestamps(latestMdtCompactionTime,
        GREATER_THAN, earliestInstantTime) ? latestMdtCompactionTime : earliestInstantTime;
    dataTimelineAtPin.getRollbackAndRestoreTimeline().filterCompletedInstants().getInstantsAsStream()
        .filter(instant -> compareTimestamps(instant.requestedTime(), GREATER_THAN, rollbackFilterThreshold))
        .forEach(instant -> validInstantTimestamps.addAll(
            HoodieTableMetadataUtil.getRollbackedCommits(instant, dataTimelineAtPin, dataMetaClient.getInstantGenerator())));

    metadataTimeline.getRollbackAndRestoreTimeline().filterCompletedInstants()
        .filter(instant -> instant.getAction().equals(HoodieTimeline.RESTORE_ACTION) || instant.getAction().equals(HoodieTimeline.ROLLBACK_ACTION))
        .getInstants().forEach(instant -> validInstantTimestamps.add(instant.requestedTime()));

    metadataTimeline.getDeltaCommitTimeline().filterCompletedInstants()
        .filter(instant -> instant.requestedTime().startsWith(SOLO_COMMIT_TIMESTAMP))
        .getInstants().forEach(instant -> validInstantTimestamps.add(instant.requestedTime()));
    return validInstantTimestamps;
  }

  private static boolean isAdmitted(String mdtInstant, HoodieTimeline dataTimelineAtPin,
                                    HoodieTimeline completedAtPin, Set<String> pendingAtPin) {
    if (completedAtPin.containsInstant(mdtInstant) || mdtInstant.startsWith(SOLO_COMMIT_TIMESTAMP)) {
      return true;
    }
    if (isIndexInitCommit(mdtInstant, completedAtPin)) {
      return true;
    }
    // Archived off the data timeline before the pin: the utility admits these too, as never pending.
    return !pendingAtPin.contains(mdtInstant) && dataTimelineAtPin.isBeforeTimelineStarts(mdtInstant);
  }

  /** A table-version-6 index initialisation: {@code <completed data instant><3 digits>}. */
  private static boolean isIndexInitCommit(String mdtInstant, HoodieTimeline completedAtPin) {
    int baseLength = mdtInstant.length() - INDEX_INIT_SUFFIX_LENGTH;
    if (baseLength <= 0) {
      return false;
    }
    for (int i = baseLength; i < mdtInstant.length(); i++) {
      if (!Character.isDigit(mdtInstant.charAt(i))) {
        return false;
      }
    }
    return completedAtPin.containsInstant(mdtInstant.substring(0, baseLength));
  }
}
