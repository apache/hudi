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

package org.apache.hudi.utilities.util.recordindex;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;

import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.metadata.HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP;

/**
 * The metadata-table instants whose log blocks the record-index dimension may read for a data
 * timeline pinned at {@code T_prev}.
 *
 * <p>{@link HoodieTableMetadataUtil#getValidInstantTimestamps} with one rule of its own: the utility
 * admits a completed metadata deltacommit unless its data instant is pending, which lets in writes
 * requested after the pin. Here a deltacommit is admitted only if its data instant is complete in the
 * pinned timeline, or it is metadata-only (solo-family or an index-initialisation deltacommit), or it
 * predates the pinned timeline.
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
   * The valid-instant set for {@code dataTimelineAtPin}. Every data-timeline read goes through it;
   * {@code dataMetaClient} supplies only the instant generator.
   */
  public static Set<String> forPinnedDataTimeline(HoodieTimeline dataTimelineAtPin,
                                                  HoodieTableMetaClient dataMetaClient,
                                                  HoodieTableMetaClient metadataMetaClient) {
    HoodieTimeline completedAtPin = dataTimelineAtPin.filterCompletedInstants();
    Set<String> pendingAtPin = dataTimelineAtPin.filterInflightsAndRequested().getInstantsAsStream()
        .map(HoodieInstant::requestedTime).collect(Collectors.toSet());
    return HoodieTableMetadataUtil.getValidInstantTimestamps(dataTimelineAtPin, dataMetaClient.getInstantGenerator(),
        metadataMetaClient,
        deltaCommit -> isAdmitted(deltaCommit.requestedTime(), dataTimelineAtPin, completedAtPin, pendingAtPin));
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
