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

import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstantReader;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.versioning.v2.BaseTimelineV2;
import org.apache.hudi.common.table.timeline.versioning.v2.InstantComparatorV2;
import org.apache.hudi.common.table.timeline.versioning.v2.InstantGeneratorV2;
import org.apache.hudi.common.util.Option;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The backstop for a revert whose rollback or restore instant was archived before {@code T_aft} was read. */
class TestRecordIndexRevertDetection {

  private static final InstantGeneratorV2 INSTANTS = new InstantGeneratorV2();

  @Test
  void aWriteNewerThanTheFirstThatIsNoLongerCompleteWasReverted() {
    HoodieTimeline tPrev = timeline(commit("001"), commit("002"), commit("003"));
    HoodieTimeline tAft = timeline(commit("001"), commit("003"));
    Option<String> reverted = RecordIndexDimension.revertedCompletedInstant(tPrev, tAft, INSTANTS);
    assertTrue(reverted.isPresent());
    assertTrue(reverted.get().startsWith("002 was complete at the pinned timeline"), reverted.get());
  }

  @Test
  void aWriteOlderThanTheFirstWasArchivedNotReverted() {
    HoodieTimeline tPrev = timeline(commit("001"), commit("002"), commit("003"));
    HoodieTimeline tAft = timeline(commit("002"), commit("003"), commit("004"));
    assertFalse(RecordIndexDimension.revertedCompletedInstant(tPrev, tAft, INSTANTS).isPresent());
  }

  @Test
  void anUnchangedTimelineHasNoRevert() {
    HoodieTimeline tPrev = timeline(commit("001"), commit("002"));
    assertFalse(RecordIndexDimension.revertedCompletedInstant(tPrev, tPrev, INSTANTS).isPresent());
  }

  private static HoodieInstant commit(String time) {
    return new HoodieInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, time,
        InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);
  }

  private static HoodieTimeline timeline(HoodieInstant... instants) {
    return new BaseTimelineV2(Arrays.stream(instants), new HoodieInstantReader() {
    });
  }
}
