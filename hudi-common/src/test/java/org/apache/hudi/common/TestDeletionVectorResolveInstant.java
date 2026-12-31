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

import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.versioning.DefaultInstantGenerator;
import org.apache.hudi.common.testutils.MockHoodieTimeline;
import org.apache.hudi.exception.HoodieNotSupportedException;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests {@link DeletionVectorSupport#getResolveInstant}.
 */
class TestDeletionVectorResolveInstant {

  private static final DefaultInstantGenerator INSTANT_GENERATOR = new DefaultInstantGenerator();

  @Test
  void testResolvesAtTheListedInstantThatCompletedLast() {
    HoodieTimeline inOrder = timeline(commit("001", "002"), commit("003", "004"), commit("005", "006"));
    assertEquals("003", DeletionVectorSupport.getResolveInstant(inOrder, "003").get().requestedTime());
    assertEquals("003", DeletionVectorSupport.getResolveInstant(inOrder, "004").get().requestedTime());
    // Commits requested after the listing completed after the resolve instant, so its state holds none of their deletes
    assertEquals("001", DeletionVectorSupport.getResolveInstant(inOrder, "002").get().requestedTime());

    HoodieTimeline outOfOrder = timeline(commit("001", "006"), commit("003", "004"));
    assertEquals("001", DeletionVectorSupport.getResolveInstant(outOfOrder, "003").get().requestedTime());
    assertFalse(DeletionVectorSupport.getResolveInstant(outOfOrder, "000").isPresent());

    // An instant without a completion time, as an older timeline layout records, orders nothing
    HoodieTimeline withoutCompletionTime = timeline(commit("001", "004"), commit("003", null));
    assertEquals("001", DeletionVectorSupport.getResolveInstant(withoutCompletionTime, "002").get().requestedTime());
  }

  @Test
  void testRefusesWhenALaterCommitCompletedBeforeTheResolveInstant() {
    HoodieTimeline outOfOrder = timeline(commit("001", "006"), commit("003", "004"), commit("007", "008"));
    HoodieNotSupportedException error = assertThrows(HoodieNotSupportedException.class,
        () -> DeletionVectorSupport.getResolveInstant(outOfOrder, "002"));
    assertEquals("Cannot apply the deletion vectors of file slices listed as of 002: instant 003, requested after it, "
        + "completed before instant 001. A read as of 003 or later lists the files of instant 003", error.getMessage());
  }

  private static HoodieInstant commit(String requestedTime, String completionTime) {
    return INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, requestedTime, completionTime);
  }

  private static HoodieTimeline timeline(HoodieInstant... instants) {
    return new MockHoodieTimeline(Arrays.asList(instants));
  }
}
