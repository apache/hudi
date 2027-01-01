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

package org.apache.hudi.utilities.streamer;

import org.apache.hudi.common.model.WriteOperationType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.EnumSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Which rounds' inflight the streamer marks as pending a workload profile. */
class TestStreamSyncInflightMarker {
  /** The operations of the streamer whose write replaces the inflight with its workload profile, on a commit or delta commit. */
  private static final Set<WriteOperationType> MARKED =
      EnumSet.of(WriteOperationType.INSERT, WriteOperationType.UPSERT, WriteOperationType.DELETE);

  @ParameterizedTest
  @EnumSource(WriteOperationType.class)
  void onlyCommitsAndDeltaCommitsThatSaveAProfileAreMarked(WriteOperationType operation) {
    assertEquals(MARKED.contains(operation), StreamSync.marksInflightPendingProfile(operation));
  }
}
