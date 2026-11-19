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

import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.util.CommitUtils;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.EnumSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** Which rounds' inflight the streamer marks as pending a workload profile. */
class TestStreamSyncInflightMarker {
  /** Operations whose inflight is marked on every table type. */
  private static final Set<WriteOperationType> MARKED = EnumSet.of(WriteOperationType.INSERT, WriteOperationType.INSERT_PREPPED,
      WriteOperationType.UPSERT, WriteOperationType.UPSERT_PREPPED, WriteOperationType.BULK_INSERT_PREPPED, WriteOperationType.DELETE,
      WriteOperationType.DELETE_PREPPED, WriteOperationType.BOOTSTRAP, WriteOperationType.CLUSTER, WriteOperationType.COMPACT,
      WriteOperationType.INDEX, WriteOperationType.ALTER_SCHEMA, WriteOperationType.LOG_COMPACT, WriteOperationType.UNKNOWN);
  /** Operations whose inflight is never marked: a bulk insert and the replace commits. */
  private static final Set<WriteOperationType> UNMARKED = EnumSet.of(WriteOperationType.BULK_INSERT, WriteOperationType.INSERT_OVERWRITE,
      WriteOperationType.INSERT_OVERWRITE_TABLE, WriteOperationType.DELETE_PARTITION, WriteOperationType.BUCKET_RESCALE);

  @ParameterizedTest
  @EnumSource(WriteOperationType.class)
  void onlyCommitsAndDeltaCommitsThatSaveAProfileAreMarked(WriteOperationType operation) {
    assertNotEquals(MARKED.contains(operation), UNMARKED.contains(operation), operation + " must be classified in exactly one set");
    for (HoodieTableType tableType : HoodieTableType.values()) {
      String action = CommitUtils.getCommitActionType(operation, tableType);
      assertEquals(MARKED.contains(operation), StreamSync.marksInflightPendingProfile(action, operation), operation + " on " + tableType);
    }
  }
}
