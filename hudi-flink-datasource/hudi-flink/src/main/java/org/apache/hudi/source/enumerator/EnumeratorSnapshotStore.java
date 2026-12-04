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

package org.apache.hudi.source.enumerator;

import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitState;

import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.InstantiationUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;

/** Tracks planning snapshots on the coordinator thread. Only the payload map is checkpointed. */
final class EnumeratorSnapshotStore {
  private final Map<Long, byte[]> snapshots;
  // A reader's first request reports its restored splits. Until then its ownership is unknown.
  private final Map<Integer, Map<String, Long>> readerSplits = new HashMap<>();
  // Earliest checkpoint taken after all splits using this snapshot finished.
  private final Map<Long, Long> retireAfterCheckpoint = new HashMap<>();
  private long latestSnapshotId;
  private UUID latestFingerprint;

  EnumeratorSnapshotStore(Map<Long, byte[]> restored) {
    snapshots = new HashMap<>(restored);
    if (!snapshots.isEmpty()) {
      latestSnapshotId = Collections.max(snapshots.keySet());
      latestFingerprint = UUID.nameUUIDFromBytes(snapshots.get(latestSnapshotId));
    }
  }

  void bind(Collection<HoodieSourceSplit> splits, TableState state) {
    final byte[] payload;
    try {
      payload = InstantiationUtil.serializeObject(state);
    } catch (IOException e) {
      throw new FlinkRuntimeException("Cannot capture table state", e);
    }
    // Reuse the ID for an unchanged discovery even after a checkpoint retired the payload.
    UUID fingerprint = UUID.nameUUIDFromBytes(payload);
    if (!fingerprint.equals(latestFingerprint)) {
      latestSnapshotId++;
      latestFingerprint = fingerprint;
    }
    snapshots.putIfAbsent(latestSnapshotId, payload);
    retireAfterCheckpoint.remove(latestSnapshotId);
    splits.forEach(split -> split.setSnapshotId(latestSnapshotId));
  }

  void onSplitRequest(int subtaskId, Collection<String> finishedKeys) {
    Map<String, Long> owned = readerSplits.computeIfAbsent(subtaskId, key -> new HashMap<>());
    finishedKeys.forEach(owned::remove);
  }

  void onAssignment(int subtaskId, HoodieSourceSplit split) {
    if (split.getSnapshotId() != 0) {
      readerSplits.get(subtaskId).put(split.trackingKey(), split.getSnapshotId());
    }
  }

  void onReaderReset(int subtaskId) {
    readerSplits.remove(subtaskId);
    // The failed reader may roll back to splits already reported finished.
    retireAfterCheckpoint.clear();
  }

  /** A restored reader can claim splits that were never assigned by this enumerator instance. */
  void claim(int subtaskId, Map<Long, List<String>> splitKeys, BiConsumer<Long, byte[]> onSnapshot) {
    Map<String, Long> owned = readerSplits.computeIfAbsent(subtaskId, key -> new HashMap<>());
    splitKeys.forEach((id, keys) -> {
      byte[] payload = snapshots.get(id);
      if (payload == null) {
        throw new IllegalStateException("No planning metadata for snapshot " + id);
      }
      keys.forEach(key -> owned.put(key, id));
      retireAfterCheckpoint.remove(id);
      onSnapshot.accept(id, payload);
    });
  }

  List<Long> retiredAmong(Collection<Long> cached) {
    List<Long> retired = new ArrayList<>(cached);
    retired.removeIf(id -> snapshots.containsKey(id) || id == latestSnapshotId);
    return retired;
  }

  Map<Long, byte[]> checkpoint(long checkpointId, Collection<HoodieSourceSplitState> pending, int parallelism) {
    if (!snapshots.isEmpty() && readerSplits.size() == parallelism) {
      Set<Long> unused = new HashSet<>(snapshots.keySet());
      pending.forEach(state -> unused.remove(state.getSplit().getSnapshotId()));
      readerSplits.values().forEach(splits -> splits.values().forEach(unused::remove));
      unused.forEach(id -> retireAfterCheckpoint.putIfAbsent(id, checkpointId));
    }
    return new HashMap<>(snapshots);
  }

  void notifyCheckpointComplete(long checkpointId) {
    retireAfterCheckpoint.entrySet().removeIf(entry -> {
      if (entry.getValue() > checkpointId) {
        return false;
      }
      snapshots.remove(entry.getKey());
      return true;
    });
  }
}
