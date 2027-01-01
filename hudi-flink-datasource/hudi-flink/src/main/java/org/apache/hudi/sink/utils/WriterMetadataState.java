/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.sink.utils;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.sink.event.WriteMetadataEvent;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.util.Collection;
import java.util.Map;
import java.util.TreeMap;

/**
 * Operator state for the latest batch and earlier batches replayed on recovery.
 * Sending a bootstrap event does not mean its instant has been committed.
 */
public final class WriterMetadataState {
  private final ListState<WriteMetadataEvent> latest;
  private final ListState<WriteMetadataEvent> deferred;
  private final Map<Long, WriteMetadataEvent> recovered = new TreeMap<>();

  public WriterMetadataState(OperatorStateStore store) throws Exception {
    // Keep the existing state name and its one entry per writer for Flink redistribution.
    latest = store.getListState(new ListStateDescriptor<>("write-metadata-state", TypeInformation.of(WriteMetadataEvent.class)));
    deferred = store.getListState(new ListStateDescriptor<>("deferred-write-metadata-state", TypeInformation.of(WriteMetadataEvent.class)));
  }

  /** Merge redistributed writer results within a batch, never across checkpoints. */
  public Collection<WriteMetadataEvent> restore(HoodieTimeline pending) throws Exception {
    recover(deferred.get(), pending);
    recover(latest.get(), pending);
    return recovered.values();
  }

  private void recover(Iterable<WriteMetadataEvent> events, HoodieTimeline pending) {
    for (WriteMetadataEvent event : events) {
      if (pending.containsInstant(event.getInstantTime())) {
        recovered.merge(event.getCheckpointId(), event, WriteMetadataEvent::mergeWithRescale);
      }
    }
  }

  public void snapshot(WriteMetadataEvent event, HoodieTableMetaClient metaClient) throws Exception {
    // A coordinator snapshot can precede some or all of the bootstrap reports.
    // Retain only results restored from a successful checkpoint, not partial flushes.
    deferred.clear();
    if (!recovered.isEmpty()) {
      HoodieTimeline pending = metaClient.reloadActiveTimeline().filterPendingExcludingCompaction();
      recovered.values().removeIf(batch -> !pending.containsInstant(batch.getInstantTime()));
      for (WriteMetadataEvent batch : recovered.values()) {
        deferred.add(batch);
      }
    }
    latest.clear();
    latest.add(event);
  }
}
