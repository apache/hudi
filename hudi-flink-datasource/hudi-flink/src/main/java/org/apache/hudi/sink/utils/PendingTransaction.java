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

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.sink.event.WriteMetadataEvent;
import org.apache.hudi.sink.utils.EventBuffers.EventBuffer;

import lombok.AccessLevel;
import lombok.Getter;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The write results grouped by checkpoint ID, in writer order.
 *
 * <p>Data and index writers have independent subtask IDs. Each array retains the writer count
 * at the time of the write, even if the job is restored with different parallelism. A missing
 * event means the writer has not reported, while a reported batch can have no write statuses.
 */
public final class PendingTransaction implements Serializable {
  private static final long serialVersionUID = 1L;

  @Getter
  private final long checkpointId;
  /** The instant assigned when this checkpoint's buffer was created. */
  @Getter
  private final String instantTime;
  @Getter(AccessLevel.PACKAGE)
  private final EventBuffer buffer;

  PendingTransaction(long checkpointId, String instantTime, EventBuffer buffer) {
    this.checkpointId = checkpointId;
    this.instantTime = instantTime;
    this.buffer = buffer;
  }

  /** Accumulates a writer's flushes in arrival order, including its last-batch flag. */
  public void addFlush(WriteMetadataEvent event) {
    WriteMetadataEvent[] writers = writersFor(event);
    int taskId = event.getTaskID();
    WriteMetadataEvent previous = writers[taskId];
    if (previous != null && previous.getInstantTime().equals(event.getInstantTime())) {
      previous.mergeWith(event);
    } else {
      writers[taskId] = event;
    }
  }

  public boolean hasAllLastBatches() {
    return events().allMatch(event -> event != null && event.isLastBatch());
  }

  /** Recovered results replace partial flushes. A retry must not add the same results twice. */
  void recordBootstrap(WriteMetadataEvent event) {
    WriteMetadataEvent[] writers = writersFor(event);
    int taskId = event.getTaskID();
    if (writers[taskId] == null || !writers[taskId].isBootstrap()) {
      writers[taskId] = event;
    }
  }

  public boolean hasAllBootstrapEvents() {
    return events().allMatch(event -> event != null && event.isBootstrap());
  }

  void resetWriter(WriteMetadataEvent event) {
    WriteMetadataEvent[] writers = writersFor(event);
    if (event.getTaskID() < writers.length) {
      writers[event.getTaskID()] = null;
    }
  }

  boolean hasEvents() {
    return events().anyMatch(Objects::nonNull);
  }

  boolean hasDataWriteEvents() {
    return Arrays.stream(buffer.getDataWriteEventBuffer()).anyMatch(Objects::nonNull);
  }

  public List<WriteStatus> collectDataWriteStatuses() {
    return collectWriteStatuses(buffer.getDataWriteEventBuffer());
  }

  public List<WriteStatus> collectIndexWriteStatuses() {
    return collectWriteStatuses(buffer.getIndexWriteEventBuffer());
  }

  private WriteMetadataEvent[] writersFor(WriteMetadataEvent event) {
    return event.isMetadataTable() ? buffer.getIndexWriteEventBuffer() : buffer.getDataWriteEventBuffer();
  }

  private Stream<WriteMetadataEvent> events() {
    return Stream.concat(Arrays.stream(buffer.getDataWriteEventBuffer()), Arrays.stream(buffer.getIndexWriteEventBuffer()));
  }

  private static List<WriteStatus> collectWriteStatuses(WriteMetadataEvent[] events) {
    return Arrays.stream(events)
        .filter(Objects::nonNull)
        .map(WriteMetadataEvent::getWriteStatuses)
        .flatMap(Collection::stream)
        .collect(Collectors.toList());
  }
}
