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
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.util.SerializationUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.sink.event.WriteMetadataEvent;

import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link EventBuffers}.
 */
public class TestEventBuffers {

  @Test
  void testPendingInstantsBeforeIncludeBuffersWithoutEvents() {
    EventBuffers buffers = EventBuffers.getInstance(new Configuration(), 1);
    assertTrue(buffers.getPendingInstantsBefore(3L).isEmpty());

    buffers.initNewEventBuffer(1L, "001");
    assertEquals(Collections.singletonList("001"), buffers.getPendingInstantsBefore(2L));
    assertFalse(buffers.nonEmpty());
    assertTrue(buffers.getPendingInstantsBefore(1L).isEmpty());

    buffers.addEventToBuffer(WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(1L)
        .instantTime("001")
        .writeStatus(Collections.emptyList())
        .lastBatch(true)
        .build());
    assertEquals(Collections.singletonList("001"), buffers.getPendingInstantsBefore(2L));
    assertTrue(buffers.nonEmpty());

    buffers.initNewEventBuffer(2L, "002");
    assertEquals(Arrays.asList("001", "002"), buffers.getPendingInstantsBefore(3L));
    buffers.reset(1L);
    assertTrue(buffers.getPendingInstantsBefore(2L).isEmpty());
    assertEquals(Collections.singletonList("002"), buffers.getPendingInstantsBefore(3L));
    assertFalse(buffers.nonEmpty());

    buffers.reset(2L);
    assertTrue(buffers.getPendingInstantsBefore(3L).isEmpty());
  }

  @Test
  void testDistinctSmallFlushesVisitOnlyIncomingStatuses() {
    EventBuffers buffers = EventBuffers.getInstance(new Configuration(), 1);
    buffers.initNewEventBuffer(1L, "001");
    AtomicInteger fileIdReads = new AtomicInteger();
    for (int i = 0; i < 32; i++) {
      HoodieWriteStat stat = new HoodieWriteStat() {
        @Override
        public String getFileId() {
          fileIdReads.incrementAndGet();
          return super.getFileId();
        }
      };
      stat.setFileId("file-" + i);
      stat.setPartitionPath("part");
      buffers.addEventToBuffer(event(1L, "001", stat, i == 31));
    }
    assertEquals(32, buffers.getEventBuffer(1L).collectDataWriteStatuses().size());
    assertEquals(32, fileIdReads.get());
  }

  @Test
  void testCheckpointPersistsCompletedStatusesButExcludesPartialEvents() throws IOException {
    Configuration conf = new Configuration();
    EventBuffers buffers = EventBuffers.getInstance(conf, 1);
    buffers.initNewEventBuffer(1L, "001");
    buffers.initNewEventBuffer(2L, "002");
    buffers.addEventToBuffer(event(1L, "001", stat("first"), false));
    buffers.addEventToBuffer(event(1L, "001", stat("last"), true));
    buffers.addEventToBuffer(event(2L, "002", stat("partial-first"), false));
    buffers.addEventToBuffer(event(2L, "002", stat("partial-last"), false));

    EventBuffers restored = EventBuffers.getInstance(conf, 1);
    Map<Long, Pair<String, ?>> checkpoint = SerializationUtils.deserialize(
        SerializationUtils.serialize(buffers.getAllCompletedEvents()));
    restored.addEventsToBuffer(checkpoint);

    assertEquals(2, restored.getEventBuffer(1L).collectDataWriteStatuses().size());
    assertEquals(Collections.singletonList("001"), restored.getPendingInstantsBefore(3L));
    restored.addEventToBuffer(event(1L, "001", stat("new"), true));
    assertEquals(3, restored.getEventBuffer(1L).collectDataWriteStatuses().size());
  }

  @Test
  void testResetDiscardsTheOldTaskAccumulator() {
    EventBuffers buffers = EventBuffers.getInstance(new Configuration(), 1);
    buffers.initNewEventBuffer(1L, "001");
    buffers.addEventToBuffer(event(1L, "001", stat("old-first"), false));
    buffers.addEventToBuffer(event(1L, "001", stat("old-last"), false));
    WriteMetadataEvent replacement = event(1L, "001", stat("replacement"), true);
    buffers.cleanLegacyEvents(replacement);
    buffers.addEventToBuffer(replacement);
    assertEquals(Collections.singletonList(replacement.getWriteStatuses().get(0)),
        buffers.getEventBuffer(1L).collectDataWriteStatuses());
  }

  @Test
  void testCompletedCheckpointKeepsDataAndIndexSlotsSeparate() throws IOException {
    Configuration conf = new Configuration();
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.INDEX_TYPE, "RECORD_LEVEL_INDEX");
    conf.set(FlinkOptions.OPERATION, "upsert");
    conf.set(FlinkOptions.INDEX_WRITE_TASKS, 1);
    EventBuffers buffers = EventBuffers.getInstance(conf, 1);
    buffers.initNewEventBuffer(1L, "001");
    buffers.addEventToBuffer(event(1L, "001", stat("same"), false));
    WriteMetadataEvent latest = event(1L, "001", stat("same"), true);
    latest.getWriteStatuses().get(0).getStat().setPath("part/latest");
    buffers.addEventToBuffer(latest);
    assertFalse(buffers.getEventBuffer(1L).allEventsReceived());

    buffers.addEventToBuffer(indexEvent("log-1", 1, false));
    buffers.addEventToBuffer(indexEvent("log-2", 1, false));
    buffers.addEventToBuffer(indexEvent("log-1", 2, true));
    EventBuffers restored = EventBuffers.getInstance(conf, 1);
    restored.addEventsToBuffer(SerializationUtils.deserialize(SerializationUtils.serialize(buffers.getAllCompletedEvents())));

    EventBuffers.EventBuffer recovered = restored.getEventBuffer(1L);
    assertTrue(recovered.allEventsReceived());
    assertEquals(1, recovered.collectDataWriteStatuses().size());
    assertEquals("part/latest", recovered.collectDataWriteStatuses().get(0).getStat().getPath());
    assertEquals(2, recovered.collectIndexWriteStatuses().size());
    WriteStatus repeatedLog = recovered.collectIndexWriteStatuses().stream()
        .filter(status -> "part/log-1".equals(status.getStat().getPath()))
        .findFirst().orElseThrow();
    assertEquals(3, repeatedLog.getTotalRecords());
  }

  private static WriteMetadataEvent indexEvent(String log, long records, boolean lastBatch) {
    HoodieDeltaWriteStat stat = new HoodieDeltaWriteStat();
    stat.setPartitionPath("part");
    stat.setFileId("same");
    stat.setPath("part/" + log);
    stat.setLogFiles(Collections.singletonList(log));
    WriteMetadataEvent event = event(1L, "001", stat, lastBatch);
    event.getWriteStatuses().get(0).setTotalRecords(records);
    event.setMetadataTable(true);
    return event;
  }

  private static HoodieWriteStat stat(String fileId) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setFileId(fileId);
    stat.setPartitionPath("part");
    return stat;
  }

  private static WriteMetadataEvent event(long checkpoint, String instant, HoodieWriteStat stat, boolean lastBatch) {
    WriteStatus status = new WriteStatus();
    status.setStat(stat);
    return WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(checkpoint)
        .instantTime(instant)
        .writeStatus(Collections.singletonList(status))
        .lastBatch(lastBatch)
        .build();
  }
}
