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
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.util.SerializationUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.sink.event.WriteMetadataEvent;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.SerializedValue;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.hudi.sink.utils.TestFunctionWrapper.dataEvents;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link EventBuffers}.
 */
public class TestEventBuffers {

  @Test
  void testPendingTransactionsIncludeWritersWithoutEvents() {
    EventBuffers buffers = EventBuffers.getInstance(new Configuration(), 1);
    assertFalse(buffers.hasTransactionsBefore(3L));

    PendingTransaction first = buffers.startTransaction(1L, "001");
    assertTrue(buffers.hasTransactionsBefore(2L));
    assertFalse(buffers.hasEvents());
    assertFalse(buffers.hasTransactionsBefore(1L));

    first.addFlush(WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(1L)
        .instantTime("001")
        .writeStatus(Collections.emptyList())
        .lastBatch(true)
        .build());
    assertTrue(buffers.hasTransactionsBefore(2L));
    assertTrue(buffers.hasEvents());

    PendingTransaction second = buffers.startTransaction(2L, "002");
    assertEquals(Arrays.asList(first, second), buffers.transactionsBefore(3L).collect(Collectors.toList()));
    buffers.reset(1L);
    assertFalse(buffers.hasTransactionsBefore(2L));
    assertEquals(Collections.singletonList(second), buffers.transactionsBefore(3L).collect(Collectors.toList()));
    assertFalse(buffers.hasEvents());

    buffers.reset(2L);
    assertFalse(buffers.hasTransactionsBefore(3L));
  }

  @Test
  void testBootstrapReusesBufferUntilANewInstantStarts() {
    EventBuffers buffers = EventBuffers.getInstance(new Configuration(), 2);
    WriteMetadataEvent first = bootstrapEvent(0, "file-0");
    PendingTransaction transaction = buffers.getOrCreateBootstrapTransaction(first);
    transaction.recordBootstrap(first);
    assertSame(transaction, buffers.getOrCreateBootstrapTransaction(bootstrapEvent(1, "file-1")));

    buffers.startTransaction(-1, "002");
    assertEquals("002", buffers.getTransaction(-1).getInstantTime());
    assertFalse(buffers.hasEvents());
  }

  @Test
  void testJavaSerializationRetainsPartialWrites() throws Exception {
    EventBuffers buffers = EventBuffers.getInstance(new Configuration(), 2);
    PendingTransaction partial = buffers.startTransaction(-1, "001");
    partial.recordBootstrap(bootstrapEvent(0, "file-0"));

    ClassLoader loader = getClass().getClassLoader();
    EventBuffers restored = new SerializedValue<>(buffers).deserializeValue(loader);
    PendingTransaction recovered = restored.getTransaction(-1);
    assertEquals("001", recovered.getInstantTime());
    assertEquals("file-0", recovered.collectDataWriteStatuses().get(0).getStat().getFileId());
    assertFalse(recovered.hasAllBootstrapEvents());
    assertEquals(2, dataEvents(restored.startTransaction(1, "002")).length);

    PendingTransaction copy = new SerializedValue<>(partial).deserializeValue(loader);
    copy.recordBootstrap(bootstrapEvent(1, "file-1"));
    assertTrue(copy.hasAllBootstrapEvents());
    assertFalse(partial.hasAllBootstrapEvents());
  }

  @Test
  void testSnapshotContainsOnlyCompleteBatches() throws Exception {
    Configuration conf = new Configuration();
    EventBuffers buffers = EventBuffers.getInstance(conf, 2);
    PendingTransaction first = buffers.startTransaction(-1, "001");
    first.recordBootstrap(bootstrapEvent(0, "file-0"));
    first.recordBootstrap(bootstrapEvent(1, "file-1"));
    Map<Long, Pair<String, EventBuffers.EventBuffer>> original = new HashMap<>();
    original.put(-1L, Pair.of("001", first.getBuffer()));
    assertArrayEquals(SerializationUtils.serialize(original), buffers.snapshot());

    PendingTransaction second = buffers.startTransaction(1, "002");
    second.addFlush(WriteMetadataEvent.builder()
        .taskID(0).checkpointId(1).instantTime("002").lastBatch(true)
        .writeStatus(Collections.singletonList(writeStatus("file-2"))).build());
    // A missing writer and an eager flush both exclude the entire second transaction.
    assertArrayEquals(SerializationUtils.serialize(original), buffers.snapshot());
    second.addFlush(WriteMetadataEvent.builder()
        .taskID(1).checkpointId(1).instantTime("002").lastBatch(false)
        .writeStatus(Collections.singletonList(writeStatus("file-3"))).build());
    assertArrayEquals(SerializationUtils.serialize(original), buffers.snapshot());

    EventBuffers restored = EventBuffers.getInstance(conf, 2);
    restored.restore(buffers.snapshot());
    assertEquals(Collections.singletonMap(-1L, "001"), restored.getAllCheckpointIdAndInstants());
    assertEquals(2, second.collectDataWriteStatuses().size());
  }

  @Test
  void testRepeatedRestorePreservesCompletedWritersAndExcludesPartialFlushes() throws Exception {
    Configuration conf = new Configuration();
    EventBuffers original = EventBuffers.getInstance(conf, 2);
    PendingTransaction first = original.startTransaction(-1L, "001");
    first.recordBootstrap(bootstrapEvent(1, "file-1"));
    assertFalse(first.hasAllBootstrapEvents());
    first.recordBootstrap(bootstrapEvent(0, "file-0"));
    assertTrue(first.hasAllBootstrapEvents());

    EventBuffers scaledUp = EventBuffers.getInstance(conf, 4);
    scaledUp.restore(original.snapshot());
    PendingTransaction second = scaledUp.startTransaction(1L, "002");
    assertEquals(4, dataEvents(second).length);
    second.addFlush(WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(1L)
        .instantTime("002")
        .writeStatus(Collections.singletonList(writeStatus("uncommitted")))
        .lastBatch(false)
        .build());

    // Take a second checkpoint before the recovered transaction is removed.
    EventBuffers restored = EventBuffers.getInstance(conf, 1);
    restored.restore(scaledUp.snapshot());
    PendingTransaction recovered = restored.getTransaction(-1L);
    assertEquals("001", recovered.getInstantTime());
    assertEquals(2, dataEvents(recovered).length);
    assertTrue(recovered.hasAllBootstrapEvents());
    assertEquals(Arrays.asList("file-0", "file-1"), recovered.collectDataWriteStatuses().stream()
        .map(status -> status.getStat().getFileId()).collect(Collectors.toList()));
    assertNull(restored.getTransaction(1L));
  }

  private static WriteMetadataEvent bootstrapEvent(int taskId, String fileId) {
    return WriteMetadataEvent.builder()
        .taskID(taskId)
        .checkpointId(-1L)
        .instantTime("001")
        .writeStatus(Collections.singletonList(writeStatus(fileId)))
        .bootstrap(true)
        .lastBatch(true)
        .build();
  }

  private static WriteStatus writeStatus(String fileId) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setFileId(fileId);
    WriteStatus status = new WriteStatus();
    status.setStat(stat);
    return status;
  }
}
