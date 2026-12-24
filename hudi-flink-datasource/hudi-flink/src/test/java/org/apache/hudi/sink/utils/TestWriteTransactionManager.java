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
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.sink.event.WriteMetadataEvent;

import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Transaction lifecycle tests without a Flink runtime or table storage. */
class TestWriteTransactionManager {
  private final Configuration conf = new Configuration();
  private final EventBuffers buffers = EventBuffers.getInstance(conf, 1);
  private final TestCommitter committer = new TestCommitter();
  private final WriteTransactionManager manager = new WriteTransactionManager(buffers, conf, committer);

  @Test
  void testCheckpointProcessesAllEarlierBuffersInOrder() {
    for (long id : new long[] {2, 1, 3}) {
      String instant = "00" + id;
      buffers.startTransaction(id, instant);
      manager.addFlush(event(0, id, instant));
    }
    assertTrue(committer.commits.isEmpty());

    // Completing checkpoint 3 also covers a skipped or aborted checkpoint 2.
    assertTrue(manager.commitBefore(3));
    assertEquals(List.of("001", "002"), committer.commits);
    assertFalse(manager.commitBefore(2));
    assertFalse(manager.commitBefore(3));
    assertTrue(manager.commitBefore(4));
    assertEquals(List.of("001", "002", "003"), committer.commits);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testLateInstantCreationDuringCommit(boolean restore) {
    TestCommitter client = new TestCommitter() {
      @Override
      public void commit(long checkpointId, String instant, List<WriteStatus> data, List<WriteStatus> index) {
        super.commit(checkpointId, instant, data, index);
        // An instant request from the previous attempt finishes while 001 is committing.
        buffers.startTransaction(2, "002");
      }
    };
    WriteTransactionManager writes = new WriteTransactionManager(buffers, conf, client);
    buffers.startTransaction(1, "001");
    writes.addFlush(event(0, 1, "001"));
    buffers.startTransaction(3, "003");

    if (restore) {
      writes.restoreBefore(3, instant -> false);
      assertEquals(List.of("001", "002"), client.restarted);
    } else {
      assertTrue(writes.commitBefore(3));
      assertTrue(client.restarted.isEmpty());
    }
    assertEquals(List.of("001"), client.commits);
    assertEquals(List.of("002"), client.cleaned);
    assertEquals(Collections.singletonMap(3L, "003"), buffers.getAllCheckpointIdAndInstants());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testAbandonedAndEmptyWrites(boolean allowEmpty) {
    conf.setString(HoodieWriteConfig.ALLOW_EMPTY_COMMIT.key(), Boolean.toString(allowEmpty));
    buffers.startTransaction(1, "001");
    manager.addFlush(event(0, 1, "001"));
    assertFalse(manager.handleBootstrap(WriteMetadataEvent.emptyBootstrap(0, 1, false)));
    buffers.startTransaction(2, "002");
    WriteMetadataEvent empty = event(0, 2, "002");
    empty.setWriteStatuses(Collections.emptyList());
    manager.addFlush(empty);
    // Discarding a later write must preserve any earlier success for Hive sync.
    buffers.startTransaction(3, "003");

    assertEquals(allowEmpty, manager.commitBefore(4));
    assertEquals(allowEmpty ? List.of("002") : Collections.emptyList(), committer.commits);
    assertEquals(allowEmpty ? List.of("001", "003") : List.of("001", "002", "003"), committer.cleaned);
    assertFalse(buffers.hasTransactionsBefore(4));
  }

  @Test
  void testPartialBootstrapAfterScaleUpIsCoveredByNextCheckpoint() {
    EventBuffers pending = EventBuffers.getInstance(conf, 2);
    WriteTransactionManager writes = new WriteTransactionManager(pending, conf, committer);
    WriteMetadataEvent bootstrap = event(0, 1, "001");
    bootstrap.setBootstrap(true);
    assertFalse(writes.handleBootstrap(bootstrap));
    assertTrue(writes.commitBefore(2));
    assertFalse(writes.handleBootstrap(bootstrap));
    assertNull(pending.getTransaction(1));
    assertEquals(List.of("001"), committer.commits);
  }

  @Test
  void testBootstrapRecommitOnLastReport() {
    EventBuffers pending = EventBuffers.getInstance(conf, 2);
    WriteTransactionManager writes = new WriteTransactionManager(pending, conf, committer);
    WriteMetadataEvent bootstrap = event(0, 1, "001");
    bootstrap.setBootstrap(true);
    WriteMetadataEvent last = event(1, 1, "001");
    last.setBootstrap(true);
    assertFalse(writes.handleBootstrap(bootstrap));
    assertTrue(writes.handleBootstrap(last));
    assertEquals(1, committer.timelineRefreshes);
    assertEquals(List.of("001"), committer.restarted);
    assertEquals(List.of("001"), committer.commits);
    assertFalse(writes.handleBootstrap(bootstrap));
    assertNull(pending.getTransaction(1));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testEndInputChecksTheCurrentBuffer(boolean endInputLast) {
    EventBuffers pending = EventBuffers.getInstance(conf, 2);
    WriteTransactionManager writes = new WriteTransactionManager(pending, conf, committer);
    pending.startTransaction(-1, "001");
    WriteMetadataEvent flush = event(0, -1, "001");
    WriteMetadataEvent endInput = event(1, -1, "001");
    endInput.setEndInput(true);
    if (endInputLast) {
      writes.addFlush(flush);
      assertTrue(writes.handleEndInput(endInput));
    } else {
      assertFalse(writes.handleEndInput(endInput));
      writes.addFlush(flush);
    }
    assertEquals(!endInputLast, writes.commitBefore(1));
    assertEquals(List.of("001"), committer.commits);
  }

  @Test
  void testFailedBootstrapKeepsOriginalCheckpointMapping() throws Exception {
    EventBuffers pending = EventBuffers.getInstance(conf, 2);
    WriteTransactionManager writes = new WriteTransactionManager(pending, conf, committer);
    WriteMetadataEvent first = event(0, 1, "001");
    WriteMetadataEvent last = event(1, 1, "002");
    first.setBootstrap(true);
    last.setBootstrap(true);
    assertFalse(writes.handleBootstrap(first));
    committer.failNextCommit = true;
    assertThrows(IllegalStateException.class, () -> writes.handleBootstrap(last));

    // The final report selects the immediate recommit. The checkpoint retains the original mapping.
    assertEquals(List.of("002"), committer.restarted);
    assertEquals(Collections.singletonMap(1L, "001"), pending.getAllCheckpointIdAndInstants());
    EventBuffers restored = EventBuffers.getInstance(conf, 2);
    restored.restore(pending.snapshot());
    assertEquals("001", restored.getTransaction(1).getInstantTime());
  }

  @Test
  void testRestoreReplaysOnlyPendingInstantsBeforeCheckpoint() throws Exception {
    for (long id = 1; id <= 3; id++) {
      String instant = "00" + id;
      buffers.startTransaction(id, instant);
      manager.addFlush(event(0, id, instant));
    }
    EventBuffers restored = EventBuffers.getInstance(conf, 4);
    restored.restore(buffers.snapshot());
    WriteTransactionManager recovered = new WriteTransactionManager(restored, conf, committer);
    recovered.restoreBefore(3, "001"::equals);
    assertEquals(List.of("001"), committer.cleaned);
    assertEquals(List.of("002"), committer.restarted);
    assertEquals(List.of("002"), committer.commits);
    assertEquals(Collections.singletonMap(3L, "003"), restored.getAllCheckpointIdAndInstants());
  }

  @Test
  void testFailedCommitRetainsPendingWritesForNextCheckpoint() {
    buffers.startTransaction(1, "001");
    manager.addFlush(event(0, 1, "001"));
    buffers.startTransaction(2, "002");
    manager.addFlush(event(0, 2, "002"));
    committer.failNextCommit = true;
    assertThrows(IllegalStateException.class, () -> manager.commitBefore(3));
    assertNotNull(buffers.getTransaction(1));
    assertNotNull(buffers.getTransaction(2));
    assertTrue(committer.commits.isEmpty());

    assertTrue(manager.commitBefore(4));
    assertEquals(List.of("001", "002"), committer.commits);
    assertEquals(0, committer.timelineRefreshes);
    assertTrue(committer.restarted.isEmpty());
    assertFalse(buffers.hasTransactionsBefore(4));
  }

  private static WriteMetadataEvent event(int task, long checkpoint, String instant) {
    WriteStatus status = new WriteStatus();
    status.setStat(new HoodieWriteStat());
    return WriteMetadataEvent.builder().taskID(task).checkpointId(checkpoint).instantTime(instant)
        .writeStatus(Collections.singletonList(status)).lastBatch(true).build();
  }

  private static class TestCommitter implements WriteTransactionManager.Committer {
    private final List<String> commits = new ArrayList<>();
    private final List<String> cleaned = new ArrayList<>();
    private final List<String> restarted = new ArrayList<>();
    private int timelineRefreshes;
    private boolean failNextCommit;

    @Override
    public boolean isCompletedAfterRefresh(String instant) {
      timelineRefreshes++;
      return isCompleted(instant);
    }

    @Override
    public boolean isCompleted(String instant) {
      return commits.contains(instant);
    }

    @Override
    public void restartHeartbeat(String instant) {
      restarted.add(instant);
    }

    @Override
    public void commit(long checkpointId, String instant, List<WriteStatus> data, List<WriteStatus> index) {
      if (failNextCommit) {
        failNextCommit = false;
        throw new IllegalStateException("Commit failed");
      }
      commits.add(instant);
    }

    @Override
    public void cleanResources(String instant) {
      cleaned.add(instant);
    }
  }
}
