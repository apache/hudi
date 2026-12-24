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

import org.apache.hudi.common.util.SerializationUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.sink.event.WriteMetadataEvent;

import lombok.Getter;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;

import java.io.IOException;
import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Pending Flink writes ordered by checkpoint ID.
 */
public class EventBuffers implements Serializable {
  private static final long serialVersionUID = 2L;

  // Instant requests and creation run concurrently with the coordinator's event executor.
  private final NavigableMap<Long, PendingTransaction> transactions = new ConcurrentSkipListMap<>();
  private final int dataWriteParallelism;
  private final int indexWriteParallelism;

  private EventBuffers(int dataWriteParallelism, int indexWriteParallelism) {
    this.dataWriteParallelism = dataWriteParallelism;
    this.indexWriteParallelism = indexWriteParallelism;
  }

  public static EventBuffers getInstance(Configuration conf, int dataWriteParallelism) {
    return new EventBuffers(dataWriteParallelism, OptionsResolver.indexWriteParallelism(conf));
  }

  /** A newly created instant starts with empty writer slots. */
  public PendingTransaction startTransaction(long checkpointId, String instantTime) {
    PendingTransaction transaction = newTransaction(checkpointId, instantTime);
    transactions.put(checkpointId, transaction);
    return transaction;
  }

  /** A bootstrap report must reuse any results already buffered for this checkpoint. */
  PendingTransaction getOrCreateBootstrapTransaction(WriteMetadataEvent event) {
    return transactions.computeIfAbsent(event.getCheckpointId(), id -> newTransaction(id, event.getInstantTime()));
  }

  private PendingTransaction newTransaction(long checkpointId, String instantTime) {
    return new PendingTransaction(checkpointId, instantTime, new EventBuffer(dataWriteParallelism, indexWriteParallelism));
  }

  public PendingTransaction getTransaction(long checkpointId) {
    return transactions.get(checkpointId);
  }

  @VisibleForTesting
  public PendingTransaction getTransaction(String instantTime) {
    return transactions.values().stream().filter(txn -> txn.getInstantTime().equals(instantTime)).findFirst().orElse(null);
  }

  /** Clears the failed writer's results at and after the restored checkpoint. */
  public void cleanLegacyEvents(WriteMetadataEvent event) {
    transactions.tailMap(event.getCheckpointId()).values().forEach(txn -> txn.resetWriter(event));
  }

  /** Includes instants created before any writer has reported. */
  public boolean hasTransactionsBefore(long checkpointId) {
    return transactions.lowerKey(checkpointId) != null;
  }

  /** Streams pending writes in checkpoint order, excluding the given checkpoint. */
  Stream<PendingTransaction> transactionsBefore(long checkpointId) {
    // A headMap iterator reads ahead and can miss an instant created during the preceding commit.
    return transactions.values().stream().filter(txn -> txn.getCheckpointId() < checkpointId);
  }

  public HashMap<Long, String> getAllCheckpointIdAndInstants() {
    HashMap<Long, String> result = new HashMap<>(transactions.size());
    transactions.forEach((id, txn) -> result.put(id, txn.getInstantTime()));
    return result;
  }

  public void reset(long checkpointId) {
    transactions.remove(checkpointId);
  }

  public boolean hasEvents() {
    return transactions.values().stream().anyMatch(PendingTransaction::hasEvents);
  }

  /** Keep the original checkpoint format. Only complete batches can be replayed without writer state. */
  public byte[] snapshot() throws IOException {
    Map<Long, Pair<String, EventBuffer>> completed = transactions.values().stream()
        .filter(PendingTransaction::hasAllLastBatches)
        .collect(Collectors.toMap(PendingTransaction::getCheckpointId,
            txn -> Pair.of(txn.getInstantTime(), txn.getBuffer())));
    return SerializationUtils.serialize(completed);
  }

  public void restore(byte[] checkpointData) {
    Map<Long, Pair<String, ?>> snapshot = SerializationUtils.deserialize(checkpointData);
    snapshot.forEach((id, entry) -> {
      Object value = entry.getRight();
      EventBuffer buffer;
      if (value instanceof EventBuffer) {
        buffer = (EventBuffer) value;
      } else if (value instanceof WriteMetadataEvent[]) {
        // Legacy checkpoints only stored data writers.
        buffer = new EventBuffer((WriteMetadataEvent[]) value, new WriteMetadataEvent[indexWriteParallelism]);
      } else {
        throw new HoodieException("Unexpected event buffer type: " + value.getClass().getSimpleName());
      }
      transactions.put(id, new PendingTransaction(id, entry.getLeft(), buffer));
    });
  }

  /**
   * Writer results shared by ordinary flushes, end of input and recovery. Only this
   * buffer and the instant are checkpointed. Keep its field layout stable for Kryo.
   */
  @Getter
  public static class EventBuffer implements Serializable {
    private static final long serialVersionUID = 1L;

    private final WriteMetadataEvent[] dataWriteEventBuffer;
    private final WriteMetadataEvent[] indexWriteEventBuffer;

    private EventBuffer(int dataWriters, int indexWriters) {
      this(new WriteMetadataEvent[dataWriters], new WriteMetadataEvent[indexWriters]);
    }

    private EventBuffer(WriteMetadataEvent[] dataWriteEventBuffer, WriteMetadataEvent[] indexWriteEventBuffer) {
      this.dataWriteEventBuffer = dataWriteEventBuffer;
      this.indexWriteEventBuffer = indexWriteEventBuffer;
    }
  }
}
