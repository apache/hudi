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

package org.apache.hudi.sink.event;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.sink.utils.EventBuffers;
import org.apache.hudi.sink.utils.PendingTransaction;

import org.apache.flink.FlinkVersion;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshotSerializationUtil;
import org.apache.flink.api.java.typeutils.runtime.PojoSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.util.SerializedValue;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.sink.utils.TestFunctionWrapper.dataEvents;
import static org.apache.hudi.sink.utils.TestFunctionWrapper.indexEvents;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link WriteMetadataEvent}.
 */
public class TestWriteMetadataEvent {

  @Test
  void testMergeWithRescaleMergesEventsAcrossTasks() {
    WriteMetadataEvent event = newEvent(0, "001", "par1", false, "file-1");
    WriteMetadataEvent other = newEvent(1, "002", "par2", true, "file-2");

    WriteMetadataEvent merged = event.mergeWithRescale(other);

    assertSame(event, merged);
    assertEquals("002", merged.getInstantTime());
    assertTrue(merged.isLastBatch());
    assertEquals(2, merged.getWriteStatuses().size());
    assertEquals(Set.of("par1", "par2"), merged.getWriteStatuses().stream()
        .map(writeStatus -> writeStatus.getStat().getPartitionPath())
        .collect(Collectors.toSet()));
  }

  @Test
  void testCompletedCheckpointPreservesBothStatusBuffers() throws Exception {
    Configuration conf = new Configuration();
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.INDEX_TYPE, "RECORD_LEVEL_INDEX");
    conf.set(FlinkOptions.OPERATION, "upsert");
    conf.set(FlinkOptions.INDEX_WRITE_TASKS, 1);
    EventBuffers buffers = EventBuffers.getInstance(conf, 2);
    PendingTransaction transaction = buffers.startTransaction(1L, "001");

    WriteStatus first = newEvent(0, "001", "part", false, "file").getWriteStatuses().get(0);
    first.getStat().setPath("part/first");
    first.setTotalRecords(2);
    first.setTotalErrorRecords(1);
    WriteStatus second = newEvent(0, "001", "part", false, "file").getWriteStatuses().get(0);
    second.getStat().setPath("part/second");
    second.setTotalRecords(3);
    transaction.addFlush(event("001", false, false, first));
    transaction.addFlush(event("001", true, false, second));
    WriteMetadataEvent emptyBatch = WriteMetadataEvent.builder()
        .taskID(1)
        .checkpointId(1L)
        .instantTime("001")
        .writeStatus(Collections.emptyList())
        .lastBatch(true)
        .build();
    transaction.addFlush(emptyBatch);
    assertFalse(transaction.hasAllLastBatches());

    WriteStatus delta = new WriteStatus(false, 0.0, true);
    HoodieDeltaWriteStat stat = new HoodieDeltaWriteStat();
    stat.setPartitionPath("metadata");
    stat.setFileId("index-file");
    stat.setPath("metadata/log-1");
    stat.setLogFiles(Collections.singletonList("log-1"));
    delta.setStat(stat);
    delta.setTotalRecords(1);
    WriteStatus delta2 = new WriteStatus(false, 0.0, true);
    HoodieDeltaWriteStat stat2 = new HoodieDeltaWriteStat();
    stat2.setPartitionPath("metadata");
    stat2.setFileId("index-file");
    stat2.setPath("metadata/log-2");
    stat2.setLogFiles(Collections.singletonList("log-2"));
    delta2.setStat(stat2);
    WriteStatus delta3 = new WriteStatus(false, 0.0, true);
    HoodieDeltaWriteStat stat3 = new HoodieDeltaWriteStat();
    stat3.setPartitionPath("metadata");
    stat3.setFileId("index-file");
    stat3.setPath("metadata/log-1");
    stat3.setLogVersion(2);
    stat3.setLogFiles(Collections.singletonList("log-1"));
    delta3.setStat(stat3);
    delta3.setTotalRecords(2);
    transaction.addFlush(event("001", false, true, delta));
    transaction.addFlush(event("001", false, true, delta2));
    assertFalse(transaction.hasAllLastBatches());
    transaction.addFlush(event("001", true, true, delta3));
    assertTrue(transaction.hasAllLastBatches());

    byte[] checkpoint = buffers.snapshot();
    conf.set(FlinkOptions.INDEX_WRITE_TASKS, 3);
    EventBuffers restored = EventBuffers.getInstance(conf, 4);
    restored.restore(checkpoint);
    PendingTransaction recovered = restored.getTransaction(1L);
    assertEquals(1L, recovered.getCheckpointId());
    assertEquals("001", recovered.getInstantTime());
    assertEquals(2, dataEvents(recovered).length);
    assertEquals(1, indexEvents(recovered).length);
    assertTrue(dataEvents(recovered)[1].getWriteStatuses().isEmpty());
    assertTrue(recovered.hasAllLastBatches());
    List<WriteStatus> data = recovered.collectDataWriteStatuses();
    assertEquals(1, data.size());
    assertEquals(5, data.get(0).getTotalRecords());
    assertEquals(1, data.get(0).getTotalErrorRecords());
    assertEquals("part/second", data.get(0).getStat().getPath());
    List<WriteStatus> index = recovered.collectIndexWriteStatuses();
    assertEquals(2, index.size());
    assertTrue(index.stream().allMatch(WriteStatus::isMetadataTable));
    assertEquals(Set.of("metadata/log-1", "metadata/log-2"), index.stream()
        .map(status -> status.getStat().getPath())
        .collect(Collectors.toSet()));
    WriteStatus mergedLog = index.stream().filter(status -> "metadata/log-1".equals(status.getStat().getPath())).findFirst().get();
    assertEquals(3, mergedLog.getTotalRecords());
    assertEquals(2, ((HoodieDeltaWriteStat) mergedLog.getStat()).getLogVersion());

    WriteStatus next = newEvent(0, "001", "part", false, "file").getWriteStatuses().get(0);
    next.setTotalRecords(7);
    recovered.addFlush(event("001", false, false, next));
    assertEquals(12, recovered.collectDataWriteStatuses().get(0).getTotalRecords());
    assertTrue(recovered.hasAllLastBatches());
  }

  @Test
  void testFlinkSerializationPreservesMergedStatuses() throws Exception {
    WriteMetadataEvent first = newEvent(0, "001", "part", false, "file-1");
    first.mergeWith(newEvent(0, "001", "part", true, "file-2"));

    WriteMetadataEvent restored =
        new SerializedValue<>(first).deserializeValue(getClass().getClassLoader());

    assertTrue(restored.isLastBatch());
    assertEquals(Set.of("file-1", "file-2"), restored.getWriteStatuses().stream()
        .map(status -> status.getStat().getFileId())
        .collect(Collectors.toSet()));
  }

  @Test
  void testWriterStateSerializerSnapshotRemainsReadable() throws Exception {
    // Use the same type information as the write-metadata-state ListStateDescriptor.
    ListStateDescriptor<WriteMetadataEvent> stateDescriptor =
        new ListStateDescriptor<>("write-metadata-state", TypeInformation.of(WriteMetadataEvent.class));
    stateDescriptor.initializeSerializerUnlessSet(new ExecutionConfig());
    TypeSerializer<WriteMetadataEvent> serializer = stateDescriptor.getElementSerializer();
    if (FlinkVersion.current().toString().compareTo("2.0") >= 0) {
      assertTrue(serializer instanceof PojoSerializer, () -> serializer.getClass().getName());
    }

    DataOutputSerializer snapshot = new DataOutputSerializer(256);
    TypeSerializerSnapshotSerializationUtil.writeSerializerSnapshot(snapshot, serializer.snapshotConfiguration());
    TypeSerializerSnapshot<WriteMetadataEvent> restoredSnapshot =
        TypeSerializerSnapshotSerializationUtil.readSerializerSnapshot(
            new DataInputDeserializer(snapshot.getCopyOfBuffer()), getClass().getClassLoader());

    DataOutputSerializer state = new DataOutputSerializer(256);
    serializer.serialize(newEvent(0, "001", "part", true, "file-1"), state);
    WriteMetadataEvent restored =
        restoredSnapshot.restoreSerializer().deserialize(new DataInputDeserializer(state.getCopyOfBuffer()));
    assertTrue(restored.isLastBatch());
    assertEquals("file-1", restored.getWriteStatuses().get(0).getStat().getFileId());
  }

  private static WriteMetadataEvent event(String instant, boolean lastBatch, boolean metadata, WriteStatus status) {
    return WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(1L)
        .instantTime(instant)
        .writeStatus(Collections.singletonList(status))
        .lastBatch(lastBatch)
        .metadataTable(metadata)
        .build();
  }

  private static WriteMetadataEvent newEvent(
      int taskId,
      String instant,
      String partitionPath,
      boolean lastBatch,
      String fileId) {
    WriteStatus writeStatus = new WriteStatus();
    HoodieWriteStat writeStat = new HoodieWriteStat();
    writeStat.setPartitionPath(partitionPath);
    writeStat.setFileId(fileId);
    writeStat.setPath(partitionPath + "/" + fileId);
    writeStatus.setStat(writeStat);

    return WriteMetadataEvent.builder()
        .taskID(taskId)
        .checkpointId(1L)
        .instantTime(instant)
        .writeStatus(Collections.singletonList(writeStatus))
        .lastBatch(lastBatch)
        .build();
  }
}
