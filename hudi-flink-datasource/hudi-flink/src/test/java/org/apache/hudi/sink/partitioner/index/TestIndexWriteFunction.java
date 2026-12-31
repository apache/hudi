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

package org.apache.hudi.sink.partitioner.index;

import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.client.model.HoodieFlinkInternalRow;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.model.EmptyHoodieRecordPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.metadata.EmptyHoodieRecordPayloadWithPartition;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.sink.buffer.MemorySegmentPoolFactory;
import org.apache.hudi.sink.buffer.RowDataBinaryBuffer;
import org.apache.hudi.sink.buffer.SequentialRowDataBuffer;
import org.apache.hudi.sink.event.Correspondent;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.runtime.util.LazyMemorySegmentPool;
import org.apache.flink.table.runtime.util.MemorySegmentPool;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestIndexWriteFunction {

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCloseAfterPartialInitialization(boolean poolCreated) throws Exception {
    HoodieFlinkWriteClient writeClient = mock(HoodieFlinkWriteClient.class);
    IndexWriteFunction function = new TestFunction(writeClient);
    CloseableMemorySegmentPool pool = mock(CloseableMemorySegmentPool.class);
    if (poolCreated) {
      setField(function, "memorySegmentPool", pool);
    }

    function.close();

    if (poolCreated) {
      verify(pool).close();
    }
    verify(writeClient).close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCloseContinuesAfterCleanupFailure(boolean bufferFails) throws Exception {
    HoodieFlinkWriteClient writeClient = mock(HoodieFlinkWriteClient.class);
    IndexWriteFunction function = new TestFunction(writeClient);
    RowDataBinaryBuffer buffer = mock(RowDataBinaryBuffer.class);
    CloseableMemorySegmentPool pool = mock(CloseableMemorySegmentPool.class);
    setField(function, "indexDataBuffer", buffer);
    setField(function, "memorySegmentPool", pool);
    RuntimeException bufferFailure = new RuntimeException("buffer disposal failed");
    IOException poolFailure = new IOException("pool close failed");
    RuntimeException clientFailure = new RuntimeException("client close failed");
    if (bufferFails) {
      doThrow(bufferFailure).when(buffer).dispose();
    }
    doThrow(poolFailure).when(pool).close();
    doThrow(clientFailure).when(writeClient).close();

    Exception failure = assertThrows(Exception.class, function::close);

    assertSame(bufferFails ? bufferFailure : poolFailure, failure);
    assertArrayEquals(bufferFails ? new Throwable[] {poolFailure, clientFailure} : new Throwable[] {clientFailure},
        failure.getSuppressed());
    InOrder order = inOrder(buffer, pool, writeClient);
    order.verify(buffer).dispose();
    order.verify(pool).close();
    order.verify(writeClient).close();
  }

  @Test
  void testCloseReturnsManagedMemoryBeforeClosingPool() throws Exception {
    int pageSize = 32 * 1024;
    MemoryManager memoryManager = MemoryManager.create(8L * pageSize, pageSize);
    try {
      LazyMemorySegmentPool pool = new LazyMemorySegmentPool(new Object(), memoryManager, 8);
      SequentialRowDataBuffer buffer = new SequentialRowDataBuffer(IndexRowUtils.INDEX_ROW_TYPE, pool);
      HoodieFlinkWriteClient writeClient = mock(HoodieFlinkWriteClient.class);
      IndexWriteFunction function = new TestFunction(writeClient);
      setField(function, "indexDataBuffer", buffer);
      setField(function, "memorySegmentPool", pool);

      function.close();

      assertTrue(memoryManager.verifyEmpty(), "All managed pages should be released");
      verify(writeClient).close();
    } finally {
      memoryManager.shutdown();
    }
  }

  @ParameterizedTest(name = "partitioned={0}, fileIdEncoding={1}")
  @CsvSource({"false,0", "true,0", "false,1", "true,1"})
  @SuppressWarnings("unchecked")
  void testSnapshotFlushDecodesStringsAndReportsTouchedPartitions(boolean partitioned, int fileIdEncoding)
      throws Exception {
    int pageSize = 32 * 1024;
    MemoryManager memoryManager = MemoryManager.create(8L * pageSize, pageSize);
    LazyMemorySegmentPool pool = new LazyMemorySegmentPool(new Object(), memoryManager, 8);
    IndexWriteFunction function = null;
    try {
      HoodieFlinkWriteClient writeClient = mock(HoodieFlinkWriteClient.class);
      HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
      when(writeConfig.getWritesFileIdEncoding()).thenReturn(fileIdEncoding);
      when(writeConfig.isRecordLevelIndexEnabled()).thenReturn(partitioned);
      when(writeClient.getConfig()).thenReturn(writeConfig);
      MemorySegmentPoolFactory poolFactory = mock(MemorySegmentPoolFactory.class);
      when(poolFactory.createMemorySegmentPool(any(), anyLong())).thenReturn(pool);
      Correspondent correspondent = mock(Correspondent.class);
      when(correspondent.requestInstantTime(anyLong(), anyLong())).thenReturn("20240101000000000");
      when(writeClient.streamWriteToMetadataPartitions(any(), any(), anySet(), anyString()))
          .thenReturn(HoodieListData.eager(Collections.emptyList()));
      function = new TestFunction(writeClient);
      function.setMemorySegmentPoolFactory(poolFactory);
      function.setCorrespondent(correspondent);
      function.open(new Configuration());
      setField(function, "writeStatuses", new ArrayList<>());

      String fileA = UUID.randomUUID().toString();
      String fileB = UUID.randomUUID().toString();
      String fileC = UUID.randomUUID().toString();
      String fileD = UUID.randomUUID().toString();
      String fileE = UUID.randomUUID().toString();
      String fileF = UUID.randomUUID().toString();
      write(function, "k1", "p1", "I", fileA);
      write(function, "k1", "p1", "I", fileB);
      write(function, "k2", "p1", "I", fileC);
      write(function, "k1", "p2", "I", fileD);
      write(function, "k2", "p1", "D", fileC);
      write(function, "多字节-键", "分区/一", "I", fileE);
      write(function, "k3", "", "I", fileF);

      function.snapshotState();

      ArgumentCaptor<HoodieData<HoodieRecord>> recordsCaptor = ArgumentCaptor.forClass(HoodieData.class);
      ArgumentCaptor<Set<String>> partitionsCaptor = ArgumentCaptor.forClass(Set.class);
      verify(writeClient).streamWriteToMetadataPartitions(any(), recordsCaptor.capture(), partitionsCaptor.capture(),
          eq("20240101000000000"));
      List<HoodieRecord> records = recordsCaptor.getValue().collectAsList();

      if (partitioned) {
        assertEquals(5, records.size());
        assertUpdate(records.get(0), "k1", "p1", fileB);
        assertDelete(records.get(1), "k2", "p1");
        assertUpdate(records.get(2), "k1", "p2", fileD);
        assertUpdate(records.get(3), "多字节-键", "分区/一", fileE);
        assertUpdate(records.get(4), "k3", "", fileF);
      } else {
        assertEquals(4, records.size());
        assertUpdate(records.get(0), "k1", "p2", fileD);
        assertDelete(records.get(1), "k2", null);
        assertUpdate(records.get(2), "多字节-键", "分区/一", fileE);
        assertUpdate(records.get(3), "k3", "", fileF);
      }
      // In global mode p1 is still reported even though its only key was overwritten by the p2 entry.
      assertEquals(new HashSet<>(Arrays.asList("p1", "p2", "分区/一", "")), partitionsCaptor.getValue());
    } finally {
      if (function == null) {
        pool.close();
      } else {
        function.close();
      }
      memoryManager.shutdown();
    }
  }

  private static void write(IndexWriteFunction function, String key, String partition, String operation, String fileId)
      throws Exception {
    HoodieFlinkInternalRow internalRow =
        new HoodieFlinkInternalRow(key, partition, operation, new GenericRowData(0));
    internalRow.setFileId(fileId);
    function.processElement(IndexRowUtils.createRecordIndexRow(internalRow), null, null);
  }

  private static void assertUpdate(HoodieRecord record, String key, String partition, String fileId) {
    assertEquals(key, record.getRecordKey());
    HoodieMetadataPayload payload = assertInstanceOf(HoodieMetadataPayload.class, record.getData());
    assertEquals(partition, payload.getDataPartition());
    assertEquals(fileId, payload.getRecordGlobalLocation().getFileId());
  }

  private static void assertDelete(HoodieRecord record, String key, String partition) {
    assertEquals(key, record.getRecordKey());
    EmptyHoodieRecordPayload payload = assertInstanceOf(EmptyHoodieRecordPayload.class, record.getData());
    if (partition == null) {
      assertEquals(EmptyHoodieRecordPayload.class, payload.getClass());
    } else {
      assertEquals(partition, ((EmptyHoodieRecordPayloadWithPartition) payload).getPartitionPath());
    }
  }

  private static void setField(IndexWriteFunction function, String name, Object value) throws Exception {
    Class<?> type = IndexWriteFunction.class;
    while (type != null) {
      try {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        field.set(function, value);
        return;
      } catch (NoSuchFieldException e) {
        type = type.getSuperclass();
      }
    }
    throw new NoSuchFieldException(name);
  }

  private interface CloseableMemorySegmentPool extends MemorySegmentPool, Closeable {
  }

  private static class TestFunction extends IndexWriteFunction {
    private TestFunction(HoodieFlinkWriteClient writeClient) {
      super(new Configuration());
      this.writeClient = writeClient;
    }
  }
}
