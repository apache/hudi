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

package org.apache.hudi.common.table.read.buffer;

import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler;
import org.apache.hudi.common.table.read.HoodieReadStats;
import org.apache.hudi.common.table.read.UpdateProcessor;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.storage.StorageConfiguration;

import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Covers what a sorted buffer holds in memory once its map spilled a part of its records: the sorted copy of the
 * values of the map holds every record the map read back from disk, next to the ones the map still holds in memory
 * (apache/hudi#20636).
 */
class TestSortedKeyBasedFileGroupRecordBufferMemoryUsage extends BaseTestFileGroupRecordBuffer {

  private static final long RECORD_SIZE_IN_BYTES = 200L;

  @Test
  void memoryUsageCountsTheRecordsTheMapReadBackFromDiskOnce() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    HoodieReaderContext<IndexedRecord> readerContext = new FixedRecordSizeReaderContext(
        mock(StorageConfiguration.class), tableConfig, RECORD_SIZE_IN_BYTES);
    TypedProperties props = new TypedProperties();
    // Small enough that the map holds a part of the records in memory and spills the others to disk
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), "500");
    FileGroupReaderSchemaHandler<IndexedRecord> schemaHandler = mock(FileGroupReaderSchemaHandler.class);
    when(schemaHandler.getRequiredSchema()).thenReturn(SCHEMA);
    when(schemaHandler.getSchemaForUpdates()).thenReturn(SCHEMA);
    when(schemaHandler.getInternalSchema()).thenReturn(InternalSchema.getEmptyInternalSchema());
    when(schemaHandler.getSchemaEvolutionTransformer(any(), any())).thenReturn(Option.empty());
    when(schemaHandler.getDeleteContext()).thenReturn(new DeleteContext(props, SCHEMA));
    readerContext.setSchemaHandler(schemaHandler);
    readerContext.setRecordMerger(Option.empty());
    UpdateProcessor<IndexedRecord> updateProcessor = UpdateProcessor.create(readStats, readerContext, false, Option.empty(), props);
    SortedKeyBasedFileGroupRecordBuffer<IndexedRecord> buffer = new SortedKeyBasedFileGroupRecordBuffer<>(
        readerContext, RecordMergeMode.COMMIT_TIME_ORDERING, Option.empty(), props, Collections.emptyList(), updateProcessor);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Collections.<IndexedRecord>emptyList().iterator()));

    List<IndexedRecord> records = Arrays.asList(
        createTestRecord("1", 1, 1L), createTestRecord("2", 1, 1L), createTestRecord("3", 1, 1L), createTestRecord("4", 1, 1L));
    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(records.iterator()));
    buffer.processDataBlock(dataBlock, Option.empty());

    try {
      @SuppressWarnings("unchecked")
      ExternalSpillableMap<Serializable, BufferedRecord<IndexedRecord>> map =
          (ExternalSpillableMap<Serializable, BufferedRecord<IndexedRecord>>) buffer.getLogRecords();
      int onDisk = map.getDiskBasedMapNumEntries();
      assertTrue(map.getInMemoryMapNumEntries() > 0);
      assertTrue(onDisk > 0);

      // Before the first record is taken, the buffer holds what the map holds in memory
      long mapMemory = buffer.getMemoryUsageInBytes();

      assertTrue(buffer.hasNext());

      // The sorted copy of the values of the map holds every record the map read back from disk, and the record
      // hasNext() holds is one of the records that are already counted
      long withSortedCopy = buffer.getMemoryUsageInBytes();
      assertEquals(mapMemory + onDisk * RECORD_SIZE_IN_BYTES, withSortedCopy);

      List<String> keys = new ArrayList<>();
      do {
        keys.add(buffer.next().getRecordKey());
        assertEquals(withSortedCopy, buffer.getMemoryUsageInBytes());
      } while (buffer.hasNext());

      // Every record is emitted once, in the order the sorted buffer emits them in
      assertEquals(Arrays.asList("1", "2", "3", "4"), keys);
    } finally {
      buffer.close();
    }
  }
}
