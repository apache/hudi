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

import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.log.block.HoodieAvroDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockContentLocation;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler;
import org.apache.hudi.common.table.read.HoodieReadStats;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.storage.StorageConfiguration;

import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Covers what a skip-merge buffer holds in memory: nothing is merged into its records map, so its memory is the log
 * blocks it queues, the content of the block it is reading, and what the iterator over the records of that block
 * retains (apache/hudi#20636).
 */
class TestUnmergedFileGroupRecordBuffer extends BaseTestFileGroupRecordBuffer {

  private static final long RECORD_SIZE_IN_BYTES = 200L;
  // The positions of the records of a block, as they are encoded in the header of a block
  private static final String POSITIONS = String.join(",", Collections.nCopies(512, "1234567"));

  @Test
  void memoryUsageIncludesWhatTheRecordIteratorRetains() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    TypedProperties props = new TypedProperties();
    HoodieReaderContext<IndexedRecord> readerContext = createReaderContext(props);
    UnmergedFileGroupRecordBuffer<IndexedRecord> buffer = new UnmergedFileGroupRecordBuffer<>(
        readerContext, RecordMergeMode.COMMIT_TIME_ORDERING, Option.empty(), props, readStats);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Collections.<IndexedRecord>emptyList().iterator()));

    // A block whose records are streamed from storage hands no content to the iterator, so the memory of the read is
    // what that iterator reports
    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getLogBlockHeader()).thenReturn(Collections.singletonMap(HeaderMetadataType.INSTANT_TIME, "001"));
    when(dataBlock.getEngineRecordIterator(readerContext)).thenReturn(retainingIterator(createTestRecord("1", 1, 1L), 4096L));
    buffer.processDataBlock(dataBlock, Option.empty());

    try {
      assertTrue(buffer.hasNext());
      // The record hasNext() took out of the buffer is handed over by next(), so what is left is the iterator
      buffer.next();
      assertEquals(4096L, buffer.getMemoryUsageInBytes());
    } finally {
      buffer.close();
    }
  }

  @Test
  void memoryUsageIncludesTheRecordHasNextAlreadyTookOutOfTheBuffer() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    TypedProperties props = new TypedProperties();
    HoodieReaderContext<IndexedRecord> readerContext = createReaderContext(props);
    UnmergedFileGroupRecordBuffer<IndexedRecord> buffer = new UnmergedFileGroupRecordBuffer<>(
        readerContext, RecordMergeMode.COMMIT_TIME_ORDERING, Option.empty(), props, readStats);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Collections.<IndexedRecord>emptyList().iterator()));

    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getLogBlockHeader()).thenReturn(Collections.singletonMap(HeaderMetadataType.INSTANT_TIME, "001"));
    when(dataBlock.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Collections.<IndexedRecord>singletonList(createTestRecord("1", 1, 1L)).iterator()));
    buffer.processDataBlock(dataBlock, Option.empty());

    try {
      // Nothing is merged into the records map, which stays empty, and no block was read yet
      assertEquals(0L, buffer.getMemoryUsageInBytes());

      assertTrue(buffer.hasNext());

      // The record is no longer counted with the map, which never held it, but it is held until next() hands it over
      assertEquals(RECORD_SIZE_IN_BYTES, buffer.getMemoryUsageInBytes());

      buffer.next();

      assertEquals(0L, buffer.getMemoryUsageInBytes());
    } finally {
      buffer.close();
    }
  }

  @Test
  void memoryUsageIsNotReportedBelowZeroWhenTheSizeEstimateIsNegative() throws IOException {
    // The size estimators walk the object graph of a record with JOL, which returns a negative number for some of
    // them; a negative number is never memory, so it is not reported
    HoodieReadStats readStats = new HoodieReadStats();
    TypedProperties props = new TypedProperties();
    HoodieReaderContext<IndexedRecord> readerContext = createReaderContext(props, -500L);
    UnmergedFileGroupRecordBuffer<IndexedRecord> buffer = new UnmergedFileGroupRecordBuffer<>(
        readerContext, RecordMergeMode.COMMIT_TIME_ORDERING, Option.empty(), props, readStats);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Collections.<IndexedRecord>emptyList().iterator()));

    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getLogBlockHeader()).thenReturn(Collections.singletonMap(HeaderMetadataType.INSTANT_TIME, "001"));
    when(dataBlock.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Collections.<IndexedRecord>singletonList(createTestRecord("1", 1, 1L)).iterator()));
    buffer.processDataBlock(dataBlock, Option.empty());

    try {
      assertTrue(buffer.hasNext());
      assertEquals(0L, buffer.getMemoryUsageInBytes());
    } finally {
      buffer.close();
    }
  }

  @Test
  void memoryUsageDoesNotCountTheRecordOfTheBlockItIsReadingTwice() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    TypedProperties props = new TypedProperties();
    HoodieReaderContext<IndexedRecord> readerContext = createReaderContext(props);
    UnmergedFileGroupRecordBuffer<IndexedRecord> buffer = new UnmergedFileGroupRecordBuffer<>(
        readerContext, RecordMergeMode.COMMIT_TIME_ORDERING, Option.empty(), props, readStats);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Collections.<IndexedRecord>emptyList().iterator()));

    // A block that hands the content its records were read from to the iterator over them
    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getLogBlockHeader()).thenReturn(Collections.singletonMap(HeaderMetadataType.INSTANT_TIME, "001"));
    when(dataBlock.getRecordsIteratorSizeInBytes()).thenReturn(4096L);
    when(dataBlock.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Collections.<IndexedRecord>singletonList(createTestRecord("1", 1, 1L)).iterator()));
    buffer.processDataBlock(dataBlock, Option.empty());

    try {
      assertTrue(buffer.hasNext());

      // The record the buffer holds is one of the records of that content, which is counted once
      assertEquals(4096L, buffer.getMemoryUsageInBytes());
    } finally {
      buffer.close();
    }
  }

  @Test
  void memoryUsageIncludesTheHeaderOfABlockThatIsNotReadYet() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    TypedProperties props = new TypedProperties();
    HoodieReaderContext<IndexedRecord> readerContext = createReaderContext(props);
    UnmergedFileGroupRecordBuffer<IndexedRecord> buffer = new UnmergedFileGroupRecordBuffer<>(
        readerContext, RecordMergeMode.COMMIT_TIME_ORDERING, Option.empty(), props, readStats);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Collections.<IndexedRecord>emptyList().iterator()));

    // A block that is read lazily holds no content until its records are read, but it holds its header, which
    // encodes the positions of its records
    Map<HeaderMetadataType, String> header = new HashMap<>();
    header.put(HeaderMetadataType.INSTANT_TIME, "001");
    header.put(HeaderMetadataType.SCHEMA, SCHEMA.toString());
    header.put(HeaderMetadataType.RECORD_POSITIONS, POSITIONS);
    HoodieDataBlock dataBlock = new HoodieAvroDataBlock(() -> null, Option.empty(), true,
        new HoodieLogBlockContentLocation(null, null, 0, 0, 0), Option.of(SCHEMA), header, new HashMap<>(),
        HoodieRecord.RECORD_KEY_METADATA_FIELD);
    buffer.processDataBlock(dataBlock, Option.empty());

    try {
      // No record was read yet, so the memory of this read is what the queued block holds: its header
      assertEquals(dataBlock.getRetainedSizeInBytes(), buffer.getMemoryUsageInBytes());
      assertTrue(buffer.getMemoryUsageInBytes() >= POSITIONS.length());
    } finally {
      buffer.close();
    }
  }

  private static HoodieReaderContext<IndexedRecord> createReaderContext(TypedProperties props) {
    return createReaderContext(props, RECORD_SIZE_IN_BYTES);
  }

  private static HoodieReaderContext<IndexedRecord> createReaderContext(TypedProperties props, long recordSizeInBytes) {
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    HoodieReaderContext<IndexedRecord> readerContext = new FixedRecordSizeReaderContext(
        mock(StorageConfiguration.class), tableConfig, recordSizeInBytes);
    FileGroupReaderSchemaHandler<IndexedRecord> schemaHandler = mock(FileGroupReaderSchemaHandler.class);
    when(schemaHandler.getRequiredSchema()).thenReturn(SCHEMA);
    when(schemaHandler.getSchemaForUpdates()).thenReturn(SCHEMA);
    when(schemaHandler.getInternalSchema()).thenReturn(InternalSchema.getEmptyInternalSchema());
    when(schemaHandler.getSchemaEvolutionTransformer(any(), any())).thenReturn(Option.empty());
    when(schemaHandler.getDeleteContext()).thenReturn(new DeleteContext(props, SCHEMA));
    readerContext.setSchemaHandler(schemaHandler);
    readerContext.setRecordMerger(Option.empty());
    return readerContext;
  }

  private static ClosableIterator<IndexedRecord> retainingIterator(IndexedRecord record, long retainedSize) {
    return new ClosableIterator<IndexedRecord>() {
      private boolean consumed;

      @Override
      public boolean hasNext() {
        return !consumed;
      }

      @Override
      public IndexedRecord next() {
        consumed = true;
        return record;
      }

      @Override
      public void close() {
        // no-op
      }

      @Override
      public long getRetainedSizeInBytes() {
        return retainedSize;
      }
    };
  }
}
