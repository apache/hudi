/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.common.table.read.buffer;

import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.model.DeleteRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.serialization.CustomSerializer;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.read.BaseFileUpdateCallback;
import org.apache.hudi.common.table.read.BatchSupport;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.BufferedRecords;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.read.HoodieReadStats;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.table.read.UpdateProcessor;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.OrderingValues;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieKeyException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.apache.hudi.common.table.read.buffer.PositionBasedFileGroupRecordBuffer.SKIP_DELETE_BLOCK_CONTENT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestPositionBasedFileGroupRecordBuffer {

  private static final HoodieSchema SCHEMA = HoodieSchema.createRecord("record", null, null, Arrays.asList(
      HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
      HoodieSchemaField.of("ts", HoodieSchema.create(HoodieSchemaType.LONG))));

  @TempDir
  Path tempDir;

  @Test
  void testPositionHeaderValidationAndKeyFiltering() throws Exception {
    HoodieLogBlock block = mock(HoodieLogBlock.class);
    when(block.getBaseFileInstantTimeOfPositions()).thenReturn(null, "002", "001", "001");
    when(block.getRecordPositionList()).thenReturn(Collections.emptyList(), Arrays.asList(2L, 4L));

    assertNull(PositionBasedFileGroupRecordBuffer.extractRecordPositions(block, "001"));
    assertNull(PositionBasedFileGroupRecordBuffer.extractRecordPositions(block, "001"));
    assertNull(PositionBasedFileGroupRecordBuffer.extractRecordPositions(block, "001"));
    assertEquals(Arrays.asList(2L, 4L), PositionBasedFileGroupRecordBuffer.extractRecordPositions(block, "001"));

    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = createBuffer();
    IndexedRecord a = record("alpha", 1);
    assertFalse(buffer.shouldSkip(a, true, Collections.emptySet(), SCHEMA));
    assertFalse(buffer.shouldSkip(a, true, Collections.singleton("alpha"), SCHEMA));
    assertTrue(buffer.shouldSkip(a, true, Collections.singleton("beta"), SCHEMA));
    assertFalse(buffer.shouldSkip(a, false, Collections.singleton("al"), SCHEMA));
    assertTrue(buffer.shouldSkip(a, false, Collections.singleton("be"), SCHEMA));
    assertThrows(HoodieKeyException.class, () -> buffer.shouldSkip(record("", 1), true,
        new HashSet<>(Collections.singletonList("alpha")), SCHEMA));
    assertEquals(HoodieFileGroupRecordBuffer.BufferType.POSITION_BASED_MERGE, buffer.getBufferType());
    buffer.close();
  }

  @Test
  void testBlockCardinalityGuardsAndContainsLogRecord() throws Exception {
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = createBuffer();
    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getBaseFileInstantTimeOfPositions()).thenReturn("001");
    when(dataBlock.getRecordPositionList()).thenReturn(Collections.singletonList(0L));
    when(dataBlock.containsPartialUpdates()).thenReturn(false);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getEngineRecordIterator(buffer.readerContext)).thenReturn(ClosableIterator.wrap(Collections.emptyIterator()));
    assertThrows(HoodieException.class, () -> buffer.processDataBlock(dataBlock, Option.empty()));

    HoodieDeleteBlock deleteBlock = mock(HoodieDeleteBlock.class);
    when(deleteBlock.getBaseFileInstantTimeOfPositions()).thenReturn("001");
    when(deleteBlock.getRecordPositionList()).thenReturn(Collections.singletonList(0L));
    when(deleteBlock.getRecordsToDelete(buffer.readerContext)).thenReturn(Collections.emptyList());
    assertThrows(HoodieException.class, () -> buffer.processDeleteBlock(deleteBlock));

    IndexedRecord alpha = record("alpha", 1);
    buffer.processNextDataRecord(BufferedRecords.fromEngineRecord(
        alpha, SCHEMA, buffer.readerContext.getRecordContext(), Collections.emptyList(), false), 0L);
    assertTrue(buffer.containsLogRecord("alpha"));
    assertFalse(buffer.containsLogRecord("missing"));

    buffer.readerContext.setShouldMergeUseRecordPosition(false);
    HoodieDataBlock emptyBlock = mock(HoodieDataBlock.class);
    when(emptyBlock.getEngineRecordIterator(buffer.readerContext)).thenReturn(ClosableIterator.wrap(Collections.emptyIterator()));
    when(emptyBlock.getSchema()).thenReturn(SCHEMA);
    buffer.processDataBlock(emptyBlock, Option.empty());
    assertEquals(HoodieFileGroupRecordBuffer.BufferType.KEY_BASED_MERGE, buffer.getBufferType());
    buffer.close();
  }

  /**
   * A base record looks up the record map only at a position the log scan buffered, also when the log records
   * spill to disk.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testBaseRecordsLookUpOnlyBufferedPositions(boolean spill) throws Exception {
    List<ExternalSpillableMap<Serializable, BufferedRecord<IndexedRecord>>> recordMaps = new ArrayList<>();
    HoodieReaderContext<IndexedRecord> context = readerContext(tableConfig(RecordMergeMode.COMMIT_TIME_ORDERING));
    TypedProperties props = props(false, spill);
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = new PositionBasedFileGroupRecordBuffer<IndexedRecord>(
        context, RecordMergeMode.COMMIT_TIME_ORDERING, Option.empty(), "001", props, Collections.emptyList(),
        UpdateProcessor.create(new HoodieReadStats(), context, false, Option.empty(), props)) {
      @Override
      protected ExternalSpillableMap<Serializable, BufferedRecord<IndexedRecord>> initializeRecordsMap(String spillableMapBasePath) throws IOException {
        ExternalSpillableMap<Serializable, BufferedRecord<IndexedRecord>> recordMap = spy(super.initializeRecordsMap(spillableMapBasePath));
        recordMaps.add(recordMap);
        return recordMap;
      }
    };
    // k1 and k3 updated and k4 deleted by position; k0 and k2 have no log record
    buffer.processDataBlock(dataBlock(Arrays.asList(1L, 3L), record("k1", 2), record("k3", 2)), Option.empty());
    buffer.processDeleteBlock(deleteBlock(Collections.singletonList(4L), "k4"));
    if (spill) {
      assertEquals(3, recordMaps.get(0).getDiskBasedMapNumEntries());
    }
    assertEquals(Arrays.asList("k0:1", "k1:2", "k2:1", "k3:2"), mergeWithBase(buffer, 5));
    ExternalSpillableMap<Serializable, BufferedRecord<IndexedRecord>> recordMap = recordMaps.get(0);
    for (long position : new long[] {1L, 3L, 4L}) {
      verify(recordMap).remove(position);
    }
    for (long position : new long[] {0L, 2L}) {
      verify(recordMap, never()).remove(position);
      verify(recordMap, never()).get(position);
      verify(recordMap, never()).containsKey(position);
    }
  }

  @ParameterizedTest
  @CsvSource({"COMMIT_TIME_ORDERING,false", "EVENT_TIME_ORDERING,false", "EVENT_TIME_ORDERING,true"})
  void testPartialUpdateAfterDeleteByPosition(RecordMergeMode mode, boolean fallback) throws IOException {
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = createBuffer(mode, props(false, false), false, Option.empty());
    buffer.processNextDataRecord(BufferedRecords.createDelete("k0", OrderingValues.getDefault()), 0L);
    buffer.processNextDataRecord(BufferedRecords.createDelete("k1", OrderingValues.getDefault()), 1L);
    // An intervening ordered delete cannot make the base row eligible for the partial update again.
    buffer.processNextDataRecord(BufferedRecords.createDelete("k1", 95L), 1L);
    HoodieDataBlock partial = dataBlock(fallback ? null : Arrays.asList(0L, 1L), record("k0", 110), record("k1", 110));
    when(partial.containsPartialUpdates()).thenReturn(true);
    buffer.processDataBlock(partial, Option.empty());
    assertEquals(Collections.emptyList(), mergeWithBase(buffer, record("k0", 100), record("k1", 100)));
  }

  @ParameterizedTest
  @CsvSource({"BITCASK,false", "BITCASK,true", "ROCKS_DB,false", "ROCKS_DB,true"})
  void testRepeatedReinsertsSpillOneDelete(String diskMapType, boolean byPosition) throws IOException {
    TypedProperties props = props(false, false);
    props.setProperty(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key(), diskMapType);
    // The main buffer fits one entry. The smaller delete map spills immediately.
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), "2");
    HoodieReaderContext<IndexedRecord> context = spy(readerContext(tableConfig(RecordMergeMode.EVENT_TIME_ORDERING)));
    context.setShouldMergeUseRecordPosition(byPosition);
    CustomSerializer<BufferedRecord<IndexedRecord>> serializer = spy(context.getRecordSerializer());
    doReturn(serializer).when(context).getRecordSerializer();
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = new PositionBasedFileGroupRecordBuffer<>(
        context, RecordMergeMode.EVENT_TIME_ORDERING, Option.empty(), "001", props, Collections.singletonList("ts"),
        UpdateProcessor.create(new HoodieReadStats(), context, false, Option.empty(), props));
    try {
      Serializable key = byPosition ? 0L : "k";
      for (long version : new long[] {90L, 80L, 70L}) {
        buffer.processNextDataRecord(BufferedRecords.createDelete("k", OrderingValues.getDefault()), key);
        buffer.processDataBlock(dataBlock(Collections.singletonList(0L), record("k", version)), Option.empty());
      }
      assertEquals(0, buffer.records.getDiskBasedMapNumEntries());
      BufferedRecord<IndexedRecord> replacement = buffer.records.get(key);
      assertEquals(70L, replacement.getOrderingValue());
      Option<BatchMatcher<IndexedRecord>> matcher = buffer.batchMatcher(mock(BatchSupport.class));
      assertTrue(matcher.get().followsDelete(replacement));
      verify(serializer).serialize(any());
      verify(serializer, never()).deserialize(any());
    } finally {
      buffer.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"BITCASK", "ROCKS_DB"})
  void testReinsertsAcrossSpillAndPositionFallback(String diskMapType) throws IOException {
    TypedProperties props = props(false, false);
    props.setProperty(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key(), diskMapType);
    // Keep the first log record in memory and spill the next one.
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), "2");
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = createBuffer(RecordMergeMode.EVENT_TIME_ORDERING, props, false, Option.empty());
    buffer.processNextDataRecord(BufferedRecords.createDelete("k0", OrderingValues.getDefault()), 0L);
    buffer.processDataBlock(dataBlock(Collections.singletonList(0L), record("k0", 90)), Option.empty());
    // The smaller appliedDeletes map has spilled, but the replacement is still available to the batch reader.
    Option<BatchMatcher<IndexedRecord>> matcher = buffer.batchMatcher(mock(BatchSupport.class));
    assertTrue(matcher.get().followsDelete(buffer.records.get(0L)));

    buffer.processNextDataRecord(BufferedRecords.createDelete("k1", OrderingValues.getDefault()), 1L);
    buffer.processDataBlock(dataBlock(Collections.singletonList(1L), record("k1", 90)), Option.empty());
    assertEquals(1, buffer.records.getInMemoryMapNumEntries());
    assertEquals(1, buffer.records.getDiskBasedMapNumEntries());
    buffer.processDataBlock(dataBlock(null, record("k2", 90)), Option.empty());
    assertEquals(Arrays.asList("k0:90", "k1:90", "k2:100"),
        mergeWithBase(buffer, record("k0", 100), record("k1", 100), record("k2", 100), record("k1", 101)));
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void testReinsertAfterUnconditionalDeleteByPosition(boolean fallback, boolean spill) throws IOException {
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = createBuffer(RecordMergeMode.EVENT_TIME_ORDERING, props(false, spill), false, Option.empty());
    buffer.processNextDataRecord(BufferedRecords.createDelete("k1", OrderingValues.getDefault()), 1L);
    if (!spill) {
      assertTrue(buffer.batchMatcher(mock(BatchSupport.class)).isPresent());
    }
    buffer.processDataBlock(dataBlock(Arrays.asList(0L, 1L), record("k0", 90), record("k1", 90)), Option.empty());
    if (fallback) {
      buffer.processDataBlock(dataBlock(null, record("k1", 85)), Option.empty());
    }
    Option<BatchMatcher<IndexedRecord>> matcher = buffer.batchMatcher(mock(BatchSupport.class));
    assertEquals(spill, matcher.isEmpty());
    if (!spill) {
      assertTrue(matcher.get().followsDelete(buffer.getLogRecords().get(fallback ? "k1" : 1L)));
      assertFalse(matcher.get().followsDelete(buffer.getLogRecords().get(fallback ? "k0" : 0L)));
    }
    assertEquals(Arrays.asList("k0:100", "k1:90"), mergeWithBase(buffer, record("k0", 100), record("k1", 100)));
  }

  /**
   * Under commit-time ordering the merge with deletes taken from the delete block header equals the merge with
   * deletes read from the block content, including after the deletes spill to disk; under event-time ordering the
   * property is ignored and the content is read.
   */
  @ParameterizedTest
  @CsvSource({"COMMIT_TIME_ORDERING,false", "COMMIT_TIME_ORDERING,true", "EVENT_TIME_ORDERING,false"})
  void testSkipDeleteBlockContentMergesLikeReadingIt(RecordMergeMode mergeMode, boolean spill) throws Exception {
    // k1 updated, k2 deleted then written again, k4 deleted, all by position
    List<String> expected = Arrays.asList("k0:1", "k1:2", "k2:4", "k3:1");
    for (boolean skip : new boolean[] {false, true}) {
      PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = createBuffer(mergeMode, props(skip, spill), false, Option.empty());
      buffer.processDataBlock(dataBlock(Arrays.asList(1L, 2L), record("k1", 2), record("k2", 2)), Option.empty());
      HoodieDeleteBlock deleteBlock = deleteBlock(Arrays.asList(2L, 4L), "k2", "k4");
      buffer.processDeleteBlock(deleteBlock);
      buffer.processDataBlock(dataBlock(Collections.singletonList(2L), record("k2", 4)), Option.empty());
      assertEquals(expected, mergeWithBase(buffer, 5), "skip=" + skip);
      if (skip && mergeMode == RecordMergeMode.COMMIT_TIME_ORDERING) {
        verify(deleteBlock, never()).getRecordsToDelete(any(HoodieReaderContext.class));
      } else {
        verify(deleteBlock).getRecordsToDelete(any(HoodieReaderContext.class));
      }
    }
  }

  /**
   * A delete taken by position from the header yields to a record buffered by key from a later block that has no
   * record positions.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testSkippedDeletesYieldToLaterRecordsAfterFallbackToKeys(boolean skip) throws Exception {
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer =
        createBuffer(RecordMergeMode.COMMIT_TIME_ORDERING, props(skip, false), false, Option.empty());
    buffer.processDeleteBlock(deleteBlock(Arrays.asList(0L, 1L), "k0", "k1"));
    buffer.processDataBlock(dataBlock(null, record("k1", 5), record("k2", 5), record("k3", 5)), Option.empty());
    buffer.processDeleteBlock(deleteBlock(null, "k0", "k2"));
    assertEquals(HoodieFileGroupRecordBuffer.BufferType.KEY_BASED_MERGE, buffer.getBufferType());
    assertEquals(new HashSet<>(Arrays.asList("k0", "k1", "k2", "k3")), new HashSet<>(buffer.getLogRecords().keySet()));
    assertEquals(Arrays.asList("k1:5", "k3:5"), mergeWithBase(buffer, 4));
  }

  /**
   * A key delete buffered after the fallback to key-based merging removes every base row with the key, also when
   * one of those rows has a delete taken by position from the header.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testKeyDeleteAfterFallbackRemovesEveryRowWithTheKey(boolean skip) throws Exception {
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer =
        createBuffer(RecordMergeMode.COMMIT_TIME_ORDERING, props(skip, false), false, Option.empty());
    buffer.processDeleteBlock(deleteBlock(Collections.singletonList(0L), "k0"));
    buffer.processDeleteBlock(deleteBlock(null, "k0"));
    assertEquals(Collections.singletonList("k1:1"), mergeWithBase(buffer, record("k0", 1), record("k0", 1), record("k1", 1)));
  }

  /**
   * A fallback to key-based merging reads the record keys of the deletes taken from the header, so a delete by
   * position removes every base row with the key like the delete read from the block content, and a later record at
   * a deleted position stays.
   */
  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "true,true"})
  void testFallbackReadsTheKeysOfSkippedDeletes(boolean skip, boolean spill) throws Exception {
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer =
        createBuffer(RecordMergeMode.COMMIT_TIME_ORDERING, props(skip, spill), false, Option.empty());
    buffer.processDeleteBlock(deleteBlock(Arrays.asList(0L, 3L), "k0", "k2"));
    buffer.processDataBlock(dataBlock(Collections.singletonList(3L), record("k2", 4)), Option.empty());
    buffer.processDeleteBlock(deleteBlock(Collections.singletonList(1L), "k0"));
    buffer.processDataBlock(dataBlock(null, record("k1", 5)), Option.empty());
    assertEquals(Arrays.asList("k1:5", "k2:4"),
        mergeWithBase(buffer, record("k0", 1), record("k0", 1), record("k1", 1), record("k2", 1), record("k0", 1)));
  }

  /**
   * Readers that emit deletes or report them to a callback need the keys of deleted records, so they read the
   * delete block content even when the property is set.
   */
  @Test
  void testSkipDeleteBlockContentIsIgnoredWhenDeleteKeysAreNeeded() throws Exception {
    HoodieDeleteBlock emittedDeletes = deleteBlock(Collections.singletonList(1L), "k1");
    createBuffer(RecordMergeMode.COMMIT_TIME_ORDERING, props(true, false), true, Option.empty()).processDeleteBlock(emittedDeletes);
    verify(emittedDeletes).getRecordsToDelete(any(HoodieReaderContext.class));

    BaseFileUpdateCallback<IndexedRecord> callback = mock(BaseFileUpdateCallback.class);
    PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer =
        createBuffer(RecordMergeMode.COMMIT_TIME_ORDERING, props(true, false), false, Option.of(callback));
    buffer.processDeleteBlock(deleteBlock(Collections.singletonList(1L), "k1"));
    assertEquals(Arrays.asList("k0:1", "k2:1"), mergeWithBase(buffer, 3));
    verify(callback).onDelete(eq("k1"), any(), any());
    verify(callback, never()).onDelete(isNull(), any(), any());
  }

  /**
   * The file group reader returns the log records keyed by base file row position when every block carries
   * positions for the base file, and by record key once a block does not, without opening the base file. The
   * reader property to skip delete block content reaches the buffer.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testFileGroupReaderReturnsLogRecordsWithoutOpeningBaseFile(boolean positioned) throws Exception {
    HoodieTableConfig tableConfig = tableConfig(RecordMergeMode.COMMIT_TIME_ORDERING);
    HoodieReaderContext<IndexedRecord> readerContext = spy(new HoodieAvroReaderContext(
        mock(StorageConfiguration.class), tableConfig, Option.empty(), Option.empty()));
    HoodieDeleteBlock deleteBlock = deleteBlock(Collections.singletonList(2L), "k2");
    FileGroupRecordBufferLoader<IndexedRecord> loader = (context, storage, split, orderingFields, tableState, props,
                                                         readerParameters, readStats, callback) -> {
      PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = new PositionBasedFileGroupRecordBuffer<>(
          context, context.getMergeMode(), Option.empty(), split.getBaseFileOption().get().getCommitTime(), props, orderingFields,
          UpdateProcessor.create(readStats, context, readerParameters.isEmitDeletes(), callback, props));
      try {
        buffer.processDataBlock(dataBlock(positioned ? Arrays.asList(1L, 3L) : null, record("k1", 2), record("k3", 2)), Option.empty());
        buffer.processDeleteBlock(deleteBlock);
      } catch (IOException e) {
        throw new HoodieException(e);
      }
      return Pair.of(buffer, Collections.singletonList("002"));
    };
    try (HoodieFileGroupReader<IndexedRecord> reader = fileGroupReader(readerContext, tableConfig, loader, false)) {
      Map<Serializable, BufferedRecord<IndexedRecord>> records = reader.getLogRecordsByPositionOrKey();
      assertEquals(positioned, readerContext.getShouldMergeUseRecordPosition());
      assertEquals(positioned ? new HashSet<>(Arrays.asList(1L, 2L, 3L)) : new HashSet<>(Arrays.asList("k1", "k2", "k3")),
          new HashSet<>(records.keySet()));
      assertEquals(Arrays.asList("k1:2", "k3:2"), records.values().stream().filter(record -> !record.isDelete())
          .map(record -> format(record.getRecord())).sorted().collect(Collectors.toList()));
      assertTrue(records.get(positioned ? 2L : "k2").isDelete());
      assertEquals(Collections.singletonList("002"), reader.getValidBlockInstants());
      assertThrows(IllegalStateException.class, reader::getLogRecordsByPositionOrKey);
    }
    if (positioned) {
      verify(deleteBlock, never()).getRecordsToDelete(any(HoodieReaderContext.class));
    } else {
      verify(deleteBlock).getRecordsToDelete(any(HoodieReaderContext.class));
    }
    verify(readerContext, never()).getFileRecordIterator(any(StoragePath.class), anyLong(), anyLong(), any(), any(), any());
    verify(readerContext, never()).getFileRecordIterator(any(StoragePathInfo.class), anyLong(), anyLong(), any(), any(), any());
  }

  /**
   * Readers whose buffers are not keyed by position or record key do not return log records.
   */
  @Test
  void testFileGroupReaderRejectsLogRecordsForUnsupportedBuffers() throws Exception {
    HoodieTableConfig tableConfig = tableConfig(RecordMergeMode.COMMIT_TIME_ORDERING);
    HoodieFileGroupRecordBuffer<IndexedRecord> unmerged = mock(HoodieFileGroupRecordBuffer.class);
    when(unmerged.getBufferType()).thenReturn(HoodieFileGroupRecordBuffer.BufferType.UNMERGED);
    FileGroupRecordBufferLoader<IndexedRecord> loader = (context, storage, split, orderingFields, tableState, props,
                                                         readerParameters, readStats, callback) -> Pair.of(unmerged, Collections.emptyList());
    try (HoodieFileGroupReader<IndexedRecord> reader = fileGroupReader(readerContext(tableConfig), tableConfig, loader, true)) {
      assertThrows(IllegalArgumentException.class, reader::getLogRecordsByPositionOrKey);
    }
    try (HoodieFileGroupReader<IndexedRecord> reader = fileGroupReader(readerContext(tableConfig), tableConfig, loader, false)) {
      assertThrows(IllegalStateException.class, reader::getLogRecordsByPositionOrKey);
    }
  }

  /**
   * The reusable loader keeps the log records in a map shared by its readers, so a reader built with it does not
   * return log records, and is rejected before it reads a log file.
   */
  @Test
  void testFileGroupReaderRejectsLogRecordsForReusableLoader() throws Exception {
    HoodieTableConfig tableConfig = tableConfig(RecordMergeMode.COMMIT_TIME_ORDERING);
    FileGroupRecordBufferLoader<IndexedRecord> loader = spy(FileGroupRecordBufferLoader.createReusable(readerContext(tableConfig)));
    try (HoodieFileGroupReader<IndexedRecord> reader = fileGroupReader(readerContext(tableConfig), tableConfig, loader, false)) {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reader::getLogRecordsByPositionOrKey);
      assertEquals("Log records are not returned for a reader that reuses the log records of another reader", e.getMessage());
    }
    verify(loader, never()).getRecordBuffer(any(), any(), any(), any(), any(), any(), any(), any(), any());
  }

  /**
   * A reader configured to skip merging is rejected before it reads a log file.
   */
  @Test
  void testFileGroupReaderRejectsLogRecordsWhenMergingIsSkipped() throws Exception {
    HoodieTableConfig tableConfig = tableConfig(RecordMergeMode.COMMIT_TIME_ORDERING);
    HoodieFileGroupRecordBuffer<IndexedRecord> unmerged = mock(HoodieFileGroupRecordBuffer.class);
    when(unmerged.getBufferType()).thenReturn(HoodieFileGroupRecordBuffer.BufferType.UNMERGED);
    FileGroupRecordBufferLoader<IndexedRecord> loader = mock(FileGroupRecordBufferLoader.class);
    when(loader.getRecordBuffer(any(), any(), any(), any(), any(), any(), any(), any(), any())).thenReturn(Pair.of(unmerged, Collections.emptyList()));
    TypedProperties props = props(false, false);
    props.setProperty(HoodieReaderConfig.MERGE_TYPE.key(), HoodieReaderConfig.REALTIME_SKIP_MERGE);
    try (HoodieFileGroupReader<IndexedRecord> reader = fileGroupReader(readerContext(tableConfig), tableConfig, loader, false, props)) {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reader::getLogRecordsByPositionOrKey);
      assertEquals("Log records are not returned when merging is skipped", e.getMessage());
    }
    verify(loader, never()).getRecordBuffer(any(), any(), any(), any(), any(), any(), any(), any(), any());
  }

  /**
   * The log records returned on their own carry the record keys of deletes by position, so the delete block content
   * is read even when the property is set.
   */
  @Test
  void testLogRecordsOnlyReadTheKeysOfDeletes() throws Exception {
    HoodieTableConfig tableConfig = tableConfig(RecordMergeMode.COMMIT_TIME_ORDERING);
    HoodieReaderContext<IndexedRecord> readerContext = spy(new HoodieAvroReaderContext(
        mock(StorageConfiguration.class), tableConfig, Option.empty(), Option.empty()));
    doReturn(ClosableIterator.wrap(Collections.emptyIterator()))
        .when(readerContext).getFileRecordIterator(any(StoragePath.class), anyLong(), anyLong(), any(), any(), any());
    HoodieDeleteBlock deleteBlock = deleteBlock(Collections.singletonList(2L), "k2");
    FileGroupRecordBufferLoader<IndexedRecord> loader = (context, storage, split, orderingFields, tableState, props,
                                                         readerParameters, readStats, callback) -> {
      PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer = new PositionBasedFileGroupRecordBuffer<>(
          context, context.getMergeMode(), Option.empty(), split.getBaseFileOption().get().getCommitTime(), props, orderingFields,
          UpdateProcessor.create(readStats, context, readerParameters.isEmitDeletes(), callback, props));
      try {
        buffer.processDataBlock(dataBlock(Collections.singletonList(1L), record("k1", 2)), Option.empty());
        buffer.processDeleteBlock(deleteBlock);
      } catch (IOException e) {
        throw new HoodieException(e);
      }
      return Pair.of(buffer, Collections.singletonList("002"));
    };
    List<String> keys = new ArrayList<>();
    try (HoodieFileGroupReader<IndexedRecord> reader = fileGroupReader(readerContext, tableConfig, loader, false);
         ClosableIterator<BufferedRecord<IndexedRecord>> records = reader.getLogRecordsOnly()) {
      records.forEachRemaining(record -> keys.add(record.getRecordKey() + (record.isDelete() ? ":deleted" : "")));
    }
    Collections.sort(keys);
    assertEquals(Arrays.asList("k1", "k2:deleted"), keys);
    verify(deleteBlock).getRecordsToDelete(any(HoodieReaderContext.class));
  }

  private HoodieFileGroupReader<IndexedRecord> fileGroupReader(HoodieReaderContext<IndexedRecord> readerContext, HoodieTableConfig tableConfig,
                                                               FileGroupRecordBufferLoader<IndexedRecord> loader, boolean sortOutput) {
    return fileGroupReader(readerContext, tableConfig, loader, sortOutput, props(true, false));
  }

  private HoodieFileGroupReader<IndexedRecord> fileGroupReader(HoodieReaderContext<IndexedRecord> readerContext, HoodieTableConfig tableConfig,
                                                               FileGroupRecordBufferLoader<IndexedRecord> loader, boolean sortOutput,
                                                               TypedProperties props) {
    String tablePath = tempDir.toUri().toString();
    return HoodieFileGroupReader.<IndexedRecord>builder()
        .withReaderContext(readerContext)
        .withTableState(TableState.of(new StoragePath(tablePath), tableConfig, Option.empty(), Option.empty()))
        .withStorage(mock(HoodieStorage.class))
        .withLatestCommitTime("002")
        .withDataSchema(SCHEMA)
        .withRequestedSchema(SCHEMA)
        .withProps(props)
        .withBaseFileOption(Option.of(new HoodieBaseFile(tablePath + "/f1_1-0-1_001.parquet")))
        .withLogFiles(Stream.of(new HoodieLogFile(new StoragePath(tablePath + "/.f1_001.log.1_1-0-1"))))
        .withPartitionPath("")
        .withShouldUseRecordPosition(true)
        .withSortOutput(sortOutput)
        .withRecordBufferLoader(loader)
        .build();
  }

  private PositionBasedFileGroupRecordBuffer<IndexedRecord> createBuffer() {
    HoodieTableConfig tableConfig = tableConfig(RecordMergeMode.COMMIT_TIME_ORDERING);
    HoodieReaderContext<IndexedRecord> context = readerContext(tableConfig);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    when(metaClient.getTableConfig()).thenReturn(tableConfig);
    return new PositionBasedFileGroupRecordBuffer<>(context, metaClient, RecordMergeMode.COMMIT_TIME_ORDERING,
        Option.empty(), "001", props(false, false), Collections.emptyList(), mock(UpdateProcessor.class));
  }

  private PositionBasedFileGroupRecordBuffer<IndexedRecord> createBuffer(RecordMergeMode mergeMode, TypedProperties props, boolean emitDeletes,
                                                                         Option<BaseFileUpdateCallback<IndexedRecord>> callback) {
    HoodieReaderContext<IndexedRecord> context = readerContext(tableConfig(mergeMode));
    List<String> orderingFields = mergeMode == RecordMergeMode.EVENT_TIME_ORDERING ? Collections.singletonList("ts") : Collections.emptyList();
    return new PositionBasedFileGroupRecordBuffer<>(context, mergeMode, Option.empty(), "001", props, orderingFields,
        UpdateProcessor.create(new HoodieReadStats(), context, emitDeletes, callback, props));
  }

  private static HoodieTableConfig tableConfig(RecordMergeMode mergeMode) {
    HoodieTableConfig tableConfig = new HoodieTableConfig();
    tableConfig.setValue(HoodieTableConfig.RECORDKEY_FIELDS, "id");
    tableConfig.setValue(HoodieTableConfig.RECORD_MERGE_MODE, mergeMode.name());
    if (mergeMode == RecordMergeMode.EVENT_TIME_ORDERING) {
      tableConfig.setValue(HoodieTableConfig.ORDERING_FIELDS, "ts");
    }
    tableConfig.setValue(HoodieTableConfig.BASE_FILE_FORMAT, HoodieFileFormat.PARQUET.name());
    tableConfig.setValue(HoodieTableConfig.META_FIELDS_MODE, "NONE");
    return tableConfig;
  }

  private static HoodieReaderContext<IndexedRecord> readerContext(HoodieTableConfig tableConfig) {
    HoodieReaderContext<IndexedRecord> context = new HoodieAvroReaderContext(
        mock(StorageConfiguration.class), tableConfig, Option.empty(), Option.empty());
    context.initRecordMerger(new TypedProperties());
    context.setShouldMergeUseRecordPosition(true);
    FileGroupReaderSchemaHandler<IndexedRecord> schemaHandler = mock(FileGroupReaderSchemaHandler.class);
    when(schemaHandler.getTableSchema()).thenReturn(SCHEMA);
    when(schemaHandler.getRequiredSchema()).thenReturn(SCHEMA);
    when(schemaHandler.getSchemaForUpdates()).thenReturn(SCHEMA);
    when(schemaHandler.getInternalSchema()).thenReturn(InternalSchema.getEmptyInternalSchema());
    when(schemaHandler.getSchemaEvolutionTransformer(any(), any())).thenReturn(Option.empty());
    when(schemaHandler.getDeleteContext()).thenReturn(new DeleteContext(new TypedProperties(), SCHEMA));
    context.setSchemaHandler(schemaHandler);
    return context;
  }

  private TypedProperties props(boolean skipDeleteBlockContent, boolean spill) {
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), tempDir.toString());
    if (skipDeleteBlockContent) {
      props.setProperty(SKIP_DELETE_BLOCK_CONTENT, "true");
    }
    if (spill) {
      props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), "0");
    }
    return props;
  }

  /**
   * A data block with the given base file row positions, or without positions when {@code positions} is null.
   */
  private static HoodieDataBlock dataBlock(List<Long> positions, IndexedRecord... records) throws IOException {
    HoodieDataBlock block = mock(HoodieDataBlock.class);
    when(block.getBaseFileInstantTimeOfPositions()).thenReturn(positions == null ? null : "001");
    when(block.getRecordPositionList()).thenReturn(positions == null ? Collections.emptyList() : positions);
    when(block.getSchema()).thenReturn(SCHEMA);
    when(block.getEngineRecordIterator(any(HoodieReaderContext.class)))
        .thenAnswer(invocation -> ClosableIterator.wrap(Arrays.asList(records).iterator()));
    return block;
  }

  /**
   * A delete block for the given keys at the given base file row positions, or without positions when
   * {@code positions} is null, ordered after every record the tests write.
   */
  private static HoodieDeleteBlock deleteBlock(List<Long> positions, String... keys) throws IOException {
    HoodieDeleteBlock block = mock(HoodieDeleteBlock.class);
    when(block.getBaseFileInstantTimeOfPositions()).thenReturn(positions == null ? null : "001");
    when(block.getRecordPositionList()).thenReturn(positions == null ? Collections.emptyList() : positions);
    when(block.getRecordsToDelete(any(HoodieReaderContext.class))).thenAnswer(invocation -> {
      HoodieReaderContext<IndexedRecord> context = invocation.getArgument(0);
      return Arrays.stream(keys)
          .map(key -> BufferedRecords.fromDeleteRecord(DeleteRecord.create(key, "", 3L), context.getRecordContext()))
          .collect(Collectors.toList());
    });
    return block;
  }

  /**
   * Merges the buffer with base rows {@code k0..k(n-1)} at ts 1 and returns the surviving rows as {@code key:ts},
   * sorted.
   */
  private static List<String> mergeWithBase(PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer, int baseRows) throws IOException {
    return mergeWithBase(buffer, LongStream.range(0, baseRows).mapToObj(i -> record("k" + i, 1)).toArray(IndexedRecord[]::new));
  }

  /**
   * Merges the buffer with the given base rows and returns the surviving rows as {@code key:ts}, sorted.
   */
  private static List<String> mergeWithBase(PositionBasedFileGroupRecordBuffer<IndexedRecord> buffer, IndexedRecord... base) throws IOException {
    buffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(base).iterator()));
    List<String> rows = new ArrayList<>();
    while (buffer.hasNext()) {
      rows.add(format(buffer.next().getRecord()));
    }
    buffer.close();
    Collections.sort(rows);
    return rows;
  }

  private static String format(IndexedRecord record) {
    return record.get(0) + ":" + record.get(1);
  }

  private static IndexedRecord record(String key, long ts) {
    GenericData.Record record = new GenericData.Record(SCHEMA.toAvroSchema());
    record.put("id", key);
    record.put("ts", ts);
    return record;
  }
}
