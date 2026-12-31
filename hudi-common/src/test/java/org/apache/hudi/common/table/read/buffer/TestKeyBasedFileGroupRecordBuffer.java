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
import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.model.DeleteRecord;
import org.apache.hudi.common.model.HoodieAvroRecordMerger;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordMerger;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.read.BaseFileUpdateCallback;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler;
import org.apache.hudi.common.table.read.HoodieReadStats;
import org.apache.hudi.common.table.read.UpdateProcessor;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.storage.StorageConfiguration;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.apache.hudi.common.model.DefaultHoodieRecordPayload.DELETE_KEY;
import static org.apache.hudi.common.model.DefaultHoodieRecordPayload.DELETE_MARKER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class TestKeyBasedFileGroupRecordBuffer extends BaseTestFileGroupRecordBuffer {
  private final IndexedRecord testRecord1 = createTestRecord("1", 1, 1L);
  private final IndexedRecord testRecord1UpdateWithSameTime = createTestRecord("1", 2, 1L);
  private final IndexedRecord testRecord2 = createTestRecord("2", 1, 1L);
  private final IndexedRecord testRecord2Update = createTestRecord("2", 1, 2L);
  private final IndexedRecord testRecord2EarlierUpdate = createTestRecord("2", 1, 0L);
  private final IndexedRecord testRecord2Delete = createTestRecord("2", 2, 3L);
  private final IndexedRecord testRecord3 = createTestRecord("3", 1, 1L);
  private final IndexedRecord testRecord3Update = createTestRecord("3", 1, 2L);
  private final IndexedRecord testRecord3DeleteByFieldValue = createTestRecord("3", 3, 1L);
  private final IndexedRecord testRecord4 = createTestRecord("4", 2, 1L);
  private final IndexedRecord testRecord4Update = createTestRecord("4", 1, 2L);

  /**
   * Asserts that {@code processNextDataRecord} and {@code isPartialMergingEnabled} keep their
   * {@code final} modifier, so a subclass cannot substitute its own implementation of either.
   *
   * <p>That is the entire guarantee, and it is deliberately narrow. It does <em>not</em> mean all buffer
   * mutations go through {@code processNextDataRecord}: {@code records} and {@code enablePartialMerging}
   * are {@code protected}, and {@code PositionBasedFileGroupRecordBuffer} legitimately writes to
   * {@code records} directly when it re-keys entries in its key-based fallback and when it overwrites
   * delete markers under commit-time ordering, as well as overriding block processing. Those paths must
   * not merge, so routing them through this method would be wrong.
   *
   * <p>The modifier itself is compiler-enforced; this test exists only to catch it being dropped.
   */
  @Test
  void sealedMethodsCannotBeOverridden() throws NoSuchMethodException {
    assertMethodIsFinal(KeyBasedFileGroupRecordBuffer.class
        .getDeclaredMethod("processNextDataRecord", BufferedRecord.class, Serializable.class));
    assertMethodIsFinal(KeyBasedFileGroupRecordBuffer.class.getDeclaredMethod("isPartialMergingEnabled"));
  }

  private static void assertMethodIsFinal(Method method) {
    assertTrue(Modifier.isFinal(method.getModifiers()),
        () -> String.format("%s#%s must remain final so subclasses cannot override it",
            method.getDeclaringClass().getSimpleName(), method.getName()));
  }

  @Test
  void readWithEventTimeOrdering() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, null,
        RecordMergeMode.EVENT_TIME_ORDERING, Collections.singletonList("ts"), Option.of(Pair.of("counter", "3")));

    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(testRecord1, testRecord2, testRecord3).iterator()));

    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord1UpdateWithSameTime, testRecord2Update, testRecord2EarlierUpdate,
        testRecord3Update, testRecord3DeleteByFieldValue).iterator()));

    fileGroupRecordBuffer.processDataBlock(dataBlock, Option.empty());

    List<IndexedRecord> actualRecords = getActualRecords(fileGroupRecordBuffer);
    // delete for record3 is ignored due to event time ordering
    assertEquals(Arrays.asList(testRecord1UpdateWithSameTime, testRecord2Update, testRecord3Update), actualRecords);
    assertEquals(0, readStats.getNumInserts());
    assertEquals(0, readStats.getNumDeletes());
    assertEquals(3, readStats.getNumUpdates());
  }

  @Test
  void readWithEventTimeOrderingAndDeleteBlock() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, null,
        RecordMergeMode.EVENT_TIME_ORDERING, Collections.singletonList("ts"), Option.of(Pair.of("counter", "3")));

    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(testRecord1, testRecord2, testRecord3).iterator()));

    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord1UpdateWithSameTime, testRecord2Update, testRecord3).iterator()));

    HoodieDataBlock dataBlock2 = mock(HoodieDataBlock.class);
    when(dataBlock2.getSchema()).thenReturn(SCHEMA);
    when(dataBlock2.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord2EarlierUpdate, testRecord3Update).iterator()));

    HoodieDeleteBlock deleteBlock = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock, DeleteRecord.create("3", ""), DeleteRecord.create("2", "", -1L), DeleteRecord.create("1", "", 2L));
    // process data block, then delete block, then another data block
    fileGroupRecordBuffer.processDataBlock(dataBlock, Option.empty());
    fileGroupRecordBuffer.processDeleteBlock(deleteBlock);
    fileGroupRecordBuffer.processDataBlock(dataBlock2, Option.empty());

    List<IndexedRecord> actualRecords = getActualRecords(fileGroupRecordBuffer);
    assertEquals(Arrays.asList(testRecord2Update, testRecord3Update), actualRecords);
    assertEquals(0, readStats.getNumInserts());
    assertEquals(1, readStats.getNumDeletes());
    assertEquals(2, readStats.getNumUpdates());
  }

  /**
   * A delete with no ordering value, as the delete operation and SQL DELETE write it, removes the
   * base record whatever its ordering value. A record written after that delete in a later log block
   * must therefore replace the deleted base record even when its ordering value is lower.
   */
  @Test
  void readWithEventTimeOrderingAndUpsertAfterCommitTimeDelete() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, null,
        RecordMergeMode.EVENT_TIME_ORDERING, Collections.singletonList("ts"), Option.of(Pair.of("counter", "3")));

    // base records carry ts 1
    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(testRecord1, testRecord2, testRecord3).iterator()));

    // record 2 is deleted without an ordering value
    HoodieDeleteBlock deleteBlock = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock, DeleteRecord.create("2", ""));
    // then written again with ts 0, lower than the deleted base record
    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(Collections.singletonList(testRecord2EarlierUpdate).iterator()));

    fileGroupRecordBuffer.processDeleteBlock(deleteBlock);
    fileGroupRecordBuffer.processDataBlock(dataBlock, Option.empty());

    List<IndexedRecord> actualRecords = getActualRecords(fileGroupRecordBuffer);
    assertEquals(Arrays.asList(testRecord1, testRecord2EarlierUpdate, testRecord3), actualRecords);
  }

  /**
   * A delete that comes after a delete with no ordering value removes every base record with the key,
   * even when its own ordering value is lower than theirs.
   */
  @ParameterizedTest
  // With 1 byte of memory the applied deletes spill to disk
  @ValueSource(longs = {1073741824L, 1L})
  void deleteAfterCommitTimeDeleteAppliesToEveryBaseRecordWithTheKey(long maxMemoryForMerge) throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    // Sets the schema handler on the reader context
    buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, null,
        RecordMergeMode.EVENT_TIME_ORDERING, Collections.singletonList("ts"), Option.empty()).close();
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), String.valueOf(maxMemoryForMerge));
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, null,
        RecordMergeMode.EVENT_TIME_ORDERING, Collections.singletonList("ts"), props, Option.empty());

    // two base records share key 2, both with ts 1
    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(
        Arrays.asList(testRecord2, testRecord1, createTestRecord("2", 4, 1L)).iterator()));

    HoodieDeleteBlock deleteBlock1 = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock1, DeleteRecord.create("2", ""));
    HoodieDeleteBlock deleteBlock2 = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock2, DeleteRecord.create("2", "", 0L));
    fileGroupRecordBuffer.processDeleteBlock(deleteBlock1);
    fileGroupRecordBuffer.processDeleteBlock(deleteBlock2);

    assertEquals(Collections.singletonList(testRecord1), getActualRecords(fileGroupRecordBuffer));
    fileGroupRecordBuffer.close();
  }

  @ParameterizedTest
  @CsvSource({
      "9, false, false",
      "9, true, false",
      "10, false, true",
      "10, true, false",
      "11, false, true",
      "11, true, true"
  })
  void readWithDateOrderingAndSerializedDeleteBlock(int deleteEpochDay, boolean deleteFirst, boolean expectDeleted) throws IOException {
    HoodieSchema dateSchema = HoodieSchema.createRecord("date_record", "namespace", null,
        Arrays.asList(
            HoodieSchemaField.of("record_key", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("ts", HoodieSchema.create(HoodieSchemaType.DATE))));
    GenericRecord record = new GenericData.Record(dateSchema.toAvroSchema());
    record.put("record_key", "1");
    record.put("ts", 10);

    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "ts");
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    when(tableConfig.getOrderingFields()).thenReturn(Collections.singletonList("ts"));
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(
        mock(StorageConfiguration.class), tableConfig, Option.empty(), Option.empty(), props);
    FileGroupReaderSchemaHandler<IndexedRecord> schemaHandler = mock(FileGroupReaderSchemaHandler.class);
    when(schemaHandler.getTableSchema()).thenReturn(dateSchema);
    when(schemaHandler.getRequiredSchema()).thenReturn(dateSchema);
    when(schemaHandler.getSchemaForUpdates()).thenReturn(dateSchema);
    when(schemaHandler.getInternalSchema()).thenReturn(InternalSchema.getEmptyInternalSchema());
    when(schemaHandler.getSchemaEvolutionTransformer(any(), any())).thenReturn(Option.empty());
    when(schemaHandler.getDeleteContext()).thenReturn(new DeleteContext(props, dateSchema));
    readerContext.setSchemaHandler(schemaHandler);

    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(dateSchema);
    when(dataBlock.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Collections.<IndexedRecord>singletonList(record).iterator()));
    // Inline delete blocks retain the physical integer even though Avro DATE ordering is a LocalDate.
    HoodieDeleteBlock writtenDeleteBlock = new HoodieDeleteBlock(
        Collections.singletonList(Pair.of(DeleteRecord.create("1", "", deleteEpochDay), -1L)), Collections.emptyMap());
    HoodieDeleteBlock deleteBlock = new HoodieDeleteBlock(Option.of(writtenDeleteBlock.getContentBytes(null).toByteArray()),
        null, false, Option.empty(), Collections.emptyMap(), Collections.emptyMap());
    assertEquals(Integer.valueOf(deleteEpochDay), deleteBlock.getRecordsToDelete()[0].getOrderingValue());

    KeyBasedFileGroupRecordBuffer<IndexedRecord> buffer = buildKeyBasedFileGroupRecordBuffer(
        readerContext, tableConfig, new HoodieReadStats(), null, RecordMergeMode.EVENT_TIME_ORDERING,
        Collections.singletonList("ts"), props, Option.empty());
    try {
      buffer.setBaseFileIterator(ClosableIterator.wrap(Collections.<IndexedRecord>emptyList().iterator()));
      if (deleteFirst) {
        buffer.processDeleteBlock(deleteBlock);
        buffer.processDataBlock(dataBlock, Option.empty());
      } else {
        buffer.processDataBlock(dataBlock, Option.empty());
        buffer.processDeleteBlock(deleteBlock);
      }
      // An older delete loses and a newer delete wins in either order; equal event times keep the last arrival.
      assertEquals(expectDeleted ? Collections.emptyList() : Collections.singletonList(record), getActualRecords(buffer));
    } finally {
      buffer.close();
    }
  }

  @Test
  void readWithCommitTimeOrdering() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, null,
        RecordMergeMode.COMMIT_TIME_ORDERING, Collections.emptyList(), Option.of(Pair.of("counter", "3")));

    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(testRecord1, testRecord2, testRecord3).iterator()));

    HoodieDataBlock dataBlock1 = mock(HoodieDataBlock.class);
    when(dataBlock1.getSchema()).thenReturn(SCHEMA);
    when(dataBlock1.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord1UpdateWithSameTime, testRecord2Update, testRecord2EarlierUpdate).iterator()));

    HoodieDataBlock dataBlock2 = mock(HoodieDataBlock.class);
    when(dataBlock2.getSchema()).thenReturn(SCHEMA);
    when(dataBlock2.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord2EarlierUpdate, testRecord3Update, testRecord3DeleteByFieldValue).iterator()));

    fileGroupRecordBuffer.processDataBlock(dataBlock1, Option.empty());
    fileGroupRecordBuffer.processDataBlock(dataBlock2, Option.empty());

    List<IndexedRecord> actualRecords = getActualRecords(fileGroupRecordBuffer);
    assertEquals(Arrays.asList(testRecord1UpdateWithSameTime, testRecord2EarlierUpdate), actualRecords);
    assertEquals(0, readStats.getNumInserts());
    assertEquals(1, readStats.getNumDeletes());
    assertEquals(2, readStats.getNumUpdates());
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void deleteWithoutOrderingValueResetsOnlyTheBaseRecord(boolean sorted, boolean spill) throws IOException {
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    HoodieReaderContext<IndexedRecord> context = new HoodieAvroReaderContext(mock(StorageConfiguration.class), tableConfig, Option.empty(), Option.empty());
    TypedProperties props = new TypedProperties();
    if (spill) {
      props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), "0");
    }
    context.setRecordMerger(Option.empty());
    setSchemaHandler(context, props);
    HoodieReadStats stats = new HoodieReadStats();
    UpdateProcessor<IndexedRecord> processor = UpdateProcessor.create(stats, context, false, Option.empty(), props);
    List<String> orderingFields = Collections.singletonList("ts");
    KeyBasedFileGroupRecordBuffer<IndexedRecord> buffer = sorted
        ? new SortedKeyBasedFileGroupRecordBuffer<>(context, RecordMergeMode.EVENT_TIME_ORDERING, Option.empty(), props, orderingFields, processor)
        : new KeyBasedFileGroupRecordBuffer<>(context, RecordMergeMode.EVENT_TIME_ORDERING, Option.empty(), props, orderingFields, processor);
    try {
      IndexedRecord first = createTestRecord("1", 1, 100L);
      IndexedRecord fourth = createTestRecord("4", 1, 100L);
      IndexedRecord survivingDuplicate = createTestRecord("0", 2, 110L);
      buffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(createTestRecord("0", 1, 70L), survivingDuplicate,
          first, createTestRecord("2", 1, 100L), createTestRecord("2", 2, 101L),
          createTestRecord("3", 1, 100L), createTestRecord("3", 2, 101L), fourth).iterator()));
      // The ordered delete of key 0 only removes its older duplicate. Keys 2 and 3 have unconditional deletes.
      HoodieDeleteBlock deletes = mock(HoodieDeleteBlock.class);
      mockDeleteRecords(deletes, DeleteRecord.create("0", "", 80L), DeleteRecord.create("1", "", 80L), DeleteRecord.create("2", ""), DeleteRecord.create("3", ""));
      buffer.processDeleteBlock(deletes);
      HoodieDeleteBlock orderedDelete = mock(HoodieDeleteBlock.class);
      mockDeleteRecords(orderedDelete, DeleteRecord.create("3", "", 95L));
      buffer.processDeleteBlock(orderedDelete);

      // The highest version after the delete wins for key 2. For key 3 the later ordered delete beats the upsert.
      IndexedRecord winner = createTestRecord("2", 3, 95L);
      HoodieDataBlock updates = mock(HoodieDataBlock.class);
      when(updates.getSchema()).thenReturn(SCHEMA);
      when(updates.getEngineRecordIterator(context)).thenReturn(ClosableIterator.wrap(Arrays.asList(
          createTestRecord("1", 2, 90L), createTestRecord("2", 2, 90L), winner, createTestRecord("2", 4, 85L),
          createTestRecord("3", 3, 90L), createTestRecord("4", 2, 90L)).iterator()));
      buffer.processDataBlock(updates, Option.empty());

      assertEquals(Arrays.asList(survivingDuplicate, first, winner, fourth), getActualRecords(buffer));
      assertEquals(1, stats.getNumUpdates());
      assertEquals(4, stats.getNumDeletes());
      assertEquals(0, stats.getNumInserts());
    } finally {
      buffer.close();
    }
  }

  @ParameterizedTest
  @CsvSource({
      "COMMIT_TIME_ORDERING, 1073741824",
      "EVENT_TIME_ORDERING, 1073741824",
      // The applied deletes spill to disk
      "COMMIT_TIME_ORDERING, 1",
      "EVENT_TIME_ORDERING, 1"
  })
  void deleteAppliesToEveryBaseRecordWithTheKey(RecordMergeMode mergeMode, long maxMemoryForMerge) throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    List<String> orderingFields = mergeMode == RecordMergeMode.EVENT_TIME_ORDERING ? Collections.singletonList("ts") : Collections.emptyList();
    TypedProperties props = new TypedProperties();
    props.setProperty(DELETE_KEY, "counter");
    props.setProperty(DELETE_MARKER, "3");
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), String.valueOf(maxMemoryForMerge));
    setSchemaHandler(readerContext, props);
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, null,
        mergeMode, orderingFields, props, Option.empty());

    // Three base records share key 2, one of them ordered after the delete, and two share key 3
    IndexedRecord testRecord2Later = createTestRecord("2", 5, 5L);
    IndexedRecord testRecord2Copy = createTestRecord("2", 4, 1L);
    IndexedRecord testRecord3Copy = createTestRecord("3", 4, 1L);
    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(
        Arrays.asList(testRecord2, testRecord1, testRecord3, testRecord2Later, testRecord2Copy, testRecord3Copy).iterator()));

    HoodieDeleteBlock deleteBlock = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock, DeleteRecord.create("2", "", 3L));
    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getEngineRecordIterator(readerContext)).thenReturn(ClosableIterator.wrap(Collections.singletonList(testRecord3Update).iterator()));
    fileGroupRecordBuffer.processDeleteBlock(deleteBlock);
    fileGroupRecordBuffer.processDataBlock(dataBlock, Option.empty());

    // Under event-time ordering the base record ordered after the delete is kept, and the delete still applies to
    // the next copy. An update of a duplicate key still replaces only the first base record with the key
    boolean eventTime = mergeMode == RecordMergeMode.EVENT_TIME_ORDERING;
    List<IndexedRecord> actualRecords = getActualRecords(fileGroupRecordBuffer);
    assertEquals(eventTime
        ? Arrays.asList(testRecord1, testRecord3Update, testRecord2Later, testRecord3Copy)
        : Arrays.asList(testRecord1, testRecord3Update, testRecord3Copy), actualRecords);
    assertEquals(0, readStats.getNumInserts());
    assertEquals(eventTime ? 2 : 3, readStats.getNumDeletes());
    assertEquals(1, readStats.getNumUpdates());
    fileGroupRecordBuffer.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void removedDuplicateIsNotEmittedOrReported(boolean emitDeletes) throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(mock(StorageConfiguration.class), tableConfig, Option.empty(), Option.empty());
    List<String> orderingFields = Collections.singletonList("ts");
    readerContext.setRecordMerger(Option.empty());
    setSchemaHandler(readerContext, new TypedProperties());
    BaseFileUpdateCallback<IndexedRecord> callback = mock(BaseFileUpdateCallback.class);
    UpdateProcessor<IndexedRecord> updateProcessor = new UpdateProcessor.CallbackProcessor<>(
        callback, new UpdateProcessor.StandardUpdateProcessor<>(readStats, readerContext, emitDeletes));
    KeyBasedFileGroupRecordBuffer<IndexedRecord> buffer = new KeyBasedFileGroupRecordBuffer<>(
        readerContext, RecordMergeMode.EVENT_TIME_ORDERING, Option.empty(), new TypedProperties(), orderingFields, updateProcessor);

    // The delete loses to the first base record of key 2 and removes the second one
    IndexedRecord laterCopy = createTestRecord("2", 1, 10L);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(laterCopy, testRecord2).iterator()));
    HoodieDeleteBlock deleteBlock = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock, DeleteRecord.create("2", "", 5L));
    buffer.processDeleteBlock(deleteBlock);

    // Key 2 stays, so neither a delete row nor a delete callback is given for it, and the callback only counts the
    // removed base record
    assertEquals(Collections.singletonList(laterCopy), getActualRecords(buffer));
    assertEquals(1, readStats.getNumDeletes());
    verify(callback).onDeletedDuplicate();
    verifyNoMoreInteractions(callback);
    buffer.close();
  }

  @Test
  void deleteWithRowAppliesToDuplicateBaseRecordsWithItsRow() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(mock(StorageConfiguration.class), tableConfig, Option.empty(), Option.empty());
    KeyBasedFileGroupRecordBuffer<IndexedRecord> buffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, new RowOrderedMerger(),
        RecordMergeMode.CUSTOM, Collections.emptyList(), Option.of(Pair.of("counter", "3")));

    // The delete (counter 3) carries its ordering value in its row; it removes the base records of key 2 ordered before it
    IndexedRecord newerCopy = createTestRecord("2", 1, 9L);
    buffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(testRecord2, newerCopy, createTestRecord("2", 1, 4L)).iterator()));
    HoodieDataBlock dataBlock = mock(HoodieDataBlock.class);
    when(dataBlock.getSchema()).thenReturn(SCHEMA);
    when(dataBlock.getEngineRecordIterator(readerContext)).thenReturn(
        ClosableIterator.wrap(Collections.<IndexedRecord>singletonList(createTestRecord("2", 3, 5L)).iterator()));
    buffer.processDataBlock(dataBlock, Option.empty());

    assertEquals(Collections.singletonList(newerCopy), getActualRecords(buffer));
    assertEquals(2, readStats.getNumDeletes());
    buffer.close();
  }

  /**
   * Keeps the older record when the ts field in its row is higher than the one in the row of the newer record.
   */
  private static class RowOrderedMerger implements HoodieRecordMerger {
    private final String strategy = UUID.randomUUID().toString();

    @Override
    public <T> BufferedRecord<T> merge(BufferedRecord<T> older, BufferedRecord<T> newer, RecordContext<T> recordContext, TypedProperties props) {
      long olderTs = (long) recordContext.convertToAvroRecord(older.getRecord(), recordContext.getSchemaFromBufferRecord(older)).get("ts");
      long newerTs = (long) recordContext.convertToAvroRecord(newer.getRecord(), recordContext.getSchemaFromBufferRecord(newer)).get("ts");
      return olderTs > newerTs ? older : newer;
    }

    @Override
    public HoodieRecord.HoodieRecordType getRecordType() {
      return HoodieRecord.HoodieRecordType.AVRO;
    }

    @Override
    public String getMergingStrategy() {
      return strategy;
    }
  }

  @Test
  void readWithCustomPayload() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getPayloadClass()).thenReturn(CustomPayload.class.getName());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    when(tableConfig.getRecordMergeMode()).thenReturn(RecordMergeMode.CUSTOM);
    when(tableConfig.getPartialUpdateMode()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, new HoodieAvroRecordMerger(),
        RecordMergeMode.CUSTOM, Collections.emptyList(), Option.empty());

    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(testRecord1, testRecord2, testRecord3, testRecord4).iterator()));

    HoodieDataBlock dataBlock1 = mock(HoodieDataBlock.class);
    when(dataBlock1.getSchema()).thenReturn(SCHEMA);
    when(dataBlock1.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord2Update, testRecord1UpdateWithSameTime).iterator()));

    HoodieDataBlock dataBlock2 = mock(HoodieDataBlock.class);
    when(dataBlock2.getSchema()).thenReturn(SCHEMA);
    when(dataBlock2.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord1UpdateWithSameTime, testRecord2Delete, testRecord4Update).iterator()));

    HoodieDeleteBlock deleteBlock = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock, DeleteRecord.create("3", ""));
    fileGroupRecordBuffer.processDataBlock(dataBlock1, Option.empty());
    fileGroupRecordBuffer.processDataBlock(dataBlock2, Option.empty());
    fileGroupRecordBuffer.processDeleteBlock(deleteBlock);

    List<IndexedRecord> actualRecords = getActualRecords(fileGroupRecordBuffer);
    assertEquals(Collections.singletonList(testRecord1), actualRecords);

    assertEquals(0, readStats.getNumInserts());
    assertEquals(3, readStats.getNumDeletes());
    assertEquals(0, readStats.getNumUpdates());
  }

  @Test
  void readWithCustomMerger() throws IOException {
    HoodieReadStats readStats = new HoodieReadStats();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.getPayloadClassIfPresent()).thenReturn(Option.empty());
    when(tableConfig.getPayloadClass()).thenReturn(CustomPayload.class.getName());
    when(tableConfig.getRecordKeyFields()).thenReturn(Option.of(new String[] {"record_key"}));
    when(tableConfig.getPartitionFields()).thenReturn(Option.empty());
    StorageConfiguration<?> storageConfiguration = mock(StorageConfiguration.class);
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(storageConfiguration, tableConfig, Option.empty(), Option.empty());
    KeyBasedFileGroupRecordBuffer<IndexedRecord> fileGroupRecordBuffer = buildKeyBasedFileGroupRecordBuffer(readerContext, tableConfig, readStats, new CustomMerger(),
        RecordMergeMode.CUSTOM, Collections.emptyList(), Option.empty());

    fileGroupRecordBuffer.setBaseFileIterator(ClosableIterator.wrap(Arrays.asList(testRecord1, testRecord2, testRecord3, testRecord4).iterator()));

    HoodieDataBlock dataBlock1 = mock(HoodieDataBlock.class);
    when(dataBlock1.getSchema()).thenReturn(SCHEMA);
    when(dataBlock1.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord2Update, testRecord1UpdateWithSameTime, testRecord1UpdateWithSameTime).iterator()));

    HoodieDataBlock dataBlock2 = mock(HoodieDataBlock.class);
    when(dataBlock2.getSchema()).thenReturn(SCHEMA);
    when(dataBlock2.getEngineRecordIterator(readerContext))
        .thenReturn(ClosableIterator.wrap(Arrays.asList(testRecord2Delete, testRecord4Update).iterator()));

    HoodieDeleteBlock deleteBlock = mock(HoodieDeleteBlock.class);
    mockDeleteRecords(deleteBlock, DeleteRecord.create("3", ""));
    fileGroupRecordBuffer.processDataBlock(dataBlock1, Option.empty());
    fileGroupRecordBuffer.processDataBlock(dataBlock2, Option.empty());
    fileGroupRecordBuffer.processDeleteBlock(deleteBlock);

    List<IndexedRecord> actualRecords = getActualRecords(fileGroupRecordBuffer);
    assertEquals(Collections.singletonList(testRecord1), actualRecords);

    assertEquals(0, readStats.getNumInserts());
    assertEquals(3, readStats.getNumDeletes());
    assertEquals(0, readStats.getNumUpdates());
  }
}
