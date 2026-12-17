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

package org.apache.hudi.common.table.read;

import org.apache.hudi.common.avro.AvroRecordContext;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieOperation;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.read.buffer.BatchMatcher;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.EmptyIterator;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.hudi.common.table.read.BatchFileGroupMerger.OUTPUT_BATCH_ROWS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Merges base batches with buffered log records through {@link BatchFileGroupMerger}.
 */
class TestBatchFileGroupMerger {

  private static final Schema OUTPUT_SCHEMA = SchemaBuilder.record("row").fields().requiredString("value").endRecord();
  private static final Schema BASE_READ_SCHEMA = SchemaBuilder.record("row").fields()
      .requiredString("value").requiredString(HoodieRecord.RECORD_KEY_METADATA_FIELD).endRecord();

  /**
   * A batch is a list of rows, in the base read schema for a base batch and in the output schema otherwise.
   */
  private static final BatchSupport<IndexedRecord, List<IndexedRecord>> BATCHES = new BatchSupport<IndexedRecord, List<IndexedRecord>>() {
    @Override
    public ClosableIterator<List<IndexedRecord>> readBaseFile(HoodieBaseFile baseFile, HoodieSchema readSchema, boolean applyFilters) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int numRows(List<IndexedRecord> batch) {
      return batch.size();
    }

    @Override
    public boolean isNullAt(List<IndexedRecord> batch, int column, int row) {
      return batch.get(row).get(column) == null;
    }

    @Override
    public long getLong(List<IndexedRecord> batch, int column, int row) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Object getEngineKey(List<IndexedRecord> batch, int column, int row) {
      return batch.get(row).get(column).toString();
    }

    @Override
    public Object toEngineKey(String recordKey) {
      return recordKey;
    }

    @Override
    public IndexedRecord getRow(List<IndexedRecord> batch, int row) {
      return batch.get(row);
    }

    @Override
    public List<IndexedRecord> select(List<IndexedRecord> batch, int numOutputColumns, int numReadColumns, int[] rowIds, int numRows) {
      List<IndexedRecord> selected = new ArrayList<>(numRows);
      for (int i = 0; i < numRows; i++) {
        selected.add(batch.get(rowIds == null ? i : rowIds[i]));
      }
      return selected;
    }

    @Override
    public List<IndexedRecord> toBatch(List<IndexedRecord> rows) {
      return rows;
    }
  };

  /**
   * A log-only file slice yields its log records one output batch at a time, reading no more of them than the batch
   * it returns needs.
   */
  @Test
  void testLeftoverLogRecordsAreReadOneBatchAtATime() {
    int numRecords = 2 * OUTPUT_BATCH_ROWS + 100;
    AtomicInteger consumed = new AtomicInteger();
    BatchMatcher<IndexedRecord> matcher = new BatchMatcher<IndexedRecord>() {
      @Override
      public String columnName() {
        return HoodieRecord.RECORD_KEY_METADATA_FIELD;
      }

      @Override
      public <B> boolean untouched(BatchSupport<IndexedRecord, B> batchSupport, B batch, int column, int numRows) {
        throw new UnsupportedOperationException();
      }

      @Override
      public <B> BufferedRecord<IndexedRecord> take(BatchSupport<IndexedRecord, B> batchSupport, B batch, int column, int row) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Iterator<BufferedRecord<IndexedRecord>> leftovers() {
        return new Iterator<BufferedRecord<IndexedRecord>>() {
          @Override
          public boolean hasNext() {
            return consumed.get() < numRecords;
          }

          @Override
          public BufferedRecord<IndexedRecord> next() {
            String key = "key" + consumed.getAndIncrement();
            GenericData.Record row = new GenericData.Record(OUTPUT_SCHEMA);
            row.put("value", key);
            return new BufferedRecord<>(key, 0, row, null, null);
          }
        };
      }
    };
    HoodieSchema outputSchema = HoodieSchema.fromAvroSchema(OUTPUT_SCHEMA);
    BatchFileGroupMerger<IndexedRecord, List<IndexedRecord>> merger = new BatchFileGroupMerger<>(BATCHES, new EmptyIterator<>(),
        matcher, null, RecordMergeMode.COMMIT_TIME_ORDERING, AvroRecordContext.getFieldAccessorInstance(),
        HoodieSchema.fromAvroSchema(BASE_READ_SCHEMA), outputSchema, outputSchema, Collections.emptyList(), new HoodieReadStats());

    List<String> values = new ArrayList<>();
    List<Integer> consumedBeforeBatch = new ArrayList<>();
    while (merger.hasNext()) {
      consumedBeforeBatch.add(consumed.get());
      merger.next().forEach(row -> values.add(row.get(0).toString()));
    }
    merger.close();
    assertEquals(Arrays.asList(OUTPUT_BATCH_ROWS, 2 * OUTPUT_BATCH_ROWS, numRecords), consumedBeforeBatch);
    assertEquals(numRecords, values.size());
    for (int i = 0; i < numRecords; i++) {
      assertEquals("key" + i, values.get(i));
    }
    assertFalse(merger.hasNext());
  }

  /**
   * The read stats count what the row-based merge counts: an update per replaced base row, a delete per base row a
   * delete removes, including a second base row with the key, and an insert or a delete per log record no base row
   * took.
   */
  @Test
  void testReadStatsMatchTheRowBasedMerge() {
    // Matches by key as the key-based matcher does: a delete stays for the other base rows with its key
    Map<String, BufferedRecord<IndexedRecord>> byKey = new LinkedHashMap<>();
    byKey.put("k1", new BufferedRecord<>("k1", 0, outputRow("u1"), null, null));
    byKey.put("k2", new BufferedRecord<>("k2", 0, null, null, HoodieOperation.DELETE));
    byKey.put("k4", new BufferedRecord<>("k4", 0, outputRow("i4"), null, null));
    byKey.put("k5", new BufferedRecord<>("k5", 0, null, null, HoodieOperation.DELETE));
    BatchMatcher<IndexedRecord> matcher = new BatchMatcher<IndexedRecord>() {
      @Override
      public String columnName() {
        return HoodieRecord.RECORD_KEY_METADATA_FIELD;
      }

      @Override
      public <B> boolean untouched(BatchSupport<IndexedRecord, B> batchSupport, B batch, int column, int numRows) {
        return byKey.isEmpty();
      }

      @Override
      public <B> BufferedRecord<IndexedRecord> take(BatchSupport<IndexedRecord, B> batchSupport, B batch, int column, int row) {
        Object key = batchSupport.getEngineKey(batch, column, row);
        BufferedRecord<IndexedRecord> record = byKey.get(key);
        if (record != null && !record.isDelete()) {
          byKey.remove(key);
        }
        return record;
      }

      @Override
      public Iterator<BufferedRecord<IndexedRecord>> leftovers() {
        return byKey.values().iterator();
      }
    };
    List<IndexedRecord> baseBatch = Arrays.asList(baseRow("v1", "k1"), baseRow("v2", "k2"), baseRow("v2b", "k2"), baseRow("v3", "k3"));
    HoodieSchema outputSchema = HoodieSchema.fromAvroSchema(OUTPUT_SCHEMA);
    HoodieReadStats readStats = new HoodieReadStats();
    BatchFileGroupMerger<IndexedRecord, List<IndexedRecord>> merger = new BatchFileGroupMerger<>(BATCHES,
        ClosableIterator.wrap(Collections.singletonList(baseBatch).iterator()), matcher, null, RecordMergeMode.COMMIT_TIME_ORDERING,
        AvroRecordContext.getFieldAccessorInstance(), HoodieSchema.fromAvroSchema(BASE_READ_SCHEMA), outputSchema, outputSchema,
        Collections.emptyList(), readStats);

    List<String> values = new ArrayList<>();
    while (merger.hasNext()) {
      merger.next().forEach(row -> values.add(row.get(0).toString()));
    }
    merger.close();
    Collections.sort(values);
    assertEquals(Arrays.asList("i4", "u1", "v3"), values);
    assertEquals(1, readStats.getNumInserts());
    assertEquals(1, readStats.getNumUpdates());
    assertEquals(3, readStats.getNumDeletes());
  }

  private static IndexedRecord outputRow(String value) {
    GenericData.Record row = new GenericData.Record(OUTPUT_SCHEMA);
    row.put("value", value);
    return row;
  }

  private static IndexedRecord baseRow(String value, String key) {
    GenericData.Record row = new GenericData.Record(BASE_READ_SCHEMA);
    row.put("value", value);
    row.put(HoodieRecord.RECORD_KEY_METADATA_FIELD, key);
    return row;
  }
}
