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

package org.apache.hudi.common.table.log.block;

import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockContentLocation;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.io.ByteArraySeekableDataInputStream;
import org.apache.hudi.io.ByteBufferBackedInputStream;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Covers the memory a data block accounts for: what the block itself holds, and what an iterator over its records
 * holds once the block has handed the content over (apache/hudi#20636).
 */
public class TestHoodieDataBlockMemoryUsage {
  private static final String RECORD_KEY_FIELD = HoodieRecord.RECORD_KEY_METADATA_FIELD;
  // The positions of the records of a block, as they are encoded in the header of a block
  private static final String POSITIONS = String.join(",", Collections.nCopies(512, "1234567"));
  private static final HoodieSchema SCHEMA = HoodieSchema.parse("{\"type\": \"record\", \"name\": \"RandomRecord\", \"fields\": ["
      + "{\"name\": \"" + RECORD_KEY_FIELD + "\", \"type\": \"string\"},"
      + "{\"name\": \"value\", \"type\": \"double\"}]}");

  @Test
  void testLazilyReadBlockHoldsNoContentUntilItsRecordsAreRead() throws IOException {
    List<HoodieRecord> records = records(100);
    byte[] content = blockContent(records);
    HoodieAvroDataBlock block = lazilyReadBlock(content, header());

    // A block that is read lazily holds its header, and no content until its records are read
    assertEquals(block.getMetadataRetainedSizeInBytes(), block.getRetainedSizeInBytes());
    assertEquals(content.length, block.getRecordsIteratorSizeInBytes());

    try (ClosableIterator<HoodieRecord<Object>> iterator = block.getRecordIterator(HoodieRecord.HoodieRecordType.AVRO)) {
      // The block frees the content it inflated, which the iterator holds from here on
      assertEquals(block.getMetadataRetainedSizeInBytes(), block.getRetainedSizeInBytes());
      assertEquals(records.size(), count(iterator));
    }
  }

  @Test
  void testTheHeaderOfABlockIsAccounted() throws IOException {
    List<HoodieRecord> records = records(100);
    byte[] content = blockContent(records);
    HoodieAvroDataBlock withoutPositions = lazilyReadBlock(content, header());
    Map<HeaderMetadataType, String> headerWithPositions = header();
    headerWithPositions.put(HeaderMetadataType.RECORD_POSITIONS, POSITIONS);
    HoodieAvroDataBlock withPositions = lazilyReadBlock(content, headerWithPositions);

    // A block that is read lazily holds no content, so what it holds is its header
    assertEquals(withoutPositions.getMetadataRetainedSizeInBytes(), withoutPositions.getRetainedSizeInBytes());
    // The positions of the records of a block are encoded in its header, which a block that is not read yet holds
    assertTrue(withPositions.getRetainedSizeInBytes() >= withoutPositions.getRetainedSizeInBytes() + POSITIONS.length());
  }

  @Test
  void testBlockWithContentHoldsItsContent() throws IOException {
    List<HoodieRecord> records = records(100);
    byte[] content = blockContent(records);
    HoodieAvroDataBlock block = new HoodieAvroDataBlock(() -> null, Option.of(content), false, location(content.length),
        Option.of(SCHEMA), header(), new HashMap<>(), RECORD_KEY_FIELD);

    assertEquals(block.getMetadataRetainedSizeInBytes() + content.length, block.getRetainedSizeInBytes());
    assertEquals(content.length, block.getRecordsIteratorSizeInBytes());
  }

  @Test
  void testEagerlyReadBlockAccountsForTheRecordsItHolds() throws IOException {
    List<HoodieRecord> records = records(100);
    byte[] content = new HoodieAvroDataBlock(records, header(), RECORD_KEY_FIELD).getBytes(SCHEMA.toAvroSchema());

    HoodieAvroDataBlock block = HoodieAvroDataBlock.getBlock(content, SCHEMA, InternalSchema.getEmptyInternalSchema(),
        Option.of(location(content.length)));

    // The records of a block that was read eagerly stay in memory: they are accounted for by the content they were
    // read from, next to the header of the block
    assertEquals(block.getMetadataRetainedSizeInBytes() + content.length, block.getRetainedSizeInBytes());
    assertEquals(content.length, block.getRecordsIteratorSizeInBytes());
    try (ClosableIterator<HoodieRecord<Object>> iterator = block.getRecordIterator(HoodieRecord.HoodieRecordType.AVRO)) {
      assertEquals(records.size(), count(iterator));
    }
  }

  @Test
  void testNativeLogBlockHoldsNoContentInMemory() {
    HoodieLogFile logFile = new HoodieLogFile(new StoragePath("/tmp/file-id_1-0-1_001_1.log.parquet"), 4096L);
    HoodieNativeLogDataBlock block = new HoodieNativeLogDataBlock(mock(HoodieStorage.class), logFile,
        HoodieFileFormat.PARQUET, Option.of(SCHEMA), header(), new HashMap<>());

    // The records are streamed from the log file, whose size is not the memory of that read: the block holds its
    // header alone
    assertEquals(block.getMetadataRetainedSizeInBytes(), block.getRetainedSizeInBytes());
    assertEquals(0L, block.getRecordsIteratorSizeInBytes());
  }

  private static HoodieAvroDataBlock lazilyReadBlock(byte[] content, Map<HeaderMetadataType, String> header) {
    return new HoodieAvroDataBlock(
        () -> new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(content)),
        Option.empty(), true, location(content.length), Option.of(SCHEMA), header, new HashMap<>(), RECORD_KEY_FIELD);
  }

  private static Map<HeaderMetadataType, String> header() {
    Map<HeaderMetadataType, String> header = new HashMap<>();
    header.put(HeaderMetadataType.SCHEMA, SCHEMA.toString());
    return header;
  }

  private static HoodieLogBlockContentLocation location(long contentSize) {
    return new HoodieLogBlockContentLocation(null, null, 0, contentSize, contentSize);
  }

  private static List<HoodieRecord> records(int count) {
    List<HoodieRecord> records = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      GenericRecord record = new GenericData.Record(SCHEMA.toAvroSchema());
      record.put(RECORD_KEY_FIELD, "key_" + i);
      record.put("value", (double) i);
      records.add(new HoodieAvroIndexedRecord(new HoodieKey("key_" + i, "partition"), record));
    }
    return records;
  }

  private static byte[] blockContent(List<HoodieRecord> records) throws IOException {
    HoodieStorage storage = mock(HoodieStorage.class);
    when(storage.getConf()).thenReturn(mock(StorageConfiguration.class));
    return new HoodieAvroDataBlock(records, header(), RECORD_KEY_FIELD).getContentBytes(storage).toByteArray();
  }

  private static int count(ClosableIterator<?> iterator) {
    int count = 0;
    while (iterator.hasNext()) {
      iterator.next();
      count++;
    }
    return count;
  }
}
