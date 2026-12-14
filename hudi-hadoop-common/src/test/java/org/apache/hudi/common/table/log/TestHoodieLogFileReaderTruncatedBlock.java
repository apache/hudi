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

package org.apache.hudi.common.table.log;

import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.SerializableIndexedRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.log.HoodieLogFormat.Reader;
import org.apache.hudi.common.table.log.HoodieLogFormat.Writer;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType;
import org.apache.hudi.common.testutils.FileCreateUtilsLegacy;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.SchemaTestUtil;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StorageSchemes;
import org.apache.hudi.storage.hadoop.HoodieHadoopStorage;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.SchemaTestUtil.getSimpleSchema;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that {@link HoodieLogFileReader} treats a log file whose last block was cut short as ending in a corrupt
 * block on storage that skips the footer-based corruption check (e.g. GCS), instead of failing the read.
 */
public class TestHoodieLogFileReaderTruncatedBlock extends HoodieCommonTestHarness {

  private static final String COMMITTED_INSTANT_TIME = "100";
  // The cut-off block comes from a write that never completed, so this instant stays inflight.
  private static final String FAILED_INSTANT_TIME = "101";
  private static final int RECORDS_PER_BLOCK = 100;
  // Bytes after the content of a data block: empty footer (entry count) and the trailing block length.
  private static final int DATA_BLOCK_TRAILER_BYTES = Integer.BYTES + Long.BYTES;

  /**
   * Where a killed writer cut the last block of the log file.
   */
  private enum TruncationPoint {
    AFTER_MAGIC,
    INSIDE_HEADER,
    INSIDE_CONTENT,
    INSIDE_FOOTER
  }

  private HoodieStorage localStorage;
  private HoodieStorage writeTransactionalStorage;
  private HoodieSchema schema;
  private StoragePath partitionPath;

  @BeforeEach
  public void setUp() throws IOException {
    initPath();
    initMetaClient(false, HoodieTableType.MERGE_ON_READ);
    FileSystem fs = FileSystem.getLocal(new Configuration());
    localStorage = new HoodieHadoopStorage(fs);
    writeTransactionalStorage = new HoodieHadoopStorage(fs) {
      @Override
      public String getScheme() {
        return StorageSchemes.GCS.getScheme();
      }
    };
    schema = HoodieSchemaUtils.addMetadataFields(getSimpleSchema());
    partitionPath = new StoragePath(basePath, "partition");
    localStorage.createDirectory(partitionPath);
  }

  @ParameterizedTest
  @EnumSource(TruncationPoint.class)
  public void testTruncatedLastBlockIsReadAsCorruptBlock(TruncationPoint truncationPoint) throws Exception {
    SchemaTestUtil testUtil = new SchemaTestUtil();
    List<IndexedRecord> committedRecords = testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK);
    Writer writer = newWriter();
    writer.appendBlock(dataBlock(committedRecords, COMMITTED_INSTANT_TIME));
    long truncatedBlockStart = writer.getCurrentSize();
    writer.appendBlock(dataBlock(testUtil.generateHoodieTestRecords(RECORDS_PER_BLOCK, RECORDS_PER_BLOCK), FAILED_INSTANT_TIME));
    writer.close();
    StoragePath logFilePath = writer.getLogFile().getPath();
    long fileLength = localStorage.getPathInfo(logFilePath).getLength();
    truncate(logFilePath, truncatedLength(truncationPoint, truncatedBlockStart, fileLength));

    try (Reader reader = new HoodieLogFileReader(writeTransactionalStorage, new HoodieLogFile(logFilePath), schema, HoodieLogFileReader.DEFAULT_BUFFER_SIZE)) {
      assertTrue(reader.hasNext(), "The committed block should be readable");
      HoodieLogBlock committedBlock = reader.next();
      assertEquals(HoodieLogBlockType.AVRO_DATA_BLOCK, committedBlock.getBlockType());
      assertEquals(toSerializable(committedRecords), readRecords((HoodieDataBlock) committedBlock));
      assertTrue(reader.hasNext(), "The truncated block should be returned next");
      assertEquals(HoodieLogBlockType.CORRUPT_BLOCK, reader.next().getBlockType());
      assertFalse(reader.hasNext(), "Nothing should follow the truncated block");
    }

    FileCreateUtilsLegacy.createDeltaCommit(basePath, COMMITTED_INSTANT_TIME, localStorage);
    FileCreateUtilsLegacy.createInflightDeltaCommit(basePath, FAILED_INSTANT_TIME, localStorage);
    assertEquals(sort(toSerializable(committedRecords)), sort(scan(logFilePath)),
        "The scanner should skip the truncated block and return only the committed records");
  }

  @Test
  public void testWellFormedFileHasNoCorruptBlock() throws Exception {
    SchemaTestUtil testUtil = new SchemaTestUtil();
    List<IndexedRecord> firstRecords = testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK);
    List<IndexedRecord> secondRecords = testUtil.generateHoodieTestRecords(RECORDS_PER_BLOCK, RECORDS_PER_BLOCK);
    Writer writer = newWriter();
    writer.appendBlock(dataBlock(firstRecords, COMMITTED_INSTANT_TIME));
    writer.appendBlock(dataBlock(secondRecords, COMMITTED_INSTANT_TIME));
    writer.close();

    try (Reader reader = new HoodieLogFileReader(writeTransactionalStorage, writer.getLogFile(), schema, HoodieLogFileReader.DEFAULT_BUFFER_SIZE)) {
      assertTrue(reader.hasNext());
      assertEquals(toSerializable(firstRecords), readRecords((HoodieDataBlock) reader.next()));
      assertTrue(reader.hasNext());
      assertEquals(toSerializable(secondRecords), readRecords((HoodieDataBlock) reader.next()));
      assertFalse(reader.hasNext());
    }
  }

  /**
   * A short read can surface as an EOF inside a complete block. The block fits in the file, so the reader must fail
   * the read instead of returning a corrupt block that the scanner would skip.
   */
  @Test
  public void testEofInsideCompleteBlockFailsRead() throws Exception {
    SchemaTestUtil testUtil = new SchemaTestUtil();
    Writer writer = newWriter();
    writer.appendBlock(dataBlock(testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK), COMMITTED_INSTANT_TIME));
    writer.appendBlock(dataBlock(testUtil.generateHoodieTestRecords(RECORDS_PER_BLOCK, RECORDS_PER_BLOCK), COMMITTED_INSTANT_TIME));
    writer.close();
    StoragePath logFilePath = writer.getLogFile().getPath();
    long fileLength = localStorage.getPathInfo(logFilePath).getLength();
    // The stream ends inside the content of the second block, but storage reports the full length.
    long shortReadLength = truncatedLength(TruncationPoint.INSIDE_CONTENT, 0, fileLength);
    HoodieStorage shortReadStorage = new HoodieHadoopStorage(FileSystem.getLocal(new Configuration())) {
      @Override
      public String getScheme() {
        return StorageSchemes.GCS.getScheme();
      }

      @Override
      public SeekableDataInputStream openSeekable(StoragePath path, int bufferSize, boolean wrapStream) throws IOException {
        return new ShortReadStream(super.openSeekable(path, bufferSize, wrapStream), shortReadLength);
      }
    };

    try (Reader reader = new HoodieLogFileReader(shortReadStorage, new HoodieLogFile(logFilePath), schema, HoodieLogFileReader.DEFAULT_BUFFER_SIZE)) {
      assertTrue(reader.hasNext());
      assertEquals(HoodieLogBlockType.AVRO_DATA_BLOCK, reader.next().getBlockType());
      assertTrue(reader.hasNext());
      HoodieIOException exception = assertThrows(HoodieIOException.class, reader::next,
          "An EOF inside a block that fits in the file must fail the read");
      assertTrue(exception.getCause() instanceof EOFException, "Expected the EOF to propagate, got " + exception.getCause());
    }
  }

  private static long truncatedLength(TruncationPoint truncationPoint, long blockStart, long fileLength) {
    // MAGIC, total block size, format version and block type precede the header.
    long headerStart = blockStart + HoodieLogFormat.MAGIC.length + Long.BYTES + Integer.BYTES + Integer.BYTES;
    switch (truncationPoint) {
      case AFTER_MAGIC:
        return blockStart + HoodieLogFormat.MAGIC.length;
      case INSIDE_HEADER:
        // Past the header entry count, part-way into the first entry's ordinal.
        return headerStart + Integer.BYTES + 2;
      case INSIDE_CONTENT:
        return fileLength - DATA_BLOCK_TRAILER_BYTES - 64;
      case INSIDE_FOOTER:
        return fileLength - DATA_BLOCK_TRAILER_BYTES + 2;
      default:
        throw new UnsupportedOperationException("Unknown truncation point " + truncationPoint);
    }
  }

  private Writer newWriter() throws IOException {
    return HoodieLogFormatWriter.builder().withParentPath(partitionPath)
        .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
        .withLogFileId("test-fileid1").withInstantTime(COMMITTED_INSTANT_TIME).withStorage(localStorage).build();
  }

  private HoodieDataBlock dataBlock(List<IndexedRecord> records, String instantTime) {
    Map<HeaderMetadataType, String> header = new HashMap<>();
    header.put(HeaderMetadataType.INSTANT_TIME, instantTime);
    header.put(HeaderMetadataType.SCHEMA, schema.toString());
    return getDataBlock(HoodieLogBlockType.AVRO_DATA_BLOCK, records, header);
  }

  private void truncate(StoragePath path, long length) throws IOException {
    byte[] prefix = new byte[(int) length];
    try (DataInputStream in = new DataInputStream(localStorage.open(path))) {
      in.readFully(prefix);
    }
    try (OutputStream out = localStorage.create(path, true)) {
      out.write(prefix);
    }
  }

  private List<IndexedRecord> scan(StoragePath logFilePath) throws IOException {
    List<IndexedRecord> scanned = new ArrayList<>();
    try (HoodieMergedLogRecordScanner scanner = HoodieMergedLogRecordScanner.newBuilder()
        .withStorage(writeTransactionalStorage)
        .withBasePath(basePath)
        .withLogFilePaths(Collections.singletonList(logFilePath.toString()))
        .withReaderSchema(schema)
        .withLatestInstantTime(COMMITTED_INSTANT_TIME)
        .withMaxMemorySizeInBytes(1024000L)
        .withReverseReader(false)
        .withBufferSize(HoodieLogFileReader.DEFAULT_BUFFER_SIZE)
        .withSpillableMapBasePath(tempDir.resolve("spillable").toString())
        .withDiskMapType(ExternalSpillableMap.DiskMapType.BITCASK)
        .withBitCaskDiskMapCompressionEnabled(false)
        .build()) {
      for (HoodieRecord record : scanner) {
        Object data = record.toIndexedRecord(schema, CollectionUtils.emptyProps()).get().getData();
        scanned.add(data instanceof SerializableIndexedRecord ? ((SerializableIndexedRecord) data).getData() : (IndexedRecord) data);
      }
    }
    return scanned;
  }

  private static List<IndexedRecord> readRecords(HoodieDataBlock dataBlock) {
    List<IndexedRecord> records = new ArrayList<>();
    try (ClosableIterator<HoodieRecord<IndexedRecord>> iterator = dataBlock.getRecordIterator(HoodieRecord.HoodieRecordType.AVRO)) {
      iterator.forEachRemaining(record -> records.add(record.getData()));
    }
    return records;
  }

  private static List<IndexedRecord> toSerializable(List<IndexedRecord> records) {
    return records.stream().map(record -> SerializableIndexedRecord.createInstance(record)).collect(Collectors.toList());
  }

  private static List<IndexedRecord> sort(List<IndexedRecord> records) {
    List<IndexedRecord> copy = new ArrayList<>(records);
    copy.sort(Comparator.comparing(r -> ((GenericRecord) r).get(HoodieRecord.RECORD_KEY_METADATA_FIELD).toString()));
    return copy;
  }

  /**
   * Seekable stream that reports end of stream at {@code endOfStream}, before the real end of the file.
   */
  private static class ShortReadStream extends SeekableDataInputStream {
    private final SeekableDataInputStream delegate;

    ShortReadStream(SeekableDataInputStream delegate, long endOfStream) {
      super(new InputStream() {
        @Override
        public int read() throws IOException {
          return delegate.getPos() >= endOfStream ? -1 : delegate.read();
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
          long remaining = endOfStream - delegate.getPos();
          return remaining <= 0 ? -1 : delegate.read(bytes, offset, (int) Math.min(length, remaining));
        }

        @Override
        public void close() throws IOException {
          delegate.close();
        }
      });
      this.delegate = delegate;
    }

    @Override
    public long getPos() throws IOException {
      return delegate.getPos();
    }

    @Override
    public void seek(long pos) throws IOException {
      delegate.seek(pos);
    }
  }
}
