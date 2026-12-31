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

import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieAvroRecordMerger;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.SerializableIndexedRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.HoodieLogFormat.Reader;
import org.apache.hudi.common.table.log.HoodieLogFormat.Writer;
import org.apache.hudi.common.table.log.block.HoodieCommandBlock;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.testutils.FileCreateUtils;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.testutils.SchemaTestUtil;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.storage.StorageSchemes;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.storage.hadoop.HoodieHadoopStorage;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.SchemaTestUtil.getSimpleSchema;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that {@link HoodieLogFileReader} treats a log file whose last block was cut short as ending in a corrupt
 * block on storage that skips the footer-based corruption check (GCS), instead of failing the read, and that both
 * log scanners (the legacy scanner and the file group reader used by 1.x reads and compaction) then skip that block
 * on table versions 6, 9 and 10. The optimized (V2) block scan no longer exists on this line.
 */
public class TestHoodieLogFileReaderTruncatedBlock extends HoodieCommonTestHarness {

  private static final String COMMITTED_INSTANT_TIME = "100";
  // The cut-off block comes from a write that never completed, so this instant is never completed.
  private static final String FAILED_INSTANT_TIME = "101";
  private static final String ROLLBACK_INSTANT_TIME = "102";
  private static final String PARTITION = "partition";
  private static final String FILE_ID = "test-fileid1";
  private static final int RECORDS_PER_BLOCK = 100;
  private static final long MAX_MEMORY_FOR_SCAN = 1024000L;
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

  /**
   * How the log files are scanned. The file group reader is the path 1.x reads and compaction take.
   */
  private enum ScanPath {
    LEGACY_SCANNER,
    FILE_GROUP_READER
  }

  private HoodieStorage localStorage;
  private Configuration gcsLikeConf;
  private HoodieStorage gcsLikeStorage;
  private HoodieSchema schema;
  private StoragePath partitionPath;

  @BeforeEach
  public void setUp() throws IOException {
    initPath();
    localStorage = new HoodieHadoopStorage(FileSystem.getLocal(new Configuration()));
    gcsLikeConf = new Configuration();
    gcsLikeConf.set("fs.file.impl", GcsLikeLocalFileSystem.class.getName());
    gcsLikeConf.setBoolean("fs.file.impl.disable.cache", true);
    gcsLikeStorage = newGcsLikeStorage();
    schema = HoodieSchemaUtils.addMetadataFields(getSimpleSchema());
    partitionPath = new StoragePath(basePath, PARTITION);
    localStorage.createDirectory(partitionPath);
  }

  private static Stream<Arguments> scanCases() {
    List<Arguments> cases = new ArrayList<>();
    for (HoodieTableVersion tableVersion : Arrays.asList(HoodieTableVersion.SIX, HoodieTableVersion.NINE, HoodieTableVersion.TEN)) {
      for (ScanPath scanPath : ScanPath.values()) {
        for (TruncationPoint truncationPoint : TruncationPoint.values()) {
          cases.add(Arguments.of(tableVersion, scanPath, truncationPoint));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest
  @EnumSource(TruncationPoint.class)
  public void testTruncatedLastBlockIsReadAsCorruptBlock(TruncationPoint truncationPoint) throws Exception {
    initMetaClient(false, HoodieTableType.MERGE_ON_READ);
    SchemaTestUtil testUtil = new SchemaTestUtil();
    List<IndexedRecord> committedRecords = testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK);
    StoragePath logFilePath = writeLogFileWithTruncatedLastBlock(testUtil, committedRecords, truncationPoint);

    try (Reader reader = new HoodieLogFileReader(gcsLikeStorage, new HoodieLogFile(logFilePath), schema, HoodieLogFileReader.DEFAULT_BUFFER_SIZE)) {
      assertTrue(reader.hasNext(), "The committed block should be readable");
      HoodieLogBlock committedBlock = reader.next();
      assertEquals(HoodieLogBlockType.AVRO_DATA_BLOCK, committedBlock.getBlockType());
      assertEquals(toSerializable(committedRecords), readRecords((HoodieDataBlock) committedBlock));
      assertTrue(reader.hasNext(), "The truncated block should be returned next");
      assertEquals(HoodieLogBlockType.CORRUPT_BLOCK, reader.next().getBlockType());
      assertFalse(reader.hasNext(), "Nothing should follow the truncated block");
    }
  }

  /**
   * Both scanners must return exactly the committed records and count one corrupt block, on table version 6
   * (uncommitted blocks filtered by the timeline) and on 9 and 10 (no such filter). The latest instant is the failed
   * one, so from version 8 on the corrupt-block path is the only thing keeping the failed write's records out.
   */
  @ParameterizedTest
  @MethodSource("scanCases")
  public void testScanSkipsTruncatedBlock(HoodieTableVersion tableVersion, ScanPath scanPath,
                                          TruncationPoint truncationPoint) throws Exception {
    metaClient = HoodieTestUtils.init(basePath, HoodieTableType.MERGE_ON_READ, tableVersion);
    assertEquals(tableVersion, metaClient.getTableConfig().getTableVersion());
    SchemaTestUtil testUtil = new SchemaTestUtil();
    List<IndexedRecord> committedRecords = testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK);
    StoragePath logFilePath = writeLogFileWithTruncatedLastBlock(testUtil, committedRecords, truncationPoint);
    createCompletedDeltaCommit(COMMITTED_INSTANT_TIME);
    FileCreateUtils.createInflightDeltaCommit(metaClient, FAILED_INSTANT_TIME, localStorage);

    ScanResult result = scan(scanPath, Collections.singletonList(logFilePath), FAILED_INSTANT_TIME);

    assertEquals(sortedStrings(committedRecords), result.records,
        "The scan should skip the truncated block and return only the committed records");
    assertEquals(1, result.corruptBlocks, "The truncated block should be counted as one corrupt block");
  }

  /**
   * A version 6 table on GCS after a writer is killed: it leaves a truncated block of the failed instant,
   * and the rollback of that instant writes its command block to the next log file, since GCS cannot append.
   */
  @ParameterizedTest
  @EnumSource(ScanPath.class)
  public void testRollbackAfterTruncatedBlockOnTableVersionSix(ScanPath scanPath) throws Exception {
    initMetaClient(true, HoodieTableType.MERGE_ON_READ);
    SchemaTestUtil testUtil = new SchemaTestUtil();
    List<IndexedRecord> committedRecords = testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK);
    StoragePath dataLogFilePath = writeLogFileWithTruncatedLastBlock(testUtil, committedRecords, TruncationPoint.INSIDE_CONTENT);
    StoragePath rollbackLogFilePath = writeRollbackBlockInNextLogFile(dataLogFilePath);
    createCompletedDeltaCommit(COMMITTED_INSTANT_TIME);

    ScanResult result = scan(scanPath, Arrays.asList(dataLogFilePath, rollbackLogFilePath), ROLLBACK_INSTANT_TIME);

    assertEquals(sortedStrings(committedRecords), result.records,
        "The scan should return only the committed records after the rollback");
    assertEquals(1, result.corruptBlocks, "The truncated block should be counted as one corrupt block");
  }

  @Test
  public void testWellFormedFileHasNoCorruptBlock() throws Exception {
    initMetaClient(false, HoodieTableType.MERGE_ON_READ);
    SchemaTestUtil testUtil = new SchemaTestUtil();
    List<IndexedRecord> firstRecords = testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK);
    List<IndexedRecord> secondRecords = testUtil.generateHoodieTestRecords(RECORDS_PER_BLOCK, RECORDS_PER_BLOCK);
    Writer writer = newWriter();
    writer.appendBlock(dataBlock(firstRecords, COMMITTED_INSTANT_TIME));
    writer.appendBlock(dataBlock(secondRecords, COMMITTED_INSTANT_TIME));
    writer.close();

    try (Reader reader = new HoodieLogFileReader(gcsLikeStorage, writer.getLogFile(), schema, HoodieLogFileReader.DEFAULT_BUFFER_SIZE)) {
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
    initMetaClient(false, HoodieTableType.MERGE_ON_READ);
    StoragePath logFilePath = writeTwoCommittedBlocks();
    long fileLength = localStorage.getPathInfo(logFilePath).getLength();
    // The stream ends inside the content of the second block, but storage reports the full length.
    long shortReadLength = truncatedLength(TruncationPoint.INSIDE_CONTENT, 0, fileLength);
    HoodieStorage shortReadStorage = new HoodieHadoopStorage(FileSystem.get(URI.create("file:///"), gcsLikeConf)) {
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
      assertTrue(isCausedByEof(exception), "Expected the EOF to propagate, got " + exception.getCause());
    }
  }

  /**
   * If the file length cannot be read on the EOF path (the file was deleted or replaced), the read fails with the
   * original EOF and keeps the lookup failure as a suppressed exception.
   */
  @Test
  public void testEofIsKeptWhenFileLengthLookupFails() throws Exception {
    initMetaClient(false, HoodieTableType.MERGE_ON_READ);
    SchemaTestUtil testUtil = new SchemaTestUtil();
    StoragePath logFilePath = writeLogFileWithTruncatedLastBlock(
        testUtil, testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK), TruncationPoint.INSIDE_FOOTER);
    boolean[] failPathInfo = {false};
    HoodieStorage storage = new HoodieHadoopStorage(FileSystem.get(URI.create("file:///"), gcsLikeConf)) {
      @Override
      public StoragePathInfo getPathInfo(StoragePath path) throws IOException {
        if (failPathInfo[0]) {
          throw new FileNotFoundException("Simulated: " + path + " was deleted after it was opened");
        }
        return super.getPathInfo(path);
      }
    };

    try (Reader reader = new HoodieLogFileReader(storage, new HoodieLogFile(logFilePath), schema, HoodieLogFileReader.DEFAULT_BUFFER_SIZE)) {
      assertTrue(reader.hasNext());
      assertEquals(HoodieLogBlockType.AVRO_DATA_BLOCK, reader.next().getBlockType());
      assertTrue(reader.hasNext());
      failPathInfo[0] = true;
      HoodieIOException exception = assertThrows(HoodieIOException.class, reader::next);
      assertTrue(isCausedByEof(exception), "Expected the EOF to stay the primary error, got " + exception.getCause());
      assertTrue(Arrays.stream(exception.getCause().getSuppressed()).anyMatch(FileNotFoundException.class::isInstance),
          "Expected the failed length lookup to be attached as suppressed");
    }
  }

  /**
   * Writes a completed delta commit in the timeline layout of the table's version (v1 before version 8, v2 from 8).
   */
  private void createCompletedDeltaCommit(String instantTime) throws IOException {
    boolean preTableVersion8 = metaClient.getTableConfig().getTableVersion().lesserThan(HoodieTableVersion.EIGHT);
    FileCreateUtils.createDeltaCommit(metaClient, instantTime, localStorage, preTableVersion8);
  }

  private HoodieStorage newGcsLikeStorage() throws IOException {
    return new HoodieHadoopStorage(FileSystem.get(URI.create("file:///"), gcsLikeConf));
  }

  private StoragePath writeLogFileWithTruncatedLastBlock(SchemaTestUtil testUtil, List<IndexedRecord> committedRecords,
                                                         TruncationPoint truncationPoint) throws Exception {
    Writer writer = newWriter();
    writer.appendBlock(dataBlock(committedRecords, COMMITTED_INSTANT_TIME));
    long truncatedBlockStart = writer.getCurrentSize();
    writer.appendBlock(dataBlock(testUtil.generateHoodieTestRecords(RECORDS_PER_BLOCK, RECORDS_PER_BLOCK), FAILED_INSTANT_TIME));
    writer.close();
    StoragePath logFilePath = writer.getLogFile().getPath();
    long fileLength = localStorage.getPathInfo(logFilePath).getLength();
    truncate(logFilePath, truncatedLength(truncationPoint, truncatedBlockStart, fileLength));
    return logFilePath;
  }

  private StoragePath writeTwoCommittedBlocks() throws Exception {
    SchemaTestUtil testUtil = new SchemaTestUtil();
    Writer writer = newWriter();
    writer.appendBlock(dataBlock(testUtil.generateHoodieTestRecords(0, RECORDS_PER_BLOCK), COMMITTED_INSTANT_TIME));
    writer.appendBlock(dataBlock(testUtil.generateHoodieTestRecords(RECORDS_PER_BLOCK, RECORDS_PER_BLOCK), COMMITTED_INSTANT_TIME));
    writer.close();
    return writer.getLogFile().getPath();
  }

  private StoragePath writeRollbackBlockInNextLogFile(StoragePath dataLogFilePath) throws Exception {
    HoodieLogFile dataLogFile = new HoodieLogFile(dataLogFilePath);
    Writer writer = HoodieLogFormatWriter.builder().withParentPath(partitionPath)
        .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
        .withLogFileId(FILE_ID).withInstantTime(COMMITTED_INSTANT_TIME)
        .withLogVersion(dataLogFile.getLogVersion() + 1).withLogWriteToken(dataLogFile.getLogWriteToken())
        .withStorage(localStorage).build();
    Map<HeaderMetadataType, String> header = new HashMap<>();
    header.put(HeaderMetadataType.INSTANT_TIME, ROLLBACK_INSTANT_TIME);
    header.put(HeaderMetadataType.TARGET_INSTANT_TIME, FAILED_INSTANT_TIME);
    header.put(HeaderMetadataType.COMMAND_BLOCK_TYPE,
        String.valueOf(HoodieCommandBlock.HoodieCommandBlockTypeEnum.ROLLBACK_BLOCK.ordinal()));
    writer.appendBlock(new HoodieCommandBlock(header));
    writer.close();
    StoragePath rollbackLogFilePath = writer.getLogFile().getPath();
    assertNotEquals(dataLogFilePath, rollbackLogFilePath, "The rollback block should be in a new log file");
    return rollbackLogFilePath;
  }

  private ScanResult scan(ScanPath scanPath, List<StoragePath> logFilePaths, String latestInstantTime) throws IOException {
    metaClient = HoodieTableMetaClient.reload(metaClient);
    return scanPath == ScanPath.FILE_GROUP_READER
        ? readFileGroup(logFilePaths, latestInstantTime)
        : scanWithLegacyScanner(logFilePaths, latestInstantTime);
  }

  private ScanResult scanWithLegacyScanner(List<StoragePath> logFilePaths, String latestInstantTime) throws IOException {
    List<IndexedRecord> scanned = new ArrayList<>();
    try (HoodieMergedLogRecordScanner scanner = HoodieMergedLogRecordScanner.newBuilder()
        .withStorage(gcsLikeStorage)
        .withBasePath(basePath)
        .withLogFilePaths(logFilePaths.stream().map(StoragePath::toString).collect(Collectors.toList()))
        .withReaderSchema(schema)
        .withLatestInstantTime(latestInstantTime)
        .withMaxMemorySizeInBytes(MAX_MEMORY_FOR_SCAN)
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
      return new ScanResult(sortedStrings(scanned), scanner.getTotalCorruptBlocks());
    }
  }

  private ScanResult readFileGroup(List<StoragePath> logFilePaths, String latestInstantTime) throws IOException {
    HoodieAvroReaderContext readerContext = new HoodieAvroReaderContext(
        new HadoopStorageConfiguration(gcsLikeConf), metaClient.getTableConfig(), Option.empty(), Option.empty());
    readerContext.setRecordMerger(Option.of(new HoodieAvroRecordMerger()));
    List<HoodieLogFile> logFiles = new ArrayList<>();
    for (StoragePath logFilePath : logFilePaths) {
      logFiles.add(new HoodieLogFile(localStorage.getPathInfo(logFilePath)));
    }
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), String.valueOf(MAX_MEMORY_FOR_SCAN));
    props.setProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), tempDir.resolve("spillable").toString());
    props.setProperty(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key(), ExternalSpillableMap.DiskMapType.BITCASK.name());
    props.setProperty(HoodieCommonConfig.DISK_MAP_BITCASK_COMPRESSION_ENABLED.key(), "false");
    List<IndexedRecord> read = new ArrayList<>();
    try (HoodieFileGroupReader<IndexedRecord> fileGroupReader = HoodieFileGroupReader.<IndexedRecord>builder()
        .withReaderContext(readerContext)
        .withHoodieTableMetaClient(metaClient)
        .withLatestCommitTime(latestInstantTime)
        .withBaseFileOption(Option.empty())
        .withLogFiles(logFiles.stream())
        .withPartitionPath(PARTITION)
        .withDataSchema(schema)
        .withRequestedSchema(schema)
        .withProps(props)
        .build()) {
      try (ClosableIterator<IndexedRecord> iterator = fileGroupReader.getClosableIterator()) {
        iterator.forEachRemaining(read::add);
      }
      return new ScanResult(sortedStrings(read), fileGroupReader.getReadStats().getTotalCorruptLogBlock());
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
        .withLogFileId(FILE_ID).withInstantTime(COMMITTED_INSTANT_TIME).withStorage(localStorage).build();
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

  private static List<String> sortedStrings(List<IndexedRecord> records) {
    return records.stream()
        .sorted(Comparator.comparing(record -> ((GenericRecord) record).get(HoodieRecord.RECORD_KEY_METADATA_FIELD).toString()))
        .map(Object::toString)
        .collect(Collectors.toList());
  }

  private static boolean isCausedByEof(Throwable throwable) {
    for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
      if (cause instanceof EOFException) {
        return true;
      }
    }
    return false;
  }

  private static class ScanResult {
    private final List<String> records;
    private final long corruptBlocks;

    ScanResult(List<String> records, long corruptBlocks) {
      this.records = records;
      this.corruptBlocks = corruptBlocks;
    }
  }

  /**
   * Local file system that reports the GCS scheme and, like the GCS connector, refuses to seek past the end of a file.
   * Hudi then takes its GCS paths: the footer-based corruption check is skipped and reads go through the GCS stream
   * wrapping in {@code HadoopFSUtils}.
   */
  public static class GcsLikeLocalFileSystem extends RawLocalFileSystem {
    @Override
    public String getScheme() {
      return StorageSchemes.GCS.getScheme();
    }

    @Override
    public FSDataInputStream open(Path path, int bufferSize) throws IOException {
      return new FSDataInputStream(new SeekPastEndRefusingStream(super.open(path, bufferSize), getFileStatus(path).getLen()));
    }
  }

  private static class SeekPastEndRefusingStream extends FSInputStream {
    private final FSDataInputStream delegate;
    private final long length;

    SeekPastEndRefusingStream(FSDataInputStream delegate, long length) {
      this.delegate = delegate;
      this.length = length;
    }

    @Override
    public void seek(long pos) throws IOException {
      if (pos > length) {
        throw new EOFException("Cannot seek to " + pos + " past the end of a file of length " + length);
      }
      delegate.seek(pos);
    }

    @Override
    public long getPos() throws IOException {
      return delegate.getPos();
    }

    @Override
    public boolean seekToNewSource(long targetPos) {
      return false;
    }

    @Override
    public int read() throws IOException {
      return delegate.read();
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
      return delegate.read(bytes, offset, length);
    }

    @Override
    public int available() throws IOException {
      return delegate.available();
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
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
