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
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.DeleteRecord;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.model.LogExtensions;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.block.HoodieAvroDataBlock;
import org.apache.hudi.common.table.log.block.HoodieCommandBlock;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.testutils.reader.HoodieFileGroupReaderTestHarness;
import org.apache.hudi.common.testutils.reader.HoodieFileSliceTestUtils;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.io.ByteArraySeekableDataInputStream;
import org.apache.hudi.io.ByteBufferBackedInputStream;
import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.HOODIE_SCHEMA;
import static org.apache.hudi.common.testutils.reader.HoodieFileSliceTestUtils.DATA_GEN;
import static org.apache.hudi.common.testutils.reader.HoodieFileSliceTestUtils.RECORD_KEY_INDEX;
import static org.apache.hudi.common.testutils.reader.HoodieFileSliceTestUtils.RIDER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Reads multi-file, multi-block log files through {@link LogReadAheadStorage} with windows of different sizes and
 * checks the merged records match a read through the file system.
 */
class TestLogReadAheadStorage extends HoodieFileGroupReaderTestHarness {

  private static final String BASE_INSTANT = "001";
  private static final String FAILED_INSTANT = "004";
  private static final int BASE_RECORDS = 200;

  private final Map<String, Long> keyToPosition = new HashMap<>();
  private HoodieStorage storage;

  @Override
  protected Properties getMetaProps() {
    Properties metaProps = super.getMetaProps();
    metaProps.setProperty(HoodieTableConfig.RECORD_MERGE_MODE.key(), RecordMergeMode.COMMIT_TIME_ORDERING.name());
    return metaProps;
  }

  @BeforeAll
  static void setUpInstants() {
    // The failed instant 004 has no completed commit; its blocks are rolled back by a rollback block of 005
    instantTimes = Arrays.asList(BASE_INSTANT, "002", "003", "005", "006");
  }

  @BeforeEach
  void initialize() throws Exception {
    setTableName(TestLogReadAheadStorage.class.getName());
    initPath(tableName);
    initMetaClient();
    initTestDataGenerator(new String[] {PARTITION_PATH});
    testTable = HoodieTestTable.of(metaClient);
    setUpMockCommits();
    storage = HoodieStorageUtils.getStorage(basePath, storageConf);
    for (int i = 1; i <= BASE_RECORDS; i++) {
      keyToPosition.put(String.valueOf(i), (long) i - 1);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testMergedReadMatchesSerialRead(boolean useRecordPositions) throws Exception {
    FileSlice fileSlice = writeFileSlice(useRecordPositions);
    List<HoodieLogFile> logFiles = fileSlice.getLogFiles().collect(Collectors.toList());
    long total = logFiles.stream().mapToLong(HoodieLogFile::getFileSize).sum();
    long smallest = logFiles.stream().mapToLong(HoodieLogFile::getFileSize).min().getAsLong();
    long largest = logFiles.stream().mapToLong(HoodieLogFile::getFileSize).max().getAsLong();
    assertTrue(largest < total / 2, "The window between the largest file and the total needs room");

    List<String> expected = readSerial(fileSlice, useRecordPositions);
    assertEquals(expectedRiders(), readSerialRiders(fileSlice, useRecordPositions));

    // Smaller than every file: no file is fetched whole, and the block contents are fetched ahead of the merge
    LogReadAheadStorage.Stats small = assertReadAheadMatches(fileSlice, useRecordPositions, smallest / 2, expected);
    assertEquals(0, small.filesFetched);
    assertTrue(small.inlineReads > 0);
    // Larger than any file but smaller than all of them: files are fetched ahead of the header pass, and the merge
    // fetches the blocks of the files that could not be kept
    LogReadAheadStorage.Stats medium = assertReadAheadMatches(fileSlice, useRecordPositions, total / 2, expected);
    assertTrue(medium.filesFetched > 0);
    assertTrue(medium.blocksFetched > 0);
    // Larger than all of them: each file is fetched once and kept for the merge
    LogReadAheadStorage.Stats large = assertReadAheadMatches(fileSlice, useRecordPositions, total * 2, expected);
    assertEquals(logFiles.size(), large.filesFetched);
    assertEquals(0, large.blocksFetched);
    assertEquals(0, large.inlineReads);
    // Each file is opened once, by its fetch: the scan reads up to the end of every file from memory
    HoodieStorage counting = spy(storage);
    try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(counting, logFiles, total * 2, Long.MAX_VALUE)) {
      assertEquals(expected, readMerged(fileSlice, readAhead, useRecordPositions, Long.MAX_VALUE));
    }
    verify(counting, times(logFiles.size()))
        .openSeekable(argThat(path -> path.getName().contains(HoodieLogFile.DELTA_EXTENSION)), anyInt(), anyBoolean());
  }

  @Test
  void testExecutorLimitOnlyAppliesToItsScan() throws Exception {
    FileSlice fileSlice = writeFileSlice(false);
    List<String> expected = readSerial(fileSlice, false);
    LogReadAheadStorage.Stats limited = assertReadAheadMatches(fileSlice, false, Long.MAX_VALUE / 4, 0, expected);
    assertEquals(0, limited.filesFetched);
    assertEquals(0, limited.blocksFetched);
    assertTrue(limited.executorCapDenials > 0);
    assertTrue(limited.inlineReads > 0);

    // A reader configured with no executor-wide read-ahead leaves the scans after it alone
    assertEquals(expected, readMerged(fileSlice, storage, false, Long.MAX_VALUE,
        HoodieReaderConfig.LOG_READ_AHEAD_EXECUTOR_BYTES.key(), "0"));
    LogReadAheadStorage.Stats unlimited = assertReadAheadMatches(fileSlice, false, Long.MAX_VALUE / 4, Long.MAX_VALUE, expected);
    assertEquals(logFilesOf(fileSlice).size(), unlimited.filesFetched);
    assertEquals(0, unlimited.executorCapDenials);
  }

  /**
   * A fetch holds its bytes against the executor-wide cap until it ends, even after its scan is closed, while a fetch
   * that is still queued leaves the queue when its scan is closed, giving them back, or runs it itself.
   */
  @Test
  void testFetchHoldsItsBytesUntilItEnds() throws Exception {
    int fileSize = 64 * 1024;
    int running = LogReadAheadStorage.FETCH_THREADS;
    long limit = (long) running * fileSize;
    CountDownLatch started = new CountDownLatch(running);
    CountDownLatch proceed = new CountDownLatch(1);
    List<HoodieLogFile> busy = IntStream.rangeClosed(1, running)
        .mapToObj(version -> syntheticLogFile(version, fileSize)).collect(Collectors.toList());
    Set<StoragePath> busyPaths = busy.stream().map(HoodieLogFile::getPath).collect(Collectors.toSet());
    HoodieStorage blocking = spy(storage);
    doAnswer(invocation -> {
      if (busyPaths.contains(invocation.<StoragePath>getArgument(0))) {
        started.countDown();
        assertTrue(proceed.await(60, TimeUnit.SECONDS));
      }
      return new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(new byte[fileSize]));
    }).when(blocking).openSeekable(any(StoragePath.class), anyBoolean());

    try {
      LogReadAheadStorage first = LogReadAheadStorage.create(blocking, busy, limit, limit);
      assertTrue(started.await(60, TimeUnit.SECONDS));
      assertEquals(running, first.getStats().filesFetched);
      first.close();
      assertEquals(limit, LogReadAheadStorage.executorBytesInUse());

      // The fetches of the closed scan still count against the cap
      try (LogReadAheadStorage second = LogReadAheadStorage.create(
          blocking, Collections.singletonList(syntheticLogFile(running + 1, fileSize)), limit, limit)) {
        assertEquals(0, second.getStats().filesFetched);
        assertEquals(1, second.getStats().executorCapDenials);
      }
      // Every fetch thread is busy, so this fetch is queued; on close its bytes come back and it leaves the queue
      for (int i = 0; i < 100; i++) {
        try (LogReadAheadStorage third = LogReadAheadStorage.create(
            blocking, Collections.singletonList(syntheticLogFile(running + 2, fileSize)), limit, Long.MAX_VALUE)) {
          assertEquals(1, third.getStats().filesFetched);
          assertEquals(limit + fileSize, LogReadAheadStorage.executorBytesInUse());
          assertEquals(1, LogReadAheadStorage.queuedFetches());
        }
        assertEquals(limit, LogReadAheadStorage.executorBytesInUse());
        assertEquals(0, LogReadAheadStorage.queuedFetches());
      }
      // The scan runs a queued fetch itself when it gets to the file, and the fetch leaves the queue then
      HoodieLogFile readByScan = syntheticLogFile(running + 3, fileSize);
      try (LogReadAheadStorage fourth = LogReadAheadStorage.create(
          blocking, Collections.singletonList(readByScan), limit, Long.MAX_VALUE);
           SeekableDataInputStream in = fourth.openSeekable(readByScan.getPath(), 4096, true)) {
        assertEquals(1, LogReadAheadStorage.queuedFetches());
        assertEquals(0, in.read());
        assertEquals(0, LogReadAheadStorage.queuedFetches());
        assertEquals(0, fourth.getStats().inlineReads);
      }
      assertEquals(limit, LogReadAheadStorage.executorBytesInUse());
    } finally {
      proceed.countDown();
    }
    awaitExecutorBytesReturned();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testMergedRecordsSpillPastMergeBudget(boolean useRecordPositions) throws Exception {
    FileSlice fileSlice = writeFileSlice(useRecordPositions);
    List<String> expected = readMerged(fileSlice, storage, useRecordPositions, Long.MAX_VALUE);
    long total = fileSlice.getLogFiles().mapToLong(HoodieLogFile::getFileSize).sum();

    long mergeBudget = 4 * 1024;
    try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(storage, logFilesOf(fileSlice), total / 2, Long.MAX_VALUE)) {
      assertEquals(expected, readMerged(fileSlice, readAhead, useRecordPositions, mergeBudget));
    }
    awaitExecutorBytesReturned();
  }

  @Test
  void testStreamsBehaveLikeFileSystemStreamsAtEndOfFile() throws Exception {
    FileSlice fileSlice = writeFileSlice(false);
    HoodieLogFile logFile = logFilesOf(fileSlice).get(0);
    long size = logFile.getFileSize();
    for (long window : new long[] {Long.MAX_VALUE / 4, 0}) {
      try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(storage, Collections.singletonList(logFile), window, Long.MAX_VALUE);
           SeekableDataInputStream in = readAhead.openSeekable(logFile.getPath(), 4096, true)) {
        byte[] whole = new byte[(int) size];
        in.readFully(whole);
        assertEquals(size, in.getPos());
        assertEquals(-1, in.read());
        in.seek(size);
        assertEquals(-1, in.read(new byte[8], 0, 8));
        if (window > 0) {
          assertThrows(EOFException.class, () -> in.seek(size + 1));
        } else {
          // A file that is not fetched ends where the file system says it does
          try (SeekableDataInputStream direct = storage.openSeekable(logFile.getPath(), 4096, true)) {
            assertEquals(seekAndRead(direct, size + 1), seekAndRead(in, size + 1));
          }
        }
        in.seek(0);
        byte[] again = new byte[(int) size];
        in.readFully(again);
        assertTrue(Arrays.equals(whole, again));
        in.seek(0);
        for (int i = 0; i < size; i++) {
          assertEquals(whole[i] & 0xFF, in.read(), "byte " + i);
        }
        assertEquals(-1, in.read());
      }
    }
  }

  /**
   * A listed size shorter than the log file, as a listing taken before an append to the file gives, leaves the bytes
   * past it to the scan as a read through the file system does.
   */
  @Test
  void testListedSizeShorterThanFileKeepsTheBytesPastIt() throws Exception {
    FileSlice fileSlice = writeFileSlice(false);
    List<HoodieLogFile> logFiles = logFilesOf(fileSlice);
    List<String> expected = readSerial(fileSlice, false);
    long total = logFiles.stream().mapToLong(HoodieLogFile::getFileSize).sum();
    long smallest = logFiles.stream().mapToLong(HoodieLogFile::getFileSize).min().getAsLong();

    for (int i = 0; i < logFiles.size(); i++) {
      long size = logFiles.get(i).getFileSize();
      // Within the first block header, in the middle of the file, and one byte short of the file
      for (long listedSize : new long[] {1, size / 2, size - 1}) {
        HoodieLogFile shortListed = new HoodieLogFile(logFiles.get(i).getPath(), listedSize);
        List<HoodieLogFile> listed = new ArrayList<>(logFiles);
        listed.set(i, shortListed);
        FileSlice listedSlice = new FileSlice(fileSlice.getFileGroupId(), BASE_INSTANT, fileSlice.getBaseFile().get(), listed);
        assertEquals(expected, readSerial(listedSlice, false));
        for (long window : new long[] {smallest / 2, total / 2, total * 2}) {
          assertReadAheadMatches(listedSlice, false, window, expected);
        }

        try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(
            storage, Collections.singletonList(shortListed), Long.MAX_VALUE / 4, Long.MAX_VALUE);
             SeekableDataInputStream in = readAhead.openSeekable(shortListed.getPath(), 4096, true);
             SeekableDataInputStream direct = storage.openSeekable(shortListed.getPath(), 4096, true)) {
          byte[] whole = new byte[(int) size];
          direct.readFully(whole);
          byte[] actual = new byte[(int) size];
          in.readFully(actual);
          assertTrue(Arrays.equals(whole, actual));
          assertEquals(-1, in.read());
          in.seek(size - 8);
          assertEquals(8, in.skip(8));
          assertEquals(-1, in.read());
          in.seek(listedSize - 1);
          assertEquals(whole[(int) listedSize - 1] & 0xFF, in.read());
          assertEquals(whole[(int) listedSize] & 0xFF, in.read());
        }
        awaitExecutorBytesReturned();
      }
    }
  }

  private static String seekAndRead(SeekableDataInputStream in, long position) throws IOException {
    try {
      in.seek(position);
      return "read " + in.read();
    } catch (EOFException e) {
      return "end of file";
    }
  }

  @Test
  void testFailedFetchIsReleasedAndReadInLine() throws Exception {
    FileSlice fileSlice = writeFileSlice(false);
    HoodieLogFile logFile = logFilesOf(fileSlice).get(0);
    List<String> expected = readBlocks(storage, logFile, null);
    // A recorded size past the end of the file makes the whole-file fetch fail
    HoodieLogFile oversized = new HoodieLogFile(logFile.getPath(), logFile.getFileSize() + 100);
    try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(
        storage, Collections.singletonList(oversized), Long.MAX_VALUE / 4, Long.MAX_VALUE)) {
      assertEquals(expected, readBlocks(readAhead, oversized, null));
      assertEquals(1, readAhead.getStats().filesFetched);
      assertTrue(readAhead.getStats().inlineReads > 0);
      assertEquals(0, LogReadAheadStorage.executorBytesInUse());
    }

    // A fetch that ends with an error fails the scan instead of being read in line, and gives its bytes back
    HoodieStorage failing = spy(storage);
    doThrow(new LinkageError("injected")).when(failing).openSeekable(any(StoragePath.class), anyBoolean());
    try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(
        failing, Collections.singletonList(logFile), Long.MAX_VALUE / 4, Long.MAX_VALUE)) {
      // The fetch ends before the scan starts, so the scan gets the error from its first lookup
      awaitExecutorBytesReturned();
      assertEquals("injected", assertThrows(LinkageError.class, () -> readBlocks(readAhead, logFile, null)).getMessage());
      assertEquals(1, readAhead.getStats().filesFetched);
    }
    awaitExecutorBytesReturned();
  }

  @Test
  void testNativeLogFilesAreNotReadAhead() throws Exception {
    HoodieLogFile nativeLogFile = new HoodieLogFile(new StoragePath(basePath, FSUtils.makeNativeLogFileName(
        FILE_ID, "1-0-1", BASE_INSTANT, 1, LogExtensions.DATA_LOG_EXTENSION, HoodieFileFormat.PARQUET)), 1024);
    assertTrue(nativeLogFile.isNativeLogFile());
    try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(
        storage, Collections.singletonList(nativeLogFile), Long.MAX_VALUE / 4, Long.MAX_VALUE)) {
      assertEquals(0, readAhead.getStats().filesFetched);
      assertEquals(0, LogReadAheadStorage.executorBytesInUse());
    }
  }

  /**
   * With a window smaller than every log file, the block contents are fetched ahead of the merge; a block fetch that
   * fails is read in line.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testBlockContentsReadAheadOfTheMerge(boolean failEveryOtherFetch) throws Exception {
    FileSlice fileSlice = writeFileSlice(false);
    List<HoodieLogFile> logFiles = logFilesOf(fileSlice);
    List<String> expected = new ArrayList<>();
    for (HoodieLogFile logFile : logFiles) {
      expected.addAll(readBlocks(storage, logFile, null));
    }
    long smallest = logFiles.stream().mapToLong(HoodieLogFile::getFileSize).min().getAsLong();
    HoodieStorage fetchStorage = spy(storage);
    AtomicInteger fetches = new AtomicInteger();
    AtomicInteger failures = new AtomicInteger();
    if (failEveryOtherFetch) {
      // Only fetches open a file without a buffer size; the scan's in-line reads pass one
      doAnswer(invocation -> {
        if (fetches.incrementAndGet() % 2 == 1) {
          failures.incrementAndGet();
          throw new IOException("injected");
        }
        return invocation.callRealMethod();
      }).when(fetchStorage).openSeekable(any(StoragePath.class), anyBoolean());
    }
    try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(fetchStorage, logFiles, smallest - 1, Long.MAX_VALUE)) {
      List<String> actual = new ArrayList<>();
      List<HoodieLogBlock> blocks = new ArrayList<>();
      for (HoodieLogFile logFile : logFiles) {
        try (HoodieLogFileReader reader = new HoodieLogFileReader(readAhead, logFile, HOODIE_SCHEMA, 4096)) {
          while (reader.hasNext()) {
            blocks.add(reader.next());
          }
        }
      }
      readAhead.planBlockReads(blocks);
      for (HoodieLogBlock block : blocks) {
        actual.add(describe(block));
      }
      assertEquals(expected, actual);
      LogReadAheadStorage.Stats stats = readAhead.getStats();
      assertEquals(0, stats.filesFetched);
      assertTrue(stats.blocksFetched > 0);
      assertTrue(stats.peakHeldBytes <= smallest - 1);
      if (failEveryOtherFetch) {
        assertTrue(failures.get() > 0);
        // Every log file is read in line, being larger than the window, and so are the blocks whose fetch failed
        assertTrue(stats.inlineReads > logFiles.size());
      }
    }
    awaitExecutorBytesReturned();
  }

  private LogReadAheadStorage.Stats assertReadAheadMatches(FileSlice fileSlice, boolean useRecordPositions, long window,
                                                           List<String> expected) throws Exception {
    return assertReadAheadMatches(fileSlice, useRecordPositions, window, Long.MAX_VALUE, expected);
  }

  private LogReadAheadStorage.Stats assertReadAheadMatches(FileSlice fileSlice, boolean useRecordPositions, long window,
                                                           long executorLimit, List<String> expected) throws Exception {
    LogReadAheadStorage.Stats stats;
    try (LogReadAheadStorage readAhead = LogReadAheadStorage.create(storage, logFilesOf(fileSlice), window, executorLimit)) {
      assertEquals(expected, readMerged(fileSlice, readAhead, useRecordPositions, Long.MAX_VALUE), "window " + window);
      stats = readAhead.getStats();
      assertTrue(stats.peakHeldBytes <= window, "Held " + stats.peakHeldBytes + " bytes in a window of " + window);
    }
    awaitExecutorBytesReturned();
    return stats;
  }

  /**
   * A fetch the scan did not consume may still be running when the scan is closed; it returns its bytes when it ends.
   */
  private static void awaitExecutorBytesReturned() throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (LogReadAheadStorage.executorBytesInUse() != 0 && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertEquals(0, LogReadAheadStorage.executorBytesInUse());
  }

  private HoodieLogFile syntheticLogFile(int version, long size) {
    return new HoodieLogFile(new StoragePath(basePath, "." + FILE_ID + "_" + BASE_INSTANT + ".log." + version + "_1-0-1"), size);
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Reads
  // ---------------------------------------------------------------------------------------------------------------

  private HoodieFileGroupReader<IndexedRecord> newReader(FileSlice fileSlice, HoodieStorage readStorage,
                                                         boolean useRecordPositions, long mergeBudget, String... extraProps) {
    TypedProperties props = new TypedProperties();
    for (int i = 0; i < extraProps.length; i += 2) {
      props.setProperty(extraProps[i], extraProps[i + 1]);
    }
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), String.valueOf(Math.min(mergeBudget, 1024L * 1024 * 1000)));
    props.setProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), basePath + "/" + HoodieTableMetaClient.TEMPFOLDER_NAME);
    props.setProperty(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key(), ExternalSpillableMap.DiskMapType.BITCASK.name());
    return HoodieFileGroupReader.<IndexedRecord>builder()
        .withReaderContext(new HoodieAvroReaderContext(storageConf, metaClient.getTableConfig(), Option.empty(), Option.empty()))
        .withHoodieTableMetaClient(metaClient)
        .withStorage(readStorage)
        .withLatestCommitTime("1000")
        .withBaseFileOption(fileSlice.getBaseFile())
        .withLogFiles(fileSlice.getLogFiles())
        .withPartitionPath(fileSlice.getPartitionPath())
        .withDataSchema(HOODIE_SCHEMA)
        .withRequestedSchema(HOODIE_SCHEMA)
        .withProps(props)
        .withShouldUseRecordPosition(useRecordPositions)
        .build();
  }

  /**
   * Reads the file slice with the log read-ahead turned off.
   */
  private List<String> readSerial(FileSlice fileSlice, boolean useRecordPositions) throws IOException {
    return readMerged(fileSlice, storage, useRecordPositions, Long.MAX_VALUE, HoodieReaderConfig.LOG_READ_AHEAD_BYTES.key(), "0");
  }

  private List<String> readMerged(FileSlice fileSlice, HoodieStorage readStorage, boolean useRecordPositions,
                                  long mergeBudget, String... extraProps) throws IOException {
    List<String> rows = new ArrayList<>();
    try (HoodieFileGroupReader<IndexedRecord> reader = newReader(fileSlice, readStorage, useRecordPositions, mergeBudget, extraProps);
         ClosableIterator<IndexedRecord> iterator = reader.getClosableIterator()) {
      while (iterator.hasNext()) {
        rows.add(iterator.next().toString());
      }
    }
    Collections.sort(rows);
    return rows;
  }

  /**
   * The rider of each key that survives the merge of {@link #writeFileSlice}, which names the instant that wrote it.
   */
  private static Map<String, String> expectedRiders() {
    Map<String, String> riders = new HashMap<>();
    for (int key = 16; key <= BASE_RECORDS; key++) {
      if (key >= 190 && key <= 195) {
        continue;
      }
      String instant = key >= 180 ? "006" : key >= 150 ? "003" : key > 120 ? BASE_INSTANT : key >= 20 && key <= 70 ? "005" : "002";
      riders.put(String.valueOf(key), "rider-" + instant + "-" + key);
    }
    return riders;
  }

  private Map<String, String> readSerialRiders(FileSlice fileSlice, boolean useRecordPositions) throws IOException {
    Map<String, String> riders = new HashMap<>();
    try (HoodieFileGroupReader<IndexedRecord> reader = newReader(fileSlice, storage, useRecordPositions, Long.MAX_VALUE,
             HoodieReaderConfig.LOG_READ_AHEAD_BYTES.key(), "0");
         ClosableIterator<IndexedRecord> iterator = reader.getClosableIterator()) {
      while (iterator.hasNext()) {
        IndexedRecord record = iterator.next();
        riders.put(record.get(RECORD_KEY_INDEX).toString(), record.get(HOODIE_SCHEMA.getField(RIDER).get().pos()).toString());
      }
    }
    return riders;
  }

  private static List<String> readBlocks(HoodieStorage readStorage, HoodieLogFile logFile, List<HoodieLogBlock> out)
      throws IOException {
    List<String> blocks = new ArrayList<>();
    try (HoodieLogFileReader reader = new HoodieLogFileReader(readStorage, logFile, HOODIE_SCHEMA, 4096)) {
      while (reader.hasNext()) {
        HoodieLogBlock block = reader.next();
        if (out != null) {
          out.add(block);
        }
        blocks.add(describe(block));
      }
    }
    return blocks;
  }

  private static String describe(HoodieLogBlock block) throws IOException {
    StringBuilder description = new StringBuilder(block.getBlockType().name());
    if (block instanceof HoodieDeleteBlock) {
      for (DeleteRecord delete : ((HoodieDeleteBlock) block).getRecordsToDelete()) {
        description.append(',').append(delete.getRecordKey());
      }
    } else if (block instanceof HoodieDataBlock) {
      try (ClosableIterator<HoodieRecord<IndexedRecord>> records =
               ((HoodieDataBlock) block).getRecordIterator(HoodieRecord.HoodieRecordType.AVRO)) {
        while (records.hasNext()) {
          description.append(',').append(records.next().getData());
        }
      }
    }
    return description.toString();
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Writes
  // ---------------------------------------------------------------------------------------------------------------

  /**
   * A base file of keys 1 to 200 and five log files:
   * <ul>
   *   <li>002: updates of keys 1-60, then of keys 61-120, in two data blocks</li>
   *   <li>003: deletes of keys 1-15, then updates of keys 150-200</li>
   *   <li>004: updates of keys 1-100 from a failed write</li>
   *   <li>005: a rollback of 004, then updates of keys 20-70</li>
   *   <li>006: updates of keys 180-200, then deletes of keys 190-195</li>
   * </ul>
   */
  private FileSlice writeFileSlice(boolean writePositions) throws Exception {
    String baseFilePath = basePath + "/" + FILE_ID + "_1-0-1_" + BASE_INSTANT + ".parquet";
    HoodieBaseFile baseFile = HoodieFileSliceTestUtils.createBaseFile(
        baseFilePath, records(1, BASE_RECORDS, BASE_INSTANT, 1L), HOODIE_SCHEMA, BASE_INSTANT);
    List<HoodieLogFile> logFiles = new ArrayList<>();
    logFiles.add(writeLogFile("002", 1,
        dataBlock("002", 1, 60, 2L, writePositions), dataBlock("002", 61, 120, 2L, writePositions)));
    logFiles.add(writeLogFile("003", 2,
        deleteBlock("003", 1, 15, writePositions), dataBlock("003", 150, 200, 3L, writePositions)));
    logFiles.add(writeLogFile(FAILED_INSTANT, 3, dataBlock(FAILED_INSTANT, 1, 100, 4L, writePositions)));
    logFiles.add(writeLogFile("005", 4, rollbackBlock("005", FAILED_INSTANT), dataBlock("005", 20, 70, 5L, writePositions)));
    logFiles.add(writeLogFile("006", 5,
        dataBlock("006", 180, 200, 6L, writePositions), deleteBlock("006", 190, 195, writePositions)));
    return new FileSlice(new HoodieFileGroupId(PARTITION_PATH, FILE_ID), BASE_INSTANT, baseFile, logFiles);
  }

  private static List<HoodieLogFile> logFilesOf(FileSlice fileSlice) {
    return fileSlice.getLogFiles().collect(Collectors.toList());
  }

  private HoodieLogFile writeLogFile(String instantTime, int version, HoodieLogBlock... blocks) throws Exception {
    StoragePath path;
    try (HoodieLogFormat.Writer writer = HoodieLogFormatWriter.builder()
        .withParentPath(new StoragePath(basePath))
        .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
        .withLogFileId(FILE_ID)
        .withInstantTime(instantTime)
        .withLogVersion(version)
        .withStorage(storage)
        .build()) {
      for (HoodieLogBlock block : blocks) {
        writer.appendBlock(block);
      }
      path = writer.getLogFile().getPath();
    }
    return new HoodieLogFile(path, storage.getPathInfo(path).getLength());
  }

  private Map<HeaderMetadataType, String> header(String instantTime, boolean writePositions) {
    Map<HeaderMetadataType, String> header = new HashMap<>();
    header.put(HeaderMetadataType.INSTANT_TIME, instantTime);
    header.put(HeaderMetadataType.SCHEMA, HOODIE_SCHEMA.toString());
    if (writePositions) {
      header.put(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS, BASE_INSTANT);
    }
    return header;
  }

  private static List<IndexedRecord> records(int from, int to, String instantTime, long timestamp) {
    return IntStream.rangeClosed(from, to)
        .mapToObj(key -> (IndexedRecord) DATA_GEN.generateGenericRecord(
            String.valueOf(key), PARTITION_PATH, "rider-" + instantTime + "-" + key, "driver-" + instantTime, timestamp))
        .collect(Collectors.toList());
  }

  private HoodieDataBlock dataBlock(String instantTime, int from, int to, long timestamp, boolean writePositions) {
    List<HoodieRecord> records = records(from, to, instantTime, timestamp).stream()
        .map(record -> (HoodieRecord) new HoodieAvroIndexedRecord(record,
            new HoodieRecordLocation("", "", keyToPosition.get(record.get(RECORD_KEY_INDEX).toString()))))
        .collect(Collectors.toList());
    return new HoodieAvroDataBlock(records, header(instantTime, writePositions), HoodieRecord.RECORD_KEY_METADATA_FIELD);
  }

  private HoodieDeleteBlock deleteBlock(String instantTime, int from, int to, boolean writePositions) {
    List<Pair<DeleteRecord, Long>> deletes = IntStream.rangeClosed(from, to)
        .mapToObj(key -> Pair.of(DeleteRecord.create(new HoodieKey(String.valueOf(key), PARTITION_PATH)),
            keyToPosition.get(String.valueOf(key))))
        .collect(Collectors.toList());
    return new HoodieDeleteBlock(deletes, header(instantTime, writePositions));
  }

  private static HoodieCommandBlock rollbackBlock(String instantTime, String targetInstantTime) {
    Map<HeaderMetadataType, String> header = new HashMap<>();
    header.put(HeaderMetadataType.INSTANT_TIME, instantTime);
    header.put(HeaderMetadataType.TARGET_INSTANT_TIME, targetInstantTime);
    header.put(HeaderMetadataType.COMMAND_BLOCK_TYPE,
        String.valueOf(HoodieCommandBlock.HoodieCommandBlockTypeEnum.ROLLBACK_BLOCK.ordinal()));
    return new HoodieCommandBlock(header);
  }
}
