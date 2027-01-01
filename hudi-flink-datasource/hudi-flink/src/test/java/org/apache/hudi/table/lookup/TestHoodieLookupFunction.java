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

package org.apache.hudi.table.lookup;

import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestUtils;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link HoodieLookupFunction}.
 */
class TestHoodieLookupFunction {

  @TempDir
  File tempFile;

  @Test
  void testNextLoadTimeAdvancesWhenNoCompletedCommit() throws Exception {
    Configuration conf = getConf();
    StreamerUtil.initTableIfNotExists(conf);

    CountingLookupTableReader reader = new CountingLookupTableReader(Collections.emptyList(), conf);
    HoodieLookupFunction function = newLookupFunction(reader, conf);
    function.open(null);

    long beforeLoad = System.currentTimeMillis();
    try {
      function.lookup(lookupKey());

      assertEquals(0, reader.openCount, "The reader should not open when no completed commit exists");
      assertTrue(getNextLoadTime(function) >= beforeLoad + Duration.ofDays(1).toMillis(),
          "The next lookup reload check should be delayed by the configured TTL");
    } finally {
      function.close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"heap", "rocksdb"})
  void testLookupCacheClearedAfterLastCommitRollback(String cacheType) throws Exception {
    Configuration conf = getConf();
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TYPE, cacheType);
    conf.set(FlinkOptions.LOOKUP_JOIN_ROCKSDB_PATH, new File(tempFile, "rocksdb").getAbsolutePath());
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);

    CountingLookupTableReader reader = new CountingLookupTableReader(TestData.DATA_SET_SINGLE_INSERT, conf);
    HoodieLookupFunction function = newLookupFunction(reader, conf);
    function.open(null);
    try {
      assertNotNull(function.lookup(lookupKey()));
      try (HoodieFlinkWriteClient<?> writeClient = FlinkWriteClients.createWriteClient(conf)) {
        assertTrue(writeClient.rollback(TestUtils.getLastCompleteInstant(conf.get(FlinkOptions.PATH))));
      }

      RecordingLookupCache cache = new RecordingLookupCache(getCache(function));
      setCache(function, cache);
      for (int i = 0; i < 2; i++) {
        setNextLoadTime(function, 0L);
        assertNull(function.lookup(lookupKey()));
      }
      assertEquals(1, cache.clearCount, "The cache should be cleared only when the timeline becomes empty");
      assertEquals(1, reader.openCount, "An empty timeline should not reopen the reader");
    } finally {
      function.close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"heap", "rocksdb"})
  void testLookupCacheDoesNotReloadWhenCompletedCommitHasNotChanged(String cacheType) throws Exception {
    Configuration conf = getConf();
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TYPE, cacheType);
    conf.set(FlinkOptions.LOOKUP_JOIN_ROCKSDB_PATH, new File(tempFile, "rocksdb").getAbsolutePath());
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);

    CountingLookupTableReader reader = new CountingLookupTableReader(TestData.DATA_SET_SINGLE_INSERT, conf);
    HoodieLookupFunction function = newLookupFunction(reader, conf);
    function.open(null);

    try {
      Collection<RowData> matchedRows = function.lookup(lookupKey());
      assertNotNull(matchedRows, "The first lookup should find the inserted row");
      assertEquals(1, matchedRows.size(), "The first lookup should load the table into cache");
      assertEquals(1, reader.openCount, "The first lookup should open the reader once");

      // Force the next lookup through the reload branch so the unchanged-commit guard is exercised.
      setNextLoadTime(function, 0L);
      function.lookup(lookupKey());

      assertEquals(1, reader.openCount, "The same completed commit should not reload table data");
      assertTrue(getNextLoadTime(function) > System.currentTimeMillis(),
          "The next lookup reload check should be delayed after detecting an unchanged commit");
    } finally {
      function.close();
    }
  }

  @Test
  void testReaderIsClosedWhenCacheReloadFails() throws Exception {
    Configuration conf = getConf();
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);

    FailingLookupTableReader reader = new FailingLookupTableReader(conf);
    HoodieLookupFunction function = newLookupFunction(reader, conf);
    function.open(null);

    try {
      assertThrows(RuntimeException.class, () -> function.lookup(lookupKey()));
      assertEquals(1, reader.closeCount, "The failed reload attempt should close the reader");
    } finally {
      Thread.interrupted();
      function.close();
    }
  }

  @Test
  void testRocksDBCacheLifecycleAndLookupFailure() throws Exception {
    Configuration conf = getConf();
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TYPE, "rocksdb");
    conf.set(FlinkOptions.LOOKUP_JOIN_ROCKSDB_PATH, new File(tempFile, "rocksdb").getAbsolutePath());
    StreamerUtil.initTableIfNotExists(conf);

    HoodieLookupFunction function =
        newLookupFunction(new CountingLookupTableReader(Collections.emptyList(), conf), conf);
    function.open(null);

    assertEquals(Duration.ofDays(1), function.getReloadInterval());
    assertInstanceOf(RocksDBLookupCache.class, getCache(function));
    assertNull(function.lookup(lookupKey()));
    function.close();

    LookupCache failingCache = mock(LookupCache.class);
    when(failingCache.getRows(any())).thenThrow(new IOException("expected"));
    setCache(function, failingCache);
    setNextLoadTime(function, Long.MAX_VALUE);
    RuntimeException exception =
        assertThrows(RuntimeException.class, () -> function.lookup(lookupKey()));
    assertInstanceOf(IOException.class, exception.getCause());
    function.close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"heap", "rocksdb"})
  void testReloadFromMutatingReaderWithCompositeKeysNullsFlushBoundariesAndRetry(String cacheType) throws Exception {
    Configuration conf = getConf();
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TYPE, cacheType);
    conf.set(FlinkOptions.LOOKUP_JOIN_ROCKSDB_PATH, new File(tempFile, "rocksdb").getAbsolutePath());
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);

    List<RowSpec> failingAttempt = new ArrayList<>();
    failingAttempt.add(new RowSpec(9999, "stale-flushed", "s1", "a1"));
    for (int i = 1; i < 1024; i++) {
      failingAttempt.add(new RowSpec(5000 + i, "tmp", "t" + i, "a"));
    }
    failingAttempt.add(new RowSpec(9998, "stale-pending", "s2", "a2"));

    RowSpec dupBefore = new RowSpec(1, "dup", "b0", "t0");
    RowSpec nullPayload = new RowSpec(1, "other", null, null);
    RowSpec nullIntKey = new RowSpec(null, "null-int", "b2", "t2");
    RowSpec nullStrKey = new RowSpec(7, null, "b3", "t3");
    RowSpec allNull = new RowSpec(null, null, null, null);
    RowSpec dupAtFlush = new RowSpec(1, "dup", "b1023", "t1023");
    RowSpec dupPending = new RowSpec(1, "dup", "b1024", "t1024");
    RowSpec nullIntPending = new RowSpec(null, "null-int", "b1025", "t1025");
    RowSpec tailPending = new RowSpec(3, "tail", "b1026", "t1026");

    List<RowSpec> retryAttempt = new ArrayList<>();
    retryAttempt.addAll(Arrays.asList(dupBefore, nullPayload, nullIntKey, nullStrKey, allNull));
    for (int i = 5; i < 1023; i++) {
      retryAttempt.add(new RowSpec(100 + i, "k" + i, "b" + i, "t" + i));
    }
    retryAttempt.addAll(Arrays.asList(dupAtFlush, dupPending, nullIntPending, tailPending));

    MutatingLookupTableReader reader = new MutatingLookupTableReader(
        Arrays.asList(failingAttempt, retryAttempt), true, conf);
    HoodieLookupFunction function = new HoodieLookupFunction(
        reader, MUTABLE_ROW_TYPE, new int[] {0, 1}, Duration.ofDays(1), conf);
    function.open(null);

    try {
      RuntimeException failure = assertThrows(RuntimeException.class, () -> function.lookup(compositeKey(1, "dup")));
      assertInstanceOf(InterruptedException.class, failure.getCause().getCause());
      assertEquals(1, reader.openCount);
      assertEquals(1, reader.closeCount);

      assertLookupMatches(function.lookup(compositeKey(1, "dup")), dupBefore, dupAtFlush, dupPending);
      assertEquals(2, reader.openCount);
      assertEquals(2, reader.closeCount);

      assertNull(function.lookup(compositeKey(9999, "stale-flushed")));
      assertNull(function.lookup(compositeKey(9998, "stale-pending")));
      assertLookupMatches(function.lookup(compositeKey(1, "other")), nullPayload);
      assertLookupMatches(function.lookup(compositeKey(null, "null-int")), nullIntKey, nullIntPending);
      assertLookupMatches(function.lookup(compositeKey(7, null)), nullStrKey);
      assertLookupMatches(function.lookup(compositeKey(null, null)), allNull);
      assertLookupMatches(function.lookup(compositeKey(3, "tail")), tailPending);
    } finally {
      Thread.interrupted();
      function.close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"heap", "rocksdb"})
  void testReloadRowOwnershipContract(String cacheType) throws Exception {
    Configuration conf = getConf();
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TYPE, cacheType);
    conf.set(FlinkOptions.LOOKUP_JOIN_ROCKSDB_PATH, new File(tempFile, "rocksdb").getAbsolutePath());
    TestData.writeData(TestData.DATA_SET_SINGLE_INSERT, conf);

    List<RowSpec> rows = Arrays.asList(
        new RowSpec(1, "k1", "b1", "t1"),
        new RowSpec(1, "k1", "b2", "t2"),
        new RowSpec(null, "k2", null, null));
    MutatingLookupTableReader reader = new MutatingLookupTableReader(Collections.singletonList(rows), false, conf);
    HoodieLookupFunction function = new HoodieLookupFunction(
        reader, MUTABLE_ROW_TYPE, new int[] {0, 1}, Duration.ofDays(1), conf);
    function.open(null);

    try {
      boolean expectReuse = "rocksdb".equals(cacheType);
      LookupCache realCache = getCache(function);
      assertEquals(expectReuse, realCache.supportsRowReuse());
      RecordingLookupCache recordingCache = new RecordingLookupCache(realCache);
      setCache(function, recordingCache);

      assertLookupMatches(function.lookup(compositeKey(1, "k1")), rows.get(0), rows.get(1));
      assertLookupMatches(function.lookup(compositeKey(null, "k2")), rows.get(2));
      assertEquals(rows.size(), recordingCache.seenRows.size());
      if (expectReuse) {
        for (int i = 0; i < recordingCache.seenRows.size(); i++) {
          assertSame(reader.lastReturnedRow, recordingCache.seenRows.get(i));
          assertSame(recordingCache.seenKeys.get(0), recordingCache.seenKeys.get(i));
        }
      } else {
        Set<RowData> distinctKeys = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<RowData> distinctRows = Collections.newSetFromMap(new IdentityHashMap<>());
        distinctKeys.addAll(recordingCache.seenKeys);
        distinctRows.addAll(recordingCache.seenRows);
        assertEquals(rows.size(), distinctKeys.size());
        assertEquals(rows.size(), distinctRows.size());
        for (RowData storedRow : distinctRows) {
          assertNotSame(reader.lastReturnedRow, storedRow);
        }
      }
    } finally {
      function.close();
    }
  }

  private HoodieLookupFunction newLookupFunction(HoodieLookupTableReader reader, Configuration conf) {
    return new HoodieLookupFunction(
        reader,
        TestConfigurations.ROW_TYPE,
        new int[] {0},
        Duration.ofDays(1),
        conf);
  }

  private Configuration getConf() {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.LOOKUP_JOIN_CACHE_TTL, Duration.ofDays(1));
    return conf;
  }

  private static RowData lookupKey() {
    return GenericRowData.of(StringData.fromString("id1"));
  }

  private static RowData compositeKey(Integer keyInt, String keyStr) {
    return GenericRowData.of(keyInt, keyStr == null ? null : StringData.fromString(keyStr));
  }

  private static void assertLookupMatches(Collection<RowData> actual, RowSpec... expected) {
    assertNotNull(actual);
    List<String> expectedStrings = Arrays.stream(expected).map(RowSpec::encoded).sorted().collect(Collectors.toList());
    List<String> actualStrings = actual.stream().map(RowSpec::encodeRow).sorted().collect(Collectors.toList());
    assertEquals(expectedStrings, actualStrings);
  }

  private static final RowType MUTABLE_ROW_TYPE = RowType.of(
      new IntType(),
      new VarCharType(VarCharType.MAX_LENGTH),
      RowType.of(new VarBinaryType(VarBinaryType.MAX_LENGTH)),
      new ArrayType(new VarCharType(VarCharType.MAX_LENGTH)));

  private static long getNextLoadTime(HoodieLookupFunction function) throws Exception {
    Field field = HoodieLookupFunction.class.getDeclaredField("nextLoadTime");
    field.setAccessible(true);
    return field.getLong(function);
  }

  private static void setNextLoadTime(HoodieLookupFunction function, long nextLoadTime) throws Exception {
    Field field = HoodieLookupFunction.class.getDeclaredField("nextLoadTime");
    field.setAccessible(true);
    field.setLong(function, nextLoadTime);
  }

  private static void setCache(HoodieLookupFunction function, LookupCache cache) throws Exception {
    Field field = cacheField();
    field.set(function, cache);
  }

  private static LookupCache getCache(HoodieLookupFunction function) throws Exception {
    return (LookupCache) cacheField().get(function);
  }

  private static Field cacheField() throws NoSuchFieldException {
    Field field = HoodieLookupFunction.class.getDeclaredField("cache");
    field.setAccessible(true);
    return field;
  }

  private static class CountingLookupTableReader extends HoodieLookupTableReader {
    private final List<RowData> rows;
    private int openCount;
    private int nextIndex;

    private CountingLookupTableReader(List<RowData> rows, Configuration conf) {
      super(() -> null, conf);
      this.rows = rows;
    }

    @Override
    public void open() {
      openCount++;
      nextIndex = 0;
    }

    @Override
    public RowData read(RowData reuse) {
      if (nextIndex >= rows.size()) {
        return null;
      }
      return rows.get(nextIndex++);
    }

    @Override
    public void close() throws IOException {
      // no-op
    }
  }

  private static class FailingLookupTableReader extends HoodieLookupTableReader {
    private int closeCount;

    private FailingLookupTableReader(Configuration conf) {
      super(() -> null, conf);
    }

    @Override
    public void open() {
      // no-op
    }

    @Override
    public RowData read(RowData reuse) throws IOException {
      Thread.currentThread().interrupt();
      throw new IOException("expected");
    }

    @Override
    public void close() {
      closeCount++;
    }
  }

  private static final class RowSpec {
    private final Integer keyInt;
    private final String keyStr;
    private final String nestedBytes;
    private final String tag;

    private RowSpec(Integer keyInt, String keyStr, String nestedBytes, String tag) {
      this.keyInt = keyInt;
      this.keyStr = keyStr;
      this.nestedBytes = nestedBytes;
      this.tag = tag;
    }

    private String encoded() {
      return keyInt + "|" + keyStr + "|" + nestedBytes + "|" + tag;
    }

    private static String encodeRow(RowData row) {
      Integer keyInt = row.isNullAt(0) ? null : row.getInt(0);
      String keyStr = row.isNullAt(1) ? null : row.getString(1).toString();
      String nestedBytes = row.isNullAt(2)
          ? null
          : new String(row.getRow(2, 1).getBinary(0), StandardCharsets.UTF_8).trim();
      String tag = row.isNullAt(3) ? null : row.getArray(3).getString(0).toString();
      return keyInt + "|" + keyStr + "|" + nestedBytes + "|" + tag;
    }
  }

  private static class MutatingLookupTableReader extends HoodieLookupTableReader {
    private final List<List<RowSpec>> attempts;
    private final boolean failFirstAttempt;
    private final byte[] keyStrBuf = new byte[32];
    private final byte[] nestedBytesBuf = new byte[32];
    private final GenericRowData nestedRow = new GenericRowData(1);
    private final Object[] arrayBacking = new Object[1];
    private final GenericArrayData arrayData = new GenericArrayData(arrayBacking);
    private int openCount;
    private int closeCount;
    private int nextIndex;
    private RowData lastReturnedRow;

    private MutatingLookupTableReader(List<List<RowSpec>> attempts, boolean failFirstAttempt, Configuration conf) {
      super(() -> null, conf);
      this.attempts = attempts;
      this.failFirstAttempt = failFirstAttempt;
    }

    @Override
    public void open() {
      openCount++;
      nextIndex = 0;
    }

    @Override
    public RowData read(RowData reuse) throws IOException {
      GenericRowData row = (GenericRowData) reuse;
      List<RowSpec> current = attempts.get(openCount - 1);
      if (nextIndex >= current.size()) {
        scramble(row);
        if (failFirstAttempt && openCount == 1) {
          Thread.currentThread().interrupt();
          throw new IOException("injected reload failure");
        }
        return null;
      }

      RowSpec spec = current.get(nextIndex++);
      row.setField(0, spec.keyInt);
      row.setField(1, copyIntoString(spec.keyStr, keyStrBuf));
      if (spec.nestedBytes == null) {
        row.setField(2, null);
      } else {
        nestedRow.setField(0, copyIntoBytes(spec.nestedBytes, nestedBytesBuf));
        row.setField(2, nestedRow);
      }
      if (spec.tag == null) {
        row.setField(3, null);
      } else {
        arrayBacking[0] = StringData.fromString(spec.tag);
        row.setField(3, arrayData);
      }
      lastReturnedRow = row;
      return row;
    }

    @Override
    public void close() {
      closeCount++;
    }

    private void scramble(GenericRowData row) {
      Arrays.fill(keyStrBuf, (byte) 'X');
      Arrays.fill(nestedBytesBuf, (byte) 'W');
      nestedRow.setField(0, nestedBytesBuf);
      arrayBacking[0] = StringData.fromString("SCRAMBLED");
      row.setField(0, -999);
      row.setField(1, BinaryStringData.fromBytes(keyStrBuf, 0, 8));
      row.setField(2, nestedRow);
      row.setField(3, arrayData);
    }

    private static StringData copyIntoString(String value, byte[] target) {
      if (value == null) {
        return null;
      }
      byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
      Arrays.fill(target, (byte) 0);
      System.arraycopy(bytes, 0, target, 0, bytes.length);
      return BinaryStringData.fromBytes(target, 0, bytes.length);
    }

    private static byte[] copyIntoBytes(String value, byte[] target) {
      byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
      Arrays.fill(target, (byte) ' ');
      System.arraycopy(bytes, 0, target, 0, bytes.length);
      return target;
    }
  }

  private static class RecordingLookupCache implements LookupCache {
    private final LookupCache delegate;
    private final List<RowData> seenKeys = new ArrayList<>();
    private final List<RowData> seenRows = new ArrayList<>();
    private int clearCount;

    private RecordingLookupCache(LookupCache delegate) {
      this.delegate = delegate;
    }

    @Override
    public boolean supportsRowReuse() {
      return delegate.supportsRowReuse();
    }

    @Override
    public void addRow(RowData key, RowData row) throws IOException {
      seenKeys.add(key);
      seenRows.add(row);
      delegate.addRow(key, row);
    }

    @Override
    public void flush() throws IOException {
      delegate.flush();
    }

    @Override
    public List<RowData> getRows(RowData key) throws IOException {
      return delegate.getRows(key);
    }

    @Override
    public void clear() throws IOException {
      clearCount++;
      delegate.clear();
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }
}
