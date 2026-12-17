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

import org.apache.hudi.common.util.collection.RocksDBDAO;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Tests for {@link RocksDBLookupCache}.
 */
class TestRocksDBLookupCache {

  @TempDir
  File tempFile;

  @Test
  void testPutGetClearAndClose() throws Exception {
    RowType keyType = RowType.of(
        new VarCharType(VarCharType.MAX_LENGTH));
    RowType rowType = RowType.of(
        new VarCharType(VarCharType.MAX_LENGTH),
        new IntType());
    TypeSerializer<RowData> keySerializer = InternalSerializers.create(keyType);
    TypeSerializer<RowData> rowSerializer = InternalSerializers.create(rowType);
    RocksDBLookupCache cache =
        new RocksDBLookupCache(keySerializer, rowSerializer, tempFile.getAbsolutePath());

    RowData key1 = key("id1");
    cache.addRow(key1, row("id1", 10));
    cache.addRow(key1, row("id1", 20));
    cache.addRow(key("id2"), row("id2", 30));

    List<RowData> rows = cache.getRows(key1);
    assertEquals(2, rows.size());
    assertEquals("id1", rows.get(0).getString(0).toString());
    assertEquals(10, rows.get(0).getInt(1));
    assertEquals(20, rows.get(1).getInt(1));
    assertNull(cache.getRows(key("missing")));

    cache.clear();
    assertNull(cache.getRows(key1));
    cache.addRow(key1, row("id1", 40));
    assertEquals(40, cache.getRows(key1).get(0).getInt(1));

    cache.close();
    cache.close();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 1024, 2051})
  void testBatchedWrites(int rowCount) throws Exception {
    RowType keyType = RowType.of(new VarCharType(VarCharType.MAX_LENGTH));
    RowType rowType = RowType.of(new VarCharType(VarCharType.MAX_LENGTH), new IntType());
    try (RocksDBLookupCache cache = new RocksDBLookupCache(
        InternalSerializers.create(keyType), InternalSerializers.create(rowType), tempFile.getAbsolutePath())) {
      RowData lookupKey = key("维度");
      GenericRowData reuse = GenericRowData.of(StringData.fromString("维度"), 0);
      for (int i = 0; i < rowCount; i++) {
        reuse.setField(1, i);
        cache.addRow(lookupKey, reuse);
      }
      reuse.setField(1, -1);
      List<RowData> rows = cache.getRows(lookupKey);
      // RocksDB orders the decimal row counters lexicographically across all batches.
      assertEquals(IntStream.range(0, rowCount).mapToObj(Integer::toString).sorted()
              .map(Integer::valueOf).collect(Collectors.toList()),
          rows.stream().map(row -> row.getInt(1)).collect(Collectors.toList()));

      cache.addRow(lookupKey, row("维度", rowCount));
      cache.flush();
      cache.flush();
      assertEquals(rowCount + 1, cache.getRows(lookupKey).size());

      // Clear must discard both persisted rows and the unflushed tail of a load.
      cache.addRow(key("pending"), row("pending", 1));
      cache.clear();
      assertNull(cache.getRows(lookupKey));
      assertNull(cache.getRows(key("pending")));
      cache.addRow(lookupKey, row("维度", -1));
      assertEquals(-1, cache.getRows(lookupKey).get(0).getInt(1));
    }
  }

  @Test
  void testBinaryKeyBoundariesAcrossReload() throws Exception {
    // Emit exactly the supplied bytes so the shorter serialized key is a prefix of the longer one.
    TypeSerializer<RowData> keySerializer = new RowDataSerializer(new VarBinaryType()) {
      @Override
      public void serialize(RowData record, DataOutputView target) throws IOException {
        target.write(record.getBinary(0));
      }
    };
    RowType rowType = RowType.of(new IntType());
    RowData shortKey = GenericRowData.of(new byte[] {0, -1});
    RowData longKey = GenericRowData.of(new byte[] {0, -1, '1'});
    RowData missing = GenericRowData.of(new byte[] {0});
    try (RocksDBLookupCache cache = new RocksDBLookupCache(
        keySerializer, InternalSerializers.create(rowType), tempFile.getAbsolutePath())) {
      for (int base : new int[] {0, 100}) {
        cache.addRow(shortKey, GenericRowData.of(base));
        cache.addRow(longKey, GenericRowData.of(base + 1));
        cache.flush();
        cache.addRow(shortKey, GenericRowData.of(base + 2));
        assertEquals(Arrays.asList(base, base + 2),
            cache.getRows(shortKey).stream().map(row -> row.getInt(0)).collect(Collectors.toList()));
        assertEquals(Collections.singletonList(base + 1),
            cache.getRows(longKey).stream().map(row -> row.getInt(0)).collect(Collectors.toList()));
        assertNull(cache.getRows(missing));
        cache.clear();
      }
    }
  }

  @Test
  void testDuplicateOrderAfterSerializingLongerKey() throws Exception {
    RowType keyType = RowType.of(new VarCharType(VarCharType.MAX_LENGTH));
    RowType rowType = RowType.of(new IntType());
    RowData longKey = key("z".repeat(128));
    RowData shortKey = key("x");
    try (RocksDBLookupCache cache = new RocksDBLookupCache(
        InternalSerializers.create(keyType), InternalSerializers.create(rowType), tempFile.getAbsolutePath())) {
      for (int i = 0; i <= 10; i++) {
        cache.addRow(i == 1 || i == 10 ? shortKey : longKey, GenericRowData.of(i));
      }
      assertEquals(Arrays.asList(1, 10),
          cache.getRows(shortKey).stream().map(row -> row.getInt(0)).collect(Collectors.toList()));
    }
  }

  @Test
  void testWideKeysTriggerBatchFlush() throws Exception {
    RowType keyType = RowType.of(new VarBinaryType(VarBinaryType.MAX_LENGTH));
    RowType rowType = RowType.of(new IntType());
    RowData wideKey = GenericRowData.of(new byte[512 * 1024]);
    try (MockedConstruction<RocksDBDAO> daos = mockConstruction(RocksDBDAO.class);
         RocksDBLookupCache cache = new RocksDBLookupCache(
             InternalSerializers.create(keyType), InternalSerializers.create(rowType), tempFile.getAbsolutePath())) {
      RocksDBDAO dao = daos.constructed().get(0);
      cache.addRow(wideKey, GenericRowData.of(1));
      verify(dao, never()).writeBatch(any());
      cache.addRow(wideKey, GenericRowData.of(2));
      verify(dao).writeBatch(any());
    }
  }

  @Test
  void testLargeRows() throws Exception {
    RowType keyType = RowType.of(new VarCharType(VarCharType.MAX_LENGTH));
    RowType rowType = RowType.of(new VarCharType(VarCharType.MAX_LENGTH), new IntType());
    String value = String.join("", Collections.nCopies(1024 * 1024, "x"));
    try (RocksDBLookupCache cache = new RocksDBLookupCache(
        InternalSerializers.create(keyType), InternalSerializers.create(rowType), tempFile.getAbsolutePath())) {
      cache.addRow(key("large"), row(value, 1));
      cache.addRow(key("large"), row("tail", 2));
      List<RowData> rows = cache.getRows(key("large"));
      assertEquals(2, rows.size());
      assertEquals(value, rows.get(0).getString(0).toString());
      assertEquals("tail", rows.get(1).getString(0).toString());
    }
  }

  @Test
  void testSupportsRowReuseWithMutatedKeysAndNestedFields() throws Exception {
    RowType keyType = RowType.of(new IntType(), new VarCharType(VarCharType.MAX_LENGTH));
    RowType rowType = RowType.of(
        new IntType(), new VarCharType(VarCharType.MAX_LENGTH), RowType.of(new VarBinaryType(VarBinaryType.MAX_LENGTH)));
    try (RocksDBLookupCache cache = new RocksDBLookupCache(
        InternalSerializers.create(keyType), InternalSerializers.create(rowType), tempFile.getAbsolutePath())) {
      assertTrue(cache.supportsRowReuse());
      byte[] keyBuf = "alpha".getBytes(StandardCharsets.UTF_8);
      byte[] nestedBuf = new byte[] {1, 1, 1, 1};
      GenericRowData reusableKey = GenericRowData.of(1, BinaryStringData.fromBytes(keyBuf));
      GenericRowData reusableNested = GenericRowData.of(nestedBuf);
      GenericRowData reusableRow = GenericRowData.of(1, BinaryStringData.fromBytes(keyBuf), reusableNested);
      cache.addRow(reusableKey, reusableRow);

      Arrays.fill(keyBuf, (byte) 'X');
      Arrays.fill(nestedBuf, (byte) 2);
      reusableKey.setField(0, null);
      reusableKey.setField(1, null);
      reusableRow.setField(0, null);
      reusableRow.setField(1, null);
      cache.addRow(reusableKey, reusableRow);

      Arrays.fill(nestedBuf, (byte) 9);
      reusableKey.setField(0, -1);
      reusableRow.setField(0, -1);

      List<RowData> alphaRows = cache.getRows(GenericRowData.of(1, StringData.fromString("alpha")));
      assertEquals(1, alphaRows.size());
      assertEquals(1, alphaRows.get(0).getInt(0));
      assertEquals("alpha", alphaRows.get(0).getString(1).toString());
      assertArrayEquals(new byte[] {1, 1, 1, 1}, alphaRows.get(0).getRow(2, 1).getBinary(0));

      List<RowData> nullRows = cache.getRows(GenericRowData.of(null, null));
      assertEquals(1, nullRows.size());
      assertTrue(nullRows.get(0).isNullAt(0));
      assertTrue(nullRows.get(0).isNullAt(1));
      assertArrayEquals(new byte[] {2, 2, 2, 2}, nullRows.get(0).getRow(2, 1).getBinary(0));
    }
  }

  private static RowData key(String key) {
    return GenericRowData.of(StringData.fromString(key));
  }

  private static RowData row(String key, int value) {
    return GenericRowData.of(StringData.fromString(key), value);
  }
}
