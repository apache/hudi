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

package org.apache.hudi.sink.bulk.sort;

import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.generated.NormalizedKeyComputer;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test cases for {@link SortOperatorGen}.
 */
class TestSortOperatorGen {

  @Test
  void testGeneratedRecordComparator() {
    RowType rowType = RowType.of(
        new LogicalType[] {
            new IntType(),
            new VarCharType(),
            new VarBinaryType(),
            new DecimalType(10, 2),
            new TimestampType(3)
        },
        new String[] {"id", "name", "bytes", "amount", "ts"});

    SortOperatorGen sortOperatorGen =
        new SortOperatorGen(rowType, new String[] {"id", "name", "bytes", "amount", "ts"});
    RecordComparator comparator = sortOperatorGen.generateRecordComparator("TestSortComparator")
        .newInstance(Thread.currentThread().getContextClassLoader());

    GenericRowData row1 = row(1, "a", new byte[] {1, 2}, "1.00", 1000);
    GenericRowData row2 = row(1, "a", new byte[] {1, 3}, "1.00", 1000);
    GenericRowData row3 = row(1, "a", new byte[] {1, 3}, "2.00", 1000);
    GenericRowData row4 = row(1, "a", new byte[] {1, 3}, "2.00", 2000);
    GenericRowData nullRow = row(null, "a", new byte[] {1, 3}, "2.00", 2000);

    assertTrue(comparator.compare(row1, row2) < 0);
    assertTrue(comparator.compare(row2, row3) < 0);
    assertTrue(comparator.compare(row3, row4) < 0);
    assertTrue(comparator.compare(nullRow, row1) > 0);
    assertTrue(comparator.compare(row1, nullRow) < 0);
    assertEquals(0, comparator.compare(row4, row4));
  }

  @Test
  void testGeneratedNormalizedKeyComputer() {
    RowType rowType = RowType.of(new LogicalType[] {new IntType()}, new String[] {"id"});
    NormalizedKeyComputer computer = new SortOperatorGen(rowType, new String[] {"id"})
        .generateNormalizedKeyComputer("TestSortComputer")
        .newInstance(Thread.currentThread().getContextClassLoader());
    MemorySegment segment1 = MemorySegmentFactory.wrap(new byte[computer.getNumKeyBytes()]);
    MemorySegment segment2 = MemorySegmentFactory.wrap(new byte[computer.getNumKeyBytes()]);

    computer.putKey(GenericRowData.of(1), segment1, 0);
    computer.putKey(GenericRowData.of(2), segment2, 0);

    assertTrue(computer.getNumKeyBytes() > 1);
    assertTrue(computer.isKeyFullyDetermines());
    assertTrue(computer.compareKey(segment1, 0, segment2, 0) < 0);
  }

  @Test
  void testGeneratedNormalizedKeyComputerWithNullsLast() {
    RowType rowType = RowType.of(new LogicalType[] {new IntType()}, new String[] {"id"});
    NormalizedKeyComputer computer = new SortOperatorGen(rowType, new String[] {"id"})
        .generateNormalizedKeyComputer("TestSortComputer")
        .newInstance(Thread.currentThread().getContextClassLoader());
    MemorySegment segment1 = MemorySegmentFactory.wrap(new byte[computer.getNumKeyBytes()]);
    MemorySegment segment2 = MemorySegmentFactory.wrap(new byte[computer.getNumKeyBytes()]);

    computer.putKey(GenericRowData.of(1), segment1, 0);
    computer.putKey(GenericRowData.of((Object) null), segment2, 0);

    assertTrue(computer.compareKey(segment1, 0, segment2, 0) < 0);
  }

  @Test
  void testStringNormalizedKeyBytes() {
    NormalizedKeyComputer computer = stringKeyComputer();
    byte[] key = new byte[computer.getNumKeyBytes()];
    MemorySegment target = MemorySegmentFactory.wrap(key);

    byte[] bytes = "_abcdefgé_".getBytes(StandardCharsets.UTF_8);
    BinaryStringData slice = spy(BinaryStringData.fromBytes(bytes, 1, bytes.length - 2));
    computer.putKey(GenericRowData.of(slice), target, 0);
    verify(slice, never()).toBytes();
    assertArrayEquals(new byte[] {0, 'a', 'b', 'c', 'd', 'e', 'f', 'g', (byte) 0xc3}, key);

    // Reuse the target so that shorter values must clear the previous prefix.
    computer.putKey(GenericRowData.of(StringData.fromString("a\0b")), target, 0);
    assertArrayEquals(new byte[] {0, 'a', 0, 'b', 0, 0, 0, 0, 0}, key);
    computer.putKey(GenericRowData.of((Object) null), target, 0);
    assertArrayEquals(new byte[] {1, 0, 0, 0, 0, 0, 0, 0, 0}, key);
    Arrays.fill(key, (byte) -1);
    computer.putKey(GenericRowData.of(BinaryStringData.EMPTY_UTF8), target, 0);
    assertArrayEquals(new byte[9], key);

    StringData other = mock(StringData.class);
    when(other.toBytes()).thenReturn("123456789".getBytes(StandardCharsets.UTF_8));
    computer.putKey(GenericRowData.of(other), target, 0);
    assertArrayEquals(new byte[] {0, '1', '2', '3', '4', '5', '6', '7', '8'}, key);
  }

  @Test
  void testStringNormalizedKeyAcrossUnequalSegments() {
    NormalizedKeyComputer computer = stringKeyComputer();
    MemorySegment first = MemorySegmentFactory.wrap("abc".getBytes(StandardCharsets.UTF_8));
    MemorySegment second = MemorySegmentFactory.wrap("defgh".getBytes(StandardCharsets.UTF_8));
    MemorySegment third = MemorySegmentFactory.wrap("ijk".getBytes(StandardCharsets.UTF_8));
    MemorySegment[] segments = {first, second, third};
    MemorySegment key = MemorySegmentFactory.allocateUnpooledSegment(computer.getNumKeyBytes());
    MemorySegment other = MemorySegmentFactory.allocateUnpooledSegment(computer.getNumKeyBytes());
    computer.putKey(GenericRowData.of(StringData.fromString("abcdefhz")), other, 0);

    // Assuming three bytes per segment would read "ij" instead of "gh" or run past the last segment.
    for (BinaryStringData input : Arrays.asList(
        BinaryStringData.fromAddress(segments, 0, 11),
        BinaryStringData.fromAddress(new MemorySegment[] {first, second}, 0, 8))) {
      BinaryStringData value = spy(input);
      computer.putKey(GenericRowData.of(value), key, 0);
      verify(value, never()).toBytes();
      assertArrayEquals(new byte[] {0, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'}, key.getArray());
      assertTrue(computer.compareKey(key, 0, other, 0) < 0);
    }

    // Start inside the second segment and stop before the end of the third.
    computer.putKey(GenericRowData.of(BinaryStringData.fromAddress(segments, 5, 4)), key, 0);
    assertArrayEquals(new byte[] {0, 'f', 'g', 'h', 'i', 0, 0, 0, 0}, key.getArray());
  }

  private static NormalizedKeyComputer stringKeyComputer() {
    RowType rowType = RowType.of(new LogicalType[] {VarCharType.STRING_TYPE}, new String[] {"name"});
    return new SortOperatorGen(rowType, new String[] {"name"})
        .generateNormalizedKeyComputer("TestSortComputer")
        .newInstance(Thread.currentThread().getContextClassLoader());
  }

  @Test
  void testCompositeKeyReadsOnlyRemainingStringPrefixAcrossSegments() {
    String[] fields = {"id", "name"};
    RowType rowType = RowType.of(new LogicalType[] {new BigIntType(), new CharType(10)}, fields);
    SortOperatorGen generator = new SortOperatorGen(rowType, fields);
    ClassLoader loader = Thread.currentThread().getContextClassLoader();
    NormalizedKeyComputer computer = generator.generateNormalizedKeyComputer("TestSortComputer").newInstance(loader);
    RecordComparator comparator = generator.generateRecordComparator("TestSortComparator").newInstance(loader);

    // The string starts in the second fixed-size page. BIGINT and the two null markers leave
    // six bytes, ending inside the two-byte UTF-8 character on the third page.
    MemorySegment[] segments = {
        MemorySegmentFactory.wrap("____".getBytes(StandardCharsets.UTF_8)),
        MemorySegmentFactory.wrap("_abc".getBytes(StandardCharsets.UTF_8)),
        MemorySegmentFactory.wrap("deé".getBytes(StandardCharsets.UTF_8)),
        MemorySegmentFactory.wrap("tail".getBytes(StandardCharsets.UTF_8))
    };
    BinaryStringData value = spy(BinaryStringData.fromAddress(segments, 5, 11));
    GenericRowData row1 = GenericRowData.of(0L, value);
    GenericRowData row2 = GenericRowData.of(0L, StringData.fromString("abcdeètail"));
    MemorySegment keys = MemorySegmentFactory.wrap(new byte[32]);
    assertEquals(16, computer.getNumKeyBytes());
    computer.putKey(row1, keys, 0);
    computer.putKey(row2, keys, 16);

    verify(value, never()).toBytes();
    assertArrayEquals(new byte[] {'a', 'b', 'c', 'd', 'e', (byte) 0xc3}, Arrays.copyOfRange(keys.getArray(), 10, 16));
    assertFalse(computer.isKeyFullyDetermines());
    assertEquals(0, computer.compareKey(keys, 0, keys, 16));
    assertTrue(comparator.compare(row1, row2) > 0);
  }

  @Test
  void testGeneratedNormalizedKeyComputerStopsAfterVariableLengthPrefix() {
    RowType rowType = RowType.of(
        new LogicalType[] {new VarCharType(), new IntType()},
        new String[] {"name", "id"});
    NormalizedKeyComputer computer = new SortOperatorGen(rowType, new String[] {"name", "id"})
        .generateNormalizedKeyComputer("TestSortComputer")
        .newInstance(Thread.currentThread().getContextClassLoader());
    MemorySegment segment1 = MemorySegmentFactory.wrap(new byte[computer.getNumKeyBytes()]);
    MemorySegment segment2 = MemorySegmentFactory.wrap(new byte[computer.getNumKeyBytes()]);

    computer.putKey(GenericRowData.of(StringData.fromString("abcdefghx"), 2), segment1, 0);
    computer.putKey(GenericRowData.of(StringData.fromString("abcdefghy"), 1), segment2, 0);

    assertFalse(computer.isKeyFullyDetermines());
    assertEquals(0, computer.compareKey(segment1, 0, segment2, 0));
  }

  @Test
  void testRejectsFieldTheSorterCannotOrder() {
    // ROW, ARRAY and MAP fall to compareExpression's fallback, whose compareValues takes only byte[] and
    // Comparable; BinaryRowData, BinaryArrayData and BinaryMapData are neither, so the sort would fail per
    // record. The constructor rejects such a field by name instead.
    RowType rowType = RowType.of(
        new LogicalType[] {
            new IntType(),
            RowType.of(new LogicalType[] {new IntType()}, new String[] {"f0"}),
            new ArrayType(new IntType()),
            new MapType(new VarCharType(), new IntType())
        },
        new String[] {"id", "f_row", "f_array", "f_map"});

    for (String field : new String[] {"f_row", "f_array", "f_map"}) {
      IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
          () -> new SortOperatorGen(rowType, new String[] {"id", field}));
      assertTrue(failure.getMessage().contains("'" + field + "'"),
          "The error must name the unsortable field, got: " + failure.getMessage());
    }
    assertFalse(SortOperatorGen.isSortable(new MapType(new VarCharType(), new IntType())));
    assertTrue(SortOperatorGen.isSortable(new IntType()));
    // The sortable field next to them is still accepted
    new SortOperatorGen(rowType, new String[] {"id"});
  }

  private static GenericRowData row(Integer id, String name, byte[] bytes, String amount, long timestampMillis) {
    return GenericRowData.of(
        id,
        StringData.fromString(name),
        bytes,
        DecimalData.fromBigDecimal(new BigDecimal(amount), 10, 2),
        TimestampData.fromEpochMillis(timestampMillis));
  }
}
