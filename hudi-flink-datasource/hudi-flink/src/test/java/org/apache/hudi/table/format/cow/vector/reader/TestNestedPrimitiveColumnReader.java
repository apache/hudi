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

package org.apache.hudi.table.format.cow.vector.reader;

import org.apache.hudi.table.format.cow.vector.ParquetDecimalVector;
import org.apache.hudi.table.format.cow.vector.position.LevelDelegation;

import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.columnar.ColumnarRowData;
import org.apache.flink.table.data.columnar.vector.ColumnVector;
import org.apache.flink.table.data.columnar.vector.VectorizedColumnBatch;
import org.apache.flink.table.data.columnar.vector.heap.AbstractHeapVector;
import org.apache.flink.table.data.columnar.vector.writable.WritableColumnVector;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TimeType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Queue;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Checks the leaf values and level streams consumed by the nested row reader. */
class TestNestedPrimitiveColumnReader {

  private static Stream<Arguments> directTypes() {
    return Stream.of(
        Arguments.of(new IntType(), -100_000, 90_000),
        Arguments.of(new BigIntType(), Long.MIN_VALUE, Long.MAX_VALUE),
        Arguments.of(new DateType(), -365, 20_000),
        Arguments.of(new TimeType(3), 0, 86_399_999),
        Arguments.of(new TinyIntType(), -128, 127),
        Arguments.of(new SmallIntType(), -32_768, 32_767),
        Arguments.of(new DecimalType(9, 2), -123_456, 234_567));
  }

  @ParameterizedTest
  @MethodSource("directTypes")
  void readsNonRepeatedValuesAcrossBatches(LogicalType type, long low, long high) throws IOException {
    // Optional parent + optional leaf: 0 = absent parent, 1 = null leaf, 2 = present value.
    DictionaryPage dictionary = new DictionaryPage(plainValues(type, low, high), 2, Encoding.PLAIN);
    DataPage first = page(null, new int[] {2, 0, 2}, Encoding.RLE_DICTIONARY,
        dictionaryIds(1, 0));
    DataPage second = page(null, new int[] {2, 1}, Encoding.PLAIN, plainValues(type, high - 1));
    DataPage third = page(null, new int[] {2, 1, 2}, Encoding.PLAIN, plainValues(type, low + 1, high));
    NestedPrimitiveColumnReader reader = reader(type, false, dictionary, first, second, third);

    // Carry the last dictionary value into the next batch, then look ahead into the first plain page.
    assertBatch(reader, type, 2, new int[3], new int[] {2, 0, 2}, high, null);
    assertBatch(reader, type, 1, new int[2], new int[] {2, 2}, low);
    // This batch spans two pages and leaves a null leaf as the next lookahead.
    assertBatch(reader, type, 3, new int[4], new int[] {2, 1, 2, 1}, high - 1, null, low + 1);
    assertBatch(reader, type, 2, new int[2], new int[] {1, 2}, null, high);

    // With four rows per batch, the first batch switches from dictionary to plain at row four.
    NestedPrimitiveColumnReader mixedReader = reader(type, false, dictionary, first, second, third);
    assertBatch(mixedReader, type, 4, new int[5], new int[] {2, 0, 2, 2, 1}, high, null, low, high - 1);
    assertBatch(mixedReader, type, 4, new int[4], new int[] {1, 2, 1, 2}, null, low + 1, null, high);
  }

  @ParameterizedTest
  @EnumSource(value = Encoding.class, names = {"PLAIN", "RLE_DICTIONARY"})
  void readsFinalValueAfterAllNullBatch(Encoding encoding) throws IOException {
    IntType type = new IntType();
    DictionaryPage dictionary = encoding.usesDictionary()
        ? new DictionaryPage(plainInts(31, 47), 2, Encoding.PLAIN) : null;
    BytesInput values = encoding.usesDictionary() ? dictionaryIds(1) : plainInts(47);
    DataPage data = page(null, new int[] {0, 1, 2}, encoding, values);
    NestedPrimitiveColumnReader reader = reader(type, false, dictionary, data);

    assertBatch(reader, type, 2, new int[3], new int[] {0, 1, 2}, null, null);
    assertBatch(reader, type, 1, new int[1], new int[] {2}, 47);
  }

  @Test
  void readsFinalBigIntAfterAllNullBatch() throws IOException {
    BigIntType type = new BigIntType();
    DataPage first = page(null, new int[] {0, 1}, Encoding.PLAIN, BytesInput.empty());
    DataPage second = page(null, new int[] {2}, Encoding.PLAIN, plainLongs(Long.MAX_VALUE));
    NestedPrimitiveColumnReader reader = reader(type, false, null, first, second);

    assertBatch(reader, type, 2, new int[3], new int[] {0, 1, 2}, null, null);
    assertBatch(reader, type, 1, new int[1], new int[] {2}, Long.MAX_VALUE);
    assertThrows(ParquetDecodingException.class, () -> reader.readAndNewVector(1, null));
  }

  @Test
  void readsNonRepeatedInt32AcrossEmptyPages() throws IOException {
    IntType type = new IntType();
    // V1 prefixes the empty definition-level stream with its length.
    DataPage emptyV1 = new DataPageV1(BytesInput.fromInt(0), 0, Integer.BYTES, null, Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
    DataPage emptyV2 = page(null, new int[0], Encoding.PLAIN, BytesInput.empty());
    DataPage first = page(null, new int[] {2}, Encoding.PLAIN, plainInts(10));
    DataPage second = page(null, new int[] {2}, Encoding.PLAIN, plainInts(37));
    DataPage allNull = page(null, new int[] {1}, Encoding.PLAIN, BytesInput.empty());
    NestedPrimitiveColumnReader reader = reader(type, false, null, emptyV1, first, emptyV2, emptyV1, second, allNull, emptyV2);

    assertBatch(reader, type, 2, new int[3], new int[] {2, 2, 1}, 10, 37);
    assertBatch(reader, type, 1, new int[1], new int[] {1}, (Integer) null);
    assertThrows(ParquetDecodingException.class, () -> reader.readAndNewVector(1, null));
  }

  @Test
  void readsRepeatedRowSpanningEmptyPage() throws IOException {
    IntType type = new IntType();
    DataPage first = page(new int[] {0}, new int[] {2}, Encoding.PLAIN, plainInts(10));
    DataPage empty = page(new int[0], new int[0], Encoding.PLAIN, BytesInput.empty());
    DataPage second = page(new int[] {1, 0}, new int[] {2, 2}, Encoding.PLAIN, plainInts(37, 42));
    NestedPrimitiveColumnReader reader = reader(type, true, null, first, empty, second);

    assertBatch(reader, type, 1, new int[] {0, 1, 0}, new int[] {2, 2, 2}, 10, 37);
    assertBatch(reader, type, 1, new int[] {0}, new int[] {2}, 42);
  }

  @ParameterizedTest
  @MethodSource("directTypes")
  void rejectsEarlyEofBeforeFillingBatch(LogicalType type, long low, long high) throws IOException {
    PageReader pages = mock(PageReader.class);
    when(pages.getTotalValueCount()).thenReturn(6L);
    DataPage data = page(null, new int[] {2, 1, 2}, Encoding.PLAIN, plainValues(type, low, high));
    when(pages.readPage()).thenReturn(data, (DataPage) null);
    NestedPrimitiveColumnReader reader = reader(type, false, pages);

    assertBatch(reader, type, 1, new int[2], new int[] {2, 1}, low);
    assertThrows(ParquetDecodingException.class, () -> reader.readAndNewVector(4, null));
  }

  @Test
  void rejectsPositiveInt32RequestWhenAlreadyAtEof() throws IOException {
    IntType type = new IntType();
    NestedPrimitiveColumnReader empty = reader(type, false, mock(PageReader.class));
    assertThrows(ParquetDecodingException.class, () -> empty.readAndNewVector(1, null));

    NestedPrimitiveColumnReader reader = reader(type, false, null,
        page(null, new int[] {2}, Encoding.PLAIN, plainInts(37)));
    assertBatch(reader, type, 1, new int[1], new int[] {2}, 37);
    assertThrows(ParquetDecodingException.class, () -> reader.readAndNewVector(1, null));
  }

  @Test
  void genericReaderReturnsOnlyDecodedSlotsAtEarlyEof() throws IOException {
    PageReader pages = mock(PageReader.class);
    when(pages.getTotalValueCount()).thenReturn(6L);
    when(pages.readPage()).thenReturn(page(new int[] {0, 1}, new int[] {2, 2}, Encoding.PLAIN, plainInts(10, 37)), (DataPage) null);
    IntType type = new IntType();
    NestedPrimitiveColumnReader reader = reader(type, true, pages);

    assertBatch(reader, type, 4, new int[] {0, 1}, new int[] {2, 2}, 10, 37);
  }

  @ParameterizedTest
  @MethodSource("directTypes")
  void readsPlainV1PageWithNulls(LogicalType type, long low, long high) throws IOException {
    BytesInput definitions = packedInts(2, 0, 2, 1, 2);
    // V1 stores a length-prefixed definition stream before the payload. With max RL 0 the
    // repetition stream occupies no bytes.
    BytesInput bytes = BytesInput.concat(
        BytesInput.fromInt((int) definitions.size()), definitions, plainValues(type, low, high));
    DataPage data = new DataPageV1(bytes, 4, (int) bytes.size(), null, Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
    NestedPrimitiveColumnReader reader = reader(type, false, null, data);

    assertBatch(reader, type, 2, new int[3], new int[] {0, 2, 1}, null, low);
    assertBatch(reader, type, 2, new int[2], new int[] {1, 2}, null, high);
  }

  @ParameterizedTest
  @MethodSource("directTypes")
  void readsAllRepeatedValuesForEachRequestedRow(LogicalType type, long low, long high) throws IOException {
    DataPage data = page(new int[] {0, 1, 0, 0, 1}, new int[] {2, 2, 1, 2, 2},
        Encoding.PLAIN, plainValues(type, low, high, low + 1, high - 1));
    NestedPrimitiveColumnReader reader = reader(type, true, null, data);

    assertBatch(reader, type, 1, new int[] {0, 1, 0}, new int[] {2, 2, 1}, low, high);
    assertBatch(reader, type, 2, new int[] {0, 0, 1}, new int[] {1, 2, 2}, null, low + 1, high - 1);
  }

  private static Stream<Arguments> annotatedInt64Types() {
    return Stream.of(
        Arguments.of(new DecimalType(18, 2), "DECIMAL(18,2)", DecimalData.fromUnscaledLong(12345L, 18, 2)),
        Arguments.of(new TimestampType(3), "TIMESTAMP_MILLIS", TimestampData.fromEpochMillis(12345L)));
  }

  @ParameterizedTest
  @MethodSource("annotatedInt64Types")
  void preservesInt64LogicalConversions(LogicalType type, String annotation, Object expected) throws IOException {
    ColumnDescriptor descriptor = MessageTypeParser.parseMessageType(
        "message root { optional group parent { optional int64 value (" + annotation + "); } }").getColumns().get(0);
    PageReader pages = mock(PageReader.class);
    when(pages.readPage()).thenReturn(page(null, new int[] {2}, Encoding.PLAIN, plainLongs(12345L)), (DataPage) null);
    NestedPrimitiveColumnReader reader =
        new NestedPrimitiveColumnReader(descriptor, pages, true, descriptor.getPrimitiveType(), type);

    ColumnVector vector = reader.readAndNewVector(1, null);
    ColumnarRowData row = new ColumnarRowData(new VectorizedColumnBatch(new ColumnVector[] {vector}));
    assertEquals(expected, RowData.createFieldGetter(type, 0).getFieldOrNull(row));
  }

  private static void assertBatch(NestedPrimitiveColumnReader reader, LogicalType type, int batchSize,
                                  int[] repetitions, int[] definitions, Number... expected) throws IOException {
    WritableColumnVector vector = reader.readAndNewVector(batchSize, null);
    ColumnVector storage = vector instanceof ParquetDecimalVector
        ? ((ParquetDecimalVector) vector).getVector() : vector;
    assertEquals(expected.length, ((AbstractHeapVector) storage).getLen());
    RowData.FieldGetter getter = RowData.createFieldGetter(type, 0);
    ColumnarRowData row = new ColumnarRowData(new VectorizedColumnBatch(new ColumnVector[] {vector}));
    for (int i = 0; i < expected.length; i++) {
      row.setRowId(i);
      Object value = getter.getFieldOrNull(row);
      if (expected[i] == null) {
        assertNull(value);
      } else if (type instanceof DecimalType) {
        BigDecimal decimal = BigDecimal.valueOf(expected[i].longValue(), ((DecimalType) type).getScale());
        assertEquals(decimal, ((DecimalData) value).toBigDecimal());
      } else {
        assertEquals(expected[i].longValue(), ((Number) value).longValue());
      }
    }
    LevelDelegation levels = reader.getLevelDelegation();
    assertArrayEquals(repetitions, levels.getRepetitionLevel());
    assertArrayEquals(definitions, levels.getDefinitionLevel());
  }

  private static NestedPrimitiveColumnReader reader(LogicalType type, boolean repeated,
                                                    DictionaryPage dictionary, DataPage... data) throws IOException {
    PageReader pages = mock(PageReader.class);
    when(pages.readDictionaryPage()).thenReturn(dictionary);
    when(pages.getTotalValueCount()).thenReturn(Arrays.stream(data).mapToLong(DataPage::getValueCount).sum());
    Queue<DataPage> remaining = new ArrayDeque<>(Arrays.asList(data));
    when(pages.readPage()).thenAnswer(invocation -> remaining.poll());
    return reader(type, repeated, pages);
  }

  private static NestedPrimitiveColumnReader reader(LogicalType type, boolean repeated, PageReader pages) throws IOException {
    String leaf = repeated ? "repeated" : "optional";
    String physicalType = type instanceof BigIntType ? "int64" : "int32";
    ColumnDescriptor descriptor = MessageTypeParser.parseMessageType(
        "message root { optional group parent { " + leaf + " " + physicalType + " value; } }").getColumns().get(0);
    return new NestedPrimitiveColumnReader(descriptor, pages, true, descriptor.getPrimitiveType(), type);
  }

  private static DataPage page(int[] repetitions, int[] definitions, Encoding encoding,
                               BytesInput values) throws IOException {
    int rows = repetitions == null ? definitions.length : (int) Arrays.stream(repetitions).filter(r -> r == 0).count();
    int nulls = (int) Arrays.stream(definitions).filter(d -> d < 2).count();
    return DataPageV2.uncompressed(rows, nulls, definitions.length,
        repetitions == null ? BytesInput.empty() : packedInts(1, repetitions),
        packedInts(2, definitions), encoding, values, null);
  }

  private static BytesInput plainValues(LogicalType type, long... values) {
    return type instanceof BigIntType
        ? plainLongs(values) : plainInts(Arrays.stream(values).mapToInt(Math::toIntExact).toArray());
  }

  private static BytesInput plainInts(int... values) {
    return BytesInput.concat(Arrays.stream(values).mapToObj(BytesInput::fromInt).toArray(BytesInput[]::new));
  }

  private static BytesInput plainLongs(long... values) {
    ByteBuffer buffer = ByteBuffer.allocate(values.length * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    buffer.asLongBuffer().put(values);
    return BytesInput.from(buffer.array());
  }

  private static BytesInput dictionaryIds(int... ids) throws IOException {
    // Both dictionaries have two entries, so the bit-width prefix is one.
    return BytesInput.concat(BytesInput.from(new byte[] {1}), packedInts(1, ids));
  }

  private static BytesInput packedInts(int bitWidth, int... values) throws IOException {
    RunLengthBitPackingHybridEncoder encoder =
        new RunLengthBitPackingHybridEncoder(bitWidth, 64, 64, new HeapByteBufferAllocator());
    try {
      for (int value : values) {
        encoder.writeInt(value);
      }
      return BytesInput.copy(encoder.toBytes());
    } finally {
      encoder.close();
    }
  }
}
