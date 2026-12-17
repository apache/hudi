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

package org.apache.hudi.io.storage.row.parquet;

import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchema.Vector.VectorElementType;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.io.storage.row.RowDataParquetWriteSupport;
import org.apache.hudi.util.HoodieSchemaConverter;

import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestParquetRowDataWriter {

  @Test
  void testWriteDecimalWithWidthFromHoodieSchema() {
    HoodieSchema schema = HoodieSchema.parse(
        "{\"type\":\"record\",\"name\":\"rec\",\"fields\":["
            + "{\"name\":\"large_fixed\",\"type\":{\"type\":\"fixed\",\"name\":\"large_fixed_type\","
            + "\"size\":10,\"logicalType\":\"decimal\",\"precision\":20,\"scale\":2}},"
            + "{\"name\":\"small_fixed\",\"type\":{\"type\":\"fixed\",\"name\":\"small_fixed_type\","
            + "\"size\":10,\"logicalType\":\"decimal\",\"precision\":10,\"scale\":2}},"
            + "{\"name\":\"bytes_decimal\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\","
            + "\"precision\":20,\"scale\":2}}]}");
    BigDecimal largeValue = new BigDecimal("123456789.12");
    BigDecimal smallValue = new BigDecimal("-12.34");
    BigDecimal bytesValue = new BigDecimal("223456789.34");
    GenericRowData row = GenericRowData.of(
        DecimalData.fromBigDecimal(largeValue, 20, 2),
        DecimalData.fromBigDecimal(smallValue, 10, 2),
        DecimalData.fromBigDecimal(bytesValue, 20, 2));
    RecordConsumer consumer = mock(RecordConsumer.class);

    new ParquetRowDataWriter(consumer, true, schema).write(row);

    ArgumentCaptor<Binary> binaryCaptor = ArgumentCaptor.forClass(Binary.class);
    verify(consumer, times(3)).addBinary(binaryCaptor.capture());
    assertArrayEquals(signExtend(largeValue.unscaledValue().toByteArray(), 10),
        binaryCaptor.getAllValues().get(0).getBytes());
    assertArrayEquals(signExtend(smallValue.unscaledValue().toByteArray(), 10),
        binaryCaptor.getAllValues().get(1).getBytes());
    assertArrayEquals(signExtend(bytesValue.unscaledValue().toByteArray(), 9),
        binaryCaptor.getAllValues().get(2).getBytes());
  }

  @Test
  void testWritePrimitiveNestedArrayMapDecimalAndTimestampValues() {
    RowType rowType = (RowType) DataTypes.ROW(
        DataTypes.FIELD("text", DataTypes.STRING()),
        DataTypes.FIELD("flag", DataTypes.BOOLEAN()),
        DataTypes.FIELD("bytes", DataTypes.BYTES()),
        DataTypes.FIELD("tiny", DataTypes.TINYINT()),
        DataTypes.FIELD("small", DataTypes.SMALLINT()),
        DataTypes.FIELD("number", DataTypes.INT()),
        DataTypes.FIELD("big", DataTypes.BIGINT()),
        DataTypes.FIELD("ratio", DataTypes.FLOAT()),
        DataTypes.FIELD("score", DataTypes.DOUBLE()),
        DataTypes.FIELD("day", DataTypes.DATE()),
        DataTypes.FIELD("time", DataTypes.TIME(3)),
        DataTypes.FIELD("small_decimal", DataTypes.DECIMAL(10, 2)),
        DataTypes.FIELD("large_decimal", DataTypes.DECIMAL(30, 4)),
        DataTypes.FIELD("timestamp3", DataTypes.TIMESTAMP(3)),
        DataTypes.FIELD("timestamp6", DataTypes.TIMESTAMP_LTZ(6)),
        DataTypes.FIELD("items", DataTypes.ARRAY(DataTypes.STRING())),
        DataTypes.FIELD("empty_items", DataTypes.ARRAY(DataTypes.INT())),
        DataTypes.FIELD("attributes", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())),
        DataTypes.FIELD("nested", DataTypes.ROW(
            DataTypes.FIELD("id", DataTypes.BIGINT()),
            DataTypes.FIELD("label", DataTypes.STRING()),
            DataTypes.FIELD("optional", DataTypes.INT()))),
        DataTypes.FIELD("null_field", DataTypes.STRING()))
        .notNull().getLogicalType();
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(rowType, "writer_record");

    Map<Object, Object> attributes = new LinkedHashMap<>();
    attributes.put(StringData.fromString("present"), 1);
    attributes.put(StringData.fromString("missing"), null);
    GenericRowData row = GenericRowData.of(
        StringData.fromString("hello"), true, new byte[] {1, 2},
        3, 4, 5, 6L, 7.5f, 8.25d, 9, 10,
        DecimalData.fromBigDecimal(new BigDecimal("12.34"), 10, 2),
        DecimalData.fromBigDecimal(new BigDecimal("12345678901234567890.1234"), 30, 4),
        TimestampData.fromInstant(Instant.parse("2025-02-03T04:05:06.123Z")),
        TimestampData.fromInstant(Instant.parse("2025-02-03T04:05:06.123456Z")),
        new GenericArrayData(new Object[] {StringData.fromString("a"), null, StringData.fromString("c")}),
        new GenericArrayData(new int[0]),
        new GenericMapData(attributes),
        GenericRowData.of(99L, StringData.fromString("nested"), null),
        null);

    RecordConsumer consumer = mock(RecordConsumer.class);
    new ParquetRowDataWriter(consumer, true, schema).write(row);

    verify(consumer).startMessage();
    verify(consumer).endMessage();
    verify(consumer, atLeastOnce()).startField(any(String.class), anyInt());
    verify(consumer, atLeastOnce()).addBoolean(true);
    verify(consumer, atLeastOnce()).addInteger(5);
    verify(consumer, atLeastOnce()).addLong(6L);
    verify(consumer, atLeastOnce()).addFloat(7.5f);
    verify(consumer, atLeastOnce()).addDouble(8.25d);
    verify(consumer, atLeastOnce()).addBinary(any());
    verify(consumer, atLeastOnce()).startGroup();
    verify(consumer, atLeastOnce()).endGroup();
    verify(consumer, never()).startField(eq("null_field"), anyInt());
  }

  @Test
  void testNonUtcTimestampWriter() {
    RowType rowType = (RowType) DataTypes.ROW(
        DataTypes.FIELD("timestamp3", DataTypes.TIMESTAMP(3)),
        DataTypes.FIELD("timestamp6", DataTypes.TIMESTAMP(6))).notNull().getLogicalType();
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(rowType, "timestamps");
    GenericRowData row = GenericRowData.of(
        TimestampData.fromInstant(Instant.parse("2025-02-03T04:05:06.123Z")),
        TimestampData.fromInstant(Instant.parse("2025-02-03T04:05:06.123456Z")));
    RecordConsumer consumer = mock(RecordConsumer.class);

    new ParquetRowDataWriter(consumer, false, schema).write(row);

    verify(consumer, times(2)).addLong(anyLong());
  }

  @Test
  void testArrayElementWritersForPrimitiveAndComplexTypes() {
    RowType rowType = (RowType) DataTypes.ROW(
        DataTypes.FIELD("booleans", DataTypes.ARRAY(DataTypes.BOOLEAN())),
        DataTypes.FIELD("longs", DataTypes.ARRAY(DataTypes.BIGINT())),
        DataTypes.FIELD("floats", DataTypes.ARRAY(DataTypes.FLOAT())),
        DataTypes.FIELD("doubles", DataTypes.ARRAY(DataTypes.DOUBLE())),
        DataTypes.FIELD("binaries", DataTypes.ARRAY(DataTypes.BYTES())),
        DataTypes.FIELD("small_decimals", DataTypes.ARRAY(DataTypes.DECIMAL(10, 2))),
        DataTypes.FIELD("large_decimals", DataTypes.ARRAY(DataTypes.DECIMAL(30, 4))),
        DataTypes.FIELD("timestamps", DataTypes.ARRAY(DataTypes.TIMESTAMP(6))),
        DataTypes.FIELD("nested_arrays", DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT()))),
        DataTypes.FIELD("maps", DataTypes.ARRAY(
            DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))),
        DataTypes.FIELD("rows", DataTypes.ARRAY(DataTypes.ROW(
            DataTypes.FIELD("id", DataTypes.BIGINT()),
            DataTypes.FIELD("name", DataTypes.STRING()))))).notNull().getLogicalType();
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(rowType, "array_elements");
    Map<Object, Object> map = new LinkedHashMap<>();
    map.put(StringData.fromString("key"), 1);
    GenericRowData row = GenericRowData.of(
        new GenericArrayData(new boolean[] {true, false}),
        new GenericArrayData(new long[] {1L, 2L}),
        new GenericArrayData(new float[] {1.5f, 2.5f}),
        new GenericArrayData(new double[] {3.5d, 4.5d}),
        new GenericArrayData(new Object[] {new byte[] {1}, new byte[] {2}}),
        new GenericArrayData(new Object[] {
            DecimalData.fromBigDecimal(new BigDecimal("12.34"), 10, 2)}),
        new GenericArrayData(new Object[] {
            DecimalData.fromBigDecimal(new BigDecimal("12345678901234567890.1234"), 30, 4)}),
        new GenericArrayData(new Object[] {
            TimestampData.fromInstant(Instant.parse("2025-02-03T04:05:06.123456Z"))}),
        new GenericArrayData(new Object[] {new GenericArrayData(new int[] {1, 2})}),
        new GenericArrayData(new Object[] {new GenericMapData(map)}),
        new GenericArrayData(new Object[] {
            GenericRowData.of(1L, StringData.fromString("nested"))}));
    RecordConsumer consumer = mock(RecordConsumer.class);

    new ParquetRowDataWriter(consumer, true, schema).write(row);

    verify(consumer, atLeastOnce()).addBoolean(true);
    verify(consumer, atLeastOnce()).addLong(1L);
    verify(consumer, atLeastOnce()).addFloat(1.5f);
    verify(consumer, atLeastOnce()).addDouble(3.5d);
    verify(consumer, atLeastOnce()).addBinary(any());
  }

  @ParameterizedTest
  @CsvSource({"PARQUET_1_0, false", "PARQUET_1_0, true", "PARQUET_2_0, false", "PARQUET_2_0, true"})
  void testWriteConsecutiveVectors(WriterVersion version, boolean dictionary, @TempDir File dir) throws IOException {
    VectorElementType[] types = VectorElementType.values();
    HoodieSchema schema = HoodieSchema.createRecord("vectors", null, null, Arrays.stream(types)
        .map(type -> HoodieSchemaField.of(type.name(), HoodieSchema.createVector(2, type)))
        .collect(Collectors.toList()));
    Configuration conf = new Configuration();
    Path path = new Path(dir.getPath(), "vectors.parquet");
    // Alternate two values per column, often enough that a PARQUET_2_0 dictionary beats plain encoding.
    int rows = 64;
    try (ParquetWriter<RowData> writer = new RowDataParquetWriterBuilder(path, conf, schema)
        .withWriterVersion(version).withDictionaryEncoding(dictionary).build()) {
      for (int i = 0; i < rows; i++) {
        int value = 1 + i % 2;
        writer.write(GenericRowData.of(Arrays.stream(types).map(type -> vectorData(type, value)).toArray()));
      }
    }

    // PARQUET_1_0 never dictionary-encodes FIXED_LEN_BYTE_ARRAY, so only PARQUET_2_0 exercises the dictionary.
    boolean dictionaryEncoded = dictionary && version == WriterVersion.PARQUET_2_0;
    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
      for (ColumnChunkMetaData column : reader.getFooter().getBlocks().get(0).getColumns()) {
        String name = column.getPath().toDotString();
        assertEquals(dictionaryEncoded, column.getEncodingStats().hasDictionaryEncodedPages(), name);
        // Statistics holding the reused bytes would collapse min and max onto the last value written.
        assertNotEquals(column.getStatistics().genericGetMin(), column.getStatistics().genericGetMax(), name);
      }
    }
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).withConf(conf).build()) {
      for (int i = 0; i < rows; i++) {
        Group row = reader.read();
        for (VectorElementType type : types) {
          assertArrayEquals(vectorBytes(type, 1 + i % 2), row.getBinary(type.name(), 0).getBytes(), type.name());
        }
      }
      assertNull(reader.read());
    }
  }

  @Test
  void testVectorWriterReusesBinaryAcrossRows() {
    HoodieSchema schema = HoodieSchema.createRecord("vectors", null, null,
        Collections.singletonList(HoodieSchemaField.of("vector", HoodieSchema.createVector(2))));
    RecordConsumer consumer = mock(RecordConsumer.class);
    ParquetRowDataWriter writer = new ParquetRowDataWriter(consumer, true, schema);

    writer.write(GenericRowData.of(vectorData(VectorElementType.FLOAT, 1)));
    writer.write(GenericRowData.of(vectorData(VectorElementType.FLOAT, 2)));

    ArgumentCaptor<Binary> binaryCaptor = ArgumentCaptor.forClass(Binary.class);
    verify(consumer, times(2)).addBinary(binaryCaptor.capture());
    assertSame(binaryCaptor.getAllValues().get(0), binaryCaptor.getAllValues().get(1));
  }

  @Test
  void testVectorWriterRejectsWrongDimension() {
    HoodieSchema schema = HoodieSchema.createRecord("vectors", null, null,
        Collections.singletonList(HoodieSchemaField.of("vector", HoodieSchema.createVector(2))));
    RecordConsumer consumer = mock(RecordConsumer.class);
    ParquetRowDataWriter writer = new ParquetRowDataWriter(consumer, true, schema);

    writer.write(GenericRowData.of(new GenericArrayData(new float[] {1.0f, 2.0f})));
    assertThrows(IllegalArgumentException.class,
        () -> writer.write(GenericRowData.of(new GenericArrayData(new float[] {1.0f}))));
    // A rejected vector must not resend the previous value left in the reused buffer.
    verify(consumer, times(1)).addBinary(any());
  }

  @Test
  void testWriteStringSlicesAvoidsPayloadCopyAndMarksReused() {
    HoodieSchema schema = stringAndArraySchema();
    RecordConsumer consumer = mock(RecordConsumer.class);
    ParquetRowDataWriter writer = new ParquetRowDataWriter(consumer, true, schema);

    byte[] shared = new byte[64];
    Arrays.fill(shared, (byte) 'X');
    byte[] alpha = "alpha".getBytes(StandardCharsets.UTF_8);
    byte[] cafe = "café".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(alpha, 0, shared, 16, alpha.length);
    System.arraycopy(cafe, 0, shared, 32, cafe.length);
    MemorySegment[] sharedSegments = new MemorySegment[] {MemorySegmentFactory.wrap(shared)};

    byte[] seg0 = new byte[16];
    byte[] seg1 = new byte[16];
    byte[] bravo = "bravo".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(bravo, 0, seg1, 4, bravo.length);
    MemorySegment[] multiSegments = new MemorySegment[] {
        MemorySegmentFactory.wrap(seg0), MemorySegmentFactory.wrap(seg1)};

    byte[] whole = "whole".getBytes(StandardCharsets.UTF_8);

    writer.write(GenericRowData.of(
        BinaryStringData.fromAddress(sharedSegments, 16, alpha.length),
        new GenericArrayData(new Object[] {
            BinaryStringData.fromAddress(sharedSegments, 32, cafe.length),
            BinaryStringData.fromAddress(multiSegments, 20, bravo.length),
            BinaryStringData.fromAddress(sharedSegments, 16, 0),
            BinaryStringData.fromAddress(sharedSegments, shared.length, 0),
            BinaryStringData.EMPTY_UTF8,
            StringData.fromBytes(whole)
        })));

    ArgumentCaptor<Binary> binaryCaptor = ArgumentCaptor.forClass(Binary.class);
    verify(consumer, times(7)).addBinary(binaryCaptor.capture());
    List<Binary> captured = binaryCaptor.getAllValues();
    for (Binary binary : captured) {
      assertTrue(binary.isBackingBytesReused());
    }
    assertEquals("alpha", captured.get(0).toStringUsingUTF8());
    assertEquals("café", captured.get(1).toStringUsingUTF8());
    assertEquals("bravo", captured.get(2).toStringUsingUTF8());
    assertEquals("", captured.get(3).toStringUsingUTF8());
    assertEquals("", captured.get(4).toStringUsingUTF8());
    assertEquals("", captured.get(5).toStringUsingUTF8());
    assertEquals("whole", captured.get(6).toStringUsingUTF8());
    assertSame(whole, captured.get(6).getBytesUnsafe());

    // Mutating the backing heap arrays after write must reflect in captured Binaries, proving zero payload copy.
    byte[] omega = "omega".getBytes(StandardCharsets.UTF_8);
    byte[] theta = "theta".getBytes(StandardCharsets.UTF_8);
    byte[] tango = "tango".getBytes(StandardCharsets.UTF_8);
    byte[] after = "after".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(omega, 0, shared, 16, omega.length);
    System.arraycopy(theta, 0, shared, 32, theta.length);
    System.arraycopy(tango, 0, seg1, 4, tango.length);
    System.arraycopy(after, 0, whole, 0, after.length);

    assertEquals("omega", captured.get(0).toStringUsingUTF8());
    assertEquals("theta", captured.get(1).toStringUsingUTF8());
    assertEquals("tango", captured.get(2).toStringUsingUTF8());
    assertEquals("after", captured.get(6).toStringUsingUTF8());
  }

  @Test
  void testStringFallbackSkipsPrecedingSegmentsOnlyOnce() {
    RecordConsumer consumer = mock(RecordConsumer.class);
    ParquetRowDataWriter writer = new ParquetRowDataWriter(consumer, true, stringAndArraySchema());
    MemorySegment prefix = mock(MemorySegment.class);
    when(prefix.size()).thenReturn(8);
    MemorySegment offHeap = MemorySegmentFactory.wrapOffHeapMemory(ByteBuffer.allocateDirect(5));
    offHeap.put(0, "abcde".getBytes(StandardCharsets.UTF_8));
    byte[] middle = "fg".getBytes(StandardCharsets.UTF_8);
    byte[] tail = "hij".getBytes(StandardCharsets.UTF_8);
    MemorySegment[] segments = {prefix, offHeap, MemorySegmentFactory.wrap(middle), MemorySegmentFactory.wrap(tail)};

    writer.write(GenericRowData.of(
        BinaryStringData.fromAddress(segments, 8, 3),
        new GenericArrayData(new Object[] {
            BinaryStringData.fromAddress(segments, 11, 5),
            BinaryStringData.fromAddress(segments, 15, 3)
        })));

    // Each lookup skips the prefix once, even when the payload needs copying.
    verify(prefix, times(3)).size();
    ArgumentCaptor<Binary> values = ArgumentCaptor.forClass(Binary.class);
    verify(consumer, times(3)).addBinary(values.capture());
    offHeap.put(0, "!!!!!".getBytes(StandardCharsets.UTF_8));
    Arrays.fill(middle, (byte) '!');
    tail[0] = 'H';
    assertEquals("abc", values.getAllValues().get(0).toStringUsingUTF8());
    assertEquals("defgh", values.getAllValues().get(1).toStringUsingUTF8());
    assertEquals("Hij", values.getAllValues().get(2).toStringUsingUTF8());
  }

  @Test
  void testWriteStringFallsBackForUnsupportedOffHeapSpanningAndFreedSegments() {
    HoodieSchema schema = stringAndArraySchema();
    RecordConsumer consumer = mock(RecordConsumer.class);
    ParquetRowDataWriter writer = new ParquetRowDataWriter(consumer, true, schema);

    StringData customRow = customStringData("custom-row");
    StringData customElement = customStringData("custom-elem");

    MemorySegment offHeap = MemorySegmentFactory.wrapOffHeapMemory(ByteBuffer.allocateDirect(32));
    byte[] offHeapBytes = "offheap-λ".getBytes(StandardCharsets.UTF_8);
    offHeap.put(6, offHeapBytes, 0, offHeapBytes.length);
    BinaryStringData offHeapString = BinaryStringData.fromAddress(
        new MemorySegment[] {offHeap}, 6, offHeapBytes.length);

    byte[] spanSeg0 = new byte[8];
    byte[] spanSeg1 = new byte[16];
    byte[] spanningBytes = "span-边界".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(spanningBytes, 0, spanSeg0, 5, 3);
    System.arraycopy(spanningBytes, 3, spanSeg1, 0, spanningBytes.length - 3);
    BinaryStringData spanningString = BinaryStringData.fromAddress(
        new MemorySegment[] {MemorySegmentFactory.wrap(spanSeg0), MemorySegmentFactory.wrap(spanSeg1)},
        5, spanningBytes.length);

    writer.write(GenericRowData.of(
        customRow,
        new GenericArrayData(new Object[] {customElement, offHeapString, spanningString})));

    ArgumentCaptor<Binary> binaryCaptor = ArgumentCaptor.forClass(Binary.class);
    verify(consumer, times(4)).addBinary(binaryCaptor.capture());
    List<Binary> captured = binaryCaptor.getAllValues();

    // Mutate off-heap and spanning sources after write to verify fallback copied their bytes.
    for (int i = 0; i < offHeapBytes.length; i++) {
      offHeap.put(6 + i, (byte) '!');
    }
    Arrays.fill(spanSeg0, (byte) '!');
    Arrays.fill(spanSeg1, (byte) '!');

    for (Binary binary : captured) {
      assertTrue(binary.isBackingBytesReused());
    }
    assertEquals("custom-row", captured.get(0).toStringUsingUTF8());
    assertEquals("custom-elem", captured.get(1).toStringUsingUTF8());
    assertEquals("offheap-λ", captured.get(2).toStringUsingUTF8());
    assertEquals("span-边界", captured.get(3).toStringUsingUTF8());

    MemorySegment freedSegment = MemorySegmentFactory.wrap(new byte[32]);
    freedSegment.free();
    BinaryStringData freedSlice = BinaryStringData.fromAddress(new MemorySegment[] {freedSegment}, 8, 4);
    assertThrows(IllegalStateException.class, () -> writer.write(GenericRowData.of(freedSlice, null)));
  }

  @ParameterizedTest
  @CsvSource({"PARQUET_1_0, false", "PARQUET_1_0, true", "PARQUET_2_0, false", "PARQUET_2_0, true"})
  void testWriteStringSlicesRoundTripWithReusedSegment(WriterVersion version, boolean dictionary, @TempDir File dir)
      throws IOException {
    HoodieSchema schema = stringAndArraySchema();
    Configuration conf = new Configuration();
    Path path = new Path(dir.getPath(), "strings.parquet");

    byte[] shared = new byte[128];
    MemorySegment[] sharedSegments = new MemorySegment[] {MemorySegmentFactory.wrap(shared)};
    String[] sliceValues = new String[] {"", "alpha", "café-数据🚀", "zeta", "数据🚀"};
    int[] sliceOffsets = new int[] {16, 17, 19, 23, 29};

    byte[] secondSeg0 = new byte[16];
    byte[] secondSeg1 = new byte[32];
    byte[] secondSegBytes = "second-seg".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(secondSegBytes, 0, secondSeg1, 5, secondSegBytes.length);
    BinaryStringData secondSegString = BinaryStringData.fromAddress(
        new MemorySegment[] {MemorySegmentFactory.wrap(secondSeg0), MemorySegmentFactory.wrap(secondSeg1)},
        21, secondSegBytes.length);

    byte[] spanSeg0 = new byte[8];
    byte[] spanSeg1 = new byte[24];
    byte[] spanBytes = "span-边界-end".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(spanBytes, 0, spanSeg0, 5, 3);
    System.arraycopy(spanBytes, 3, spanSeg1, 0, spanBytes.length - 3);
    BinaryStringData spanningString = BinaryStringData.fromAddress(
        new MemorySegment[] {MemorySegmentFactory.wrap(spanSeg0), MemorySegmentFactory.wrap(spanSeg1)},
        5, spanBytes.length);

    MemorySegment offHeap = MemorySegmentFactory.wrapOffHeapMemory(ByteBuffer.allocateDirect(32));
    byte[] offHeapBytes = "offheap-λ".getBytes(StandardCharsets.UTF_8);
    offHeap.put(6, offHeapBytes, 0, offHeapBytes.length);
    BinaryStringData offHeapString = BinaryStringData.fromAddress(
        new MemorySegment[] {offHeap}, 6, offHeapBytes.length);

    List<String> expectedRows = new ArrayList<>();
    List<List<String>> expectedArrays = new ArrayList<>();

    try (ParquetWriter<RowData> writer = new RowDataParquetWriterBuilder(path, conf, schema)
        .withWriterVersion(version).withDictionaryEncoding(dictionary).build()) {
      for (int i = 0; i < 40; i++) {
        Arrays.fill(shared, (byte) 'Z');
        int rowIdx = i % sliceValues.length;
        int arrIdx = (i + 1) % sliceValues.length;
        String rowExpected = sliceValues[rowIdx];
        String arrExpected = sliceValues[arrIdx];
        BinaryStringData rowSlice = writeSlice(shared, sharedSegments, sliceOffsets[rowIdx], rowExpected);
        BinaryStringData arrSlice = writeSlice(shared, sharedSegments, 64 + sliceOffsets[arrIdx], arrExpected);
        writer.write(GenericRowData.of(
            rowSlice,
            new GenericArrayData(new Object[] {arrSlice, i % 4 == 0 ? null : rowSlice})));
        expectedRows.add(rowExpected);
        expectedArrays.add(Arrays.asList(arrExpected, i % 4 == 0 ? null : rowExpected));
      }

      writer.write(GenericRowData.of(null, null));
      expectedRows.add(null);
      expectedArrays.add(null);

      writer.write(GenericRowData.of(StringData.fromString("gamma"), new GenericArrayData(new Object[0])));
      expectedRows.add("gamma");
      expectedArrays.add(Collections.emptyList());

      writer.write(GenericRowData.of(
          secondSegString,
          new GenericArrayData(new Object[] {offHeapString, spanningString, customStringData("custom")})));
      expectedRows.add("second-seg");
      expectedArrays.add(Arrays.asList("offheap-λ", "span-边界-end", "custom"));

      writer.write(GenericRowData.of(offHeapString, new GenericArrayData(new Object[] {secondSegString})));
      expectedRows.add("offheap-λ");
      expectedArrays.add(Collections.singletonList("second-seg"));

      writer.write(GenericRowData.of(spanningString, new GenericArrayData(new Object[] {StringData.fromString("gamma")})));
      expectedRows.add("span-边界-end");
      expectedArrays.add(Collections.singletonList("gamma"));

      // Overwrite all reused backing segments before close so uncopied dictionary or stats entries would be corrupted.
      Arrays.fill(shared, (byte) '!');
      Arrays.fill(secondSeg1, (byte) '!');
      Arrays.fill(spanSeg0, (byte) '!');
      Arrays.fill(spanSeg1, (byte) '!');
      for (int i = 0; i < offHeapBytes.length; i++) {
        offHeap.put(6 + i, (byte) '!');
      }
    }

    assertDictionaryAndStatistics(path, conf, dictionary, expectedRows, expectedArrays);
    assertStringRows(path, conf, expectedRows, expectedArrays);
  }

  private static void assertDictionaryAndStatistics(
      Path path, Configuration conf, boolean dictionary, List<String> expectedRows, List<List<String>> expectedArrays)
      throws IOException {
    Set<String> expectedRowDistinct = expectedRows.stream().filter(Objects::nonNull).collect(Collectors.toSet());
    Set<String> expectedArrDistinct = expectedArrays.stream()
        .filter(Objects::nonNull)
        .flatMap(List::stream)
        .filter(Objects::nonNull)
        .collect(Collectors.toSet());

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
      MessageType parquetSchema = reader.getFooter().getFileMetaData().getSchema();
      PageReadStore rowGroup = reader.readNextRowGroup();
      assertNotNull(rowGroup);
      for (ColumnChunkMetaData column : reader.getFooter().getBlocks().get(0).getColumns()) {
        String name = column.getPath().toDotString();
        Set<String> expectedDistinct = "row_str".equals(name) ? expectedRowDistinct : expectedArrDistinct;
        Binary expectedMin = expectedDistinct.stream().map(Binary::fromString).min(Comparator.naturalOrder()).get();
        Binary expectedMax = expectedDistinct.stream().map(Binary::fromString).max(Comparator.naturalOrder()).get();

        assertEquals(dictionary, column.getEncodingStats().hasDictionaryEncodedPages(), name);
        assertEquals(expectedMin, column.getStatistics().genericGetMin(), name);
        assertEquals(expectedMax, column.getStatistics().genericGetMax(), name);

        ColumnDescriptor descriptor = parquetSchema.getColumnDescription(column.getPath().toArray());
        DictionaryPage dictionaryPage = rowGroup.getPageReader(descriptor).readDictionaryPage();
        if (dictionary) {
          assertNotNull(dictionaryPage, name);
          Dictionary dict = dictionaryPage.getEncoding().initDictionary(descriptor, dictionaryPage);
          Set<String> actualDict = new HashSet<>();
          for (int id = 0; id <= dict.getMaxId(); id++) {
            actualDict.add(dict.decodeToBinary(id).toStringUsingUTF8());
          }
          assertEquals(expectedDistinct, actualDict, name);
        } else {
          assertNull(dictionaryPage, name);
        }
      }
    }
  }

  private static void assertStringRows(
      Path path, Configuration conf, List<String> expectedRows, List<List<String>> expectedArrays) throws IOException {
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).withConf(conf).build()) {
      for (int i = 0; i < expectedRows.size(); i++) {
        Group row = reader.read();
        assertNotNull(row);
        String expectedRow = expectedRows.get(i);
        if (expectedRow == null) {
          assertEquals(0, row.getFieldRepetitionCount("row_str"));
        } else {
          assertEquals(expectedRow, row.getBinary("row_str", 0).toStringUsingUTF8());
        }

        List<String> expectedArray = expectedArrays.get(i);
        if (expectedArray == null) {
          assertEquals(0, row.getFieldRepetitionCount("arr_str"));
        } else {
          Group arrayGroup = row.getGroup("arr_str", 0);
          assertEquals(expectedArray.size(), arrayGroup.getFieldRepetitionCount("list"));
          for (int j = 0; j < expectedArray.size(); j++) {
            Group elementGroup = arrayGroup.getGroup("list", j);
            String expectedElement = expectedArray.get(j);
            if (expectedElement == null) {
              assertEquals(0, elementGroup.getFieldRepetitionCount("element"));
            } else {
              assertEquals(expectedElement, elementGroup.getBinary("element", 0).toStringUsingUTF8());
            }
          }
        }
      }
      assertNull(reader.read());
    }
  }

  private static HoodieSchema stringAndArraySchema() {
    RowType rowType = (RowType) DataTypes.ROW(
        DataTypes.FIELD("row_str", DataTypes.STRING()),
        DataTypes.FIELD("arr_str", DataTypes.ARRAY(DataTypes.STRING())))
        .notNull().getLogicalType();
    return HoodieSchemaConverter.convertToSchema(rowType, "strings");
  }

  private static BinaryStringData writeSlice(byte[] backing, MemorySegment[] segments, int offset, String value) {
    byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
    System.arraycopy(utf8, 0, backing, offset, utf8.length);
    return BinaryStringData.fromAddress(segments, offset, utf8.length);
  }

  private static StringData customStringData(String value) {
    StringData data = mock(StringData.class);
    when(data.toBytes()).thenReturn(value.getBytes(StandardCharsets.UTF_8));
    return data;
  }

  private static GenericArrayData vectorData(VectorElementType type, int value) {
    switch (type) {
      case FLOAT:
        return new GenericArrayData(new float[] {0.5f, -value});
      case DOUBLE:
        return new GenericArrayData(new double[] {0.5d, -value});
      case INT8:
        return new GenericArrayData(new byte[] {1, (byte) -value});
      default:
        throw new IllegalArgumentException("Unsupported VECTOR element type: " + type);
    }
  }

  /**
   * Builds the canonical little-endian bytes of {@link #vectorData} independently of the encoder.
   */
  private static byte[] vectorBytes(VectorElementType type, int value) {
    ByteBuffer buffer = ByteBuffer.allocate(2 * type.getElementSize()).order(ByteOrder.LITTLE_ENDIAN);
    switch (type) {
      case FLOAT:
        return buffer.putFloat(0.5f).putFloat(-value).array();
      case DOUBLE:
        return buffer.putDouble(0.5d).putDouble(-value).array();
      case INT8:
        return buffer.put((byte) 1).put((byte) -value).array();
      default:
        throw new IllegalArgumentException("Unsupported VECTOR element type: " + type);
    }
  }

  private static class RowDataParquetWriterBuilder extends ParquetWriter.Builder<RowData, RowDataParquetWriterBuilder> {
    private final HoodieSchema schema;

    RowDataParquetWriterBuilder(Path path, Configuration conf, HoodieSchema schema) throws IOException {
      super(HadoopOutputFile.fromPath(path, conf));
      this.schema = schema;
    }

    @Override
    protected RowDataParquetWriterBuilder self() {
      return this;
    }

    @Override
    protected WriteSupport<RowData> getWriteSupport(Configuration conf) {
      return new RowDataParquetWriteSupport(schema, conf);
    }
  }

  private static byte[] signExtend(byte[] bytes, int length) {
    byte[] result = new byte[length];
    Arrays.fill(result, 0, length - bytes.length, bytes[0] < 0 ? (byte) -1 : (byte) 0);
    System.arraycopy(bytes, 0, result, length - bytes.length, bytes.length);
    return result;
  }
}
