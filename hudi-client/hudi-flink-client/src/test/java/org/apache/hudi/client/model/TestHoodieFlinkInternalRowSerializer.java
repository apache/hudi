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

package org.apache.hudi.client.model;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.typeutils.StringDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class TestHoodieFlinkInternalRowSerializer {

  private static final RowType ROW_TYPE = (RowType) DataTypes.ROW(
      DataTypes.FIELD("name", DataTypes.STRING()),
      DataTypes.FIELD("amount", DataTypes.DECIMAL(10, 2)),
      DataTypes.FIELD("created", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)),
      DataTypes.FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())))
      .getLogicalType();

  @Test
  void testRoundTripCopyAndStreamCopy() throws Exception {
    HoodieFlinkInternalRowSerializer serializer = new HoodieFlinkInternalRowSerializer(ROW_TYPE);
    GenericRowData payload = GenericRowData.of(
        StringData.fromString("alice"),
        DecimalData.fromBigDecimal(new BigDecimal("12.34"), 10, 2),
        TimestampData.fromInstant(Instant.parse("2025-02-03T04:05:06.123456Z")),
        new GenericArrayData(new Object[] {StringData.fromString("x"), null}));
    HoodieFlinkInternalRow original = new HoodieFlinkInternalRow(
        "key", "partition", "file", "instant", "I", false, payload);

    DataOutputSerializer output = new DataOutputSerializer(128);
    serializer.serialize(original, output);
    HoodieFlinkInternalRow restored = serializer.deserialize(
        new DataInputDeserializer(output.getCopyOfBuffer()));
    assertDataRecord(restored);

    HoodieFlinkInternalRow copied = serializer.copy(original);
    assertNotSame(original, copied);
    assertNotSame(original.getRowData(), copied.getRowData());
    assertDataRecord(copied);

    DataOutputSerializer copiedOutput = new DataOutputSerializer(128);
    serializer.copy(new DataInputDeserializer(output.getCopyOfBuffer()), copiedOutput);
    assertDataRecord(serializer.deserialize(new DataInputDeserializer(copiedOutput.getCopyOfBuffer())));
  }

  @Test
  void testIndexRecordObjectCopy() {
    HoodieFlinkInternalRowSerializer serializer = new HoodieFlinkInternalRowSerializer(ROW_TYPE);
    HoodieFlinkInternalRow indexRecord = new HoodieFlinkInternalRow("key", "partition", "file", "instant");
    indexRecord.setOperationType("D");

    HoodieFlinkInternalRow copied = serializer.copy(indexRecord);
    assertNotSame(indexRecord, copied);
    assertTrue(copied.isIndexRecord());
    assertNull(copied.getRowData());
    assertEquals("key", copied.getRecordKey());
    assertEquals("partition", copied.getPartitionPath());
    assertEquals("file", copied.getFileId());
    assertEquals("instant", copied.getInstantTime());
    assertEquals("D", copied.getOperationType());
  }

  @Test
  void testIndexRecordRoundTripAndSerializerContract() throws Exception {
    HoodieFlinkInternalRowSerializer serializer = new HoodieFlinkInternalRowSerializer(ROW_TYPE);
    HoodieFlinkInternalRow indexRecord =
        new HoodieFlinkInternalRow("key", "partition", "file", "instant");
    DataOutputSerializer output = new DataOutputSerializer(64);
    serializer.serialize(indexRecord, output);

    HoodieFlinkInternalRow restored = serializer.deserialize(
        indexRecord, new DataInputDeserializer(output.getCopyOfBuffer()));
    assertTrue(restored.isIndexRecord());
    assertEquals("key", restored.getRecordKey());
    assertEquals("partition", restored.getPartitionPath());
    assertEquals("file", restored.getFileId());
    assertEquals("instant", restored.getInstantTime());
    assertEquals("", restored.getOperationType());

    DataOutputSerializer copiedOutput = new DataOutputSerializer(64);
    serializer.copy(new DataInputDeserializer(output.getCopyOfBuffer()), copiedOutput);
    assertTrue(serializer.deserialize(
        new DataInputDeserializer(copiedOutput.getCopyOfBuffer())).isIndexRecord());

    assertFalse(serializer.isImmutableType());
    assertEquals(-1, serializer.getLength());
    assertEquals(serializer, serializer.duplicate());
    assertEquals(serializer.hashCode(), serializer.duplicate().hashCode());
    assertFalse(serializer.equals(null));
    assertFalse(serializer.equals("serializer"));
    assertThrows(UnsupportedOperationException.class, serializer::createInstance);
    assertThrows(UnsupportedOperationException.class,
        () -> serializer.copy(indexRecord, indexRecord));
    assertThrows(UnsupportedOperationException.class, serializer::snapshotConfiguration);
  }

  @Test
  void testLegacyDataRecordCompatibilityAfterInputReuseAndSetters() throws IOException {
    HoodieFlinkInternalRowSerializer serializer = new HoodieFlinkInternalRowSerializer(ROW_TYPE);
    GenericRowData payload = GenericRowData.of(StringData.fromString("alice"), null, null, null);
    HoodieFlinkInternalRow row = new HoodieFlinkInternalRow("null", "分区/🌍", "", "", "I", false, payload);
    byte[] legacy = legacyBytes(false, payload, "null", "分区/🌍", "", "", "I");
    DataOutputSerializer output = new DataOutputSerializer(128);
    serializer.serialize(row, output);
    assertArrayEquals(legacy, output.getCopyOfBuffer());

    DataInputDeserializer input = new DataInputDeserializer(legacy);
    HoodieFlinkInternalRow restored = serializer.deserialize(input);
    Arrays.fill(legacy, (byte) 0);
    input.setBuffer(legacyBytes(false, payload, "k2", "p2", "f2", "t2", "I"));
    assertEquals("k2", serializer.deserialize(restored, input).getRecordKey());
    assertFalse(restored.isIndexRecord());
    assertEquals("null", restored.getRecordKey());
    assertEquals("分区/🌍", restored.getPartitionPath());
    assertEquals("", restored.getFileId());
    assertEquals("", restored.getInstantTime());
    assertEquals("I", restored.getOperationType());
    assertEquals("alice", restored.getRowData().getString(0).toString());

    restored.setFileId("文件");
    restored.setInstantTime("U");
    restored.setOperationType("");
    output.clear();
    serializer.serialize(restored, output);
    assertArrayEquals(legacyBytes(false, payload, "null", "分区/🌍", "文件", "U", ""), output.getCopyOfBuffer());
  }

  @Test
  void testJavaNullMetadataRoundTripsAsLegacyString() throws IOException {
    HoodieFlinkInternalRowSerializer serializer = new HoodieFlinkInternalRowSerializer(ROW_TYPE);
    GenericRowData payload = GenericRowData.of(StringData.fromString("alice"), null, null, null);
    HoodieFlinkInternalRow fromConstructor = new HoodieFlinkInternalRow(null, null, null, null, null, false, payload);
    HoodieFlinkInternalRow fromSetters = new HoodieFlinkInternalRow(null, null, "I", payload);
    fromSetters.setFileId(null);
    fromSetters.setInstantTime(null);
    fromSetters.setOperationType(null);

    byte[] legacy = legacyBytes(false, payload, "null", "null", "null", "null", "null");
    for (HoodieFlinkInternalRow row : Arrays.asList(fromConstructor, fromSetters)) {
      DataOutputSerializer output = new DataOutputSerializer(128);
      serializer.serialize(row, output);
      assertArrayEquals(legacy, output.getCopyOfBuffer());
      output.clear();
      serializer.serialize(serializer.copy(row), output);
      assertArrayEquals(legacy, output.getCopyOfBuffer());
      HoodieFlinkInternalRow restored = serializer.deserialize(new DataInputDeserializer(output.getCopyOfBuffer()));
      assertEquals("null", restored.getRecordKey());
      assertEquals("null", restored.getPartitionPath());
      assertEquals("null", restored.getFileId());
      assertEquals("null", restored.getInstantTime());
      assertEquals("null", restored.getOperationType());
    }
  }

  @Test
  void testDeserializedRowsShareEmptyMetadata() throws IOException {
    HoodieFlinkInternalRowSerializer serializer = new HoodieFlinkInternalRowSerializer(ROW_TYPE);
    GenericRowData payload = GenericRowData.of(StringData.fromString("alice"), null, null, null);
    byte[] bytes = legacyBytes(false, payload, "key", "partition", "", "", "");
    HoodieFlinkInternalRow first = serializer.deserialize(new DataInputDeserializer(bytes));
    HoodieFlinkInternalRow second = serializer.deserialize(new DataInputDeserializer(bytes));

    StringDataSerializer metadataSerializer = mock(StringDataSerializer.class);
    DataOutputSerializer output = new DataOutputSerializer(128);
    first.writeMetadata(metadataSerializer, output);
    second.writeMetadata(metadataSerializer, output);
    verify(metadataSerializer, times(6)).serialize(same(BinaryStringData.EMPTY_UTF8), same(output));
    first.setFileId("file");
    assertEquals("", second.getFileId());
  }

  @Test
  void testLegacyIndexRecordCompatibility() throws IOException {
    HoodieFlinkInternalRowSerializer serializer = new HoodieFlinkInternalRowSerializer(ROW_TYPE);
    HoodieFlinkInternalRow index = new HoodieFlinkInternalRow("键", "", "文件", "001");
    index.setOperationType("D");
    byte[] legacy = legacyBytes(true, null, "键", "", "文件", "001", "D");
    DataOutputSerializer output = new DataOutputSerializer(128);
    serializer.serialize(index, output);
    assertArrayEquals(legacy, output.getCopyOfBuffer());

    DataInputDeserializer input = new DataInputDeserializer(legacy);
    HoodieFlinkInternalRow restored = serializer.deserialize(input);
    assertEquals(0, input.available());
    assertTrue(restored.isIndexRecord());
    assertNull(restored.getRowData());
    assertEquals("键", restored.getRecordKey());
    assertEquals("", restored.getPartitionPath());
    assertEquals("文件", restored.getFileId());
    assertEquals("001", restored.getInstantTime());
    assertEquals("", restored.getOperationType());
  }

  // Build the legacy wire representation independently of HoodieFlinkInternalRowSerializer.
  private static byte[] legacyBytes(boolean isIndexRecord, RowData payload, String... metadataFields) throws IOException {
    DataOutputSerializer output = new DataOutputSerializer(128);
    output.writeBoolean(isIndexRecord);
    for (String field : metadataFields) {
      StringDataSerializer.INSTANCE.serialize(StringData.fromString(field), output);
    }
    if (!isIndexRecord) {
      new RowDataSerializer(ROW_TYPE).serialize(payload, output);
    }
    return output.getCopyOfBuffer();
  }

  private static void assertDataRecord(HoodieFlinkInternalRow record) {
    assertFalse(record.isIndexRecord());
    assertEquals("key", record.getRecordKey());
    assertEquals("partition", record.getPartitionPath());
    assertEquals("file", record.getFileId());
    assertEquals("instant", record.getInstantTime());
    assertEquals("I", record.getOperationType());
    assertEquals("alice", record.getRowData().getString(0).toString());
    assertEquals(new BigDecimal("12.34"), record.getRowData().getDecimal(1, 10, 2).toBigDecimal());
    assertEquals(Instant.parse("2025-02-03T04:05:06.123456Z"),
        record.getRowData().getTimestamp(2, 6).toInstant());
    assertEquals("x", record.getRowData().getArray(3).getString(0).toString());
    assertTrue(record.getRowData().getArray(3).isNullAt(1));
  }
}
