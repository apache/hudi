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

package org.apache.hudi.table.format.cow.vector;

import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.columnar.vector.BytesColumnVector;
import org.apache.flink.table.data.columnar.vector.ColumnVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapBytesVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapIntVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapLongVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapShortVector;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link ParquetDecimalVector}.
 */
public class TestParquetDecimalVector {

  @Test
  void testGetDecimalFromInt32Vector() {
    // precision <= 9 => ParquetSchemaConverter.is32BitDecimal(precision) == true
    HeapIntVector intVector = new HeapIntVector(1);
    intVector.vector[0] = 12345;
    ParquetDecimalVector wrapped = new ParquetDecimalVector(intVector);

    DecimalData decoded = wrapped.getDecimal(0, 5, 2);

    assertEquals(new BigDecimal("123.45"), decoded.toBigDecimal());
  }

  @Test
  void testGetDecimalFromInt64Vector() {
    // 9 < precision <= 18 => ParquetSchemaConverter.is64BitDecimal(precision) == true
    HeapLongVector longVector = new HeapLongVector(1);
    longVector.vector[0] = 1234567890123456L;
    ParquetDecimalVector wrapped = new ParquetDecimalVector(longVector);

    DecimalData decoded = wrapped.getDecimal(0, 18, 4);

    assertEquals(new BigDecimal("123456789012.3456"), decoded.toBigDecimal());
  }

  @Test
  void testGetDecimalFromBytesVectorAtLargePrecision() {
    // precision > 18 => BINARY / FIXED_LEN_BYTE_ARRAY path
    BigDecimal original = new BigDecimal("12345678901234567890.1234567890");
    byte[] unscaled = original.unscaledValue().toByteArray();
    HeapBytesVector bytesVector = new HeapBytesVector(1);
    bytesVector.appendBytes(0, unscaled, 0, unscaled.length);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(bytesVector);

    DecimalData decoded = wrapped.getDecimal(0, 30, 10);

    assertEquals(original, decoded.toBigDecimal());
  }

  @Test
  void testGetDecimalFromBytesVectorAtSmallPrecision() {
    // A Parquet file can legally encode a small-precision decimal as BINARY. In that case the
    // dispatch must fall through to the bytes branch rather than require an IntColumnVector.
    BigDecimal original = new BigDecimal("123.45");
    byte[] unscaled = original.unscaledValue().toByteArray();
    HeapBytesVector bytesVector = new HeapBytesVector(1);
    bytesVector.appendBytes(0, unscaled, 0, unscaled.length);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(bytesVector);

    DecimalData decoded = wrapped.getDecimal(0, 5, 2);

    assertEquals(original, decoded.toBigDecimal());
  }

  @Test
  void testCompactDecimalReadsSliceDirectly() {
    BytesColumnVector.Bytes slice = new BytesColumnVector.Bytes(new byte[] {42, -1, 1, 42}, 1, 2) {
      @Override
      public byte[] getBytes() {
        throw new AssertionError("Compact decimals should not materialize the slice");
      }
    };
    HeapBytesVector bytes = new HeapBytesVector(1) {
      @Override
      public BytesColumnVector.Bytes getBytes(int i) {
        return slice;
      }
    };

    assertEquals(-255L, new ParquetDecimalVector(bytes).getDecimal(0, 18, 2).toUnscaledLong());
  }

  @Test
  void testSignedDecimalSlices() {
    HeapBytesVector bytes = new HeapBytesVector(4);
    bytes.appendBytes(0, new byte[] {-1}, 0, 1);
    bytes.appendBytes(1, new byte[] {0, 0, -1}, 0, 3);
    bytes.appendBytes(2, new byte[] {-1, -1, 1}, 0, 3);
    bytes.setNullAt(3);
    ParquetDecimalVector vector = new ParquetDecimalVector(bytes);

    assertEquals(new BigDecimal("-0.01"), vector.getDecimal(0, 9, 2).toBigDecimal());
    assertEquals(new BigDecimal("2.55"), vector.getDecimal(1, 9, 2).toBigDecimal());
    assertEquals(new BigDecimal("-2.55"), vector.getDecimal(2, 9, 2).toBigDecimal());
    assertTrue(vector.isNullAt(3));
  }

  @Test
  void testDecimalPrecisionLimits() {
    for (int precision = 1; precision <= 18; precision++) {
      long limit = BigDecimal.TEN.pow(precision).longValueExact();
      for (long value : new long[] {limit - 1, -limit + 1, limit, -limit, Long.MIN_VALUE, Long.MAX_VALUE}) {
        BigDecimal decimal = BigDecimal.valueOf(value, 1);
        byte[] encoded = decimal.unscaledValue().toByteArray();
        HeapBytesVector bytes = new HeapBytesVector(1);
        bytes.appendBytes(0, encoded, 0, encoded.length);
        ParquetDecimalVector vector = new ParquetDecimalVector(bytes);
        if (decimal.precision() > precision) {
          assertNull(vector.getDecimal(0, precision, 1));
        } else {
          assertEquals(decimal, vector.getDecimal(0, precision, 1).toBigDecimal());
        }
        assertEquals(decimal, vector.getDecimal(0, 19, 1).toBigDecimal());
      }
    }
  }

  @Test
  void testWideAndEmptyDecimalSlices() {
    HeapBytesVector bytes = new HeapBytesVector(4);
    bytes.appendBytes(0, new byte[] {1, 0, 0, 0, 0, 0, 0, 0, 1}, 0, 9);
    // Nine-byte sign extensions of 255 and -255 still fit DECIMAL(18, 2).
    bytes.appendBytes(1, new byte[] {0, 0, 0, 0, 0, 0, 0, 0, -1}, 0, 9);
    bytes.appendBytes(2, new byte[] {-1, -1, -1, -1, -1, -1, -1, -1, 1}, 0, 9);
    bytes.appendBytes(3, new byte[0], 0, 0);
    ParquetDecimalVector vector = new ParquetDecimalVector(bytes);

    assertNull(vector.getDecimal(0, 18, 2));
    assertEquals(new BigDecimal("2.55"), vector.getDecimal(1, 18, 2).toBigDecimal());
    assertEquals(new BigDecimal("-2.55"), vector.getDecimal(2, 18, 2).toBigDecimal());
    assertThrows(NumberFormatException.class, () -> vector.getDecimal(3, 18, 2));
  }

  @Test
  void testGetDecimalThrowsOnUnsupportedVectorType() {
    // A large-precision request must have a bytes-backed child; any other writable child is an
    // illegal combination and must be surfaced via Preconditions.checkArgument.
    ColumnVector unsupported = new HeapShortVector(1);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(unsupported);

    assertThrows(IllegalArgumentException.class, () -> wrapped.getDecimal(0, 30, 10));
  }

  @Test
  void testIsNullAtDelegatesToChild() {
    HeapIntVector intVector = new HeapIntVector(2);
    intVector.vector[0] = 1;
    intVector.setNullAt(1);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(intVector);

    assertFalse(wrapped.isNullAt(0));
    assertTrue(wrapped.isNullAt(1));
  }

  @Test
  void testWritableIntRoundTrip() {
    HeapIntVector intVector = new HeapIntVector(1);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(intVector);

    wrapped.setInt(0, 42);

    assertEquals(42, wrapped.getInt(0));
    assertEquals(42, intVector.vector[0]);
  }

  @Test
  void testWritableLongRoundTrip() {
    HeapLongVector longVector = new HeapLongVector(1);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(longVector);

    wrapped.setLong(0, 9876543210L);

    assertEquals(9876543210L, wrapped.getLong(0));
    assertEquals(9876543210L, longVector.vector[0]);
  }

  @Test
  void testWritableBytesRoundTrip() {
    HeapBytesVector bytesVector = new HeapBytesVector(1);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(bytesVector);
    byte[] payload = new byte[] {0x01, 0x02, 0x03};

    wrapped.appendBytes(0, payload, 0, payload.length);

    BytesColumnVector.Bytes out = wrapped.getBytes(0);
    assertEquals(payload.length, out.len);
    assertEquals(0x01, out.data[out.offset]);
    assertEquals(0x02, out.data[out.offset + 1]);
    assertEquals(0x03, out.data[out.offset + 2]);
  }

  @Test
  void testResetDelegatesToChild() {
    HeapIntVector intVector = new HeapIntVector(1);
    intVector.setNullAt(0);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(intVector);
    assertTrue(wrapped.isNullAt(0));

    wrapped.reset();

    assertFalse(wrapped.isNullAt(0));
  }

  @Test
  void testFillWithNullsDelegatesToChild() {
    HeapIntVector intVector = new HeapIntVector(2);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(intVector);

    wrapped.fillWithNulls();

    assertTrue(wrapped.isNullAt(0));
    assertTrue(wrapped.isNullAt(1));
  }

  @Test
  void testSetNullAtDelegatesToChild() {
    HeapIntVector intVector = new HeapIntVector(2);
    ParquetDecimalVector wrapped = new ParquetDecimalVector(intVector);

    wrapped.setNullAt(0);
    wrapped.setNulls(1, 1);

    assertTrue(wrapped.isNullAt(0));
    assertTrue(wrapped.isNullAt(1));
  }
}
