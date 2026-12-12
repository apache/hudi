/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.io.storage;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.ByteType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.DayTimeIntervalType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.FloatType;
import org.apache.spark.sql.types.IntegerType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.NullType;
import org.apache.spark.sql.types.ShortType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.TimestampNTZType;
import org.apache.spark.sql.types.TimestampType;
import org.apache.spark.sql.types.YearMonthIntervalType;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * A column that has the same value in all rows: one partition value of a file.
 *
 * <p>The constant value and null flag are materialized once at construction time so per-row reads
 * avoid {@link InternalRow} dispatch and per-row object allocations (such as {@link UTF8String},
 * {@link Decimal}, or {@code byte[]} copies). Immutable and safe to reuse across batches.
 */
final class VortexPartitionColumnVector extends ColumnVector {

  private final boolean isNull;
  private final InternalRow fallbackValues;
  private final int ordinal;

  private boolean booleanValue;
  private byte byteValue;
  private short shortValue;
  private int intValue;
  private long longValue;
  private float floatValue;
  private double doubleValue;
  private UTF8String utf8Value;
  private byte[] binaryValue;
  private Decimal decimalValue;
  private int decimalPrecision;
  private int decimalScale;

  /**
   * @param type    type of the column
   * @param values  partition values of the file
   * @param ordinal position of the value of this column in {@code values}
   */
  VortexPartitionColumnVector(DataType type, InternalRow values, int ordinal) {
    super(type);
    this.isNull = values.isNullAt(ordinal);
    this.ordinal = ordinal;
    if (isNull || type instanceof NullType) {
      this.fallbackValues = null;
      return;
    }

    InternalRow fallback = null;
    if (type instanceof BooleanType) {
      this.booleanValue = values.getBoolean(ordinal);
    } else if (type instanceof ByteType) {
      this.byteValue = values.getByte(ordinal);
    } else if (type instanceof ShortType) {
      this.shortValue = values.getShort(ordinal);
    } else if (type instanceof IntegerType || type instanceof DateType || type instanceof YearMonthIntervalType) {
      this.intValue = values.getInt(ordinal);
    } else if (type instanceof LongType || type instanceof TimestampType
        || type instanceof TimestampNTZType || type instanceof DayTimeIntervalType) {
      this.longValue = values.getLong(ordinal);
    } else if (type instanceof FloatType) {
      this.floatValue = values.getFloat(ordinal);
    } else if (type instanceof DoubleType) {
      this.doubleValue = values.getDouble(ordinal);
    } else if (type instanceof StringType) {
      UTF8String str = values.getUTF8String(ordinal);
      this.utf8Value = str == null ? null : str.clone();
    } else if (type instanceof BinaryType) {
      this.binaryValue = values.getBinary(ordinal);
    } else if (type instanceof DecimalType) {
      DecimalType decimalType = (DecimalType) type;
      this.decimalPrecision = decimalType.precision();
      this.decimalScale = decimalType.scale();
      this.decimalValue = values.getDecimal(ordinal, decimalPrecision, decimalScale);
      fallback = values;
    } else {
      fallback = values;
    }
    this.fallbackValues = fallback;
  }

  @Override
  public void close() {
  }

  @Override
  public boolean hasNull() {
    return isNull;
  }

  @Override
  public int numNulls() {
    // Spark uses the count only to know if the column has nulls.
    return isNull ? 1 : 0;
  }

  @Override
  public boolean isNullAt(int rowId) {
    return isNull;
  }

  @Override
  public boolean getBoolean(int rowId) {
    return fallbackValues == null ? booleanValue : fallbackValues.getBoolean(ordinal);
  }

  @Override
  public byte getByte(int rowId) {
    return fallbackValues == null ? byteValue : fallbackValues.getByte(ordinal);
  }

  @Override
  public short getShort(int rowId) {
    return fallbackValues == null ? shortValue : fallbackValues.getShort(ordinal);
  }

  @Override
  public int getInt(int rowId) {
    return fallbackValues == null ? intValue : fallbackValues.getInt(ordinal);
  }

  @Override
  public long getLong(int rowId) {
    return fallbackValues == null ? longValue : fallbackValues.getLong(ordinal);
  }

  @Override
  public float getFloat(int rowId) {
    return fallbackValues == null ? floatValue : fallbackValues.getFloat(ordinal);
  }

  @Override
  public double getDouble(int rowId) {
    return fallbackValues == null ? doubleValue : fallbackValues.getDouble(ordinal);
  }

  @Override
  public Decimal getDecimal(int rowId, int precision, int scale) {
    if (isNull) {
      return null;
    }
    if (precision == decimalPrecision && scale == decimalScale) {
      return decimalValue;
    }
    return fallbackValues.getDecimal(ordinal, precision, scale);
  }

  @Override
  public UTF8String getUTF8String(int rowId) {
    return fallbackValues == null ? utf8Value : fallbackValues.getUTF8String(ordinal);
  }

  @Override
  public byte[] getBinary(int rowId) {
    return fallbackValues == null ? binaryValue : fallbackValues.getBinary(ordinal);
  }

  @Override
  public ColumnarArray getArray(int rowId) {
    throw new UnsupportedOperationException("A partition column of type " + dataType() + " is not supported");
  }

  @Override
  public ColumnarMap getMap(int rowId) {
    throw new UnsupportedOperationException("A partition column of type " + dataType() + " is not supported");
  }

  @Override
  public ColumnVector getChild(int ordinal) {
    throw new UnsupportedOperationException("A partition column of type " + dataType() + " is not supported");
  }
}
