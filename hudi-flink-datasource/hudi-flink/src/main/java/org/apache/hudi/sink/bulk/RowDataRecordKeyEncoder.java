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

package org.apache.hudi.sink.bulk;

import org.apache.hudi.common.function.SerializableFunctionUnchecked;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.exception.HoodieKeyException;
import org.apache.hudi.keygen.KeyGenerator;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.util.RowDataProjection;

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;

import java.io.Serializable;
import java.util.Arrays;
import java.util.List;

import static org.apache.hudi.keygen.KeyGenerator.DEFAULT_COLUMN_VALUE_SEPARATOR;

/** Encodes record keys for both full writer rows and projected lookup rows. */
public final class RowDataRecordKeyEncoder implements Serializable {
  private static final long serialVersionUID = 1L;

  private final String[] recordKeyFields;
  private final RowDataProjection recordKeyProjection;
  private final boolean consistentLogicalTimestampEnabled;

  // efficient code path
  private SerializableFunctionUnchecked<RowData, String> simpleRecordKeyFunc;
  private RowData.FieldGetter recordKeyFieldGetter;

  /**
   * Creates an encoder for a writer row or a projected lookup row.
   *
   * <p>{@code positions[i]} identifies the column in {@code rowType} for {@code recordKeyFields[i]}.
   * The table's partition fields can affect the encoding even when the row omits those columns.
   */
  public RowDataRecordKeyEncoder(
      RowType rowType,
      String[] recordKeyFields,
      int[] positions,
      boolean consistentLogicalTimestampEnabled,
      Option<ComplexKeyGenEncoding> complexKeygenEncoding,
      boolean multiplePartitions,
      boolean useComplexKeygenNewEncoding) {
    this.recordKeyFields = recordKeyFields;
    this.consistentLogicalTimestampEnabled = consistentLogicalTimestampEnabled;
    if (recordKeyFields.length == 1) {
      // efficient code path
      this.recordKeyFieldGetter = RowData.createFieldGetter(rowType.getTypeAt(positions[0]), positions[0]);
      this.recordKeyProjection = null;
      // Partition columns can affect key encoding even when the lookup row omits them.
      // the table's recorded encoding decides whether a single record key carries the `<field>:` prefix;
      // without one (a table this job does not track), a single key with multiple partition fields is prefixed
      boolean prefixSingleRecordKey = complexKeygenEncoding.isPresent()
          ? complexKeygenEncoding.get().encodesFieldName()
          : multiplePartitions && !useComplexKeygenNewEncoding;
      if (prefixSingleRecordKey) {
        this.simpleRecordKeyFunc = rowData -> {
          String oriKey = getRecordKey(recordKeyFieldGetter.getFieldOrNull(rowData), this.recordKeyFields[0], consistentLogicalTimestampEnabled);
          return new StringBuilder(this.recordKeyFields[0]).append(DEFAULT_COLUMN_VALUE_SEPARATOR).append(oriKey).toString();
        };
      } else {
        this.simpleRecordKeyFunc = rowData -> getRecordKey(recordKeyFieldGetter.getFieldOrNull(rowData), this.recordKeyFields[0], consistentLogicalTimestampEnabled);
      }
    } else {
      this.recordKeyProjection = RowDataProjection.instanceV2(rowType, positions);
    }
  }

  /**
   * Returns the field positions of the given fields {@code fields} among all the fields {@code allFields}.
   */
  public static int[] getFieldPositions(String[] fields, List<String> allFields) {
    return Arrays.stream(fields).mapToInt(allFields::indexOf).toArray();
  }

  /**
   * Returns the encoded Hudi record key used for writing and bucket assignment.
   *
   * @throws HoodieKeyException if all record key fields are null or empty
   */
  public String getRecordKey(RowData rowData) {
    if (this.simpleRecordKeyFunc != null) {
      return this.simpleRecordKeyFunc.apply(rowData);
    } else {
      Object[] keyValues = this.recordKeyProjection.projectAsValues(rowData);
      return getRecordKey(keyValues, this.recordKeyFields, consistentLogicalTimestampEnabled);
    }
  }

  /**
   * Returns a compact key that preserves the ordering of the encoded Hudi record key.
   *
   * <p>The first {@code <field>:} prefix used by complex keys and the legacy simple-key encoding
   * is identical for all records and is omitted. Subsequent {@code ,<field>:} separators in a
   * complex key are retained because field values may contain the same delimiter characters;
   * removing them could make distinct record keys compare equal.
   */
  String getRecordKeyForComparison(RowData rowData) {
    if (this.simpleRecordKeyFunc != null) {
      return getRecordKey(recordKeyFieldGetter.getFieldOrNull(rowData),
          this.recordKeyFields[0], consistentLogicalTimestampEnabled);
    } else {
      Object[] keyValues = this.recordKeyProjection.projectAsValues(rowData);
      return getRecordKeyForComparison(keyValues, this.recordKeyFields, consistentLogicalTimestampEnabled);
    }
  }

  /** Encodes composite key values in record key field order, including the field names. */
  private static String getRecordKey(Object[] keyValues, String[] keyFields, boolean consistentLogicalTimestampEnabled) {
    return KeyGenerator.constructRecordKey(keyFields,
        (key, index) -> StringUtils.objToString(getTimestampValue(consistentLogicalTimestampEnabled, keyValues[index])));
  }

  /** Encodes a composite sort key while omitting only the first field name and its separator. */
  private static String getRecordKeyForComparison(Object[] keyValues, String[] keyFields, boolean consistentLogicalTimestampEnabled) {
    return KeyGenerator.constructRecordKeyForComparison(keyFields,
        (key, index) -> StringUtils.objToString(getTimestampValue(consistentLogicalTimestampEnabled, keyValues[index])));
  }

  /** Converts timestamp values to epoch milliseconds when consistent logical timestamps are disabled. */
  private static Object getTimestampValue(boolean consistentLogicalTimestampEnabled, Object value) {
    if (!consistentLogicalTimestampEnabled && (value instanceof TimestampData)) {
      TimestampData timestampData = (TimestampData) value;
      value = timestampData.toTimestamp().toInstant().toEpochMilli();
    }
    return value;
  }

  // reference: org.apache.hudi.keygen.KeyGenUtils.getRecordKey
  static String getRecordKey(Object recordKeyValue, String recordKeyField, boolean consistentLogicalTimestampEnabled) {
    recordKeyValue = getTimestampValue(consistentLogicalTimestampEnabled, recordKeyValue);
    String recordKey = StringUtils.objToString(recordKeyValue);
    if (recordKey == null || recordKey.isEmpty()) {
      throw new HoodieKeyException(String.format("recordKey value: \"%s\" for field: \"%s\" cannot be null or empty.",
          recordKey, recordKeyField));
    }
    return recordKey;
  }
}
