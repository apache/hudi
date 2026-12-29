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

import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.exception.HoodieKeyException;
import org.apache.hudi.keygen.KeyGenUtils;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.sink.bulk.RowDataRecordKeyEncoder;
import org.apache.hudi.table.format.FilePathUtils;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Arrays;
import java.util.List;

/** Generates the writer's record key from Flink's compact lookup row. */
final class BucketKeyProjection implements Serializable {
  private static final long serialVersionUID = 1L;

  private final RowDataRecordKeyEncoder recordKeyEncoder;
  private final int[] positions;
  private final RowData.FieldGetter[] fallbackGetters;

  /** Generates record keys for projected rows using the table's partition fields only for key encoding. */
  private BucketKeyProjection(
      Configuration conf, RowType lookupType, String[] recordKeys, int[] positions, Option<ComplexKeyGenEncoding> encoding) {
    this.recordKeyEncoder = new RowDataRecordKeyEncoder(lookupType, recordKeys, positions,
        OptionsResolver.isConsistentLogicalTimestampEnabled(conf), encoding,
        FilePathUtils.extractPartitionKeys(conf).length > 1, OptionsResolver.useComplexKeygenNewEncoding(conf));
    this.positions = positions;
    this.fallbackGetters = Arrays.stream(positions)
        .mapToObj(pos -> RowData.createFieldGetter(lookupType.getTypeAt(pos).copy(true), pos))
        .toArray(RowData.FieldGetter[]::new);
  }

  @Nullable
  String project(RowData row) {
    // The left key can be nullable even if the right column is NOT NULL. Flink shuffles
    // before filtering nulls, so check the input before using the right column's getter.
    for (int pos : positions) {
      if (row.isNullAt(pos)) {
        return null;
      }
    }
    try {
      return recordKeyEncoder.getRecordKey(row);
    } catch (HoodieKeyException e) {
      // An all-empty probe key cannot match a record accepted by the writer.
      return null;
    }
  }

  /** Hashes only the remaining record key values so changes in RowKind don't affect routing. */
  int hashNonNullFields(RowData row) {
    int hash = 0;
    for (RowData.FieldGetter getter : fallbackGetters) {
      Object value = getter.getFieldOrNull(row);
      if (value != null) {
        hash = 31 * hash + value.hashCode();
      }
    }
    return hash;
  }

  @Nullable
  static BucketKeyProjection create(Configuration conf, HoodieTableMetaClient metaClient, RowType lookupType, List<String> hashFields) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    String[] recordKeys = tableConfig.getRecordKeyFields().orElse(new String[0]);
    // A different SQL primary key can change both the inferred hash fields and the key encoding.
    if (!Arrays.equals(recordKeys, OptionsResolver.getRecordKeys(conf))
        || hashFields.isEmpty() || !Arrays.asList(recordKeys).containsAll(hashFields)) {
      return null;
    }
    // The writer extracts hash fields from the encoded record key. Separators in an omitted
    // field can change that extraction even when the join covers every hash field.
    int[] positions = RowDataRecordKeyEncoder.getFieldPositions(recordKeys, lookupType.getFieldNames());
    for (int pos : positions) {
      if (pos < 0 || !hasStableKeyEncoding(lookupType.getTypeAt(pos))) {
        return null;
      }
    }

    int partitionFieldCount = tableConfig.getPartitionFields().map(fields -> fields.length).orElse(0);
    Option<ComplexKeyGenEncoding> encoding;
    if (tableConfig.isComplexKeyGenWithSingleRecordKeyField()) {
      // Without a stored record key, the table version can imply a prefix even when Flink wrote bare keys.
      if (!tableConfig.isRecordKeyPopulated()) {
        return null;
      }
      encoding = KeyGenUtils.resolveComplexKeyGenEncoding(metaClient);
      // With one partition field, Flink can write bare keys even when the resolved encoding includes a prefix.
      if (encoding.isEmpty() || (partitionFieldCount == 1 && encoding.get().encodesFieldName())) {
        return null;
      }
    } else {
      // The lookup DDL can change the inferred single-key prefix by adding or removing partition fields.
      if (recordKeys.length == 1 && partitionFieldCount != FilePathUtils.extractPartitionKeys(conf).length) {
        return null;
      }
      encoding = OptionsResolver.getComplexKeygenEncoding(conf);
    }
    return new BucketKeyProjection(conf, lookupType, recordKeys, positions, encoding);
  }

  private static boolean hasStableKeyEncoding(LogicalType type) {
    // The writer stringifies key values. Binary and nested values can differ across Flink representations.
    return type.is(LogicalTypeRoot.BOOLEAN)
        || type.isAnyOf(LogicalTypeFamily.CHARACTER_STRING, LogicalTypeFamily.NUMERIC, LogicalTypeFamily.DATETIME);
  }
}
