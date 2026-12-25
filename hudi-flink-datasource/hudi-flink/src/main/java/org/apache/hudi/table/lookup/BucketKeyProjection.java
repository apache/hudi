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
import org.apache.hudi.exception.HoodieKeyException;
import org.apache.hudi.keygen.KeyGenUtils;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.sink.bulk.RowDataKeyGen;
import org.apache.hudi.sink.bulk.RowDataKeyGens;

import lombok.RequiredArgsConstructor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Arrays;
import java.util.List;

/** Generates the writer's record key from Flink's compact lookup row. */
@RequiredArgsConstructor
final class BucketKeyProjection implements Serializable {
  private static final long serialVersionUID = 1L;

  private final RowDataKeyGen keyGen;
  private final int[] positions;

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
      return keyGen.getRecordKey(row);
    } catch (HoodieKeyException e) {
      // An all-empty probe key cannot match a record accepted by the writer.
      return null;
    }
  }

  @Nullable
  static BucketKeyProjection create(Configuration conf, HoodieTableMetaClient metaClient, RowType lookupType, List<String> hashFields) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    String[] recordKeys = tableConfig.getRecordKeyFields().orElse(new String[0]);
    if (hashFields.isEmpty() || !Arrays.asList(recordKeys).containsAll(hashFields)) {
      return null;
    }
    // The writer extracts hash fields from the encoded record key. Separators in an omitted
    // field can change that extraction even when the join covers every hash field.
    int[] positions = new int[recordKeys.length];
    for (int i = 0; i < recordKeys.length; i++) {
      positions[i] = lookupType.getFieldIndex(recordKeys[i]);
      // The writer stringifies byte[] by identity, so equal binary keys can hash to different buckets.
      if (positions[i] < 0 || lookupType.getTypeAt(positions[i]).is(LogicalTypeFamily.BINARY_STRING)) {
        return null;
      }
    }
    if (tableConfig.isComplexKeyGenWithSingleRecordKeyField()) {
      Option<ComplexKeyGenEncoding> encoding = KeyGenUtils.resolveComplexKeyGenEncoding(metaClient);
      if (encoding.isEmpty()) {
        return null;
      }
      conf = new Configuration(conf);
      conf.setString(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key(), encoding.get().name());
    }
    return new BucketKeyProjection(RowDataKeyGens.instance(conf, lookupType, recordKeys), positions);
  }
}
