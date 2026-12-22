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

import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.exception.HoodieValidationException;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

/**
 * Factory class for all kinds of {@link RowDataKeyGen}.
 */
public class RowDataKeyGens {

  /**
   * Creates {@link RowDataKeyGen} of corresponding type depending on table configuration.
   */
  public static RowDataKeyGen instance(Configuration conf, RowType rowType, @Nullable Integer taskId, @Nullable String instantTime) {
    String[] recordKeys = OptionsResolver.getRecordKeys(conf);
    if (hasRecordKey(recordKeys)) {
      return RowDataKeyGen.instance(conf, rowType);
    } else {
      if (null == taskId || null == instantTime) {
        throw new HoodieValidationException(
            String.format("'taskId' and 'instantTime' cannot be null to use AutoRowDataKeyGen. 'taskId' = %s, 'instantTime' = %s", taskId, instantTime));
      }
      return AutoRowDataKeyGen.instance(conf, rowType, taskId, instantTime);
    }
  }

  /**
   * Creates {@link RowDataKeyGen} of a type, which doesn't expect parameters besides table configuration and row type.
   */
  public static RowDataKeyGen instance(Configuration conf, RowType rowType) {
    return instance(conf, rowType, null, null);
  }

  /** Generates record keys for projected rows using the table's partition fields only for key encoding. */
  public static RowDataKeyGen instance(Configuration conf, RowType projectedRowType, String[] recordKeyFields) {
    return RowDataKeyGen.instance(conf, projectedRowType, recordKeyFields);
  }

  /**
   * Checks whether user provides any record key.
   */
  private static boolean hasRecordKey(String[] recordKeys) {
    return recordKeys.length > 0;
  }
}
