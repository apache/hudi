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

package org.apache.hudi.table.format.mor;

import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.table.read.TableState;

import lombok.Getter;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;

/**
 * Schemas and input splits for a merge-on-read scan.
 */
@Getter
public class MergeOnReadTableState<T> implements Serializable {

  private static final long serialVersionUID = 1L;

  private final RowType rowType;
  private final RowType requiredRowType;
  private final String tableSchema;
  private final String requiredSchema;
  private final List<T> inputSplits;
  // Bounded scans ship their planning snapshot with the splits. Streaming batches supply their own.
  @Nullable
  private final TableState planningSnapshot;
  private final int operationPos;

  public MergeOnReadTableState(
      RowType rowType,
      RowType requiredRowType,
      String tableSchema,
      String requiredSchema,
      List<T> inputSplits) {
    this(rowType, requiredRowType, tableSchema, requiredSchema, inputSplits, null);
  }

  public MergeOnReadTableState(
      RowType rowType,
      RowType requiredRowType,
      String tableSchema,
      String requiredSchema,
      List<T> inputSplits,
      @Nullable TableState planningSnapshot) {
    this.rowType = rowType;
    this.requiredRowType = requiredRowType;
    this.tableSchema = tableSchema;
    this.requiredSchema = requiredSchema;
    this.inputSplits = inputSplits;
    this.planningSnapshot = planningSnapshot;
    this.operationPos = rowType.getFieldIndex(HoodieRecord.OPERATION_METADATA_FIELD);
  }

  public int[] getRequiredPositions() {
    final List<String> fieldNames = rowType.getFieldNames();
    return requiredRowType.getFieldNames().stream()
        .map(fieldNames::indexOf)
        .mapToInt(i -> i)
        .toArray();
  }
}
