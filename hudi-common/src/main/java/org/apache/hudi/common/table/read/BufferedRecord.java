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

package org.apache.hudi.common.table.read;

import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.model.HoodieOperation;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.OrderingValues;

import lombok.Getter;
import lombok.Setter;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;
import java.util.function.UnaryOperator;

/**
 * Buffered Record used by file group reader.
 *
 * @param <T> The type of the engine specific row.
 */
@Getter
public class BufferedRecord<T> implements Serializable {

  private String recordKey;
  private final Comparable orderingValue;
  private T record;
  private final Integer schemaId;
  @Nullable
  @Setter
  private HoodieOperation hoodieOperation;
  /**
   * Whether this record comes after a delete with no ordering value for the same key in the log files.
   * Such a delete removes every older version of the record, the base file record included, so this
   * record replaces the base file record whatever their ordering values.
   */
  private boolean afterCommitTimeOrderingDelete;

  public BufferedRecord() {
    this(null, null, null, null, null);
  }

  public BufferedRecord(String recordKey, Comparable orderingValue, T record, Integer schemaId, @Nullable HoodieOperation hoodieOperation) {
    this(recordKey, orderingValue, record, schemaId, hoodieOperation, false);
  }

  public BufferedRecord(String recordKey, Comparable orderingValue, T record, Integer schemaId, @Nullable HoodieOperation hoodieOperation,
                        boolean afterCommitTimeOrderingDelete) {
    this.recordKey = recordKey;
    this.orderingValue = orderingValue;
    this.record = record;
    this.schemaId = schemaId;
    this.hoodieOperation = hoodieOperation;
    this.afterCommitTimeOrderingDelete = afterCommitTimeOrderingDelete;
  }

  public boolean isDelete() {
    return HoodieOperation.isDelete(hoodieOperation) || HoodieOperation.isUpdateBefore(hoodieOperation);
  }

  public boolean isEmpty() {
    return record == null;
  }

  public boolean isCommitTimeOrderingDelete() {
    return isDelete() && OrderingValues.isDefault(orderingValue);
  }

  /**
   * Marks this record as coming after a delete with no ordering value, see {@link #afterCommitTimeOrderingDelete}.
   */
  public BufferedRecord<T> markAfterCommitTimeOrderingDelete() {
    this.afterCommitTimeOrderingDelete = true;
    return this;
  }

  public BufferedRecord<T> toBinary(RecordContext<T> recordContext) {
    if (record != null) {
      HoodieSchema schema = recordContext.getSchemaFromBufferRecord(this);
      // Schema can be null in test scenarios where schemas are not registered in the RecordContext (e.g. in tests)
      if (schema != null) {
        record = recordContext.seal(schema, recordContext.toBinaryRow(schema, record));
      }
    }
    return this;
  }

  public BufferedRecord<T> seal(RecordContext<T> recordContext) {
    if (record != null) {
      HoodieSchema schema = recordContext.getSchemaFromBufferRecord(this);
      this.record = recordContext.seal(schema, record);
    }
    return this;
  }

  public BufferedRecord<T> project(UnaryOperator<T> converter) {
    if (record != null) {
      this.record = converter.apply(record);
    }
    return this;
  }

  public BufferedRecord<T> replaceRecord(T record) {
    this.record = record;
    return this;
  }

  public BufferedRecord<T> replaceRecordKey(String recordKey) {
    this.recordKey = recordKey;
    return this;
  }

  // Intentionally not using @EqualsAndHashCode: Lombok generates instanceof/canEqual based equality,
  // while this class requires exact runtime-class equality via getClass()
  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    BufferedRecord<?> that = (BufferedRecord<?>) o;
    return Objects.equals(recordKey, that.recordKey) && Objects.equals(orderingValue, that.orderingValue)
        && Objects.equals(record, that.record) && Objects.equals(schemaId, that.schemaId) && hoodieOperation == that.hoodieOperation
        && afterCommitTimeOrderingDelete == that.afterCommitTimeOrderingDelete;
  }

  @Override
  public int hashCode() {
    return Objects.hash(recordKey, orderingValue, record, schemaId, hoodieOperation, afterCommitTimeOrderingDelete);
  }
}
