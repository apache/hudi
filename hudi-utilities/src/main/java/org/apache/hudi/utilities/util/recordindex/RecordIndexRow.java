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

package org.apache.hudi.utilities.util.recordindex;

import org.apache.hudi.common.util.ValidationUtils;

import org.apache.spark.Partitioner;

import java.io.Serializable;
import java.util.Comparator;
import java.util.Objects;

/**
 * One side's claim about where a record key lives: a data row read from a data file, or an RLI row
 * read from the record index. Both sides are shuffled together and meet in one task per key.
 *
 * <p>{@code keyScopePartition} is the scope a record key must be unique in: {@code ""} for a global
 * index, and for a partitioned index the data file's partition on a data row and the entry's stored
 * partition on an RLI row. Together with {@code recordKey} it is the comparison key. An entry sitting
 * in another partition's slot is flagged by the reader through {@code misplaced}. {@code partition}
 * is where the data file lives (data rows) or the partition the index entry stores (RLI rows).
 */
public final class RecordIndexRow implements Serializable {

  private static final long serialVersionUID = 1L;

  /** Which side a row was read from; declaration order is the sort order. */
  public enum Side {
    DATA, RLI
  }

  /** By {@code keyScopePartition}, then {@code recordKey}, then side, so a key's data rows precede its RLI rows. */
  public static final Comparator<RecordIndexRow> ORDER = new RowOrder();

  private final String keyScopePartition;
  private final String recordKey;
  private final Side side;
  private final String partition;
  private final String fileId;
  private final boolean misplaced;

  private RecordIndexRow(String keyScopePartition, String recordKey, Side side, String partition, String fileId,
                         boolean misplaced) {
    ValidationUtils.checkArgument(keyScopePartition != null && recordKey != null && partition != null && fileId != null,
        "RecordIndexRow requires a keyScopePartition, recordKey, partition and fileId");
    this.keyScopePartition = keyScopePartition;
    this.recordKey = recordKey;
    this.side = side;
    this.partition = partition;
    this.fileId = fileId;
    this.misplaced = misplaced;
  }

  public static RecordIndexRow data(String keyScopePartition, String recordKey, String partition, String fileId) {
    return new RecordIndexRow(keyScopePartition, recordKey, Side.DATA, partition, fileId, false);
  }

  /** @param misplaced the entry was read from a file group other than the one its key maps to */
  public static RecordIndexRow rli(String keyScopePartition, String recordKey, String partition, String fileId,
                                   boolean misplaced) {
    return new RecordIndexRow(keyScopePartition, recordKey, Side.RLI, partition, fileId, misplaced);
  }

  /** Routes on {@code (keyScopePartition, recordKey)} only, so both sides of a key reach the same task. */
  public static Partitioner partitioner(int numPartitions) {
    return new KeyHashPartitioner(numPartitions);
  }

  public String getKeyScopePartition() {
    return keyScopePartition;
  }

  public String getRecordKey() {
    return recordKey;
  }

  public boolean isData() {
    return side == Side.DATA;
  }

  public String getPartition() {
    return partition;
  }

  public String getFileId() {
    return fileId;
  }

  public boolean isMisplaced() {
    return misplaced;
  }

  /** {@code partition/fileId}, the form findings carry. */
  public String location() {
    return partition + "/" + fileId;
  }

  boolean sameKeyAs(RecordIndexRow other) {
    return keyScopePartition.equals(other.keyScopePartition) && recordKey.equals(other.recordKey);
  }

  boolean sameLocationAs(RecordIndexRow other) {
    return partition.equals(other.partition) && fileId.equals(other.fileId);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof RecordIndexRow)) {
      return false;
    }
    RecordIndexRow that = (RecordIndexRow) o;
    return side == that.side && misplaced == that.misplaced && keyScopePartition.equals(that.keyScopePartition)
        && recordKey.equals(that.recordKey) && partition.equals(that.partition) && fileId.equals(that.fileId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(keyScopePartition, recordKey, side, partition, fileId, misplaced);
  }

  @Override
  public String toString() {
    return side + "{keyScopePartition='" + keyScopePartition + "', recordKey='" + recordKey
        + "', location='" + location() + "'" + (misplaced ? ", misplaced" : "") + "}";
  }

  private static final class RowOrder implements Comparator<RecordIndexRow>, Serializable {
    private static final long serialVersionUID = 1L;

    @Override
    public int compare(RecordIndexRow a, RecordIndexRow b) {
      int c = a.keyScopePartition.compareTo(b.keyScopePartition);
      if (c != 0) {
        return c;
      }
      c = a.recordKey.compareTo(b.recordKey);
      return c != 0 ? c : a.side.compareTo(b.side);
    }
  }

  private static final class KeyHashPartitioner extends Partitioner {
    private static final long serialVersionUID = 1L;

    private final int numPartitions;

    private KeyHashPartitioner(int numPartitions) {
      ValidationUtils.checkArgument(numPartitions > 0, "numPartitions must be positive, got " + numPartitions);
      this.numPartitions = numPartitions;
    }

    @Override
    public int numPartitions() {
      return numPartitions;
    }

    @Override
    public int getPartition(Object key) {
      RecordIndexRow row = (RecordIndexRow) key;
      int hash = 31 * row.keyScopePartition.hashCode() + row.recordKey.hashCode();
      int mod = hash % numPartitions;
      return mod < 0 ? mod + numPartitions : mod;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof KeyHashPartitioner && ((KeyHashPartitioner) other).numPartitions == numPartitions;
    }

    @Override
    public int hashCode() {
      return numPartitions;
    }
  }
}
