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

package org.apache.hudi.source.split;

import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.util.Option;

import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.apache.flink.api.connector.source.SourceSplit;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Hoodie SourceSplit implementation for source V2. It has the same semantic to the {@link org.apache.hudi.table.format.mor.MergeOnReadInputSplit}.
 */
@Getter
@EqualsAndHashCode
@ToString
public class HoodieSourceSplit implements SourceSplit, Serializable {
  public static AtomicInteger SPLIT_ID_GEN = new AtomicInteger(-1);
  private static final long serialVersionUID = 1L;
  private static final long NUM_NO_CONSUMPTION = 0L;

  // the split number
  private final int splitNum;
  // the base file of a file slice
  private final Option<String> basePath;
  // change log files of a file slice
  private final Option<List<String>> logPaths;
  // the base table path
  private final String tablePath;
  // partition path
  private final String partitionPath;
  // source merge type
  private final String mergeType;
  // latest commit time
  private final String latestCommit;
  // instant range
  private final Option<InstantRange> instantRange;
  // file id of file splice
  @Setter
  protected String fileId;

  // for streaming reader to record the consumed offset,
  // which is the start of next round reading.
  private long consumed = NUM_NO_CONSUMPTION;

  // for failure recovering
  private int fileOffset;

  // whether the split comes from the checkpointed state of a source reader
  @EqualsAndHashCode.Exclude
  private boolean restored;

  public HoodieSourceSplit(
      int splitNum,
      @Nullable String basePath,
      Option<List<String>> logPaths,
      String tablePath,
      String partitionPath,
      String mergeType,
      String latestCommit,
      String fileId,
      Option<InstantRange> instantRange) {
    this.splitNum = splitNum;
    this.basePath = Option.ofNullable(basePath);
    this.logPaths = logPaths;
    this.tablePath = tablePath;
    this.partitionPath = partitionPath;
    this.mergeType = mergeType;
    this.latestCommit = latestCommit;
    this.fileId = fileId;
    this.fileOffset = 0;
    this.instantRange = instantRange;
  }

  /**
   * Copies {@code split}, including its position.
   */
  protected HoodieSourceSplit(HoodieSourceSplit split) {
    this.splitNum = split.splitNum;
    this.basePath = split.basePath;
    this.logPaths = split.logPaths;
    this.tablePath = split.tablePath;
    this.partitionPath = split.partitionPath;
    this.mergeType = split.mergeType;
    this.latestCommit = split.latestCommit;
    this.instantRange = split.instantRange;
    this.fileId = split.fileId;
    this.consumed = split.consumed;
    this.fileOffset = split.fileOffset;
    this.restored = split.restored;
  }

  /**
   * Returns a copy of this split at the same position, marked as restored. A source reader
   * checkpoints such copies, so that a split it gets back on restore can be told apart from a split
   * assigned by the enumerator.
   */
  public HoodieSourceSplit restoredCopy() {
    HoodieSourceSplit copy = copy();
    copy.restored = true;
    return copy;
  }

  /**
   * Copies this split, including its position. Subclasses with fields of their own override it.
   */
  protected HoodieSourceSplit copy() {
    return new HoodieSourceSplit(this);
  }

  void markRestored() {
    this.restored = true;
  }

  @Override
  public String splitId() {
    return String.join(":", String.valueOf(splitNum), fileId);
  }

  /** Stable across restore when the split number can be reused for a later commit. */
  public String trackingKey() {
    return String.join("\0", splitId(), Objects.toString(partitionPath, ""), Objects.toString(latestCommit, ""));
  }

  public void consume() {
    this.consumed += 1L;
  }

  public boolean isConsumed() {
    return this.consumed != NUM_NO_CONSUMPTION;
  }

  public void updatePosition(int newFileOffset, long newRecordOffset) {
    fileOffset = newFileOffset;
    consumed = newRecordOffset;
  }
}
