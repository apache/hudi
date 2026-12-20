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

import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.Option;

import lombok.AccessLevel;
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

  // Attached by the reader for this attempt and omitted from split checkpoints.
  @Setter
  @Nullable
  @ToString.Exclude
  private transient TableState readerTableState;

  // Derived lazily from basePath for split ordering and omitted from identity and checkpoints.
  @Getter(AccessLevel.NONE)
  @EqualsAndHashCode.Exclude
  @ToString.Exclude
  private transient volatile String baseFileInstant;

  // for failure recovering
  private int fileOffset;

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

  String baseFileInstant() {
    String instant = baseFileInstant;
    if (instant == null) {
      String parsed = basePath.isPresent() ? FSUtils.getCommitTime(basePath.get()) : "";
      // Base-file-only snapshots already hold the same instant in latestCommit.
      instant = parsed.equals(latestCommit) ? latestCommit : parsed;
      baseFileInstant = instant;
    }
    return instant;
  }
}
