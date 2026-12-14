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

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;

import lombok.Getter;
import lombok.Setter;
import org.apache.flink.core.io.InputSplit;

import javax.annotation.Nullable;

import java.util.List;
import java.util.function.Predicate;

import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/**
 * Represents an input split of source, actually a data bucket.
 */
@Getter
public class MergeOnReadInputSplit implements InputSplit {
  private static final long serialVersionUID = 1L;

  private static final long NUM_NO_CONSUMPTION = 0L;

  private final int splitNum;
  private final Option<String> basePath;
  private final Option<List<String>> logPaths;
  private final String latestCommit;
  private final String tablePath;
  private final long maxCompactionMemoryInBytes;
  private final String mergeType;
  private final Option<InstantRange> instantRange;
  private final String partitionPath;
  @Setter
  protected String fileId;

  // for streaming reader to record the consumed offset,
  // which is the start of next round reading.
  private long consumed = NUM_NO_CONSUMPTION;

  // Splits in one discovery share the compressed value until the first split is opened.
  @Setter
  @Nullable
  private transient Lazy<TableState> tableState;

  @Nullable
  public TableState getTableState() {
    return tableState == null ? null : tableState.get();
  }

  public MergeOnReadInputSplit(
      int splitNum,
      @Nullable String basePath,
      Option<List<String>> logPaths,
      String latestCommit,
      String tablePath,
      long maxCompactionMemoryInBytes,
      String mergeType,
      @Nullable InstantRange instantRange,
      String fileId,
      String partitionPath) {
    this.splitNum = splitNum;
    this.basePath = Option.ofNullable(basePath);
    this.logPaths = logPaths;
    this.latestCommit = latestCommit;
    this.tablePath = tablePath;
    this.maxCompactionMemoryInBytes = maxCompactionMemoryInBytes;
    this.mergeType = mergeType;
    this.instantRange = Option.ofNullable(instantRange);
    this.fileId = fileId;
    this.partitionPath = partitionPath;
  }

  /**
   * Selects newly discovered or restored streaming splits that can share {@link TableState}.
   *
   * <p>Pre-v8 writers can append pending blocks to a log selected by an earlier commit. An exact
   * set of completed instants excludes those blocks, but an earliest-to-end range can include them.
   * If an older write completes before open, the reader needs the current timeline because V1
   * discovery advances by requested time and later polls can miss the write.
   */
  public static Predicate<MergeOnReadInputSplit> canShareTableState(HoodieTableMetaClient metaClient) {
    if (metaClient.getTableConfig().getTableVersion().greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      return split -> true;
    }
    // Include REQUESTED because a writer can create logs between loading the timeline and listing files.
    Lazy<Option<HoodieInstant>> firstPending = Lazy.lazily(() ->
        metaClient.getCommitsTimeline().filterInflightsAndRequested().firstInstant());
    return split -> split.logPaths.map(List::isEmpty).orElse(true)
        || split.instantRange.map(range -> range.getRangeType() == InstantRange.RangeType.EXACT_MATCH).orElse(false)
        || firstPending.get().map(instant -> compareTimestamps(split.latestCommit, LESSER_THAN, instant.requestedTime())).orElse(true);
  }

  @Override
  public int getSplitNumber() {
    return this.splitNum;
  }

  public void consume() {
    this.consumed += 1L;
  }

  public boolean isConsumed() {
    return this.consumed != NUM_NO_CONSUMPTION;
  }

  @Override
  public String toString() {
    return "MergeOnReadInputSplit{"
        + "splitNum=" + splitNum
        + ", basePath=" + basePath
        + ", logPaths=" + logPaths
        + ", latestCommit='" + latestCommit + '\''
        + ", tablePath='" + tablePath + '\''
        + ", maxCompactionMemoryInBytes=" + maxCompactionMemoryInBytes
        + ", mergeType='" + mergeType + '\''
        + ", instantRange=" + instantRange
        + ", partitionPath='" + partitionPath + '\''
        + '}';
  }
}
