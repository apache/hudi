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

package org.apache.hudi.utilities.util;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * How the record index's file groups are laid out, and which file group a record key belongs in.
 *
 * <p>Mirrors the metadata writer's record tagger: a key hashes with
 * {@link HoodieTableMetadataUtil#mapRecordKeyToFileGroupIndex} over the bare record key, and the
 * result indexes the file groups sorted by file id, per data partition for a partitioned index.
 * Holds the file ids only, so it is small enough to broadcast or ship with a closure.
 */
public final class RecordIndexLayout implements Serializable {

  private static final long serialVersionUID = 1L;
  private static final String GLOBAL = "";

  private final boolean partitioned;
  // Data partition (GLOBAL for a global index) to its file ids, sorted as the writer sorts them.
  private final Map<String, List<String>> fileIdsByDataPartition;

  private RecordIndexLayout(boolean partitioned, Map<String, List<String>> fileIdsByDataPartition) {
    this.partitioned = partitioned;
    this.fileIdsByDataPartition = fileIdsByDataPartition;
  }

  /**
   * Builds the layout from the latest file slices of the {@code record_index} metadata partition.
   *
   * @throws IllegalArgumentException if the slices mix global and partitioned file ids
   */
  public static RecordIndexLayout of(List<FileSlice> rliSlices) {
    boolean partitioned = !rliSlices.isEmpty() && HoodieTableMetadataUtil.verifyRLIFile(rliSlices.get(0).getFileId(), true);
    Map<String, List<String>> fileIds = new HashMap<>();
    for (FileSlice slice : rliSlices) {
      String fileId = slice.getFileId();
      if (HoodieTableMetadataUtil.verifyRLIFile(fileId, true) != partitioned) {
        throw new IllegalArgumentException(String.format("Record index file group %s does not match the %s layout of %s",
            fileId, partitioned ? "partitioned" : "global", rliSlices.get(0).getFileId()));
      }
      String dataPartition = partitioned ? HoodieTableMetadataUtil.getDataTablePartitionNameFromFileGroupName(fileId) : GLOBAL;
      fileIds.computeIfAbsent(dataPartition, p -> new ArrayList<>()).add(fileId);
    }
    fileIds.values().forEach(Collections::sort);
    return new RecordIndexLayout(partitioned, fileIds);
  }

  public boolean isPartitioned() {
    return partitioned;
  }

  /**
   * Number of record index file groups for {@code dataPartition}; a global index ignores the partition.
   */
  public int fileGroupCount(String dataPartition) {
    List<String> fileIds = fileIdsByDataPartition.get(partitioned ? dataPartition : GLOBAL);
    return fileIds == null ? 0 : fileIds.size();
  }

  /**
   * The record index file id the writer assigns {@code recordKey} to, or null when
   * {@code dataPartition} has no file group (a partitioned index) or the index has none.
   */
  public String expectedFileId(String dataPartition, String recordKey) {
    List<String> fileIds = fileIdsByDataPartition.get(partitioned ? dataPartition : GLOBAL);
    if (fileIds == null) {
      return null;
    }
    return fileIds.get(HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(recordKey, fileIds.size()));
  }

  /**
   * The data partition a record index file group indexes; empty for a global index.
   */
  public String dataPartitionOf(String rliFileId) {
    return partitioned ? HoodieTableMetadataUtil.getDataTablePartitionNameFromFileGroupName(rliFileId) : GLOBAL;
  }
}
