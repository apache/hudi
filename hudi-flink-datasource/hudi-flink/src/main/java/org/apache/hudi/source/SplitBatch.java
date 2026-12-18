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

package org.apache.hudi.source;

import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.flink.util.CompressedSerializedValue;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;

/** Ordered splits for one reader. Only the original splits enter operator state. */
@Getter
@RequiredArgsConstructor
public final class SplitBatch implements Serializable {
  private static final long serialVersionUID = 1L;

  // Only append and bucket routing need an explicit reader ID.
  @Nullable
  private final Integer readerId;
  private final List<MergeOnReadInputSplit> splits;
  // Absent when the reader needs the current timeline at split open.
  @Nullable
  private final CompressedSerializedValue<TableState> serializedTableState;

  /** The first file ID routes the entire batch to its reader, or to its key group for unaligned checkpoints. */
  public String getRoutingFileId() {
    return splits.get(0).getFileId();
  }
}
