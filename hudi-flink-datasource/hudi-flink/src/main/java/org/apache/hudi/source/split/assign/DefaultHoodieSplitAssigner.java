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

package org.apache.hudi.source.split.assign;

import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;

import org.apache.flink.runtime.state.KeyGroupRangeAssignment;

/**
 * Default implementation of {@link HoodieSplitAssigner} that assigns Hoodie
 * source splits to task IDs by hashing the file ID.
 */
public class DefaultHoodieSplitAssigner implements HoodieSplitAssigner {
  private final int parallelism;
  private final int maxParallelism;

  /**
   * Creates a new DefaultHoodieSplitAssigner.
   *
   * @param parallelism the number of parallel tasks (must be positive)
   * @throws IllegalArgumentException if parallelism is less than or equal to 0
   */
  public DefaultHoodieSplitAssigner(int parallelism) {
    this(parallelism, -1);
  }

  DefaultHoodieSplitAssigner(int parallelism, int maxParallelism) {
    if (parallelism <= 0) {
      throw new IllegalArgumentException("Parallelism must be positive, but was: " + parallelism);
    }
    this.parallelism = parallelism;
    this.maxParallelism = maxParallelism > 0 ? maxParallelism : KeyGroupRangeAssignment.computeDefaultMaxParallelism(parallelism);
  }

  @Override
  public int assign(int splitNumber, String partitionPath, String fileId) {
    return KeyGroupRangeAssignment.assignKeyToParallelOperator(fileId, maxParallelism, parallelism);
  }

  @Override
  public int batchKey(MergeOnReadInputSplit split, boolean byKeyGroup) {
    return byKeyGroup ? KeyGroupRangeAssignment.assignToKeyGroup(split.getFileId(), maxParallelism)
        : HoodieSplitAssigner.super.batchKey(split, false);
  }
}
