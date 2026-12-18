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

import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;

/** Assigns legacy and Source V2 splits to reader subtasks. */
public interface HoodieSplitAssigner {

  default int assign(HoodieSourceSplit split) {
    return assign(split.getSplitNum(), split.getPartitionPath(), split.getFileId());
  }

  int assign(int splitNumber, String partitionPath, String fileId);

  /** Legacy splits normally batch by destination reader, including across commit boundaries. */
  default int batchKey(MergeOnReadInputSplit split, boolean byKeyGroup) {
    return assign(split.getSplitNumber(), split.getPartitionPath(), split.getFileId());
  }
}
