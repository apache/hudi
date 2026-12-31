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

package org.apache.hudi.io;

import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.util.CommonClientUtils;

import java.util.Iterator;

public class AppendHandleFactory<T, I, K, O> extends WriteHandleFactory<T, I, K, O> {

  private final Option<ResolvedDeletionVectors> deletionVectors;

  public AppendHandleFactory() {
    this(Option.empty());
  }

  /**
   * @param deletionVectors the deletion vectors of the base files the write deletes from, if the table keeps its deletes
   *                        in deletion vectors. The handles created for the records of an existing file group then
   *                        write deletion vectors instead of log files; a new file group has no rows to delete
   */
  public AppendHandleFactory(Option<ResolvedDeletionVectors> deletionVectors) {
    this.deletionVectors = deletionVectors;
  }

  @Override
  public HoodieAppendHandle<T, I, K, O> create(final HoodieWriteConfig hoodieConfig, final String commitTime,
                                               final HoodieTable<T, I, K, O> hoodieTable, final String partitionPath,
                                               final String fileIdPrefix, final TaskContextSupplier sparkTaskContextSupplier) {

    String fileId = getNextFileId(fileIdPrefix);
    if (CommonClientUtils.shouldWriteNativeLogs(hoodieConfig)) {
      return new HoodieNativeLogAppendHandle<>(hoodieConfig, commitTime, hoodieTable, partitionPath,
          fileId, sparkTaskContextSupplier);
    }
    return new HoodieInlineLogAppendHandle<>(hoodieConfig, commitTime, hoodieTable, partitionPath,
        fileId, sparkTaskContextSupplier);
  }

  public HoodieAppendHandle<T, I, K, O> create(final HoodieWriteConfig hoodieConfig, final String commitTime,
                                               final HoodieTable<T, I, K, O> hoodieTable, final String partitionPath,
                                               final String fileId, final Iterator<HoodieRecord<T>> recordItr,
                                               final TaskContextSupplier sparkTaskContextSupplier) {
    if (deletionVectors.isPresent()) {
      return new DeletionVectorAppendHandle<>(hoodieConfig, commitTime, hoodieTable, partitionPath,
          fileId, recordItr, sparkTaskContextSupplier, deletionVectors.get());
    }
    if (CommonClientUtils.shouldWriteNativeLogs(hoodieConfig)) {
      return new HoodieNativeLogAppendHandle<>(hoodieConfig, commitTime, hoodieTable, partitionPath,
          fileId, recordItr, sparkTaskContextSupplier);
    }
    return new HoodieInlineLogAppendHandle<>(hoodieConfig, commitTime, hoodieTable, partitionPath,
        fileId, recordItr, sparkTaskContextSupplier);
  }
}
