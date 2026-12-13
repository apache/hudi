/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.common.table.read;

import org.apache.hudi.common.model.HoodieOperation;
import org.apache.hudi.common.model.HoodieRecordLocation;

/**
 * Gives the records a file group reader returns the position of their row in the base file. The reader returns the
 * rows of the base file in order, before the records only the log files hold, and drops a deleted row after telling
 * this callback, as a delete or as a deleted duplicate of an earlier row with its key, so a returned record's row
 * comes after every row returned or deleted before it. A record only the log files hold is reported to this callback
 * as an insert before it is returned, and has no position.
 */
public class RowPositionCounter<R> implements BaseFileUpdateCallback<R> {
  private final boolean hasBaseFile;
  private long nextPosition = 0L;
  private boolean pastBaseFile = false;

  public RowPositionCounter(boolean hasBaseFile) {
    this.hasBaseFile = hasBaseFile;
  }

  /** The position of the row of the record the reader returns next. */
  public long next() {
    return hasBaseFile && !pastBaseFile ? nextPosition++ : HoodieRecordLocation.INVALID_POSITION;
  }

  /** Called for a row of the base file the reader deletes, reported with its key, with the position of the row. */
  protected void onDeletedRow(String recordKey, long position) {
  }

  @Override
  public void onUpdate(String recordKey, BufferedRecord<R> previousRecord, BufferedRecord<R> mergedRecord) {
  }

  @Override
  public void onInsert(String recordKey, BufferedRecord<R> newRecord) {
    pastBaseFile = true;
  }

  @Override
  public void onDelete(String recordKey, BufferedRecord<R> previousRecord, HoodieOperation hoodieOperation) {
    if (previousRecord != null) {
      onDeletedRow(recordKey, next());
    }
  }

  @Override
  public void onDeletedDuplicate() {
    next();
  }

  @Override
  public void onFailure(String recordKey) {
  }
}
