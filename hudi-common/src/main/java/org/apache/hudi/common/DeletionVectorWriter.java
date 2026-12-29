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

package org.apache.hudi.common;

import org.apache.hudi.common.util.Option;

import java.io.Closeable;
import java.util.List;

/**
 * Writes the deletion vectors of one append handle to one file, see {@link DeletionVectorSupport#newWriter}.
 */
public interface DeletionVectorWriter extends Closeable {

  /**
   * Adds a deleted row of a data file. The rows of a data file are added once each, in ascending order of position.
   *
   * @param dataFilePath full path of the base file the row is in
   * @param position     position of the row in the base file, not deleted by {@code previous}
   * @param previous     deletion vector of the data file before this write, the same for every row of the data file. The
   *                     new deletion vector replaces it, so it also deletes the rows this one deletes
   */
  void delete(String dataFilePath, long position, Option<DeletionVectorRef> previous);

  /**
   * Completes the file and returns the new deletion vectors, one per data file. Called once, after the last
   * {@link #delete} and before {@link #close}. A writer closed without it was abandoned.
   */
  List<DeletionVectorWriteResult> result();
}
