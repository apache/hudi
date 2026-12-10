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

package org.apache.hudi.utilities.util.recordindex;

/**
 * What the record index validation concluded about one comparison key. Every constant but
 * {@link #MATCH} is a finding; one key may earn several.
 */
public enum RecordIndexVerdict {
  /** Two or more data rows for the key: record-key uniqueness is violated. */
  DUPLICATE_KEY,
  /** Two or more index entries for the key. */
  DUPLICATE_RLI_ENTRY,
  /** An index entry outside the file group (or, partitioned, the partition) its key maps to. */
  MISPLACED_ENTRY,
  /** One or more data rows and no index entry: a live key the index cannot find. */
  MISSING_IN_RLI,
  /** One or more index entries and no data row: an entry for a key that is not live. */
  STALE_ENTRY,
  /** One of each, pointing at different {@code (partition, fileId)}. */
  WRONG_LOCATION,
  /** One of each, same location, entry in its slot. */
  MATCH
}
