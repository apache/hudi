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

import org.apache.flink.annotation.Internal;

import javax.annotation.Nullable;

import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;

/**
 * Interface for continuously discover new splits from active timeline.
 */
@Internal
public interface HoodieContinuousSplitDiscover {

  /** Discover the files appended between {@code lastInstant} and the last commit of current table */
  HoodieContinuousSplitBatch discoverSplits(String lastInstant);

  /** Earliest completion of a readable commit left after this discovery offset. */
  @Nullable
  default Instant getOldestUndiscovered(@Nullable String offset, boolean reloadTimeline) {
    return null;
  }

  /** Oldest known commit completion time for each split, keyed by its tracking key. */
  default Map<String, Instant> getSplitCompletionTimes(Collection<HoodieSourceSplit> splits) {
    return Collections.emptyMap();
  }
}
