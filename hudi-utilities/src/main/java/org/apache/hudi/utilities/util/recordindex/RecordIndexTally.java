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

import org.apache.hudi.common.util.ValidationUtils;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * Per-verdict counts and the first {@code sampleLimit} samples of each, for the record index
 * validation. Mergeable, so tasks' tallies fold into one on the driver without the driver ever
 * holding more than {@code sampleLimit} samples per verdict.
 */
public final class RecordIndexTally implements Serializable {

  private static final long serialVersionUID = 1L;

  private final int sampleLimit;
  private final long[] counts = new long[RecordIndexVerdict.values().length];
  private final Map<RecordIndexVerdict, List<String>> samples = new EnumMap<>(RecordIndexVerdict.class);

  public RecordIndexTally(int sampleLimit) {
    ValidationUtils.checkArgument(sampleLimit >= 0, "sampleLimit must not be negative, got " + sampleLimit);
    this.sampleLimit = sampleLimit;
  }

  /** Counts one {@code verdict}; keeps {@code sample} if non-null and the verdict's samples are not full. */
  public void record(RecordIndexVerdict verdict, String sample) {
    counts[verdict.ordinal()]++;
    if (sample != null) {
      addSample(verdict, sample);
    }
  }

  /** Whether a sample for {@code verdict} would still be kept, so callers can skip building one. */
  public boolean hasSampleRoom(RecordIndexVerdict verdict) {
    List<String> kept = samples.get(verdict);
    return (kept == null ? 0 : kept.size()) < sampleLimit;
  }

  public long count(RecordIndexVerdict verdict) {
    return counts[verdict.ordinal()];
  }

  /** Every count except {@link RecordIndexVerdict#MATCH}, summed. */
  public long findingCount() {
    long total = 0;
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      if (verdict != RecordIndexVerdict.MATCH) {
        total += count(verdict);
      }
    }
    return total;
  }

  public List<String> samples(RecordIndexVerdict verdict) {
    List<String> kept = samples.get(verdict);
    return kept == null ? Collections.emptyList() : Collections.unmodifiableList(kept);
  }

  /** Folds {@code other} into this tally and returns this; samples stay capped at this tally's limit. */
  public RecordIndexTally merge(RecordIndexTally other) {
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      counts[verdict.ordinal()] += other.count(verdict);
      for (String sample : other.samples(verdict)) {
        if (!addSample(verdict, sample)) {
          break;
        }
      }
    }
    return this;
  }

  private boolean addSample(RecordIndexVerdict verdict, String sample) {
    List<String> kept = samples.computeIfAbsent(verdict, v -> new ArrayList<>());
    if (kept.size() >= sampleLimit) {
      return false;
    }
    kept.add(sample);
    return true;
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder("RecordIndexTally{");
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      sb.append(verdict).append('=').append(count(verdict)).append(verdict == RecordIndexVerdict.MATCH ? "" : ", ");
    }
    return sb.append('}').toString();
  }
}
