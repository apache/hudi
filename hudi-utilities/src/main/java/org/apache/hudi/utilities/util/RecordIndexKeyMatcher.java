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

import java.io.Serializable;
import java.util.Iterator;

/**
 * Scans one sorted task's worth of {@link RecordIndexRow}s and gives every comparison key its
 * verdicts.
 *
 * <p>Input must be sorted by {@link RecordIndexRow#ORDER}; a row that sorts before its predecessor
 * fails the scan rather than splitting a key into two groups. State is one key at a time: per side a
 * count plus the first two rows, so a key with any number of duplicate copies costs the same memory.
 *
 * <p>The rows, in the order checked; a key earns every row that applies:
 * <ul>
 *   <li>data count {@code >= 2} → {@link RecordIndexVerdict#DUPLICATE_KEY};</li>
 *   <li>RLI count {@code >= 2} → {@link RecordIndexVerdict#DUPLICATE_RLI_ENTRY};</li>
 *   <li>an RLI row flagged misplaced by the reader → {@link RecordIndexVerdict#MISPLACED_ENTRY}. The
 *       partitioned-layout check of a stored partition other than its {@code cmpPartition} is defensive:
 *       the reader keys an entry by its stored partition, so the flag is the primary rule;</li>
 *   <li>data {@code >= 1}, RLI 0 → {@link RecordIndexVerdict#MISSING_IN_RLI};</li>
 *   <li>data 0, RLI {@code >= 1} → {@link RecordIndexVerdict#STALE_ENTRY};</li>
 *   <li>data 1, RLI 1, locations differ → {@link RecordIndexVerdict#WRONG_LOCATION};</li>
 *   <li>data 1, RLI 1, same location, not misplaced → {@link RecordIndexVerdict#MATCH}.</li>
 * </ul>
 * Findings go to the sink (when non-null) and the tally; a match is only counted.
 */
public final class RecordIndexKeyMatcher implements Serializable {

  private static final long serialVersionUID = 1L;

  /** Receives each finding as it is decided. Executor-local; never serialized. */
  public interface FindingSink {
    void accept(RecordIndexVerdict verdict, String cmpPartition, String recordKey, String dataLocations,
                String rliLocations);
  }

  private final boolean partitionedLayout;
  private final int sampleLimit;

  /**
   * @param partitionedLayout the record index is partitioned, so an entry must store its slot's partition
   * @param sampleLimit       samples kept per verdict in the returned tally
   */
  public RecordIndexKeyMatcher(boolean partitionedLayout, int sampleLimit) {
    this.partitionedLayout = partitionedLayout;
    this.sampleLimit = sampleLimit;
  }

  /** @param sink receives every finding; {@code null} when only counts and samples are wanted */
  public RecordIndexTally match(Iterator<RecordIndexRow> sorted, FindingSink sink) {
    RecordIndexTally tally = new RecordIndexTally(sampleLimit);
    Group group = new Group();
    RecordIndexRow previous = null;
    while (sorted.hasNext()) {
      RecordIndexRow row = sorted.next();
      if (previous != null && RecordIndexRow.ORDER.compare(previous, row) > 0) {
        throw new IllegalStateException("record index rows are not sorted: " + row + " follows " + previous);
      }
      if (previous != null && !previous.sameKeyAs(row)) {
        decide(group, tally, sink);
        group.clear();
      }
      group.add(row, partitionedLayout);
      previous = row;
    }
    if (previous != null) {
      decide(group, tally, sink);
    }
    return tally;
  }

  private static void decide(Group g, RecordIndexTally tally, FindingSink sink) {
    if (g.dataCount >= 2) {
      BranchBeacon.hit(Branch.RLI_DUPLICATE_KEY);
      report(RecordIndexVerdict.DUPLICATE_KEY, g, tally, sink);
    }
    if (g.rliCount >= 2) {
      BranchBeacon.hit(Branch.RLI_DUPLICATE_ENTRY);
      report(RecordIndexVerdict.DUPLICATE_RLI_ENTRY, g, tally, sink);
    }
    if (g.anyMisplaced) {
      BranchBeacon.hit(Branch.RLI_MISPLACED_ENTRY);
      report(RecordIndexVerdict.MISPLACED_ENTRY, g, tally, sink);
    }
    if (g.dataCount >= 1 && g.rliCount == 0) {
      BranchBeacon.hit(Branch.RLI_MISSING);
      report(RecordIndexVerdict.MISSING_IN_RLI, g, tally, sink);
    } else if (g.dataCount == 0 && g.rliCount >= 1) {
      BranchBeacon.hit(Branch.RLI_STALE);
      report(RecordIndexVerdict.STALE_ENTRY, g, tally, sink);
    } else if (g.dataCount == 1 && g.rliCount == 1) {
      if (!g.data1.sameLocationAs(g.rli1)) {
        BranchBeacon.hit(Branch.RLI_WRONG_LOCATION);
        report(RecordIndexVerdict.WRONG_LOCATION, g, tally, sink);
      } else if (!g.anyMisplaced) {
        BranchBeacon.hit(Branch.RLI_MATCH);
        tally.record(RecordIndexVerdict.MATCH, null);
      }
    }
  }

  private static void report(RecordIndexVerdict verdict, Group g, RecordIndexTally tally, FindingSink sink) {
    boolean sample = tally.hasSampleRoom(verdict);
    if (sink == null && !sample) {
      tally.record(verdict, null);
      return;
    }
    RecordIndexRow any = g.data1 != null ? g.data1 : g.rli1;
    String dataLocations = locations(g.data1, g.data2, g.dataCount);
    String rliLocations = locations(g.rli1, g.rli2, g.rliCount);
    if (sink != null) {
      sink.accept(verdict, any.getCmpPartition(), any.getRecordKey(), dataLocations, rliLocations);
    }
    // Built only while the verdict still has sample room: findings can number in the millions.
    tally.record(verdict, !sample ? null : verdict + " cmpPartition='" + any.getCmpPartition() + "' key='"
        + any.getRecordKey() + "' data=[" + dataLocations + "] rli=[" + rliLocations + "]");
  }

  /** The retained locations, with the total when more copies were seen than kept. */
  private static String locations(RecordIndexRow first, RecordIndexRow second, long count) {
    if (first == null) {
      return "";
    }
    StringBuilder sb = new StringBuilder(first.location());
    if (second != null) {
      sb.append(", ").append(second.location());
    }
    if (count > 2) {
      sb.append(" (").append(count).append(" total)");
    }
    return sb.toString();
  }

  /** One key's rows: counts and the first two of each side. */
  private static final class Group {
    long dataCount;
    long rliCount;
    RecordIndexRow data1;
    RecordIndexRow data2;
    RecordIndexRow rli1;
    RecordIndexRow rli2;
    boolean anyMisplaced;

    void add(RecordIndexRow row, boolean partitionedLayout) {
      if (row.isData()) {
        dataCount++;
        if (data1 == null) {
          data1 = row;
        } else if (data2 == null) {
          data2 = row;
        }
        return;
      }
      rliCount++;
      if (rli1 == null) {
        rli1 = row;
      } else if (rli2 == null) {
        rli2 = row;
      }
      if (row.isMisplaced() || (partitionedLayout && !row.getPartition().equals(row.getCmpPartition()))) {
        anyMisplaced = true;
      }
    }

    void clear() {
      dataCount = 0;
      rliCount = 0;
      data1 = null;
      data2 = null;
      rli1 = null;
      rli2 = null;
      anyMisplaced = false;
    }
  }
}
