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

import org.apache.spark.Partitioner;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.apache.hudi.utilities.util.RecordIndexVerdict.DUPLICATE_KEY;
import static org.apache.hudi.utilities.util.RecordIndexVerdict.DUPLICATE_RLI_ENTRY;
import static org.apache.hudi.utilities.util.RecordIndexVerdict.MATCH;
import static org.apache.hudi.utilities.util.RecordIndexVerdict.MISPLACED_ENTRY;
import static org.apache.hudi.utilities.util.RecordIndexVerdict.MISSING_IN_RLI;
import static org.apache.hudi.utilities.util.RecordIndexVerdict.STALE_ENTRY;
import static org.apache.hudi.utilities.util.RecordIndexVerdict.WRONG_LOCATION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestRecordIndexKeyMatcher {

  private static final String P1 = "2024/01/01";
  private static final String P2 = "2024/01/02";

  /** One sink call, as the matcher delivered it. */
  private static final class Finding {
    final RecordIndexVerdict verdict;
    final String cmpPartition;
    final String recordKey;
    final String dataLocations;
    final String rliLocations;

    Finding(RecordIndexVerdict verdict, String cmpPartition, String recordKey, String dataLocations, String rliLocations) {
      this.verdict = verdict;
      this.cmpPartition = cmpPartition;
      this.recordKey = recordKey;
      this.dataLocations = dataLocations;
      this.rliLocations = rliLocations;
    }
  }

  private static final class Run {
    final List<Finding> findings = new ArrayList<>();
    RecordIndexTally tally;
    Set<Branch> branches;
  }

  private static Run run(boolean partitioned, RecordIndexRow... rows) {
    List<RecordIndexRow> sorted = new ArrayList<>(Arrays.asList(rows));
    sorted.sort(RecordIndexRow.ORDER);
    return run(partitioned, sorted.iterator());
  }

  private static Run run(boolean partitioned, Iterator<RecordIndexRow> sorted) {
    Run run = new Run();
    RecordIndexKeyMatcher matcher = new RecordIndexKeyMatcher(partitioned, 10);
    run.branches = BranchBeacons.takenBy(() -> run.tally = matcher.match(sorted,
        (v, cmp, key, d, r) -> run.findings.add(new Finding(v, cmp, key, d, r))));
    return run;
  }

  private static RecordIndexRow data(String cmp, String key, String partition, String fileId) {
    return RecordIndexRow.data(cmp, key, partition, fileId);
  }

  private static RecordIndexRow rli(String cmp, String key, String partition, String fileId) {
    return RecordIndexRow.rli(cmp, key, partition, fileId, false);
  }

  private static Set<RecordIndexVerdict> verdictsOf(Run run) {
    Set<RecordIndexVerdict> verdicts = EnumSet.noneOf(RecordIndexVerdict.class);
    for (Finding finding : run.findings) {
      verdicts.add(finding.verdict);
    }
    return verdicts;
  }

  private static void assertOnly(Run run, RecordIndexVerdict verdict, Branch branch) {
    for (RecordIndexVerdict v : RecordIndexVerdict.values()) {
      assertEquals(v == verdict ? 1L : 0L, run.tally.count(v), "count of " + v);
    }
    assertTrue(run.branches.contains(branch), "expected " + branch + ", took " + run.branches);
  }

  // ------------------------------------------------------------------ one test per table row

  @Test
  void duplicateKey() {
    Run run = run(false, data("", "k", P1, "f1"), data("", "k", P1, "f2"));
    assertEquals(1L, run.tally.count(DUPLICATE_KEY));
    assertEquals(0L, run.tally.count(MATCH));
    assertTrue(run.branches.contains(Branch.RLI_DUPLICATE_KEY));
    assertEquals(EnumSet.of(DUPLICATE_KEY), verdictsOf(run(false,
        data("", "k", P1, "f1"), data("", "k", P1, "f2"), rli("", "k", P1, "f1"))));
    Finding finding = run.findings.get(0);
    assertEquals(DUPLICATE_KEY, finding.verdict);
    assertEquals("k", finding.recordKey);
    assertEquals(P1 + "/f1, " + P1 + "/f2", finding.dataLocations);
  }

  @Test
  void duplicateRliEntry() {
    Run run = run(false, data("", "k", P1, "f1"), rli("", "k", P1, "f1"), rli("", "k", P1, "f2"));
    assertEquals(1L, run.tally.count(DUPLICATE_RLI_ENTRY));
    assertEquals(0L, run.tally.count(MATCH));
    assertEquals(0L, run.tally.count(WRONG_LOCATION));
    assertTrue(run.branches.contains(Branch.RLI_DUPLICATE_ENTRY));
    assertEquals(EnumSet.of(DUPLICATE_RLI_ENTRY), verdictsOf(run));
  }

  @Test
  void misplacedEntryFlaggedByReader() {
    Run run = run(false, data("", "k", P1, "f1"), RecordIndexRow.rli("", "k", P1, "f1", true));
    assertOnly(run, MISPLACED_ENTRY, Branch.RLI_MISPLACED_ENTRY);
  }

  @Test
  void misplacedEntryStoredPartitionDiffersUnderPartitionedLayout() {
    Run run = run(true, data(P1, "k", P1, "f1"), rli(P1, "k", P2, "f1"));
    assertEquals(1L, run.tally.count(MISPLACED_ENTRY));
    assertEquals(1L, run.tally.count(WRONG_LOCATION));
    assertEquals(0L, run.tally.count(MATCH));
    assertEquals(EnumSet.of(MISPLACED_ENTRY, WRONG_LOCATION), verdictsOf(run));
    assertTrue(run.branches.containsAll(EnumSet.of(Branch.RLI_MISPLACED_ENTRY, Branch.RLI_WRONG_LOCATION)));
  }

  @Test
  void storedPartitionIsNotASlotUnderGlobalLayout() {
    Run run = run(false, data("", "k", P1, "f1"), rli("", "k", P1, "f1"));
    assertOnly(run, MATCH, Branch.RLI_MATCH);
  }

  @Test
  void missingInRli() {
    Run run = run(false, data("", "k", P1, "f1"));
    assertOnly(run, MISSING_IN_RLI, Branch.RLI_MISSING);
    assertEquals("", run.findings.get(0).rliLocations);
  }

  @Test
  void staleEntry() {
    Run run = run(false, rli("", "k", P1, "f1"));
    assertOnly(run, STALE_ENTRY, Branch.RLI_STALE);
    assertEquals("", run.findings.get(0).dataLocations);
  }

  @Test
  void wrongLocationByFileId() {
    Run run = run(false, data("", "k", P1, "f1"), rli("", "k", P1, "f2"));
    assertOnly(run, WRONG_LOCATION, Branch.RLI_WRONG_LOCATION);
  }

  @Test
  void wrongLocationByPartition() {
    Run run = run(false, data("", "k", P1, "f1"), rli("", "k", P2, "f1"));
    assertOnly(run, WRONG_LOCATION, Branch.RLI_WRONG_LOCATION);
  }

  @Test
  void match() {
    Run run = run(false, data("", "k", P1, "f1"), rli("", "k", P1, "f1"));
    assertOnly(run, MATCH, Branch.RLI_MATCH);
    assertTrue(run.findings.isEmpty(), "a match is counted, not reported");
    assertTrue(run.tally.samples(MATCH).isEmpty());
  }

  // ------------------------------------------------------------------------------ the rest

  @Test
  void duplicatedLiveKeyWithNoEntryIsAlsoMissing() {
    Run run = run(false, data("", "k", P1, "f1"), data("", "k", P1, "f2"));
    assertEquals(EnumSet.of(DUPLICATE_KEY, MISSING_IN_RLI), verdictsOf(run));
    assertTrue(run.branches.containsAll(EnumSet.of(Branch.RLI_DUPLICATE_KEY, Branch.RLI_MISSING)));
  }

  @Test
  void duplicatedEntryForNoLiveKeyIsAlsoStale() {
    Run run = run(false, rli("", "k", P1, "f1"), rli("", "k", P1, "f2"));
    assertEquals(EnumSet.of(DUPLICATE_RLI_ENTRY, STALE_ENTRY), verdictsOf(run));
    assertTrue(run.branches.containsAll(EnumSet.of(Branch.RLI_DUPLICATE_ENTRY, Branch.RLI_STALE)));
  }

  @Test
  void samplesStopOnceFullWhileTheSinkStillSeesEveryFinding() {
    List<RecordIndexRow> rows = new ArrayList<>();
    for (int i = 0; i < 25; i++) {
      rows.add(rli("", "k" + (100 + i), P1, "f"));
    }
    List<Finding> findings = new ArrayList<>();
    RecordIndexTally tally = new RecordIndexKeyMatcher(false, 0).match(rows.iterator(),
        (v, cmp, key, d, r) -> findings.add(new Finding(v, cmp, key, d, r)));
    assertEquals(25L, tally.count(STALE_ENTRY));
    assertTrue(tally.samples(STALE_ENTRY).isEmpty());
    assertEquals(25, findings.size());
    assertEquals(P1 + "/f", findings.get(24).rliLocations);
  }

  @Test
  void keyEarnsSeveralVerdicts() {
    Run run = run(false,
        data("", "k", P1, "f1"), data("", "k", P1, "f2"),
        RecordIndexRow.rli("", "k", P1, "f3", true), rli("", "k", P1, "f4"));
    assertEquals(EnumSet.of(DUPLICATE_KEY, DUPLICATE_RLI_ENTRY, MISPLACED_ENTRY), verdictsOf(run));
    assertEquals(1L, run.tally.count(DUPLICATE_KEY));
    assertEquals(1L, run.tally.count(DUPLICATE_RLI_ENTRY));
    assertEquals(1L, run.tally.count(MISPLACED_ENTRY));
    assertEquals(0L, run.tally.count(MATCH));
    assertTrue(run.branches.containsAll(EnumSet.of(
        Branch.RLI_DUPLICATE_KEY, Branch.RLI_DUPLICATE_ENTRY, Branch.RLI_MISPLACED_ENTRY)));

    Run wrongAndMisplaced = run(false, data("", "k", P1, "f1"), RecordIndexRow.rli("", "k", P1, "f2", true));
    assertEquals(EnumSet.of(MISPLACED_ENTRY, WRONG_LOCATION), verdictsOf(wrongAndMisplaced));
  }

  @Test
  void thousandDuplicateCopiesHoldBoundedState() {
    int copies = 10_000;
    // A generator, so the test itself never materialises the group either.
    Iterator<RecordIndexRow> rows = new Iterator<RecordIndexRow>() {
      private int next = 0;

      @Override
      public boolean hasNext() {
        return next < copies;
      }

      @Override
      public RecordIndexRow next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        return data("", "k", P1, "f" + next++);
      }
    };
    Run run = run(false, rows);
    assertEquals(1L, run.tally.count(DUPLICATE_KEY));
    assertEquals(1L, run.tally.count(MISSING_IN_RLI));
    Finding finding = run.findings.get(0);
    assertEquals(DUPLICATE_KEY, finding.verdict);
    assertEquals(P1 + "/f0, " + P1 + "/f1 (10000 total)", finding.dataLocations);
  }

  @Test
  void sameKeyTwoPartitionsPartitionedIsTwoMatches() {
    Run run = run(true,
        data(P1, "k", P1, "f1"), rli(P1, "k", P1, "f1"),
        data(P2, "k", P2, "f2"), rli(P2, "k", P2, "f2"));
    assertEquals(2L, run.tally.count(MATCH));
    assertTrue(run.findings.isEmpty());
  }

  @Test
  void sameKeyTwoPartitionsGlobalIsDuplicateKey() {
    Run run = run(false,
        data("", "k", P1, "f1"), data("", "k", P2, "f2"), rli("", "k", P1, "f1"));
    assertEquals(1L, run.tally.count(DUPLICATE_KEY));
    assertEquals(0L, run.tally.count(MATCH));
  }

  @Test
  void separatorAndUnicodeKeysCompareExactly() {
    Run run = run(false,
        data("", "a\u0000b", P1, "f1"), rli("", "a\u0000b", P1, "f1"),
        data("", "a", P1, "f2"), rli("", "a", P1, "f2"),
        data("", "日本", P1, "f3"), rli("", "日本", P1, "f3"),
        data("", "a/b", P1, "f4"), rli("", "a/b", P1, "f4"),
        data("", "ab", P1, "f5"));
    assertEquals(4L, run.tally.count(MATCH));
    assertEquals(1L, run.tally.count(MISSING_IN_RLI));
    assertEquals("ab", run.findings.get(0).recordKey);

    // A key and a near-twin never meet: the comparator and the partitioner see the exact string.
    RecordIndexRow nul = data("", "a\u0000b", P1, "f1");
    RecordIndexRow slash = data("", "a/b", P1, "f1");
    assertNotEquals(0, RecordIndexRow.ORDER.compare(nul, slash));
    assertNotEquals(nul, slash);
  }

  @Test
  void samplesCappedTallyMerges() {
    RecordIndexTally left = new RecordIndexTally(3);
    RecordIndexTally right = new RecordIndexTally(3);
    for (int i = 0; i < 5; i++) {
      left.record(MISSING_IN_RLI, "left-" + i);
      right.record(MISSING_IN_RLI, "right-" + i);
    }
    right.record(MATCH, null);
    assertEquals(5L, left.count(MISSING_IN_RLI));
    assertEquals(Arrays.asList("left-0", "left-1", "left-2"), left.samples(MISSING_IN_RLI));

    RecordIndexTally merged = left.merge(right);
    assertEquals(10L, merged.count(MISSING_IN_RLI));
    assertEquals(1L, merged.count(MATCH));
    assertEquals(3, merged.samples(MISSING_IN_RLI).size());
    assertEquals(Collections.emptyList(), merged.samples(STALE_ENTRY));
    assertEquals(0L, merged.count(STALE_ENTRY));
  }

  @Test
  void matcherSamplesFindingsUpToItsLimit() {
    List<RecordIndexRow> rows = new ArrayList<>();
    for (int i = 0; i < 25; i++) {
      rows.add(data("", "k" + (100 + i), P1, "f"));
    }
    Run run = run(false, rows.toArray(new RecordIndexRow[0]));
    assertEquals(25L, run.tally.count(MISSING_IN_RLI));
    assertEquals(10, run.tally.samples(MISSING_IN_RLI).size());
    assertEquals(25, run.findings.size());
  }

  @Test
  void unsortedInputIsRefused() {
    List<RecordIndexRow> rows = Arrays.asList(data("", "b", P1, "f1"), data("", "a", P1, "f1"));
    assertThrows(IllegalStateException.class, () -> run(false, rows.iterator()));
  }

  @Test
  void orderIsPartitionThenKeyThenDataBeforeRli() {
    List<RecordIndexRow> rows = new ArrayList<>(Arrays.asList(
        rli(P2, "a", P2, "f"), rli(P1, "b", P1, "f"), data(P1, "b", P1, "f"), data(P1, "a", P1, "f")));
    rows.sort(RecordIndexRow.ORDER);
    assertEquals(Arrays.asList(data(P1, "a", P1, "f"), data(P1, "b", P1, "f"), rli(P1, "b", P1, "f"),
        rli(P2, "a", P2, "f")), rows);
  }

  @Test
  void partitionerIgnoresSideAndLocationAndSerializes() throws Exception {
    Partitioner partitioner = RecordIndexRow.partitioner(64);
    assertEquals(64, partitioner.numPartitions());
    for (int i = 0; i < 200; i++) {
      String key = "key-" + i;
      int expected = partitioner.getPartition(data(P1, key, P1, "f1"));
      assertTrue(expected >= 0 && expected < 64);
      assertEquals(expected, partitioner.getPartition(RecordIndexRow.rli(P1, key, P2, "other", true)));
    }
    assertEquals(RecordIndexRow.partitioner(64), roundTrip(partitioner));
    assertEquals(RecordIndexRow.partitioner(64).hashCode(), partitioner.hashCode());
    assertNotEquals(RecordIndexRow.partitioner(32), partitioner);

    RecordIndexRow row = RecordIndexRow.rli(P1, "k", P2, "f", true);
    assertEquals(row, roundTrip(row));
    Comparator<RecordIndexRow> order = roundTrip(RecordIndexRow.ORDER);
    assertEquals(0, order.compare(row, roundTrip(row)));
    assertTrue(order.compare(data(P1, "k", P1, "f"), row) < 0, "data sorts before RLI after the round trip");
    assertTrue(order.compare(data(P1, "a", P1, "f"), data(P1, "b", P1, "f")) < 0);
    assertTrue(order.compare(data(P2, "a", P2, "f"), data(P1, "b", P1, "f")) > 0);
  }

  @SuppressWarnings("unchecked")
  private static <T> T roundTrip(T value) throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(value);
    }
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (T) in.readObject();
    }
  }
}
