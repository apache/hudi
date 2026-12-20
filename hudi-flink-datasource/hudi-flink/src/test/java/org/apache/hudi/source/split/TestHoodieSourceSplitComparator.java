/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.source.split;

import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.source.split.assign.HoodieSplitNumberAssigner;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.PriorityBlockingQueue;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;

/**
 * Test cases for {@link HoodieSourceSplitComparator}.
 */
public class TestHoodieSourceSplitComparator {
  private HoodieSourceSplitComparator comparator;

  @BeforeEach
  public void setUp() {
    comparator = new HoodieSourceSplitComparator();
  }

  @Test
  public void testCompareWithDifferentLatestCommits() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Split with earlier commit time should come first");
  }

  @Test
  public void testCompareWithSameLatestCommits() {
    // Both have same latest commit but different base file commit times
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Split with earlier base file commit time should come first");
  }

  @Test
  public void testCompareWithIdenticalCommits() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    int result = comparator.compare(split1, split2);
    assertEquals(0, result, "Identical splits should return 0");
  }

  @Test
  public void testCompareReverseOrder() {
    HoodieSourceSplit split1 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    int result = comparator.compare(split1, split2);
    assertTrue(result > 0, "Split with later commit time should come after");
  }

  @Test
  public void testCompareWithNullLatestCommit() {
    HoodieSourceSplit split1 = createSplit(null, "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    assertThrows(IllegalArgumentException.class, () -> comparator.compare(split1, split2),
        "Should throw exception when first split has null latest commit");
  }

  @Test
  public void testCompareWithEmptyLatestCommit() {
    HoodieSourceSplit split1 = createSplit("", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    assertThrows(IllegalArgumentException.class, () -> comparator.compare(split1, split2),
        "Should throw exception when first split has empty latest commit");
  }

  @Test
  public void testCompareWithBothNullLatestCommits() {
    HoodieSourceSplit split1 = createSplit(null, "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit(null, "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    assertThrows(IllegalArgumentException.class, () -> comparator.compare(split1, split2),
        "Should throw exception when both splits have null latest commit");
  }

  @Test
  public void testCompareMultipleSplitsOrdering() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");
    HoodieSourceSplit split3 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split4 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034718000.parquet");

    // Verify ordering
    assertTrue(comparator.compare(split1, split2) < 0);
    assertTrue(comparator.compare(split1, split3) < 0);
    assertTrue(comparator.compare(split1, split4) < 0);
    assertTrue(comparator.compare(split2, split3) < 0);
    assertTrue(comparator.compare(split2, split4) < 0);
    assertTrue(comparator.compare(split3, split4) < 0);
  }

  @Test
  public void testCompareWithOrcFiles() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.orc");
    HoodieSourceSplit split2 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.orc");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Should work with ORC file extensions");
  }

  @Test
  public void testCompareWithLogFiles() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.log");
    HoodieSourceSplit split2 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.log");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Should work with log file extensions");
  }

  @Test
  public void testCompareWithComplexFilePaths() {
    HoodieSourceSplit split1 = createSplit("20260126034716930",
        "/table/path/partition1/09983c46-6160-48e7-a8ec-4e69f742b4ce-0_83-512-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034717000",
        "/table/path/partition2/09983c46-6160-48e7-a8ec-4e69f742b4ce-0_83-512-1_20260126034717000.parquet");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Should work with complex file paths");
  }

  @Test
  public void testCompareWithVeryCloseCommitTimes() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716931", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716931.parquet");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Should correctly order very close commit times");
  }

  @Test
  public void testComparatorIsConsistent() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");

    int result1 = comparator.compare(split1, split2);
    int result2 = comparator.compare(split1, split2);
    assertEquals(result1, result2, "Comparator should be consistent");
  }

  @Test
  public void testComparatorSymmetry() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");

    int result1 = comparator.compare(split1, split2);
    int result2 = comparator.compare(split2, split1);
    assertEquals(-Integer.signum(result1), Integer.signum(result2),
        "Comparator should be symmetric");
  }

  @Test
  public void testComparatorTransitivity() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");
    HoodieSourceSplit split3 = createSplit("20260126034718000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034718000.parquet");

    assertTrue(comparator.compare(split1, split2) < 0);
    assertTrue(comparator.compare(split2, split3) < 0);
    assertTrue(comparator.compare(split1, split3) < 0,
        "Comparator should be transitive");
  }

  @Test
  public void testCompareWithNullBasePath() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", null);
    HoodieSourceSplit split2 = createSplit("20260126034716930", null);

    int result = comparator.compare(split1, split2);
    assertEquals(0, result, "Splits with same latest commit and null base paths should be equal");
  }

  @Test
  public void testCompareWithOneNullBasePath() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", null);
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Split with null base path should come before split with base path");
  }

  @Test
  public void testCompareWithDifferentLatestCommitOverridesBasePathOrder() {
    // Latest commit takes precedence over base path commit time
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034718000.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034717000", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    int result = comparator.compare(split1, split2);
    assertTrue(result < 0, "Latest commit should take precedence over base file commit time");
  }

  @Test
  public void testCompareWithNonStandardFileNames() {
    // Test with file names that might not have standard Hudi naming pattern
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-2_20260126034716930.parquet");

    // Should not throw exception and should compare based on latest commit
    int result = comparator.compare(split1, split2);
    assertEquals(0, result, "When latest commits are equal and base paths don't contain commit times, should return 0");
  }

  @Test
  public void testCompareWithSecondSplitNullLatestCommit() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit(null, "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    assertThrows(IllegalArgumentException.class, () -> comparator.compare(split1, split2),
        "Should throw exception when second split has null latest commit");
  }

  @Test
  public void testCompareWithSecondSplitEmptyLatestCommit() {
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");
    HoodieSourceSplit split2 = createSplit("", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716930.parquet");

    assertThrows(IllegalArgumentException.class, () -> comparator.compare(split1, split2),
        "Should throw exception when second split has empty latest commit");
  }

  @Test
  public void testCompareWithSameLatestCommitDifferentBaseFileCommitTimes() {
    // Testing secondary sort by base file commit time
    HoodieSourceSplit split1 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716000.parquet");
    HoodieSourceSplit split2 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716500.parquet");
    HoodieSourceSplit split3 = createSplit("20260126034716930", "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034717000.parquet");

    assertTrue(comparator.compare(split1, split2) < 0);
    assertTrue(comparator.compare(split2, split3) < 0);
    assertTrue(comparator.compare(split1, split3) < 0);
  }

  @Test
  public void testDifferentLatestCommitsSkipBasePathParsing() {
    HoodieSourceSplit valid = createSplit(1, "20260126034716000",
        "/table/p1/40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716000.parquet");
    HoodieSourceSplit external = createSplit(2, "20260126034717000",
        "/table/p1/data.parquet_20260126034717000_hudiext");
    HoodieSourceSplit malformed = createSplit(3, "20260126034718000", "malformed.parquet");
    HoodieSourceSplit emptyPath = createSplit(4, "20260126034719000", "");

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class, CALLS_REAL_METHODS)) {
      PriorityBlockingQueue<HoodieSourceSplit> queue = new PriorityBlockingQueue<>(10, comparator);
      queue.addAll(Arrays.asList(emptyPath, malformed, external, valid));

      assertEquals(valid.splitId(), queue.poll().splitId());
      assertEquals(external.splitId(), queue.poll().splitId());
      assertEquals(malformed.splitId(), queue.poll().splitId());
      assertEquals(emptyPath.splitId(), queue.poll().splitId());
      fsUtils.verify(() -> FSUtils.getCommitTime(anyString()), never());
    }
  }

  @Test
  public void testMalformedBasePathFailsOnlyWhenTieBreakerNeedsIt() {
    HoodieSourceSplit earlierCommit = createSplit(1, "20260126034716000",
        "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716000.parquet");
    HoodieSourceSplit sameCommitValid = createSplit(2, "20260126034717000",
        "40e603a8-3cc1-4d09-b0a5-1432992b4bf7_1-0-1_20260126034716500.parquet");

    for (String malformedPath : Arrays.asList("malformed.parquet", "", "data.parquet_hudiext")) {
      HoodieSourceSplit malformed = createSplit(3, "20260126034717000", malformedPath);
      assertTrue(comparator.compare(earlierCommit, malformed) < 0);
      assertTrue(comparator.compare(malformed, earlierCommit) > 0);
      assertThrows(HoodieException.class, () -> comparator.compare(malformed, sameCommitValid));
      assertThrows(HoodieException.class, () -> comparator.compare(sameCommitValid, malformed));
    }
  }

  @Test
  public void testOrderingWithMixedCommitsLogOnlyExternalFilesAndSingleParsePerSplit() {
    String earlyPath = "/table/p1/early_1-0-1_20260126034716000.parquet";
    String extPlainPath = "/table/p1/data.parquet_20260126034716100_hudiext";
    String stdMidPath = "/table/p1/mid_1-0-1_20260126034716200.parquet";
    String extPrefixedEqualPath = "/table/p1/bucket-0/part.parquet_20260126034716200_fg%3Dbucket-0_hudiext";
    String stdLatePath = "/table/p1/late_1-0-1_20260126034716500.parquet";
    String lateUniquePath = "/table/p1/unique_1-0-1_20260126034718000.parquet";

    HoodieSourceSplit earlyUnique = createSplit(1, "20260126034716000", earlyPath);
    HoodieSourceSplit tiedLogOnly = createSplit(2, "20260126034717000", null);
    HoodieSourceSplit tiedExternalPlain = createSplit(3, "20260126034717000", extPlainPath);
    HoodieSourceSplit tiedStandardMid = createSplit(4, "20260126034717000", stdMidPath);
    HoodieSourceSplit tiedExternalEqual = createSplit(5, "20260126034717000", extPrefixedEqualPath);
    HoodieSourceSplit tiedStandardLate = createSplit(6, "20260126034717000", stdLatePath);
    HoodieSourceSplit lateUnique = createSplit(7, "20260126034718000", lateUniquePath);

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class, CALLS_REAL_METHODS)) {
      assertEquals(0, comparator.compare(tiedStandardMid, tiedExternalEqual));

      PriorityBlockingQueue<HoodieSourceSplit> queue = new PriorityBlockingQueue<>(16, comparator);
      queue.addAll(Arrays.asList(
          lateUnique, tiedStandardLate, tiedExternalEqual, tiedStandardMid,
          tiedExternalPlain, tiedLogOnly, earlyUnique));

      List<HoodieSourceSplit> drained = new ArrayList<>();
      HoodieSourceSplit next;
      while ((next = queue.poll()) != null) {
        drained.add(next);
      }

      assertEquals(earlyUnique.splitId(), drained.get(0).splitId());
      assertEquals(tiedLogOnly.splitId(), drained.get(1).splitId());
      assertEquals(tiedExternalPlain.splitId(), drained.get(2).splitId());
      assertEquals(
          new HashSet<>(Arrays.asList(tiedStandardMid.splitId(), tiedExternalEqual.splitId())),
          new HashSet<>(Arrays.asList(drained.get(3).splitId(), drained.get(4).splitId())));
      assertEquals(tiedStandardLate.splitId(), drained.get(5).splitId());
      assertEquals(lateUnique.splitId(), drained.get(6).splitId());

      fsUtils.verify(() -> FSUtils.getCommitTime(earlyPath), never());
      fsUtils.verify(() -> FSUtils.getCommitTime(lateUniquePath), never());
      fsUtils.verify(() -> FSUtils.getCommitTime(extPlainPath), times(1));
      fsUtils.verify(() -> FSUtils.getCommitTime(stdMidPath), times(1));
      fsUtils.verify(() -> FSUtils.getCommitTime(extPrefixedEqualPath), times(1));
      fsUtils.verify(() -> FSUtils.getCommitTime(stdLatePath), times(1));
      fsUtils.verify(() -> FSUtils.getCommitTime(anyString()), times(4));
    }
  }

  @Test
  public void testBaseFileInstantReusesMatchingLatestCommit() {
    HoodieSourceSplit split = createSplit("20260126034717000", "/table/p1/f1_1-0-1_20260126034717000.parquet");

    String instant = split.baseFileInstant();
    assertSame(split.getLatestCommit(), instant);
    assertSame(instant, split.baseFileInstant());
  }

  @Test
  public void testReturnedSplitsReuseCachedBaseFileInstant() {
    String sharedCommit = "20260126034717000";
    HoodieSourceSplit first = createSplit(1, sharedCommit, "/table/p1/f1_1-0-1_20260126034716100.parquet");
    HoodieSourceSplit second = createSplit(2, sharedCommit, "/table/p1/f2_1-0-1_20260126034716200.parquet");
    HoodieSourceSplit third = createSplit(3, sharedCommit, "/table/p1/f3_1-0-1_20260126034716300.parquet");
    HoodieSourceSplit fourth = createSplit(4, sharedCommit, "/table/p1/f4_1-0-1_20260126034716400.parquet");
    List<HoodieSourceSplit> expectedOrder = Arrays.asList(first, second, third, fourth);

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class, CALLS_REAL_METHODS)) {
      GlobalHoodieSplitProvider globalProvider = new GlobalHoodieSplitProvider(true);
      globalProvider.onDiscoveredSplits(Arrays.asList(fourth, second, first, third));

      List<HoodieSourceSplit> returned = drain(globalProvider);
      assertEquals(expectedOrder, returned);
      fsUtils.verify(() -> FSUtils.getCommitTime(anyString()), times(expectedOrder.size()));

      // Returning splits populates a separate per-subtask queue with a fresh comparator instance.
      Collections.reverse(returned);
      globalProvider.onUnassignedSplits(returned, 0);
      assertEquals(expectedOrder, drain(globalProvider));

      DefaultHoodieSplitProvider defaultProvider = new DefaultHoodieSplitProvider(new HoodieSplitNumberAssigner(1));
      defaultProvider.onDiscoveredSplits(returned);
      assertEquals(expectedOrder, drain(defaultProvider));
      fsUtils.verify(() -> FSUtils.getCommitTime(anyString()), times(expectedOrder.size()));
    }
  }

  @Test
  public void testCachedBaseFileInstantExcludedFromIdentityAndCheckpointState() throws IOException, ClassNotFoundException {
    String path1 = "/table/p1/f1_1-0-1_20260126034716100.parquet";
    String path2 = "/table/p1/f2_1-0-1_20260126034716200.parquet";
    HoodieSourceSplit split1 = createSplit(1, "20260126034717000", path1);
    HoodieSourceSplit uncomparedCopy = createSplit(1, "20260126034717000", path1);
    HoodieSourceSplit laterBase = createSplit(2, "20260126034717000", path2);
    HoodieSourceSplit differentCommit = createSplit(3, "20260126034718000", path2);

    HoodieSourceSplitSerializer serializer = new HoodieSourceSplitSerializer();
    byte[] bytesBeforeCompare = serializer.serialize(split1);

    assertTrue(comparator.compare(split1, laterBase) < 0);
    assertEquals(uncomparedCopy, split1);
    assertEquals(uncomparedCopy.hashCode(), split1.hashCode());
    assertEquals(uncomparedCopy.toString(), split1.toString());

    byte[] bytesAfterCompare = serializer.serialize(split1);
    assertArrayEquals(bytesBeforeCompare, bytesAfterCompare);

    HoodieSourceSplit restoredFromCheckpoint = serializer.deserialize(serializer.getVersion(), bytesAfterCompare);
    HoodieSourceSplit restoredFromJava = javaRoundTrip(split1);
    assertEquals(split1, restoredFromCheckpoint);
    assertEquals(split1.hashCode(), restoredFromCheckpoint.hashCode());
    assertEquals(split1.toString(), restoredFromCheckpoint.toString());
    assertEquals(split1, restoredFromJava);
    assertEquals(split1.hashCode(), restoredFromJava.hashCode());
    assertEquals(split1.toString(), restoredFromJava.toString());

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class, CALLS_REAL_METHODS)) {
      assertTrue(comparator.compare(restoredFromCheckpoint, differentCommit) < 0);
      assertTrue(comparator.compare(restoredFromJava, differentCommit) < 0);
      fsUtils.verify(() -> FSUtils.getCommitTime(anyString()), never());

      assertTrue(comparator.compare(restoredFromCheckpoint, laterBase) < 0);
      assertTrue(comparator.compare(restoredFromCheckpoint, laterBase) < 0);
      assertTrue(comparator.compare(restoredFromJava, laterBase) < 0);
      assertTrue(comparator.compare(restoredFromJava, laterBase) < 0);
      fsUtils.verify(() -> FSUtils.getCommitTime(path1), times(2));
      fsUtils.verify(() -> FSUtils.getCommitTime(path2), never());
    }
  }

  private static List<HoodieSourceSplit> drain(HoodieSplitProvider provider) {
    List<HoodieSourceSplit> splits = new ArrayList<>();
    Option<HoodieSourceSplit> next;
    while ((next = provider.getNext(0, null)).isPresent()) {
      splits.add(next.get());
    }
    return splits;
  }

  private static HoodieSourceSplit javaRoundTrip(HoodieSourceSplit split) throws IOException, ClassNotFoundException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(split);
    }
    try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      return (HoodieSourceSplit) ois.readObject();
    }
  }

  private HoodieSourceSplit createSplit(String latestCommit, String basePath) {
    return createSplit(1, latestCommit, basePath);
  }

  private HoodieSourceSplit createSplit(int splitNum, String latestCommit, String basePath) {
    return new HoodieSourceSplit(
        splitNum,
        basePath,
        Option.empty(),
        "/table/path",
        "/partition/path",
        "read_optimized",
        latestCommit,
        "file-" + splitNum,
        Option.empty()
    );
  }
}
