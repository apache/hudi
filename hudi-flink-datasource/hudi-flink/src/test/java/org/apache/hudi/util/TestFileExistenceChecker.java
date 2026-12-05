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

package org.apache.hudi.util;

import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathFilter;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Tests for {@link FileExistenceChecker}.
 */
public class TestFileExistenceChecker {

  @TempDir
  File tempDir;

  @Test
  void testRejectsNonPositiveListThreshold() {
    HoodieStorage storage = storage();
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, 0, 1, true));
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, -1, 1, true));
  }

  @Test
  void testRejectsNonPositiveParallelism() {
    HoodieStorage storage = storage();
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, 2, 0, true));
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, 2, -1, true));
  }

  @Test
  void testEmptyInputReturnsEmptyResult() {
    FileExistenceChecker checker = new FileExistenceChecker(storage(), 2, 2, true);
    checker.check(Collections.emptyList());
    assertFalse(checker.exists(path("par1/f1.parquet")));
    assertEquals(0, checker.getDirectoryListings());
    assertEquals(0, checker.getSingleFileChecks());
  }

  @Test
  void testListsDirectoryAtOrAboveThresholdWithFilter() throws IOException {
    StoragePath first = createFile("par 1/f1.parquet");
    StoragePath second = createFile("par 1/f2.parquet");
    StoragePath missing = path("par 1/f3.parquet");
    createFile("par 1/unrelated.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 3, 1, true);
    List<StoragePath> candidates = Arrays.asList(first, second, missing);
    checker.check(candidates);

    assertEquals(new HashSet<>(Arrays.asList(first, second)), existingOf(checker, candidates));
    assertEquals(1, checker.getDirectoryListings());
    assertEquals(0, checker.getSingleFileChecks());
    assertEquals(2L, checker.getMatchedListedEntries());
    verify(spyStorage, times(1)).listDirectEntries(eq(first.getParent()), any(StoragePathFilter.class));
  }

  @Test
  void testChecksFilesIndividuallyBelowThreshold() throws IOException {
    StoragePath first = createFile("par1/f1.parquet");
    StoragePath second = createFile("par1/f2.parquet");

    FileExistenceChecker checker = new FileExistenceChecker(storage(), 3, 1, true);
    List<StoragePath> candidates = Arrays.asList(first, second);
    checker.check(candidates);

    assertEquals(new HashSet<>(Arrays.asList(first, second)), existingOf(checker, candidates));
    assertEquals(0, checker.getDirectoryListings());
    assertEquals(2, checker.getSingleFileChecks());
    assertEquals(0L, checker.getMatchedListedEntries());
  }

  @Test
  void testDuplicateCandidatePathsDoNotInflateThresholdCount() throws IOException {
    StoragePath first = createFile("par1/f1.parquet");

    FileExistenceChecker checker = new FileExistenceChecker(storage(), 2, 1, true);
    checker.check(Arrays.asList(first, first, first));

    assertTrue(checker.exists(first));
    assertEquals(0, checker.getDirectoryListings());
    assertEquals(1, checker.getSingleFileChecks());
  }

  @Test
  void testTreatsFilesOfMissingDirectoryAsMissing() throws IOException {
    StoragePath first = path("missing/f1.parquet");
    StoragePath second = path("missing/f2.parquet");
    StoragePath olderFirst = path("missing/f1_old.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 2, 1, true);
    List<StoragePath> candidates = Arrays.asList(first, second);
    checker.check(candidates, Collections.singletonList(olderFirst));
    checker.check(Collections.singletonList(olderFirst));

    assertEquals(Collections.emptySet(), existingOf(checker, candidates));
    assertFalse(checker.exists(olderFirst));
    assertEquals(1, checker.getDirectoryListings());
    assertEquals(0, checker.getSingleFileChecks());
    verify(spyStorage, times(1)).listDirectEntries(eq(first.getParent()), any(StoragePathFilter.class));
    verify(spyStorage, never()).exists(olderFirst);
  }

  @Test
  void testRetainsPerPathIOExceptionsSequentiallyAndInParallelWhenNotFailFast() throws IOException {
    StoragePath healthyPresent = createFile("par1/f1.parquet");
    StoragePath healthyMissing = path("par1/f2.parquet");
    StoragePath failingDirFile1 = path("par2/f1.parquet");
    StoragePath failingDirFile2 = path("par2/f2.parquet");
    StoragePath failingDirFile3 = path("par2/f3.parquet");
    StoragePath failingDirFile4 = path("par2/f4.parquet");
    StoragePath missingBeforeFailing = path("par3/f0.parquet");
    StoragePath failingSingleFile = path("par3/f1.parquet");
    StoragePath skippedAfterFailing = path("par3/f2.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    doThrow(new IOException("Access denied"))
        .when(spyStorage).listDirectEntries(eq(failingDirFile1.getParent()), any(StoragePathFilter.class));
    doThrow(new IOException("Timeout"))
        .when(spyStorage).exists(failingSingleFile);

    List<StoragePath> candidates = Arrays.asList(
        healthyPresent, healthyMissing,
        failingDirFile1, failingDirFile2, failingDirFile3, failingDirFile4,
        missingBeforeFailing, failingSingleFile, skippedAfterFailing);

    for (int parallelism : new int[] {1, 3}) {
      FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 4, parallelism, false);
      checker.check(candidates);

      assertTrue(checker.exists(healthyPresent));
      assertFalse(checker.exists(healthyMissing));
      assertFalse(checker.exists(missingBeforeFailing));
      assertThrows(HoodieException.class, () -> checker.exists(failingDirFile1));
      assertThrows(HoodieException.class, () -> checker.exists(failingDirFile2));
      assertThrows(HoodieException.class, () -> checker.exists(failingSingleFile));
    }
    verify(spyStorage, never()).exists(skippedAfterFailing);
  }

  @Test
  void testFailFastStopsImmediatelyOnFirstIOException() throws IOException {
    StoragePath firstFailing = path("par1/f1.parquet");
    StoragePath secondSkipped = path("par1/f2.parquet");
    StoragePath listDirFile1 = path("par2/f1.parquet");
    StoragePath listDirFile2 = path("par2/f2.parquet");
    StoragePath listDirFile3 = path("par2/f3.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    doThrow(new IOException("Timeout")).when(spyStorage).exists(firstFailing);
    doThrow(new IOException("Access denied"))
        .when(spyStorage).listDirectEntries(eq(listDirFile1.getParent()), any(StoragePathFilter.class));

    FileExistenceChecker singleFileChecker = new FileExistenceChecker(spyStorage, 3, 1, true);
    assertThrows(HoodieException.class,
        () -> singleFileChecker.check(Arrays.asList(firstFailing, secondSkipped)));
    verify(spyStorage, never()).exists(secondSkipped);

    FileExistenceChecker listingChecker = new FileExistenceChecker(spyStorage, 3, 2, true);
    assertThrows(HoodieException.class,
        () -> listingChecker.check(Arrays.asList(listDirFile1, listDirFile2, listDirFile3)));
  }

  @Test
  void testCachesDirectoryListingForPrefetchFilesAcrossRounds() throws IOException {
    // par1 meets threshold (2): A3/B3 missing, A2/B2 exist -> 1 listing covers both rounds.
    StoragePath a3 = path("par1/a3.parquet");
    StoragePath b3 = path("par1/b3.parquet");
    StoragePath a2 = createFile("par1/a2.parquet");
    StoragePath b2 = createFile("par1/b2.parquet");

    // par2 meets threshold (2) and is empty: all 4 missing -> empty listing is cached too.
    assertTrue(new File(tempDir, "par2").mkdirs());
    StoragePath c3 = path("par2/c3.parquet");
    StoragePath d3 = path("par2/d3.parquet");
    StoragePath c2 = path("par2/c2.parquet");
    StoragePath d2 = path("par2/d2.parquet");

    // par3 stays below threshold (1 < 2) even with prefetch file -> uses single exists, not listing.
    StoragePath e3 = createFile("par3/e3.parquet");
    StoragePath e2 = path("par3/e2.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 2, 2, true);

    checker.check(Arrays.asList(a3, b3, c3, d3, e3), Arrays.asList(a2, b2, c2, d2, e2));
    assertFalse(checker.exists(a3));
    assertFalse(checker.exists(b3));
    assertFalse(checker.exists(c3));
    assertFalse(checker.exists(d3));
    assertTrue(checker.exists(e3));
    assertEquals(2, checker.getDirectoryListings());
    assertEquals(1, checker.getSingleFileChecks());
    verify(spyStorage, never()).exists(e2);

    checker.check(Arrays.asList(a2, b2, c2, d2));
    assertTrue(checker.exists(a2));
    assertTrue(checker.exists(b2));
    assertFalse(checker.exists(c2));
    assertFalse(checker.exists(d2));
    assertEquals(2, checker.getDirectoryListings());
    assertEquals(1, checker.getSingleFileChecks());
    verify(spyStorage, times(1)).listDirectEntries(eq(a3.getParent()), any(StoragePathFilter.class));
    verify(spyStorage, times(1)).listDirectEntries(eq(c3.getParent()), any(StoragePathFilter.class));
    verify(spyStorage, never()).exists(a2);
    verify(spyStorage, never()).exists(b2);
    verify(spyStorage, never()).exists(c2);
    verify(spyStorage, never()).exists(d2);
  }

  @Test
  void testIgnoresSubdirectoriesWithMatchingNames() throws IOException {
    StoragePath file = createFile("par1/f1.parquet");
    File subDir = new File(tempDir, "par1/f2.parquet");
    subDir.mkdirs();
    StoragePath dirCandidate = path("par1/f2.parquet");

    FileExistenceChecker checker = new FileExistenceChecker(storage(), 2, 1, true);
    checker.check(Arrays.asList(file, dirCandidate));

    assertTrue(checker.exists(file));
    assertFalse(checker.exists(dirCandidate));
  }

  @Test
  void testChecksDirectoriesConcurrentlyWithinConfiguredParallelism() throws IOException {
    Set<StoragePath> expected = new HashSet<>();
    List<StoragePath> candidates = new ArrayList<>();
    for (int partition = 0; partition < 10; partition++) {
      for (int file = 0; file < 3; file++) {
        StoragePath path = createFile("par" + partition + "/f" + file + ".parquet");
        expected.add(path);
        candidates.add(path);
      }
      candidates.add(path("par" + partition + "/missing.parquet"));
      StoragePath alone = createFile("single" + partition + "/f.parquet");
      expected.add(alone);
      candidates.add(alone);
    }

    int maxParallelism = 4;
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger peakInFlight = new AtomicInteger();
    CountDownLatch overlapLatch = new CountDownLatch(2);

    HoodieStorage spyStorage = Mockito.spy(storage());
    doAnswer(invocation -> {
      int active = inFlight.incrementAndGet();
      peakInFlight.accumulateAndGet(active, Math::max);
      try {
        overlapLatch.countDown();
        overlapLatch.await(5, TimeUnit.SECONDS);
        return invocation.callRealMethod();
      } finally {
        inFlight.decrementAndGet();
      }
    }).when(spyStorage).listDirectEntries(any(StoragePath.class), any(StoragePathFilter.class));

    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 2, maxParallelism, true);
    checker.check(candidates);

    assertEquals(expected, existingOf(checker, candidates));
    assertEquals(10, checker.getDirectoryListings());
    assertEquals(10, checker.getSingleFileChecks());
    assertTrue(peakInFlight.get() >= 2, "Expected overlapping concurrent listings, peak was " + peakInFlight.get());
    assertTrue(peakInFlight.get() <= maxParallelism,
        "Expected peak concurrency <= " + maxParallelism + ", got " + peakInFlight.get());
  }

  private static Set<StoragePath> existingOf(
      FileExistenceChecker checker, Collection<StoragePath> candidates) {
    Set<StoragePath> existing = new HashSet<>();
    for (StoragePath candidate : candidates) {
      if (checker.exists(candidate)) {
        existing.add(candidate);
      }
    }
    return existing;
  }

  private HoodieStorage storage() {
    return HoodieStorageUtils.getStorage(tempDir.getAbsolutePath(), HadoopFSUtils.getStorageConf(new Configuration()));
  }

  private StoragePath path(String relativePath) {
    return new StoragePath(new StoragePath(tempDir.toURI()), relativePath);
  }

  private StoragePath createFile(String relativePath) throws IOException {
    File file = new File(tempDir, relativePath);
    file.getParentFile().mkdirs();
    file.createNewFile();
    return path(relativePath);
  }
}
