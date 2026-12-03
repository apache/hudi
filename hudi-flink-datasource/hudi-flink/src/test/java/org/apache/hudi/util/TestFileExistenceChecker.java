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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
import static org.junit.jupiter.api.Assertions.assertNull;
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
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, -1, 1));
  }

  @Test
  void testRejectsNonPositiveParallelism() {
    HoodieStorage storage = storage();
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, 2, 0));
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage, 2, -1));
  }

  @Test
  void testEmptyInputReturnsEmptyResult() {
    FileExistenceChecker checker = new FileExistenceChecker(storage(), 2, 2);
    checker.check(Collections.emptyList());
    assertFalse(checker.exists(path("par1/f1.parquet")));
    assertNull(checker.findFirstMissing(Collections.emptyList()));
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
    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 3, 1);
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

    FileExistenceChecker checker = new FileExistenceChecker(storage(), 3, 1);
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

    FileExistenceChecker checker = new FileExistenceChecker(storage(), 2, 1);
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
    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 2, 1);
    List<StoragePath> candidates = Arrays.asList(first, second);
    checker.check(candidates, listedDirs -> Collections.singletonList(olderFirst));
    checker.check(Collections.singletonList(olderFirst));

    assertEquals(Collections.emptySet(), existingOf(checker, candidates));
    assertFalse(checker.exists(olderFirst));
    assertEquals(1, checker.getDirectoryListings());
    assertEquals(0, checker.getSingleFileChecks());
    verify(spyStorage, times(1)).listDirectEntries(eq(first.getParent()), any(StoragePathFilter.class));
    verify(spyStorage, never()).getPathInfo(olderFirst);
  }

  @Test
  void testFindFirstMissingStopsImmediatelyOnEarlyMissBelowThreshold() throws IOException {
    StoragePath firstMissing = path("par1/f1.parquet");
    StoragePath secondPresent = createFile("par1/f2.parquet");
    StoragePath thirdPresent = createFile("par2/f3.parquet");
    StoragePath fourthPresent = createFile("par3/f4.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    FileExistenceChecker serialChecker = new FileExistenceChecker(spyStorage, 5, 1);

    assertEquals(firstMissing, serialChecker.findFirstMissing(
        Arrays.asList(firstMissing, secondPresent, thirdPresent, fourthPresent)));
    assertEquals(0, serialChecker.getDirectoryListings());
    assertEquals(1, serialChecker.getSingleFileChecks());
    verify(spyStorage, times(1)).getPathInfo(firstMissing);
    verify(spyStorage, never()).getPathInfo(secondPresent);
    verify(spyStorage, never()).getPathInfo(thirdPresent);
    verify(spyStorage, never()).getPathInfo(fourthPresent);

    HoodieStorage parallelSpyStorage = Mockito.spy(storage());
    FileExistenceChecker parallelChecker = new FileExistenceChecker(parallelSpyStorage, 5, 2);
    assertEquals(firstMissing, parallelChecker.findFirstMissing(
        Arrays.asList(secondPresent, firstMissing, thirdPresent, fourthPresent)));
    assertEquals(0, parallelChecker.getDirectoryListings());
    assertEquals(2, parallelChecker.getSingleFileChecks());
    verify(parallelSpyStorage, never()).getPathInfo(thirdPresent);
    verify(parallelSpyStorage, never()).getPathInfo(fourthPresent);
  }

  @Test
  void testFindFirstMissingStopsAfterFirstMissingDirectoryAboveThreshold() throws IOException {
    StoragePath par1Present = createFile("par1/f1.parquet");
    StoragePath par1Missing = path("par1/f2.parquet");
    StoragePath par2First = createFile("par2/f3.parquet");
    StoragePath par2Second = createFile("par2/f4.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 2, 1);

    assertEquals(par1Missing, checker.findFirstMissing(
        Arrays.asList(par1Present, par1Missing, par2First, par2Second)));
    assertEquals(1, checker.getDirectoryListings());
    assertEquals(0, checker.getSingleFileChecks());
    verify(spyStorage, times(1)).listDirectEntries(eq(par1Present.getParent()), any(StoragePathFilter.class));
    verify(spyStorage, never()).listDirectEntries(eq(par2First.getParent()), any(StoragePathFilter.class));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 3})
  void testFindFirstMissingPreservesOrderBetweenMissingAndIOException(int parallelism) throws IOException {
    StoragePath healthyPresent = createFile("par1/f1.parquet");
    StoragePath healthyMissing = path("par1/f2.parquet");
    StoragePath failingDirFile1 = path("par2/f1.parquet");
    StoragePath failingDirFile2 = path("par2/f2.parquet");
    StoragePath failingSingleFile = path("par3/f1.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    doThrow(new IOException("Access denied"))
        .when(spyStorage).listDirectEntries(eq(failingDirFile1.getParent()), any(StoragePathFilter.class));
    doThrow(new IOException("Timeout"))
        .when(spyStorage).getPathInfo(failingSingleFile);

    // Missing file precedes failing directory and failing single file -> returns missing file.
    FileExistenceChecker missingFirstChecker = new FileExistenceChecker(spyStorage, 2, parallelism);
    assertEquals(healthyMissing, missingFirstChecker.findFirstMissing(Arrays.asList(
        healthyPresent, healthyMissing, failingDirFile1, failingDirFile2, failingSingleFile)));

    // Failing directory precedes missing file -> throws HoodieException.
    FileExistenceChecker failingDirFirstChecker = new FileExistenceChecker(spyStorage, 2, parallelism);
    assertThrows(HoodieException.class, () -> failingDirFirstChecker.findFirstMissing(Arrays.asList(
        healthyPresent, failingDirFile1, failingDirFile2, healthyMissing)));

    // Failing single file precedes missing file -> throws HoodieException.
    FileExistenceChecker failingFileFirstChecker = new FileExistenceChecker(spyStorage, 2, parallelism);
    assertThrows(HoodieException.class, () -> failingFileFirstChecker.findFirstMissing(Arrays.asList(
        healthyPresent, failingSingleFile, healthyMissing)));
  }

  @Test
  void testFailFastStopsImmediatelyOnFirstIOException() throws IOException {
    StoragePath firstFailing = path("par1/f1.parquet");
    StoragePath secondSkipped = path("par1/f2.parquet");
    StoragePath listDirFile1 = path("par2/f1.parquet");
    StoragePath listDirFile2 = path("par2/f2.parquet");
    StoragePath listDirFile3 = path("par2/f3.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    doThrow(new IOException("Timeout")).when(spyStorage).getPathInfo(firstFailing);
    doThrow(new IOException("Access denied"))
        .when(spyStorage).listDirectEntries(eq(listDirFile1.getParent()), any(StoragePathFilter.class));

    FileExistenceChecker singleFileChecker = new FileExistenceChecker(spyStorage, 3, 1);
    assertThrows(HoodieException.class,
        () -> singleFileChecker.check(Arrays.asList(firstFailing, secondSkipped)));
    verify(spyStorage, never()).getPathInfo(secondSkipped);

    FileExistenceChecker listingChecker = new FileExistenceChecker(spyStorage, 3, 2);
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

    // par3 stays below threshold (1 < 2) even with prefetch file -> uses single getPathInfo, not listing.
    StoragePath e3 = createFile("par3/e3.parquet");
    StoragePath e2 = path("par3/e2.parquet");

    HoodieStorage spyStorage = Mockito.spy(storage());
    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 2, 2);
    AtomicInteger prefetchLookups = new AtomicInteger();

    checker.check(Arrays.asList(a3, b3, c3, d3, e3), listedDirs -> {
      prefetchLookups.incrementAndGet();
      assertEquals(new HashSet<>(Arrays.asList(a3.getParent(), c3.getParent())), listedDirs);
      return Arrays.asList(a2, b2, c2, d2, e2);
    });
    assertFalse(checker.exists(a3));
    assertFalse(checker.exists(b3));
    assertFalse(checker.exists(c3));
    assertFalse(checker.exists(d3));
    assertTrue(checker.exists(e3));
    assertEquals(1, prefetchLookups.get());
    assertEquals(2, checker.getDirectoryListings());
    assertEquals(1, checker.getSingleFileChecks());
    verify(spyStorage, never()).getPathInfo(e2);

    checker.check(Arrays.asList(a2, b2, c2, d2), listedDirs -> {
      prefetchLookups.incrementAndGet();
      return Collections.emptyList();
    });
    assertTrue(checker.exists(a2));
    assertTrue(checker.exists(b2));
    assertFalse(checker.exists(c2));
    assertFalse(checker.exists(d2));
    assertEquals(1, prefetchLookups.get());
    assertEquals(2, checker.getDirectoryListings());
    assertEquals(1, checker.getSingleFileChecks());
    verify(spyStorage, times(1)).listDirectEntries(eq(a3.getParent()), any(StoragePathFilter.class));
    verify(spyStorage, times(1)).listDirectEntries(eq(c3.getParent()), any(StoragePathFilter.class));
    verify(spyStorage, never()).getPathInfo(a2);
    verify(spyStorage, never()).getPathInfo(b2);
    verify(spyStorage, never()).getPathInfo(c2);
    verify(spyStorage, never()).getPathInfo(d2);
  }

  @Test
  void testSkipsPrefetchLookupWhenNoDirectoryMeetsThreshold() {
    StoragePath v3 = path("par1/f_003.parquet");
    StoragePath v2 = path("par1/f_002.parquet");
    StoragePath v1 = path("par1/f_001.parquet");

    FileExistenceChecker checker = new FileExistenceChecker(storage(), 2, 1);
    AtomicInteger prefetchLookups = new AtomicInteger();

    for (StoragePath candidate : Arrays.asList(v3, v2, v1)) {
      checker.check(Collections.singletonList(candidate), listedDirs -> {
        prefetchLookups.incrementAndGet();
        return Collections.emptyList();
      });
      assertFalse(checker.exists(candidate));
    }
    assertEquals(0, prefetchLookups.get());
    assertEquals(0, checker.getDirectoryListings());
    assertEquals(3, checker.getSingleFileChecks());
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 5})
  void testIgnoresSubdirectoriesWithMatchingNames(int listThreshold) throws IOException {
    StoragePath file = createFile("par1/f1.parquet");
    File subDir = new File(tempDir, "par1/f2.parquet");
    assertTrue(subDir.mkdirs());
    StoragePath dirCandidate = path("par1/f2.parquet");

    FileExistenceChecker streamingChecker = new FileExistenceChecker(storage(), listThreshold, 1);
    streamingChecker.check(Arrays.asList(file, dirCandidate));
    assertTrue(streamingChecker.exists(file));
    assertFalse(streamingChecker.exists(dirCandidate));

    FileExistenceChecker boundedChecker = new FileExistenceChecker(storage(), listThreshold, 1);
    assertEquals(dirCandidate, boundedChecker.findFirstMissing(Arrays.asList(file, dirCandidate)));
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

    FileExistenceChecker checker = new FileExistenceChecker(spyStorage, 2, maxParallelism);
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
