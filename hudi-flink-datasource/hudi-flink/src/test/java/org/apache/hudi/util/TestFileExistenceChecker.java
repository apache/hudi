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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/** Tests for the storage operations performed by a single discovery pass. */
public class TestFileExistenceChecker {
  @TempDir
  File tempDir;

  @Test
  void testRequiresPositiveParallelism() {
    assertThrows(IllegalArgumentException.class, () -> new FileExistenceChecker(storage(), new LinkedHashMap<>(), 0));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRegularFilesOnly(boolean listDirectory) throws IOException {
    StoragePath present = createFile("par 1/data.parquet");
    StoragePath missing = path("par 1/missing.parquet");
    StoragePath directory = path("par 1/dir.parquet");
    assertTrue(new File(directory.toUri()).mkdir());
    createFile("par 1/unrelated.parquet");
    HoodieStorage storage = Mockito.spy(storage());
    Map<StoragePath, Supplier<Set<String>>> plan = new LinkedHashMap<>();
    if (listDirectory) {
      plan.put(present.getParent(), () -> new HashSet<>(Arrays.asList("data.parquet", "missing.parquet", "dir.parquet")));
    }
    try (FileExistenceChecker checker = new FileExistenceChecker(storage, plan, 2)) {
      assertTrue(checker.exists(present));
      assertFalse(checker.exists(missing));
      assertFalse(checker.exists(directory));
      assertEquals(listDirectory ? 1 : 0, checker.getDirectoryListings());
      assertEquals(listDirectory ? 0 : 3, checker.getSingleFileChecks());
    }
    if (listDirectory) {
      verify(storage).listDirectEntries(eq(present.getParent()), any(StoragePathFilter.class));
      verify(storage, never()).getPathInfo(any(StoragePath.class));
    }
  }

  @Test
  void testMissingDirectoryIsListedOnlyOnce() {
    Map<StoragePath, Supplier<Set<String>>> plan = new LinkedHashMap<>();
    plan.put(path("gone"), () -> new HashSet<>(Arrays.asList("f1", "f2")));
    try (FileExistenceChecker checker = new FileExistenceChecker(storage(), plan, 1)) {
      assertFalse(checker.exists(path("gone/f1")));
      assertFalse(checker.exists(path("gone/f2")));
      assertEquals(1, checker.getDirectoryListings());
    }
  }

  @Test
  void testSparseMissDoesNotStartLaterListings() throws IOException {
    HoodieStorage storage = Mockito.spy(storage());
    Map<StoragePath, Supplier<Set<String>>> plan = new LinkedHashMap<>();
    plan.put(path("dense1"), () -> Collections.singleton("f1"));
    plan.put(path("dense2"), () -> Collections.singleton("f2"));
    try (FileExistenceChecker checker = new FileExistenceChecker(storage, plan, 2)) {
      assertFalse(checker.exists(path("sparse/missing")));
      verify(storage, never()).listDirectEntries(any(StoragePath.class), any(StoragePathFilter.class));
    }
  }

  @Test
  void testPrefetchedFailureIsObservedOnlyWhenRequested() throws IOException {
    StoragePath first = createFile("a/present");
    StoragePath failing = path("b/failing");
    HoodieStorage storage = Mockito.spy(storage());
    doThrow(new IOException("Access denied")).when(storage)
        .listDirectEntries(eq(failing.getParent()), any(StoragePathFilter.class));
    Map<StoragePath, Supplier<Set<String>>> plan = new LinkedHashMap<>();
    plan.put(first.getParent(), () -> new HashSet<>(Arrays.asList("present", "missing")));
    plan.put(failing.getParent(), () -> Collections.singleton("failing"));
    try (FileExistenceChecker checker = new FileExistenceChecker(storage, plan, 2)) {
      assertTrue(checker.exists(first));
      assertFalse(checker.exists(path("a/missing")));
      assertThrows(HoodieException.class, () -> checker.exists(failing));
    }
  }

  @Test
  void testConcurrentListingsRespectParallelism() throws IOException {
    HoodieStorage storage = Mockito.spy(storage());
    int parallelism = 3;
    CountDownLatch started = new CountDownLatch(parallelism);
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger peak = new AtomicInteger();
    doAnswer(invocation -> {
      peak.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
      try {
        started.countDown();
        assertTrue(started.await(10, TimeUnit.SECONDS));
        return invocation.callRealMethod();
      } finally {
        inFlight.decrementAndGet();
      }
    }).when(storage).listDirectEntries(any(StoragePath.class), any(StoragePathFilter.class));
    Map<StoragePath, Supplier<Set<String>>> plan = new LinkedHashMap<>();
    for (int i = 0; i < 12; i++) {
      plan.put(createFile("p" + i + "/f").getParent(), () -> Collections.singleton("f"));
    }
    try (FileExistenceChecker checker = new FileExistenceChecker(storage, plan, parallelism)) {
      for (int i = 0; i < 12; i++) {
        assertTrue(checker.exists(path("p" + i + "/f")));
      }
      assertEquals(12, checker.getDirectoryListings());
      assertEquals(parallelism, peak.get());
    }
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
