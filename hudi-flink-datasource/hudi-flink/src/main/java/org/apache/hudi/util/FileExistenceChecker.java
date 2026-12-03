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

import org.apache.hudi.client.common.HoodieFlinkEngineContext;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Checks the existence of candidate data files by batching checks per parent directory.
 *
 * <p>Uncached files are grouped into non-overlapping sets by parent directory. A directory holding
 * at least {@code listThreshold} distinct candidate paths is listed once using a path filter
 * matching its candidate names (plus any lazily fetched prefetch paths for subsequent rounds), and
 * the existence results are cached for the lifetime of this checker. Smaller directories are
 * checked file by file via {@link HoodieStorage#getPathInfo(StoragePath)} so both paths enforce
 * the same {@link StoragePathInfo#isFile()} rule.
 */
public class FileExistenceChecker {

  private final HoodieStorage storage;
  private final int listThreshold;
  private final int parallelism;
  private final Map<StoragePath, Boolean> existenceCache = new HashMap<>();
  private final Map<StoragePath, HoodieException> failures = new HashMap<>();

  private final AtomicInteger directoryListings = new AtomicInteger();
  private final AtomicInteger singleFileChecks = new AtomicInteger();
  private final AtomicLong matchedListedEntries = new AtomicLong();

  public FileExistenceChecker(HoodieStorage storage, int listThreshold, int parallelism) {
    ValidationUtils.checkArgument(listThreshold > 0,
        "listThreshold must be positive, got: " + listThreshold);
    ValidationUtils.checkArgument(parallelism > 0,
        "parallelism must be positive, got: " + parallelism);
    this.storage = storage;
    this.listThreshold = listThreshold;
    this.parallelism = parallelism;
  }

  public int getDirectoryListings() {
    return directoryListings.get();
  }

  public int getSingleFileChecks() {
    return singleFileChecks.get();
  }

  public long getMatchedListedEntries() {
    return matchedListedEntries.get();
  }

  /**
   * Checks the existence of the given files, caching per-path outcomes for {@link #exists}.
   * Fails fast on the first storage {@link IOException}.
   */
  public void check(Collection<StoragePath> files) {
    check(files, null);
  }

  /**
   * Checks the existence of {@code files}, reusing cached outcomes from earlier calls on this
   * checker instance and failing fast on the first storage {@link IOException}.
   *
   * <p>The {@code listThreshold} decision is based solely on distinct uncached paths in
   * {@code files}. {@code prefetchLookup} is invoked only if at least one directory meets the
   * threshold, allowing callers to gather older candidate paths without doing extra work when all
   * directories stay below {@code listThreshold}.
   */
  public void check(
      Collection<StoragePath> files,
      @Nullable Function<Set<StoragePath>, Collection<StoragePath>> prefetchLookup) {
    if (files.isEmpty()) {
      return;
    }

    Map<StoragePath, Set<StoragePath>> uncachedByDirectory = groupUncachedByDirectory(files);
    if (uncachedByDirectory.isEmpty()) {
      return;
    }

    Set<StoragePath> listedDirectories = null;
    for (Map.Entry<StoragePath, Set<StoragePath>> entry : uncachedByDirectory.entrySet()) {
      if (entry.getValue().size() >= listThreshold) {
        if (listedDirectories == null) {
          listedDirectories = new HashSet<>();
        }
        listedDirectories.add(entry.getKey());
      }
    }

    Map<StoragePath, Set<StoragePath>> prefetchByDirectory = Collections.emptyMap();
    if (listedDirectories != null && prefetchLookup != null) {
      Collection<StoragePath> prefetchFiles = prefetchLookup.apply(listedDirectories);
      if (prefetchFiles != null && !prefetchFiles.isEmpty()) {
        prefetchByDirectory = new HashMap<>();
        for (StoragePath prefetchFile : prefetchFiles) {
          if (!existenceCache.containsKey(prefetchFile)) {
            StoragePath parent = prefetchFile.getParent();
            if (listedDirectories.contains(parent)) {
              prefetchByDirectory.computeIfAbsent(parent, k -> new HashSet<>()).add(prefetchFile);
            }
          }
        }
      }
    }

    List<Supplier<TaskResult>> tasks = new ArrayList<>(uncachedByDirectory.size());
    for (Map.Entry<StoragePath, Set<StoragePath>> entry : uncachedByDirectory.entrySet()) {
      StoragePath directory = entry.getKey();
      Set<StoragePath> directoryFiles = entry.getValue();
      if (directoryFiles.size() >= listThreshold) {
        Set<StoragePath> prefetch =
            prefetchByDirectory.getOrDefault(directory, Collections.emptySet());
        tasks.add(() -> checkByListing(directory, directoryFiles, prefetch, true));
      } else {
        tasks.add(() -> checkEachFailFast(directoryFiles));
      }
    }

    for (TaskResult taskResult : executeAll(tasks)) {
      mergeResult(taskResult);
    }
  }

  /**
   * Verifies that all {@code orderedFiles} exist as regular files, processing checks in ordered
   * batches of size {@code parallelism} and stopping as soon as the earliest missing file or
   * storage error in {@code orderedFiles} order is determined.
   *
   * <p>Directories meeting {@code listThreshold} across {@code orderedFiles} are scheduled as a
   * single listing task at the position of their earliest candidate; files in smaller directories
   * are scheduled individually in {@code orderedFiles} order so an early miss avoids probing later
   * candidates.
   *
   * @return the first missing {@link StoragePath} in {@code orderedFiles} order, or {@code null}
   *         if every file exists
   * @throws HoodieException if checking a file fails before any earlier file is found missing
   */
  @Nullable
  public StoragePath findFirstMissing(List<StoragePath> orderedFiles) {
    if (orderedFiles.isEmpty()) {
      return null;
    }

    Map<StoragePath, Set<StoragePath>> uncachedByDirectory = groupUncachedByDirectory(orderedFiles);
    List<Supplier<TaskResult>> tasks = new ArrayList<>();
    Set<StoragePath> scheduledDirectories = new HashSet<>();
    Set<StoragePath> scheduledFiles = new HashSet<>();
    for (StoragePath file : orderedFiles) {
      if (existenceCache.containsKey(file) || !scheduledFiles.add(file)) {
        continue;
      }
      StoragePath parent = file.getParent();
      Set<StoragePath> directoryFiles = uncachedByDirectory.get(parent);
      if (directoryFiles.size() >= listThreshold) {
        if (scheduledDirectories.add(parent)) {
          tasks.add(() -> checkByListing(parent, directoryFiles, Collections.emptySet(), false));
        }
      } else {
        tasks.add(() -> checkSingleFile(file));
      }
    }

    int[] cursor = new int[] {0};
    StoragePath missing = advanceCursor(orderedFiles, cursor);
    if (missing != null || cursor[0] >= orderedFiles.size()) {
      return missing;
    }

    if (parallelism == 1 || tasks.size() == 1) {
      for (Supplier<TaskResult> task : tasks) {
        mergeResult(task.get());
        missing = advanceCursor(orderedFiles, cursor);
        if (missing != null || cursor[0] >= orderedFiles.size()) {
          return missing;
        }
      }
      return null;
    }

    AtomicInteger threadIndex = new AtomicInteger();
    ExecutorService executor = Executors.newFixedThreadPool(
        Math.min(parallelism, tasks.size()),
        runnable -> {
          Thread thread = new Thread(
              runnable, "hudi-file-existence-check-" + threadIndex.incrementAndGet());
          thread.setDaemon(true);
          return thread;
        });
    try {
      for (int i = 0; i < tasks.size(); i += parallelism) {
        int batchEnd = Math.min(i + parallelism, tasks.size());
        List<Future<TaskResult>> futures = new ArrayList<>(batchEnd - i);
        for (int j = i; j < batchEnd; j++) {
          Supplier<TaskResult> task = tasks.get(j);
          futures.add(executor.submit(task::get));
        }
        for (Future<TaskResult> future : futures) {
          mergeResult(getTaskResult(future));
          missing = advanceCursor(orderedFiles, cursor);
          if (missing != null || cursor[0] >= orderedFiles.size()) {
            return missing;
          }
        }
      }
      return null;
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * Returns whether the given checked path exists, throwing the recorded {@link HoodieException} if
   * checking that path failed.
   */
  public boolean exists(StoragePath path) {
    HoodieException failure = failures.get(path);
    if (failure != null) {
      throw failure;
    }
    return Boolean.TRUE.equals(existenceCache.get(path));
  }

  private Map<StoragePath, Set<StoragePath>> groupUncachedByDirectory(Collection<StoragePath> files) {
    Map<StoragePath, Set<StoragePath>> uncachedByDirectory = new LinkedHashMap<>();
    for (StoragePath file : files) {
      if (!existenceCache.containsKey(file)) {
        failures.remove(file);
        uncachedByDirectory.computeIfAbsent(file.getParent(), k -> new LinkedHashSet<>()).add(file);
      }
    }
    return uncachedByDirectory;
  }

  @Nullable
  private StoragePath advanceCursor(List<StoragePath> orderedFiles, int[] cursor) {
    while (cursor[0] < orderedFiles.size()) {
      StoragePath path = orderedFiles.get(cursor[0]);
      HoodieException failure = failures.get(path);
      if (failure != null) {
        throw failure;
      }
      Boolean exists = existenceCache.get(path);
      if (exists == null) {
        return null;
      }
      if (!exists) {
        return path;
      }
      cursor[0]++;
    }
    return null;
  }

  private void mergeResult(TaskResult taskResult) {
    existenceCache.putAll(taskResult.results);
    failures.putAll(taskResult.failures);
  }

  private static TaskResult getTaskResult(Future<TaskResult> future) {
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HoodieException("Interrupted while checking file existence", e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof HoodieException) {
        throw (HoodieException) cause;
      }
      throw new HoodieException("Exception while checking file existence", cause);
    }
  }

  private TaskResult checkByListing(
      StoragePath directory,
      Set<StoragePath> candidates,
      Set<StoragePath> prefetchCandidates,
      boolean failFast) {
    directoryListings.incrementAndGet();
    Set<StoragePath> allCandidates = new HashSet<>(candidates.size() + prefetchCandidates.size());
    allCandidates.addAll(candidates);
    allCandidates.addAll(prefetchCandidates);

    Set<String> queriedNames = new HashSet<>(allCandidates.size());
    for (StoragePath candidate : allCandidates) {
      queriedNames.add(candidate.getName());
    }

    Set<String> existingNames = new HashSet<>();
    try {
      List<StoragePathInfo> entries = storage.listDirectEntries(
          directory, path -> queriedNames.contains(path.getName()));
      matchedListedEntries.addAndGet(entries.size());
      for (StoragePathInfo pathInfo : entries) {
        if (pathInfo.isFile()) {
          String name = pathInfo.getPath().getName();
          if (queriedNames.contains(name)) {
            existingNames.add(name);
          }
        }
      }
    } catch (FileNotFoundException e) {
      Map<StoragePath, Boolean> missing = new HashMap<>(allCandidates.size());
      for (StoragePath candidate : allCandidates) {
        missing.put(candidate, false);
      }
      return new TaskResult(missing, Collections.emptyMap());
    } catch (IOException e) {
      HoodieException failure = new HoodieException("Exception while listing directory " + directory, e);
      if (failFast) {
        throw failure;
      }
      Map<StoragePath, HoodieException> taskFailures = new HashMap<>(candidates.size());
      for (StoragePath candidate : candidates) {
        taskFailures.put(candidate, failure);
      }
      return new TaskResult(Collections.emptyMap(), taskFailures);
    }

    Map<StoragePath, Boolean> results = new HashMap<>(allCandidates.size());
    for (StoragePath candidate : allCandidates) {
      results.put(candidate, existingNames.contains(candidate.getName()));
    }
    return new TaskResult(results, Collections.emptyMap());
  }

  private TaskResult checkEachFailFast(Set<StoragePath> files) {
    Map<StoragePath, Boolean> results = new HashMap<>(files.size());
    for (StoragePath file : files) {
      singleFileChecks.incrementAndGet();
      results.put(file, isRegularFile(file));
    }
    return new TaskResult(results, Collections.emptyMap());
  }

  private TaskResult checkSingleFile(StoragePath file) {
    singleFileChecks.incrementAndGet();
    try {
      return new TaskResult(Collections.singletonMap(file, isRegularFile(file)), Collections.emptyMap());
    } catch (HoodieException e) {
      return new TaskResult(Collections.emptyMap(), Collections.singletonMap(file, e));
    }
  }

  private boolean isRegularFile(StoragePath file) {
    try {
      return storage.getPathInfo(file).isFile();
    } catch (FileNotFoundException e) {
      return false;
    } catch (IOException e) {
      throw new HoodieException("Exception while checking file existence for " + file, e);
    }
  }

  private List<TaskResult> executeAll(List<Supplier<TaskResult>> tasks) {
    if (parallelism == 1 || tasks.size() == 1) {
      List<TaskResult> results = new ArrayList<>(tasks.size());
      for (Supplier<TaskResult> task : tasks) {
        results.add(task.get());
      }
      return results;
    }
    return HoodieFlinkEngineContext.DEFAULT.map(
        tasks, Supplier::get, Math.min(parallelism, tasks.size()));
  }

  private static final class TaskResult {
    private final Map<StoragePath, Boolean> results;
    private final Map<StoragePath, HoodieException> failures;

    private TaskResult(
        Map<StoragePath, Boolean> results, Map<StoragePath, HoodieException> failures) {
      this.results = results;
      this.failures = failures;
    }
  }
}
