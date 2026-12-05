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

import lombok.Getter;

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
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Checks the existence of candidate files by batching checks per parent directory.
 *
 * <p>Uncached files are grouped into non-overlapping sets by parent directory. A directory holding
 * at least {@code listThreshold} distinct candidate paths is listed once using a path filter
 * matching its candidate names (plus any prefetch paths supplied for subsequent rounds), and the
 * existence results are cached for the lifetime of this checker. Smaller directories are checked
 * file by file. Directories are processed concurrently via {@link HoodieFlinkEngineContext#map}. When
 * {@code failFast} is enabled, storage {@link IOException}s fail immediately; otherwise per-path
 * errors are retained so callers can process missing files and storage errors in their own
 * traversal order via {@link #exists(StoragePath)}.
 */
public class FileExistenceChecker {

  private final HoodieStorage storage;
  private final int listThreshold;
  private final int parallelism;
  private final boolean failFast;
  private final Map<StoragePath, Boolean> existenceCache = new HashMap<>();
  private final Map<StoragePath, HoodieException> failures = new HashMap<>();

  @Getter
  private int directoryListings;
  @Getter
  private int singleFileChecks;
  private final AtomicLong matchedListedEntries = new AtomicLong();

  public FileExistenceChecker(
      HoodieStorage storage, int listThreshold, int parallelism, boolean failFast) {
    ValidationUtils.checkArgument(listThreshold > 0,
        "listThreshold must be positive, got: " + listThreshold);
    ValidationUtils.checkArgument(parallelism > 0,
        "parallelism must be positive, got: " + parallelism);
    this.storage = storage;
    this.listThreshold = listThreshold;
    this.parallelism = parallelism;
    this.failFast = failFast;
  }

  public long getMatchedListedEntries() {
    return matchedListedEntries.get();
  }

  /**
   * Checks the existence of the given files, caching per-path outcomes for {@link #exists}.
   */
  public void check(Collection<StoragePath> files) {
    check(files, Collections.emptyList());
  }

  /**
   * Checks the existence of {@code files}, reusing cached outcomes from earlier calls on this
   * checker instance and retaining per-path outcomes for {@link #exists}.
   *
   * <p>The {@code listThreshold} decision is based solely on distinct uncached paths in
   * {@code files}. Once a directory meets the threshold, any uncached paths in
   * {@code prefetchFiles} under that directory are included in the listing filter and cached for
   * subsequent rounds without affecting the threshold or probing directories that stay below it.
   */
  public void check(Collection<StoragePath> files, Collection<StoragePath> prefetchFiles) {
    if (files.isEmpty()) {
      return;
    }

    Map<StoragePath, Set<StoragePath>> uncachedByDirectory = new LinkedHashMap<>();
    for (StoragePath file : files) {
      if (!existenceCache.containsKey(file)) {
        failures.remove(file);
        uncachedByDirectory.computeIfAbsent(file.getParent(), k -> new LinkedHashSet<>()).add(file);
      }
    }

    if (uncachedByDirectory.isEmpty()) {
      return;
    }

    Map<StoragePath, Set<StoragePath>> prefetchByDirectory = Collections.emptyMap();
    if (!prefetchFiles.isEmpty()) {
      prefetchByDirectory = new HashMap<>();
      for (StoragePath prefetchFile : prefetchFiles) {
        if (!existenceCache.containsKey(prefetchFile)) {
          StoragePath parent = prefetchFile.getParent();
          if (uncachedByDirectory.containsKey(parent)) {
            prefetchByDirectory.computeIfAbsent(parent, k -> new HashSet<>()).add(prefetchFile);
          }
        }
      }
    }

    List<Supplier<TaskResult>> tasks = new ArrayList<>(uncachedByDirectory.size());
    for (Map.Entry<StoragePath, Set<StoragePath>> entry : uncachedByDirectory.entrySet()) {
      StoragePath directory = entry.getKey();
      Set<StoragePath> directoryFiles = entry.getValue();
      if (directoryFiles.size() >= listThreshold) {
        directoryListings++;
        Set<StoragePath> prefetch =
            prefetchByDirectory.getOrDefault(directory, Collections.emptySet());
        tasks.add(() -> checkByListing(directory, directoryFiles, prefetch));
      } else {
        singleFileChecks += directoryFiles.size();
        tasks.add(() -> checkEach(directoryFiles));
      }
    }

    for (TaskResult taskResult : execute(tasks)) {
      existenceCache.putAll(taskResult.results);
      failures.putAll(taskResult.failures);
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

  private TaskResult checkByListing(
      StoragePath directory, Set<StoragePath> candidates, Set<StoragePath> prefetchCandidates) {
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

  private TaskResult checkEach(Set<StoragePath> files) {
    Map<StoragePath, Boolean> results = new HashMap<>(files.size());
    Map<StoragePath, HoodieException> taskFailures = new HashMap<>();
    for (StoragePath file : files) {
      try {
        results.put(file, StreamerUtil.fileExists(storage, file));
      } catch (HoodieException e) {
        if (failFast) {
          throw e;
        }
        taskFailures.put(file, e);
        // Preserves caller input order: files before this one in the directory were already checked,
        // and later files in the same directory cannot be reached before this error triggers.
        break;
      }
    }
    return new TaskResult(results, taskFailures);
  }

  private List<TaskResult> execute(List<Supplier<TaskResult>> tasks) {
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
