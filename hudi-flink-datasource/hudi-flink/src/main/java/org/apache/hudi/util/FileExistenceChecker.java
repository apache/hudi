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

import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.util.CustomizedThreadFactory;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/** Per-discovery lookup used by the newest-first file resolver. */
public class FileExistenceChecker implements AutoCloseable {
  private final HoodieStorage storage;
  private final String basePath;
  private final Map<StoragePath, List<String>> pending;
  private final Map<StoragePath, Future<Set<String>>> prefetched = new HashMap<>();
  private final Map<StoragePath, Set<String>> listed = new HashMap<>();
  private final Set<StoragePath> missingFiles = new HashSet<>();
  private final ExecutorService executor;
  private final int lookahead;
  private final AtomicInteger directoryListings = new AtomicInteger();
  private int singleFileChecks;

  /**
   * Takes ownership of the ordered directory plan. The caller handles the current lookup while up to
   * parallelism - 1 workers prefetch subsequent directories. Sparse files are checked only on demand.
   */
  public FileExistenceChecker(
      HoodieStorage storage, String basePath, Map<StoragePath, List<String>> directories, int parallelism) {
    ValidationUtils.checkArgument(parallelism > 0, "File existence check parallelism must be positive");
    this.storage = storage;
    this.basePath = basePath;
    this.pending = directories;
    this.lookahead = Math.min(parallelism - 1, Math.max(0, directories.size() - 1));
    this.executor = lookahead == 0 ? null : Executors.newFixedThreadPool(
        lookahead + 1, new CustomizedThreadFactory("hudi-file-existence-check", true));
  }

  public boolean exists(StoragePath path) {
    StoragePath dir = path.getParent();
    Set<String> matches = listed.get(dir);
    if (matches == null) {
      Future<Set<String>> future = prefetched.remove(dir);
      List<String> candidates = pending.remove(dir);
      if (future == null && candidates == null) {
        if (missingFiles.contains(path)) {
          return false;
        }
        singleFileChecks++;
        try {
          if (storage.getPathInfo(path).isFile()) {
            return true;
          }
        } catch (FileNotFoundException e) {
          // A cleaned file can occur in more than one commit.
        } catch (IOException e) {
          throw new HoodieException("Exception while checking file " + path, e);
        }
        missingFiles.add(path);
        return false;
      }
      prefetch();
      // Observe a prefetched error only when the resolver reaches this directory.
      matches = future == null ? list(dir, candidates) : await(future);
      listed.put(dir, matches);
    }
    return matches.contains(path.getName());
  }

  private void prefetch() {
    Iterator<Map.Entry<StoragePath, List<String>>> iter = pending.entrySet().iterator();
    while (prefetched.size() < lookahead && iter.hasNext()) {
      Map.Entry<StoragePath, List<String>> entry = iter.next();
      StoragePath dir = entry.getKey();
      List<String> candidates = entry.getValue();
      iter.remove();
      prefetched.put(dir, executor.submit(() -> list(dir, candidates)));
    }
  }

  private Set<String> list(StoragePath dir, List<String> candidates) {
    Set<String> names = new HashSet<>();
    for (String path : candidates) {
      names.add(FSUtils.constructAbsolutePath(basePath, path).getName());
    }
    directoryListings.incrementAndGet();
    Set<String> existing = new HashSet<>();
    try {
      for (StoragePathInfo info : storage.listDirectEntries(dir, path -> names.contains(path.getName()))) {
        if (info.isFile()) {
          existing.add(info.getPath().getName());
        }
      }
      return existing;
    } catch (FileNotFoundException e) {
      return Collections.emptySet();
    } catch (IOException e) {
      throw new HoodieException("Exception while listing directory " + dir, e);
    }
  }

  private static Set<String> await(Future<Set<String>> future) {
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HoodieException("Interrupted while listing candidate files", e);
    } catch (ExecutionException e) {
      throw new HoodieException("Failed to list candidate files", e.getCause());
    }
  }

  public int getDirectoryListings() {
    return directoryListings.get();
  }

  public int getSingleFileChecks() {
    return singleFileChecks;
  }

  @Override
  public void close() {
    if (executor != null) {
      executor.shutdownNow();
    }
  }
}
