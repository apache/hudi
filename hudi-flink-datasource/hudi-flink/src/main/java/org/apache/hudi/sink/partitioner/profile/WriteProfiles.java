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

package org.apache.hudi.sink.partitioner.profile;

import org.apache.hudi.client.common.HoodieFlinkEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.util.FileExistenceChecker;
import org.apache.hudi.util.StreamerUtil;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.core.fs.Path;
import org.apache.hadoop.conf.Configuration;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Factory for {@link WriteProfile}.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
@Slf4j
public class WriteProfiles {

  private static final Map<String, WriteProfile> PROFILES = new HashMap<>();

  public static synchronized WriteProfile singleton(
      boolean ignoreSmallFiles,
      boolean delta,
      HoodieWriteConfig config,
      HoodieFlinkEngineContext context) {
    return PROFILES.computeIfAbsent(config.getBasePath(),
        k -> getWriteProfile(ignoreSmallFiles, delta, config, context));
  }

  private static WriteProfile getWriteProfile(
      boolean ignoreSmallFiles,
      boolean delta,
      HoodieWriteConfig config,
      HoodieFlinkEngineContext context) {
    if (ignoreSmallFiles) {
      return new EmptyWriteProfile(config, context);
    } else if (delta) {
      return new DeltaWriteProfile(config, context);
    } else {
      return new WriteProfile(config, context);
    }
  }

  public static void clean(String path) {
    PROFILES.remove(path);
  }

  /**
   * Returns all the incremental write file statuses with the given commits metadata.
   * Only existing files are included.
   *
   * @param basePath     Table base path
   * @param hadoopConf   The hadoop conf
   * @param metadataList The commit metadata list (should in ascending order)
   * @param tableType    The table type
   * @return the file status array
   */
  public static List<StoragePathInfo> getFilesFromMetadata(
      Path basePath,
      Configuration hadoopConf,
      List<HoodieCommitMetadata> metadataList,
      HoodieTableType tableType) {
    return getFilesFromMetadata(basePath, hadoopConf, metadataList, tableType, true);
  }

  /**
   * Returns all the incremental write file statuses with the given commits metadata.
   *
   * @param basePath           Table base path
   * @param hadoopConf         The hadoop conf
   * @param metadataList       The commit metadata list (should in ascending order)
   * @param tableType          The table type
   * @param ignoreMissingFiles Whether to ignore the missing files from filesystem
   * @return the file status array or null if any file is missing with ignoreMissingFiles as false
   */
  @Nullable
  public static List<StoragePathInfo> getFilesFromMetadata(
      Path basePath,
      Configuration hadoopConf,
      List<HoodieCommitMetadata> metadataList,
      HoodieTableType tableType,
      boolean ignoreMissingFiles) {
    return getFilesFromMetadata(basePath, hadoopConf, metadataList, tableType, ignoreMissingFiles, partition -> true);
  }

  /**
   * Looks up files only in partitions accepted by the filter.
   */
  @Nullable
  public static List<StoragePathInfo> getFilesFromMetadata(
      Path basePath,
      Configuration hadoopConf,
      List<HoodieCommitMetadata> metadataList,
      HoodieTableType tableType,
      boolean ignoreMissingFiles,
      Predicate<String> partitionFilter) {
    HoodieStorage storage = HoodieStorageUtils.getStorage(basePath.toString(), HadoopFSUtils.getStorageConf(hadoopConf));
    Map<String, StoragePathInfo> uniqueIdToInfoMap = new HashMap<>();
    // If a file has been touched multiple times in the given commits, the return value should keep the one
    // from the latest commit, so here we traverse in reverse order
    for (int i = metadataList.size() - 1; i >= 0; i--) {
      for (Map.Entry<String, StoragePathInfo> entry : getFilesToRead(storage, metadataList.get(i),
          basePath.toString(), tableType, partitionFilter).entrySet()) {
        if (StreamerUtil.isValidFile(entry.getValue())
            && !uniqueIdToInfoMap.containsKey(entry.getKey())) {
          if (StreamerUtil.fileExists(storage, entry.getValue().getPath())) {
            uniqueIdToInfoMap.put(entry.getKey(), entry.getValue());
          } else if (!ignoreMissingFiles) {
            return null;
          }
        }
      }
    }
    return new ArrayList<>(uniqueIdToInfoMap.values());
  }

  /**
   * Returns all the incremental write file statuses with the given commits metadata.
   *
   * @param basePath                  Table base path
   * @param hadoopConf                The hadoop conf
   * @param metadataList              The commit metadata list (should in ascending order)
   * @param tableType                 The table type
   * @param ignoreMissingFiles        Whether to ignore the missing files from filesystem
   * @param partitionFilter           Predicate accepting partitions to check
   * @param listThreshold             Minimum distinct candidate paths per directory to trigger directory listing,
   *                                  or {@code <= 0} to always check files individually
   * @param existenceCheckParallelism Parallelism of directory-batched existence checks when {@code listThreshold > 0}
   * @return the file status array or null if any file is missing with ignoreMissingFiles as false
   */
  @Nullable
  public static List<StoragePathInfo> getFilesFromMetadata(
      Path basePath,
      Configuration hadoopConf,
      List<HoodieCommitMetadata> metadataList,
      HoodieTableType tableType,
      boolean ignoreMissingFiles,
      Predicate<String> partitionFilter,
      int listThreshold,
      int existenceCheckParallelism) {
    if (listThreshold <= 0) {
      return getFilesFromMetadata(basePath, hadoopConf, metadataList, tableType, ignoreMissingFiles, partitionFilter);
    }

    HoodieStorage storage = HoodieStorageUtils.getStorage(basePath.toString(), HadoopFSUtils.getStorageConf(hadoopConf));
    // Keep the newest candidate per key directly and allocate a fallback deque only when
    // ignoreMissingFiles is enabled and a second distinct version arrives for the same key.
    Map<String, StoragePathInfo> latestByKey = new LinkedHashMap<>();
    Map<String, Deque<StoragePathInfo>> fallbacksByKey = null;
    for (int i = metadataList.size() - 1; i >= 0; i--) {
      for (Map.Entry<String, StoragePathInfo> entry : getFilesToRead(
          storage, metadataList.get(i), basePath.toString(), tableType, partitionFilter).entrySet()) {
        StoragePathInfo fileInfo = entry.getValue();
        if (!StreamerUtil.isValidFile(fileInfo)) {
          continue;
        }
        String key = entry.getKey();
        StoragePathInfo existing = latestByKey.putIfAbsent(key, fileInfo);
        if (existing != null && ignoreMissingFiles) {
          Deque<StoragePathInfo> fallbacks = fallbacksByKey != null ? fallbacksByKey.get(key) : null;
          StoragePath lastPath = fallbacks != null ? fallbacks.peekLast().getPath() : existing.getPath();
          if (!lastPath.equals(fileInfo.getPath())) {
            if (fallbacksByKey == null) {
              fallbacksByKey = new HashMap<>();
            }
            if (fallbacks == null) {
              fallbacks = new ArrayDeque<>();
              fallbacksByKey.put(key, fallbacks);
            }
            fallbacks.add(fileInfo);
          }
        }
      }
    }
    if (latestByKey.isEmpty()) {
      return new ArrayList<>();
    }

    long startMs = System.currentTimeMillis();
    FileExistenceChecker checker = new FileExistenceChecker(
        storage, listThreshold, existenceCheckParallelism);
    if (!ignoreMissingFiles) {
      List<StoragePathInfo> orderedFiles = new ArrayList<>(latestByKey.values());
      List<StoragePath> orderedPaths = new ArrayList<>(orderedFiles.size());
      for (StoragePathInfo fileInfo : orderedFiles) {
        orderedPaths.add(fileInfo.getPath());
      }
      StoragePath missingPath = checker.findFirstMissing(orderedPaths);
      if (missingPath != null) {
        log.info("File {} written by the commits to read under {} is missing", missingPath, basePath);
        return null;
      }
      log.info("Checked existence of {} files for {} commits under {} in {} ms with {} directory listings "
              + "({} matched entries) and {} single file checks, 0 files missing",
          orderedFiles.size(), metadataList.size(), basePath, System.currentTimeMillis() - startMs,
          checker.getDirectoryListings(), checker.getMatchedListedEntries(), checker.getSingleFileChecks());
      return orderedFiles;
    }

    List<StoragePathInfo> existingFiles = new ArrayList<>(latestByKey.size());
    int checkedFiles = 0;
    int missingFiles = 0;
    Map<String, StoragePathInfo> currentRound = latestByKey;
    while (!currentRound.isEmpty()) {
      List<StoragePath> batchPaths = new ArrayList<>(currentRound.size());
      for (StoragePathInfo fileInfo : currentRound.values()) {
        batchPaths.add(fileInfo.getPath());
      }
      if (fallbacksByKey == null || fallbacksByKey.isEmpty()) {
        checker.check(batchPaths);
      } else {
        Map<String, Deque<StoragePathInfo>> remainingFallbacks = fallbacksByKey;
        checker.check(batchPaths, listedDirs -> collectPrefetchPaths(remainingFallbacks, listedDirs));
      }
      checkedFiles += batchPaths.size();

      Map<String, StoragePathInfo> nextRound = null;
      for (Map.Entry<String, StoragePathInfo> entry : currentRound.entrySet()) {
        StoragePathInfo candidate = entry.getValue();
        if (checker.exists(candidate.getPath())) {
          existingFiles.add(candidate);
          if (fallbacksByKey != null) {
            fallbacksByKey.remove(entry.getKey());
          }
        } else {
          missingFiles++;
          Deque<StoragePathInfo> remaining = fallbacksByKey != null ? fallbacksByKey.get(entry.getKey()) : null;
          if (remaining != null && !remaining.isEmpty()) {
            if (nextRound == null) {
              nextRound = new LinkedHashMap<>();
            }
            nextRound.put(entry.getKey(), remaining.pollFirst());
            if (remaining.isEmpty()) {
              fallbacksByKey.remove(entry.getKey());
            }
          }
        }
      }
      currentRound = nextRound != null ? nextRound : Collections.emptyMap();
    }
    log.info("Checked existence of {} files for {} commits under {} in {} ms with {} directory listings "
            + "({} matched entries) and {} single file checks, {} files missing",
        checkedFiles, metadataList.size(), basePath, System.currentTimeMillis() - startMs,
        checker.getDirectoryListings(), checker.getMatchedListedEntries(), checker.getSingleFileChecks(), missingFiles);
    return existingFiles;
  }

  private static Collection<StoragePath> collectPrefetchPaths(
      Map<String, Deque<StoragePathInfo>> fallbacksByKey,
      Set<StoragePath> listedDirectories) {
    List<StoragePath> prefetchPaths = new ArrayList<>();
    for (Deque<StoragePathInfo> versions : fallbacksByKey.values()) {
      for (StoragePathInfo version : versions) {
        StoragePath path = version.getPath();
        if (listedDirectories.contains(path.getParent())) {
          prefetchPaths.add(path);
        }
      }
    }
    return prefetchPaths;
  }

  private static Map<String, StoragePathInfo> getFilesToRead(
      HoodieStorage storage,
      HoodieCommitMetadata metadata,
      String basePath,
      HoodieTableType tableType,
      Predicate<String> partitionFilter
  ) {
    switch (tableType) {
      case COPY_ON_WRITE:
        return metadata.getFileIdToInfo(basePath, partitionFilter);
      case MERGE_ON_READ:
        return metadata.getFullPathToInfo(storage, basePath, partitionFilter);
      default:
        throw new AssertionError();
    }
  }

  /**
   * Returns the commit metadata of the given instant safely.
   *
   * @param tableName The table name
   * @param basePath  The table base path
   * @param instant   The hoodie instant
   * @param timeline  The timeline
   * @return the commit metadata or empty if any error occurs
   */
  public static Option<HoodieCommitMetadata> getCommitMetadataSafely(
      String tableName,
      Path basePath,
      HoodieInstant instant,
      HoodieTimeline timeline) {
    try {
      return Option.of(timeline.readCommitMetadata(instant));
    } catch (FileNotFoundException fe) {
      // make this fail safe.
      log.warn("Instant {} was deleted by the cleaner, ignore", instant.requestedTime());
      return Option.empty();
    } catch (Throwable throwable) {
      log.error("Get write metadata for table {} with instant {} and path: {} error",
          tableName, instant.requestedTime(), basePath);
      return Option.empty();
    }
  }

  /**
   * Returns the commit metadata of the given instant.
   *
   * @param tableName The table name
   * @param basePath  The table base path
   * @param instant   The hoodie instant
   * @param timeline  The timeline
   * @return the commit metadata
   */
  public static HoodieCommitMetadata getCommitMetadata(
      String tableName,
      Path basePath,
      HoodieInstant instant,
      HoodieTimeline timeline) {
    try {
      return TimelineUtils.getCommitMetadata(instant, timeline);
    } catch (IOException e) {
      log.error("Get write metadata for table {} with instant {} and path: {} error",
          tableName, instant.requestedTime(), basePath);
      throw new HoodieException(e);
    }
  }
}
