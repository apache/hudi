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
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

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
    return resolveFiles(storage, basePath.toString(), metadataList, tableType, ignoreMissingFiles, partitionFilter,
        path -> StreamerUtil.fileExists(storage, path));
  }

  @Nullable
  private static List<StoragePathInfo> resolveFiles(
      HoodieStorage storage, String basePath, List<HoodieCommitMetadata> metadataList, HoodieTableType tableType,
      boolean ignoreMissingFiles, Predicate<String> partitionFilter, Predicate<StoragePath> exists) {
    Map<String, StoragePathInfo> uniqueIdToInfoMap = new HashMap<>();
    // If a file has been touched multiple times in the given commits, the return value should keep the one
    // from the latest commit, so here we traverse in reverse order
    for (int i = metadataList.size() - 1; i >= 0; i--) {
      for (Map.Entry<String, StoragePathInfo> entry : getFilesToRead(storage, metadataList.get(i),
          basePath, tableType, partitionFilter).entrySet()) {
        if (StreamerUtil.isValidFile(entry.getValue())
            && !uniqueIdToInfoMap.containsKey(entry.getKey())) {
          if (exists.test(entry.getValue().getPath())) {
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
    long start = System.currentTimeMillis();
    String tablePath = basePath.toString();
    Map<StoragePath, Supplier<Set<String>>> directories = planDirectoryListings(
        tablePath, metadataList, tableType, partitionFilter, ignoreMissingFiles, listThreshold);
    try (FileExistenceChecker checker = new FileExistenceChecker(storage, directories, existenceCheckParallelism)) {
      List<StoragePathInfo> files = resolveFiles(storage, tablePath, metadataList, tableType, ignoreMissingFiles,
          partitionFilter, checker::exists);
      log.info("Checked files from {} commits under {} in {} ms with {} directory listings and {} single file checks",
          metadataList.size(), basePath, System.currentTimeMillis() - start, checker.getDirectoryListings(),
          checker.getSingleFileChecks());
      return files;
    }
  }

  private static Map<StoragePath, Supplier<Set<String>>> planDirectoryListings(
      String basePath, List<HoodieCommitMetadata> commits, HoodieTableType tableType,
      Predicate<String> partitionFilter, boolean ignoreMissingFiles, int threshold) {
    Map<StoragePath, Set<String>> firstChoices = new LinkedHashMap<>();
    Set<String> seenKeys = new HashSet<>();
    Set<StoragePath> withOlderVersions = new HashSet<>();
    boolean streamingCow = ignoreMissingFiles && tableType == HoodieTableType.COPY_ON_WRITE;
    for (int i = commits.size() - 1; i >= 0; i--) {
      HoodieCommitMetadata commit = commits.get(i);
      Map<String, StoragePathInfo> candidates = tableType == HoodieTableType.COPY_ON_WRITE
          ? commit.getFileIdToInfo(basePath, partitionFilter) : commit.getFullPathToInfo(basePath, partitionFilter);
      candidates.forEach((key, info) -> {
        if (StreamerUtil.isValidFile(info)) {
          StoragePath path = info.getPath();
          if (tableType == HoodieTableType.MERGE_ON_READ || seenKeys.add(key)) {
            firstChoices.computeIfAbsent(path.getParent(), dir -> new HashSet<>()).add(path.getName());
          } else if (streamingCow) {
            withOlderVersions.add(path.getParent());
          }
        }
      });
    }
    firstChoices.values().removeIf(names -> names.size() < threshold);
    withOlderVersions.retainAll(firstChoices.keySet());

    // Reference the original partition write-stat lists. Only in-flight listings need a set of historical
    // filenames. Sparse partitions and single-version groups keep no queues of older StoragePathInfos.
    Map<StoragePath, List<List<HoodieWriteStat>>> history = indexOlderStats(basePath, commits, partitionFilter, withOlderVersions);
    Map<StoragePath, Supplier<Set<String>>> listings = new LinkedHashMap<>();
    firstChoices.forEach((dir, names) -> {
      List<List<HoodieWriteStat>> sources = history.getOrDefault(dir, Collections.emptyList());
      listings.put(dir, () -> {
        for (List<HoodieWriteStat> stats : sources) {
          for (HoodieWriteStat stat : stats) {
            if (stat.getPath() != null) {
              StoragePath path = FSUtils.constructAbsolutePath(basePath, stat.getPath());
              if (dir.equals(path.getParent())) {
                names.add(path.getName());
              }
            }
          }
        }
        return names;
      });
    });
    return listings;
  }

  private static Map<StoragePath, List<List<HoodieWriteStat>>> indexOlderStats(
      String basePath, List<HoodieCommitMetadata> commits, Predicate<String> partitionFilter, Set<StoragePath> directories) {
    if (directories.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<StoragePath, List<List<HoodieWriteStat>>> history = new HashMap<>();
    for (int i = 0; i < commits.size() - 1; i++) {
      commits.get(i).getPartitionToWriteStats().forEach((partition, stats) -> {
        if (partitionFilter.test(partition)) {
          Set<StoragePath> parents = new HashSet<>();
          for (HoodieWriteStat stat : stats) {
            if (stat.getPath() != null) {
              StoragePath parent = FSUtils.constructAbsolutePath(basePath, stat.getPath()).getParent();
              if (directories.contains(parent) && parents.add(parent)) {
                history.computeIfAbsent(parent, dir -> new ArrayList<>()).add(stats);
              }
            }
          }
        }
      });
    }
    return history;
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
