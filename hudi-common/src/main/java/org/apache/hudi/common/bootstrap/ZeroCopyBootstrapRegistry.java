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

package org.apache.hudi.common.bootstrap;

import org.apache.hudi.common.bootstrap.index.BootstrapIndex;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantComparison;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.JsonUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.util.FileIOUtils;
import org.apache.hudi.storage.HoodieInstantWriter;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import com.fasterxml.jackson.core.type.TypeReference;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Partitions registered by zero copy bootstrap.
 * <p>
 * A registered partition is read in place from the table's bootstrap base path ({@code hoodie.bootstrap.base.path}).
 * Its files are recorded as externally created files, {@code <originalFileName>_<instantTime>_hudiext}, where the
 * instant is the one that registered the partition.
 * <p>
 * Each registration or unregistration writes a full snapshot to {@code .hoodie/.aux/.zero_copy_bootstrap/<instant>.json}
 * before its instant completes. Readers use the snapshot of the latest completed instant, so a failed one is never seen.
 * A loaded registry is cached on the meta client for the life of its active timeline: one load per operation.
 */
public class ZeroCopyBootstrapRegistry implements Serializable {

  private static final long serialVersionUID = 1L;

  /**
   * Extra metadata key marking the commit that registers partitions.
   */
  public static final String REGISTRATION_KEY = "zeroCopyBootstrapRegistration";

  /**
   * Extra metadata key marking the commit that unregisters partitions.
   */
  public static final String UNREGISTRATION_KEY = "zeroCopyBootstrapUnregistration";

  private static final int VERSION = 1;
  private static final Pattern SNAPSHOT_FILE_NAME = Pattern.compile("^(\\d+)\\.json$");
  private static final String VERSION_KEY = "version";
  private static final String PARTITIONS_KEY = "partitions";
  private static final String UNREGISTERED_KEY = "unregistered";
  private static final String INSTANT_TIME_KEY = "instantTime";

  private static final ZeroCopyBootstrapRegistry EMPTY =
      new ZeroCopyBootstrapRegistry(Collections.emptyMap(), Collections.emptyMap(), null, null, null);

  // relative partition path -> instant that registered it
  private final Map<String, String> partitions;
  // relative partition path -> instant that unregistered it
  private final Map<String, String> unregistered;
  private final String sourceBasePath;
  private final StorageConfiguration<?> storageConf;
  // instant of the snapshot this registry was loaded from
  private final String snapshotInstant;
  private transient HoodieStorage sourceStorage;

  private ZeroCopyBootstrapRegistry(Map<String, String> partitions, Map<String, String> unregistered, String sourceBasePath,
                                    StorageConfiguration<?> storageConf, String snapshotInstant) {
    this.partitions = partitions;
    this.unregistered = unregistered;
    this.sourceBasePath = sourceBasePath;
    this.storageConf = storageConf;
    this.snapshotInstant = snapshotInstant;
  }

  public static ZeroCopyBootstrapRegistry empty() {
    return EMPTY;
  }

  /**
   * Returns the registered partitions as of the meta client's active timeline. Does no I/O unless the table has
   * zero copy bootstrap enabled.
   */
  public static ZeroCopyBootstrapRegistry load(HoodieTableMetaClient metaClient) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()) {
      return EMPTY;
    }
    return metaClient.getZeroCopyBootstrapRegistry();
  }

  /**
   * Whether the commit registered partitions. It adds no new records, only files read in place, so incremental and CDC
   * queries skip it.
   */
  public static boolean isRegistrationCommit(HoodieCommitMetadata metadata) {
    return "true".equals(metadata.getMetadata(REGISTRATION_KEY));
  }

  /**
   * Whether the commit registered or unregistered partitions. Neither changes a record: CDC queries skip them.
   */
  public static boolean changesRegistration(HoodieCommitMetadata metadata) {
    return isRegistrationCommit(metadata) || "true".equals(metadata.getMetadata(UNREGISTRATION_KEY));
  }

  /**
   * Whether reads take the bootstrap read path, which stitches skeleton files to source files and is neither
   * vectorized nor split. Setting the bootstrap base path for zero copy bootstrap alone does not need it: registered
   * files are plain files read in place, which only take their partition values from their paths.
   */
  public static boolean needsBootstrapReadPath(HoodieTableMetaClient metaClient) {
    if (!metaClient.getTableConfig().getBootstrapBasePath().isPresent()) {
      return false;
    }
    return !metaClient.getTableConfig().isZeroCopyBootstrapEnabled() || BootstrapIndex.getBootstrapIndex(metaClient).useIndex();
  }

  /**
   * Reads the registry as of the given timeline. Callers go through {@link #load}, which caches the result.
   */
  public static ZeroCopyBootstrapRegistry read(HoodieTableMetaClient metaClient, HoodieTimeline activeTimeline) {
    String sourceBasePath = metaClient.getTableConfig().getBootstrapBasePath().orElse(null);
    Option<String> snapshot = latestCompletedSnapshot(metaClient.getStorage(), folder(metaClient.getBasePath()), activeTimeline);
    if (!snapshot.isPresent()) {
      return new ZeroCopyBootstrapRegistry(Collections.emptyMap(), Collections.emptyMap(), sourceBasePath, metaClient.getStorageConf(), null);
    }
    Map<String, Map<String, Map<String, String>>> content = readSnapshot(metaClient.getStorage(),
        new StoragePath(folder(metaClient.getBasePath()), snapshot.get() + ".json"));
    return new ZeroCopyBootstrapRegistry(flatten(content.get(PARTITIONS_KEY)), flatten(content.get(UNREGISTERED_KEY)),
        sourceBasePath, metaClient.getStorageConf(), snapshot.get());
  }

  /**
   * Returns the registry with the given partitions registered by the given instant.
   */
  public ZeroCopyBootstrapRegistry withPartitions(Collection<String> relativePartitionPaths, String instantTime) {
    Map<String, String> updated = new HashMap<>(partitions);
    Map<String, String> updatedUnregistered = new HashMap<>(unregistered);
    for (String partition : relativePartitionPaths) {
      updated.put(partition, instantTime);
      updatedUnregistered.remove(partition);
    }
    return new ZeroCopyBootstrapRegistry(updated, updatedUnregistered, sourceBasePath, storageConf, snapshotInstant);
  }

  /**
   * Returns the registry with the given partitions unregistered by the given instant. Their files stay where they are.
   */
  public ZeroCopyBootstrapRegistry withoutPartitions(Collection<String> relativePartitionPaths, String instantTime) {
    Map<String, String> updated = new HashMap<>(partitions);
    Map<String, String> updatedUnregistered = new HashMap<>(unregistered);
    for (String partition : relativePartitionPaths) {
      updated.remove(partition);
      updatedUnregistered.put(partition, instantTime);
    }
    return new ZeroCopyBootstrapRegistry(updated, updatedUnregistered, sourceBasePath, storageConf, snapshotInstant);
  }

  /**
   * Writes the registry as the snapshot of the given instant; readers see it once the instant completes. Snapshots of
   * archived instants older than the one this registry was loaded from are deleted: no reader picks them any more.
   */
  public void write(HoodieTableMetaClient metaClient, String instantTime) {
    Map<String, Object> content = new HashMap<>();
    content.put(VERSION_KEY, VERSION);
    content.put(PARTITIONS_KEY, nest(partitions));
    if (!unregistered.isEmpty()) {
      content.put(UNREGISTERED_KEY, nest(unregistered));
    }
    byte[] bytes = JsonUtils.toString(content).getBytes(StandardCharsets.UTF_8);
    StoragePath folder = folder(metaClient.getBasePath());
    deleteSnapshot(metaClient, instantTime);
    metaClient.getStorage().createImmutableFileInPath(new StoragePath(folder, instantTime + ".json"),
        Option.of(HoodieInstantWriter.convertByteArrayToWriter(bytes)));
    if (snapshotInstant != null) {
      HoodieTimeline completed = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
      for (String instant : listSnapshotInstants(metaClient.getStorage(), folder)) {
        if (InstantComparison.compareTimestamps(instant, InstantComparison.LESSER_THAN, snapshotInstant) && completed.isBeforeTimelineStarts(instant)) {
          deleteSnapshot(metaClient, instant);
        }
      }
    }
  }

  /**
   * Deletes the snapshot of an instant being rolled back, if any.
   */
  public static void deleteSnapshot(HoodieTableMetaClient metaClient, String instantTime) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()) {
      return;
    }
    StoragePath path = new StoragePath(folder(metaClient.getBasePath()), instantTime + ".json");
    try {
      metaClient.getStorage().deleteFile(path);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to delete " + path, e);
    }
  }

  public boolean isEmpty() {
    return partitions.isEmpty();
  }

  public boolean contains(String relativePartitionPath) {
    return partitions.containsKey(relativePartitionPath);
  }

  public Set<String> getPartitionPaths() {
    return partitions.keySet();
  }

  public Option<String> getInstantTime(String relativePartitionPath) {
    return Option.ofNullable(partitions.get(relativePartitionPath));
  }

  /**
   * Returns the instant that unregistered the partition, if it was unregistered and not registered again since.
   */
  public Option<String> getUnregisteringInstantTime(String relativePartitionPath) {
    return Option.ofNullable(unregistered.get(relativePartitionPath));
  }

  /**
   * Whether the table recorded the partition's files outside the table, now or before it was unregistered.
   */
  public boolean hasExternalFiles(String relativePartitionPath) {
    return partitions.containsKey(relativePartitionPath) || unregistered.containsKey(relativePartitionPath);
  }

  /**
   * Whether any registered partition is the given relative path or lies under it.
   */
  public boolean hasPartitionUnder(String relativePathPrefix) {
    return partitions.keySet().stream().anyMatch(partition -> relativePathPrefix.isEmpty() || partition.equals(relativePathPrefix)
        || partition.startsWith(relativePathPrefix + StoragePath.SEPARATOR));
  }

  public Option<StoragePath> getFilesDirectory(String relativePartitionPath) {
    if (!partitions.containsKey(relativePartitionPath)) {
      return Option.empty();
    }
    if (sourceBasePath == null) {
      throw new HoodieException("Partition " + relativePartitionPath + " is registered by zero copy bootstrap, but the table has no "
          + "bootstrap base path (hoodie.bootstrap.base.path)");
    }
    StoragePath basePath = new StoragePath(sourceBasePath);
    return Option.of(relativePartitionPath.isEmpty() ? basePath : new StoragePath(basePath, relativePartitionPath));
  }

  /**
   * Resolves the files the table records for a partition, named as if they lived under the table, to where they live.
   */
  public List<StoragePathInfo> resolveFiles(String relativePartitionPath, List<StoragePathInfo> files) {
    if (!partitions.containsKey(relativePartitionPath)) {
      return files;
    }
    StoragePath directory = getFilesDirectory(relativePartitionPath).get();
    return files.stream()
        .map(file -> ExternalFilePathUtil.isExternallyCreatedFile(file.getPath().getName())
            ? new StoragePathInfo(new StoragePath(directory, file.getPath().getName()), file.getLength(), file.isDirectory(),
                file.getBlockReplication(), file.getBlockSize(), file.getModificationTime())
            : file)
        .collect(Collectors.toList());
  }

  /**
   * Lists the files of a registered partition where they live, named the way the table records them. Every file not
   * hidden ({@code _} or {@code .} prefix) is a data file, whatever its name; a subdirectory is rejected, since its files
   * would otherwise be silently left out.
   */
  public List<StoragePathInfo> listFiles(String relativePartitionPath) {
    StoragePath directory = getFilesDirectory(relativePartitionPath).get();
    String instantTime = partitions.get(relativePartitionPath);
    List<StoragePathInfo> entries;
    try {
      entries = getSourceStorage().listDirectEntries(directory, path -> !isHidden(path.getName()));
    } catch (FileNotFoundException e) {
      return Collections.emptyList();
    } catch (IOException e) {
      throw new HoodieIOException("Failed to list registered partition " + relativePartitionPath + " at " + directory, e);
    }
    List<StoragePathInfo> files = new ArrayList<>(entries.size());
    for (StoragePathInfo entry : entries) {
      if (entry.isDirectory()) {
        throw new HoodieException("Partition " + relativePartitionPath + " registered by zero copy bootstrap has a subdirectory "
            + entry.getPath() + "; only files directly in the partition directory are supported");
      }
      files.add(new StoragePathInfo(
          new StoragePath(directory, ExternalFilePathUtil.appendCommitTimeAndExternalFileMarker(entry.getPath().getName(), instantTime)),
          entry.getLength(), false, entry.getBlockReplication(), entry.getBlockSize(), entry.getModificationTime()));
    }
    return files;
  }

  /**
   * Lists the files of the given registered partitions where they live, in parallel.
   */
  public Map<String, List<StoragePathInfo>> listFiles(HoodieEngineContext engineContext, Collection<String> relativePartitionPaths,
                                                      int maxParallelism) {
    if (relativePartitionPaths.isEmpty()) {
      return Collections.emptyMap();
    }
    List<String> partitionList = new ArrayList<>(relativePartitionPaths);
    engineContext.setJobStatus(getClass().getSimpleName(), "Listing " + partitionList.size() + " partitions registered by zero copy bootstrap");
    List<Pair<String, List<StoragePathInfo>>> listed = engineContext.map(partitionList,
        partition -> Pair.of(partition, listFiles(partition)), Math.max(1, Math.min(maxParallelism, partitionList.size())));
    engineContext.clearJobStatus();
    return listed.stream().collect(Collectors.toMap(Pair::getKey, Pair::getValue));
  }

  private HoodieStorage getSourceStorage() {
    if (sourceStorage == null) {
      // The source may be on another bucket or file system than the table.
      sourceStorage = HoodieStorageUtils.getStorage(sourceBasePath, storageConf);
    }
    return sourceStorage;
  }

  private static boolean isHidden(String fileName) {
    return fileName.startsWith("_") || fileName.startsWith(".");
  }

  private static StoragePath folder(StoragePath tableBasePath) {
    return new StoragePath(tableBasePath, HoodieTableMetaClient.ZERO_COPY_BOOTSTRAP_FOLDER_PATH);
  }

  private static List<String> listSnapshotInstants(HoodieStorage storage, StoragePath folder) {
    try {
      return storage.listDirectEntries(folder).stream()
          .map(file -> SNAPSHOT_FILE_NAME.matcher(file.getPath().getName()))
          .filter(Matcher::matches)
          .map(matcher -> matcher.group(1))
          .collect(Collectors.toList());
    } catch (FileNotFoundException e) {
      return Collections.emptyList();
    } catch (IOException e) {
      throw new HoodieIOException("Failed to list " + folder, e);
    }
  }

  /**
   * The snapshot of the latest completed instant. A snapshot builds on the one completed before it, so with overlapping
   * instants the latest is the one that completed last. A snapshot of an instant still pending, or rolled back, is
   * skipped; one of an instant older than the active timeline was archived, so it completed.
   */
  private static Option<String> latestCompletedSnapshot(HoodieStorage storage, StoragePath folder, HoodieTimeline activeTimeline) {
    HoodieTimeline commits = activeTimeline.getCommitsTimeline();
    HoodieTimeline completed = commits.filterCompletedInstants();
    Map<String, String> completionTimes = new HashMap<>();
    completed.getInstantsAsStream().forEach(instant -> completionTimes.put(instant.requestedTime(), completionTime(instant)));
    String latestActive = null;
    String latestArchived = null;
    for (String instant : listSnapshotInstants(storage, folder)) {
      if (completionTimes.containsKey(instant)) {
        if (latestActive == null || compareCompletion(completionTimes, instant, latestActive) > 0) {
          latestActive = instant;
        }
      } else if (!commits.containsInstant(instant) && completed.isBeforeTimelineStarts(instant)) {
        if (latestArchived == null || instant.compareTo(latestArchived) > 0) {
          latestArchived = instant;
        }
      }
    }
    return Option.ofNullable(latestActive != null ? latestActive : latestArchived);
  }

  private static String completionTime(HoodieInstant instant) {
    return instant.getCompletionTime() == null ? instant.requestedTime() : instant.getCompletionTime();
  }

  private static int compareCompletion(Map<String, String> completionTimes, String a, String b) {
    int byCompletion = completionTimes.get(a).compareTo(completionTimes.get(b));
    return byCompletion != 0 ? byCompletion : a.compareTo(b);
  }

  private static Map<String, Map<String, Map<String, String>>> readSnapshot(HoodieStorage storage, StoragePath snapshot) {
    byte[] bytes = FileIOUtils.readDataFromPath(storage, snapshot)
        .orElseThrow(() -> new HoodieIOException("Zero copy bootstrap registry " + snapshot + " is gone; retry with a reloaded timeline"));
    try {
      Map<String, Object> content = JsonUtils.getObjectMapper().readValue(bytes, new TypeReference<Map<String, Object>>() {});
      int version = ((Number) content.get(VERSION_KEY)).intValue();
      if (version != VERSION) {
        throw new HoodieIOException("Unsupported zero copy bootstrap registry version " + version + " in " + snapshot);
      }
      Map<String, Map<String, Map<String, String>>> result = new HashMap<>();
      for (String key : new String[] {PARTITIONS_KEY, UNREGISTERED_KEY}) {
        @SuppressWarnings("unchecked")
        Map<String, Map<String, String>> section = (Map<String, Map<String, String>>) content.get(key);
        result.put(key, section == null ? Collections.emptyMap() : section);
      }
      return result;
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read zero copy bootstrap registry " + snapshot, e);
    }
  }

  private static Map<String, String> flatten(Map<String, Map<String, String>> nested) {
    Map<String, String> flat = new HashMap<>(nested.size());
    nested.forEach((partition, entry) -> flat.put(partition, entry.get(INSTANT_TIME_KEY)));
    return flat;
  }

  private static Map<String, Map<String, String>> nest(Map<String, String> flat) {
    Map<String, Map<String, String>> nested = new HashMap<>(flat.size());
    flat.forEach((partition, instantTime) -> nested.put(partition, Collections.singletonMap(INSTANT_TIME_KEY, instantTime)));
    return nested;
  }
}
