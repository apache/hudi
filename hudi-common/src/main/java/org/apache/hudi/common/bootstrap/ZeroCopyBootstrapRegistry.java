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
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantComparison;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.JsonUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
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
 * Partitions registered by zero copy bootstrap, read in place under the table's bootstrap base path.
 * <p>
 * Their files are recorded as {@code <originalFileName>_<instantTime>_hudiext}. Each (un)registration writes a full
 * snapshot to {@code .hoodie/.aux/.register_only_bootstrap/<instant>.json}; readers use the latest completed one.
 */
public class ZeroCopyBootstrapRegistry implements Serializable {

  private static final long serialVersionUID = 1L;

  public static final String REGISTRATION_KEY = "zeroCopyBootstrapRegistration";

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
   * Returns the registry as of the meta client's active timeline, loaded once per timeline. No I/O on other tables.
   */
  public static ZeroCopyBootstrapRegistry load(HoodieTableMetaClient metaClient) {
    if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
      return EMPTY;
    }
    return metaClient.getZeroCopyBootstrapRegistry();
  }

  /**
   * Whether the commit registered partitions; it adds no new records, so incremental queries skip it.
   */
  public static boolean isRegistrationCommit(HoodieCommitMetadata metadata) {
    return "true".equals(metadata.getMetadata(REGISTRATION_KEY));
  }

  /**
   * Whether the commit registered or unregistered partitions; CDC queries skip both.
   */
  public static boolean changesRegistration(HoodieCommitMetadata metadata) {
    return isRegistrationCommit(metadata) || "true".equals(metadata.getMetadata(UNREGISTRATION_KEY));
  }

  /**
   * Fails when a registration or unregistration requested after the given instant has already completed. Snapshots
   * then complete in the order their instants were requested, so the latest one by instant time holds the full
   * registry, also once instants are archived. Call under the commit lock, with a reloaded timeline.
   */
  public static void validateNoLaterRegistrationCompleted(HoodieTableMetaClient metaClient, String instantTime) {
    metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().findInstantsAfter(instantTime)
        .getInstantsAsStream()
        .filter(instant -> HoodieTimeline.REPLACE_COMMIT_ACTION.equals(instant.getAction()))
        .forEach(instant -> {
          HoodieCommitMetadata metadata;
          try {
            metadata = metaClient.getActiveTimeline().readReplaceCommitMetadata(instant);
          } catch (IOException e) {
            throw new HoodieIOException("Failed to read " + instant, e);
          }
          if (changesRegistration(metadata)) {
            throw new HoodieException("Partitions were registered or unregistered concurrently by instant " + instant.requestedTime()
                + ", which started after instant " + instantTime + "; retry");
          }
        });
  }

  /**
   * Fails a read by an engine that cannot read registered partitions yet, rather than silently leave them out.
   */
  public static void validateReadable(HoodieTableConfig tableConfig, String engine) {
    if (tableConfig.isRegisterOnlyBootstrapEnabled()) {
      throw new HoodieNotSupportedException("Table " + tableConfig.getTableName() + " has partitions registered by zero copy bootstrap ("
          + HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key() + "), which " + engine + " cannot read yet; read it with Spark");
    }
  }

  /**
   * Fails time travel to an instant before the latest unregistration: reads resolve files against the latest registry,
   * which no longer has the unregistered partitions.
   */
  public static void validateTimeTravel(HoodieTableMetaClient metaClient, String queryInstant) {
    if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
      return;
    }
    load(metaClient).unregistered.values().stream().max(String::compareTo)
        .filter(unregistering -> InstantComparison.compareTimestamps(queryInstant, InstantComparison.LESSER_THAN, unregistering))
        .ifPresent(unregistering -> {
          throw new HoodieNotSupportedException("Time travel to " + queryInstant + " is not supported: partitions registered by zero copy "
              + "bootstrap were unregistered at " + unregistering + ", after it");
        });
  }

  /**
   * Whether reads need the bootstrap read path (skeleton stitching, not vectorized or split). Registered files are
   * plain files and do not.
   */
  public static boolean needsBootstrapReadPath(HoodieTableMetaClient metaClient) {
    if (!metaClient.getTableConfig().getBootstrapBasePath().isPresent()) {
      return false;
    }
    return !metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled() || BootstrapIndex.getBootstrapIndex(metaClient).useIndex();
  }

  /**
   * Reads the registry as of the given timeline; use {@link #load}, which caches it.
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

  public ZeroCopyBootstrapRegistry withPartitions(Collection<String> relativePartitionPaths, String instantTime) {
    Map<String, String> updated = new HashMap<>(partitions);
    Map<String, String> updatedUnregistered = new HashMap<>(unregistered);
    for (String partition : relativePartitionPaths) {
      updated.put(partition, instantTime);
      updatedUnregistered.remove(partition);
    }
    return new ZeroCopyBootstrapRegistry(updated, updatedUnregistered, sourceBasePath, storageConf, snapshotInstant);
  }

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
   * Writes the snapshot of the given instant, and deletes snapshots older than the latest one whose instant is archived.
   * That one stays: a restore may roll back every registration still in the active timeline, and then falls back to it.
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
      HoodieTimeline activeTimeline = metaClient.getActiveTimeline();
      HoodieTimeline completedWritesAndSavepoints = completedWritesAndSavepoints(activeTimeline);
      List<String> archived = listSnapshotInstants(metaClient.getStorage(), folder).stream()
          .filter(instant -> isArchived(activeTimeline, completedWritesAndSavepoints, instant)).sorted().collect(Collectors.toList());
      for (int i = 0; i < archived.size() - 1; i++) {
        deleteSnapshot(metaClient, archived.get(i));
      }
    }
  }

  /**
   * Deletes the snapshot of an instant being rolled back, if any.
   */
  public static void deleteSnapshot(HoodieTableMetaClient metaClient, String instantTime) {
    if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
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

  public Option<String> getUnregisteringInstantTime(String relativePartitionPath) {
    return Option.ofNullable(unregistered.get(relativePartitionPath));
  }

  /**
   * Whether the partition's recorded files live outside the table, now or before it was unregistered.
   */
  public boolean hasExternalFiles(String relativePartitionPath) {
    return partitions.containsKey(relativePartitionPath) || unregistered.containsKey(relativePartitionPath);
  }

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
   * Maps recorded files of a registered partition to where they live.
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
   * Lists a registered partition, naming files as the table records them. Every non-hidden file is data, whatever its
   * name; a subdirectory is rejected rather than silently skipped.
   */
  public List<StoragePathInfo> listFiles(String relativePartitionPath) {
    return asRecorded(listDataFiles(getSourceStorage(), getFilesDirectory(relativePartitionPath).get(), relativePartitionPath),
        partitions.get(relativePartitionPath));
  }

  /**
   * Names files listed by {@link #listSourcePartitions} the way the table records them once registered by the instant.
   */
  public static List<StoragePathInfo> asRecorded(List<StoragePathInfo> sourceFiles, String instantTime) {
    return sourceFiles.stream().map(file -> new StoragePathInfo(
        new StoragePath(file.getPath().getParent(), ExternalFilePathUtil.appendCommitTimeAndExternalFileMarker(file.getPath().getName(), instantTime)),
        file.getLength(), false, file.getBlockReplication(), file.getBlockSize(), file.getModificationTime()))
        .collect(Collectors.toList());
  }

  /**
   * Lists partitions of a source base path before they are registered, in parallel. Fails on a missing partition or
   * a subdirectory, so that a mistyped partition or source path is never registered.
   */
  public static Map<String, List<StoragePathInfo>> listSourcePartitions(HoodieEngineContext engineContext, String sourceBasePath,
                                                                        Collection<String> relativePartitionPaths, int maxParallelism) {
    List<String> partitionList = new ArrayList<>(relativePartitionPaths);
    if (partitionList.isEmpty()) {
      return Collections.emptyMap();
    }
    StorageConfiguration<?> conf = engineContext.getStorageConf();
    engineContext.setJobStatus(ZeroCopyBootstrapRegistry.class.getSimpleName(), "Listing " + partitionList.size() + " partitions to register");
    List<Pair<String, List<StoragePathInfo>>> listed = engineContext.map(partitionList, partition -> {
      StoragePath basePath = new StoragePath(sourceBasePath);
      return Pair.of(partition, listDataFiles(HoodieStorageUtils.getStorage(sourceBasePath, conf),
          partition.isEmpty() ? basePath : new StoragePath(basePath, partition), partition));
    }, Math.max(1, Math.min(maxParallelism, partitionList.size())));
    engineContext.clearJobStatus();
    return listed.stream().collect(Collectors.toMap(Pair::getKey, Pair::getValue));
  }

  /**
   * Every file of the partition directory that passes {@link #isDataFile} is a data file, except empty files: they hold
   * no rows, and the metadata table does not accept them. A missing directory or a subdirectory fails rather than
   * silently leave data out.
   */
  private static List<StoragePathInfo> listDataFiles(HoodieStorage storage, StoragePath directory, String relativePartitionPath) {
    List<StoragePathInfo> entries;
    try {
      entries = storage.listDirectEntries(directory, path -> isDataFile(path.getName()));
    } catch (FileNotFoundException e) {
      throw new HoodieException("Partition " + relativePartitionPath + " of zero copy bootstrap does not exist at " + directory);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to list partition " + relativePartitionPath + " at " + directory, e);
    }
    for (StoragePathInfo entry : entries) {
      if (entry.isDirectory()) {
        throw new HoodieException("Partition " + relativePartitionPath + " of zero copy bootstrap has a subdirectory "
            + entry.getPath() + "; only files directly in the partition directory are supported");
      }
    }
    return entries.stream().filter(entry -> entry.getLength() > 0).collect(Collectors.toList());
  }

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
      // the source may be on another bucket or file system
      sourceStorage = HoodieStorageUtils.getStorage(sourceBasePath, storageConf);
    }
    return sourceStorage;
  }

  /**
   * Whether a source file holds data: any name does, unless it is hidden, or a copy in progress, as Spark ignores too.
   */
  public static boolean isDataFile(String fileName) {
    return !fileName.startsWith("_") && !fileName.startsWith(".") && !fileName.endsWith("._COPYING_");
  }

  private static StoragePath folder(StoragePath tableBasePath) {
    return new StoragePath(tableBasePath, HoodieTableMetaClient.REGISTER_ONLY_BOOTSTRAP_FOLDER_PATH);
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
   * The snapshot of the latest instant that completed, or was archived, which means it completed. Snapshots of pending
   * or rolled back instants are skipped. A registration fails rather than complete after a later one (see
   * {@link #validateNoLaterRegistrationCompleted}), so the latest instant holds the full registry.
   */
  private static Option<String> latestCompletedSnapshot(HoodieStorage storage, StoragePath folder, HoodieTimeline activeTimeline) {
    HoodieTimeline completed = activeTimeline.getCommitsTimeline().filterCompletedInstants();
    HoodieTimeline completedWritesAndSavepoints = completedWritesAndSavepoints(activeTimeline);
    return Option.fromJavaOptional(listSnapshotInstants(storage, folder).stream()
        .filter(instant -> completed.containsInstant(instant) || isArchived(activeTimeline, completedWritesAndSavepoints, instant))
        .max(String::compareTo));
  }

  /**
   * Whether the instant is archived: not active, and before the first active write that is not savepointed. Archival
   * beyond savepoints leaves savepointed commits active, also when later instants are archived, so the start of the
   * timeline is only known with its savepoints.
   */
  private static boolean isArchived(HoodieTimeline activeTimeline, HoodieTimeline completedWritesAndSavepoints, String instant) {
    return !activeTimeline.getCommitsTimeline().containsInstant(instant) && completedWritesAndSavepoints.isBeforeTimelineStarts(instant);
  }

  private static HoodieTimeline completedWritesAndSavepoints(HoodieTimeline activeTimeline) {
    return activeTimeline.getTimelineOfActions(HoodieTimeline.WRITE_AND_SAVEPOINT_ACTIONS).filterCompletedInstants();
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
