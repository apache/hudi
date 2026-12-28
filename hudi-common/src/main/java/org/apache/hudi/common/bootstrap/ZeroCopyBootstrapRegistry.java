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
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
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
import java.util.stream.Stream;

/**
 * Partitions registered by zero copy bootstrap, read in place under the table's bootstrap base path.
 * <p>
 * Their files are recorded as {@code <originalFileName>_<instantTime>_hudiext}. Each (un)registration writes a full
 * snapshot to {@code .hoodie/.aux/.register_only_bootstrap/<instant>.json}; readers use the latest completed one.
 * <p>
 * Once no partition is registered, the snapshots and the table properties are removed. An unregistering commit
 * therefore holds what is still needed then: the partitions it replaced, and the registry before it for a rollback.
 */
public class ZeroCopyBootstrapRegistry implements Serializable {

  private static final long serialVersionUID = 1L;

  public static final String REGISTRATION_KEY = "zeroCopyBootstrapRegistration";

  public static final String UNREGISTRATION_KEY = "zeroCopyBootstrapUnregistration";

  /**
   * Commit metadata key of an unregistration: the registry before it, as in a snapshot, with the source base path.
   */
  public static final String REGISTRY_BEFORE_KEY = "zeroCopyBootstrapRegistryBefore";

  private static final int VERSION = 1;
  private static final Pattern SNAPSHOT_FILE_NAME = Pattern.compile("^(\\d+)\\.json$");
  private static final String VERSION_KEY = "version";
  private static final String PARTITIONS_KEY = "partitions";
  private static final String UNREGISTERED_KEY = "unregistered";
  private static final String INSTANT_TIME_KEY = "instantTime";
  private static final String SOURCE_BASE_PATH_KEY = "sourceBasePath";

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

  public static boolean isUnregistrationCommit(HoodieCommitMetadata metadata) {
    return "true".equals(metadata.getMetadata(UNREGISTRATION_KEY));
  }

  /**
   * Whether the commit registered or unregistered partitions; CDC queries skip both.
   */
  public static boolean changesRegistration(HoodieCommitMetadata metadata) {
    return isRegistrationCommit(metadata) || isUnregistrationCommit(metadata);
  }

  /**
   * Fails when a registration or unregistration requested after the given instant has already completed. Snapshots
   * then complete in the order their instants were requested, so the latest one by instant time holds the full
   * registry, also once instants are archived. Call under the commit lock, with a reloaded timeline.
   */
  public static void validateNoLaterRegistrationCompleted(HoodieTableMetaClient metaClient, String instantTime) {
    completedReplaceCommits(metaClient, Option.of(instantTime)).forEach((laterInstant, metadata) -> {
      if (changesRegistration(metadata)) {
        throw new HoodieException("Partitions were registered or unregistered concurrently by instant " + laterInstant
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
   * Partitions unregistered in the active timeline, with the latest instant that did. Unlike the registry, this also
   * covers a table that no longer has a registered partition. Reads every completed replace commit after the instant.
   */
  public static Map<String, String> unregisteredInActiveTimeline(HoodieTableMetaClient metaClient, Option<String> afterInstant) {
    Map<String, String> partitionToInstant = new HashMap<>();
    completedReplaceCommits(metaClient, afterInstant).forEach((instantTime, metadata) -> {
      if (isUnregistrationCommit(metadata)) {
        metadata.getPartitionToReplaceFileIds().keySet().forEach(partition -> partitionToInstant.merge(partition, instantTime,
            (first, second) -> first.compareTo(second) > 0 ? first : second));
      }
    });
    return partitionToInstant;
  }

  private static Map<String, HoodieReplaceCommitMetadata> completedReplaceCommits(HoodieTableMetaClient metaClient, Option<String> afterInstant) {
    HoodieTimeline commits = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    Map<String, HoodieReplaceCommitMetadata> instantToMetadata = new HashMap<>();
    (afterInstant.isPresent() ? commits.findInstantsAfter(afterInstant.get()) : commits).getInstantsAsStream()
        .filter(instant -> HoodieTimeline.REPLACE_COMMIT_ACTION.equals(instant.getAction()))
        .forEach(instant -> {
          try {
            instantToMetadata.put(instant.requestedTime(), metaClient.getActiveTimeline().readReplaceCommitMetadata(instant));
          } catch (IOException e) {
            throw new HoodieIOException("Failed to read " + instant, e);
          }
        });
    return instantToMetadata;
  }

  /**
   * Fails time travel to an instant before the latest unregistration: reads resolve files against the latest registry,
   * which no longer has the unregistered partitions. Archived unregistrations of a table that no longer has registered
   * partitions are not known; time travel to before the active timeline fails on its own.
   */
  public static void validateTimeTravel(HoodieTableMetaClient metaClient, String queryInstant) {
    Stream.concat(load(metaClient).unregistered.values().stream(),
            unregisteredInActiveTimeline(metaClient, Option.of(queryInstant)).values().stream())
        .max(String::compareTo)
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
      validateNotRemovedSince(metaClient, activeTimeline);
      return new ZeroCopyBootstrapRegistry(Collections.emptyMap(), Collections.emptyMap(), sourceBasePath, metaClient.getStorageConf(), null);
    }
    Map<String, Object> content = readSnapshot(metaClient.getStorage(),
        new StoragePath(folder(metaClient.getBasePath()), snapshot.get() + ".json"));
    return new ZeroCopyBootstrapRegistry(section(content, PARTITIONS_KEY), section(content, UNREGISTERED_KEY),
        sourceBasePath, metaClient.getStorageConf(), snapshot.get());
  }

  /**
   * Fails a read that started before the last partition was unregistered, and finds the snapshots removed since: it
   * would silently leave out the partitions that its timeline still has.
   */
  private static void validateNotRemovedSince(HoodieTableMetaClient metaClient, HoodieTimeline activeTimeline) {
    if (HoodieTableConfig.loadFromHoodieProps(metaClient.getStorage(), metaClient.getMetaPath()).isRegisterOnlyBootstrapEnabled()) {
      return;
    }
    HoodieTimeline known = activeTimeline.filterCompletedInstants();
    HoodieTableMetaClient latest = HoodieTableMetaClient.reload(metaClient);
    if (unregisteredInActiveTimeline(latest, Option.empty()).values().stream().anyMatch(instant -> !known.containsInstant(instant))) {
      throw new HoodieException("The partitions registered by zero copy bootstrap in " + metaClient.getBasePath()
          + " were unregistered concurrently; retry with a reloaded table");
    }
  }

  /**
   * Whether every partition was unregistered, so that the snapshots and the table properties can be removed. False
   * before the first registration completed.
   */
  public boolean isEverythingUnregistered() {
    return partitions.isEmpty() && snapshotInstant != null;
  }

  /**
   * Deletes all snapshots.
   */
  public static void deleteSnapshots(HoodieTableMetaClient metaClient) {
    StoragePath folder = folder(metaClient.getBasePath());
    try {
      if (metaClient.getStorage().exists(folder)) {
        metaClient.getStorage().deleteDirectory(folder);
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to delete " + folder, e);
    }
  }

  /**
   * The registry as unregistering commits keep it, see {@link #REGISTRY_BEFORE_KEY}.
   */
  public String toCommitMetadata() {
    Map<String, Object> content = toSnapshot();
    content.put(SOURCE_BASE_PATH_KEY, sourceBasePath);
    return JsonUtils.toString(content);
  }

  /**
   * Writes the snapshots of the registry before an unregistration that is rolled back, since they may have been removed.
   * One is written for each instant that changed it: a restore may go on to roll these back too.
   *
   * @return the source base path at that time
   */
  public static String restoreSnapshots(HoodieTableMetaClient metaClient, String registryBefore) {
    Map<String, Object> content = parse(registryBefore.getBytes(StandardCharsets.UTF_8), "the unregistering commit");
    Map<String, String> partitions = section(content, PARTITIONS_KEY);
    Map<String, String> unregistered = section(content, UNREGISTERED_KEY);
    if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
      // left over from an interrupted removal or rollback
      deleteSnapshots(metaClient);
    }
    Stream.concat(partitions.values().stream(), unregistered.values().stream()).distinct().forEach(instant ->
        new ZeroCopyBootstrapRegistry(until(partitions, instant), until(unregistered, instant), null, null, null).write(metaClient, instant));
    return (String) content.get(SOURCE_BASE_PATH_KEY);
  }

  private static Map<String, String> until(Map<String, String> partitionToInstant, String instant) {
    return partitionToInstant.entrySet().stream().filter(entry -> entry.getValue().compareTo(instant) <= 0)
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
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
    byte[] bytes = JsonUtils.toString(toSnapshot()).getBytes(StandardCharsets.UTF_8);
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

  private Map<String, Object> toSnapshot() {
    Map<String, Object> content = new HashMap<>();
    content.put(VERSION_KEY, VERSION);
    content.put(PARTITIONS_KEY, nest(partitions));
    if (!unregistered.isEmpty()) {
      content.put(UNREGISTERED_KEY, nest(unregistered));
    }
    return content;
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

  private static Map<String, Object> readSnapshot(HoodieStorage storage, StoragePath snapshot) {
    return parse(FileIOUtils.readDataFromPath(storage, snapshot)
        .orElseThrow(() -> new HoodieIOException("Zero copy bootstrap registry " + snapshot + " is gone; retry with a reloaded timeline")),
        snapshot.toString());
  }

  private static Map<String, Object> parse(byte[] bytes, String source) {
    try {
      Map<String, Object> content = JsonUtils.getObjectMapper().readValue(bytes, new TypeReference<Map<String, Object>>() {});
      int version = ((Number) content.get(VERSION_KEY)).intValue();
      if (version != VERSION) {
        throw new HoodieIOException("Unsupported zero copy bootstrap registry version " + version + " in " + source);
      }
      return content;
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read zero copy bootstrap registry in " + source, e);
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, String> section(Map<String, Object> content, String key) {
    Map<String, Map<String, String>> section = (Map<String, Map<String, String>>) content.get(key);
    return section == null ? Collections.emptyMap() : flatten(section);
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
