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

package org.apache.hudi.client.bootstrap;

import org.apache.hudi.client.BaseHoodieWriteClient;
import org.apache.hudi.client.bootstrap.selector.RegisterOnlyBootstrapModeSelector;
import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry;
import org.apache.hudi.common.bootstrap.index.BootstrapIndex;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileGroup;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.keygen.constant.KeyGeneratorType;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Registers partitions by zero copy bootstrap, unregisters them, and keeps writers out of them.
 * <p>
 * A registered partition lives under the table's bootstrap base path ({@code hoodie.bootstrap.base.path}) and is
 * read in place: nothing is copied or written under the table for it, and its files are only listed, never opened.
 * Registering records the partitions in {@link ZeroCopyBootstrapRegistry} and completes a replace commit. With the
 * metadata table enabled, the commit's write stats name the files the way the table records externally created files,
 * which adds them to the metadata table; without it, the commit only names the partitions and the files are listed
 * where they live at read time.
 * <p>
 * The registry snapshot is written in the pre-commit step, on top of the latest completed one. That step runs under
 * the commit lock when the table is set up for multiple writers (a lock provider and optimistic concurrency control),
 * so concurrent registrations and unregistrations do not lose each other's changes; without that setup, as for any
 * other write, only one of them may run at a time.
 */
public class ZeroCopyBootstrapPartitionRegistrar {

  /**
   * Marks the commit that registers partitions, the only commit allowed to write to them.
   */
  public static final String REGISTRATION_KEY = ZeroCopyBootstrapRegistry.REGISTRATION_KEY;

  /**
   * Marks the commit that unregisters partitions, which replaces their files without deleting them.
   */
  public static final String UNREGISTRATION_KEY = ZeroCopyBootstrapRegistry.UNREGISTRATION_KEY;

  private static final int DEFAULT_PARALLELISM = 200;

  private ZeroCopyBootstrapPartitionRegistrar() {
  }

  /**
   * Whether the bootstrap mode selector registers every partition in place, the only bootstrap allowed on a table
   * that has data.
   */
  public static boolean isRegisterOnlySelector(HoodieWriteConfig config) {
    return RegisterOnlyBootstrapModeSelector.class.isAssignableFrom(ReflectionUtils.getClass(config.getBootstrapModeSelectorClass()));
  }

  /**
   * Registers the given partitions of the table's bootstrap base path.
   *
   * @return the instant that registered them
   */
  public static String register(BaseHoodieWriteClient<?, ?, ?, ?> writeClient, List<String> relativePartitionPaths) {
    return register(writeClient, Option.empty(), relativePartitionPaths);
  }

  /**
   * Registers the given partitions of {@code sourceBasePath}. The table's bootstrap base path is set to it when the
   * table has none; otherwise it must be the same.
   *
   * @return the instant that registered them
   */
  public static String register(BaseHoodieWriteClient<?, ?, ?, ?> writeClient, Option<String> sourceBasePath,
                                List<String> relativePartitionPaths) {
    List<String> partitions = distinct(relativePartitionPaths);
    // validate everything before the table config is changed
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
        .setConf(writeClient.getEngineContext().getStorageConf().newInstance()).setBasePath(writeClient.getConfig().getBasePath()).build();
    resolveSourceBasePath(metaClient, sourceBasePath);
    validateTable(metaClient);
    validateMetadataConfig(writeClient.getConfig(), metaClient);
    validateOnlyFilesMetadataPartition(metaClient);
    validateRegistrable(writeClient.getEngineContext(), metaClient, ZeroCopyBootstrapRegistry.load(metaClient), partitions);
    metaClient = enableZeroCopyBootstrap(metaClient, sourceBasePath);

    writeClient.setOperationType(WriteOperationType.INSERT_OVERWRITE);
    String instantTime = writeClient.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION, metaClient);
    metaClient.getActiveTimeline().transitionReplaceRequestedToInflight(
        metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, instantTime), Option.empty());

    // The metadata table records the files; without it nothing reads them from the commit, so they are not listed.
    boolean recordFiles = writeClient.getConfig().isMetadataTableEnabled() || metaClient.getTableConfig().isMetadataTableAvailable();
    if (!recordFiles && !writeClient.getConfig().allowEmptyCommit()) {
      throw new HoodieException("Registering partitions without the metadata table completes a commit without files; "
          + "set hoodie.allow.empty.commit=true");
    }
    List<HoodieWriteStat> writeStats = new ArrayList<>();
    if (recordFiles) {
      ZeroCopyBootstrapRegistry.load(metaClient).withPartitions(partitions, instantTime)
          .listFiles(writeClient.getEngineContext(), partitions, writeClient.getConfig().getMetadataConfig().getFileListingParallelism())
          .forEach((partition, files) -> files.forEach(file -> writeStats.add(writeStat(partition, file))));
      if (writeStats.isEmpty() && !writeClient.getConfig().allowEmptyCommit()) {
        throw new HoodieException("The partitions " + partitions + " hold no data files; registering them completes a commit without "
            + "files, so set hoodie.allow.empty.commit=true");
      }
    }
    writeClient.commitStats(instantTime, writeStats, Option.of(Collections.singletonMap(REGISTRATION_KEY, "true")),
        HoodieTimeline.REPLACE_COMMIT_ACTION, Collections.emptyMap(), Option.of((lockedMetaClient, metadata) -> {
          HoodieTableMetaClient latestMetaClient = HoodieTableMetaClient.reload(lockedMetaClient);
          ZeroCopyBootstrapRegistry latest = ZeroCopyBootstrapRegistry.load(latestMetaClient);
          validateNotRegistered(latest, partitions);
          // name the partitions even without files, so that incremental meta sync adds them
          partitions.forEach(partition -> metadata.getPartitionToWriteStats().computeIfAbsent(partition, p -> new ArrayList<>()));
          latest.withPartitions(partitions, instantTime).write(latestMetaClient, instantTime);
        }));
    return instantTime;
  }

  /**
   * Unregisters the given registered partitions: they leave the table, while their files stay where they are. The
   * commit replaces the partitions' file groups; the cleaner later drops them from the table without deleting files.
   *
   * @return the instant that unregistered them
   */
  public static String unregister(BaseHoodieWriteClient<?, ?, ?, ?> writeClient, List<String> relativePartitionPaths) {
    List<String> partitions = distinct(relativePartitionPaths);
    if (!writeClient.getConfig().allowEmptyCommit()) {
      throw new HoodieException("Unregistering partitions completes a commit without files; set hoodie.allow.empty.commit=true");
    }
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
        .setConf(writeClient.getEngineContext().getStorageConf().newInstance()).setBasePath(writeClient.getConfig().getBasePath()).build();
    ZeroCopyBootstrapRegistry registry = ZeroCopyBootstrapRegistry.load(metaClient);
    List<String> notRegistered = partitions.stream().filter(partition -> !registry.contains(partition)).collect(Collectors.toList());
    if (!notRegistered.isEmpty()) {
      throw new HoodieException("Partitions " + notRegistered + " are not registered by zero copy bootstrap in " + metaClient.getBasePath());
    }

    Map<String, List<String>> partitionToReplaceFileIds = new HashMap<>();
    HoodieMetadataConfig metadataConfig = writeClient.getConfig().getMetadataConfig();
    try (HoodieTableFileSystemView view = FileSystemViewManager.createInMemoryFileSystemView(writeClient.getEngineContext(), metaClient, metadataConfig)) {
      view.loadPartitions(partitions);
      for (String partition : partitions) {
        partitionToReplaceFileIds.put(partition,
            view.getAllFileGroups(partition).map(HoodieFileGroup::getFileGroupId).map(id -> id.getFileId()).collect(Collectors.toList()));
      }
    }

    writeClient.setOperationType(WriteOperationType.DELETE_PARTITION);
    String instantTime = writeClient.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION, metaClient);
    metaClient.getActiveTimeline().transitionReplaceRequestedToInflight(
        metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, instantTime), Option.empty());
    writeClient.commitStats(instantTime, Collections.emptyList(), Option.of(Collections.singletonMap(UNREGISTRATION_KEY, "true")),
        HoodieTimeline.REPLACE_COMMIT_ACTION, partitionToReplaceFileIds, Option.of((lockedMetaClient, metadata) -> {
          HoodieTableMetaClient latestMetaClient = HoodieTableMetaClient.reload(lockedMetaClient);
          ZeroCopyBootstrapRegistry latest = ZeroCopyBootstrapRegistry.load(latestMetaClient);
          List<String> gone = partitions.stream().filter(partition -> !latest.contains(partition)).collect(Collectors.toList());
          if (!gone.isEmpty()) {
            throw new HoodieException("Partitions " + gone + " were unregistered concurrently");
          }
          latest.withoutPartitions(partitions, instantTime).write(latestMetaClient, instantTime);
        }));
    return instantTime;
  }

  /**
   * Rejects a commit that writes to, overwrites or deletes a registered partition, other than the commits that register
   * or unregister partitions. Registered partitions are read-only.
   */
  public static void validateWrite(HoodieTableMetaClient metaClient, HoodieCommitMetadata metadata) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()
        || "true".equals(metadata.getMetadata(REGISTRATION_KEY)) || "true".equals(metadata.getMetadata(UNREGISTRATION_KEY))) {
      return;
    }
    Set<String> partitionsWritten = new HashSet<>(metadata.getPartitionToWriteStats().keySet());
    if (metadata instanceof HoodieReplaceCommitMetadata) {
      partitionsWritten.addAll(((HoodieReplaceCommitMetadata) metadata).getPartitionToReplaceFileIds().keySet());
    }
    validateWritePartitions(metaClient, partitionsWritten, metadata.getOperationType());
  }

  /**
   * Rejects a write to registered partitions before any of its records are routed to file groups. Otherwise an insert
   * would be sized into a registered file as an update, and the file read to merge it.
   */
  public static void validateWritePartitions(HoodieTableMetaClient metaClient, Collection<String> partitionPaths, WriteOperationType operationType) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()) {
      return;
    }
    ZeroCopyBootstrapRegistry registry = ZeroCopyBootstrapRegistry.load(metaClient);
    Set<String> registeredPartitionsWritten = partitionPaths.stream()
        .filter(registry::contains)
        .collect(Collectors.toSet());
    if (!registeredPartitionsWritten.isEmpty()) {
      throw new HoodieException("Partitions " + registeredPartitionsWritten + " are registered by zero copy bootstrap and are read-only"
          + (operationType == null ? "" : "; " + operationType + " is not supported on them"));
    }
  }

  /**
   * Rejects registering when the writer would build a metadata table partition other than files.
   */
  public static void validateMetadataConfig(HoodieWriteConfig writeConfig, HoodieTableMetaClient metaClient) {
    List<String> unsupported = MetadataPartitionType.getEnabledPartitions(writeConfig.getMetadataConfig(), metaClient).stream()
        .filter(type -> type != MetadataPartitionType.FILES)
        .map(MetadataPartitionType::getPartitionPath).sorted().collect(Collectors.toList());
    if (!unsupported.isEmpty()) {
      throw new HoodieException("Zero copy bootstrap supports only the " + MetadataPartitionType.FILES.getPartitionPath()
          + " partition of the metadata table. Disable these metadata indexes: " + unsupported
          + " (e.g. hoodie.metadata.index.column.stats.enable=false, hoodie.metadata.index.partition.stats.enable=false)");
    }
  }

  /**
   * Rejects registering when the table has a metadata table partition other than files, completed or inflight.
   */
  public static void validateOnlyFilesMetadataPartition(HoodieTableMetaClient metaClient) {
    Set<String> partitions = new HashSet<>(metaClient.getTableConfig().getMetadataPartitions());
    partitions.addAll(metaClient.getTableConfig().getMetadataPartitionsInflight());
    partitions.remove(MetadataPartitionType.FILES.getPartitionPath());
    if (!partitions.isEmpty()) {
      throw new HoodieException("Zero copy bootstrap supports only the " + MetadataPartitionType.FILES.getPartitionPath()
          + " partition of the metadata table, but the table has " + partitions.stream().sorted().collect(Collectors.toList()));
    }
  }

  /**
   * A partition lives in one place only: it cannot be registered when it is already registered, already in Hudi format
   * under the table, or bootstrapped with skeleton files. Its path must match the table's partitioning.
   */
  static void validateRegistrable(HoodieEngineContext engineContext, HoodieTableMetaClient metaClient, ZeroCopyBootstrapRegistry registry,
                                  List<String> partitions) {
    if (partitions.isEmpty()) {
      throw new HoodieException("No partitions to register");
    }
    if (partitions.contains("")) {
      throw new HoodieException("A non-partitioned table cannot be registered by zero copy bootstrap");
    }
    validateNotRegistered(registry, partitions);
    validatePartitionLayout(metaClient.getTableConfig(), partitions);
    validateNotUnregisteredInActiveTimeline(metaClient, registry, partitions);

    String basePath = metaClient.getBasePath().toString();
    StorageConfiguration<?> storageConf = metaClient.getStorageConf();
    engineContext.setJobStatus(ZeroCopyBootstrapPartitionRegistrar.class.getSimpleName(), "Checking partitions to register are not under the table");
    List<String> existing = engineContext.map(partitions, partition -> {
      StoragePath partitionPath = new StoragePath(basePath, partition);
      try {
        return HoodieStorageUtils.getStorage(partitionPath, storageConf).exists(partitionPath) ? partition : null;
      } catch (IOException e) {
        throw new HoodieIOException("Failed to check " + partitionPath, e);
      }
    }, Math.max(1, Math.min(DEFAULT_PARALLELISM, partitions.size()))).stream().filter(Objects::nonNull).collect(Collectors.toList());
    engineContext.clearJobStatus();
    if (!existing.isEmpty()) {
      throw new HoodieException("Partitions " + existing + " already exist under the table " + basePath + " and cannot be registered");
    }

    BootstrapIndex bootstrapIndex = BootstrapIndex.getBootstrapIndex(metaClient);
    if (bootstrapIndex.useIndex()) {
      try (BootstrapIndex.IndexReader reader = bootstrapIndex.createReader()) {
        Set<String> skeletonPartitions = new HashSet<>(reader.getIndexedPartitionPaths());
        List<String> overlap = partitions.stream().filter(skeletonPartitions::contains).collect(Collectors.toList());
        if (!overlap.isEmpty()) {
          throw new HoodieException("Partitions " + overlap + " are bootstrapped with skeleton files and cannot be registered");
        }
      }
    }
  }

  /**
   * Only copy-on-write tables whose partition values are the partition path values are supported: the values of a
   * registered partition come from its path, since its files may not hold the partition columns.
   */
  public static void validateTable(HoodieTableMetaClient metaClient) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    if (tableConfig.getTableType() != HoodieTableType.COPY_ON_WRITE) {
      throw new HoodieNotSupportedException("Zero copy bootstrap supports only " + HoodieTableType.COPY_ON_WRITE + " tables");
    }
    String keyGenerator = tableConfig.getKeyGeneratorClassName();
    String partitionFields = tableConfig.getString(HoodieTableConfig.PARTITION_FIELDS);
    if (KeyGeneratorType.TIMESTAMP.getClassName().equals(keyGenerator) || KeyGeneratorType.TIMESTAMP_AVRO.getClassName().equals(keyGenerator)
        || (partitionFields != null && partitionFields.toLowerCase().contains(":timestamp"))) {
      throw new HoodieNotSupportedException("Zero copy bootstrap does not support timestamp-based partitioning: partition values "
          + "are taken from the partition path");
    }
  }

  /**
   * The path of each partition must have one level per partition field, named {@code <field>=<value>} exactly when
   * the table uses hive-style partitioning. Otherwise its partition values would silently not match filters.
   */
  static void validatePartitionLayout(HoodieTableConfig tableConfig, List<String> partitions) {
    String[] fields = tableConfig.getPartitionFields().orElse(new String[0]);
    boolean hiveStyle = Boolean.parseBoolean(tableConfig.getHiveStylePartitioningEnable());
    for (String partition : partitions) {
      String[] levels = partition.split(StoragePath.SEPARATOR);
      boolean matches = levels.length == fields.length;
      for (int i = 0; matches && i < levels.length; i++) {
        matches = levels[i].startsWith(fields[i] + "=") == hiveStyle && !levels[i].isEmpty();
      }
      if (!matches) {
        throw new HoodieException("Partition " + partition + " does not match the table's partitioning: fields "
            + Arrays.toString(fields) + ", hive-style " + hiveStyle);
      }
    }
  }

  /**
   * A partition unregistered by an instant still in the active timeline cannot be registered again: its files would get
   * the same file ids as the file groups that instant replaced, so they would stay hidden as replaced.
   */
  private static void validateNotUnregisteredInActiveTimeline(HoodieTableMetaClient metaClient, ZeroCopyBootstrapRegistry registry,
                                                              List<String> partitions) {
    HoodieTimeline timeline = metaClient.getActiveTimeline();
    for (String partition : partitions) {
      Option<String> unregisteredAt = registry.getUnregisteringInstantTime(partition);
      if (unregisteredAt.isPresent() && timeline.containsInstant(unregisteredAt.get())) {
        throw new HoodieException("Partition " + partition + " was unregistered at " + unregisteredAt.get()
            + "; it cannot be registered again while that instant is in the active timeline");
      }
    }
  }

  private static void validateNotRegistered(ZeroCopyBootstrapRegistry registry, List<String> partitions) {
    List<String> registered = partitions.stream().filter(registry::contains).collect(Collectors.toList());
    if (!registered.isEmpty()) {
      throw new HoodieException("Partitions " + registered + " are already registered by zero copy bootstrap");
    }
  }

  /**
   * Returns the source base path to register from: the table's bootstrap base path, which {@code sourceBasePath}, if
   * given, must equal; or {@code sourceBasePath} when the table has none.
   */
  private static String resolveSourceBasePath(HoodieTableMetaClient metaClient, Option<String> sourceBasePath) {
    Option<String> tableSourceBasePath = metaClient.getTableConfig().getBootstrapBasePath();
    if (tableSourceBasePath.isPresent()) {
      if (sourceBasePath.isPresent() && !new StoragePath(sourceBasePath.get()).equals(new StoragePath(tableSourceBasePath.get()))) {
        throw new HoodieException("Partitions can only be registered from the table's bootstrap base path " + tableSourceBasePath.get()
            + ", not " + sourceBasePath.get());
      }
      return tableSourceBasePath.get();
    }
    if (!sourceBasePath.isPresent()) {
      throw new HoodieException("The table " + metaClient.getBasePath() + " has no bootstrap base path to register partitions from");
    }
    return sourceBasePath.get();
  }

  /**
   * Turns zero copy bootstrap on for the table and sets its bootstrap base path if it has none.
   */
  private static HoodieTableMetaClient enableZeroCopyBootstrap(HoodieTableMetaClient metaClient, Option<String> sourceBasePath) {
    Properties props = new Properties();
    if (!metaClient.getTableConfig().getBootstrapBasePath().isPresent()) {
      props.setProperty(HoodieTableConfig.BOOTSTRAP_BASE_PATH.key(), resolveSourceBasePath(metaClient, sourceBasePath));
    }
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()) {
      props.setProperty(HoodieTableConfig.ZERO_COPY_BOOTSTRAP_ENABLE.key(), "true");
    }
    if (!props.isEmpty()) {
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), props);
      metaClient = HoodieTableMetaClient.reload(metaClient);
    }
    return metaClient;
  }

  private static List<String> distinct(List<String> relativePartitionPaths) {
    return new ArrayList<>(new LinkedHashSet<>(relativePartitionPaths));
  }

  private static HoodieWriteStat writeStat(String partition, StoragePathInfo file) {
    String fileName = file.getPath().getName();
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setFileId(ExternalFilePathUtil.parseFileIdAndCommitTimeFromExternalFile(fileName)[0]);
    stat.setPartitionPath(partition);
    stat.setPath(partition + StoragePath.SEPARATOR + fileName);
    stat.setFileSizeInBytes(file.getLength());
    stat.setTotalWriteBytes(file.getLength());
    stat.setPrevCommit(HoodieWriteStat.NULL_COMMIT);
    return stat;
  }
}
