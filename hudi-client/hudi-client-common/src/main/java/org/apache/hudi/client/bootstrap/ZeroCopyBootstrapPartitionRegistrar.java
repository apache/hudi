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
import org.apache.hudi.client.transaction.TransactionManager;
import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry;
import org.apache.hudi.common.bootstrap.index.BootstrapIndex;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroup;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.CleanerUtils;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.PartitionPathEncodeUtils;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.index.HoodieIndex;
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
import java.util.EnumSet;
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
 * Registers and unregisters partitions for zero copy bootstrap, and rejects writes to registered partitions.
 * <p>
 * Registering lists the partition's files under the bootstrap base path, without opening them, and completes a replace
 * commit whose write stats add them to the metadata table, if enabled. The registry snapshot is written in the
 * pre-commit step, which holds the commit lock in multi-writer mode.
 */
public class ZeroCopyBootstrapPartitionRegistrar {

  public static final String REGISTRATION_KEY = ZeroCopyBootstrapRegistry.REGISTRATION_KEY;

  public static final String UNREGISTRATION_KEY = ZeroCopyBootstrapRegistry.UNREGISTRATION_KEY;

  private static final int DEFAULT_PARALLELISM = 200;

  private static final Set<KeyGeneratorType> SUPPORTED_KEY_GENERATORS = EnumSet.of(
      KeyGeneratorType.SIMPLE, KeyGeneratorType.SIMPLE_AVRO, KeyGeneratorType.COMPLEX, KeyGeneratorType.COMPLEX_AVRO);

  private ZeroCopyBootstrapPartitionRegistrar() {
  }

  /**
   * Whether bootstrap only registers partitions, the one bootstrap allowed on a table that has data.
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
   * Registers the given partitions of {@code sourceBasePath}, which must equal the table's bootstrap base path if it
   * has one.
   *
   * @return the instant that registered them
   */
  public static String register(BaseHoodieWriteClient<?, ?, ?, ?> writeClient, Option<String> sourceBasePath,
                                List<String> relativePartitionPaths) {
    return register(writeClient, sourceBasePath, relativePartitionPaths, Option.empty());
  }

  /**
   * As {@link #register(BaseHoodieWriteClient, Option, List)}, and adds {@code extraMetadata} to the commit.
   *
   * @return the instant that registered them
   */
  public static String register(BaseHoodieWriteClient<?, ?, ?, ?> writeClient, Option<String> sourceBasePath,
                                List<String> relativePartitionPaths, Option<Map<String, String>> extraMetadata) {
    List<String> partitions = distinct(relativePartitionPaths);
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
        .setConf(writeClient.getEngineContext().getStorageConf().newInstance()).setBasePath(writeClient.getConfig().getBasePath()).build();
    // as starting the commit does, but before the table properties are read and set: rolling back a first registration
    // that failed removes them
    HoodieTableMetaClient loadedMetaClient = metaClient;
    if (CleanerUtils.rollbackFailedWrites(writeClient.getConfig().getFailedWritesCleanPolicy(), HoodieTimeline.COMMIT_ACTION,
        () -> writeClient.rollbackFailedWrites(loadedMetaClient))) {
      metaClient = HoodieTableMetaClient.reload(metaClient);
    }
    // validate everything before the table config is changed
    removeIfEverythingUnregistered(writeClient.getTransactionManager(), metaClient);
    // commits completed by now are covered by the checks below; later ones are checked at commit, under the lock
    HoodieTimeline checkedCommits = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    String resolvedSourceBasePath = resolveSourceBasePath(metaClient, sourceBasePath);
    Map<String, List<StoragePathInfo>> sourceFiles = validateRegistration(writeClient.getEngineContext(), writeClient.getConfig(), metaClient,
        Option.of(resolvedSourceBasePath), partitions);
    // the commit makes the write schema the table's: an older one would drop columns
    writeClient.validateInsertSchema(metaClient);
    metaClient = enableZeroCopyBootstrap(writeClient.getTransactionManager(), metaClient, resolvedSourceBasePath);

    writeClient.setOperationType(WriteOperationType.INSERT_OVERWRITE);
    String instantTime = writeClient.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION, metaClient);
    metaClient.getActiveTimeline().transitionReplaceRequestedToInflight(
        metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, instantTime), Option.empty());

    List<HoodieWriteStat> writeStats = new ArrayList<>();
    if (recordsFiles(writeClient.getConfig(), metaClient)) {
      sourceFiles.forEach((partition, files) ->
          ZeroCopyBootstrapRegistry.asRecorded(files, instantTime).forEach(file -> writeStats.add(writeStat(partition, file))));
    }
    Map<String, String> commitMetadata = new HashMap<>(extraMetadata.orElse(Collections.emptyMap()));
    // run_bootstrap passes a null checkpoint, which commit metadata cannot hold
    commitMetadata.values().removeIf(Objects::isNull);
    commitMetadata.put(REGISTRATION_KEY, "true");
    writeClient.commitStats(instantTime, writeStats, Option.of(commitMetadata),
        HoodieTimeline.REPLACE_COMMIT_ACTION, Collections.emptyMap(), Option.of((lockedMetaClient, metadata) -> {
          HoodieTableMetaClient latestMetaClient = HoodieTableMetaClient.reload(lockedMetaClient);
          ZeroCopyBootstrapRegistry.validateNoLaterRegistrationCompleted(latestMetaClient, instantTime);
          if (!latestMetaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
            // the partitions would be invisible, and writes since then were not checked against them
            throw new HoodieException("The last registered partition of the table was unregistered concurrently, or another registration rolled back; retry registering " + partitions);
          }
          resolveSourceBasePath(latestMetaClient, Option.of(resolvedSourceBasePath));
          validateNoSchemaOnReadEvolution(latestMetaClient);
          validateNotWrittenSince(latestMetaClient, checkedCommits, partitions);
          ZeroCopyBootstrapRegistry latest = ZeroCopyBootstrapRegistry.load(latestMetaClient);
          validateNotRegistered(latest, partitions);
          // name the partitions even without files, so that incremental meta sync adds them
          partitions.forEach(partition -> metadata.getPartitionToWriteStats().computeIfAbsent(partition, p -> new ArrayList<>()));
          latest.withPartitions(partitions, instantTime).write(latestMetaClient, instantTime);
        }));
    return instantTime;
  }

  /**
   * Runs every check of a registration without changing the table, and lists the partitions, which fails on a missing
   * partition or a subdirectory. Bootstrap runs it before it rewrites any partition.
   *
   * @return the files of each partition as listed under the source base path
   */
  public static Map<String, List<StoragePathInfo>> validateRegistration(HoodieEngineContext engineContext, HoodieWriteConfig writeConfig,
                                                                        HoodieTableMetaClient metaClient, Option<String> sourceBasePath,
                                                                        List<String> partitions) {
    String resolvedSourceBasePath = resolveSourceBasePath(metaClient, sourceBasePath);
    validateSourceOutsideTable(metaClient, resolvedSourceBasePath);
    validateTable(metaClient);
    validatePartitioning(writeConfig, metaClient);
    // first, as disabling an index in the write config does not remove one the table already has
    validateOnlyFilesMetadataPartition(metaClient);
    validateWriteConfig(writeConfig, metaClient);
    boolean recordsFiles = recordsFiles(writeConfig, metaClient);
    if (!recordsFiles && !writeConfig.allowEmptyCommit()) {
      throw new HoodieException("Registering partitions without the metadata table completes a commit without files; "
          + "set hoodie.allow.empty.commit=true");
    }
    validateRegistrable(engineContext, metaClient, ZeroCopyBootstrapRegistry.load(metaClient), partitions);
    // always listed, even when the files are not recorded, so that a mistyped partition or source path fails here
    Map<String, List<StoragePathInfo>> sourceFiles = ZeroCopyBootstrapRegistry.listSourcePartitions(engineContext, resolvedSourceBasePath,
        partitions, writeConfig.getMetadataConfig().getFileListingParallelism());
    if (recordsFiles && !writeConfig.allowEmptyCommit() && sourceFiles.values().stream().allMatch(List::isEmpty)) {
      throw new HoodieException("The partitions " + partitions + " hold no data files; registering them completes a commit without "
          + "files, so set hoodie.allow.empty.commit=true");
    }
    return sourceFiles;
  }

  /**
   * Whether the registering commit records the files. Without the metadata table they are listed at read time, so the
   * commit only names the partitions.
   */
  private static boolean recordsFiles(HoodieWriteConfig writeConfig, HoodieTableMetaClient metaClient) {
    return writeConfig.isMetadataTableEnabled() || metaClient.getTableConfig().isMetadataTableAvailable();
  }

  /**
   * Unregisters the given partitions: the commit replaces their file groups, and their files stay where they are.
   *
   * @return the instant that unregistered them
   */
  public static String unregister(BaseHoodieWriteClient<?, ?, ?, ?> writeClient, List<String> relativePartitionPaths) {
    List<String> partitions = distinct(relativePartitionPaths);
    if (!writeClient.getConfig().allowEmptyCommit()) {
      throw new HoodieException("Unregistering partitions completes a commit without files; set hoodie.allow.empty.commit=true");
    }
    validateNoImplicitSchemaEvolution(writeClient.getConfig());
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
        .setConf(writeClient.getEngineContext().getStorageConf().newInstance()).setBasePath(writeClient.getConfig().getBasePath()).build();
    ZeroCopyBootstrapRegistry registry = ZeroCopyBootstrapRegistry.load(metaClient);
    List<String> notRegistered = partitions.stream().filter(partition -> !registry.contains(partition)).collect(Collectors.toList());
    if (!notRegistered.isEmpty()) {
      throw new HoodieException("Partitions " + notRegistered + " are not registered by zero copy bootstrap in " + metaClient.getBasePath());
    }

    // a write config the commit would reject must not leave an instant behind
    validateWriteConfig(writeClient.getConfig(), metaClient);

    Map<String, List<String>> partitionToReplaceFileIds = new HashMap<>();
    HoodieMetadataConfig metadataConfig = writeClient.getConfig().getMetadataConfig();
    List<String> partitionsToLoad = partitions;
    if (!metadataConfig.isEnabled() || !metaClient.getTableConfig().isMetadataTableAvailable()) {
      // nothing records the files, so a partition whose source is gone has none to replace
      partitionsToLoad = partitions.stream().filter(partition -> sourceExists(metaClient, registry, partition)).collect(Collectors.toList());
      partitions.forEach(partition -> partitionToReplaceFileIds.put(partition, Collections.emptyList()));
    }
    try (HoodieTableFileSystemView view = FileSystemViewManager.createInMemoryFileSystemView(writeClient.getEngineContext(), metaClient, metadataConfig)) {
      view.loadPartitions(partitionsToLoad);
      for (String partition : partitionsToLoad) {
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
          ZeroCopyBootstrapRegistry.validateNoLaterRegistrationCompleted(latestMetaClient, instantTime);
          ZeroCopyBootstrapRegistry latest = ZeroCopyBootstrapRegistry.load(latestMetaClient);
          List<String> gone = partitions.stream().filter(partition -> !latest.contains(partition)).collect(Collectors.toList());
          if (!gone.isEmpty()) {
            throw new HoodieException("Partitions " + gone + " were unregistered concurrently");
          }
          metadata.addMetadata(ZeroCopyBootstrapRegistry.REGISTRY_BEFORE_KEY, latest.toCommitMetadata());
          latest.withoutPartitions(partitions, instantTime).write(latestMetaClient, instantTime);
        }));
    removeIfEverythingUnregistered(writeClient.getTransactionManager(), HoodieTableMetaClient.reload(metaClient));
    return instantTime;
  }

  /**
   * Once every partition is unregistered, removes the table properties and the registry snapshots, which ends the
   * restrictions of zero copy bootstrap. The unregistering commit holds what a rollback or restore needs to bring them
   * back. If this is interrupted, the table stays restricted until the next write or registration does it.
   *
   * @param metaClient its table config is reloaded if the properties are removed
   */
  public static void removeIfEverythingUnregistered(TransactionManager transactionManager, HoodieTableMetaClient metaClient) {
    if (!ZeroCopyBootstrapRegistry.load(metaClient).isEverythingUnregistered()) {
      return;
    }
    transactionManager.beginStateChange(Option.empty(), Option.empty());
    try {
      HoodieTableMetaClient latestMetaClient = HoodieTableMetaClient.reload(metaClient);
      if (ZeroCopyBootstrapRegistry.load(latestMetaClient).isEverythingUnregistered()) {
        removeZeroCopyBootstrap(latestMetaClient);
      }
    } finally {
      transactionManager.endStateChange(Option.empty());
    }
    metaClient.reloadTableConfig();
  }

  /**
   * The source base path stays if partitions bootstrapped with skeleton files use it.
   */
  private static void removeZeroCopyBootstrap(HoodieTableMetaClient metaClient) {
    Set<String> properties = new HashSet<>();
    properties.add(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key());
    if (!BootstrapIndex.getBootstrapIndex(metaClient).useIndex()) {
      properties.add(HoodieTableConfig.BOOTSTRAP_BASE_PATH.key());
    }
    // the properties first: with them, a missing snapshot would look like partitions that were never registered
    HoodieTableConfig.delete(metaClient.getStorage(), metaClient.getMetaPath(), properties);
    ZeroCopyBootstrapRegistry.deleteSnapshots(metaClient);
  }

  /**
   * Brings back the registry and the table properties of before an unregistration, which is about to be rolled back.
   * Call before its instant is, and under the lock. Does nothing for another replace commit.
   *
   * @param instant a completed replace commit
   */
  public static void restoreRegistryBefore(HoodieTableMetaClient metaClient, HoodieInstant instant) {
    HoodieCommitMetadata metadata;
    try {
      metadata = metaClient.getActiveTimeline().readReplaceCommitMetadata(instant);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read " + instant, e);
    }
    String registryBefore = metadata.getMetadata(ZeroCopyBootstrapRegistry.REGISTRY_BEFORE_KEY);
    if (registryBefore == null) {
      return;
    }
    // the snapshots first: with the properties alone, the table would look like it has no registered partition
    String sourceBasePath = ZeroCopyBootstrapRegistry.restoreSnapshots(metaClient, registryBefore);
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.BOOTSTRAP_BASE_PATH.key(), sourceBasePath);
    properties.setProperty(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key(), "true");
    HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), properties);
    metaClient.reloadTableConfig();
  }

  /**
   * Ends the restrictions after a restore to before the first registration, or the rollback of a first registration that
   * failed after it set the table properties. Call under the lock. A first registration that is running then fails at
   * commit, and can be retried.
   */
  public static void removeIfNothingRegistered(HoodieTableMetaClient metaClient) {
    HoodieTableMetaClient latestMetaClient = HoodieTableMetaClient.reload(metaClient);
    if (latestMetaClient.getTableConfig().isRegisterOnlyBootstrapEnabled() && ZeroCopyBootstrapRegistry.load(latestMetaClient).isEmpty()) {
      removeZeroCopyBootstrap(latestMetaClient);
      metaClient.reloadTableConfig();
    }
  }

  /**
   * Whether restoring to the instant rolls back an unregistration, and so brings registered partitions back.
   */
  public static boolean restoresRegisteredPartitions(HoodieTableMetaClient metaClient, String restoreToInstant) {
    return !ZeroCopyBootstrapRegistry.unregisteredInActiveTimeline(metaClient, Option.of(restoreToInstant)).isEmpty();
  }

  private static boolean sourceExists(HoodieTableMetaClient metaClient, ZeroCopyBootstrapRegistry registry, String partition) {
    StoragePath directory = registry.getFilesDirectory(partition).get();
    try {
      return HoodieStorageUtils.getStorage(directory, metaClient.getStorageConf()).exists(directory);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to check the source of partition " + partition + " at " + directory, e);
    }
  }

  /**
   * Rejects a commit that writes to, overwrites or deletes a registered partition, other than (un)registration, or that
   * saves a schema-on-read evolution schema. Call under the commit lock, with a table loaded after taking it.
   */
  public static void validateWrite(HoodieTableMetaClient metaClient, HoodieWriteConfig writeConfig, HoodieCommitMetadata metadata) {
    if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()
        || "true".equals(metadata.getMetadata(REGISTRATION_KEY)) || "true".equals(metadata.getMetadata(UNREGISTRATION_KEY))) {
      return;
    }
    if (metadata.getMetadata(SerDeHelper.LATEST_SCHEMA) != null || savesSchemaOnReadEvolution(writeConfig)) {
      validateSchemaOnReadChange(metaClient);
    }
    Set<String> partitionsWritten = new HashSet<>(metadata.getPartitionToWriteStats().keySet());
    if (metadata instanceof HoodieReplaceCommitMetadata) {
      partitionsWritten.addAll(((HoodieReplaceCommitMetadata) metadata).getPartitionToReplaceFileIds().keySet());
    }
    validateWritePartitions(metaClient, partitionsWritten, metadata.getOperationType());
  }

  /**
   * Rejects a write to registered partitions before its records are assigned to file groups.
   */
  public static void validateWritePartitions(HoodieTableMetaClient metaClient, Collection<String> partitionPaths, WriteOperationType operationType) {
    if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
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
   * Rejects a config with a bucket index, schema-on-read evolution, or any metadata table partition other than files.
   * {@link #validateOnlyFilesMetadataPartition} checks the partitions that the table already has.
   */
  public static void validateWriteConfig(HoodieWriteConfig writeConfig, HoodieTableMetaClient metaClient) {
    validateIndexType(writeConfig);
    validateNoImplicitSchemaEvolution(writeConfig);
    HoodieMetadataConfig metadataConfig = writeConfig.getMetadataConfig();
    List<String> unsupported = !metadataConfig.isEnabled() ? Collections.emptyList()
        : Arrays.stream(MetadataPartitionType.getValidValues(metaClient.getTableConfig().getTableVersion()))
        .filter(type -> type != MetadataPartitionType.FILES && type.isMetadataPartitionEnabled(metadataConfig, metaClient.getTableConfig()))
        .map(MetadataPartitionType::getPartitionPath).sorted().collect(Collectors.toList());
    if (!unsupported.isEmpty()) {
      throw new HoodieException("Zero copy bootstrap supports only the " + MetadataPartitionType.FILES.getPartitionPath()
          + " partition of the metadata table. Disable these metadata indexes: " + unsupported
          + " (e.g. hoodie.metadata.index.column.stats.enable=false, hoodie.metadata.index.partition.stats.enable=false)");
    }
  }

  private static void validateIndexType(HoodieWriteConfig writeConfig) {
    if (writeConfig.getIndexType() == HoodieIndex.IndexType.BUCKET) {
      throw new HoodieNotSupportedException("Zero copy bootstrap does not support the bucket index");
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
          + " partition of the metadata table, but the table has " + partitions.stream().sorted().collect(Collectors.toList())
          + ". To remove them, write to the table once with these indexes disabled (e.g. hoodie.metadata.index.column.stats.enable=false, "
          + "hoodie.metadata.index.partition.stats.enable=false). If the table has no completed commit, as after a failed bootstrap, "
          + "delete its metadata table instead (call delete_metadata_table(table => '...')) and retry with the indexes disabled");
    }
  }

  /**
   * A partition cannot be registered if it is already registered, under the table, or bootstrapped with skeleton files.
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
    validateNotUnregisteredInActiveTimeline(metaClient, partitions);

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
   * Requires a copy-on-write table with parquet base files, not evolved with schema-on-read.
   */
  public static void validateTable(HoodieTableMetaClient metaClient) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    if (tableConfig.getTableType() != HoodieTableType.COPY_ON_WRITE) {
      throw new HoodieNotSupportedException("Zero copy bootstrap supports only " + HoodieTableType.COPY_ON_WRITE + " tables");
    }
    if (tableConfig.getBaseFileFormat() != HoodieFileFormat.PARQUET) {
      // registered files are never opened, so their format cannot be checked; they must be parquet like the table's
      throw new HoodieNotSupportedException("Zero copy bootstrap supports only tables with " + HoodieFileFormat.PARQUET + " base files");
    }
    validateNoSchemaOnReadEvolution(metaClient);
  }

  /**
   * Source files are never deleted, but operations such as truncating the table delete its whole base path.
   */
  private static void validateSourceOutsideTable(HoodieTableMetaClient metaClient, String sourceBasePath) {
    if (overlaps(metaClient.getBasePath(), new StoragePath(sourceBasePath))) {
      throw new HoodieException("The source base path " + sourceBasePath + " overlaps the table base path " + metaClient.getBasePath()
          + "; partitions can only be registered from outside the table");
    }
  }

  /**
   * Whether one path is the other or is under it. A path without a scheme or authority may be on any file system.
   */
  @VisibleForTesting
  static boolean overlaps(StoragePath first, StoragePath second) {
    String firstScheme = normalizedScheme(first);
    String secondScheme = normalizedScheme(second);
    if (firstScheme != null && secondScheme != null) {
      String firstAuthority = first.toUri().getAuthority();
      String secondAuthority = second.toUri().getAuthority();
      if (!firstScheme.equals(secondScheme)
          || (firstAuthority != null && secondAuthority != null && !firstAuthority.equals(secondAuthority))) {
        return false;
      }
    }
    String firstPath = StringUtils.stripEnd(first.toUri().getPath(), StoragePath.SEPARATOR) + StoragePath.SEPARATOR;
    String secondPath = StringUtils.stripEnd(second.toUri().getPath(), StoragePath.SEPARATOR) + StoragePath.SEPARATOR;
    return firstPath.startsWith(secondPath) || secondPath.startsWith(firstPath);
  }

  private static String normalizedScheme(StoragePath path) {
    String scheme = path.toUri().getScheme();
    return "s3a".equalsIgnoreCase(scheme) || "s3n".equalsIgnoreCase(scheme) ? "s3" : scheme;
  }

  /**
   * Requires one or more string partition columns whose values are the partition path values as is. Registered files may
   * lack the partition columns, so once a partition is registered, reads take the values of all partitions from the path.
   */
  private static void validatePartitioning(HoodieWriteConfig writeConfig, HoodieTableMetaClient metaClient) {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    String keyGenerator = tableConfig.getKeyGeneratorClassName();
    if ((keyGenerator != null && !SUPPORTED_KEY_GENERATORS.contains(KeyGeneratorType.fromClassName(keyGenerator)))
        || tableConfig.getSlashSeparatedDatePartitioning()) {
      throw new HoodieNotSupportedException("Zero copy bootstrap supports only partition values that are the column values as is, with a "
          + "simple or complex key generator, not " + keyGenerator + (tableConfig.getSlashSeparatedDatePartitioning() ? " with slash separated dates" : ""));
    }
    Option<HoodieSchema> schema = schemaAfterRegistration(writeConfig, metaClient);
    for (String partitionField : tableConfig.getPartitionFields().orElse(new String[0])) {
      if (tableConfig.getOrderingFields().contains(partitionField)) {
        throw new HoodieNotSupportedException("Zero copy bootstrap does not support partition column " + partitionField
            + ", which is also an ordering field");
      }
      if (schema.isPresent()) {
        Option<HoodieSchemaField> field = schema.get().getField(partitionField);
        if (!field.isPresent()) {
          throw new HoodieException("The schema has no partition column " + partitionField + "; files of a Hive table do not hold it, so add it "
              + "to the schema of the write config");
        }
        HoodieSchemaType type = field.get().schema().getNonNullType().getType();
        if (type != HoodieSchemaType.STRING) {
          throw new HoodieNotSupportedException("Zero copy bootstrap supports only string partition columns, but " + partitionField + " is " + type);
        }
      }
    }
  }

  /**
   * The registering commit makes the schema of the write config the table's. Empty for a bootstrap that infers it.
   */
  private static Option<HoodieSchema> schemaAfterRegistration(HoodieWriteConfig writeConfig, HoodieTableMetaClient metaClient) {
    if (!StringUtils.isNullOrEmpty(writeConfig.getSchema())) {
      HoodieSchema schema = HoodieSchema.parse(writeConfig.getSchema());
      if (!HoodieSchema.NULL_SCHEMA.equals(schema)) {
        return Option.of(schema);
      }
    }
    return new TableSchemaResolver(metaClient).getTableSchemaIfPresent(false);
  }

  /**
   * Schema-on-read takes the schema a file was written with from the commit time in its name, which registered files do
   * not have. The latest commit has no evolution schema if it was written without schema-on-read, so the schema history
   * is checked too.
   */
  private static void validateNoSchemaOnReadEvolution(HoodieTableMetaClient metaClient) {
    TableSchemaResolver schemaResolver = new TableSchemaResolver(metaClient);
    if (schemaResolver.getTableInternalSchemaFromCommitMetadata().isPresent()
        || schemaResolver.getTableHistorySchemaStrFromCommitMetadata().isPresent()) {
      throw new HoodieNotSupportedException("Zero copy bootstrap does not support tables evolved with schema-on-read ("
          + HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key() + ")");
    }
  }

  /**
   * Rejects a config with which the (un)registering commit itself would save an evolution schema.
   */
  private static void validateNoImplicitSchemaEvolution(HoodieWriteConfig writeConfig) {
    if (savesSchemaOnReadEvolution(writeConfig)) {
      throw new HoodieNotSupportedException("Zero copy bootstrap does not support schema-on-read evolution: disable "
          + HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key() + " or " + HoodieCommonConfig.RECONCILE_SCHEMA.key());
    }
  }

  /**
   * Whether commits with this config save an evolution schema on a table that has none yet.
   */
  private static boolean savesSchemaOnReadEvolution(HoodieWriteConfig writeConfig) {
    return writeConfig.getSchemaEvolutionEnable() && Boolean.parseBoolean(writeConfig.getString(HoodieCommonConfig.RECONCILE_SCHEMA));
  }

  /**
   * Rejects saving a schema-on-read evolution schema on a table that has registered partitions, which could then not be
   * read. Call before the commit starts, so that a rejected change leaves no instant on the timeline.
   */
  public static void validateSchemaOnReadChange(HoodieTableMetaClient metaClient) {
    if (metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
      throw new HoodieNotSupportedException("The table has partitions registered by zero copy bootstrap, which does not support "
          + "schema-on-read evolution (" + HoodieCommonConfig.SCHEMA_EVOLUTION_ENABLE.key() + ")");
    }
  }

  /**
   * Rejects a write with the bucket index, or whose commit would save an evolution schema implicitly, on a table that has
   * registered partitions. Call before the instant is created; {@link #validateWrite} checks the schema again at commit.
   */
  public static void validateBeforeCommitStarts(HoodieTableMetaClient metaClient, HoodieWriteConfig writeConfig) {
    if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
      return;
    }
    validateIndexType(writeConfig);
    if (savesSchemaOnReadEvolution(writeConfig)) {
      validateSchemaOnReadChange(metaClient);
    }
  }

  /**
   * The registered partitions of the table, to check each record of a delete with {@link #isRecordToDelete}.
   */
  public static Set<String> getRegisteredPartitions(HoodieTableMetaClient metaClient) {
    return new HashSet<>(ZeroCopyBootstrapRegistry.load(metaClient).getPartitionPaths());
  }

  /**
   * Whether the index found the record to delete. Indexes never look into registered partitions, so a record of one is
   * rejected instead of being silently left out as not found.
   */
  public static boolean isRecordToDelete(Set<String> registeredPartitions, HoodieRecord<?> taggedRecord) {
    if (taggedRecord.isCurrentLocationKnown()) {
      return true;
    }
    if (registeredPartitions.contains(taggedRecord.getPartitionPath())) {
      throw new HoodieException("Partition " + taggedRecord.getPartitionPath() + " is registered by zero copy bootstrap and is read-only; "
          + WriteOperationType.DELETE + " is not supported on it");
    }
    return false;
  }

  /**
   * Requires one path level per partition field, as {@code <field>=<value>} exactly when the table is hive-style, and
   * values escaped as the table writes them: a filter composes the path from the value, and would not find another one.
   */
  static void validatePartitionLayout(HoodieTableConfig tableConfig, List<String> partitions) {
    String[] fields = tableConfig.getPartitionFields().orElse(new String[0]);
    boolean hiveStyle = Boolean.parseBoolean(tableConfig.getHiveStylePartitioningEnable());
    boolean urlEncoded = Boolean.parseBoolean(tableConfig.getUrlEncodePartitioning());
    for (String partition : partitions) {
      String[] levels = partition.split(StoragePath.SEPARATOR, -1);
      boolean matches = levels.length == fields.length;
      for (int i = 0; matches && i < levels.length; i++) {
        matches = levels[i].startsWith(fields[i] + "=") == hiveStyle && !levels[i].isEmpty();
      }
      if (!matches) {
        throw new HoodieException("Partition " + partition + " does not match the table's partitioning: fields "
            + Arrays.toString(fields) + ", hive-style " + hiveStyle);
      }
      for (int i = 0; i < levels.length; i++) {
        String value = hiveStyle ? levels[i].substring(fields[i].length() + 1) : levels[i];
        String decoded = PartitionPathEncodeUtils.unescapePathName(value);
        if (!value.equals(urlEncoded ? PartitionPathEncodeUtils.escapePathName(decoded) : decoded)) {
          throw new HoodieException("Partition " + partition + " cannot be registered: filters on its value " + decoded
              + " would not find it, as the table has " + HoodieTableConfig.URL_ENCODE_PARTITIONING.key() + "=" + urlEncoded);
        }
      }
    }
  }

  /**
   * Re-registering while the unregistration is active would reuse the file ids it replaced, hiding the files.
   */
  private static void validateNotUnregisteredInActiveTimeline(HoodieTableMetaClient metaClient, List<String> partitions) {
    Map<String, String> unregistered = ZeroCopyBootstrapRegistry.unregisteredInActiveTimeline(metaClient, Option.empty());
    for (String partition : partitions) {
      if (unregistered.containsKey(partition)) {
        throw new HoodieException("Partition " + partition + " was unregistered at " + unregistered.get(partition)
            + "; it cannot be registered again while that instant is in the active timeline");
      }
    }
  }

  /**
   * Fails when a commit completed after the partitions were checked wrote to one of them: it would be hidden once the
   * partition is read from the source.
   */
  @VisibleForTesting
  public static void validateNotWrittenSince(HoodieTableMetaClient metaClient, HoodieTimeline checkedCommits, List<String> partitions) {
    Set<String> registering = new HashSet<>(partitions);
    HoodieTimeline completed = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    completed.getInstantsAsStream().filter(instant -> !checkedCommits.containsInstant(instant.requestedTime())).forEach(instant -> {
      HoodieCommitMetadata metadata;
      try {
        metadata = TimelineUtils.getCommitMetadata(instant, completed);
      } catch (IOException e) {
        throw new HoodieIOException("Failed to read " + instant, e);
      }
      List<String> written = metadata.getPartitionToWriteStats().keySet().stream().filter(registering::contains).collect(Collectors.toList());
      if (!written.isEmpty()) {
        throw new HoodieException("Partitions " + written + " were written by instant " + instant.requestedTime()
            + " while being registered; they already exist under the table");
      }
    });
  }

  private static void validateNotRegistered(ZeroCopyBootstrapRegistry registry, List<String> partitions) {
    List<String> registered = partitions.stream().filter(registry::contains).collect(Collectors.toList());
    if (!registered.isEmpty()) {
      throw new HoodieException("Partitions " + registered + " are already registered by zero copy bootstrap");
    }
  }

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
   * Sets the table properties under the lock, against the latest table config: another first registration may have set
   * a different source base path since this one checked the table.
   */
  private static HoodieTableMetaClient enableZeroCopyBootstrap(TransactionManager transactionManager, HoodieTableMetaClient checkedMetaClient,
                                                               String sourceBasePath) {
    transactionManager.beginStateChange(Option.empty(), Option.empty());
    try {
      HoodieTableMetaClient metaClient = HoodieTableMetaClient.reload(checkedMetaClient);
      resolveSourceBasePath(metaClient, Option.of(sourceBasePath));
      Properties props = new Properties();
      if (!metaClient.getTableConfig().getBootstrapBasePath().isPresent()) {
        props.setProperty(HoodieTableConfig.BOOTSTRAP_BASE_PATH.key(), sourceBasePath);
      }
      if (!metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled()) {
        // left over if removing them was interrupted
        ZeroCopyBootstrapRegistry.deleteSnapshots(metaClient);
        props.setProperty(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key(), "true");
      }
      if (props.isEmpty()) {
        return metaClient;
      }
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), props);
      return HoodieTableMetaClient.reload(metaClient);
    } finally {
      transactionManager.endStateChange(Option.empty());
    }
  }

  /**
   * Drops duplicates and trailing slashes: the registry is looked up by the partition path without one.
   */
  private static List<String> distinct(List<String> relativePartitionPaths) {
    return new ArrayList<>(relativePartitionPaths.stream()
        .map(partition -> StringUtils.stripEnd(partition, StoragePath.SEPARATOR))
        .collect(Collectors.toCollection(LinkedHashSet::new)));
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
