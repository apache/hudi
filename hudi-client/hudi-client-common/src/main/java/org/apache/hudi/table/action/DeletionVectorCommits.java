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

package org.apache.hudi.table.action;

import org.apache.hudi.common.DeletionVectorWriteResult;
import org.apache.hudi.common.HoodieTableFormat;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The driver side of writes that store their deletes as deletion vectors, see
 * {@link HoodieTableConfig#DELETION_VECTORS_ENABLE}: which writes are supported, what a commit with deletion vectors
 * must satisfy, and the removal of the files of failed attempts and of instants that are rolled back. The methods do
 * nothing on other tables.
 */
@Slf4j
public final class DeletionVectorCommits {

  // The operations that can write to existing file groups with any index, other than table services
  private static final Set<WriteOperationType> CHECKED_OPERATIONS = EnumSet.of(WriteOperationType.UPSERT, WriteOperationType.UPSERT_PREPPED,
      WriteOperationType.INSERT, WriteOperationType.INSERT_PREPPED, WriteOperationType.DELETE, WriteOperationType.DELETE_PREPPED);

  private DeletionVectorCommits() {
  }

  /**
   * Refuses a write that would delete or rewrite rows without deletion vectors, or whose deletes would not reach an
   * index, before it writes data or builds an index. A bulk insert writes only new file groups, except with a bucket
   * index, where it can append to the log files of existing buckets.
   */
  public static void checkWriteSupported(HoodieWriteConfig config, HoodieTableMetaClient metaClient, WriteOperationType operationType) {
    if (!isEnabled(metaClient)) {
      return;
    }
    if ((operationType == WriteOperationType.BULK_INSERT || operationType == WriteOperationType.BULK_INSERT_PREPPED)
        && config.getIndexType() == HoodieIndex.IndexType.BUCKET) {
      throw new HoodieNotSupportedException("Operation " + operationType + " with a bucket index is not supported on a table with "
          + HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " enabled");
    }
    if (!CHECKED_OPERATIONS.contains(operationType)) {
      return;
    }
    if (!config.shouldWriteUpdatesAsDeletesAndInserts()) {
      throw new HoodieNotSupportedException("Operation " + operationType + " on a table with "
          + HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " enabled requires "
          + HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key() + " to be enabled");
    }
    boolean insertsOnly = operationType == WriteOperationType.INSERT || operationType == WriteOperationType.INSERT_PREPPED;
    if (!insertsOnly && hasRecordLevelIndex(config, metaClient.getTableConfig())) {
      throw new HoodieNotSupportedException("Operation " + operationType + " on a table with "
          + HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " enabled does not support a record level or secondary index");
    }
  }

  private static boolean hasRecordLevelIndex(HoodieWriteConfig config, HoodieTableConfig tableConfig) {
    return config.isRecordLevelIndexEnabled() || config.isGlobalRecordLevelIndexEnabled()
        || Stream.of(tableConfig.getMetadataPartitions(), tableConfig.getMetadataPartitionsInflight()).flatMap(Collection::stream)
        .anyMatch(partition -> partition.equals(MetadataPartitionType.RECORD_INDEX.getPartitionPath())
            || partition.startsWith(MetadataPartitionType.SECONDARY_INDEX.getPartitionPath()));
  }

  /**
   * Prepares a delta commit before it is written to the metadata table and completed, under the transaction lock: sets
   * the state its deletion vectors were resolved for and validates it with the table format, see
   * {@link HoodieTableFormat#validateCommit}.
   *
   * @throws HoodieException if a data file has two deletion vectors, of which the table format could keep only one, or
   *                         if the deletes of a file group come with neither a file nor a deletion vector
   */
  public static void prepareCommit(HoodieTableMetaClient metaClient, HoodieCommitMetadata metadata, String instantTime) {
    if (!isEnabled(metaClient)) {
      return;
    }
    Set<String> dataFiles = new HashSet<>();
    Set<String> stateIds = new HashSet<>();
    for (HoodieWriteStat stat : metadata.getWriteStats()) {
      List<DeletionVectorWriteResult> deletionVectors = stat instanceof HoodieDeltaWriteStat
          ? ((HoodieDeltaWriteStat) stat).getDeletionVectors() : Collections.emptyList();
      if (deletionVectors.isEmpty()) {
        if (stat.getNumDeletes() > 0 && StringUtils.isNullOrEmpty(stat.getPath())) {
          throw new HoodieException("The write stat of file group " + stat.getFileId() + " of instant " + instantTime
              + " lost the deletion vectors of its " + stat.getNumDeletes() + " deletes");
        }
        continue;
      }
      stateIds.add(((HoodieDeltaWriteStat) stat).getDeletionVectorStateId());
      for (DeletionVectorWriteResult deletionVector : deletionVectors) {
        if (!dataFiles.add(deletionVector.dataFilePath())) {
          throw new HoodieException("Instant " + instantTime + " has two deletion vectors for data file " + deletionVector.dataFilePath());
        }
      }
    }
    if (dataFiles.isEmpty()) {
      return;
    }
    if (stateIds.size() != 1) {
      throw new HoodieException("The deletion vectors of instant " + instantTime + " were resolved for different states: " + stateIds);
    }
    metadata.setDeletionVectorStateId(stateIds.iterator().next());
    metaClient.getTableFormat().validateCommit(metadata, instantTime, metaClient);
  }

  /**
   * Deletes the deletion vector files of an instant that none of its write stats lists, which failed or duplicate task
   * attempts left. Called before the instant completes. A file an attempt writes later stays, and nothing refers to it.
   */
  public static void deleteUnlistedFiles(HoodieTableMetaClient metaClient, String instantTime, List<HoodieWriteStat> stats) {
    if (!isEnabled(metaClient)) {
      return;
    }
    HoodieStorage storage = metaClient.getStorage();
    StoragePath folder = getFolder(metaClient, instantTime);
    Set<String> listed = stats.stream()
        .filter(HoodieDeltaWriteStat.class::isInstance)
        .map(stat -> ((HoodieDeltaWriteStat) stat).getDeletionVectorFile())
        .filter(Objects::nonNull)
        .map(file -> new StoragePath(file).getName())
        .collect(Collectors.toSet());
    try {
      if (!storage.exists(folder)) {
        return;
      }
      for (StoragePathInfo file : storage.listDirectEntries(folder)) {
        if (!isListed(file.getPath().getName(), listed)) {
          log.info("Deleting deletion vector file {}, which no write stat of instant {} lists", file.getPath(), instantTime);
          storage.deleteFile(file.getPath());
        }
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to delete the unlisted deletion vector files in " + folder, e);
    }
  }

  /**
   * Whether a file has a listed name, to which the table format can add an extension. A file id can have dots too.
   */
  private static boolean isListed(String fileName, Set<String> listed) {
    for (int dot = fileName.indexOf('.'); dot >= 0; dot = fileName.indexOf('.', dot + 1)) {
      if (listed.contains(fileName.substring(0, dot))) {
        return true;
      }
    }
    return listed.contains(fileName);
  }

  /**
   * Deletes the deletion vector files of an instant that did not complete, when it is rolled back.
   */
  public static void deleteFiles(HoodieTableMetaClient metaClient, String instantTime) {
    if (!isEnabled(metaClient)) {
      return;
    }
    StoragePath folder = getFolder(metaClient, instantTime);
    try {
      if (metaClient.getStorage().exists(folder)) {
        metaClient.getStorage().deleteDirectory(folder);
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to delete the deletion vector files in " + folder, e);
    }
  }

  /**
   * Returns the folder of the deletion vector files an instant writes.
   */
  public static StoragePath getFolder(HoodieTableMetaClient metaClient, String instantTime) {
    return new StoragePath(new StoragePath(metaClient.getBasePath(), HoodieTableMetaClient.DELETION_VECTORS_FOLDER_NAME), instantTime);
  }

  private static boolean isEnabled(HoodieTableMetaClient metaClient) {
    return metaClient.getTableConfig().isDeletionVectorsEnabled() && !metaClient.isMetadataTable();
  }
}
