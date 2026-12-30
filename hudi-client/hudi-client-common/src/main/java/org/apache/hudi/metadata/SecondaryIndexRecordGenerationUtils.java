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

package org.apache.hudi.metadata;

import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorWriteResult;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.engine.ReaderContextFactory;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.TableFileSystemView;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.metadata.model.FileSliceAndPartition;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.hudi.common.model.HoodieRecord.RECORD_KEY_METADATA_FIELD;
import static org.apache.hudi.metadata.HoodieMetadataPayload.createSecondaryIndexRecord;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.tryResolveSchemaForTable;

/**
 * Utility methods for generating secondary index records during initialization and updates.
 */
@Slf4j
public class SecondaryIndexRecordGenerationUtils {

  /**
   * Converts the write stats to secondary index records.
   *
   * @param allWriteStats   list of write stats
   * @param instantTime     instant time
   * @param indexDefinition secondary index definition
   * @param metadataConfig  metadata config
   * @param dataMetaClient  data table meta client
   * @param engineContext   engine context
   * @param writeConfig     hoodie write config.
   * @param commitMetadata  metadata of the commit the write stats belong to. Provides the schema when the table has no
   *                        completed commit yet, and the replaced file groups for a replace commit.
   * @return {@link HoodieData} of {@link HoodieRecord} to be updated in the metadata table for the given secondary index partition
   */
  @VisibleForTesting
  public static <T> HoodieData<HoodieRecord> convertWriteStatsToSecondaryIndexRecords(List<HoodieWriteStat> allWriteStats,
                                                                                      String instantTime,
                                                                                      HoodieIndexDefinition indexDefinition,
                                                                                      HoodieMetadataConfig metadataConfig,
                                                                                      HoodieTableMetaClient dataMetaClient,
                                                                                      HoodieEngineContext engineContext,
                                                                                      HoodieWriteConfig writeConfig,
                                                                                      HoodieCommitMetadata commitMetadata) {
    // Secondary index cannot support logs having inserts with current offering. So, lets validate that.
    if (allWriteStats.stream().filter(writeStat -> !StringUtils.isNullOrEmpty(writeStat.getPath())).anyMatch(writeStat -> {
      String fileName = FSUtils.getFileName(writeStat.getPath(), writeStat.getPartitionPath());
      return FSUtils.isLogFile(fileName) && writeStat.getNumInserts() > 0;
    })) {
      throw new HoodieIOException("Secondary index cannot support logs having inserts with current offering. Please disable secondary index.");
    }
    return convertWriteStatsIncludingLogInsertsToSecondaryIndexRecords(allWriteStats, instantTime, indexDefinition, metadataConfig, dataMetaClient,
        engineContext, writeConfig, commitMetadata);
  }

  /**
   * Converts the write stats to secondary index records like {@link #convertWriteStatsToSecondaryIndexRecords}, and
   * also accepts log files with inserts, e.g. the log file that a bucket index writes for a new bucket of a
   * merge-on-read table. The records of each file group are read from its file slice before the write and the one
   * with the files of the write, which also covers a file group that only has log files, the same way as the
   * streaming metadata update reads a write whose handle did not track the stats of the index. The streaming
   * metadata update uses it for an index that was created while the data write of the commit ran.
   *
   * @param allWriteStats   list of write stats
   * @param instantTime     instant time
   * @param indexDefinition secondary index definition
   * @param metadataConfig  metadata config
   * @param dataMetaClient  data table meta client
   * @param engineContext   engine context
   * @param writeConfig     hoodie write config.
   * @param commitMetadata  metadata of the commit the write stats belong to
   * @return {@link HoodieData} of {@link HoodieRecord} to be updated in the metadata table for the given secondary index partition
   */
  public static <T> HoodieData<HoodieRecord> convertWriteStatsIncludingLogInsertsToSecondaryIndexRecords(List<HoodieWriteStat> allWriteStats,
                                                                                                        String instantTime,
                                                                                                        HoodieIndexDefinition indexDefinition,
                                                                                                        HoodieMetadataConfig metadataConfig,
                                                                                                        HoodieTableMetaClient dataMetaClient,
                                                                                                        HoodieEngineContext engineContext,
                                                                                                        HoodieWriteConfig writeConfig,
                                                                                                        HoodieCommitMetadata commitMetadata) {
    HoodieSchema tableSchema = resolveTableSchema(dataMetaClient, () -> commitMetadata.getMetadata(HoodieCommitMetadata.SCHEMA_KEY));
    // a file group is identified by its partition and file id, the file id alone is only unique within a partition for files
    // written outside Hudi, e.g. Spark names a file part-00048-<job uuid> in every partition its task writes
    Map<HoodieFileGroupId, List<HoodieWriteStat>> writeStatsByFileGroupId = allWriteStats.stream()
        .collect(Collectors.groupingBy(writeStat -> new HoodieFileGroupId(writeStat.getPartitionPath(), writeStat.getFileId())));
    int parallelism = Math.max(Math.min(writeStatsByFileGroupId.size(), metadataConfig.getSecondaryIndexParallelism()), 1);

    ReaderContextFactory<T> readerContextFactory = engineContext.getReaderContextFactory(dataMetaClient);
    HoodieData<HoodieRecord> secondaryIndexRecords = engineContext.parallelize(new ArrayList<>(writeStatsByFileGroupId.entrySet()), parallelism).flatMap(
        writeStatsByFileGroupIdEntry -> convertFileGroupWriteStatsToSecondaryIndexRecords(writeStatsByFileGroupIdEntry.getKey(), writeStatsByFileGroupIdEntry.getValue(),
            instantTime, indexDefinition, dataMetaClient, readerContextFactory, tableSchema, writeConfig, getSliceView(writeConfig, dataMetaClient)).iterator());

    if (commitMetadata instanceof HoodieReplaceCommitMetadata && WriteOperationType.isUnknown(commitMetadata.getOperationType())
        && !dataMetaClient.getTableConfig().hasRecordKey()) {
      // a replace commit without a known operation type registers files written outside Hudi and drops the replaced
      // file groups without rewriting their records under the same key
      secondaryIndexRecords = secondaryIndexRecords.union(convertReplacedFileGroupsToSecondaryIndexRecords(
          (HoodieReplaceCommitMetadata) commitMetadata, writeStatsByFileGroupId.keySet(), instantTime, indexDefinition, metadataConfig,
          dataMetaClient, engineContext, writeConfig, tableSchema));
    }

    // Deduplicate secondary index records by grouping by the secondary index key
    // (secondaryKey$recordKey). This handles the case where a record moves from one file group to
    // another (partition path update), which generates both a delete (from old fileId) and an
    // insert (to new fileId). Similar to how Record Level Index handles partition path update,
    // we prefer non-deleted records.
    return HoodieTableMetadataUtil.reduceByKeys(secondaryIndexRecords, parallelism, false);
  }

  /**
   * Converts the write stats of file groups to the records of secondary indexes, for writes whose handles did not track
   * the stats of an index, for example a write that started before the index was created: the streaming metadata update
   * reads the files the write wrote. The write stats of a file group are read together, from the file slice before the
   * commit and the one with all the files the commit wrote to the file group, so that a key that an append handle
   * wrote to two of the log files it rolled over to gets the entry of its last write only. All the file groups are
   * looked up in one file system view.
   *
   * @param writeStatsByIndexAndFileGroup write stats by secondary index partition and file group
   * @param instantTime                   instant time of the write
   * @param dataMetaClient                data table meta client
   * @param writeConfig                   write config of the write
   * @param readerContextFactory          reader context factory of the engine of the write, which the update without
   *                                      streaming metadata writes also reads the files with
   * @param tableSchema                   schema to read the files with, from {@link #resolveTableSchemaWithMetaFields}
   * @return the secondary index records of the changes the write made to the file groups
   */
  public static <T> List<HoodieRecord> convertWriteStatsByFileGroupToSecondaryIndexRecords(Map<Pair<String, HoodieFileGroupId>, List<HoodieWriteStat>> writeStatsByIndexAndFileGroup,
                                                                                         String instantTime,
                                                                                         HoodieTableMetaClient dataMetaClient,
                                                                                         HoodieWriteConfig writeConfig,
                                                                                         ReaderContextFactory<T> readerContextFactory,
                                                                                         HoodieSchema tableSchema) {
    if (writeStatsByIndexAndFileGroup.isEmpty()) {
      return Collections.emptyList();
    }
    FileSystemViewManager viewManager = createViewManager(writeConfig, dataMetaClient);
    try {
      TableFileSystemView.SliceView sliceView = viewManager.getFileSystemView(dataMetaClient);
      Map<String, HoodieIndexDefinition> indexDefinitions = new HashMap<>();
      List<HoodieRecord> records = new ArrayList<>();
      for (Map.Entry<Pair<String, HoodieFileGroupId>, List<HoodieWriteStat>> entry : writeStatsByIndexAndFileGroup.entrySet()) {
        HoodieIndexDefinition indexDefinition = indexDefinitions.computeIfAbsent(entry.getKey().getLeft(),
            indexPartition -> HoodieTableMetadataUtil.getHoodieIndexDefinition(indexPartition, dataMetaClient));
        HoodieFileGroupId fileGroupId = entry.getKey().getRight();
        try {
          records.addAll(convertFileGroupWriteStatsToSecondaryIndexRecords(fileGroupId, entry.getValue(), instantTime, indexDefinition, dataMetaClient,
              readerContextFactory, tableSchema, writeConfig, sliceView));
        } catch (IOException e) {
          throw new HoodieIOException("Failed to generate the secondary index records of " + entry.getKey().getLeft() + " for file group " + fileGroupId, e);
        }
      }
      return records;
    } finally {
      viewManager.close();
    }
  }

  /**
   * Converts the write stats of one file group to secondary index records: the entries of the records the write added,
   * changed the secondary key of, or deleted, found by reading the file slice before the write and the one it wrote.
   */
  private static <T> List<HoodieRecord> convertFileGroupWriteStatsToSecondaryIndexRecords(HoodieFileGroupId fileGroupId,
                                                                                          List<HoodieWriteStat> writeStats,
                                                                                          String instantTime,
                                                                                          HoodieIndexDefinition indexDefinition,
                                                                                          HoodieTableMetaClient dataMetaClient,
                                                                                          ReaderContextFactory<T> readerContextFactory,
                                                                                          HoodieSchema tableSchema,
                                                                                          HoodieWriteConfig writeConfig,
                                                                                          TableFileSystemView.SliceView sliceView) throws IOException {
    TypedProperties props = writeConfig.getProps();
    String fileId = fileGroupId.getFileId();
    String partition = fileGroupId.getPartitionPath();
    StoragePath basePath = dataMetaClient.getBasePath();

    if (writeStats.stream().anyMatch(writeStat -> StringUtils.isNullOrEmpty(writeStat.getPath()))) {
      // the write deleted rows with a deletion vector, which are found like those that new log files delete
      ValidationUtils.checkArgument(writeStats.size() == 1, "Only one deletion vector and no file expected per file group per commit. "
          + "Partition " + partition + ", fileId " + fileId);
      if (writeStats.get(0).getNumDeletes() == 0) {
        return Collections.emptyList();
      }
      Pair<FileSlice, FileSlice> previousAndCurrent = getFileSlicesOfDeletionVector(dataMetaClient.getStorage(), fileGroupId, writeStats.get(0));
      return compareSecondaryKeys(
          getRecordKeyToSecondaryKey(dataMetaClient, readerContextFactory.getContext(), previousAndCurrent.getLeft(), tableSchema, indexDefinition, instantTime, props, false),
          getRecordKeyToSecondaryKey(dataMetaClient, readerContextFactory.getContext(), previousAndCurrent.getRight(), tableSchema, indexDefinition, instantTime, props, false),
          indexDefinition);
    }

    // validate that for a given fileId, either we have 1 parquet file or N log files.
    AtomicInteger totalParquetFiles = new AtomicInteger();
    AtomicInteger totalLogFiles = new AtomicInteger();
    writeStats.forEach(writeStat -> {
      if (FSUtils.isLogFile(new StoragePath(basePath, writeStat.getPath()))) {
        totalLogFiles.getAndIncrement();
      } else {
        totalParquetFiles.getAndIncrement();
      }
    });

    ValidationUtils.checkArgument(!(totalParquetFiles.get() > 0 && totalLogFiles.get() > 0), "Only either of base file or log files are expected for a given file group. "
        + "Partition " + partition + ", fileId " + fileId);
    if (totalParquetFiles.get() > 0) {
      // we should expect only 1 parquet file
      ValidationUtils.checkArgument(writeStats.size() == 1, "Only one new parquet file expected per file group per commit");
    }
    Option<FileSlice> fileSliceOption = sliceView.getLatestMergedFileSliceBeforeOrOn(partition, instantTime, fileId);
    Map<String, String> recordKeyToSecondaryKeyForPreviousFileSlice;
    Map<String, String> recordKeyToSecondaryKeyForCurrentFileSlice;
    if (fileSliceOption.isPresent()) { // if previous file slice is present.
      recordKeyToSecondaryKeyForPreviousFileSlice =
          getRecordKeyToSecondaryKey(dataMetaClient, readerContextFactory.getContext(), fileSliceOption.get(), tableSchema, indexDefinition, instantTime, props, false);
    } else {
      recordKeyToSecondaryKeyForPreviousFileSlice = Collections.emptyMap(); // previous slice is empty.
    }
    // branch out based on whether new parquet file is added or log files are added.
    FileSlice currentFileSliceForFileId;
    if (totalParquetFiles.get() > 0) { // new base file/file slice is created in current commit.
      currentFileSliceForFileId = new FileSlice(partition, instantTime, fileId);
      HoodieWriteStat stat = writeStats.get(0);
      StoragePathInfo baseFilePathInfo = new StoragePathInfo(new StoragePath(basePath, stat.getPath()), stat.getFileSizeInBytes(), false, (short) 0, 0, 0);
      currentFileSliceForFileId.setBaseFile(new HoodieBaseFile(baseFilePathInfo));
      // no commit after the one that writes the file can have deleted rows of it yet
      currentFileSliceForFileId = currentFileSliceForFileId.withDeletionVector(null);
    } else { // log files are added in current commit
      // add new log files to existing latest file slice and compute the secondary index to primary key mapping.
      currentFileSliceForFileId = fileSliceOption.map(FileSlice::new).orElseGet(() -> new FileSlice(partition, instantTime, fileId));
      for (HoodieWriteStat writeStat : writeStats) {
        StoragePathInfo logFile = new StoragePathInfo(new StoragePath(basePath, writeStat.getPath()), writeStat.getFileSizeInBytes(), false, (short) 0, 0, 0);
        currentFileSliceForFileId.addLogFile(new HoodieLogFile(logFile));
      }
    }
    recordKeyToSecondaryKeyForCurrentFileSlice =
        getRecordKeyToSecondaryKey(dataMetaClient, readerContextFactory.getContext(), currentFileSliceForFileId, tableSchema, indexDefinition, instantTime, props, true);
    return compareSecondaryKeys(recordKeyToSecondaryKeyForPreviousFileSlice, recordKeyToSecondaryKeyForCurrentFileSlice, indexDefinition);
  }

  /**
   * Returns the file slice a deletion vector is for, with the deletion vector before a write and with the one the write
   * replaced it with. The write stat has all of it: the table format does not resolve the new deletion vector before the
   * commit, and the latest file slice of the file group can have files that have nothing to do with it, as a change log.
   *
   * @throws HoodieNotSupportedException if the write stat has no deletion vector, as in commit metadata read from the timeline
   */
  public static Pair<FileSlice, FileSlice> getFileSlicesOfDeletionVector(HoodieStorage storage, HoodieFileGroupId fileGroupId, HoodieWriteStat writeStat) throws IOException {
    if (!(writeStat instanceof HoodieDeltaWriteStat) || ((HoodieDeltaWriteStat) writeStat).getDeletionVectors().isEmpty()) {
      throw new HoodieNotSupportedException("Cannot update a secondary index with the " + writeStat.getNumDeletes() + " deletes of file group "
          + fileGroupId + ", as the write stat has neither a file nor a deletion vector. "
          + "Create the index again while no other write runs, after dropping it if it exists.");
    }
    HoodieDeltaWriteStat deltaWriteStat = (HoodieDeltaWriteStat) writeStat;
    DeletionVectorWriteResult deletionVector = deltaWriteStat.getDeletionVectors().get(0);
    // the name of a file written outside Hudi has neither the file ID nor the commit time, which is the previous commit
    // of a stat with a deletion vector
    HoodieBaseFile baseFile = new HoodieBaseFile(storage.getPathInfo(new StoragePath(deletionVector.dataFilePath())),
        fileGroupId.getFileId(), writeStat.getPrevCommit(), null);
    FileSlice fileSlice = new FileSlice(fileGroupId, baseFile.getCommitTime(), baseFile, Collections.emptyList());
    return Pair.of(fileSlice.withDeletionVector(deltaWriteStat.getPreviousDeletionVector()), fileSlice.withDeletionVector(deletionVector.ref()));
  }

  private static List<HoodieRecord> compareSecondaryKeys(Map<String, String> recordKeyToSecondaryKeyForPreviousFileSlice,
                                                         Map<String, String> recordKeyToSecondaryKeyForCurrentFileSlice,
                                                         HoodieIndexDefinition indexDefinition) {
    // Need to find what secondary index record should be deleted, and what should be inserted.
    // For each entry in recordKeyToSecondaryKeyForCurrentFileSlice, if it is not present in recordKeyToSecondaryKeyForPreviousFileSlice, then it should be inserted.
    // For each entry in recordKeyToSecondaryKeyForCurrentFileSlice, if it is present in recordKeyToSecondaryKeyForPreviousFileSlice, then it should be updated.
    // For each entry in recordKeyToSecondaryKeyForPreviousFileSlice, if it is not present in recordKeyToSecondaryKeyForCurrentFileSlice, then it should be deleted.
    List<HoodieRecord> records = new ArrayList<>();
    recordKeyToSecondaryKeyForCurrentFileSlice.forEach((recordKey, secondaryKey) -> {
      if (!recordKeyToSecondaryKeyForPreviousFileSlice.containsKey(recordKey)) {
        records.add(createSecondaryIndexRecord(recordKey, secondaryKey, indexDefinition.getIndexName(), false));
      } else {
        // delete previous entry and insert new value if secondaryKey is different
        String previousSecondaryKey = recordKeyToSecondaryKeyForPreviousFileSlice.get(recordKey);
        if (!Objects.equals(previousSecondaryKey, secondaryKey)) {
          records.add(createSecondaryIndexRecord(recordKey, previousSecondaryKey, indexDefinition.getIndexName(), true));
          records.add(createSecondaryIndexRecord(recordKey, secondaryKey, indexDefinition.getIndexName(), false));
        }
      }
    });
    recordKeyToSecondaryKeyForPreviousFileSlice.forEach((recordKey, secondaryKey) -> {
      if (!recordKeyToSecondaryKeyForCurrentFileSlice.containsKey(recordKey)) {
        records.add(createSecondaryIndexRecord(recordKey, secondaryKey, indexDefinition.getIndexName(), true));
      }
    });
    return records;
  }

  /**
   * Resolves the schema to read the files of the table with for {@link #convertWriteStatsByFileGroupToSecondaryIndexRecords}: the
   * schema of the table from its completed commits, or the write schema when the table has no completed commit yet,
   * with the meta fields when the table populates the record key, so that the record key is read from the files. A table
   * that populates only some meta fields keys its records by the record key fields instead. The write schema
   * of a table that drops its partition columns has none, so they are appended as {@link TableSchemaResolver} does for
   * the schema of the completed commits: the files do not store them, and they are read as null.
   */
  public static HoodieSchema resolveTableSchemaWithMetaFields(HoodieTableMetaClient dataMetaClient, HoodieWriteConfig writeConfig) {
    HoodieSchema tableSchema = resolveTableSchema(dataMetaClient, writeConfig::getWriteSchema);
    if (dataMetaClient.getTableConfig().shouldDropPartitionColumns()) {
      tableSchema = TableSchemaResolver.appendPartitionColumns(tableSchema, dataMetaClient.getTableConfig().getPartitionFields());
    }
    if (dataMetaClient.getTableConfig().isRecordKeyPopulated() && !tableSchema.getField(RECORD_KEY_METADATA_FIELD).isPresent()) {
      return HoodieSchemaUtils.addMetadataFields(tableSchema, writeConfig.allowOperationMetadataField());
    }
    return tableSchema;
  }

  /**
   * Resolves the schema of the table from its completed commits. A table without any completed commit, e.g. one
   * that registers files written outside Hudi for the first time, only has the schema of the current commit, which
   * Hudi stores as an empty string when the commit carries no schema.
   */
  private static HoodieSchema resolveTableSchema(HoodieTableMetaClient dataMetaClient, Supplier<String> commitSchemaSupplier) {
    Option<HoodieSchema> tableSchema;
    try {
      tableSchema = tryResolveSchemaForTable(dataMetaClient);
    } catch (Exception e) {
      throw new HoodieException("Failed to get latest schema for " + dataMetaClient.getBasePath(), e);
    }
    if (tableSchema.isPresent()) {
      return tableSchema.get();
    }
    String commitSchema = commitSchemaSupplier.get();
    if (StringUtils.isNullOrEmpty(commitSchema)) {
      throw new HoodieException("Table " + dataMetaClient.getBasePath() + " has no completed commit to resolve its schema from and the commit "
          + "metadata carries no " + HoodieCommitMetadata.SCHEMA_KEY);
    }
    return HoodieSchema.parse(commitSchema);
  }

  /**
   * Generates delete records for every record of the file groups that the given replace commit replaces without
   * writing to them again, e.g. files written outside Hudi that are superseded by newer files. A file group that
   * the same commit writes again is skipped, because its rewritten records reach the index through the write stats.
   * A keyed table that takes this path can delete and insert the same key in one commit when a record moves
   * between file groups; {@link HoodieTableMetadataUtil#reduceByKeys} then prefers the non-deleted record.
   * A table without record keys never writes a file group it replaces, because the record index rejects such a commit.
   */
  private static <T> HoodieData<HoodieRecord> convertReplacedFileGroupsToSecondaryIndexRecords(HoodieReplaceCommitMetadata replaceCommitMetadata,
                                                                                               Set<HoodieFileGroupId> writtenFileGroupIds,
                                                                                               String instantTime,
                                                                                               HoodieIndexDefinition indexDefinition,
                                                                                               HoodieMetadataConfig metadataConfig,
                                                                                               HoodieTableMetaClient dataMetaClient,
                                                                                               HoodieEngineContext engineContext,
                                                                                               HoodieWriteConfig writeConfig,
                                                                                               HoodieSchema tableSchema) {
    List<Pair<String, String>> replacedFileGroups = replaceCommitMetadata.getPartitionToReplaceFileIds().entrySet().stream()
        .flatMap(partitionAndFileIds -> partitionAndFileIds.getValue().stream()
            .filter(fileId -> !writtenFileGroupIds.contains(new HoodieFileGroupId(partitionAndFileIds.getKey(), fileId)))
            .map(fileId -> Pair.of(partitionAndFileIds.getKey(), fileId)))
        .collect(Collectors.toList());
    if (replacedFileGroups.isEmpty()) {
      return engineContext.emptyHoodieData();
    }
    TypedProperties props = writeConfig.getProps();
    ReaderContextFactory<T> readerContextFactory = engineContext.getReaderContextFactory(dataMetaClient);
    int parallelism = Math.max(Math.min(replacedFileGroups.size(), metadataConfig.getSecondaryIndexParallelism()), 1);
    return engineContext.parallelize(replacedFileGroups, parallelism).flatMap(partitionAndFileId -> {
      Option<FileSlice> replacedFileSlice = getSliceView(writeConfig, dataMetaClient)
          .getLatestMergedFileSliceBeforeOrOn(partitionAndFileId.getKey(), instantTime, partitionAndFileId.getValue());
      if (!replacedFileSlice.isPresent()) {
        log.warn("Replaced file group {} in partition {} has no file slice to read the secondary keys to delete from",
            partitionAndFileId.getValue(), partitionAndFileId.getKey());
        return Collections.<HoodieRecord>emptyIterator();
      }
      ClosableIterator<Pair<String, String>> recordKeyAndSecondaryKeyIterator = createSecondaryIndexRecordGenerator(
          readerContextFactory.getContext(), dataMetaClient, replacedFileSlice.get(), tableSchema, indexDefinition, instantTime, props, false);
      return new CloseableMappingIterator<>(recordKeyAndSecondaryKeyIterator,
          pair -> createSecondaryIndexRecord(pair.getKey(), pair.getValue(), indexDefinition.getIndexName(), true));
    });
  }

  private static TableFileSystemView.SliceView getSliceView(HoodieWriteConfig config, HoodieTableMetaClient dataMetaClient) {
    return createViewManager(config, dataMetaClient).getFileSystemView(dataMetaClient);
  }

  private static FileSystemViewManager createViewManager(HoodieWriteConfig config, HoodieTableMetaClient dataMetaClient) {
    HoodieEngineContext context = new HoodieLocalEngineContext(dataMetaClient.getStorageConf());
    return FileSystemViewManager.createViewManager(context, config.getMetadataConfig(), config.getViewStorageConfig(),
        config.getCommonConfig(), unused -> getMetadataTable(config, dataMetaClient, context));
  }

  private static HoodieTableMetadata getMetadataTable(HoodieWriteConfig config, HoodieTableMetaClient metaClient, HoodieEngineContext context) {
    return metaClient.getTableFormat().getMetadataFactory().create(context, metaClient.getStorage(), config.getMetadataConfig(), config.getBasePath());
  }

  public static <T> Map<String, String> getRecordKeyToSecondaryKey(HoodieTableMetaClient metaClient,
                                                                    HoodieReaderContext<T> readerContext,
                                                                    FileSlice fileSlice,
                                                                    HoodieSchema tableSchema,
                                                                    HoodieIndexDefinition indexDefinition,
                                                                    String instantTime,
                                                                    TypedProperties props,
                                                                    boolean allowInflightInstants) throws IOException {
    Map<String, String> recordKeyToSecondaryKey = new HashMap<>();
    try (ClosableIterator<Pair<String, String>> recordKeyAndSecondaryIndexValueIter =
             createSecondaryIndexRecordGenerator(readerContext, metaClient, fileSlice, tableSchema, indexDefinition, instantTime, props, allowInflightInstants)) {
      while (recordKeyAndSecondaryIndexValueIter.hasNext()) {
        Pair<String, String> recordKeyAndSecondaryIndexValue = recordKeyAndSecondaryIndexValueIter.next();
        recordKeyToSecondaryKey.put(recordKeyAndSecondaryIndexValue.getKey(), recordKeyAndSecondaryIndexValue.getValue());
      }
    }
    return recordKeyToSecondaryKey;
  }

  public static <T> HoodieData<HoodieRecord> readSecondaryKeysFromFileSlices(HoodieEngineContext engineContext,
                                                                             List<FileSliceAndPartition> allFileSlices,
                                                                             int secondaryIndexMaxParallelism,
                                                                             String activeModule, HoodieTableMetaClient metaClient,
                                                                             HoodieIndexDefinition indexDefinition,
                                                                             TypedProperties props) {
    // a file slice without log files whose deletion vector deletes all rows of its base file has no rows
    List<FileSliceAndPartition> fileSlices = allFileSlices.stream()
        .filter(slice -> slice.getFileSlice().hasLogFiles() || !hasBaseFileWithoutRows(slice.getFileSlice()))
        .collect(Collectors.toList());
    if (fileSlices.isEmpty()) {
      return engineContext.emptyHoodieData();
    }
    final int parallelism = Math.min(fileSlices.size(), secondaryIndexMaxParallelism);
    ReaderContextFactory<T> readerContextFactory = engineContext.getReaderContextFactory(metaClient);
    engineContext.setJobStatus(activeModule, "Secondary Index: reading secondary keys from " + fileSlices.size() + " file slices");
    HoodieFileFormat baseFileFormat = metaClient.getTableConfig().getBaseFileFormat();
    // a file slice without a base file has only log files, and the base file of a bootstrapped file group is a skeleton
    // file with only the meta columns: the schema of both is the table schema. So is the one of a file slice whose
    // deletion vector deletes all rows of its base file, which the table format can have removed. It is resolved once
    // here rather than in every task, because resolving it loads the timeline
    Option<HoodieSchema> tableSchema = fileSlices.stream().anyMatch(slice -> !hasDataBaseFile(slice.getFileSlice()))
        ? Option.of(resolveTableSchema(metaClient))
        : Option.empty();
    return engineContext.parallelize(fileSlices, parallelism).flatMap(partitionAndBaseFile -> {
      final FileSlice fileSlice = partitionAndBaseFile.getFileSlice();
      // the storage path keeps the directory prefix of a file written outside Hudi, which its file name alone loses
      HoodieSchema readerSchema = hasDataBaseFile(fileSlice)
          ? HoodieIOFactory.getIOFactory(metaClient.getStorage()).getFileFormatUtils(baseFileFormat)
              .readSchema(metaClient.getStorage(), fileSlice.getBaseFile().get().getStoragePath())
          : tableSchema.get();
      ClosableIterator<Pair<String, String>> secondaryIndexGenerator = createSecondaryIndexRecordGenerator(
          readerContextFactory.getContext(), metaClient, fileSlice, readerSchema, indexDefinition,
          metaClient.getActiveTimeline().filterCompletedInstants().lastInstant().map(HoodieInstant::requestedTime).orElse(""), props, false);
      return new CloseableMappingIterator<>(secondaryIndexGenerator, pair -> createSecondaryIndexRecord(pair.getKey(), pair.getValue(), indexDefinition.getIndexName(), false));
    });
  }

  private static boolean hasDataBaseFile(FileSlice fileSlice) {
    return fileSlice.getBaseFile().isPresent() && !fileSlice.getBaseFile().get().getBootstrapBaseFile().isPresent()
        && !hasBaseFileWithoutRows(fileSlice);
  }

  private static boolean hasBaseFileWithoutRows(FileSlice fileSlice) {
    return fileSlice.getDeletionVector().map(DeletionVectorRef::deletesAllRows).orElse(false);
  }

  private static HoodieSchema resolveTableSchema(HoodieTableMetaClient metaClient) {
    try {
      return new TableSchemaResolver(metaClient).getTableSchema();
    } catch (Exception e) {
      throw new HoodieException("Failed to get latest schema for " + metaClient.getBasePath(), e);
    }
  }

  /**
   * Constructs an iterator with a pair of the record key and the secondary index value for each record in the file slice.
   */
  private static <T> ClosableIterator<Pair<String, String>> createSecondaryIndexRecordGenerator(HoodieReaderContext<T> readerContext,
                                                                                                HoodieTableMetaClient metaClient,
                                                                                                FileSlice fileSlice,
                                                                                                HoodieSchema tableSchema,
                                                                                                HoodieIndexDefinition indexDefinition,
                                                                                                String instantTime,
                                                                                                TypedProperties props,
                                                                                                boolean allowInflightInstants) throws IOException {
    String secondaryKeyField = indexDefinition.getSourceFieldsKey();
    HoodieSchema requestedSchema = getRequestedSchemaForSecondaryIndex(metaClient, tableSchema, secondaryKeyField);
    // a table without record keys, e.g. one that registers files written outside Hudi, keys every row by the path of its
    // base file relative to the table and the row position, the same key the record index generates from the base file.
    // The positions of a merged file slice would not line up with the base file, so such a slice must not have log files.
    boolean generateRecordKeys = !metaClient.getTableConfig().hasRecordKey();
    if (generateRecordKeys) {
      ValidationUtils.checkState(fileSlice.getBaseFile().isPresent() && !fileSlice.hasLogFiles(),
          "File group " + fileSlice.getFileId() + " in partition " + fileSlice.getPartitionPath() + " needs a base file and no log files "
              + "to key its rows by position, because the table has no record key");
      // the reader skips the rows a deletion vector deletes, so the rows it returns are no longer counted from their positions
      ValidationUtils.checkState(!fileSlice.getDeletionVector().isPresent(), "File group " + fileSlice.getFileId() + " in partition "
          + fileSlice.getPartitionPath() + " has a deletion vector, which is not applied to rows keyed by position, because the table has no record key");
    }
    Option<String> relativeFilePath = generateRecordKeys
        ? Option.of(FSUtils.getRelativePartitionPath(metaClient.getBasePath(), fileSlice.getBaseFile().get().getStoragePath()))
        : Option.empty();
    HoodieFileGroupReader<T> fileGroupReader = HoodieFileGroupReader.<T>builder()
        .withReaderContext(readerContext)
        .withBaseFileOption(fileSlice.getBaseFile())
        .withLogFiles(fileSlice.getLogFiles())
        .withDeletionVector(fileSlice.isDeletionVectorResolved() ? fileSlice.getDeletionVector() : null)
        .withDeletionVectorSupport(fileSlice.getDeletionVector().isPresent() ? metaClient.getTableFormat().getDeletionVectorSupport().orElse(null) : null)
        .withPartitionPath(fileSlice.getPartitionPath())
        .withHoodieTableMetaClient(metaClient)
        .withProps(props)
        .withLatestCommitTime(instantTime)
        .withDataSchema(tableSchema)
        .withRequestedSchema(requestedSchema)
        .withAllowInflightInstants(allowInflightInstants)
        .build();

    return new ClosableIterator<Pair<String, String>>() {
      private final ClosableIterator<T> recordIterator = fileGroupReader.getClosableIterator();
      private Pair<String, String> nextValidRecord;
      private long rowPosition = 0;

      @Override
      public void close() {
        recordIterator.close();
      }

      @Override
      public boolean hasNext() {
        // As part of hasNext() we try to find the valid non-delete record that has a secondary key.
        if (nextValidRecord != null) {
          return true;
        }

        while (recordIterator.hasNext()) {
          T record = recordIterator.next();
          Object secondaryKey = readerContext.getRecordContext().getValue(record, requestedSchema, secondaryKeyField);
          nextValidRecord = Pair.of(getRecordKey(record), secondaryKey == null ? null : secondaryKey.toString());
          rowPosition++;
          return true;
        }

        // If no valid records are found
        return false;
      }

      private String getRecordKey(T record) {
        if (relativeFilePath.isPresent()) {
          return ExternalFilePathUtil.generateRecordKeyForRow(relativeFilePath.get(), rowPosition);
        }
        return readerContext.getRecordContext().getRecordKey(record, requestedSchema);
      }

      @Override
      public Pair<String, String> next() {
        if (!hasNext()) {
          throw new NoSuchElementException("No more valid records available.");
        }
        Pair<String, String> result = nextValidRecord;
        nextValidRecord = null;  // Reset for the next call
        return result;
      }
    };
  }

  /**
   * Returns the schema with the fields the record key is read from and the secondary key field. The record key is read
   * from the record key meta field only when the table populates it: a table that populates some meta fields but not
   * the record key, e.g. with hoodie.meta.fields.mode COMMIT_TIME_ONLY, still has the meta fields in its schema, and
   * the record context then builds the record key from the record key fields.
   */
  private static HoodieSchema getRequestedSchemaForSecondaryIndex(HoodieTableMetaClient metaClient, HoodieSchema tableSchema, String secondaryKeyField) {
    String[] recordKeyFields;
    if (metaClient.getTableConfig().isRecordKeyPopulated() && tableSchema.getField(RECORD_KEY_METADATA_FIELD).isPresent()) {
      recordKeyFields = new String[] {RECORD_KEY_METADATA_FIELD};
    } else {
      recordKeyFields = metaClient.getTableConfig().getRecordKeyFields().orElse(new String[0]);
    }
    String[] projectionFields = Arrays.copyOf(recordKeyFields, recordKeyFields.length + 1);
    projectionFields[recordKeyFields.length] = secondaryKeyField;
    return HoodieSchemaUtils.projectSchema(tableSchema, Arrays.asList(projectionFields));
  }
}
