/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.metadata.index.record;

import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorSupport;
import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodiePairData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.engine.ReaderContextFactory;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaCache;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.metadata.BaseFileRecordParsingUtils;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.metadata.HoodieRecordIndexEntrySizeEstimator;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.metadata.index.BaseIndexer;
import org.apache.hudi.metadata.index.model.DataPartitionAndRecords;
import org.apache.hudi.metadata.index.model.IndexCleanContext;
import org.apache.hudi.metadata.index.model.IndexPartitionAndRecords;
import org.apache.hudi.metadata.index.model.IndexUpdateContext;
import org.apache.hudi.metadata.model.FileSliceAndPartition;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.action.TableServiceDeletionVectors;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.hudi.common.schema.HoodieSchemaUtils.getRecordKeySchema;
import static org.apache.hudi.common.util.ValidationUtils.checkState;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.RECORD_INDEX_AVERAGE_RECORD_SIZE;
import static org.apache.hudi.metadata.MetadataPartitionType.RECORD_INDEX;

/**
 * Base implementation of {@link MetadataPartitionType#RECORD_INDEX} index.
 */
@Slf4j
public abstract class BaseRecordIndexer extends BaseIndexer {

  protected BaseRecordIndexer(HoodieEngineContext engineContext, HoodieWriteConfig dataTableWriteConfig, HoodieTableMetaClient dataTableMetaClient) {
    super(engineContext, dataTableWriteConfig, dataTableMetaClient);
  }

  protected DataPartitionAndRecords initializeRecordIndexPartition(
      List<FileSliceAndPartition> latestMergedPartitionFileSliceList,
      int recordIndexMaxParallelism) {
    return initializeRecordIndexPartition(null, latestMergedPartitionFileSliceList, recordIndexMaxParallelism);
  }

  protected DataPartitionAndRecords initializeRecordIndexPartition(
      String dataPartition,
      List<FileSliceAndPartition> latestMergedPartitionFileSliceList,
      int recordIndexMaxParallelism) {
    log.info("Initializing record index from {} file slices", latestMergedPartitionFileSliceList.size());
    HoodieData<HoodieRecord> records = readRecordKeysFromFileSliceSnapshot(
        engineContext,
        latestMergedPartitionFileSliceList,
        recordIndexMaxParallelism,
        this.getClass().getSimpleName(),
        dataTableMetaClient,
        dataTableWriteConfig);

    // Initialize the file groups
    final int fileGroupCount = estimateFileGroupCount(records, latestMergedPartitionFileSliceList);
    log.info("Initializing record index with {} file groups.", fileGroupCount);
    return new DataPartitionAndRecords(fileGroupCount, Option.ofNullable(dataPartition), records);
  }

  @Override
  public void postInitialization(HoodieTableMetaClient metadataMetaClient, HoodieData<HoodieRecord> records, int fileGroupCount, String relativePartitionPath) {
    super.postInitialization(metadataMetaClient, records, fileGroupCount, relativePartitionPath);
    // Validate record index after commit if validation is enabled
    if (dataTableWriteConfig.getMetadataConfig().isRecordIndexInitializationValidationEnabled()) {
      validateRecordIndex(records, fileGroupCount, metadataMetaClient);
    }
    records.unpersistWithDependencies();
  }

  @Override
  public List<IndexPartitionAndRecords> buildClean(IndexCleanContext context) {
    return Collections.emptyList();
  }

  @Override
  public List<IndexPartitionAndRecords> buildUpdate(IndexUpdateContext context) {
    HoodieData<HoodieRecord> updatesFromWriteStatuses = convertMetadataToRecordIndexRecords(engineContext, context.commitMetadata(),
        dataTableWriteConfig.getMetadataConfig(), dataTableMetaClient, getFileIdEncoding(dataTableMetaClient, dataTableWriteConfig), context.instantTime());
    HoodieData<HoodieRecord> additionalUpdates = getRecordIndexAdditionalUpserts(updatesFromWriteStatuses, context.commitMetadata(), context.lazyFileSystemView());
    return Collections.singletonList(IndexPartitionAndRecords.of(RECORD_INDEX.getPartitionPath(), updatesFromWriteStatuses.union(additionalUpdates)));
  }

  /**
   * Validates the record index after bootstrap by comparing the expected record count with the actual
   * record count stored in the metadata table. The validation is performed in a distributed manner
   * using the engine context to count records from HFiles in parallel.
   *
   * @param recordIndexRecords the HoodieData containing the expected records
   * @param fileGroupCount the expected number of file groups
   * @param metadataMetaClient meta client for the metadata table
   */
  protected void validateRecordIndex(HoodieData<HoodieRecord> recordIndexRecords, int fileGroupCount, HoodieTableMetaClient metadataMetaClient) {
    String partitionName = MetadataPartitionType.RECORD_INDEX.getPartitionPath();
    HoodieTableFileSystemView fsView = HoodieTableMetadataUtil.getFileSystemViewForMetadataTable(metadataMetaClient);
    try {
      // Use merged file slices to handle cases with pending compactions
      List<FileSlice> fileSlices = HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient, fsView, partitionName);

      // Filter to only file slices with base files and extract their storage paths
      List<StoragePath> baseFilePaths = fileSlices.stream()
          .filter(fileSlice -> fileSlice.getBaseFile().isPresent())
          .map(fileSlice -> fileSlice.getBaseFile().get().getStoragePath())
          .collect(Collectors.toList());

      // Count records in a distributed manner using the engine context
      long totalRecords = countRecordsInHFiles(baseFilePaths, metadataMetaClient);
      long expectedRecordCount = recordIndexRecords.count();

      ValidationUtils.checkArgument(totalRecords == expectedRecordCount, "Record Count Validation failed with "
          + totalRecords + " present in record index vs the expected " + expectedRecordCount);
      log.info("Record index initialized on {} shards (expected = {}) with {} records (expected = {})",
          fileSlices.size(), fileGroupCount, totalRecords, expectedRecordCount);
    } finally {
      fsView.close();
    }
  }

  /**
   * Counts the total number of records in HFiles in a distributed manner.
   *
   * @param baseFilePaths list of storage paths to HFiles
   * @param metadataMetaClient meta client for the metadata table
   * @return total number of records across all HFiles
   */
  private long countRecordsInHFiles(List<StoragePath> baseFilePaths, HoodieTableMetaClient metadataMetaClient) {
    if (baseFilePaths.isEmpty()) {
      return 0L;
    }

    int parallelism = Math.min(baseFilePaths.size(), dataTableWriteConfig.getMetadataConfig().getRecordIndexMaxParallelism());
    StorageConfiguration<?> storageConf = metadataMetaClient.getStorageConf();
    HoodieFileFormat baseFileFormat = metadataMetaClient.getTableConfig().getBaseFileFormat();

    return engineContext.parallelize(baseFilePaths, parallelism)
        .mapPartitions(pathIterator -> {
          long count = 0L;
          while (pathIterator.hasNext()) {
            StoragePath path = pathIterator.next();
            try {
              HoodieStorage storage = HoodieStorageUtils.getStorage(path, storageConf);
              HoodieConfig readerConfig = new HoodieConfig();
              HoodieAvroFileReader reader = (HoodieAvroFileReader) HoodieIOFactory.getIOFactory(storage)
                  .getReaderFactory(HoodieRecord.HoodieRecordType.AVRO)
                  .getFileReader(readerConfig, path, baseFileFormat, Option.empty());
              try {
                count += reader.getTotalRecords();
              } finally {
                reader.close();
              }
            } catch (IOException e) {
              throw new HoodieIOException("Error reading total records from file " + path, e);
            }
          }
          return Collections.singletonList(count).iterator();
        }, true)
        .collectAsList()
        .stream()
        .mapToLong(Long::longValue)
        .sum();
  }

  /**
   * Fetch record locations from FileSlice snapshot.
   *
   * @param engineContext             context to use.
   * @param fileSlices                file slices with their data partitions.
   * @param recordIndexMaxParallelism parallelism to use.
   * @param activeModule              active module of interest.
   * @param metaClient                metaclient instance to use.
   * @param dataWriteConfig           write config to use.
   * @return metadata records for initializing record index entries.
   */
  protected static <T> HoodieData<HoodieRecord> readRecordKeysFromFileSliceSnapshot(HoodieEngineContext engineContext,
                                                                                  List<FileSliceAndPartition> fileSlices,
                                                                                  int recordIndexMaxParallelism,
                                                                                  String activeModule,
                                                                                  HoodieTableMetaClient metaClient,
                                                                                  HoodieWriteConfig dataWriteConfig) {
    if (fileSlices.isEmpty()) {
      return engineContext.emptyHoodieData();
    }

    Option<String> instantTime = metaClient.getActiveTimeline().getCommitsTimeline()
        .filterCompletedInstants()
        .lastInstant()
        .map(HoodieInstant::requestedTime);
    if (!instantTime.isPresent()) {
      return engineContext.emptyHoodieData();
    }

    engineContext.setJobStatus(activeModule, "Record Index: reading record keys from " + fileSlices.size() + " file slices");
    final int parallelism = Math.min(fileSlices.size(), recordIndexMaxParallelism);
    // a table without record keys, e.g. one that registers files written outside Hudi, keys every row by the path of
    // its base file relative to the table and the row position, the same way the record index update path does
    final boolean generateRecordKeys = !metaClient.getTableConfig().hasRecordKey();
    final int fileIdEncoding = getFileIdEncoding(metaClient, dataWriteConfig);
    ReaderContextFactory<T> readerContextFactory = engineContext.getReaderContextFactory(metaClient);
    return engineContext.parallelize(fileSlices, parallelism).flatMap(partitionAndFileSlice -> {
      final String partition = partitionAndFileSlice.getPartitionPath();
      final FileSlice fileSlice = partitionAndFileSlice.getFileSlice();
      final String fileId = fileSlice.getFileId();
      long baseFileInstantTimeMillis = HoodieMetadataPayload.parseRecordIndexInstantTime(fileSlice.getBaseInstantTime());
      if (generateRecordKeys) {
        checkState(fileSlice.getBaseFile().isPresent() && !fileSlice.hasLogFiles(),
            "File group " + fileId + " in partition " + partition + " needs a base file and no log files to key its rows by "
                + "position, because the table has no record key");
        checkState(!fileSlice.getDeletionVector().isPresent(), "File group " + fileId + " in partition " + partition
            + " has a deletion vector, which is not applied to rows keyed by position, because the table has no record key");
        StoragePath dataFilePath = fileSlice.getBaseFile().get().getStoragePath();
        HoodieStorage storage = metaClient.getStorage();
        ClosableIterator<String> recordKeys = HoodieIOFactory.getIOFactory(storage)
            .getFileFormatUtils(metaClient.getTableConfig().getBaseFileFormat())
            .getRowKeyIterator(storage, dataFilePath, metaClient.getBasePath());
        return new CloseableMappingIterator<>(recordKeys,
            recordKey -> HoodieMetadataPayload.createRecordIndexUpdate(recordKey, partition, fileId, baseFileInstantTimeMillis, fileIdEncoding));
      }
      HoodieReaderContext<T> readerContext = readerContextFactory.getContext();
      HoodieSchema dataSchema = resolveDataSchemaForRLIBootstrap(metaClient, dataWriteConfig);
      HoodieSchema requestedSchema = metaClient.getTableConfig().populateMetaFields() ? getRecordKeySchema()
          : HoodieSchemaUtils.projectSchema(dataSchema, Arrays.asList(metaClient.getTableConfig().getRecordKeyFields().orElse(new String[0])));
      Option<InternalSchema> internalSchemaOption = SerDeHelper.fromJson(dataWriteConfig.getInternalSchema());
      HoodieFileGroupReader<T> fileGroupReader = HoodieFileGroupReader.<T>builder()
          .withReaderContext(readerContext)
          .withHoodieTableMetaClient(metaClient)
          .withBaseFileOption(fileSlice.getBaseFile())
          .withLogFiles(fileSlice.getLogFiles())
          .withDeletionVector(fileSlice.isDeletionVectorResolved() ? fileSlice.getDeletionVector() : null)
          .withDeletionVectorSupport(fileSlice.getDeletionVector().isPresent() ? metaClient.getTableFormat().getDeletionVectorSupport().orElse(null) : null)
          .withPartitionPath(fileSlice.getPartitionPath())
          .withLatestCommitTime(instantTime.get())
          .withDataSchema(dataSchema)
          .withRequestedSchema(requestedSchema)
          .withInternalSchemaOpt(internalSchemaOption)
          .withShouldUseRecordPosition(false)
          .withProps(metaClient.getTableConfig().getProps())
          .build();
      return new CloseableMappingIterator<>(fileGroupReader.getClosableIterator(), record -> {
        String recordKey = readerContext.getRecordContext().getRecordKey(record, requestedSchema);
        return HoodieMetadataPayload.createRecordIndexUpdate(recordKey, partition, fileId,
            baseFileInstantTimeMillis, fileIdEncoding);
      });
    });
  }

  /**
   * Resolves the data schema (with metadata fields added) for use during record index bootstrap.
   * When the write config does not carry a schema (e.g. table-service operations such as clean),
   * falls back to resolving the schema from the table's commit history / data files.
   */
  static HoodieSchema resolveDataSchemaForRLIBootstrap(HoodieTableMetaClient metaClient, HoodieWriteConfig dataWriteConfig) {
    String writeSchemaStr = dataWriteConfig.getWriteSchema();
    HoodieSchema rawSchema;
    if (writeSchemaStr != null) {
      rawSchema = HoodieSchema.parse(writeSchemaStr);
    } else {
      try {
        rawSchema = new TableSchemaResolver(metaClient).getTableSchema(false);
      } catch (Exception e) {
        throw new HoodieException(
            String.format("Could not resolve schema for table %s for record index bootstrap", metaClient.getBasePath()), e);
      }
    }
    return HoodieSchemaCache.intern(HoodieSchemaUtils.addMetadataFields(rawSchema, dataWriteConfig.allowOperationMetadataField()));
  }

  /**
   * Returns the encoding of the file ids stored in the record index. The file ids of a table without record keys are
   * the names of its files, which were written by another system and are not UUIDs, so they are stored as raw strings
   * whatever the write config says. The record index stores the encoding with every record.
   */
  static int getFileIdEncoding(HoodieTableMetaClient metaClient, HoodieWriteConfig dataWriteConfig) {
    return metaClient.getTableConfig().hasRecordKey()
        ? dataWriteConfig.getWritesFileIdEncoding()
        : HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING_RAW_STRING;
  }

  /**
   * Estimates the file group count from the records the index is initialized with, when it is not fixed. Entries take
   * the size set by {@link HoodieMetadataConfig#INDEX_ENTRY_SIZE_BYTES} when set. Otherwise the entries of the global
   * record index are sized from the base files of the file slices the records are read from; the partitioned record
   * index, file ids stored as strings, and an estimate that fails use
   * {@link HoodieTableMetadataUtil#RECORD_INDEX_AVERAGE_RECORD_SIZE} bytes.
   */
  protected int estimateFileGroupCount(HoodieData<HoodieRecord> records, List<FileSliceAndPartition> fileSlices) {
    boolean partitioned = dataTableWriteConfig.isRecordLevelIndexEnabled();
    int minFileGroupCount = partitioned
        ? dataTableWriteConfig.getRecordLevelIndexMinFileGroupCount() : dataTableWriteConfig.getGlobalRecordLevelIndexMinFileGroupCount();
    int maxFileGroupCount = partitioned
        ? dataTableWriteConfig.getRecordLevelIndexMaxFileGroupCount() : dataTableWriteConfig.getGlobalRecordLevelIndexMaxFileGroupCount();
    int averageRecordSize;
    if (HoodieTableMetadataUtil.isFixedFileGroupCount(minFileGroupCount, maxFileGroupCount)) {
      // a fixed file group count needs no entry size
      averageRecordSize = RECORD_INDEX_AVERAGE_RECORD_SIZE;
    } else {
      Option<Integer> configuredEntrySize = dataTableWriteConfig.getIndexEntrySizeBytes();
      if (configuredEntrySize.isPresent()) {
        averageRecordSize = configuredEntrySize.get();
      } else {
        // the partitioned record index keeps the fixed size
        averageRecordSize = partitioned ? RECORD_INDEX_AVERAGE_RECORD_SIZE : estimateEntrySize(fileSlices);
      }
    }
    Supplier<Long> recordCountSupplier = () -> {
      records.persist("MEMORY_AND_DISK_SER");
      long count = records.count();
      log.info("Initializing record index with {} mappings", count);
      return count;
    };
    return HoodieTableMetadataUtil.estimateFileGroupCount(
        MetadataPartitionType.RECORD_INDEX,
        recordCountSupplier,
        averageRecordSize,
        minFileGroupCount,
        maxFileGroupCount,
        dataTableWriteConfig.getRecordIndexGrowthFactor(),
        dataTableWriteConfig.getRecordIndexMaxFileGroupSizeBytes()
    );
  }

  /**
   * Estimates the size of a global record index entry from the file slices, falling back to
   * {@link HoodieTableMetadataUtil#RECORD_INDEX_AVERAGE_RECORD_SIZE} bytes when the estimate fails, as it only sizes the
   * index and must not fail its initialization.
   */
  private int estimateEntrySize(List<FileSliceAndPartition> fileSlices) {
    try {
      if (getFileIdEncoding(dataTableMetaClient, dataTableWriteConfig) != HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING_UUID) {
        // the estimate allows for file ids stored as UUID bits, which take far fewer bytes than file id strings
        log.info("Estimating record index entries of table {} at {} bytes, as it stores file ids as strings",
            dataTableMetaClient.getBasePath(), RECORD_INDEX_AVERAGE_RECORD_SIZE);
        return RECORD_INDEX_AVERAGE_RECORD_SIZE;
      }
      return HoodieRecordIndexEntrySizeEstimator.estimateEntrySize(engineContext, dataTableMetaClient, fileSlices);
    } catch (Exception e) {
      log.warn("Failed to estimate the record index entry size of table {}, using {} bytes",
          dataTableMetaClient.getBasePath(), RECORD_INDEX_AVERAGE_RECORD_SIZE, e);
      return RECORD_INDEX_AVERAGE_RECORD_SIZE;
    }
  }

  @VisibleForTesting
  public static <T> HoodieData<HoodieRecord> convertMetadataToRecordIndexRecords(HoodieEngineContext engineContext,
                                                                                 HoodieCommitMetadata commitMetadata,
                                                                                 HoodieMetadataConfig metadataConfig,
                                                                                 HoodieTableMetaClient dataTableMetaClient,
                                                                                 int writesFileIdEncoding,
                                                                                 String instantTime) {
    List<HoodieWriteStat> allWriteStats = commitMetadata.getPartitionToWriteStats().values().stream()
        .flatMap(Collection::stream).collect(Collectors.toList());
    // Return early if there are no write stats, or if the operation is compaction or log compaction.
    if (allWriteStats.isEmpty()
        || commitMetadata.getOperationType() == WriteOperationType.COMPACT
        || commitMetadata.getOperationType() == WriteOperationType.LOG_COMPACT) {
      return engineContext.emptyHoodieData();
    }
    Map<Boolean, List<HoodieWriteStat>> statsByHavingPath = allWriteStats.stream()
        .collect(Collectors.partitioningBy(writeStat -> !StringUtils.isNullOrEmpty(writeStat.getPath())));
    List<HoodieWriteStat> deletionVectorStats = statsByHavingPath.get(false).stream()
        .filter(writeStat -> writeStat.getNumDeletes() > 0).collect(Collectors.toList());
    HoodieData<HoodieRecord> deletionVectorDeletes = getDeletesOfDeletionVectors(engineContext, deletionVectorStats, metadataConfig, dataTableMetaClient);
    List<HoodieWriteStat> fileStats = statsByHavingPath.get(true);
    // RLI cannot support logs having inserts with current offering. So, lets validate that.
    if (fileStats.stream().anyMatch(writeStat -> {
      String fileName = FSUtils.getFileName(writeStat.getPath(), writeStat.getPartitionPath());
      return FSUtils.isLogFile(fileName) && writeStat.getNumInserts() > 0;
    })) {
      throw new HoodieIOException("RLI cannot support logs having inserts with current offering. Would recommend disabling Record Level Index");
    }

    try {
      // a file group is identified by its partition and file id, the file id alone is only unique within a partition for files
      // written outside Hudi
      Map<HoodieFileGroupId, List<HoodieWriteStat>> writeStatsByFileGroupId = fileStats.stream()
          .collect(Collectors.groupingBy(writeStat -> new HoodieFileGroupId(writeStat.getPartitionPath(), writeStat.getFileId())));
      int parallelism = Math.max(Math.min(writeStatsByFileGroupId.size(), metadataConfig.getRecordIndexMaxParallelism()), 1);
      String basePath = dataTableMetaClient.getBasePath().toString();
      StorageConfiguration storageConfiguration = dataTableMetaClient.getStorageConf();
      // a table without record keys, e.g. one that registers files written outside Hudi, keys every row by file path and position
      boolean generateRecordKeys = !dataTableMetaClient.getTableConfig().hasRecordKey();
      Option<HoodieSchema> writerSchemaOpt = HoodieTableMetadataUtil.tryResolveSchemaForTable(dataTableMetaClient);
      Option<HoodieSchema> finalWriterSchemaOpt = writerSchemaOpt;
      ReaderContextFactory<T> readerContextFactory = engineContext.getReaderContextFactory(dataTableMetaClient);
      HoodieData<HoodieRecord> recordIndexRecords = engineContext.parallelize(new ArrayList<>(writeStatsByFileGroupId.entrySet()), parallelism)
          .flatMap(writeStatsByFileGroupIdEntry -> {
            String fileId = writeStatsByFileGroupIdEntry.getKey().getFileId();
            List<HoodieWriteStat> writeStats = writeStatsByFileGroupIdEntry.getValue();
            // Partition the write stats into base file and log file write stats
            List<HoodieWriteStat> baseFileWriteStats = writeStats.stream()
                .filter(writeStat -> FSUtils.isBaseFile(new StoragePath(writeStat.getPath())))
                .collect(Collectors.toList());
            List<HoodieWriteStat> logFileWriteStats = writeStats.stream()
                .filter(writeStat -> FSUtils.isLogFile(new StoragePath(writeStat.getPath())))
                .collect(Collectors.toList());
            // Ensure that only one of base file or log file write stats exists
            checkState(baseFileWriteStats.isEmpty() || logFileWriteStats.isEmpty(),
                "A single fileId cannot have both base file and log file write stats in the same commit. FileId: " + fileId);
            // Process base file write stats
            if (!baseFileWriteStats.isEmpty()) {
              return baseFileWriteStats.stream()
                  .flatMap(writeStat -> {
                    HoodieStorage storage = HoodieStorageUtils.getStorage(new StoragePath(writeStat.getPath()), storageConfiguration);
                    return CollectionUtils.toStream(BaseFileRecordParsingUtils
                        .generateRLIMetadataHoodieRecordsForBaseFile(basePath, writeStat, writesFileIdEncoding, instantTime, storage,
                            metadataConfig.isRecordLevelIndexEnabled(), generateRecordKeys));
                  })
                  .iterator();
            }
            // Process log file write stats
            if (!logFileWriteStats.isEmpty()) {
              String partitionPath = writeStatsByFileGroupIdEntry.getKey().getPartitionPath();
              List<String> currentLogFilePaths = logFileWriteStats.stream()
                  .map(writeStat -> new StoragePath(dataTableMetaClient.getBasePath(), writeStat.getPath()).toString())
                  .collect(Collectors.toList());
              List<String> allLogFilePaths = logFileWriteStats.stream()
                  .flatMap(writeStat -> {
                    checkState(writeStat instanceof HoodieDeltaWriteStat, "Log file should be associated with a delta write stat");
                    List<String> currentLogFiles = ((HoodieDeltaWriteStat) writeStat).getLogFiles().stream()
                        .map(logFile -> new StoragePath(new StoragePath(dataTableMetaClient.getBasePath(), writeStat.getPartitionPath()), logFile).toString())
                        .collect(Collectors.toList());
                    return currentLogFiles.stream();
                  })
                  .collect(Collectors.toList());
              // Extract revived and deleted keys
              Pair<Set<String>, Set<String>> revivedAndDeletedKeys = HoodieTableMetadataUtil.getRevivedAndDeletedKeysFromMergedLogs(dataTableMetaClient, instantTime,
                  allLogFilePaths, finalWriterSchemaOpt, currentLogFilePaths, partitionPath, readerContextFactory.getContext());
              Set<String> revivedKeys = revivedAndDeletedKeys.getLeft();
              Set<String> deletedKeys = revivedAndDeletedKeys.getRight();
              // Process revived keys to create updates
              long instantTimeMillis = HoodieMetadataPayload.parseRecordIndexInstantTime(instantTime);
              List<HoodieRecord> revivedRecords = revivedKeys.stream()
                  .map(recordKey -> HoodieMetadataPayload.createRecordIndexUpdate(recordKey, partitionPath, fileId, instantTimeMillis, writesFileIdEncoding))
                  .collect(Collectors.toList());
              // Process deleted keys to create deletes
              List<HoodieRecord> deletedRecords = deletedKeys.stream()
                  .map(key -> HoodieMetadataPayload.createRecordIndexDelete(key, partitionPath, metadataConfig.isRecordLevelIndexEnabled()))
                  .collect(Collectors.toList());
              // Combine all records into one list
              List<HoodieRecord> allRecords = new ArrayList<>();
              allRecords.addAll(revivedRecords);
              allRecords.addAll(deletedRecords);
              return allRecords.iterator();
            }
            log.warn("No base file or log file write stats found for fileId: {}", fileId);
            return Collections.emptyIterator();
          });

      // there are chances that same record key from data table has 2 entries (1 delete from older partition and 1 insert to newer partition)
      // lets do reduce by key to ignore the deleted entry.
      // first deduce parallelism to avoid too few tasks for large number of records.
      long totalWriteBytesForRLI = allWriteStats.stream().mapToLong(writeStat -> {
        // if there are no inserts or deletes, we can ignore this write stat for RLI
        if (writeStat.getNumInserts() == 0 && writeStat.getNumDeletes() == 0) {
          return 0;
        }
        // a deletion vector is far smaller than the index entries of the rows it deletes
        return StringUtils.isNullOrEmpty(writeStat.getPath())
            ? writeStat.getNumDeletes() * RECORD_INDEX_AVERAGE_RECORD_SIZE : writeStat.getTotalWriteBytes();
      }).sum();
      // approximate task partition size of 100MB
      // (TODO: make this configurable)
      long targetPartitionSize = 100 * 1024 * 1024;
      parallelism = (int) Math.max(1, (totalWriteBytesForRLI + targetPartitionSize - 1) / targetPartitionSize);
      return HoodieTableMetadataUtil.reduceByKeys(recordIndexRecords.union(deletionVectorDeletes), parallelism, metadataConfig.isRecordLevelIndexEnabled());
    } catch (Exception e) {
      throw new HoodieException("Failed to generate RLI records for metadata table", e);
    }
  }

  /**
   * Returns the index deletes of the rows that a commit deleted with deletion vectors, whose write stats have no path.
   * The record keys are read from the base files, since only the write statuses hold them and they do not reach the driver.
   */
  private static HoodieData<HoodieRecord> getDeletesOfDeletionVectors(HoodieEngineContext engineContext, List<HoodieWriteStat> writeStats,
                                                                      HoodieMetadataConfig metadataConfig, HoodieTableMetaClient metaClient) {
    if (writeStats.isEmpty()) {
      return engineContext.emptyHoodieData();
    }
    writeStats.forEach(writeStat -> {
      if (!(writeStat instanceof HoodieDeltaWriteStat) || ((HoodieDeltaWriteStat) writeStat).getDeletionVectors().isEmpty()) {
        // Commit metadata read from the timeline has no deletion vectors
        throw new HoodieNotSupportedException("Cannot update the record index with the " + writeStat.getNumDeletes() + " deletes of file group "
            + writeStat.getFileId() + " of table " + metaClient.getBasePath() + ", as the write stat has neither a file nor a deletion vector. "
            + "Create the record index again while no other write runs, after dropping it if it exists.");
      }
    });
    DeletionVectorSupport support = metaClient.getTableFormat().getDeletionVectorSupport().orElseThrow(() -> new HoodieNotSupportedException(
        "The table format of " + metaClient.getBasePath() + " does not support deletion vectors"));
    StorageConfiguration<?> storageConfiguration = metaClient.getStorageConf();
    StoragePath basePath = metaClient.getBasePath();
    boolean isPartitionedRLI = metadataConfig.isRecordLevelIndexEnabled();
    int parallelism = Math.max(Math.min(writeStats.size(), metadataConfig.getRecordIndexMaxParallelism()), 1);
    return engineContext.parallelize(writeStats, parallelism).flatMap(writeStat -> BaseFileRecordParsingUtils.generateRLIMetadataHoodieRecordsForDeletionVectors(
        (HoodieDeltaWriteStat) writeStat, support, HoodieStorageUtils.getStorage(basePath, storageConfiguration), isPartitionedRLI));
  }

  private HoodieData<HoodieRecord> getRecordIndexAdditionalUpserts(
      HoodieData<HoodieRecord> updatesFromWriteStatuses,
      HoodieCommitMetadata commitMetadata,
      Lazy<HoodieTableFileSystemView> fsView) {
    WriteOperationType operationType = commitMetadata.getOperationType();
    if (operationType == WriteOperationType.INSERT_OVERWRITE) {
      // load existing records from replaced filegroups and left anti join overwriting records
      // return partition-level unmatched records (with newLocation being null) to be deleted from RLI
      return getRecordIndexReplacedRecords((HoodieReplaceCommitMetadata) commitMetadata, fsView)
          .mapToPair(r -> Pair.of(r.getKey(), r))
          .leftOuterJoin(updatesFromWriteStatuses.mapToPair(r -> Pair.of(r.getKey(), r)))
          .values()
          .filter(p -> !p.getRight().isPresent())
          .map(Pair::getLeft);
    } else if (operationType == WriteOperationType.INSERT_OVERWRITE_TABLE) {
      // load existing records from replaced filegroups and left anti join overwriting records
      // return globally unmatched records (with newLocation being null) to be deleted from RLI
      return getRecordIndexReplacedRecords((HoodieReplaceCommitMetadata) commitMetadata, fsView)
          .mapToPair(r -> Pair.of(r.getRecordKey(), r))
          .leftOuterJoin(updatesFromWriteStatuses.mapToPair(r -> Pair.of(r.getRecordKey(), r)))
          .values()
          .filter(p -> !p.getRight().isPresent())
          .map(Pair::getLeft);
    } else if (operationType == WriteOperationType.DELETE_PARTITION) {
      // all records from the target partition(s) to be deleted from RLI
      return getRecordIndexReplacedRecords((HoodieReplaceCommitMetadata) commitMetadata, fsView);
    } else if (commitMetadata instanceof HoodieReplaceCommitMetadata && WriteOperationType.isUnknown(operationType)
        && !dataTableMetaClient.getTableConfig().hasRecordKey()) {
      // a replace commit without a known operation type registers files written outside Hudi. The replaced file groups
      // are dropped without their records being rewritten under the same key, so the records of the replaced base files
      // are deleted from RLI unless this commit wrote the same key again.
      HoodieReplaceCommitMetadata replaceCommitMetadata = (HoodieReplaceCommitMetadata) commitMetadata;
      checkReplacedFileGroupsAreNotWritten(replaceCommitMetadata);
      HoodiePairData<HoodieKey, HoodieRecord> replacedRecordsByKey = getRecordIndexReplacedFileGroupRecords(replaceCommitMetadata, fsView)
          .mapToPair(record -> Pair.of(record.getKey(), record));
      HoodiePairData<HoodieKey, HoodieRecord> writtenRecordsByKey = updatesFromWriteStatuses
          .mapToPair(record -> Pair.of(record.getKey(), record));
      return replacedRecordsByKey.leftOuterJoin(writtenRecordsByKey)
          .values()
          .filter(replacedRecordAndRewrite -> !replacedRecordAndRewrite.getRight().isPresent())
          .map(Pair::getLeft);
    } else {
      return engineContext.emptyHoodieData();
    }
  }

  /**
   * Fails when the given commit writes a file group it replaces. For a table without record keys, the file id of a
   * file is its path below the partition, so such a commit registers a file again under its own name: the previous
   * content is gone, the keys to delete would be read from the new content, and the file system view hides a replaced
   * file group even when the same commit writes it again. Only a commit that writes other file ids can be indexed.
   */
  private void checkReplacedFileGroupsAreNotWritten(HoodieReplaceCommitMetadata replaceCommitMetadata) {
    replaceCommitMetadata.getPartitionToReplaceFileIds().forEach((partition, replacedFileIds) -> {
      Set<String> writtenFileIds = replaceCommitMetadata.getPartitionToWriteStats().getOrDefault(partition, Collections.emptyList()).stream()
          .map(HoodieWriteStat::getFileId).collect(Collectors.toSet());
      List<String> rewrittenFileIds = replacedFileIds.stream().filter(writtenFileIds::contains).collect(Collectors.toList());
      checkState(rewrittenFileIds.isEmpty(), "Table " + dataTableMetaClient.getBasePath() + " has no record key, so a commit cannot write the file "
          + "groups it replaces in partition " + partition + ", because their rows are keyed by file path and position: " + rewrittenFileIds);
    });
  }

  /**
   * Reads the record keys of the latest base file of every file group replaced by the given commit and
   * returns a delete record for each of them. The caller keeps the keys that the same commit writes again.
   */
  private HoodieData<HoodieRecord> getRecordIndexReplacedFileGroupRecords(HoodieReplaceCommitMetadata replaceCommitMetadata, Lazy<HoodieTableFileSystemView> fsView) {
    List<Pair<String, HoodieBaseFile>> replacedBaseFiles = replaceCommitMetadata.getPartitionToReplaceFileIds().entrySet().stream()
        .flatMap(partitionAndFileIds -> partitionAndFileIds.getValue().stream()
            .map(fileId -> {
              Option<HoodieBaseFile> baseFile = fsView.get().getLatestBaseFile(partitionAndFileIds.getKey(), fileId);
              if (!baseFile.isPresent()) {
                log.warn("Replaced file group {} in partition {} has no base file to read the record keys to delete from",
                    fileId, partitionAndFileIds.getKey());
              }
              return baseFile.map(file -> Pair.of(partitionAndFileIds.getKey(), file));
            })
            .filter(Option::isPresent)
            .map(Option::get))
        .collect(Collectors.toList());
    if (replacedBaseFiles.isEmpty()) {
      return engineContext.emptyHoodieData();
    }
    String basePath = dataTableMetaClient.getBasePath().toString();
    StorageConfiguration<?> storageConfiguration = dataTableMetaClient.getStorageConf();
    boolean isPartitionedRLI = dataTableWriteConfig.getMetadataConfig().isRecordLevelIndexEnabled();
    boolean generateRecordKeys = !dataTableMetaClient.getTableConfig().hasRecordKey();
    int parallelism = Math.min(replacedBaseFiles.size(), dataTableWriteConfig.getMetadataConfig().getRecordIndexMaxParallelism());
    engineContext.setJobStatus(this.getClass().getSimpleName(), "Record Index: reading record keys from " + replacedBaseFiles.size() + " replaced base files");
    return engineContext.parallelize(replacedBaseFiles, parallelism).flatMap(partitionAndBaseFile -> {
      StoragePath dataFilePath = partitionAndBaseFile.getValue().getStoragePath();
      HoodieStorage storage = HoodieStorageUtils.getStorage(dataFilePath, storageConfiguration);
      return BaseFileRecordParsingUtils.generateRLIMetadataHoodieRecordsForReplacedBaseFile(
          basePath, partitionAndBaseFile.getKey(), dataFilePath, storage, isPartitionedRLI, generateRecordKeys);
    });
  }

  private HoodieData<HoodieRecord> getRecordIndexReplacedRecords(HoodieReplaceCommitMetadata replaceCommitMetadata, Lazy<HoodieTableFileSystemView> fsView) {
    List<Pair<String, HoodieBaseFile>> partitionBaseFilePairs = replaceCommitMetadata
        .getPartitionToReplaceFileIds()
        .keySet().stream()
        .flatMap(partition -> fsView.get().getLatestBaseFiles(partition).map(f -> Pair.of(partition, f)))
        .collect(Collectors.toList());
    Map<String, List<HoodieBaseFile>> baseFilesByPartition = partitionBaseFilePairs.stream()
        .collect(Collectors.groupingBy(Pair::getLeft, Collectors.mapping(Pair::getRight, Collectors.toList())));
    Option<ResolvedDeletionVectors> deletionVectors = TableServiceDeletionVectors.resolve(dataTableMetaClient, baseFilesByPartition);
    Map<Boolean, List<Pair<String, HoodieBaseFile>>> pairsByHasDeletionVector = partitionBaseFilePairs.stream().collect(Collectors.partitioningBy(
        pair -> deletionVectors.isPresent() && deletionVectors.get().getRef(pair.getRight().getPath()).isPresent()));
    return readReplacedRecordKeys(pairsByHasDeletionVector.get(true), deletionVectors).union(HoodieTableMetadataUtil.readRecordKeysFromBaseFiles(
        engineContext,
        dataTableWriteConfig,
        pairsByHasDeletionVector.get(false),
        true,
        dataTableWriteConfig.getMetadataConfig().getRecordIndexMaxParallelism(),
        dataTableMetaClient.getBasePath(),
        dataTableMetaClient.getStorageConf(),
        this.getClass().getSimpleName(),
        dataTableWriteConfig.isRecordLevelIndexEnabled()));
  }

  /**
   * Returns the index deletes of the rows left in the given replaced base files, which all have a deletion vector. A
   * file without rows left is not read, since the table format can have removed it.
   */
  private HoodieData<HoodieRecord> readReplacedRecordKeys(List<Pair<String, HoodieBaseFile>> replacedBaseFiles, Option<ResolvedDeletionVectors> deletionVectors) {
    List<Pair<HoodieBaseFile, Pair<String, DeletionVectorRef>>> files = replacedBaseFiles.stream()
        .map(pair -> Pair.of(pair.getRight(), Pair.of(pair.getLeft(), deletionVectors.get().getRef(pair.getRight().getPath()).get())))
        .filter(file -> !file.getRight().getRight().deletesAllRows())
        .collect(Collectors.toList());
    if (files.isEmpty()) {
      return engineContext.emptyHoodieData();
    }
    engineContext.setJobStatus(this.getClass().getSimpleName(), "Record Index: reading record keys from " + files.size() + " replaced base files with deletion vectors");
    DeletionVectorSupport support = dataTableMetaClient.getTableFormat().getDeletionVectorSupport().get();
    StorageConfiguration<?> storageConfiguration = dataTableMetaClient.getStorageConf();
    boolean isPartitionedRLI = dataTableWriteConfig.isRecordLevelIndexEnabled();
    int parallelism = Math.min(files.size(), dataTableWriteConfig.getMetadataConfig().getRecordIndexMaxParallelism());
    return engineContext.parallelize(files, parallelism).flatMap(file -> {
      StoragePath dataFilePath = file.getLeft().getStoragePath();
      return BaseFileRecordParsingUtils.generateRLIMetadataHoodieRecordsForReplacedBaseFile(file.getRight().getLeft(), dataFilePath,
          file.getRight().getRight(), support, HoodieStorageUtils.getStorage(dataFilePath, storageConfiguration), isPartitionedRLI);
    });
  }
}
