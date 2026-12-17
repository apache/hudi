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

import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.bloom.BloomFilter;
import org.apache.hudi.common.bloom.BloomFilterFactory;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.data.HoodieListPairData;
import org.apache.hudi.common.data.HoodiePairData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.expression.BindVisitor;
import org.apache.hudi.common.expression.Expression;
import org.apache.hudi.common.expression.Literal;
import org.apache.hudi.common.expression.Predicate;
import org.apache.hudi.common.expression.Predicates;
import org.apache.hudi.common.function.SerializableBiFunction;
import org.apache.hudi.common.function.SerializableFunction;
import org.apache.hudi.common.function.SerializableFunctionUnchecked;
import org.apache.hudi.common.function.SerializableSupplier;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordGlobalLocation;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.schema.internal.Types;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.FileGroupReaderSchemaHandler;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.read.buffer.FileGroupRecordBufferLoader;
import org.apache.hudi.common.table.read.buffer.ReusableFileGroupRecordBufferLoader;
import org.apache.hudi.common.table.read.lsm.HoodieLsmFileGroupReader;
import org.apache.hudi.common.table.read.lsm.LsmReaderUtils;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ClosableSortedDedupingIterator;
import org.apache.hudi.common.util.collection.CloseableFilterIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.common.util.collection.EmptyIterator;
import org.apache.hudi.common.util.collection.ImmutablePair;
import org.apache.hudi.common.util.collection.LazyConcatenatingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.exception.TableNotFoundException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.hudi.common.config.HoodieMetadataConfig.DEFAULT_METADATA_ENABLE_FULL_SCAN_LOG_FILES;
import static org.apache.hudi.common.util.ValidationUtils.checkState;
import static org.apache.hudi.metadata.HoodieMetadataPayload.KEY_FIELD_NAME;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_FILES;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.existingIndexVersionOrDefault;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.getFileSystemViewForMetadataTable;
import static org.apache.hudi.metadata.MetadataPartitionType.RECORD_INDEX;

/**
 * Table metadata provided by an internal DFS backed Hudi metadata table.
 */
@Slf4j
public class HoodieBackedTableMetadata extends BaseTableMetadata {
  private static final HoodieSchema SCHEMA = HoodieSchemaUtils.addMetadataFields(HoodieSchema.fromAvroSchema(HoodieMetadataRecord.getClassSchema()));

  private final String metadataBasePath;
  private final HoodieDataCleanupManager dataCleanupManager = new HoodieDataCleanupManager();

  @Getter
  private HoodieTableMetaClient metadataMetaClient;
  private Set<String> validInstantTimestamps = null;
  private HoodieTableFileSystemView metadataFileSystemView;
  // should we reuse the open file handles, across calls
  private final boolean reuse;
  private transient Map<HoodieFileGroupId, Pair<HoodieAvroFileReader, ReusableFileGroupRecordBufferLoader<IndexedRecord>>> reusableFileReaders;

  // Latest file slices in the metadata partitions
  private final Map<String, List<FileSlice>> partitionFileSliceMap = new ConcurrentHashMap<>();

  private final Map<String, List<FileSlice>> partitionedRLIFileSliceMap = new ConcurrentHashMap<>();

  public HoodieBackedTableMetadata(HoodieEngineContext engineContext,
                                   HoodieStorage storage,
                                   HoodieMetadataConfig metadataConfig,
                                   String datasetBasePath) {
    this(engineContext, storage, metadataConfig, datasetBasePath, false);
  }

  public HoodieBackedTableMetadata(HoodieEngineContext engineContext,
                                   HoodieStorage storage,
                                   HoodieMetadataConfig metadataConfig,
                                   String datasetBasePath, boolean reuse) {
    super(engineContext, storage, metadataConfig, datasetBasePath);
    this.reuse = reuse;
    this.metadataBasePath = HoodieTableMetadata.getMetadataTableBasePath(dataBasePath.toString());

    initIfNeeded();
  }

  private void initIfNeeded() {
    if (!isMetadataTableInitialized) {
      if (!HoodieTableMetadata.isMetadataTable(metadataBasePath)) {
        log.info("Metadata table is disabled.");
      }
    } else if (this.metadataMetaClient == null) {
      try {
        this.metadataMetaClient = HoodieTableMetaClient.builder()
            .setStorage(getStorage())
            .setBasePath(metadataBasePath)
            .build();
      } catch (TableNotFoundException e) {
        log.warn("Metadata table was not found at path {}", metadataBasePath);
        this.isMetadataTableInitialized = false;
        this.metadataMetaClient = null;
        this.metadataFileSystemView = null;
        this.validInstantTimestamps = null;
      } catch (Exception e) {
        log.error("Failed to initialize metadata table at path {}", metadataBasePath, e);
        this.isMetadataTableInitialized = false;
        this.metadataMetaClient = null;
        this.metadataFileSystemView = null;
        this.validInstantTimestamps = null;
      }
    }
  }

  private synchronized Map<HoodieFileGroupId, Pair<HoodieAvroFileReader, ReusableFileGroupRecordBufferLoader<IndexedRecord>>> getReusableFileReaders() {
    if (reusableFileReaders == null) {
      reusableFileReaders = new ConcurrentHashMap<>();
    }
    return reusableFileReaders;
  }

  @Override
  protected Option<HoodieMetadataPayload> readFilesIndexRecords(String key, String partitionName) {
    HoodiePairData<String, HoodieMetadataPayload> recordsData = readIndexRecordsWithKeys(
        HoodieListData.eager(Collections.singletonList(new FilesIndexRawKey(key))), partitionName);
    try {
      List<HoodieMetadataPayload> records = recordsData.values().collectAsList();
      ValidationUtils.checkArgument(records.size() <= 1, () -> "Found more than 1 record for record key " + key);
      return records.isEmpty() ? Option.empty() : Option.ofNullable(records.get(0));
    } finally {
      recordsData.unpersistWithDependencies();
    }
  }

  @Override
  public List<String> getPartitionPathWithPathPrefixUsingFilterExpression(List<String> relativePathPrefixes,
                                                                          Types.RecordType partitionFields,
                                                                          Expression expression) throws IOException {
    Expression boundedExpr = expression.accept(new BindVisitor(partitionFields, caseSensitive));
    List<String> selectedPartitionPaths = getPartitionPathWithPathPrefixes(relativePathPrefixes);

    // Can only prune partitions if the number of partition levels matches partition fields
    // Here we'll check the first selected partition to see whether the numbers match.
    if (hiveStylePartitioningEnabled && !selectedPartitionPaths.isEmpty()
        && getPathPartitionLevel(partitionFields, selectedPartitionPaths.get(0)) == partitionFields.fields().size()) {
      return selectedPartitionPaths.stream()
          .filter(p ->
              (boolean) boundedExpr.eval(extractPartitionValues(partitionFields, p, urlEncodePartitioningEnabled)))
          .collect(Collectors.toList());
    }

    return selectedPartitionPaths;
  }

  @Override
  public List<String> getPartitionPathWithPathPrefixes(List<String> relativePathPrefixes) throws IOException {
    // TODO: consider skipping this method for non-partitioned table and simplify the checks
    java.util.function.Predicate<String> relativePathPrefixesPredicate = HoodieTableMetadataUtil.relativePathPrefixPredicate(relativePathPrefixes);
    return getAllPartitionPaths().stream()
        .filter(relativePathPrefixesPredicate)
        .collect(Collectors.toList());
  }

  @Override
  public HoodieData<HoodieRecord<HoodieMetadataPayload>> getRecordsByKeyPrefixes(
      HoodieData<? extends RawKey> rawKeys,
      String partitionName,
      boolean shouldLoadInMemory) {
    // Apply key encoding
    List<String> sortedKeyPrefixes = new ArrayList<>(rawKeys.map(key -> key.encode()).collectAsList());
    // Sort the prefixes so that keys are looked up in order. Sort must come after encoding.
    // Sort by UTF-8 bytes to match the HFile order; the reader seeks forward without rewinding.
    sortedKeyPrefixes.sort(StringUtils.UTF8_LEXICOGRAPHIC_COMPARATOR);

    // NOTE: Since we partition records to a particular file-group by full key, we will have
    //       to scan all file-groups for all key-prefixes as each of these might contain some
    //       records matching the key-prefix
    List<FileSlice> partitionFileSlices = partitionFileSliceMap.computeIfAbsent(partitionName,
        k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient, getMetadataFileSystemView(), partitionName));
    checkState(!partitionFileSlices.isEmpty(), () -> "Number of file slices for partition " + partitionName + " should be > 0");

    return (shouldLoadInMemory ? HoodieListData.lazy(partitionFileSlices) :
        getEngineContext().parallelize(partitionFileSlices))
        .flatMap(
            (SerializableFunction<FileSlice, Iterator<HoodieRecord<HoodieMetadataPayload>>>) fileSlice ->
                readSliceAndFilterByKeysIntoList(partitionName, sortedKeyPrefixes, fileSlice,
                    metadataRecord -> {
                      HoodieMetadataPayload payload = new HoodieMetadataPayload(Option.of(metadataRecord));
                      String rowKey = payload.key != null ? payload.key : metadataRecord.get(KEY_FIELD_NAME).toString();
                      HoodieKey key = new HoodieKey(rowKey, partitionName);
                      return new HoodieAvroRecord<>(key, payload);
                    }, false))
        .filter(r -> !r.getData().isDeleted());
  }

  private static TreeSet<String> getDistinctSortedKeysForSingleSlice(HoodieData<String> keys) {
    List<String> keysList = keys.collectAsList();
    // Order by UTF-8 bytes to match the HFile order used for point lookups.
    TreeSet<String> sortedKeys = new TreeSet<>(StringUtils.UTF8_LEXICOGRAPHIC_COMPARATOR);
    sortedKeys.addAll(keysList);
    return sortedKeys;
  }

  /**
   * All keys to be looked up go through the following steps:
   * 1. [encode] escape/encode the key if needed
   * 2. [hash to file group] compute the hash of the key to
   * 3. [lookup within file groups] lookup the key in the file group
   * 4. the record is returned
   */
  private HoodieData<HoodieRecord<HoodieMetadataPayload>> lookupIndexRecords(HoodieData<String> keys, String partitionName, List<FileSlice> fileSlices,
                                                                             Option<String> dataTablePartition) {
    boolean isSecondaryIndex = MetadataPartitionType.fromPartitionPath(partitionName).equals(MetadataPartitionType.SECONDARY_INDEX);
    return lookupInFileSlices(keys, partitionName, fileSlices, dataTablePartition,
        (sortedKeys, fileSlice) -> lookupRecordsItr(partitionName, sortedKeys, fileSlice, !isSecondaryIndex));
  }

  /**
   * Looks the keys up in the file slices of a partition that hold them, as {@link #lookupIndexRecords}
   * does, with the given lookup of sorted keys in one file slice.
   */
  private <R> HoodieData<R> lookupInFileSlices(HoodieData<String> keys, String partitionName, List<FileSlice> fileSlices, Option<String> dataTablePartition,
                                               SerializableBiFunction<Collection<String>, FileSlice, ClosableIterator<R>> sliceLookup) {
    if (dataTablePartition.isPresent()) {
      // assume is partitioned rli if a data table partition name is provided
      // filter to only the files in the partition
      List<FileSlice> fileSlicesForDataPartition = fileSlices.stream()
          .filter(fileSlice -> HoodieTableMetadataUtil.getDataTablePartitionNameFromFileGroupName(fileSlice.getFileId()).equals(dataTablePartition.get()))
          .collect(Collectors.toList());
      // all keys will be from the same shard index so just calculate the first key and reduce partitionFileSlices to 1
      TreeSet<String> distinctSortedKeys = getDistinctSortedKeysForSingleSlice(keys);
      int fileGroupIndex = HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(distinctSortedKeys.stream().findFirst().get(), fileSlicesForDataPartition.size());
      return HoodieListData.lazy(sliceLookup.apply(distinctSortedKeys, fileSlicesForDataPartition.get(fileGroupIndex)));
    } else if (partitionName.equals(RECORD_INDEX.getPartitionPath()) && !fileSlices.isEmpty() && HoodieTableMetadataUtil.verifyRLIFile(fileSlices.get(0).getFileId(), true)) {
      if (keys.isEmpty()) {
        return HoodieListData.lazy(Collections.emptyList());
      }
      throw new IllegalArgumentException("File pruning with partitioned rli has not yet been implemented");
    }
    final int numFileSlices = fileSlices.size();
    if (numFileSlices == 1) {
      return HoodieListData.lazy(sliceLookup.apply(getDistinctSortedKeysForSingleSlice(keys), fileSlices.get(0)));
    }

    // For SI v2, there are 2 cases require different implementation:
    // SI write path concatenates secKey$recordKey, the secKey needs extracted for hashing;
    // SI read path gives secKey only, no need for secKey extraction.
    SerializableBiFunction<String, Integer, Integer> mappingFunction = HoodieTableMetadataUtil::mapRecordKeyToFileGroupIndex;
    keys = repartitioningIfNeeded(keys, partitionName, numFileSlices, mappingFunction);
    HoodiePairData<Integer, String> persistedInitialPairData = keys
        // Tag key with file group index
        .mapToPair(encodedKey -> {
          return new ImmutablePair<>(mappingFunction.apply(encodedKey, numFileSlices), encodedKey);
        });
    persistedInitialPairData.persist("MEMORY_AND_DISK_SER");
    dataCleanupManager.trackPersistedData(persistedInitialPairData);

    // Use the new processValuesOfTheSameShards API instead of explicit rangeBasedRepartitionForEachKey
    SerializableFunction<Iterator<String>, Iterator<R>> processFunction =
        sortedKeys -> {
          List<String> keysList = new ArrayList<>();
          // Decorate with sorted stream deduplication.
          try (ClosableSortedDedupingIterator<String> distinctSortedKeyIter = new ClosableSortedDedupingIterator<>(sortedKeys)) {
            if (!distinctSortedKeyIter.hasNext()) {
              return Collections.emptyIterator();
            }
            distinctSortedKeyIter.forEachRemaining(keysList::add);
          }
          // The shuffle above repartitions/sorts by String (UTF-16) order, but the HFile reader below
          // does a forward-only seek in UTF-8 byte order. Re-sort so the two agree.
          keysList.sort(StringUtils.UTF8_LEXICOGRAPHIC_COMPARATOR);
          FileSlice fileSlice = fileSlices.get(mappingFunction.apply(keysList.get(0), numFileSlices));
          return sliceLookup.apply(keysList, fileSlice);
        };
    List<Integer> keySpace = IntStream.range(0, numFileSlices).boxed().collect(Collectors.toList());
    return getEngineContext().mapGroupsByKey(persistedInitialPairData, processFunction, keySpace, true);
  }

  /**
   * Reads record keys from record-level index. Deleted records are filtered out.
   * <p>
   * If the Metadata Table is not enabled, an exception is thrown to distinguish this from the absence of the key.
   *
   * @param recordKeys List of mapping from keys to the record location.
   */
  @Override
  public HoodiePairData<String, HoodieRecordGlobalLocation> readRecordIndexLocationsWithKeys(HoodieData<String> recordKeys) {
    return readRecordIndexLocationsWithKeys(recordKeys, Option.empty());
  }

  @Override
  public HoodiePairData<String, HoodieRecordGlobalLocation> readRecordIndexLocationsWithKeys(HoodieData<String> recordKeys, Option<String> dataTablePartition) {
    // If record index is not initialized yet, we cannot return an empty result here unlike the code for reading from other
    // indexes. This is because results from this function are used for upserts and returning an empty result here would lead
    // to existing records being inserted again causing duplicates.
    // The caller is required to check for record index existence in MDT before calling this method.
    ValidationUtils.checkState(dataMetaClient.getTableConfig().isMetadataPartitionAvailable(RECORD_INDEX),
        "Record index is not initialized in MDT");

    return dataCleanupManager.ensureDataCleanupOnException(v -> {
      if (readsIndexEntriesFromStoredBytes()) {
        return lookUpRecordIndexLocations(recordKeys, dataTablePartition).mapToPair(location -> location);
      }
      // TODO [HUDI-9544]: Metric does not work for rdd based API due to lazy evaluation.
      HoodieData<RecordIndexRawKey> rawKeys = recordKeys.map(RecordIndexRawKey::new);
      return readIndexRecordsWithKeys(rawKeys, MetadataPartitionType.RECORD_INDEX.getPartitionPath(), dataTablePartition)
          .mapToPair((Pair<String, HoodieMetadataPayload> p) -> Pair.of(p.getLeft(), p.getRight().getRecordGlobalLocation()));
    });
  }

  /**
   * Opens a lookup of record keys in one file slice of the record index that returns the entry
   * of a key as its stored bytes. The slice is read as {@link #readRecordIndexLocationsWithKeys}
   * reads it: as of the latest completed instant of the metadata table, with the log blocks of
   * the valid instants.
   *
   * @param fileSlice a file slice of the record index, which holds the keys looked up.
   */
  public MetadataKeyedLookup openRecordIndexLookup(FileSlice fileSlice) {
    ValidationUtils.checkState(dataMetaClient.getTableConfig().isMetadataPartitionAvailable(RECORD_INDEX),
        "Record index is not initialized in MDT");
    ValidationUtils.checkArgument(RECORD_INDEX.getPartitionPath().equals(fileSlice.getPartitionPath()),
        () -> "Not a file slice of the record index: " + fileSlice.getFileGroupId());
    return openIndexLookup(fileSlice);
  }

  /**
   * Opens a lookup of keys in one file slice of an index partition of the metadata table that
   * returns the entries of the keys as their stored bytes. The slice is read as the record reader
   * of the index reads it: as of the latest completed instant of the metadata table, with the log
   * blocks of the valid instants.
   */
  public MetadataKeyedLookup openIndexLookup(FileSlice fileSlice) {
    ValidationUtils.checkArgument(!MetadataPartitionType.FILES.getPartitionPath().equals(fileSlice.getPartitionPath()),
        () -> "The entries of the files index merge with each other: " + fileSlice.getFileGroupId());
    String latestMetadataInstantTime = metadataMetaClient.getActiveTimeline().filterCompletedInstants().lastInstant()
        .map(HoodieInstant::requestedTime).orElse(SOLO_COMMIT_TIMESTAMP);
    Option<InstantRange> instantRange = Option.of(InstantRange.builder()
        .rangeType(InstantRange.RangeType.EXACT_MATCH)
        .explicitInstants(getValidInstantTimestamps()).build());
    return MetadataKeyedLookup.open(metadataMetaClient, fileSlice, latestMetadataInstantTime, instantRange,
        ConfigUtils.buildFileGroupReaderProperties(metadataConfig, false));
  }

  /**
   * Whether the entries of the index partitions are read from their stored bytes, as
   * {@link HoodieMetadataConfig#INDEX_READ_FROM_STORED_BYTES_ENABLE} asks, which needs the default
   * layout of the metadata table: the record reader reads one of the LSM layout with a reader of
   * its own.
   */
  public boolean readsIndexEntriesFromStoredBytes() {
    return metadataConfig.isIndexReadFromStoredBytesEnabled()
        && !LsmReaderUtils.shouldUseLsmReader(metadataMetaClient.getTableConfig(), HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE);
  }

  /**
   * Reads the entries whose keys start with the prefixes from every file slice of an index
   * partition, from their stored bytes, where {@link #getRecordsByKeyPrefixes} reads them as
   * records. The reader is given each key with its versions, and is created once per file slice.
   *
   * @param shouldLoadInMemory whether the file slices are read in this process, rather than by the engine.
   */
  public <R> HoodieData<R> readIndexEntriesByKeyPrefixes(HoodieData<? extends RawKey> rawKeys,
                                                         String partitionName,
                                                         boolean shouldLoadInMemory,
                                                         SerializableSupplier<MetadataKeyedLookup.KeyReader<R>> readerFactory) {
    List<String> sortedKeyPrefixes = new ArrayList<>(rawKeys.map(key -> key.encode()).collectAsList());
    sortedKeyPrefixes.sort(StringUtils.UTF8_LEXICOGRAPHIC_COMPARATOR);
    List<FileSlice> partitionFileSlices = partitionFileSliceMap.computeIfAbsent(partitionName,
        k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient, getMetadataFileSystemView(), partitionName));
    checkState(!partitionFileSlices.isEmpty(), () -> "Number of file slices for partition " + partitionName + " should be > 0");
    return (shouldLoadInMemory ? HoodieListData.lazy(partitionFileSlices) : getEngineContext().parallelize(partitionFileSlices))
        .flatMap((SerializableFunction<FileSlice, Iterator<R>>) fileSlice ->
            scanFileSlice(fileSlice, sortedKeyPrefixes, readerFactory.get()));
  }

  /**
   * What the reader makes of the keys of a file slice that start with the prefixes, which ascend in
   * UTF-8 byte order, read key by key as the results are consumed.
   */
  private <R> ClosableIterator<R> scanFileSlice(FileSlice fileSlice, Collection<String> sortedKeyPrefixes, MetadataKeyedLookup.KeyReader<R> reader) {
    if (sortedKeyPrefixes.isEmpty()) {
      return new EmptyIterator<>();
    }
    return openIndexLookup(fileSlice).scanPrefixes(sortedKeyPrefixes, reader);
  }

  /**
   * The locations of the record keys in the record index, looked up in the file slices that hold
   * them from the stored bytes of their entries.
   */
  private HoodieData<Pair<String, HoodieRecordGlobalLocation>> lookUpRecordIndexLocations(HoodieData<String> recordKeys, Option<String> dataTablePartition) {
    String partitionName = RECORD_INDEX.getPartitionPath();
    List<FileSlice> fileSlices = partitionFileSliceMap.computeIfAbsent(partitionName,
        k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient, getMetadataFileSystemView(), partitionName));
    checkState(!fileSlices.isEmpty(), "No file slices found for partition: " + partitionName);
    HoodieData<String> keys = recordKeys.map(RecordIndexRawKey::new).map(RecordIndexRawKey::encode);
    return lookupInFileSlices(keys, partitionName, fileSlices, dataTablePartition, this::lookUpRecordIndexLocations);
  }

  /**
   * The locations of the keys, which ascend in UTF-8 byte order, that a file slice of the record
   * index holds, looked up key by key as the results are consumed.
   */
  private ClosableIterator<Pair<String, HoodieRecordGlobalLocation>> lookUpRecordIndexLocations(Collection<String> sortedKeys, FileSlice fileSlice) {
    if (sortedKeys.isEmpty()) {
      return new EmptyIterator<>();
    }
    MetadataKeyedLookup lookup = openIndexLookup(fileSlice);
    Iterator<String> keys = sortedKeys.iterator();
    Map<HoodieSchema, RecordIndexValueDecoder> decoders = new IdentityHashMap<>();
    return lookup.results(locations -> {
      if (!keys.hasNext()) {
        return false;
      }
      String key = keys.next();
      if (lookup.seekTo(StringUtils.getUTF8Bytes(key))) {
        decoders.computeIfAbsent(lookup.getValueSchema(), RecordIndexValueDecoder::new).decode(
            lookup.getValueBytes(), lookup.getValueOffset(), lookup.getValueLength(),
            (partition, fileIdEncoding, fileIdHighBits, fileIdLowBits, fileIndex, fileId, instantTime) ->
                locations.add(Pair.of(key, HoodieTableMetadataUtil.getLocationFromRecordIndexInfo(partition.toString(), fileIdEncoding,
                    fileIdHighBits, fileIdLowBits, fileIndex, fileId.toString(), instantTime))));
      }
      return true;
    });
  }

  /**
   * Reads the bloom filters from the stored bytes of their entries, where the metadata table reads
   * its index entries so: the newest version of a key decides, as the payload of the index merges
   * them, and a filter that is deleted is not returned.
   */
  @Override
  public Map<Pair<String, String>, BloomFilter> getBloomFilters(List<Pair<String, String>> partitionNameFileNameList, String metadataPartitionName)
      throws HoodieMetadataException {
    if (!readsIndexEntriesFromStoredBytes() || partitionNameFileNameList.isEmpty()
        || !dataMetaClient.getTableConfig().getMetadataPartitions().contains(metadataPartitionName)) {
      return super.getBloomFilters(partitionNameFileNameList, metadataPartitionName);
    }
    HoodieTimer timer = HoodieTimer.start();
    Map<String, Pair<String, String>> fileToKeyMap = new HashMap<>();
    partitionNameFileNameList.forEach(partitionNameFileName -> fileToKeyMap.put(
        new BloomFilterIndexRawKey(partitionNameFileName.getLeft(), partitionNameFileName.getRight()).encode(), partitionNameFileName));
    List<FileSlice> fileSlices = partitionFileSliceMap.computeIfAbsent(metadataPartitionName,
        k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient, getMetadataFileSystemView(), metadataPartitionName));
    checkState(!fileSlices.isEmpty(), "No file slices found for partition: " + metadataPartitionName);
    HoodieData<Pair<String, BloomFilter>> bloomFilters = dataCleanupManager.ensureDataCleanupOnException(v ->
        lookupInFileSlices(HoodieListData.eager(new ArrayList<>(fileToKeyMap.keySet())), metadataPartitionName, fileSlices, Option.empty(),
            this::lookUpBloomFilters));
    Map<Pair<String, String>, BloomFilter> partitionFileToBloomFilterMap = new HashMap<>();
    try {
      bloomFilters.collectAsList().forEach(bloomFilter -> partitionFileToBloomFilterMap.put(fileToKeyMap.get(bloomFilter.getKey()), bloomFilter.getValue()));
      metrics.ifPresent(m -> m.updateMetrics(HoodieMetadataMetrics.LOOKUP_BLOOM_FILTERS_METADATA_STR, timer.endTimer()));
      metrics.ifPresent(m -> m.setMetric(HoodieMetadataMetrics.LOOKUP_BLOOM_FILTERS_FILE_COUNT_STR, fileToKeyMap.size()));
    } finally {
      bloomFilters.unpersistWithDependencies();
    }
    return partitionFileToBloomFilterMap;
  }

  /**
   * The bloom filters of the keys, which ascend in UTF-8 byte order, that a file slice of a bloom
   * filter index holds and has not deleted, looked up key by key as the results are consumed.
   */
  private ClosableIterator<Pair<String, BloomFilter>> lookUpBloomFilters(Collection<String> sortedKeys, FileSlice fileSlice) {
    if (sortedKeys.isEmpty()) {
      return new EmptyIterator<>();
    }
    MetadataKeyedLookup lookup = openIndexLookup(fileSlice);
    Iterator<String> keys = sortedKeys.iterator();
    Map<HoodieSchema, BloomFilterValueDecoder> decoders = new IdentityHashMap<>();
    return lookup.results(bloomFilters -> {
      if (!keys.hasNext()) {
        return false;
      }
      String key = keys.next();
      if (lookup.seekTo(StringUtils.getUTF8Bytes(key))
          && !decoders.computeIfAbsent(lookup.getValueSchema(), BloomFilterValueDecoder::new).decode(
              lookup.getValueBytes(), lookup.getValueOffset(), lookup.getValueLength(), (type, bloomFilter, isDeleted) -> {
                if (!isDeleted) {
                  bloomFilters.add(Pair.of(key, BloomFilterFactory.fromString(
                      new String(bloomFilter.array(), bloomFilter.arrayOffset() + bloomFilter.position(), bloomFilter.remaining(), StandardCharsets.UTF_8),
                      type.toString())));
                }
              })) {
        log.error("Meta index bloom filter missing for key {}", key);
      }
      return true;
    });
  }

  /**
   * Reads the keys of the secondary index entries a key is held under: the newest version of a key
   * decides, as the payload of the index merges them, and the key is held unless that version is a
   * delete.
   */
  private static MetadataKeyedLookup.KeyReader<String> secondaryIndexKeyReader() {
    return (lookup, keys) -> {
      if (!lookup.isDelete(0)) {
        keys.add(StringUtils.fromUTF8Bytes(lookup.getKeyBytes(), lookup.getKeyOffset(), lookup.getKeyLength()));
      }
    };
  }

  /** The keys of the secondary index entries of the secondary keys, read from their stored bytes in the file slices that hold them. */
  private HoodieData<String> readSecondaryIndexKeys(HoodieData<String> secondaryKeys, String partitionName) {
    List<FileSlice> fileSlices = partitionFileSliceMap.computeIfAbsent(partitionName,
        k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient, getMetadataFileSystemView(), partitionName));
    checkState(!fileSlices.isEmpty(), "No file slices found for partition: " + partitionName);
    HoodieData<String> keyPrefixes = secondaryKeys.map(SecondaryIndexPrefixRawKey::new).map(SecondaryIndexPrefixRawKey::encode);
    return lookupInFileSlices(keyPrefixes, partitionName, fileSlices, Option.empty(),
        (sortedKeyPrefixes, fileSlice) -> scanFileSlice(fileSlice, sortedKeyPrefixes, secondaryIndexKeyReader()));
  }

  @Override
  public HoodiePairData<String, HoodieRecordGlobalLocation> readRecordIndexLocations(
      SerializableFunctionUnchecked<List<FileSlice>, List<FileSlice>> fileSlicesFilter) {
    ValidationUtils.checkState(dataMetaClient.getTableConfig().isMetadataPartitionAvailable(RECORD_INDEX),
        "Record index is not initialized in MDT");

    return dataCleanupManager.ensureDataCleanupOnException(v -> {
      // Get all file slices for the record index partition
      List<FileSlice> fileSlices = partitionFileSliceMap.computeIfAbsent(
          RECORD_INDEX.getPartitionPath(),
          k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(
              metadataMetaClient, getMetadataFileSystemView(), RECORD_INDEX.getPartitionPath()));

      List<FileSlice> targetFileSlices = fileSlicesFilter.apply(fileSlices);
      if (targetFileSlices.isEmpty()) {
        return HoodieListPairData.eager(Collections.emptyList());
      }

      List<Supplier<ClosableIterator<HoodieRecord<HoodieMetadataPayload>>>> iteratorSuppliers =
          targetFileSlices.stream().map(targetFileSlice -> {
            return new Supplier<ClosableIterator<HoodieRecord<HoodieMetadataPayload>>>() {
              @Override
              public ClosableIterator<HoodieRecord<HoodieMetadataPayload>> get() {
                return scanRecordsItr(
                    targetFileSlice,
                    metadataRecord -> {
                      HoodieMetadataPayload payload = new HoodieMetadataPayload(Option.of(metadataRecord));
                      String rowKey = payload.key != null ? payload.key : metadataRecord.get(KEY_FIELD_NAME).toString();
                      HoodieKey hoodieKey = new HoodieKey(rowKey, RECORD_INDEX.getPartitionPath());
                      return new HoodieAvroRecord<>(hoodieKey, payload);
                    });
              }
            };
          }).collect(Collectors.toList());

      HoodieData<HoodieRecord<HoodieMetadataPayload>> allRecords =
          HoodieListData.lazy(new LazyConcatenatingIterator<>(iteratorSuppliers)).filter(r -> !r.getData().isDeleted());
      // Map records to key-location pairs
      return allRecords.mapToPair(record -> {
        String recordKey = record.getRecordKey();
        HoodieRecordGlobalLocation location = record.getData().getRecordGlobalLocation();
        return Pair.of(recordKey, location);
      });
    });
  }

  /**
   * Helper method to read all records from a file slice without key filtering
   */
  private ClosableIterator<HoodieRecord<HoodieMetadataPayload>> scanRecordsItr(
      FileSlice fileSlice,
      SerializableFunctionUnchecked<GenericRecord, HoodieRecord<HoodieMetadataPayload>> transformer) {
    // Read all records from the file slice without any key filtering
    // This bypasses the normal predicate building mechanism
    try {
      ClosableIterator<IndexedRecord> rawIterator = readSliceWithFilter(Predicates.alwaysTrue(), fileSlice);
      return new CloseableMappingIterator<>(rawIterator, record -> {
        GenericRecord metadataRecord = (GenericRecord) record;
        return transformer.apply(metadataRecord);
      });
    } catch (IOException e) {
      throw new HoodieIOException("Error reading all records from metadata table file slice", e);
    }
  }

  /**
   * Reads record keys from record-level index. Deleted records are filtered out.
   * <p>
   * If the Metadata Table is not enabled, an exception is thrown to distinguish this from the absence of the key.
   *
   * @param recordKeys List of locations of record for the record keys.
   */
  @Override
  public HoodieData<HoodieRecordGlobalLocation> readRecordIndexLocations(HoodieData<String> recordKeys) {
    // If record index is not initialized yet, we cannot return an empty result here unlike the code for reading from other
    // indexes. This is because results from this function are used for upserts and returning an empty result here would lead
    // to existing records being inserted again causing duplicates.
    // The caller is required to check for record index existence in MDT before calling this method.
    ValidationUtils.checkState(dataMetaClient.getTableConfig().isMetadataPartitionAvailable(RECORD_INDEX),
        "Record index is not initialized in MDT");

    return dataCleanupManager.ensureDataCleanupOnException(v -> {
      if (readsIndexEntriesFromStoredBytes()) {
        return lookUpRecordIndexLocations(recordKeys, Option.empty()).map(Pair::getValue);
      }
      HoodieData<RecordIndexRawKey> rawKeys = recordKeys.map(RecordIndexRawKey::new);
      return readIndexRecords(rawKeys, RECORD_INDEX.getPartitionPath(), Option.empty())
          .map(r -> r.getData().getRecordGlobalLocation());
    });
  }

  /**
   * Get record-location using secondary-index and record-index. Deleted records are filtered out.
   * <p>
   * If the Metadata Table is not enabled, an exception is thrown to distinguish this from the absence of the key.
   *
   * @param secondaryKeys The list of secondary keys to read
   */
  @Override
  public HoodiePairData<String, HoodieRecordGlobalLocation> readSecondaryIndexLocationsWithKeys(HoodieData<String> secondaryKeys, String partitionName) {
    HoodieIndexVersion indexVersion = existingIndexVersionOrDefault(partitionName, dataMetaClient);

    return dataCleanupManager.ensureDataCleanupOnException(v -> {
      if (indexVersion.equals(HoodieIndexVersion.V1)) {
        return readSecondaryIndexLocationsWithKeysV1(secondaryKeys, partitionName);
      } else if (indexVersion.equals(HoodieIndexVersion.V2)) {
        return readSecondaryIndexLocationsWithKeysV2(secondaryKeys, partitionName);
      } else {
        throw new IllegalArgumentException("readSecondaryIndex does not support index with version " + indexVersion);
      }
    });
  }

  /**
   * Get record-location using secondary-index and record-index. Deleted records are filtered out.
   * <p>
   * If the Metadata Table is not enabled, an exception is thrown to distinguish this from the absence of the key.
   *
   * @param secondaryKeys The list of secondary keys to read
   */
  @Override
  public HoodieData<HoodieRecordGlobalLocation> readSecondaryIndexLocations(HoodieData<String> secondaryKeys, String partitionName) {
    HoodieIndexVersion indexVersion = existingIndexVersionOrDefault(partitionName, dataMetaClient);

    return dataCleanupManager.ensureDataCleanupOnException(v -> {
      if (indexVersion.equals(HoodieIndexVersion.V1)) {
        return readSecondaryIndexLocationsWithKeysV1(secondaryKeys, partitionName).values();
      } else if (indexVersion.equals(HoodieIndexVersion.V2)) {
        return readRecordIndexLocations(readSecondaryIndexDataTableRecordKeysV2(secondaryKeys, partitionName));
      } else {
        throw new IllegalArgumentException("readSecondaryIndexResult does not support index with version " + indexVersion);
      }
    });
  }

  @Override
  public HoodiePairData<String, HoodieMetadataPayload> readIndexRecordsWithKeys(
      HoodieData<? extends RawKey> rawKeys, String partitionName) {
    return readIndexRecordsWithKeys(rawKeys, partitionName, Option.empty());
  }

  @Override
  public HoodiePairData<String, HoodieMetadataPayload> readIndexRecordsWithKeys(
      HoodieData<? extends RawKey> rawKeys, String partitionName, Option<String> dataTablePartition) {
    return readIndexRecords(rawKeys, partitionName, dataTablePartition)
        .mapToPair(record -> Pair.of(record.getRecordKey(), record.getData()));
  }

  public HoodieData<String> readSecondaryIndexDataTableRecordKeysV2(HoodieData<String> secondaryKeys, String partitionName) {
    return dataCleanupManager.ensureDataCleanupOnException(v -> {
      if (readsIndexEntriesFromStoredBytes()) {
        return readSecondaryIndexKeys(secondaryKeys, partitionName).map(SecondaryIndexKeyUtils::getRecordKeyFromSecondaryIndexKey);
      }
      HoodieData<SecondaryIndexPrefixRawKey> rawKeys = secondaryKeys.map(SecondaryIndexPrefixRawKey::new);
      return readIndexRecordsWithKeys(rawKeys, partitionName, Option.empty())
            .map(hoodieRecord -> SecondaryIndexKeyUtils.getRecordKeyFromSecondaryIndexKey(hoodieRecord.getLeft()));
    });
  }

  private HoodiePairData<String, HoodieRecordGlobalLocation> readSecondaryIndexLocationsWithKeysV2(HoodieData<String> secondaryKeys, String partitionName) {
    return readRecordIndexLocationsWithKeys(readSecondaryIndexDataTableRecordKeysV2(secondaryKeys, partitionName));
  }

  private HoodiePairData<String, HoodieRecordGlobalLocation> readSecondaryIndexLocationsWithKeysV1(HoodieData<String> secondaryKeys, String partitionName) {
    // For secondary index v1 we keep the old implementation.
    ValidationUtils.checkState(secondaryKeys instanceof HoodieListData, "readSecondaryIndex only support HoodieListData at the moment");
    ValidationUtils.checkState(dataMetaClient.getTableConfig().isMetadataPartitionAvailable(RECORD_INDEX),
        "Record index is not initialized in MDT");
    ValidationUtils.checkState(
        dataMetaClient.getTableConfig().getMetadataPartitions().contains(partitionName),
        () -> "Secondary index is not initialized in MDT for: " + partitionName);
    // Fetch secondary-index records
    HoodiePairData<String, String> pairedData = readSecondaryIndexDataTableRecordKeysWithKeys(HoodieListData.eager(secondaryKeys.collectAsList()), partitionName);
    List<String> recordKeys = pairedData.map(Pair::getValue).collectAsList();
    return readRecordIndexLocationsWithKeys(HoodieListData.eager(recordKeys));
  }

  protected HoodieData<HoodieRecord<HoodieMetadataPayload>> readIndexRecords(HoodieData<? extends RawKey> rawKeys,
                                                                             String partitionName,
                                                                             Option<String> dataTablePartition) {
    List<FileSlice> fileSlices = partitionFileSliceMap.computeIfAbsent(partitionName,
        k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient, getMetadataFileSystemView(), partitionName));
    checkState(!fileSlices.isEmpty(), "No file slices found for partition: " + partitionName);

    // Convert RawKey to String using encode()
    HoodieData<String> keys = rawKeys.map(key -> key.encode());
    return lookupIndexRecords(keys, partitionName, fileSlices, dataTablePartition);
  }

  // When testing we noticed that the parallelism can be very low which hurts the performance. so we should start with a reasonable
  // level of parallelism in that case.
  private HoodieData<String> repartitioningIfNeeded(
      HoodieData<String> keys, String partitionName, int numFileSlices, SerializableBiFunction<String, Integer, Integer> mappingFunction) {
    if (keys instanceof HoodieListData) {
      int parallelism;
      parallelism = (int) keys.map(k -> mappingFunction.apply(k, numFileSlices)).distinct().count();
      // In case of empty lookup set, we should avoid RDD with 0 partitions.
      parallelism = Math.max(parallelism, 1);
      log.info("Repartitioning keys for partition {} from list data with parallelism: {}", partitionName, parallelism);
      keys = getEngineContext().parallelize(keys.collectAsList(), parallelism);
    } else if (keys.getNumPartitions() < metadataConfig.getRepartitionMinPartitionsThreshold()) {
      log.info("Repartitioning keys for partition {} to {} partitions", partitionName, metadataConfig.getRepartitionDefaultPartitions());
      keys = keys.repartition(metadataConfig.getRepartitionDefaultPartitions());
    }
    return keys;
  }

  private ClosableIterator<IndexedRecord> readSliceWithFilter(Predicate predicate, FileSlice fileSlice) throws IOException {
    Option<HoodieInstant> latestMetadataInstant =
        metadataMetaClient.getActiveTimeline().filterCompletedInstants().lastInstant();
    String latestMetadataInstantTime =
        latestMetadataInstant.map(HoodieInstant::requestedTime).orElse(SOLO_COMMIT_TIMESTAMP);
    // Only those log files which have a corresponding completed instant on the dataset should be read
    // This is because the metadata table is updated before the dataset instants are committed.
    Set<String> validInstantTimestamps = getValidInstantTimestamps();
    Option<InstantRange> instantRange = Option.of(InstantRange.builder()
        .rangeType(InstantRange.RangeType.EXACT_MATCH)
        .explicitInstants(validInstantTimestamps).build());

    // If reuse is enabled and full scan is allowed for the partition, we can reuse the file readers for base files and the reader context for the log files.
    boolean shouldReuse = reuse && isFullScanAllowedForPartition(fileSlice.getPartitionPath());
    boolean useLsmReader = !shouldReuse
        && LsmReaderUtils.shouldUseLsmReader(
            metadataMetaClient.getTableConfig(), HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE);
    Map<StoragePath, HoodieAvroFileReader> baseFileReaders = Collections.emptyMap();
    ReusableFileGroupRecordBufferLoader<IndexedRecord> recordBufferLoader = null;
    TypedProperties fileGroupReaderProps = ConfigUtils.buildFileGroupReaderProperties(metadataConfig, shouldReuse);
    if (shouldReuse) {
      Pair<HoodieAvroFileReader, ReusableFileGroupRecordBufferLoader<IndexedRecord>> readers =
          getReusableFileReaders().computeIfAbsent(fileSlice.getFileGroupId(), fgId -> {
            try {
              HoodieAvroFileReader baseFileReader = null;
              if (fileSlice.getBaseFile().isPresent()) {
                HoodieConfig fileGroupReaderConfig = new HoodieConfig(fileGroupReaderProps);
                baseFileReader = (HoodieAvroFileReader) HoodieIOFactory.getIOFactory(getStorage()).getReaderFactory(HoodieRecord.HoodieRecordType.AVRO)
                    .getFileReader(fileGroupReaderConfig, fileSlice.getBaseFile().get().getPathInfo(), metadataMetaClient.getTableConfig().getBaseFileFormat(), Option.empty());
              }
              return Pair.of(baseFileReader, buildReusableRecordBufferLoader(fileSlice, latestMetadataInstantTime, instantRange));
            } catch (IOException ex) {
              throw new HoodieIOException("Error opening readers for metadata table partition " + fileSlice.getPartitionPath(), ex);
            }
          });
      if (fileSlice.getBaseFile().isPresent()) {
        baseFileReaders = Collections.singletonMap(fileSlice.getBaseFile().get().getStoragePath(), readers.getLeft());
      }

      ValidationUtils.checkArgument(predicate instanceof Predicates.In, "For Metadata Table Reuse, key filter should be based on full keys");
      recordBufferLoader = readers.getRight();
    }

    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(
        storageConf,
        metadataMetaClient.getTableConfig(),
        instantRange,
        Option.of(predicate),
        baseFileReaders,
        fileGroupReaderProps);

    if (useLsmReader) {
      return HoodieLsmFileGroupReader.<IndexedRecord>builder()
          .withReaderContext(readerContext)
          .withHoodieTableMetaClient(metadataMetaClient)
          .withLatestCommitTime(latestMetadataInstantTime)
          .withBaseFileOption(fileSlice.getBaseFile())
          .withLogFiles(fileSlice.getLogFiles())
          .withPartitionPath(fileSlice.getPartitionPath())
          .withDataSchema(SCHEMA)
          .withRequestedSchema(SCHEMA)
          .withProps(fileGroupReaderProps)
          .build()
          .getClosableIterator();
    } else {
      return HoodieFileGroupReader.<IndexedRecord>builder()
          .withReaderContext(readerContext)
          .withHoodieTableMetaClient(metadataMetaClient)
          .withLatestCommitTime(latestMetadataInstantTime)
          .withBaseFileOption(fileSlice.getBaseFile())
          .withLogFiles(fileSlice.getLogFiles())
          .withPartitionPath(fileSlice.getPartitionPath())
          .withDataSchema(SCHEMA)
          .withRequestedSchema(SCHEMA)
          .withProps(fileGroupReaderProps)
          .withRecordBufferLoader(recordBufferLoader)
          .build()
          .getClosableIterator();
    }
  }

  private ReusableFileGroupRecordBufferLoader<IndexedRecord> buildReusableRecordBufferLoader(FileSlice fileSlice, String latestMetadataInstantTime,
                                                                                             Option<InstantRange> instantRangeOption) {
    // initialize without any filters
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(
        storageConf,
        metadataMetaClient.getTableConfig(),
        instantRangeOption,
        Option.empty(),
        ConfigUtils.buildFileGroupReaderProperties(metadataConfig, true));
    readerContext.initRecordMerger(metadataConfig.getProps());
    readerContext.setHasBootstrapBaseFile(false);
    readerContext.setHasLogFiles(fileSlice.hasLogFiles());
    readerContext.setSchemaHandler(new FileGroupReaderSchemaHandler<>(readerContext, SCHEMA, SCHEMA, Option.empty(),
        metadataConfig.getProps(), metadataMetaClient));
    readerContext.setShouldMergeUseRecordPosition(false);
    readerContext.setLatestCommitTime(latestMetadataInstantTime);
    return FileGroupRecordBufferLoader.createReusable(readerContext);
  }

  private ClosableIterator<Pair<String, HoodieRecord<HoodieMetadataPayload>>> readSliceAndFilterByKeys(String partitionName,
                                                                                                       List<String> sortedKeys,
                                                                                                       FileSlice fileSlice) {
    boolean isSecondaryIndex = MetadataPartitionType.fromPartitionPath(partitionName).equals(MetadataPartitionType.SECONDARY_INDEX);
    return new CloseableFilterIterator<>(
        readSliceAndFilterByKeysIntoList(partitionName, sortedKeys, fileSlice, metadataRecord -> {
          HoodieMetadataPayload payload = new HoodieMetadataPayload(Option.of(metadataRecord));
          String rowKey = payload.key != null ? payload.key : metadataRecord.get(KEY_FIELD_NAME).toString();
          HoodieKey hoodieKey = new HoodieKey(rowKey, partitionName);
          return Pair.of(rowKey, new HoodieAvroRecord<>(hoodieKey, payload));
        }, !isSecondaryIndex),
        p -> !p.getValue().getData().isDeleted());
  }

  private ClosableIterator<HoodieRecord<HoodieMetadataPayload>> lookupRecordsItr(String partitionName,
                                                                                 Collection<String> keys,
                                                                                 FileSlice fileSlice,
                                                                                 boolean isFullKey) {
    return new CloseableFilterIterator<>(
      readSliceAndFilterByKeysIntoList(partitionName, keys, fileSlice, metadataRecord -> {
        HoodieMetadataPayload payload = new HoodieMetadataPayload(Option.of(metadataRecord));
        return new HoodieAvroRecord<>(new HoodieKey(payload.key, partitionName), payload);
      }, isFullKey),
        r -> !r.getData().isDeleted());
  }

  /**
   * Lookup records and produce a lazy iterator of mapped HoodieRecords.
   * @param isFullKey If true, perform exact key match. If false, perform prefix match.
   */
  private <T> ClosableIterator<T> readSliceAndFilterByKeysIntoList(String partitionName,
                                                                   Collection<String> sortedKeys,
                                                                   FileSlice fileSlice,
                                                                   SerializableFunctionUnchecked<GenericRecord, T> transformer,
                                                                   boolean isFullKey) {
    // If no keys to lookup, we must return early, otherwise, the hfile lookup will return all records.
    if (sortedKeys.isEmpty()) {
      return new EmptyIterator<>();
    }
    try {
      Predicate predicate = buildPredicate(partitionName, sortedKeys, isFullKey);
      ClosableIterator<IndexedRecord> rawIterator = readSliceWithFilter(predicate, fileSlice);

      return new CloseableMappingIterator<>(rawIterator, record -> {
        GenericRecord metadataRecord = (GenericRecord) record;
        return transformer.apply(metadataRecord);
      });
    } catch (IOException e) {
      throw new HoodieIOException("Error merging records from metadata table for " + sortedKeys.size() + " keys", e);
    }
  }

  /**
   * Builds a predicate for querying metadata partitions based on the partition type and lookup strategy.
   *
   * Secondary index partitions are treated as a special case where the isFullKey parameter is ignored.
   * This is because secondary index lookups are neither pure prefix lookups nor full key lookups,
   * but rather use a customized key format: {secondary_key}+${record_key}. The lookup always uses
   * prefix matching to find all record keys associated with a given secondary key value.
   *
   * @param partitionName The name of the metadata partition
   * @param sortedKeys The list of keys to search for
   * @param isFullKey Whether to perform exact key matching (ignored for secondary index partitions)
   * @return A predicate for filtering records
   */
  static Predicate buildPredicate(String partitionName, Collection<String> sortedKeys, boolean isFullKey) {
    if (isFullKey) {
      ValidationUtils.checkArgument(
          !MetadataPartitionType.fromPartitionPath(partitionName).equals(MetadataPartitionType.SECONDARY_INDEX),
          "Secondary index should never use full-key lookup");
      // For non-secondary index with full key matching
      return Predicates.in(null, sortedKeys.stream()
          .map(Literal::from)
          .collect(Collectors.toList()));
    } else {
      // For non-secondary index with prefix matching
      return Predicates.startsWithAny(null, sortedKeys.stream()
          .map(Literal::from)
          .collect(Collectors.toList()));
    }
  }

  private Set<String> getValidInstantTimestamps() {
    if (validInstantTimestamps == null) {
      validInstantTimestamps = HoodieTableMetadataUtil.getValidInstantTimestamps(dataMetaClient, metadataMetaClient);
    }
    return validInstantTimestamps;
  }

  // NOTE: We're allowing eager full-scan of the log-files only for "files" partition.
  //       Other partitions (like "column_stats", "bloom_filters") will have to be fetched
  //       t/h point-lookups
  private boolean isFullScanAllowedForPartition(String partitionName) {
    switch (partitionName) {
      case PARTITION_NAME_FILES:
        return DEFAULT_METADATA_ENABLE_FULL_SCAN_LOG_FILES;

      case PARTITION_NAME_COLUMN_STATS:
      case PARTITION_NAME_BLOOM_FILTERS:
      default:
        return false;
    }
  }

  @Override
  public void close() {
    partitionFileSliceMap.clear();
    partitionedRLIFileSliceMap.clear();
    if (this.metadataFileSystemView != null) {
      this.metadataFileSystemView.close();
      this.metadataFileSystemView = null;
    }
    closeReusableReaders();
  }

  /**
   * Close and clear all the partitions readers.
   */
  private void closeReusableReaders() {
    if (reuse) {
      getReusableFileReaders().values().forEach(pair -> {
        if (pair.getLeft() != null) {
          // Close the base file reader
          pair.getLeft().close();
        }
        if (pair.getRight() != null) {
          // Close the file group record buffer
          pair.getRight().close();
        }
      });
      getReusableFileReaders().clear();
    }
  }

  public boolean enabled() {
    return isMetadataTableInitialized;
  }

  public HoodieTableFileSystemView getMetadataFileSystemView() {
    if (metadataFileSystemView == null) {
      metadataFileSystemView = getFileSystemViewForMetadataTable(metadataMetaClient);
    }
    return metadataFileSystemView;
  }

  public Map<String, String> stats() {
    MetadataPartitionType[] metadataPartitionTypes = MetadataPartitionType.getValidValues(metadataMetaClient.getTableConfig().getTableVersion());
    Set<String> allMetadataPartitionPaths = Arrays.stream(metadataPartitionTypes).map(MetadataPartitionType::getPartitionPath).collect(Collectors.toSet());
    return HoodieMetadataMetrics.getStats(true, metadataMetaClient, this, allMetadataPartitionPaths);
  }

  @Override
  public Option<String> getSyncedInstantTime() {
    if (metadataMetaClient != null) {
      Option<HoodieInstant> latestInstant = metadataMetaClient.getActiveTimeline().getDeltaCommitTimeline().filterCompletedInstants().lastInstant();
      if (latestInstant.isPresent()) {
        return Option.of(latestInstant.get().requestedTime());
      }
    }
    return Option.empty();
  }

  @Override
  public Option<String> getLatestCompactionTime() {
    if (metadataMetaClient != null) {
      Option<HoodieInstant> latestCompaction = metadataMetaClient.getActiveTimeline().getCommitAndReplaceTimeline().filterCompletedInstants().lastInstant();
      if (latestCompaction.isPresent()) {
        return Option.of(latestCompaction.get().requestedTime());
      }
    }
    return Option.empty();
  }

  @Override
  public void reset() {
    initIfNeeded();
    dataMetaClient.reloadActiveTimeline();
    if (metadataMetaClient != null) {
      metadataMetaClient.reloadActiveTimeline();
      if (metadataFileSystemView != null) {
        metadataFileSystemView.close();
      }
      metadataFileSystemView = null;
    }
    validInstantTimestamps = null;
    partitionFileSliceMap.clear();
    partitionedRLIFileSliceMap.clear();
    closeReusableReaders();
  }

  public List<FileSlice> getFilegroupsForPartition(MetadataPartitionType partition) {
    partitionFileSliceMap.computeIfAbsent(partition.getPartitionPath(),
        k -> HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadataMetaClient,
            getMetadataFileSystemView(), partition.getPartitionPath()));
    return partitionFileSliceMap.get(partition.getPartitionPath());
  }

  @Override
  public int getNumFileGroupsForPartition(MetadataPartitionType partition) {
    return getFilegroupsForPartition(partition).size();
  }

  @Override
  public Map<String, List<FileSlice>> getBucketizedFileGroupsForPartitionedRLI(MetadataPartitionType partition) {
    if (!partition.equals(RECORD_INDEX)) {
      throw new IllegalArgumentException("This method should only be used by RLI");
    }
    if (partitionedRLIFileSliceMap.isEmpty()) {
      List<FileSlice> fileSlices = getFilegroupsForPartition(partition);
      if (fileSlices.isEmpty()) {
        return Collections.emptyMap();
      }
      if (HoodieTableMetadataUtil.verifyRLIFile(fileSlices.get(0).getFileId(), false)) {
        throw new IllegalArgumentException("This method should only be used with partitioned RLI");
      }
      fileSlices.forEach(s -> partitionedRLIFileSliceMap.computeIfAbsent(HoodieTableMetadataUtil.getDataTablePartitionNameFromFileGroupName(s.getFileId()), x -> new ArrayList<>()).add(s));
    }
    return partitionedRLIFileSliceMap;
  }

  @Override
  public Map<Pair<String, StoragePath>, List<StoragePathInfo>> listPartitions(List<Pair<String, StoragePath>> partitionPathList) throws IOException {
    Map<String, Pair<String, StoragePath>> absoluteToPairMap = partitionPathList.stream()
        .collect(Collectors.toMap(
            pair -> pair.getRight().toString(),
            Function.identity()
        ));
    return getAllFilesInPartitions(
        partitionPathList.stream().map(pair -> pair.getRight().toString()).collect(Collectors.toList()))
        .entrySet().stream().collect(Collectors.toMap(
            entry -> absoluteToPairMap.get(entry.getKey()),
            Map.Entry::getValue
        ));
  }

  @Override
  public HoodiePairData<String, String> readSecondaryIndexDataTableRecordKeysWithKeys(HoodieData<String> secondaryKeys, String partitionName) {
    HoodieIndexVersion indexVersion = existingIndexVersionOrDefault(partitionName, dataMetaClient);

    return dataCleanupManager.ensureDataCleanupOnException(v -> {
      if (indexVersion.equals(HoodieIndexVersion.V1)) {
        return readSecondaryIndexDataTableRecordKeysWithKeysV1(secondaryKeys, partitionName);
      } else if (indexVersion.equals(HoodieIndexVersion.V2)) {
        return readSecondaryIndexDataTableRecordKeysWithKeysV2(secondaryKeys, partitionName);
      } else {
        throw new IllegalArgumentException("getSecondaryIndexRecords does not support index with version " + indexVersion);
      }
    });
  }

  private HoodiePairData<String, String> readSecondaryIndexDataTableRecordKeysWithKeysV1(HoodieData<String> keys, String partitionName) {
    if (keys.isEmpty()) {
      return HoodieListPairData.eager(Collections.emptyList());
    }

    HoodieData<SecondaryIndexPrefixRawKey> rawKeys = keys.map(SecondaryIndexPrefixRawKey::new);
    if (readsIndexEntriesFromStoredBytes()) {
      return readIndexEntriesByKeyPrefixes(rawKeys, partitionName, false, HoodieBackedTableMetadata::secondaryIndexKeyReader)
          .mapToPair(SecondaryIndexKeyUtils::getSecondaryKeyRecordKeyPair);
    }
    return getRecordsByKeyPrefixes(rawKeys, partitionName, false)
        .mapToPair(hoodieRecord -> SecondaryIndexKeyUtils.getSecondaryKeyRecordKeyPair(hoodieRecord.getRecordKey()));
  }

  private HoodiePairData<String, String> readSecondaryIndexDataTableRecordKeysWithKeysV2(HoodieData<String> secondaryKeys, String partitionName) {
    if (secondaryKeys.isEmpty()) {
      return HoodieListPairData.eager(Collections.emptyList());
    }

    if (readsIndexEntriesFromStoredBytes()) {
      return readSecondaryIndexKeys(secondaryKeys, partitionName).mapToPair(SecondaryIndexKeyUtils::getSecondaryKeyRecordKeyPair);
    }
    HoodieData<SecondaryIndexPrefixRawKey> rawKeys = secondaryKeys.map(SecondaryIndexPrefixRawKey::new);
    return readIndexRecords(rawKeys, partitionName, Option.empty())
        .mapToPair(hoodieRecord -> SecondaryIndexKeyUtils.getSecondaryKeyRecordKeyPair(hoodieRecord.getRecordKey()));
  }

}
