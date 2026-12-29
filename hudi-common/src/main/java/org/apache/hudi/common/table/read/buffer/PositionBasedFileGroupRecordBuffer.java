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

package org.apache.hudi.common.table.read.buffer;

import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaCache;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.PartialUpdateMode;
import org.apache.hudi.common.table.log.KeySpec;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.read.BatchSupport;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.BufferedRecordMergerFactory;
import org.apache.hudi.common.table.read.BufferedRecords;
import org.apache.hudi.common.table.read.UpdateProcessor;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.OrderingValues;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieKeyException;

import lombok.extern.slf4j.Slf4j;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/**
 * A buffer that is used to store log records by {@link org.apache.hudi.common.table.log.HoodieMergedLogRecordReader}
 * by calling the {@link #processDataBlock} and {@link #processDeleteBlock} methods into record position based map.
 * Here the position means that record position in the base file. The records from the base file is accessed from an iterator object. These records are merged when the
 * {@link #hasNext} method is called.
 */
@Slf4j
public class PositionBasedFileGroupRecordBuffer<T> extends KeyBasedFileGroupRecordBuffer<T> {

  private static final String ROW_INDEX_COLUMN_NAME = "row_index";
  public static final String ROW_INDEX_TEMPORARY_COLUMN_NAME = "_tmp_metadata_" + ROW_INDEX_COLUMN_NAME;

  /**
   * Reader property: under commit-time ordering, take a delete block's positions from its header without reading
   * its content. The deletes then carry no record key until a fallback to key-based merging reads the content, so
   * it is ignored when the reader emits deletes, reports updates to a callback or returns the records of
   * {@code HoodieFileGroupReader#getLogRecordsOnly}, which need those keys.
   */
  public static final String SKIP_DELETE_BLOCK_CONTENT = "hoodie.merge.record.positions.skip.delete.content";
  protected final String baseFileInstantTime;
  private final boolean skipDeleteBlockContent;
  // Delete blocks whose positions were taken from the header, read for their record keys on a fallback to key-based merging
  private final List<HoodieDeleteBlock> skippedDeleteBlocks = new ArrayList<>();
  private long nextRecordPosition = 0L;
  private boolean needToDoHybridStrategy = false;
  // Positions buffered by the log scan, built on the first base record. Most base records have no log record, so
  // this saves each of them a boxed lookup into the record map.
  private Roaring64NavigableMap bufferedPositions;

  public PositionBasedFileGroupRecordBuffer(HoodieReaderContext<T> readerContext,
                                            RecordMergeMode recordMergeMode,
                                            Option<PartialUpdateMode> partialUpdateModeOpt,
                                            String baseFileInstantTime,
                                            TypedProperties props,
                                            List<String> orderingFieldNames,
                                            UpdateProcessor<T> updateProcessor) {
    super(readerContext, recordMergeMode, partialUpdateModeOpt, props, orderingFieldNames, updateProcessor);
    this.baseFileInstantTime = baseFileInstantTime;
    this.skipDeleteBlockContent = recordMergeMode == RecordMergeMode.COMMIT_TIME_ORDERING
        && props.getBoolean(SKIP_DELETE_BLOCK_CONTENT, false)
        && !updateProcessor.readsDeleteKeys();
  }

  /**
   * @deprecated the meta client is not used; use the constructor without it.
   */
  @Deprecated
  public PositionBasedFileGroupRecordBuffer(HoodieReaderContext<T> readerContext,
                                            HoodieTableMetaClient hoodieTableMetaClient,
                                            RecordMergeMode recordMergeMode,
                                            Option<PartialUpdateMode> partialUpdateModeOpt,
                                            String baseFileInstantTime,
                                            TypedProperties props,
                                            List<String> orderingFieldNames,
                                            UpdateProcessor<T> updateProcessor) {
    this(readerContext, recordMergeMode, partialUpdateModeOpt, baseFileInstantTime, props, orderingFieldNames, updateProcessor);
  }

  @Override
  public BufferType getBufferType() {
    return readerContext.getShouldMergeUseRecordPosition() ? BufferType.POSITION_BASED_MERGE : super.getBufferType();
  }

  @Override
  public void processDataBlock(HoodieDataBlock dataBlock, Option<KeySpec> keySpecOpt) throws IOException {
    if (!readerContext.getShouldMergeUseRecordPosition()) {
      super.processDataBlock(dataBlock, keySpecOpt);
      return;
    }
    // Extract positions from data block.
    List<Long> recordPositions = extractRecordPositions(dataBlock, baseFileInstantTime);
    if (recordPositions == null) {
      log.debug("Falling back to key based merge for data block");
      fallbackToKeyBasedBuffer();
      super.processDataBlock(dataBlock, keySpecOpt);
      return;
    }
    // Prepare key filters.
    Set<String> keys = new HashSet<>();
    boolean isFullKey = true;
    if (keySpecOpt.isPresent()) {
      if (!keySpecOpt.get().getKeys().isEmpty()) {
        keys = new HashSet<>(keySpecOpt.get().getKeys());
      }
      isFullKey = keySpecOpt.get().isFullKey();
    }

    if (dataBlock.containsPartialUpdates() && !enablePartialMerging) {
      // When a data block contains partial updates, subsequent record merging must always use
      // partial merging.
      enablePartialMerging = true;
      bufferedRecordMerger = BufferedRecordMergerFactory.create(
          readerContext,
          recordMergeMode,
          true,
          recordMerger,
          readerSchema,
          payloadClasses,
          props,
          partialUpdateModeOpt);
    }

    Pair<Function<T, T>, HoodieSchema> schemaTransformer = getSchemaTransformerWithEvolvedSchema(dataBlock);

    HoodieSchema schema = HoodieSchemaCache.intern(schemaTransformer.getRight());

    // TODO: Return an iterator that can generate sequence number with the record.
    //       Then we can hide this logic into data block.
    try (ClosableIterator<T> recordIterator = dataBlock.getEngineRecordIterator(readerContext)) {
      int recordIndex = 0;
      while (recordIterator.hasNext()) {
        T nextRecord = recordIterator.next();

        // Skip a record if it is not contained in the specified keys.
        if (shouldSkip(nextRecord, isFullKey, keys, dataBlock.getSchema())) {
          recordIndex++;
          continue;
        }

        long recordPosition = recordPositions.get(recordIndex++);
        T transformedNextRecord = schemaTransformer.getLeft().apply(nextRecord);
        boolean isDelete = readerContext.getRecordContext().isDeleteRecord(transformedNextRecord, deleteContext);
        BufferedRecord<T> bufferedRecord = BufferedRecords.fromEngineRecord(transformedNextRecord, schema, readerContext.getRecordContext(), orderingFieldNames, isDelete);
        processNextDataRecord(bufferedRecord, recordPosition);
      }
      if (recordIndex != recordPositions.size()) {
        throw new HoodieException(String.format(
            "Data block yields %d records but its header has %d record positions. Position based "
                + "merging pairs records with positions by index, so records must not be dropped from "
                + "log file reads (e.g. by filter pushdown into the scan).",
            recordIndex, recordPositions.size()));
      }
    }
  }

  private void fallbackToKeyBasedBuffer() throws IOException {
    readerContext.setShouldMergeUseRecordPosition(false);
    // Give the deletes taken from a header the record keys from the block content, newest block first, so they
    // fall back like the deletes read from the content
    for (int i = skippedDeleteBlocks.size() - 1; i >= 0; i--) {
      HoodieDeleteBlock deleteBlock = skippedDeleteBlocks.get(i);
      List<Long> recordPositions = deleteBlock.getRecordPositionList();
      List<BufferedRecord<T>> deleteRecords = deleteBlock.getRecordsToDelete(readerContext);
      if (deleteRecords.size() != recordPositions.size()) {
        throw new HoodieException(String.format(
            "Delete block yields %d records but its header has %d record positions.", deleteRecords.size(), recordPositions.size()));
      }
      for (int j = 0; j < recordPositions.size(); j++) {
        BufferedRecord<T> entry = records.get(recordPositions.get(j));
        if (entry != null && entry.isDelete() && entry.getRecordKey() == null) {
          records.put(recordPositions.get(j), deleteRecords.get(j));
        }
      }
    }
    skippedDeleteBlocks.clear();
    //need to make a copy of the keys to avoid concurrent modification exception
    ArrayList<Serializable> positions = new ArrayList<>(records.keySet());
    for (Serializable position : positions) {
      BufferedRecord<T> entry = records.get(position);
      String recordKey = entry.getRecordKey();
      if (!entry.isDelete() || recordKey != null) {

        records.put(recordKey, entry);
        records.remove(position);
      } else {
        //if it's a delete record and the key is null, then we need to still use positions
        //this happens when we read the positions using logBlock.getRecordPositionList()
        //instead of reading the delete records themselves
        needToDoHybridStrategy = true;
      }
    }
  }

  @Override
  public void processDeleteBlock(HoodieDeleteBlock deleteBlock) throws IOException {
    if (!readerContext.getShouldMergeUseRecordPosition()) {
      super.processDeleteBlock(deleteBlock);
      return;
    }

    List<Long> recordPositions = extractRecordPositions(deleteBlock, baseFileInstantTime);
    if (recordPositions == null) {
      log.debug("Falling back to key based merging for delete block");
      fallbackToKeyBasedBuffer();
      super.processDeleteBlock(deleteBlock);
      return;
    }

    if (skipDeleteBlockContent) {
      // Under commit-time ordering a delete at a position supersedes everything before it, so the positions in the
      // header are all the merge needs. The deletes carry no record key until a later fallback to key-based merging
      // reads the block content.
      for (Long recordPosition : recordPositions) {
        records.put(recordPosition, BufferedRecords.createDelete(null, OrderingValues.getDefault()));
      }
      skippedDeleteBlocks.add(deleteBlock);
      return;
    }

    List<BufferedRecord<T>> deleteRecords = deleteBlock.getRecordsToDelete(readerContext);
    if (deleteRecords.size() != recordPositions.size()) {
      throw new HoodieException(String.format(
          "Delete block yields %d records but its header has %d record positions. Position based "
              + "merging pairs records with positions by index, so records must not be dropped from "
              + "log file reads (e.g. by filter pushdown into the scan).",
          deleteRecords.size(), recordPositions.size()));
    }

    switch (recordMergeMode) {
      case COMMIT_TIME_ORDERING:
        int commitTimeBasedRecordIndex = 0;
        for (Long recordPosition : recordPositions) {
          // IMPORTANT:
          // use #put for log files with regular order(see HoodieLogFile.LOG_FILE_COMPARATOR);
          // use #putIfAbsent for log files with reverse order(see HoodieLogFile.LOG_FILE_COMPARATOR_REVERSED),
          // the delete block would be parsed ahead of a data block if they are in different log files.

          // set up the record key for key-based fallback handling, this is needed
          // because under hybrid strategy in #doHasNextFallbackBaseRecord, if the record keys are not set up,
          // this delete-vector could be kept in the records cache(see the check in #fallbackToKeyBasedBuffer),
          // and these keys would be deleted no matter whether there are following-up inserts/updates.
          records.put(recordPosition, deleteRecords.get(commitTimeBasedRecordIndex++));
        }
        return;
      case EVENT_TIME_ORDERING:
      case CUSTOM:
      default:
        int recordIndex = 0;
        for (BufferedRecord<T> record : deleteRecords) {
          long recordPosition = recordPositions.get(recordIndex++);
          processNextDataRecord(record, recordPosition);
        }
    }
  }

  @Override
  public boolean containsLogRecord(String recordKey) {
    return records.values().stream()
        .filter(r -> !r.isDelete())
        .map(r -> readerContext.getRecordContext().getRecordKey(r.getRecord(), readerSchema)).anyMatch(recordKey::equals);
  }

  @Override
  protected boolean hasNextBaseRecord(T baseRecord) throws IOException {
    if (!readerContext.getShouldMergeUseRecordPosition()) {
      return doHasNextFallbackBaseRecord(baseRecord);
    }

    nextRecordPosition = readerContext.getRecordContext().extractRecordPosition(baseRecord, readerSchema,
        ROW_INDEX_TEMPORARY_COLUMN_NAME, nextRecordPosition);
    long position = nextRecordPosition++;
    BufferedRecord<T> logRecordInfo = getBufferedPositions().contains(position) ? records.remove(position) : null;
    return super.hasNextBaseRecord(baseRecord, logRecordInfo);
  }

  private Roaring64NavigableMap getBufferedPositions() {
    if (bufferedPositions == null) {
      Roaring64NavigableMap positions = new Roaring64NavigableMap();
      for (Serializable key : records.keySet()) {
        if (key instanceof Long) {
          positions.addLong((Long) key);
        }
      }
      positions.runOptimize();
      bufferedPositions = positions;
    }
    return bufferedPositions;
  }

  @Override
  public void onSkippedBaseRecord() {
    nextRecordPosition++;
  }

  private boolean doHasNextFallbackBaseRecord(T baseRecord) throws IOException {
    if (needToDoHybridStrategy) {
      //see if there is a delete block with record positions
      nextRecordPosition = readerContext.getRecordContext().extractRecordPosition(baseRecord, readerSchema,
          ROW_INDEX_TEMPORARY_COLUMN_NAME, nextRecordPosition);
      BufferedRecord<T> positionDelete = records.remove(nextRecordPosition++);
      if (positionDelete != null) {
        // Deletes stay keyed by position only if buffered before the fallback, so a record buffered under the key
        // of this row since the fallback is newer
        String recordKey = readerContext.getRecordContext().getRecordKey(baseRecord, readerSchema);
        BufferedRecord<T> keyRecord = records.remove(recordKey);
        if (keyRecord != null && keyRecord.isDelete()) {
          putAppliedDelete(recordKey, copy(keyRecord));
        }
        BufferedRecord<T> logRecord = keyRecord == null
            ? positionDelete
            : bufferedRecordMerger.deltaMerge(keyRecord, positionDelete).orElse(positionDelete);
        return hasNextBaseRecord(baseRecord, logRecord);
      }
    }
    return super.hasNextBaseRecord(baseRecord);
  }

  /**
   * Filter a record for downstream processing when:
   * 1. A set of pre-specified keys exists.
   * 2. The key of the record is not contained in the set.
   */
  protected boolean shouldSkip(T record, boolean isFullKey, Set<String> keys, HoodieSchema writerSchema) {
    // No keys are specified. Cannot skip at all.
    if (keys.isEmpty()) {
      return false;
    }

    String recordKey = readerContext.getRecordContext().getRecordKey(record, writerSchema);
    // Can not extract the record key, throw.
    if (recordKey == null || recordKey.isEmpty()) {
      throw new HoodieKeyException("Can not extract the key for a record");
    }

    // When the record key matches with one of the keys or key prefixes, can not skip.
    return (!isFullKey || !keys.contains(recordKey))
        && (isFullKey || keys.stream().noneMatch(recordKey::startsWith));
  }

  /**
   * Extracts valid record positions from a log block header.
   *
   * @param logBlock            {@link HoodieLogBlock} instance of the log block
   * @param baseFileInstantTime base file instant time for the file group to read
   *
   * @return valid record positions
   * @throws IOException upon I/O errors
   */
  protected static List<Long> extractRecordPositions(HoodieLogBlock logBlock,
                                                     String baseFileInstantTime) throws IOException {
    String blockBaseFileInstantTime = logBlock.getBaseFileInstantTimeOfPositions();
    if (StringUtils.isNullOrEmpty(blockBaseFileInstantTime) || !baseFileInstantTime.equals(blockBaseFileInstantTime)) {
      log.debug("The record positions cannot be used because the base file instant time "
              + "is either missing or different from the base file to merge. "
              + "Instant time in the header: {}, base file instant time of the file group: {}.",
          blockBaseFileInstantTime, baseFileInstantTime);
      return null;
    }
    List<Long> blockPositions = logBlock.getRecordPositionList();
    if (blockPositions.isEmpty()) {
      log.info("No record position info is found when attempting to do position based merge.");
      return null;
    }

    return blockPositions;
  }

  @Override
  public Option<BatchMatcher<T>> batchMatcher(BatchSupport<T, ?> batchSupport) {
    if (!readerContext.getShouldMergeUseRecordPosition()) {
      return super.batchMatcher(batchSupport);
    }
    if (enablePartialMerging || records.getDiskBasedMapNumEntries() > 0) {
      return Option.empty();
    }
    long[] positions = new long[records.size()];
    int count = 0;
    for (Serializable key : records.keySet()) {
      if (!(key instanceof Long)) {
        return Option.empty();
      }
      positions[count++] = (Long) key;
    }
    Arrays.sort(positions, 0, count);
    @SuppressWarnings("unchecked")
    BufferedRecord<T>[] sorted = new BufferedRecord[count];
    for (int i = 0; i < count; i++) {
      sorted[i] = records.get(positions[i]);
    }
    return Option.of(new BatchMatcher.PositionBased<>(count == positions.length ? positions : Arrays.copyOf(positions, count), sorted));
  }
}
