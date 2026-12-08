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
import org.apache.hudi.common.model.HoodieRecordMerger;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaCache;
import org.apache.hudi.common.table.PartialUpdateMode;
import org.apache.hudi.common.table.log.KeySpec;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.BufferedRecordConverter;
import org.apache.hudi.common.table.read.BufferedRecordMerger;
import org.apache.hudi.common.table.read.BufferedRecordMergerFactory;
import org.apache.hudi.common.table.read.BufferedRecords;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.table.read.UpdateProcessor;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.DefaultSizeEstimator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.SizeEstimator;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.util.FileIOUtils;

import lombok.Getter;
import lombok.Setter;

import java.io.IOException;
import java.io.Serializable;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

import static org.apache.hudi.common.config.HoodieCommonConfig.DISK_MAP_BITCASK_COMPRESSION_ENABLED;
import static org.apache.hudi.common.config.HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE;
import static org.apache.hudi.common.config.HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE;
import static org.apache.hudi.common.config.HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH;
import static org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType.INSTANT_TIME;

abstract class FileGroupRecordBuffer<T> implements HoodieFileGroupRecordBuffer<T> {
  protected final HoodieReaderContext<T> readerContext;
  protected final HoodieSchema readerSchema;
  protected final List<String> orderingFieldNames;
  protected final RecordMergeMode recordMergeMode;
  protected final Option<PartialUpdateMode> partialUpdateModeOpt;
  protected final Option<HoodieRecordMerger> recordMerger;
  // The pair of payload classes represents the payload class for the table and the payload class for the incoming records.
  // The two classes are only expected to be different when there is a merge-into operation that leverages the ExpressionPayload.
  // The option will be empty if the payload merger is not used for this table.
  protected final Option<Pair<String, String>> payloadClasses;
  protected final TypedProperties props;
  protected final ExternalSpillableMap<Serializable, BufferedRecord<T>> records;
  @Getter
  protected final DeleteContext deleteContext;
  protected final BufferedRecordConverter<T> bufferedRecordConverter;
  @Setter
  protected ClosableIterator<T> baseFileIterator;
  protected UpdateProcessor<T> updateProcessor;
  protected Iterator<BufferedRecord<T>> logRecordIterator;
  protected BufferedRecord<T> nextRecord;
  // The size estimator of the records of this buffer, kept because building it walks the schema
  private final SizeEstimator<BufferedRecord<T>> recordSizeEstimator;
  // Whether the record nextRecord holds is already counted by what this buffer reports: an entry of the map of log
  // records it was taken from by an iterator, or the content of the block it was read from
  protected boolean nextRecordAlreadyCounted;
  protected boolean enablePartialMerging = false;
  protected BufferedRecordMerger<T> bufferedRecordMerger;
  @Getter
  protected long totalLogRecords = 0;

  protected FileGroupRecordBuffer(HoodieReaderContext<T> readerContext,
                                  RecordMergeMode recordMergeMode,
                                  Option<PartialUpdateMode> partialUpdateModeOpt,
                                  TypedProperties props,
                                  List<String> orderingFieldNames,
                                  UpdateProcessor<T> updateProcessor) {
    this.readerContext = readerContext;
    this.recordSizeEstimator = readerContext.getRecordSizeEstimator();
    this.updateProcessor = updateProcessor;
    this.readerSchema = HoodieSchemaCache.intern(readerContext.getSchemaHandler().getRequiredSchema());
    this.recordMergeMode = recordMergeMode;
    this.partialUpdateModeOpt = partialUpdateModeOpt;
    this.recordMerger = readerContext.getRecordMerger();
    this.payloadClasses = readerContext.getPayloadClasses(props);
    this.orderingFieldNames = orderingFieldNames;
    // Ensure that ordering field is populated for mergers and legacy payloads
    this.props = ConfigUtils.supplementOrderingFields(props, orderingFieldNames);
    String spillableMapBasePath = props.getString(SPILLABLE_MAP_BASE_PATH.key(), FileIOUtils.getDefaultSpillableMapBasePath());
    try {
      // Store merged records for all versions for this log file, set the in-memory footprint to maxInMemoryMapSize
      this.records = initializeRecordsMap(spillableMapBasePath);
    } catch (IOException e) {
      throw new HoodieIOException("IOException when creating ExternalSpillableMap at " + spillableMapBasePath, e);
    }
    this.bufferedRecordMerger = BufferedRecordMergerFactory.create(
        readerContext, recordMergeMode, enablePartialMerging, recordMerger, readerSchema, payloadClasses, props, partialUpdateModeOpt);
    this.deleteContext = readerContext.getSchemaHandler().getDeleteContext().withReaderSchema(this.readerSchema);
    this.bufferedRecordConverter = BufferedRecordConverter.createConverter(readerContext.getIteratorMode(), readerSchema, readerContext.getRecordContext(), orderingFieldNames);
  }

  protected ExternalSpillableMap<Serializable, BufferedRecord<T>> initializeRecordsMap(String spillableMapBasePath) throws IOException {
    return createSpillableMap(spillableMapBasePath, props.getLong(MAX_MEMORY_FOR_MERGE.key(), MAX_MEMORY_FOR_MERGE.defaultValue()));
  }

  protected final ExternalSpillableMap<Serializable, BufferedRecord<T>> createSpillableMap(String spillableMapBasePath, long maxMemorySizeInBytes) throws IOException {
    ExternalSpillableMap.DiskMapType diskMapType = ExternalSpillableMap.DiskMapType.valueOf(props.getString(SPILLABLE_DISK_MAP_TYPE.key(),
        SPILLABLE_DISK_MAP_TYPE.defaultValue().name()).toUpperCase(Locale.ROOT));
    boolean isBitCaskDiskMapCompressionEnabled = props.getBoolean(DISK_MAP_BITCASK_COMPRESSION_ENABLED.key(),
        DISK_MAP_BITCASK_COMPRESSION_ENABLED.defaultValue());
    return new ExternalSpillableMap<>(maxMemorySizeInBytes, spillableMapBasePath, new DefaultSizeEstimator<>(),
        readerContext.getRecordSizeEstimator(), diskMapType, readerContext.getRecordSerializer(), isBitCaskDiskMapCompressionEnabled, getClass().getSimpleName());
  }

  /**
   * This allows hasNext() to be called multiple times without incrementing the iterator by more than 1
   * record. It does come with the caveat that hasNext() must be called every time before next(). But
   * that is pretty expected behavior and every user should be doing that anyway.
   */
  protected abstract boolean doHasNext() throws IOException;

  @Override
  public final boolean hasNext() throws IOException {
    return nextRecord != null || doHasNext();
  }

  @Override
  public final BufferedRecord<T> next() {
    BufferedRecord<T> record = nextRecord;
    nextRecord = null;
    return record;
  }

  @Override
  public Map<Serializable, BufferedRecord<T>> getLogRecords() {
    return records;
  }

  @Override
  public int size() {
    return records.size();
  }

  @Override
  public long getMemoryUsageInBytes() {
    // The records that spilled to disk are read back one at a time, so only the in-memory map is memory of this
    // read; a record hasNext() already took out of that map is held until next() hands it over.
    return getRecordsMemoryUsageInBytes() + nextRecordMemoryUsageInBytes();
  }

  /**
   * @return the memory of the map of log records alone, for a buffer that reports the rest of what it holds itself.
   */
  protected long getRecordsMemoryUsageInBytes() {
    // A buffer that reads records another reader holds owns no map of its own; the map can drift below zero when the
    // estimate of a payload changes between its put and its remove
    return records == null ? 0L : Math.max(0L, records.getCurrentInMemoryMapSize());
  }

  /**
   * @return the memory of the record hasNext() holds until next() hands it over, or 0 when that record is already
   * counted by the map of log records or by the content of the block it was read from. The estimate walks the object
   * graph of the record, so a caller that reads many records should not call this once per record.
   */
  protected long nextRecordMemoryUsageInBytes() {
    if (nextRecord == null || nextRecordAlreadyCounted) {
      return 0L;
    }
    return getRecordSizeInBytes(nextRecord);
  }

  /**
   * @return the estimated number of bytes a record this buffer holds takes, which the size estimator of the reader
   * context gives. The estimate walks the object graph of the record, so a caller that reads many records should not
   * call this once per record.
   */
  protected long getRecordSizeInBytes(BufferedRecord<T> record) {
    return Math.max(0L, recordSizeEstimator.sizeEstimate(record));
  }

  @Override
  public ClosableIterator<BufferedRecord<T>> getLogRecordIterator() {
    return new LogRecordIterator<>(this);
  }

  @Override
  public void close() {
    records.close();
  }

  /**
   * Create a record iterator for a data block. The records are filtered by a key set specified by {@code keySpecOpt}.
   *
   * @param dataBlock
   * @param keySpecOpt
   * @return
   */
  protected Pair<ClosableIterator<T>, HoodieSchema> getRecordsIterator(HoodieDataBlock dataBlock, Option<KeySpec> keySpecOpt) {
    ClosableIterator<T> blockRecordsIterator;
    try {
      if (keySpecOpt.isPresent()) {
        KeySpec keySpec = keySpecOpt.get();
        blockRecordsIterator = dataBlock.getEngineRecordIterator(readerContext, keySpec.getKeys(), keySpec.isFullKey());
      } else {
        blockRecordsIterator = dataBlock.getEngineRecordIterator(readerContext);
      }
      Pair<Function<T, T>, HoodieSchema> schemaTransformer = getSchemaTransformerWithEvolvedSchema(dataBlock);
      return Pair.of(new CloseableMappingIterator<>(blockRecordsIterator, schemaTransformer.getLeft()), schemaTransformer.getRight());
    } catch (IOException e) {
      throw new HoodieIOException("Failed to deser records from log files ", e);
    }
  }

  /**
   * Returns the writer-schema-to-evolved-schema transformer shared by inline and native log
   * readers.
   */
  protected Option<Pair<Function<T, T>, HoodieSchema>> composeEvolvedSchemaTransformer(
      HoodieDataBlock dataBlock) {
    return readerContext.getSchemaHandler()
        .getSchemaEvolutionTransformer(
            dataBlock.getSchema(), dataBlock.getLogBlockHeader().get(INSTANT_TIME));
  }

  protected boolean hasNextBaseRecord(T baseRecord, BufferedRecord<T> logRecordInfo) throws IOException {
    // The log record was taken out of the map, and a record of the base file was never in it
    nextRecordAlreadyCounted = false;
    if (logRecordInfo != null) {
      BufferedRecord<T> baseRecordInfo = BufferedRecords.fromEngineRecord(baseRecord, readerSchema, readerContext.getRecordContext(), orderingFieldNames, false);
      BufferedRecord<T> mergeResult = bufferedRecordMerger.finalMerge(baseRecordInfo, logRecordInfo);
      nextRecord = updateProcessor.processUpdate(logRecordInfo.getRecordKey(), baseRecordInfo, mergeResult, mergeResult.isDelete());
      return nextRecord != null;
    }

    // Inserts
    nextRecord = bufferedRecordConverter.convert(readerContext.getRecordContext().seal(readerSchema, baseRecord));
    return true;
  }

  protected void initializeLogRecordIterator() {
    logRecordIterator = records.iterator();
  }

  protected boolean hasNextLogRecord() {
    if (logRecordIterator == null) {
      initializeLogRecordIterator();
    }

    while (logRecordIterator.hasNext()) {
      BufferedRecord<T> nextRecordInfo = logRecordIterator.next();
      nextRecordAlreadyCounted = isLogRecordCountedByTheRecordsMap();
      nextRecord = updateProcessor.processUpdate(nextRecordInfo.getRecordKey(), null, nextRecordInfo, nextRecordInfo.isDelete());
      if (nextRecord != null) {
        return true;
      }
    }
    return false;
  }

  /**
   * @return whether the record the iterator over the log records returned last is already counted by the memory of
   * the map of records this buffer reports. The iterator of that map returns the entries it holds in memory first and
   * the ones it spilled to disk afterwards, and only the former are part of the memory it reports. A buffer that
   * iterates over records it does not report, such as one over records another reader holds, counts the record.
   */
  @SuppressWarnings("unchecked")
  protected boolean isLogRecordCountedByTheRecordsMap() {
    return logRecordIterator instanceof ExternalSpillableMap.InMemoryAwareIterator
        && ((ExternalSpillableMap.InMemoryAwareIterator<BufferedRecord<T>>) logRecordIterator).isLastValueInMemory();
  }

  protected Pair<Function<T, T>, HoodieSchema> getSchemaTransformerWithEvolvedSchema(HoodieDataBlock dataBlock) {
    Option<Pair<Function<T, T>, HoodieSchema>> schemaEvolutionTransformerOpt =
        composeEvolvedSchemaTransformer(dataBlock);

    // In case when schema has been evolved original persisted records will have to be
    // transformed to adhere to the new schema
    Function<T, T> transformer =
        schemaEvolutionTransformerOpt.map(Pair::getLeft)
            .orElse(Function.identity());

    HoodieSchema evolvedSchema = schemaEvolutionTransformerOpt.map(Pair::getRight).orElseGet(dataBlock::getSchema);
    return Pair.of(transformer, evolvedSchema);
  }

  private static class LogRecordIterator<T> implements ClosableIterator<BufferedRecord<T>> {
    private final FileGroupRecordBuffer<T> fileGroupRecordBuffer;
    private final Iterator<BufferedRecord<T>> logRecordIterator;

    private LogRecordIterator(FileGroupRecordBuffer<T> fileGroupRecordBuffer) {
      this.fileGroupRecordBuffer = fileGroupRecordBuffer;
      fileGroupRecordBuffer.initializeLogRecordIterator();
      this.logRecordIterator = fileGroupRecordBuffer.logRecordIterator;
    }

    @Override
    public boolean hasNext() {
      return logRecordIterator.hasNext();
    }

    @Override
    public BufferedRecord<T> next() {
      return logRecordIterator.next();
    }

    @Override
    public void close() {
      fileGroupRecordBuffer.close();
    }
  }
}
