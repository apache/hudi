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

package org.apache.hudi.utilities.util.recordindex;

import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieRecordGlobalLocation;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.read.HoodieRecordReader;
import org.apache.hudi.common.table.read.lsm.HoodieLsmFileGroupReader;
import org.apache.hudi.common.table.read.lsm.LsmReaderUtils;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.EmptyIterator;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.utilities.util.ExecutorReads;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;

import java.io.IOException;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.apache.hudi.metadata.HoodieMetadataPayload.KEY_FIELD_NAME;
import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_ID_RECORD_INDEX;
import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_NAME_TYPE;

/**
 * Reads one {@code record_index} file slice, merged, and emits one RLI {@link RecordIndexRow} per
 * live entry. Runs on an executor over a slice the driver pinned, with the pinned valid-instant set.
 *
 * <p>{@link #openSlice} is the read {@code HoodieBackedTableMetadata#readSliceWithFilter} does when
 * it does not reuse readers (its only branch for a whole-slice read): the same schema, file group
 * reader properties, exact-match instant range and reader choice, with no key predicate and the
 * builder's inflight default. Entries decode through {@link HoodieMetadataPayload}, as the
 * reader's lookups do. It stays here rather than in the metadata reader because the instant range
 * is the pinned one, not the reader's own.
 */
public final class RecordIndexRliSideReader {

  // Defined as HoodieBackedTableMetadata defines its private SCHEMA.
  private static final HoodieSchema SCHEMA =
      HoodieSchemaUtils.addMetadataFields(HoodieSchema.fromAvroSchema(HoodieMetadataRecord.getClassSchema()));
  private static final int RECORD_INDEX_TYPE = MetadataPartitionType.RECORD_INDEX.getRecordType();

  private RecordIndexRliSideReader() {
  }

  /**
   * @param validInstants              metadata log blocks are read only for these instants (exact match)
   * @param latestMetadataInstantAtPin the latest completed metadata instant at the pin
   * @param readerProps                metadata-table read configs; memory and spill settings are taken from them
   */
  public static ClosableIterator<RecordIndexRow> read(FileSlice rliSlice, HoodieTableMetaClient metadataMetaClient,
                                                      Set<String> validInstants, String latestMetadataInstantAtPin,
                                                      TypedProperties readerProps, RecordIndexLayout layout) {
    if (!rliSlice.getBaseFile().isPresent() && !rliSlice.hasLogFiles()) {
      return new EmptyIterator<>();
    }
    HoodieRecordReader<IndexedRecord> reader = openSlice(rliSlice, metadataMetaClient, validInstants,
        latestMetadataInstantAtPin, HoodieMetadataConfig.newBuilder().fromProperties(readerProps).build());
    try {
      return new EntryIterator(reader.getClosableIterator(), rliSlice.getFileId(), layout);
    } catch (IOException e) {
      ExecutorReads.closeAfterFailure(reader, e);
      throw new HoodieIOException("Failed to read record index file slice " + rliSlice.getFileId(), e);
    } catch (RuntimeException e) {
      ExecutorReads.closeAfterFailure(reader, e);
      throw e;
    }
  }

  private static HoodieRecordReader<IndexedRecord> openSlice(FileSlice slice, HoodieTableMetaClient metadataMetaClient,
                                                             Set<String> validInstants, String latestMetadataInstant,
                                                             HoodieMetadataConfig metadataConfig) {
    TypedProperties fileGroupReaderProps = ConfigUtils.buildFileGroupReaderProperties(metadataConfig, false);
    Option<InstantRange> instantRange = Option.of(InstantRange.builder()
        .rangeType(InstantRange.RangeType.EXACT_MATCH)
        .explicitInstants(validInstants).build());
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(
        metadataMetaClient.getStorageConf(), metadataMetaClient.getTableConfig(), instantRange, Option.empty(),
        fileGroupReaderProps);
    if (LsmReaderUtils.shouldUseLsmReader(metadataMetaClient.getTableConfig(), HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE)) {
      return HoodieLsmFileGroupReader.<IndexedRecord>builder()
          .withReaderContext(readerContext)
          .withHoodieTableMetaClient(metadataMetaClient)
          .withLatestCommitTime(latestMetadataInstant)
          .withBaseFileOption(slice.getBaseFile())
          .withLogFiles(slice.getLogFiles())
          .withPartitionPath(slice.getPartitionPath())
          .withDataSchema(SCHEMA)
          .withRequestedSchema(SCHEMA)
          .withProps(fileGroupReaderProps)
          .build();
    }
    return HoodieFileGroupReader.<IndexedRecord>builder()
        .withReaderContext(readerContext)
        .withHoodieTableMetaClient(metadataMetaClient)
        .withLatestCommitTime(latestMetadataInstant)
        .withBaseFileOption(slice.getBaseFile())
        .withLogFiles(slice.getLogFiles())
        .withPartitionPath(slice.getPartitionPath())
        .withDataSchema(SCHEMA)
        .withRequestedSchema(SCHEMA)
        .withProps(fileGroupReaderProps)
        .build();
  }

  /**
   * Decodes one merged metadata record read from file group {@code sliceFileId}; null for a record
   * that is not a live record index entry.
   */
  @VisibleForTesting
  static RecordIndexRow toRow(GenericRecord record, String sliceFileId, RecordIndexLayout layout) {
    Object type = record.get(SCHEMA_FIELD_NAME_TYPE);
    if (type == null || ((Number) type).intValue() != RECORD_INDEX_TYPE || record.get(SCHEMA_FIELD_ID_RECORD_INDEX) == null) {
      return null;
    }
    HoodieMetadataPayload payload = new HoodieMetadataPayload(Option.of(record));
    if (payload.isDeleted()) {
      return null;
    }
    String key = record.get(KEY_FIELD_NAME).toString();
    HoodieRecordGlobalLocation location = payload.getRecordGlobalLocation();
    String storedPartition = location.getPartitionPath();
    // Partitioned: the stored partition, not the slot's, so a wrong-partition slot shows only as misplaced.
    String expected = layout.expectedFileId(storedPartition, key);
    boolean misplaced = expected == null || !expected.equals(sliceFileId);
    String keyScopePartition = layout.isPartitioned() ? storedPartition : "";
    return RecordIndexRow.rli(keyScopePartition, key, storedPartition, location.getFileId(), misplaced);
  }

  private static final class EntryIterator implements ClosableIterator<RecordIndexRow> {
    private final ClosableIterator<IndexedRecord> records;
    private final String sliceFileId;
    private final RecordIndexLayout layout;
    private RecordIndexRow next;

    private EntryIterator(ClosableIterator<IndexedRecord> records, String sliceFileId, RecordIndexLayout layout) {
      this.records = records;
      this.sliceFileId = sliceFileId;
      this.layout = layout;
    }

    @Override
    public boolean hasNext() {
      while (next == null && records.hasNext()) {
        next = toRow((GenericRecord) records.next(), sliceFileId, layout);
      }
      return next != null;
    }

    @Override
    public RecordIndexRow next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      RecordIndexRow row = next;
      next = null;
      return row;
    }

    @Override
    public void close() {
      records.close();
    }
  }
}
