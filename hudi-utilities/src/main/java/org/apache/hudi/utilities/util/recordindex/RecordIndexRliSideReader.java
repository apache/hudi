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
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.utilities.util.ExecutorReads;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;

import java.io.IOException;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.apache.hudi.metadata.HoodieMetadataPayload.KEY_FIELD_NAME;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_HIGH_BITS;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_LOW_BITS;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILE_INDEX;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_INSTANT_TIME;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_PARTITION;
import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_ID_RECORD_INDEX;
import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_NAME_TYPE;

/**
 * Reads one {@code record_index} file slice, merged, and emits one RLI {@link RecordIndexRow} per
 * live entry. Runs on an executor over a slice the driver pinned, with the pinned valid-instant set.
 *
 * <p>Reads the slice the way the non-reuse branch of {@code HoodieBackedTableMetadata#readSliceWithFilter}
 * does, but with no key predicate.
 */
public final class RecordIndexRliSideReader {

  private static final HoodieSchema SCHEMA =
      HoodieSchemaUtils.addMetadataFields(HoodieSchema.fromAvroSchema(HoodieMetadataRecord.getClassSchema()));
  private static final int RECORD_INDEX_TYPE = MetadataPartitionType.RECORD_INDEX.getRecordType();
  // The file group reader builder's default, which metadata reads keep: only completed instants count.
  private static final boolean ALLOW_INFLIGHT_INSTANTS = false;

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
    HoodieMetadataConfig metadataConfig = HoodieMetadataConfig.newBuilder().fromProperties(readerProps).build();
    TypedProperties fileGroupReaderProps = ConfigUtils.buildFileGroupReaderProperties(metadataConfig, false);
    Option<InstantRange> instantRange = Option.of(InstantRange.builder()
        .rangeType(InstantRange.RangeType.EXACT_MATCH)
        .explicitInstants(validInstants).build());
    HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(
        metadataMetaClient.getStorageConf(), metadataMetaClient.getTableConfig(), instantRange, Option.empty(), fileGroupReaderProps);
    // The reader choice mirrors HoodieBackedTableMetadata#readSliceWithFilter's Java branch.
    HoodieRecordReader<IndexedRecord> reader;
    if (LsmReaderUtils.shouldUseLsmReader(metadataMetaClient.getTableConfig(), HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE)) {
      reader = HoodieLsmFileGroupReader.<IndexedRecord>builder()
          .withReaderContext(readerContext)
          .withHoodieTableMetaClient(metadataMetaClient)
          .withLatestCommitTime(latestMetadataInstantAtPin)
          .withBaseFileOption(rliSlice.getBaseFile())
          .withLogFiles(rliSlice.getLogFiles())
          .withPartitionPath(rliSlice.getPartitionPath())
          .withDataSchema(SCHEMA)
          .withRequestedSchema(SCHEMA)
          .withProps(fileGroupReaderProps)
          .withAllowInflightInstants(ALLOW_INFLIGHT_INSTANTS)
          .build();
    } else {
      reader = HoodieFileGroupReader.<IndexedRecord>builder()
          .withReaderContext(readerContext)
          .withHoodieTableMetaClient(metadataMetaClient)
          .withLatestCommitTime(latestMetadataInstantAtPin)
          .withBaseFileOption(rliSlice.getBaseFile())
          .withLogFiles(rliSlice.getLogFiles())
          .withPartitionPath(rliSlice.getPartitionPath())
          .withDataSchema(SCHEMA)
          .withRequestedSchema(SCHEMA)
          .withProps(fileGroupReaderProps)
          .withAllowInflightInstants(ALLOW_INFLIGHT_INSTANTS)
          .build();
    }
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

  /**
   * Decodes one merged metadata record read from file group {@code sliceFileId}; null for a record
   * that is not a live record index entry.
   */
  @VisibleForTesting
  static RecordIndexRow toRow(GenericRecord record, String sliceFileId, RecordIndexLayout layout) {
    Object type = record.get(SCHEMA_FIELD_NAME_TYPE);
    if (type == null || ((Number) type).intValue() != RECORD_INDEX_TYPE) {
      return null;
    }
    GenericRecord entry = (GenericRecord) record.get(SCHEMA_FIELD_ID_RECORD_INDEX);
    if (entry == null) {
      return null;
    }
    String key = record.get(KEY_FIELD_NAME).toString();
    Object fileId = entry.get(RECORD_INDEX_FIELD_FILEID);
    HoodieRecordGlobalLocation location = HoodieTableMetadataUtil.getLocationFromRecordIndexInfo(
        required(entry, RECORD_INDEX_FIELD_PARTITION, key).toString(),
        ((Number) required(entry, RECORD_INDEX_FIELD_FILEID_ENCODING, key)).intValue(),
        ((Number) required(entry, RECORD_INDEX_FIELD_FILEID_HIGH_BITS, key)).longValue(),
        ((Number) required(entry, RECORD_INDEX_FIELD_FILEID_LOW_BITS, key)).longValue(),
        ((Number) required(entry, RECORD_INDEX_FIELD_FILE_INDEX, key)).intValue(),
        fileId == null ? null : fileId.toString(),
        ((Number) required(entry, RECORD_INDEX_FIELD_INSTANT_TIME, key)).longValue());
    String storedPartition = location.getPartitionPath();
    // Partitioned: the stored partition, not the slot's, so a wrong-partition slot shows only as misplaced.
    String expected = layout.expectedFileId(storedPartition, key);
    boolean misplaced = expected == null || !expected.equals(sliceFileId);
    String keyScopePartition = layout.isPartitioned() ? storedPartition : "";
    return RecordIndexRow.rli(keyScopePartition, key, storedPartition, location.getFileId(), misplaced);
  }

  private static Object required(GenericRecord entry, String field, String key) {
    Object value = entry.get(field);
    if (value == null) {
      throw new HoodieException("Record index entry for key " + key + " has no " + field);
    }
    return value;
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
