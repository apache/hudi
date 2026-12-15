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

package org.apache.hudi.metadata;

import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.Option;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;

import java.io.IOException;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.hudi.common.util.StringUtils.fromUTF8Bytes;

/**
 * Reads the column stats or partition stats of a key, as the record reader of the index returns
 * them, from the versions of the key, into what an engine makes of an entry. A key of one version is
 * decoded from its stored bytes, and so is the newest version of a key of several where it decides
 * the merge alone (see {@link HoodieTableMetadataUtil#newerColumnStatsDecideAlone}). A key whose
 * newest version is a delete gives nothing. The versions of other keys of several are merged as the
 * record reader merges them: the versions of the log blocks from the oldest to the newest, and the
 * base file with the result, each pair by the payload of the index, which widens the minimum and the
 * maximum unless one of them is deleted or the newer one is a tight bound, and drops the key when the
 * newer one is deleted.
 *
 * <p>A reader is not thread-safe.
 *
 * @param <R> what the engine makes of an entry.
 */
public abstract class ColumnStatsKeyReader<R> implements MetadataKeyedLookup.KeyReader<R> {

  // Stands for a delete of a key among the versions merged
  private static final IndexedRecord DELETED = new GenericData.Record(HoodieMetadataRecord.getClassSchema());

  private final Map<HoodieSchema, GenericDatumReader<GenericRecord>> recordReaders = new IdentityHashMap<>();
  private BinaryDecoder bytesDecoder;
  private long recordsRead;

  /**
   * The entry of the version of the current key the lookup is at, decoded from its stored bytes, or
   * null if the payload of the index reads it back into another shape (see
   * {@link ColumnStatsEntryLayout#readsAsStored}).
   */
  protected abstract R decode(MetadataKeyedLookup lookup) throws IOException;

  /**
   * Whether the entry {@link #decode} last returned decides the merge with the older versions of its key alone,
   * as the column stats it was decoded from do (see {@link HoodieTableMetadataUtil#newerColumnStatsDecideAlone}).
   */
  protected abstract boolean decodedDecidesAlone(R decoded);

  /** The entry of the column stats of a record, as the loaders of the index take them from its payload. */
  protected abstract R fromColumnStats(HoodieMetadataColumnStats columnStats);

  /** Whether the current key is read at all: a reader of some files only skips the keys of others. */
  protected boolean readsKey(MetadataKeyedLookup lookup) {
    return true;
  }

  /** Whether an entry read is one of the results. */
  protected boolean keeps(R entry) {
    return true;
  }

  @Override
  public void read(MetadataKeyedLookup lookup, List<R> results) throws IOException {
    if (!readsKey(lookup)) {
      return;
    }
    int versions = lookup.getVersionCount();
    if (versions == 1) {
      if (lookup.readVersion(0)) {
        add(readEntry(lookup), results);
      }
    } else if (lookup.isDelete(0)) {
      // The newest version is a delete, which the merge with any older version keeps
    } else {
      R newest = newestIfItDecides(lookup);
      if (newest != null) {
        add(newest, results);
      } else {
        mergeVersions(lookup, results);
      }
    }
  }

  /** The versions this reader decoded into records rather than straight into entries. */
  protected long getRecordsRead() {
    return recordsRead;
  }

  private void add(R entry, List<R> results) {
    if (entry != null && keeps(entry)) {
      results.add(entry);
    }
  }

  /**
   * The entry of the newest version of the current key, which is not a delete, if the merge with any
   * older version returns that version as it is. Null if not.
   */
  private R newestIfItDecides(MetadataKeyedLookup lookup) throws IOException {
    lookup.readVersion(0);
    R decoded = decode(lookup);
    if (decoded != null) {
      return decodedDecidesAlone(decoded) ? decoded : null;
    }
    HoodieMetadataColumnStats columnStats = columnStatsOf(readRecord(lookup));
    return columnStats != null && HoodieTableMetadataUtil.newerColumnStatsDecideAlone(columnStats.getIsDeleted(), columnStats.getIsTightBound())
        ? fromColumnStats(columnStats) : null;
  }

  /** Merges the versions of the current key as the record reader merges them, and adds the entry of the result, if any. */
  private void mergeVersions(MetadataKeyedLookup lookup, List<R> results) throws IOException {
    int versions = lookup.getVersionCount();
    IndexedRecord merged = null;
    for (int version = versions - 1; version >= 0; version--) {
      if (!lookup.isInBaseFile(version)) {
        IndexedRecord entry = readRecordOrDelete(lookup, version);
        merged = merged == null ? entry : merge(merged, entry);
      }
    }
    if (lookup.isInBaseFile(versions - 1)) {
      IndexedRecord base = readRecordOrDelete(lookup, versions - 1);
      merged = merged == null ? base : merge(base, merged);
    }
    if (merged != DELETED) {
      add(entryOf(merged), results);
    }
  }

  /** The entry of the version of the current key the lookup is at, decoded from its stored bytes where they decode as stored. */
  private R readEntry(MetadataKeyedLookup lookup) throws IOException {
    R decoded = decode(lookup);
    return decoded != null ? decoded : entryOf(readRecord(lookup));
  }

  /** A version of the current key: its record, or {@link #DELETED} for a delete. */
  private IndexedRecord readRecordOrDelete(MetadataKeyedLookup lookup, int version) throws IOException {
    return lookup.readVersion(version) ? readRecord(lookup) : DELETED;
  }

  private GenericRecord readRecord(MetadataKeyedLookup lookup) throws IOException {
    recordsRead++;
    GenericDatumReader<GenericRecord> reader = recordReaders.computeIfAbsent(lookup.getValueSchema(),
        schema -> new GenericDatumReader<>(schema.toAvroSchema(), HoodieMetadataRecord.getClassSchema()));
    bytesDecoder = DecoderFactory.get().binaryDecoder(lookup.getValueBytes(), lookup.getValueOffset(), lookup.getValueLength(), bytesDecoder);
    GenericRecord record = reader.read(null, bytesDecoder);
    // The key of an entry is stored as the key of the HFile cell, and is put back as the record reader does
    record.put(HoodieMetadataPayload.KEY_FIELD_NAME, fromUTF8Bytes(lookup.getKeyBytes(), lookup.getKeyOffset(), lookup.getKeyLength()));
    return record;
  }

  /** The entry of the column stats of a record, as the loaders of the index take them from its payload. */
  private R entryOf(IndexedRecord record) throws IOException {
    HoodieMetadataColumnStats columnStats = columnStatsOf(record);
    return columnStats == null ? null : fromColumnStats(columnStats);
  }

  /** The column stats of a record, as the loaders of the index take them from its payload, or null for none. */
  private static HoodieMetadataColumnStats columnStatsOf(IndexedRecord record) throws IOException {
    Option<IndexedRecord> value = new HoodieMetadataPayload(Option.of((GenericRecord) record)).getInsertValue(null, null);
    return value.isPresent() ? ((HoodieMetadataRecord) value.get()).getColumnStatsMetadata() : null;
  }

  /**
   * Merges two versions of a key as the record merger of the payload of the index does: a delete
   * wins over an older version, a version wins over an older delete, and two records merge by the
   * payload, whose result is a delete when it is deleted.
   */
  private static IndexedRecord merge(IndexedRecord older, IndexedRecord newer) throws IOException {
    if (newer == DELETED) {
      return DELETED;
    } else if (older == DELETED) {
      return newer;
    } else {
      Option<IndexedRecord> combined = new HoodieMetadataPayload(Option.of((GenericRecord) newer)).combineAndGetUpdateValue(older, null);
      return combined.isPresent() ? combined.get() : DELETED;
    }
  }
}
