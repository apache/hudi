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

package org.apache.hudi

import org.apache.hudi.avro.model.{HoodieMetadataColumnStats, HoodieMetadataRecord}
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.common.util.StringUtils.fromUTF8Bytes
import org.apache.hudi.metadata.{HoodieMetadataPayload, MetadataKeyedLookup}

import org.apache.avro.generic.{GenericDatumReader, GenericRecord, IndexedRecord}
import org.apache.avro.io.{BinaryDecoder, DecoderFactory}
import org.apache.spark.sql.catalyst.InternalRow

import java.util.IdentityHashMap

/**
 * Reads the column stats or partition stats row of a key, as the record reader of the index returns
 * it, from the versions of the key. A key of one version is decoded from its stored bytes, and so is
 * the newest version of a key of several where it decides the merge alone: a tight bound that is not
 * deleted. A key whose newest version is a delete gives no row. The versions of other keys of several
 * are merged as the record reader merges them: the versions of the log blocks from the oldest to the
 * newest, and the base file with the result, each pair by the payload of the index, which widens the
 * minimum and the maximum unless one of them is deleted or the newer one is a tight bound, and drops
 * the key when the newer one is deleted.
 *
 * A reader is not thread-safe.
 */
private[hudi] class ColumnStatsRowReader extends MetadataKeyedLookup.KeyReader[InternalRow] {

  import ColumnStatsRowReader._

  private val decoders = new IdentityHashMap[HoodieSchema, ColumnStatsEntryDecoder]()
  private val recordReaders = new IdentityHashMap[HoodieSchema, GenericDatumReader[GenericRecord]]()
  private var bytesDecoder: BinaryDecoder = _
  private var readCount: Long = 0
  private lazy val toRow: GenericRecord => Option[InternalRow] = HoodieSchemaConversionUtils.createGenericRecordToInternalRowConverter(
    HoodieSchema.fromAvroSchema(HoodieMetadataColumnStats.SCHEMA$), ColumnStatsEntryDecoder.RowType)

  override def read(lookup: MetadataKeyedLookup, rows: java.util.List[InternalRow]): Unit = {
    val versions = lookup.getVersionCount
    if (versions == 1) {
      if (lookup.readVersion(0)) {
        val row = readRow(lookup)
        if (row != null) {
          rows.add(row)
        }
      }
    } else if (lookup.isDelete(0)) {
      // The newest version is a delete, which the merge with any older version keeps
    } else {
      val newest = newestIfItDecides(lookup)
      if (newest != null) {
        rows.add(newest)
      } else {
        mergeVersions(lookup, rows)
      }
    }
  }

  /**
   * The row of the newest version of the current key, which is not a delete, if the merge with any
   * older version returns that version as it is: when it is a tight bound that is not deleted. Null if not.
   */
  private def newestIfItDecides(lookup: MetadataKeyedLookup): InternalRow = {
    lookup.readVersion(0)
    val newest = readRow(lookup)
    if (newest != null && decidesAlone(newest)) newest else null
  }

  /** Merges the versions of the current key as the record reader merges them, and adds the row of the result, if any. */
  private def mergeVersions(lookup: MetadataKeyedLookup, rows: java.util.List[InternalRow]): Unit = {
    val versions = lookup.getVersionCount
    var merged: IndexedRecord = null
    for (version <- (versions - 1) to 0 by -1 if !lookup.isInBaseFile(version)) {
      val entry = readEntry(lookup, version)
      merged = if (merged == null) entry else merge(merged, entry)
    }
    if (lookup.isInBaseFile(versions - 1)) {
      val base = readEntry(lookup, versions - 1)
      merged = if (merged == null) base else merge(base, merged)
    }
    if (merged ne Deleted) {
      val row = rowOf(merged)
      if (row != null) {
        rows.add(row)
      }
    }
  }

  /** The versions this reader decoded into records rather than rows. */
  private[hudi] def recordsRead: Long = readCount

  /** The row of the version of the current key the lookup is at, decoded from its stored bytes where they decode as stored. */
  private def readRow(lookup: MetadataKeyedLookup): InternalRow = {
    val decoded = decoders.computeIfAbsent(lookup.getValueSchema, (schema: HoodieSchema) => new ColumnStatsEntryDecoder(schema))
      .decode(lookup.getValueBytes, lookup.getValueOffset, lookup.getValueLength)
    if (decoded != null) decoded else rowOf(readRecord(lookup))
  }

  /** A version of the current key: its record, or [[Deleted]] for a delete. */
  private def readEntry(lookup: MetadataKeyedLookup, version: Int): IndexedRecord =
    if (lookup.readVersion(version)) readRecord(lookup) else Deleted

  private def readRecord(lookup: MetadataKeyedLookup): GenericRecord = {
    readCount += 1
    val reader = recordReaders.computeIfAbsent(lookup.getValueSchema,
      (schema: HoodieSchema) => new GenericDatumReader[GenericRecord](schema.toAvroSchema, HoodieMetadataRecord.getClassSchema))
    bytesDecoder = DecoderFactory.get().binaryDecoder(lookup.getValueBytes, lookup.getValueOffset, lookup.getValueLength, bytesDecoder)
    val record = reader.read(null, bytesDecoder)
    // The key of an entry is stored as the key of the HFile cell, and is put back as the record reader does
    record.put(HoodieMetadataPayload.KEY_FIELD_NAME, fromUTF8Bytes(lookup.getKeyBytes, lookup.getKeyOffset, lookup.getKeyLength))
    record
  }

  /** The row of the column stats of a record, as the loaders of the index take them from its payload. */
  private def rowOf(record: IndexedRecord): InternalRow = {
    val value = new HoodieMetadataPayload(HOption.of(record.asInstanceOf[GenericRecord])).getInsertValue(null, null)
    if (!value.isPresent) {
      null
    } else {
      val columnStats = value.get.asInstanceOf[HoodieMetadataRecord].getColumnStatsMetadata
      // The converter reuses the row it returns
      if (columnStats == null) null else toRow(columnStats).map(_.copy()).orNull
    }
  }
}

private[hudi] object ColumnStatsRowReader {

  private val IsDeleted = ColumnStatsEntryDecoder.RowType.fieldIndex(HoodieMetadataPayload.COLUMN_STATS_FIELD_IS_DELETED)
  private val IsTightBound = ColumnStatsEntryDecoder.RowType.fieldIndex(HoodieMetadataPayload.COLUMN_STATS_FIELD_IS_TIGHT_BOUND)

  /**
   * Whether the merge of the entry of a row with any older version of its key returns the entry as it
   * is: a tight bound that is not deleted. The payload of the index drops an entry that is deleted when
   * it merges it with an older entry, and keeps it after a delete.
   */
  private[hudi] def decidesAlone(row: InternalRow): Boolean =
    !row.getBoolean(IsDeleted) && !row.isNullAt(IsTightBound) && row.getBoolean(IsTightBound)

  // Stands for a delete of a key among the versions merged
  private val Deleted: IndexedRecord = new org.apache.avro.generic.GenericData.Record(HoodieMetadataRecord.getClassSchema)

  /**
   * Merges two versions of a key as the record merger of the payload of the index does: a delete
   * wins over an older version, a version wins over an older delete, and two records merge by the
   * payload, whose result is a delete when it is deleted.
   */
  private def merge(older: IndexedRecord, newer: IndexedRecord): IndexedRecord = {
    if (newer eq Deleted) {
      Deleted
    } else if (older eq Deleted) {
      newer
    } else {
      val combined = new HoodieMetadataPayload(HOption.of(newer.asInstanceOf[GenericRecord])).combineAndGetUpdateValue(older, null)
      if (combined.isPresent) combined.get else Deleted
    }
  }
}
