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
 * it, from the versions of the key. A key of one version is decoded from its stored bytes. The
 * versions of a key of several are merged as the record reader merges them: the versions of the log
 * blocks from the oldest to the newest, and the base file with the result, each pair by the payload
 * of the index, which widens the minimum and the maximum unless one of them is deleted or the newer
 * one is a tight bound.
 *
 * A reader is not thread-safe.
 */
private[hudi] class ColumnStatsRowReader extends MetadataKeyedLookup.KeyReader[InternalRow] {

  import ColumnStatsRowReader._

  private val decoders = new IdentityHashMap[HoodieSchema, ColumnStatsEntryDecoder]()
  private val recordReaders = new IdentityHashMap[HoodieSchema, GenericDatumReader[GenericRecord]]()
  private var bytesDecoder: BinaryDecoder = _
  private lazy val toRow: GenericRecord => Option[InternalRow] = HoodieSchemaConversionUtils.createGenericRecordToInternalRowConverter(
    HoodieSchema.fromAvroSchema(HoodieMetadataColumnStats.SCHEMA$), ColumnStatsEntryDecoder.RowType)

  override def read(lookup: MetadataKeyedLookup, rows: java.util.List[InternalRow]): Unit = {
    val versions = lookup.getVersionCount
    if (versions == 1) {
      if (lookup.readVersion(0)) {
        val decoded = decoders.computeIfAbsent(lookup.getValueSchema, (schema: HoodieSchema) => new ColumnStatsEntryDecoder(schema))
          .decode(lookup.getValueBytes, lookup.getValueOffset, lookup.getValueLength)
        val row = if (decoded != null) decoded else rowOf(readRecord(lookup))
        if (row != null) {
          rows.add(row)
        }
      }
    } else {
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
  }

  /** A version of the current key: its record, or [[Deleted]] for a delete. */
  private def readEntry(lookup: MetadataKeyedLookup, version: Int): IndexedRecord =
    if (lookup.readVersion(version)) readRecord(lookup) else Deleted

  private def readRecord(lookup: MetadataKeyedLookup): GenericRecord = {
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
