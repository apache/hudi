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

import org.apache.hudi.avro.model.HoodieMetadataColumnStats
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.metadata.{ColumnStatsEntryLayout, ColumnStatsKeyReader, HoodieTableMetadataUtil, MetadataKeyedLookup}

import org.apache.spark.sql.catalyst.InternalRow

import java.util.IdentityHashMap

/**
 * Reads the column stats or partition stats row of a key, as the record reader of the index returns
 * it, from the versions of the key (see [[ColumnStatsKeyReader]]): an entry read as stored is decoded
 * by [[ColumnStatsEntryDecoder]], and the row of a record is the one the loaders of the index take.
 *
 * A reader is not thread-safe.
 */
private[hudi] class ColumnStatsRowReader extends ColumnStatsKeyReader[InternalRow] {

  private val decoders = new IdentityHashMap[HoodieSchema, ColumnStatsEntryDecoder]()
  private lazy val toRow: HoodieMetadataColumnStats => Option[InternalRow] = HoodieSchemaConversionUtils.createGenericRecordToInternalRowConverter(
    HoodieSchema.fromAvroSchema(HoodieMetadataColumnStats.SCHEMA$), ColumnStatsEntryDecoder.RowType)

  override protected def decode(lookup: MetadataKeyedLookup): InternalRow =
    decoders.computeIfAbsent(lookup.getValueSchema, (schema: HoodieSchema) => new ColumnStatsEntryDecoder(schema))
      .decode(lookup.getValueBytes, lookup.getValueOffset, lookup.getValueLength)

  override protected def decodedDecidesAlone(row: InternalRow): Boolean = ColumnStatsRowReader.decidesAlone(row)

  // The converter reuses the row it returns
  override protected def fromColumnStats(columnStats: HoodieMetadataColumnStats): InternalRow = toRow(columnStats).map(_.copy()).orNull

  /** The versions this reader decoded into records rather than rows. */
  private[hudi] def recordsRead: Long = getRecordsRead
}

private[hudi] object ColumnStatsRowReader {

  /**
   * Whether the merge of the entry of a row with any older version of its key returns the entry as it
   * is (see [[HoodieTableMetadataUtil.newerColumnStatsDecideAlone]]).
   */
  private[hudi] def decidesAlone(row: InternalRow): Boolean = HoodieTableMetadataUtil.newerColumnStatsDecideAlone(
    row.getBoolean(ColumnStatsEntryLayout.IS_DELETED),
    !row.isNullAt(ColumnStatsEntryLayout.IS_TIGHT_BOUND) && row.getBoolean(ColumnStatsEntryLayout.IS_TIGHT_BOUND))
}
