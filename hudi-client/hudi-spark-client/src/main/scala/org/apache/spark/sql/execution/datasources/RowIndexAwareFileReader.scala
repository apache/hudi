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

package org.apache.spark.sql.execution.datasources

import org.apache.hadoop.conf.Configuration
import org.apache.hudi.common.schema.internal.InternalSchema
import org.apache.hudi.common.table.read.buffer.PositionBasedFileGroupRecordBuffer.ROW_INDEX_TEMPORARY_COLUMN_NAME
import org.apache.hudi.common.util
import org.apache.hudi.storage.StorageConfiguration
import org.apache.parquet.schema.MessageType
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.{AtomicType, StructType}

/**
 * Reads base files with the vectorized reader where it reads them as the row reader does: the
 * read asks for no row index (position-based merging needs it, and the vectorized reader does not
 * fill it) and every requested column is atomic (the vectorized reader refuses a nested column
 * whose type changed, which a write cannot rule out up front). Other reads take the row reader.
 */
class RowIndexAwareFileReader(vectorizedReader: SparkColumnarFileReader,
                              rowReader: SparkColumnarFileReader) extends SparkColumnarFileReader {
  override def read(file: PartitionedFile,
                    requiredSchema: StructType,
                    partitionSchema: StructType,
                    internalSchemaOpt: util.Option[InternalSchema],
                    filters: Seq[Filter],
                    storageConf: StorageConfiguration[Configuration],
                    tableSchemaOpt: util.Option[MessageType]): Iterator[InternalRow] = {
    val vectorized = !requiredSchema.fieldNames.contains(ROW_INDEX_TEMPORARY_COLUMN_NAME) &&
      requiredSchema.fields.forall(_.dataType.isInstanceOf[AtomicType])
    val reader = if (vectorized) vectorizedReader else rowReader
    reader.read(file, requiredSchema, partitionSchema, internalSchemaOpt, filters, storageConf, tableSchemaOpt)
  }
}
