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
import org.apache.hudi.{HoodieSparkUtils, SparkFileFormatInternalRowReaderContext}
import org.apache.hudi.common.schema.internal.InternalSchema
import org.apache.hudi.common.table.read.buffer.PositionBasedFileGroupRecordBuffer.ROW_INDEX_TEMPORARY_COLUMN_NAME
import org.apache.hudi.common.util
import org.apache.hudi.storage.StorageConfiguration
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Type}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.{AtomicType, StructType}

import scala.collection.JavaConverters._

/**
 * Reads base files with the vectorized reader where it reads them as the row reader does, and
 * other reads with the row reader. The gate is evaluated per read from the read's own schemas,
 * so it holds on executors without the session conf.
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
    val reader = if (RowIndexAwareFileReader.canReadVectorized(requiredSchema, tableSchemaOpt)) vectorizedReader else rowReader
    reader.read(file, requiredSchema, partitionSchema, internalSchemaOpt, filters, storageConf, tableSchemaOpt)
  }
}

object RowIndexAwareFileReader {

  /**
   * Whether a write-side base file read may take the vectorized reader. It excludes what the query
   * path (HoodieFileGroupReaderBasedFileFormat) excludes: VECTOR columns, which reach the reader as
   * binary, a variant on Spark 4.1+, and below Spark 3.5 a table with a timestamp-millis column. A
   * variant is matched by its type name, as this module compiles against Spark versions without one.
   * It also excludes a read that asks for the row index (position-based merging needs it, and the
   * vectorized reader does not fill it) and a non-atomic column (the vectorized reader refuses a
   * nested column whose type changed, which a write cannot rule out up front), which covers the
   * nested variants and variant projections the query path excludes.
   */
  private def canReadVectorized(requiredSchema: StructType, tableSchemaOpt: util.Option[MessageType]): Boolean =
    !requiredSchema.fieldNames.contains(ROW_INDEX_TEMPORARY_COLUMN_NAME) &&
      requiredSchema.fields.forall(_.dataType.isInstanceOf[AtomicType]) &&
      SparkFileFormatInternalRowReaderContext.detectVectorColumnsFromMetadata(requiredSchema).isEmpty &&
      !(HoodieSparkUtils.gteqSpark4_1 && requiredSchema.fields.exists(_.dataType.typeName == "variant")) &&
      (HoodieSparkUtils.gteqSpark3_5 || !(tableSchemaOpt.isPresent && hasTimestampMillis(tableSchemaOpt.get)))

  private def hasTimestampMillis(fieldType: Type): Boolean = if (fieldType.isPrimitive) {
    fieldType.getLogicalTypeAnnotation match {
      case ts: LogicalTypeAnnotation.TimestampLogicalTypeAnnotation => ts.getUnit == LogicalTypeAnnotation.TimeUnit.MILLIS
      case _ => false
    }
  } else {
    fieldType.asGroupType.getFields.asScala.exists(hasTimestampMillis)
  }
}
