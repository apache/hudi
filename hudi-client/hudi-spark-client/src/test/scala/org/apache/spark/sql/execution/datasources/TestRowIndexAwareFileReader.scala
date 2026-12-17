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
import org.apache.hudi.HoodieSparkUtils
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.schema.internal.InternalSchema
import org.apache.hudi.common.table.read.buffer.PositionBasedFileGroupRecordBuffer.ROW_INDEX_TEMPORARY_COLUMN_NAME
import org.apache.hudi.common.util
import org.apache.hudi.storage.StorageConfiguration
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class TestRowIndexAwareFileReader {

  private class NamedReader(name: String) extends SparkColumnarFileReader {
    override def read(file: PartitionedFile,
                      requiredSchema: StructType,
                      partitionSchema: StructType,
                      internalSchemaOpt: util.Option[InternalSchema],
                      filters: Seq[Filter],
                      storageConf: StorageConfiguration[Configuration],
                      tableSchemaOpt: util.Option[MessageType]): Iterator[InternalRow] =
      Iterator.single(InternalRow(UTF8String.fromString(name)))
  }

  private val reader = new RowIndexAwareFileReader(new NamedReader("vectorized"), new NamedReader("row"))

  private def readerFor(schema: StructType, tableSchemaOpt: util.Option[MessageType] = util.Option.empty()): String =
    reader.read(null, schema, new StructType(), util.Option.empty(), Seq.empty, null, tableSchemaOpt).next().getString(0)

  private val id = StructField("id", IntegerType)

  @Test
  def testReaderChoice(): Unit = {
    assertEquals("vectorized", readerFor(StructType(Seq(id, StructField("name", StringType), StructField("bytes", BinaryType)))))
    assertEquals("row", readerFor(StructType(Seq(id, StructField(ROW_INDEX_TEMPORARY_COLUMN_NAME, LongType)))))
    assertEquals("row", readerFor(StructType(Seq(id, StructField("nested", StructType(Seq(id)))))))
    assertEquals("row", readerFor(StructType(Seq(id, StructField("ints", ArrayType(IntegerType))))))

    // A VECTOR column reaches the base file reader as BinaryType, which is atomic, with its type in the metadata.
    val vectorMetadata = new MetadataBuilder().putString(HoodieSchema.TYPE_METADATA_FIELD, "VECTOR(4)").build()
    assertEquals("row", readerFor(StructType(Seq(id, StructField("embedding", BinaryType, nullable = true, vectorMetadata)))))
  }

  @Test
  def testTimestampMillisTableBelowSpark35(): Unit = {
    val flat = StructType(Seq(id, StructField("ts", TimestampType)))
    val millisTable = MessageTypeParser.parseMessageType(
      "message t { required int32 id; optional group s { optional int64 ts (TIMESTAMP(MILLIS,true)); } }")
    val microsTable = MessageTypeParser.parseMessageType(
      "message t { required int32 id; optional int64 ts (TIMESTAMP(MICROS,true)); }")
    assertEquals(if (HoodieSparkUtils.gteqSpark3_5) "vectorized" else "row", readerFor(flat, util.Option.of(millisTable)))
    assertEquals("vectorized", readerFor(flat, util.Option.of(microsTable)))
  }

  @Test
  def testVariant(): Unit = {
    if (HoodieSparkUtils.gteqSpark4_0) {
      val topLevel = StructType.fromDDL("id INT, v VARIANT")
      assertEquals(if (HoodieSparkUtils.gteqSpark4_1) "row" else "vectorized", readerFor(topLevel))
    }
  }
}
