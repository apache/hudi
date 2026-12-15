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

import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.exception.HoodieMetadataException
import org.apache.hudi.metadata.{ColumnStatsEntryLayout, MetadataEntryDecoding}

import org.apache.avro.{LogicalTypes, Schema}
import org.apache.avro.Schema.Type._
import org.apache.avro.io.{BinaryDecoder, DecoderFactory, ResolvingDecoder}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import java.math.BigInteger

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Decodes the stored bytes of a column stats or partition stats entry into an [[InternalRow]] of the
 * layout [[HoodieMetadataColumnStats]] converts to, without building a record per entry. An entry is
 * read through the layout of [[ColumnStatsEntryLayout]].
 *
 * The record reader of the index takes the minimum and the maximum of an entry apart and wraps them
 * again by their value type. That gives the stored wrapper back for the entries writers store, which
 * this decoder returns as stored. For an entry it would not give back ([[ColumnStatsEntryLayout.readsAsStored]]),
 * [[decode]] returns null, and the entry has to be read through the record reader.
 *
 * A decoder serves one writer schema and is not thread-safe.
 */
private[hudi] class ColumnStatsEntryDecoder(writerSchema: HoodieSchema) {

  import ColumnStatsEntryDecoder._

  private val resolver: ResolvingDecoder = DecoderFactory.get().resolvingDecoder(writerSchema.toAvroSchema, ColumnStatsEntryLayout.READER_SCHEMA, null)
  private var bytesDecoder: BinaryDecoder = _

  /**
   * Decodes the entry stored in `length` bytes of `bytes` from `offset`, or returns null if the
   * record reader reads it into another shape.
   */
  def decode(bytes: Array[Byte], offset: Int, length: Int): InternalRow = {
    bytesDecoder = DecoderFactory.get().binaryDecoder(bytes, offset, length, bytesDecoder)
    MetadataEntryDecoding.enterRequiredEntry(resolver, bytesDecoder, ColumnStatsEntryLayout.ENTRY_OR_NULL_SCHEMA, "column stats")
    val row = EntryReader.read(resolver).asInstanceOf[InternalRow]
    resolver.drain()
    if (readsAsStored(row)) row else null
  }
}

private[hudi] object ColumnStatsEntryDecoder {

  /**
   * The layout the rows of column stats entries take: that of [[ColumnStatsEntryLayout.ENTRY_SCHEMA]], whose
   * fields are at the positions of the layout, and whose struct of a minimum or a maximum has a field per wrapper.
   */
  val RowType: StructType = ColumnStatsIndexSupport.columnStatsRecordStructType
  require(RowType.fieldNames.toSeq == ColumnStatsEntryLayout.ENTRY_SCHEMA.getFields.asScala.map(_.name),
    s"The fields of $RowType are not those of the column stats entry in their order")

  private val WrapperCount = ColumnStatsEntryLayout.wrapperCount()
  // The type of the value of each wrapper in the struct of a minimum or a maximum
  private val WrapperValueTypes: Array[DataType] = RowType(ColumnStatsEntryLayout.MIN_VALUE).dataType.asInstanceOf[StructType].fields
    .map(_.dataType.asInstanceOf[StructType](0).dataType)

  private val EntryReader: ValueReader = compile(ColumnStatsEntryLayout.ENTRY_SCHEMA, RowType)

  /** Reads one value of a schema from a resolving decoder, as the Catalyst value of a data type. */
  private trait ValueReader {
    def read(in: ResolvingDecoder): Any
  }

  /**
   * Compiles the reader of the values of a schema into the Catalyst values the Avro deserializer of
   * Spark gives for them: a union of one type besides null is that type or null, and a union of
   * several is a struct with the field of the branch set.
   */
  private def compile(schema: Schema, dataType: DataType): ValueReader = (schema.getType, dataType) match {
    case (UNION, _) =>
      val types = schema.getTypes.asScala.toIndexedSeq
      val branches = types.indices.filter(types(_).getType != NULL)
      if (branches.size == 1) {
        val branchReader = compile(types(branches.head), dataType)
        in => if (types(in.readIndex()).getType == NULL) {
          in.readNull()
          null
        } else {
          branchReader.read(in)
        }
      } else {
        dataType match {
          case struct: StructType if struct.length == branches.size =>
            val readers = new Array[ValueReader](types.size)
            val fields = Array.fill(types.size)(-1)
            branches.zipWithIndex.foreach { case (branch, field) =>
              readers(branch) = compile(types(branch), struct(field).dataType)
              fields(branch) = field
            }
            in => {
              val branch = in.readIndex()
              if (fields(branch) < 0) {
                in.readNull()
                null
              } else {
                val row = new GenericInternalRow(struct.length)
                row.update(fields(branch), readers(branch).read(in))
                row
              }
            }
          case _ => throw unsupported(schema, dataType)
        }
      }
    case (RECORD, struct: StructType) if struct.length == schema.getFields.size =>
      val readers = schema.getFields.asScala.zip(struct.fields).map { case (field, structField) => compile(field.schema(), structField.dataType) }.toArray
      in => {
        val row = new GenericInternalRow(readers.length)
        for (field <- in.readFieldOrder()) {
          row.update(field.pos(), readers(field.pos()).read(in))
        }
        row
      }
    case (STRING, StringType) =>
      in => {
        val utf8 = in.readString(null)
        UTF8String.fromBytes(utf8.getBytes, 0, utf8.getByteLength)
      }
    case (BYTES, decimalType: DecimalType) if schema.getLogicalType.isInstanceOf[LogicalTypes.Decimal] =>
      in => {
        val unscaled = new java.math.BigDecimal(new BigInteger(readBytes(in)), decimalType.scale)
        if (decimalType.precision <= Decimal.MAX_LONG_DIGITS) {
          Decimal(unscaled.unscaledValue().longValue(), decimalType.precision, decimalType.scale)
        } else {
          Decimal(unscaled, decimalType.precision, decimalType.scale)
        }
      }
    case (BYTES, BinaryType) => in => readBytes(in)
    case (BOOLEAN, BooleanType) => in => in.readBoolean()
    case (INT, IntegerType) => in => in.readInt()
    case (LONG, LongType) => in => in.readLong()
    case (FLOAT, FloatType) => in => in.readFloat()
    case (DOUBLE, DoubleType) => in => in.readDouble()
    case (ARRAY, ArrayType(elementType, _)) =>
      val elementReader = compile(schema.getElementType, elementType)
      in => {
        val elements = ArrayBuffer[Any]()
        var count = in.readArrayStart()
        while (count > 0) {
          var i = 0L
          while (i < count) {
            elements += elementReader.read(in)
            i += 1
          }
          count = in.arrayNext()
        }
        new GenericArrayData(elements.toArray)
      }
    case _ => throw unsupported(schema, dataType)
  }

  private def readBytes(in: ResolvingDecoder): Array[Byte] = {
    val buffer = in.readBytes(null)
    val bytes = new Array[Byte](buffer.remaining())
    buffer.get(bytes)
    bytes
  }

  private def unsupported(schema: Schema, dataType: DataType): HoodieMetadataException =
    new HoodieMetadataException(s"Cannot decode values of $schema into $dataType")

  /** Whether the record reader reads the entry of the row as it is stored (see [[ColumnStatsEntryLayout.readsAsStored]]). */
  private def readsAsStored(row: InternalRow): Boolean = {
    val min = wrapperField(row, ColumnStatsEntryLayout.MIN_VALUE)
    val max = wrapperField(row, ColumnStatsEntryLayout.MAX_VALUE)
    val valueTypeSet = !row.isNullAt(ColumnStatsEntryLayout.VALUE_TYPE)
    val valueType = if (valueTypeSet) row.getStruct(ColumnStatsEntryLayout.VALUE_TYPE, 2) else null
    ColumnStatsEntryLayout.readsAsStored(
      !row.isNullAt(ColumnStatsEntryLayout.FILE_NAME) && !row.isNullAt(ColumnStatsEntryLayout.COLUMN_NAME),
      valueTypeSet,
      if (valueTypeSet) valueType.getInt(ColumnStatsEntryLayout.VALUE_TYPE_ORDINAL) else -1,
      if (valueTypeSet && !valueType.isNullAt(ColumnStatsEntryLayout.VALUE_TYPE_ADDITIONAL_INFO)) {
        valueType.getUTF8String(ColumnStatsEntryLayout.VALUE_TYPE_ADDITIONAL_INFO).toString
      } else {
        null
      },
      min, wrapperValue(row, ColumnStatsEntryLayout.MIN_VALUE, min),
      max, wrapperValue(row, ColumnStatsEntryLayout.MAX_VALUE, max))
  }

  /** The field of the wrapper struct that is set, or -1 for no value. */
  private def wrapperField(row: InternalRow, ordinal: Int): Int = {
    if (row.isNullAt(ordinal)) {
      -1
    } else {
      val wrapper = row.getStruct(ordinal, WrapperCount)
      (0 until WrapperCount).find(!wrapper.isNullAt(_)).getOrElse(-1)
    }
  }

  /** The value of the wrapper set in the struct of a minimum or a maximum, if it holds bytes or a string. */
  private def wrapperValue(row: InternalRow, ordinal: Int, field: Int): AnyRef = if (field < 0) {
    null
  } else {
    val value = row.getStruct(ordinal, WrapperCount).getStruct(field, 1)
    WrapperValueTypes(field) match {
      case BinaryType => value.getBinary(0)
      case StringType => value.getUTF8String(0)
      case _ => null
    }
  }
}
