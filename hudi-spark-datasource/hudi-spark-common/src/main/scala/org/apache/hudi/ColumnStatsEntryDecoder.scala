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

import org.apache.hudi.avro.model.HoodieMetadataRecord
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaUtils => SchemaProjection}
import org.apache.hudi.exception.HoodieMetadataException
import org.apache.hudi.metadata.HoodieMetadataPayload._
import org.apache.hudi.metadata.stats.ValueType

import org.apache.avro.{LogicalTypes, Schema}
import org.apache.avro.Schema.Type._
import org.apache.avro.io.{BinaryDecoder, DecoderFactory, ResolvingDecoder}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import java.math.BigInteger
import java.util.Collections

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Decodes the stored bytes of a column stats or partition stats entry into an [[InternalRow]] of the
 * layout [[HoodieMetadataColumnStats]] converts to, without building a record per entry. An entry is
 * read by resolving the schema it was written with against the column stats field of the metadata
 * record schema, the way a record reader given both schemas resolves them.
 *
 * The record reader of the index takes the minimum and the maximum of an entry apart and wraps them
 * again by their value type. That gives the stored wrapper back for the entries writers store, which
 * this decoder returns as stored. For an entry it would not give back, [[decode]] returns null, and the
 * entry has to be read through the record reader.
 *
 * A decoder serves one writer schema and is not thread-safe.
 */
private[hudi] class ColumnStatsEntryDecoder(writerSchema: HoodieSchema) {

  import ColumnStatsEntryDecoder._

  private val resolver: ResolvingDecoder = DecoderFactory.get().resolvingDecoder(writerSchema.toAvroSchema, ReaderSchema, null)
  private var bytesDecoder: BinaryDecoder = _

  /**
   * Decodes the entry stored in `length` bytes of `bytes` from `offset`, or returns null if the
   * record reader reads it into another shape.
   */
  def decode(bytes: Array[Byte], offset: Int, length: Int): InternalRow = {
    bytesDecoder = DecoderFactory.get().binaryDecoder(bytes, offset, length, bytesDecoder)
    resolver.configure(bytesDecoder)
    // The column stats entry is the only field read of the metadata record
    resolver.readFieldOrder()
    if (EntryOrNullSchema.getTypes.get(resolver.readIndex()).getType == NULL) {
      throw new HoodieMetadataException("The metadata record is not a column stats entry")
    }
    val row = EntryReader.read(resolver).asInstanceOf[InternalRow]
    resolver.drain()
    if (readsAsStored(row)) row else null
  }
}

private[hudi] object ColumnStatsEntryDecoder {

  /** The layout the rows of column stats entries take. */
  val RowType: StructType = ColumnStatsIndexSupport.columnStatsRecordStructType

  // The metadata record with only its column stats entry
  private val ReaderSchema: Schema = SchemaProjection.projectSchema(
    HoodieSchema.fromAvroSchema(HoodieMetadataRecord.getClassSchema), Collections.singletonList(SCHEMA_FIELD_ID_COLUMN_STATS))
    .toAvroSchema
  private val EntryOrNullSchema: Schema = ReaderSchema.getField(SCHEMA_FIELD_ID_COLUMN_STATS).schema()
  private val EntrySchema: Schema = EntryOrNullSchema.getTypes.asScala.find(_.getType != NULL).get

  private val FileName = RowType.fieldIndex(COLUMN_STATS_FIELD_FILE_NAME)
  private val ColumnName = RowType.fieldIndex(COLUMN_STATS_FIELD_COLUMN_NAME)
  private val MinValue = RowType.fieldIndex(COLUMN_STATS_FIELD_MIN_VALUE)
  private val MaxValue = RowType.fieldIndex(COLUMN_STATS_FIELD_MAX_VALUE)
  private val ValueTypeField = RowType.fieldIndex(COLUMN_STATS_FIELD_VALUE_TYPE)
  private val TypeOrdinal = RowType(ValueTypeField).dataType.asInstanceOf[StructType].fieldIndex(COLUMN_STATS_FIELD_VALUE_TYPE_ORDINAL)
  private val AdditionalInfo = RowType(ValueTypeField).dataType.asInstanceOf[StructType].fieldIndex(COLUMN_STATS_FIELD_VALUE_TYPE_ADDITIONAL_INFO)

  // The names of the wrappers of a minimum or a maximum, by the field of the row that holds each
  private val WrapperNames: Array[String] =
    EntrySchema.getField(COLUMN_STATS_FIELD_MIN_VALUE).schema().getTypes.asScala.filter(_.getType != NULL).map(_.getName).toArray
  // The wrappers the record reader gives back for an entry without a value type: those it unwraps
  // into a value of its own Java class
  private val WrappersKeptWithoutValueType = Set("BooleanWrapper", "IntWrapper", "LongWrapper", "FloatWrapper", "DoubleWrapper",
    "BytesWrapper", "StringWrapper", "DateWrapper", "DecimalWrapper", "TimestampMicrosWrapper", "LocalDateWrapper")

  private val EntryReader: ValueReader = compile(EntrySchema, RowType)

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

  /**
   * Whether the record reader reads the entry of the row as it is stored: with a file name and a
   * column name, a value type it knows, and a minimum and a maximum it wraps again into the same
   * wrapper with the same value.
   */
  private def readsAsStored(row: InternalRow): Boolean = {
    lazy val min = wrapperField(row, MinValue)
    lazy val max = wrapperField(row, MaxValue)
    if (row.isNullAt(FileName) || row.isNullAt(ColumnName)) {
      false
    } else if (row.isNullAt(ValueTypeField)) {
      Seq(min, max).forall(field => field < 0 || WrappersKeptWithoutValueType.contains(WrapperNames(field)))
    } else {
      val valueTypeInfo = row.getStruct(ValueTypeField, 2)
      val ordinal = valueTypeInfo.getInt(TypeOrdinal)
      // The record reader fails on a value type it does not know, and on the one of entries without a value type
      ordinal > ValueType.V1.ordinal() && ordinal < ValueType.values().length && {
        val valueType = ValueType.fromOrdinal(ordinal)
        val additionalInfo = if (valueTypeInfo.isNullAt(AdditionalInfo)) null else valueTypeInfo.getUTF8String(AdditionalInfo).toString
        val wrapper = valueType.getPrimitiveWrapperClass.getSimpleName
        (if (valueType == ValueType.DECIMAL) isCanonicalDecimalInfo(additionalInfo) else additionalInfo == null) &&
          Seq((min, MinValue), (max, MaxValue)).forall { case (field, ordinalOfValue) =>
            field < 0 || (WrapperNames(field) == wrapper && isCanonical(valueType, row.getStruct(ordinalOfValue, WrapperNames.length), field))
          }
      }
    }
  }

  /** The field of the wrapper struct that is set, or -1 for no value. */
  private def wrapperField(row: InternalRow, ordinal: Int): Int = {
    if (row.isNullAt(ordinal)) {
      -1
    } else {
      val wrapper = row.getStruct(ordinal, WrapperNames.length)
      WrapperNames.indices.find(!wrapper.isNullAt(_)).getOrElse(-1)
    }
  }

  private def isCanonicalDecimalInfo(additionalInfo: String): Boolean = additionalInfo != null && {
    val parts = additionalInfo.split(",")
    parts.length == 2 && parts.forall(part => part.nonEmpty && part.forall(Character.isDigit)) &&
      s"${parts(0).toInt},${parts(1).toInt}" == additionalInfo
  }

  /**
   * Whether the value a wrapper holds is the one the value type gives back for it: the unscaled
   * bytes of a decimal in their shortest form, and a UUID in its canonical form.
   */
  private def isCanonical(valueType: ValueType, wrapper: InternalRow, field: Int): Boolean = valueType match {
    case ValueType.DECIMAL =>
      val bytes = wrapper.getStruct(field, 1).getBinary(0)
      bytes.length > 0 && java.util.Arrays.equals(new BigInteger(bytes).toByteArray, bytes)
    case ValueType.UUID =>
      val value = wrapper.getStruct(field, 1).getUTF8String(0).toString
      scala.util.Try(java.util.UUID.fromString(value).toString).toOption.contains(value)
    case _ => true
  }
}
