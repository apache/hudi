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

import org.apache.hudi.common.config.TypedProperties
import org.apache.hudi.common.model.HoodieRecord.HoodieMetadataField
import org.apache.hudi.keygen.{KeyGenerator, SimpleKeyGenerator}
import org.apache.hudi.keygen.constant.KeyGeneratorOptions

import org.apache.avro.{Conversions, LogicalTypes, Schema, SchemaBuilder}
import org.apache.avro.generic.GenericData
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, Cast, EqualTo, Expression, FromUnixTime, GreaterThan, In, Literal, Not, Or}
import org.apache.spark.sql.types.{BinaryType, BooleanType, DataType, DateType, Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, StringType, StructField, StructType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String
import org.junit.jupiter.api.Assertions.{assertEquals, assertNotEquals, assertTrue}
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

import java.math.{BigDecimal => JBigDecimal}
import java.sql.Timestamp
import java.util.TimeZone

class TestRecordLevelIndexSupport {
  // dummy record key field
  val recordKeyField = "_row_key"

  @ParameterizedTest
  @ValueSource(strings = Array("_row_key", "_hoodie_record_key"))
  def testFilterQueryWithRecordKey(filterColumnName: String): Unit = {
    // Case 1: EqualTo filters not on simple AttributeReference and non-Literal should return empty result
    val fmt = "yyyy-MM-dd HH:mm:ss"
    val fromUnixTime = FromUnixTime(Literal(0L), Literal(fmt), Some(TimeZone.getDefault.getID))
    var testFilter: Expression = EqualTo(fromUnixTime, Literal("2020-01-01 00:10:20"))
    var result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.empty)
    assertTrue(result.isEmpty)

    // Case 2: EqualTo filters not on Literal and not on simple AttributeReference should return empty result
    testFilter = EqualTo(Literal("2020-01-01 00:10:20"), fromUnixTime)
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.empty)
    assertTrue(result.isEmpty)

    // Case 3: EqualTo filters on simple AttributeReference and non-Literal should return empty result
    testFilter = EqualTo(AttributeReference(filterColumnName, StringType, nullable = true)(), fromUnixTime)
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.empty)
    assertTrue(result.isEmpty)

    // Case 4: EqualTo filters on simple AttributeReference and Literal which should return non-empty result
    testFilter = EqualTo(AttributeReference(filterColumnName, StringType, nullable = true)(), Literal("row1"))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply(recordKeyField))
    assertTrue(result.isDefined)
    assertEquals(result, Option.apply(testFilter, List.apply("row1")))

    // case 5: EqualTo on fields other than record key should return empty result unless it's _hoodie_record_key
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply("blah"))
    if (filterColumnName.equals(HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName)) {
      assertTrue(result.isDefined)
      assertEquals(result, Option.apply(testFilter, List.apply("row1")))
    } else {
      assertTrue(result.isEmpty)
    }

    // Case 6: In filter on fields other than record key should return empty result unless it's _hoodie_record_key
    testFilter = In(AttributeReference(filterColumnName, StringType, nullable = true)(), List.apply(Literal("xyz"), Literal("abc")))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply("blah"))
    if (filterColumnName.equals(HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName)) {
      assertTrue(result.isDefined)
      assertEquals(result, Option.apply(testFilter, List.apply("xyz", "abc")))
    } else {
      assertTrue(result.isEmpty)
    }

    // Case 7: In filter on record key should return non-empty result
    testFilter = In(AttributeReference(filterColumnName, StringType, nullable = true)(), List.apply(Literal("xyz"), Literal("abc")))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply(recordKeyField))
    assertTrue(result.isDefined)
    assertEquals(result, Option.apply(testFilter, List.apply("xyz", "abc")))

    // Case 8: In filter on simple AttributeReference(on record-key) and non-Literal should return empty result
    testFilter = In(AttributeReference(filterColumnName, StringType, nullable = true)(), List.apply(fromUnixTime))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply(HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName))
    assertTrue(result.isEmpty)

    // Case 9: Anything other than EqualTo and In predicate is not supported. Hence it returns empty result
    testFilter = Not(In(AttributeReference(filterColumnName, StringType, nullable = true)(), List.apply(Literal("xyz"), Literal("abc"))))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply(HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName))
    assertTrue(result.isEmpty)

    testFilter = Not(In(AttributeReference(filterColumnName, StringType, nullable = true)(), List.apply(fromUnixTime)))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply(HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName))
    assertTrue(result.isEmpty)

    testFilter = GreaterThan(AttributeReference(filterColumnName, StringType, nullable = true)(), Literal("row1"))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply(HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName))
    assertTrue(result.isEmpty)

    // Case 10: Complex AND query with IN query on multiple columns returns the corresponding literals
    val rk1InFilter = In(AttributeReference("rk1", StringType, nullable = true)(), List.apply(Literal("a1"), Literal("a2")))
    val rk2InFilter = In(AttributeReference("rk2", StringType, nullable = true)(), List.apply(Literal("b1"), Literal("b2")))
    val rk3InFilter = In(AttributeReference("rk3", StringType, nullable = true)(), List.apply(Literal("c1"), Literal("c2")))
    testFilter = And(rk3InFilter, And(rk2InFilter, rk1InFilter))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply("rk1"), RecordLevelIndexSupport.getComplexKeyLiteralGenerator())
    assertTrue(result.get._2.contains("rk1:a1"))
    assertTrue(result.get._2.contains("rk1:a2"))

    // Case 11: Complex AND query with EqualTo and In query on multiple columns returns the corresponding literals
    var rk1EqFilter = EqualTo(AttributeReference("rk1", StringType, nullable = true)(), Literal("a1"))
    var rk2EqFilter = EqualTo(AttributeReference("rk2", StringType, nullable = true)(), Literal("b1"))
    testFilter = And(rk3InFilter, And(rk2EqFilter, rk1EqFilter))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply("rk1"), RecordLevelIndexSupport.getComplexKeyLiteralGenerator())
    assertTrue(result.get._2.contains("rk1:a1"))

    // Case 12: Test negative case with complex query using the above testFilter on a different record key
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply("rk4"), RecordLevelIndexSupport.getComplexKeyLiteralGenerator())
    assertTrue(result.isEmpty)

    // Case 11: Test unsupported query type with And
    testFilter = And(rk3InFilter, Or(rk2EqFilter, rk1EqFilter))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply("rk1"), RecordLevelIndexSupport.getComplexKeyLiteralGenerator())
    assertTrue(result.isEmpty)

    // Case 11: Test unsupported query type with And. Here the unsupported query OR is at second level from the root query type
    testFilter = And(rk1EqFilter, And(rk1InFilter, Or(rk1EqFilter, rk1EqFilter)))
    result = RecordLevelIndexSupport.filterQueryWithRecordKey(testFilter, Option.apply("rk1"), RecordLevelIndexSupport.getComplexKeyLiteralGenerator())
    assertTrue(result.isEmpty)
  }

  /**
   * The lookup must ask for the keys that the key generator makes from an Avro record, as on insert and upsert, and from
   * an InternalRow, as in the bulk_insert row writer.
   */
  @Test
  def testRecordKeyLookupMatchesWriters(): Unit = {
    val string = Schema.create(Schema.Type.STRING)
    val date = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))
    Seq[(DataType, Any, Schema, Any, Seq[String])](
      (StringType, UTF8String.fromString("row1"), string, "row1", Seq("row1")),
      (StringType, UTF8String.fromString("19723"), string, "19723", Seq("19723")),
      (BooleanType, true, Schema.create(Schema.Type.BOOLEAN), true, Seq("true")),
      (IntegerType, 42, Schema.create(Schema.Type.INT), 42, Seq("42")),
      (LongType, 1704103200123456L, Schema.create(Schema.Type.LONG), 1704103200123456L, Seq("1704103200123456")),
      (FloatType, 1.5f, Schema.create(Schema.Type.FLOAT), 1.5f, Seq("1.5")),
      (DoubleType, 2.25d, Schema.create(Schema.Type.DOUBLE), 2.25d, Seq("2.25")),
      (DateType, 19723, date, 19723, Seq("2024-01-01", "19723")),
      (DateType, -1, date, -1, Seq("1969-12-31", "-1")),
      decimalCase("1.50", 2, Seq("1.50")),
      decimalCase("0.0000001", 7, Seq("1E-7", "0.0000001"))
    ).foreach { case (dataType, value, avroSchema, avroValue, keys) =>
      val attribute = AttributeReference("k", dataType)()
      val literal = Literal(value, dataType)
      Seq(EqualTo(attribute, literal), EqualTo(literal, attribute), In(attribute, Seq(literal))).foreach { filter =>
        assertEquals(Some(keys), lookupKeys(filter), s"$filter")
        assertEquals(Some(keys.map("k:" + _)), lookupKeys(filter, isComplexKey = true), s"$filter")
      }
      assertTrue(keys.contains(avroWriterKey(avroSchema, avroValue)), s"$literal")
      assertTrue(keys.contains(rowWriterKey(dataType, value)), s"$literal")
    }
  }

  /**
   * The writers store different keys for the same timestamp or binary value, so the filter must not prune.
   */
  @Test
  def testNoRecordKeyLookupForTypesWithWriterDependentKeys(): Unit = {
    val micros = 1704103200123456L
    assertEquals("1704103200123456", avroWriterKey(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)), micros))
    assertEquals("1704103200123", avroWriterKey(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG)), micros / 1000))
    assertEquals(new Timestamp(micros / 1000).toString, rowWriterKey(TimestampType, micros))
    assertNotEquals(rowWriterKey(BinaryType, "a".getBytes), rowWriterKey(BinaryType, "a".getBytes))

    val timestampNtz = if (HoodieSparkUtils.gteqSpark3_4) Seq((DataType.fromDDL("timestamp_ntz"), micros)) else Seq.empty
    // 0.0 equals -0.0, but their keys differ
    (Seq((TimestampType, micros), (BinaryType, "a".getBytes), (DoubleType, 0.0d), (FloatType, -0.0f)) ++ timestampNtz)
      .foreach { case (dataType, value) =>
        val attribute = AttributeReference("k", dataType)()
        val literal = Literal(value, dataType)
        Seq(EqualTo(attribute, literal), EqualTo(literal, attribute), In(attribute, Seq(literal))).foreach { filter =>
          assertEquals(None, lookupKeys(filter), s"$filter")
          assertEquals(None, lookupKeys(filter, isComplexKey = true), s"$filter")
        }
      }
  }

  @Test
  def testRecordKeyLookupWithNullAndEmptyLiterals(): Unit = {
    val date = AttributeReference("k", DateType)()
    assertEquals(None, lookupKeys(EqualTo(date, Literal(null, DateType))))
    // null equals no key, but the other values in the list can still match
    assertEquals(Some(Seq("2024-01-01", "19723")), lookupKeys(In(date, Seq(Literal(null, DateType), Literal(19723, DateType)))))

    val string = AttributeReference("k", StringType)()
    assertEquals(Some(Seq("k:" + KeyGenerator.EMPTY_RECORDKEY_PLACEHOLDER)), lookupKeys(EqualTo(string, Literal("")), isComplexKey = true))
  }

  @Test
  def testRecordKeyLookupWithMetaField(): Unit = {
    val metaField = AttributeReference(HoodieMetadataField.RECORD_KEY_METADATA_FIELD.getFieldName, StringType)()
    assertEquals(Some(Seq("2024-01-01")), lookupKeys(EqualTo(metaField, Literal("2024-01-01"))))
    // The whole record key does not tell the value of the key field
    assertEquals(None, lookupKeys(EqualTo(metaField, Literal("k:2024-01-01,name:a")), isComplexKey = true))
  }

  @Test
  def testRecordKeyLookupWithCast(): Unit = {
    def filters(from: DataType, to: DataType, value: Any): Seq[Expression] = {
      val cast = Cast(AttributeReference("k", from)(), to, Some("UTC"))
      Seq(EqualTo(cast, Literal.create(value, to)), EqualTo(Literal.create(value, to), cast))
    }

    // Different keys give different strings, so the string tells the key
    filters(LongType, StringType, "42").foreach(filter => assertEquals(Some(Seq("42")), lookupKeys(filter)))
    filters(DateType, StringType, "2024-01-01").foreach(filter => assertEquals(Some(Seq("2024-01-01", "19723")), lookupKeys(filter)))
    filters(DecimalType(10, 2), StringType, "1.50").foreach(filter => assertEquals(Some(Seq("1.50")), lookupKeys(filter)))

    // The literal matches more than one key, for example '5' and '05', or no key at all
    (filters(StringType, IntegerType, 5)
      ++ filters(StringType, DateType, 19723)
      ++ filters(LongType, DoubleType, 5.0d)
      ++ filters(DateType, TimestampType, 1704067200000000L)
      ++ filters(TimestampType, DateType, 19723)
      ++ filters(DateType, StringType, "abc")
      ).foreach(filter => assertEquals(None, lookupKeys(filter), s"$filter"))
  }

  private def decimalCase(value: String, scale: Int, keys: Seq[String]): (DataType, Any, Schema, Any, Seq[String]) = {
    val logicalType = LogicalTypes.decimal(10, scale)
    val avroSchema = logicalType.addToSchema(Schema.createFixed("dec", null, null, 5))
    val avroValue = new Conversions.DecimalConversion().toFixed(new JBigDecimal(value), avroSchema, logicalType)
    (DecimalType(10, scale), Decimal(BigDecimal(value), 10, scale), avroSchema, avroValue, keys)
  }

  private def lookupKeys(filter: Expression, isComplexKey: Boolean = false): Option[Seq[String]] = {
    val literalGenerator = if (isComplexKey) {
      RecordLevelIndexSupport.getComplexKeyLiteralGenerator()
    } else {
      RecordLevelIndexSupport.getSimpleLiteralGenerator()
    }
    RecordLevelIndexSupport.filterQueryWithRecordKey(filter, Option.apply("k"), literalGenerator).map(_._2)
  }

  private def avroWriterKey(avroSchema: Schema, value: Any): String = {
    val schema = SchemaBuilder.record("rec").fields().name("k").`type`(avroSchema).noDefault().requiredString("p").endRecord()
    val record = new GenericData.Record(schema)
    record.put("k", value)
    record.put("p", "p1")
    keyGenerator.getRecordKey(record)
  }

  private def rowWriterKey(dataType: DataType, value: Any): String = {
    val structType = StructType(Seq(StructField("k", dataType), StructField("p", StringType)))
    keyGenerator.getRecordKey(InternalRow(value, UTF8String.fromString("p1")), structType).toString
  }

  private def keyGenerator: SimpleKeyGenerator = {
    val props = new TypedProperties()
    props.put(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key, "k")
    props.put(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key, "p")
    new SimpleKeyGenerator(props)
  }
}
