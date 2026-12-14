/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi

import org.apache.hudi.avro.model._
import org.apache.hudi.common.avro.HoodieAvroUtils
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaUtils => CommonSchemaUtils}
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.metadata.{ColumnRangeMetadataReader, ColumnStatsIndexRawKey, HoodieMetadataPayload, MetadataKeyedLookup, MetadataPartitionType}
import org.apache.hudi.metadata.stats.{HoodieColumnRangeMetadata, ValueType}

import org.apache.avro.Schema
import org.apache.avro.generic.{GenericDatumReader, GenericDatumWriter, GenericRecord}
import org.apache.avro.io.{DecoderFactory, EncoderFactory}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.junit.jupiter.api.Assertions.{assertEquals, assertNotNull, assertNull}
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource}
import org.mockito.ArgumentMatchers.anyInt
import org.mockito.Mockito.{mock, never, times, verify, when}
import org.mockito.invocation.InvocationOnMock

import java.io.ByteArrayOutputStream
import java.math.{BigDecimal => JBigDecimal}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._

/**
 * Tests that [[ColumnStatsEntryDecoder]] decodes the stored bytes of each kind of column stats entry
 * into the row the loaders of the index take from the payload of the same bytes, for every wrapper
 * of a minimum and a maximum, and gives the entries the payload reads into another shape back to it.
 * So does [[ColumnRangeMetadataReader]], into the column range the payload gives.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestColumnStatsEntryDecoder {

  private val metadataSchema: Schema = HoodieMetadataRecord.getClassSchema
  private val toRow = HoodieSchemaConversionUtils.createGenericRecordToInternalRowConverter(
    HoodieSchema.fromAvroSchema(HoodieMetadataColumnStats.SCHEMA$), ColumnStatsEntryDecoder.RowType)
  private val toScala = CatalystTypeConverters.createToScalaConverter(ColumnStatsEntryDecoder.RowType)

  def writerSchemas(): java.util.stream.Stream[Arguments] = java.util.stream.Stream.of(
    Arguments.of("current", metadataSchema),
    Arguments.of("with meta fields", CommonSchemaUtils.addMetadataFields(HoodieSchema.fromAvroSchema(metadataSchema)).toAvroSchema),
    Arguments.of("older, without a tight bound and a value type", olderSchema))

  @ParameterizedTest(name = "{0}")
  @MethodSource(Array("writerSchemas"))
  def testDecodesTheRowsThePayloadGives(name: String, writerSchema: Schema): Unit = {
    val decoder = new ColumnStatsEntryDecoder(HoodieSchema.fromAvroSchema(writerSchema))
    val olderWriter = writerSchema.getField(HoodieMetadataPayload.SCHEMA_FIELD_ID_COLUMN_STATS).schema().getTypes.asScala
      .exists(t => t.getType == Schema.Type.RECORD && t.getField(HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_TYPE) == null)
    val decodedDirectly = entries.filter { case (entryName, stats, readAsStored) =>
      // An older writer stores no value type: the entries of one are the entries without it
      if (olderWriter && stats.getValueType != null) {
        false
      } else {
        val bytes = store(writerSchema, stats)
        // The value is a range of a longer array, as it is in a block of an HFile
        val block = new Array[Byte](bytes.length + 13)
        java.util.Arrays.fill(block, 0x7f.toByte)
        System.arraycopy(bytes, 0, block, 6, bytes.length)
        val expected = rowThePayloadGives(writerSchema, bytes)
        val decoded = decoder.decode(block, 6, bytes.length)
        if (readAsStored) {
          assertNotNull(decoded, s"$entryName read as stored")
          assertEquals(expected, toScala(decoded), entryName)
        } else {
          assertNull(decoded, s"$entryName read into another shape")
        }
        // The column range of the entry, decoded from the bytes where it reads as stored, read as a record where not
        val rangeReader = new RangeReader(null)
        assertEquals(Seq(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(statsThePayloadGives(writerSchema, bytes)))),
          readRanges(rangeReader, lookupOf(writerSchema, Seq(Some(bytes)), oldestInBaseFile = false)), s"range of $entryName")
        assertEquals(if (readAsStored) 0 else 1, rangeReader.recordsRead, s"records read for the range of $entryName")
        readAsStored
      }
    }.map(_._1)
    assertEquals(name.startsWith("older"), olderWriter)
    assertEquals(if (olderWriter) 15 else 36, decodedDirectly.size, decodedDirectly.toString)
  }

  /**
   * Tests that the entries whose rows decide alone the merge of the versions of a key are those the
   * payload merge returns as they are, whether the older version is deleted or a tight bound or not.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource(Array("writerSchemas"))
  def testDecidesAloneWhereThePayloadMergeReturnsTheNewerEntry(name: String, writerSchema: Schema): Unit = {
    val decoder = new ColumnStatsEntryDecoder(HoodieSchema.fromAvroSchema(writerSchema))
    val olderWriter = name.startsWith("older")
    val decisions = for ((deleted, tightBound) <- Seq((false, false), (true, false), (false, true), (true, true));
                         (entryName, entry, readAsStored) <- entries if readAsStored && !(olderWriter && entry.getValueType != null)) yield {
      val bytes = store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry).setIsDeleted(deleted).setIsTightBound(tightBound).build())
      val newer = payloadOf(writerSchema, bytes)
      val newerStats = newer.getColumnStatMetadata.get
      val returnsNewer = Seq((false, false), (true, false), (false, true), (true, true)).forall { case (olderDeleted, olderTightBound) =>
        val older = new HoodieMetadataRecord("key", MetadataPartitionType.COLUMN_STATS.getRecordType, null, null,
          HoodieMetadataColumnStats.newBuilder(newerStats).setIsDeleted(olderDeleted).setIsTightBound(olderTightBound).build(), null, null)
        val merged = newer.combineAndGetUpdateValue(older, null)
        merged.isPresent && (merged.get.asInstanceOf[HoodieMetadataRecord].getColumnStatsMetadata eq newerStats)
      }
      assertEquals(returnsNewer, ColumnStatsRowReader.decidesAlone(decoder.decode(bytes, 0, bytes.length)),
        s"$entryName, deleted: $deleted, tight bound: $tightBound")
      // The reader of column ranges reads the newest of two versions alone where it decides, and merges the two as records where not
      val rangeReader = new RangeReader(null)
      val olderBytes = store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry).setValueCount(1L).build())
      val ranges = readRanges(rangeReader, lookupOf(writerSchema, Seq(Some(bytes), Some(olderBytes)), oldestInBaseFile = true))
      assertEquals(if (returnsNewer) 0 else 2, rangeReader.recordsRead, s"records read for the range of $entryName, deleted: $deleted, tight bound: $tightBound")
      if (returnsNewer) {
        assertEquals(Seq(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(newerStats))), ranges, s"range of $entryName")
      }
      returnsNewer
    }
    // An older writer stores no tight bound, and an entry that is deleted is dropped by the merge
    assertEquals(if (olderWriter) 0 else decisions.size / 4, decisions.count(identity))
  }

  /**
   * Tests that a key of two versions is read as the record reader reads it, by the payload merge of the
   * versions: an older stored entry merges with the newest one, and a delete leaves the newest one as it is.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource(Array("writerSchemas"))
  def testReadsAKeyOfTwoVersionsAsThePayloadMergesThem(name: String, writerSchema: Schema): Unit = {
    val olderWriter = name.startsWith("older")
    val olderEntries = Seq("stored in the base file" -> true, "stored in a log file" -> false)
    val read = for ((entryName, entry, readAsStored) <- entries if !(olderWriter && entry.getValueType != null) && !entry.getIsDeleted && !entry.getIsTightBound;
                    newestDeleted <- Seq(false, true);
                    (older, olderInBase) <- olderEntries :+ ("a delete" -> false)) yield {
      val newest = store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry).setIsDeleted(newestDeleted).build())
      // The older version counts other values, so a merge of the two gives another row than either
      val olderBytes = if (older == "a delete") None else Some(store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry).setValueCount(1L).build()))
      val merged = olderBytes match {
        case Some(bytes) => payloadOf(writerSchema, newest).combineAndGetUpdateValue(payloadOf(writerSchema, bytes).getInsertValue(null, null).get, null)
        case None => payloadOf(writerSchema, newest).getInsertValue(null, null)
      }
      val expected = if (merged.isPresent) Some(toScala(toRow(merged.get.asInstanceOf[HoodieMetadataRecord].getColumnStatsMetadata).get)) else None
      val reader = new ColumnStatsRowReader
      val rows = new java.util.ArrayList[InternalRow]()
      reader.read(lookupOf(writerSchema, Seq(Some(newest), olderBytes), olderInBase), rows)
      val description = s"$entryName, newest deleted: $newestDeleted, older version $older"
      assertEquals(expected, rows.asScala.headOption.map(toScala), description)
      assertEquals(expected.size, rows.size, description)
      // Neither version decides the key alone, so each stored one is read as a record, and the newest one also before,
      // where its bytes do not decode as stored
      assertEquals(1 + olderBytes.size + (if (readAsStored) 0 else 1), reader.recordsRead, description)
      // So does the reader of column ranges, into the range of the merged statistics
      val rangeReader = new RangeReader(null)
      assertEquals(if (merged.isPresent) Seq(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(merged.get.asInstanceOf[HoodieMetadataRecord].getColumnStatsMetadata))) else Seq(),
        readRanges(rangeReader, lookupOf(writerSchema, Seq(Some(newest), olderBytes), olderInBase)), s"range of $description")
      assertEquals(1 + olderBytes.size + (if (readAsStored) 0 else 1), rangeReader.recordsRead, s"records read for the range of $description")
      expected.isDefined
    }
    // A deleted newest entry is dropped where it is merged with an older entry, and kept after a delete
    assertEquals(read.size / 2 + read.size / 6, read.count(identity))
  }

  /**
   * Tests that the reader of the column ranges of some files reads a key of one of them, skips the key of
   * another file by the hash of its file name without reading a version of it, and leaves out an entry
   * whose file name is not one of them although its key ends with the hash of one of them.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource(Array("writerSchemas"))
  def testReadsTheRangesOfTheFilesOnly(name: String, writerSchema: Schema): Unit = {
    val entry = stats(new IntWrapper(1), new IntWrapper(2), null)
    val bytes = store(writerSchema, entry)
    val expected = Seq(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(statsThePayloadGives(writerSchema, bytes))))
    val otherFile = "2024/01/01/other_1-0-1_20240101000000000.parquet"
    def keyOf(fileName: String): Array[Byte] =
      new ColumnStatsIndexRawKey("2024/01/01", fileName, entry.getColumnName).encode().getBytes(StandardCharsets.UTF_8)
    for ((files, keyFile, read) <- Seq(
      (Set(entry.getFileName), entry.getFileName, true),
      (Set(entry.getFileName, otherFile), entry.getFileName, true),
      (Set(otherFile), entry.getFileName, false),
      (Set[String](), entry.getFileName, false),
      // The key of the other file holding the entry of the file: the key is read, the entry left out
      (Set(otherFile), otherFile, false))) {
      val description = s"the entry of a key of $keyFile, read for $files"
      val lookup = lookupOf(writerSchema, Seq(Some(bytes)), oldestInBaseFile = false, keyOf(keyFile))
      val reader = new RangeReader(files.asJava)
      assertEquals(if (read) expected else Seq(), readRanges(reader, lookup), description)
      val skipped = !files.contains(keyFile)
      assertEquals(if (skipped) 1 else 0, reader.keysSkipped, description)
      verify(lookup, if (skipped) never() else times(1)).readVersion(anyInt())
    }
    // Without file names, every key is read
    assertEquals(expected, readRanges(new RangeReader(null), lookupOf(writerSchema, Seq(Some(bytes)), oldestInBaseFile = false, keyOf(otherFile))))
  }

  /** A reader of column ranges that tells the keys it skipped and the versions it read as records. */
  private class RangeReader(fileNames: java.util.Set[String]) extends ColumnRangeMetadataReader(fileNames) {
    def keysSkipped: Long = getKeysSkipped
    def recordsRead: Long = getRecordsRead
  }

  private def readRanges(reader: ColumnRangeMetadataReader, lookup: MetadataKeyedLookup): Seq[String] = {
    val ranges = new java.util.ArrayList[HoodieColumnRangeMetadata[Comparable[_]]]()
    reader.read(lookup, ranges)
    ranges.asScala.map(rangeOf).toSeq
  }

  /** The fields of a range, with the class of its minimum and maximum, and the content of bytes. */
  private def rangeOf(range: HoodieColumnRangeMetadata[_]): String = {
    def value(bound: Any): String = bound match {
      case null => "null"
      case buffer: ByteBuffer =>
        val bytes = new Array[Byte](buffer.remaining())
        buffer.duplicate().get(bytes)
        bytes.mkString("bytes(", ",", ")")
      case other => s"$other:${other.getClass.getName}"
    }
    Seq(range.getFilePath, range.getColumnName, value(range.getMinValue), value(range.getMaxValue), range.getNullCount, range.getValueCount,
      range.getTotalSize, range.getTotalUncompressedSize, range.getValueMetadata.getValueType, range.getValueMetadata.getValueTypeInfo).mkString("|")
  }

  /**
   * A lookup at a key whose versions, from the newest, hold the given entries, None for a delete, the
   * oldest in the base file with `oldestInBaseFile`.
   */
  private def lookupOf(writerSchema: Schema, versions: Seq[Option[Array[Byte]]], oldestInBaseFile: Boolean,
                       key: Array[Byte] = "key".getBytes(StandardCharsets.UTF_8)): MetadataKeyedLookup = {
    val lookup = mock(classOf[MetadataKeyedLookup])
    val valueSchema = HoodieSchema.fromAvroSchema(writerSchema)
    var current = 0
    when(lookup.getVersionCount).thenReturn(versions.size)
    when(lookup.isDelete(anyInt())).thenAnswer((invocation: InvocationOnMock) => versions(invocation.getArgument[Int](0)).isEmpty)
    when(lookup.isInBaseFile(anyInt())).thenAnswer((invocation: InvocationOnMock) => oldestInBaseFile && invocation.getArgument[Int](0) == versions.size - 1)
    when(lookup.readVersion(anyInt())).thenAnswer { (invocation: InvocationOnMock) =>
      current = invocation.getArgument[Int](0)
      versions(current).isDefined
    }
    when(lookup.getValueSchema).thenReturn(valueSchema)
    when(lookup.getValueBytes).thenAnswer((_: InvocationOnMock) => versions(current).get)
    when(lookup.getValueOffset).thenReturn(0)
    when(lookup.getValueLength).thenAnswer((_: InvocationOnMock) => versions(current).get.length)
    when(lookup.getKeyBytes).thenReturn(key)
    when(lookup.getKeyOffset).thenReturn(0)
    when(lookup.getKeyLength).thenReturn(key.length)
    lookup
  }

  /** The entries of each kind, with whether the payload reads them as they are stored. */
  private def entries: Seq[(String, HoodieMetadataColumnStats, Boolean)] = {
    val decimal = new JBigDecimal("-12345678901234.123456789012345")
    val decimalBytes = ByteBuffer.wrap(decimal.unscaledValue().toByteArray)
    val v2Decimal = new JBigDecimal("1234567.89")
    def wrappers(name: String, min: AnyRef, max: AnyRef): (String, HoodieMetadataColumnStats, Boolean) =
      (name, stats(min, max, null), true)
    def typed(name: String, valueType: ValueType, min: AnyRef, max: AnyRef, readAsStored: Boolean = true, info: String = null) =
      (name, stats(min, max, new HoodieValueTypeInfo(valueType.ordinal(), info)), readAsStored)
    Seq(
      // Entries written without a value type, with the wrapper of each type of value
      wrappers("boolean", new BooleanWrapper(false), new BooleanWrapper(true)),
      wrappers("int", new IntWrapper(Int.MinValue), new IntWrapper(7)),
      wrappers("long", new LongWrapper(Long.MinValue), new LongWrapper(Long.MaxValue)),
      wrappers("float", new FloatWrapper(-0.5f), new FloatWrapper(Float.NaN)),
      wrappers("double", new DoubleWrapper(Double.NegativeInfinity), new DoubleWrapper(1.5)),
      wrappers("bytes", new BytesWrapper(ByteBuffer.wrap(Array[Byte](0, -1, 7))), new BytesWrapper(ByteBuffer.wrap(Array[Byte](1)))),
      wrappers("string", new StringWrapper(""), new StringWrapper("été 😀")),
      wrappers("date", new DateWrapper(-719162), new DateWrapper(19000)),
      wrappers("decimal", new DecimalWrapper(decimalBytes), new DecimalWrapper(ByteBuffer.wrap(JBigDecimal.ONE.setScale(15).unscaledValue().toByteArray))),
      wrappers("timestamp", new TimestampMicrosWrapper(-62135596800000000L), new TimestampMicrosWrapper(1709210096789123L)),
      wrappers("local date", new LocalDateWrapper(0), new LocalDateWrapper(2932896)),
      // The payload turns the minimum and the maximum of a time into longs
      ("time", stats(new TimeMicrosWrapper(java.time.LocalTime.ofNanoOfDay(1000L)), new TimeMicrosWrapper(java.time.LocalTime.of(23, 59, 59, 999999000)), null), false),
      // No minimum and maximum: a column of nulls, or a tombstone
      ("nulls", stats(null, null, null), true),
      ("tombstone", stats(null, null, null, deleted = true), true),
      ("tight bound", stats(new IntWrapper(1), new IntWrapper(2), null, tightBound = true), true),
      ("unknown null count", stats(new IntWrapper(1), new IntWrapper(2), null, nullCount = null), true),
      // Entries with a value type, each with the wrapper of its primitive
      typed("typed boolean", ValueType.BOOLEAN, new BooleanWrapper(false), new BooleanWrapper(true)),
      typed("typed int", ValueType.INT, new IntWrapper(-3), new IntWrapper(3)),
      typed("typed long", ValueType.LONG, new LongWrapper(-3L), new LongWrapper(3L)),
      typed("typed float", ValueType.FLOAT, new FloatWrapper(-3f), new FloatWrapper(Float.NaN)),
      typed("typed double", ValueType.DOUBLE, new DoubleWrapper(-3d), new DoubleWrapper(3d)),
      typed("typed string", ValueType.STRING, new StringWrapper("a"), new StringWrapper("￿😀")),
      typed("typed bytes", ValueType.BYTES, new BytesWrapper(ByteBuffer.wrap(Array[Byte]())), new BytesWrapper(ByteBuffer.wrap(Array[Byte](-128)))),
      typed("typed fixed", ValueType.FIXED, new BytesWrapper(ByteBuffer.wrap(Array[Byte](1, 2))), new BytesWrapper(ByteBuffer.wrap(Array[Byte](3, 4)))),
      typed("typed decimal", ValueType.DECIMAL, new BytesWrapper(ByteBuffer.wrap(v2Decimal.negate().unscaledValue().toByteArray)),
        new BytesWrapper(ByteBuffer.wrap(v2Decimal.unscaledValue().toByteArray)), info = "9,2"),
      typed("typed date", ValueType.DATE, new IntWrapper(-1), new IntWrapper(20000)),
      typed("typed time millis", ValueType.TIME_MILLIS, new IntWrapper(0), new IntWrapper(86399999)),
      typed("typed time micros", ValueType.TIME_MICROS, new LongWrapper(0L), new LongWrapper(86399999999L)),
      typed("typed timestamp millis", ValueType.TIMESTAMP_MILLIS, new LongWrapper(-1L), new LongWrapper(1709210096789L)),
      typed("typed timestamp micros", ValueType.TIMESTAMP_MICROS, new LongWrapper(-1L), new LongWrapper(1709210096789123L)),
      typed("typed timestamp nanos", ValueType.TIMESTAMP_NANOS, new LongWrapper(-1L), new LongWrapper(1709210096789123456L)),
      typed("typed local timestamp millis", ValueType.LOCAL_TIMESTAMP_MILLIS, new LongWrapper(0L), new LongWrapper(1709210096789L)),
      typed("typed local timestamp micros", ValueType.LOCAL_TIMESTAMP_MICROS, new LongWrapper(0L), new LongWrapper(1709210096789123L)),
      typed("typed local timestamp nanos", ValueType.LOCAL_TIMESTAMP_NANOS, new LongWrapper(0L), new LongWrapper(1709210096789123456L)),
      typed("typed uuid", ValueType.UUID, new StringWrapper("00000000-0000-0001-0000-000000000002"),
        new StringWrapper("f81d4fae-7dec-11d0-a765-00a0c91e6bf6")),
      typed("typed nulls", ValueType.NULL, null, null),
      typed("typed tombstone", ValueType.INT, null, null),
      // Entries the payload reads into another shape: a value of another wrapper than that of its
      // type, the bytes of a decimal not in their shortest form, a UUID not in its canonical form, a
      // decimal type stated in another form, an additional info for a type without one, and a value
      // type of no stored entry
      typed("typed int stored as a long", ValueType.INT, new LongWrapper(1L), new LongWrapper(2L), readAsStored = false),
      typed("typed decimal of padded bytes", ValueType.DECIMAL, new BytesWrapper(ByteBuffer.wrap(Array[Byte](0, 5))),
        new BytesWrapper(ByteBuffer.wrap(Array[Byte](6))), readAsStored = false, info = "9,2"),
      typed("typed uuid in upper case", ValueType.UUID, new StringWrapper("F81D4FAE-7DEC-11D0-A765-00A0C91E6BF6"),
        new StringWrapper("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"), readAsStored = false),
      typed("typed decimal of another info", ValueType.DECIMAL, new BytesWrapper(ByteBuffer.wrap(Array[Byte](5))),
        new BytesWrapper(ByteBuffer.wrap(Array[Byte](6))), readAsStored = false, info = "09,2"),
      typed("typed int with an info", ValueType.INT, new IntWrapper(1), new IntWrapper(2), readAsStored = false, info = "1,1"))
  }

  private def stats(min: AnyRef, max: AnyRef, valueType: HoodieValueTypeInfo, deleted: Boolean = false, tightBound: Boolean = false,
                    nullCount: java.lang.Long = 3L): HoodieMetadataColumnStats =
    new HoodieMetadataColumnStats("2024/01/01/file-é_1-0-1_20240101000000000.parquet", "cé", min, max, 10L, nullCount,
      1234L, 5678L, deleted, tightBound, valueType)

  /** The bytes an HFile stores for the entry: the metadata record with an empty key, written with the given schema. */
  private def store(writerSchema: Schema, stats: HoodieMetadataColumnStats): Array[Byte] = {
    val record = new HoodieMetadataRecord("", MetadataPartitionType.COLUMN_STATS.getRecordType, null, null, stats, null, null)
    val current = HoodieAvroUtils.avroToBytes(record)
    if (writerSchema == metadataSchema) {
      current
    } else {
      val rewritten = new GenericDatumReader[GenericRecord](metadataSchema, writerSchema)
        .read(null, DecoderFactory.get().binaryDecoder(current, null))
      val out = new ByteArrayOutputStream()
      val encoder = EncoderFactory.get().binaryEncoder(out, null)
      new GenericDatumWriter[GenericRecord](writerSchema).write(rewritten, encoder)
      encoder.flush()
      out.toByteArray
    }
  }

  /** The row the loaders of the index take for the entry: from the payload of the record a record reader reads from it. */
  private def rowThePayloadGives(writerSchema: Schema, bytes: Array[Byte]): Row =
    toScala(toRow(statsThePayloadGives(writerSchema, bytes)).get).asInstanceOf[Row]

  /** The statistics the payload of the record a record reader reads from the entry holds. */
  private def statsThePayloadGives(writerSchema: Schema, bytes: Array[Byte]): HoodieMetadataColumnStats =
    payloadOf(writerSchema, bytes).getInsertValue(null, null).get.asInstanceOf[HoodieMetadataRecord].getColumnStatsMetadata

  /** The payload of the record a record reader reads from the entry. */
  private def payloadOf(writerSchema: Schema, bytes: Array[Byte]): HoodieMetadataPayload = {
    val read = new GenericDatumReader[GenericRecord](writerSchema, metadataSchema).read(null, DecoderFactory.get().binaryDecoder(bytes, null))
    read.put(HoodieMetadataPayload.KEY_FIELD_NAME, new String("key".getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8))
    new HoodieMetadataPayload(HOption.of(read))
  }

  /** The metadata schema before the tight bound and the value type of column stats were added to it. */
  private def olderSchema: Schema = {
    val columnStats = HoodieMetadataColumnStats.SCHEMA$.getFields.asScala.map(_.name)
      .filter(field => field != HoodieMetadataPayload.COLUMN_STATS_FIELD_IS_TIGHT_BOUND && field != HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_TYPE)
      .map(field => s"${HoodieMetadataPayload.SCHEMA_FIELD_ID_COLUMN_STATS}.$field")
    val others = metadataSchema.getFields.asScala.map(_.name).filter(_ != HoodieMetadataPayload.SCHEMA_FIELD_ID_COLUMN_STATS)
    HoodieAvroUtils.projectSchema(metadataSchema, (others ++ columnStats).asJava)
  }
}
