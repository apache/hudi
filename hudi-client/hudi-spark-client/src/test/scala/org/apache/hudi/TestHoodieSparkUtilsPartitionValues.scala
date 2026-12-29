/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi

import org.apache.hudi.common.config.TimestampKeyGeneratorConfig
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.keygen.{ComplexKeyGenerator, CustomAvroKeyGenerator, CustomKeyGenerator, SimpleKeyGenerator, TimestampBasedAvroKeyGenerator}
import org.apache.hudi.keygen.constant.KeyGeneratorType
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.sync.common.model.PartitionValueExtractor

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.execution.datasources.SparkParsePartitionUtil
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertNull, assertThrows}
import org.junit.jupiter.api.Test

import java.time.{LocalDateTime, ZoneId, ZoneOffset}
import java.util.{Collections, TimeZone}

/**
 * Tests that partition values recovered from a partition path are handed back in Catalyst's
 * internal representation, so that they can be held in the [[InternalRow]] of partition values
 * that partition pruning and the file index evaluate against.
 */
class TestHoodieSparkUtilsPartitionValues {

  private val UTC = "UTC"
  private val basePath = new StoragePath("/tmp/table")
  private val year2023Micros = LocalDateTime.of(2023, 1, 1, 0, 0, 0)
    .toInstant(ZoneOffset.UTC).getEpochSecond * 1000000L

  @Test
  def testCastStringToTypeReturnsCatalystInternalValues(): Unit = {
    // Date is represented as the number of days since the epoch, not as a string
    assertEquals(DateTimeUtils.fromJavaDate(java.sql.Date.valueOf("2023-03-01")),
      HoodieSparkUtils.castStringToType("2023-03-01", DateType, UTC))
    // Timestamp is represented as micros since the epoch, resolved against the given time zone
    val expectedMicros = LocalDateTime.of(2023, 3, 1, 1, 2, 3).toInstant(ZoneOffset.UTC)
      .getEpochSecond * 1000000L
    assertEquals(expectedMicros,
      HoodieSparkUtils.castStringToType("2023-03-01 01:02:03", TimestampType, UTC))
    // ... and the time zone is honored: Asia/Kolkata is a fixed +05:30 off UTC
    assertEquals(expectedMicros - 19800L * 1000000L,
      HoodieSparkUtils.castStringToType("2023-03-01 01:02:03", TimestampType, "Asia/Kolkata"))
    // Decimal is represented as [[Decimal]], not as [[java.math.BigDecimal]]
    assertEquals(Decimal(new java.math.BigDecimal("1.50")),
      HoodieSparkUtils.castStringToType("1.50", DecimalType(10, 2), UTC))

    // Types that were already handled keep working
    assertEquals(5, HoodieSparkUtils.castStringToType("5", IntegerType, UTC))
    assertEquals(5L, HoodieSparkUtils.castStringToType("5", LongType, UTC))
    assertEquals(true, HoodieSparkUtils.castStringToType("true", BooleanType, UTC))
    assertEquals(UTF8String.fromString("abc"),
      HoodieSparkUtils.castStringToType("abc", StringType, UTC))
  }

  @Test
  def testCastStringToTypeMapsDefaultPartitionToNull(): Unit = {
    Seq(StringType, IntegerType, DateType, TimestampType).foreach { dataType =>
      assertNull(HoodieSparkUtils.castStringToType("__HIVE_DEFAULT_PARTITION__", dataType, UTC),
        s"the default partition stands for a null value of $dataType")
    }
  }

  @Test
  def testCastStringToTypeUnescapesValues(): Unit = {
    assertEquals(UTF8String.fromString("a=b"),
      HoodieSparkUtils.castStringToType("a%3Db", StringType, UTC))
  }

  @Test
  def testParsePartitionValuesForSlashSeparatedDatePartitioning(): Unit = {
    // A single date partition column laid out as yyyy/MM/dd does not line up with the partition
    // columns, so it falls back onto [[castStringToType]]
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("grass_date", DateType)))
    val values = HoodieSparkUtils.doParsePartitionColumnValues(
      Array("grass_date"), "2023/03/01", basePath, schema, UTC,
      shouldValidatePartitionCols = false, slashSeparatedDatePartitioning = true)

    assertEquals(1, values.length)
    assertEquals(DateTimeUtils.fromJavaDate(java.sql.Date.valueOf("2023-03-01")), values.head)
    // The partition row has to be readable through the accessor matching the column's data type
    assertEquals(DateTimeUtils.fromJavaDate(java.sql.Date.valueOf("2023-03-01")),
      InternalRow.fromSeq(values.toSeq).getInt(0))
  }

  @Test
  def testParsePartitionValuesForHiveStyleValueHoldingSlash(): Unit = {
    // "san/francisco" spills over into an extra path fragment, so the fragments do not line up
    // with the partition columns and parsing falls back onto [[castStringToType]]
    val schema = StructType(Seq(
      StructField("id", IntegerType), StructField("dt", DateType), StructField("city", StringType)))
    val values = HoodieSparkUtils.doParsePartitionColumnValues(
      Array("dt", "city"), "dt=2023-03-01/city=san/francisco", basePath, schema,
      UTC, shouldValidatePartitionCols = false, slashSeparatedDatePartitioning = false)

    assertEquals(2, values.length)
    assertEquals(DateTimeUtils.fromJavaDate(java.sql.Date.valueOf("2023-03-01")), values.head)
    assertEquals(UTF8String.fromString("san/francisco"), values(1))
    assertEquals(DateTimeUtils.fromJavaDate(java.sql.Date.valueOf("2023-03-01")),
      InternalRow.fromSeq(values.toSeq).getInt(0))
  }

  @Test
  def testDefaultParserWithoutTableConfigKeepsSparkTimestampCast(): Unit = {
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("ts", TimestampType)))
    val hadoopBasePath = new Path(basePath.toUri)
    val yearPartitionPath = new Path(hadoopBasePath, "ts=2023")
    Seq(false, true).foreach { ansiEnabled =>
      withAnsiEnabled(ansiEnabled) {
        assertEquals(year2023Micros, HoodieSparkUtils.doParsePartitionColumnValues(
          Array("ts"), "2023", basePath, schema, UTC,
          shouldValidatePartitionCols = true, slashSeparatedDatePartitioning = false).head)
        assertEquals(year2023Micros, HoodieSparkUtils.castStringToType("2023", TimestampType, UTC))
        assertEquals(year2023Micros,
          SparkParsePartitionUtil.castPartValueToDesiredType(TimestampType, "2023", ZoneId.of(UTC)))
        val parsedRow = SparkParsePartitionUtil.parsePartition(
          yearPartitionPath,
          typeInference = false,
          Set(hadoopBasePath),
          Map("ts" -> TimestampType),
          TimeZone.getTimeZone(UTC),
          validatePartitionValues = true)
        assertEquals(year2023Micros, parsedRow.getLong(0))

        // Null partition values preserve upstream SparkParsePartitionUtil behavior instead of throwing NPE
        assertNull(SparkParsePartitionUtil.castPartValueToDesiredType(TimestampType, null, ZoneId.of(UTC)))
        assertNull(SparkParsePartitionUtil.castPartValueToDesiredType(
          TimestampType, null, ZoneId.of(UTC), parseEpochMicrosTimestamp = false))
        assertNull(SparkParsePartitionUtil.castPartValueToDesiredType(
          TimestampType, null, ZoneId.of(UTC), parseEpochMicrosTimestamp = true))
      }
    }
  }

  @Test
  def testParseTimestampPartitionValuesWrittenAsEpochMicros(): Unit = {
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("ts", TimestampType)))
    val simpleConfigs = Seq(
      tableConfigWithKeyGenType(KeyGeneratorType.SIMPLE, "ts"),
      tableConfigWithKeyGenType(KeyGeneratorType.SIMPLE_AVRO, "ts"),
      tableConfigWithKeyGenType(KeyGeneratorType.COMPLEX, "ts"),
      tableConfigWithKeyGenType(KeyGeneratorType.COMPLEX_AVRO, "ts"),
      tableConfigWithKeyGenClass(classOf[SimpleKeyGenerator].getName, "ts"),
      tableConfigWithKeyGenClass(classOf[ComplexKeyGenerator].getName, "ts"),
      tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts:simple"),
      tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM_AVRO, "ts:SIMPLE")
    )
    val cases = Seq(
      "0" -> 0L,
      "2023" -> 2023L,
      "123456" -> 123456L,
      "1123456" -> 1123456L,
      "-1" -> -1L,
      "-1000000" -> -1000000L,
      "1700000000123456" -> 1700000000123456L,
      Long.MaxValue.toString -> Long.MaxValue,
      Long.MinValue.toString -> Long.MinValue
    )

    Seq(false, true).foreach { ansiEnabled =>
      withAnsiEnabled(ansiEnabled) {
        Seq(UTC, "Asia/Kolkata").foreach { zoneId =>
          cases.foreach { case (raw, expectedMicros) =>
            val parsed = HoodieSparkUtils.parsePartitionColumnValues(
              Array("ts"), raw, basePath, schema, simpleConfigs.head, zoneId,
              shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false)
            assertEquals(1, parsed.length)
            val row = InternalRow.fromSeq(parsed.toSeq)
            assertFalse(row.isNullAt(0), s"Unexpected null for raw='$raw', ansi=$ansiEnabled, tz=$zoneId")
            assertEquals(expectedMicros, row.getLong(0),
              s"Failed for raw='$raw', ansi=$ansiEnabled, tz=$zoneId")

            assertEquals(expectedMicros,
              HoodieSparkUtils.castStringToType(raw, TimestampType, zoneId, parseEpochMicrosTimestamp = true),
              s"castStringToType failed for raw='$raw', ansi=$ansiEnabled, tz=$zoneId")
          }
        }
      }
    }

    // Verify every eligible key generator configuration decodes epoch micros
    withAnsiEnabled(true) {
      simpleConfigs.foreach { cfg =>
        val parsed = HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "1123456", basePath, schema, cfg, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false)
        assertEquals(1123456L, parsed.head, s"Expected epoch micros for config ${cfg.propsMap()}")
      }
    }
  }

  @Test
  def testParseTimestampPartitionValuesByKeyGeneratorConfig(): Unit = {
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("ts", TimestampType)))

    val formattedYearConfigs = Seq(
      tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts:timestamp"),
      tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts:TIMESTAMP"),
      tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM_AVRO, "ts:timestamp"),
      tableConfigWithKeyGenClass(classOf[CustomKeyGenerator].getName, "ts:timestamp"),
      tableConfigWithKeyGenClass(classOf[CustomAvroKeyGenerator].getName, "ts:timestamp"),
      // Legacy CustomKeyGenerator tables (pre-v8) do not persist :simple / :timestamp types
      tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts"),
      tableConfigWithKeyGenClass(classOf[CustomKeyGenerator].getName, "ts"),
      // TimestampBasedKeyGenerator (DATE_STRING or unset timestamp type) and TimestampBasedAvroKeyGenerator
      tableConfigWithKeyGenType(KeyGeneratorType.TIMESTAMP, "ts",
        Map(TimestampKeyGeneratorConfig.TIMESTAMP_TYPE_FIELD.key ->
          TimestampBasedAvroKeyGenerator.TimestampType.DATE_STRING.name)),
      tableConfigWithKeyGenType(KeyGeneratorType.TIMESTAMP, "ts"),
      tableConfigWithKeyGenType(KeyGeneratorType.TIMESTAMP_AVRO, "ts"),
      // User-provided, Spark SQL, and unspecified key generators
      tableConfigWithKeyGenClass("com.example.CustomYearKeyGenerator", "ts"),
      tableConfigWithKeyGenType(KeyGeneratorType.SPARK_SQL, "ts"),
      new HoodieTableConfig()
    )

    Seq(false, true).foreach { ansiEnabled =>
      withAnsiEnabled(ansiEnabled) {
        formattedYearConfigs.foreach { cfg =>
          val parsed = HoodieSparkUtils.parsePartitionColumnValues(
            Array("ts"), "2023", basePath, schema, cfg, UTC,
            shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false)
          assertEquals(1, parsed.length)
          assertEquals(year2023Micros, parsed.head,
            s"Expected year 2023 for ansi=$ansiEnabled, config=${cfg.propsMap()}")
        }
      }
    }

    // Mixed CustomKeyGenerator with both :simple and :timestamp fields (including whitespace and nested fields)
    val mixedSchema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("ts_raw", TimestampType),
      StructField("ts_year", TimestampType)))
    val mixedConfig = tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts_raw:simple, ts_year:timestamp")
    Seq(false, true).foreach { ansiEnabled =>
      withAnsiEnabled(ansiEnabled) {
        val parsed = HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts_raw", "ts_year"), "2023/2023", basePath, mixedSchema, mixedConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false)
        assertEquals(2, parsed.length)
        assertEquals(2023L, parsed(0), s"Expected :simple field as epoch micros for ansi=$ansiEnabled")
        assertEquals(year2023Micros, parsed(1), s"Expected :timestamp field as year 2023 for ansi=$ansiEnabled")
      }
    }

    val nestedSchema = StructType(Seq(
      StructField("nested", StructType(Seq(
        StructField("ts_raw", TimestampType),
        StructField("ts_year", TimestampType))))))
    val nestedConfig = tableConfigWithKeyGenType(
      KeyGeneratorType.CUSTOM, "nested.ts_raw:simple,nested.ts_year:timestamp")
    val nestedParsed = HoodieSparkUtils.parsePartitionColumnValues(
      Array("nested.ts_raw", "nested.ts_year"), "123456/2023", basePath, nestedSchema, nestedConfig, UTC,
      shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false)
    assertEquals(123456L, nestedParsed(0))
    assertEquals(year2023Micros, nestedParsed(1))

    // Hive-style slash-containing fallback honors per-column keygen type
    val slashSchema = StructType(Seq(
      StructField("ts", TimestampType), StructField("city", StringType)))
    val customTsSlashConfig = tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts:timestamp,city:simple")
    val customTsSlashParsed = HoodieSparkUtils.parsePartitionColumnValues(
      Array("ts", "city"), "ts=2023/city=san/francisco", basePath, slashSchema, customTsSlashConfig, UTC,
      shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false)
    assertEquals(year2023Micros, customTsSlashParsed(0))
    assertEquals(UTF8String.fromString("san/francisco"), customTsSlashParsed(1))

    val customSimpleSlashConfig = tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts:simple,city:simple")
    val customSimpleSlashParsed = HoodieSparkUtils.parsePartitionColumnValues(
      Array("ts", "city"), "ts=123456/city=san/francisco", basePath, slashSchema, customSimpleSlashConfig, UTC,
      shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false)
    assertEquals(123456L, customSimpleSlashParsed(0))
    assertEquals(UTF8String.fromString("san/francisco"), customSimpleSlashParsed(1))

    // PartitionValueExtractor read path honors table config too
    val extractorProp = Map(
      HoodieTableConfig.PARTITION_EXTRACTOR_CLASS.key -> classOf[IdentityTestPartitionValueExtractor].getName)
    val simpleExtractorCfg = tableConfigWithKeyGenType(KeyGeneratorType.SIMPLE, "ts", extractorProp)
    assertEquals(123456L, HoodieSparkUtils.parsePartitionColumnValues(
      Array("ts"), "123456", basePath, schema, simpleExtractorCfg, UTC,
      shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = true).head)

    val customTsExtractorCfg = tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts:timestamp", extractorProp)
    assertEquals(year2023Micros, HoodieSparkUtils.parsePartitionColumnValues(
      Array("ts"), "2023", basePath, schema, customTsExtractorCfg, UTC,
      shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = true).head)

    // Table-config overload of doParsePartitionColumnValues (used by SparkPartitionUtils) honors table config too
    assertEquals(123456L, HoodieSparkUtils.doParsePartitionColumnValues(
      Array("ts"), "123456", basePath, schema, tableConfigWithKeyGenType(KeyGeneratorType.SIMPLE, "ts"), UTC,
      shouldValidatePartitionCols = true, slashSeparatedDatePartitioning = false).head)
    assertEquals(year2023Micros, HoodieSparkUtils.doParsePartitionColumnValues(
      Array("ts"), "2023", basePath, schema, tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, "ts:timestamp"), UTC,
      shouldValidatePartitionCols = true, slashSeparatedDatePartitioning = false).head)

    // Edge cases for getEpochMicrosTimestampPartitionColumns
    assertEquals(Set.empty[String], HoodieSparkUtils.getEpochMicrosTimestampPartitionColumns(null, Array("ts")))
    assertEquals(Set.empty[String], HoodieSparkUtils.getEpochMicrosTimestampPartitionColumns(
      tableConfigWithKeyGenType(KeyGeneratorType.SIMPLE, "ts"), Array.empty))
    assertEquals(Set.empty[String], HoodieSparkUtils.getEpochMicrosTimestampPartitionColumns(
      tableConfigWithKeyGenClass("", "ts"), Array("ts")))
    assertEquals(Set.empty[String], HoodieSparkUtils.getEpochMicrosTimestampPartitionColumns(
      tableConfigWithKeyGenType(KeyGeneratorType.CUSTOM, ":simple,ts:invalid"), Array("ts")))
  }

  @Test
  def testParseFormattedAndInvalidTimestampPartitionValues(): Unit = {
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("ts", TimestampType)))
    val simpleConfig = tableConfigWithKeyGenType(KeyGeneratorType.SIMPLE, "ts")
    val expectedMicros = LocalDateTime.of(2023, 3, 1, 1, 2, 3, 123456000)
      .toInstant(ZoneOffset.UTC)
      .getEpochSecond * 1000000L + 123456L
    val expectedWholeSec = LocalDateTime.of(2023, 3, 1, 1, 2, 3)
      .toInstant(ZoneOffset.UTC)
      .getEpochSecond * 1000000L
    val expectedMidnight = LocalDateTime.of(2023, 3, 1, 0, 0, 0)
      .toInstant(ZoneOffset.UTC)
      .getEpochSecond * 1000000L

    Seq(false, true).foreach { ansiEnabled =>
      withAnsiEnabled(ansiEnabled) {
        assertEquals(expectedMicros, HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "2023-03-01 01%3A02%3A03.123456", basePath, schema, simpleConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
        assertEquals(expectedWholeSec, HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "2023-03-01 01%3A02%3A03.0", basePath, schema, simpleConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
        assertEquals(expectedWholeSec,
          HoodieSparkUtils.castStringToType("2023-03-01 01:02:03.0", TimestampType, UTC, parseEpochMicrosTimestamp = true))
        assertEquals(expectedWholeSec - 19800L * 1000000L, HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "2023-03-01 01%3A02%3A03", basePath, schema, simpleConfig, "Asia/Kolkata",
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
        assertEquals(expectedMidnight, HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "2023-03-01", basePath, schema, simpleConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
        // Leading-zero and plus-signed ISO years are not canonical Long strings, so Spark parses them as years
        val expectedYear1 = LocalDateTime.of(1, 1, 1, 0, 0, 0).toInstant(ZoneOffset.UTC).getEpochSecond * 1000000L
        assertEquals(expectedYear1, HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "0001", basePath, schema, simpleConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
        assertEquals(year2023Micros, HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "+2023", basePath, schema, simpleConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
        assertNull(HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), "__HIVE_DEFAULT_PARTITION__", basePath, schema, simpleConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
      }
    }

    // Non-canonical numeric strings and malformed values still go through Spark's timestamp cast
    withAnsiEnabled(true) {
      Seq("not-a-timestamp", "99999999999999999999999", "-0", "-").foreach { invalid =>
        assertThrows(classOf[RuntimeException], () =>
          HoodieSparkUtils.parsePartitionColumnValues(
            Array("ts"), invalid, basePath, schema, simpleConfig, UTC,
            shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false))
      }
      assertEquals(UTF8String.fromString(""),
        HoodieSparkUtils.castStringToType("", TimestampType, UTC, parseEpochMicrosTimestamp = true))
    }
    withAnsiEnabled(false) {
      Seq("not-a-timestamp", "99999999999999999999999", "-").foreach { invalid =>
        assertNull(HoodieSparkUtils.parsePartitionColumnValues(
          Array("ts"), invalid, basePath, schema, simpleConfig, UTC,
          shouldValidatePartitionColumns = true, usePartitionValueExtractorOnRead = false).head)
      }
      assertNull(HoodieSparkUtils.castStringToType("", TimestampType, UTC, parseEpochMicrosTimestamp = true))
    }
  }

  private def tableConfigWithKeyGenType(keyGenType: KeyGeneratorType,
                                        partitionFields: String,
                                        extra: Map[String, String] = Map.empty): HoodieTableConfig = {
    val cfg = new HoodieTableConfig()
    cfg.setValue(HoodieTableConfig.KEY_GENERATOR_TYPE, keyGenType.name())
    cfg.setValue(HoodieTableConfig.PARTITION_FIELDS, partitionFields)
    extra.foreach { case (k, v) => cfg.setValue(k, v) }
    cfg
  }

  private def tableConfigWithKeyGenClass(keyGenClass: String,
                                         partitionFields: String): HoodieTableConfig = {
    val cfg = new HoodieTableConfig()
    cfg.setValue(HoodieTableConfig.KEY_GENERATOR_CLASS_NAME, keyGenClass)
    cfg.setValue(HoodieTableConfig.PARTITION_FIELDS, partitionFields)
    cfg
  }

  private def withAnsiEnabled[T](enabled: Boolean)(f: => T): T = {
    val conf = SQLConf.get
    val previous = conf.getConfString(SQLConf.ANSI_ENABLED.key, null)
    conf.setConfString(SQLConf.ANSI_ENABLED.key, enabled.toString)
    try {
      f
    } finally {
      if (previous == null) {
        conf.unsetConf(SQLConf.ANSI_ENABLED.key)
      } else {
        conf.setConfString(SQLConf.ANSI_ENABLED.key, previous)
      }
    }
  }
}

class IdentityTestPartitionValueExtractor extends PartitionValueExtractor {
  override def extractPartitionValuesInPath(partitionPath: String): java.util.List[String] =
    Collections.singletonList(partitionPath)
}
