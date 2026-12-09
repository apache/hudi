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

import org.apache.hudi.ColumnStatsIndexSupport.{getStatsValidFromInstants, isTypeWithUnreliableStats}
import org.apache.hudi.common.model.HoodieRecord
import org.apache.hudi.common.schema.internal.{InternalSchema, Types}

import org.apache.spark.sql.types.{BinaryType, BooleanType, CharType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, StringType, TimestampType, VarcharType}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.api.Test

import java.util.TreeMap

import scala.collection.JavaConverters._

class TestColumnStatsIndexSupport {

  private def history(versions: (Long, Seq[(Int, String)])*): TreeMap[java.lang.Long, InternalSchema] = {
    val schemas = new TreeMap[java.lang.Long, InternalSchema]()
    versions.foreach { case (versionId, fields) =>
      val record = Types.RecordType.get(fields.map { case (id, name) => Types.Field.get(id, true, name, Types.StringType.get()) }.asJava)
      schemas.put(versionId, new InternalSchema(versionId, record))
    }
    schemas
  }

  @Test
  def testColumnNameReusedAfterDrop(): Unit = {
    val schemas = history(
      100L -> Seq(0 -> "id", 1 -> "value", 2 -> "other"),
      200L -> Seq(0 -> "id", 2 -> "other"),
      300L -> Seq(0 -> "id", 2 -> "other", 3 -> "value"))

    assertEquals(Map("value" -> "300"), getStatsValidFromInstants(schemas, None))
    // A query as of an instant reads with the version in effect then
    assertEquals(Map.empty, getStatsValidFromInstants(schemas, Some("250")))
    assertEquals(Map("value" -> "300"), getStatsValidFromInstants(schemas, Some("300")))
  }

  @Test
  def testColumnNameReusedAfterRename(): Unit = {
    val schemas = history(
      100L -> Seq(0 -> "id", 1 -> "value"),
      200L -> Seq(0 -> "id", 1 -> "old_value"),
      300L -> Seq(0 -> "id", 1 -> "old_value", 2 -> "value"))

    // "old_value" was only absent before, so no earlier file holds statistics under it
    assertEquals(Map("value" -> "300"), getStatsValidFromInstants(schemas, None))
  }

  @Test
  def testColumnAddedOrRenamedBackNeedsNoCutoff(): Unit = {
    val schemas = history(
      100L -> Seq(0 -> "id", 1 -> "value"),
      200L -> Seq(0 -> "id", 1 -> "tmp", 2 -> "added"),
      300L -> Seq(0 -> "id", 1 -> "value", 2 -> "added"))

    // "value" is the same column throughout, and "added" was absent before
    assertEquals(Map.empty, getStatsValidFromInstants(schemas, None))
  }

  @Test
  def testQueryInstantInSecondsAmongVersionsInMillis(): Unit = {
    val schemas = history(
      20261203100000000L -> Seq(0 -> "id", 1 -> "value"),
      20261203110000000L -> Seq(0 -> "id"),
      20261203120000000L -> Seq(0 -> "id", 2 -> "value"))

    // A query instant in seconds orders among version ids in milliseconds the way the timeline orders them
    assertEquals(Map("value" -> "20261203120000000"), getStatsValidFromInstants(schemas, Some("20261203130000")))
    assertEquals(Map.empty, getStatsValidFromInstants(schemas, Some("20261203113000")))
    assertEquals(Map.empty, getStatsValidFromInstants(schemas, Some("20261203090000")))
  }

  @Test
  def testColumnNameReusedRepeatedly(): Unit = {
    val schemas = history(
      100L -> Seq(0 -> "id", 1 -> "value"),
      200L -> Seq(0 -> "id"),
      300L -> Seq(0 -> "id", 2 -> "value"),
      400L -> Seq(0 -> "id", 2 -> "value", 3 -> "extra"),
      500L -> Seq(0 -> "id", 3 -> "extra"),
      600L -> Seq(0 -> "id", 3 -> "extra", 4 -> "value"))

    assertEquals(Map("value" -> "600"), getStatsValidFromInstants(schemas, None))
    assertEquals(Map("value" -> "300"), getStatsValidFromInstants(schemas, Some("450")))
  }

  @Test
  def testNoSchemaChange(): Unit = {
    assertEquals(Map.empty, getStatsValidFromInstants(history(), None))
    assertEquals(Map.empty, getStatsValidFromInstants(history(100L -> Seq(0 -> "id", 1 -> "value")), None))
    // A query as of an instant before the first version has no version to read with
    assertEquals(Map.empty, getStatsValidFromInstants(history(100L -> Seq(0 -> "id", 1 -> "value")), Some("050")))
  }

  @Test
  def testTypesWithUnreliableStats(): Unit = {
    Seq(FloatType, DoubleType, StringType, BinaryType, CharType(3), VarcharType(3))
      .foreach(t => assertTrue(isTypeWithUnreliableStats("c", t), t.toString))
    Seq(IntegerType, LongType, BooleanType, DateType, TimestampType, DecimalType(10, 2))
      .foreach(t => assertFalse(isTypeWithUnreliableStats("c", t), t.toString))
    // A record key can be long enough for Parquet to leave out its statistics, unlike the values of other meta columns
    assertTrue(isTypeWithUnreliableStats(HoodieRecord.RECORD_KEY_METADATA_FIELD, StringType))
    assertFalse(isTypeWithUnreliableStats(HoodieRecord.COMMIT_TIME_METADATA_FIELD, StringType))
    assertFalse(isTypeWithUnreliableStats(HoodieRecord.PARTITION_PATH_METADATA_FIELD, StringType))
  }
}
