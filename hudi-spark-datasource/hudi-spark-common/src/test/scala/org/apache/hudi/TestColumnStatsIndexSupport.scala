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

import org.apache.hudi.ColumnStatsIndexSupport.getStatsValidFromInstants
import org.apache.hudi.common.schema.internal.{InternalSchema, Types}

import org.junit.jupiter.api.Assertions.assertEquals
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

    assertEquals(Map("value" -> 300L), getStatsValidFromInstants(schemas, None))
    // A query as of an instant reads with the version in effect then
    assertEquals(Map.empty, getStatsValidFromInstants(schemas, Some(250L)))
    assertEquals(Map("value" -> 300L), getStatsValidFromInstants(schemas, Some(300L)))
  }

  @Test
  def testColumnNameReusedAfterRename(): Unit = {
    val schemas = history(
      100L -> Seq(0 -> "id", 1 -> "value"),
      200L -> Seq(0 -> "id", 1 -> "old_value"),
      300L -> Seq(0 -> "id", 1 -> "old_value", 2 -> "value"))

    assertEquals(Map("old_value" -> 200L, "value" -> 300L), getStatsValidFromInstants(schemas, None))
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

    assertEquals(Map("value" -> 600L, "extra" -> 400L), getStatsValidFromInstants(schemas, None))
    assertEquals(Map("value" -> 300L, "extra" -> 400L), getStatsValidFromInstants(schemas, Some(450L)))
  }

  @Test
  def testNoSchemaChange(): Unit = {
    assertEquals(Map.empty, getStatsValidFromInstants(history(), None))
    assertEquals(Map.empty, getStatsValidFromInstants(history(100L -> Seq(0 -> "id", 1 -> "value")), None))
    // A query as of an instant before the first version has no version to read with
    assertEquals(Map.empty, getStatsValidFromInstants(history(100L -> Seq(0 -> "id", 1 -> "value")), Some(50L)))
  }
}
