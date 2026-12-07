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

package org.apache.spark.sql.adapter

import org.apache.hudi.{HoodieSparkUtils, SparkAdapterSupport}

import org.apache.spark.sql.types.{DataType, IntegerType, StringType}
import org.junit.jupiter.api.Assertions.{assertFalse, assertTrue}
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test

class TestSparkAdapterNonBinaryCollation extends SparkAdapterSupport {

  @Test
  def testHasNonBinaryCollation(): Unit = {
    assumeTrue(HoodieSparkUtils.gteqSpark4_0, "Collations only exist on Spark 4")
    assertFalse(sparkAdapter.hasNonBinaryCollation(StringType))
    assertFalse(sparkAdapter.hasNonBinaryCollation(IntegerType))
    Seq("STRING COLLATE UTF8_BINARY", "ARRAY<STRING>", "STRUCT<f: STRING, g: INT>").foreach { ddl =>
      assertFalse(sparkAdapter.hasNonBinaryCollation(DataType.fromDDL(ddl)), ddl)
    }
    Seq("STRING COLLATE UTF8_LCASE", "STRING COLLATE UTF8_BINARY_RTRIM", "ARRAY<STRING COLLATE UNICODE>",
      "MAP<STRING COLLATE UTF8_LCASE, INT>", "MAP<STRING, STRUCT<f: STRING COLLATE UTF8_LCASE>>").foreach { ddl =>
      assertTrue(sparkAdapter.hasNonBinaryCollation(DataType.fromDDL(ddl)), ddl)
    }
  }
}
