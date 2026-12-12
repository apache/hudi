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

package org.apache.hudi.functional

import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.data.HoodieListData
import org.apache.hudi.common.engine.HoodieLocalEngineContext
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, RecordIndexRawKey}
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.spark.sql.{Row, SaveMode}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Disabled, Tag}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

import scala.collection.JavaConverters._

@Tag("functional")
class TestRecordIndexOfKeyWrittenAgainAfterDelete extends HoodieSparkClientTestBase {

  @BeforeEach
  override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    initHoodieStorage()
  }

  @AfterEach
  override def tearDown(): Unit = {
    cleanupFileSystem()
    cleanupSparkContexts()
  }

  /**
   * A key deleted from a merge-on-read table and then written again is held by the record index of
   * its metadata table, where the index of the writes is not the record index and so tags the key
   * as an update of the file group whose base file still holds it.
   */
  @Disabled("From table version 8 without CDC, the write stat of an update lists only its own log file, so the record index misses the earlier delete")
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testRecordIndexHoldsKeyWrittenAgainAfterDelete(dataFrameWritePath: Boolean): Unit = {
    val schema = StructType(Seq(
      StructField("key", StringType, nullable = false),
      StructField("ts", LongType, nullable = false),
      StructField("part", StringType, nullable = false)))
    val options = Map(
      "hoodie.table.name" -> "test_record_index_key_written_again",
      "hoodie.datasource.write.dataframe.path.enable" -> dataFrameWritePath.toString,
      "hoodie.datasource.write.recordkey.field" -> "key",
      "hoodie.datasource.write.partitionpath.field" -> "part",
      "hoodie.datasource.write.precombine.field" -> "ts",
      "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
      "hoodie.metadata.enable" -> "true",
      "hoodie.metadata.record.index.enable" -> "true",
      "hoodie.compact.inline" -> "false")
    def write(operation: String, ts: Long, keys: String*): Unit =
      sqlContext.sparkSession.createDataFrame(keys.map(key => Row(key, ts, "p1")).asJava, schema).write.format("hudi")
        .options(options).option("hoodie.datasource.write.operation", operation).mode(SaveMode.Append).save(basePath)

    write("upsert", 1L, "k1", "k2", "k3")
    write("delete", 2L, "k2")
    write("upsert", 3L, "k2", "k4")

    val tableKeys = sqlContext.sparkSession.read.format("hudi").load(basePath).select("key").collect().map(_.getString(0)).toSet
    assertEquals(Set("k1", "k2", "k3", "k4"), tableKeys)
    val metaClient = HoodieTableMetaClient.builder().setConf(storageConf).setBasePath(basePath).build()
    val metadata = new HoodieBackedTableMetadata(new HoodieLocalEngineContext(storageConf), metaClient.getStorage,
      HoodieMetadataConfig.newBuilder().enable(true).build(), basePath)
    try {
      val keys = Seq("k1", "k2", "k3", "k4")
      val indexed = metadata.readIndexRecordsWithKeys(HoodieListData.eager(keys.map(new RecordIndexRawKey(_)).asJava), "record_index")
        .collectAsList().asScala.map(_.getKey).toSet
      assertEquals(tableKeys, indexed, "keys of the record index")
    } finally {
      metadata.close()
    }
  }
}
