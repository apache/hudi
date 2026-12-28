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

import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableVersion}
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.exception.{HoodieNotSupportedException, HoodieUpgradeDowngradeException}
import org.apache.hudi.hadoop.HoodieParquetInputFormat
import org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat
import org.apache.hudi.metadata.HoodieTableMetadata
import org.apache.hudi.table.upgrade.{SparkUpgradeDowngradeHelper, UpgradeDowngrade}
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness

import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapred.{FileInputFormat, JobConf}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}

import scala.collection.JavaConverters._

/**
 * Tables with [[HoodieTableConfig.DELETION_VECTORS_ENABLE]] on, whose deletes may live only in the deletion vectors of
 * their table format.
 */
class TestDeletionVectorTableServices extends SparkClientFunctionalTestHarness with DeletionVectorTables {

  @BeforeEach
  def setUpFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  @AfterEach
  def clearFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  /**
   * The query file index resolves the deletion vector of every slice it reads, with or without one, so a snapshot read
   * that merges log files and a read-optimized read work with the property on.
   */
  @Test
  def testReadWithDeletionVectorsEnabled(): Unit = {
    assumeParquetRowIndex()
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert")
    // An update of partition b, whose base file has no deletion vector, gives its slice a log file to merge
    val updates = rows(10 until 12).map(row => row.copy(_2 = row._2 + "-updated"))
    write("MERGE_ON_READ", updates, "upsert")
    enableDeletionVectors()
    val deletedKeys = deletePositions("a", commit, Set(1L, 4L))
    val expected = (rows(0 until 20).filter(row => !deletedKeys.contains(row._1)).filterNot(row => updates.exists(_._1 == row._1)) ++ updates)
      .sortBy(_._1.toInt)
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(rows(0 until 20).filter(row => !deletedKeys.contains(row._1)),
      readRows(spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized").load(basePath)))
    assertEquals(expected.size.toLong, spark.read.format("hudi").load(basePath).count())
  }

  /**
   * Log compaction rewrites log files, which hold no deletes of a table with deletion vectors, so it is refused before
   * an instant is created.
   */
  @Test
  def testLogCompactionIsRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    // Log files a log compaction could plan
    write("MERGE_ON_READ", rows(0 until 3).map(row => row.copy(_2 = row._2 + "-updated")), "upsert")
    write("MERGE_ON_READ", rows(3 until 6).map(row => row.copy(_2 = row._2 + "-updated")), "upsert")
    enableDeletionVectors()
    val client = writeClient()
    try {
      val error = assertThrows(classOf[HoodieNotSupportedException], () => client.scheduleLogCompaction(HOption.empty()))
      assertTrue(error.getMessage.contains(HoodieTableConfig.DELETION_VECTORS_ENABLE.key), error.getMessage)
    } finally {
      client.close()
    }
    val timeline = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline
    assertFalse(timeline.getInstants.asScala.exists(_.getAction == HoodieTimeline.LOG_COMPACTION_ACTION))
  }

  /**
   * A version 9 reader would not apply the deletion vectors, so the downgrade is refused and leaves the table at
   * version 10.
   */
  @Test
  def testDowngradeIsRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    enableDeletionVectors()
    val instantsBefore = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline.getInstants
    val client = writeClient()
    try {
      val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
      val error = assertThrows(classOf[HoodieUpgradeDowngradeException], () =>
        new UpgradeDowngrade(metaClient, client.getConfig, context(), SparkUpgradeDowngradeHelper.getInstance)
          .run(HoodieTableVersion.NINE, null))
      assertTrue(error.getMessage.contains(HoodieTableConfig.DELETION_VECTORS_ENABLE.key), error.getMessage)
    } finally {
      client.close()
    }
    // Refused before anything changed: the data table, its metadata table and the timeline
    val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
    assertEquals(HoodieTableVersion.TEN, metaClient.getTableConfig.getTableVersion)
    assertEquals(HoodieTableVersion.TEN,
      HoodieTestUtils.createMetaClient(storageConf(), HoodieTableMetadata.getMetadataTableBasePath(basePath)).getTableConfig.getTableVersion)
    assertEquals(instantsBefore, metaClient.getActiveTimeline.getInstants)
  }

  /** The Hive input formats read base files without their deletion vectors, so they refuse the table. */
  @Test
  def testHiveInputFormatsAreRefused(): Unit = {
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    enableDeletionVectors()
    Seq(new HoodieParquetInputFormat, new HoodieParquetRealtimeInputFormat).foreach { inputFormat =>
      val jobConf = new JobConf(spark.sparkContext.hadoopConfiguration)
      inputFormat.setConf(jobConf)
      FileInputFormat.setInputPaths(jobConf, new Path(basePath, "a"))
      assertRefused(() => inputFormat.listStatus(jobConf), "Hive input formats do not apply deletion vectors")
    }
  }
}
