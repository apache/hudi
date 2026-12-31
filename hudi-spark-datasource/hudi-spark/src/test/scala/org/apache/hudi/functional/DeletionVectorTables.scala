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

import org.apache.hudi.{DataSourceUtils, HoodieSparkUtils}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.common.model.HoodieBaseFile
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.timeline.{HoodieInstant, HoodieTimeline}
import org.apache.hudi.common.table.view.HoodieTableFileSystemView
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.exception.HoodieNotSupportedException
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness

import org.apache.spark.sql.{DataFrame, SaveMode}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows, assertTrue}
import org.junit.jupiter.api.Assumptions.assumeTrue

import java.util.Properties

import scala.collection.JavaConverters._

/**
 * Writes and inspects tables whose table format, [[DeletionVectorTestTableFormat]], stores deletes as deletion
 * vectors.
 */
trait DeletionVectorTables { self: SparkClientFunctionalTestHarness =>

  /** Rows are skipped by their Parquet row index, which Spark reads from 3.5 on. */
  protected def assumeParquetRowIndex(): Unit = assumeTrue(HoodieSparkUtils.gteqSpark3_5)

  protected def assertRefused(read: () => Any, expectedMessage: String = "deletion vector",
                            expectedType: Class[_ <: Throwable] = classOf[HoodieNotSupportedException]): Unit = {
    val error = assertThrows(classOf[Throwable], () => read())
    val cause = Iterator.iterate(error)(_.getCause).takeWhile(_ != null).find(expectedType.isInstance)
    assertTrue(cause.exists(_.getMessage.contains(expectedMessage)), s"Unexpected failure: $error")
  }

  /** Rows (key, name, ts, partition) for the given ids; ids below 10 are in partition a, the others in b. */
  protected def rows(ids: Range): Seq[(String, String, Long, String)] =
    ids.map(id => (id.toString, s"name-$id", id.toLong, if (id < 10) "a" else "b"))

  protected def readRows(df: DataFrame): Seq[(String, String, Long, String)] =
    df.select("id", "name", "ts", "p").collect()
      .map(row => (row.getString(0), row.getString(1), row.getLong(2), row.getString(3)))
      .toSeq.sortBy(_._1.toInt)

  /** Writes the rows as one commit and returns its instant. */
  protected def write(tableType: String, data: Seq[(String, String, Long, String)], operation: String,
                    extraOptions: Map[String, String] = Map.empty): HoodieInstant = {
    val sparkSession = spark
    import sparkSession.implicits._
    writeFrame(tableType, data.toDF("id", "name", "ts", "p"), operation, extraOptions)
  }

  protected def writeFrame(tableType: String, data: DataFrame, operation: String, extraOptions: Map[String, String]): HoodieInstant = {
    data.coalesce(1).write.format("hudi")
      .option(HoodieTableConfig.NAME.key, "deletion_vector_test")
      .option(TABLE_TYPE.key, tableType)
      .option(OPERATION.key, operation)
      .option(RECORDKEY_FIELD.key, "id")
      .option(PRECOMBINE_FIELD.key, "ts")
      .option(PARTITIONPATH_FIELD.key, "p")
      .option(HoodieTableConfig.TABLE_FORMAT.key, DeletionVectorTestTableFormat.NAME)
      .option("hoodie.insert.shuffle.parallelism", "1")
      .option("hoodie.upsert.shuffle.parallelism", "1")
      .options(extraOptions)
      .mode(SaveMode.Append)
      .save(basePath)
    registerCommits().lastInstant().get()
  }

  /** A write client of the merge-on-read table, with the given extra options. */
  protected def writeClient(extraOptions: Map[String, String] = Map.empty): SparkRDDWriteClient[_] =
    DataSourceUtils.createHoodieClient(spark.sparkContext, "", basePath, "deletion_vector_test", (Map(
      TABLE_TYPE.key -> "MERGE_ON_READ",
      RECORDKEY_FIELD.key -> "id",
      PRECOMBINE_FIELD.key -> "ts",
      PARTITIONPATH_FIELD.key -> "p",
      HoodieTableConfig.TABLE_FORMAT.key -> DeletionVectorTestTableFormat.NAME) ++ extraOptions).asJava)

  /** Turns on the table property under which the deletes of the table live only in its deletion vectors. */
  protected def enableDeletionVectors(): Unit = {
    val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
    val props = new Properties()
    props.setProperty(HoodieTableConfig.DELETION_VECTORS_ENABLE.key, "true")
    HoodieTableConfig.update(metaClient.getStorage, metaClient.getMetaPath, props)
    assertTrue(HoodieTestUtils.createMetaClient(storageConf(), basePath).getTableConfig.isDeletionVectorsEnabled)
  }

  /** Records the completed commits of the table in the table format, and returns them. */
  protected def registerCommits(): HoodieTimeline = {
    val completed = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
    completed.getInstants.asScala.foreach(DeletionVectorTestTableFormat.commit)
    completed
  }

  /** Runs the function on the file slices of the latest completed commit. */
  protected def withFileSystemView[T](read: HoodieTableFileSystemView => T): T = {
    val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
    val view = HoodieTableFileSystemView.fileListingBasedFileSystemView(context(), metaClient,
      metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants())
    try {
      read(view)
    } finally {
      view.close()
    }
  }

  /** The latest base files of a partition. */
  protected def baseFiles(partition: String): Seq[HoodieBaseFile] =
    withFileSystemView(view => view.getLatestBaseFiles(partition).iterator().asScala.toList)

  /** The base file of the only file group of a partition. */
  protected def baseFile(partition: String): HoodieBaseFile = {
    val files = baseFiles(partition)
    assertEquals(1, files.size, s"Partition $partition has one file group")
    files.head
  }

  /** Deletes positions of the base file of a partition from the given commit on, and returns the keys deleted. */
  protected def deletePositions(partition: String, from: HoodieInstant, positions: Set[Long]): Set[String] =
    deletePositionsOf(baseFile(partition), from, positions)

  /** Deletes positions of a base file from the given commit on, and returns the keys deleted. */
  protected def deletePositionsOf(file: HoodieBaseFile, from: HoodieInstant, positions: Set[Long]): Set[String] = {
    // The rows of a file come back in file order, so a row's ordinal is its position in the file
    val keysInFileOrder = spark.read.parquet(file.getPath).select("_hoodie_record_key").collect().map(_.getString(0))
    DeletionVectorTestTableFormat.delete(file.getFileName, from, positions.map(Long.box).asJava)
    positions.map(position => keysInFileOrder(position.toInt))
  }

  /** The (key, name) of the rows of a base file; they come back in file order, so a row's ordinal is its position. */
  protected def rowsInFileOrder(file: HoodieBaseFile): Seq[(String, String)] =
    spark.read.parquet(file.getPath).select("_hoodie_record_key", "name").collect().map(row => (row.getString(0), row.getString(1))).toSeq
}
