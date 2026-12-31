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

package org.apache.hudi.functional

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, HoodieSparkUtils, SparkAdapterSupport}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.config.{HoodieBootstrapConfig, HoodieWriteConfig}
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call
import org.apache.hudi.keygen.SimpleKeyGenerator
import org.apache.hudi.testutils.{SparkClientFunctionalTestHarness, SparkExecutorGuards}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.FilePartition
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

/**
 * Counts the file system calls a Spark task makes on each base file a query reads without merging log records.
 * Spark 3.5 reads the footer with the base file length the table lists; the vectorized and parquet-mr record readers
 * still look up the status and open the file themselves.
 */
class TestBaseFileReadStatusLookups extends SparkClientFunctionalTestHarness with SparkAdapterSupport {

  // The harness shares one base path across the tests of a class, so each test writes its own table under it
  private var tablePath: String = _

  @BeforeEach
  def setUpRecording(): Unit = {
    tablePath = s"$basePath/table_${System.nanoTime()}"
    SparkExecutorGuards.enableFileSystemCallRecording(jsc.hadoopConfiguration)
  }

  @AfterEach
  def tearDownRecording(): Unit = {
    SparkExecutorGuards.disableFileSystemCallRecording(jsc.hadoopConfiguration)
  }

  @ParameterizedTest
  @ValueSource(strings = Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testQueryLooksUpEachBaseFileStatusOnce(tableType: String): Unit = {
    assumeTrue(HoodieSparkUtils.isSpark3_5)
    writeTable(tableType)
    val baseFiles = listBaseFiles(tablePath)
    assertEquals(2, baseFiles.size, s"Expected a base file per partition, found $baseFiles")

    val queries = Seq(
      DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL -> Map.empty[String, String],
      DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL -> Map.empty[String, String],
      DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL -> Map(DataSourceReadOptions.START_COMMIT.key -> "000"))
    queries.foreach { case (queryType, options) =>
      RecordingLocalFileSystem.reset()
      val rows = spark.read.format("hudi")
        .option(DataSourceReadOptions.QUERY_TYPE.key, queryType)
        .options(options)
        .load(tablePath)
        .select("id", "name", "partition")
        .collect()
      assertEquals(Set("id0,name0,p0", "id1,name1,p0", "id2,name2,p1", "id3,name3,p1"),
        rows.map(r => s"${r.getString(0)},${r.getString(1)},${r.getString(2)}").toSet, queryType)
      baseFiles.foreach(assertTaskCalls(_, expectedStatusLookups = 1, expectedOpens = 2, s"$tableType $queryType query"))
    }
  }

  @Test
  def testCountOfMetadataOnlyBootstrapTableLooksUpEachSkeletonFileStatusOnce(): Unit = {
    assumeTrue(HoodieSparkUtils.isSpark3_5)
    val sourcePath = s"$tablePath-source"
    sourceDF.coalesce(1).write.partitionBy("partition").parquet(sourcePath)
    spark.emptyDataFrame.write.format("hudi")
      .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BOOTSTRAP_OPERATION_OPT_VAL)
      .option(DataSourceWriteOptions.TABLE_TYPE.key, "COPY_ON_WRITE")
      .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "id")
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "partition")
      .option(DataSourceWriteOptions.HIVE_STYLE_PARTITIONING.key, "true")
      .option(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key, classOf[SimpleKeyGenerator].getName)
      .option(HoodieBootstrapConfig.BASE_PATH.key, sourcePath)
      .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key, "false")
      .option(HoodieWriteConfig.TBL_NAME.key, "base_file_status_bootstrap_tbl")
      .mode(SaveMode.Overwrite)
      .save(tablePath)
    val skeletonFiles = listBaseFiles(tablePath)
    assertEquals(2, skeletonFiles.size, s"Expected a skeleton file per partition, found $skeletonFiles")

    RecordingLocalFileSystem.reset()
    assertEquals(4, spark.read.format("hudi").load(tablePath).count())
    skeletonFiles.foreach(assertTaskCalls(_, expectedStatusLookups = 1, expectedOpens = 2, "count query"))
  }

  @Test
  def testQueryOfSplitBaseFilesLooksUpStatusOncePerSplit(): Unit = {
    assumeTrue(HoodieSparkUtils.isSpark3_5)
    writeTable("COPY_ON_WRITE")
    val splitConfs = Map("spark.sql.files.maxPartitionBytes" -> "150000", "spark.sql.files.openCostInBytes" -> "1")
    splitConfs.foreach { case (key, value) => spark.conf.set(key, value) }
    try {
      val df = spark.read.format("hudi").load(tablePath).select("id")
      val splitsPerFile = df.queryExecution.executedPlan.collectFirst { case scan: FileSourceScanExec => scan }.get
        .inputRDD.partitions.toSeq
        .flatMap(_.asInstanceOf[FilePartition].files)
        .groupBy(sparkAdapter.getSparkPartitionedFileUtils.getPathFromPartitionedFile(_).toUri.getPath)
      assertEquals(2, splitsPerFile.size)
      RecordingLocalFileSystem.reset()
      assertEquals(Set("id0", "id1", "id2", "id3"), df.collect().map(_.getString(0)).toSet)
      splitsPerFile.foreach { case (file, splits) =>
        assertTrue(splits.size > 1, s"$file is not split")
        assertTaskCalls(file, expectedStatusLookups = splits.size, expectedOpens = 2 * splits.size, s"${splits.size} splits")
      }
    } finally {
      splitConfs.keys.foreach(spark.conf.unset(_))
    }
  }

  private def sourceDF: DataFrame = spark.createDataFrame(Seq(
    ("id0", "name0", 1L, "p0"), ("id1", "name1", 1L, "p0"),
    ("id2", "name2", 1L, "p1"), ("id3", "name3", 1L, "p1"))).toDF("id", "name", "ts", "partition")

  private def writeTable(tableType: String): Unit = {
    sourceDF.write.format("hudi")
      .option(DataSourceWriteOptions.TABLE_TYPE.key, tableType)
      .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "id")
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "partition")
      .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
      .option(HoodieWriteConfig.TBL_NAME.key, "base_file_status_tbl")
      .option("hoodie.insert.shuffle.parallelism", "2")
      .option("hoodie.upsert.shuffle.parallelism", "2")
      .mode(SaveMode.Overwrite)
      .save(tablePath)
  }

  private def listBaseFiles(path: String): Seq[String] = {
    val fs = new Path(path).getFileSystem(jsc.hadoopConfiguration)
    fs.listStatus(new Path(path)).filter(s => s.isDirectory && !s.getPath.getName.startsWith("."))
      .flatMap(dir => fs.listStatus(dir.getPath).toSeq)
      .map(_.getPath.toUri.getPath)
      .filter(_.endsWith(".parquet"))
      .toSeq
  }

  private def assertTaskCalls(file: String, expectedStatusLookups: Int, expectedOpens: Int, description: String): Unit = {
    val onFile = Call.inScope().and(Call.pathEndsWith(file))
    val calls = RecordingLocalFileSystem.describe(Call.inScope().and(Call.pathEndsWith(".parquet")))
    assertEquals(expectedOpens, RecordingLocalFileSystem.count(onFile.and(Call.operation("open"))),
      s"$description: opens of $file, $calls")
    assertEquals(expectedStatusLookups, RecordingLocalFileSystem.count(onFile.and(Call.operation("getFileStatus"))),
      s"$description: status lookups of $file, $calls")
  }
}
