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

import org.apache.hudi.{DataSourceReadOptions, DataSourceUtils, HoodieSparkUtils}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.common.config.{HoodieMetadataConfig, HoodieReaderConfig, HoodieStorageConfig}
import org.apache.hudi.common.model.HoodieBaseFile
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.log.HoodieLogFormat
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType
import org.apache.hudi.common.table.timeline.{HoodieInstant, HoodieTimeline}
import org.apache.hudi.common.table.view.HoodieTableFileSystemView
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieNotSupportedException
import org.apache.hudi.keygen.NonpartitionedKeyGenerator
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.{DataFrame, SaveMode}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.streaming.Trigger
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.Assumptions.{assumeFalse, assumeTrue}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

import java.io.File
import java.net.URI
import java.nio.file.{Path => JPath}
import java.util.UUID

import scala.collection.JavaConverters._

/**
 * Reads tables whose table format stores deletes as deletion vectors, through each Spark query type.
 */
class TestDeletionVectorRead extends SparkClientFunctionalTestHarness {

  private val vectorizedReaderKey = "spark.sql.parquet.enableVectorizedReader"
  private val maxPartitionBytesKey = "spark.sql.files.maxPartitionBytes"
  private val openCostKey = "spark.sql.files.openCostInBytes"

  @BeforeEach
  def setUpFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  @AfterEach
  def clearFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
    Seq(vectorizedReaderKey, maxPartitionBytesKey, openCostKey).foreach(spark.conf.unset)
  }

  /**
   * A snapshot read skips the rows the deletion vectors delete, for a row and a batch scan, a projection, a filter and
   * a count, and a deletion vector that deletes every row of a base file drops the file.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,true", "COPY_ON_WRITE,false", "MERGE_ON_READ,true", "MERGE_ON_READ,false"))
  def testSnapshotSkipsDeletedRows(tableType: String, vectorized: Boolean): Unit = {
    assumeParquetRowIndex()
    val commit = write(tableType, rows(0 until 20), "insert")
    val deletedKeys = deletePositions("a", commit, Set(0L, 2L, 9L))
    DeletionVectorTestTableFormat.delete(baseFile("b").getFileName, commit, null)
    spark.conf.set(vectorizedReaderKey, vectorized.toString)

    val expected = rows(0 until 20).filter(row => row._4 == "a" && !deletedKeys.contains(row._1))
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(Seq("a", "b"), DeletionVectorTestTableFormat.resolvedPartitions().asScala.distinct.sorted)
    assertEquals(expected, readRows(spark.read.format("hudi")
      .option(DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key, DataSourceReadOptions.FILE_INDEX_LISTING_MODE_EAGER).load(basePath)))
    assertEquals(expected.size.toLong, spark.read.format("hudi").load(basePath).count())
    assertEquals(expected.map(_._2).sorted,
      spark.read.format("hudi").load(basePath).select("name").collect().map(_.getString(0)).toSeq.sorted)
    assertEquals(expected.filter(_._3 > 4L), readRows(spark.read.format("hudi").load(basePath).where("ts > 4")))
    // The path filter listing serves copy-on-write and read-optimized reads; the merge-on-read table has no log file
    val pathFilterQueryType = if (tableType == "MERGE_ON_READ") DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL
    else DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL
    assertEquals(expected, readRows(spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, pathFilterQueryType)
      .option(DataSourceReadOptions.FILE_INDEX_LIST_FILE_STATUSES_USING_RO_PATH_FILTER.key, "true").load(basePath)))
    assertEquals(Seq(commit.requestedTime), DeletionVectorTestTableFormat.resolvedInstants().asScala.distinct)
  }

  /**
   * On a merge-on-read table, a snapshot read merges the log records into the base rows that remain, and a
   * read-optimized read returns the base rows that remain.
   */
  @Test
  def testMergeOnReadWithLogFiles(): Unit = {
    assumeParquetRowIndex()
    val insert = write("MERGE_ON_READ", rows(0 until 10), "insert")
    val deletedKeys = deletePositions("a", insert, Set(0L, 2L, 9L))
    val updated = rows(0 until 10).filter(row => row._1.toInt % 3 == 0).map(row => row.copy(_2 = row._2 + "-updated", _3 = row._3 + 100))
    write("MERGE_ON_READ", updated, "upsert")
    assertTrue(deletedKeys.exists(key => !updated.exists(_._1 == key)), "A deleted row without a log update checks the skip")

    // A key the log updates is merged into nothing once its base row is skipped, so the log version comes back
    val expectedSnapshot = (rows(0 until 10).filter(row => !deletedKeys.contains(row._1) && !updated.exists(_._1 == row._1)) ++ updated)
      .sortBy(_._1.toInt)
    assertEquals(expectedSnapshot, readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(rows(0 until 10).filter(row => !deletedKeys.contains(row._1)),
      readRows(spark.read.format("hudi")
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL).load(basePath)))
  }

  /**
   * A time travel read applies the deletion vectors as of the instant it reads, not the latest ones, also when a later
   * commit replaces the deletion vector of a base file.
   */
  @Test
  def testTimeTravelAppliesDeletionVectorsOfItsInstant(): Unit = {
    assumeParquetRowIndex()
    val first = write("COPY_ON_WRITE", rows(0 until 10), "insert")
    val second = write("COPY_ON_WRITE", rows(10 until 20), "insert")
    val third = write("COPY_ON_WRITE", rows(20 until 30), "insert")
    val deletedKeys = deletePositions("a", second, Set(1L, 5L))
    // The later deletion vector keeps one deleted row and drops another, so it replaces rather than adds to the first
    val laterDeletedKeys = deletePositions("a", third, Set(5L, 7L))
    assertTrue((deletedKeys -- laterDeletedKeys).nonEmpty && (laterDeletedKeys -- deletedKeys).nonEmpty)

    def readAsOf(instant: HoodieInstant): Seq[(String, String, Long, String)] = readRows(spark.read.format("hudi")
      .option(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key, instant.requestedTime).load(basePath))
    assertEquals(rows(0 until 10), readAsOf(first))
    assertEquals(first.requestedTime, DeletionVectorTestTableFormat.resolvedInstants().asScala.last)
    assertEquals(rows(0 until 20).filter(row => !deletedKeys.contains(row._1)), readAsOf(second))
    assertEquals(second.requestedTime, DeletionVectorTestTableFormat.resolvedInstants().asScala.last)
    assertEquals(rows(0 until 30).filter(row => !laterDeletedKeys.contains(row._1)), readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(third.requestedTime, DeletionVectorTestTableFormat.resolvedInstants().asScala.last)
  }

  /**
   * A compaction requested before a delta commit and completed after it leaves no single state of the table format for
   * a time travel read between the two: the read fails rather than apply the deletes of the later state. A read as of
   * the delta commit applies the deletion vectors of the compaction, which completed last of the instants requested at
   * or before it.
   */
  @Test
  def testTimeTravelAcrossCompactionThatCompletedLater(): Unit = {
    assumeParquetRowIndex()
    write("MERGE_ON_READ", rows(0 until 10), "insert")
    val firstUpdates = rows(0 until 3).map(row => row.copy(_2 = row._2 + "-updated"))
    write("MERGE_ON_READ", firstUpdates, "upsert")
    val client = DataSourceUtils.createHoodieClient(spark.sparkContext, "", basePath, "deletion_vector_test", Map(
      TABLE_TYPE.key -> "MERGE_ON_READ",
      RECORDKEY_FIELD.key -> "id",
      PRECOMBINE_FIELD.key -> "ts",
      PARTITIONPATH_FIELD.key -> "p",
      HoodieTableConfig.TABLE_FORMAT.key -> DeletionVectorTestTableFormat.NAME,
      HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1").asJava)
    try {
      val compactionTime = client.scheduleCompaction(HOption.empty()).get()
      val secondUpdates = rows(3 until 5).map(row => row.copy(_2 = row._2 + "-updated"))
      // The upsert runs the pending compaction after its own commit completes
      val deltaCommit = write("MERGE_ON_READ", secondUpdates, "upsert")
      assertCompactionCompletedLater(compactionTime, deltaCommit, firstUpdates ++ secondUpdates)
    } finally {
      client.close()
    }
  }

  private def assertCompactionCompletedLater(compactionTime: String, deltaCommit: HoodieInstant,
                                             updates: Seq[(String, String, Long, String)]): Unit = {
    val compaction = registerCommits().getInstants.asScala.find(_.requestedTime == compactionTime).get
    assertTrue(compactionTime < deltaCommit.requestedTime && compaction.getCompletionTime > deltaCommit.getCompletionTime)
    // Rows without a log update, so the deletion vector alone removes them
    val deletedKeys = Set("7", "9")
    val compactedFile = baseFile("a")
    val keysInFileOrder = rowsInFileOrder(compactedFile).map(_._1)
    assertEquals(deletedKeys, deletePositionsOf(compactedFile, compaction, deletedKeys.map(key => keysInFileOrder.indexOf(key).toLong)))
    // A commit after the compaction deletes another row of the compacted file, which the reads below do not see
    val later = write("MERGE_ON_READ", rows(10 until 12), "insert")
    deletePositionsOf(compactedFile, later, (deletedKeys + "8").map(key => keysInFileOrder.indexOf(key).toLong))

    assertRefused(() => spark.read.format("hudi")
      .option(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key, compactionTime).load(basePath).collect(), "completed before instant")
    val expected = (updates ++ rows(5 until 10)).filter(row => !deletedKeys.contains(row._1))
    assertEquals(expected, readRows(spark.read.format("hudi")
      .option(DataSourceReadOptions.TIME_TRAVEL_AS_OF_INSTANT.key, deltaCommit.requestedTime).load(basePath)))
    assertEquals(compactionTime, DeletionVectorTestTableFormat.resolvedInstants().asScala.last)
  }

  /**
   * Without the Parquet row index, which Spark reads from 3.5 on, a read of a file slice with a deletion vector fails
   * rather than return the rows it deletes.
   */
  @Test
  def testRefusedWithoutParquetRowIndex(): Unit = {
    assumeFalse(HoodieSparkUtils.gteqSpark3_5)
    val commit = write("COPY_ON_WRITE", rows(0 until 20), "insert")
    deletePositions("a", commit, Set(0L))
    // A file slice without a deletion vector reads as before
    assertEquals(rows(10 until 20), readRows(spark.read.format("hudi").load(basePath).where("p = 'b'")))
    assertRefused(() => spark.read.format("hudi").load(basePath).collect(), "Parquet row index", classOf[IllegalArgumentException])
    assertRefused(() => spark.read.format("hudi").load(basePath).count(), "Parquet row index", classOf[IllegalArgumentException])
  }

  /**
   * A merge-on-read table written with updates as deletes and inserts holds its deletes as positional delete blocks.
   * Deletion vectors built from those positions, as a table format builds them at commit, give the rows the delete
   * blocks give: read without the log files (read-optimized), and read together with them.
   */
  @ParameterizedTest
  @CsvSource(Array("true", "false"))
  def testParityWithDeleteBlocks(vectorized: Boolean): Unit = {
    assumeParquetRowIndex()
    val options = Map(
      HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "true",
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> "COMMIT_TIME_ORDERING",
      HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE",
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    write("MERGE_ON_READ", rows(0 until 20), "insert", options)
    val updated = rows(0 until 20).filter(row => row._1.toInt % 4 == 1).map(row => row.copy(_2 = row._2 + "-updated"))
    write("MERGE_ON_READ", updated, "upsert", options)
    // Key 13 is deleted after its update, so its delete is in the base file the update wrote
    val deleted = rows(0 until 20).filter(row => row._1.toInt % 5 == 3)
    val last = write("MERGE_ON_READ", deleted, "delete", options)
    spark.conf.set(vectorizedReaderKey, vectorized.toString)
    val expected = (rows(0 until 20).filter(row => !updated.exists(_._1 == row._1)) ++ updated)
      .filter(row => !deleted.exists(_._1 == row._1)).sortBy(_._1.toInt)
    def readOptimized(): DataFrame = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL).load(basePath)

    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
    assertTrue(readRows(readOptimized()).size > expected.size, "Without deletion vectors the base files hold the deleted rows")

    val positions = deletedPositionsInLogs()
    assertEquals(positionsOfRowsNotIn(expected), positions)
    assertTrue(positions.size > 2, s"Deletion vectors of several base files: ${positions.keys}")
    positions.foreach { case (fileName, filePositions) =>
      DeletionVectorTestTableFormat.delete(fileName, last, filePositions.map(Long.box).asJava)
    }
    assertEquals(expected, readRows(readOptimized()))
    assertEquals(expected.size.toLong, readOptimized().count())
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
  }

  /**
   * A non-partitioned table resolves the deletion vectors of its base files in the root partition.
   */
  @Test
  def testNonPartitionedTable(): Unit = {
    assumeParquetRowIndex()
    val commit = write("COPY_ON_WRITE", rows(0 until 20), "insert",
      Map(PARTITIONPATH_FIELD.key -> "", KEYGENERATOR_CLASS_NAME.key -> classOf[NonpartitionedKeyGenerator].getName))
    val deletedKeys = deletePositions("", commit, Set(0L, 7L, 19L))
    val expected = rows(0 until 20).filter(row => !deletedKeys.contains(row._1))
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(expected.size.toLong, spark.read.format("hudi").load(basePath).count())
    assertEquals(Seq(""), DeletionVectorTestTableFormat.resolvedPartitions().asScala.distinct)
  }

  /**
   * Each file group of a partition gets the deletion vector of its own base file.
   */
  @Test
  def testDeletionVectorOfEachFileGroup(): Unit = {
    assumeParquetRowIndex()
    val first = write("COPY_ON_WRITE", rows(0 until 10), "insert")
    val secondRows = (30 until 40).map(id => (id.toString, s"name-$id", id.toLong, "a"))
    val second = write("COPY_ON_WRITE", secondRows, "insert", Map(HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0"))
    val files = baseFiles("a")
    assertEquals(2, files.size)
    val deletedKeys = deletePositionsOf(files.find(_.getCommitTime == first.requestedTime).get, second, Set(1L)) ++
      deletePositionsOf(files.find(_.getCommitTime == second.requestedTime).get, second, Set(0L, 3L))
    assertEquals(3, deletedKeys.size)
    assertEquals((rows(0 until 10) ++ secondRows).filter(row => !deletedKeys.contains(row._1)),
      readRows(spark.read.format("hudi").load(basePath).where("p = 'a'")))
  }

  /**
   * A streaming read, which reads its commits incrementally, applies the deletion vectors of the commit each batch
   * reads up to, not those of a later commit.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testStreamingReadAppliesDeletionVectors(tableType: String, @TempDir checkpoint: JPath): Unit = {
    assumeParquetRowIndex()
    val first = write(tableType, rows(0 until 10), "insert")
    val deletedKeys = deletePositions("a", first, Set(2L, 6L))
    val second = write(tableType, rows(10 until 20), "insert")
    // The second commit deletes another row of partition a, which the first batch, reading up to the first commit, keeps
    val laterDeletedKeys = deletePositions("a", second, Set(2L, 6L, 7L))
    assertTrue((laterDeletedKeys -- deletedKeys).nonEmpty)
    val queryName = s"dv_stream_read_${tableType.toLowerCase}"
    val query = spark.readStream.format("hudi")
      .option(DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key, "1")
      .load(basePath)
      .writeStream.format("memory").queryName(queryName)
      .option("checkpointLocation", checkpoint.toString)
      .trigger(Trigger.AvailableNow())
      .start()
    try {
      query.awaitTermination()
    } finally {
      query.stop()
    }
    assertEquals(2, query.recentProgress.count(_.numInputRows > 0))
    assertEquals(rows(0 until 20).filter(row => !deletedKeys.contains(row._1)), readRows(spark.table(queryName)))
    assertEquals(Seq(first.requestedTime, second.requestedTime), DeletionVectorTestTableFormat.resolvedInstants().asScala.distinct)
  }

  /**
   * The file slices that partition pruning and data skipping on column stats keep still carry their deletion vectors.
   */
  @Test
  def testPartitionPruningAndDataSkipping(): Unit = {
    assumeParquetRowIndex()
    val commit = write("COPY_ON_WRITE", rows(0 until 20), "insert", Map(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true"))
    val deletedKeys = deletePositions("a", commit, Set(1L, 4L))
    val keptKey = rows(0 until 10).map(_._1).find(key => !deletedKeys.contains(key)).get
    val read = spark.read.format("hudi").option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, "true").load(basePath)

    deletedKeys.foreach(key => assertEquals(Seq.empty, readRows(read.where(s"id = '$key'"))))
    assertEquals(rows(0 until 10).filter(_._1 == keptKey), readRows(read.where(s"id = '$keptKey'")))
    assertEquals(rows(0 until 10).filter(row => !deletedKeys.contains(row._1)), readRows(read.where("p = 'a'")))
    assertEquals(rows(10 until 20), readRows(read.where("p = 'b'")))
  }

  /**
   * An incremental read applies the deletion vectors as of the end of its range, with either listing mode of its index.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,lazy", "MERGE_ON_READ,lazy", "MERGE_ON_READ,eager"))
  def testIncrementalAppliesDeletionVectorsOfRangeEnd(tableType: String, listingMode: String): Unit = {
    assumeParquetRowIndex()
    val first = write(tableType, rows(10 until 20), "insert")
    val second = write(tableType, rows(0 until 10), "insert")
    val third = write(tableType, rows(20 until 30), "insert")
    val deletedKeys = deletePositions("a", second, Set(3L, 4L))
    // Deletes of a commit after the end of the range do not apply to it
    val laterDeletedKeys = deletePositions("a", third, Set(0L, 3L, 4L, 7L))
    assertTrue(laterDeletedKeys.size > deletedKeys.size)

    val incremental = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, first.getCompletionTime)
      .option(DataSourceReadOptions.END_COMMIT.key, second.getCompletionTime)
      .option(DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key, listingMode)
      .load(basePath)
    assertEquals(rows(0 until 10).filter(row => !deletedKeys.contains(row._1)), readRows(incremental))
    // Only the range end is resolved: the index the read plans with resolves nothing of its own
    assertEquals(Seq(second.requestedTime), DeletionVectorTestTableFormat.resolvedInstants().asScala.distinct)
  }

  /**
   * A merge-on-read incremental read that skips compactions fails rather than read the base files a compaction replaced
   * as fully deleted, while a copy-on-write one, which has no compaction, applies the deletion vectors.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testIncrementalSkippingCompactionsIsRefused(tableType: String): Unit = {
    assumeParquetRowIndex()
    val first = write(tableType, rows(0 until 10), "insert")
    val deletedKeys = deletePositions("a", first, Set(1L, 5L))
    def read() = readRows(spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "earliest")
      .option(DataSourceReadOptions.INCREMENTAL_READ_SKIP_COMPACT.key, "true")
      .load(basePath))
    if (tableType == "MERGE_ON_READ") {
      assertRefused(() => read(), DataSourceReadOptions.INCREMENTAL_READ_SKIP_COMPACT.key)
      assertTrue(DeletionVectorTestTableFormat.resolvedInstants().isEmpty, "The refused query resolves no deletion vector")
    } else {
      assertEquals(rows(0 until 10).filter(row => !deletedKeys.contains(row._1)), read())
    }
  }

  /**
   * A CDC query fails rather than return changes without the deletes the deletion vectors hold, with either listing
   * mode of its index.
   */
  @ParameterizedTest
  @CsvSource(Array("lazy", "eager"))
  def testCdcQueryIsRefused(listingMode: String): Unit = {
    assumeParquetRowIndex()
    write("COPY_ON_WRITE", rows(0 until 10), "insert", Map(HoodieTableConfig.CDC_ENABLED.key -> "true"))
    assertRefused(() => spark.read.format("hudi")
      .option(DataSourceReadOptions.FILE_INDEX_LISTING_MODE_OVERRIDE.key, listingMode)
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.INCREMENTAL_FORMAT.key, DataSourceReadOptions.INCREMENTAL_FORMAT_CDC_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "earliest")
      .load(basePath).collect())
    assertTrue(DeletionVectorTestTableFormat.resolvedInstants().isEmpty, "The refused query resolves no deletion vector")
  }

  /**
   * A copy-on-write base file Spark splits into several tasks returns each of its rows once, and skips the deleted
   * rows of every split.
   */
  @ParameterizedTest
  @CsvSource(Array("true", "false"))
  def testSplitBaseFileReadsEachRowOnce(vectorized: Boolean): Unit = {
    assumeParquetRowIndex()
    // Values that do not compress spread the row groups over several splits of the file
    val data = (0 until 3000).map(id => (id.toString, s"name-$id-" + (0 until 3).map(i => UUID.nameUUIDFromBytes(s"$id-$i".getBytes)).mkString, id.toLong, "a"))
    val commit = write("COPY_ON_WRITE", data, "insert",
      Map("hoodie.parquet.block.size" -> "65536", "hoodie.parquet.page.size" -> "1024"))
    val deletedKeys = deletePositions("a", commit, Set(0L, 1500L, 2999L))
    // ts ascends in the file and has several pages per row group, so a filter on it can skip row groups and pages
    val tsInFileOrder = spark.read.parquet(baseFile("a").getPath).select("ts").collect().map(_.getLong(0)).toSeq
    assertEquals(tsInFileOrder.sorted, tsInFileOrder)
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(baseFile("a").getPath), new Configuration()))
    try {
      val blocks = reader.getFooter.getBlocks.asScala
      assertTrue(blocks.size > 2, s"The base file has several row groups: ${blocks.size}")
      val tsPages = blocks.map { block =>
        val tsColumn = block.getColumns.asScala.find(_.getPath.toDotString == "ts").get
        Option(reader.readOffsetIndex(tsColumn)).map(_.getPageCount).getOrElse(0)
      }
      assertTrue(tsPages.forall(_ > 1), s"ts has several pages per row group: $tsPages")
    } finally {
      reader.close()
    }
    spark.conf.set(maxPartitionBytesKey, "32768")
    spark.conf.set(openCostKey, "0")
    spark.conf.set(vectorizedReaderKey, vectorized.toString)

    val df = spark.read.format("hudi").load(basePath)
    assertEquals(vectorized, df.queryExecution.executedPlan.collectFirst { case scan: FileSourceScanExec => scan.supportsColumnar }.get)
    val rowsPerTask = df.select("id").rdd.mapPartitions(rows => Iterator(rows.size)).collect()
    assertTrue(rowsPerTask.count(_ > 0) > 1, s"Several tasks read rows of the base file: ${rowsPerTask.mkString(",")}")
    assertEquals(data.filter(row => !deletedKeys.contains(row._1)), readRows(df))
    // A filter that skips the first row groups keeps the positions of the rows in the file
    assertEquals(data.filter(row => row._3 >= 1500 && !deletedKeys.contains(row._1)), readRows(df.where("ts >= 1500")))
    // A filter selective within a row group, which page skipping can narrow further
    assertEquals(data.filter(row => row._3 >= 1490 && row._3 <= 1510 && !deletedKeys.contains(row._1)),
      readRows(df.where("ts between 1490 and 1510")))
  }

  /**
   * An incremental read that falls back to a full table scan, because a file of its range was removed, lists the latest
   * file slices of the table and applies the deletion vectors of the commit that completed last.
   */
  @Test
  def testIncrementalFullTableScanAppliesDeletionVectors(): Unit = {
    assumeParquetRowIndex()
    write("COPY_ON_WRITE", rows(0 until 10), "insert")
    val replacedBaseFile = baseFile("a")
    val updated = rows(0 until 4).map(row => row.copy(_2 = row._2 + "-updated", _3 = row._3 + 100))
    val second = write("COPY_ON_WRITE", updated, "upsert")
    // Removing the base file the second commit replaced is what sends the read to a full table scan
    assertTrue(new File(new URI(replacedBaseFile.getPath)).delete())
    // A commit after the range rewrites the file group, so the scan reads a base file newer than the range
    val third = write("COPY_ON_WRITE", rows(4 until 6).map(row => row.copy(_3 = row._3 + 200)), "upsert")
    val deletedKeys = deletePositions("a", third, Set(1L, 6L, 8L))

    val incremental = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, "earliest")
      .option(DataSourceReadOptions.END_COMMIT.key, second.getCompletionTime)
      .load(basePath)
    val expected = (updated ++ rows(6 until 10)).filter(row => !deletedKeys.contains(row._1)).sortBy(_._1.toInt)
    assertEquals(expected, readRows(incremental))
    // Only a full table scan resolves at the latest commit rather than at the end of the range
    assertEquals(third.requestedTime, DeletionVectorTestTableFormat.resolvedInstants().asScala.last)
  }

  /**
   * A copy-on-write incremental read of a commit that rewrote a base file returns only the rows of that commit that
   * the deletion vector keeps, not the rows the file carries over from earlier commits.
   */
  @ParameterizedTest
  @CsvSource(Array("true", "false"))
  def testCopyOnWriteIncrementalOfRewrittenFile(vectorized: Boolean): Unit = {
    assumeParquetRowIndex()
    val first = write("COPY_ON_WRITE", rows(0 until 10), "insert")
    val updated = rows(0 until 4).map(row => row.copy(_2 = row._2 + "-updated", _3 = row._3 + 100))
    val second = write("COPY_ON_WRITE", updated, "upsert")
    val deletedKeys = deletePositions("a", second, Set(1L, 2L, 6L))
    assertTrue(deletedKeys.exists(key => updated.exists(_._1 == key)), "A deleted row of the second commit")
    spark.conf.set(vectorizedReaderKey, vectorized.toString)

    val incremental = spark.read.format("hudi")
      .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
      .option(DataSourceReadOptions.START_COMMIT.key, first.getCompletionTime)
      .option(DataSourceReadOptions.END_COMMIT.key, second.getCompletionTime)
      .load(basePath)
    assertEquals(updated.filter(row => !deletedKeys.contains(row._1)), readRows(incremental))
  }

  /**
   * The reads that return base files as plain files, without the file group reader, fail rather than return the rows
   * the deletion vectors delete: incremental reads of the version-six layout and streaming reads with the file group
   * reader turned off.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,batch", "MERGE_ON_READ,batch", "COPY_ON_WRITE,stream", "MERGE_ON_READ,stream",
    "COPY_ON_WRITE,stream-v6", "MERGE_ON_READ,stream-v6"))
  def testPlainFileReadsAreRefused(tableType: String, read: String, @TempDir checkpoint: JPath): Unit = {
    assumeParquetRowIndex()
    val commit = write(tableType, rows(0 until 10), "insert")
    deletePositions("a", commit, Set(0L))
    read match {
      case "batch" =>
        assertRefused(() => spark.read.format("hudi")
          .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
          .option(DataSourceReadOptions.INCREMENTAL_READ_TABLE_VERSION.key, "6")
          .option(DataSourceReadOptions.START_COMMIT.key, "000")
          .load(basePath).collect())
      case _ =>
        val tableVersionOptions =
          if (read == "stream-v6") Map(DataSourceReadOptions.STREAMING_READ_TABLE_VERSION.key -> "6") else Map.empty[String, String]
        assertRefused(() => {
          val query = spark.readStream.format("hudi")
            .option(HoodieReaderConfig.FILE_GROUP_READER_ENABLED.key, "false")
            .options(tableVersionOptions)
            .load(basePath)
            .writeStream.format("memory").queryName(s"dv_${tableType.toLowerCase}_${read.replace('-', '_')}")
            .option("checkpointLocation", checkpoint.toString)
            .trigger(Trigger.Once())
            .start()
          try {
            query.awaitTermination()
          } finally {
            query.stop()
          }
        })
    }
  }

  /**
   * A batch scan of a copy-on-write table returns rows, not batches, when its output has a type the rows of a slice
   * with a deletion vector cannot be written into batches as.
   */
  @Test
  def testBatchScanWithNestedColumn(): Unit = {
    assumeParquetRowIndex()
    val sparkSession = spark
    import sparkSession.implicits._
    val data = (0 until 10).map(id => (id.toString, Seq(id, id + 1), id.toLong, "a"))
    val commit = writeFrame("COPY_ON_WRITE", data.toDF("id", "tags", "ts", "p"), "insert", Map.empty)
    val deletedKeys = deletePositions("a", commit, Set(2L, 5L))

    val df = spark.read.format("hudi").load(basePath).select("id", "tags")
    assertFalse(df.queryExecution.executedPlan.collectFirst { case scan: FileSourceScanExec => scan.supportsColumnar }.get)
    val read = df.collect().map(row => (row.getString(0), row.getSeq[Int](1))).toSeq.sortBy(_._1.toInt)
    assertEquals(data.filter(row => !deletedKeys.contains(row._1)).map(row => (row._1, row._2)), read)
  }

  /**
   * The LSM reader, which cannot apply a deletion vector, fails on a file slice with one.
   */
  @Test
  def testLsmReaderIsRefused(): Unit = {
    assumeParquetRowIndex()
    val commit = write("COPY_ON_WRITE", rows(0 until 10), "insert", Map(
      HoodieTableConfig.TABLE_STORAGE_LAYOUT.key -> HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue,
      HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key -> "parquet"))
    deletePositions("a", commit, Set(0L))
    assertRefused(() => spark.read.format("hudi").load(basePath).collect(), "LSM reader")
  }

  /** Rows are skipped by their Parquet row index, which Spark reads from 3.5 on. */
  private def assumeParquetRowIndex(): Unit = assumeTrue(HoodieSparkUtils.gteqSpark3_5)

  private def assertRefused(read: () => Any, expectedMessage: String = "deletion vector",
                            expectedType: Class[_ <: Throwable] = classOf[HoodieNotSupportedException]): Unit = {
    val error = assertThrows(classOf[Throwable], () => read())
    val cause = Iterator.iterate(error)(_.getCause).takeWhile(_ != null).find(expectedType.isInstance)
    assertTrue(cause.exists(_.getMessage.contains(expectedMessage)), s"Unexpected failure: $error")
  }

  /** Rows (key, name, ts, partition) for the given ids; ids below 10 are in partition a, the others in b. */
  private def rows(ids: Range): Seq[(String, String, Long, String)] =
    ids.map(id => (id.toString, s"name-$id", id.toLong, if (id < 10) "a" else "b"))

  private def readRows(df: DataFrame): Seq[(String, String, Long, String)] =
    df.select("id", "name", "ts", "p").collect()
      .map(row => (row.getString(0), row.getString(1), row.getLong(2), row.getString(3)))
      .toSeq.sortBy(_._1.toInt)

  /** Writes the rows as one commit and returns its instant. */
  private def write(tableType: String, data: Seq[(String, String, Long, String)], operation: String,
                    extraOptions: Map[String, String] = Map.empty): HoodieInstant = {
    val sparkSession = spark
    import sparkSession.implicits._
    writeFrame(tableType, data.toDF("id", "name", "ts", "p"), operation, extraOptions)
  }

  private def writeFrame(tableType: String, data: DataFrame, operation: String, extraOptions: Map[String, String]): HoodieInstant = {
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

  /** Records the completed commits of the table in the table format, and returns them. */
  private def registerCommits(): HoodieTimeline = {
    val completed = HoodieTestUtils.createMetaClient(storageConf(), basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
    completed.getInstants.asScala.foreach(DeletionVectorTestTableFormat.commit)
    completed
  }

  /** Runs the function on the file slices of the latest completed commit. */
  private def withFileSystemView[T](read: HoodieTableFileSystemView => T): T = {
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
  private def baseFiles(partition: String): Seq[HoodieBaseFile] =
    withFileSystemView(view => view.getLatestBaseFiles(partition).iterator().asScala.toList)

  /** The base file of the only file group of a partition. */
  private def baseFile(partition: String): HoodieBaseFile = {
    val files = baseFiles(partition)
    assertEquals(1, files.size, s"Partition $partition has one file group")
    files.head
  }

  /** Deletes positions of the base file of a partition from the given commit on, and returns the keys deleted. */
  private def deletePositions(partition: String, from: HoodieInstant, positions: Set[Long]): Set[String] =
    deletePositionsOf(baseFile(partition), from, positions)

  /** Deletes positions of a base file from the given commit on, and returns the keys deleted. */
  private def deletePositionsOf(file: HoodieBaseFile, from: HoodieInstant, positions: Set[Long]): Set[String] = {
    // The rows of a file come back in file order, so a row's ordinal is its position in the file
    val keysInFileOrder = spark.read.parquet(file.getPath).select("_hoodie_record_key").collect().map(_.getString(0))
    DeletionVectorTestTableFormat.delete(file.getFileName, from, positions.map(Long.box).asJava)
    positions.map(position => keysInFileOrder(position.toInt))
  }

  /** The (key, name) of the rows of a base file; they come back in file order, so a row's ordinal is its position. */
  private def rowsInFileOrder(file: HoodieBaseFile): Seq[(String, String)] =
    spark.read.parquet(file.getPath).select("_hoodie_record_key", "name").collect().map(row => (row.getString(0), row.getString(1))).toSeq

  /** Per latest base file of partitions a and b, the positions of its rows other than the given live rows. */
  private def positionsOfRowsNotIn(live: Seq[(String, String, Long, String)]): Map[String, Set[Long]] = {
    val liveRows = live.map(row => (row._1, row._2)).toSet
    (baseFiles("a") ++ baseFiles("b")).flatMap { file =>
      val positions = rowsInFileOrder(file).zipWithIndex.collect { case (row, position) if !liveRows.contains(row) => position.toLong }.toSet
      if (positions.isEmpty) None else Some(file.getFileName -> positions)
    }.toMap
  }

  /** Per latest base file of partitions a and b, the positions its delete blocks delete. */
  private def deletedPositionsInLogs(): Map[String, Set[Long]] = withFileSystemView { view =>
    val metaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)
    Seq("a", "b").flatMap(partition => view.getLatestFileSlices(partition).iterator().asScala.toList).flatMap { slice =>
      val baseFile = slice.getBaseFile.get()
      val positions = slice.getLogFiles.iterator().asScala.flatMap { logFile =>
        val reader = HoodieLogFormat.newReader(metaClient, logFile, null)
        try {
          Iterator.continually(()).takeWhile(_ => reader.hasNext).map(_ => reader.next())
            .filter(_.getBlockType == HoodieLogBlockType.DELETE_BLOCK)
            .flatMap { block =>
              assertEquals(baseFile.getCommitTime, block.getBaseFileInstantTimeOfPositions)
              block.getRecordPositionList.asScala.map(Long.unbox)
            }.toList
        } finally {
          reader.close()
        }
      }.toSet
      if (positions.isEmpty) None else Some(baseFile.getFileName -> positions)
    }.toMap
  }
}
