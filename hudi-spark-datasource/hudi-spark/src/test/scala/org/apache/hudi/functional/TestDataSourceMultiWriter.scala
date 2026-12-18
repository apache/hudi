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

package org.apache.hudi.functional

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.DataSourceWriteOptions.{BULK_INSERT_OPERATION_OPT_VAL, INSERT_OPERATION_OPT_VAL, UPSERT_OPERATION_OPT_VAL}
import org.apache.hudi.client.transaction.{PreferWriterConflictResolutionStrategy, SimpleConcurrentFileWritesConflictResolutionStrategy}
import org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.model.{HoodieFailedWritesCleaningPolicy, WriteConcurrencyMode}
import org.apache.hudi.common.table.{HoodieTableConfig, TableSchemaResolver}
import org.apache.hudi.common.table.marker.MarkerType
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig, HoodieIndexConfig, HoodieLockConfig, HoodieWriteConfig}
import org.apache.hudi.core.transaction.lock.InProcessLockProvider
import org.apache.hudi.data.HoodieJavaRDD
import org.apache.hudi.exception.{HoodieEarlyConflictDetectionException, HoodieSchemaEvolutionConflictException, HoodieWriteConflictException}
import org.apache.hudi.functional.WriterGates.{awaitFailure, awaitGate, awaitSuccess, gateOpts, hasCause, release, startWriter, withWriters}
import org.apache.hudi.functional.WriteScenarioTestUtils.{completedActions, lastCommitStats, latestFileIds, latestFileSlices, rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords, Rec}
import org.apache.hudi.index.HoodieIndex
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, HoodieTableMetadataUtil}
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.marker.SimpleDirectMarkerBasedDetectionStrategy
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.types.StructType
import org.junit.jupiter.api.{AfterEach, BeforeEach, Disabled, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

import scala.collection.JavaConverters._
import scala.util.Try

/**
 * Concurrent datasource writers and table services under optimistic concurrency control, and the metadata table
 * indexes they keep. A writer is held at its pre-commit gate, after it writes its files and before it commits, while
 * the other writers or the table service run, so that every case fixes the order in which the writers start and commit.
 */
class TestDataSourceMultiWriter extends HoodieSparkClientTestBase {
  var spark: SparkSession = _

  @BeforeEach override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    initHoodieStorage()
    WriterGates.reset()
  }

  @AfterEach override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
    FileSystem.closeAll()
  }

  /**
   * Two writers update the same record: the writer that starts first and commits second fails with a write conflict,
   * with either lock provider and either conflict resolution strategy, and the table holds the update of the other one.
   */
  @ParameterizedTest
  @CsvSource(Array(
    "COPY_ON_WRITE,InProcess,PreferWriter", "COPY_ON_WRITE,FileSystem,Simple",
    "MERGE_ON_READ,InProcess,Simple", "MERGE_ON_READ,FileSystem,PreferWriter"))
  def testConcurrentUpdatesOfTheSameRecord(tableType: String, lockProvider: String, strategy: String): Unit = {
    val opts = occOpts(tableType, lockProvider, strategy)
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a"), rec("2", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)

    withWriters(1) { executor =>
      // the held writer carries the higher ordering value, so the table would show its update had it committed
      val first = startWriter(executor, basePath, "first")(
        writeRecords(spark, basePath, Seq(rec("1", 3, "p1", "first")), UPSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "first")))
      val firstInstant = awaitGate(basePath, "first", first)
      writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "second")), UPSERT_OPERATION_OPT_VAL, opts)
      release(basePath, "first")
      val failure = awaitFailure(first)
      assertTrue(hasCause(failure, classOf[HoodieWriteConflictException]), failure.toString)
      assertFalse(completedInstants(basePath).contains(firstInstant))
    }
    val action = commitAction(tableType)
    assertEquals(Seq(action, action), completedActions(basePath))
    assertEquals(Seq(tableRow("1", "p1", 2, "second"), tableRow("2", "p1", 1, "a")), snapshotRows(spark, basePath))
  }

  /**
   * With early conflict detection on direct markers, a writer that updates a file group another running writer has
   * written to fails before it commits, and the running writer commits.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testEarlyConflictDetection(tableType: String): Unit = {
    val opts = occOpts(tableType) ++ Map(
      HoodieWriteConfig.EARLY_CONFLICT_DETECTION_ENABLE.key -> "true",
      HoodieWriteConfig.EARLY_CONFLICT_DETECTION_STRATEGY_CLASS_NAME.key -> classOf[SimpleDirectMarkerBasedDetectionStrategy].getName)
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a"), rec("2", 1, "p1", "a")), INSERT_OPERATION_OPT_VAL, opts)

    withWriters(1) { executor =>
      val first = startWriter(executor, basePath, "first")(
        writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "first")), UPSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "first")))
      awaitGate(basePath, "first", first)
      val second = Try(writeRecords(spark, basePath, Seq(rec("1", 3, "p1", "second")), UPSERT_OPERATION_OPT_VAL, opts))
      assertTrue(second.failed.toOption.exists(hasCause(_, classOf[HoodieEarlyConflictDetectionException])), second.toString)
      release(basePath, "first")
      awaitSuccess(first)
    }
    val action = commitAction(tableType)
    assertEquals(Seq(action, action), completedActions(basePath))
    assertEquals(Seq(tableRow("1", "p1", 2, "first"), tableRow("2", "p1", 1, "a")), snapshotRows(spark, basePath))
  }

  /**
   * Writers of new records into distinct partitions all commit, also when each of them has written its files before
   * any of them commits.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,insert", "MERGE_ON_READ,insert", "COPY_ON_WRITE,bulk_insert"))
  def testConcurrentWritesToDistinctPartitions(tableType: String, operation: String): Unit = {
    // the pre-commit validator that holds a writer runs on the bulk insert without the row writer
    val opts = occOpts(tableType) + (DataSourceWriteOptions.ENABLE_ROW_WRITER.key -> "false")
    writeRecords(spark, basePath, Seq(rec("0", 1, "p0", "a")), INSERT_OPERATION_OPT_VAL, opts)

    val writers = Seq("w1", "w2", "w3")
    withWriters(writers.size) { executor =>
      val futures = writers.zipWithIndex.map { case (name, i) =>
        startWriter(executor, basePath, name)(
          writeRecords(spark, basePath, Seq(rec(s"${i + 1}", 1, s"p${i + 1}", name)), operation, opts ++ gateOpts(basePath, name)))
      }
      val instants = writers.zip(futures).map { case (name, future) => awaitGate(basePath, name, future) }
      assertEquals(instants.sorted, pendingInstants(basePath))
      writers.zip(futures).foreach { case (name, future) =>
        release(basePath, name)
        awaitSuccess(future)
      }
    }
    assertEquals(Seq.fill(4)(commitAction(tableType)), completedActions(basePath))
    assertEquals(Seq(tableRow("0", "p0", 1, "a"), tableRow("1", "p1", 1, "w1"), tableRow("2", "p2", 1, "w2"),
      tableRow("3", "p3", 1, "w3")), snapshotRows(spark, basePath))
  }

  /**
   * Clustering runs while an update of a clustered file group is written. With the simple strategy the clustering
   * commits and the update fails with a write conflict; with the strategy that prefers writers the clustering fails
   * and stays pending, and the update commits.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,Simple", "MERGE_ON_READ,PreferWriter"))
  def testWriteConcurrentWithClustering(tableType: String, strategy: String): Unit = {
    val opts = occOpts(tableType, strategy = strategy) + (HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("3", 1, "p1", "a3")), INSERT_OPERATION_OPT_VAL, opts)
    val fileIds = latestFileIds(basePath, "p1")
    assertEquals(2, fileIds.size)

    withWriters(1) { executor =>
      val writer = startWriter(executor, basePath, "writer")(
        writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "w")), UPSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "writer")))
      val writerInstant = awaitGate(basePath, "writer", writer)
      val clustering = Try(spark.sql(s"call run_clustering(path => '$basePath', options => '${procedureOptions(opts)}')").collect())
      release(basePath, "writer")
      if (strategy == "Simple") {
        assertTrue(clustering.isSuccess, clustering.toString)
        val failure = awaitFailure(writer)
        assertTrue(hasCause(failure, classOf[HoodieWriteConflictException]), failure.toString)
        assertFalse(completedInstants(basePath).contains(writerInstant))
      } else {
        assertTrue(clustering.failed.toOption.exists(hasCause(_, classOf[HoodieWriteConflictException])), clustering.toString)
        awaitSuccess(writer)
      }
    }
    val action = commitAction(tableType)
    if (strategy == "Simple") {
      assertEquals(Seq(action, action, "replacecommit"), completedActions(basePath))
      assertEquals(Map("p1" -> fileIds), lastCommitStats(basePath).partitionToReplacedFileIds)
      assertEquals(Seq(tableRow("1", "p1", 1, "a1"), tableRow("3", "p1", 1, "a3")), snapshotRows(spark, basePath))
    } else {
      assertEquals(Seq(action, action, action), completedActions(basePath))
      assertEquals(1, tableMetaClient(basePath).getActiveTimeline.filterPendingClusteringTimeline.countInstants)
      assertEquals(Seq(tableRow("1", "p1", 2, "w"), tableRow("3", "p1", 1, "a3")), snapshotRows(spark, basePath))
    }
  }

  /**
   * Compaction runs on a merge-on-read table while an update of the compacted file group is written. The commit of a
   * compaction does not resolve conflicts, and on this table version a compaction does not conflict with a concurrent
   * write, so both commit, and the update is read on top of the compacted base file.
   */
  @Test
  def testWriteConcurrentWithCompaction(): Unit = {
    writeConcurrentWithCompaction("Simple")
  }

  /** The same with the strategy that prefers writers, which must not fail a write the simple strategy commits. */
  @Disabled("The writer fails with a write conflict against the compaction that completed while it ran; it should commit, "
    + "as with the simple strategy, since a strategy that prefers writers over table services must not fail more writes")
  @Test
  def testWriteConcurrentWithCompactionPreferringWriters(): Unit = {
    writeConcurrentWithCompaction("PreferWriter")
  }

  private def writeConcurrentWithCompaction(strategy: String): Unit = {
    val opts = occOpts("MERGE_ON_READ", strategy = strategy)
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p1", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1")), UPSERT_OPERATION_OPT_VAL, opts)

    withWriters(1) { executor =>
      val writer = startWriter(executor, basePath, "writer")(
        writeRecords(spark, basePath, Seq(rec("2", 3, "p1", "w")), UPSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "writer")))
      awaitGate(basePath, "writer", writer)
      val compactionOpts = procedureOptions(opts + (HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
      spark.sql(s"call run_compaction(op => 'run', path => '$basePath', options => '$compactionOpts')").collect()
      assertEquals(Seq("deltacommit", "deltacommit", "commit"), completedActions(basePath))
      release(basePath, "writer")
      awaitSuccess(writer)
    }
    // the update started before the compaction was scheduled
    assertEquals(Seq("deltacommit", "deltacommit", "deltacommit", "commit"), completedActions(basePath))
    assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p1", 3, "w")), snapshotRows(spark, basePath))
  }

  /**
   * Two writers of distinct partitions, which may add a column, both write before either commits, and the one that
   * starts first commits first. The second fails with a schema conflict only when both evolve the schema, into
   * different schemas; otherwise it commits, and the table schema has the column one of them added.
   */
  @ParameterizedTest
  @CsvSource(Array("COPY_ON_WRITE,c1,,false", "MERGE_ON_READ,,c1,false", "MERGE_ON_READ,c1,c1,false", "COPY_ON_WRITE,c1,c2,true"))
  def testConcurrentSchemaEvolution(tableType: String, firstColumn: String, secondColumn: String, conflict: Boolean): Unit = {
    val opts = occOpts(tableType) + (HoodieWriteConfig.ENABLE_SCHEMA_CONFLICT_RESOLUTION.key -> "true")
    writeWithColumn(Seq(rec("1", 1, "p1", "a")), None, opts)

    withWriters(2) { executor =>
      val first = startWriter(executor, basePath, "first")(
        writeWithColumn(Seq(rec("2", 1, "p2", "first")), Option(firstColumn), opts ++ gateOpts(basePath, "first")))
      awaitGate(basePath, "first", first)
      val second = startWriter(executor, basePath, "second")(
        writeWithColumn(Seq(rec("3", 1, "p3", "second")), Option(secondColumn), opts ++ gateOpts(basePath, "second")))
      val secondInstant = awaitGate(basePath, "second", second)
      release(basePath, "first")
      awaitSuccess(first)
      release(basePath, "second")
      if (conflict) {
        val failure = awaitFailure(second)
        assertTrue(hasCause(failure, classOf[HoodieSchemaEvolutionConflictException]), failure.toString)
        assertTrue(failure.getMessage.contains("Detected incompatible concurrent schema evolution"), failure.getMessage)
        assertFalse(completedInstants(basePath).contains(secondInstant))
      } else {
        awaitSuccess(second)
      }
    }
    assertEquals(Seq("c1", "id", "part", "ts", "value"), tableFields())
    val expectedRows = Seq(tableRow("1", "p1", 1, "a"), tableRow("2", "p2", 1, "first")) ++
      (if (conflict) Seq.empty else Seq(tableRow("3", "p3", 1, "second")))
    assertEquals(expectedRows, snapshotRows(spark, basePath))
  }

  /**
   * A writer that starts first, adds a column and commits after another writer that keeps the schema: the schema
   * conflict check lets it commit with the added column, which the table schema then has.
   */
  @Disabled("The table schema lacks the added column, since it is taken from the commit with the latest requested "
    + "time rather than the latest completion; it should have the column the conflict check let the last commit add")
  @Test
  def testSchemaEvolvedByTheWriterThatCommitsLast(): Unit = {
    val opts = occOpts("MERGE_ON_READ") + (HoodieWriteConfig.ENABLE_SCHEMA_CONFLICT_RESOLUTION.key -> "true")
    writeWithColumn(Seq(rec("1", 1, "p1", "a")), None, opts)
    withWriters(1) { executor =>
      val evolving = startWriter(executor, basePath, "evolving")(
        writeWithColumn(Seq(rec("3", 1, "p3", "evolving")), Some("c1"), opts ++ gateOpts(basePath, "evolving")))
      awaitGate(basePath, "evolving", evolving)
      writeWithColumn(Seq(rec("2", 1, "p2", "keeping")), None, opts)
      release(basePath, "evolving")
      awaitSuccess(evolving)
    }
    assertEquals(Seq("c1", "id", "part", "ts", "value"), tableFields())
  }

  private def tableFields(): Seq[String] =
    new TableSchemaResolver(tableMetaClient(basePath)).getTableSchema(false).getFields.asScala
      .map(_.name).filterNot(_.startsWith("_hoodie")).sorted.toSeq

  /**
   * A write with inline clean that keeps one commit runs while an update of another partition is written on a
   * merge-on-read table with the record index, after a compaction and a later commit left an older file slice to clean:
   * the clean removes the files of that slice, both writes commit, and the record index locates every key.
   */
  @Test
  def testWriteConcurrentWithClean(): Unit = {
    val opts = occOpts("MERGE_ON_READ") ++ Map(
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
      HoodieCleanConfig.AUTO_CLEAN.key -> "false")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1"), rec("2", 1, "p2", "a2")), INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("2", 2, "p2", "b2")), UPSERT_OPERATION_OPT_VAL, opts)
    val compactedSlice = latestFileSlices(basePath, "p2")
    assertEquals(1, compactedSlice.size)
    val compactedFiles = (compactedSlice.head.getBaseFile.get.getFileName +:
      compactedSlice.head.getLogFiles.iterator.asScala.map(_.getFileName).toSeq).sorted
    val compactionOpts = procedureOptions(opts + (HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    spark.sql(s"call run_compaction(op => 'run', path => '$basePath', options => '$compactionOpts')").collect()
    writeRecords(spark, basePath, Seq(rec("2", 3, "p2", "c2")), UPSERT_OPERATION_OPT_VAL, opts)

    withWriters(1) { executor =>
      val writer = startWriter(executor, basePath, "writer")(writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "w")),
        UPSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "writer")))
      awaitGate(basePath, "writer", writer)
      writeRecords(spark, basePath, Seq(rec("2", 4, "p2", "d2")), UPSERT_OPERATION_OPT_VAL, opts ++ Map(
        HoodieCleanConfig.AUTO_CLEAN.key -> "true",
        HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key -> "1"))
      release(basePath, "writer")
      awaitSuccess(writer)
    }
    val timeline = tableMetaClient(basePath).getActiveTimeline
    assertEquals(Seq("deltacommit", "deltacommit", "commit", "deltacommit", "deltacommit", "deltacommit"), completedActions(basePath))
    val cleans = timeline.getCleanerTimeline.filterCompletedInstants.getInstants.asScala
    assertEquals(1, cleans.size)
    val deleted = timeline.readCleanMetadata(cleans.head).getPartitionMetadata.asScala.map { case (partition, metadata) =>
      partition -> metadata.getSuccessDeleteFiles.asScala.map(new StoragePath(_).getName).toSeq.sorted
    }.filter(_._2.nonEmpty).toMap
    assertEquals(Map("p2" -> compactedFiles), deleted)
    assertEquals(Seq(tableRow("1", "p1", 2, "w"), tableRow("2", "p2", 4, "d2")), snapshotRows(spark, basePath))
    assertEquals(Map("1" -> "p1", "2" -> "p2"), metadataIndexes(Seq("1", "2"), Seq.empty)._1)
  }

  /**
   * Under non-blocking concurrency control a bucket has the same file id in every partition. A bulk insert into each of
   * two partitions and an upsert of both keep the record index and the secondary index keyed by partition and file id.
   */
  @Test
  def testRecordAndSecondaryIndexWithTheSameBucketFileIdInTwoPartitions(): Unit = {
    val opts = scenarioOpts("MERGE_ON_READ") ++ indexOpts ++ Map(
      // non-blocking concurrency control checks the table type of the write config
      HoodieTableConfig.TYPE.key -> "MERGE_ON_READ",
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.BUCKET.name,
      HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> "1",
      HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL.name,
      HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> HoodieFailedWritesCleaningPolicy.LAZY.name,
      HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key -> classOf[InProcessLockProvider].getName)
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), BULK_INSERT_OPERATION_OPT_VAL, opts)
    writeRecords(spark, basePath, Seq(rec("2", 1, "p2", "a2")), BULK_INSERT_OPERATION_OPT_VAL, opts)
    assertEquals(1, (latestFileIds(basePath, "p1") ++ latestFileIds(basePath, "p2")).size)
    val values = Seq("a1", "a2", "b1", "b2")
    assertEquals((Map("1" -> "p1", "2" -> "p2"), Map("a1" -> "1", "a2" -> "2")), metadataIndexes(Seq("1", "2"), values))

    writeRecords(spark, basePath, Seq(rec("1", 2, "p1", "b1"), rec("2", 2, "p2", "b2")), UPSERT_OPERATION_OPT_VAL, opts)
    assertEquals((Map("1" -> "p1", "2" -> "p2"), Map("b1" -> "1", "b2" -> "2")), metadataIndexes(Seq("1", "2"), values))
    assertEquals(Seq(tableRow("1", "p1", 2, "b1"), tableRow("2", "p2", 2, "b2")), snapshotRows(spark, basePath))
  }

  /** The first write of a table with a secondary index, when the metadata table builds the index from the commit metadata. */
  @Disabled("The first write with a secondary index and streaming writes to the metadata table off fails with a "
    + "NullPointerException: the index reads the written files with the schema of the commit metadata, which lacks the "
    + "meta fields; it should read them with the table schema and meta fields, commit and index the record")
  @Test
  def testSecondaryIndexOfTheFirstWriteFromCommitMetadata(): Unit = {
    val opts = scenarioOpts("COPY_ON_WRITE") ++ indexOpts + (HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> "false")
    writeRecords(spark, basePath, Seq(rec("1", 1, "p1", "a1")), INSERT_OPERATION_OPT_VAL, opts)
    assertEquals((Map("1" -> "p1"), Map("a1" -> "1")), metadataIndexes(Seq("1"), Seq("a1")))
  }

  /** The record index and a secondary index on the value column. */
  private val indexOpts: Map[String, String] = Map(
    HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
    HoodieMetadataConfig.SECONDARY_INDEX_ENABLE_PROP.key -> "true",
    HoodieMetadataConfig.SECONDARY_INDEX_NAME.key -> "idx_value",
    HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "value")

  /** The partition the record index holds for each key, and the record key the secondary index holds for each value. */
  private def metadataIndexes(keys: Seq[String], values: Seq[String]): (Map[String, String], Map[String, String]) = {
    val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).withEnableGlobalRecordLevelIndex(true).build()
    val metadata = new HoodieBackedTableMetadata(context, storage, metadataConfig, basePath, true)
    try {
      val keyToPartition = metadata.readRecordIndexLocationsWithKeys(HoodieJavaRDD.of(jsc.parallelize(keys.asJava, 1)))
        .collectAsList().asScala.map(pair => pair.getKey -> pair.getValue.getPartitionPath).toMap
      val valueToKey = if (values.isEmpty) Map.empty[String, String] else {
        val indexPartition = tableMetaClient(basePath).getIndexMetadata.get.getIndexDefinitions.keySet.asScala
          .find(_.startsWith(HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX_PREFIX)).get
        metadata.readSecondaryIndexDataTableRecordKeysWithKeys(HoodieJavaRDD.of(jsc.parallelize(values.asJava, 1)), indexPartition)
          .collectAsList().asScala.map(pair => pair.getKey -> pair.getValue).toMap
      }
      (keyToPartition, valueToKey)
    } finally {
      metadata.close()
    }
  }

  private def occOpts(tableType: String, lockProvider: String = "InProcess", strategy: String = "Simple"): Map[String, String] =
    scenarioOpts(tableType) ++ concurrencyOpts(lockProvider, strategy)

  /** The concurrency settings of every writer and table service of a table. */
  private def concurrencyOpts(lockProvider: String, strategy: String): Map[String, String] = Map(
    HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL.name,
    HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> HoodieFailedWritesCleaningPolicy.LAZY.name,
    HoodieWriteConfig.MARKERS_TYPE.key -> MarkerType.DIRECT.name,
    HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key -> (lockProvider match {
      case "InProcess" => classOf[InProcessLockProvider].getName
      case "FileSystem" => classOf[FileSystemBasedLockProvider].getName
    }),
    HoodieLockConfig.WRITE_CONFLICT_RESOLUTION_STRATEGY_CLASS_NAME.key -> (strategy match {
      case "Simple" => classOf[SimpleConcurrentFileWritesConflictResolutionStrategy].getName
      case "PreferWriter" => classOf[PreferWriterConflictResolutionStrategy].getName
    }))

  /** The options of a table service procedure: the concurrency settings and table service triggers of the writers. */
  private def procedureOptions(opts: Map[String, String]): String = {
    val keys = concurrencyOpts("InProcess", "Simple").keySet + HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key
    opts.filter { case (k, _) => keys.contains(k) }.map { case (k, v) => s"$k=$v" }.toSeq.sorted.mkString(",")
  }

  private def writeWithColumn(records: Seq[Rec], column: Option[String], opts: Map[String, String]): Unit = {
    val df = spark.createDataFrame(spark.sparkContext.parallelize(records, 1))
    val withColumn = column.map(c => df.withColumn(c, lit(s"$c-value"))).getOrElse(df)
    // every write has the same nullable columns, so only an added column evolves the schema
    spark.createDataFrame(withColumn.rdd, StructType(withColumn.schema.map(_.copy(nullable = true))))
      .write.format("hudi").options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Append)
      .save(basePath)
  }

  private def commitAction(tableType: String): String = if (tableType == "COPY_ON_WRITE") "commit" else "deltacommit"

  private def completedInstants(basePath: String): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants.asScala
      .map(_.requestedTime).toSeq

  private def pendingInstants(basePath: String): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterInflightsAndRequested.getInstants.asScala
      .map(_.requestedTime).toSeq.sorted
}
