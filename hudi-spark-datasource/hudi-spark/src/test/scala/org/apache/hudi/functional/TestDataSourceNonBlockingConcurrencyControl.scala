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

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions}
import org.apache.hudi.DataSourceWriteOptions.{BULK_INSERT_OPERATION_OPT_VAL, INSERT_OPERATION_OPT_VAL, UPSERT_OPERATION_OPT_VAL}
import org.apache.hudi.client.transaction.BucketIndexConcurrentFileWritesConflictResolutionStrategy
import org.apache.hudi.common.model.{HoodieFailedWritesCleaningPolicy, HoodieTableType, PartialUpdateAvroPayload, WriteConcurrencyMode}
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.marker.MarkerType
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig, HoodieIndexConfig, HoodieLockConfig, HoodieWriteConfig}
import org.apache.hudi.core.transaction.lock.InProcessLockProvider
import org.apache.hudi.exception.HoodieWriteConflictException
import org.apache.hudi.functional.WriterGates.{awaitFailure, awaitGate, awaitSuccess, gateOpts, hasCause, release, startWriter, withWriters}
import org.apache.hudi.functional.WriteScenarioTestUtils.{completedActions, latestFileSlices, tableMetaClient}
import org.apache.hudi.index.HoodieIndex
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

import scala.collection.JavaConverters._

/**
 * Concurrent datasource writers of a merge-on-read table with a bucket index of one bucket under non-blocking
 * concurrency control, so that every write goes to the same file group. A writer is held at its pre-commit gate,
 * after it writes its files and before it commits, so that every case fixes the order in which the writers start and
 * commit.
 */
class TestDataSourceNonBlockingConcurrencyControl extends HoodieSparkClientTestBase {

  import TestDataSourceNonBlockingConcurrencyControl._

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
   * Two inserts of the same key, each with the columns the other one lacks, both write log files before either
   * commits, and both commit. Compaction merges them into one record with the columns of both.
   */
  @Test
  def testConcurrentInsertsOfAKeyMergePartialUpdates(): Unit = {
    val opts = nbccOpts(partialUpdate = true)
    withWriters(2) { executor =>
      val first = startWriter(executor, basePath, "first")(
        writePeople(Seq(Person("id1", "Danny", None, 1, "par1")), INSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "first")))
      awaitGate(basePath, "first", first)
      val second = startWriter(executor, basePath, "second")(
        writePeople(Seq(Person("id1", null, Some(23), 2, "par1")), INSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "second")))
      awaitGate(basePath, "second", second)
      release(basePath, "first")
      awaitSuccess(first)
      release(basePath, "second")
      awaitSuccess(second)
    }
    val slices = latestFileSlices(basePath, "par1")
    assertEquals(1, slices.size)
    assertFalse(slices.head.getBaseFile.isPresent)

    runCompaction()
    assertEquals(Seq("deltacommit", "deltacommit", "commit"), completedActions(basePath))
    val merged = Seq(Person("id1", "Danny", Some(23), 2, "par1"))
    assertEquals(merged, readPeople(readOptimized = true))
    assertEquals(merged, readPeople())
  }

  /**
   * A compaction plan scheduled while an insert is written leaves out that insert and an insert that commits after the
   * plan, and compacts the insert that committed before it. The pending insert commits after the compaction, and a
   * snapshot read merges it.
   */
  @Test
  def testCompactionScheduledWhileAnInsertIsPending(): Unit = {
    val opts = nbccOpts(partialUpdate = true)
    writePeople(Seq(Person("id1", "Danny", None, 1, "par1")), INSERT_OPERATION_OPT_VAL, opts)
    withWriters(1) { executor =>
      val pending = startWriter(executor, basePath, "pending")(
        writePeople(Seq(Person("id1", null, Some(23), 2, "par1")), INSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "pending")))
      awaitGate(basePath, "pending", pending)
      spark.sql(s"call run_compaction(op => 'schedule', path => '$basePath', options => '$procedureOptions')").collect()
      writePeople(Seq(Person("id3", "Julian", Some(53), 4, "par1")), INSERT_OPERATION_OPT_VAL, opts)
      spark.sql(s"call run_compaction(op => 'execute', path => '$basePath', options => '$procedureOptions')").collect()
      assertEquals(Seq(Person("id1", "Danny", None, 1, "par1")), readPeople(readOptimized = true))
      release(basePath, "pending")
      awaitSuccess(pending)
    }
    assertEquals(Seq("deltacommit", "deltacommit", "commit", "deltacommit"), completedActions(basePath))
    assertEquals(Seq(Person("id1", "Danny", Some(23), 2, "par1"), Person("id3", "Julian", Some(53), 4, "par1")), readPeople())
  }

  /**
   * An insert and an upsert that both write before either commits add a log file each to the one file group of the
   * bucket, on top of the base file of an earlier bulk insert if there is one, and never open another file group.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testConcurrentWritesAppendToTheFileGroupOfTheBucket(bulkInsertFirst: Boolean): Unit = {
    val opts = nbccOpts(partialUpdate = false)
    if (bulkInsertFirst) {
      writePeople(Seq(Person("id0", "Danny", Some(0), 0, "par1")), BULK_INSERT_OPERATION_OPT_VAL, opts)
    }
    val (insertInstant, upsertInstant) = withWriters(2) { executor =>
      val insert = startWriter(executor, basePath, "insert")(
        writePeople(Seq(Person("id1", "Danny", Some(22), 1, "par1")), INSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "insert")))
      val insertInstant = awaitGate(basePath, "insert", insert)
      val upsert = startWriter(executor, basePath, "upsert")(
        writePeople(Seq(Person("id1", "Danny", Some(23), 2, "par1")), UPSERT_OPERATION_OPT_VAL, opts ++ gateOpts(basePath, "upsert")))
      val upsertInstant = awaitGate(basePath, "upsert", upsert)
      release(basePath, "insert")
      awaitSuccess(insert)
      release(basePath, "upsert")
      awaitSuccess(upsert)
      (insertInstant, upsertInstant)
    }
    val slices = latestFileSlices(basePath, "par1")
    assertEquals(1, slices.size)
    assertEquals(bulkInsertFirst, slices.head.getBaseFile.isPresent)
    assertEquals(Set(insertInstant, upsertInstant), slices.head.getLogFiles.iterator.asScala.map(_.getDeltaCommitTime).toSet)
    // the two writes overlap: each one completes after the other one starts
    val completionTimes = tableMetaClient(basePath).getActiveTimeline.filterCompletedInstants.getInstants.asScala
      .map(i => i.requestedTime -> i.getCompletionTime).toMap
    assertTrue(completionTimes(insertInstant) > upsertInstant, s"$insertInstant, $upsertInstant: $completionTimes")
    assertTrue(completionTimes(upsertInstant) > insertInstant, s"$insertInstant, $upsertInstant: $completionTimes")
    val expected = (if (bulkInsertFirst) Seq(Person("id0", "Danny", Some(0), 0, "par1")) else Seq.empty) :+
      Person("id1", "Danny", Some(23), 2, "par1")
    assertEquals(expected, readPeople())
  }

  /**
   * A bulk insert and an insert of the same key into the one file group of the bucket. The bulk insert fails with a
   * write conflict when it commits after an insert that ran concurrently with it committed; in every other order both
   * commit and a read merges them.
   */
  @ParameterizedTest
  @CsvSource(Array(
    // the writer that starts first, whether the two overlap, whether the first one commits first, whether the bulk
    // insert fails
    "insert,false,true,false", "insert,true,true,true", "bulk_insert,true,false,true", "insert,true,false,false",
    "bulk_insert,true,true,false", "bulk_insert,false,true,false"))
  def testConcurrentBulkInsertAndInsert(firstOperation: String, overlap: Boolean, firstCommitsFirst: Boolean,
                                        bulkInsertFails: Boolean): Unit = {
    // the pre-commit validator that holds a writer runs on the bulk insert without the row writer
    val opts = nbccOpts(partialUpdate = true) + (DataSourceWriteOptions.ENABLE_ROW_WRITER.key -> "false")
    val secondOperation = if (firstOperation == INSERT_OPERATION_OPT_VAL) BULK_INSERT_OPERATION_OPT_VAL else INSERT_OPERATION_OPT_VAL
    val records = Map(
      INSERT_OPERATION_OPT_VAL -> Person("id1", "Danny", None, 1, "par1"),
      BULK_INSERT_OPERATION_OPT_VAL -> Person("id1", null, Some(23), 2, "par1"))
    if (!overlap) {
      writePeople(Seq(records(firstOperation)), firstOperation, opts)
      writePeople(Seq(records(secondOperation)), secondOperation, opts)
    } else {
      withWriters(2) { executor =>
        val writers = Seq(firstOperation, secondOperation).map { operation =>
          val writer = startWriter(executor, basePath, operation)(
            writePeople(Seq(records(operation)), operation, opts ++ gateOpts(basePath, operation)))
          awaitGate(basePath, operation, writer)
          operation -> writer
        }.toMap
        val commitOrder = if (firstCommitsFirst) Seq(firstOperation, secondOperation) else Seq(secondOperation, firstOperation)
        commitOrder.foreach { operation =>
          release(basePath, operation)
          if (operation == BULK_INSERT_OPERATION_OPT_VAL && bulkInsertFails) {
            val failure = awaitFailure(writers(operation))
            assertTrue(hasCause(failure, classOf[HoodieWriteConflictException]), failure.toString)
          } else {
            awaitSuccess(writers(operation))
          }
        }
      }
    }
    if (bulkInsertFails) {
      assertEquals(Seq("deltacommit"), completedActions(basePath))
      assertEquals(Seq(records(INSERT_OPERATION_OPT_VAL)), readPeople())
    } else {
      assertEquals(Seq("deltacommit", "deltacommit"), completedActions(basePath))
      assertEquals(Seq(Person("id1", "Danny", Some(23), 2, "par1")), readPeople())
    }
  }

  private def nbccOpts(partialUpdate: Boolean): Map[String, String] = Map(
    HoodieWriteConfig.TBL_NAME.key -> "nbcc",
    DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
    // non-blocking concurrency control checks the table type of the write config
    HoodieTableConfig.TYPE.key -> HoodieTableType.MERGE_ON_READ.name,
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "part",
    HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
    HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.BUCKET.name,
    HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> "1",
    HoodieCompactionConfig.INLINE_COMPACT.key -> "false",
    HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1",
    "hoodie.insert.shuffle.parallelism" -> "2",
    "hoodie.upsert.shuffle.parallelism" -> "2",
    "hoodie.bulkinsert.shuffle.parallelism" -> "2") ++ concurrencyOpts ++
    (if (partialUpdate) {
      Map(HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key -> classOf[PartialUpdateAvroPayload].getName)
    } else {
      Map.empty[String, String]
    })

  /** The concurrency settings of every writer and table service of the table. */
  private val concurrencyOpts: Map[String, String] = Map(
    HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL.name,
    HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key -> HoodieFailedWritesCleaningPolicy.LAZY.name,
    HoodieWriteConfig.MARKERS_TYPE.key -> MarkerType.DIRECT.name,
    HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key -> classOf[InProcessLockProvider].getName,
    HoodieLockConfig.WRITE_CONFLICT_RESOLUTION_STRATEGY_CLASS_NAME.key -> classOf[BucketIndexConcurrentFileWritesConflictResolutionStrategy].getName)

  /** The options of a table service procedure: the concurrency settings, the index and the compaction trigger. */
  private val procedureOptions: String =
    (concurrencyOpts ++ Map(
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.BUCKET.name,
      HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> "1",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
      HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
      .map { case (k, v) => s"$k=$v" }.toSeq.sorted.mkString(",")

  private def runCompaction(): Unit =
    spark.sql(s"call run_compaction(op => 'run', path => '$basePath', options => '$procedureOptions')").collect()

  private def writePeople(people: Seq[Person], operation: String, opts: Map[String, String]): Unit =
    spark.createDataFrame(spark.sparkContext.parallelize(people, 2)).write.format("hudi")
      .options(opts)
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .mode(SaveMode.Append)
      .save(basePath)

  /** Rows of a snapshot or read-optimized read, sorted. */
  private def readPeople(readOptimized: Boolean = false): Seq[Person] = {
    val queryType = if (readOptimized) DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL else DataSourceReadOptions.QUERY_TYPE_SNAPSHOT_OPT_VAL
    spark.read.format("hudi").option(DataSourceReadOptions.QUERY_TYPE.key, queryType).load(basePath)
      .select("id", "name", "age", "ts", "part").collect()
      .map(r => Person(r.getString(0), r.getString(1), if (r.isNullAt(2)) None else Some(r.getInt(2)), r.getLong(3), r.getString(4)))
      .toSeq.sortBy(_.id)
  }
}

object TestDataSourceNonBlockingConcurrencyControl {
  case class Person(id: String, name: String, age: Option[Int], ts: Long, part: String)
}
