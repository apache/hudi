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

import org.apache.hudi.DataSourceWriteOptions.RECORDKEY_FIELD
import org.apache.hudi.client.{SparkRDDWriteClient, WriteStatus}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{EmptyHoodieRecordPayload, HoodieCommitMetadata, HoodieDeltaWriteStat, HoodieKey, HoodieWriteStat, WriteOperationType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieException
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.action.DeletionVectorCommits
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness.getSparkSqlConf

import org.apache.spark.SparkConf
import org.apache.spark.api.java.JavaRDD
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

import scala.collection.JavaConverters._

/**
 * Writes that store their deletes as deletion vectors, from the write to the commit, its cleanup and its rollback.
 */
class TestDeletionVectorWrite extends SparkClientFunctionalTestHarness with DeletionVectorTables {

  private val tableName = "dv_write_test"
  private val modeOptions = Map(
    HoodieWriteConfig.RECORD_MERGE_MODE.key -> "COMMIT_TIME_ORDERING",
    HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "true")

  override def conf: SparkConf = conf(getSparkSqlConf)

  @BeforeEach
  def setUpFormat(): Unit = {
    assumeParquetRowIndex()
    DeletionVectorTestTableFormat.clear()
  }

  @AfterEach
  def clearFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
    spark.sql(s"drop table if exists $tableName")
  }

  /**
   * Upserts and deletes leave no log file. The second write merges the deletion vector of the first, and the rows survive
   * a compaction that applies it.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testUpsertAndDelete(metadataTable: Boolean): Unit = {
    val options = modeOptions + (HoodieMetadataConfig.ENABLE.key -> metadataTable.toString)
    val insert = createTable(options)
    val file = baseFile("a")

    val updated = Seq(("1", "updated", 1L, "a"), ("12", "updated", 1L, "b"))
    val upsert = write("MERGE_ON_READ", updated, "upsert", options)
    assertEquals(insert.requestedTime, DeletionVectorTestTableFormat.committedStateIds().get(upsert.requestedTime))
    val delete = write("MERGE_ON_READ", Seq(("2", "", 0L, "a"), ("1", "", 0L, "a")), "delete", options)
    assertEquals(upsert.requestedTime, DeletionVectorTestTableFormat.committedStateIds().get(delete.requestedTime))

    val expected = (rows(0 until 20).filterNot(row => Set("1", "2", "12").contains(row._1)) :+ updated.last).sortBy(_._1.toInt)
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(Seq(), logFiles())
    // The delete found the live copy of key 1 in the file group of its update, and key 2 in the first file
    val stats = registerCommits().readCommitMetadata(delete).getWriteStats.asScala.filter(_.getNumDeletes > 0)
    assertEquals(2L, stats.map(_.getNumDeletes.longValue).sum)
    assertTrue(stats.forall(_.getPath == null), stats.toString)
    assertTrue(stats.exists(_.getFileId == file.getFileId), stats.toString)

    compact()
    val compacted = baseFiles("a").find(_.getFileId == file.getFileId).get
    assertTrue(compacted.getCommitTime > delete.requestedTime, "The compaction must rewrite the file with a deletion vector")
    assertEquals(expected, readRows(spark.read.format("hudi").load(basePath)))
  }

  /**
   * A deletion vector does not delete a row in a log file, which a table can have from before it enabled them, so a
   * write to its file group is refused until a compaction, while another file group takes writes.
   */
  @ParameterizedTest
  @CsvSource(Array("upsert,false", "delete,false", "upsert,true"))
  def testRefusesFileGroupWithLogFiles(operation: String, changeDataCapture: Boolean): Unit = {
    write("MERGE_ON_READ", rows(0 until 20), "insert", modeOptions + (HoodieTableConfig.CDC_ENABLED.key -> changeDataCapture.toString))
    val logged = ("1", "logged", 1L, "a")
    write("MERGE_ON_READ", Seq(logged), "upsert", modeOptions + (HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "false"))
    assertEquals(1, logFiles().size)
    enableDeletionVectors()

    val incoming = Seq(("1", "new", 2L, "a"))
    write("MERGE_ON_READ", Seq(("12", "", 0L, "b")), "delete", modeOptions)
    val completed = registerCommits().countInstants()
    assertRefused(() => write("MERGE_ON_READ", incoming, operation, modeOptions), "compact the table on its own with Spark")
    assertEquals(completed, registerCommits().countInstants())
    val others = rows(0 until 20).filterNot(row => Set("1", "12").contains(row._1))
    assertEquals((others :+ logged).sortBy(_._1.toInt), readRows(spark.read.format("hudi").load(basePath)))

    // What the refusal asks for
    withClient(client => client.rollback(newMetaClient().getActiveTimeline.filterInflightsAndRequested().lastInstant().get().requestedTime))
    compact()
    val compactedSlice = withFileSystemView(_.getLatestFileSlices("a").iterator().next())
    assertEquals(changeDataCapture, compactedSlice.getLogFiles.iterator().asScala.exists(_.isCDC))
    write("MERGE_ON_READ", incoming, operation, modeOptions)
    assertEquals((others ++ (if (operation == "upsert") incoming else Seq())).sortBy(_._1.toInt), readRows(spark.read.format("hudi").load(basePath)))
  }

  /** MERGE INTO deletes, updates and inserts, and leaves the rows that match but that no clause accepts. */
  @Test
  def testMergeInto(): Unit = {
    createTable()
    spark.sql(s"create table $tableName using hudi location '$basePath'")
    withModeConf {
      spark.sql(
        s"""
           |merge into $tableName t
           |using (select '1' as id, 'x' as name, 0L as ts, 'a' as p, 'del' as op
           |  union all select '2', 'merged', 5L, 'a', 'upd'
           |  union all select '3', 'ignored', 5L, 'a', 'none'
           |  union all select '30', 'inserted', 5L, 'b', 'ins') s
           |on t.id = s.id
           |when matched and s.op = 'del' then delete
           |when matched and s.op = 'upd' then update set id = s.id, name = s.name, ts = s.ts, p = s.p
           |when not matched and s.op = 'ins' then insert (id, name, ts, p) values (s.id, s.name, s.ts, s.p)
         """.stripMargin)
    }
    val expected = rows(0 until 20).filterNot(row => Set("1", "2").contains(row._1)) ++
      Seq(("2", "merged", 5L, "a"), ("30", "inserted", 5L, "b"))
    assertEquals(expected.sortBy(_._1.toInt), readRows(spark.read.format("hudi").load(basePath)))
    assertEquals(Seq(), logFiles())
  }

  /** Before the commit completes, the files that failed or duplicate task attempts left are deleted, and only those. */
  @Test
  def testCommitDeletesFilesOfOtherAttempts(): Unit = {
    createTable()
    withClient { client =>
      val instantTime = client.startCommit()
      val statuses = deleteKeys(client, instantTime, "1")
      val written = dvFiles(instantTime)
      assertEquals(1, written.size)
      val folder = DeletionVectorCommits.getFolder(newMetaClient(), instantTime)
      // The name of another attempt can start with the name of the committed one
      Seq(written.head + "1", written.head + "1.dv", "other-file-group_0-1-1").foreach(name =>
        newMetaClient().getStorage.create(new StoragePath(folder, name)).close())
      assertEquals(4, dvFiles(instantTime).size)
      assertTrue(client.commit(instantTime, statuses))
      assertEquals(written, dvFiles(instantTime))
    }
    assertEquals(rows(0 until 20).filterNot(_._1 == "1"), readRows(spark.read.format("hudi").load(basePath)))
  }

  /** A file keeps its place when the table format adds an extension, also in a file group whose id has dots. */
  @Test
  def testKeepsListedFilesWithAnExtension(): Unit = {
    createTable()
    val metaClient = newMetaClient()
    val folder = DeletionVectorCommits.getFolder(metaClient, "001")
    val names = Seq("data.parquet_0-1-2.dv", "data.parquet_0-1-23.dv", "data_0-1-2.dv", "group_0-1-2.x_y.dv")
    names.foreach(name => metaClient.getStorage.create(new StoragePath(folder, name)).close())
    val stats = Seq("data.parquet_0-1-2", "group_0-1-2").map { name =>
      val stat = new HoodieDeltaWriteStat
      stat.setDeletionVectorFile(new StoragePath(folder, name).toString)
      stat
    }
    DeletionVectorCommits.deleteUnlistedFiles(metaClient, "001", stats.asJava.asInstanceOf[java.util.List[HoodieWriteStat]])
    assertEquals(Seq("data.parquet_0-1-2.dv", "group_0-1-2.x_y.dv"), dvFiles("001"))
  }

  /** Rolling back an instant that did not complete deletes its files; the table format gives the rows of a completed one back. */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testRollback(completed: Boolean): Unit = {
    createTable()
    withClient { client =>
      val instantTime = client.startCommit()
      val statuses = deleteKeys(client, instantTime, "1")
      if (completed) {
        client.commit(instantTime, statuses)
        assertEquals(19, spark.read.format("hudi").load(basePath).count())
      }
      assertEquals(1, dvFiles(instantTime).size)
      assertTrue(client.rollback(instantTime))
      assertEquals(if (completed) 1 else 0, dvFiles(instantTime).size)
    }
    assertEquals(rows(0 until 20), readRows(spark.read.format("hudi").load(basePath)))
  }

  /** The table format rejects a commit that replaces a deletion vector another commit wrote after the write resolved it. */
  @Test
  def testConflictingDeletionVectorFailsTheCommit(): Unit = {
    val insert = createTable()
    val file = baseFile("a")
    withClient { client =>
      val instantTime = client.startCommit()
      val statuses = deleteKeys(client, instantTime, "1")
      val later = HoodieTestUtils.INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, insert.getAction, insert.requestedTime, "99990101000000000")
      DeletionVectorTestTableFormat.delete(file.getFileName, later, Set(Long.box(5L)).asJava)
      assertRefused(() => client.commit(instantTime, statuses), "gained a deletion vector", classOf[HoodieException])
      assertFalse(registerCommits().containsInstant(instantTime))
    }
  }

  /** Without the write mode, or with an index that would miss the deletes, a write fails and commits nothing. */
  @ParameterizedTest
  @CsvSource(Array("upsert,false,false", "delete,false,false", "insert,false,false", "upsert,true,true", "delete,true,true"))
  def testRefusedWrites(operation: String, mode: Boolean, recordIndex: Boolean): Unit = {
    createTable()
    val options = modeOptions ++ Map(HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> mode.toString) ++
      (if (recordIndex) Map(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true") else Map.empty)
    val before = registerCommits().countInstants()
    assertRefused(() => write("MERGE_ON_READ", Seq(("1", "updated", 1L, "a")), operation, options),
      if (recordIndex) "record level or secondary index" else HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key)
    assertEquals(before, registerCommits().countInstants())
    // The refused write did not build its index, so the next write without it goes through
    assertFalse(newMetaClient().getTableConfig.getMetadataPartitions.contains("record_index"))
    write("MERGE_ON_READ", Seq(("1", "updated", 1L, "a")), "upsert", modeOptions)
  }

  /** An index of the table counts also when the write does not enable it, while inserts delete nothing from an index. */
  @ParameterizedTest
  @CsvSource(Array("record_index,false", "secondary_index_name,false", "secondary_index_name,true", "column_stats,false"))
  def testIndexesOfTheTable(partition: String, inflight: Boolean): Unit = {
    createTable()
    val metaClient = newMetaClient()
    metaClient.getTableConfig.setValue(
      if (inflight) HoodieTableConfig.TABLE_METADATA_PARTITIONS_INFLIGHT else HoodieTableConfig.TABLE_METADATA_PARTITIONS, partition)
    val config = HoodieWriteConfig.newBuilder().withPath(basePath).withProps(modeOptions.asJava).build()
    DeletionVectorCommits.checkWriteSupported(config, metaClient, WriteOperationType.INSERT)
    val delete = () => DeletionVectorCommits.checkWriteSupported(config, metaClient, WriteOperationType.DELETE)
    if (partition == "column_stats") {
      delete()
      DeletionVectorCommits.checkWriteSupported(config, metaClient, WriteOperationType.BULK_INSERT)
      // With a bucket index it can append to the log files of existing buckets
      val bucketOptions = Map(HoodieIndexConfig.INDEX_TYPE.key -> "BUCKET", RECORDKEY_FIELD.key -> "id")
      val bucketed = HoodieWriteConfig.newBuilder().withPath(basePath).withProps((modeOptions ++ bucketOptions).asJava).build()
      Seq(WriteOperationType.BULK_INSERT, WriteOperationType.BULK_INSERT_PREPPED).foreach(operation =>
        assertRefused(() => DeletionVectorCommits.checkWriteSupported(bucketed, metaClient, operation), "with a bucket index"))
      // The write enables an index the table does not have yet
      Seq(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP, HoodieMetadataConfig.RECORD_LEVEL_INDEX_ENABLE_PROP).foreach { index =>
        val indexed = HoodieWriteConfig.newBuilder().withPath(basePath).withProps((modeOptions + (index.key -> "true")).asJava).build()
        assertRefused(() => DeletionVectorCommits.checkWriteSupported(indexed, metaClient, WriteOperationType.DELETE), "record level or secondary index")
      }
    } else {
      assertRefused(delete, "record level or secondary index")
    }
  }

  /** A commit fails when the deletion vectors of its deletes are lost, or when a data file has two. */
  @Test
  def testRefusedCommits(): Unit = {
    createTable()
    withClient { client =>
      val instantTime = client.startCommit()
      val stat = deleteKeys(client, instantTime, "1").collect().get(0).getStat.asInstanceOf[HoodieDeltaWriteStat]
      val metaClient = newMetaClient()

      def prepare(stats: HoodieDeltaWriteStat*): Unit = {
        val metadata = new HoodieCommitMetadata
        stats.foreach(metadata.addWriteStat("a", _))
        DeletionVectorCommits.prepareCommit(metaClient, metadata, instantTime)
      }

      prepare(stat)
      assertRefused(() => prepare(stat, stat), "two deletion vectors", classOf[HoodieException])
      val otherState = stat.copy()
      otherState.setDeletionVectorStateId("other")
      otherState.getDeletionVectors.add(new DeletionVectorTestTableFormat.WriteResult("other-file", stat.getDeletionVectors.get(0).ref, 1L))
      assertRefused(() => prepare(stat, otherState), "different states", classOf[HoodieException])
      val lost = stat.copy()
      lost.setNumDeletes(1L)
      assertRefused(() => prepare(lost), "lost the deletion vectors", classOf[HoodieException])
    }
  }

  private def createTable(options: Map[String, String] = modeOptions): HoodieInstant = {
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert", options)
    enableDeletionVectors()
    commit
  }

  private def compact(): Unit = {
    val client = writeClient(modeOptions + (HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    try {
      client.compact(client.scheduleCompaction(HOption.empty()).get(), true)
    } finally {
      client.close()
    }
    registerCommits()
  }

  private def withClient(run: SparkRDDWriteClient[EmptyHoodieRecordPayload] => Unit): Unit = {
    val client = writeClient(modeOptions).asInstanceOf[SparkRDDWriteClient[EmptyHoodieRecordPayload]]
    try {
      run(client)
    } finally {
      client.close()
    }
  }

  private def deleteKeys(client: SparkRDDWriteClient[EmptyHoodieRecordPayload], instantTime: String, keys: String*): JavaRDD[WriteStatus] = {
    val hoodieKeys = spark.sparkContext.parallelize(keys.map(new HoodieKey(_, "a")), 1).toJavaRDD()
    // Computed once, so the commit takes the files written here
    val statuses = client.delete(hoodieKeys, instantTime).collect()
    new JavaRDD(spark.sparkContext.parallelize(statuses.asScala.toSeq, 1))
  }

  private def newMetaClient(): HoodieTableMetaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)

  private def dvFiles(instantTime: String): Seq[String] = {
    val metaClient = newMetaClient()
    val folder = DeletionVectorCommits.getFolder(metaClient, instantTime)
    if (metaClient.getStorage.exists(folder)) metaClient.getStorage.listDirectEntries(folder).asScala.map(_.getPath.getName).toSeq.sorted else Seq()
  }

  private def logFiles(): Seq[String] =
    Seq("a", "b").flatMap(partition => newMetaClient().getStorage.listDirectEntries(new StoragePath(basePath, partition)).asScala)
      .map(_.getPath.getName).filter(FSUtils.isLogFile(_: String))

  private def withModeConf(run: => Unit): Unit = {
    modeOptions.foreach { case (key, value) => spark.conf.set(key, value) }
    try {
      run
    } finally {
      modeOptions.keys.foreach(key => spark.conf.unset(key))
    }
  }
}
