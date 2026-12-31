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
import org.apache.hudi.common.model.{EmptyHoodieRecordPayload, HoodieCommitMetadata, HoodieDeltaWriteStat, HoodieFileGroupId, HoodieKey, HoodieWriteStat, WriteOperationType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.data.HoodieJavaRDD
import org.apache.hudi.exception.HoodieException
import org.apache.hudi.metadata.{HoodieMetadataPayload, HoodieTableMetadata, SecondaryIndexKeyUtils, SecondaryIndexMapper, SecondaryIndexRecordGenerationUtils}
import org.apache.hudi.metadata.index.record.BaseRecordIndexer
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

import java.util.{Collections, UUID}

import scala.collection.JavaConverters._

/**
 * Writes that store their deletes as deletion vectors, from the write to the commit, its cleanup and its rollback.
 */
class TestDeletionVectorWrite extends SparkClientFunctionalTestHarness with DeletionVectorTables {

  private val tableName = "dv_write_test"
  private val modeOptions = Map(
    HoodieWriteConfig.RECORD_MERGE_MODE.key -> "COMMIT_TIME_ORDERING",
    HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "true")

  private val secondaryIndexOptions = Map(
    HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
    HoodieMetadataConfig.SECONDARY_INDEX_ENABLE_PROP.key -> "true",
    HoodieMetadataConfig.SECONDARY_INDEX_COLUMN.key -> "name")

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

  /**
   * After each write the record index holds exactly the live rows, at the file groups they are in. A key that an update
   * moved to another file group stays when the deletion vector of its old file group, which still holds it, is replaced.
   */
  @ParameterizedTest
  @CsvSource(Array("false,false", "false,true", "true,false", "true,true"))
  def testRecordIndex(partitioned: Boolean, streaming: Boolean): Unit = {
    val options = modeOptions ++ Map(
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> (!partitioned).toString,
      HoodieMetadataConfig.RECORD_LEVEL_INDEX_ENABLE_PROP.key -> partitioned.toString,
      HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> streaming.toString,
      HoodieIndexConfig.INDEX_TYPE.key -> (if (partitioned) "SIMPLE" else "GLOBAL_RECORD_LEVEL_INDEX"),
      HoodieIndexConfig.RECORD_INDEX_UPDATE_PARTITION_PATH_ENABLE.key -> "true")
    createTable(options)
    assertRecordIndex(rows(0 until 20))

    write("MERGE_ON_READ", Seq(("1", "updated", 1L, "a")), "upsert", options)
    val updated = rows(0 until 20).filterNot(_._1 == "1") :+ (("1", "updated", 1L, "a"))
    assertRecordIndex(updated)

    val delete = write("MERGE_ON_READ", Seq(("2", "", 0L, "a"), ("12", "", 0L, "b")), "delete", options)
    val remaining = updated.filterNot(row => Set("2", "12").contains(row._1))
    assertRecordIndex(remaining)

    val client = writeClient(options)
    try {
      assertTrue(client.rollback(delete.requestedTime))
    } finally {
      client.close()
    }
    registerCommits()
    assertRecordIndex(updated)

    write("MERGE_ON_READ", Seq(("2", "", 0L, "a"), ("12", "", 0L, "b"), ("1", "", 0L, "a")), "delete", options)
    // Key 2 is new again. With the global index key 3 moves to the other partition
    val upserts = Seq(("2", "again", 2L, "a"), ("3", "moved", 3L, if (partitioned) "a" else "b"))
    write("MERGE_ON_READ", upserts, "upsert", options)
    val current = remaining.filterNot(row => Set("1", "3").contains(row._1)) ++ upserts
    assertRecordIndex(current)
    assertEquals(Seq(), logFiles())

    // The rows have other positions in the compacted base file, which has no deletion vector to replace
    compact(options)
    assertRecordIndex(current)
    write("MERGE_ON_READ", Seq(("5", "", 0L, "a")), "delete", options)
    assertRecordIndex(current.filterNot(_._1 == "5"))
  }

  /**
   * A row that a deletion vector deletes is still in its base file. Deleting it again, or dropping its partition, leaves
   * the entry of its key alone, which is the one of the partition the key is in by now.
   */
  @ParameterizedTest
  @CsvSource(Array("false,delete_partition", "true,delete_partition", "false,insert_overwrite"))
  def testRecordIndexKeepsKeysOfOtherPartitions(streaming: Boolean, replaceOperation: String): Unit = {
    // Unlike the record index, the simple index still locates the deleted row
    val options = modeOptions ++ Map(
      HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
      HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> streaming.toString,
      HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE")
    createTable(options)
    val moved = ("3", "moved", 3L, "b")
    write("MERGE_ON_READ", Seq(("3", "", 0L, "a")), "delete", options)
    write("MERGE_ON_READ", Seq(moved), "upsert", options)
    val current = rows(0 until 20).filterNot(_._1 == "3") :+ moved
    assertRecordIndex(current)

    write("MERGE_ON_READ", Seq(("3", "", 0L, "a")), "delete", options)
    assertRecordIndex(current)

    val overwrite = Seq(("30", "new", 4L, "a"))
    if (replaceOperation == "insert_overwrite") {
      write("MERGE_ON_READ", overwrite, replaceOperation, options)
    } else {
      write("MERGE_ON_READ", overwrite, replaceOperation, options + ("hoodie.datasource.write.partitions.to.delete" -> "a"))
    }
    assertRecordIndex(current.filter(_._4 == "b") ++ (if (replaceOperation == "insert_overwrite") overwrite else Seq()))
  }

  /**
   * After each write the secondary index holds exactly the secondary keys of the live rows. A key that moved to another
   * file group with the same secondary key keeps its entry when its old row is deleted again.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testSecondaryIndex(streaming: Boolean): Unit = {
    val options = modeOptions ++ secondaryIndexOptions ++ Map(
      HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> streaming.toString,
      HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "100",
      HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE")
    // Without streaming writes the first commit of a table cannot update a secondary index
    createTable(options + (HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> "true"))
    assertSecondaryIndex(rows(0 until 20))

    // Key 1 gets another secondary key and key 4 keeps its own
    val key4 = rows(4 until 5).head
    val upserts = Seq(("1", "updated", 1L, "a"), (key4._1, key4._2, 40L, key4._4))
    write("MERGE_ON_READ", upserts, "upsert", options)
    val updated = rows(0 until 20).filterNot(row => Set("1", "4").contains(row._1)) ++ upserts
    assertSecondaryIndex(updated)

    val delete = write("MERGE_ON_READ", Seq(("3", "", 0L, "a"), ("12", "", 0L, "b")), "delete", options)
    val remaining = updated.filterNot(row => Set("3", "12").contains(row._1))
    assertSecondaryIndex(remaining)
    val client = writeClient(options)
    try {
      assertTrue(client.rollback(delete.requestedTime))
    } finally {
      client.close()
    }
    registerCommits()
    assertSecondaryIndex(updated)

    write("MERGE_ON_READ", Seq(("3", "", 0L, "a"), ("12", "", 0L, "b")), "delete", options)
    val moved = rows(3 until 4).head.copy(_4 = "b")
    write("MERGE_ON_READ", Seq(moved), "upsert", options)
    write("MERGE_ON_READ", Seq(("3", "", 0L, "a"), ("5", "", 0L, "a")), "delete", options)
    val current = remaining.filterNot(_._1 == "5") :+ moved
    assertSecondaryIndex(current)

    compact(options)
    assertSecondaryIndex(current)
    write("MERGE_ON_READ", Seq(("6", "", 0L, "a")), "delete", options)
    assertSecondaryIndex(current.filterNot(_._1 == "6"))
    assertEquals(Seq(), logFiles())
  }

  /** A compaction can leave the change log of the write before it in the file slice that the next delete is for. */
  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testSecondaryIndexOfCompactedFileWithChangeLog(streaming: Boolean): Unit = {
    val creation = modeOptions ++ secondaryIndexOptions + (HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> "true")
    write("MERGE_ON_READ", rows(0 until 20), "insert", creation + (HoodieTableConfig.CDC_ENABLED.key -> "true"))
    val logged = ("1", "logged", 1L, "a")
    write("MERGE_ON_READ", Seq(logged), "upsert", creation + (HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "false"))
    enableDeletionVectors()
    compact(creation)
    assertTrue(withFileSystemView(_.getLatestFileSlices("a").iterator().next()).getLogFiles.iterator().asScala.exists(_.isCDC))

    write("MERGE_ON_READ", Seq(("2", "", 0L, "a")), "delete", creation + (HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> streaming.toString))
    assertSecondaryIndex(rows(0 until 20).filterNot(row => Set("1", "2").contains(row._1)) :+ logged)
  }

  /** An index created later does not read a base file whose rows are all deleted, which the table format can have removed. */
  @Test
  def testSecondaryIndexCreationWithFileWithoutRows(): Unit = {
    createTable()
    val file = baseFile("a")
    val delete = write("MERGE_ON_READ", rows(0 until 10).map(row => (row._1, "", 0L, "a")), "delete", modeOptions)
    DeletionVectorTestTableFormat.delete(file.getFileName, delete, null)
    newMetaClient().getStorage.deleteFile(new StoragePath(file.getPath))

    write("MERGE_ON_READ", rows(20 until 21), "insert", modeOptions ++ secondaryIndexOptions)
    assertSecondaryIndex(rows(10 until 21))
  }

  /** The rows of such a file that have a newer version in a log file are in the index. */
  @Test
  def testSecondaryIndexCreationWithRowsInLogFilesOnly(): Unit = {
    write("MERGE_ON_READ", rows(0 until 20), "insert", modeOptions)
    val logged = rows(0 until 10).map(row => (row._1, s"logged${row._1}", 1L, "a"))
    val upsert = write("MERGE_ON_READ", logged, "upsert", modeOptions + (HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "false"))
    enableDeletionVectors()
    registerCommits()
    val file = baseFile("a")
    DeletionVectorTestTableFormat.delete(file.getFileName, upsert, null)
    newMetaClient().getStorage.deleteFile(new StoragePath(file.getPath))

    write("MERGE_ON_READ", rows(20 until 21), "insert", modeOptions ++ secondaryIndexOptions)
    assertSecondaryIndex(logged ++ rows(10 until 21))
  }

  /** A deletion vector can be for a file written outside Hudi, whose name has no file ID and commit time. */
  @Test
  def testFileSlicesOfDeletionVectorForExternalFile(): Unit = {
    createTable()
    val storage = newMetaClient().getStorage
    val file = new StoragePath(basePath, "a/part-00048.c000.snappy.parquet")
    storage.create(file).close()
    val stat = new HoodieDeltaWriteStat()
    stat.setPrevCommit("001")
    stat.getDeletionVectors.add(new DeletionVectorTestTableFormat.WriteResult(file.toString, null, 1L))
    val slices = SecondaryIndexRecordGenerationUtils.getFileSlicesOfDeletionVector(storage, new HoodieFileGroupId("a", "file"), stat)
    Seq(slices.getLeft, slices.getRight).foreach { slice =>
      assertEquals("001", slice.getBaseInstantTime)
      assertEquals(("file", "001", file.toString), (slice.getBaseFile.get.getFileId, slice.getBaseFile.get.getCommitTime, slice.getBaseFile.get.getPath))
    }
  }

  /** The handles of a write that does not track an index leave it to the streaming update of the metadata table. */
  @Test
  def testSecondaryIndexOfWriteThatDoesNotTrackIt(): Unit = {
    val options = modeOptions ++ secondaryIndexOptions
    createTable(options)
    write("MERGE_ON_READ", Seq(("2", "", 0L, "a")), "delete", options)
    withClient(modeOptions + (HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key -> "false")) { client =>
      val instantTime = client.startCommit()
      val statuses = deleteKeys(client, instantTime, "3")
      val writeConfig = HoodieWriteConfig.newBuilder().withPath(basePath).withSchema(client.getConfig.getSchema).withProps(options.asJava).build()
      val metaClient = newMetaClient()
      val partition = metaClient.getTableConfig.getMetadataPartitions.asScala.find(_.startsWith("secondary_index")).get
      assertTrue(statuses.collect().asScala.forall(status => !status.getIndexStats.coversSecondaryIndex(partition)))
      val records = new SecondaryIndexMapper(writeConfig, metaClient, Collections.singleton(partition), instantTime, context())
        .generate(HoodieJavaRDD.of(statuses)).collectAsList().asScala
      assertEquals(Seq(SecondaryIndexKeyUtils.constructSecondaryIndexKey(rows(3 until 4).head._2, "3")), records.map(_.getRecordKey).toSeq)
      assertTrue(records.forall(_.getData.asInstanceOf[HoodieMetadataPayload].isSecondaryIndexDeleted))
    }
  }

  /** The commit metadata in the timeline has no deletion vectors to find the deleted secondary keys with. */
  @Test
  def testSecondaryIndexUpdateFromTimeline(): Unit = {
    createTable()
    val delete = write("MERGE_ON_READ", Seq(("2", "", 0L, "a")), "delete", modeOptions)
    val stat = registerCommits().readCommitMetadata(delete).getWriteStats.asScala.find(_.getNumDeletes == 1).get
    assertRefused(() => SecondaryIndexRecordGenerationUtils.getFileSlicesOfDeletionVector(newMetaClient().getStorage, new HoodieFileGroupId("a", stat.getFileId), stat),
      "neither a file nor a deletion vector")
  }

  /** The table format can have removed a base file that has no rows left, so replacing its file group does not read it. */
  @Test
  def testRecordIndexOfReplacedFileWithoutRows(): Unit = {
    val options = modeOptions + (HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true")
    createTable(options)
    val file = baseFile("a")
    val delete = write("MERGE_ON_READ", rows(0 until 10).map(row => (row._1, "", 0L, "a")), "delete", options)
    DeletionVectorTestTableFormat.delete(file.getFileName, delete, null)
    newMetaClient().getStorage.deleteFile(new StoragePath(file.getPath))

    write("MERGE_ON_READ", rows(0 until 1), "delete_partition", options + ("hoodie.datasource.write.partitions.to.delete" -> "a"))
    assertRecordIndex(rows(10 until 20))
  }

  /**
   * Neither the commit metadata in the timeline nor a write stat that lost its deletion vector has positions to find the
   * deleted keys with.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testRecordIndexUpdateWithoutDeletionVectors(fromTimeline: Boolean): Unit = {
    createTable()
    val delete = write("MERGE_ON_READ", Seq(("2", "", 0L, "a")), "delete", modeOptions)
    val metadata = registerCommits().readCommitMetadata(delete)
    if (!fromTimeline) {
      val stat = new HoodieDeltaWriteStat()
      stat.setFileId("file")
      stat.setNumDeletes(1)
      metadata.getPartitionToWriteStats.clear()
      metadata.addWriteStat("a", stat)
    }
    assertRefused(() => BaseRecordIndexer.convertMetadataToRecordIndexRecords(context(), metadata, HoodieMetadataConfig.newBuilder().build(),
      newMetaClient(), 0, delete.requestedTime), "neither a file nor a deletion vector")
  }

  /** Without the write mode a write fails and commits nothing. */
  @ParameterizedTest
  @ValueSource(strings = Array("upsert", "delete", "insert"))
  def testRefusedWrites(operation: String): Unit = {
    createTable()
    val options = modeOptions ++ secondaryIndexOptions + (HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "false")
    val before = registerCommits().countInstants()
    assertRefused(() => write("MERGE_ON_READ", Seq(("1", "updated", 1L, "a")), operation, options),
      HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key)
    assertEquals(before, registerCommits().countInstants())
    // The refused write did not build its index, so the next write without it goes through
    assertFalse(newMetaClient().getTableConfig.getMetadataPartitions.contains("record_index"))
    write("MERGE_ON_READ", Seq(("1", "updated", 1L, "a")), "upsert", modeOptions)
  }

  /** With a bucket index a bulk insert can append to the log files of existing buckets. */
  @Test
  def testBulkInsertWithBucketIndex(): Unit = {
    createTable()
    val bucketOptions = Map(HoodieIndexConfig.INDEX_TYPE.key -> "BUCKET", RECORDKEY_FIELD.key -> "id")
    Seq(WriteOperationType.BULK_INSERT, WriteOperationType.BULK_INSERT_PREPPED).foreach { operation =>
      def check(options: Map[String, String]): Unit = DeletionVectorCommits.checkWriteSupported(
        HoodieWriteConfig.newBuilder().withPath(basePath).withProps(options.asJava).build(), newMetaClient(), operation)

      check(modeOptions)
      assertRefused(() => check(modeOptions ++ bucketOptions), "with a bucket index")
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

  private def assertRecordIndex(expected: Seq[(String, String, Long, String)]): Unit = {
    val table = spark.read.format("hudi").load(basePath)
    assertEquals(expected.sortBy(_._1.toInt), readRows(table))
    val locations = table.select("id", "p", "_hoodie_file_name").collect()
      .map(row => (row.getString(0), row.getString(1), FSUtils.getFileId(row.getString(2)))).toSeq.sorted
    val entries = spark.read.format("hudi").load(HoodieTableMetadata.getMetadataTableBasePath(basePath)).where("type = 5")
      .select("key", "recordIndexMetadata.partitionName", "recordIndexMetadata.fileIdHighBits", "recordIndexMetadata.fileIdLowBits", "recordIndexMetadata.fileIndex")
      .collect().map(row => (row.getString(0), row.getString(1), s"${new UUID(row.getLong(2), row.getLong(3))}-${row.getInt(4)}")).toSeq.sorted
    assertEquals(locations, entries)
  }

  private def assertSecondaryIndex(expected: Seq[(String, String, Long, String)]): Unit = {
    assertEquals(expected.sortBy(_._1.toInt), readRows(spark.read.format("hudi").load(basePath)))
    val entries = spark.read.format("hudi").load(HoodieTableMetadata.getMetadataTableBasePath(basePath)).where("type = 7")
      .select("key").collect().map(_.getString(0)).toSeq.sorted
    assertEquals(expected.map(row => SecondaryIndexKeyUtils.constructSecondaryIndexKey(row._2, row._1)).sorted, entries)
  }

  private def compact(options: Map[String, String] = modeOptions): Unit = {
    val client = writeClient(options + (HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1"))
    try {
      client.compact(client.scheduleCompaction(HOption.empty()).get(), true)
    } finally {
      client.close()
    }
    registerCommits()
  }

  private def withClient(run: SparkRDDWriteClient[EmptyHoodieRecordPayload] => Unit): Unit = withClient(modeOptions)(run)

  private def withClient(options: Map[String, String])(run: SparkRDDWriteClient[EmptyHoodieRecordPayload] => Unit): Unit = {
    val client = writeClient(options).asInstanceOf[SparkRDDWriteClient[EmptyHoodieRecordPayload]]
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
