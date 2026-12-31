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

import org.apache.hudi.{DataSourceWriteOptions, DefaultSparkRecordMerger}
import org.apache.hudi.common.config.HoodieReaderConfig
import org.apache.hudi.common.model.HoodieAvroRecordMerger
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness.getSparkSqlConf

import org.apache.spark.SparkConf
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

import scala.collection.JavaConverters._

/**
 * A write that reads the existing records of a table with deletion vectors does not take the rows they delete for
 * existing records.
 */
class TestDeletionVectorUpsert extends SparkClientFunctionalTestHarness with DeletionVectorTables {

  private val tableName = "dv_upsert_test"

  override def conf: SparkConf = conf(getSparkSqlConf)

  @BeforeEach
  def setUpFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  @AfterEach
  def clearFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
    spark.sql(s"drop table if exists $tableName")
  }

  /**
   * In the mode that writes updates as positional deletes and inserts, which orders records by commit time, a global
   * index moves a live row to the partition of the incoming record and inserts the key of a deleted row. When it is
   * configured to keep partitions, it writes both to the partition it located the key in, without reading the row there,
   * as it does when the deletes are in log files.
   */
  @ParameterizedTest
  @CsvSource(Array("true,true", "true,false", "false,true", "false,false"))
  def testGlobalIndexWritingUpdatesAsDeletesAndInserts(avroRecords: Boolean, updatePartitionPath: Boolean): Unit = {
    assumeParquetRowIndex()
    val options = Map(
      HoodieIndexConfig.INDEX_TYPE.key -> "GLOBAL_SIMPLE",
      HoodieIndexConfig.SIMPLE_INDEX_UPDATE_PARTITION_PATH_ENABLE.key -> updatePartitionPath.toString,
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> "COMMIT_TIME_ORDERING",
      HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "true",
      HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> (if (avroRecords) classOf[HoodieAvroRecordMerger] else classOf[DefaultSparkRecordMerger]).getName)
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert", options)
    enableDeletionVectors()
    val inFile = rowsInFileOrder(baseFile("a")).map(_._1)
    val deletedKeys = deletePositions("a", commit, Set(0L, 2L)).toSeq.sorted
    val Seq(updatedKey, movedKey) = Seq(inFile(1), inFile(3))
    registerCommits()

    val incoming = Seq((deletedKeys.head, "inserted", 0L, "a"), (deletedKeys.last, "inserted", 0L, "b"),
      (updatedKey, "updated", 0L, "a"), (movedKey, "moved", 0L, "b"))
    val upsert = write("MERGE_ON_READ", incoming, "upsert", options)

    assertEquals(Seq("a"), DeletionVectorTestTableFormat.resolvedPartitions().asScala.distinct.toSeq)
    // Only the two live rows are deleted from their base file, as the other two keys have no row left to replace
    val deletes = registerCommits().readCommitMetadata(upsert).getWriteStats.asScala.filter(_.getNumDeletes > 0)
      .map(stat => (stat.getPartitionPath, stat.getNumDeletes))
    assertEquals(Seq(("a", 2L)), deletes.toSeq)
    val expected = rows(0 until 20).filterNot(row => incoming.exists(_._1 == row._1)) ++
      incoming.map(row => if (updatePartitionPath) row else row.copy(_4 = "a"))
    assertEquals(expected.sortBy(_._1.toInt),
      readRows(spark.read.format("hudi").option(HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS.key, "true").load(basePath)))
  }

  /**
   * MERGE INTO evaluates its matched clauses on the row at the position the index located, also when deleted rows come
   * before it in the base file, and takes a key whose only row is deleted for a key that does not match.
   */
  @Test
  def testMergeIntoReadsTheRowAtTheLocatedPosition(): Unit = {
    assumeParquetRowIndex()
    val options = Map(
      HoodieIndexConfig.INDEX_TYPE.key -> "SIMPLE",
      HoodieWriteConfig.RECORD_MERGE_MODE.key -> "COMMIT_TIME_ORDERING",
      HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "true",
      HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key -> "0")
    // Key 3 has two rows
    val commit = write("MERGE_ON_READ", rows(0 until 3) ++ Seq(("3", "first", 3L, "a"), ("3", "second", 3L, "a"), ("4", "name-4", 4L, "a")), "insert",
      options + (DataSourceWriteOptions.INSERT_DUP_POLICY.key -> DataSourceWriteOptions.NONE_INSERT_DUP_POLICY))
    val inFile = rowsInFileOrder(baseFile("a"))
    // As many deleted rows come before the rows of key 3 as these rows are apart, so that a position that leaves out the
    // deleted rows is the one of the other row of the key
    val deletedKeys = deletePositions("a", commit, Set(0L))
    val duplicatePositions = inFile.indices.filter(inFile(_)._1 == "3")
    assertEquals(2, duplicatePositions.size)
    assertTrue(duplicatePositions.head > 0 && duplicatePositions.last == duplicatePositions.head + 1, s"Rows in file order: $inFile")
    enableDeletionVectors()
    registerCommits()
    spark.sql(s"create table $tableName using hudi location '$basePath'")
    (options + (HoodieWriteConfig.SPARK_SQL_MERGE_INTO_PREPPED_KEY -> "false")).foreach { case (key, value) => spark.sql(s"set $key=$value") }

    val source = (deletedKeys.toSeq :+ "3").map(id => s"select '$id' as id, cast(9 as bigint) as ts, 'a' as p").mkString(" union all ")
    spark.sql(
      s"""merge into $tableName t using ($source) s on t.id = s.id
         |when matched then update set id = t.id, name = concat(t.name, '-merged'), ts = s.ts, p = t.p
         |when not matched then insert (id, name, ts, p) values (s.id, 'inserted', s.ts, s.p)
         |""".stripMargin)
    registerCommits()

    val result = readRows(spark.read.format("hudi").option(HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS.key, "true").load(basePath))
    assertEquals(deletedKeys.toSeq.sorted.map(id => (id, "inserted", 9L, "a")), result.filter(row => deletedKeys.contains(row._1)))
    // One of the two rows is merged, and the other one stays as it was
    val namesOfKey3 = result.filter(_._1 == "3").map(_._2).toSet
    assertTrue(Set(Set("first-merged", "second"), Set("first", "second-merged")).contains(namesOfKey3), s"Rows of key 3: $namesOfKey3")
    val otherRows = rows(0 until 5).filterNot(row => deletedKeys.contains(row._1) || row._1 == "3")
    assertEquals(otherRows, result.filterNot(row => deletedKeys.contains(row._1) || row._1 == "3"))
  }
}
