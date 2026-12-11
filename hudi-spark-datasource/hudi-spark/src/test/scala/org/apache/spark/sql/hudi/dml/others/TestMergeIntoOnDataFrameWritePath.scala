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

package org.apache.spark.sql.hudi.dml.others

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.dataframe.HoodieDataFrameWriter

import org.apache.spark.sql.hudi.common.{HoodieSparkSqlTestBase, MergeIntoWritePathChecks}

/**
 * MERGE INTO under a global record-level index, run on the DataFrame write path and on the RDD
 * write path: each statement has to take the expected path, and both tables have to end up with
 * the rows the statements describe.
 */
class TestMergeIntoOnDataFrameWritePath extends HoodieSparkSqlTestBase with MergeIntoWritePathChecks {

  private val globalRecordLevelIndex = Seq(
    "hoodie.index.type" -> "GLOBAL_RECORD_LEVEL_INDEX",
    "hoodie.metadata.global.record.level.index.enable" -> "true",
    "hoodie.metadata.global.record.level.index.min.filegroup.count" -> "2",
    "hoodie.metadata.global.record.level.index.max.filegroup.count" -> "2",
    "hoodie.merge.small.file.group.candidates.limit" -> "0")

  private val columns = "id, c1, c2, c3, ts"

  /**
   * Creates a non-partitioned table, inserts keys 1 to 4, then runs the MERGE INTO statements,
   * all with the write path the flag selects, and returns the rows of the table.
   */
  private def writeTable(tableType: String,
                         orderingField: Boolean,
                         dataFrameWritePath: Boolean,
                         merges: Seq[String => String]): Seq[Seq[Any]] = {
    var rows: Seq[Seq[Any]] = Seq.empty
    withTempDir { tmp =>
      withSQLConf(globalRecordLevelIndex :+
        (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString): _*) {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (
             |  id bigint,
             |  c1 string,
             |  c2 string,
             |  c3 string,
             |  ts bigint
             |) using hudi
             | tblproperties (
             |  type = '$tableType',
             |  primaryKey = 'id'
             |  ${if (orderingField) ", preCombineField = 'ts'" else ""}
             | )
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values " +
          (1 to 4).map(i => s"($i, 'a$i', 'b$i', 'c$i', 10)").mkString(", "))
        merges.foreach { merge =>
          val pathWrites = HoodieDataFrameWriter.writeCount(tablePath)
          spark.sql(merge(tableName))
          assertResult(pathWrites + (if (dataFrameWritePath) 1 else 0),
            s"the statement did not take the expected write path: ${merge(tableName)}")(HoodieDataFrameWriter.writeCount(tablePath))
        }
        rows = spark.sql(s"select $columns from $tableName order by id").collect().map(_.toSeq).toSeq
      }
    }
    rows
  }

  /** Updates a subset of the columns of the keys it matches and inserts the keys it does not. */
  private def partialUpdateAndInsert(source: String)(tableName: String): String =
    s"""
       |merge into $tableName t
       |using ($source) s
       |on t.id = s.id
       |when matched then update set c1 = s.c1, ts = s.ts
       |when not matched then insert *
     """.stripMargin

  private def conditionalUpdateDeleteAndInsert(source: String)(tableName: String): String =
    s"""
       |merge into $tableName t
       |using ($source) s
       |on t.id = s.id
       |when matched and s.c3 = 'delete' then delete
       |when matched and s.c3 = 'update' then update set c2 = s.c2, ts = s.ts
       |when not matched and s.c3 != 'delete' then insert *
     """.stripMargin

  private def source(rows: (Int, String, String, String, Int)*): String =
    rows.map { case (id, c1, c2, c3, ts) => s"select ${id}L as id, '$c1' as c1, '$c2' as c2, '$c3' as c3, ${ts}L as ts" }
      .mkString(" union all ")

  private val partialUpdates: Seq[String => String] = Seq(
    partialUpdateAndInsert(source((3, "x3", "y3", "z3", 20), (4, "x4", "y4", "z4", 20), (5, "x5", "y5", "z5", 20))),
    partialUpdateAndInsert(source((4, "xx4", "yy4", "zz4", 30), (6, "x6", "y6", "z6", 30))))

  private val afterPartialUpdates: Seq[Seq[Any]] = Seq(
    Seq(1L, "a1", "b1", "c1", 10L),
    Seq(2L, "a2", "b2", "c2", 10L),
    Seq(3L, "x3", "b3", "c3", 20L),
    Seq(4L, "xx4", "b4", "c4", 30L),
    Seq(5L, "x5", "y5", "z5", 20L),
    Seq(6L, "x6", "y6", "z6", 30L))

  private val conditionalMerge: String => String = conditionalUpdateDeleteAndInsert(source(
    (1, "-", "+", "update", 40), (2, "-", "-", "delete", 40), (3, "-", "-", "other", 40),
    (7, "x7", "y7", "z7", 40), (8, "-", "-", "delete", 40)))

  private val afterConditionalMerge: Seq[Seq[Any]] = Seq(
    Seq(1L, "a1", "+", "c1", 40L),
    Seq(3L, "x3", "b3", "c3", 20L),
    Seq(4L, "xx4", "b4", "c4", 30L),
    Seq(5L, "x5", "y5", "z5", 20L),
    Seq(6L, "x6", "y6", "z6", 30L),
    Seq(7L, "x7", "y7", "z7", 40L))

  for (tableType <- Seq("mor", "cow"); orderingField <- Seq(true, false)) {
    val ordering = if (orderingField) "event time" else "commit time"

    test(s"Test MergeInto partial updates under a global record-level index ($tableType, $ordering ordering)") {
      assertResult(afterPartialUpdates, "the RDD write path")(
        writeTable(tableType, orderingField, dataFrameWritePath = false, partialUpdates))
      assertResult(afterPartialUpdates, "the DataFrame write path")(
        writeTable(tableType, orderingField, dataFrameWritePath = true, partialUpdates))
    }

    test(s"Test MergeInto conditional updates, deletes and inserts under a global record-level index ($tableType, $ordering ordering)") {
      val merges = partialUpdates :+ conditionalMerge
      if (tableType == "mor" && orderingField) {
        // The statement is refused before it writes, on either write path: a merge-on-read table
        // under a record level index takes a delete clause only with commit time ordering.
        Seq(false, true).foreach { dataFrameWritePath =>
          val failure = intercept[Exception](writeTable(tableType, orderingField, dataFrameWritePath, merges))
          val messages = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toSeq
          assert(messages.exists(m => m != null && m.contains("A WHEN MATCHED DELETE clause is only supported with commit time ordering")),
            s"dataFrameWritePath=$dataFrameWritePath: $messages")
        }
      } else {
        // On a merge-on-read table the RDD write path fails the delete clause: it builds the
        // records with their delete flag set from the source row, so the append handle never asks
        // the payload whether a matched record deletes.
        if (tableType == "cow") {
          assertResult(afterConditionalMerge, "the RDD write path")(
            writeTable(tableType, orderingField, dataFrameWritePath = false, merges))
        }
        assertResult(afterConditionalMerge, "the DataFrame write path")(
          writeTable(tableType, orderingField, dataFrameWritePath = true, merges))
      }
    }
  }

  for (tableType <- Seq("mor", "cow")) {
    test(s"Test MergeInto under a global record-level index when the write tasks run more than once ($tableType)") {
      // Without cached write statuses, every stage of the commit that reads them runs the write
      // tasks again, as Spark does for a lost cached block or for a partition that two stages
      // compute on different executors. The record index then has to name the file groups the
      // commit keeps, or the updates of later statements go to file groups without the key.
      withTempDir { tmp =>
        withSQLConf(globalRecordLevelIndex ++ Seq(
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true",
          "hoodie.write.status.storage.level" -> "NONE"): _*) {
          val tableName = generateTableName
          val tablePath = s"${tmp.getCanonicalPath}/$tableName"
          spark.sql(
            s"""
               |create table $tableName (id bigint, c1 string, c2 string, c3 string, ts bigint) using hudi
               | tblproperties (type = '$tableType', primaryKey = 'id', preCombineField = 'ts')
               | location '$tablePath'
       """.stripMargin)
          spark.sql(s"insert into $tableName values " +
            (1 to 4).map(i => s"($i, 'a$i', 'b$i', 'c$i', 10)").mkString(", "))
          // Keys 5 and 6 are inserted by the first statements and updated by the last one.
          val merges = partialUpdates :+ partialUpdateAndInsert(source(
            (1, "y1", "-", "-", 40), (5, "y5", "-", "-", 40), (6, "y6", "-", "-", 40), (7, "x7", "y7", "z7", 40))) _
          merges.foreach { merge =>
            val pathWrites = HoodieDataFrameWriter.writeCount(tablePath)
            spark.sql(merge(tableName))
            assertResult(pathWrites + 1)(HoodieDataFrameWriter.writeCount(tablePath))
          }
          val expected = Seq(
            Seq(1L, "y1", "b1", "c1", 40L),
            Seq(2L, "a2", "b2", "c2", 10L),
            Seq(3L, "x3", "b3", "c3", 20L),
            Seq(4L, "xx4", "b4", "c4", 30L),
            Seq(5L, "y5", "y5", "z5", 40L),
            Seq(6L, "y6", "y6", "z6", 40L),
            Seq(7L, "x7", "y7", "z7", 40L))
          checkAnswer(s"select $columns from $tableName order by id")(expected: _*)
          if (tableType == "mor") {
            spark.sql(s"call run_compaction(op => 'scheduleAndExecute', table => '$tableName')")
            checkAnswer(s"select $columns from $tableName order by id")(expected: _*)
          }
        }
      }
    }
  }

  test("Test MergeInto that can move a key across partitions under a global index stays on the RDD write path") {
    withTempDir { tmp =>
      withSQLConf("hoodie.index.type" -> "GLOBAL_SIMPLE", "hoodie.simple.index.update.partition.path" -> "true") {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id bigint, c1 string, ts bigint, dt string) using hudi
             | partitioned by (dt)
             | tblproperties (type = 'cow', primaryKey = 'id', preCombineField = 'ts')
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values (1, 'a1', 10, 'p1'), (2, 'a2', 10, 'p1')")
        val pathWrites = HoodieDataFrameWriter.writeCount(tablePath)
        spark.sql(
          s"""
             |merge into $tableName t
             |using (select 1L as id, 'x1' as c1, 20L as ts, 'p2' as dt) s
             |on t.id = s.id
             |when matched then update set *
       """.stripMargin)
        assertResult(pathWrites)(HoodieDataFrameWriter.writeCount(tablePath))
        checkAnswer(s"select id, c1, ts, dt from $tableName order by id")(
          Seq(1L, "x1", 20L, "p2"),
          Seq(2L, "a2", 10L, "p1"))
      }
    }
  }
}
