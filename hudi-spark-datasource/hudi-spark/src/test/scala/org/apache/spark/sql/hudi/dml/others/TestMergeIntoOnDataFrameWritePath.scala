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

import org.apache.hudi.{DataFrameWritePath, DataSourceWriteOptions, HoodieSparkUtils}
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.dataframe.HoodieDataFrameWriter
import org.apache.hudi.exception.{HoodieDuplicateKeyException, HoodieMultipleMatchesException, HoodieNotSupportedException, HoodieUpsertException}
import org.apache.hudi.hadoop.fs.HadoopFSUtils

import org.apache.spark.SparkRuntimeException
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.execution.{CommandResultExec, SparkPlanInfo}
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart
import org.apache.spark.sql.hudi.command.HoodieCommandMetrics
import org.apache.spark.sql.hudi.common.{HoodieSparkSqlTestBase, MergeIntoWritePathChecks}
import org.apache.spark.sql.hudi.dml.others.TestMergeIntoOnDataFrameWritePath.{ClausesInPayload, ClausesInPlan, RddWritePath, StatementFailure, WritePath}

import java.util.concurrent.CopyOnWriteArrayList

import scala.collection.JavaConverters._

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
   * Cancels a test of a MERGE INTO that reads the target of a merge-on-read table in the plan of the write below Spark
   * 3.5, where the write reads the merged file slices with the row index of the file source.
   */
  private def assumeMergedFileSlices(): Unit =
    assume(HoodieSparkUtils.gteqSpark3_5, "The merged file slices are read with the row index of the file source of Spark 3.5")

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

  /**
   * Creates a copy-on-write table with keys 1 to 6, the first three in partition p1 and the others in p2 when it is
   * partitioned, ordered by `ts` with `orderingField` and by commit time without, and a source table holding
   * `sourceRows`. Runs the `before` statements, whose write path is not checked, then the statements on the write
   * path the flag selects and returns the rows of the table. On the DataFrame write path each statement has to be
   * written with its clauses evaluated in the plan: by a write that does not merge through a payload class and
   * whose tasks build no Avro record. The rows are given to `checkRows` before the paths the statements took are
   * checked.
   */
  private def mergeWithClausesInPlan(indexType: String,
                                     partitioned: Boolean,
                                     dataFrameWritePath: Boolean,
                                     sourceRows: Seq[String],
                                     merges: Seq[(String, String) => String],
                                     orderingField: Boolean = false,
                                     tableProperties: Seq[(String, String)] = Seq.empty,
                                     expectedPath: WritePath = ClausesInPlan,
                                     tableType: String = "cow",
                                     checkRows: Seq[Seq[Any]] => Unit = _ => (),
                                     before: Seq[String => String] = Seq.empty,
                                     selected: String = "id, c1, c2, c3, ts, dt"): Seq[Seq[Any]] = {
    var rows: Seq[Seq[Any]] = Seq.empty
    withTempDir { tmp =>
      withSQLConf("hoodie.index.type" -> indexType,
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString) {
        val tableName = generateTableName
        val sourceName = s"${tableName}_source"
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id bigint, c1 string, c2 string, c3 string, ts bigint, dt string) using hudi
             | ${if (partitioned) "partitioned by (dt)" else ""}
             | tblproperties (type = '$tableType', primaryKey = 'id'${if (orderingField) ", preCombineField = 'ts'" else ""}
             |   ${tableProperties.map { case (key, value) => s", $key = '$value'" }.mkString})
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values " +
          (1 to 6).map(i => s"($i, 'a$i', 'b$i', 'c$i', 10, '${if (i <= 3) "p1" else "p2"}')").mkString(", "))
        // The source is read from a table, so that no clause condition is folded away with a literal row.
        spark.sql(s"create table $sourceName (id bigint, c1 string, c2 string, c3 string, ts bigint, dt string, op string) " +
          s"using parquet location '${tmp.getCanonicalPath}/$sourceName'")
        spark.sql(s"insert into $sourceName values ${sourceRows.mkString(", ")}")
        before.foreach(statement => spark.sql(statement(tableName)))
        // The writes, clause writes, payload writes and Avro record tasks of the table.
        def counts: Seq[Long] = Seq(HoodieDataFrameWriter.writeCount(tablePath), HoodieDataFrameWriter.mergeClauseWriteCount(tablePath),
          HoodieDataFrameWriter.payloadWriteCount(tablePath), HoodieDataFrameWriter.avroRecordTaskCount(tablePath))
        val written = merges.map { merge =>
          val statement = merge(tableName, sourceName)
          val before = counts
          spark.sql(statement)
          (statement, before, counts)
        }
        rows = spark.sql(s"select $selected from $tableName order by id").collect().map(_.toSeq).toSeq
        checkRows(rows)
        val path = if (dataFrameWritePath) expectedPath else RddWritePath
        written.foreach { case (statement, Seq(writes, clauseWrites, payloadWrites, avroRecordTasks), after) =>
          assertResult(writes + (if (path == RddWritePath) 0 else 1), s"the statement did not take the expected write path: $statement")(
            after.head)
          assertResult(clauseWrites + (if (path == ClausesInPlan) 1 else 0), s"the clauses were not evaluated as expected: $statement")(
            after(1))
          assertResult(payloadWrites + (if (path == ClausesInPayload) 1 else 0), s"the write merged through a payload class: $statement")(
            after(2))
          // The log blocks of a merge-on-read table are Avro ones unless the write says otherwise.
          if (path == ClausesInPlan && (tableType == "cow" || spark.conf.getOption("hoodie.logfile.data.block.format").contains("parquet"))) {
            assertResult(avroRecordTasks, s"a write task built Avro records: $statement")(after(3))
          }
        }
      }
    }
    rows
  }

  private val clauseSourceRows: Seq[String] = Seq(
    "(1, 'x1', 'y1', 'z1', 20, 'p1', 'delete')",
    "(2, 'x2', 'y2', 'z2', 20, 'p1', 'set')",
    "(3, 'x3', 'y3', 'z3', 20, 'p1', 'set-first')",
    "(4, 'x4', 'y4', 'z4', 20, 'p2', 'expr')",
    "(5, 'x5', 'y5', 'z5', 20, 'p2', 'other')",
    "(7, 'x7', 'y7', 'z7', 20, 'p2', 'insert')",
    "(8, 'x8', 'y8', 'z8', 20, 'p2', 'half')",
    "(9, 'x9', 'y9', 'z9', 20, 'p2', 'other')",
    "(10, 'x10', 'y10', 'z10', 20, 'p2', 'delete')")

  /**
   * Six clauses: a row takes the first one that holds, so key 3, whose `set-first` holds for the second and the
   * third clause, is set from the source as the second one says. Keys 5, 9 and 10 take no clause.
   */
  private def conditionalClauses(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched and s.op = 'delete' then delete
       |when matched and s.op like 'set%' then update set *
       |when matched and s.op = 'set-first' then update set id = s.id, c1 = 'never', c2 = s.c2, c3 = s.c3, ts = s.ts, dt = s.dt
       |when matched and s.op = 'expr' then
       |  update set id = s.id, c1 = concat(s.c1, '!'), c2 = upper(s.c2), c3 = s.op, ts = s.ts + 1, dt = s.dt
       |when not matched and s.op = 'insert' then insert *
       |when not matched and s.op = 'half' then insert (id, c1, ts, dt) values (s.id, s.c1, s.ts * 2, s.dt)
     """.stripMargin

  /** Updates the keys the statement before wrote, and inserts no row: every source row matches or takes no clause. */
  private def updateOfWrittenKeys(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id, concat(c1, '+') as c1, c2, c3, ts + 100 as ts, dt from $sourceName where id in (2, 7, 8, 10)) s
       |on t.id = s.id
       |when matched then update set *
     """.stripMargin

  private def insertOnly(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id + 1 as id, c1, c2, c3, ts, dt from $sourceName where id in (1, 9)) s
       |on t.id = s.id
       |when not matched then insert *
     """.stripMargin

  private def deleteOnly(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id, dt from $sourceName where id in (4, 9)) s
       |on t.id = s.id
       |when matched then delete
     """.stripMargin

  private val afterClauses: Seq[Seq[Any]] = Seq(
    Seq(2L, "x2+", "y2", "z2", 120L, "p1"),
    Seq(3L, "x3", "y3", "z3", 20L, "p1"),
    Seq(5L, "a5", "b5", "c5", 10L, "p2"),
    Seq(6L, "a6", "b6", "c6", 10L, "p2"),
    Seq(7L, "x7+", "y7", "z7", 120L, "p2"),
    Seq(8L, "x8+", "y8", "z8", 120L, "p2"),
    Seq(10L, "x9", "y9", "z9", 20L, "p2"))

  for (indexType <- Seq("SIMPLE", "BLOOM"); partitioned <- Seq(true, false)) {
    test(s"Test MergeInto evaluates its clauses in the plan of the write ($indexType index, partitioned: $partitioned)") {
      // Key 2 of the insert-only statement is in the table, so its source row takes no clause.
      val merges = Seq[(String, String) => String](conditionalClauses, updateOfWrittenKeys, insertOnly, deleteOnly)
      assertResult(afterClauses, "the RDD write path")(
        mergeWithClausesInPlan(indexType, partitioned, dataFrameWritePath = false, clauseSourceRows, merges))
      assertResult(afterClauses, "the DataFrame write path")(
        mergeWithClausesInPlan(indexType, partitioned, dataFrameWritePath = true, clauseSourceRows, merges))
    }
  }

  /**
   * Clauses that read the stored row in a condition and in a value, and assign some of the columns: key 2 is the one
   * whose stored `c2` is `b2`, key 4 adds the stored `ts` to that of the source, and no stored `ts` is above 100.
   */
  private def clausesReadingStoredRow(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched and t.c2 = 'b2' then update set c1 = concat(t.c1, '/', s.c1)
       |when matched and s.op = 'expr' then update set c3 = s.c3, ts = t.ts + s.ts
       |when matched and t.ts > 100 then delete
       |when not matched and s.op = 'insert' then insert *
     """.stripMargin

  for (indexType <- Seq("SIMPLE", "BLOOM"); partitioned <- Seq(true, false)) {
    test(s"Test MergeInto evaluates clauses that read the stored row in the plan of the write ($indexType index, partitioned: $partitioned)") {
      val expected = Seq(
        Seq(1L, "a1", "b1", "c1", 10L, "p1"),
        Seq(2L, "a2/x2", "b2", "c2", 10L, "p1"),
        Seq(3L, "a3", "b3", "c3", 10L, "p1"),
        Seq(4L, "a4", "b4", "z4", 30L, "p2"),
        Seq(5L, "a5", "b5", "c5", 10L, "p2"),
        Seq(6L, "a6", "b6", "c6", 10L, "p2"),
        Seq(7L, "x7", "y7", "z7", 20L, "p2"))
      assertResult(expected, "the RDD write path")(
        mergeWithClausesInPlan(indexType, partitioned, dataFrameWritePath = false, clauseSourceRows, Seq(clausesReadingStoredRow)))
      assertResult(expected, "the DataFrame write path")(
        mergeWithClausesInPlan(indexType, partitioned, dataFrameWritePath = true, clauseSourceRows, Seq(clausesReadingStoredRow)))
    }
  }

  /**
   * Source rows by their `ts` against the stored 10: key 1 is behind and keeps its stored row, key 2 is equal and
   * key 3 ahead, and both are updated; the delete of key 4 is behind and applies all the same. Keys 5 and 7 come
   * twice, and the row with the greater `ts` is the one that updates and that is inserted.
   */
  private val orderedSourceRows: Seq[String] = Seq(
    "(1, 'x1', 'y1', 'z1', 5, 'p1', 'set')",
    "(2, 'x2', 'y2', 'z2', 10, 'p1', 'set')",
    "(3, 'x3', 'y3', 'z3', 20, 'p1', 'set')",
    "(4, 'x4', 'y4', 'z4', 5, 'p2', 'delete')",
    "(5, 'x5', 'y5', 'z5', 30, 'p2', 'set')",
    "(5, 'w5', 'w5', 'w5', 25, 'p2', 'set')",
    "(7, 'x7', 'y7', 'z7', 20, 'p2', 'set')",
    "(7, 'w7', 'w7', 'w7', 21, 'p2', 'set')")

  private def updateDeleteAndInsert(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched and s.op = 'delete' then delete
       |when matched then update set *
       |when not matched then insert *
     """.stripMargin

  /** Sets `c1` alone: the update of key 1 is behind the stored row by the `ts` it assigns, and that of key 3 ahead. */
  private def partialUpdateByOrdering(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id, concat(c1, '+') as c1, ts + 1 as ts, dt from $sourceName where id in (1, 3)) s
       |on t.id = s.id
       |when matched then update set c1 = s.c1, ts = s.ts
     """.stripMargin

  private val orderedMerges = Seq[(String, String) => String](updateDeleteAndInsert, partialUpdateByOrdering)

  private val afterOrderedMerges: Seq[Seq[Any]] = Seq(
    Seq(1L, "a1", "b1", "c1", 10L, "p1"),
    Seq(2L, "x2", "y2", "z2", 10L, "p1"),
    Seq(3L, "x3+", "y3", "z3", 21L, "p1"),
    Seq(5L, "x5", "y5", "z5", 30L, "p2"),
    Seq(6L, "a6", "b6", "c6", 10L, "p2"),
    Seq(7L, "w7", "w7", "w7", 21L, "p2"))

  for (partitioned <- Seq(true, false)) {
    test(s"Test MergeInto keeps the stored row an update is behind in the plan of the write (partitioned: $partitioned)") {
      assertResult(afterOrderedMerges, "the RDD write path")(mergeWithClausesInPlan(
        "SIMPLE", partitioned, dataFrameWritePath = false, orderedSourceRows, orderedMerges, orderingField = true))
      assertResult(afterOrderedMerges, "the DataFrame write path")(mergeWithClausesInPlan(
        "SIMPLE", partitioned, dataFrameWritePath = true, orderedSourceRows, orderedMerges, orderingField = true))
    }
  }

  /**
   * Under a bucket index with one bucket, keys 7 and 8 are new keys in a bucket that has a file group: the index
   * locates them in it whether or not it holds their key, and the payload class looks the key up there.
   */
  private val bucketSourceRows: Seq[String] = Seq(
    "(2, 'x2', 'y2', 'z2', 20, 'p1', 'u')",
    "(3, 'x3', 'y3', 'z3', 20, 'p1', 'other')",
    "(7, 'x7', 'y7', 'z7', 20, 'p2', 'i')",
    "(8, 'x8', 'y8', 'z8', 20, 'p1', 'u')")

  private def unchangedExcept(rows: Seq[Any]*): Seq[Seq[Any]] = {
    val changed = rows.map(row => row.head -> row).toMap
    ((1 to 6).map(i => Seq(i.toLong, s"a$i", s"b$i", s"c$i", 10L, if (i <= 3) "p1" else "p2")).map(row => changed.getOrElse(row.head, row))
      ++ rows.filterNot(row => row.head.asInstanceOf[Long] <= 6)).sortBy(_.head.asInstanceOf[Long])
  }

  private val inserted7And8 = Seq(Seq(7L, "x7", "y7", "z7", 20L, "p2"), Seq(8L, "x8", "y8", "z8", 20L, "p1"))

  // (case, event time ordering, statement, rows of a copy-on-write table)
  private val bucketCases: Seq[(String, Boolean, (String, String) => String, Seq[Seq[Any]])] = Seq(
    ("insert only", true, (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select * from $sourceName) s
         |on t.id = s.id
         |when not matched then insert *
       """.stripMargin,
      unchangedExcept(inserted7And8: _*)),
    ("conditional update and insert", false, (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select * from $sourceName) s
         |on t.id = s.id
         |when matched and s.op = 'u' then update set id = s.id, c1 = concat(s.c1, '+'), c2 = s.c2, c3 = s.c3, ts = s.ts, dt = s.dt
         |when not matched then insert *
       """.stripMargin,
      unchangedExcept(Seq(2L, "x2+", "y2", "z2", 20L, "p1") +: inserted7And8: _*)),
    ("update and insert ordered by event time", true, (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select * from $sourceName) s
         |on t.id = s.id
         |when matched then update set *
         |when not matched then insert *
       """.stripMargin,
      unchangedExcept(Seq(2L, "x2", "y2", "z2", 20L, "p1") +: Seq(3L, "x3", "y3", "z3", 20L, "p1") +: inserted7And8: _*)))

  for (tableType <- Seq("cow", "mor")) {
    test(s"Test MergeInto under a bucket index leaves its clauses to the payload class ($tableType)") {
      withSQLConf("hoodie.bucket.index.num.buckets" -> "1", "hoodie.compact.inline" -> "false") {
        bucketCases.foreach { case (name, orderingField, merge, expected) =>
          val rddRows = mergeWithClausesInPlan("BUCKET", partitioned = true, dataFrameWritePath = false, bucketSourceRows,
            Seq(merge), orderingField, tableType = tableType)
          // A merge-on-read table takes a new key of an existing bucket as an update of the payload, a known limitation.
          if (tableType == "cow") {
            assertResult(expected, s"$name: the RDD write path")(rddRows)
          }
          mergeWithClausesInPlan("BUCKET", partitioned = true, dataFrameWritePath = true, bucketSourceRows, Seq(merge),
            orderingField, expectedPath = ClausesInPayload, tableType = tableType,
            checkRows = rows => assertResult(rddRows, s"$name: the DataFrame write path")(rows))
        }
      }
    }
  }

  for (updateOnSameOrdering <- Seq(true, false)) {
    test(s"Test MergeInto applies an update whose ordering value equals the stored one as the payload class does ($updateOnSameOrdering)") {
      // The update of key 2 comes with the stored ts.
      val expected = if (updateOnSameOrdering) {
        afterOrderedMerges
      } else {
        afterOrderedMerges.map(row => if (row.head == 2L) Seq(2L, "a2", "b2", "c2", 10L, "p1") else row)
      }
      withSQLConf("hoodie.payload.update.on.same.ordering.field" -> updateOnSameOrdering.toString) {
        assertResult(expected, "the RDD write path")(mergeWithClausesInPlan(
          "SIMPLE", partitioned = true, dataFrameWritePath = false, orderedSourceRows, orderedMerges, orderingField = true))
        assertResult(expected, "the DataFrame write path")(mergeWithClausesInPlan(
          "SIMPLE", partitioned = true, dataFrameWritePath = true, orderedSourceRows, orderedMerges, orderingField = true))
      }
    }
  }

  test("Test MergeInto deletes by its clauses in the plan of the write under the merge handle that merges through the record merger") {
    withSQLConf("hoodie.write.merge.handle.class" -> "org.apache.hudi.io.HoodieWriteMergeHandle") {
      for (dataFrameWritePath <- Seq(false, true)) {
        val merges = Seq[(String, String) => String](conditionalClauses, updateOfWrittenKeys, insertOnly, deleteOnly)
        assertResult(afterClauses, s"commit time ordering, DataFrame write path: $dataFrameWritePath")(
          mergeWithClausesInPlan("SIMPLE", partitioned = true, dataFrameWritePath, clauseSourceRows, merges))
        // The delete of key 4 applies with a ts behind that of the stored row.
        assertResult(afterOrderedMerges, s"event time ordering, DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan(
          "SIMPLE", partitioned = true, dataFrameWritePath, orderedSourceRows, orderedMerges, orderingField = true))
      }
    }
  }

  for (logBlockFormat <- Seq("avro", "parquet")) {
    test(s"Test MergeInto evaluates its clauses in the plan of a write to a merge-on-read table ($logBlockFormat log blocks)") {
      withSQLConf("hoodie.compact.inline" -> "false", "hoodie.logfile.data.block.format" -> logBlockFormat) {
        // Clauses that read no stored row: updates of whole rows, deletes and inserts, appended to log files.
        val merges = Seq[(String, String) => String](conditionalClauses, updateOfWrittenKeys, deleteOnly)
        Seq(false, true).foreach { dataFrameWritePath =>
          assertResult(afterClauses.filterNot(_.head == 10L), s"DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan(
            "SIMPLE", partitioned = true, dataFrameWritePath, clauseSourceRows, merges, tableType = "mor"))
        }
      }
    }
  }

  test("Test MergeInto under commit time ordering applies an update behind the stored row whatever merger the options name") {
    // Key 1 is updated with a ts behind the stored one, which commit time ordering applies all the same.
    withSQLConf("hoodie.write.merge.handle.class" -> "org.apache.hudi.io.HoodieWriteMergeHandle",
      HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> "org.apache.hudi.DefaultSparkRecordMerger") {
      for (dataFrameWritePath <- Seq(false, true)) {
        assertResult(Seq(
          Seq(1L, "x1", "y1", "z1", 5L, "p1"),
          Seq(2L, "x2", "y2", "z2", 10L, "p1"),
          Seq(3L, "x3", "y3", "z3", 20L, "p1"),
          Seq(5L, "a5", "b5", "c5", 10L, "p2"),
          Seq(6L, "a6", "b6", "c6", 10L, "p2")), s"DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan(
          "SIMPLE", partitioned = true, dataFrameWritePath, orderedSourceRows.take(4), Seq(updateDeleteAndInsert),
          orderingField = true, tableProperties = Seq("hoodie.record.merge.mode" -> "COMMIT_TIME_ORDERING")))
      }
    }
  }

  /**
   * Joins on a source column of another name, skips the clauses whose condition is NULL, and reads a source column
   * it does not assign; then a source with its columns in another order and case updates and inserts all columns.
   */
  private val sourceShapes = Seq[(String, String) => String](
    (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select id as sid, c1, c2, c3, ts, dt, op, nullif(op, op) as flag from $sourceName) s
         |on t.id = s.sid
         |when matched and s.flag = 'x' then delete
         |when matched and not (s.flag = 'x') then update set id = s.sid, c1 = 'never'
         |when matched and s.op = 'set' then update set id = s.sid, c1 = concat(s.c1, s.op), c2 = s.c2
         |when matched then update set id = s.sid, c3 = s.c3
         |when not matched and s.op = 'insert' then insert (id, c1, c2, c3, ts, dt) values (s.sid, s.c1, s.c2, s.c3, s.ts, s.dt)
       """.stripMargin,
    (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select dt as DT, ts as TS, c3 as C3, c2 as C2, c1 as C1, id as ID from $sourceName where id in (3, 8)) s
         |on t.id = s.id
         |when matched and s.ts > 15 then update set *
         |when not matched then insert *
       """.stripMargin)

  for (partitioned <- Seq(true, false)) {
    test(s"Test MergeInto evaluates the clauses of sources of other shapes in the plan of the write (partitioned: $partitioned)") {
      val expected = Seq(
        Seq(1L, "a1", "b1", "z1", 10L, "p1"),
        Seq(2L, "x2set", "y2", "c2", 10L, "p1"),
        Seq(3L, "x3", "y3", "z3", 20L, "p1"),
        Seq(4L, "a4", "b4", "z4", 10L, "p2"),
        Seq(5L, "a5", "b5", "z5", 10L, "p2"),
        Seq(6L, "a6", "b6", "c6", 10L, "p2"),
        Seq(7L, "x7", "y7", "z7", 20L, "p2"),
        Seq(8L, "x8", "y8", "z8", 20L, "p2"))
      withSQLConf("spark.sql.caseSensitive" -> "false") {
        assertResult(expected, "the RDD write path")(
          mergeWithClausesInPlan("SIMPLE", partitioned, dataFrameWritePath = false, clauseSourceRows, sourceShapes))
        assertResult(expected, "the DataFrame write path")(
          mergeWithClausesInPlan("SIMPLE", partitioned, dataFrameWritePath = true, clauseSourceRows, sourceShapes))
      }
    }
  }

  test("Test MergeInto whose source has a column named like one the write adds is not written on the DataFrame write path") {
    def readsColumn(column: String): (String, String) => String = (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select id, c1, c2, c3, ts, dt, op as $column from $sourceName) s
         |on t.id = s.id
         |when matched and s.$column like 'set%' then update set c1 = s.$column
       """.stripMargin
    val expected = Seq(
      Seq(1L, "a1", "b1", "c1", 10L, "p1"),
      Seq(2L, "set", "b2", "c2", 10L, "p1"),
      Seq(3L, "set-first", "b3", "c3", 10L, "p1"),
      Seq(4L, "a4", "b4", "c4", 10L, "p2"),
      Seq(5L, "a5", "b5", "c5", 10L, "p2"),
      Seq(6L, "a6", "b6", "c6", 10L, "p2"))
    // The check holds every column the write adds alike, so one stands for them.
    for (column <- Seq("_hoodie_moved_partition"); dataFrameWritePath <- Seq(false, true)) {
      assertResult(expected, s"$column, DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan(
        "SIMPLE", partitioned = true, dataFrameWritePath, clauseSourceRows, Seq(readsColumn(column)), expectedPath = RddWritePath))
    }
  }

  test("Test MergeInto whose clauses read a source column the write drops from its rows does not take them in the plan") {
    withTempDir { tmp =>
      // Without falling back, the statement fails before it starts an instant, with the reason.
      withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key -> "false") {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id int, c1 string, ts long) using hudi
             | tblproperties (type = 'cow', primaryKey = 'id')
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values (1, 'a1', 10), (2, 'a2', 10)")
        def instants: Seq[String] = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)).setBasePath(tablePath).build()
          .getActiveTimeline.getInstants.asScala.map(_.toString).toSeq
        val before = instants
        val failure = intercept[HoodieNotSupportedException](spark.sql(
          s"""
             |merge into $tableName t
             |using (select 1 as id, 'b1' as c1, 11L as ts, 'I' as _hoodie_operation) s
             |on t.id = s.id
             |when matched then update set c1 = concat(s.c1, s._hoodie_operation)
       """.stripMargin))
        assert(failure.getMessage.contains("MERGE INTO clauses that read a column the rows of the write do not carry under a name of its own"),
          failure.getMessage)
        assertResult(before)(instants)
        checkAnswer(s"select id, c1, ts from $tableName order by id")(Seq(1, "a1", 10L), Seq(2, "a2", 10L))
      }
    }
  }

  test("Test MergeInto into a table that keeps its clauses from the plan of the write is told so before the write is set up") {
    withTempDir { tmp =>
      withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true") {
        val tableName = generateTableName
        // A table with a partial update mode, which the payload class gives it
        spark.sql(
          s"""
             |create table $tableName (id int, name string, ts long) using hudi
             | tblproperties (type = 'cow', primaryKey = 'id', preCombineField = 'ts',
             |  'hoodie.datasource.write.payload.class' = 'org.apache.hudi.common.model.PartialUpdateAvroPayload')
             | location '${tmp.getCanonicalPath}/$tableName'
       """.stripMargin)
        spark.sql(s"insert into $tableName values (1, 'a1', 10), (2, 'a2', 10)")
        // Whether the write path refused the clauses, and whether it had resolved the writer schema of the write then
        val offers = new CopyOnWriteArrayList[(Boolean, Boolean)]()
        DataFrameWritePath.listeningToSelections { (spec, reason) =>
          if (spec.mergeClauses.isDefined) {
            offers.add((reason.isDefined, spec.writerSchema.isDefined))
          }
        } {
          spark.sql(
            s"""
               |merge into $tableName t
               |using (select 1 as id, 'b1' as name, 11L as ts) s
               |on t.id = s.id
               |when matched then update set *
       """.stripMargin)
        }
        assertResult(Seq((true, false)))(offers.asScala.toSeq)
        checkAnswer(s"select id, name, ts from $tableName order by id")(Seq(1, "b1", 11L), Seq(2, "a2", 10L))
      }
    }
  }

  test("Test MergeInto into a table that keeps its clauses from the plan of the write fails without falling back") {
    withTempDir { tmp =>
      withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key -> "false") {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        // A table with a partial update mode, which the payload class gives it
        spark.sql(
          s"""
             |create table $tableName (id int, name string, ts long) using hudi
             | tblproperties (type = 'cow', primaryKey = 'id', preCombineField = 'ts',
             |  'hoodie.datasource.write.payload.class' = 'org.apache.hudi.common.model.PartialUpdateAvroPayload')
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values (1, 'a1', 10), (2, 'a2', 10)")
        def instants: Seq[String] = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)).setBasePath(tablePath).build()
          .getActiveTimeline.getInstants.asScala.map(_.toString).toSeq
        val before = instants
        val failure = intercept[HoodieNotSupportedException](spark.sql(
          s"""
             |merge into $tableName t
             |using (select 1 as id, 'b1' as name, 11L as ts) s
             |on t.id = s.id
             |when matched then update set *
       """.stripMargin))
        assert(failure.getMessage.contains("MERGE INTO clauses evaluated in the plan of a write that orders records by neither "
          + "commit time nor event time"),
          failure.getMessage)
        assertResult(before)(instants)
        checkAnswer(s"select id, name, ts from $tableName order by id")(Seq(1, "a1", 10L), Seq(2, "a2", 10L))
      }
    }
  }

  test("Test MergeInto keeps the last source row of a key of a table without an ordering field in the plan of the write") {
    // Each key comes twice, and the second branch of the union is the later one of the source.
    val lastRowOfEachKey: (String, String) => String = (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select id, c1, c2, c3, ts, dt from $sourceName where c1 like 'x%'
         |  union all select id, c1, c2, c3, ts, dt from $sourceName where c1 like 'w%') s
         |on t.id = s.id
         |when matched then update set *
         |when not matched then insert *
       """.stripMargin
    assertResult(Seq(
      Seq(1L, "a1", "b1", "c1", 10L, "p1"),
      Seq(2L, "a2", "b2", "c2", 10L, "p1"),
      Seq(3L, "a3", "b3", "c3", 10L, "p1"),
      Seq(4L, "a4", "b4", "c4", 10L, "p2"),
      Seq(5L, "w5", "w5", "w5", 25L, "p2"),
      Seq(6L, "a6", "b6", "c6", 10L, "p2"),
      Seq(7L, "w7", "w7", "w7", 21L, "p2")))(
      mergeWithClausesInPlan("SIMPLE", partitioned = true, dataFrameWritePath = true,
        orderedSourceRows.filter(row => row.startsWith("(5,") || row.startsWith("(7,")), Seq(lastRowOfEachKey)))
  }

  test("Test MergeInto with two source rows of a new key of a table without an ordering field") {
    // Key 7 comes twice, the second copy later in the source. The first copy takes the insert clause, and the second
    // one too where it is flagged so; an update clause makes the statement an upsert.
    def statement(update: Boolean, secondFlag: String): (String, String) => String = (tableName, sourceName) =>
      s"""
         |merge into $tableName t
         |using (select id, c1, c2, c3, ts, dt, 'y' as flag from $sourceName where id = 7
         |  union all select id, concat(c1, '-2') as c1, c2, c3, ts, dt, '$secondFlag' as flag from $sourceName where id = 7) s
         |on t.id = s.id
         |${if (update) "when matched then update set *" else ""}
         |when not matched and s.flag = 'y' then insert *
       """.stripMargin
    val sourceRows = Seq("(7, 'x7', 'y7', 'z7', 20, 'p2', 'insert')")
    val first = Seq(7L, "x7", "y7", "z7", 20L, "p2")
    val second = Seq(7L, "x7-2", "y7", "z7", 20L, "p2")
    // (update clause, flag of the second copy, rows of key 7). The paths agree: an upsert keeps the last copy of a key
    // before its clauses on both, where an insert-only statement evaluates the clauses on each copy and keeps the last
    // copy they insert.
    val cases = Seq((false, "n", Seq(first)), (false, "y", Seq(second)), (true, "n", Seq.empty), (true, "y", Seq(second)))
    cases.foreach { case (update, secondFlag, expected) =>
      Seq(false, true).foreach { dataFrameWritePath =>
        assertResult(expected, s"update clause: $update, second copy flagged $secondFlag, DataFrame write path: $dataFrameWritePath")(
          mergeWithClausesInPlan("SIMPLE", partitioned = true, dataFrameWritePath, sourceRows, Seq(statement(update, secondFlag)))
            .filter(_.head == 7L))
      }
    }
  }

  test("Test MergeInto that reads the stored row of a table with schema on read leaves its clauses to the payload class") {
    withTempDir { tmp =>
      withSQLConf("hoodie.schema.on.read.enable" -> "true", DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true") {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id int, name string, price double, ts long) using hudi
             | tblproperties (type = 'cow', primaryKey = 'id')
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values (1, 'a1', 10.0, 10), (2, 'a2', 20.0, 10)")
        // The base file holds the column under the name it was written with.
        spark.sql(s"alter table $tableName rename column name to label")
        val writes = HoodieDataFrameWriter.writeCount(tablePath)
        val clauseWrites = HoodieDataFrameWriter.mergeClauseWriteCount(tablePath)
        spark.sql(
          s"""
             |merge into $tableName t
             |using (select 1 as id, 11.0D as price) s
             |on t.id = s.id
             |when matched then update set price = s.price
       """.stripMargin)
        assertResult(writes + 1)(HoodieDataFrameWriter.writeCount(tablePath))
        assertResult(clauseWrites)(HoodieDataFrameWriter.mergeClauseWriteCount(tablePath))
        checkAnswer(s"select id, label, price from $tableName order by id")(Seq(1, "a1", 11.0), Seq(2, "a2", 20.0))
      }
    }
  }

  /** Two DELETE clauses with an UPDATE clause between them: key 3 takes the update, as its row fails the first DELETE. */
  private def twoDeleteClauses(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched and s.op = 'delete' then delete
       |when matched and s.op = 'set-first' then update set *
       |when matched and s.op like 'set%' then delete
     """.stripMargin

  test("Test MergeInto with more than one DELETE clause evaluates its clauses in the plan of the write") {
    assertResult(Seq(
      Seq(3L, "x3", "y3", "z3", 20L, "p1"),
      Seq(4L, "a4", "b4", "c4", 10L, "p2"),
      Seq(5L, "a5", "b5", "c5", 10L, "p2"),
      Seq(6L, "a6", "b6", "c6", 10L, "p2")))(
      mergeWithClausesInPlan("SIMPLE", partitioned = true, dataFrameWritePath = true, clauseSourceRows, Seq(twoDeleteClauses)))
    // The payload class of the RDD write path takes a single DELETE clause.
    val failure = intercept[Exception](
      mergeWithClausesInPlan("SIMPLE", partitioned = true, dataFrameWritePath = false, clauseSourceRows, Seq(twoDeleteClauses)))
    assert(failure.getMessage.contains("Only one deleting action is supported in MERGE INTO statement"))
  }

  for (dataFrameWritePath <- Seq(true, false)) {
    test(s"Test MergeInto reports what it wrote as the metrics of the statement (DataFrame write path: $dataFrameWritePath)") {
      withTempDir { tmp =>
        withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString) {
          val tableName = generateTableName
          spark.sql(
            s"""
               |create table $tableName (id int, c1 string, ts long) using hudi
               | tblproperties (type = 'cow', primaryKey = 'id')
               | location '${tmp.getCanonicalPath}/$tableName'
       """.stripMargin)
          spark.sql(s"insert into $tableName values " + (1 to 6).map(i => s"($i, 'a$i', 10)").mkString(", "))
          // Updates keys 1 and 2, deletes key 3, and inserts keys 7 and 8.
          val merged = spark.sql(
            s"""
               |merge into $tableName t
               |using (${Seq((1, "a1+"), (2, "a2+"), (3, "a3+"), (7, "a1"), (8, "a2"))
              .map { case (id, c1) => s"select $id as id, '$c1' as c1, 10L as ts" }.mkString(" union all ")}) s
               |on t.id = s.id
               |when matched and s.id = 3 then delete
               |when matched then update set *
               |when not matched then insert *
       """.stripMargin)
          val metrics = merged.queryExecution.executedPlan.collectFirst {
            case result: CommandResultExec => result.commandPhysicalPlan.metrics.map { case (name, metric) => name -> metric.value }
          }.get
          assertResult(2L)(metrics(HoodieCommandMetrics.NUM_UPDATE_ROWS_KEY))
          assertResult(1L)(metrics(HoodieCommandMetrics.NUM_DELETE_ROWS_KEY))
          assertResult(2L)(metrics(HoodieCommandMetrics.NUM_INSERT_ROWS_KEY))
          assertResult(7L)(metrics(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY))
          checkAnswer(s"select id, c1 from $tableName order by id")(
            Seq(1, "a1+"), Seq(2, "a2+"), Seq(4, "a4"), Seq(5, "a5"), Seq(6, "a6"), Seq(7, "a1"), Seq(8, "a2"))
        }
      }
    }
  }

  /**
   * Source rows by their `ts` against the stored 10: key 1 is ahead, key 2 behind and key 3 equal; keys 7 and 8 are
   * new.
   */
  private val eventTimeSourceRows: Seq[String] = Seq(
    "(1, 'x1', 'y1', 'z1', 20, 'p1', 'u')",
    "(2, 'x2', 'y2', 'z2', 5, 'p1', 'u')",
    "(3, 'x3', 'y3', 'z3', 10, 'p1', 'u')",
    "(7, 'x7', 'y7', 'z7', 20, 'p2', 'u')",
    "(8, 'x8', 'y8', 'z8', 20, 'p2', 'n')")

  private def updateOrInsert(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName where op = 'u') s
       |on t.id = s.id
       |when matched then update set *
       |when not matched then insert *
     """.stripMargin

  /** Updates key 1 behind the `ts` of 20 its log file holds, though ahead of its base file, and key 3 ahead. */
  private def updateBehindLogFile(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id, concat(c1, '+') as c1, c2, c3, if(id = 1, 15L, 30L) as ts, dt from $sourceName where id in (1, 3)) s
       |on t.id = s.id
       |when matched then update set *
     """.stripMargin

  /** Inserts only: key 2 is located in the table and takes no clause, key 8 is new. */
  private def insertOnlyOfLocatedAndNewKey(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName where id in (2, 8)) s
       |on t.id = s.id
       |when not matched then insert *
     """.stripMargin

  for (indexType <- Seq("SIMPLE", "BLOOM")) {
    test(s"Test MergeInto evaluates clauses that read no stored field of a merge-on-read table ordered by event time in "
      + s"the plan of the write ($indexType index)") {
      // Each update is appended to the log files, and the read keeps the row with the greatest ts: the base row of key
      // 2, and for key 1 the update before.
      val expected = unchangedExcept(
        Seq(1L, "x1", "y1", "z1", 20L, "p1"),
        Seq(3L, "x3+", "y3", "z3", 30L, "p1"),
        Seq(7L, "x7", "y7", "z7", 20L, "p2"),
        Seq(8L, "x8", "y8", "z8", 20L, "p2"))
      val merges = Seq[(String, String) => String](updateOrInsert, updateBehindLogFile, insertOnlyOfLocatedAndNewKey)
      Seq(false, true).foreach { dataFrameWritePath =>
        assertResult(expected, s"DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan(indexType, partitioned = true,
          dataFrameWritePath, eventTimeSourceRows, merges, orderingField = true, tableType = "mor"))
      }
    }
  }

  /** Updates key 1 assigning `c1` alone of the data columns, and `ts` with `assignsTs`, and inserts key 7. */
  private def updateAssigningSomeColumns(assignsTs: Boolean)(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched then update set id = s.id, c1 = s.c1${if (assignsTs) ", ts = s.ts" else ""}
       |when not matched then insert *
     """.stripMargin

  private val updateAndInsertRows = Seq("(1, 'x1', 'y1', 'z1', 20, 'p1', 'u')", "(7, 'x7', 'y7', 'z7', 20, 'p2', 'i')")

  /** The rows of both write paths for [[updateAssigningSomeColumns]] on a merge-on-read table without partial log blocks. */
  private def updatesAssigningSomeColumns(tableVersion: String, partialUpdates: String, orderingField: Boolean): Seq[Seq[Seq[Any]]] =
    withSQLConf(DataSourceWriteOptions.ENABLE_MERGE_INTO_PARTIAL_UPDATES.key -> partialUpdates) {
      Seq(false, true).map(dataFrameWritePath => mergeWithClausesInPlan("SIMPLE", partitioned = false, dataFrameWritePath,
        updateAndInsertRows, Seq(updateAssigningSomeColumns(orderingField)), orderingField,
        tableProperties = Seq("hoodie.write.table.version" -> tableVersion), expectedPath = ClausesInPayload, tableType = "mor"))
    }

  // Without partial log blocks, on table version 6 or with them disabled, the payload class evaluates an update of a
  // merge-on-read table on the source row alone, and writes the columns it leaves unassigned as nulls.
  for ((tableVersion, partialUpdates) <- Seq(("6", "true"), ("8", "false")); orderingField <- Seq(false, true)) {
    val variant = s"table version $tableVersion, partial updates: $partialUpdates, ordering field: $orderingField"

    test(s"Test MergeInto leaves an update that assigns some columns of a merge-on-read table without partial log blocks "
      + s"to the payload class ($variant)") {
      val Seq(rddRows, dataFrameRows) = updatesAssigningSomeColumns(tableVersion, partialUpdates, orderingField)
      assertResult(rddRows, "the DataFrame write path against the RDD write path")(dataFrameRows)
      assertResult(Seq(1L, "x1"))(rddRows.head.take(2))
      assertResult(unchangedExcept(Seq(7L, "x7", "y7", "z7", 20L, "p2")).tail)(rddRows.tail)
    }

    // Ignored for a defect of the payload path: the update writes nulls to the columns it leaves unassigned, which
    // replace the stored values of key 1 (MergeIntoHoodieTableCommand, PartialAssignmentMode.ORIGINAL_VALUE).
    ignore(s"Test MergeInto keeps the columns an update leaves unassigned on a merge-on-read table without partial log blocks ($variant)") {
      updatesAssigningSomeColumns(tableVersion, partialUpdates, orderingField).foreach { rows =>
        assertResult(unchangedExcept(Seq(1L, "x1", "b1", "c1", if (orderingField) 20L else 10L, "p1"),
          Seq(7L, "x7", "y7", "z7", 20L, "p2")))(rows)
      }
    }
  }

  /**
   * Deletes the matched keys whose `op` is `delete`, updates the others assigning `c1` alone of the data columns and
   * `ts` with `assignsTs`, and inserts the keys it does not match.
   */
  private def partialUpdateDeleteAndInsert(assignsTs: Boolean)(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched and s.op = 'delete' then delete
       |when matched then update set id = s.id, c1 = s.c1${if (assignsTs) ", ts = s.ts" else ""}
       |when not matched then insert *
     """.stripMargin

  // Key 7 goes to the partition of key 1, whose small base file takes no insert while the statement updates it.
  private val partialUpdateRows = Seq(
    "(1, 'x1', 'y1', 'z1', 20, 'p1', 'u')", "(2, 'x2', 'y2', 'z2', 5, 'p1', 'delete')", "(7, 'x7', 'y7', 'z7', 20, 'p1', 'i')")

  for (logBlockFormat <- Seq("avro", "parquet"); orderingField <- Seq(true, false)) {
    test(s"Test MergeInto appends an update that assigns some columns of a merge-on-read table as a partial update in "
      + s"the plan of the write ($logBlockFormat log blocks and ${if (orderingField) "an" else "no"} ordering field)") {
      withSQLConf("hoodie.logfile.data.block.format" -> logBlockFormat) {
        // Under event time ordering the update assigns the ordering field, and the delete of key 2 is behind its stored row.
        val inserted = Seq(7L, "x7", "y7", "z7", 20L, "p1")
        val merges = Seq(true) ++ (if (orderingField) Seq.empty else Seq(false))
        merges.foreach { assignsTs =>
          val expected = unchangedExcept(Seq(1L, "x1", "b1", "c1", if (assignsTs) 20L else 10L, "p1"), inserted)
            .filterNot(row => !orderingField && row.head == 2L)
          Seq(false, true).foreach { dataFrameWritePath =>
            assertResult(expected, s"DataFrame write path: $dataFrameWritePath, assigns ts: $assignsTs")(mergeWithClausesInPlan("SIMPLE",
              partitioned = true, dataFrameWritePath, partialUpdateRows, Seq(partialUpdateDeleteAndInsert(assignsTs)), orderingField,
              tableType = "mor"))
          }
        }
      }
    }
  }

  /**
   * Deletes the matched keys whose `op` is `delete` and updates the others, setting `ts` from a source column of
   * another name. The delete carries the ordering value of the source column `ts`, not the one the update assigns.
   */
  private def deleteOrUpdateFromOtherOrderingColumn(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id, c1, c2, c3, ts, cast(c3 as bigint) as ets, dt, op from $sourceName) s
       |on t.id = s.id
       |when matched and s.op = 'delete' then delete
       |when matched then update set id = s.id, c1 = s.c1, c2 = s.c2, c3 = s.c3, ts = s.ets, dt = s.dt
     """.stripMargin

  /**
   * As [[deleteOrUpdateFromOtherOrderingColumn]] from a source without a column `ts`: the delete carries the value
   * the update assigns `ts`.
   */
  private def deleteOrUpdateWithoutOrderingColumn(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id, c1, c2, c3, cast(c3 as bigint) as ets, dt, op from $sourceName) s
       |on t.id = s.id
       |when matched and s.op = 'delete' then delete
       |when matched then update set id = s.id, c1 = s.c1, c2 = s.c2, c3 = s.c3, ts = s.ets, dt = s.dt
     """.stripMargin

  /**
   * Against the stored `ts` of 10: by `ts`, the delete of key 1 is behind, that of key 2 ahead, that of key 4 equal;
   * by `ets`, the delete of key 1 is ahead and those of keys 2 and 4 behind.
   */
  private val deletesByOrderingRows = Seq(
    "(1, 'd1', 'd1', '50', 5, 'p1', 'delete')",
    "(2, 'd2', 'd2', '5', 50, 'p1', 'delete')",
    "(3, 'u3', 'u3', '60', 1, 'p1', 'set')",
    "(4, 'd4', 'd4', '0', 10, 'p2', 'delete')")

  for (logBlockFormat <- Seq("avro", "parquet")) {
    test(s"Test MergeInto deletes from a merge-on-read table by the ordering value of the source column of the ordering field "
      + s"($logBlockFormat log blocks)") {
      withSQLConf("hoodie.logfile.data.block.format" -> logBlockFormat) {
        val updated = unchangedExcept(Seq(3L, "u3", "u3", "60", 60L, "p1"))
        Seq((deleteOrUpdateFromOtherOrderingColumn _, Seq(2L, 4L)), (deleteOrUpdateWithoutOrderingColumn _, Seq(1L))).foreach {
          case (merge, deleted) =>
            Seq(false, true).foreach { dataFrameWritePath =>
              assertResult(updated.filterNot(row => deleted.contains(row.head)), s"DataFrame write path: $dataFrameWritePath")(
                mergeWithClausesInPlan("SIMPLE", partitioned = true, dataFrameWritePath, deletesByOrderingRows, Seq(merge),
                  orderingField = true, tableType = "mor"))
            }
        }
      }
    }
  }

  private def updateOfEveryColumn(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched then update set *
     """.stripMargin

  private def updateOfFirstColumn(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched then update set id = s.id, c1 = s.c1, ts = s.ts
     """.stripMargin

  private val deleteKeyOne: String => String = tableName => s"delete from $tableName where id = 1"

  private def updateRows(ts: Int): Seq[String] = Seq(s"(1, 'x1', 'y1', 'z1', $ts, 'p1', 'u')", s"(2, 'x2', 'y2', 'z2', $ts, 'p1', 'u')")

  /** The rows of both write paths after key 1 is deleted by Spark SQL DELETE and the statement updates keys 1 and 2. */
  private def updatesOfDeletedKey(orderingField: Boolean,
                                  ts: Int,
                                  merge: (String, String) => String,
                                  expectedPath: WritePath): Seq[Seq[Seq[Any]]] =
    Seq(false, true).map(dataFrameWritePath => mergeWithClausesInPlan("SIMPLE", partitioned = true, dataFrameWritePath,
      updateRows(ts), Seq(merge), orderingField, expectedPath = expectedPath, tableType = "mor", before = Seq(deleteKeyOne)))

  // The index locates key 1 in the base file that still holds it after the delete, so the statement takes it as
  // matched, and the update meets the delete when the table is read.
  test("Test MergeInto updates a key deleted in a log file of a merge-on-read table") {
    // Under commit time ordering the update wins over the delete whatever its ordering value.
    updatesOfDeletedKey(orderingField = false, 5, updateOfEveryColumn, ClausesInPlan).foreach { rows =>
      assertResult(unchangedExcept(Seq(1L, "x1", "y1", "z1", 5L, "p1"), Seq(2L, "x2", "y2", "z2", 5L, "p1")))(rows)
    }
    // Under event time ordering an update ahead of the deleted row wins; a partial update takes the columns it leaves
    // unassigned from the deleted row.
    updatesOfDeletedKey(orderingField = true, 20, updateOfEveryColumn, ClausesInPlan).foreach { rows =>
      assertResult(unchangedExcept(Seq(1L, "x1", "y1", "z1", 20L, "p1"), Seq(2L, "x2", "y2", "z2", 20L, "p1")))(rows)
    }
    updatesOfDeletedKey(orderingField = true, 20, updateOfFirstColumn, ClausesInPlan).foreach { rows =>
      assertResult(unchangedExcept(Seq(1L, "x1", "b1", "c1", 20L, "p1"), Seq(2L, "x2", "b2", "c2", 20L, "p1")))(rows)
    }
    // An update behind the deleted row is appended all the same: both write paths give the same rows (see the
    // ignored test below for which).
    val Seq(rddRows, dataFrameRows) = updatesOfDeletedKey(orderingField = true, 5, updateOfEveryColumn, ClausesInPlan)
    assertResult(rddRows, "the DataFrame write path against the RDD write path")(dataFrameRows)
    assertResult(unchangedExcept().tail)(rddRows.filterNot(_.head == 1L))
  }

  // Ignored for a defect of Spark SQL DELETE: on a merge-on-read table ordered by event time the delete it writes
  // does not carry the ordering value of the row it deletes (the statement projects the record key and the columns
  // of its condition only), so an update behind that row wins over the delete in the log files and then loses to
  // the row in the base file, which comes back with the values it had before the delete.
  ignore("Test MergeInto does not bring back a row Spark SQL DELETE removed from a merge-on-read table with an update behind it") {
    updatesOfDeletedKey(orderingField = true, 5, updateOfEveryColumn, ClausesInPlan).foreach { rows =>
      assert(!rows.contains(Seq(1L, "a1", "b1", "c1", 10L, "p1")), rows)
    }
  }

  // Ignored for a defect of the file group reader: under commit time ordering, merging a partial update with a delete
  // of its key in the log files fails with a NullPointerException in OverwriteWithLatestSparkRecordMerger.partialMerge.
  ignore("Test MergeInto partially updates a key deleted in a log file of a merge-on-read table ordered by commit time") {
    updatesOfDeletedKey(orderingField = false, 5, updateOfFirstColumn, ClausesInPlan).foreach { rows =>
      assertResult(Seq(1L, "x1"))(rows.head.take(2))
    }
  }

  /**
   * Creates a merge-on-read table under the simple index holding key 1 twice in one base file, with `c1` of the
   * copies the `statuses` in order, runs the statement and returns the rows of the table. The statement has to take
   * the `expectedPath` on the DataFrame write path.
   */
  private def mergeIntoKeyHeldTwice(dataFrameWritePath: Boolean,
                                    statuses: Seq[String],
                                    merge: String => String,
                                    expectedPath: WritePath,
                                    writesPositions: Boolean = true): Seq[Seq[Any]] = {
    var rows: Seq[Seq[Any]] = Seq.empty
    withTempDir { tmp =>
      withSQLConf("hoodie.index.type" -> "SIMPLE", "hoodie.write.record.positions" -> writesPositions.toString,
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString) {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(s"create table $tableName (id bigint, c1 string, c2 string, ts bigint) using hudi " +
          s"tblproperties (type = 'mor', primaryKey = 'id') location '$tablePath'")
        withSQLConf("hoodie.spark.sql.insert.into.operation" -> "insert") {
          spark.sql(s"insert into $tableName values (1, '${statuses.head}', 'b', 10), (1, '${statuses(1)}', 'b', 10), (2, 'keep', 'b', 10)")
        }
        assertResult(1)(spark.sql(s"select distinct _hoodie_file_name from $tableName").count())
        val before = Seq(HoodieDataFrameWriter.writeCount(tablePath), HoodieDataFrameWriter.mergeClauseWriteCount(tablePath))
        spark.sql(merge(tableName))
        val path = if (dataFrameWritePath) expectedPath else RddWritePath
        assertResult(before.zip(Seq(path != RddWritePath, path == ClausesInPlan)).map { case (count, more) => count + (if (more) 1 else 0) },
          s"the statement did not take the expected write path")(
          Seq(HoodieDataFrameWriter.writeCount(tablePath), HoodieDataFrameWriter.mergeClauseWriteCount(tablePath)))
        rows = spark.sql(s"select id, c1, c2, ts from $tableName order by id, c1").collect().map(_.toSeq).toSeq
      }
    }
    rows
  }

  private def updateOfPurgedCopy(tableName: String): String =
    s"merge into $tableName t using (select 1L as id) s on t.id = s.id when matched and t.c1 = 'purge' then update set c1 = 'updated'"

  private def deleteOfPurgedCopy(tableName: String): String =
    s"merge into $tableName t using (select 1L as id) s on t.id = s.id when matched and t.c1 = 'purge' then delete"

  private def updateOfEveryCopy(tableName: String): String =
    s"merge into $tableName t using (select 1L as id, 'y' as c2, 20L as ts) s on t.id = s.id " +
      "when matched then update set id = s.id, c1 = 'updated', c2 = s.c2, ts = s.ts"

  private def deleteOfEveryCopy(tableName: String): String =
    s"merge into $tableName t using (select 1L as id) s on t.id = s.id when matched then delete"

  for (statuses <- Seq(Seq("keep", "purge"), Seq("purge", "keep"))) {
    test(s"Test MergeInto updates and deletes the copies of a key a merge-on-read base file holds twice (${statuses.mkString(", ")})") {
      assumeMergedFileSlices()
      Seq(false, true).foreach { dataFrameWritePath =>
        // A statement that reads the target pairs each copy with the stored row at its position.
        assertResult(Seq(Seq(1L, "keep", "b", 10L), Seq(1L, "updated", "b", 10L), Seq(2L, "keep", "b", 10L)))(
          mergeIntoKeyHeldTwice(dataFrameWritePath, statuses, updateOfPurgedCopy, ClausesInPlan))
        assertResult(Seq(Seq(1L, "keep", "b", 10L), Seq(2L, "keep", "b", 10L)))(
          mergeIntoKeyHeldTwice(dataFrameWritePath, statuses, deleteOfPurgedCopy, ClausesInPlan))
        // One that does not evaluates the clauses for each copy the index locates.
        assertResult(Seq(Seq(1L, "updated", "y", 20L), Seq(1L, "updated", "y", 20L), Seq(2L, "keep", "b", 10L)))(
          mergeIntoKeyHeldTwice(dataFrameWritePath, statuses, updateOfEveryCopy, ClausesInPlan))
        assertResult(Seq(Seq(2L, "keep", "b", 10L)))(
          mergeIntoKeyHeldTwice(dataFrameWritePath, statuses, deleteOfEveryCopy, ClausesInPlan))
      }
    }

    // Ignored for a defect of the file group reader: without record positions in the log blocks it merges a log
    // record of a key into the first base row of the key alone, and a delete of the key into every row of it, so an
    // update or a delete of one copy of a key held twice in a base file lands on the other copy, or on both.
    ignore(s"Test MergeInto updates and deletes the copies of a key a merge-on-read base file holds twice without record "
      + s"positions (${statuses.mkString(", ")})") {
      assertResult(Seq(Seq(1L, "keep", "b", 10L), Seq(1L, "updated", "b", 10L), Seq(2L, "keep", "b", 10L)))(mergeIntoKeyHeldTwice(
        dataFrameWritePath = false, statuses, updateOfPurgedCopy, RddWritePath, writesPositions = false))
      assertResult(Seq(Seq(1L, "keep", "b", 10L), Seq(2L, "keep", "b", 10L)))(mergeIntoKeyHeldTwice(
        dataFrameWritePath = false, statuses, deleteOfPurgedCopy, RddWritePath, writesPositions = false))
      assertResult(Seq(Seq(1L, "updated", "y", 20L), Seq(1L, "updated", "y", 20L), Seq(2L, "keep", "b", 10L)))(mergeIntoKeyHeldTwice(
        dataFrameWritePath = false, statuses, updateOfEveryCopy, RddWritePath, writesPositions = false))
    }
  }

  private val updateKeyOne: String => String = tableName => s"update $tableName set c1 = 'l1', ts = 20 where id = 1"

  private val deleteKeyTwo: String => String = tableName => s"delete from $tableName where id = 2"

  /**
   * Updates the keys whose stored `c1`, as the log files leave it, starts with `l`, from that `c1`, and inserts the
   * keys it does not match: key 1, updated in a log file, is matched; key 2, deleted in a log file, has no live copy;
   * key 3 takes no clause; key 7 is new.
   */
  private def updateFromMergedTarget(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched and t.c1 like 'l%' then update set c1 = concat(t.c1, s.c1), ts = s.ts
       |when not matched then insert *
     """.stripMargin

  private val mergedTargetRows = Seq(
    "(1, 'x1', 'y1', 'z1', 25, 'p1', 'u')", "(2, 'x2', 'y2', 'z2', 30, 'p1', 'u')", "(3, 'x3', 'y3', 'z3', 30, 'p1', 'u')",
    "(7, 'x7', 'y7', 'z7', 30, 'p2', 'i')")

  for (indexType <- Seq("SIMPLE", "BLOOM"); orderingField <- Seq(true, false)) {
    test(s"Test MergeInto evaluates clauses that read the target of a merge-on-read table on its merged rows in the plan "
      + s"of the write ($indexType index, ordering field: $orderingField)") {
      assumeMergedFileSlices()
      // Key 2 has no live copy: under event time ordering with an ordering field its row is dropped, and otherwise
      // it is inserted at the location of its deleted copy.
      val keyTwo = if (orderingField) Seq.empty else Seq(Seq(2L, "x2", "y2", "z2", 30L, "p1"))
      val expected = (unchangedExcept(Seq(1L, "l1x1", "b1", "c1", 25L, "p1"), Seq(7L, "x7", "y7", "z7", 30L, "p2"))
        .filterNot(_.head == 2L) ++ keyTwo).sortBy(_.head.asInstanceOf[Long])
      Seq(false, true).foreach { dataFrameWritePath =>
        assertResult(expected, s"DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan(indexType, partitioned = true,
          dataFrameWritePath, mergedTargetRows, Seq(updateFromMergedTarget), orderingField, tableType = "mor",
          before = Seq(updateKeyOne, deleteKeyTwo)))
      }
    }
  }

  /** The nodes of the plan of each write command `statement` runs, each plan as a list of its nodes. */
  private def writeCommandPlans(statement: String): Seq[Seq[SparkPlanInfo]] = {
    val commands = new CopyOnWriteArrayList[SparkPlanInfo]()
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart if start.sparkPlanInfo.nodeName == "Execute HoodieDataFrameWriteCommand" =>
          commands.add(start.sparkPlanInfo)
        case _ =>
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      spark.sql(statement)
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    def nodes(plan: SparkPlanInfo): Seq[SparkPlanInfo] = plan +: plan.children.flatMap(nodes)
    commands.asScala.toSeq.map(nodes)
  }

  test("Test MergeInto that reads the target of a merge-on-read table adds no exchange to the join of its tagging") {
    assumeMergedFileSlices()
    withTempDir { tmp =>
      // The stored keys are not broadcast, so the tagging of a statement that reads no stored row is a sort-merge join.
      withSQLConf("hoodie.index.type" -> "SIMPLE", DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
        val tableName = generateTableName
        spark.sql(s"create table $tableName (id bigint, c1 string, ts bigint) using hudi tblproperties (type = 'mor', primaryKey = 'id') "
          + s"location '${tmp.getCanonicalPath}/$tableName'")
        spark.sql(s"insert into $tableName values (1, 'a1', 10), (2, 'a2', 10), (3, 'a3', 10)")
        spark.sql(s"update $tableName set c1 = 'l1' where id = 1")
        val Seq(sourceOnly) = writeCommandPlans(s"merge into $tableName t using (select 3L as id, 'z' as c1, 30L as ts) s "
          + "on t.id = s.id when matched then update set * when not matched then insert *")
        val Seq(readsTarget) = writeCommandPlans(s"merge into $tableName t using (select 1L as id, 'x' as c1, 20L as ts "
          + "union all select 4L, 'y', 20L) s on t.id = s.id when matched and t.c1 = 'l1' then update set c1 = concat(t.c1, s.c1) "
          + "when not matched then insert *")
        checkAnswer(s"select id, c1, ts from $tableName order by id")(
          Seq(1L, "l1x", 10L), Seq(2L, "a2", 10L), Seq(3L, "z", 30L), Seq(4L, "y", 20L))
        assert(readsTarget.exists(_.nodeName == "MergedFileSliceScan"), readsTarget.map(_.nodeName))
        // The stored rows of a key are kept from the rows of the sort-merge join as they come, without an exchange,
        // a sort or a window of their own.
        val copies = readsTarget.filter(_.nodeName == "LiveCopiesOfKey")
        assertResult(1, readsTarget.map(_.nodeName))(copies.size)
        def belowProjections(node: SparkPlanInfo): SparkPlanInfo =
          if (node.nodeName == "Project") belowProjections(node.children.head) else node
        assertResult("SortMergeJoin")(belowProjections(copies.head.children.head).nodeName)
        assert(!readsTarget.exists(_.nodeName.contains("Window")), readsTarget.map(_.nodeName))
        Seq("Exchange", "Sort").foreach { node =>
          assertResult(sourceOnly.count(_.nodeName.contains(node)), s"$node nodes: ${readsTarget.map(_.nodeName)}")(
            readsTarget.count(_.nodeName.contains(node)))
        }
      }
    }
  }

  test("Test MergeInto that reads the target of a merge-on-read table writes a stored row once for source rows of one key") {
    assumeMergedFileSlices()
    // Key 1 is matched by two source rows, and key 2, deleted in a log file, takes the insert clause for two source
    // rows, at its location: each key is written once.
    val written = Seq(false, true).map { dataFrameWritePath =>
      var rowsAndWrites: (Seq[Seq[Any]], Long) = null
      withTempDir { tmp =>
        withSQLConf("hoodie.index.type" -> "SIMPLE", DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString) {
          val tableName = generateTableName
          val tablePath = s"${tmp.getCanonicalPath}/$tableName"
          spark.sql(s"create table $tableName (id bigint, c1 string, ts bigint) using hudi tblproperties (type = 'mor', primaryKey = 'id') "
            + s"location '$tablePath'")
          spark.sql(s"insert into $tableName values (1, 'a1', 10), (2, 'a2', 10), (3, 'a3', 10)")
          spark.sql(s"delete from $tableName where id = 2")
          val clauseWrites = HoodieDataFrameWriter.mergeClauseWriteCount(tablePath)
          val merged = spark.sql(s"merge into $tableName t using (${Seq(1, 1, 2, 2).map(id => s"select ${id}L as id, 'x$id' as c1, 20L as ts")
            .mkString(" union all ")}) s on t.id = s.id when matched and t.c1 = 'a1' then update set * when not matched then insert *")
          val metrics = merged.queryExecution.executedPlan.collectFirst {
            case result: CommandResultExec => result.commandPhysicalPlan.metrics.map { case (name, metric) => name -> metric.value }
          }.get
          assertResult(clauseWrites + (if (dataFrameWritePath) 1 else 0), "the clauses were not evaluated as expected")(
            HoodieDataFrameWriter.mergeClauseWriteCount(tablePath))
          rowsAndWrites = (spark.sql(s"select id, c1, ts from $tableName order by id").collect().map(_.toSeq).toSeq,
            metrics(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY))
        }
      }
      rowsAndWrites
    }
    assertResult(Seq.fill(2)((Seq(Seq(1L, "x1", 20L), Seq(2L, "x2", 20L), Seq(3L, "a3", 10L)), 2L)))(written)
  }

  /** Inserts the source rows whose keys the table does not hold, which reads the target of a merge-on-read table. */
  private def insertOfNewKeys(tableName: String, sourceName: String): String =
    s"merge into $tableName t using (select * from $sourceName) s on t.id = s.id when not matched then insert *"

  test("Test MergeInto that reads the target of a merge-on-read table inserts into a partition without files in the plan of the write") {
    assumeMergedFileSlices()
    val expected = unchangedExcept(Seq(9L, "x9", "y9", "z9", 20L, "p3"))
    Seq(false, true).foreach { dataFrameWritePath =>
      assertResult(expected, s"DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan("SIMPLE", partitioned = true,
        dataFrameWritePath, Seq("(9, 'x9', 'y9', 'z9', 20, 'p3', 'i')"), Seq(insertOfNewKeys), tableType = "mor"))
    }
  }

  test("Test MergeInto that reads the target of a merge-on-read table without its record key meta field stays on the RDD write path") {
    assumeMergedFileSlices()
    val expected = unchangedExcept(Seq(9L, "x9", "y9", "z9", 20L, "p2"))
    Seq(false, true).foreach { dataFrameWritePath =>
      assertResult(expected, s"DataFrame write path: $dataFrameWritePath")(mergeWithClausesInPlan("SIMPLE", partitioned = true,
        dataFrameWritePath, Seq("(9, 'x9', 'y9', 'z9', 20, 'p2', 'i')"), Seq(insertOfNewKeys),
        tableProperties = Seq("hoodie.populate.meta.fields" -> "false"), expectedPath = RddWritePath, tableType = "mor"))
    }
  }

  test("Test MergeInto that reads the target of a merge-on-read table and updates every column keeps inserts out of the file "
    + "groups it updates") {
    assumeMergedFileSlices()
    // The file group of key 1 takes inserts until it takes an update, so key 5 goes to another file group, which then
    // takes key 6.
    val written = Seq(false, true).map { dataFrameWritePath =>
      var rowsAndFileGroups: (Seq[Seq[Any]], Seq[Long]) = null
      withTempDir { tmp =>
        withSQLConf("hoodie.index.type" -> "SIMPLE", "hoodie.compact.inline" -> "false",
          DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString) {
          val tableName = generateTableName
          val tablePath = s"${tmp.getCanonicalPath}/$tableName"
          spark.sql(s"create table $tableName (id bigint, c1 string, ts bigint) using hudi tblproperties (type = 'mor', primaryKey = 'id') "
            + s"location '$tablePath'")
          spark.sql(s"insert into $tableName values (1, 'a1', 10)")
          def merge(ids: Seq[Int]): Unit = {
            val clauseWrites = HoodieDataFrameWriter.mergeClauseWriteCount(tablePath)
            spark.sql(s"merge into $tableName t using (${ids.map(id => s"select ${id}L as id, 'x$id' as c1, 20L as ts").mkString(" union all ")}) s "
              + "on t.id = s.id when matched and t.ts < 15 then update set id = s.id, c1 = concat(t.c1, s.c1), ts = s.ts "
              + "when not matched then insert *")
            assertResult(clauseWrites + (if (dataFrameWritePath) 1 else 0), "the clauses were not evaluated as expected")(
              HoodieDataFrameWriter.mergeClauseWriteCount(tablePath))
          }
          (2 to 4).foreach(id => merge(Seq(id)))
          merge(Seq(1, 5))
          merge(Seq(6))
          def fileGroups(filter: String): Long = spark.sql(s"select count(distinct split(_hoodie_file_name, '_')[0]) from $tableName "
            + s"where $filter").collect().head.getLong(0)
          rowsAndFileGroups = (spark.sql(s"select id, c1, ts from $tableName order by id").collect().map(_.toSeq).toSeq,
            Seq("id < 5", "id in (5, 6)", "true").map(fileGroups))
        }
      }
      rowsAndFileGroups
    }
    assertResult(Seq.fill(2)((Seq(Seq(1L, "a1x1", 20L)) ++ (2 to 6).map(id => Seq(id.toLong, s"x$id", 20L)), Seq(1L, 1L, 2L))))(written)
  }

  private val globalIndexSourceRows: Seq[String] = Seq(
    "(1, 'x1', 'y1', 'z1', 20, 'p2', 'set')",
    "(2, 'x2', 'y2', 'z2', 5, 'p2', 'set')",
    "(3, 'x3', 'y3', 'z3', 20, 'p2', 'delete')",
    "(4, 'x4', 'y4', 'z4', 20, 'p1', 'other')",
    "(5, 'x5', 'y5', 'z5', 10, 'p2', 'set')",
    "(6, 'x6', 'y6', 'z6', 20, 'p1', 'set')",
    "(7, 'x7', 'y7', 'z7', 20, 'p1', 'set')",
    "(8, 'x8', 'y8', 'z8', 20, 'p1', 'delete')",
    "(9, 'x9', 'y9', 'z9', 20, 'p2', 'set')")

  /**
   * Clauses that read no stored field: key 1 moves to p2 with a higher ordering value, key 2 with a lower one, key 3 is
   * deleted by a source row of another partition, key 4 takes no clause from a source row of another partition, key 5
   * stays in p2 with an equal ordering value, keys 6, deleted before, and 7 are inserted, and key 9, stored without an
   * ordering value in a merge-on-read table that moves records, moves to p2.
   */
  private def globalIndexClauses(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName) s
       |on t.id = s.id
       |when matched and s.op = 'delete' then delete
       |when matched and s.op = 'set' then update set *
       |when not matched and s.op != 'delete' then insert *
     """.stripMargin

  /** Moves the untouched key 4 to the other partition by its stored partition, and updates `ts` of keys 1 and 6. */
  private def globalIndexClausesReadingStoredRow(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select id, c1, ts + 100 as ts, dt from $sourceName where id in (1, 4) union all select 6, 'x6', 120, 'p2') s
       |on t.id = s.id
       |when matched and t.c2 like 'b%' then
       |  update set c1 = concat(t.c1, '/', s.c1), ts = s.ts, dt = case when t.dt = 'p1' then 'p2' else 'p1' end
       |when matched then update set ts = s.ts
     """.stripMargin

  // (table type, index type, whether the index updates the partition path, ordering field)
  Seq(
    ("cow", "GLOBAL_SIMPLE", true, true), ("cow", "GLOBAL_SIMPLE", true, false),
    ("cow", "GLOBAL_SIMPLE", false, true), ("cow", "GLOBAL_SIMPLE", false, false),
    ("cow", "GLOBAL_BLOOM", false, false),
    ("cow", "GLOBAL_RECORD_LEVEL_INDEX", true, false), ("cow", "GLOBAL_RECORD_LEVEL_INDEX", false, false),
    ("mor", "GLOBAL_SIMPLE", true, true), ("mor", "GLOBAL_SIMPLE", true, false),
    ("mor", "GLOBAL_SIMPLE", false, true), ("mor", "GLOBAL_SIMPLE", false, false),
    ("mor", "GLOBAL_BLOOM", true, true),
    ("mor", "GLOBAL_RECORD_LEVEL_INDEX", true, false), ("mor", "GLOBAL_RECORD_LEVEL_INDEX", false, false)
  ).foreach { case (tableType, indexType, updatePartitionPath, orderingField) =>
    test(s"Test MergeInto under a global index evaluates its clauses in the plan of the write ($tableType, $indexType, "
      + s"update partition path $updatePartitionPath, ordering field $orderingField)") {
      val recordLevelIndex = indexType == "GLOBAL_RECORD_LEVEL_INDEX"
      if (tableType == "mor" && !recordLevelIndex) {
        assumeMergedFileSlices()
      }
      val updatePartitionPathKey = indexType match {
        case "GLOBAL_SIMPLE" => "hoodie.simple.index.update.partition.path"
        case "GLOBAL_BLOOM" => "hoodie.bloom.index.update.partition.path"
        case _ => "hoodie.record.index.update.partition.path"
      }
      // Without small files, an update or a delete of a merge-on-read table goes to a log file on either write path.
      val sqlConf = Seq(updatePartitionPathKey -> updatePartitionPath.toString, "hoodie.parquet.small.file.limit" -> "0") ++
        (if (recordLevelIndex) globalRecordLevelIndex.tail else Seq("hoodie.merge.small.file.group.candidates.limit" -> "0")) ++
        // The merge-on-read cell of the global bloom index writes parquet log blocks, of records of the engine.
        (if (tableType == "mor" && indexType == "GLOBAL_BLOOM") Seq("hoodie.logfile.data.block.format" -> "parquet") else Seq.empty)
      // The record level index holds no stored row, and an update may move a record by its stored partition only where
      // the index updates the partition path.
      val merges = Seq[(String, String) => String](globalIndexClauses) ++
        (if (!recordLevelIndex && updatePartitionPath) Seq[(String, String) => String](globalIndexClausesReadingStoredRow) else Seq.empty)
      // Key 1 is updated and key 6 deleted before, in log files of a merge-on-read table, and key 9 is inserted into one
      // that moves records without an ordering value, on the RDD write path for both runs.
      def before(dataFrameWritePath: Boolean): Seq[String => String] = Seq[String => String](
        _ => s"set ${DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key}=false",
        table => s"update $table set c1 = 'u1', ts = 15 where id = 1",
        table => s"delete from $table where id = 6") ++
        (if (tableType == "mor" && updatePartitionPath) Seq[String => String](table => s"insert into $table values (9, 'a9', 'b9', 'c9', cast(null as bigint), 'p1')")
        else Seq.empty) :+
        ((_: String) => s"set ${DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key}=$dataFrameWritePath")
      def write(dataFrameWritePath: Boolean): Seq[Seq[Any]] = withSQLConf(sqlConf: _*) {
        mergeWithClausesInPlan(indexType, partitioned = true, dataFrameWritePath, globalIndexSourceRows, merges, orderingField,
          tableType = tableType, before = before(dataFrameWritePath), selected = "id, c1, c2, c3, ts, dt, _hoodie_partition_path")
      }
      val recordPath = write(dataFrameWritePath = false)
      // Key 1 moves, or stays, with the update of the source.
      assert(recordPath.exists(row => row.take(2) == Seq(1L, "x1") && row.last == (if (updatePartitionPath) "dt=p2" else "dt=p1")), recordPath)
      assert(!recordPath.exists(_.head == 3L) && !recordPath.exists(_.head == 8L) && recordPath.count(_.head == 6L) == 1, recordPath)
      assert(recordPath.filter(_.head == 9L).map(_.last) == Seq("dt=p2"), recordPath)
      assertResult(recordPath, "the DataFrame write path")(write(dataFrameWritePath = true))
    }
  }

  // (table type, index type, ordering field, table properties, reason)
  Seq(
    ("mor", "GLOBAL_RECORD_LEVEL_INDEX", true, Seq.empty[(String, String)],
      "MERGE INTO clauses that can move a record across partitions under a record level index ordered by event time"),
    ("cow", "GLOBAL_SIMPLE", false, Seq("hoodie.datasource.write.drop.partition.columns" -> "true"),
      "MERGE INTO clauses that can move a record across partitions of a table that drops its partition columns"),
    // The record path evaluates the update on the source row alone and leaves the other columns null.
    ("mor", "GLOBAL_SIMPLE", true, Seq.empty[(String, String)], "MERGE INTO updates that leave columns of a merge-on-read table unassigned")
  ).foreach { case (tableType, indexType, orderingField, tableProperties, reason) =>
    test(s"Test MergeInto under a global index that moves records keeps its clauses from the plan of the write ($tableType, "
      + s"$indexType, ordering field $orderingField)") {
      if (tableType == "mor" && indexType == "GLOBAL_SIMPLE") {
        assumeMergedFileSlices()
      }
      val sqlConf = Seq("hoodie.simple.index.update.partition.path" -> "true", "hoodie.record.index.update.partition.path" -> "true",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key -> "false") ++
        (if (indexType == "GLOBAL_RECORD_LEVEL_INDEX") globalRecordLevelIndex.tail else Seq.empty)
      val failure = intercept[HoodieNotSupportedException](withSQLConf(sqlConf: _*)(mergeWithClausesInPlan(indexType, partitioned = true,
        dataFrameWritePath = true, globalIndexSourceRows.take(1), Seq[(String, String) => String]((tableName, sourceName) =>
          s"merge into $tableName t using (select * from $sourceName) s on t.id = s.id when matched then update set " +
            (if (tableType == "mor" && indexType == "GLOBAL_SIMPLE") "id = s.id, c1 = s.c1, ts = s.ts" else "*")), orderingField,
        tableProperties, tableType = tableType)))
      assert(failure.getMessage.contains(reason), failure.getMessage)
    }
  }

  // Source rows by `op`: two of key 1, two of key 3, two of the new key 7 and one of key 2, two of key 5, which is
  // deleted before, and two of the new key 8.
  private val checkedSourceRows: Seq[String] = Seq(
    "(1, 'x1', 20, 'p1', 'two')", "(1, 'y1', 30, 'p1', 'two')",
    "(3, 'x3', 20, 'p1', 'read')", "(3, 'y3', 25, 'p1', 'read')",
    "(7, 'y7', 40, 'p2', 'new')", "(2, 'x2', 20, 'p1', 'new')", "(7, 'x7', 30, 'p2', 'new')",
    "(5, 'y5', 40, 'p2', 'deleted')", "(5, 'x5', 30, 'p2', 'deleted')",
    "(8, 'x8', 30, 'p2', 'fresh')", "(8, 'y8', 40, 'p2', 'fresh')")

  /**
   * Runs the statements on a table of keys 1 to 6, in p1 and p2 where `partitioned`, from which key 5 is deleted before,
   * in a log file of a merge-on-read table, on the write path the flag selects. Returns what each statement gives: the
   * rows of the table, or its failure as the classes and messages of the exception and of its root cause, and the
   * states of the instants it leaves on the timeline. On the DataFrame write path each statement is written with its
   * clauses evaluated in the plan.
   */
  private def checkedMerges(tableType: String,
                            indexType: String,
                            orderingField: Boolean,
                            partitioned: Boolean,
                            dataFrameWritePath: Boolean,
                            tableProperties: Seq[String],
                            statements: Seq[(String, String) => String]): Seq[Either[StatementFailure, Seq[Seq[Any]]]] = {
    var outcomes: Seq[Either[StatementFailure, Seq[Seq[Any]]]] = Seq.empty
    withTempDir { tmp =>
      withSQLConf("hoodie.index.type" -> indexType, "hoodie.compact.inline" -> "false",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString) {
        val tableName = generateTableName
        val sourceName = s"${tableName}_source"
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id bigint, c1 string, ts bigint, dt string) using hudi
             | ${if (partitioned) "partitioned by (dt)" else ""}
             | tblproperties (type = '$tableType', primaryKey = 'id',
             |   ${(Seq(if (orderingField) "preCombineField = 'ts'" else "'hoodie.record.merge.mode' = 'COMMIT_TIME_ORDERING'")
                    ++ tableProperties).mkString(", ")})
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values " +
          (1 to 6).map(i => s"($i, 'a$i', 10, '${if (i <= 3) "p1" else "p2"}')").mkString(", "))
        spark.sql(s"delete from $tableName where id = 5")
        // The source is read from a table, so that no clause condition is folded away with a literal row.
        spark.sql(s"create table $sourceName (id bigint, c1 string, ts bigint, dt string, op string) using parquet "
          + s"location '${tmp.getCanonicalPath}/$sourceName'")
        spark.sql(s"insert into $sourceName values ${checkedSourceRows.mkString(", ")}")
        // The instants of the writes, without the rollback of a failed one, which the next write starts with.
        def instants: Seq[HoodieInstant] = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)).setBasePath(tablePath).build()
          .getActiveTimeline.getCommitsTimeline.getInstants.asScala.toSeq
        def state(instant: HoodieInstant): String =
          if (instant.isCompleted) "completed" else if (instant.isInflight) "inflight" else "requested"
        outcomes = statements.map { merge =>
          val statement = merge(tableName, sourceName)
          val (clauseWrites, before) = (HoodieDataFrameWriter.mergeClauseWriteCount(tablePath), instants.map(_.toString).toSet)
          val outcome = try {
            spark.sql(statement)
            Right(spark.sql(s"select id, c1, ts, dt from $tableName order by id").collect().map(_.toSeq).toSeq)
          } catch {
            case e: Exception =>
              val root = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq.last
              def message(t: Throwable): String = t.getMessage.replaceAll("\\d{17}", "<instant>")
              Left(StatementFailure(e.getClass.getName, message(e), root.getClass.getName, message(root),
                instants.filterNot(instant => before.contains(instant.toString)).map(state)))
          }
          assertResult(clauseWrites + (if (dataFrameWritePath) 1 else 0), s"the clauses were not evaluated as expected: $statement")(
            HoodieDataFrameWriter.mergeClauseWriteCount(tablePath))
          outcome
        }
      }
    }
    outcomes
  }

  private def checkedUpdateOrInsert(op: String)(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName where op = '$op') s
       |on t.id = s.id
       |when matched then update set id = s.id, c1 = s.c1, ts = s.ts, dt = s.dt
       |when not matched and s.c1 like 'x%' then insert (id, c1, ts, dt) values (s.id, s.c1, s.ts, s.dt)
     """.stripMargin

  private def checkedUpdateFromTargetOrInsert(op: String)(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName where op = '$op') s
       |on t.id = s.id
       |when matched and t.c1 like 'a%' then update set id = s.id, c1 = concat(t.c1, s.c1), ts = s.ts, dt = s.dt
       |when not matched and s.c1 like 'x%' then insert (id, c1, ts, dt) values (s.id, s.c1, s.ts, s.dt)
     """.stripMargin

  // (table type, index type, ordering field, partitioned)
  Seq(
    ("cow", "SIMPLE", true, false), ("cow", "BLOOM", false, true), ("cow", "GLOBAL_SIMPLE", false, true),
    ("mor", "SIMPLE", true, true), ("mor", "SIMPLE", false, false), ("mor", "GLOBAL_SIMPLE", true, true), ("mor", "GLOBAL_BLOOM", false, false)
  ).foreach { case (tableType, indexType, orderingField, partitioned) =>
    test(s"Test MergeInto fails in the plan of the write on more than one source row for a target row as the payload class does "
      + s"($tableType, $indexType index, ordering field $orderingField, partitioned: $partitioned)") {
      if (tableType == "mor") {
        assumeMergedFileSlices()
      }
      // Keys 1 and 3 are matched by two source rows each, by a statement that reads the target or not. Key 7 is new, and
      // only the source row the insert clause takes is inserted. Key 5 is deleted in a log file of a merge-on-read
      // table, where an index of the base files locates it and the global ones find it deleted.
      val statements = Seq(checkedUpdateOrInsert("two") _, checkedUpdateFromTargetOrInsert("read") _, checkedUpdateOrInsert("new") _,
        checkedUpdateOrInsert("deleted") _, checkedUpdateFromTargetOrInsert("deleted") _)
      withSQLConf(DataSourceWriteOptions.MERGE_INTO_CARDINALITY_CHECK.key -> "true") {
        val recordPath = checkedMerges(tableType, indexType, orderingField, partitioned, dataFrameWritePath = false, Seq.empty, statements)
        assertResult(Seq(true, true, false), recordPath)(recordPath.take(3).map(_.swap.exists(_.multipleMatches)))
        val locatesDeletedKey = tableType == "mor" && !indexType.startsWith("GLOBAL")
        assertResult(Seq(locatesDeletedKey, true), recordPath)(recordPath.drop(3).map(_.isLeft))
        // A failed statement leaves a requested instant, and nothing written.
        recordPath.collect { case Left(failure) => failure.states }.foreach(states => assertResult(Seq("requested"), recordPath)(states))
        assertResult(recordPath, "the DataFrame write path")(
          checkedMerges(tableType, indexType, orderingField, partitioned, dataFrameWritePath = true, Seq.empty, statements))
      }
    }
  }

  private def checkedInsertOnly(op: String, accepted: String)(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName where op = '$op') s
       |on t.id = s.id
       |when not matched and s.c1 like '$accepted' then insert (id, c1, ts, dt) values (s.id, s.c1, s.ts, s.dt)
     """.stripMargin

  private def checkedDeleteOrInsert(op: String)(tableName: String, sourceName: String): String =
    s"""
       |merge into $tableName t
       |using (select * from $sourceName where op = '$op') s
       |on t.id = s.id
       |when matched and s.c1 = 'delete' then delete
       |when not matched then insert (id, c1, ts, dt) values (s.id, s.c1, s.ts, s.dt)
     """.stripMargin

  Seq(("cow", "SIMPLE"), ("mor", "SIMPLE"), ("mor", "GLOBAL_SIMPLE")).foreach { case (tableType, indexType) =>
    test(s"Test MergeInto fails in the plan of the write on more than one inserted source row of a key as the payload class does "
      + s"($tableType, $indexType index)") {
      if (tableType == "mor") {
        assumeMergedFileSlices()
      }
      // A table of a non-native format fails a statement without an update clause on more than one inserted source row
      // of a key, and on more than one source row for a target row. Only the rows an insert clause takes count, and
      // key 5, deleted in a log file, takes the insert clause at its location where an index of the base files
      // locates it.
      val statements = Seq(checkedInsertOnly("new", "%") _, checkedInsertOnly("new", "x%") _, checkedDeleteOrInsert("two") _,
        checkedInsertOnly("deleted", "x%") _, checkedDeleteOrInsert("fresh") _)
      val properties = Seq("'hoodie.table.format' = 'test-format'")
      val recordPath = checkedMerges(tableType, indexType, orderingField = false, partitioned = false, dataFrameWritePath = false,
        properties, statements)
      assertResult(Seq(Some(classOf[HoodieDuplicateKeyException].getName), None, Some(classOf[HoodieMultipleMatchesException].getName),
        None, Some(classOf[HoodieDuplicateKeyException].getName)), recordPath)(recordPath.map(_.swap.toOption.map(failure =>
          if (failure.multipleMatches) classOf[HoodieMultipleMatchesException].getName else failure.rootError)))
      assertResult(recordPath, "the DataFrame write path")(
        checkedMerges(tableType, indexType, orderingField = false, partitioned = false, dataFrameWritePath = true, properties, statements))
    }
  }

  /**
   * Runs the `statements` on a table without a record key partitioned by `dt`, ordered by `ts` or by commit time, each
   * under the SQL conf it comes with, with the index type the write of such a table does not use, on the write path the
   * flag selects. Returns the outcome of each, the rows of the
   * table with their partition paths or the failure with the states of the instants it left, and the nodes of the plan
   * of its write on the DataFrame write path, where each has to evaluate its clauses in the plan, with no payload class
   * and, on a copy-on-write table, no write task that builds Avro records.
   */
  private def keylessMerges(tableType: String,
                            orderingField: Boolean,
                            indexType: String,
                            dataFrameWritePath: Boolean,
                            statements: Seq[(Map[String, String], (String, String) => String)]): Seq[(Either[Seq[String], Seq[Seq[Any]]], Seq[SparkPlanInfo])] = {
    var outcomes: Seq[(Either[Seq[String], Seq[Seq[Any]]], Seq[SparkPlanInfo])] = Seq.empty
    withTempDir { tmp =>
      withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString, "hoodie.index.type" -> indexType) {
        val tableName = generateTableName
        val sourceName = s"${tableName}_source"
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id bigint, c1 string, ts bigint, dt string) using hudi
             | partitioned by (dt)
             | tblproperties (type = '$tableType',
             |   ${if (orderingField) "preCombineField = 'ts'" else "'hoodie.record.merge.mode' = 'COMMIT_TIME_ORDERING'"})
             | location '$tablePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values " + (1 to 6).map(i => s"($i, 'a$i', 10, '${if (i <= 3) "p1" else "p2"}')").mkString(", "))
        // The source is read from a table, so that no clause condition is folded away with a literal row.
        spark.sql(s"create table $sourceName (id bigint, c1 string, ts bigint, dt string, op string) using parquet "
          + s"location '${tmp.getCanonicalPath}/$sourceName'")
        spark.sql(s"insert into $sourceName values (1, 'x1', 20, 'p1', 'a'), (2, 'x2', 5, 'p1', 'a'), (3, 'x3', 20, 'p1', 'a'), "
          + "(4, 'x4', 20, 'p2', 'a'), (7, 'x7', 20, 'p2', 'a'), (5, 'x5', 20, 'p2', 'b'), (1, 'm1', 30, 'p2', 'c'), "
          + "(6, 'm6', 30, 'p2', 'c'), (2, 'd1', 40, 'p1', 'd'), (2, 'd2', 41, 'p1', 'd'), (4, 'e1', 50, 'p2', 'e'), "
          + "(4, 'e2', 51, 'p2', 'e'), (5, 'f1', 60, 'p1', 'f'), (5, 'f2', 60, 'p2', 'f'), (8, 'g8', 10, 'p1', 'g'), "
          + "(4, 'g4', 10, 'p2', 'g')")
        def instants: Seq[HoodieInstant] = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)).setBasePath(tablePath).build()
          .getActiveTimeline.getCommitsTimeline.getInstants.asScala.toSeq
        def counts: Seq[Long] = Seq(HoodieDataFrameWriter.mergeClauseWriteCount(tablePath), HoodieDataFrameWriter.payloadWriteCount(tablePath),
          HoodieDataFrameWriter.avroRecordTaskCount(tablePath))
        outcomes = statements.map { case (conf, merge) =>
          val statement = merge(tableName, sourceName)
          val (before, beforeInstants) = (counts, instants.map(_.toString).toSet)
          val plans = new CopyOnWriteArrayList[SparkPlanInfo]()
          val listener = new SparkListener {
            override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
              case start: SparkListenerSQLExecutionStart if start.sparkPlanInfo.nodeName == "Execute HoodieDataFrameWriteCommand" =>
                plans.add(start.sparkPlanInfo)
              case _ =>
            }
          }
          spark.sparkContext.addSparkListener(listener)
          val outcome = try {
            withSQLConf(conf.toSeq: _*)(spark.sql(statement))
            Right(spark.sql(s"select id, c1, ts, dt, _hoodie_partition_path from $tableName order by id, c1").collect().map(_.toSeq).toSeq)
          } catch {
            case e: Exception =>
              val root = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq.last
              // The generated record keys and the file ids of the table differ from one run to the other.
              def shape(t: Throwable): Seq[String] = Seq(t.getClass.getName, t.getMessage.replaceAll("\\d{17}(_\\d+_\\d+)?", "<key>")
                .replaceAll("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(-\\d+)?", "<file id>"))
              Left(shape(e) ++ shape(root) ++ instants.filterNot(instant => beforeInstants.contains(instant.toString)).map(instant =>
                if (instant.isCompleted) "completed" else if (instant.isInflight) "inflight" else "requested"))
          } finally {
            spark.sparkContext.listenerBus.waitUntilEmpty()
            spark.sparkContext.removeSparkListener(listener)
          }
          val after = counts
          assertResult(before.head + (if (dataFrameWritePath) 1 else 0), s"the clauses were not evaluated as expected: $statement")(after.head)
          assertResult(before(1), s"the write merged through a payload class: $statement")(after(1))
          // The log blocks of a merge-on-read table are Avro ones unless the write says otherwise.
          if (tableType == "cow") {
            assertResult(before(2), s"a write task built Avro records: $statement")(after(2))
          }
          def nodes(plan: SparkPlanInfo): Seq[SparkPlanInfo] = plan +: plan.children.flatMap(nodes)
          (outcome, plans.asScala.toSeq.flatMap(nodes))
        }
      }
    }
    outcomes
  }

  // The global simple index would move the rows of a partitioned table, and the record level index holds no stored row.
  Seq(("cow", true, "GLOBAL_SIMPLE"), ("cow", false, "RECORD_INDEX"), ("mor", true, "SIMPLE"),
    ("mor", false, "BLOOM")).foreach { case (tableType, orderingField, indexType) =>
    test(s"Test MergeInto into a table without a record key evaluates its clauses in the plan of the write as the payload class "
      + s"does ($tableType, ordering field $orderingField, $indexType index)") {
      def merge(op: String, clauses: String)(tableName: String, sourceName: String): String =
        s"merge into $tableName t using (select * from $sourceName where op = '$op') s on t.id = s.id $clauses"
      val checked = Map(DataSourceWriteOptions.MERGE_INTO_CARDINALITY_CHECK.key -> "true")
      // Key 2 of statement a is behind the stored row, b reads the stored row, c moves keys 1 and 6 to p3, d combines two
      // source rows of key 2, e fails the cardinality check, f fails as two source rows match key 5 and one moves it,
      // and g inserts key 8 alone.
      val statements: Seq[(String, Map[String, String], (String, String) => String)] = Seq(
        ("a", Map.empty[String, String], merge("a", "when matched and s.c1 = 'x1' then update set c1 = s.c1, ts = s.ts "
          + "when matched and s.c1 = 'x3' then delete when matched then update set c1 = s.c1, ts = s.ts when not matched then insert *") _),
        ("c", Map.empty[String, String], merge("c", "when matched then update set dt = 'p3', ts = s.ts") _),
        ("d", Map.empty[String, String], merge("d", "when matched then update set c1 = s.c1, ts = s.ts") _),
        ("e", checked, merge("e", "when matched then update set c1 = s.c1, ts = s.ts") _),
        ("f", Map.empty[String, String], merge("f", "when matched then update set *") _),
        ("g", Map.empty[String, String], merge("g", "when not matched then insert *") _)) ++
        // A matched clause of a merge-on-read table without a record key reads the source row alone.
        (if (tableType == "cow") {
          Seq(("b", Map.empty[String, String], merge("b", "when matched and t.c1 like 'a%' then update set c1 = concat(t.c1, s.c1), ts = s.ts") _))
        } else {
          Seq.empty
        })
      val recordPath = keylessMerges(tableType, orderingField, indexType, dataFrameWritePath = false, statements.map(statement => (statement._2, statement._3)))
      assertResult(Seq("e", "f"), recordPath)(statements.zip(recordPath).collect { case (statement, (Left(_), _)) => statement._1 })
      val planPath = keylessMerges(tableType, orderingField, indexType, dataFrameWritePath = true, statements.map(statement => (statement._2, statement._3)))
      assertResult(recordPath.map(_._1), "the DataFrame write path")(planPath.map(_._1))
      // A row moves to another partition as the statement splits it, and the write splits no row of its own.
      planPath.foreach { case (_, nodes) => assert(!nodes.exists(_.nodeName == "Generate"), nodes.map(_.nodeName)) }
      // The cardinality check runs over the exchange that combining the source rows of a stored row takes.
      val Seq(combined, checkedPlan) = Seq("d", "e").map(name => planPath(statements.indexWhere(_._1 == name))._2)
      assertResult(Seq(1, 0, 0), combined.map(_.nodeName))(
        Seq("FirstRowOfKey", "MultipleMatchesCheck", "FirstInputRowOfKey").map(name => combined.count(_.nodeName == name)))
      assertResult(Seq(0, 1, 1), checkedPlan.map(_.nodeName))(
        Seq("FirstRowOfKey", "MultipleMatchesCheck", "FirstInputRowOfKey").map(name => checkedPlan.count(_.nodeName == name)))
      assertResult(combined.count(_.nodeName.contains("Exchange")), checkedPlan.map(_.nodeName))(checkedPlan.count(_.nodeName.contains("Exchange")))
    }
  }

  // These indexes would read the merged file slices of the table. With them, a statement on a merge-on-read table writes no
  // partial update, and an update that leaves a column unassigned stays with the payload class, which writes it null.
  Seq("GLOBAL_SIMPLE", "GLOBAL_BLOOM").foreach { indexType =>
    test(s"Test MergeInto into a merge-on-read table without a record key evaluates its clauses in the plan of the write as the "
      + s"payload class does ($indexType index)") {
      def merge(op: String, clauses: String)(tableName: String, sourceName: String): String =
        s"merge into $tableName t using (select * from $sourceName where op = '$op') s on t.id = s.id $clauses"
      // Statement a updates keys 1 to 4 and inserts key 7, c moves key 1 to p2, and g inserts key 8 alone.
      val statements: Seq[(Map[String, String], (String, String) => String)] = Seq(
        merge("a", "when matched and s.c1 = 'x3' then delete when matched then update set * when not matched then insert *") _,
        merge("c", "when matched then update set *") _,
        merge("g", "when not matched then insert *") _).map(Map.empty[String, String] -> _)
      val recordPath = keylessMerges("mor", orderingField = true, indexType, dataFrameWritePath = false, statements)
      assert(recordPath.forall(_._1.isRight), recordPath)
      assertResult(recordPath.map(_._1), "the DataFrame write path")(
        keylessMerges("mor", orderingField = true, indexType, dataFrameWritePath = true, statements).map(_._1))
    }
  }

  test("Test MergeInto moves a record of a table without a record key whose source row has a partition value the key "
    + "generator cannot parse as the payload class does") {
    // The key generator of the payload write gives the moved record a generated record key through the key of the source
    // row, whose partition value it parses, so the statement fails although the moved record has a partition value it
    // can parse. The plan of the write fails the same way.
    val outcomes = Seq(false, true).map { dataFrameWritePath =>
      var outcome: Either[Seq[String], Seq[Seq[Any]]] = null
      withTempDir { tmp =>
        withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> dataFrameWritePath.toString) {
          val tableName = generateTableName
          val sourceName = s"${tableName}_source"
          val tablePath = s"${tmp.getCanonicalPath}/$tableName"
          spark.sql(
            s"""
               |create table $tableName (id int, name string, dt string) using hudi
               | partitioned by (dt)
               | tblproperties (type = 'cow',
               |   'hoodie.table.keygenerator.class' = 'org.apache.hudi.keygen.TimestampBasedKeyGenerator',
               |   'hoodie.keygen.timebased.timestamp.type' = 'DATE_STRING',
               |   'hoodie.keygen.timebased.input.dateformat' = 'yyyy-MM-dd',
               |   'hoodie.keygen.timebased.output.dateformat' = 'yyyy/MM/dd')
               | location '$tablePath'
             """.stripMargin)
          spark.sql(s"insert into $tableName values (1, 'a1', '2026-01-01'), (2, 'a2', '2026-01-01')")
          spark.sql(s"create table $sourceName (id int, name string, dt string) using parquet location '${tmp.getCanonicalPath}/$sourceName'")
          spark.sql(s"insert into $sourceName values (1, 'a1m', 'bad'), (2, 'a2m', '2026-03-03')")
          val clauseWrites = HoodieDataFrameWriter.mergeClauseWriteCount(tablePath)
          def merge(id: Int): Unit = spark.sql(s"merge into $tableName t using (select * from $sourceName where id = $id) s "
            + "on t.id = s.id when matched then update set id = s.id, name = s.name, dt = '2026-02-02'")
          outcome = try {
            merge(1)
            Right(Seq.empty)
          } catch {
            case e: Exception =>
              val root = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq.last
              Left(Seq(e.getClass.getName, e.getMessage.replaceAll("\\d{17}", "<instant>"), root.getClass.getName, root.getMessage))
          }
          // A source row whose partition value parses moves its record to the partition of the update.
          merge(2)
          assertResult(clauseWrites + (if (dataFrameWritePath) 2 else 0), "the clauses were not evaluated as expected")(
            HoodieDataFrameWriter.mergeClauseWriteCount(tablePath))
          outcome = outcome.left.map(_ ++ spark.sql(s"select id, name, dt, _hoodie_partition_path from $tableName order by id")
            .collect().map(_.mkString(",")).toSeq)
        }
      }
      outcome
    }
    assertResult(Left(Seq(classOf[HoodieUpsertException].getName, "Failed to upsert for commit time <instant>",
      classOf[IllegalArgumentException].getName, "Invalid format: \"bad\"", "1,a1,2026-01-01,dt=2026/01/01", "2,a2m,2026-02-02,dt=2026/02/02")),
      "the RDD write path")(outcomes.head)
    assertResult(outcomes.head, "the DataFrame write path")(outcomes(1))
  }

  test("Test MergeInto with more than one source row for a target row adds no exchange to the plan of the write") {
    assumeMergedFileSlices()
    withTempDir { tmp =>
      // (index type, table type, whether the stored keys are broadcast, whether the table is partitioned). Under the global
      // index, a row of the partitioned table moves to another partition, and the check inserts the moved key once.
      Seq(("SIMPLE", "cow", false, false), ("SIMPLE", "cow", true, false), ("GLOBAL_SIMPLE", "mor", false, false),
        ("GLOBAL_SIMPLE", "cow", false, true)).foreach { case (indexType, tableType, broadcast, partitioned) =>
        withSQLConf("hoodie.index.type" -> indexType, DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true",
          "hoodie.simple.index.update.partition.path" -> "true", "spark.sql.autoBroadcastJoinThreshold" -> (if (broadcast) "10485760" else "-1")) {
          val tableName = generateTableName
          spark.sql(s"create table $tableName (id bigint, c1 string, ts bigint, dt string) using hudi "
            + s"${if (partitioned) "partitioned by (dt) " else ""}tblproperties (type = '$tableType', "
            + s"primaryKey = 'id', preCombineField = 'ts') location '${tmp.getCanonicalPath}/$tableName'")
          spark.sql(s"insert into $tableName values (1, 'a1', 10, 'p1'), (2, 'a2', 10, 'p1'), (3, 'a3', 10, 'p1')")
          def plan(check: Boolean, id: Int): Seq[SparkPlanInfo] = withSQLConf(DataSourceWriteOptions.MERGE_INTO_CARDINALITY_CHECK.key -> check.toString) {
            val Seq(nodes) = writeCommandPlans(s"merge into $tableName t using (select ${id}L as id, 'x' as c1, 20L as ts, 'p2' as dt "
              + s"union all select ${id + 10}L, 'y', 20L, 'p1' union all select ${id + 10}L, 'z', 30L, 'p1') s on t.id = s.id "
              + "when matched then update set * when not matched then insert *")
            nodes
          }
          val (unchecked, checked) = (plan(check = false, 1), plan(check = true, 2))
          checkAnswer(s"select id, c1, ts, dt from $tableName order by id")(Seq(1L, "x", 20L, "p2"), Seq(2L, "x", 20L, "p2"),
            Seq(3L, "a3", 10L, "p1"), Seq(11L, "z", 30L, "p1"), Seq(12L, "z", 30L, "p1"))
          val cell = s"$indexType, $tableType, broadcast $broadcast, partitioned $partitioned: ${checked.map(_.nodeName)}"
          assertResult(Seq(1, 0, 0), cell)(Seq("FirstRowOfKey", "MultipleMatchesCheck", "FirstInputRowOfKey").map(name => unchecked.count(_.nodeName == name)))
          assertResult(Seq(0, 1, 1), cell)(Seq("FirstRowOfKey", "MultipleMatchesCheck", "FirstInputRowOfKey").map(name => checked.count(_.nodeName == name)))
          // The window that inserts a moved key once runs over the rows the tagging clusters by key
          assertResult((0, if (partitioned) 1 else 0), cell)((unchecked.count(_.nodeName == "Window"), checked.count(_.nodeName == "Window")))
          assertResult(unchecked.count(_.nodeName.contains("Exchange")), cell)(checked.count(_.nodeName.contains("Exchange")))
        }
      }
    }
  }
}

object TestMergeIntoOnDataFrameWritePath {

  /**
   * How a statement fails: the class and the message of the exception and of its root cause, and the states of the
   * instants it leaves on the timeline.
   */
  case class StatementFailure(error: String, message: String, rootError: String, rootMessage: String, states: Seq[String]) {

    /**
     * Whether the statement failed on more than one source row for a target row: with Spark's MERGE_CARDINALITY_VIOLATION
     * error itself from Spark 4 on, and with a [[HoodieMultipleMatchesException]] before.
     */
    def multipleMatches: Boolean =
      if (HoodieSparkUtils.gteqSpark4_0) {
        error == classOf[SparkRuntimeException].getName && message.startsWith("[MERGE_CARDINALITY_VIOLATION]")
      } else {
        error == classOf[HoodieMultipleMatchesException].getName
      }
  }

  /** The write path a MERGE INTO statement is written on. */
  sealed trait WritePath

  case object ClausesInPlan extends WritePath

  case object ClausesInPayload extends WritePath

  case object RddWritePath extends WritePath
}
