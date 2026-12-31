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

package org.apache.spark.sql.hudi.command

import org.apache.hudi.DataSourceWriteOptions.{OPERATION, PARTITIONPATH_FIELD, PARTITIONS_TO_DELETE, RECORDKEY_FIELD}
import org.apache.hudi.DefaultSource
import org.apache.hudi.common.model.HoodieCommitMetadata
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.{HoodieTableMetaClient, TableSchemaResolver}
import org.apache.hudi.exception.HoodieException
import org.apache.hudi.hadoop.fs.HadoopFSUtils

import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.{DataFrame, SaveMode, SQLContext}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.execution.{QueryExecution, SparkPlanInfo}
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.hudi.analysis.HoodiePostAnalysisRule
import org.apache.spark.sql.hudi.common.{ExclusiveSuite, HoodieSparkSqlTestBase}
import org.apache.spark.sql.util.QueryExecutionListener
import org.mockito.Mockito.{mock, when}

import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.JavaConverters._

class TestHoodieCommandMetrics extends HoodieSparkSqlTestBase with ExclusiveSuite {

  override def beforeAll(): Unit = {
    spark.sparkContext
  }

  test("test HoodieCommandMetrics metrics") {
    val metrics = HoodieCommandMetrics.metrics
    assert(metrics != null)
    assert(metrics.size == 10)

    HoodieCommandMetrics.updateCommitMetrics(metrics, mockedCommitMetadata())
    assertResult(1L)(metrics(HoodieCommandMetrics.NUM_PARTITION_KEY).value)
    assertResult(2L)(metrics(HoodieCommandMetrics.NUM_INSERT_FILE_KEY).value)
    assertResult(3L)(metrics(HoodieCommandMetrics.NUM_UPDATE_FILE_KEY).value)
    assertResult(4L)(metrics(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY).value)
    assertResult(5L)(metrics(HoodieCommandMetrics.NUM_UPDATE_ROWS_KEY).value)
    assertResult(6L)(metrics(HoodieCommandMetrics.NUM_INSERT_ROWS_KEY).value)
    assertResult(7L)(metrics(HoodieCommandMetrics.NUM_DELETE_ROWS_KEY).value)
    assertResult(8L)(metrics(HoodieCommandMetrics.NUM_OUTPUT_BYTES_KEY).value)
    assertResult(9L)(metrics(HoodieCommandMetrics.INSERT_TIME).value)
    assertResult(10L)(metrics(HoodieCommandMetrics.UPSERT_TIME).value)
  }


  Seq("insert", "upsert", "bulk_insert").foreach { operation =>
    test(s"DataFrame writer reports commit metrics for $operation") {
      withTempDir { tmp =>
        spark.range(0, 100).selectExpr("id % 10 as id", "id as v").groupBy("id").max("v").toDF("id", "v")
          .write.format("hudi").options(writeOptions(OPERATION.key -> operation))
          .mode("overwrite").save(tmp.getCanonicalPath)

        val (plan, metrics) = lastExecutionMetrics()
        assert(plan.contains("SaveIntoDataSourceCommand"))
        assertResult("10")(metrics(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY))
        assertResult("10")(metrics(HoodieCommandMetrics.NUM_INSERT_ROWS_KEY))
      }
    }
  }

  test("DataFrame writer reports the metrics of its own commit") {
    withTempDir { tmp =>
      val path = tmp.getCanonicalPath
      spark.range(10).selectExpr("id", "id as v").write.format("hudi").options(writeOptions()).mode("overwrite").save(path)
      spark.range(8, 12).selectExpr("id", "id + 1 as v").write.format("hudi").options(writeOptions()).mode("append").save(path)

      val (_, metrics) = lastExecutionMetrics()
      assertResult("2")(metrics(HoodieCommandMetrics.NUM_UPDATE_ROWS_KEY))
      assertResult("2")(metrics(HoodieCommandMetrics.NUM_INSERT_ROWS_KEY))
    }
  }

  test("a write without a commit leaves the metrics untouched") {
    val source = new DefaultSource {
      override def writeDataFrame(sqlContext: SQLContext, mode: SaveMode, optParams: Map[String, String],
                                  df: DataFrame): Option[(String, String)] = None
    }
    val command = new HoodieSaveIntoDataSourceCommand(spark.range(1).queryExecution.analyzed, source, writeOptions(), SaveMode.Append)
    assert(command.run(spark).isEmpty)
    assert(command.metrics.values.forall(_.isZero))
  }

  test("delete_partition evaluates the source only when it needs the rows") {
    withTempDir { tmp =>
      val path = tmp.getCanonicalPath
      val calls = spark.sparkContext.longAccumulator
      val counted = udf((id: Long) => { calls.add(1); id })
      val df = spark.range(100).select(counted(col("id")).as("id"), col("id").as("v"), (col("id") % 2).cast("string").as("p"))
        .repartitionByRange(2, col("id"))
      val opts = writeOptions(PARTITIONPATH_FIELD.key -> "p")
      df.write.format("hudi").options(opts).mode("overwrite").save(path)
      assert(calls.value > 0)

      calls.reset()
      df.write.format("hudi").options(opts + (OPERATION.key -> "delete_partition", PARTITIONS_TO_DELETE.key -> "0"))
        .mode("append").save(path)
      assertResult(0L)(calls.value)
      val (plan, metrics) = lastExecutionMetrics()
      assert(plan.contains("SaveIntoDataSourceCommand"))
      assertResult("0")(metrics(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY))
      assertResult(Seq("1"))(spark.read.format("hudi").load(path).select("p").distinct().collect().map(_.getString(0)).toSeq)

      calls.reset()
      df.where("p = '1'").write.format("hudi").options(opts + (OPERATION.key -> "delete_partition")).mode("append").save(path)
      assert(calls.value > 0)
      assertResult(0L)(spark.read.format("hudi").load(path).count())
    }
  }

  Seq("upsert", "bulk_insert").foreach { operation =>
    test(s"DataFrame writer stores the analyzed schema for $operation") {
      withTempDir { tmp =>
        val opts = writeOptions(OPERATION.key -> operation)
        // The optimizer drops the CASE WHEN, which would make v non-nullable.
        val df = spark.range(5).selectExpr("id", "case when id is not null then id end as v")
        assert(df.schema("v").nullable && !df.queryExecution.optimizedPlan.schema("v").nullable)

        val path = s"${tmp.getCanonicalPath}/hudi"
        df.write.format("hudi").options(opts).mode("overwrite").save(path)
        assert(lastExecutionMetrics()._1.contains("SaveIntoDataSourceCommand"))
        val nativePath = s"${tmp.getCanonicalPath}/native"
        SaveIntoDataSourceCommand(df.queryExecution.analyzed, new DefaultSource, opts + ("path" -> nativePath), SaveMode.Overwrite).run(spark)

        val field = storedSchema(path).getField("v").get()
        assert(field.schema().isNullable)
        assert(field.defaultVal().isPresent)
        assert(!storedSchema(path).getField("id").get().schema().isNullable)
        assertResult(storedSchema(nativePath).toString)(storedSchema(path).toString)
      }
    }
  }

  test("DataFrame writer reads metrics with the writer's Hadoop configuration") {
    withTempDir { tmp =>
      withSQLConf("fs.defaultFS" -> "hdfs://localhost:1") {
        spark.range(10).selectExpr("id", "id as v").write.format("hudi").options(writeOptions())
          .mode("overwrite").save(tmp.getCanonicalPath)
      }
      assertResult("10")(lastExecutionMetrics()._2(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY))
    }
  }

  test("a metrics failure does not fail a committed write") {
    withTempDir { tmp =>
      val path = tmp.getCanonicalPath
      val query = spark.range(10).selectExpr("id", "id as v").queryExecution.analyzed
      def write(reported: ((String, String)) => (String, String)): Unit = {
        val source = new DefaultSource {
          override def writeDataFrame(sqlContext: SQLContext, mode: SaveMode, optParams: Map[String, String],
                                      df: DataFrame): Option[(String, String)] =
            super.writeDataFrame(sqlContext, mode, optParams, df).map(reported)
        }
        new HoodieSaveIntoDataSourceCommand(query, source, writeOptions("path" -> path), SaveMode.Append).run(spark)
      }
      write { case (_, instant) => (s"$path/missing_table", instant) }
      assertResult(1)(completedCommits(path))
      write { case (basePath, _) => (basePath, "00000000000000000") }
      assertResult(2)(completedCommits(path))
    }
  }

  test("a write failure still fails the DataFrame writer") {
    withTempDir { tmp =>
      val source = new DefaultSource {
        override def writeDataFrame(sqlContext: SQLContext, mode: SaveMode, optParams: Map[String, String],
                                    df: DataFrame): Option[(String, String)] = throw new HoodieException("write failed")
      }
      val command = new HoodieSaveIntoDataSourceCommand(spark.range(1).queryExecution.analyzed, source,
        writeOptions("path" -> tmp.getCanonicalPath), SaveMode.Append)
      assertResult("write failed")(intercept[HoodieException](command.run(spark)).getMessage)
    }
  }

  test("DataFrame writer redacts secrets everywhere the options are printed") {
    withTempDir { tmp =>
      val secrets = Map("hoodie.datasource.hive_sync.password" -> "s3cr3t-password", "some.access.token" -> "s3cr3t-token")
      val events = new ConcurrentLinkedQueue[SparkListenerSQLExecutionStart]()
      val listener = new SparkListener {
        override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
          case start: SparkListenerSQLExecutionStart => events.add(start)
          case _ =>
        }
      }
      spark.sparkContext.addSparkListener(listener)
      try {
        spark.range(1).selectExpr("id", "id as v").write.format("hudi").options(writeOptions(secrets.toSeq: _*))
          .mode("overwrite").save(tmp.getCanonicalPath)
        spark.sparkContext.listenerBus.waitUntilEmpty()
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
      def planInfo(info: SparkPlanInfo): Seq[String] = info.simpleString +: (info.metadata.values.toSeq ++ info.children.flatMap(planInfo))
      val published = events.asScala.toSeq.flatMap(e => e.physicalPlanDescription +: planInfo(e.sparkPlanInfo))
      assert(published.exists(_.contains("SaveIntoDataSourceCommand")))

      val query = spark.range(1).queryExecution.analyzed
      val opts = CaseInsensitiveMap(writeOptions(secrets.toSeq: _*))
      def printed(command: LogicalPlan): Seq[String] =
        Seq(command.toString, command.treeString, command.simpleString(100), command.verboseString(100), command.toJSON)
      val command = printed(new HoodieSaveIntoDataSourceCommand(query, new DefaultSource, opts, SaveMode.Append))
      val native = printed(SaveIntoDataSourceCommand(query, new DefaultSource, opts, SaveMode.Append))

      (published ++ command).foreach(text => secrets.values.foreach(secret => assert(!text.contains(secret))))
      assert((published ++ command).exists(_.contains("some.access.token=*********(redacted)")))
      command.zip(native).foreach { case (ours, sparks) => assertResult(sparks.contains("(redacted)"))(ours.contains("(redacted)")) }
    }
  }

  test("cloning the command keeps the options case-insensitive") {
    val command = new HoodieSaveIntoDataSourceCommand(spark.range(1).queryExecution.analyzed, new DefaultSource,
      CaseInsensitiveMap(Map("Some.Key" -> "x")), SaveMode.Append)
    val cloned = command.clone().asInstanceOf[HoodieSaveIntoDataSourceCommand].options
    Seq("Some.Key", "some.key", "SOME.KEY").foreach(key => assertResult(Some("x"))(cloned.get(key)))
  }

  test("DataFrame writer behaves like Spark's native save command") {
    withTempDir { tmp =>
      def native(df: DataFrame, mode: SaveMode, path: String): Unit =
        SaveIntoDataSourceCommand(df.queryExecution.analyzed, new DefaultSource, writeOptions("path" -> path), mode).run(spark)
      def hudi(df: DataFrame, mode: SaveMode, path: String): Unit =
        df.write.format("hudi").options(writeOptions()).mode(mode).save(path)

      val results = Seq[(String, (DataFrame, SaveMode, String) => Unit)]("native" -> native, "hudi" -> hudi).map { case (name, write) =>
        val path = s"${tmp.getCanonicalPath}/$name"
        write(spark.sql("with s as (select id, id * 2 as v from range(5)) select a.id, b.v from s a join s b on a.id = b.id"), SaveMode.ErrorIfExists, path)
        val cached = spark.read.format("hudi").load(path).select("id", "v").cache()
        try {
          cached.count()
          write(spark.range(5, 8).selectExpr("id", "id as v"), SaveMode.Append, path)
          val errors = Seq(SaveMode.ErrorIfExists, SaveMode.Ignore).map { mode =>
            val e = intercept[Exception](write(spark.range(1).selectExpr("id", "id as v"), mode, path))
            (e.getClass, e.getMessage.replace(path, "<path>"))
          }
          val rows = spark.read.format("hudi").load(path).select("id", "v").collect().map(_.toString).sorted.toSeq
          (cached.count(), rows, errors, completedCommits(path))
        } finally {
          cached.unpersist()
        }
      }
      assertResult(8)(results.head._2.size)
      assertResult(results.head)(results(1))
    }
  }

  test("DataFrame writer still exposes Spark's save command to query listeners") {
    withTempDir { tmp =>
      val plans = new ConcurrentLinkedQueue[LogicalPlan]()
      val listener = new QueryExecutionListener {
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          plans.add(qe.analyzed)
          plans.add(qe.optimizedPlan)
        }
        override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
      }
      spark.listenerManager.register(listener)
      try {
        spark.range(1).selectExpr("id", "id as v").write.format("hudi").options(writeOptions()).mode("overwrite").save(tmp.getCanonicalPath)
        spark.sparkContext.listenerBus.waitUntilEmpty()
      } finally {
        spark.listenerManager.unregister(listener)
      }
      val saves = plans.asScala.collect { case command: SaveIntoDataSourceCommand => command }.toSeq
      assertResult(2)(saves.size)
      saves.foreach { command =>
        assert(command.isInstanceOf[HoodieSaveIntoDataSourceCommand])
        assertResult("SaveIntoDataSourceCommand")(command.nodeName)
        assertResult(Some(tmp.getCanonicalPath))(command.options.get("path"))
        assertResult(Seq("id", "v"))(command.query.output.map(_.name))
      }
    }
  }

  test("the analysis rule rewrites Spark's save command once") {
    val rule = HoodiePostAnalysisRule(spark)
    val query = spark.range(1).queryExecution.analyzed
    val rewritten = rule(SaveIntoDataSourceCommand(query, new DefaultSource, writeOptions(), SaveMode.Append))
    assert(rewritten.isInstanceOf[HoodieSaveIntoDataSourceCommand])
    assert(rule(rewritten) eq rewritten)
  }

  test("MERGE INTO reports commit metrics") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""create table $tableName (id int, name string, ts long) using hudi
           |tblproperties (primaryKey = 'id', preCombineField = 'ts')
           |location '${tmp.getCanonicalPath}/$tableName'""".stripMargin)
      spark.sql(s"insert into $tableName values (1, 'a1', 1000)")
      spark.sql(
        s"""merge into $tableName t
           |using (select 1 as id, 'a2' as name, 2000L as ts union all select 2, 'b1', 2000L) s
           |on t.id = s.id
           |when matched then update set * when not matched then insert *""".stripMargin)

      val (plan, metrics) = lastExecutionMetrics()
      assert(plan.contains("MergeIntoHoodieTableCommand"))
      assertResult("2")(metrics(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY))
    }
  }

  private def writeOptions(extra: (String, String)*): Map[String, String] =
    Map("hoodie.table.name" -> "df_write_metrics", RECORDKEY_FIELD.key -> "id", "hoodie.datasource.write.precombine.field" -> "v") ++ extra

  private def createMetaClient(path: String): HoodieTableMetaClient =
    HoodieTableMetaClient.builder().setBasePath(path)
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)).build()

  private def completedCommits(path: String): Int =
    createMetaClient(path).getActiveTimeline.getCommitsTimeline.filterCompletedInstants().countInstants()

  private def storedSchema(path: String): HoodieSchema = new TableSchemaResolver(createMetaClient(path)).getTableSchema(false)

  private def lastExecutionMetrics(): (String, Map[String, String]) = {
    spark.sparkContext.listenerBus.waitUntilEmpty()
    val store = spark.sharedState.statusStore
    val exec = store.executionsList().maxBy(_.executionId)
    val values = store.executionMetrics(exec.executionId)
    val named = exec.metrics.flatMap(m => values.get(m.accumulatorId).map(m.name -> _)).toMap
    (exec.physicalPlanDescription, named)
  }

  private def mockedCommitMetadata(): HoodieCommitMetadata = {
    val metadata: HoodieCommitMetadata = mock(classOf[HoodieCommitMetadata])
    when(metadata.fetchTotalPartitionsWritten()).thenReturn(1L)
    when(metadata.fetchTotalFilesInsert()).thenReturn(2L)
    when(metadata.fetchTotalFilesUpdated()).thenReturn(3L)
    when(metadata.fetchTotalRecordsWritten()).thenReturn(4L)
    when(metadata.fetchTotalUpdateRecordsWritten()).thenReturn(5L)
    when(metadata.fetchTotalInsertRecordsWritten()).thenReturn(6L)
    when(metadata.getTotalRecordsDeleted()).thenReturn(7L)
    when(metadata.fetchTotalBytesWritten()).thenReturn(8L)
    when(metadata.getTotalCreateTime()).thenReturn(9L)
    when(metadata.getTotalUpsertTime()).thenReturn(10L)
    metadata
  }
}
