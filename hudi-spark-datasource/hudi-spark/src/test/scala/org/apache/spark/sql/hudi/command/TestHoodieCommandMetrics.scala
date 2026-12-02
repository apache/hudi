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

import org.apache.hudi.common.model.HoodieCommitMetadata

import org.apache.spark.sql.hudi.common.{ExclusiveSuite, HoodieSparkSqlTestBase}
import org.mockito.Mockito.{mock, when}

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


  test("DataFrame writer reports commit metrics and source plan") {
    withTempDir { tmp =>
      val path = s"${tmp.getCanonicalPath}/df_write_metrics"
      spark.range(0, 100).selectExpr("id % 10 as id", "id as v").createOrReplaceTempView("df_write_src")
      val opts = Map("hoodie.table.name" -> "df_write_metrics",
        "hoodie.datasource.write.recordkey.field" -> "id",
        "hoodie.datasource.write.precombine.field" -> "v")
      spark.sql("select id, max(v) as v from df_write_src group by id")
        .write.format("hudi").options(opts).mode("overwrite").save(path)

      val (plan, metrics) = lastExecutionMetrics()
      assert(plan.contains("HoodieSaveIntoDataSourceCommand"))
      assert(plan.contains("Exchange"))
      assertResult("10")(metrics(HoodieCommandMetrics.NUM_WRITE_ROWS_KEY))
    }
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
