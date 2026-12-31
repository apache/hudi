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

package org.apache.spark.sql.hudi.ddl

import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.HoodieSparkUtils
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, TableSchemaResolver}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase

class TestTruncateTable extends HoodieSparkSqlTestBase {

  Seq("cow", "mor").foreach { tableType =>
    Seq(false, true).foreach { partitioned =>
      test(s"Truncate retains evolved schema across empty refreshes: $tableType, partitioned=$partitioned") {
        withTempDir { tmp =>
          val tableName = generateTableName
          val tablePath = s"${tmp.getCanonicalPath}/$tableName"
          val partitionClause = if (partitioned) "partitioned by (value)" else ""
          spark.sql(s"create table $tableName (id int, value string) using hudi $partitionClause " +
            s"location '$tablePath' tblproperties (type='$tableType', primaryKey='id')")
          // a property the table config does not define is kept by the truncate
          val additional = new java.util.Properties()
          additional.setProperty("hoodie.test.additional.key", "carried")
          val created = createMetaClient(spark, tablePath)
          HoodieTableMetaClient.newTableBuilder().fromTableConfig(created.getTableConfig)
            .setAdditionalProperties(additional).initTable(created.getStorageConf, tablePath)
          spark.sql(s"insert into $tableName values (1, 'before')")
          spark.sql(s"alter table $tableName add columns (extra string)")
          val expectedSchema = new TableSchemaResolver(createMetaClient(spark, tablePath)).getTableSchema(false)

          // The second purge has no commits or data files from which to recover a schema.
          (1 to 2).foreach { _ =>
            spark.sql(s"truncate table $tableName")
            val metaClient = createMetaClient(spark, tablePath)
            assert(metaClient.getActiveTimeline.getWriteTimeline.filterCompletedInstants().empty())
            assertResult(expectedSchema)(metaClient.getTableConfig.getTableCreateSchema.get())
            assertResult("carried")(metaClient.getTableConfig.getProps.getProperty("hoodie.test.additional.key"))
            checkAnswer(s"select id, value, extra from $tableName")()
          }
          spark.sql(s"insert into $tableName (id, value, extra) values (2, 'after', 'retained')")
          checkAnswer(s"select id, value, extra from $tableName")(Seq(2, "after", "retained"))
        }
      }
    }
  }

  test("Rename keeps and truncate removes that partitions may be registered by zero copy bootstrap") {
    withTempDir { tmp =>
      Seq(true, false).foreach { byProcedure =>
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(s"create table $tableName (id int, value string) using hudi partitioned by (value) " +
          s"location '$tablePath' tblproperties (type='cow', primaryKey='id')")
        val created = createMetaClient(spark, tablePath)
        val enabled = new java.util.Properties()
        enabled.setProperty(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key, "true")
        HoodieTableConfig.update(created.getStorage, created.getMetaPath, enabled)
        spark.sql(s"refresh table $tableName")

        val renamed = s"${tableName}_renamed"
        spark.sql(s"alter table $tableName rename to $renamed")
        assert(createMetaClient(spark, tablePath).getTableConfig.isRegisterOnlyBootstrapEnabled)

        if (byProcedure) {
          spark.sql(s"call truncate_table(table => '$renamed')").collect()
        } else {
          spark.sql(s"truncate table $renamed")
        }
        assert(!createMetaClient(spark, tablePath).getTableConfig.isRegisterOnlyBootstrapEnabled)
      }
    }
  }

  test("Test Truncate non-partitioned Table") {
    Seq("cow", "mor").foreach { tableType =>
      val tableName = generateTableName
      // Create table
      spark.sql(
        s"""
            |create table $tableName (
            |  id int,
            |  name string,
            |  price double,
            |  ts long
            |) using hudi
            | options (
            |  type = '$tableType',
            |  primaryKey = 'id',
            |  orderingFields = 'ts'
            | )
       """.stripMargin)
      // Insert data
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
      // Truncate table
      spark.sql(s"truncate table $tableName")
      checkAnswer(s"select count(1) from $tableName")(Seq(0))

      // Insert data to the truncated table.
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
      checkAnswer(s"select id, name, price, ts from $tableName")(
        Seq(1, "a1", 10.0, 1000)
      )
    }
  }

  test("Test a cached view of a table reads no rows after the table is truncated") {
    // On Spark 4 the refresh of the table after a write resolves a relation whose options differ from those of
    // the relation in the cached plan, so it does not find the cached plan and the view is not re-executed
    assume(HoodieSparkUtils.isSpark3, "A cached plan is not re-executed after a write on Spark 4")
    Seq("cow", "mor").foreach { tableType =>
      val tableName = generateTableName
      val viewName = s"${tableName}_view"
      spark.sql(
        s"""
           |create table $tableName (id int, name string, price double, ts long) using hudi
           | tblproperties (type = '$tableType', primaryKey = 'id', orderingFields = 'ts')
         """.stripMargin)
      spark.sql(s"insert into $tableName values (1, 'a1', 10.0, 1000)")
      spark.sql(s"select id, name from $tableName").createOrReplaceTempView(viewName)
      spark.sql(s"cache table $viewName")
      checkAnswer(s"select id, name from $viewName")(Seq(1, "a1"))

      spark.sql(s"truncate table $tableName")
      withClue(s"$tableType table: ") {
        checkAnswer(s"select id, name from $viewName")()
      }
      spark.sql(s"uncache table $viewName")
    }
  }

  Seq(false, true).foreach { urlencode =>
    test(s"Test Truncate single-partition table' partitions, urlencode: $urlencode") {
      withTempDir { tmp =>
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"

        import spark.implicits._
        val df = Seq((1, "z3", "v1", "2021/10/01"), (2, "l4", "v1", "2021/10/02"))
          .toDF("id", "name", "ts", "dt")

        df.write.format("hudi")
          .option(HoodieWriteConfig.TBL_NAME.key, tableName)
          .option(TABLE_TYPE.key, MOR_TABLE_TYPE_OPT_VAL)
          .option(RECORDKEY_FIELD.key, "id")
          .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
          .option(PARTITIONPATH_FIELD.key, "dt")
          .option(URL_ENCODE_PARTITIONING.key(), urlencode)
          .option(HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key, "1")
          .option(HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key, "1")
          .mode(SaveMode.Overwrite)
          .save(tablePath)

        // register meta to spark catalog by creating table
        spark.sql(
          s"""
             |create table $tableName using hudi
             |location '$tablePath'
             |""".stripMargin)

        // truncate 2021-10-01 partition
        spark.sql(s"truncate table $tableName partition (dt='2021/10/01')")

        checkAnswer(s"select dt from $tableName")(Seq(s"2021/10/02"))

        // Truncate table
        spark.sql(s"truncate table $tableName")
        checkAnswer(s"select count(1) from $tableName")(Seq(0))
      }
    }
  }

  Seq(false, true).foreach { hiveStyle =>
    test(s"Test Truncate multi-level partitioned table's partitions, isHiveStylePartitioning: $hiveStyle") {
      withTempDir { tmp =>
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"

        import spark.implicits._
        val df = Seq((1, "z3", "v1", "2021", "10", "01"), (2, "l4", "v1", "2021", "10","02"))
          .toDF("id", "name", "ts", "year", "month", "day")

        df.write.format("hudi")
          .option(HoodieWriteConfig.TBL_NAME.key, tableName)
          .option(TABLE_TYPE.key, COW_TABLE_TYPE_OPT_VAL)
          .option(RECORDKEY_FIELD.key, "id")
          .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
          .option(PARTITIONPATH_FIELD.key, "year,month,day")
          .option(HIVE_STYLE_PARTITIONING.key, hiveStyle)
          .option(HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key, "1")
          .option(HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key, "1")
          .mode(SaveMode.Overwrite)
          .save(tablePath)

        // register meta to spark catalog by creating table
        spark.sql(
          s"""
             |create table $tableName using hudi
             |location '$tablePath'
             |""".stripMargin)

        // not specified all partition column
        checkExceptionContain(s"truncate table $tableName partition (year='2021', month='10')")(
          "All partition columns need to be specified for Hoodie's partition"
        )

        // truncate 2021-10-01 partition
        spark.sql(s"truncate table $tableName partition (year='2021', month='10', day='01')")

        checkAnswer(s"select id, name, ts, year, month, day from $tableName")(
          Seq(2, "l4", "v1", "2021", "10", "02")
        )

        // Truncate table
        spark.sql(s"truncate table $tableName")
        checkAnswer(s"select count(1) from $tableName")(Seq(0))
      }
    }
  }

  test("Test Truncate partition for a slash separated date partitioned table") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = s"${tmp.getCanonicalPath}/$tableName"

      spark.sql(
        s"""
           | create table $tableName (
           |  id bigint,
           |  name string,
           |  ts string,
           |  dt string
           | )
           | using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  orderingFields = 'ts',
           |  hoodie.datasource.write.slash.separated.date.partitioning = 'true'
           | )
           | partitioned by (dt)
           | location '$tablePath'
           |""".stripMargin)

      spark.sql(s"""insert into $tableName values (1, "z3", "v1", "2026-01-05"), (2, "l4", "v1", "2026-01-06")""")

      // the writer laid these out as 2026/01/05 and 2026/01/06, so TRUNCATE PARTITION has to name
      // the same directory -- naming the dashed value truncates nothing
      spark.sql(s"truncate table $tableName partition (dt='2026-01-05')")

      checkAnswer(s"select id, name, ts, dt from $tableName")(
        Seq(2, "l4", "v1", "2026-01-06")
      )
    }
  }
}
