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

import org.apache.hudi.DataSourceWriteOptions.SPARK_SQL_INSERT_INTO_OPERATION
import org.apache.hudi.HoodieSparkUtils
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase

import java.text.SimpleDateFormat
import java.util.Date
import java.util.concurrent.TimeUnit

class TestTimeTravelTable extends HoodieSparkSqlTestBase {
  test("Test Insert and Update Record with time travel") {
    withSparkSqlSessionConfig(SPARK_SQL_INSERT_INTO_OPERATION.key -> "upsert") {
      Seq("cow", "mor").foreach { tableType =>
        withRecordType()(withTempDir { tmp =>
          val tableName1 = generateTableName
          spark.sql(
            s"""
               |create table $tableName1 (
               |  id int,
               |  name string,
               |  price double,
               |  ts long
               |) using hudi
               | tblproperties (
               |  type = '$tableType',
               |  primaryKey = 'id',
               |  preCombineField = 'ts'
               | )
               | location '${tmp.getCanonicalPath}/$tableName1'
         """.stripMargin)

          // 1st commit instant
          spark.sql(s"insert into $tableName1 values(1, 'a1', 10, 1000)")

          val metaClient1 = createMetaClient(spark, s"${tmp.getCanonicalPath}/$tableName1")
          val instant1 = metaClient1.getActiveTimeline.getAllCommitsTimeline
            .lastInstant().get().requestedTime

          // 2nd commit instant
          spark.sql(s"insert into $tableName1 values(1, 'a2', 20, 2000)")

          checkAnswer(s"select id, name, price, ts from $tableName1")(
            Seq(1, "a2", 20.0, 2000)
          )

          // time travel as of instant 1
          checkAnswer(
            s"select id, name, price, ts from $tableName1 TIMESTAMP AS OF '$instant1'")(
            Seq(1, "a1", 10.0, 1000)
          )
        })
      }
    }
  }

  test("Test Insert Into Records with time travel To new Table") {
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        // Create Non-Partitioned table
        val tableName1 = generateTableName
        spark.sql(
          s"""
             |create table $tableName1 (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using hudi
             | tblproperties (
             |  type = '$tableType',
             |  primaryKey = 'id',
             |  preCombineField = 'ts'
             | )
             | location '${tmp.getCanonicalPath}/$tableName1'
       """.stripMargin)

        spark.sql(s"insert into $tableName1 values(1, 'a1', 10, 1000)")

        val metaClient1 = createMetaClient(spark, s"${tmp.getCanonicalPath}/$tableName1")

        val instant1 = metaClient1.getActiveTimeline.getAllCommitsTimeline
          .lastInstant().get().requestedTime


        val tableName2 = generateTableName
        // Create a partitioned table
        spark.sql(
          s"""
             |create table $tableName2 (
             |  id int,
             |  name string,
             |  price double,
             |  ts long,
             |  dt string
             |) using hudi
             | tblproperties (primaryKey = 'id', type = '$tableType')
             | partitioned by (dt)
             | location '${tmp.getCanonicalPath}/$tableName2'
       """.stripMargin)

        // Insert into dynamic partition
        spark.sql(
          s"""
             | insert into $tableName2
             | select id, name, price, ts, '2022-02-14' as dt
             | from $tableName1 TIMESTAMP AS OF '$instant1'
        """.stripMargin)
        checkAnswer(s"select id, name, price, ts, dt from $tableName2")(
          Seq(1, "a1", 10.0, 1000, "2022-02-14")
        )

        // Insert into static partition
        spark.sql(
          s"""
             | insert into $tableName2 partition(dt = '2022-02-15')
             | select 2 as id, 'a2' as name, price, ts
             | from $tableName1 TIMESTAMP AS OF '$instant1'
        """.stripMargin)
        checkAnswer(
          s"select id, name, price, ts, dt from $tableName2")(
          Seq(1, "a1", 10.0, 1000, "2022-02-14"),
          Seq(2, "a2", 10.0, 1000, "2022-02-15")
        )
      }
    }
  }

  test("Test Two Table's Union Join with time travel") {
    withRecordType()(withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName

        val basePath = tmp.getCanonicalPath
        val tableName1 = tableName + "_1"
        val tableName2 = tableName + "_2"
        val path1 = s"$basePath/$tableName1"
        val path2 = s"$basePath/$tableName2"

        spark.sql(
          s"""
             |create table $tableName1 (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using hudi
             | tblproperties (
             |  type = '$tableType',
             |  primaryKey = 'id',
             |  preCombineField = 'ts'
             | )
             | location '$path1'
       """.stripMargin)

        spark.sql(
          s"""
             |create table $tableName2 (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using hudi
             | tblproperties (
             |  type = '$tableType',
             |  primaryKey = 'id',
             |  preCombineField = 'ts'
             | )
             | location '$path2'
       """.stripMargin)

        spark.sql(s"insert into $tableName1 values(1, 'a1', 10, 1000)")
        spark.sql(s"insert into $tableName1 values(2, 'a2', 20, 1000)")

        checkAnswer(s"select id, name, price, ts from $tableName1")(
          Seq(1, "a1", 10.0, 1000),
          Seq(2, "a2", 20.0, 1000)
        )

        spark.sql(s"insert into $tableName2 values(3, 'a3', 10, 1000)")
        spark.sql(s"insert into $tableName2 values(4, 'a4', 20, 1000)")

        checkAnswer(s"select id, name, price, ts from $tableName2")(
          Seq(3, "a3", 10.0, 1000),
          Seq(4, "a4", 20.0, 1000)
        )

        val metaClient1 = createMetaClient(spark, path1)
        val metaClient2 = createMetaClient(spark, path2)

        val instant1 = metaClient1.getActiveTimeline.getAllCommitsTimeline
          .lastInstant().get().requestedTime

        val instant2 = metaClient2.getActiveTimeline.getAllCommitsTimeline
          .lastInstant().get().requestedTime

        val sql =
          s"""
             |select id, name, price, ts from $tableName1 TIMESTAMP AS OF '$instant1' where id=1
             |union
             |select id, name, price, ts from $tableName2 TIMESTAMP AS OF '$instant2' where id>1
             |""".stripMargin

        checkAnswer(sql)(
          Seq(1, "a1", 10.0, 1000),
          Seq(3, "a3", 10.0, 1000),
          Seq(4, "a4", 20.0, 1000)
        )
      }
    })
  }

  test("Test Unsupported syntax can be parsed") {
    checkAnswer("select 1 distribute by 1")(Seq(1))
    withTempDir { dir =>
      val path = dir.toURI.getPath
      spark.sql(s"insert overwrite local directory '$path' using parquet select 1")
      // Requires enable hive support, so didn't test it
      // spark.sql(s"insert overwrite local directory '$path' stored as orc select 1")
    }
  }

  test("Test Select Record with time travel and Repartition") {
    withSparkSqlSessionConfig(SPARK_SQL_INSERT_INTO_OPERATION.key -> "upsert") {
      Seq("cow", "mor").foreach { tableType =>
        withTempDir { tmp =>
          val tableName = generateTableName
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  price double,
               |  ts long
               |) using hudi
               | tblproperties (
               |  type = '$tableType',
               |  primaryKey = 'id',
               |  preCombineField = 'ts'
               | )
               | location '${tmp.getCanonicalPath}/$tableName'
         """.stripMargin)

          // 1st commit instant
          spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")

          val metaClient = createMetaClient(spark, s"${tmp.getCanonicalPath}/$tableName")
          val instant1 = metaClient.getActiveTimeline.getAllCommitsTimeline
            .lastInstant().get().requestedTime

          // 2nd commit instant
          spark.sql(s"insert into $tableName values(1, 'a2', 20, 2000)")

          checkAnswer(s"select id, name, price, ts from $tableName distribute by cast(rand() * 2 as int)")(
            Seq(1, "a2", 20.0, 2000)
          )

          // time travel as of instant 1
          checkAnswer(
            s"select id, name, price, ts from $tableName TIMESTAMP AS OF '$instant1' distribute by cast(rand() * 2 as int)")(
            Seq(1, "a1", 10.0, 1000)
          )
        }
      }
    }
  }

  test("Test Time Travel With Schema Evolution") {
    withRecordType()(withTempDir { tmp =>
      withSparkSqlSessionConfig("hoodie.schema.on.read.enable" -> "true",
        "hoodie.datasource.write.schema.allow.auto.evolution.column.drop" -> "true",
        "hoodie.schema.on.read.enable" -> "true"
      ) {
        val tableName = generateTableName
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using hudi
             | tblproperties (
             |  primaryKey = 'id',
             |  preCombineField = 'ts'
             | )
             | location '${tmp.getCanonicalPath}/$tableName'
       """.stripMargin)

        spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")

        val metaClient = createMetaClient(spark, s"${tmp.getCanonicalPath}/$tableName")
        val instant1 = metaClient.reloadActiveTimeline().getAllCommitsTimeline
          .lastInstant().get().requestedTime

        // add column
        spark.sql(s"alter table $tableName add columns (company string)")
        spark.sql(s"insert into $tableName values(2, 'a2', 11, 1100, 'hudi')")
        val instant2 = metaClient.reloadActiveTimeline().getAllCommitsTimeline
          .lastInstant().get().requestedTime

        // drop column
        spark.sql(s"alter table $tableName drop column price")

        val result1 = spark.sql(s"select * from ${tableName} timestamp as of $instant1 order by id")
          .drop("_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name").collect()
        checkAnswer(result1)(Seq(1, "a1", 10.0, 1000))

        val result2 = spark.sql(s"select * from ${tableName} timestamp as of $instant2 order by id")
          .drop("_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name").collect()
        checkAnswer(result2)(
          Seq(1, "a1", 10.0, 1000, null),
          Seq(2, "a2", 11.0, 1100, "hudi")
        )

        val result3 = spark.sql(s"select * from ${tableName} order by id")
          .drop("_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name").collect()
        checkAnswer(result3)(
          Seq(1, "a1", 1000, null),
          Seq(2, "a2", 1100, "hudi")
        )
      }
    })
  }

  test("Test time travel with SQL:2011 temporal clause spellings") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  preCombineField = 'ts'
           | )
           | location '${tmp.getCanonicalPath}/$tableName'
       """.stripMargin)

      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")

      val metaClient = createMetaClient(spark, s"${tmp.getCanonicalPath}/$tableName")
      val instant1 = metaClient.getActiveTimeline.getAllCommitsTimeline
        .lastInstant().get().requestedTime

      spark.sql(s"insert into $tableName values(1, 'a2', 20, 2000)")

      Seq(
        s"select id, name, price, ts from $tableName SYSTEM_TIME AS OF '$instant1'",
        s"select id, name, price, ts from $tableName FOR SYSTEM_TIME AS OF '$instant1'",
        s"select id, name, price, ts from $tableName FOR TIMESTAMP AS OF '$instant1'"
      ).foreach { sql =>
        checkAnswer(sql)(Seq(1, "a1", 10.0, 1000))
      }
    }
  }

  test("Test time travel with epoch and datetime timestamp formats") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  preCombineField = 'ts'
           | )
           | location '${tmp.getCanonicalPath}/$tableName'
       """.stripMargin)

      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
      // Separate the two commits by more than a second in each direction so that a
      // second-granularity timestamp captured between them resolves to the first commit.
      Thread.sleep(2000)
      val betweenMillis = System.currentTimeMillis()
      val betweenSeconds = TimeUnit.MILLISECONDS.toSeconds(betweenMillis)
      val betweenDate = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(betweenMillis))
      Thread.sleep(2000)
      spark.sql(s"insert into $tableName values(1, 'a2', 20, 2000)")

      // Spark's native parser produces these timestamp expressions (an integer literal and a
      // string literal); the bridge carries them into the Hudi time-travel resolution, which
      // normalizes epoch-seconds and 'yyyy-MM-dd HH:mm:ss' strings to a commit instant.
      Seq(
        s"select id, name, price, ts from $tableName TIMESTAMP AS OF $betweenSeconds",
        s"select id, name, price, ts from $tableName TIMESTAMP AS OF '$betweenDate'"
      ).foreach { sql =>
        spark.sessionState.catalog.invalidateAllCachedTables()
        checkAnswer(sql)(Seq(1, "a1", 10.0, 1000))
      }
    }
  }

  test("Test time travel validation errors") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  preCombineField = 'ts'
           | )
           | location '${tmp.getCanonicalPath}/$tableName'
       """.stripMargin)
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")

      // Every version-travel spelling is rejected: Hudi does not support version-based time travel.
      Seq(
        s"select * from $tableName VERSION AS OF 1",
        s"select * from $tableName FOR VERSION AS OF 1",
        s"select * from $tableName SYSTEM_VERSION AS OF 1",
        s"select * from $tableName FOR SYSTEM_VERSION AS OF 1"
      ).foreach { sql =>
        checkExceptionContain(sql)("Version expression is not supported for time travel")
      }

      // Spark 3.3 rejects a subquery timestamp at parse time; Spark 3.4+ defer to the Hudi guard.
      val subqueryError = if (HoodieSparkUtils.isSpark3_3) {
        "Invalid time travel spec: timestamp expression cannot contain subqueries"
      } else {
        "timestamp expression cannot refer to any columns or contain subqueries"
      }
      checkExceptionContain(
        s"select * from $tableName TIMESTAMP AS OF (select max(ts) from $tableName)")(
        subqueryError)
    }
  }

  test("Test time travel on a non-Hudi table is left to Spark") {
    // Spark's in-memory test catalog serves `VERSION AS OF v` from table `<name>v` and
    // `TIMESTAMP AS OF ts` from table `<name><ts in micros>`.
    withSQLConf(
      "spark.sql.catalog.time_travel_cat" -> "org.apache.spark.sql.connector.catalog.InMemoryTableCatalog",
      "spark.sql.session.timeZone" -> "UTC") {
      val name = generateTableName
      val table = s"time_travel_cat.ns.$name"
      val versionOnlyTable = s"time_travel_cat.ns.$generateTableName"
      val tables = Seq("", "v1", "1000000").map(table + _) :+ s"${versionOnlyTable}v1"
      try {
        spark.sql("create namespace if not exists time_travel_cat.ns")
        Seq("" -> 1, "v1" -> 2, "1000000" -> 3).foreach { case (suffix, id) =>
          spark.sql(s"create table $table$suffix (id int) using parquet")
          spark.sql(s"insert into $table$suffix values ($id)")
        }
        spark.sql(s"create table ${versionOnlyTable}v1 (id int) using parquet")
        spark.sql(s"insert into ${versionOnlyTable}v1 values (4)")

        checkAnswer(s"select * from $table")(Seq(1))
        checkAnswer(s"select * from $table VERSION AS OF 'v1'")(Seq(2))
        checkAnswer(s"select * from $table TIMESTAMP AS OF '1970-01-01 00:00:01'")(Seq(3))
        checkAnswer(
          s"""with c as (select * from $table VERSION AS OF 'v1')
             |select c.id from c join $table TIMESTAMP AS OF '1970-01-01 00:00:01' t on c.id + 1 = t.id
             |""".stripMargin)(Seq(2))
        // A version of a table with no current version
        checkAnswer(s"select * from $versionOnlyTable VERSION AS OF 'v1'")(Seq(4))

        // A CTE named like a table in the current namespace must not read that table's version
        spark.sql("use time_travel_cat.ns")
        try {
          intercept[AnalysisException] {
            spark.sql(s"with $name as (select 9 as id) select * from $name VERSION AS OF 'v1'").collect()
          }
        } finally {
          spark.sql("use spark_catalog.default")
        }
      } finally {
        tables.foreach(t => spark.sql(s"drop table if exists $t"))
        spark.sql("drop namespace if exists time_travel_cat.ns")
      }
    }
  }
}
