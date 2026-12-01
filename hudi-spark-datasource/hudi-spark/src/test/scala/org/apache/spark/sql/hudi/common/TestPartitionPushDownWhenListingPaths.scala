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

package org.apache.spark.sql.hudi.common

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.util.PartitionPathEncodeUtils

class TestPartitionPushDownWhenListingPaths extends HoodieSparkSqlTestBase {

  test("Test push down different partitions") {
    Seq("true", "false").foreach { enableMetadata =>
      withSQLConf(HoodieMetadataConfig.ENABLE.key -> enableMetadata) {
        Seq("cow", "mor").foreach { tableType =>
          withTempDir { tmp =>
            val tableName = generateTableName
            spark.sql(
              s"""
                 |create table $tableName (
                 |  id int,
                 |  name string,
                 |  price double,
                 |  ts long,
                 |  date_par date,
                 |  country string,
                 |  hour int,
                 |  longValue long
                 |) using hudi
                 | location '${tmp.getCanonicalPath}'
                 | tblproperties (
                 |  primaryKey ='id',
                 |  type = '$tableType',
                 |  orderingFields = 'ts',
                 |  hoodie.datasource.write.hive_style_partitioning = 'true',
                 |  hoodie.datasource.write.partitionpath.urlencode = 'true'
                 | )
                 | PARTITIONED BY (date_par, country, hour, longValue)""".stripMargin)
            spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000, date '2023-02-27', 'ID', 1, 102345L)")
            spark.sql(s"insert into $tableName values(2, 'a2', 10, 1000, date '2023-02-28', 'US', 4, 102346L)")
            spark.sql(s"insert into $tableName values(3, 'a3', 10, 1000, date '2023-03-01', 'CN', 10, 102347L)")

            // Only filter one partition column
            checkAnswer(s"select id, name, price, ts from $tableName where date_par = date'2023-03-01' order by id")(
              Seq(3, "a3", 10.0, 1000)
            )

            // Filter with And operation
            checkAnswer(s"select id, name, price, ts from $tableName where date_par = date'2023-02-28' and hour = 4 order by id")(
              Seq(2, "a2", 10.0, 1000)
            )

            // Filter with Or operation
            checkAnswer(s"select id, name, price, ts from $tableName where date_par = date'2023-02-28' or country = 'CN' order by id")(
              Seq(2, "a2", 10.0, 1000),
              Seq(3, "a3", 10.0, 1000)
            )

            // Filter with GT
            checkAnswer(s"select id, name, price, ts from $tableName where date_par > date'2023-02-27' order by id")(
              Seq(2, "a2", 10.0, 1000),
              Seq(3, "a3", 10.0, 1000)
            )

            // Filter with LT
            checkAnswer(s"select id, name, price, ts from $tableName where longValue < 102346L order by id")(
              Seq(1, "a1", 10.0, 1000)
            )

            // Filter with EQ
            checkAnswer(s"select id, name, price, ts from $tableName where longValue = 102346L order by id")(
              Seq(2, "a2", 10.0, 1000)
            )

            // Filter with GT_EQ
            checkAnswer(s"select id, name, price, ts from $tableName where date_par >= date'2023-02-27' order by id")(
              Seq(1, "a1", 10.0, 1000),
              Seq(2, "a2", 10.0, 1000),
              Seq(3, "a3", 10.0, 1000)
            )

            // Filter with LT_EQ
            checkAnswer(s"select id, name, price, ts from $tableName where date_par <= date'2023-02-27' order by id")(
              Seq(1, "a1", 10.0, 1000)
            )

            // Filter with In operation
            checkAnswer(s"select id, name, price, ts from $tableName where country in ('CN', 'US') order by id")(
              Seq(2, "a2", 10.0, 1000),
              Seq(3, "a3", 10.0, 1000)
            )
          }
        }
      }
    }
  }

  test("Test push down an equality on an empty partition value matches Spark") {
    withTempDir { tmp =>
      val defaultPartition = PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH
      for (tableType <- Seq("cow", "mor"); (hiveStyle, urlEncode) <- Seq(("true", "false"), ("true", "true"), ("false", "false"))) {
        val sparkTable = generateTableName
        spark.sql(s"create table $sparkTable (id int, p string) using parquet partitioned by (p) location '${tmp.getCanonicalPath}/$sparkTable'")
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id int, p string) using hudi
             | location '$tablePath'
             | tblproperties (
             |  primaryKey = 'id',
             |  type = '$tableType',
             |  hoodie.datasource.write.hive_style_partitioning = '$hiveStyle',
             |  hoodie.datasource.write.partitionpath.urlencode = '$urlEncode'
             | )
             | partitioned by (p)""".stripMargin)
        Seq(sparkTable, tableName).foreach(t => spark.sql(s"insert into $t values (1, ''), (2, 'x')"))
        val clue = s"$tableType, hive style $hiveStyle, url encode $urlEncode"
        Seq("p = ''", "'' = p", s"p = '$defaultPartition'", s"'$defaultPartition' = p", "p is null", "id = 1", "p = 'x'").foreach { filter =>
          val expected = spark.table(sparkTable).where(filter).select("id", "p").collect()
          assertResult(expected, s"$clue, filter $filter")(
            spark.read.format("hudi").load(tablePath).where(filter).select("id", "p").collect())
          assertResult(expected, s"$clue, filter $filter")(spark.table(tableName).where(filter).select("id", "p").collect())
        }
        // a static partition spec naming the default partition overwrites it, even with no rows
        Seq(sparkTable, tableName).foreach(t => spark.sql(s"insert overwrite table $t partition (p = '$defaultPartition') select 3 where 1 = 0"))
        assertResult(spark.table(sparkTable).select("id", "p").orderBy("id").collect(), clue)(
          spark.table(tableName).select("id", "p").orderBy("id").collect())
      }
    }
  }

  test("Test insert overwrite of an empty partition value replaces the default partition") {
    withTempDir { tmp =>
      for ((hiveStyle, urlEncode) <- Seq(("true", "false"), ("true", "true"), ("false", "false"))) {
        val tableName = generateTableName
        spark.sql(
          s"""
             |create table $tableName (id int, p string) using hudi
             | location '${tmp.getCanonicalPath}/$tableName'
             | tblproperties (
             |  primaryKey = 'id',
             |  hoodie.datasource.write.hive_style_partitioning = '$hiveStyle',
             |  hoodie.datasource.write.partitionpath.urlencode = '$urlEncode'
             | )
             | partitioned by (p)""".stripMargin)
        spark.sql(s"insert into $tableName values (1, ''), (2, 'x')")
        spark.sql(s"insert overwrite table $tableName partition (p = '') select 3 where 1 = 0")
        checkAnswer(s"select id, p from $tableName order by id")(Seq(2, "x"))
        spark.sql(s"insert overwrite table $tableName partition (p = '') select 4")
        checkAnswer(s"select id, p from $tableName order by id")(Seq(2, "x"), Seq(4, null))
      }
    }
  }

  test("Test insert overwrite of the default partition of a table with no partitions") {
    withTempDir { tmp =>
      val defaultPartition = PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (id int, p string) using hudi
           | location '${tmp.getCanonicalPath}/$tableName'
           | tblproperties (
           |  primaryKey = 'id',
           |  hoodie.metadata.enable = 'true',
           |  hoodie.datasource.write.hive_style_partitioning = 'true',
           |  hoodie.datasource.write.partitionpath.urlencode = 'true'
           | )
           | partitioned by (p)""".stripMargin)
      // a commit with no rows initializes the metadata table with no partitions
      spark.sql(s"insert into $tableName select 1, 'x' where 1 = 0")
      spark.sql(s"insert overwrite table $tableName partition (p = '$defaultPartition') select 2 where 1 = 0")
      checkAnswer(s"select id, p from $tableName")()
      spark.sql(s"insert overwrite table $tableName partition (p = '') select 3")
      checkAnswer(s"select id, p from $tableName")(Seq(3, null))
    }
  }

  test("Test an empty partition value with a partition value extractor reading the default partition as empty") {
    withTempDir { tmp =>
      withSQLConf(DataSourceReadOptions.USE_PARTITION_VALUE_EXTRACTOR_ON_READ.key -> "true") {
        val extractor = classOf[MockEmptyDefaultPartitionValueExtractor].getName
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (id int, p string) using hudi
             | location '$tablePath'
             | tblproperties (
             |  primaryKey = 'id',
             |  hoodie.datasource.write.hive_style_partitioning = 'false',
             |  '${DataSourceWriteOptions.PARTITION_EXTRACTOR_CLASS.key}' = '$extractor',
             |  '${HoodieTableConfig.PARTITION_EXTRACTOR_CLASS.key}' = '$extractor'
             | )
             | partitioned by (p)""".stripMargin)
        spark.sql(s"insert into $tableName values (1, ''), (2, 'x')")
        checkAnswer(s"select id, p from $tableName order by id")(Seq(1, ""), Seq(2, "x"))
        Seq("p = ''", "'' = p").foreach { filter =>
          checkAnswer(s"select id, p from $tableName where $filter")(Seq(1, ""))
          checkAnswer(spark.read.format("hudi").load(tablePath).where(filter).select("id", "p").collect())(Seq(1, ""))
        }
        spark.sql(s"insert overwrite table $tableName partition (p = '') select 3 where 1 = 0")
        checkAnswer(s"select id, p from $tableName order by id")(Seq(2, "x"))
        spark.sql(s"insert overwrite table $tableName partition (p = '') select 4")
        checkAnswer(s"select id, p from $tableName order by id")(Seq(2, "x"), Seq(4, ""))
      }
    }
  }
}
