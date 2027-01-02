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

package org.apache.spark.sql.hudi.ddl

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.common.model.{HoodieRecord, HoodieTableType, WriteOperationType}
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaType}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.testutils.HoodieTestUtils.assertTableConfigs
import org.apache.hudi.common.util.HoodieStorageUtils
import org.apache.hudi.common.util.PartitionPathEncodeUtils.escapePathName
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding
import org.apache.hudi.storage.{HoodieStorage, StoragePath}
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration
import org.apache.hudi.testutils.Assertions
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.spark.sql.{AnalysisException, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType, HoodieCatalogTable}
import org.apache.spark.sql.execution.datasources.CreateTable
import org.apache.spark.sql.functions.{col, concat, expr, lit}
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils
import org.apache.spark.sql.hudi.command.CreateHoodieTableCommand
import org.apache.spark.sql.hudi.common.{ExtendedParserTestHelpers, HoodieSparkSqlTestBase}
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase.getLastCommitMetadata
import org.apache.spark.sql.types._
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertNull, assertTrue}

import scala.collection.JavaConverters._

class TestCreateTable extends HoodieSparkSqlTestBase with ExtendedParserTestHelpers {

  test("Test Create Managed Hoodie Table") {
    val databaseName = generateTableName
    spark.sql(s"create database if not exists $databaseName")
    spark.sql(s"use $databaseName")

    val tableName = generateTableName
    // Create a managed table
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long
         | ) using hudi
         | tblproperties (
         |   hoodie.database.name = "databaseName",
         |   hoodie.table.name = "tableName",
         |   primaryKey = 'id',
         |   orderingFields = 'ts',
         |   hoodie.datasource.write.operation = 'upsert'
         | )
       """.stripMargin)
    val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
    assertResult(tableName)(table.identifier.table)
    assertResult("hudi")(table.provider.get)
    assertResult(CatalogTableType.MANAGED)(table.tableType)
    assertResult(
      HoodieRecord.HOODIE_META_COLUMNS.asScala.map(StructField(_, StringType))
        ++ Seq(
        StructField("id", IntegerType),
        StructField("name", StringType),
        StructField("price", DoubleType),
        StructField("ts", LongType))
    )(table.schema.fields)
    assertFalse(table.properties.contains(HoodieTableConfig.DATABASE_NAME.key()))
    assertFalse(table.properties.contains(HoodieTableConfig.NAME.key()))
    assertFalse(table.properties.contains(OPERATION.key()))

    val tablePath = table.storage.properties("path")
    val metaClient = createMetaClient(spark, tablePath)
    val tableConfig = metaClient.getTableConfig
    assertResult(databaseName)(tableConfig.getDatabaseName)
    assertResult(tableName)(tableConfig.getTableName)
    assertFalse(tableConfig.contains(OPERATION.key()))

    val schemaOpt = tableConfig.getTableCreateSchema
    assertTrue(schemaOpt.isPresent, "Table create schema should be persisted")
    assertFalse(schemaOpt.get().getFields.asScala.exists(f => HoodieRecord.HOODIE_META_COLUMNS.contains(f.name())),
      "Table create schema should not include metadata fields")

    spark.sql("use default")
  }

  // the arm without a table version leaves the write table version unset, so the default version is covered as well
  Seq(Some(HoodieTableVersion.SIX), Some(HoodieTableVersion.EIGHT), Some(HoodieTableVersion.NINE), Some(HoodieTableVersion.TEN), None).foreach { tableVersion =>
    test(s"Test Create Hoodie Table With Options (tableVersion=${tableVersion.map(_.versionCode().toString).getOrElse("default")})") {
      val tableName = generateTableName
      val tableVersionOption = tableVersion.map(v => s"hoodie.write.table.version = '${v.versionCode()}',").getOrElse("")
      spark.sql(
        s"""
           | create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long,
           |  dt string
           | ) using hudi
           | partitioned by (dt)
           | options (
           |   hoodie.database.name = "databaseName",
           |   hoodie.table.name = "tableName",
           |   $tableVersionOption
           |   primaryKey = 'id',
           |   orderingFields = 'ts',
           |   hoodie.datasource.write.operation = 'upsert'
           | )
         """.stripMargin)
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
      assertResult(table.properties("type"))("cow")
      assertResult(table.properties("primaryKey"))("id")
      assertResult(table.properties("orderingFields"))("ts")
      assertResult(tableName)(table.identifier.table)
      assertResult("hudi")(table.provider.get)
      assertResult(CatalogTableType.MANAGED)(table.tableType)
      assertResult(
        HoodieRecord.HOODIE_META_COLUMNS.asScala.map(StructField(_, StringType))
          ++ Seq(
          StructField("id", IntegerType),
          StructField("name", StringType),
          StructField("price", DoubleType),
          StructField("ts", LongType),
          StructField("dt", StringType))
      )(table.schema.fields)
      assertFalse(table.properties.contains(HoodieTableConfig.DATABASE_NAME.key()))
      assertFalse(table.properties.contains(HoodieTableConfig.NAME.key()))
      assertFalse(table.properties.contains(OPERATION.key()))

      val tablePath = table.storage.properties("path")
      val metaClient = createMetaClient(spark, tablePath)
      assertTrue(metaClient.getTableConfig.contains(HoodieTableConfig.CREATE_SCHEMA))
      val expectedTableVersion = tableVersion.getOrElse(
        HoodieTableVersion.fromVersionCode(HoodieWriteConfig.WRITE_TABLE_VERSION.defaultValue()))
      assertTableConfigs(metaClient.getStorage, tablePath, expectedTableConfigs(tableName, expectedTableVersion).asJava)

      // the next write backfills the precombine key of a table created without it
      HoodieTableConfig.delete(metaClient.getStorage, metaClient.getMetaPath,
        java.util.Collections.singleton(HoodieTableConfig.PRECOMBINE_FIELD.key))
      spark.sql(s"insert into $tableName values (1, 'a1', 10.0, 1000, '2021-01-05')")
      val tableConfig = createMetaClient(spark, tablePath).getTableConfig
      assertResult(expectedTableVersion)(tableConfig.getTableVersion)
      assertResult(expectedTableConfigs(tableName, expectedTableVersion).get(HoodieTableConfig.PRECOMBINE_FIELD.key))(
        Option(tableConfig.getProps.getProperty(HoodieTableConfig.PRECOMBINE_FIELD.key)))
    }
  }

  private def expectedTableConfigs(tableName: String, tableVersion: HoodieTableVersion): Map[String, String] = {
    val commonConfigs = Map(
      "hoodie.database.name" -> "default",
      "hoodie.table.name" -> tableName,
      "hoodie.table.type" -> "COPY_ON_WRITE",
      "hoodie.table.version" -> tableVersion.versionCode().toString,
      "hoodie.table.recordkey.fields" -> "id",
      "hoodie.table.partition.fields" -> "dt",
      "hoodie.table.ordering.fields" -> "ts",
      "hoodie.table.keygenerator.type" -> "SIMPLE",
      "hoodie.table.format" -> "native",
      "hoodie.meta.fields.mode" -> "ALL",
      "hoodie.datasource.write.drop.partition.columns" -> "false",
      "hoodie.datasource.write.hive_style_partitioning" -> "true",
      "hoodie.datasource.write.partitionpath.urlencode" -> "false",
      "hoodie.datasource.write.partitionpath.timestamp.fractional.seconds" ->
        tableVersion.greaterThanOrEquals(HoodieTableVersion.TEN).toString,
      "hoodie.archivelog.folder" -> "archived",
      "hoodie.timeline.path" -> "timeline",
      "hoodie.timeline.history.path" -> "history")
    val layoutConfigs = if (tableVersion.lesserThan(HoodieTableVersion.EIGHT)) {
      Map(
        "hoodie.timeline.layout.version" -> "1",
        "hoodie.table.keygenerator.class" -> "org.apache.hudi.keygen.SimpleKeyGenerator")
    } else {
      Map(
        "hoodie.timeline.layout.version" -> "2",
        "hoodie.table.initial.version" -> tableVersion.versionCode().toString,
        "hoodie.record.merge.mode" -> "EVENT_TIME_ORDERING")
    }
    val mergeConfigs = if (tableVersion.lesserThan(HoodieTableVersion.NINE)) {
      Map(
        "hoodie.table.precombine.field" -> "ts",
        "hoodie.compaction.payload.class" -> "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
        "hoodie.record.merge.strategy.id" -> "eeb8d96f-b1e4-49fd-bbf8-28ac514178e5")
    } else {
      Map.empty[String, String]
    }
    val metaFieldsConfigs = if (tableVersion.lesserThan(HoodieTableVersion.TEN)) {
      Map("hoodie.populate.meta.fields" -> "true")
    } else {
      Map.empty[String, String]
    }
    commonConfigs ++ layoutConfigs ++ mergeConfigs ++ metaFieldsConfigs
  }

  test("Test Create External Hoodie Table") {
    withTempDir { tmp =>
      // Test create cow table.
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
           |  primaryKey = 'id,name',
           |  type = 'cow'
           | )
           | location '${tmp.getCanonicalPath}'
       """.stripMargin)
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))

      assertResult(tableName)(table.identifier.table)
      assertResult("hudi")(table.provider.get)
      assertResult(CatalogTableType.EXTERNAL)(table.tableType)
      assertResult(
        HoodieRecord.HOODIE_META_COLUMNS.asScala.map(StructField(_, StringType))
          ++ Seq(
          StructField("id", IntegerType),
          StructField("name", StringType),
          StructField("price", DoubleType),
          StructField("ts", LongType))
      )(table.schema.fields)
      assertResult(table.properties("type"))("cow")
      assertResult(table.properties("primaryKey"))("id,name")

      spark.sql(s"drop table $tableName")
      // Test create mor partitioned table
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long,
           |  dt string
           |) using hudi
           | partitioned by (dt)
           | tblproperties (
           |  primaryKey = 'id',
           |  type = 'mor'
           | )
           | location '${tmp.getCanonicalPath}/h0'
       """.stripMargin)
      val table2 = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
      assertResult(table2.properties("type"))("mor")
      assertResult(table2.properties("primaryKey"))("id")
      assertResult(Seq("dt"))(table2.partitionColumnNames)
      assertResult(classOf[HoodieParquetRealtimeInputFormat].getCanonicalName)(table2.storage.inputFormat.get)

      // Test create a external table with an existing table in the path
      val tableName3 = generateTableName
      spark.sql(
        s"""
           |create table $tableName3
           |using hudi
           |location '${tmp.getCanonicalPath}/h0'
         """.stripMargin)
      val table3 = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName3))
      assertResult(table3.properties("type"))("mor")
      assertResult(table3.properties("primaryKey"))("id")
      assertResult(
        HoodieRecord.HOODIE_META_COLUMNS.asScala.map(StructField(_, StringType))
          ++ Seq(
          StructField("id", IntegerType),
          StructField("name", StringType),
          StructField("price", DoubleType),
          StructField("ts", LongType),
          StructField("dt", StringType)
        )
      )(table3.schema.fields)
    }
  }

  test("Test Create External Hoodie Table with data") {
    withTempDir { tmp =>
      val options = Map(DataSourceWriteOptions.TABLE_TYPE.key -> HoodieTableType.MERGE_ON_READ.name(),
        HoodieTableConfig.ORDERING_FIELDS.key -> "ordering",
        DataSourceWriteOptions.RECORDKEY_FIELD.key -> "keyid",
        DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        HoodieWriteConfig.TBL_NAME.key -> "table1")
      val df = spark.range(0, 3).toDF("keyid")
        .withColumn("ordering", expr("keyid"))
        .withColumn("label", concat(lit("a"), col("keyid")))
        .withColumn("age", lit(1))
        .withColumn("p", lit(2))

      val basePath = tmp.getCanonicalPath
      df.write.format("hudi")
        .options(options)
        .option(DataSourceWriteOptions.OPERATION.key, "insert")
        .option("hoodie.insert.shuffle.parallelism", "4")
        .mode(SaveMode.Overwrite).save(tmp.getCanonicalPath)

      val storage = HoodieStorageUtils.getStorage(
        basePath, new HadoopStorageConfiguration(spark.sparkContext.hadoopConfiguration))
      assertTrue(storage.exists(new StoragePath(basePath)))
      val tableConfigPath = new StoragePath(basePath, ".hoodie/hoodie.properties")
      assertTrue(storage.exists(tableConfigPath))
      val tableConfigModificationTime = storage.getPathInfo(tableConfigPath).getModificationTime
      validateExternalTableCreation(storage, basePath, tableConfigModificationTime, Option.empty)
      validateExternalTableCreation(storage, basePath, tableConfigModificationTime, Option(generateTableName))
      validateExternalTableCreation(storage, basePath, tableConfigModificationTime, Option(generateTableName))
    }
  }

  private def validateExternalTableCreation(storage: HoodieStorage,
                                            basePath: String,
                                            tableConfigModificationTime: Long,
                                            databaseName: Option[String]): Unit = {
    val tableName = generateTableName
    if (databaseName.isDefined) {
      spark.sql(
        s"""
           |create database if not exists ${databaseName.get}
         """.stripMargin)
    }
    val tableIdentifier = if (databaseName.isDefined) databaseName.get + "." + tableName else tableName
    spark.sql(
      s"""
         |create table $tableIdentifier
         |using hudi
         |location '$basePath'
         """.stripMargin)
    // Table config should not be changed for an external table
    val tableConfigPath = new StoragePath(basePath, ".hoodie/hoodie.properties")
    assertEquals(tableConfigModificationTime, storage.getPathInfo(tableConfigPath).getModificationTime)
    val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName, databaseName))
    assertResult(table.tableType)(CatalogTableType.EXTERNAL)
    assertResult(table.properties("type"))("mor")
    assertResult(table.properties("primaryKey"))("keyid")
    assertResult(
      HoodieRecord.HOODIE_META_COLUMNS.asScala.map(StructField(_, StringType))
        ++ Seq(
        StructField("keyid", LongType),
        StructField("ordering", LongType),
        StructField("label", StringType),
        StructField("age", IntegerType),
        StructField("p", IntegerType)
      )
    )(table.schema.fields)
    checkAnswer(s"select keyid, label from $tableIdentifier")(
      Seq(0L, "a0"),
      Seq(1L, "a1"),
      Seq(2L, "a2")
    )
  }

  test("Test Table Column Validate") {
    withTempDir { tmp =>
      val tableName = generateTableName
      assertThrows[IllegalArgumentException] {
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using hudi
             | tblproperties (
             |  primaryKey = 'id1',
             |  type = 'cow'
             | )
             | location '${tmp.getCanonicalPath}'
       """.stripMargin)
      }

      assertThrows[IllegalArgumentException] {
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
             |  orderingFields = 'ts1',
             |  type = 'cow'
             | )
             | location '${tmp.getCanonicalPath}'
       """.stripMargin)
      }

      assertThrows[IllegalArgumentException] {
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
             |  orderingFields = 'ts',
             |  type = 'cow1'
             | )
             | location '${tmp.getCanonicalPath}'
       """.stripMargin)
      }
    }
  }

  test("Test Create Table As Select") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        // Create Non-Partitioned table
        val tableName1 = generateTableName
        spark.sql(
          s"""
             | create table $tableName1 using hudi
             | tblproperties(
             |    primaryKey = 'id',
             |    type = '$tableType'
             | )
             | location '${tmp.getCanonicalPath}/$tableName1'
             | AS
             | select 1 as id, 'a1' as name, 10 as price, 1000 as ts
       """.stripMargin)

        assertResult(WriteOperationType.BULK_INSERT) {
          getLastCommitMetadata(spark, s"${tmp.getCanonicalPath}/$tableName1").getOperationType
        }
        checkAnswer(s"select id, name, price, ts from $tableName1")(
          Seq(1, "a1", 10.0, 1000)
        )

        // Create Partitioned table
        val tableName2 = generateTableName
        spark.sql(
          s"""
             | create table $tableName2 using hudi
             | partitioned by (dt)
             | tblproperties(
             |    primaryKey = 'id',
             |    type = '$tableType'
             | )
             | location '${tmp.getCanonicalPath}/$tableName2'
             | AS
             | select 1 as id, 'a1' as name, 10 as price, '2021-04-01' as dt
         """.stripMargin
        )

        assertResult(WriteOperationType.BULK_INSERT) {
          getLastCommitMetadata(spark, s"${tmp.getCanonicalPath}/$tableName2").getOperationType
        }
        checkAnswer(s"select id, name, price, dt from $tableName2")(
          Seq(1, "a1", 10, "2021-04-01")
        )

        // Create table with multi-level partition
        val tableNameMultiLevelPartition = generateTableName
        spark.sql(
          s"""
             | create table $tableNameMultiLevelPartition using hudi
             | partitioned by (year, month, day)
             | tblproperties(
             |    primaryKey = 'id',
             |    type = '$tableType'
             | )
             | location '${tmp.getCanonicalPath}/$tableNameMultiLevelPartition'
             | AS
             | select 1 as id, 'a1' as name, 10 as price, '2021' as year, '04' as month, '01' as day
         """.stripMargin
        )

        checkAnswer(s"select id, name, price, year, month, day from $tableNameMultiLevelPartition")(
          Seq(1, "a1", 10, "2021", "04", "01")
        )

        // Create table with multi-level partition and out-of-order partition columns
        val tableNameMultiLevelPartitionDisorder = generateTableName
        spark.sql(
          s"""
             | create table $tableNameMultiLevelPartitionDisorder using hudi
             | partitioned by (year, month, day)
             | tblproperties(
             |    primaryKey = 'id',
             |    type = '$tableType'
             | )
             | location '${tmp.getCanonicalPath}/$tableNameMultiLevelPartitionDisorder'
             | AS
             | select 1 as id, 'a1' as name, 10 as price, '04' as month, '01' as day, '2021' as year
         """.stripMargin
        )

        checkAnswer(s"select id, name, price, year, month, day from $tableNameMultiLevelPartitionDisorder")(
          Seq(1, "a1", 10, "2021", "04", "01")
        )

        // Create Partitioned table with timestamp data type
        val tableName3 = generateTableName
        // CTAS failed with null primaryKey
        assertThrows[Exception] {
          spark.sql(
            s"""
               | create table $tableName3 using hudi
               | partitioned by (dt)
               | tblproperties(
               |    primaryKey = 'id',
               |    type = '$tableType'
               | )
               | location '${tmp.getCanonicalPath}/$tableName3'
               | AS
               | select null as id, 'a1' as name, 10 as price, '2021-05-07' as dt
               |
             """.stripMargin
          )
        }
        // Create table with timestamp type partition
        spark.sql(
          s"""
             | create table $tableName3 using hudi
             | partitioned by (dt)
             | tblproperties(
             |    primaryKey = 'id',
             |    type = '$tableType'
             | )
             | location '${tmp.getCanonicalPath}/$tableName3'
             | AS
             | select cast('2021-05-06 00:00:00' as timestamp) as dt, 1 as id, 'a1' as name, 10 as
             | price
         """.stripMargin
        )

        assertResult(WriteOperationType.BULK_INSERT) {
          getLastCommitMetadata(spark, s"${tmp.getCanonicalPath}/$tableName3").getOperationType
        }
        checkAnswer(s"select id, name, price, cast(dt as string) from $tableName3")(
          Seq(1, "a1", 10, "2021-05-06 00:00:00")
        )

        // Create table with date type partition
        val tableName4 = generateTableName
        spark.sql(
          s"""
             | create table $tableName4 using hudi
             | partitioned by (dt)
             | tblproperties(
             |    primaryKey = 'id',
             |    type = '$tableType'
             | )
             | location '${tmp.getCanonicalPath}/$tableName4'
             | AS
             | select cast('2021-05-06' as date) as dt, 1 as id, 'a1' as name, 10 as
             | price
         """.stripMargin
        )

        assertResult(WriteOperationType.BULK_INSERT) {
          getLastCommitMetadata(spark, s"${tmp.getCanonicalPath}/$tableName4").getOperationType
        }
        checkAnswer(s"select id, name, price, cast(dt as string) from $tableName4")(
          Seq(1, "a1", 10, "2021-05-06")
        )
      }
    }
  }

  test("Test create table like") {
    // 1. Test create table from an existing HUDI table
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        withTable(generateTableName) { sourceTable =>
          spark.sql(
            s"""
               |create table $sourceTable (
               |  id int,
               |  name string,
               |  price double,
               |  ts long
               |) using hudi
               | tblproperties (
               |  primaryKey = 'id,name',
               |  type = '$tableType'
               | )
               | location '${tmp.getCanonicalPath}/$sourceTable'""".stripMargin)

          // 1.1 Test Managed table
          withTable(generateTableName) { targetTable =>
            spark.sql(
              s"""
                 |create table $targetTable
                 |like $sourceTable
                 |using hudi""".stripMargin)

            val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(targetTable))

            assertResult(targetTable)(table.identifier.table)
            assertResult("hudi")(table.provider.get)
            assertResult(CatalogTableType.MANAGED)(table.tableType)
            assertResult(
              HoodieRecord.HOODIE_META_COLUMNS.asScala.map(StructField(_, StringType))
                ++ Seq(
                StructField("id", IntegerType),
                StructField("name", StringType),
                StructField("price", DoubleType),
                StructField("ts", LongType))
            )(table.schema.fields)
            assertResult(tableType)(table.properties("type"))
            assertResult("id,name")(table.properties("primaryKey"))

            // target table already exist
            assertThrows[IllegalArgumentException] {
              spark.sql(
                s"""
                   |create table $targetTable
                   |like $sourceTable
                   |using hudi""".stripMargin)
            }

            // should ignore if the table already exist
            spark.sql(
              s"""
                 |create table if not exists $targetTable
                 |like $sourceTable
                 |using hudi""".stripMargin)
          }

          // 1.2 Test External table
          withTable(generateTableName) { targetTable =>
            spark.sql(
              s"""
                 |create table $targetTable
                 |like $sourceTable
                 |using hudi
                 |location '${tmp.getCanonicalPath}/$targetTable'""".stripMargin)
            val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(targetTable))
            assertResult(CatalogTableType.EXTERNAL)(table.tableType)
          }


          // 1.3 New target table options should override source table's
          withTable(generateTableName) { targetTable =>
            spark.sql(
              s"""
                 |create table $targetTable
                 |like $sourceTable
                 |using hudi
                 |tblproperties (primaryKey = 'id')""".stripMargin)
            val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(targetTable))
            assertResult("id")(table.properties("primaryKey"))
          }
        }
      }
    }

    // 2. Test create table from an existing non-HUDI table
    withTempDir { tmp =>
      withTable(generateTableName) { sourceTable =>
        spark.sql(
          s"""
             |create table $sourceTable (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using parquet
             | tblproperties (
             |  non.hoodie.property='value'
             | )
             | location '${tmp.getCanonicalPath}/$sourceTable'""".stripMargin)

        withTable(generateTableName) { targetTable =>
          spark.sql(
            s"""
               |create table $targetTable
               |like $sourceTable
               |using hudi
               |tblproperties (
               | primaryKey = 'id,name',
               | type = 'cow'
               |)""".stripMargin)
          val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(targetTable))

          assertResult(targetTable)(table.identifier.table)
          assertResult("hudi")(table.provider.get)
          assertResult(CatalogTableType.MANAGED)(table.tableType)
          assertResult(
            HoodieRecord.HOODIE_META_COLUMNS.asScala.map(StructField(_, StringType))
              ++ Seq(
              StructField("id", IntegerType),
              StructField("name", StringType),
              StructField("price", DoubleType),
              StructField("ts", LongType))
          )(table.schema.fields)

          // Should not include non.hoodie.property
          assertResult(4)(table.properties.size)
          assertResult("cow")(table.properties("type"))
          assertResult("id,name")(table.properties("primaryKey"))
          assertResult("hudi")(table.properties("provider"))
        }
      }
    }
  }

  test("Test Create Table As Select With Auto record key gen") {
    withTempDir { tmp =>
      // Create Non-Partitioned table
      val tableName1 = generateTableName
      spark.sql(
        s"""
           | create table $tableName1 using hudi
           | tblproperties(
           |    type = 'cow'
           | )
           | location '${tmp.getCanonicalPath}/$tableName1'
           | AS
           | select 1 as id, 'a1' as name, 10 as price, 1000 as ts
       """.stripMargin)

      assertResult(WriteOperationType.BULK_INSERT) {
        getLastCommitMetadata(spark, s"${tmp.getCanonicalPath}/$tableName1").getOperationType
      }
      checkAnswer(s"select id, name, price, ts from $tableName1")(
        Seq(1, "a1", 10.0, 1000)
      )

      // Create Partitioned table
      val tableName2 = generateTableName
      spark.sql(
        s"""
           | create table $tableName2 using hudi
           | partitioned by (dt)
           | tblproperties(
           |    type = 'cow'
           | )
           | location '${tmp.getCanonicalPath}/$tableName2'
           | AS
           | select 1 as id, 'a1' as name, 10 as price, '2021-04-01' as dt
         """.stripMargin
      )

      assertResult(WriteOperationType.BULK_INSERT) {
        getLastCommitMetadata(spark, s"${tmp.getCanonicalPath}/$tableName2").getOperationType
      }
      checkAnswer(s"select id, name, price, dt from $tableName2")(
        Seq(1, "a1", 10, "2021-04-01")
      )
    }
  }

  test("Test Create Table As Select For existing table path") {
    val tableName1 = generateTableName
    spark.sql(
      s"""
         |create table $tableName1 (
         |  id int,
         |  name string,
         |  ts long
         |) using hudi
         | tblproperties (
         |  primaryKey = 'id',
         |  orderingFields = 'ts'
         |)
         |""".stripMargin)
    val tableLocation = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName1)).location
    spark.sql(s"drop table $tableName1")

    val tableName2 = generateTableName
    spark.sql(
      s"""
         |create table $tableName2 (
         |  id int,
         |  name string,
         |  ts long
         |) using hudi
         | tblproperties (
         |  primaryKey = 'id',
         |  orderingFields = 'ts'
         |)
         |location '$tableLocation'
     """.stripMargin)

    checkExceptionContain(
      s"""
         |create table $tableName1
         |using hudi
         |as select * from $tableName2
         |""".stripMargin
    )("Can not create the managed table")
    assertResult(true)(existsPath(tableLocation.toString))
  }

  test("Test Create ro/rt Table In The Right Way") {
    withTempDir { tmp =>
      val parentPath = tmp.getCanonicalPath
      val tableName1 = generateTableName
      spark.sql("set " + SPARK_SQL_INSERT_INTO_OPERATION.key + "=upsert")
      spark.sql(
        s"""
           |create table $tableName1 (
           |  id int,
           |  name string,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  orderingFields = 'ts',
           |  type = 'mor'
           | )
           | location '$parentPath/$tableName1'
       """.stripMargin)
      spark.sql(s"insert into $tableName1 values (1, 'a1', 1000)")
      spark.sql(s"insert into $tableName1 values (1, 'a2', 1100)")

      // drop ro and rt table, and recreate them
      val roTableName1 = tableName1 + "_ro"
      val rtTableName1 = tableName1 + "_rt"
      spark.sql(
        s"""
           |create table $roTableName1
           |using hudi
           |tblproperties (
           | 'hoodie.query.as.ro.table' = 'true'
           |)
           |location '$parentPath/$tableName1'
           |""".stripMargin
      )
      val roCatalogTable = spark.sessionState.catalog.getTableMetadata(TableIdentifier(roTableName1))
      assertResult(roCatalogTable.properties("type"))("mor")
      assertResult(roCatalogTable.properties("primaryKey"))("id")
      assertResult(roCatalogTable.properties("orderingFields"))("ts")
      assertResult(roCatalogTable.storage.properties("hoodie.query.as.ro.table"))("true")
      checkAnswer(s"select id, name, ts from $roTableName1")(
        Seq(1, "a1", 1000)
      )

      spark.sql(
        s"""
           |create table $rtTableName1
           |using hudi
           |tblproperties (
           | 'hoodie.query.as.ro.table' = 'false'
           |)
           |location '$parentPath/$tableName1'
           |""".stripMargin
      )
      val rtCatalogTable = spark.sessionState.catalog.getTableMetadata(TableIdentifier(rtTableName1))
      assertResult(rtCatalogTable.properties("type"))("mor")
      assertResult(rtCatalogTable.properties("primaryKey"))("id")
      assertResult(rtCatalogTable.properties("orderingFields"))("ts")
      assertResult(rtCatalogTable.storage.properties("hoodie.query.as.ro.table"))("false")
      checkAnswer(s"select id, name, ts from $rtTableName1")(
        Seq(1, "a2", 1100)
      )
    }
    spark.sessionState.conf.unsetConf(SPARK_SQL_INSERT_INTO_OPERATION.key)
  }

  test("Test Create ro/rt Table In The Wrong Way") {
    withTempDir { tmp =>
      val parentPath = tmp.getCanonicalPath

      // test the case that create rt/rt table on cow table
      val tableName1 = generateTableName
      spark.sql(
        s"""
           |create table $tableName1 (
           |  id int,
           |  name string,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  orderingFields = 'ts',
           |  type = 'cow'
           | )
           | location '$parentPath/$tableName1'
     """.stripMargin)
      spark.sql(s"insert into $tableName1 values (1, 'a1', 1000)")
      spark.sql(s"insert into $tableName1 values (1, 'a2', 1100)")

      val roTableName1 = tableName1 + "_ro"
      checkExceptionContain(
        s"""
           |create table $roTableName1
           |using hudi
           |tblproperties (
           | 'hoodie.query.as.ro.table' = 'true'
           |)
           |location '$parentPath/$tableName1'
           |""".stripMargin
      )("Creating ro/rt table should only apply to a mor table.")

      // test the case that create rt/rt table on a nonexistent table
      val tableName2 = generateTableName
      val rtTableName2 = tableName2 + "_rt"
      checkExceptionContain(
        s"""
           |create table $rtTableName2
           |using hudi
           |tblproperties (
           | 'hoodie.query.as.ro.table' = 'true'
           |)
           |location '$parentPath/$tableName2'
           |""".stripMargin
      )("Creating ro/rt table need the existence of the base table.")

      // test the case that CTAS
      val tableName3 = generateTableName
      checkExceptionContain(
        s"""
           | create table $tableName3 using hudi
           | tblproperties(
           |    primaryKey = 'id',
           |    orderingFields = 'ts',
           |    type = 'mor',
           |    'hoodie.query.as.ro.table' = 'true'
           | )
           | location '$parentPath/$tableName3'
           | AS
           | select 1 as id, 'a1' as name, 1000 as ts
           | """.stripMargin
      )("Not support CTAS for the ro/rt table")
    }
  }

  test("Test Create Table As Select With Tblproperties For Filter Props") {
    Seq("cow", "mor").foreach { tableType =>
      val tableName = generateTableName
      spark.sql(
        s"""
           | create table $tableName using hudi
           | partitioned by (dt)
           | tblproperties(
           |    hoodie.database.name = "databaseName",
           |    hoodie.table.name = "tableName",
           |    primaryKey = 'id',
           |    orderingFields = 'ts',
           |    hoodie.datasource.write.operation = 'upsert',
           |    type = '$tableType'
           | )
           | AS
           | select 1 as id, 'a1' as name, 10 as price, '2021-04-01' as dt, 1000 as ts
         """.stripMargin
      )
      checkAnswer(s"select id, name, price, dt from $tableName")(
        Seq(1, "a1", 10, "2021-04-01")
      )
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
      assertFalse(table.properties.contains(HoodieTableConfig.DATABASE_NAME.key()))
      assertFalse(table.properties.contains(HoodieTableConfig.NAME.key()))
      assertFalse(table.properties.contains(OPERATION.key()))

      val tablePath = table.storage.properties("path")
      val metaClient = createMetaClient(spark, tablePath)
      val tableConfig = metaClient.getTableConfig.getProps.asScala.toMap
      assertResult("default")(tableConfig(HoodieTableConfig.DATABASE_NAME.key()))
      assertResult(tableName)(tableConfig(HoodieTableConfig.NAME.key()))
      assertFalse(tableConfig.contains(OPERATION.key()))
    }
  }

  test("Test Create Table As Select With Options For Filter Props") {
    Seq("cow", "mor").foreach { tableType =>
      val tableName = generateTableName
      spark.sql(
        s"""
           | create table $tableName using hudi
           | partitioned by (dt)
           | options(
           |    hoodie.database.name = "databaseName",
           |    hoodie.table.name = "tableName",
           |    primaryKey = 'id',
           |    orderingFields = 'ts',
           |    hoodie.datasource.write.operation = 'upsert',
           |    type = '$tableType'
           | )
           | AS
           | select 1 as id, 'a1' as name, 10 as price, '2021-04-01' as dt, 1000 as ts
         """.stripMargin
      )
      checkAnswer(s"select id, name, price, dt from $tableName")(
        Seq(1, "a1", 10, "2021-04-01")
      )
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
      assertFalse(table.properties.contains(HoodieTableConfig.DATABASE_NAME.key()))
      assertFalse(table.properties.contains(HoodieTableConfig.NAME.key()))
      assertFalse(table.properties.contains(OPERATION.key()))

      val tablePath = table.storage.properties("path")
      val metaClient = createMetaClient(spark, tablePath)
      val tableConfig = metaClient.getTableConfig.getProps.asScala.toMap
      assertResult("default")(tableConfig(HoodieTableConfig.DATABASE_NAME.key()))
      assertResult(tableName)(tableConfig(HoodieTableConfig.NAME.key()))
      assertFalse(tableConfig.contains(OPERATION.key()))
    }
  }

  test("Test Create Table As Select when 'spark.sql.datetime.java8API.enabled' enables") {
    try {
      // enable spark.sql.datetime.java8API.enabled
      // and use java.time.Instant to replace java.sql.Timestamp to represent TimestampType.
      spark.conf.set("spark.sql.datetime.java8API.enabled", value = true)

      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName
           |using hudi
           |partitioned by(dt)
           |options(type = 'cow', primaryKey = 'id')
           |as
           |select 1 as id, 'a1' as name, 10 as price, cast('2021-05-07 00:00:00' as timestamp) as dt
           |""".stripMargin
      )

      checkAnswer(s"select id, name, price, cast(dt as string) from $tableName")(
        Seq(1, "a1", 10, "2021-05-07 00:00:00")
      )

    } finally {
      spark.conf.set("spark.sql.datetime.java8API.enabled", value = false)
    }
  }

  test("Test Create Table From Existing Hoodie Table") {
    withTempDir { tmp =>
      val databaseName = generateTableName
      spark.sql(s"create database if not exists $databaseName")
      spark.sql(s"use $databaseName")

      Seq("2021-08-02", "2021/08/02").foreach { partitionValue =>
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        import spark.implicits._
        val df = Seq((1, "a1", 10, 1000, partitionValue)).toDF("id", "name", "value", "ts", "dt")
        // Write a table by spark dataframe.
        df.write.format("hudi")
          .option(HoodieWriteConfig.TBL_NAME.key, s"original_$tableName")
          .option(TABLE_TYPE.key, COW_TABLE_TYPE_OPT_VAL)
          .option(RECORDKEY_FIELD.key, "id")
          .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
          .option(PARTITIONPATH_FIELD.key, "dt")
          .option(HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key, "1")
          .option(HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key, "1")
          .mode(SaveMode.Overwrite)
          .save(tablePath)

        // Create a table over the existing table.
        // Fail to create table if only specify partition columns, no table schema.
        checkExceptionContain(
          s"""
             |create table $tableName using hudi
             |partitioned by (dt)
             |location '$tablePath'
             |""".stripMargin
        )("It is not allowed to specify partition columns when the table schema is not defined.")

        spark.sql(
          s"""
             |create table $tableName using hudi
             |location '$tablePath'
             |""".stripMargin)
        checkAnswer(s"select id, name, value, ts, dt from $tableName")(
          Seq(1, "a1", 10, 1000, partitionValue)
        )
        // Check the missing properties for spark sql
        val metaClient = createMetaClient(spark, tablePath)
        val properties = metaClient.getTableConfig.getProps.asScala.toMap
        assertResult("dt")(properties(HoodieTableConfig.PARTITION_FIELDS.key))
        assertResult("ts")(properties(HoodieTableConfig.ORDERING_FIELDS.key))
        assertNull(metaClient.getTableConfig.getDatabaseName)
        assertResult(s"original_$tableName")(metaClient.getTableConfig.getTableName)

        // Test insert into
        spark.sql(s"insert into $tableName values(2, 'a2', 10, 1000, '$partitionValue')")
        checkAnswer(s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts, dt from $tableName order by id")(
          Seq("1", partitionValue, 1, "a1", 10, 1000, partitionValue),
          Seq("2", partitionValue, 2, "a2", 10, 1000, partitionValue)
        )
        // Test merge into
        spark.sql(
          s"""
             |merge into $tableName h0
             |using (select 1 as id, 'a1' as name, 11 as value, 1001 as ts, '$partitionValue' as dt) s0
             |on h0.id = s0.id
             |when matched then update set *
             |""".stripMargin)
        checkAnswer(s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts, dt from $tableName order by id")(
          Seq("1", partitionValue, 1, "a1", 11, 1001, partitionValue),
          Seq("2", partitionValue, 2, "a2", 10, 1000, partitionValue)
        )
        // Test update
        spark.sql(s"update $tableName set value = value + 1 where id = 2")
        checkAnswer(s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts, dt from $tableName order by id")(
          Seq("1", partitionValue, 1, "a1", 11, 1001, partitionValue),
          Seq("2", partitionValue, 2, "a2", 11, 1000, partitionValue)
        )
        // Test delete
        spark.sql(s"delete from $tableName where id = 1")
        checkAnswer(s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts, dt from $tableName order by id")(
          Seq("2", partitionValue, 2, "a2", 11, 1000, partitionValue)
        )
      }
    }
  }

  test("Test Create Table From Existing Hoodie Table For Multi-Level Partitioned Table") {
    withTempDir { tmp =>
      Seq("2021-08-02", "2021/08/02").foreach { day =>
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        import spark.implicits._
        val df = Seq((1, "a1", 10, 1000, day, 12)).toDF("id", "name", "value", "ts", "day", "hh")
        // Write a table by spark dataframe.
        df.write.format("hudi")
          .option(HoodieWriteConfig.TBL_NAME.key, tableName)
          .option(TABLE_TYPE.key, MOR_TABLE_TYPE_OPT_VAL)
          .option(RECORDKEY_FIELD.key, "id")
          .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
          .option(PARTITIONPATH_FIELD.key, "day,hh")
          .option(URL_ENCODE_PARTITIONING.key, "true")
          .option(HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key, "1")
          .option(HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key, "1")
          .mode(SaveMode.Overwrite)
          .save(tablePath)

        // Create a table over the existing table.
        spark.sql(
          s"""
             |create table $tableName using hudi
             |location '$tablePath'
             |""".stripMargin)
        checkAnswer(s"select _hoodie_record_key, id, name, value, ts, day, hh from $tableName")(
          Seq("id:1", 1, "a1", 10, 1000, day, 12)
        )
        // Check the missing properties for spark sql
        val metaClient = createMetaClient(spark, tablePath)
        val properties = metaClient.getTableConfig.getProps.asScala.toMap
        assertResult("day,hh")(properties(HoodieTableConfig.PARTITION_FIELDS.key))
        assertResult("ts")(properties(HoodieTableConfig.ORDERING_FIELDS.key))

        val escapedPathPart = escapePathName(day)

        val query = s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts, day, hh from $tableName order by id"
        // Test insert into
        spark.sql(s"insert into $tableName values(2, 'a2', 10, 1000, '$day', 12)")
        checkAnswer(query)(
          Seq("id:1", s"$escapedPathPart/12", 1, "a1", 10, 1000, day, 12),
          Seq("id:2", s"$escapedPathPart/12", 2, "a2", 10, 1000, day, 12))

        // Test merge into
        spark.sql(
          s"""
             |merge into $tableName h0
             |using (select 1 as id, 'a1' as name, 11 as value, 1001 as ts, '$day' as day, 12 as hh) s0
             |on h0.id = s0.id
             |when matched then update set *
             |""".stripMargin)
        checkAnswer(query)(
          Seq("id:1", s"$escapedPathPart/12", 1, "a1", 11, 1001, day, 12),
          Seq("id:2", s"$escapedPathPart/12", 2, "a2", 10, 1000, day, 12))

        // Test update
        spark.sql(s"update $tableName set value = value + 1 where id = 2")
        checkAnswer(query)(
          Seq("id:1", s"$escapedPathPart/12", 1, "a1", 11, 1001, day, 12),
          Seq("id:2", s"$escapedPathPart/12", 2, "a2", 11, 1000, day, 12))

        // Test delete
        spark.sql(s"delete from $tableName where id = 1")
        checkAnswer(query)(
          Seq("id:2", s"$escapedPathPart/12", 2, "a2", 11, 1000, day, 12))
      }
    }
  }

  test("Test Create Table with Complex Key Generator and Key Encoding") {
    withTempDir { tmp =>
      // the declared encoding is recorded on every table version: it describes the keys the table stores, and a
      // version 8 table carrying bare keys keeps VALUE_ONLY once it is upgraded
      Seq((ComplexKeyGenEncoding.VALUE_ONLY, 6), (ComplexKeyGenEncoding.FIELD_PREFIXED, 6),
        (ComplexKeyGenEncoding.VALUE_ONLY, 8), (ComplexKeyGenEncoding.FIELD_PREFIXED, 8),
        (ComplexKeyGenEncoding.VALUE_ONLY, 9), (ComplexKeyGenEncoding.FIELD_PREFIXED, 9)).foreach { params =>
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        val encoding = params._1
        val tableVersion = params._2
        import spark.implicits._
        // The encoding recorded on the table drives every SQL write on every table version.
        val keyPrefix = if (encoding.encodesFieldName()) "id:" else ""
        val df = Seq((1, "a1", 10, 1000, "2025-07-29", 12)).toDF("id", "name", "value", "ts", "day", "hh")
        // Write a table by spark dataframe.
        df.write.format("hudi")
          .option(HoodieWriteConfig.TBL_NAME.key, tableName)
          .option(TABLE_TYPE.key, MOR_TABLE_TYPE_OPT_VAL)
          .option(RECORDKEY_FIELD.key, "id")
          .option(ORDERING_FIELDS.key, "ts")
          .option(PARTITIONPATH_FIELD.key, "day,hh")
          .option(URL_ENCODE_PARTITIONING.key, "true")
          .option(HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key, "1")
          .option(HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key, "1")
          .option(HoodieWriteConfig.WRITE_TABLE_VERSION.key, tableVersion.toString)
          .option(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key, encoding.name)
          .mode(SaveMode.Overwrite)
          .save(tablePath)

        // Create a table over the existing table.
        spark.sql(
          s"""
             |create table $tableName using hudi
             |location '$tablePath'
             |""".stripMargin)
        checkAnswer(s"select _hoodie_record_key, id, name, value, ts, day, hh from $tableName")(
          Seq(keyPrefix + "1", 1, "a1", 10, 1000, "2025-07-29", 12)
        )
        spark.sql(
          s"""
             |ALTER TABLE $tableName
             |SET TBLPROPERTIES (hoodie.write.table.version = '$tableVersion')
             |""".stripMargin)
        // Check the missing properties for spark sql
        val metaClient = createMetaClient(spark, tablePath)
        val properties = metaClient.getTableConfig.getProps.asScala.toMap
        assertResult("day,hh")(properties(HoodieTableConfig.PARTITION_FIELDS.key))
        assertResult("ts")(properties(HoodieTableConfig.ORDERING_FIELDS.key))
        assertResult(encoding.name)(properties(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key))

        val query = s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts, day, hh from $tableName order by id"

        // Test insert into
        writeAndValidateWithComplexKeyGenerator(
          spark, tableName,
          s"insert into $tableName values(2, 'a2', 10, 1000, '2025-07-29', 12)", query
        )(
          Seq(keyPrefix + "1", "2025-07-29/12", 1, "a1", 10, 1000, "2025-07-29", 12)
        )(
          Seq(keyPrefix + "1", "2025-07-29/12", 1, "a1", 10, 1000, "2025-07-29", 12),
          Seq(keyPrefix + "2", "2025-07-29/12", 2, "a2", 10, 1000, "2025-07-29", 12)
        )

        // Test merge into
        writeAndValidateWithComplexKeyGenerator(
          spark, tableName,
          s"""
             |merge into $tableName h0
             |using (select 1 as id, 'a1' as name, 11 as value, 1001 as ts, '2025-07-29' as day, 12 as hh) s0
             |on h0.id = s0.id
             |when matched then update set *
             |""".stripMargin,
          query
        )(
          Seq(keyPrefix + "1", "2025-07-29/12", 1, "a1", 10, 1000, "2025-07-29", 12),
          Seq(keyPrefix + "2", "2025-07-29/12", 2, "a2", 10, 1000, "2025-07-29", 12)
        )(
          Seq(keyPrefix + "1", "2025-07-29/12", 1, "a1", 11, 1001, "2025-07-29", 12),
          Seq(keyPrefix + "2", "2025-07-29/12", 2, "a2", 10, 1000, "2025-07-29", 12)
        )

        // Test update
        writeAndValidateWithComplexKeyGenerator(
          spark, tableName,
          s"update $tableName set value = value + 1 where id = 2", query
        )(
          Seq(keyPrefix + "1", "2025-07-29/12", 1, "a1", 11, 1001, "2025-07-29", 12),
          Seq(keyPrefix + "2", "2025-07-29/12", 2, "a2", 10, 1000, "2025-07-29", 12)
        )(
          Seq(keyPrefix + "1", "2025-07-29/12", 1, "a1", 11, 1001, "2025-07-29", 12),
          Seq(keyPrefix + "2", "2025-07-29/12", 2, "a2", 11, 1000, "2025-07-29", 12)
        )

        // Test delete
        writeAndValidateWithComplexKeyGenerator(
          spark, tableName,
          s"delete from $tableName where id = 1", query
        )(
          Seq(keyPrefix + "1", "2025-07-29/12", 1, "a1", 11, 1001, "2025-07-29", 12),
          Seq(keyPrefix + "2", "2025-07-29/12", 2, "a2", 11, 1000, "2025-07-29", 12)
        )(
          Seq(keyPrefix + "2", "2025-07-29/12", 2, "a2", 11, 1000, "2025-07-29", 12)
        )
      }
    }
  }

  test("Test Create Table below version 9 records the ordering fields under the legacy key too") {
    // readers of a table below version 9 (0.x for version 6, 1.0.x for version 8) only know the precombine key
    Seq(6, 8).foreach { tableVersion =>
      withTempDir { tmp =>
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  ts long
             |) using hudi
             | location '$tablePath'
             | tblproperties (
             |  type = 'mor',
             |  primaryKey = 'id',
             |  orderingFields = 'ts',
             |  hoodie.write.table.version = '$tableVersion'
             | )
           """.stripMargin)
        assertOrderingFieldsKeys(tablePath, tableVersion)

        // a table written by 0.x records the ordering fields only under the precombine key
        val metaClient = createMetaClient(spark, tablePath)
        val legacyOrderingFields = new java.util.Properties()
        legacyOrderingFields.setProperty(HoodieTableConfig.PRECOMBINE_FIELD.key, "ts")
        HoodieTableConfig.updateAndDeleteProps(metaClient.getStorage, metaClient.getMetaPath, legacyOrderingFields,
          java.util.Collections.singleton(HoodieTableConfig.ORDERING_FIELDS.key))
        // ALTER TABLE RENAME re-creates the table from its own properties
        spark.sql(s"alter table $tableName rename to ${generateTableName}")
        assertOrderingFieldsKeys(tablePath, tableVersion)
      }
    }
  }

  private def assertOrderingFieldsKeys(tablePath: String, tableVersion: Int): Unit = {
    val tableConfig = createMetaClient(spark, tablePath).getTableConfig
    assertResult(tableVersion)(tableConfig.getTableVersion.versionCode())
    val properties = tableConfig.getProps.asScala.toMap
    assertResult(Some("ts"))(properties.get(HoodieTableConfig.ORDERING_FIELDS.key))
    assertResult(Some("ts"))(properties.get(HoodieTableConfig.PRECOMBINE_FIELD.key))
  }

  test("Test Merge Into a legacy single-field complex keygen table without the recorded encoding") {
    withTempDir { tmp =>
      // the checked-in 1.0.2 table (version 8): bare record keys, written before the encoding was recorded
      val fixtureName = "hudi-v8-table-complex-keygen"
      HoodieTestUtils.extractZipToDirectory(s"/upgrade-downgrade-fixtures/complex-keygen-tables/$fixtureName.zip", tmp.toPath, getClass)
      val tablePath = s"${tmp.getCanonicalPath}/$fixtureName"
      val tableName = generateTableName
      assertResult(false)(createMetaClient(spark, tablePath).getTableConfig.contains(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING))

      spark.sql(s"create table $tableName using hudi location '$tablePath'")
      checkAnswer(s"select _hoodie_record_key, id, ts from $tableName where id in ('id1', 'id2') order by id")(
        Seq("id1", "id1", 1001L), Seq("id2", "id2", 2001L))

      // the upgrading write: it must find the bare key of id1 and update it in place, not insert a prefixed twin
      spark.sql(
        s"""
           |merge into $tableName h0
           |using (
           |  select 'id1' as id, 'Alice_merged' as name, 5000L as ts, '2023-01-01' as `partition`, 'a' as category union all
           |  select 'id9' as id, 'Ivy' as name, 9000L as ts, '2023-01-05' as `partition`, 'a' as category
           |) s0
           |on h0.id = s0.id
           |when matched then update set *
           |when not matched then insert *
           |""".stripMargin)

      checkAnswer(s"select _hoodie_record_key, id, name, ts from $tableName where id in ('id1', 'id9') order by id")(
        Seq("id1", "id1", "Alice_merged", 5000L), Seq("id9", "id9", "Ivy", 9000L))
      assertResult(9L)(spark.sql(s"select id from $tableName").count())
      assertResult(9L)(spark.sql(s"select distinct _hoodie_record_key from $tableName").count())
      val properties = createMetaClient(spark, tablePath).getTableConfig.getProps.asScala.toMap
      assertResult(ComplexKeyGenEncoding.VALUE_ONLY.name)(properties(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key))

      // the table is at the current version now: with the property gone again, no upgrade runs and the SQL write
      // itself has to record the encoding from the data before keying its records
      val metaClient = createMetaClient(spark, tablePath)
      HoodieTableConfig.delete(metaClient.getStorage, metaClient.getMetaPath, Set(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key).asJava)
      spark.sql(s"update $tableName set name = 'Bob_updated', ts = 6000 where id = 'id2'")
      checkAnswer(s"select _hoodie_record_key, id, name, ts from $tableName where id = 'id2'")(
        Seq("id2", "id2", "Bob_updated", 6000L))
      assertResult(9L)(spark.sql(s"select distinct _hoodie_record_key from $tableName").count())
      assertResult(ComplexKeyGenEncoding.VALUE_ONLY.name)(
        createMetaClient(spark, tablePath).getTableConfig.getProps.asScala.toMap.apply(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key))
    }
  }

  test("Test Create Table with Complex Key Generator with multiple partition fields and record key fields") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = s"${tmp.getCanonicalPath}/$tableName"
      import spark.implicits._
      val df = Seq((1, "a1", 10, 1000, "2025-07-29", 12)).toDF("id", "name", "value", "ts", "day", "hh")
      // Write a table by spark dataframe.
      df.write.format("hudi")
        .option(HoodieWriteConfig.TBL_NAME.key, tableName)
        .option(TABLE_TYPE.key, MOR_TABLE_TYPE_OPT_VAL)
        .option(RECORDKEY_FIELD.key, "id,name")
        .option(ORDERING_FIELDS.key, "ts")
        .option(PARTITIONPATH_FIELD.key, "day,hh")
        .option(URL_ENCODE_PARTITIONING.key, "true")
        .option(HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key, "1")
        .option(HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key, "1")
        .mode(SaveMode.Overwrite)
        .save(tablePath)

      // Create a table over the existing table.
      spark.sql(
        s"""
           |create table $tableName using hudi
           |location '$tablePath'
           |""".stripMargin)
      checkAnswer(s"select _hoodie_record_key, id, name, value, ts, day, hh from $tableName")(
        Seq("id:1,name:a1", 1, "a1", 10, 1000, "2025-07-29", 12)
      )
      // Check the missing properties for spark sql
      val metaClient = createMetaClient(spark, tablePath)
      val properties = metaClient.getTableConfig.getProps.asScala.toMap
      assertResult("id,name")(properties(HoodieTableConfig.RECORDKEY_FIELDS.key))
      assertResult("day,hh")(properties(HoodieTableConfig.PARTITION_FIELDS.key))
      assertResult("ts")(properties(HoodieTableConfig.ORDERING_FIELDS.key))

      val query = s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts, day, hh from $tableName order by id"

      // Test insert into
      spark.sql(s"insert into $tableName values(2, 'a2', 10, 1000, '2025-07-29', 12)")
      checkAnswer(query)(
        Seq("id:1,name:a1", "2025-07-29/12", 1, "a1", 10, 1000, "2025-07-29", 12),
        Seq("id:2,name:a2", "2025-07-29/12", 2, "a2", 10, 1000, "2025-07-29", 12)
      )

      // Test merge into
      spark.sql(
        s"""
           |merge into $tableName h0
           |using (select 1 as id, 'a1' as name, 11 as value, 1001 as ts, '2025-07-29' as day, 12 as hh) s0
           |on h0.id = s0.id and h0.name = s0.name
           |when matched then update set *
           |""".stripMargin)
      checkAnswer(query)(
        Seq("id:1,name:a1", "2025-07-29/12", 1, "a1", 11, 1001, "2025-07-29", 12),
        Seq("id:2,name:a2", "2025-07-29/12", 2, "a2", 10, 1000, "2025-07-29", 12)
      )

      // Test update
      spark.sql(s"update $tableName set value = value + 1 where id = 2")
      checkAnswer(query)(
        Seq("id:1,name:a1", "2025-07-29/12", 1, "a1", 11, 1001, "2025-07-29", 12),
        Seq("id:2,name:a2", "2025-07-29/12", 2, "a2", 11, 1000, "2025-07-29", 12)
      )

      // Test delete
      spark.sql(s"delete from $tableName where id = 1")
      checkAnswer(query)(
        Seq("id:2,name:a2", "2025-07-29/12", 2, "a2", 11, 1000, "2025-07-29", 12)
      )
    }
  }

  test("Test Create Table From Existing Hoodie Table For None Partitioned Table") {
    withTempDir { tmp =>
      // Write a table by spark dataframe.
      val tableName = generateTableName
      import spark.implicits._
      val df = Seq((1, "a1", 10, 1000)).toDF("id", "name", "value", "ts")
      df.write.format("hudi")
        .option(HoodieWriteConfig.TBL_NAME.key, tableName)
        .option(TABLE_TYPE.key, COW_TABLE_TYPE_OPT_VAL)
        .option(RECORDKEY_FIELD.key, "id")
        .option(HoodieTableConfig.ORDERING_FIELDS.key, "ts")
        .option(PARTITIONPATH_FIELD.key, "")
        .option(HoodieWriteConfig.INSERT_PARALLELISM_VALUE.key, "1")
        .option(HoodieWriteConfig.UPSERT_PARALLELISM_VALUE.key, "1")
        .mode(SaveMode.Overwrite)
        .save(tmp.getCanonicalPath)

      // Create a table over the existing table.
      spark.sql(
        s"""
           |create table $tableName using hudi
           |location '${tmp.getCanonicalPath}'
           |""".stripMargin)
      checkAnswer(s"select id, name, value, ts from $tableName")(
        Seq(1, "a1", 10, 1000)
      )
      // Check the missing properties for spark sql
      val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
      val properties = metaClient.getTableConfig.getProps.asScala.toMap
      assertResult("ts")(properties(HoodieTableConfig.ORDERING_FIELDS.key))

      // Test insert into
      spark.sql(s"insert into $tableName values(2, 'a2', 10, 1000)")
      checkAnswer(s"select _hoodie_record_key, _hoodie_partition_path, id, name, value, ts from $tableName order by id")(
        Seq("1", "", 1, "a1", 10, 1000),
        Seq("2", "", 2, "a2", 10, 1000)
      )
      // Test merge into
      spark.sql(
        s"""
           |merge into $tableName h0
           |using (select 1 as id, 'a1' as name, 11 as value, 1001 as ts) s0
           |on h0.id = s0.id
           |when matched then update set *
           |""".stripMargin)
      checkAnswer(s"select id, name, value, ts from $tableName order by id")(
        Seq(1, "a1", 11, 1001),
        Seq(2, "a2", 10, 1000)
      )
      // Test update
      spark.sql(s"update $tableName set value = value + 1 where id = 2")
      checkAnswer(s"select id, name, value, ts from $tableName order by id")(
        Seq(1, "a1", 11, 1001),
        Seq(2, "a2", 11, 1000)
      )
      // Test delete
      spark.sql(s"delete from $tableName where id = 1")
      checkAnswer(s"select id, name, value, ts from $tableName order by id")(
        Seq(2, "a2", 11, 1000)
      )
    }
  }

  test("Test Create Table Existing In Catalog") {
    val tableName = generateTableName
    spark.sql(
      s"""
         |create table $tableName (
         | id int,
         | name string,
         | price double
         |) using hudi
         |tblproperties(primaryKey = 'id')
         |""".stripMargin
    )

    spark.sql(s"alter table $tableName add columns(ts bigint)")

    // Check "create table if not exists" works after schema evolution.
    spark.sql(
      s"""
         |create table if not exists $tableName (
         | id int,
         | name string,
         | price double
         |) using hudi
         |tblproperties(primaryKey = 'id')
         |""".stripMargin
    )
  }

  test("Test create table with comment") {
    val tableName = generateTableName
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long
         | ) using hudi
         | comment "This is a simple hudi table"
         | tblproperties (
         |   primaryKey = 'id',
         |   orderingFields = 'ts'
         | )
       """.stripMargin)
    val shown = spark.sql(s"show create table $tableName").head.getString(0)
    assertResult(true)(shown.contains("COMMENT 'This is a simple hudi table'"))
  }

  test("Test CTAS using an illegal definition -- a COW table with compaction enabled.") {
    val tableName = generateTableName
    checkExceptionContain(
      s"""
         | create table $tableName using hudi
         | tblproperties(
         |    primaryKey = 'id',
         |    type = 'cow',
         |    hoodie.compact.inline='true'
         | )
         | AS
         | select 1 as id, 'a1' as name, 10 as price, 1000 as ts
         |""".stripMargin)("Compaction is not supported on a CopyOnWrite table")
    val dbPath = spark.sessionState.catalog.getDatabaseMetadata("default").locationUri.getPath
    val tablePath = s"${dbPath}/${tableName}"
    assertResult(false)(existsPath(tablePath))

    // The same illegal CTAS against an explicit location must clean the external path up too.
    withTempDir { tmp =>
      val externalTableName = generateTableName
      val externalTablePath = s"${tmp.getCanonicalPath}/$externalTableName"
      checkExceptionContain(
        s"""
           | create table $externalTableName using hudi
           | tblproperties(
           |    primaryKey = 'id',
           |    type = 'cow',
           |    hoodie.compact.inline='true'
           | )
           | location '$externalTablePath'
           | AS
           | select 1 as id, 'a1' as name, 10 as price, 1000 as ts
           |""".stripMargin)("Compaction is not supported on a CopyOnWrite table")
      assertResult(false)(existsPath(externalTablePath))
    }
  }

  test("Test Create Non-Hudi Table(Parquet Table)") {
    val databaseName = generateTableName
    spark.sql(s"create database if not exists $databaseName")
    spark.sql(s"use $databaseName")

    val tableName = generateTableName
    // Create a managed table
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long
         | ) using parquet
       """.stripMargin)
    val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
    assertResult(tableName)(table.identifier.table)
    assertResult("parquet")(table.provider.get)
    assertResult(CatalogTableType.MANAGED)(table.tableType)
    assertResult(
      Seq(
        StructField("id", IntegerType),
        StructField("name", StringType),
        StructField("price", DoubleType),
        StructField("ts", LongType))
    )(table.schema.fields)

    spark.sql("use default")
  }

  test("Test Infer KegGenClazz") {
    def checkKeyGenerator(targetGenerator: String, tableName: String) = {
      val tablePath = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName)).location.getPath
      val metaClient = createMetaClient(spark, tablePath)
      val realKeyGenerator = metaClient.getTableConfig.getKeyGeneratorClassName
      assertResult(targetGenerator)(realKeyGenerator)
    }

    val tableName = generateTableName

    // Test Nonpartitioned table
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long
         | ) using hudi
         | comment "This is a simple hudi table"
         | tblproperties (
         |   primaryKey = 'id',
         |   orderingFields = 'ts'
         | )
       """.stripMargin)
    checkKeyGenerator("org.apache.hudi.keygen.NonpartitionedKeyGenerator", tableName)
    spark.sql(s"drop table $tableName")

    // Test single partitioned table
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long
         | ) using hudi
         | comment "This is a simple hudi table"
         | partitioned by (ts)
         | tblproperties (
         |   primaryKey = 'id',
         |   orderingFields = 'ts'
         | )
       """.stripMargin)
    checkKeyGenerator("org.apache.hudi.keygen.SimpleKeyGenerator", tableName)
    spark.sql(s"drop table $tableName")

    // Test single partitioned dual record keys table
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long
         | ) using hudi
         | comment "This is a simple hudi table"
         | partitioned by (ts)
         | tblproperties (
         |   primaryKey = 'id,name',
         |   orderingFields = 'ts'
         | )
       """.stripMargin)
    checkKeyGenerator("org.apache.hudi.keygen.ComplexKeyGenerator", tableName)
    spark.sql(s"drop table $tableName")
  }

  for (tableType <- Seq("cow", "mor"); external <- Seq(false, true); partitioned <- Seq(false, true)) {
    test(s"saveAsTable append preserves existing $tableType table (external=$external, partitioned=$partitioned)") {
      withTempDir { tmp =>
        val tableName = generateTableName
        val location = if (external) s"LOCATION '${tmp.getCanonicalPath}/$tableName'" else ""
        val partition = if (partitioned) "PARTITIONED BY (dt)" else ""
        spark.sql(
          s"""CREATE TABLE $tableName (id INT, name STRING, ts BIGINT, dt STRING)
             |USING hudi $partition $location
             |TBLPROPERTIES (type = '$tableType', primaryKey = 'id', orderingFields = 'ts')
             |""".stripMargin)
        try {
          spark.sql(s"INSERT INTO $tableName VALUES (1, 'first', 1, 'p1')")
          val identifier = TableIdentifier(tableName)
          val before = spark.sessionState.catalog.getTableMetadata(identifier)
          val tablePath = HoodieCatalogTable(spark, before).tableLocation
          val configBefore = createMetaClient(spark, tablePath).getTableConfig.getProps.asScala.toMap

          // Omit table options and partitionBy: these must come from the existing table.
          spark.sql("SELECT 2 AS id, 'second' AS name, CAST(2 AS BIGINT) AS ts, 'p2' AS dt")
            .write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
          checkAnswer(s"SELECT id, name, ts, dt FROM $tableName")(
            Seq(1, "first", 1L, "p1"), Seq(2, "second", 2L, "p2"))
          // saveAsTable appends by column name even when the input order differs.
          spark.sql("SELECT 'p3' AS dt, CAST(3 AS BIGINT) AS ts, 'third' AS name, 3 AS id")
            .write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
          checkAnswer(s"SELECT id, name, ts, dt FROM $tableName")(
            Seq(1, "first", 1L, "p1"), Seq(2, "second", 2L, "p2"), Seq(3, "third", 3L, "p3"))
          spark.sql("SELECT 2 AS id, 'updated' AS name, CAST(4 AS BIGINT) AS ts, 'p2' AS dt")
            .write.format("hudi").mode(SaveMode.Append)
            .option("hoodie.spark.sql.insert.into.operation", "upsert").saveAsTable(tableName)
          // The snapshot view must contain the updated row exactly once, including for MOR tables.
          checkAnswer(s"SELECT id, name, ts, dt FROM $tableName")(
            Seq(1, "first", 1L, "p1"), Seq(2, "updated", 4L, "p2"), Seq(3, "third", 3L, "p3"))
          val after = spark.sessionState.catalog.getTableMetadata(identifier)
          assertEquals(before.storage.locationUri, after.storage.locationUri)
          assertEquals(before.partitionColumnNames, after.partitionColumnNames)
          assertEquals(before.schema, after.schema)
          assertEquals(configBefore, createMetaClient(spark, tablePath).getTableConfig.getProps.asScala.toMap)
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $tableName")
        }
      }
    }
  }

  for (tableType <- Seq("cow", "mor")) {
    test(s"saveAsTable append aligns types and rejects extra columns for $tableType") {
      val tableName = generateTableName
      spark.sql(s"CREATE TABLE $tableName (id INT, name STRING) USING hudi " +
        s"TBLPROPERTIES (type = '$tableType', primaryKey = 'id')")
      try {
        spark.sql("SELECT 'first' AS name, CAST(1 AS BIGINT) AS id")
          .write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
        checkAnswer(s"SELECT id, name FROM $tableName")(Seq(1, "first"))
        assertEquals(IntegerType, spark.table(tableName).schema("id").dataType)
        val path = HoodieCatalogTable(spark, spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))).tableLocation
        assertEquals(IntegerType, spark.read.format("hudi").load(path).schema("id").dataType)
        val metaClient = createMetaClient(spark, path)
        val commitsBefore = metaClient.getActiveTimeline.getWriteTimeline.countInstants()
        val error = intercept[AnalysisException] {
          spark.sql("SELECT 2 AS id, 'second' AS name, 'unexpected' AS extra")
            .write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
        }
        assertTrue(error.getMessage.toLowerCase.contains("too many data columns"))
        assertEquals(commitsBefore, metaClient.reloadActiveTimeline().getWriteTimeline.countInstants())
        // A rejected append must leave the persisted and catalog schemas usable for later inserts.
        spark.sql(s"INSERT INTO $tableName VALUES (2, 'second')")
        checkAnswer(s"SELECT id, name FROM $tableName")(Seq(1, "first"), Seq(2, "second"))
      } finally {
        spark.sql(s"DROP TABLE IF EXISTS $tableName")
      }
    }
  }

  for (partitionColumns <- Seq(Seq.empty[String], Seq("dt"), Seq("name", "dt"))) {
    test(s"saveAsTable append validates specified partitioning ${partitionColumns.mkString(",")}") {
      val tableName = generateTableName
      val partition = if (partitionColumns.isEmpty) "" else s"PARTITIONED BY (${partitionColumns.mkString(",")})"
      spark.sql(s"CREATE TABLE $tableName (id INT, name STRING, dt STRING) USING hudi $partition " +
        "TBLPROPERTIES (primaryKey = 'id')")
      try {
        val df = spark.sql("SELECT 1 AS id, 'first' AS name, 'p1' AS dt")
        val error = intercept[AnalysisException] {
          df.write.format("hudi").mode(SaveMode.Append).partitionBy("name").saveAsTable(tableName)
        }
        assertTrue(error.getMessage.contains("does not match that of the existing table"))
        if (partitionColumns.size > 1) {
          intercept[AnalysisException] {
            df.write.format("hudi").mode(SaveMode.Append).partitionBy(partitionColumns.reverse: _*).saveAsTable(tableName)
          }
        }
        withSQLConf("spark.sql.caseSensitive" -> "false") {
          df.write.format("hudi").mode(SaveMode.Append)
            .partitionBy(partitionColumns.map(_.toUpperCase(java.util.Locale.ROOT)): _*).saveAsTable(tableName)
        }
        checkAnswer(s"SELECT id, name, dt FROM $tableName")(Seq(1, "first", "p1"))
      } finally {
        spark.sql(s"DROP TABLE IF EXISTS $tableName")
      }
    }
  }

  test("saveAsTable append rejects a non-Hudi table") {
    val tableName = generateTableName
    spark.sql(s"CREATE TABLE $tableName (id INT) USING parquet")
    try {
      val error = intercept[AnalysisException] {
        spark.sql("SELECT 1 AS id").write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
      }
      assertTrue(error.getMessage.contains("existing table uses parquet"))
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      checkAnswer(s"SELECT * FROM $tableName")(Seq(2))
    } finally {
      spark.sql(s"DROP TABLE IF EXISTS $tableName")
    }
  }

  test("saveAsTable append rejects conflicting table options") {
    val tableName = generateTableName
    spark.sql(s"CREATE TABLE $tableName (id INT, name STRING, ts BIGINT, dt STRING) USING hudi " +
      "PARTITIONED BY (dt) TBLPROPERTIES (primaryKey = 'id', orderingFields = 'ts')")
    try {
      val conflicts = Seq(
        "hoodie.datasource.write.recordkey.field" -> "name",
        "hoodie.datasource.write.precombine.field" -> "id",
        "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
        "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.ComplexKeyGenerator",
        "primaryKey" -> "name",
        "type" -> "mor")
      val df = spark.sql("SELECT 1 AS id, 'first' AS name, CAST(1 AS BIGINT) AS ts, 'p1' AS dt")
      conflicts.foreach { case (key, value) =>
        withClue(s"Conflicting option $key=$value: ") {
          val error = intercept[org.apache.hudi.exception.HoodieException] {
            df.write.format("hudi").mode(SaveMode.Append).option(key, value).saveAsTable(tableName)
          }
          assertTrue(error.getMessage.contains("Config conflict"))
        }
      }
      df.write.format("hudi").mode(SaveMode.Append)
        .option("primaryKey", "id").option("type", "cow").saveAsTable(tableName)
      checkAnswer(s"SELECT id, name, ts, dt FROM $tableName")(Seq(1, "first", 1L, "p1"))
    } finally {
      spark.sql(s"DROP TABLE IF EXISTS $tableName")
    }
  }

  for (caseSensitive <- Seq(false, true)) {
    test(s"saveAsTable append matches columns only by name (caseSensitive=$caseSensitive)") {
      withSQLConf("spark.sql.caseSensitive" -> caseSensitive.toString) {
        val tableName = generateTableName
        spark.sql(s"CREATE TABLE $tableName (id INT, first STRING, last STRING) USING hudi " +
          "TBLPROPERTIES (primaryKey = 'id')")
        try {
          val error = intercept[AnalysisException] {
            spark.sql("SELECT 1 AS id, 'Doe' AS last, 'John' AS first_name")
              .write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
          }
          assertTrue(error.getMessage.contains("first"))
          assertEquals(0L, spark.table(tableName).count())
          val upperCase = spark.sql("SELECT 'Doe' AS LAST, 1 AS ID, 'John' AS FIRST")
          if (caseSensitive) {
            intercept[AnalysisException] {
              upperCase.write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
            }
            spark.sql("SELECT 'Doe' AS last, 1 AS id, 'John' AS first")
              .write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
          } else {
            upperCase.write.format("hudi").mode(SaveMode.Append).saveAsTable(tableName)
          }
          // SQL INSERT INTO retains its positional fallback for differently named input columns.
          spark.sql(s"INSERT INTO $tableName SELECT 2 AS other_id, 'Jane' AS other_first, 'Roe' AS other_last")
          checkAnswer(s"SELECT id, first, last FROM $tableName")(
            Seq(1, "John", "Doe"), Seq(2, "Jane", "Roe"))
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $tableName")
        }
      }
    }
  }

  for (external <- Seq(false, true)) {
    test(s"saveAsTable append validates the qualified location (external=$external)") {
      withTempDir { tmp =>
        val tableName = generateTableName
        val locationClause = if (external) s"LOCATION '${tmp.getCanonicalPath}/$tableName'" else ""
        spark.sql(s"CREATE TABLE $tableName (id INT) USING hudi $locationClause TBLPROPERTIES (primaryKey = 'id')")
        try {
          spark.sql(s"INSERT INTO $tableName VALUES (1)")
          val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName)).location
          val other = new java.io.File(tmp, "other")
          val error = intercept[AnalysisException] {
            spark.sql("SELECT 2 AS id").write.format("hudi").mode(SaveMode.Append)
              .option("path", other.getCanonicalPath).saveAsTable(tableName)
          }
          assertTrue(error.getMessage.contains("doesn't match the specified location"))
          assertFalse(other.exists())
          checkAnswer(s"SELECT id FROM $tableName")(Seq(1))
          // Qualified URIs and unqualified paths referring to the same location are both valid.
          spark.sql("SELECT 2 AS id").write.format("hudi").mode(SaveMode.Append)
            .option("path", location.getPath).saveAsTable(tableName)
          spark.sql("SELECT 3 AS id").write.format("hudi").mode(SaveMode.Append)
            .option("path", location.toString + "/").saveAsTable(tableName)
          checkAnswer(s"SELECT id FROM $tableName")(Seq(1), Seq(2), Seq(3))
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $tableName")
        }
      }
    }
  }

  for (existsAtAnalysis <- Seq(false, true)) {
    test(s"saveAsTable append rejects table existence changes after analysis (existsAtAnalysis=$existsAtAnalysis)") {
      val tableName = generateTableName
      val createTable = s"CREATE TABLE $tableName (id INT) USING hudi TBLPROPERTIES (primaryKey = 'id')"
      if (existsAtAnalysis) {
        spark.sql(createTable)
      }
      try {
        val table = CatalogTable(TableIdentifier(tableName), CatalogTableType.MANAGED,
          CatalogStorageFormat.empty, new StructType(), provider = Some("hudi"))
        val query = spark.sql("SELECT 1 AS id").queryExecution.analyzed
        val analyzed = spark.sessionState.executePlan(CreateTable(table, SaveMode.Append, Some(query))).analyzed
        if (existsAtAnalysis) {
          spark.sql(s"DROP TABLE $tableName")
        } else {
          spark.sql(createTable)
        }
        val error = intercept[AnalysisException] {
          spark.sessionState.executePlan(analyzed).executedPlan.executeCollect()
        }
        assertTrue(error.getMessage.contains("existence changed after analysis"))
        if (existsAtAnalysis) {
          assertFalse(spark.catalog.tableExists(tableName))
        } else {
          assertEquals(0L, spark.table(tableName).count())
        }
      } finally {
        spark.sql(s"DROP TABLE IF EXISTS $tableName")
      }
    }
  }

  test("Test CTAS not de-duplicating (by default)") {
    withRecordType() {
      withTempDir { tmp =>
        val tableName = generateTableName
        spark.sql(
          s"""
             |CREATE TABLE $tableName USING hudi
             | LOCATION '${tmp.getCanonicalPath}/$tableName'
             | TBLPROPERTIES (
             |  primaryKey = 'id',
             |  orderingFields = 'ts'
             | )
             | AS SELECT * FROM (
             |  SELECT 1 as id, 'a1' as name, 10 as price, 1000 as ts
             |  UNION ALL
             |  SELECT 1 as id, 'a1' as name, 11 as price, 1001 as ts
             | )
       """.stripMargin)

        checkAnswer(s"select id, name, price, ts from $tableName")(
          Seq(1, "a1", 10.0, 1000),
          Seq(1, "a1", 11.0, 1001)
        )
      }
    }
  }

  test("Test init HoodieCatalogTable class for non-Hudi table") {
    val tableName = generateTableName
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long
         | ) using parquet
       """.stripMargin)
    val exception = intercept[IllegalArgumentException] {
      spark.sql(s"""call show_commits(table => '$tableName', limit => 10)""").collect()
    }
    assertTrue(exception.getMessage.contains(s"""$tableName is not a Hudi table"""))
  }

  test("Test hoodie table schema consistency for non-Avro data types") {
    val tableName = generateTableName
    spark.sql(
      s"""
         | create table $tableName (
         |  id tinyint,
         |  name varchar(10),
         |  price double,
         |  ts long
         | ) using hudi
         | tblproperties (
         |   primaryKey = 'id',
         |   orderingFields = 'ts'
         | )
       """.stripMargin)
    val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
    val hoodieCatalogTable = new HoodieCatalogTable(spark, table)
    val hoodieSchema = HoodieSqlCommonUtils.getTableSqlSchema(hoodieCatalogTable.metaClient, true)
    assertResult(hoodieSchema.get)(table.schema)
  }

  test("Test Create Hoodie Table With Options in different case") {
    val tableName = generateTableName
    spark.sql(
      s"""
         | create table $tableName (
         |  id int,
         |  name string,
         |  price double,
         |  ts long,
         |  dt string
         | ) using hudi
         | partitioned by (dt)
         | options (
         |   hoodie.database.name = "databaseName",
         |   hoodie.table.name = "tableName",
         |   PRIMARYKEY = 'id',
         |   orderingFields = 'ts',
         |   hoodie.datasource.write.operation = 'upsert'
         | )
       """.stripMargin)
    val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
    assertResult(table.properties("type"))("cow")
    assertResult(table.properties("primaryKey"))("id")
    assertResult(table.properties("orderingFields"))("ts")
  }

  test("Test Create Hoodie Table with existing hoodie.properties") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = s"${tmp.getCanonicalPath}"
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long
           |) using hudi
           | location '$tablePath'
           | tblproperties (
           |  primaryKey ='id',
           |  type = 'cow',
           |  orderingFields = 'ts'
           | )
       """.stripMargin)

      // drop the table without purging hdfs directory
      spark.sql(s"drop table $tableName".stripMargin)

      val tableSchemaAfterCreate1 = createMetaClient(spark, tablePath).getTableConfig.getTableCreateSchema

      // avro schema name and namespace should not change should not change
      spark.newSession().sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long
           |) using hudi
           | location '$tablePath'
           | tblproperties (
           |  primaryKey ='id',
           |  type = 'cow',
           |  orderingFields = 'ts'
           | )
       """.stripMargin)

      val tableSchemaAfterCreate2 = createMetaClient(spark, tablePath).getTableConfig.getTableCreateSchema

      assertResult(tableSchemaAfterCreate1.get)(tableSchemaAfterCreate2.get)
    }
  }

  test("Test Create Hoodie Table with base file format") {
    // Parquet
    Seq("cow", "mor").foreach { tableType =>
      withTable(generateTableName) { tableName =>
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using hudi
             | tblproperties (
             |  primaryKey ='id',
             |  type = '$tableType',
             |  orderingFields = 'ts',
             |  hoodie.table.base.file.format = 'PARQUET'
             | )
       """.stripMargin)
        val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
        assertResult(table.storage.serde.get)("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
        assertResult(table.storage.inputFormat.get)(
          if (tableType.equals("mor")) "org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat"
          else "org.apache.hudi.hadoop.HoodieParquetInputFormat")
        assertResult(table.storage.outputFormat.get)("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat")
      }
    }

    // Orc
    withTable(generateTableName) { tableName =>
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  price double,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey ='id',
           |  type = 'cow',
           |  orderingFields = 'ts',
           |  hoodie.table.base.file.format = 'ORC'
           | )
       """.stripMargin)
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
      assertResult(table.storage.serde.get)("org.apache.hadoop.hive.ql.io.orc.OrcSerde")
      assertResult(table.storage.inputFormat.get)("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat")
      assertResult(table.storage.outputFormat.get)("org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat")
    }
  }

  test("Test Create Hoodie Table with table configs") {
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      withTable(generateTableName) { tableName =>
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  price double,
             |  ts long
             |) using hudi
             | tblproperties (
             |  hoodie.table.recordkey.fields ='id',
             |  hoodie.table.type = '$tableType',
             |  hoodie.table.ordering.fields = 'ts'
             | )
       """.stripMargin)
        val hoodieCatalogTable = HoodieCatalogTable(spark, TableIdentifier(tableName))
        assertResult(Array("id"))(hoodieCatalogTable.primaryKeys)
        assertResult(tableType)(hoodieCatalogTable.tableTypeName)
        assertResult(java.util.Collections.singletonList[String]("ts"))(hoodieCatalogTable.orderingFields)
      }
    }
  }

  test("Test Create Hoodie Table With Multiple Partitions") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = s"${tmp.getCanonicalPath}"
      // throws error if order in partition by different from that in create table
      assertThrows[IllegalArgumentException] {
        spark.sql(
          s"""
             | create table $tableName (
             |    ts BIGINT,
             |    id STRING,
             |    rider STRING,
             |    driver STRING,
             |    fare DOUBLE,
             |    city STRING,
             |    state STRING
             |) using hudi
             | options(
             |    primaryKey = 'id'
             |)
             |PARTITIONED BY (state, city)
             |location '$tablePath';
       """.stripMargin)
      }
      // otherwise successful
      spark.sql(
        s"""
           | create table $tableName (
           |    ts BIGINT,
           |    id STRING,
           |    rider STRING,
           |    driver STRING,
           |    fare DOUBLE,
           |    city STRING,
           |    state STRING
           |) using hudi
           | options(
           |    primaryKey = 'id'
           |)
           |PARTITIONED BY (city, state)
           |location '$tablePath';
       """.stripMargin)
      // insert and validate
      spark.sql(s"insert into $tableName values(1695332066,'trip3','rider-E','driver-O',93.50,'austin','texas')")
      checkAnswer(s"select ts, id, rider, driver, fare, city, state from $tableName")(
        Seq(1695332066, "trip3", "rider-E", "driver-O", 93.50, "austin", "texas")
      )
    }
  }

  test("Test Create Table In Inconsistent Schemes") {
    withTempDir { tmp =>
      val parentPath = tmp.getCanonicalPath

      // test the case that create same table after change schema
      val tableName1 = generateTableName
      spark.sql(
        s"""
           |create table $tableName1 (
           |  id int,
           |  name string,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  orderingFields = 'ts',
           |  type = 'cow'
           | )
           | location '$parentPath/$tableName1'
     """.stripMargin)
      spark.sql(s"insert into $tableName1 values (1, 'a1', 1000)")
      spark.sql(s"insert into $tableName1 values (1, 'a2', 1100)")
      spark.sql(s"drop table $tableName1")

      checkExceptionContain(
        s"""
           |create table $tableName1 (
           |  id int,
           |  name map<string, string>,
           |  ts long
           |) using hudi
           | tblproperties (
           |  primaryKey = 'id',
           |  orderingFields = 'ts',
           |  type = 'cow'
           | )
           | location '$parentPath/$tableName1'
     """.stripMargin
      )("Failed to create catalog table in metastore")
    }
  }

  test("Test Create Table with Same Value for Partition and Precombine") {
    withSQLConf("hoodie.parquet.small.file.limit" -> "0",
      DataSourceWriteOptions.SPARK_SQL_INSERT_INTO_OPERATION.key -> "upsert") {
      withTempDir { tmp =>
        Seq("cow", "mor").foreach { tableType =>
          // simple partition path
          val tableName = generateTableName
          val basePath = s"${tmp.getCanonicalPath}/$tableName"
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  price double,
               |  ts long
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  orderingFields = 'ts'
               | )
               | partitioned by(ts)
               | location '$basePath'
       """.stripMargin)
          spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
          spark.sql(s"insert into $tableName values(1, 'a2', 10, 1000)")
          checkAnswer(s"select id, name from $tableName")(
            Seq(1, "a2")
          )
          checkAnswer(s"select id, name, price, ts from $tableName")(
            Seq(1, "a2", 10.0, 1000)
          )

          // complex keygen, variable timestamp partition is precombine
          val tableName2 = generateTableName
          val basePath2 = s"${tmp.getCanonicalPath}/$tableName2"
          spark.sql(
            s"""
               |create table $tableName2 (
               |  id int,
               |  name string,
               |  price double,
               |  segment string,
               |  ts long
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  orderingFields = 'ts',
               |  'hoodie.datasource.write.partitionpath.field' = 'segment:simple,ts:timestamp',
               |  'hoodie.datasource.write.keygenerator.class' = 'org.apache.hudi.keygen.CustomKeyGenerator',
               |  'hoodie.keygen.timebased.timestamp.type' = 'SCALAR',
               |  'hoodie.keygen.timebased.output.dateformat' = 'YYYY',
               |  'hoodie.keygen.timebased.timestamp.scalar.time.unit' = 'seconds'
               | )
               | partitioned by(segment,ts)
               | location '$basePath2'
       """.stripMargin)
          spark.sql(s"insert into $tableName2 values(1, 'a1', 10, 'seg1', 1000)")
          spark.sql(s"insert into $tableName2 values(1, 'a2', 10, 'seg1', 1000)")
          checkAnswer(s"select id, name from $tableName2")(
            Seq(1, "a2")
          )
          checkAnswer(s"select id, name, price, segment, ts from $tableName2")(
            Seq(1, "a2", 10.0, "seg1", 1000)
          )

          // complex keygen, simple partition is precombine
          val tableName3 = generateTableName
          val basePath3 = s"${tmp.getCanonicalPath}/$tableName3"
          spark.sql(
            s"""
               |create table $tableName3 (
               |  id int,
               |  name string,
               |  price double,
               |  segment string,
               |  ts long
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  orderingFields = 'segment',
               |  'hoodie.datasource.write.partitionpath.field' = 'segment:simple,ts:timestamp',
               |  'hoodie.datasource.write.keygenerator.class' = 'org.apache.hudi.keygen.CustomKeyGenerator',
               |  'hoodie.keygen.timebased.timestamp.type' = 'SCALAR',
               |  'hoodie.keygen.timebased.output.dateformat' = 'YYYY',
               |  'hoodie.keygen.timebased.timestamp.scalar.time.unit' = 'seconds'
               | )
               | partitioned by(segment,ts)
               | location '$basePath3'
       """.stripMargin)
          spark.sql(s"insert into $tableName3 values(1, 'a1', 10, 'seg1', 1000)")
          spark.sql(s"insert into $tableName3 values(1, 'a2', 10, 'seg1', 1000)")
          checkAnswer(s"select id, name from $tableName3")(
            Seq(1, "a2")
          )
          checkAnswer(s"select id, name, price, segment, ts from $tableName3")(
            Seq(1, "a2", 10.0, "seg1", 1000)
          )
        }
      }
    }
  }

  test("Test Table Init Without Database Name Defaults And Reads Successfully") {
    withTempDir { tmp =>
      val tablePath = tmp.getCanonicalPath
      val tableName = generateTableName

      // 1. Init table WITHOUT database name using low-level API
      HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(tableName)
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        // IMPORTANT: NOT calling .setDatabaseName() here.
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      // 2. Insert records.
      val data = Seq(
        (1, "Alice", 100L),
        (2, "Bob", 200L),
        (3, "Charlie", 300L)
      )
      import spark.implicits._
      data.toDF("id", "name", "ts")
        .write
        .format("hudi")
        .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "id")
        .option(DataSourceWriteOptions.PRECOMBINE_FIELD.key, "ts")
        .option(HoodieWriteConfig.TBL_NAME.key, tableName)
        .mode(SaveMode.Append)
        .save(tablePath)

      // 3. Read back using Spark to validate read works.
      val resultDf = spark.read.format("hudi").load(tablePath)
      assertResult(3)(resultDf.count())
    }
  }

  test("Test Create Table Via SQL Without Database Defaults To Default") {
    withTempDir { tmp =>
      val tableName = generateTableName

      // Create table without specifying database (should default to current database)
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  ts long
           |) using hudi
           |tblproperties (
           |  primaryKey = 'id',
           |  orderingFields = 'ts'
           |)
           |location '${tmp.getCanonicalPath}'
       """.stripMargin)

      // Insert data
      spark.sql(s"INSERT INTO $tableName VALUES (1, 'Alice', 100), (2, 'Bob', 200)")

      // Read back
      val resultDf = spark.sql(s"SELECT * FROM $tableName")
      assertResult(2)(resultDf.count())
    }
  }

  def writeAndValidateWithComplexKeyGenerator(spark: SparkSession,
                                              tableName: String,
                                              dmlToWrite: String,
                                              query: String)(
                                               expectedRowsBefore: Seq[Any]*)(expectedRowsAfter: Seq[Any]*): Unit = {
    checkAnswer(query)(expectedRowsBefore: _*)
    spark.sql(dmlToWrite)
    checkAnswer(query)(expectedRowsAfter: _*)
  }

  test("test create table with BLOB column") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  video BLOB COMMENT 'Product demonstration video'
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      // Verify schema has hudi_blob metadata
      val schema = spark.table(tableName).schema
      val videoField = schema.find(_.name == "video").get
      assertTrue(videoField.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(HoodieSchemaType.BLOB.name(), videoField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals("Product demonstration video", videoField.metadata.getString("comment"))

      // Verify structure matches blob schema
      assertTrue(videoField.dataType.isInstanceOf[StructType])
      assertEquals(BlobType(), videoField.dataType)

      // The catalog-stored copy of the schema must retain the hudi_type metadata too
      val catalogField = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
        .schema.find(_.name == "video").get
      assertEquals(HoodieSchemaType.BLOB.name(), catalogField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
    }
  }

  test("test create table with multiple BLOB columns") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  video BLOB,
           |  thumbnail blob,
           |  metadata MAP<STRING, STRING>,
           |  audio BLOB NOT NULL
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val schema = spark.table(tableName).schema

      // Verify all BLOB columns have the metadata
      val blobColumns = Seq("video", "thumbnail", "audio")
      blobColumns.foreach { colName =>
        val field = schema.find(_.name == colName).get
        assertTrue(field.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD))
        assertEquals(HoodieSchemaType.BLOB.name(), field.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
        assertTrue(field.dataType.isInstanceOf[StructType])

        if (colName == "audio") {
          assertFalse(field.nullable)
        } else {
          assertTrue(field.nullable)
        }

        val blobStruct = field.dataType.asInstanceOf[StructType]
        assertEquals(BlobType(), blobStruct)
      }
    }
  }

  test("test BLOB in nested struct") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  media STRUCT<title: STRING, content: BLOB>
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val schema = spark.table(tableName).schema
      val mediaField = schema.find(_.name == "media").get
      assertTrue(mediaField.dataType.isInstanceOf[StructType])

      val mediaStruct = mediaField.dataType.asInstanceOf[StructType]
      val contentField = mediaStruct.find(_.name == "content").get

      // Verify nested BLOB has metadata
      assertTrue(contentField.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(HoodieSchemaType.BLOB.name(), contentField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))

      // Verify structure
      assertTrue(contentField.dataType.isInstanceOf[StructType])
      val blobStruct = contentField.dataType.asInstanceOf[StructType]
      assertEquals(BlobType(), blobStruct)
    }
  }

  test("test create field with blob as name but not type") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  blob_path STRING
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      // ensure that blob in the name does not cause any regressions in parsing
      val schema = spark.table(tableName).schema
      val blobPathField = schema.find(_.name == "blob_path").get
      assertTrue(blobPathField.dataType.isInstanceOf[StringType])
    }
  }

  test("test create table with VECTOR column") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  embedding VECTOR(128) COMMENT 'document embedding'
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val schema = spark.table(tableName).schema
      val embeddingField = schema.find(_.name == "embedding").get
      assertTrue(embeddingField.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals("VECTOR(128)", embeddingField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals("document embedding", embeddingField.metadata.getString("comment"))
      assertEquals(ArrayType(FloatType, containsNull = false), embeddingField.dataType)

      // The catalog-stored copy of the schema must retain the hudi_type metadata too
      val catalogField = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
        .schema.find(_.name == "embedding").get
      assertEquals("VECTOR(128)", catalogField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
    }
  }

  test("test create table with VECTOR column with element type") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  embedding VECTOR(64, DOUBLE)
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val schema = spark.table(tableName).schema
      val embeddingField = schema.find(_.name == "embedding").get
      assertTrue(embeddingField.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals("VECTOR(64, DOUBLE)", embeddingField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(ArrayType(DoubleType, containsNull = false), embeddingField.dataType)
    }
  }

  test("test create table with multiple VECTOR columns") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  float_vec VECTOR(128),
           |  float_vec_explicit VECTOR(128, FLOAT),
           |  double_vec VECTOR(64, DOUBLE),
           |  int8_vec VECTOR(256, INT8) NOT NULL
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val schema = spark.table(tableName).schema

      val floatVecField = schema.find(_.name == "float_vec").get
      assertEquals("VECTOR(128)", floatVecField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(ArrayType(FloatType, containsNull = false), floatVecField.dataType)
      assertTrue(floatVecField.nullable)

      // VECTOR(128, FLOAT) should be normalized to the canonical form "VECTOR(128)"
      val floatVecExplicitField = schema.find(_.name == "float_vec_explicit").get
      assertEquals("VECTOR(128)", floatVecExplicitField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(ArrayType(FloatType, containsNull = false), floatVecExplicitField.dataType)

      val doubleVecField = schema.find(_.name == "double_vec").get
      assertEquals("VECTOR(64, DOUBLE)", doubleVecField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(ArrayType(DoubleType, containsNull = false), doubleVecField.dataType)

      val int8VecField = schema.find(_.name == "int8_vec").get
      assertEquals("VECTOR(256, INT8)", int8VecField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(ArrayType(ByteType, containsNull = false), int8VecField.dataType)
      assertFalse(int8VecField.nullable)
    }
  }

  test("test create table with INT8 VECTOR column") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  embedding VECTOR(256, INT8)
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val schema = spark.table(tableName).schema
      val embeddingField = schema.find(_.name == "embedding").get
      assertEquals("VECTOR(256, INT8)", embeddingField.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(ArrayType(ByteType, containsNull = false), embeddingField.dataType)
    }
  }

  test("test create table with VECTOR without dimension fails") {
    withTempDir { tmp =>
      val tableName = generateTableName
      interceptParse(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  v VECTOR
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)("vector is not supported")
    }
  }

  test("test create table with invalid VECTOR type surfaces ParseException") {
    withTempDir { tmp =>
      val tableName = generateTableName
      // Unsupported element type
      interceptParse(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  embedding VECTOR(128, BOOLEAN)
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)("Invalid VECTOR type")
    }
  }

  test("test create table with VECTOR column case insensitive") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  embedding vector(128)
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val schema = spark.table(tableName).schema
      val embeddingField = schema.find(_.name == "embedding").get
      assertTrue(embeddingField.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD))
      assertEquals(ArrayType(FloatType, containsNull = false), embeddingField.dataType)
    }
  }

  // The following cases are parser-coverage only: a VECTOR column routes the whole CREATE TABLE
  // through the extended AST builder, so its clause visitors run. parsePlan is purely syntactic
  // (no catalog, no execution), matching how TestIndexSyntax exercises the index statements, which
  // lets us cover clauses that are not supported at execution time (CLUSTERED BY bucket specs).
  // Transform-partitioning and typed-literal coverage lives in TestBlobDataType only: the clause
  // visitors are type-agnostic (the builder branches on blob-vs-vector solely in
  // visitPrimitiveDataType), so a second per-type copy would exercise no new production line. The
  // VECTOR column type proves the statement routed here because the stock Spark parser rejects the
  // VECTOR type name.

  test("test create VECTOR table with CLUSTERED BY bucket spec parses (parser coverage)") {
    val bucketTableName = generateTableName
    val plan = parseCreateTable(
      s"CREATE TABLE $bucketTableName (id BIGINT, embedding VECTOR(4)) USING hudi " +
        "CLUSTERED BY (id) INTO 4 BUCKETS")
    val bucket = transformByName(plan, "bucket")
    assertEquals("4", firstLiteralArg(bucket).value.toString)
    assertEquals(Seq(Seq("id")), transformFieldRefs(bucket))

    // SORTED BY ... ASC is accepted by the bucket-spec visitor and yields a sorted_bucket
    // transform; a plain bucket transform here would mean the SORTED BY clause was dropped.
    val sortedBucketTableName = generateTableName
    val sortedPlan = parseCreateTable(
      s"CREATE TABLE $sortedBucketTableName (id BIGINT, ts BIGINT, embedding VECTOR(4)) USING hudi " +
        "CLUSTERED BY (id, ts) SORTED BY (id ASC) INTO 8 BUCKETS")
    assertEquals("sorted_bucket", sortedPlan.partitioning.head.name)

    // SORTED BY ... DESC is rejected by the bucket-spec visitor.
    val badBucketTableName = generateTableName
    checkExceptionContain(
      s"CREATE TABLE $badBucketTableName (id BIGINT, embedding VECTOR(4)) USING hudi " +
        "CLUSTERED BY (id) SORTED BY (id DESC) INTO 4 BUCKETS")(
      "Column ordering must be ASC")
  }

  test("test create VECTOR table with LOCATION/COMMENT/OPTIONS/TBLPROPERTIES parses (parser coverage)") {
    // String, integer and boolean property values exercise all branches of the property visitors;
    // COMMENT and LOCATION exercise their clause visitors. The clause results are asserted on
    // tableSpec (location/comment/properties are stable across Spark 3.3 through 4.2; the parsed
    // options map is not exposed on the 3.5+ TableSpecBase, so OPTIONS is only asserted through
    // the path-folding case below).
    val tableName = generateTableName
    val plan = parseCreateTable(
      s"""
         |CREATE TABLE $tableName (
         |  id BIGINT,
         |  embedding VECTOR(4)
         |) USING hudi
         |COMMENT 'a vector table'
         |LOCATION '/tmp/$tableName'
         |OPTIONS ('opt_str' = 'v', 'opt_int' = 1, 'opt_bool' = true)
         |TBLPROPERTIES ('prop_str' = 'v', 'prop_int' = 2, 'prop_bool' = false)
         """.stripMargin)
    assertEquals(ArrayType(FloatType, containsNull = false), plan.tableSchema("embedding").dataType)
    assertEquals(Some("a vector table"), plan.tableSpec.comment)
    assertEquals(Some(s"/tmp/$tableName"), plan.tableSpec.location)
    assertEquals("v", plan.tableSpec.properties("prop_str"))
    assertEquals("2", plan.tableSpec.properties("prop_int"))
    assertEquals("false", plan.tableSpec.properties("prop_bool"))

    // A 'path' option with no LOCATION is folded into the table location by the option cleaner.
    val pathTableName = generateTableName
    val pathPlan = parseCreateTable(
      s"CREATE TABLE $pathTableName (id BIGINT, embedding VECTOR(4)) USING hudi " +
        s"OPTIONS ('path' = '/tmp/$pathTableName')")
    assertEquals(Some(s"/tmp/$pathTableName"), pathPlan.tableSpec.location)

    // A 'path' option colliding with LOCATION is rejected by the option cleaner.
    val dupPathTableName = generateTableName
    interceptParse(
      s"CREATE TABLE $dupPathTableName (id BIGINT, embedding VECTOR(4)) USING hudi " +
        "OPTIONS ('path' = '/tmp/a') LOCATION '/tmp/b'")(
      "Duplicated table paths")

    // Each reserved table property (provider, location, owner) is rejected by the property cleaner.
    Seq("provider", "location", "owner").foreach { reserved =>
      val reservedTableName = generateTableName
      interceptParse(
        s"CREATE TABLE $reservedTableName (id BIGINT, embedding VECTOR(4)) USING hudi " +
          s"TBLPROPERTIES ('$reserved' = 'x')")(
        "reserved table property")
    }
  }

  test("toHiveCompatibleSchema rewrites VECTOR field to BinaryType and preserves metadata") {
    // VECTOR's on-disk layout is Parquet fixed_len_byte_array (RFC-99); the HMS column must be
    // BINARY so Hive-side Parquet reads match the physical type. The logical ArrayType(FloatType)
    // view is preserved in spark.sql.sources.schema.* TBLPROPERTIES via the retained metadata.
    val vectorMetadata = new MetadataBuilder()
      .putString(HoodieSchema.TYPE_METADATA_FIELD, "VECTOR(3)")
      .putString("comment", "embedding")
      .build()

    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("name", StringType),
      StructField(
        "embedding",
        ArrayType(FloatType, containsNull = false),
        nullable = true,
        metadata = vectorMetadata),
      StructField("dt", StringType)))

    val hiveSchema = CreateHoodieTableCommand.toHiveCompatibleSchema(schema)

    val embedding = hiveSchema("embedding")
    assertEquals(BinaryType, embedding.dataType)
    assertEquals("binary", embedding.dataType.catalogString)
    assertTrue(embedding.metadata.contains(HoodieSchema.TYPE_METADATA_FIELD))
    assertEquals("VECTOR(3)", embedding.metadata.getString(HoodieSchema.TYPE_METADATA_FIELD))
    assertEquals("embedding", embedding.metadata.getString("comment"))

    // Non-VECTOR fields must pass through unchanged.
    assertEquals(LongType, hiveSchema("id").dataType)
    assertEquals(StringType, hiveSchema("name").dataType)
    assertEquals(StringType, hiveSchema("dt").dataType)
  }

  test("toHiveCompatibleSchema leaves plain ArrayType(FloatType) without VECTOR marker alone") {
    // Guard against accidentally rewriting any ArrayType(FloatType). Only fields carrying the
    // VECTOR descriptor in hudi_type metadata should be converted to BinaryType.
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("floats", ArrayType(FloatType, containsNull = false))))

    val hiveSchema = CreateHoodieTableCommand.toHiveCompatibleSchema(schema)
    assertEquals(ArrayType(FloatType, containsNull = false), hiveSchema("floats").dataType)
  }

  test("VECTOR column persists as VECTOR in Hudi tableCreateSchema and allows INSERT INTO") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  embedding VECTOR(3)
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
      val persistedOpt = metaClient.getTableConfig.getTableCreateSchema
      assertTrue(persistedOpt.isPresent, "tableCreateSchema should be present")
      val persisted = persistedOpt.get()
      val embedding = persisted.getField("embedding").get().schema().getNonNullType()
      assertEquals(HoodieSchemaType.VECTOR, embedding.getType)
      assertEquals(3, embedding.asInstanceOf[HoodieSchema.Vector].getDimension)

      spark.sql(s"""
        INSERT INTO $tableName VALUES
          (1, array(cast(0.1 as float), cast(0.2 as float), cast(0.3 as float))),
          (2, array(cast(0.4 as float), cast(0.5 as float), cast(0.6 as float)))
      """)
    }
  }

  test("BLOB column persists as BLOB in Hudi tableCreateSchema and allows INSERT INTO") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  payload BLOB
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
      val persistedOpt = metaClient.getTableConfig.getTableCreateSchema
      assertTrue(persistedOpt.isPresent, "tableCreateSchema should be present")
      val persisted = persistedOpt.get()
      val payload = persisted.getField("payload").get().schema().getNonNullType()
      assertEquals(HoodieSchemaType.BLOB, payload.getType)

      spark.sql(
        s"""
           |INSERT INTO $tableName VALUES
           |  (1, named_struct(
           |        'type', 'INLINE',
           |        'data', cast(X'010203' as binary),
           |        'reference', cast(null as struct<external_path:string,offset:bigint,length:bigint,managed:boolean>)))
           """.stripMargin)
    }
  }

  test("BLOB nested in struct persists and allows INSERT INTO") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |CREATE TABLE $tableName (
           |  id BIGINT,
           |  media STRUCT<title: STRING, content: BLOB>
           |) USING hudi
           |LOCATION '${tmp.getCanonicalPath}'
           |TBLPROPERTIES (
           |  primaryKey = 'id'
           |)
           """.stripMargin)

      spark.sql(
        s"""
           |INSERT INTO $tableName VALUES
           |  (1, named_struct(
           |        'title', 'demo',
           |        'content', named_struct(
           |          'type', 'INLINE',
           |          'data', cast(X'0a0b0c' as binary),
           |          'reference', cast(null as struct<external_path:string,offset:bigint,length:bigint,managed:boolean>))))
           """.stripMargin)
    }
  }
}
