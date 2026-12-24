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

package org.apache.spark.sql.hudi.procedure

import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.hadoop.fs.HadoopFSUtils

import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}

import java.io.File
import java.nio.file.Files

import scala.collection.JavaConverters._

class TestZeroCopyBootstrapPartitionsProcedure extends HoodieSparkProcedureTestBase {

  private val statsDisabled = Seq(
    "hoodie.metadata.index.column.stats.enable" -> "false",
    "hoodie.metadata.index.partition.stats.enable" -> "false")

  private val procedureOptions = statsDisabled.map { case (k, v) => s"$k=$v" }.mkString(",")

  test("Test register and unregister zero copy bootstrap partitions by table name") {
    withTempDir { tmp =>
      withSQLConf(statsDisabled: _*) {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/table"
        val hivePath = s"${tmp.getCanonicalPath}/hive"
        createTableWithNativeRow(tableName, tablePath)
        writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102)
        writeHivePartition(hivePath, "datestr=2022-01-02", 103)

        // register one partition
        val rows = spark.sql(
          s"""call register_zero_copy_bootstrap_partitions(table => '$tableName', partitions => 'datestr=2022-01-01',
             |source_base_path => '$hivePath', options => '$procedureOptions')""".stripMargin).collect()
        assertEquals(1, rows.length)
        assertEquals("datestr=2022-01-01", rows(0).getString(1))
        assertIds(tableName, 1, 101, 102)
        assertEquals(Set("datestr=2022-01-01"), registeredPartitions(tablePath))
        assertFalse(new File(tablePath, "datestr=2022-01-01").exists(), "nothing is written under the table for the partition")

        // register another partition later, from the bootstrap base path now recorded in the table
        spark.sql(
          s"""call register_zero_copy_bootstrap_partitions(table => '$tableName', partitions => 'datestr=2022-01-02',
             |options => '$procedureOptions')""".stripMargin).collect()
        assertIds(tableName, 1, 101, 102, 103)
        assertEquals(Set("datestr=2022-01-01", "datestr=2022-01-02"), registeredPartitions(tablePath))

        // a partition cannot be registered twice
        assertFailsWith("already registered") {
          spark.sql(
            s"""call register_zero_copy_bootstrap_partitions(table => '$tableName', partitions => 'datestr=2022-01-01',
               |options => '$procedureOptions')""".stripMargin).collect()
        }

        // registered partitions are read-only
        assertFailsWith("registered by zero copy bootstrap") {
          spark.sql(s"insert into $tableName values (9, 'x', '2022-01-01')").collect()
        }
        assertIds(tableName, 1, 101, 102, 103)

        // unregister: the partition leaves the table, its files stay where they are
        spark.sql(
          s"""call unregister_zero_copy_bootstrap_partitions(table => '$tableName', partitions => 'datestr=2022-01-01',
             |options => '$procedureOptions')""".stripMargin).collect()
        assertIds(tableName, 1, 103)
        assertEquals(Set("datestr=2022-01-02"), registeredPartitions(tablePath))
        assertTrue(parquetFiles(s"$hivePath/datestr=2022-01-01").nonEmpty, "hive files are not deleted")

        // a partition that is not registered cannot be unregistered
        assertFailsWith("not registered") {
          spark.sql(
            s"""call unregister_zero_copy_bootstrap_partitions(table => '$tableName', partitions => 'datestr=2022-01-01',
               |options => '$procedureOptions')""".stripMargin).collect()
        }
      }
    }
  }

  test("Test register zero copy bootstrap partitions by path") {
    withTempDir { tmp =>
      withSQLConf(statsDisabled: _*) {
        val tableName = generateTableName
        val tablePath = s"${tmp.getCanonicalPath}/table"
        val hivePath = s"${tmp.getCanonicalPath}/hive"
        createTableWithNativeRow(tableName, tablePath)
        writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102)

        val rows = spark.sql(
          s"""call register_zero_copy_bootstrap_partitions(path => '$tablePath', partitions => 'datestr=2022-01-01',
             |source_base_path => '$hivePath', options => '$procedureOptions')""".stripMargin).collect()
        assertEquals(1, rows.length)
        spark.catalog.refreshTable(tableName)
        assertIds(tableName, 1, 101, 102)
        assertEquals(Set("datestr=2022-01-01"), registeredPartitions(tablePath))

        spark.sql(
          s"""call unregister_zero_copy_bootstrap_partitions(path => '$tablePath', partitions => 'datestr=2022-01-01',
             |options => '$procedureOptions')""".stripMargin).collect()
        spark.catalog.refreshTable(tableName)
        assertIds(tableName, 1)
        assertTrue(registeredPartitions(tablePath).isEmpty)
      }
    }
  }

  test("Test run_bootstrap with the register-only selector, then bootstrap again through the datasource") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = s"${tmp.getCanonicalPath}/table"
      val hivePath = s"${tmp.getCanonicalPath}/hive"
      val selector = "org.apache.hudi.client.bootstrap.selector.RegisterOnlyBootstrapModeSelector"
      val schema = """{"type":"record","name":"rec","fields":[{"name":"id","type":["null","int"],"default":null},""" +
        """{"name":"name","type":["null","string"],"default":null},{"name":"datestr","type":["null","string"],"default":null}]}"""
      writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102)
      // selector_class overrides the selector of the properties file
      val propsFile = new File(tmp, "bootstrap.properties")
      Files.write(propsFile.toPath, (s"hoodie.avro.schema=$schema\n" +
        "hoodie.bootstrap.mode.selector=org.apache.hudi.client.bootstrap.selector.FullRecordBootstrapModeSelector\n").getBytes("UTF-8"))

      def runBootstrap(): Unit = spark.sql(
        s"""call run_bootstrap(table => '$tableName', table_type => 'COPY_ON_WRITE', bootstrap_path => '$hivePath',
           |base_path => '$tablePath', rowKey_field => 'id', partition_path_field => 'datestr', selector_class => '$selector',
           |props_file_path => '${propsFile.getCanonicalPath}',
           |options => 'hoodie.datasource.write.hive_style_partitioning=true,$procedureOptions')""".stripMargin).collect()

      runBootstrap()
      assertEquals(Set("datestr=2022-01-01"), registeredPartitions(tablePath))
      assertFalse(new File(tablePath, "datestr=2022-01-01").exists(), "nothing is written under the table for the partition")
      assertEquals(Set(101, 102), idsAt(tablePath))

      // run_bootstrap refuses an existing table; the datasource in append mode registers what is new
      writeHivePartition(hivePath, "datestr=2022-01-02", 103)
      assertFailsWith("already exists")(runBootstrap())
      spark.emptyDataFrame.write.format("hudi")
        .option("hoodie.table.name", tableName.split("\\.").last)
        .option("hoodie.datasource.write.operation", "bootstrap")
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.partitionpath.field", "datestr")
        .option("hoodie.datasource.write.hive_style_partitioning", "true")
        .option("hoodie.bootstrap.base.path", hivePath)
        .option("hoodie.bootstrap.mode.selector", selector)
        .option("hoodie.avro.schema", schema)
        .options(statsDisabled.toMap)
        .mode("append")
        .save(tablePath)
      assertEquals(Set("datestr=2022-01-01", "datestr=2022-01-02"), registeredPartitions(tablePath))
      assertEquals(Set(101, 102, 103), idsAt(tablePath))
    }
  }

  private def idsAt(tablePath: String): Set[Int] =
    spark.read.format("hudi").load(tablePath).select("id").collect().map(_.getInt(0)).toSet

  private def createTableWithNativeRow(tableName: String, tablePath: String): Unit = {
    spark.sql(
      s"""
         |create table $tableName (
         |  id int,
         |  name string,
         |  datestr string
         |) using hudi
         |tblproperties (
         |  primaryKey = 'id',
         |  type = 'cow',
         |  hoodie.datasource.write.hive_style_partitioning = 'true',
         |  hoodie.metadata.index.column.stats.enable = 'false',
         |  hoodie.metadata.index.partition.stats.enable = 'false'
         |)
         |partitioned by (datestr)
         |location '$tablePath'
         |""".stripMargin)
    spark.sql(s"insert into $tableName values (1, 'alice', '2026-10-01')")
  }

  /** Writes a partition of a Hive table: plain parquet files without the Hudi metadata columns. */
  private def writeHivePartition(hivePath: String, partition: String, ids: Int*): Unit = {
    val session = spark
    import session.implicits._
    ids.map(id => (id, s"name_$id")).toDF("id", "name").coalesce(1).write.parquet(s"$hivePath/$partition")
  }

  private def assertIds(tableName: String, expectedIds: Int*): Unit = {
    val ids = spark.sql(s"select id from $tableName").collect().map(_.getInt(0)).toSet
    assertEquals(expectedIds.toSet, ids)
  }

  private def registeredPartitions(tablePath: String): Set[String] = {
    val metaClient = HoodieTableMetaClient.builder()
      .setBasePath(tablePath)
      .setConf(HadoopFSUtils.getStorageConf(spark.sparkContext.hadoopConfiguration))
      .build()
    ZeroCopyBootstrapRegistry.load(metaClient).getPartitionPaths.asScala.toSet
  }

  private def parquetFiles(dir: String): Seq[File] = {
    Option(new File(dir).listFiles()).map(_.toSeq).getOrElse(Seq.empty).filter(_.getName.endsWith(".parquet"))
  }

  /** Fails unless the block throws an exception with the message somewhere in its cause chain. */
  private def assertFailsWith(message: String)(f: => Unit): Unit = {
    val thrown = try {
      f
      None
    } catch {
      case e: Throwable => Some(e)
    }
    assertTrue(thrown.isDefined, s"Expected a failure containing '$message'")
    val messages = Iterator.iterate(thrown.get)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).toList
    assertTrue(messages.exists(_.contains(message)), s"Expected '$message' in ${messages.mkString(" | ")}")
  }
}
