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

package org.apache.spark.sql.hudi.feature

import org.apache.hudi.{ColumnStatsIndexSupport, PartitionStatsIndexSupport}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.HoodieLogFile
import org.apache.hudi.common.table.TableSchemaResolver
import org.apache.hudi.common.table.log.HoodieLogFormat
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.spark.sql.catalyst.expressions.InSet
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase

import scala.collection.JavaConverters._

class TestDataSkippingQuery extends HoodieSparkSqlTestBase {

  override protected def beforeAll(): Unit = {
    initQueryIndexConf()
  }

  /**
   * Runs `check` with data skipping off, as the caller's session conf has it, then again with data
   * skipping on in the session conf and the table properties.
   */
  private def checkWithAndWithoutDataSkipping(tableName: String)(check: => Unit): Unit = {
    check
    withSQLConf("hoodie.enable.data.skipping" -> "true") {
      spark.sql(s"alter table $tableName set tblproperties ('hoodie.enable.data.skipping' = 'true')")
      spark.catalog.refreshTable(tableName)
      check
    }
  }

  test("Test the data skipping query involves conditions " +
    "that cover both columns supported by column stats and those that are not supported.") {
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.enable.data.skipping" -> "true"
        ) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  attributes map<string, string>,
               |  price double,
               |  ts long,
               |  dt string
               |) using hudi
               | tblproperties (primaryKey = 'id', type = '$tableType')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
                  """.stripMargin)
          spark.sql(
            s"""
               | insert into $tableName values
               | (1, 'a1', map('color', 'red', 'size', 'M'), 10, 1000, '2021-01-05'),
               | (2, 'a2', map('color', 'blue', 'size', 'L'), 20, 2000, '2021-01-06'),
               | (3, 'a3', map('color', 'green', 'size', 'S'), 30, 3000, '2021-01-07')
                  """.stripMargin)
          // Check the case where the WHERE condition only includes columns not supported by column stats
          checkAnswer(s"select id, name, price, ts, dt from $tableName where attributes.color = 'red'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
          // Check the case where the WHERE condition only includes columns supported by column stats
          checkAnswer(s"select id, name, price, ts, dt from $tableName where name='a1'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
          // Check the case where the WHERE condition includes both columns supported by column stats and those that are not
          checkAnswer(s"select id, name, price, ts, dt from $tableName where attributes.color = 'red' and name='a1'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
        }
      }
    }
  }

  test("Test data skipping when specifying columns with column stats support.") {
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.enable.data.skipping" -> "true",
          "hoodie.metadata.index.column.stats.column.list" -> "name"
        ) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  attributes map<string, string>,
               |  price double,
               |  ts long,
               |  dt string
               |) using hudi
               | tblproperties (primaryKey = 'id', type = '$tableType')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
                  """.stripMargin)
          spark.sql(
            s"""
               | insert into $tableName values
               | (1, 'a1', map('color', 'red', 'size', 'M'), 10, 1000, '2021-01-05'),
               | (2, 'a2', map('color', 'blue', 'size', 'L'), 20, 2000, '2021-01-06'),
               | (3, 'a3', map('color', 'green', 'size', 'S'), 30, 3000, '2021-01-07')
                  """.stripMargin)
          // Check the case where the WHERE condition only includes columns not supported by column stats
          checkAnswer(s"select id, name, price, ts, dt from $tableName where attributes.color = 'red'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
          // Check the case where the WHERE condition only includes columns supported by column stats
          checkAnswer(s"select id, name, price, ts, dt from $tableName where name='a1'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
          // Check the case where the WHERE condition includes both columns supported by column stats and those that are not
          checkAnswer(s"select id, name, price, ts, dt from $tableName where attributes.color = 'red' and name='a1'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
          // Check WHERE condition that includes both columns with existing column stats and columns of types
          // that support column stats but for which column stats do not exist
          checkAnswer(s"select id, name, price, ts, dt from $tableName where ts=1000 and name='a1'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
        }
      }
    }
  }

  test("Data skipping retains files with missing column statistics after index expansion") {
    for (tableType <- Seq("cow", "mor"); partitionStats <- Seq(false, true)) {
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.metadata.index.partition.stats.enable" -> partitionStats.toString,
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict",
          "hoodie.metadata.index.column.stats.column.list" -> "age",
          "hoodie.enable.data.skipping" -> "false"
        ) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  age int,
               |  ts long,
               |  dt string
               |) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = '$tableType')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
               |""".stripMargin)
          // The data column exists from the first write, but only age is indexed.
          spark.sql(s"insert into $tableName values (1, 'alice', 25, 1, 'par1')")

          withSQLConf("hoodie.metadata.index.column.stats.column.list" -> "age,name") {
            // A separate partition leaves the old file and its statistics untouched.
            spark.sql(s"insert into $tableName values (2, 'bob', 30, 2, 'par2')")
            val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
            val indexedColumns = metaClient.getIndexMetadata.get().getIndexDefinitions.get("column_stats").getSourceFields
            assert(indexedColumns.contains("age") && indexedColumns.contains("name"), indexedColumns.toString)
            val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).build()
            val index = new ColumnStatsIndexSupport(spark, spark.table(tableName).schema,
              new TableSchemaResolver(metaClient).getTableSchema, metadataConfig, metaClient)
            val stats = index.loadColumnStatsIndexRecords(Seq("age", "name"), shouldReadInMemory = true)
              .collectAsList().asScala
            assert(stats.count(_.getColumnName == "age") == 2)
            assert(stats.count(_.getColumnName == "name") == 1)
            assert(stats.groupBy(_.getFileName).values.map(_.map(_.getColumnName).toSet).toSet ==
              Set(Set("age"), Set("age", "name")))
            val query = s"select id, name, age from $tableName where age >= 0 and name = 'alice'"
            checkAnswer(query)(Seq(1, "alice", 25))

            withSQLConf("hoodie.enable.data.skipping" -> "true") {
              spark.sql(s"alter table $tableName set tblproperties ('hoodie.enable.data.skipping' = 'true')")
              spark.catalog.refreshTable(tableName)
              withClue("Name-only predicate with data skipping enabled: ") {
                checkAnswer(s"select id, name, age from $tableName where name = 'alice'")(Seq(1, "alice", 25))
              }
              // Adding a matching age predicate must not discard the partially indexed file.
              withClue("Combined age/name predicate with data skipping enabled: ") {
                checkAnswer(query)(Seq(1, "alice", 25))
              }
            }
          }
        }
      }
    }
  }

  test("Partition statistics invalidate incomplete columns after adding indexed columns") {
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.metadata.index.partition.stats.enable" -> "true",
          "hoodie.metadata.index.column.stats.column.list" -> "age",
          "hoodie.parquet.small.file.limit" -> "0",
          "hoodie.enable.data.skipping" -> "false"
        ) {
          spark.sql(
            s"""
               |create table $tableName (id int, name string, age int, ts long, dt string) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = '$tableType')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
               |""".stripMargin)
          spark.sql(s"insert into $tableName values (1, 'alice', 25, 1, 'par1')")
          withSQLConf("hoodie.metadata.index.column.stats.column.list" -> "age,name") {
            // Keep both files live in the same partition; rewriting the old file would hide missing coverage.
            spark.sql(s"insert into $tableName values (2, 'bob', 30, 2, 'par1')")
            assert(spark.sql(s"select input_file_name() from $tableName").collect().map(_.getString(0)).toSet.size == 2)
            val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
            val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).build()
            val hoodieSchema = new TableSchemaResolver(metaClient).getTableSchema
            val index = new ColumnStatsIndexSupport(spark, spark.table(tableName).schema, hoodieSchema, metadataConfig, metaClient)
            val fileStats = index.loadColumnStatsIndexRecords(Seq("age", "name"), shouldReadInMemory = true).collectAsList().asScala
            assert(fileStats.count(_.getColumnName == "age") == 2)
            assert(fileStats.count(_.getColumnName == "name") == 1)
            assert(fileStats.groupBy(_.getFileName).values.map(_.map(_.getColumnName).toSet).toSet ==
              Set(Set("age"), Set("age", "name")))
            val partitions = new PartitionStatsIndexSupport(spark, spark.table(tableName).schema, hoodieSchema, metadataConfig, metaClient)
            val partitionStats = partitions.loadColumnStatsIndexRecords(Seq("age", "name"), shouldReadInMemory = true)
              .collectAsList().asScala.filterNot(_.getIsDeleted)
            assert(partitionStats.map(_.getColumnName).toSet == Set("age"), partitionStats.toString)
            assert(partitionStats.head.getValueCount == 2)
            checkAnswer(s"select id, name, age from $tableName where name = 'alice'")(Seq(1, "alice", 25))
            withSQLConf("hoodie.enable.data.skipping" -> "true", "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
              spark.sql(s"alter table $tableName set tblproperties ('hoodie.enable.data.skipping' = 'true')")
              spark.catalog.refreshTable(tableName)
              checkAnswer(s"select id, name, age from $tableName where name = 'alice'")(Seq(1, "alice", 25))
              checkAnswer(s"select id, name, age from $tableName where age >= 0 and name = 'alice'")(Seq(1, "alice", 25))
            }
          }
        }
      }
    }
  }

  test("Data skipping retains old files after adding a column") {
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.metadata.index.partition.stats.enable" -> "true",
          "hoodie.parquet.small.file.limit" -> "0",
          "hoodie.enable.data.skipping" -> "false",
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict"
        ) {
          spark.sql(
            s"""
               |create table $tableName (id int, age int, ts long, dt string) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = '$tableType')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
               |""".stripMargin)
          spark.sql(s"insert into $tableName values (1, 25, 1, 'par1')")
          spark.sql(s"alter table $tableName add columns (name string)")
          // Keep the old file live alongside a new file written with the evolved schema.
          spark.sql(s"insert into $tableName values (2, 30, 2, 'bob', 'par1')")
          assert(spark.sql(s"select input_file_name() from $tableName").collect().map(_.getString(0)).toSet.size == 2)

          val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
          val indexedColumns = metaClient.getIndexMetadata.get().getIndexDefinitions.get("column_stats").getSourceFields
          assert(indexedColumns.contains("age") && indexedColumns.contains("name"), indexedColumns.toString)
          val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).build()
          val hoodieSchema = new TableSchemaResolver(metaClient).getTableSchema
          val index = new ColumnStatsIndexSupport(spark, spark.table(tableName).schema, hoodieSchema, metadataConfig, metaClient)
          val fileStats = index.loadColumnStatsIndexRecords(Seq("age", "name"), shouldReadInMemory = true).collectAsList().asScala
          assert(fileStats.groupBy(_.getFileName).values.map(_.map(_.getColumnName).toSet).toSet ==
            Set(Set("age"), Set("age", "name")), fileStats.toString)
          val partitions = new PartitionStatsIndexSupport(spark, spark.table(tableName).schema, hoodieSchema, metadataConfig, metaClient)
          val partitionStats = partitions.loadColumnStatsIndexRecords(Seq("age", "name"), shouldReadInMemory = true)
            .collectAsList().asScala.filterNot(_.getIsDeleted)
          assert(partitionStats.map(_.getColumnName).toSet == Set("age"), partitionStats.toString)
          assert(partitionStats.head.getValueCount == 2)

          def checkQueries(): Unit = {
            checkAnswer(s"select id, age, name from $tableName where name is null")(Seq(1, 25, null))
            checkAnswer(s"select id, age, name from $tableName where name = 'bob'")(Seq(2, 30, "bob"))
            checkAnswer(s"select id, age, name from $tableName where age >= 0 and (name is null or name = 'bob')")(
              Seq(1, 25, null), Seq(2, 30, "bob"))
          }
          checkQueries()
          withSQLConf("hoodie.enable.data.skipping" -> "true") {
            spark.sql(s"alter table $tableName set tblproperties ('hoodie.enable.data.skipping' = 'true')")
            spark.catalog.refreshTable(tableName)
            checkQueries()
          }
        }
      }
    }
  }

  test("Data skipping retains MOR log files with missing column statistics") {
    Seq(false, true).foreach { partitionStats =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.metadata.index.partition.stats.enable" -> partitionStats.toString,
          "hoodie.metadata.index.column.stats.column.list" -> "age",
          "hoodie.compact.inline" -> "false",
          "hoodie.compact.schedule.inline" -> "false",
          "hoodie.enable.data.skipping" -> "false",
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict"
        ) {
          spark.sql(
            s"""
               |create table $tableName (id int, name string, age int, ts long, dt string) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = 'mor')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
               |""".stripMargin)
          spark.sql(s"insert into $tableName values (1, 'before', 20, 1, 'par1')")
          // Updating the existing key writes alice to a log before name is indexed.
          spark.sql(s"update $tableName set name = 'alice', age = 25, ts = 2 where id = 1")
          withSQLConf("hoodie.metadata.index.column.stats.column.list" -> "age,name") {
            spark.sql(s"insert into $tableName values (2, 'bob', 30, 3, 'par2')")
            val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
            val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).build()
            val index = new ColumnStatsIndexSupport(spark, spark.table(tableName).schema,
              new TableSchemaResolver(metaClient).getTableSchema, metadataConfig, metaClient)
            val stats = index.loadColumnStatsIndexRecords(Seq("age", "name"), shouldReadInMemory = true).collectAsList().asScala
            val partialLogs = stats.groupBy(_.getFileName).filter { case (fileName, columns) =>
              FSUtils.isLogFile(fileName) && columns.map(_.getColumnName).toSet == Set("age")
            }
            assert(partialLogs.nonEmpty, stats.toString)
            val query = s"select id, name, age from $tableName where age >= 0 and name = 'alice'"
            // The base file contains before, so this result proves the log contributes the matching row.
            checkAnswer(query)(Seq(1, "alice", 25))
            withSQLConf("hoodie.enable.data.skipping" -> "true") {
              spark.sql(s"alter table $tableName set tblproperties ('hoodie.enable.data.skipping' = 'true')")
              spark.catalog.refreshTable(tableName)
              checkAnswer(s"select id, name, age from $tableName where name = 'alice'")(Seq(1, "alice", 25))
              checkAnswer(query)(Seq(1, "alice", 25))
            }
          }
        }
      }
    }
  }

  test("Data skipping keeps files for terms that are not order-preserving in the column") {
    // With partition stats on, PartitionStatsIndexSupport.filterNonSqlExpressions drops the date_add,
    // date_sub and shiftright(a, a) filters before translation (it matches DateAdd, DateSub and the cast
    // of the shift amount to int), so only the two | filters and datediff exercise partition stats
    Seq(false, true).foreach { partitionStats =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.metadata.index.partition.stats.enable" -> partitionStats.toString,
          "hoodie.metadata.index.column.stats.column.list" -> "a,d",
          "hoodie.enable.data.skipping" -> "false",
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict"
        ) {
          spark.sql(
            s"""
               |create table $tableName (id int, a bigint, d date, ts long, dt string) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = 'cow')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
               |""".stripMargin)
          // One file per partition, so that each file's min and max come from two rows
          spark.sql(s"insert into $tableName values (1, 1, date'2024-01-31', 1, 'par1'), " +
            "(2, 2, date'2024-02-01', 1, 'par1')")
          spark.sql(s"insert into $tableName values (3, 64, date'2024-05-10', 1, 'par2'), " +
            "(4, 65, date'2024-05-11', 1, 'par2')")
          assert(spark.sql(s"select input_file_name() from $tableName").collect().map(_.getString(0)).toSet.size == 2)
          // Each term maps the min of its file above the max: 1 | 2 = 3 > 2 | 2 = 2, a bigint shifts by
          // the low 6 bits of the amount (64 >> 64 = 64 > 65 >> 65 = 32), and dayofmonth drops from 31 to
          // 1 at the end of January
          val queries = Seq(
            "(a | 2) = 3" -> 1,
            "(2 | a) = 3" -> 1,
            "shiftright(a, a) = 64" -> 3,
            "date_add(d, dayofmonth(d)) = date'2024-03-02'" -> 1,
            "date_sub(d, -dayofmonth(d)) = date'2024-03-02'" -> 1,
            "datediff(d, trunc(d, 'MM')) = 30" -> 1)
          checkWithAndWithoutDataSkipping(tableName) {
            queries.foreach { case (filter, id) =>
              withClue(s"$filter: ") {
                checkAnswer(s"select id from $tableName where $filter")(Seq(id))
              }
            }
          }
        }
      }
    }
  }

  test("Partition statistics survive MOR delete-only inline log appends") {
    withTempDir { tmp =>
      val tableName = generateTableName
      withSQLConf(
        "hoodie.metadata.enable" -> "true",
        "hoodie.metadata.index.column.stats.enable" -> "true",
        "hoodie.metadata.index.partition.stats.enable" -> "true",
        "hoodie.metadata.index.column.stats.column.list" -> "age,name",
        // Version 10 uses native logs; this regression must exercise HoodieInlineLogAppendHandle.
        "hoodie.write.table.version" -> "9",
        "hoodie.compact.inline" -> "false",
        "hoodie.compact.schedule.inline" -> "false",
        "hoodie.insert.shuffle.parallelism" -> "1",
        "hoodie.enable.data.skipping" -> "true"
      ) {
        spark.sql(
          s"""
             |create table $tableName (id int, name string, age int, ts long, dt string) using hudi
             | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = 'mor',
             |   hoodie.write.table.version = '9')
             | partitioned by (dt)
             | location '${tmp.getCanonicalPath}'
             |""".stripMargin)
        spark.sql(s"insert into $tableName values (1, 'alice', 25, 1, 'par1'), " +
          "(2, 'bob', 30, 1, 'par1'), (3, 'carol', 35, 1, 'par1')")
        val locations = spark.sql(s"select _hoodie_file_name, _hoodie_partition_path from $tableName").collect()
        assert(locations.length == 3 && locations.toSet.size == 1, locations.toSeq.toString)
        val baseFile = locations.head.getString(0)
        val partitionPath = locations.head.getString(1)
        assert(!FSUtils.isLogFile(baseFile))
        val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).build()
        val indexedColumns = Seq("age", "name")
        def loadPartitionStats() = {
          val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
          val partitions = new PartitionStatsIndexSupport(spark, spark.table(tableName).schema,
            new TableSchemaResolver(metaClient).getTableSchema, metadataConfig, metaClient)
          partitions.loadColumnStatsIndexRecords(indexedColumns, shouldReadInMemory = true)
            .collectAsList().asScala.toSeq
        }
        val initialStats = loadPartitionStats()
        assert(initialStats.size == 2 && initialStats.map(_.getColumnName).toSet == indexedColumns.toSet, initialStats.toString)
        initialStats.foreach { stats =>
          assert(!stats.getIsDeleted)
          assert(stats.getValueCount == 3 && stats.getNullCount == 0, stats.toString)
          assert(stats.getMinValue != null && stats.getMaxValue != null, stats.toString)
        }

        spark.sql(s"delete from $tableName where id = 2")
        val metaClient = createMetaClient(spark, tmp.getCanonicalPath)
        val partitionFiles = metaClient.getStorage.listDirectEntries(new StoragePath(tmp.getCanonicalPath, partitionPath)).asScala
        val logs = partitionFiles.filter(info => FSUtils.isLogFile(info.getPath.getName)).map(new HoodieLogFile(_))
        assert(logs.size == 1, partitionFiles.toString)
        val log = logs.head
        assert(!log.isNativeLogFile)
        assert(log.getFileId == FSUtils.getFileId(baseFile))
        val hoodieSchema = new TableSchemaResolver(metaClient).getTableSchema
        val reader = HoodieLogFormat.newReader(metaClient, log, hoodieSchema)
        try {
          assert(reader.hasNext)
          val block = reader.next()
          assert(block.isInstanceOf[HoodieDeleteBlock], block.getBlockType.toString)
          assert(block.asInstanceOf[HoodieDeleteBlock].getRecordsToDelete.map(_.getRecordKey).toSet == Set("2"))
          assert(!reader.hasNext, "A delete-only append must not contain a data block")
        } finally {
          reader.close()
        }

        // Empty stats must cover every indexed column, so the log does not invalidate partition coverage.
        val index = new ColumnStatsIndexSupport(spark, spark.table(tableName).schema, hoodieSchema, metadataConfig, metaClient)
        val logStats = index.loadColumnStatsIndexRecords(indexedColumns, shouldReadInMemory = true)
          .collectAsList().asScala.filter(_.getFileName == log.getFileName)
        assert(logStats.size == 2 && logStats.map(_.getColumnName).toSet == indexedColumns.toSet, logStats.toString)
        logStats.foreach { stats =>
          assert(!stats.getIsDeleted)
          assert(stats.getValueCount == 0 && stats.getNullCount == 0, stats.toString)
          assert(stats.getMinValue == null && stats.getMaxValue == null, stats.toString)
        }
        assert(loadPartitionStats().sortBy(_.getColumnName) == initialStats.sortBy(_.getColumnName))
        checkAnswer(s"select id, name, age from $tableName where age >= 0 and name in ('alice', 'bob', 'carol')")(
          Seq(1, "alice", 25), Seq(3, "carol", 35))
      }
    }
  }

  test("bucket index query") {
    Seq("cow", "mor").foreach { tableType =>
      // table bucket prop can not be read in the query sql now, so need to set these configs
      withSQLConf("hoodie.enable.data.skipping" -> "true",
        "hoodie.bucket.index.hash.field" -> "id",
        "hoodie.bucket.index.num.buckets" -> "20",
        "hoodie.index.type" -> "BUCKET") {
        withTempDir { tmp =>
          val tableName = generateTableName
          // Create a partitioned table
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  dt string,
               |  name string,
               |  price double,
               |  ts long
               |) using hudi
               | tblproperties (
               | primaryKey = 'id,name',
               | orderingFields = 'ts',
               | type = '$tableType',
               | hoodie.index.type = 'BUCKET',
               | hoodie.bucket.index.hash.field = 'id',
               | hoodie.bucket.index.num.buckets = '20')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
       """.stripMargin)

          spark.sql(
            s"""
               | insert into $tableName values
               | (1, 'a1', 10, 1000, "2021-01-05"),
               | (2, 'a2', 20, 2000, "2021-01-06"),
               | (3, 'a3', 30, 3000, "2021-01-07")
              """.stripMargin)

          checkAnswer(s"select id, name, price, ts, dt from $tableName where id = 1")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
          checkAnswer(s"select id, name, price, ts, dt from $tableName where id = 1 and name = 'a1'")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05")
          )
          checkAnswer(s"select id, name, price, ts, dt from $tableName where id = 2 or id = 5")(
            Seq(2, "a2", 20.0, 2000, "2021-01-06")
          )
          checkAnswer(s"select id, name, price, ts, dt from $tableName where id in (2, 3)")(
            Seq(2, "a2", 20.0, 2000, "2021-01-06"),
            Seq(3, "a3", 30.0, 3000, "2021-01-07")
          )
          checkAnswer(s"select id, name, price, ts, dt from $tableName where id != 4")(
            Seq(1, "a1", 10.0, 1000, "2021-01-05"),
            Seq(2, "a2", 20.0, 2000, "2021-01-06"),
            Seq(3, "a3", 30.0, 3000, "2021-01-07")
          )
          withSQLConf("hoodie.bucket.index.query.pruning" -> "false") {
            checkAnswer(s"select id, name, price, ts, dt from $tableName where id = 1")(
              Seq(1, "a1", 10.0, 1000, "2021-01-05")
            )
            checkAnswer(s"select id, name, price, ts, dt from $tableName where id = 1 and name = 'a1'")(
              Seq(1, "a1", 10.0, 1000, "2021-01-05")
            )
            checkAnswer(s"select id, name, price, ts, dt from $tableName where id = 2 or id = 5")(
              Seq(2, "a2", 20.0, 2000, "2021-01-06")
            )
            checkAnswer(s"select id, name, price, ts, dt from $tableName where id in (2, 3)")(
              Seq(2, "a2", 20.0, 2000, "2021-01-06"),
              Seq(3, "a3", 30.0, 3000, "2021-01-07")
            )
            checkAnswer(s"select id, name, price, ts, dt from $tableName where id != 4")(
              Seq(1, "a1", 10.0, 1000, "2021-01-05"),
              Seq(2, "a2", 20.0, 2000, "2021-01-06"),
              Seq(3, "a3", 30.0, 3000, "2021-01-07")
            )
          }
        }
      }
    }
  }

  test("Test column stats data skipping across multiple files with range, IN and equality predicates") {
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.enable.data.skipping" -> "true",
          "hoodie.metadata.index.column.stats.column.list" -> "id,price",
          // keep every commit in its own base file so column-stats pruning has multiple files to skip
          "hoodie.parquet.small.file.limit" -> "0"
        ) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  price double,
               |  ts long
               |) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = '$tableType')
               | location '${tmp.getCanonicalPath}'
                  """.stripMargin)
          // Three separate commits, each landing in its own base file with disjoint id / price ranges.
          spark.sql(s"insert into $tableName values (1, 'a1', 10, 1000), (2, 'a2', 20, 1000)")
          spark.sql(s"insert into $tableName values (11, 'b1', 110, 2000), (12, 'b2', 120, 2000)")
          spark.sql(s"insert into $tableName values (21, 'c1', 210, 3000), (22, 'c2', 220, 3000)")

          // Equality on the indexed key column -> only the first file qualifies.
          checkAnswer(s"select id, name, price from $tableName where id = 1")(
            Seq(1, "a1", 10.0)
          )
          // Range predicate that only the last file can satisfy.
          checkAnswer(s"select id, name, price from $tableName where id > 20")(
            Seq(21, "c1", 210.0),
            Seq(22, "c2", 220.0)
          )
          // IN predicate touching the first and last files, skipping the middle one.
          checkAnswer(s"select id, name, price from $tableName where id in (2, 22)")(
            Seq(2, "a2", 20.0),
            Seq(22, "c2", 220.0)
          )
          // Range on a second indexed column keeps only the middle file.
          checkAnswer(s"select id, name, price from $tableName where price >= 110 and price < 210")(
            Seq(11, "b1", 110.0),
            Seq(12, "b2", 120.0)
          )
          // Predicate that matches nothing -> all files pruned, empty result.
          checkAnswer(s"select id, name, price from $tableName where id = 999")()

          // Data skipping must not change results compared to a full scan.
          withSQLConf("hoodie.enable.data.skipping" -> "false") {
            checkAnswer(s"select id, name, price from $tableName where id in (2, 22)")(
              Seq(2, "a2", 20.0),
              Seq(22, "c2", 220.0)
            )
          }
        }
      }
    }
  }

  test("Test data skipping keeps files whose every value starts with a LIKE prefix") {
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.metadata.index.partition.stats.enable" -> "true",
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict",
          "hoodie.enable.data.skipping" -> "false"
        ) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  s string,
               |  ts long,
               |  dt string
               |) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ts', type = '$tableType')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
               |""".stripMargin)
          // Every value of partition p1 starts with 'abc', so its file's and its partition's min sorts after 'abc'
          spark.sql(s"insert into $tableName values (1, 'abc1', 1, 'p1'), (2, 'abc9', 1, 'p1')")
          spark.sql(s"insert into $tableName values (3, 'xyz', 1, 'p2')")
          // The update writes a new base file (COW) or a log file (MOR) holding only 'abc5'
          spark.sql(s"update $tableName set s = 'abc5', ts = 2 where id = 3")

          checkWithAndWithoutDataSkipping(tableName) {
            checkAnswer(s"select id, s from $tableName where s like 'abc%' order by id")(
              Seq(1, "abc1"),
              Seq(2, "abc9"),
              Seq(3, "abc5")
            )
            checkAnswer(s"select id from $tableName where s like 'abd%'")()
          }
        }
      }
    }
  }

  test("Test data skipping on an IN list of more than 10 DATE and TIMESTAMP values") {
    withTempDir { tmp =>
      val tableName = generateTableName
      withSQLConf(
        "hoodie.metadata.enable" -> "true",
        "hoodie.metadata.index.column.stats.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        "hoodie.fileIndex.dataSkippingFailureMode" -> "strict",
        // keep every commit in its own base file so column stats have files to skip
        "hoodie.parquet.small.file.limit" -> "0",
        "spark.sql.adaptive.enabled" -> "false"
      ) {
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  d date,
             |  inst timestamp,
             |  ts long
             |) using hudi
             | tblproperties (primaryKey = 'id', orderingFields = 'ts')
             | location '${tmp.getCanonicalPath}'
             |""".stripMargin)
        spark.sql(s"insert into $tableName values (1, date'2023-09-01', timestamp'2023-09-01 12:00:00', 1)")
        spark.sql(s"insert into $tableName values (2, date'2023-09-19', timestamp'2023-09-19 12:00:00', 1)")
        spark.sql(s"insert into $tableName values (3, date'2023-09-30', timestamp'2023-09-30 12:00:00', 1)")

        // More than spark.sql.optimizer.inSetConversionThreshold (10) values: Spark turns the IN into an InSet,
        // whose values are internal ones (a DATE is an INT of days, a TIMESTAMP a LONG of micros)
        val days = 15 to 25
        val dates = days.map(day => s"date'2023-09-$day'").mkString(", ")
        val instants = days.map(day => s"timestamp'2023-09-$day 12:00:00'").mkString(", ")
        Seq(s"d in ($dates)", s"inst in ($instants)").foreach { predicate =>
          val df = spark.sql(s"select id from $tableName where $predicate")
          assert(df.queryExecution.optimizedPlan.find(_.expressions.exists(_.find(_.isInstanceOf[InSet]).isDefined)).isDefined,
            s"$predicate should be an InSet")
          assertResult(Seq(2), predicate)(df.collect().map(_.getInt(0)).toSeq)
          val scannedFiles = df.queryExecution.executedPlan.collect { case scan: FileSourceScanExec => scan.metrics("numFiles").value }.sum
          assertResult(1, predicate)(scannedFiles)
        }
      }
    }
  }

  test("Test data skipping keeps rows across DST transitions of from_utc_timestamp and to_utc_timestamp") {
    withTempDir { tmp =>
      val tableName = generateTableName
      withSQLConf(
        "hoodie.metadata.enable" -> "true",
        "hoodie.metadata.index.column.stats.enable" -> "true",
        "hoodie.metadata.index.partition.stats.enable" -> "true",
        "hoodie.enable.data.skipping" -> "true",
        // keep every insert in its own base file
        "hoodie.parquet.small.file.limit" -> "0"
      ) {
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  ts timestamp,
             |  dt string
             |) using hudi
             | tblproperties (primaryKey = 'id', type = 'cow')
             | partitioned by (dt)
             | location '${tmp.getCanonicalPath}'
                """.stripMargin)
        // 05:30Z is 01:30 EDT, but the later 06:10Z is 01:10 EST (#20518). One insert writes both rows to one
        // file, so the file's and the partition's ts range both span the New York fall-back
        spark.sql(s"insert into $tableName values " +
          "(1, timestamp'2026-11-01 05:30:00', 'fall'), (2, timestamp'2026-11-01 06:10:00', 'fall')")
        // Read as New York time, 02:30 falls in the spring-forward gap and maps to 07:30Z, past the 07:00Z of
        // the later 03:00. Two inserts write one file each, so only the partition's ts range spans the gap
        spark.sql(s"insert into $tableName values (3, timestamp'2026-03-08 02:30:00', 'spring')")
        spark.sql(s"insert into $tableName values (4, timestamp'2026-03-08 03:00:00', 'spring')")
        checkAnswer(s"select dt, count(distinct _hoodie_file_name) from $tableName group by dt order by dt")(
          Seq("fall", 1L),
          Seq("spring", 2L)
        )

        // The column stats of row 3's single-row file keep it, so only the partition stats index could
        // wrongly prune it
        checkAnswer(s"select id from $tableName where to_utc_timestamp(ts, 'America/New_York') " +
          "between timestamp'2026-03-08 07:15:00' and timestamp'2026-03-08 08:00:00'")(
          Seq(3)
        )
        // Both the column stats and the partition stats index could wrongly prune row 1's file
        checkAnswer(s"select id from $tableName where from_utc_timestamp(ts, 'America/New_York') " +
          "> timestamp'2026-11-01 01:20:00'")(
          Seq(1)
        )
      }
    }
  }

  test("Data skipping keeps files whose timestamp stats are before the Gregorian calendar") {
    Seq(false, true).foreach { partitionStats =>
      withTempDir { tmp =>
        val tableName = generateTableName
        withSQLConf(
          "hoodie.metadata.enable" -> "true",
          "hoodie.metadata.index.column.stats.enable" -> "true",
          "hoodie.metadata.index.partition.stats.enable" -> partitionStats.toString,
          "hoodie.metadata.index.column.stats.column.list" -> "ts",
          "hoodie.enable.data.skipping" -> "false",
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict",
          "spark.sql.session.timeZone" -> "UTC",
          // Spark 3 refuses to write or read datetimes before 1582-10-15 unless told which calendar they are in;
          // CORRECTED keeps them in the proleptic Gregorian calendar
          "spark.sql.parquet.datetimeRebaseModeInWrite" -> "CORRECTED",
          "spark.sql.parquet.datetimeRebaseModeInRead" -> "CORRECTED",
          "spark.sql.avro.datetimeRebaseModeInWrite" -> "CORRECTED",
          "spark.sql.avro.datetimeRebaseModeInRead" -> "CORRECTED"
        ) {
          spark.sql(
            s"""
               |create table $tableName (id int, ts timestamp, ord long, dt string) using hudi
               | tblproperties (primaryKey = 'id', orderingFields = 'ord', type = 'cow')
               | partitioned by (dt)
               | location '${tmp.getCanonicalPath}'
               |""".stripMargin)
          // One file per partition. Read as a java.sql.Timestamp, which is in the hybrid Julian / Gregorian
          // calendar, 0001-01-01 00:00 UTC would be 2 days later and 1500-03-05 00:00 UTC 9 days earlier
          spark.sql(s"insert into $tableName values (1, timestamp'0001-01-01 00:00:00', 1, 'par1'), " +
            "(2, timestamp'0001-01-05 00:00:00', 1, 'par1')")
          spark.sql(s"insert into $tableName values (3, timestamp'1500-03-01 00:00:00', 1, 'par2'), " +
            "(4, timestamp'1500-03-05 00:00:00', 1, 'par2')")
          spark.sql(s"insert into $tableName values (5, timestamp'2024-01-01 00:00:00', 1, 'par3'), " +
            "(6, timestamp'2024-01-05 00:00:00', 1, 'par3')")
          assert(spark.sql(s"select input_file_name() from $tableName").collect().map(_.getString(0)).toSet.size == 3)
          val queries = Seq(
            "ts = timestamp'0001-01-01 00:00:00'" -> Seq(1),
            "ts <= timestamp'0001-01-02 00:00:00'" -> Seq(1),
            "ts = timestamp'1500-03-05 00:00:00'" -> Seq(4),
            "ts > timestamp'1500-03-02 00:00:00' and ts < timestamp'2000-01-01 00:00:00'" -> Seq(4),
            "ts in (timestamp'0001-01-01 00:00:00', timestamp'2024-01-05 00:00:00')" -> Seq(1, 6),
            "ts = timestamp'2024-01-05 00:00:00'" -> Seq(6))
          def checkQueries(): Unit = queries.foreach { case (filter, ids) =>
            withClue(s"$filter: ") {
              checkAnswer(s"select id from $tableName where $filter")(ids.map(Seq(_)): _*)
            }
          }
          checkQueries()
          withSQLConf("hoodie.enable.data.skipping" -> "true") {
            spark.sql(s"alter table $tableName set tblproperties ('hoodie.enable.data.skipping' = 'true')")
            spark.catalog.refreshTable(tableName)
            checkQueries()
          }
        }
      }
    }
  }
}
