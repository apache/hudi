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

package org.apache.spark.sql.hudi.feature.index

import org.apache.hudi.{DataSourceReadOptions, ExpressionIndexSupport, HoodieFileIndex, HoodieSparkUtils, SparkAdapterSupport}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.HoodieConversionUtils.toProperties
import org.apache.hudi.avro.model.HoodieMetadataBloomFilter
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.client.utils.SparkMetadataWriterUtils
import org.apache.hudi.common.avro.HoodieAvroUtils
import org.apache.hudi.common.config.{HoodieMetadataConfig, HoodieStorageConfig, TypedProperties}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{FileSlice, HoodieIndexDefinition}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.table.view.{FileSystemViewManager, HoodieTableFileSystemView}
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.Option
import org.apache.hudi.config.{HoodieCleanConfig, HoodieCompactionConfig, HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.core.index.expression.HoodieExpressionIndex
import org.apache.hudi.hive.{HiveSyncTool, HoodieHiveSyncClient}
import org.apache.hudi.hive.testutils.HiveTestUtil
import org.apache.hudi.index.HoodieIndex
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, HoodieIndexVersion, HoodieMetadataPayload, MetadataPartitionType}
import org.apache.hudi.metadata.HoodieTableMetadataUtil.{getPartitionStatsIndexKey, PARTITION_NAME_COLUMN_STATS}
import org.apache.hudi.metadata.stats.{SparkValueMetadataUtils, ValueType}
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.sync.common.HoodieSyncConfig.{META_SYNC_BASE_PATH, META_SYNC_DATABASE_NAME, META_SYNC_NO_PARTITION_METADATA, META_SYNC_TABLE_NAME}
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient
import org.apache.hudi.util.JFunction

import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.{functions, Column, SaveMode}
import org.apache.spark.sql.HoodieCatalystExpressionUtils.resolveExpr
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.Analyzer
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Expression, InSet, IsNotNull, Literal, Upper}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.hudi.command.{CreateIndexCommand, ShowIndexesCommand}
import org.apache.spark.sql.hudi.common.{ExclusiveSuite, HoodieSparkSqlTestBase}
import org.apache.spark.sql.types._
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}

import java.util.TimeZone
import java.util.stream.Collectors

import scala.collection.JavaConverters

class TestExpressionIndex extends HoodieSparkSqlTestBase with SparkAdapterSupport with ExclusiveSuite {

  override protected def beforeAll(): Unit = {
    spark.sql("set hoodie.metadata.index.column.stats.enable=false")
    spark.sql("set hoodie.write.lock.provider = org.apache.hudi.client.transaction.lock.InProcessLockProvider")
    spark.sparkContext.persistentRdds.foreach(rdd => rdd._2.unpersist())
    initQueryIndexConf()
  }

  override protected def afterAll(): Unit = {
    super.afterAll()
  }

  test("Test Expression Index With Hive Sync Non Partitioned External Table") {
    // There is a big difference between Java class loader architecture of versions 1.8 and 17.
    // Hive 2.3.7 is compiled with Java 1.8, and the class loader used there throws error when Hive APIs are run on Java 17.
    // So we special case this test only for Java 8.
    if (HoodieTestUtils.getJavaVersion == 8) {
      withTempDir { tmp =>
        Seq("mor").foreach { tableType =>
          val databaseName = "testdb"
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
               |  preCombineField = 'ts'
               | )
               | partitioned by(ts)
               | location '$basePath'
       """.stripMargin)
          // ts=1000 and from_unixtime(ts, 'yyyy-MM-dd') = '1970-01-01'
          spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")

          spark.sql(s"""DROP TABLE if exists $tableName""")
          // Use the same base path as above
          spark.sql(s"""CREATE TABLE $tableName USING hudi LOCATION '$basePath'""")
          // create expression index
          spark.sql(s"""create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd HH:mm')""")
          // ts=100000 and from_unixtime(ts, 'yyyy-MM-dd') = '1970-01-02'
          spark.sql(s"insert into $tableName values(2, 'a2', 10, 100000)")
          // ts=10000000 and from_unixtime(ts, 'yyyy-MM-dd') = '1970-04-26'
          spark.sql(s"insert into $tableName values(3, 'a3', 10, 10000000)")
          val metaClient = createMetaClient(spark, basePath)
          assertTrue(metaClient.getIndexMetadata.isPresent)
          val expressionIndexMetadata = metaClient.getIndexMetadata.get()
          assertEquals(1, expressionIndexMetadata.getIndexDefinitions.size())
          assertEquals("expr_index_idx_datestr", expressionIndexMetadata.getIndexDefinitions.get("expr_index_idx_datestr").getIndexName)

          // sync to hive without partition metadata
          val hiveSyncProps = new TypedProperties()
          hiveSyncProps.setProperty(HIVE_USER.key, "")
          hiveSyncProps.setProperty(HIVE_PASS.key, "")
          hiveSyncProps.setProperty(META_SYNC_DATABASE_NAME.key, databaseName)
          hiveSyncProps.setProperty(META_SYNC_TABLE_NAME.key, tableName)
          hiveSyncProps.setProperty(META_SYNC_BASE_PATH.key, basePath)
          hiveSyncProps.setProperty(META_SYNC_NO_PARTITION_METADATA.key, "true")
          HiveTestUtil.setUp(Option.of(hiveSyncProps), false)
          val tool = new HiveSyncTool(hiveSyncProps, HiveTestUtil.getHiveConf)
          tool.syncHoodieTable()

          // assert table created and no partition metadata
          val hiveClient = new HoodieHiveSyncClient(HiveTestUtil.getHiveSyncConfig, HoodieTableMetaClient.reload(metaClient))
          val roTable = tableName + "_ro"
          val rtTable = tableName + "_rt"
          assertTrue(hiveClient.tableExists(roTable))
          assertTrue(hiveClient.tableExists(rtTable))
          assertEquals(0, hiveClient.getAllPartitions(roTable).size())
          assertEquals(0, hiveClient.getAllPartitions(rtTable).size())

          // check query result
          checkAnswer(s"select id, name from $tableName where from_unixtime(ts, 'yyyy-MM-dd') = '1970-01-01'")(
            Seq(1, "a1")
          )

          // teardown Hive
          hiveClient.close()
          tool.close()
          HiveTestUtil.shutdown()

          spark.sql(s"""DROP TABLE if exists $tableName""")
        }
      }
    }
  }

  test("Test Create Expression Index Syntax") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val databaseName = "default"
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
             |  preCombineField = 'ts'
             | )
             | partitioned by(ts)
             | location '$basePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
        spark.sql(s"insert into $tableName values(2, 'a2', 10, 1001)")
        spark.sql(s"insert into $tableName values(3, 'a3', 10, 1002)")

        val sqlParser: ParserInterface = spark.sessionState.sqlParser
        val analyzer: Analyzer = spark.sessionState.analyzer

        var logicalPlan = sqlParser.parsePlan(s"show indexes from default.$tableName")
        var resolvedLogicalPlan = analyzer.execute(logicalPlan)
        assertTableIdentifier(resolvedLogicalPlan.asInstanceOf[ShowIndexesCommand].table, databaseName, tableName)

        logicalPlan = sqlParser.parsePlan(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
        resolvedLogicalPlan = analyzer.execute(logicalPlan)
        assertTableIdentifier(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].table, databaseName, tableName)
        assertResult("idx_datestr")(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].indexName)
        assertResult("column_stats")(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].indexType)
        assertResult(false)(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].ignoreIfExists)
        assertResult(Map(HoodieExpressionIndex.EXPRESSION_OPTION -> "from_unixtime", "format" -> "yyyy-MM-dd"))(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].options)

        logicalPlan = sqlParser.parsePlan(s"create index idx_name on $tableName using bloom_filters(name) options(expr='lower')")
        resolvedLogicalPlan = analyzer.execute(logicalPlan)
        assertTableIdentifier(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].table, databaseName, tableName)
        assertResult("idx_name")(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].indexName)
        assertResult("bloom_filters")(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].indexType)
        assertResult(false)(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].ignoreIfExists)
        assertResult(Map(HoodieExpressionIndex.EXPRESSION_OPTION -> "lower"))(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].options)
      }
    }
  }

  test("Test Create Expression Index") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val databaseName = "default"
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
             |  preCombineField = 'ts',
             |  hoodie.metadata.record.index.enable = 'true',
             |  hoodie.datasource.write.recordkey.field = 'id'
             | )
             | partitioned by(ts)
             | location '$basePath'
       """.stripMargin)
        spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
        spark.sql(s"insert into $tableName values(2, 'a2', 10, 1001)")
        spark.sql(s"insert into $tableName values(3, 'a3', 10, 1002)")

        var metaClient = createMetaClient(spark, basePath)

        assert(metaClient.getTableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX))

        val sqlParser: ParserInterface = spark.sessionState.sqlParser
        val analyzer: Analyzer = spark.sessionState.analyzer

        var logicalPlan = sqlParser.parsePlan(s"show indexes from default.$tableName")
        var resolvedLogicalPlan = analyzer.execute(logicalPlan)
        assertTableIdentifier(resolvedLogicalPlan.asInstanceOf[ShowIndexesCommand].table, databaseName, tableName)

        var createIndexSql = s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')"
        logicalPlan = sqlParser.parsePlan(createIndexSql)

        resolvedLogicalPlan = analyzer.execute(logicalPlan)
        assertTableIdentifier(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].table, databaseName, tableName)
        assertResult("idx_datestr")(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].indexName)
        assertResult("column_stats")(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].indexType)
        assertResult(false)(resolvedLogicalPlan.asInstanceOf[CreateIndexCommand].ignoreIfExists)

        spark.sql(createIndexSql)
        metaClient = createMetaClient(spark, basePath)
        assertTrue(metaClient.getIndexMetadata.isPresent)
        var expressionIndexMetadata = metaClient.getIndexMetadata.get()
        // RLI and expression index
        assertEquals(2, expressionIndexMetadata.getIndexDefinitions.size())
        assertEquals("expr_index_idx_datestr", expressionIndexMetadata.getIndexDefinitions.get("expr_index_idx_datestr").getIndexName)

        // Verify one can create more than one expression index. When function is not provided,
        // default identity function is used
        createIndexSql = s"create index name_lower on $tableName using column_stat(ts)"
        checkException(createIndexSql)("column_stat is not supported")
        createIndexSql = s"create index name_lower on $tableName using column_stats(ts) options(expr='random')"
        checkNestedException(createIndexSql)("Unsupported Spark function: random")
        createIndexSql = s"create index name_lower on $tableName using column_stats(ts)"
        checkException(createIndexSql)("Column stats index without expression on any column can be created using datasource configs. " +
          "Please refer https://hudi.apache.org/docs/metadata for more info")
        createIndexSql = s"create index name_lower on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')"
        spark.sql(createIndexSql)
        metaClient = createMetaClient(spark, basePath)
        expressionIndexMetadata = metaClient.getIndexMetadata.get()
        // RLI and 2 expression indexes
        assertEquals(3, expressionIndexMetadata.getIndexDefinitions.size())
        assertEquals("expr_index_name_lower", expressionIndexMetadata.getIndexDefinitions.get("expr_index_name_lower").getIndexName)

        // Ensure that both the indexes are tracked correctly in metadata partition config
        val mdtPartitions = metaClient.getTableConfig.getMetadataPartitions
        assert(mdtPartitions.contains("expr_index_name_lower") && mdtPartitions.contains("expr_index_idx_datestr"))

        // [HUDI-7472] After creating expression index, the existing MDT partitions should still be available
        assert(metaClient.getTableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX))
      }
    }
  }

  test("Test Drop Expression Index") {
    withTempDir { tmp =>
      val databaseName = "default"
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
           |  type = 'mor',
           |  preCombineField = 'ts',
           |  hoodie.metadata.record.index.enable = 'true',
           |  hoodie.datasource.write.recordkey.field = 'id'
           | )
           | partitioned by(ts)
           | location '$basePath'
       """.stripMargin)
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
      spark.sql(s"insert into $tableName values(2, 'a2', 10, 1001)")
      spark.sql(s"insert into $tableName values(3, 'a3', 10, 1002)")

      var metaClient = createMetaClient(spark, basePath)

      assert(metaClient.getTableConfig.isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX))

      val sqlParser: ParserInterface = spark.sessionState.sqlParser
      val analyzer: Analyzer = spark.sessionState.analyzer

      val logicalPlan = sqlParser.parsePlan(s"show indexes from default.$tableName")
      val resolvedLogicalPlan = analyzer.execute(logicalPlan)
      assertTableIdentifier(resolvedLogicalPlan.asInstanceOf[ShowIndexesCommand].table, databaseName, tableName)

      // create expression index
      spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
      metaClient = createMetaClient(spark, basePath)
      assertTrue(metaClient.getIndexMetadata.isPresent)
      var expressionIndexMetadata = metaClient.getIndexMetadata.get()
      // RLI and expression index
      assertEquals(2, expressionIndexMetadata.getIndexDefinitions.size())
      assertEquals("expr_index_idx_datestr", expressionIndexMetadata.getIndexDefinitions.get("expr_index_idx_datestr").getIndexName)

      // Verify one can create more than one expression index
      spark.sql(s"create index name_lower on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy')")
      metaClient = createMetaClient(spark, basePath)
      expressionIndexMetadata = metaClient.getIndexMetadata.get()
      // RLI and 2 expression indexes
      assertEquals(3, expressionIndexMetadata.getIndexDefinitions.size())
      assertEquals("expr_index_name_lower", expressionIndexMetadata.getIndexDefinitions.get("expr_index_name_lower").getIndexName)

      // Ensure that both the indexes are tracked correctly in metadata partition config
      val mdtPartitions = metaClient.getTableConfig.getMetadataPartitions
      assert(mdtPartitions.contains("expr_index_name_lower") && mdtPartitions.contains("expr_index_idx_datestr"))

      // drop expression index
      spark.sql(s"drop index idx_datestr on $tableName")
      // validate table config
      metaClient = HoodieTableMetaClient.reload(metaClient)
      assert(!metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
      // assert that the lower(name) index is still present
      assert(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_name_lower"))
    }
  }

  test("Test expression index update after initialization") {
    withTempDir(tmp => {
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      spark.sql(
        s"""create table $tableName (
            id int,
            name string,
            price double,
            ts long
            ) using hudi
            options (
            primaryKey ='id',
            type = 'mor',
            preCombineField = 'ts',
            hoodie.metadata.record.index.enable = 'true',
            hoodie.datasource.write.recordkey.field = 'id'
            )
            partitioned by(ts)
            location '$basePath'""".stripMargin)
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
      spark.sql(s"insert into $tableName values(2, 'a2', 10, 1001)")
      spark.sql(s"insert into $tableName values(3, 'a3', 10, 1002)")

      checkAnswer(s"select id, name from $tableName where from_unixtime(ts, 'yyyy-MM-dd') = '1970-01-01'")(
        Seq(1, "a1"),
        Seq(2, "a2"),
        Seq(3, "a3")
      )
      // create expression index
      var createIndexSql = s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')"
      spark.sql(createIndexSql)
      var metaClient = createMetaClient(spark, basePath)
      var expressionIndexMetadata = metaClient.getIndexMetadata.get()
      // RLI and expression indexes
      assertEquals(2, expressionIndexMetadata.getIndexDefinitions.size())
      assertEquals("expr_index_idx_datestr", expressionIndexMetadata.getIndexDefinitions.get("expr_index_idx_datestr").getIndexName)
      assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
      assertTrue(metaClient.getIndexMetadata.isPresent)

      // do another insert after initializing the index
      spark.sql(s"insert into $tableName values(4, 'a4', 10, 10000000)")
      // check query result
      checkAnswer(s"select id, name from $tableName where from_unixtime(ts, 'yyyy-MM-dd') = '1970-04-26'")(
        Seq(4, "a4")
      )

      // Verify one can create more than one expression index
      createIndexSql = s"create index name_lower on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy')"
      spark.sql(createIndexSql)
      metaClient = createMetaClient(spark, basePath)
      expressionIndexMetadata = metaClient.getIndexMetadata.get()
      // RLI and 2 expression indexes
      assertEquals(3, expressionIndexMetadata.getIndexDefinitions.size())
      assertEquals("expr_index_name_lower", expressionIndexMetadata.getIndexDefinitions.get("expr_index_name_lower").getIndexName)

      // Ensure that both the indexes are tracked correctly in metadata partition config
      val mdtPartitions = metaClient.getTableConfig.getMetadataPartitions
      assertTrue(mdtPartitions.contains("expr_index_name_lower") && mdtPartitions.contains("expr_index_idx_datestr"))
    })
  }

  test("Test Create Expression Index With Data Skipping") {
    withTempDir { tmp =>
      Seq("cow").foreach { tableType =>
        val tableName = generateTableName
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        var extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
          Map("spark.sql.defaultColumn.enabled" -> "false")
        } else {
          Map.empty[String, String]
        }
        extraConf = extraConf ++ Map(
          "hoodie.metadata.enable" -> "true",
          "hoodie.enable.data.skipping" -> "true"
        )
        withSQLConf(extraConf.toSeq: _*) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  ts long,
               |  price int
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  preCombineField = 'ts'
               | )
               | partitioned by(price)
               | location '$basePath'
       """.stripMargin)
          spark.sql(s"insert into $tableName (id, name, ts, price) values(1, 'a1', 1000, 10)")
          spark.sql(s"insert into $tableName (id, name, ts, price) values(2, 'a2', 200000, 100)")
          spark.sql(s"insert into $tableName (id, name, ts, price) values(3, 'a3', 2000000000, 1000)")
          // create expression index
          spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
          // validate index created successfully
          val metaClient = createMetaClient(spark, basePath)
          assertTrue(metaClient.getIndexMetadata.isPresent)
          val expressionIndexMetadata = metaClient.getIndexMetadata.get()
          assertEquals(1, expressionIndexMetadata.getIndexDefinitions.size())
          assertEquals("expr_index_idx_datestr", expressionIndexMetadata.getIndexDefinitions.get("expr_index_idx_datestr").getIndexName)

          checkAnswer(s"select id, name, price, ts, from_unixtime(ts, 'yyyy-MM-dd') from $tableName where from_unixtime(ts, 'yyyy-MM-dd') < '1970-01-03'")(
            Seq(1, "a1", 10, 1000, "1970-01-01")
          )
        }
      }
    }
  }

  test("Test Expression Index File-level Stats Update") {
    withTempDir { tmp =>
      // create a simple partitioned mor table and insert some records
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  price double,
           |  ts long,
           |  name string
           |) using hudi
           | options (
           |  primaryKey ='id',
           |  type = 'mor',
           |  preCombineField = 'ts'
           | )
           | partitioned by(name)
           | location '$basePath'
       """.stripMargin)
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2020-09-26
      spark.sql(s"insert into $tableName values(1, 10, 1601098924, 'a1')")
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2021-09-26
      spark.sql(s"insert into $tableName values(2, 10, 1632634924, 'a1')")
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2022-09-26
      spark.sql(s"insert into $tableName values(3, 10, 1664170924, 'a2')")
      // create expression index and verify
      spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
      val metaClient = createMetaClient(spark, basePath)
      assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
      assertTrue(metaClient.getIndexMetadata.isPresent)
      assertEquals(1, metaClient.getIndexMetadata.get.getIndexDefinitions.size())

      // verify expression index records by querying metadata table
      val metadataSql = s"select ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') where type=3"
      checkAnswer(metadataSql)(
        Seq("2020-09-26", "2021-09-26"), // for file in name=a1
        Seq("2022-09-26", "2022-09-26") // for file in name
      )

      // do another insert after initializing the index
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2024-09-26
      spark.sql(s"insert into $tableName values(5, 10, 1727329324, 'a3')")
      // check query result for predicates including values when expression index was disabled
      checkAnswer(s"select id, name from $tableName where from_unixtime(ts, 'yyyy-MM-dd') IN ('2024-09-26', '2022-09-26')")(
        Seq(3, "a2"),
        Seq(5, "a3")
      )
      // verify there are new updates to expression index
      checkAnswer(metadataSql)(
        Seq("2020-09-26", "2021-09-26"),
        Seq("2022-09-26", "2022-09-26"),
        Seq("2024-09-26", "2024-09-26") // for file in name=a3
      )
    }
  }

  test("Test Multiple Expression Index Update") {
    withTempDir { tmp =>
      // create a simple partitioned mor table and insert some records
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  ts long,
           |  price string
           |) using hudi
           | options (
           |  primaryKey ='id',
           |  type = 'mor',
           |  preCombineField = 'ts'
           | )
           | partitioned by(price)
           | location '$basePath'
       """.stripMargin)
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2020-09-26
      spark.sql(s"insert into $tableName values(1, 'a1', 1601098924, '10')")
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2021-09-26
      spark.sql(s"insert into $tableName values(2, 'a1', 1632634924, '10')")
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2022-09-26
      spark.sql(s"insert into $tableName values(3, 'a2', 1664170924, '20')")
      // create expression index and verify
      spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
      var metaClient = createMetaClient(spark, basePath)
      assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
      assertTrue(metaClient.getIndexMetadata.isPresent)
      assertEquals(1, metaClient.getIndexMetadata.get.getIndexDefinitions.size())

      // create expression index and verify
      spark.sql(s"create index idx_name on $tableName using column_stats(name) options(expr='upper')")
      metaClient = createMetaClient(spark, basePath)
      assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_name"))
      assertEquals(2, metaClient.getIndexMetadata.get.getIndexDefinitions.size())

      // verify expression index records by querying metadata table
      val metadataSql = s"select ColumnStatsMetadata.columnName, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value, " +
        s"ColumnStatsMetadata.isDeleted from hudi_metadata('$tableName') where type=3"
      checkAnswer(metadataSql)(
        Seq("ts", "2020-09-26", "2021-09-26", false), // for file in name=a1
        Seq("ts", "2022-09-26", "2022-09-26", false), // for file in name=a2
        Seq("name", "A1", "A1", false), // for file in name=a1
        Seq("name", "A2", "A2", false) // for file in name=a2
      )

      // do an update after initializing the index
      // set name as a3 for id=1
      spark.sql(s"update $tableName set name = 'a3' where id = 1")

      // check query result for predicates including both the expression index columns
      checkAnswer(s"select id, name from $tableName where upper(name) = 'A3'")(
        Seq(1, "a3")
      )
      checkAnswer(s"select id, name from $tableName where upper(name) < 'A3'")(
        Seq(2, "a1"),
        Seq(3, "a2")
      )
      checkAnswer(s"select id, name from $tableName where from_unixtime(ts, 'yyyy-MM-dd') >= '2022-09-26'")(
        Seq(3, "a2")
      )

      // verify there are new updates to expression index
      checkAnswer(metadataSql)(
        Seq("ts", "2020-09-26", "2021-09-26", false), // for file in name=a1
        Seq("ts", "2020-09-26", "2020-09-26", false), // for update of id=1
        Seq("ts", "2022-09-26", "2022-09-26", false), // for file in name=a2
        Seq("name", "A1", "A1", false), // for file in name=a1
        Seq("name", "A3", "A3", false), // for update of id=1
        Seq("name", "A2", "A2", false) // for file in name=a2
      )
    }
  }

  test("Test Enable and Disable Expression Index") {
    withTempDir { tmp =>
      // create a simple partitioned mor table and insert some records
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  price double,
           |  ts long,
           |  name string
           |) using hudi
           | options (
           |  primaryKey ='id',
           |  type = 'mor',
           |  preCombineField = 'ts'
           | )
           | partitioned by(name)
           | location '$basePath'
       """.stripMargin)
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2020-09-26
      spark.sql(s"insert into $tableName values(1, 10, 1601098924, 'a1')")
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2021-09-26
      spark.sql(s"insert into $tableName values(2, 10, 1632634924, 'a1')")
      // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2022-09-26
      spark.sql(s"insert into $tableName values(3, 10, 1664170924, 'a2')")
      // create expression index and verify
      spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
      val metaClient = createMetaClient(spark, basePath)
      assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
      assertTrue(metaClient.getIndexMetadata.isPresent)
      assertEquals(1, metaClient.getIndexMetadata.get.getIndexDefinitions.size())

      // verify expression index records by querying metadata table
      val metadataSql = s"select ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') where type=3"
      checkAnswer(metadataSql)(
        Seq("2020-09-26", "2021-09-26"), // for file in name=a1
        Seq("2022-09-26", "2022-09-26") // for file in name=a2
      )

      // disable expression index
      withSQLConf(HoodieMetadataConfig.EXPRESSION_INDEX_ENABLE_PROP.key() -> "false") {
        // do another insert after disabling the index
        // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2022-09-26
        spark.sql(s"insert into $tableName values(4, 10, 1664170924, 'a2')")
        // check query result
        checkAnswer(s"select id, name from $tableName where from_unixtime(ts, 'yyyy-MM-dd') = '2022-09-26'")(
          Seq(3, "a2"),
          Seq(4, "a2")
        )
      }

      // enable expression index
      withSQLConf(HoodieMetadataConfig.EXPRESSION_INDEX_ENABLE_PROP.key -> "true") {
        // do another insert after initializing the index
        // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2024-09-26
        spark.sql(s"insert into $tableName values(5, 10, 1727329324, 'a3')")
        // check query result for predicates including values when expression index was disabled
        checkAnswer(s"select id, name from $tableName where from_unixtime(ts, 'yyyy-MM-dd') IN ('2024-09-26', '2022-09-26')")(
          Seq(3, "a2"),
          Seq(4, "a2"),
          Seq(5, "a3")
        )
        // verify there are new updates to expression index
        checkAnswer(metadataSql)(
          Seq("2020-09-26", "2021-09-26"),
          Seq("2022-09-26", "2022-09-26"),
          Seq("2022-09-26", "2022-09-26"), // for file in name=a2
          Seq("2024-09-26", "2024-09-26") // for file in name=a3
        )
      }
    }
  }

  // Test expression index using column stats and bloom filters, and then clean older version, and check index is correct.
  test("Test Expression Index With Cleaning") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        Seq(true, false).foreach { isPartitioned =>
          val tableName = generateTableName + s"_clean_$tableType$isPartitioned"
          val partitionByClause = if (isPartitioned) "partitioned by(price)" else ""
          val basePath = s"${tmp.getCanonicalPath}/$tableName"
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  ts long,
               |  price int
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  preCombineField = 'ts',
               |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
               |  ${HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key} = '1'
               | )
               | $partitionByClause
               | location '$basePath'
       """.stripMargin)

          withCompactionConfigs(tableType) {
            val extraConf = if (!isPartitioned) {
              Map(HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key() -> "0")
            } else {
              Map.empty[String, String]
            }
            withSQLConf(extraConf.toSeq: _*) {
              // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2020-09-26
              spark.sql(s"insert into $tableName values(1, 'a1', 1601098924, 10)")
              // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2021-09-26
              spark.sql(s"insert into $tableName values(2, 'a2', 1632634924, 100)")
              // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2022-09-26
              spark.sql(s"insert into $tableName values(3, 'a3', 1664170924, 1000)")
              // create expression index
              spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
              // validate index created successfully
              val metaClient = createMetaClient(spark, basePath)
              assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
              assertTrue(metaClient.getIndexMetadata.isPresent)
              assertEquals(1, metaClient.getIndexMetadata.get.getIndexDefinitions.size())

              // verify expression index records by querying metadata table
              val metadataSql = s"select ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') where type=3"
              checkAnswer(metadataSql)(
                Seq("2020-09-26", "2020-09-26"), // for file in price=10
                Seq("2021-09-26", "2021-09-26"), // for file in price=100
                Seq("2022-09-26", "2022-09-26") // for file in price=1000
              )

              // get file name for price=1000
              val fileNames = spark.sql(s"select ColumnStatsMetadata.fileName from hudi_metadata('$tableName') where type=3 and ColumnStatsMetadata.minValue.member6.value='2022-09-26'").collect()
              assertEquals(1, fileNames.length)
              val fileName = fileNames(0).getString(0)

              // update the record with id=3
              // produce two versions so that the older version can be cleaned
              spark.sql(s"update $tableName set ts=1695706924 where id=3")
              spark.sql(s"update $tableName set ts=1727329324 where id=3")

              // check cleaning completed
              val lastCleanInstant = metaClient.reloadActiveTimeline().getCleanerTimeline.lastInstant()
              assertTrue(lastCleanInstant.isPresent)
              // verify that file for price=1000 is cleaned
              assertTrue(HoodieTestUtils.getCleanedFiles(metaClient, lastCleanInstant.get()).get(0).getValue.equals(fileName))

              // verify the expression index stats of the cleaned file are deleted
              checkAnswer(s"select ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value, ColumnStatsMetadata.isDeleted from hudi_metadata('$tableName') where type=3 and ColumnStatsMetadata.fileName='$fileName'")()
            }
          }
        }
      }
    }
  }

  test("Test Expression Indexes Of Different Types On One Column With Cleaning") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_two_types_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  ts long,
             |  price int
             |) using hudi
             | options (
             |  primaryKey ='id',
             |  type = '$tableType',
             |  preCombineField = 'ts',
             |  hoodie.metadata.compact.max.delta.commits = '3',
             |  hoodie.clean.policy = 'KEEP_LATEST_COMMITS',
             |  ${HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key} = '1'
             | )
             | partitioned by(price)
             | location '$basePath'
       """.stripMargin)

        withSQLConf(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "true") {
          withCompactionConfigs(tableType) {
            spark.sql(s"insert into $tableName values(1, 'A1', 1000, 10), (2, 'A2', 1000, 10), (3, 'A3', 1000, 20)")
            spark.sql(s"create index idx_name_cs on $tableName using column_stats(name) options(expr='lower')")
            spark.sql(s"create index idx_name_bf on $tableName using bloom_filters(name) options(expr='lower')")
            // new file slices in both partitions, so the cleaner deletes older ones and the metadata table compacts
            (1 to 5).foreach { i =>
              spark.sql(s"update $tableName set name = 'B$i', ts = ${1000 + i} where id = 1")
              spark.sql(s"update $tableName set ts = ${1000 + i} where id = 3")
            }

            val metaClient = createMetaClient(spark, basePath)
            assertFalse(metaClient.getActiveTimeline.getCleanerTimeline.filterCompletedInstants.empty)
            val metadataMetaClient = createMetaClient(spark, s"$basePath/.hoodie/metadata")
            assertFalse(metadataMetaClient.getActiveTimeline.getCommitTimeline.filterCompletedInstants.empty)
            // each metadata partition only holds its own file groups
            val storage = metaClient.getStorage
            val columnStatsFiles = JavaConverters.asScalaBufferConverter(
              storage.listDirectEntries(new StoragePath(s"$basePath/.hoodie/metadata/column_stats"))).asScala
              .map(_.getPath.getName.stripPrefix(".")).filter(name => !name.startsWith("hoodie_partition_metadata"))
            assertTrue(columnStatsFiles.nonEmpty)
            assertTrue(columnStatsFiles.forall(_.startsWith(MetadataPartitionType.COLUMN_STATS.getFileIdPrefix)), columnStatsFiles.mkString(","))
            assertFalse(storage.exists(new StoragePath(s"$basePath/.hoodie/metadata/bloom_filters")))

            // a write after the metadata table compaction and queries through both expression indexes
            spark.sql(s"insert into $tableName values(4, 'A4', 1000, 20)")
            checkAnswer(s"select id, name from $tableName where lower(name) = 'b5'")(Seq(1, "B5"))
            checkAnswer(s"select id, name from $tableName where lower(name) in ('a2', 'a4')")(Seq(2, "A2"), Seq(4, "A4"))
          }
        }
      }
    }
  }

  test("Test expression index with inflight compaction") {
    withTempDir { tmp =>
      val tableName = generateTableName + "_expr_compact"
      val tablePath = s"${tmp.getCanonicalPath}/$tableName"

      // setting this for non-partitioned table to ensure multiple file groups are created
      withSQLConf(HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key() -> "0",
        "hoodie.compact.inline" -> "false") {
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  ts long,
             |  price int
             |) using hudi
             | options (
             |  type = 'mor',
             |  primaryKey = 'id',
             |  preCombineField = 'ts',
             |  hoodie.metadata.index.column.stats.enable = 'true'
             | )
             | location '$tablePath'
             |""".stripMargin
        )

        // Insert initial data
        spark.sql(s"insert into $tableName values(1, 'a1', 1601098924, 10)")
        spark.sql(s"insert into $tableName values(2, 'a2', 1632634924, 100)")
        spark.sql(s"insert into $tableName values(3, 'a3', 1664170924, 1000)")

        // Create expression index
        spark.sql(
          s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')"
        )

        // Validate index initialization
        checkAnswer(
          s"""
             |select ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value
             |from hudi_metadata('$tableName')
             |where type=3
       """.stripMargin
        )(
          Seq("2020-09-26", "2020-09-26"),
          Seq("2021-09-26", "2021-09-26"),
          Seq("2022-09-26", "2022-09-26")
        )

        // Generate multiple log files by updating same record multiple times
        spark.sql(s"update $tableName set ts = 1695706924 where id=3") // ~2023-09-26
        spark.sql(s"update $tableName set ts = 1727329324 where id=3") // ~2024-09-26

        // Schedule compaction (inflight)
        spark.sql(s"refresh table $tableName")
        withSQLConf("hoodie.compact.line" -> "false",
          "hoodie.compact.inline.max.delta.commits" -> "2") {
          spark.sql(s"schedule compaction on $tableName")
          val compactionRows = spark.sql(s"show compaction on $tableName").collect()
          val compactionInstant = compactionRows(0).getString(0)
          assertTrue(compactionRows.length == 1)

          // Do an update while compaction is inflight
          spark.sql(s"update $tableName set ts = 1695706924 where id=3")

          // Validate expression index after inflight update (before compaction finishes)
          checkAnswer(
            s"""
               |select distinct ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value
               |from hudi_metadata('$tableName') where type=3
       """.stripMargin
          )(
            Seq("2020-09-26", "2020-09-26"),
            Seq("2021-09-26", "2021-09-26"),
            Seq("2022-09-26", "2022-09-26"),
            Seq("2023-09-26", "2023-09-26"),
            Seq("2024-09-26", "2024-09-26")
          )

          // Complete compaction
          spark.sql(s"run compaction on $tableName at $compactionInstant")
          spark.sql(s"refresh table $tableName")

          // Validate expression index correctness after compaction
          checkAnswer(
            s"""
               |select distinct ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value
               |from hudi_metadata('$tableName') where type=3
       """.stripMargin
          )(
            Seq("2020-09-26", "2020-09-26"),
            Seq("2021-09-26", "2021-09-26"),
            Seq("2022-09-26", "2022-09-26"),
            Seq("2023-09-26", "2023-09-26"),
            Seq("2024-09-26", "2024-09-26")
          )
        }
      }
    }
  }

  /**
   * Test expression index with auto generation of record keys
   */
  test("Test Expression Index With AutoGen") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_stats_pruning_binary_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
          spark.sql(
            s"""
           CREATE TABLE $tableName (
               |    ts LONG,
               |    id STRING,
               |    rider STRING,
               |    driver STRING,
               |    fare DOUBLE,
               |    dateDefault STRING,
               |    date STRING,
               |    city STRING,
               |    state STRING
               |) USING HUDI
               |options(
               |    type = '$tableType',
               |    hoodie.metadata.enable = 'true',
               |    hoodie.enable.data.skipping = 'true'
               |)
               |PARTITIONED BY (state)
               |location '$basePath'
               |""".stripMargin)

          withCompactionConfigs(tableType) {
            val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
              Map("spark.sql.defaultColumn.enabled" -> "false",
                "hoodie.parquet.small.file.limit" -> "0")
            } else {
              Map("hoodie.parquet.small.file.limit" -> "0")
            }
            withSQLConf(extraConf.toSeq: _*) {
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                   |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                   |""".stripMargin)
              val tableSchema: StructType =
                StructType(
                  Seq(
                    StructField("ts", LongType),
                    StructField("id", StringType),
                    StructField("rider", StringType),
                    StructField("driver", StringType),
                    StructField("fare", DoubleType),
                    StructField("dateDefault", StringType),
                    StructField("date", StringType),
                    StructField("city", StringType),
                    StructField("state", StringType)
                  )
                )

              spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime')")
              checkAnswer(s"select id, rider, from_unixtime(ts) from $tableName where from_unixtime(ts) > '1970-01-03'")(
                Seq("trip2", "rider-C", "2023-09-22 20:28:40"),
                Seq("trip5", "rider-A", "2023-11-07 09:34:09")
              )

              // validate pruning
              val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")
              val metaClient = createMetaClient(spark, basePath)
              val fromUnixTime = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.from_unixtime(functions.col("ts"))), tableSchema)
              val literal = Literal.create("2023-09-22 20:28:40")
              val dataFilter = EqualTo(fromUnixTime, literal)
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_datestr on $tableName")
            }
          }
        }
      }
    }
  }

  /**
   * Test expression index with invalid options
   */
  test("Test Expression Index Creation With Invalid Options") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_stats_pruning_binary_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"

        withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
          spark.sql(
            s"""
           CREATE TABLE $tableName (
               |    ts LONG,
               |    id STRING,
               |    rider STRING,
               |    driver STRING,
               |    fare DOUBLE,
               |    dateDefault STRING,
               |    date STRING,
               |    city STRING,
               |    state STRING
               |) USING HUDI
               |options(
               |    primaryKey ='id',
               |    type = '$tableType',
               |    hoodie.metadata.enable = 'true',
               |    hoodie.datasource.write.recordkey.field = 'id',
               |    hoodie.enable.data.skipping = 'true'
               |)
               |PARTITIONED BY (state)
               |location '$basePath'
               |""".stripMargin)

          withCompactionConfigs(tableType) {
            val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
              Map("spark.sql.defaultColumn.enabled" -> "false",
                "hoodie.parquet.small.file.limit" -> "0")
            } else {
              Map("hoodie.parquet.small.file.limit" -> "0")
            }

            withSQLConf(extraConf.toSeq: _*) {
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                   |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                   |""".stripMargin)

              // With invalid options
              checkNestedExceptionContains(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', invalidOp='random')")(
                "Input options [invalidOp] are not valid for spark function"
              )
            }
          }
        }
      }
    }
  }

  test("Test Prune Partitions") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_prune_partitions_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"

        withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
          withCompactionConfigs(tableType) {
            spark.sql(
              s"""
           CREATE TABLE $tableName (
                 |    ts LONG,
                 |    id STRING,
                 |    rider STRING,
                 |    driver STRING,
                 |    fare DOUBLE,
                 |    dateDefault STRING,
                 |    date STRING,
                 |    city STRING,
                 |    state STRING
                 |) USING HUDI
                 |options(
                 |    primaryKey ='id',
                 |    type = '$tableType',
                 |    hoodie.metadata.enable = 'true',
                 |    hoodie.datasource.write.recordkey.field = 'id',
                 |    hoodie.enable.data.skipping = 'true'
                 |)
                 |PARTITIONED BY (state)
                 |location '$basePath'
                 |""".stripMargin)

            val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
              Map("spark.sql.defaultColumn.enabled" -> "false",
                "hoodie.parquet.small.file.limit" -> "0")
            } else {
              Map("hoodie.parquet.small.file.limit" -> "0")
            }

            withSQLConf(extraConf.toSeq: _*) {
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414527,'trip1','rider-A','driver-K',19.10, '2020-11-30 01:30:40', '2020-11-30', 'san_francisco','california'),
                   |  (1695414531,'trip6','rider-C','driver-K',17.14, '2021-11-30 01:30:40', '2021-11-30', 'san_diego','california'),
                   |  (1695332066,'trip3','rider-E','driver-O',93.50, '2022-11-30 01:30:40', '2022-11-30', 'austin','texas'),
                   |  (1695516137,'trip4','rider-F','driver-P',34.15, '2023-11-30 01:30:40', '2023-11-30', 'houston','texas')
                   |""".stripMargin)
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                   |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                   |""".stripMargin)

              val tableSchema: StructType =
                StructType(
                  Seq(
                    StructField("ts", LongType),
                    StructField("id", StringType),
                    StructField("rider", StringType),
                    StructField("driver", StringType),
                    StructField("fare", DoubleType),
                    StructField("dateDefault", StringType),
                    StructField("date", StringType),
                    StructField("city", StringType),
                    StructField("state", StringType)
                  )
                )

              val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")
              var metaClient = createMetaClient(spark, basePath)
              val fromUnixTimeExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.from_unixtime(functions.col("ts"), "yyyy-MM-dd")), tableSchema)
              val literal = Literal.create("2023-11-07")
              val dataFilter = EqualTo(fromUnixTimeExpr, literal)
              val commonOpts = opts + ("path" -> metaClient.getBasePath.toString)
              var fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts, includeLogFiles = true)
              val filterReferencedColumns = HoodieFileIndex.collectReferencedColumns(spark, Seq(dataFilter), tableSchema)
              val metadataConfig = HoodieMetadataConfig.newBuilder
                .enable(true)
                .build()
              var exprIndexSupport = new ExpressionIndexSupport(spark, tableSchema, metadataConfig, metaClient)
              // Validate no partition pruning when index is not yet defined
              assertTrue(exprIndexSupport.prunePartitions(fileIndex, Seq(dataFilter), filterReferencedColumns).isEmpty)

              spark.sql(s"create index idx_ts on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
              metaClient = createMetaClient(spark, basePath)
              // validate partition pruning after index is created
              fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts, includeLogFiles = true)
              exprIndexSupport = new ExpressionIndexSupport(spark, tableSchema, metadataConfig, metaClient)
              assertEquals(Set("state=texas"), exprIndexSupport.prunePartitions(fileIndex, Seq(dataFilter), filterReferencedColumns).get)
              spark.sql(s"drop index idx_ts on $tableName")

              spark.sql(s"create index idx_ts on $tableName using bloom_filters(ts)")
              metaClient = createMetaClient(spark, basePath)
              // validate partition pruning after index is created
              fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts, includeLogFiles = true)
              exprIndexSupport = new ExpressionIndexSupport(spark, tableSchema, metadataConfig, metaClient)
              assertTrue(exprIndexSupport.prunePartitions(fileIndex, Seq(dataFilter), filterReferencedColumns).isEmpty)
              spark.sql(s"drop index idx_ts on $tableName")
            }
          }
        }
      }
    }
  }

  test("Test expression index partition pruning with unpartitioned table") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_partition_pruning_with_unpartitioned_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withCompactionConfigs(tableType) {
          withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
            val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
              Map("spark.sql.defaultColumn.enabled" -> "false",
                "hoodie.parquet.small.file.limit" -> "0")
            } else {
              Map("hoodie.parquet.small.file.limit" -> "0")
            }
            withSQLConf(extraConf.toSeq: _*) {
              spark.sql(
                s"""
           CREATE TABLE $tableName (
                   |    ts LONG,
                   |    id STRING,
                   |    rider STRING,
                   |    driver STRING,
                   |    fare DOUBLE,
                   |    dateDefault STRING,
                   |    date STRING,
                   |    city STRING,
                   |    state STRING
                   |) USING HUDI
                   |options(
                   |    primaryKey ='id',
                   |    type = '$tableType',
                   |    hoodie.metadata.enable = 'true',
                   |    hoodie.datasource.write.recordkey.field = 'id',
                   |    hoodie.enable.data.skipping = 'true'
                   |)
                   |location '$basePath'
                   |""".stripMargin)
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414527,'trip1','rider-A','driver-K',19.10, '2020-11-30 01:30:40', '2020-11-30', 'san_francisco','california'),
                   |  (1695414531,'trip6','rider-C','driver-K',17.14, '2021-11-30 01:30:40', '2021-11-30', 'san_diego','california'),
                   |  (1695332066,'trip3','rider-E','driver-O',93.50, '2022-11-30 01:30:40', '2022-11-30', 'austin','texas'),
                   |  (1695516137,'trip4','rider-F','driver-P',34.15, '2023-11-30 01:30:40', '2023-11-30', 'houston','texas')
                   |""".stripMargin)
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                   |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                   |""".stripMargin)

              val tableSchema: StructType =
                StructType(
                  Seq(
                    StructField("ts", LongType),
                    StructField("id", StringType),
                    StructField("rider", StringType),
                    StructField("driver", StringType),
                    StructField("fare", DoubleType),
                    StructField("dateDefault", StringType),
                    StructField("date", StringType),
                    StructField("city", StringType),
                    StructField("state", StringType)
                  )
                )
              val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")

              spark.sql(s"create index idx_rider on $tableName using column_stats(rider) options(expr='upper')")
              val metaClient = createMetaClient(spark, basePath)
              // validate skipping with both types of expression
              val riderExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.upper(functions.col("rider"))), tableSchema)
              val literal = Literal.create("RIDER-D")
              val dataFilter = EqualTo(riderExpr, literal)
              // Partition pruning should not kick in for unpartitioned table
              verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = false)

              // Validate partition stat records
              checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
                s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType}")(
                Seq(getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "", "rider"), "RIDER-A", "RIDER-F")
              )

              spark.sql(s"update $tableName set rider = 'rider-G' where id = 'trip5'")
              // Validate partition stat records after update
              checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
                s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType}")(
                Seq(getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "", "rider"), "RIDER-A", "RIDER-G")
              )

              spark.sql(s"drop index idx_rider on $tableName")
            }
          }
        }
      }
    }
  }

  test("Test expression index partition pruning with partition stats") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_partition_pruning_with_partition_stats_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withCompactionConfigs(tableType) {
          withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
            val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
              Map("spark.sql.defaultColumn.enabled" -> "false",
                "hoodie.parquet.small.file.limit" -> "0")
            } else {
              Map("hoodie.parquet.small.file.limit" -> "0")
            }
            withSQLConf(extraConf.toSeq: _*) {
              spark.sql(
                s"""
           CREATE TABLE $tableName (
                   |    ts LONG,
                   |    id STRING,
                   |    rider STRING,
                   |    driver STRING,
                   |    fare DOUBLE,
                   |    dateDefault STRING,
                   |    date STRING,
                   |    city STRING,
                   |    state STRING
                   |) USING HUDI
                   |options(
                   |    primaryKey ='id',
                   |    type = '$tableType',
                   |    hoodie.metadata.enable = 'true',
                   |    hoodie.datasource.write.recordkey.field = 'id',
                   |    hoodie.enable.data.skipping = 'true'
                   |)
                   |PARTITIONED BY (state)
                   |location '$basePath'
                   |""".stripMargin)
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414527,'trip1','rider-A','driver-K',19.10, '2020-11-30 01:30:40', '2020-11-30', 'san_francisco','california'),
                   |  (1695414531,'trip6','rider-C','driver-K',17.14, '2021-11-30 01:30:40', '2021-11-30', 'san_diego','california'),
                   |  (1695332066,'trip3','rider-E','driver-O',93.50, '2022-11-30 01:30:40', '2022-11-30', 'austin','texas'),
                   |  (1695516137,'trip4','rider-F','driver-P',34.15, '2023-11-30 01:30:40', '2023-11-30', 'houston','texas')
                   |""".stripMargin)
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                   |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                   |""".stripMargin)

              val tableSchema: StructType =
                StructType(
                  Seq(
                    StructField("ts", LongType),
                    StructField("id", StringType),
                    StructField("rider", StringType),
                    StructField("driver", StringType),
                    StructField("fare", DoubleType),
                    StructField("dateDefault", StringType),
                    StructField("date", StringType),
                    StructField("city", StringType),
                    StructField("state", StringType)
                  )
                )
              val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")

              spark.sql(s"create index idx_ts on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
              var metaClient = createMetaClient(spark, basePath)
              // validate skipping with both types of expression
              val fromUnixTimeExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.from_unixtime(functions.col("ts"), "yyyy-MM-dd")), tableSchema)
              var literal = Literal.create("2023-11-07")
              var dataFilter = EqualTo(fromUnixTimeExpr, literal)
              verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_ts on $tableName")

              spark.sql(s"create index idx_unix on $tableName using column_stats(date) options(expr='unix_timestamp', format='yyyy-MM-dd')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val unixTimestamp = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.unix_timestamp(functions.col("date"), "yyyy-MM-dd")), tableSchema)
              literal = Literal.create(1732924800L)
              dataFilter = EqualTo(unixTimestamp, literal)
              verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_unix on $tableName")

              spark.sql(s"create index idx_to_date on $tableName using column_stats(date) options(expr='to_date', format='yyyy-MM-dd')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val toDate = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.to_date(functions.col("date"), "yyyy-MM-dd")), tableSchema)
              dataFilter = EqualTo(toDate, sparkAdapter.getExpressionFromColumn(lit(HoodieAvroUtils.toJavaDate(18230))))
              verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_to_date on $tableName")
            }
          }
        }
      }
    }
  }

  test("Test expression index pruning after update with partition stats") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val isTableMOR = tableType.equals("mor")
        val tableName = generateTableName + s"_partition_pruning_after_update_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withSQLConf("hoodie.compact.inline" -> "false",
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
          val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
            Map("spark.sql.defaultColumn.enabled" -> "false",
              "hoodie.parquet.small.file.limit" -> "0")
          } else {
            Map("hoodie.parquet.small.file.limit" -> "0")
          }
          withSQLConf(extraConf.toSeq: _*) {

            spark.sql(
              s"""
           CREATE TABLE $tableName (
                 |    ts LONG,
                 |    id STRING,
                 |    rider STRING,
                 |    driver STRING,
                 |    fare DOUBLE,
                 |    dateDefault STRING,
                 |    date STRING,
                 |    city STRING,
                 |    state STRING
                 |) USING HUDI
                 |options(
                 |    primaryKey ='id',
                 |    type = '$tableType',
                 |    hoodie.metadata.enable = 'true',
                 |    hoodie.datasource.write.recordkey.field = 'id',
                 |    hoodie.enable.data.skipping = 'true'
                 |)
                 |PARTITIONED BY (state)
                 |location '$basePath'
                 |""".stripMargin)

            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                 |  (1695414527,'trip1','rider-A','driver-K',19.10, '2020-11-30 01:30:40', '2020-11-30', 'san_francisco','california'),
                 |  (1695414531,'trip6','rider-C','driver-K',17.14, '2021-11-30 01:30:40', '2021-11-30', 'san_diego','california'),
                 |  (1695332066,'trip3','rider-E','driver-O',93.50, '2022-11-30 01:30:40', '2022-11-30', 'austin','texas'),
                 |  (1695516137,'trip4','rider-F','driver-P',34.15, '2023-11-30 01:30:40', '2023-11-30', 'houston','texas')
                 |""".stripMargin)
            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                 |  (1695414520,'trip2','rider-B','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                 |  (1699349649,'trip5','rider-D','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                 |""".stripMargin)

            val tableSchema: StructType =
              StructType(
                Seq(
                  StructField("ts", LongType),
                  StructField("id", StringType),
                  StructField("rider", StringType),
                  StructField("driver", StringType),
                  StructField("fare", DoubleType),
                  StructField("dateDefault", StringType),
                  StructField("date", StringType),
                  StructField("city", StringType),
                  StructField("state", StringType)
                )
              )
            val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")

            spark.sql(s"create index idx_rider on $tableName using column_stats(rider) options(expr='upper')")
            var metaClient = createMetaClient(spark, basePath)
            // validate skipping with both types of expression
            val riderExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.upper(functions.col("rider"))), tableSchema)
            var literal = Literal.create("RIDER-D")
            var dataFilter = EqualTo(riderExpr, literal)
            verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true)

            // Validate partition stat records
            // first form the keys to validate, because partition stats gets built for all columns
            val riderCalifornia = getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "state=california", "rider")
            val riderTexas = getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "state=texas", "rider")
            checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
              s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType} AND key IN ('$riderCalifornia', '$riderTexas')")(
              Seq(riderCalifornia, "RIDER-A", "RIDER-C"),
              Seq(riderTexas, "RIDER-D", "RIDER-F")
            )

            spark.sql(s"update $tableName set rider = 'rider-G' where id = 'trip5'")
            metaClient = createMetaClient(spark, basePath)
            literal = Literal.create("RIDER-D")
            dataFilter = EqualTo(riderExpr, literal)
            // RIDER-D filter should return partitions only with MOR table
            verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true, isNoScanExpected = !isTableMOR)

            // Validate partition stat records after update
            // For MOR table, min value would still be RIDER-D since the update is in log file and old parquet file with value RIDER-D is still present
            val partitionMinRiderValue = if (isTableMOR) "RIDER-D" else "RIDER-E"
            checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
              s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType} AND key IN ('$riderCalifornia', '$riderTexas')")(
              Seq(riderCalifornia, "RIDER-A", "RIDER-C"),
              Seq(riderTexas, partitionMinRiderValue, "RIDER-G")
            )
            val morConf = if (isTableMOR) {
              Map("hoodie.compact.inline" -> "true",
                "hoodie.compact.inline.max.delta.commits" -> "1")
            } else {
              Map.empty[String, String]
            }
            withSQLConf(morConf.toSeq: _*) {
              spark.sql(s"update $tableName set rider = 'rider-H' where id = 'trip5'")
              metaClient = createMetaClient(spark, basePath)
              literal = Literal.create("RIDER-D")
              dataFilter = EqualTo(riderExpr, literal)
              // RIDER-D filter should not return any partitions now since MOR is compacted
              verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true, isNoScanExpected = true)

              // Validate partition stat records after update
              checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
                s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType} AND key IN ('$riderCalifornia', '$riderTexas')")(
                Seq(riderCalifornia, "RIDER-A", "RIDER-C"),
                Seq(riderTexas, "RIDER-E", "RIDER-H")
              )
              spark.sql(s"drop index idx_rider on $tableName")
            }
          }
        }
      }
    }
  }

  test("Test expression index pruning after delete with partition stats") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val isTableMOR = tableType.equals("mor")
        val tableName = generateTableName + s"_partition_pruning_after_delete_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withSQLConf("hoodie.compact.inline" -> "false",
          "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
          val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
            Map("spark.sql.defaultColumn.enabled" -> "false",
              "hoodie.parquet.small.file.limit" -> "0")
          } else {
            Map("hoodie.parquet.small.file.limit" -> "0")
          }
          withSQLConf(extraConf.toSeq: _*) {
            spark.sql(
              s"""
           CREATE TABLE $tableName (
                 |    ts LONG,
                 |    id STRING,
                 |    rider STRING,
                 |    driver STRING,
                 |    fare DOUBLE,
                 |    dateDefault STRING,
                 |    date STRING,
                 |    city STRING,
                 |    state STRING
                 |) USING HUDI
                 |options(
                 |    primaryKey ='id',
                 |    type = '$tableType',
                 |    hoodie.metadata.enable = 'true',
                 |    hoodie.datasource.write.recordkey.field = 'id',
                 |    hoodie.enable.data.skipping = 'true'
                 |)
                 |PARTITIONED BY (state)
                 |location '$basePath'
                 |""".stripMargin)

            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                 |  (1695414527,'trip1','rider-A','driver-K',19.10, '2020-11-30 01:30:40', '2020-11-30', 'san_francisco','california'),
                 |  (1695414531,'trip6','rider-C','driver-K',17.14, '2021-11-30 01:30:40', '2021-11-30', 'san_diego','california'),
                 |  (1695332066,'trip3','rider-E','driver-O',93.50, '2022-11-30 01:30:40', '2022-11-30', 'austin','texas'),
                 |  (1695516137,'trip4','rider-F','driver-P',34.15, '2023-11-30 01:30:40', '2023-11-30', 'houston','texas')
                 |""".stripMargin)
            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                 |  (1695414520,'trip2','rider-B','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                 |  (1699349649,'trip5','rider-D','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                 |""".stripMargin)

            val tableSchema: StructType =
              StructType(
                Seq(
                  StructField("ts", LongType),
                  StructField("id", StringType),
                  StructField("rider", StringType),
                  StructField("driver", StringType),
                  StructField("fare", DoubleType),
                  StructField("dateDefault", StringType),
                  StructField("date", StringType),
                  StructField("city", StringType),
                  StructField("state", StringType)
                )
              )
            val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")

            spark.sql(s"create index idx_rider on $tableName using column_stats(rider) options(expr='upper')")
            var metaClient = createMetaClient(spark, basePath)
            // validate skipping with both types of expression
            val riderExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.upper(functions.col("rider"))), tableSchema)
            var literal = Literal.create("RIDER-D")
            var dataFilter = EqualTo(riderExpr, literal)
            verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true)

            // Validate partition stat records
            // first form the keys to validate, because partition stats gets built for all columns
            val riderCalifornia = getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "state=california", "rider")
            val riderTexas = getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "state=texas", "rider")
            checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
              s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType} AND key IN ('$riderCalifornia', '$riderTexas')")(
              Seq(riderCalifornia, "RIDER-A", "RIDER-C"),
              Seq(riderTexas, "RIDER-D", "RIDER-F")
            )

            spark.sql(s"delete from $tableName where id = 'trip5'")
            metaClient = createMetaClient(spark, basePath)
            literal = Literal.create("RIDER-D")
            dataFilter = EqualTo(riderExpr, literal)
            // RIDER-D filter should prune all partitions only for COW since MOR is not yet compacted
            verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true, isNoScanExpected = !isTableMOR)

            // Validate partition stat records after delete
            // For MOR table, min value would still be RIDER-D since the delete is in log file and old parquet file with value RIDER-D is still present
            val partitionMinRiderValue = if (isTableMOR) "RIDER-D" else "RIDER-E"
            checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
              s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType} AND key IN ('$riderCalifornia', '$riderTexas')")(
              Seq(riderCalifornia, "RIDER-A", "RIDER-C"),
              Seq(riderTexas, partitionMinRiderValue, "RIDER-F")
            )

            val morConf = if (isTableMOR) {
              Map("hoodie.compact.inline" -> "true",
                "hoodie.compact.inline.max.delta.commits" -> "1")
            } else {
              Map.empty[String, String]
            }
            withSQLConf(morConf.toSeq: _*) {
              // delete entry with rider-E
              spark.sql(s"delete from $tableName where id = 'trip3'")
              metaClient = createMetaClient(spark, basePath)
              literal = Literal.create("RIDER-E")
              dataFilter = EqualTo(riderExpr, literal)
              // RIDER-D filter should prune all partitions since MOR is now compacted
              verifyPartitionPruning(opts, Seq(), Seq(dataFilter), metaClient, isDataSkippingExpected = true, isNoScanExpected = true)

              // Validate partition stat records after update
              checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
                s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType} AND key IN ('$riderCalifornia', '$riderTexas')")(
                Seq(riderCalifornia, "RIDER-A", "RIDER-C"),
                Seq(riderTexas, "RIDER-F", "RIDER-F")
              )

              spark.sql(s"drop index idx_rider on $tableName")
            }
          }
        }
      }
    }
  }

  test("Test Expression Index Of Table Version 8 Reads Stats Of The Expression's Type") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      withSQLConf("hoodie.write.table.version" -> "8", "hoodie.write.auto.upgrade" -> "false",
        "hoodie.parquet.small.file.limit" -> "0") {
        spark.sql(
          s"""CREATE TABLE $tableName (ts TIMESTAMP, day STRING, uuid STRING, rider STRING, fare DOUBLE, city STRING) USING HUDI
             |PARTITIONED BY (city)
             |LOCATION '$basePath'
             |TBLPROPERTIES (primaryKey = 'uuid', preCombineField = 'ts', 'hoodie.write.table.version' = '8')
             |""".stripMargin)
        // One base file in sao_paulo and chennai, two in san_francisco, so that pruning within a partition is seen
        spark.sql(
          s"""INSERT INTO $tableName VALUES
             |(TIMESTAMP'2023-09-19 23:40:49','2023-09-19','u1','rider-A',19.10,'san_francisco'),
             |(TIMESTAMP'2023-09-23 09:42:17','2023-09-23','u3','rider-F',34.15,'sao_paulo'),
             |(TIMESTAMP'2023-09-19 02:38:07','2023-09-19','u4','rider-I',41.06,'chennai')
             |""".stripMargin)
        spark.sql(
          s"""INSERT INTO $tableName VALUES
             |(TIMESTAMP'2023-09-21 16:34:26','2023-09-21','u2','rider-E',93.50,'san_francisco')
             |""".stripMargin)
        // Each index stores values of another type than its column: INT, STRING, DATE and TIMESTAMP
        spark.sql(s"CREATE INDEX ts_hour ON $tableName USING column_stats(ts) options(expr='hour')")
        spark.sql(s"CREATE INDEX ts_year ON $tableName USING column_stats(ts) options(expr='year')")
        spark.sql(s"CREATE INDEX ts_day ON $tableName USING column_stats(ts) options(expr='date_format', format='yyyy-MM-dd')")
        spark.sql(s"CREATE INDEX day_date ON $tableName USING column_stats(day) options(expr='to_date')")
        spark.sql(s"CREATE INDEX day_ts ON $tableName USING column_stats(day) options(expr='to_timestamp')")
      }
      val metaClient = createMetaClient(spark, basePath)
      assertEquals(HoodieTableVersion.EIGHT, metaClient.getTableConfig.getTableVersion)
      val definitions = metaClient.getIndexMetadata.get.getIndexDefinitions
      assertEquals(Set("expr_index_ts_hour", "expr_index_ts_year", "expr_index_ts_day", "expr_index_day_date", "expr_index_day_ts"),
        JavaConverters.asScalaSet(definitions.keySet()).toSet)
      definitions.values().forEach(definition => assertEquals(HoodieIndexVersion.V1, definition.getVersion, definition.getIndexName))

      // NOTE: Strict, as the fallback mode would hide a failure of the file lookup by scanning every file
      withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
        "spark.sql.adaptive.enabled" -> "false", "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
        assertScan(tableName, "year(ts) = 2023", Seq("rider-A", "rider-E", "rider-F", "rider-I"), expectedFiles = 4)
        assertScan(tableName, "year(ts) IN (2022, 2024)", Seq.empty, expectedFiles = 0)
        assertScan(tableName, "date_format(ts, 'yyyy-MM-dd') = '2023-09-23'", Seq("rider-F"), expectedFiles = 1)
        // A query on san_francisco scans one of its two files only if the file stats are read as well
        assertScan(tableName, "hour(ts) = 16", Seq("rider-E"), expectedFiles = 1)
        assertScan(tableName, "hour(ts) IN (2, 16)", Seq("rider-E", "rider-I"), expectedFiles = 2)
        // So does a range: the partition stats keep san_francisco, hours [16, 23], and the file stats drop its 16
        assertScan(tableName, "hour(ts) > 20", Seq("rider-A"), expectedFiles = 1)
        assertScan(tableName, "date_format(ts, 'yyyy-MM-dd') = '2023-09-21'", Seq("rider-E"), expectedFiles = 1)
        assertScan(tableName, "to_date(day) = DATE'2023-09-21'", Seq("rider-E"), expectedFiles = 1)
        assertScan(tableName, "to_timestamp(day) = TIMESTAMP'2023-09-21 00:00:00'", Seq("rider-E"), expectedFiles = 1)

        // The file lookup alone gives the file counts above, so the partition lookup is checked on its own
        assertPrunedPartitions(tableName, "hour(ts) = 16", Set("city=san_francisco"))
        assertPrunedPartitions(tableName, "hour(ts) > 20", Set("city=san_francisco"))
        assertPrunedPartitions(tableName, "to_date(day) = DATE'2023-09-23'", Set("city=sao_paulo"))
        assertPrunedPartitions(tableName, "to_timestamp(day) = TIMESTAMP'2023-09-19 00:00:00'", Set("city=chennai", "city=san_francisco"))
      }
    }
  }

  /**
   * Test expression index with data skipping for date and timestamp based expressions.
   */
  test("Test Expression Index Column Stat Pruning With Timestamp Expressions") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_stats_pruning_date_expr_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withCompactionConfigs(tableType) {
          withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
            val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
              Map("spark.sql.defaultColumn.enabled" -> "false",
                "hoodie.parquet.small.file.limit" -> "0")
            } else {
              Map("hoodie.parquet.small.file.limit" -> "0")
            }
            withSQLConf(extraConf.toSeq: _*) {
              spark.sql(
                s"""
           CREATE TABLE $tableName (
                   |    ts LONG,
                   |    id STRING,
                   |    rider STRING,
                   |    driver STRING,
                   |    fare DOUBLE,
                   |    dateDefault STRING,
                   |    date STRING,
                   |    city STRING,
                   |    state STRING
                   |) USING HUDI
                   |options(
                   |    primaryKey ='id',
                   |    type = '$tableType',
                   |    hoodie.metadata.enable = 'true',
                   |    hoodie.datasource.write.recordkey.field = 'id',
                   |    hoodie.enable.data.skipping = 'true'
                   |)
                   |PARTITIONED BY (state)
                   |location '$basePath'
                   |""".stripMargin)

              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414527,'trip1','rider-A','driver-K',19.10, '2020-11-30 01:30:40', '2020-11-30', 'san_francisco','california'),
                   |  (1695414531,'trip6','rider-C','driver-K',17.14, '2021-11-30 01:30:40', '2021-11-30', 'san_diego','california'),
                   |  (1695332066,'trip3','rider-E','driver-O',93.50, '2022-11-30 01:30:40', '2022-11-30', 'austin','texas'),
                   |  (1695516137,'trip4','rider-F','driver-P',34.15, '2023-11-30 01:30:40', '2023-11-30', 'houston','texas')
                   |""".stripMargin)
              spark.sql(
                s"""
                   |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                   |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                   |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                   |""".stripMargin)

              val tableSchema: StructType =
                StructType(
                  Seq(
                    StructField("ts", LongType),
                    StructField("id", StringType),
                    StructField("rider", StringType),
                    StructField("driver", StringType),
                    StructField("fare", DoubleType),
                    StructField("dateDefault", StringType),
                    StructField("date", StringType),
                    StructField("city", StringType),
                    StructField("state", StringType)
                  )
                )
              val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")

              // With binary expression
              spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
              // validate index created successfully
              var metaClient = createMetaClient(spark, basePath)
              val fromUnixTime = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.from_unixtime(functions.col("ts"), "yyyy-MM-dd")), tableSchema)
              var literal = Literal.create("2023-11-07")
              var dataFilter = EqualTo(fromUnixTime, literal)
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_datestr on $tableName")

              spark.sql(s"create index idx_unix_default on $tableName using column_stats(dateDefault) options(expr='unix_timestamp')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val unixTimestampDefault = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.unix_timestamp(functions.col("dateDefault"))), tableSchema)
              literal = Literal.create(1606699840L)
              dataFilter = EqualTo(unixTimestampDefault, literal)
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_unix_default on $tableName")

              spark.sql(s"create index idx_unix on $tableName using column_stats(date) options(expr='unix_timestamp', format='yyyy-MM-dd')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val unixTimestamp = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.unix_timestamp(functions.col("date"), "yyyy-MM-dd")), tableSchema)
              literal = Literal.create(1606694400L)
              dataFilter = EqualTo(unixTimestamp, literal)
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_unix on $tableName")

              spark.sql(s"create index idx_to_date on $tableName using column_stats(date) options(expr='to_date', format='yyyy-MM-dd')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val toDate = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.to_date(functions.col("date"), "yyyy-MM-dd")), tableSchema)
              dataFilter = EqualTo(toDate, sparkAdapter.getExpressionFromColumn(lit(HoodieAvroUtils.toJavaDate(18596))))
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_to_date on $tableName")

              spark.sql(s"create index idx_to_date_default on $tableName using column_stats(date) options(expr='to_date')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val toDateDefault = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.to_date(functions.col("date"))), tableSchema)
              dataFilter = EqualTo(toDateDefault, sparkAdapter.getExpressionFromColumn(lit(HoodieAvroUtils.toJavaDate(18596))))
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_to_date_default on $tableName")

              spark.sql(s"create index idx_date_format on $tableName using column_stats(date) options(expr='date_format', format='yyyy')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val dateFormatDefault = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.date_format(functions.col("date"), "yyyy")), tableSchema)
              dataFilter = EqualTo(dateFormatDefault, sparkAdapter.getExpressionFromColumn(lit("2020")))
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_date_format on $tableName")

              spark.sql(s"create index idx_to_timestamp_default on $tableName using column_stats(date) options(expr='to_timestamp')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val toTimestampDefault = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.to_timestamp(functions.col("date"))), tableSchema)
              dataFilter = EqualTo(toTimestampDefault, sparkAdapter.getExpressionFromColumn(lit(SparkValueMetadataUtils.convertJavaTypeToSparkType(ValueType.toTimestampMicros(1732924800000000L, null), false))))
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_to_timestamp_default on $tableName")

              spark.sql(s"create index idx_to_timestamp on $tableName using column_stats(date) options(expr='to_timestamp', format='yyyy-MM-dd')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val toTimestamp = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.to_timestamp(functions.col("date"), "yyyy-MM-dd")), tableSchema)
              dataFilter = EqualTo(toTimestamp, sparkAdapter.getExpressionFromColumn(lit(SparkValueMetadataUtils.convertJavaTypeToSparkType(ValueType.toTimestampMicros(1732924800000000L, null), false))))
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_to_timestamp on $tableName")

              spark.sql(s"create index idx_date_add on $tableName using column_stats(date) options(expr='date_add', days='10')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val dateAdd = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.date_add(functions.col("date"), 10)), tableSchema)
              dataFilter = EqualTo(dateAdd, sparkAdapter.getExpressionFromColumn(lit(HoodieAvroUtils.toJavaDate(18606))))
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_date_add on $tableName")

              spark.sql(s"create index idx_date_sub on $tableName using column_stats(date) options(expr='date_sub', days='10')")
              metaClient = HoodieTableMetaClient.reload(metaClient)
              val dateSub = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.date_sub(functions.col("date"), 10)), tableSchema)
              dataFilter = EqualTo(dateSub, sparkAdapter.getExpressionFromColumn(lit(HoodieAvroUtils.toJavaDate(18586))))
              verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
              spark.sql(s"drop index idx_date_sub on $tableName")
            }
          }
        }
      }
    }
  }

  /**
   * Test expression index with data skipping for string expressions.
   */
  test("Test Expression Index Column Stat Pruning With String Expression") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_stats_pruning_string_expr_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        spark.sql(
          s"""
           CREATE TABLE $tableName (
             |    ts LONG,
             |    id STRING,
             |    rider STRING,
             |    driver STRING,
             |    fare DOUBLE,
             |    dateDefault STRING,
             |    date STRING,
             |    city STRING,
             |    state STRING
             |) USING HUDI
             |options(
             |    primaryKey ='id',
             |    type = '$tableType',
             |    hoodie.metadata.enable = 'true',
             |    hoodie.datasource.write.recordkey.field = 'id',
             |    hoodie.enable.data.skipping = 'true'
             |)
             |PARTITIONED BY (state)
             |location '$basePath'
             |""".stripMargin)

        withCompactionConfigs(tableType) {
          val extraConf = if (HoodieSparkUtils.gteqSpark3_4) {
            Map("spark.sql.defaultColumn.enabled" -> "false",
              "hoodie.parquet.small.file.limit" -> "0",
              "hoodie.fileIndex.dataSkippingFailureMode" -> "strict")
          } else {
            Map("hoodie.parquet.small.file.limit" -> "0",
              "hoodie.fileIndex.dataSkippingFailureMode" -> "strict")
          }
          withSQLConf(extraConf.toSeq: _*) {
            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                 |  (1695414527,'trip1','rider-A','driver-K',19.10, '2020-11-30 01:30:40', '2020-11-30', 'san_francisco','california'),
                 |  (1695414531,'trip6','rider-C','driver-K',17.14, '2021-11-30 01:30:40', '2021-11-30', 'san_diego','california'),
                 |  (1695332066,'trip3','rider-E','driver-O',93.50, '2022-11-30 01:30:40', '2022-11-30', 'austin','texas'),
                 |  (1695516137,'trip4','rider-F','driver-P',34.15, '2023-11-30 01:30:40', '2023-11-30', 'houston','texas')
                 |""".stripMargin)
            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
                 |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
                 |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
                 |""".stripMargin)

            val tableSchema: StructType =
              StructType(
                Seq(
                  StructField("ts", LongType),
                  StructField("id", StringType),
                  StructField("rider", StringType),
                  StructField("driver", StringType),
                  StructField("fare", DoubleType),
                  StructField("dateDefault", StringType),
                  StructField("date", StringType),
                  StructField("city", StringType),
                  StructField("state", StringType)
                )
              )
            val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")

            // With unary expression
            spark.sql(s"create index idx_lower on $tableName using column_stats(rider) options(expr='lower')")
            var metaClient = createMetaClient(spark, basePath)
            // validate skipping with both types of expression
            val lowerExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.lower(functions.col("rider"))), tableSchema)
            var literal = Literal.create("rider-c")
            var dataFilter = EqualTo(lowerExpr, literal)
            verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
            spark.sql(s"drop index idx_lower on $tableName")

            spark.sql(s"create index idx_substring on $tableName using column_stats(driver) options(expr='substring', pos='8', len='1')")
            metaClient = HoodieTableMetaClient.reload(metaClient)
            val substring = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.substring(functions.col("driver"), 8, 1)), tableSchema)
            dataFilter = EqualTo(substring, sparkAdapter.getExpressionFromColumn(lit("K")))
            verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
            spark.sql(s"drop index idx_substring on $tableName")

            spark.sql(s"create index idx_trim on $tableName using column_stats(driver) options(expr='trim', trimString='-K')")
            metaClient = HoodieTableMetaClient.reload(metaClient)
            val trim = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.trim(functions.col("driver"), "-K")), tableSchema)
            dataFilter = EqualTo(trim, sparkAdapter.getExpressionFromColumn(lit("driver")))
            verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
            spark.sql(s"drop index idx_trim on $tableName")

            spark.sql(s"create index idx_rtrim on $tableName using column_stats(driver) options(expr='rtrim', trimString='-K')")
            metaClient = HoodieTableMetaClient.reload(metaClient)
            val rtrim = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.rtrim(functions.col("driver"), "-K")), tableSchema)
            dataFilter = EqualTo(rtrim, sparkAdapter.getExpressionFromColumn(lit("driver")))
            verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
            spark.sql(s"drop index idx_rtrim on $tableName")

            spark.sql(s"create index idx_ltrim on $tableName using column_stats(driver) options(expr='ltrim', trimString='driver-')")
            metaClient = HoodieTableMetaClient.reload(metaClient)
            val ltrim = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.ltrim(functions.col("driver"), "driver-")), tableSchema)
            dataFilter = EqualTo(ltrim, sparkAdapter.getExpressionFromColumn(lit("K")))
            verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
            spark.sql(s"drop index idx_ltrim on $tableName")

            spark.sql(s"create index idx_regexp on $tableName using column_stats(rider) options(expr='regexp_replace', pattern='rider', replacement='passenger')")
            metaClient = HoodieTableMetaClient.reload(metaClient)
            val regExpReplace = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.regexp_replace(functions.col("rider"), "rider", "passenger")), tableSchema)
            literal = Literal.create("passenger-F")
            dataFilter = EqualTo(regExpReplace, literal)
            verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
            spark.sql(s"drop index idx_regexp on $tableName")

            spark.sql(s"create index idx_regexp_extract on $tableName using column_stats(driver) options(expr='regexp_extract', pattern='driver-(\\\\w+)', idx='1')")
            metaClient = HoodieTableMetaClient.reload(metaClient)
            val regExpExtract = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.regexp_extract(functions.col("driver"), "driver-(\\w+)", 1)), tableSchema)
            literal = Literal.create("K")
            dataFilter = EqualTo(regExpExtract, literal)
            verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)
            spark.sql(s"drop index idx_regexp_extract on $tableName")
          }
        }
      }
    }
  }

  test("Test Expression Index Reads Filters On Its Own Expression") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""CREATE TABLE $tableName (
           |  ts STRING, uuid STRING, rider STRING, driver STRING, fare DOUBLE, city STRING
           |) USING HUDI
           |PARTITIONED BY (city)
           |LOCATION '${tmp.getCanonicalPath}/$tableName'
           |TBLPROPERTIES (primaryKey = 'uuid', preCombineField = 'ts')
           |""".stripMargin)
      // One base file per partition; hour(ts) spans chennai [1, 2], san_francisco [16, 23], sao_paulo [9, 9]
      spark.sql(
        s"""INSERT INTO $tableName VALUES
           |('2023-09-19 23:40:49','334e26e9-8355-45cc-97c6-c31daf0df330','rider-A','driver-K',19.10,'san_francisco'),
           |('2023-09-18 21:45:54','e96c4396-3fad-413a-a942-4cb36106d721','rider-C','driver-M',27.70,'san_francisco'),
           |('2023-09-18 19:14:22','9909a8b1-2d15-4d3d-8ec9-efc48c536a00','rider-D','driver-L',33.90,'san_francisco'),
           |('2023-09-21 16:34:26','1dced545-862b-4ceb-8b43-d2a568f6616b','rider-E','driver-O',93.50,'san_francisco'),
           |('2023-09-23 09:42:17','e3cf430c-889d-4015-bc98-59bdce1e530c','rider-F','driver-P',34.15,'sao_paulo'),
           |('2023-09-22 09:53:40','7a84095f-737f-40bc-b62f-6b69664712d2','rider-G','driver-Q',43.40,'sao_paulo'),
           |('2023-09-19 02:38:07','3eeb61f7-c2b0-4636-99bd-5d7a5a1d2c04','rider-I','driver-S',41.06,'chennai'),
           |('2023-09-19 01:33:19','c8abbe79-8d89-47ea-b4ce-4d224bae5bfa','rider-J','driver-T',17.85,'chennai')
           |""".stripMargin)
      spark.sql(s"CREATE INDEX ts_hour ON $tableName USING column_stats(ts) options(expr='hour')")
      spark.sql(s"CREATE INDEX rider_upper ON $tableName USING column_stats(rider) options(expr='upper')")
      spark.sql(s"CREATE INDEX driver_lower ON $tableName USING bloom_filters(driver) options(expr='lower')")

      withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        assertScan(tableName, "hour(ts) = 16", Seq("rider-E"), expectedFiles = 1)
        // Spark casts the STRING column inside hour() for the IN too
        assertScan(tableName, "hour(ts) IN (16, 19)", Seq("rider-D", "rider-E"), expectedFiles = 1)
        // Both indexes prune: hour keeps chennai and san_francisco, upper keeps san_francisco and sao_paulo
        assertScan(tableName, "hour(ts) IN (2, 16) AND upper(rider) IN ('RIDER-E', 'RIDER-F')", Seq("rider-E"), expectedFiles = 1)
        // Another function of ts, or ts itself, does not read the hour stats
        assertScan(tableName, "minute(ts) = 34", Seq("rider-E"), expectedFiles = 3)
        assertScan(tableName, "ts = '2023-09-21 16:34:26'", Seq("rider-E"), expectedFiles = 3)
        // Ranges read the column stats expression index
        val afternoon = Seq("rider-A", "rider-C", "rider-D", "rider-E")
        assertScan(tableName, "hour(ts) > 12", afternoon, expectedFiles = 1)
        assertScan(tableName, "hour(ts) < 5", Seq("rider-I", "rider-J"), expectedFiles = 1)
        // Both bounds prune: chennai ends before 3, san_francisco starts after 10
        assertScan(tableName, "hour(ts) BETWEEN 3 AND 10", Seq("rider-F", "rider-G"), expectedFiles = 1)
        // The + 1 is what keeps sao_paulo, hours [9, 9]
        assertScan(tableName, "hour(ts) + 1 >= 10", afternoon ++ Seq("rider-F", "rider-G"), expectedFiles = 2)
        // An OR of two ranges keeps the files either side may match: chennai and san_francisco
        assertScan(tableName, "hour(ts) < 5 OR hour(ts) > 20", Seq("rider-A", "rider-C", "rider-I", "rider-J"), expectedFiles = 2)
        // != drops only a file holding nothing but the value: sao_paulo, hours [9, 9]
        assertScan(tableName, "hour(ts) != 9", afternoon ++ Seq("rider-I", "rider-J"), expectedFiles = 2)
        // A LIKE on a prefix reads the bounds too
        assertScan(tableName, "upper(rider) LIKE 'RIDER-A%'", Seq("rider-A"), expectedFiles = 1)
        // A bloom filter answers = and IN only: a range is not a key lookup
        assertScan(tableName, "lower(driver) > 'driver-p'", Seq("rider-G", "rider-I", "rider-J"), expectedFiles = 3)

        // The file lookup alone gives the file counts above, so the partition lookup is checked on its own
        assertPrunedPartitions(tableName, "hour(ts) > 12", Set("city=san_francisco"))
      }

      spark.sql(s"CREATE INDEX ts_date ON $tableName USING column_stats(ts) options(expr='to_date')")
      spark.sql(s"CREATE INDEX ts_next_day ON $tableName USING column_stats(ts) options(expr='date_add', days='1')")

      withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        // The optimizer turns a format-less to_date(ts) into CAST(ts AS DATE)
        assertScan(tableName, "to_date(ts) = DATE'2023-09-21'", Seq("rider-E"), expectedFiles = 1)
        // More than 10 values become an InSet, whose values are internal ones, for ex a DATE is an INT of days. They
        // compare with the DATE stats: sao_paulo, next days [09-23, 09-24], is dropped
        val days = (10 to 20).map(day => s"DATE'2023-09-$day'").mkString(", ")
        val inDays = spark.sql(s"SELECT rider FROM $tableName WHERE date_add(ts, 1) IN ($days)")
        assertTrue(inDays.queryExecution.optimizedPlan.find(_.expressions.exists(_.find(_.isInstanceOf[InSet]).isDefined)).isDefined)
        assertScan(tableName, s"date_add(ts, 1) IN ($days)", Seq("rider-A", "rider-C", "rider-D", "rider-I", "rider-J"), expectedFiles = 2)
        // Under an OR, the to_date index ranges both sides, the InSet one through the constant days of date_add. No
        // file holds one of the earlier days, and only sao_paulo holds the 23rd
        val earlierDays = (1 to 11).map(day => f"DATE'2023-09-$day%02d'").mkString(", ")
        assertScan(tableName, s"date_add(ts, 1) IN ($earlierDays) OR to_date(ts) = DATE'2023-09-23'", Seq("rider-F"), expectedFiles = 1)
      }
    }
  }

  test("Test Identity Expression Index Keeps A File Holding More NULLs Than Values") {
    withTempDir { tmp =>
      val tableName = generateTableName
      // CREATE INDEX refuses a column stats index without an expression: an identity one comes from the write configs
      withSQLConf(HoodieMetadataConfig.EXPRESSION_INDEX_ENABLE_PROP.key -> "true",
        HoodieMetadataConfig.EXPRESSION_INDEX_COLUMN.key -> "fare",
        HoodieMetadataConfig.EXPRESSION_INDEX_TYPE.key -> PARTITION_NAME_COLUMN_STATS,
        HoodieMetadataConfig.EXPRESSION_INDEX_OPTIONS.key -> s"expr=${HoodieExpressionIndex.IDENTITY_TRANSFORM}") {
        spark.sql(
          s"""CREATE TABLE $tableName (ts STRING, uuid STRING, rider STRING, fare DOUBLE, city STRING) USING HUDI
             |PARTITIONED BY (city)
             |LOCATION '${tmp.getCanonicalPath}/$tableName'
             |TBLPROPERTIES (primaryKey = 'uuid', preCombineField = 'ts')
             |""".stripMargin)
        // One base file per partition. The fares of chennai hold three NULLs for one value, those of delhi only NULLs
        spark.sql(
          s"""INSERT INTO $tableName VALUES
             |('2023-09-19 01:33:19','u1','rider-A',CAST(NULL AS DOUBLE),'chennai'),
             |('2023-09-19 02:38:07','u2','rider-B',CAST(NULL AS DOUBLE),'chennai'),
             |('2023-09-19 03:40:11','u3','rider-C',CAST(NULL AS DOUBLE),'chennai'),
             |('2023-09-19 04:45:54','u4','rider-D',10.0,'chennai'),
             |('2023-09-23 09:42:17','u5','rider-E',100.0,'sao_paulo'),
             |('2023-09-24 10:15:00','u6','rider-F',CAST(NULL AS DOUBLE),'delhi'),
             |('2023-09-24 11:20:00','u7','rider-G',CAST(NULL AS DOUBLE),'delhi')
             |""".stripMargin)
      }
      val definitions = createMetaClient(spark, s"${tmp.getCanonicalPath}/$tableName").getIndexMetadata.get.getIndexDefinitions
      assertEquals(Set("expr_index_fare"), JavaConverters.asScalaSet(definitions.keySet()).toSet)
      assertEquals(HoodieExpressionIndex.IDENTITY_TRANSFORM, definitions.get("expr_index_fare").getIndexFunction)

      withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        // Spark adds `fare IS NOT NULL` to a comparison on fare
        val comparison = spark.sql(s"SELECT rider FROM $tableName WHERE fare = 10")
        assertTrue(comparison.queryExecution.optimizedPlan.find(_.expressions.exists(_.find {
          case IsNotNull(fare: AttributeReference) => fare.name == "fare"
          case _ => false
        }.isDefined)).isDefined)
        assertScan(tableName, "fare = 10", Seq("rider-D"), expectedFiles = 1)
        assertScan(tableName, "fare < 50", Seq("rider-D"), expectedFiles = 1)
        assertScan(tableName, "fare IS NOT NULL", Seq("rider-D", "rider-E"), expectedFiles = 2)
        // The partition lookup is given the filter as written, so the IS NOT NULL is spelled out
        assertPrunedPartitions(tableName, "fare = 10.0D AND fare IS NOT NULL", Set("city=chennai"))
        // The row count of the index is its null count plus its value count: only delhi, all NULLs, is dropped
        assertPrunedPartitions(tableName, "fare IS NOT NULL", Set("city=chennai", "city=sao_paulo"))
      }
    }
  }

  test("Test Expression Index Keeping Every File Slice Leaves The Pruning To Column Stats") {
    withTempDir { tmp =>
      val tableName = generateTableName
      // One file slice per insert
      withSQLConf("hoodie.metadata.index.column.stats.enable" -> "true", "hoodie.parquet.small.file.limit" -> "0") {
        spark.sql(
          s"""CREATE TABLE $tableName (ts STRING, uuid STRING, rider STRING, fare DOUBLE, city STRING) USING HUDI
             |PARTITIONED BY (city)
             |LOCATION '${tmp.getCanonicalPath}/$tableName'
             |TBLPROPERTIES (type = 'mor', primaryKey = 'uuid', preCombineField = 'ts')
             |""".stripMargin)
        spark.sql(s"INSERT INTO $tableName VALUES ('2023-09-23 09:42:17','u1','rider-A',1.0,'sao_paulo')")
        spark.sql(s"INSERT INTO $tableName VALUES ('2023-09-24 09:00:00','u2','rider-B',2.0,'sao_paulo')")
        spark.sql(s"CREATE INDEX rider_upper ON $tableName USING column_stats(rider) options(expr='upper')")
        // The update goes to a log file of the first slice, whose stats, [RIDER-Z], are apart from its base file's
        spark.sql(s"UPDATE $tableName SET rider = 'rider-Z' WHERE uuid = 'u1'")

        withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
          "spark.sql.adaptive.enabled" -> "false") {
          // The index drops the log file of the first slice but keeps its base file, hence the slice: it prunes no
          // slice, and column stats still prune on the fare
          assertScan(tableName, "upper(rider) < 'RIDER-C' AND fare = 2.0", Seq("rider-B"), expectedFiles = 1)
          // The log file alone keeps the first slice
          assertScan(tableName, "upper(rider) > 'RIDER-C'", Seq("rider-Z"), expectedFiles = 1)
        }
      }
    }
  }

  test("Test Expression Index Leaves A Filter It Cannot Prune To Column Stats") {
    withTempDir { tmp =>
      val tableName = generateTableName
      // One base file per insert, so that column stats prune inside the partition. Instant times in UTC, so that moving
      // the JVM time zone below does not put an instant hours ahead of the next one
      withSQLConf("hoodie.metadata.index.column.stats.enable" -> "true", "hoodie.parquet.small.file.limit" -> "0") {
        spark.sql(
          s"""CREATE TABLE $tableName (ts STRING, uuid STRING, rider STRING, fare DOUBLE, city STRING) USING HUDI
             |PARTITIONED BY (city)
             |LOCATION '${tmp.getCanonicalPath}/$tableName'
             |TBLPROPERTIES (primaryKey = 'uuid', preCombineField = 'ts', 'hoodie.table.timeline.timezone' = 'UTC')
             |""".stripMargin)
        spark.sql(s"INSERT INTO $tableName VALUES ('2023-09-23 09:42:17','u1','rider-F',34.15,'sao_paulo')")
        spark.sql(s"INSERT INTO $tableName VALUES ('2023-09-24 09:00:00','u2','rider-Z',12.50,'sao_paulo')")
        spark.sql(s"CREATE INDEX ts_year ON $tableName USING column_stats(ts) options(expr='date_format', format='yyyy')")

        withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
          "spark.sql.adaptive.enabled" -> "false") {
          // Spark casts the indexed string to INT here, which no rule ranges: the index cannot prune this filter
          assertScan(tableName, "date_format(ts, 'yyyy') = 2023 AND fare = 12.5", Seq("rider-Z"), expectedFiles = 1)
          // The index reads these filters, but both files hold 2023: it prunes nothing, and column stats still prune
          assertScan(tableName, "date_format(ts, 'yyyy') = '2023' AND fare = 12.5", Seq("rider-Z"), expectedFiles = 1)
          assertScan(tableName, "date_format(ts, 'yyyy') >= '2023' AND fare = 12.5", Seq("rider-Z"), expectedFiles = 1)
        }

        // Year 0 prints as 0001 in a java.sql.Date and as 0000 in a LocalDate; 2011-12-30 is a day Pacific/Apia skipped
        spark.sql(s"INSERT INTO $tableName VALUES ('0000-01-01 10:00:00','u3','rider-Y',7.25,'sao_paulo')")
        spark.sql(s"INSERT INTO $tableName VALUES ('2011-12-28 10:00:00','u4','rider-X',8.75,'sao_paulo')")

        // A bloom filter holds a DATE as the writer's string, a java.sql.Date or, with the java8 API, a LocalDate,
        // not as the epoch days of the literal (#20567)
        Seq("false", "true").foreach { java8Api =>
          withSQLConf("spark.sql.datetime.java8API.enabled" -> java8Api) {
            spark.sql(s"CREATE INDEX ts_two_days ON $tableName USING bloom_filters(ts) options(expr='date_add', days='2')")
          }
          withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
            "spark.sql.adaptive.enabled" -> "false") {
            assertScan(tableName, "date_add(ts, 2) = DATE'2023-09-25'", Seq("rider-F"), expectedFiles = 1)
            assertScan(tableName, "date_add(ts, 2) IN (DATE'2023-09-25', DATE'2023-09-27')", Seq("rider-F"), expectedFiles = 1)
            assertScan(tableName, "date_add(ts, 2) = DATE'0000-01-03'", Seq("rider-Y"), expectedFiles = 1)
          }
          spark.sql(s"DROP INDEX ts_two_days ON $tableName")
        }

        // A java.sql.Date prints in the writer's JVM time zone: an executor in Pacific/Apia, which skipped 2011-12-30,
        // stores that day as 2011-12-31, which a reader in another zone must still probe
        withSQLConf("spark.sql.datetime.java8API.enabled" -> "false") {
          val defaultZone = TimeZone.getDefault
          TimeZone.setDefault(TimeZone.getTimeZone("Pacific/Apia"))
          try {
            spark.sql(s"CREATE INDEX ts_two_days ON $tableName USING bloom_filters(ts) options(expr='date_add', days='2')")
          } finally {
            TimeZone.setDefault(defaultZone)
          }
        }
        withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
          "spark.sql.adaptive.enabled" -> "false") {
          assertScan(tableName, "date_add(ts, 2) = DATE'2011-12-30'", Seq("rider-X"), expectedFiles = 1)
        }
        spark.sql(s"DROP INDEX ts_two_days ON $tableName")
      }
    }
  }

  /**
   * Filters on a different function of the indexed column must not be evaluated against the expression index.
   */
  test("Test Expression Index Is Not Used For Filters On Another Function") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_other_function_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withSQLConf("hoodie.fileIndex.dataSkippingFailureMode" -> "strict",
          "hoodie.metadata.enable" -> "true",
          "hoodie.enable.data.skipping" -> "true",
          "hoodie.parquet.small.file.limit" -> "0") {
          spark.sql(
            s"""
               |create table $tableName (
               |  id string,
               |  rider string,
               |  ts long
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  preCombineField = 'ts'
               | )
               | location '$basePath'
               |""".stripMargin)
          spark.sql(s"insert into $tableName values ('trip1', 'rider-A', 1), ('trip2', 'rider-C', 2)")
          spark.sql(s"insert into $tableName values ('trip3', 'rider-E', 3), ('trip4', 'rider-C', 4)")
          spark.sql(s"update $tableName set ts = 10 where id = 'trip4'")
          spark.sql(s"create index idx_lower on $tableName using column_stats(rider) options(expr='lower')")
          val metaClient = createMetaClient(spark, basePath)
          if (tableType == "mor") {
            assertTrue(getLatestDataFilesCount(metaClient = metaClient) > getLatestDataFilesCount(includeLogFiles = false, metaClient = metaClient))
          }

          checkAnswer(s"select id from $tableName where upper(rider) = 'RIDER-C'")(Seq("trip2"), Seq("trip4"))
          checkAnswer(s"select id from $tableName where upper(rider) in ('RIDER-A', 'RIDER-E')")(Seq("trip1"), Seq("trip3"))
          checkAnswer(s"select id from $tableName where length(rider) = 7")(Seq("trip1"), Seq("trip2"), Seq("trip3"), Seq("trip4"))
          checkAnswer(s"select id from $tableName where lower(rider) = 'rider-c'")(Seq("trip2"), Seq("trip4"))

          val tableSchema = StructType(Seq(StructField("id", StringType), StructField("rider", StringType), StructField("ts", LongType)))
          val opts = Map(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")
          val lowerExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.lower(functions.col("rider"))), tableSchema)
          verifyFilePruning(opts, EqualTo(lowerExpr, Literal.create("rider-e")), metaClient, isDataSkippingExpected = true)
        }
      }
    }
  }

  test("Test bloom filters index pruning") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val tableName = generateTableName + s"_bloom_pruning_$tableType"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withCompactionConfigs(tableType) {
          spark.sql(
            s"""
           CREATE TABLE $tableName (
               |    ts BIGINT,
               |    id STRING,
               |    rider STRING,
               |    driver STRING,
               |    fare DOUBLE,
               |    city STRING,
               |    state STRING
               |) USING HUDI
               |options(
               |    primaryKey ='id',
               |    type = '$tableType',
               |    hoodie.metadata.enable = 'true',
               |    hoodie.datasource.write.recordkey.field = 'id',
               |    hoodie.enable.data.skipping = 'true'
               |)
               |PARTITIONED BY (state)
               |location '$basePath'
       """.stripMargin)

          var extraConf = Map(
            "hoodie.parquet.small.file.limit" -> "0",
            "hoodie.enable.data.skipping" -> "true",
            "hoodie.metadata.enable" -> "true"
          )
          if (HoodieSparkUtils.gteqSpark3_4) {
            extraConf += ("spark.sql.defaultColumn.enabled" -> "false")
          }

          withSQLConf(extraConf.toSeq: _*) {

            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, city, state) VALUES
                 |  (1695159649,'trip1','rider-A','driver-K',19.10,'san_francisco','california'),
                 |  (1695414531,'trip6','rider-C','driver-K',17.14,'san_diego','california'),
                 |  (1695332066,'trip3','rider-E','driver-O',93.50,'austin','texas'),
                 |  (1695516137,'trip4','rider-F','driver-P',34.15,'houston','texas')
                 |""".stripMargin)

            spark.sql(
              s"""
                 |insert into $tableName(ts, id, rider, driver, fare, city, state) VALUES
                 |  (1695091554,'trip2','rider-C','driver-M',27.70,'sunnyvale','california'),
                 |  (1699349649,'trip5','rider-A','driver-Q',3.32,'san_diego','texas')
                 |""".stripMargin)

            // create index using bloom filters on city column with upper() function
            spark.sql(s"create index idx_bloom_$tableName on $tableName using bloom_filters(city) options(expr='upper', " +
              s"${HoodieExpressionIndex.FALSE_POSITIVE_RATE}='0.01', ${HoodieExpressionIndex.BLOOM_FILTER_TYPE}='SIMPLE', ${HoodieExpressionIndex.BLOOM_FILTER_NUM_ENTRIES}='1000')")
            var metaClient = createMetaClient(spark, basePath)
            val expectedInstantTime = metaClient.getCommitsTimeline
              .filterCompletedInstants().lastInstant().get().requestedTime
            assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains(s"expr_index_idx_bloom_$tableName"))
            assertTrue(metaClient.getIndexMetadata.isPresent)
            assertEquals(1, metaClient.getIndexMetadata.get.getIndexDefinitions.size())
            val indexDefinition: HoodieIndexDefinition = metaClient.getIndexMetadata.get.getIndexDefinitions.get(s"expr_index_idx_bloom_$tableName")
            // validate index options
            assertEquals("0.01", indexDefinition.getIndexOptions.get(HoodieExpressionIndex.FALSE_POSITIVE_RATE))
            assertEquals("SIMPLE", indexDefinition.getIndexOptions.get(HoodieExpressionIndex.BLOOM_FILTER_TYPE))
            assertEquals("1000", indexDefinition.getIndexOptions.get(HoodieExpressionIndex.BLOOM_FILTER_NUM_ENTRIES))

            // validate index metadata
            val indexMetadataDf = spark.sql(s"select key, BloomFilterMetadata from hudi_metadata('$tableName') where BloomFilterMetadata is not null")
            assertEquals(4, indexMetadataDf.count()) // corresponding to 4 files
            val indexMetadata = indexMetadataDf.collect()
            indexMetadata.foreach(row => {
              val bloomFilterMetadata = row.getStruct(1)
              assertEquals("SIMPLE", bloomFilterMetadata.getString(0))
              assertEquals(expectedInstantTime, bloomFilterMetadata.getString(1))
            })

            // Pruning takes place only if query uses upper function on city
            checkAnswer(s"select id, rider from $tableName where upper(city) in ('sunnyvale', 'sg')")()
            checkAnswer(s"select id, rider from $tableName where lower(city) = 'sunny'")()
            checkAnswer(s"select id, rider from $tableName where upper(city) = 'SUNNYVALE'")(
              Seq("trip2", "rider-C")
            )
            // verify file pruning
            val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")
            val cityColumn = AttributeReference("city", StringType)()
            val upperCityExpr = Upper(cityColumn) // Apply the `upper` function to the city column
            val targetCityUpper = Literal.create("SUNNYVALE")
            val dataFilterUpperCityEquals = EqualTo(upperCityExpr, targetCityUpper)
            verifyFilePruning(opts, dataFilterUpperCityEquals, metaClient, isDataSkippingExpected = true)

            // drop index and recreate without upper() function
            spark.sql(s"drop index idx_bloom_$tableName on $tableName")
            spark.sql(s"create index idx_bloom_$tableName on $tableName using bloom_filters(city)")
            // Pruning takes place only if query uses no function on city
            checkAnswer(s"select id, rider from $tableName where city = 'sunnyvale'")(
              Seq("trip2", "rider-C")
            )
            metaClient = createMetaClient(spark, basePath)
            // verify file pruning
            val targetCity = Literal.create("sunnyvale")
            val dataFilterCityEquals = EqualTo(cityColumn, targetCity)
            verifyFilePruning(opts, dataFilterCityEquals, metaClient, isDataSkippingExpected = true)
            // validate IN query
            checkAnswer(s"select id, rider from $tableName where city in ('san_diego', 'sunnyvale')")(
              Seq("trip2", "rider-C"),
              Seq("trip5", "rider-A"),
              Seq("trip6", "rider-C")
            )
          }
        }
      }
    }
  }


  private def assertTableIdentifier(catalogTable: CatalogTable,
                                    expectedDatabaseName: String,
                                    expectedTableName: String): Unit = {
    assertResult(Some(expectedDatabaseName))(catalogTable.identifier.database)
    assertResult(expectedTableName)(catalogTable.identifier.table)
  }

  test("Test Expression Index Insert after Initialization") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val isPartitioned = true
        val tableName = generateTableName + s"_init_$tableType$isPartitioned"
        val partitionByClause = if (isPartitioned) "partitioned by(price)" else ""
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withCompactionConfigs(tableType) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  ts long,
               |  price int
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  preCombineField = 'ts'
               | )
               | $partitionByClause
               | location '$basePath'
       """.stripMargin)

          writeRecordsAndValidateExpressionIndex(tableName, basePath, isDelete = false, shouldCompact = false, shouldCluster = false, shouldRollback = false)
        }
      }
    }
  }

  test("Test Expression Index Rollback") {
    withTempDir { tmp =>
      Seq("cow", "mor").foreach { tableType =>
        val isPartitioned = true
        val tableName = generateTableName + s"_rollback_$tableType$isPartitioned"
        val partitionByClause = if (isPartitioned) "partitioned by(price)" else ""
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withCompactionConfigs(tableType) {
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  ts long,
               |  price int
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  preCombineField = 'ts',
               |  hoodie.metadata.index.partition.stats.enable = false
               | )
               | $partitionByClause
               | location '$basePath'
       """.stripMargin)

          writeRecordsAndValidateExpressionIndex(tableName, basePath, isDelete = false, shouldCompact = false, shouldCluster = false, shouldRollback = true)
          // Validate partition stat records after rollback do not contain entries from rolled back commit
          checkAnswer(s"select key, ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value from hudi_metadata('$tableName') " +
            s"where type=${MetadataPartitionType.PARTITION_STATS.getRecordType}")(
            Seq(getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "price=10", "ts"), "2020-09-26", "2020-09-26"),
            Seq(getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "price=100", "ts"), "2021-09-26", "2021-09-26"),
            Seq(getPartitionStatsIndexKey(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION_STAT_PREFIX, "price=1000", "ts"), "2022-09-26", "2022-09-26")
          )
        }
      }
    }
  }

  private def withCompactionConfigs[T](tableType: String)(f: => T): T = {
    val conf = if (tableType == "mor") {
      Map("hoodie.compact.inline" -> "true",
        "hoodie.compact.inline.max.delta.commits" -> "2")
    } else {
      Map("hoodie.compact.inline" -> "false")
    }
    withSQLConf(conf.toSeq: _*)(f)
  }

  /**
   * Write records to the table with the given operation type and do updates or deletes, and then validate expression index.
   */
  private def writeRecordsAndValidateExpressionIndex(tableName: String,
                                                     basePath: String,
                                                     isDelete: Boolean,
                                                     shouldCompact: Boolean,
                                                     shouldCluster: Boolean,
                                                     shouldRollback: Boolean): Unit = {
    // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2020-09-26
    spark.sql(s"insert into $tableName values(1, 'a1', 1601098924, 10)")
    // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2021-09-26
    spark.sql(s"insert into $tableName values(2, 'a2', 1632634924, 100)")
    // a record with from_unixtime(ts, 'yyyy-MM-dd') = 2022-09-26
    spark.sql(s"insert into $tableName values(3, 'a3', 1664170924, 1000)")
    // create expression index
    spark.sql(s"create index idx_datestr on $tableName using column_stats(ts) options(expr='from_unixtime', format='yyyy-MM-dd')")
    val metaClient = createMetaClient(spark, basePath)
    // verify file pruning with filter on from_unixtime(ts, 'yyyy-MM-dd') = 2020-09-26
    val opts = Map.apply(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true")
    val tableSchema: StructType =
      StructType(
        Seq(
          StructField("id", IntegerType),
          StructField("name", StringType),
          StructField("ts", LongType),
          StructField("price", IntegerType)
        )
      )
    val fromUnixTimeExpr = resolveExpr(spark, sparkAdapter.getExpressionFromColumn(functions.from_unixtime(functions.col("ts"), "yyyy-MM-dd")), tableSchema)
    val dataFilter = EqualTo(fromUnixTimeExpr, Literal.create("2020-09-26"))
    verifyFilePruning(opts, dataFilter, metaClient, isDataSkippingExpected = true)

    // do the operation
    if (isDelete) {
      spark.sql(s"delete from $tableName where id=1")
    } else {
      spark.sql(s"insert into $tableName values(4, 'a4', 1727329324, 10000)")
    }

    // validate the expression index
    val metadataSql = s"select ColumnStatsMetadata.minValue.member6.value, ColumnStatsMetadata.maxValue.member6.value, ColumnStatsMetadata.isDeleted from hudi_metadata('$tableName') where type=3"
    // validate the expression index
    checkAnswer(metadataSql)(
      Seq("2020-09-26", "2020-09-26", false),
      Seq("2021-09-26", "2021-09-26", false),
      Seq("2022-09-26", "2022-09-26", false),
      Seq("2024-09-26", "2024-09-26", false)
    )

    if (shouldRollback) {
      // rollback the operation
      val lastCompletedInstant = metaClient.reloadActiveTimeline().getCommitsTimeline.filterCompletedInstants().lastInstant()
      val configBuilder = getWriteConfigBuilder(Map.empty, metaClient.getBasePath.toString)
      configBuilder.withMetadataConfig(HoodieMetadataConfig.newBuilder()
        .withMetadataIndexColumnStats(false).build())
      val writeClient = new SparkRDDWriteClient(new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext)), configBuilder.build())
      writeClient.rollback(lastCompletedInstant.get().requestedTime)
      writeClient.close()
      // validate the expression index
      checkAnswer(metadataSql)(
        // the last commit is rolledback so no records for that
        Seq("2020-09-26", "2020-09-26", false),
        Seq("2021-09-26", "2021-09-26", false),
        Seq("2022-09-26", "2022-09-26", false)
      )
    }
  }

  test("testExpressionIndexUsingColumnStatsWithPartitionAndFilesFilter") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      val metadataOpts = Map(
        HoodieMetadataConfig.ENABLE.key -> "true",
        HoodieMetadataConfig.EXPRESSION_INDEX_ENABLE_PROP.key -> "true"
      )
      val opts = Map(
        "hoodie.insert.shuffle.parallelism" -> "4",
        "hoodie.upsert.shuffle.parallelism" -> "4",
        HoodieWriteConfig.TBL_NAME.key -> tableName,
        RECORDKEY_FIELD.key -> "c1",
        HoodieTableConfig.ORDERING_FIELDS.key -> "c1",
        PARTITIONPATH_FIELD.key() -> "c8",
        "hoodie.metadata.index.column.stats.enable" -> "false"
      )
      val sourceJSONTablePath = getClass.getClassLoader.getResource("index/colstats/input-table-json-partition-pruning").toString

      // NOTE: Schema here is provided for validation that the input date is in the appropriate format
      val sourceTableSchema: StructType = new StructType()
        .add("c1", IntegerType)
        .add("c2", StringType)
        .add("c3", DecimalType(9, 3))
        .add("c4", TimestampType)
        .add("c5", ShortType)
        .add("c6", DateType)
        .add("c7", BinaryType)
        .add("c8", ByteType)
      val inputDF = spark.read.schema(sourceTableSchema).json(sourceJSONTablePath)
      inputDF
        .sort("c1")
        .repartition(4, new Column("c1"))
        .write
        .format("hudi")
        .options(opts)
        .option(HoodieStorageConfig.PARQUET_MAX_FILE_SIZE.key, 10 * 1024)
        .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
        .mode(SaveMode.Overwrite)
        .save(basePath)
      // Create a expression index on column c6
      spark.sql(s"create table $tableName using hudi location '$basePath'")
      spark.sql(s"create index idx_datestr on $tableName using column_stats(c6) options(expr='year')")
      val metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
      assertTrue(metaClient.getIndexMetadata.isPresent)
      assertEquals(1, metaClient.getIndexMetadata.get.getIndexDefinitions.size())

      // check expression index records
      val metadataConfig = HoodieMetadataConfig.newBuilder()
        .fromProperties(toProperties(metadataOpts))
        .build()
      val expressionIndexSupport = new ExpressionIndexSupport(spark, null, metadataConfig, metaClient)
      val prunedPartitions = Set("9")
      var indexDf = expressionIndexSupport.loadExpressionIndexDataFrame("expr_index_idx_datestr", prunedPartitions, shouldReadInMemory = true)
      // check only one record returned corresponding to the pruned partition
      assertTrue(indexDf.count() == 1)
      // select fileName from indexDf
      val fileName = indexDf.select("fileName").collect().map(_.getString(0)).head
      val fsv = FileSystemViewManager.createInMemoryFileSystemView(new HoodieSparkEngineContext(spark.sparkContext), metaClient,
        HoodieMetadataConfig.newBuilder().enable(false).build())
      fsv.loadAllPartitions()
      val partitionPaths = fsv.getPartitionPaths
      val partitionToBaseFiles: java.util.Map[String, java.util.List[StoragePath]] = new java.util.HashMap[String, java.util.List[StoragePath]]
      // select file names for each partition from file system view
      partitionPaths.forEach(partitionPath =>
        partitionToBaseFiles.put(partitionPath.getName, fsv.getLatestBaseFiles(partitionPath.getName)
          .map[StoragePath](baseFile => baseFile.getStoragePath).collect(Collectors.toList[StoragePath]))
      )
      fsv.close()
      val expectedFileNames = partitionToBaseFiles.get(prunedPartitions.head).stream().map[String](baseFile => baseFile.getName).collect(Collectors.toSet[String])
      assertTrue(expectedFileNames.size() == 1)
      // verify the file names match
      assertTrue(expectedFileNames.contains(fileName))

      // check more records returned if no partition filter provided
      indexDf = expressionIndexSupport.loadExpressionIndexDataFrame("expr_index_idx_datestr", Set(), shouldReadInMemory = true)
      assertTrue(indexDf.count() > 1)
    }
  }

  test("testComputeCandidateFileNames") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      // in this test, we will create a table with inserts going to log file so that there is a file slice with only log file and no base file
      val metadataOpts = Map(
        HoodieMetadataConfig.ENABLE.key -> "true",
        HoodieMetadataConfig.EXPRESSION_INDEX_ENABLE_PROP.key -> "true"
      )
      val opts = Map(
        "hoodie.insert.shuffle.parallelism" -> "4",
        "hoodie.upsert.shuffle.parallelism" -> "4",
        HoodieWriteConfig.TBL_NAME.key -> tableName,
        TABLE_TYPE.key -> "MERGE_ON_READ",
        RECORDKEY_FIELD.key -> "c1",
        HoodieTableConfig.ORDERING_FIELDS.key -> "c1",
        PARTITIONPATH_FIELD.key() -> "c8",
        // setting IndexType to be INMEMORY to simulate Global Index nature
        HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.INMEMORY.name(),
        "hoodie.metadata.index.column.stats.enable" -> "false"
      )
      val sourceJSONTablePath = getClass.getClassLoader.getResource("index/colstats/input-table-json-partition-pruning").toString

      // NOTE: Schema here is provided for validation that the input date is in the appropriate format
      val sourceTableSchema: StructType = new StructType()
        .add("c1", IntegerType)
        .add("c2", StringType)
        .add("c3", DecimalType(9, 3))
        .add("c4", TimestampType)
        .add("c5", ShortType)
        .add("c6", DateType)
        .add("c7", BinaryType)
        .add("c8", ByteType)
      val inputDF = spark.read.schema(sourceTableSchema).json(sourceJSONTablePath)
      inputDF
        .sort("c1")
        .repartition(4, new Column("c1"))
        .write
        .format("hudi")
        .options(opts)
        .option(HoodieStorageConfig.PARQUET_MAX_FILE_SIZE.key, 10 * 1024)
        .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
        .mode(SaveMode.Overwrite)
        .save(basePath)
      // Create a expression index on column c6
      spark.sql(s"create table $tableName using hudi location '$basePath'")
      spark.sql(s"create index idx_datestr on $tableName using column_stats(c6) options(expr='year')")
      val metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assertTrue(metaClient.getTableConfig.getMetadataPartitions.contains("expr_index_idx_datestr"))
      assertTrue(metaClient.getIndexMetadata.isPresent)
      assertEquals(1, metaClient.getIndexMetadata.get.getIndexDefinitions.size())
      // check expression index records
      val metadataConfig = HoodieMetadataConfig.newBuilder()
        .fromProperties(toProperties(metadataOpts))
        .build()
      val fileIndex = new HoodieFileIndex(spark, metaClient, None,
        opts ++ metadataOpts ++ Map("path" -> basePath, DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true"), includeLogFiles = true)
      val expressionIndexSupport = new ExpressionIndexSupport(spark, null, metadataConfig, metaClient)
      val partitionFilter: Expression = EqualTo(AttributeReference("c8", IntegerType)(), Literal(9))
      val (isPruned, prunedPaths) = fileIndex.prunePartitionsAndGetFileSlices(Seq.empty, Seq(partitionFilter))
      assertTrue(isPruned)
      val prunedPartitionAndFileNames = expressionIndexSupport.getPrunedPartitionsAndFileNames(fileIndex, prunedPaths)
      assertTrue(prunedPartitionAndFileNames._1.size == 1) // partition
      assertTrue(prunedPartitionAndFileNames._2.size == 1) // log file
      assertTrue(FSUtils.isLogFile(prunedPartitionAndFileNames._2.head))

      val prunedPartitionAndFileNamesMap = expressionIndexSupport.getPrunedPartitionsAndFileNamesMap(prunedPaths, includeLogFiles = true)
      assertTrue(prunedPartitionAndFileNamesMap.keySet.size == 1) // partition
      assertTrue(prunedPartitionAndFileNamesMap.values.head.size == 1) // log file
      assertTrue(FSUtils.isLogFile(prunedPartitionAndFileNamesMap.values.head.head))
    }
  }

  test("testGetExpressionIndexRecordsUsingBloomFilter") {
    val metadataOpts = Map(
      HoodieMetadataConfig.ENABLE.key -> "true",
      HoodieMetadataConfig.EXPRESSION_INDEX_ENABLE_PROP.key -> "true"
    )
    val opts = Map(
      "hoodie.insert.shuffle.parallelism" -> "4",
      "hoodie.upsert.shuffle.parallelism" -> "4",
      HoodieWriteConfig.TBL_NAME.key -> "testGetExpressionIndexRecordsUsingBloomFilter",
      TABLE_TYPE.key -> "MERGE_ON_READ",
      RECORDKEY_FIELD.key -> "c1",
      HoodieTableConfig.ORDERING_FIELDS.key -> "c1",
      PARTITIONPATH_FIELD.key() -> "c8",
      // setting IndexType to be INMEMORY to simulate Global Index nature
      HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.INMEMORY.name()
    )
    val sourceJSONTablePath = getClass.getClassLoader.getResource("index/colstats/input-table-json-partition-pruning").toString

    // NOTE: Schema here is provided for validation that the input date is in the appropriate format
    val sourceTableSchema: StructType = new StructType()
      .add("c1", IntegerType)
      .add("c2", StringType)
      .add("c3", DecimalType(9, 3))
      .add("c4", TimestampType)
      .add("c5", ShortType)
      .add("c6", DateType)
      .add("c7", BinaryType)
      .add("c8", ByteType)
    var df = spark.read.schema(sourceTableSchema).json(sourceJSONTablePath)
    df = df.withColumn(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_PARTITION, lit("c/d"))
      .withColumn(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_RELATIVE_FILE_PATH, lit("c/d/123141ab-701b-4ba4-b60b-e6acd9e9103e-0_329-224134-258390_2131313124.parquet"))
      .withColumn(HoodieExpressionIndex.HOODIE_EXPRESSION_INDEX_FILE_SIZE, lit(100))
    val indexOptions = Map(
      HoodieExpressionIndex.BLOOM_FILTER_TYPE -> "DYNAMIC_V0",
      HoodieExpressionIndex.FALSE_POSITIVE_RATE -> "0.01",
      HoodieExpressionIndex.BLOOM_FILTER_NUM_ENTRIES -> "1000",
      HoodieExpressionIndex.DYNAMIC_BLOOM_MAX_ENTRIES -> "1000"
    )
    val mdtPartitionName = "expr_index_random"
    val bloomFilterRecords = SparkMetadataWriterUtils.getExpressionIndexRecordsUsingBloomFilter(df, "c5",
        HoodieStorageConfig.newBuilder().build(), "",
        HoodieIndexDefinition.newBuilder()
          .withIndexName(mdtPartitionName)
          .withIndexType(MetadataPartitionType.COLUMN_STATS.name())
          .withVersion(HoodieIndexVersion.getCurrentVersion(
            HoodieTableVersion.current(), mdtPartitionName))
          .withIndexOptions(JavaConverters.mapAsJavaMapConverter(indexOptions).asJava).build())
      .getExpressionIndexRecords
    // Since there is only one partition file pair there is only one bloom filter record
    assertEquals(1, bloomFilterRecords.count())
    assertFalse(bloomFilterRecords.isEmpty)
    val bloomFilter: HoodieMetadataBloomFilter = bloomFilterRecords.collectAsList().get(0).getData.asInstanceOf[HoodieMetadataPayload].getBloomFilterMetadata.get()
    assertTrue(bloomFilter.getType.equals("DYNAMIC_V0"))
  }

  /** The riders the query returns, and the number of files its scan read. */
  private def assertScan(tableName: String, predicate: String, expectedRiders: Seq[String], expectedFiles: Int): Unit = {
    val df = spark.sql(s"SELECT rider FROM $tableName WHERE $predicate")
    assertEquals(expectedRiders, df.collect().map(_.getString(0)).sorted.toSeq, predicate)
    val scannedFiles = df.queryExecution.executedPlan.collect { case scan: FileSourceScanExec => scan.metrics("numFiles").value }.sum
    assertEquals(expectedFiles, scannedFiles, predicate)
  }

  /** Asserts the partitions that the expression indexes keep for a predicate, before any file is pruned. */
  private def assertPrunedPartitions(tableName: String, predicate: String, expectedPartitions: Set[String]): Unit = {
    val filter = spark.sql(s"SELECT * FROM $tableName WHERE $predicate").queryExecution.analyzed
      .collectFirst { case f: Filter => f.condition }.get
    val metaClient = createMetaClient(spark, spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName)).location.toString)
    val opts = Map(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true", HoodieMetadataConfig.ENABLE.key -> "true",
      "path" -> metaClient.getBasePath.toString)
    val fileIndex = HoodieFileIndex(spark, metaClient, None, opts, includeLogFiles = true)
    val exprIndexSupport = new ExpressionIndexSupport(spark, fileIndex.schema, HoodieMetadataConfig.newBuilder.enable(true).build(), metaClient)
    val referencedColumns = HoodieFileIndex.collectReferencedColumns(spark, Seq(filter), fileIndex.schema)
    assertEquals(Some(expectedPartitions), exprIndexSupport.prunePartitions(fileIndex, Seq(filter), referencedColumns), predicate)
  }

  private def verifyFilePruning(opts: Map[String, String], dataFilter: Expression, metaClient: HoodieTableMetaClient,
                                isDataSkippingExpected: Boolean = false, isNoScanExpected: Boolean = false): Unit = {
    // with data skipping
    val commonOpts = opts + ("path" -> metaClient.getBasePath.toString)
    var fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts, includeLogFiles = true)
    try {
      val filteredPartitionDirectories = fileIndex.listFiles(Seq(), Seq(dataFilter))
      val filteredFilesCount = filteredPartitionDirectories.flatMap(s => s.files).size
      val latestDataFilesCount = getLatestDataFilesCount(metaClient = metaClient)
      if (isDataSkippingExpected) {
        assertTrue(filteredFilesCount < latestDataFilesCount)
        if (isNoScanExpected) {
          assertTrue(filteredFilesCount == 0)
        } else {
          assertTrue(filteredFilesCount > 0)
        }
      } else {
        assertTrue(filteredFilesCount == latestDataFilesCount)
      }

      // with no data skipping
      fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts + (DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "false"), includeLogFiles = true)
      val filesCountWithNoSkipping = fileIndex.listFiles(Seq.empty, Seq(dataFilter)).flatMap(s => s.files).size
      assertTrue(filesCountWithNoSkipping == latestDataFilesCount)
    } finally {
      fileIndex.close()
    }
  }

  private def verifyPartitionPruning(opts: Map[String, String], partitionFilter: Seq[Expression], dataFilter: Seq[Expression],
                                     metaClient: HoodieTableMetaClient, isDataSkippingExpected: Boolean = false, isNoScanExpected: Boolean = false): Unit = {
    // with data skipping
    val commonOpts = opts + ("path" -> metaClient.getBasePath.toString)
    var fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts, includeLogFiles = true)
    try {
      val (isPruned, filteredPartitionDirectoriesAndFileSlices) = fileIndex.prunePartitionsAndGetFileSlices(dataFilter, partitionFilter)
      if (isDataSkippingExpected) {
        assertTrue(isPruned)
      }
      val filteredFilesCount = filteredPartitionDirectoriesAndFileSlices
        .map(o => o._2)
        .flatMap(s => s.iterator)
        .map(f1 => {
          var totalLatestDataFiles = 0L
          totalLatestDataFiles = totalLatestDataFiles + (f1.getLogFiles.count() + (if (f1.getBaseFile.isPresent) 1 else 0))
          totalLatestDataFiles
        }).sum
      val latestDataFilesCount = getLatestDataFilesCount(metaClient = metaClient)
      if (isDataSkippingExpected) {
        assertTrue(filteredFilesCount < latestDataFilesCount)
        if (isNoScanExpected) {
          assertTrue(filteredFilesCount == 0)
        } else {
          assertTrue(filteredFilesCount > 0)
        }
      } else {
        assertTrue(filteredFilesCount == latestDataFilesCount)
      }

      // with no data skipping
      fileIndex = HoodieFileIndex(spark, metaClient, None, commonOpts + (DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "false"), includeLogFiles = true)
      val filesCountWithNoSkipping = fileIndex.prunePartitionsAndGetFileSlices(partitionFilter, dataFilter)._2
        .map(o => o._2)
        .flatMap(s => s.iterator)
        .map(f1 => {
          var totalLatestDataFiles = 0L
          totalLatestDataFiles = totalLatestDataFiles + (f1.getLogFiles.count() + (if (f1.getBaseFile.isPresent) 1 else 0))
          totalLatestDataFiles
        }).sum
      assertTrue(filesCountWithNoSkipping == latestDataFilesCount)
    } finally {
      fileIndex.close()
    }
  }

  private def getLatestDataFilesCount(includeLogFiles: Boolean = true, metaClient: HoodieTableMetaClient) = {
    var totalLatestDataFiles = 0L
    val fsView: HoodieTableFileSystemView = getTableFileSystemView(metaClient)
    try {
      fsView.getAllLatestFileSlicesBeforeOrOn(metaClient.getActiveTimeline.lastInstant().get().requestedTime)
        .values()
        .forEach(JFunction.toJavaConsumer[java.util.stream.Stream[FileSlice]]
          (slices => slices.forEach(JFunction.toJavaConsumer[FileSlice](
            slice => totalLatestDataFiles += (if (includeLogFiles) slice.getLogFiles.count() else 0)
              + (if (slice.getBaseFile.isPresent) 1 else 0)))))
    } finally {
      fsView.close()
    }
    totalLatestDataFiles
  }

  private def getTableFileSystemView(metaClient: HoodieTableMetaClient): HoodieTableFileSystemView = {
    val engineContext = new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext))
    val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).build()
    val metadataTable = new HoodieBackedTableMetadata(engineContext, metaClient.getStorage, metadataConfig, metaClient.getBasePath.toString)
    new HoodieTableFileSystemView(
      metadataTable,
      metaClient,
      metaClient.getActiveTimeline)
  }

  private def getWriteConfigBuilder(hudiOpts: Map[String, String], basePath: String): HoodieWriteConfig.Builder = {
    val props = TypedProperties.fromMap(JavaConverters.mapAsJavaMapConverter(hudiOpts).asJava)
    HoodieWriteConfig.newBuilder()
      .withProps(props)
      .withPath(basePath)
  }
}

