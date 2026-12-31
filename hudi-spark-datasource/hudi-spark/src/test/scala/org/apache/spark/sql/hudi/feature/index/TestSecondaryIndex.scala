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

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, HoodieSparkUtils}
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.common.config.{HoodieMetadataConfig, HoodieStorageConfig, RecordMergeMode}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.WriteOperationType
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.testutils.{HoodieTestDataGenerator, HoodieTestUtils}
import org.apache.hudi.common.testutils.HoodieTestDataGenerator.recordsToStrings
import org.apache.hudi.config.{HoodieClusteringConfig, HoodieCompactionConfig, HoodieWriteConfig}
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.metadata.{HoodieIndexVersion, HoodieTableMetadata, MetadataPartitionType, SecondaryIndexKeyUtils}
import org.apache.hudi.metadata.HoodieMetadataPayload.SECONDARY_INDEX_RECORD_KEY_SEPARATOR
import org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX
import org.apache.hudi.storage.StoragePath

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.hudi.common.{ExclusiveSuite, HoodieSparkSqlTestBase}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertNotNull, assertTrue}

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._

class TestSecondaryIndex extends HoodieSparkSqlTestBase with ExclusiveSuite {

  var instantTime: AtomicInteger = new AtomicInteger(1)
  val metadataOpts: Map[String, String] = Map(
    HoodieMetadataConfig.ENABLE.key -> "true",
    HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true"
  )
  val commonOpts: Map[String, String] = Map(
    "hoodie.insert.shuffle.parallelism" -> "4",
    "hoodie.upsert.shuffle.parallelism" -> "4",
    RECORDKEY_FIELD.key -> "_row_key",
    PARTITIONPATH_FIELD.key -> "partition_path",
    HoodieTableConfig.ORDERING_FIELDS.key -> "timestamp",
    HoodieClusteringConfig.INLINE_CLUSTERING.key -> "true",
    HoodieClusteringConfig.INLINE_CLUSTERING_MAX_COMMITS.key -> "4",
    HoodieCompactionConfig.INLINE_COMPACT.key() -> "true",
    HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key() -> "3",
    HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key() -> "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",
    DataSourceWriteOptions.RECORD_MERGE_MODE.key() -> RecordMergeMode.COMMIT_TIME_ORDERING.name()
  ) ++ metadataOpts

  override protected def beforeAll(): Unit = {
    spark.sql("set hoodie.write.lock.provider = org.apache.hudi.client.transaction.lock.InProcessLockProvider")
  }

  test("Test Create/Show/Drop Secondary Index with External Table") {
    withRDDPersistenceValidation {
      withTempDir { tmp =>
        Seq("cow", "mor").foreach { tableType =>
          val tableName = generateTableName
          val basePath = s"${tmp.getCanonicalPath}/$tableName"
          spark.sql(
            s"""
               |create table $tableName (
               |  id int,
               |  name string,
               |  price int,
               |  ts long
               |) using hudi
               | options (
               |  primaryKey ='id',
               |  type = '$tableType',
               |  preCombineField = 'ts',
               |  hoodie.metadata.enable = 'true',
               |  hoodie.metadata.record.index.enable = 'true',
               |  hoodie.metadata.index.secondary.enable = 'true',
               |  hoodie.datasource.write.payload.class = 'org.apache.hudi.common.model.OverwriteWithLatestAvroPayload'
               | )
               | partitioned by(ts)
               | location '$basePath'
         """.stripMargin)
          spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")

          spark.sql(s"""DROP TABLE if exists $tableName""")
          // Use the same base path as above
          spark.sql(
            s"""CREATE TABLE $tableName USING hudi options (
               |     hoodie.metadata.record.index.enable = 'true'
               | ) LOCATION '$basePath'""".stripMargin)

          spark.sql(s"insert into $tableName values(2, 'a2', 10, 1001)")
          spark.sql(s"insert into $tableName values(3, 'a3', 10, 1002)")
          checkAnswer(s"show indexes from default.$tableName")(
            Seq("column_stats", "column_stats", ""),
            Seq("partition_stats", "partition_stats", ""),
            Seq("record_index", "record_index", "")
          )

          // Secondary index cannot be created for two columns at once
          checkException(s"create index idx_name_price on $tableName (name,price)")(
            "Only one column can be indexed for functional or secondary index."
          )
          // Secondary index is created by default for non record key column when index type is not specified
          spark.sql(s"create index idx_name on $tableName (name)")
          checkAnswer(s"show indexes from default.$tableName")(
            Seq("column_stats", "column_stats", ""),
            Seq("partition_stats", "partition_stats", ""),
            Seq("secondary_index_idx_name", "secondary_index", "name"),
            Seq("record_index", "record_index", "")
          )

          spark.sql(s"create index idx_price on $tableName (price)")
          // Create an index with the occupied name
          checkException(s"create index idx_price on $tableName (price)")(
            "Index already exists: idx_price"
          )

          // Both indexes should be shown
          checkAnswer(s"show indexes from $tableName")(
            Seq("column_stats", "column_stats", ""),
            Seq("partition_stats", "partition_stats", ""),
            Seq("secondary_index_idx_name", "secondary_index", "name"),
            Seq("secondary_index_idx_price", "secondary_index", "price"),
            Seq("record_index", "record_index", "")
          )

          checkAnswer(s"drop index idx_name on $tableName")()
          // show index shows only one index after dropping
          checkAnswer(s"show indexes from $tableName")(
            Seq("column_stats", "column_stats", ""),
            Seq("partition_stats", "partition_stats", ""),
            Seq("secondary_index_idx_price", "secondary_index", "price"),
            Seq("record_index", "record_index", "")
          )

          // can not drop already dropped index
          checkException(s"drop index idx_name on $tableName")("Index does not exist: idx_name")
          // create index again
          spark.sql(s"create index idx_name on $tableName (name)")
          // drop index should work now
          checkAnswer(s"drop index idx_name on $tableName")()
          checkAnswer(s"show indexes from $tableName")(
            Seq("column_stats", "column_stats", ""),
            Seq("partition_stats", "partition_stats", ""),
            Seq("secondary_index_idx_price", "secondary_index", "price"),
            Seq("record_index", "record_index", "")
          )

          // Drop the second index and show index should show no index
          // Try a partial delete scenario where table config does not have the partition path
          val metaClient = HoodieTableMetaClient.builder()
            .setBasePath(basePath)
            .setConf(HoodieTestUtils.getDefaultStorageConf)
            .build()
          assertFalse(metaClient.getTableConfig.getRelativeIndexDefinitionPath.get().contains(metaClient.getBasePath))
          assertTrue(metaClient.getIndexDefinitionPath.contains(metaClient.getBasePath.toString))
          val indexDefinition = metaClient.getIndexMetadata.get().getIndexDefinitions.values().stream()
            .filter(indexDefn => indexDefn.getIndexType.equals(PARTITION_NAME_SECONDARY_INDEX)).findFirst().get()

          metaClient.getTableConfig.setMetadataPartitionState(metaClient, indexDefinition.getIndexName, false)
          checkAnswer(s"drop index idx_price on $tableName")()
          checkAnswer(s"show indexes from $tableName")(
            Seq("column_stats", "column_stats", ""),
            Seq("partition_stats", "partition_stats", ""),
            Seq("record_index", "record_index", "")
          )

          // Drop the record index and show index should show no index
          checkAnswer(s"drop index record_index on $tableName")()
          checkAnswer(s"drop index column_stats on $tableName")()
          checkAnswer(s"drop index partition_stats on $tableName")()
          checkAnswer(s"show indexes from $tableName")()

          checkException(s"drop index idx_price on $tableName")("Index does not exist: idx_price")

          checkExceptionContain(s"create index idx_price_1 on $tableName (field_not_exist)")(
            "Missing field field_not_exist"
          )
        }
      }
    }
  }

  /**
   * Test case to verify that secondary indexes are automatically dropped when a table is upgraded
   * from version 8 to the current table version. This test:
   * 1. Creates a table with version 8
   * 2. Creates secondary indexes on 'name' and 'price' columns
   * 3. Verifies the indexes are created successfully
   * 4. Upgrades the table to the current table version
   * 5. Verifies that the secondary indexes are retained
   * 6. Tests this behavior for both COW and MOR table types
   */
  test("Auto upgrade/downgrade drops secondary index") {
    def verifyIndexVersion(basePath: String, tblVersion: Int, idxVersion: Int): Unit = {
      // Verify the table version
      val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath)
        .setConf(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf())).build()
      assertEquals(metaClient.getTableConfig.getTableVersion.versionCode(), tblVersion)

      val indexDefs = metaClient.getIndexMetadata.get().getIndexDefinitions
      indexDefs.forEach((indexName, idxDef) => {
        if (indexName == "column_stats") {
          // The upgrade to version 10 rebuilds the column stats index
          assertEquals(if (tblVersion < 10) HoodieIndexVersion.V1 else HoodieIndexVersion.V2, idxDef.getVersion)
        } else if (indexName.startsWith("secondary_index_")) {
          assertEquals(idxDef.getVersion.versionCode(), idxVersion)
        }
      })
    }

    def verifyData(tableName: String, expectedData: Seq[Seq[Any]]): Unit = {
      // Verify data after insert
      checkAnswer(s"select id, name, price, ts from $tableName order by id")(expectedData: _*)
      checkAnswer(s"select id, name, price, ts from $tableName where name = 'a1'")(
        expectedData.head
      )
    }

    /**
     * Helper function to create and validate secondary indexes
     *
     * @param tableName    Name of the table
     * @param basePath     Base path of the table
     * @param tableVersion Expected table version
     * @param indexVersion Expected index version
     */
    def dropRecreateIdxAndValidate(tableName: String, basePath: String, tableVersion: Int, indexVersion: Int, dropRecreate: Boolean, expectedData: Seq[Seq[Any]]): Unit = {
      // Drop and recreate secondary indexes on name and price columns
      if (dropRecreate) {
        spark.sql(s"drop index idx_name on $tableName")
        spark.sql(s"drop index idx_price on $tableName")
      }

      spark.sql(s"create index idx_name on $tableName (name)")
      spark.sql(s"create index idx_price on $tableName (price)")
      // Both indexes should be shown
      checkAnswer(s"show indexes from $tableName")(
        Seq("column_stats", "column_stats", ""),
        Seq("secondary_index_idx_name", "secondary_index", "name"),
        Seq("secondary_index_idx_price", "secondary_index", "price"),
        Seq("record_index", "record_index", "")
      )
      verifyData(tableName, expectedData)
      verifyIndexVersion(basePath, tableVersion, indexVersion)
    }

    // Test for both Copy-on-Write (COW) and Merge-on-Read (MOR) table types
    Seq("cow", "mor").foreach { tableType =>
      withTempDir { tmp =>
        withRDDPersistenceValidation {
          val tableName = generateTableName
          val basePath = s"${tmp.getCanonicalPath}/$tableName"
          withSQLConf("hoodie.embed.timeline.server" -> "false",
            "hoodie.write.table.version" -> "8",
            "hoodie.spark.sql.insert.into.operation" -> "upsert") {

            // Create table with version 8
            spark.sql(
              s"""
                 |create table $tableName (
                 |  id int,
                 |  name string,
                 |  price int,
                 |  ts long
                 |) using hudi
                 | options (
                 |  primaryKey ='id',
                 |  type = '$tableType',
                 |  preCombineField = 'ts',
                 |  hoodie.metadata.enable = 'true',
                 |  hoodie.metadata.record.index.enable = 'true',
                 |  hoodie.metadata.index.column.stats.enable = 'true',
                 |  hoodie.metadata.index.secondary.enable = 'true',
                 |  hoodie.write.table.version = '8',
                 |  hoodie.datasource.write.payload.class = 'org.apache.hudi.common.model.OverwriteWithLatestAvroPayload'
                 | )
                 | location '$basePath'
         """.stripMargin)

            // Insert initial test data
            spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
            spark.sql(s"insert into $tableName values(2, 'a2', 20, 1000)")
            spark.sql(s"insert into $tableName values(3, 'a3', 30, 1000)")

            // Secondary index is created by default for non record key column when index type is not specified

            // Before we create any index/after upgrade/downgrade, by default we should only have indexes below.
            checkAnswer(s"show indexes from $tableName")(
              Seq("column_stats", "column_stats", ""),
              Seq("record_index", "record_index", "")
            )

            // Create and validate secondary indexes for version 8
            dropRecreateIdxAndValidate(tableName, basePath, 8, 1, dropRecreate = false, Seq(
              Seq(1, "a1", 10, 1000),
              Seq(2, "a2", 20, 1000),
              Seq(3, "a3", 30, 1000)
            ))

            val currentVersion = HoodieTableVersion.current().versionCode()
            // Upgrade table to current version and verify secondary indexes are retained
            withSparkSqlSessionConfig("hoodie.write.table.version" -> currentVersion.toString) {
              // Update a record to trigger version upgrade
              spark.sql(s"insert into $tableName values(1, 'a1', 11, 1001)")
              // Both indexes should be shown
              checkAnswer(s"show indexes from $tableName")(
                Seq("column_stats", "column_stats", ""),
                Seq("secondary_index_idx_name", "secondary_index", "name"),
                Seq("secondary_index_idx_price", "secondary_index", "price"),
                Seq("record_index", "record_index", "")
              )
              val expected = Seq(
                Seq(1, "a1", 11, 1001),
                Seq(2, "a2", 20, 1000),
                Seq(3, "a3", 30, 1000)
              )
              verifyData(tableName, expected)
              verifyIndexVersion(basePath, currentVersion, 1)

              // Verify that recreated secondary indexes use the current index version after upgrade
              dropRecreateIdxAndValidate(tableName, basePath, currentVersion, 2, dropRecreate = true, expected)
            }
          }
        }
      }
    }
  }

  // The secondary index takes its file group count from an entry size estimated from a sample of its keys, which matches,
  // without far overshooting, the bytes its entries take in the HFiles.
  test("Secondary index file groups follow the estimated entry size") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      val rows = 200000L
      val maxFileGroupBytes = 1024 * 1024L
      val growthFactor = HoodieMetadataConfig.RECORD_INDEX_GROWTH_FACTOR_PROP.defaultValue().toDouble
      spark.sql(
        s"""
           |create table $tableName (id string, city string, ts long) using hudi
           |tblproperties (
           |  primaryKey = 'id',
           |  orderingFields = 'ts',
           |  'hoodie.metadata.enable' = 'true',
           |  'hoodie.metadata.global.record.level.index.enable' = 'true'
           |)
           |location '$basePath'
           |""".stripMargin)
      spark.sql(
        s"""
           |insert into $tableName
           |select concat_ws('-', substr(h, 1, 8), substr(h, 9, 4), substr(h, 13, 4), substr(h, 17, 4), substr(h, 21, 12)),
           |  concat('city_', cast(id % 50 as string)), id
           |from (select id, sha2(cast(id as string), 256) as h from range($rows))
           |""".stripMargin)
      // 1MB file groups, so that the 200k entries spread over several; the HFile bloom filters, which take a few bytes
      // an entry in files this small, are left out so that the HFile sizes are those of the entries
      withSQLConf(
        HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key -> "1",
        HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key -> "1000",
        HoodieMetadataConfig.RECORD_INDEX_MAX_FILE_GROUP_SIZE_BYTES_PROP.key -> maxFileGroupBytes.toString,
        HoodieStorageConfig.HFILE_WITH_BLOOM_FILTER_ENABLED.key -> "false") {
        spark.sql(s"create index idx_city on $tableName (city)")
      }

      val metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(HoodieTestUtils.getDefaultStorageConf).build()
      val indexDir = new StoragePath(metaClient.getMetaPath, s"metadata/${PARTITION_NAME_SECONDARY_INDEX}_idx_city")
      val hfiles = metaClient.getStorage.listDirectEntries(indexDir).asScala.filter(f => FSUtils.isBaseFile(f.getPath))
      // the index is initialized in one commit, so each file group has one base file holding its share of the entries
      val actualEntrySize = hfiles.map(_.getLength).sum.toDouble / rows
      val fileGroups = hfiles.map(f => FSUtils.getFileId(f.getPath.getName)).distinct.size
      // the estimate is a whole number of bytes, so it can fall up to a byte short of an exact one
      val coveringFileGroups = (math.floor(actualEntrySize).toInt to (1.5 * actualEntrySize).toInt)
        .map(size => math.max(1L, (rows * growthFactor).toLong / (maxFileGroupBytes / size)).toInt).toSet
      assertTrue(coveringFileGroups.contains(fileGroups),
        s"$fileGroups file groups for entries of $actualEntrySize bytes, expected one of $coveringFileGroups")
    }
  }

  test("Test Secondary Index Creation With hudi_metadata TVF") {
    withTempDir {
      tmp => {
        val tableName = generateTableName
        val basePath = s"${tmp.getCanonicalPath}/$tableName"

        createTempTableAndInsert(tableName, basePath)

        // validate record_index created successfully
        val metadataDF = spark.sql(s"select key from hudi_metadata('$basePath') where type=5")
        assert(metadataDF.count() == 2)

        var metaClient = HoodieTableMetaClient.builder()
          .setBasePath(basePath)
          .setConf(HoodieTestUtils.getDefaultStorageConf)
          .build()
        assert(metaClient.getTableConfig.getMetadataPartitions.contains("record_index"))
        // create secondary index
        spark.sql(s"create index idx_city on $tableName (city)")
        metaClient = HoodieTableMetaClient.builder()
          .setBasePath(basePath)
          .setConf(HoodieTestUtils.getDefaultStorageConf)
          .build()
        assert(metaClient.getTableConfig.getMetadataPartitions.contains("secondary_index_idx_city"))
        assert(metaClient.getTableConfig.getMetadataPartitions.contains("record_index"))

        checkAnswer(s"select key, SecondaryIndexMetadata.isDeleted from hudi_metadata('$basePath') where type=7")(
          Seq(s"austin${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}e96c4396-3fad-413a-a942-4cb36106d720", false),
          Seq(s"san_francisco${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}334e26e9-8355-45cc-97c6-c31daf0df330", false)
        )
      }
    }
  }

  test("Test Secondary Index Creation Failure For Multiple Fields") {
    withTempDir {
      tmp => {
        val tableName = generateTableName
        val basePath = s"${tmp.getCanonicalPath}/$tableName"

        createTempTableAndInsert(tableName, basePath)

        // validate record_index created successfully
        val metadataDF = spark.sql(s"select key from hudi_metadata('$basePath') where type=5")
        assert(metadataDF.count() == 2)

        val metaClient = HoodieTableMetaClient.builder()
          .setBasePath(basePath)
          .setConf(HoodieTestUtils.getDefaultStorageConf)
          .build()
        assert(metaClient.getTableConfig.getMetadataPartitions.contains("record_index"))
        // create secondary index throws error when trying to create on multiple fields at a time
        checkException(sql = s"create index idx_city on $tableName (city,state)")(
          "Only one column can be indexed for functional or secondary index."
        )
      }
    }
  }

  test("Test Secondary Index With Updates Compaction Clustering Deletes") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      // Step 1: Initial Insertion of Records
      val dataGen = new HoodieTestDataGenerator()
      val hudiOpts: Map[String, String] = loadInitialBatchAndCreateSecondaryIndex(tableName, basePath, dataGen)

      // Verify initial state of secondary index
      val initialKeys = spark.sql(s"select _row_key from $tableName limit 5").collect().map(_.getString(0))
      validateSecondaryIndex(basePath, tableName, initialKeys)
      val initialRecordsCount = spark.sql(s"select _row_key from $tableName").count()

      // Step 3: Perform Update Operations on Subset of Records
      var updateRecords = recordsToStrings(dataGen.generateUniqueUpdates(getInstantTime, 10, HoodieTestDataGenerator.TRIP_FLATTENED_SCHEMA)).asScala
      var updateDf = spark.read.json(spark.sparkContext.parallelize(updateRecords.toSeq, 2))
      updateDf.write.format("hudi")
        .options(hudiOpts)
        .option(OPERATION.key, UPSERT_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      // Verify secondary index after updates
      var updateKeys = updateDf.select("_row_key").collect().map(_.getString(0))
      validateSecondaryIndex(basePath, tableName, updateKeys)

      // Step 4: Trigger Compaction with this update as the compaction frequency is set to 3 commits
      updateRecords = recordsToStrings(dataGen.generateUniqueUpdates(getInstantTime, 10, HoodieTestDataGenerator.TRIP_FLATTENED_SCHEMA)).asScala
      updateDf = spark.read.json(spark.sparkContext.parallelize(updateRecords.toSeq, 2))
      updateDf.write.format("hudi")
        .options(hudiOpts)
        .option(OPERATION.key, UPSERT_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      // Verify compaction
      var metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      assertTrue(metaClient.getActiveTimeline.getCommitTimeline.filterCompletedInstants.lastInstant.isPresent)
      // Verify secondary index after compaction
      updateKeys = updateDf.select("_row_key").collect().map(_.getString(0))
      validateSecondaryIndex(basePath, tableName, updateKeys)
      // Verify count of records
      assertEquals(initialRecordsCount, spark.sql(s"select _row_key from $tableName").count())

      // Step 5: Trigger Clustering with this update as the clustering frequency is set to 4 commits
      updateRecords = recordsToStrings(dataGen.generateUniqueUpdates(getInstantTime, 10, HoodieTestDataGenerator.TRIP_FLATTENED_SCHEMA)).asScala
      updateDf = spark.read.json(spark.sparkContext.parallelize(updateRecords.toSeq, 2))
      updateDf.write.format("hudi")
        .options(hudiOpts)
        .option(OPERATION.key, UPSERT_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      // Verify clustering
      metaClient = HoodieTableMetaClient.reload(metaClient)
      assertTrue(metaClient.getActiveTimeline.getCompletedReplaceTimeline.lastInstant.isPresent)
      // Verify secondary index after clustering
      updateKeys = updateDf.select("_row_key").collect().map(_.getString(0))
      validateSecondaryIndex(basePath, tableName, updateKeys)

      // Step 6: Perform Deletes on Records and Validate Secondary Index
      val deleteKeys = initialKeys.take(1) // pick a subset of keys to delete
      val deleteDf = spark.read.format("hudi").load(basePath).filter(s"_row_key in ('${deleteKeys.mkString("','")}')")
      deleteDf.write.format("hudi")
        .options(hudiOpts)
        .option(OPERATION.key, DELETE_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      // Verify secondary index for deletes
      validateSecondaryIndex(basePath, tableName, deleteKeys, hasDeleteKeys = true)
      // Verify for non deleted keys
      val nonDeletedKeys = initialKeys.diff(deleteKeys)
      validateSecondaryIndex(basePath, tableName, nonDeletedKeys)

      // Step 7: Final Update and Validation
      val finalUpdateRecords = recordsToStrings(dataGen.generateUniqueUpdates(getInstantTime, 10, HoodieTestDataGenerator.TRIP_FLATTENED_SCHEMA)).asScala
      val finalUpdateDf = spark.read.json(spark.sparkContext.parallelize(finalUpdateRecords.toSeq, 2))
      finalUpdateDf.write.format("hudi")
        .options(hudiOpts)
        .option(OPERATION.key, UPSERT_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      // Verify secondary index after final updates
      val finalUpdateKeys = finalUpdateDf.select("_row_key").collect().map(_.getString(0))
      validateSecondaryIndex(basePath, tableName, nonDeletedKeys)
      validateSecondaryIndex(basePath, tableName, finalUpdateKeys)
      dataGen.close()
    }
  }

  test("Test Secondary Index With Overwrite and Delete Partition") {
    withTempDir { tmp =>
      Seq(
        WriteOperationType.INSERT_OVERWRITE.value(),
        WriteOperationType.INSERT_OVERWRITE_TABLE.value(),
        WriteOperationType.DELETE_PARTITION.value()
      ).foreach { operationType =>
        val tableName = generateTableName
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        // Step 1: Initial Insertion of Records
        val dataGen = new HoodieTestDataGenerator()
        val hudiOpts: Map[String, String] = loadInitialBatchAndCreateSecondaryIndex(tableName, basePath, dataGen)

        // Verify initial state of secondary index
        val initialKeys = spark.sql(s"select _row_key from $tableName limit 5").collect().map(_.getString(0))
        validateSecondaryIndex(basePath, tableName, initialKeys)

        // Step 3: Perform Update Operations on Subset of Records
        val records = recordsToStrings(dataGen.generateUniqueUpdates(getInstantTime, 10, HoodieTestDataGenerator.TRIP_FLATTENED_SCHEMA)).asScala
        val df = spark.read.json(spark.sparkContext.parallelize(records.toSeq, 2))
        // Verify secondary index update fails
        checkException(() => df.write.format("hudi")
          .options(hudiOpts)
          .option(OPERATION.key, operationType)
          .mode(SaveMode.Append)
          .save(basePath))(
          "Can not perform operation " + WriteOperationType.fromValue(operationType) + " on secondary index")
        // drop secondary index and retry
        spark.sql(s"drop index idx_rider on $tableName")
        df.write.format("hudi")
          .options(hudiOpts)
          .option(HoodieMetadataConfig.SECONDARY_INDEX_ENABLE_PROP.key, "false")
          .option(OPERATION.key, operationType)
          .mode(SaveMode.Append)
          .save(basePath)
        dataGen.close()
      }
    }
  }

  test("Test Secondary Index With Time Travel Query") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      // Step 1: Initial Insertion of Records
      val dataGen = new HoodieTestDataGenerator()
      val numInserts = 5
      val hudiOpts: Map[String, String] = loadInitialBatchAndCreateSecondaryIndex(tableName, basePath, dataGen, numInserts)

      // Verify initial state of secondary index
      val initialKeys = spark.sql(s"select _row_key from $tableName limit 5").collect().map(_.getString(0))
      validateSecondaryIndex(basePath, tableName, initialKeys)

      // Step 3: Perform Update Operations on Subset of Records
      val updateRecords = recordsToStrings(dataGen.generateUniqueUpdates(getInstantTime, 1, HoodieTestDataGenerator.TRIP_FLATTENED_SCHEMA)).asScala
      val updateDf = spark.read.json(spark.sparkContext.parallelize(updateRecords.toSeq, 1))
      val updateKeys = updateDf.select("_row_key").collect().map(_.getString(0))
      val recordKeyToUpdate = updateKeys.head
      val initialSecondaryKey = spark.sql(
        s"SELECT key FROM hudi_metadata('$basePath') WHERE type=7 AND key LIKE '%$SECONDARY_INDEX_RECORD_KEY_SEPARATOR$recordKeyToUpdate'"
      ).collect().map(indexKey => SecondaryIndexKeyUtils.getSecondaryKeyFromSecondaryIndexKey(indexKey.getString(0))).head
      // update the record
      updateDf.write.format("hudi")
        .options(hudiOpts)
        .option(OPERATION.key, UPSERT_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      // Verify secondary index after updates
      validateSecondaryIndex(basePath, tableName, updateKeys)

      // Step 4: Perform Time Travel Query
      // get the first instant on the timeline
      val metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HoodieTestUtils.getDefaultStorageConf)
        .build()
      val firstInstant = metaClient.reloadActiveTimeline().filterCompletedInstants().firstInstant().get()
      // do a time travel query with data skipping enabled
      val readOpts = hudiOpts ++ Map(
        HoodieMetadataConfig.ENABLE.key -> "true",
        DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true"
      )
      val timeTravelDF = spark.read.format("hudi")
        .options(readOpts)
        .option("as.of.instant", firstInstant.requestedTime)
        .load(basePath)
      assertEquals(numInserts, timeTravelDF.count())
      // updated record should still show in time travel view
      assertEquals(1, timeTravelDF.where(s"_row_key = '$recordKeyToUpdate'").count())
      // rider field (secondary key) should point to previous value
      val secondaryKey = timeTravelDF.where(s"_row_key = '$recordKeyToUpdate'").select("rider").collect().head.getString(0)
      assertEquals(initialSecondaryKey, secondaryKey)

      // Perform Deletes on Records and Validate Secondary Index
      val deleteDf = spark.read.format("hudi").load(basePath).filter(s"_row_key in ('${updateKeys.mkString("','")}')")
      // Get fileId for the delete record
      val deleteFileId = FSUtils.getFileId(deleteDf.select("_hoodie_file_name").collect().head.getString(0))
      deleteDf.write.format("hudi")
        .options(hudiOpts)
        .option(OPERATION.key, DELETE_OPERATION_OPT_VAL)
        .mode(SaveMode.Append)
        .save(basePath)
      // Verify secondary index for deletes
      validateSecondaryIndex(basePath, tableName, updateKeys, hasDeleteKeys = true)
      // Corrupt the data file that was written for the delete key in the first instant.
      // We are doing it to guard against a scenario where time travel query unintentionally looks up secondary index,
      // according to which the data file is supposed to be skipped. Consider following scenario:
      // 1. A record is deleted that was inserted in the first instant.
      // 2. Secondary index gets updated and as per the latest snapshot of the index should not have the deleted record.
      // 3. A time travel query is performed with data skipping enabled.
      // 4. If it was to look up the secondary index, it would have skipped the data file, but the data file is still present.
      // 5. Time travel query should throw an exception in this case.
      val firstCommitMetadata = metaClient.reloadActiveTimeline().readCommitMetadataToAvro(firstInstant)
      val partitionToWriteStats = firstCommitMetadata.getPartitionToWriteStats.asScala.mapValues(_.asScala.toList)
      // Find the path for the given fileId
      val matchingPath: Option[String] = partitionToWriteStats.values.flatten
        .find(_.getFileId == deleteFileId)
        .map(_.getPath)
      assertTrue(matchingPath.isDefined)
      // Corrupt the data file
      val dataFile = new StoragePath(basePath, matchingPath.get)
      HoodieSparkSqlTestBase.replaceWithEmptyFile(metaClient.getStorage, dataFile)
      // Time travel query should now throw an exception
      checkExceptionContain(() => spark.read.format("hudi")
        .options(readOpts)
        .option("as.of.instant", firstInstant.requestedTime)
        .load(basePath).count())(s"${dataFile.toString} is not a Parquet file")

      dataGen.close()
    }
  }

  /**
   * Test secondary index with auto generation of record keys
   */
  test("Test Secondary Index With Auto Record Key Generation") {
    withTempDir { tmp =>
      val tableName = generateTableName + s"_si_auto_keygen"
      val basePath = s"${tmp.getCanonicalPath}/$tableName"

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
               |    type = 'mor',
               |    hoodie.metadata.enable = 'true',
               |    hoodie.enable.data.skipping = 'true',
               |    hoodie.metadata.record.index.enable = 'true',
               |    hoodie.datasource.write.payload.class = 'org.apache.hudi.common.model.OverwriteWithLatestAvroPayload'
               |)
               |PARTITIONED BY (state)
               |location '$basePath'
               |""".stripMargin)
          spark.sql(
            s"""
               |INSERT INTO $tableName(ts, id, rider, driver, fare, dateDefault, date, city, state) VALUES
               |  (1695414520,'trip2','rider-C','driver-M',27.70,'2024-11-30 01:30:40', '2024-11-30', 'sunnyvale','california'),
               |  (1699349649,'trip5','rider-A','driver-Q',3.32, '2019-11-30 01:30:40', '2019-11-30', 'san_diego','texas')
               |""".stripMargin)

          // create secondary index
          spark.sql(s"CREATE INDEX idx_city on $tableName (city)")
          // validate secondary index
          var expectedSecondaryKeys = spark.sql(s"SELECT _hoodie_record_key, city from $tableName")
            .collect().map(row => SecondaryIndexKeyUtils.constructSecondaryIndexKey(row.getString(1), row.getString(0)))
          var actualSecondaryKeys = spark.sql(s"SELECT key FROM hudi_metadata('$basePath') WHERE type=7 AND key LIKE '%$SECONDARY_INDEX_RECORD_KEY_SEPARATOR%'")
            .collect().map(indexKey => indexKey.getString(0))
          assertEquals(expectedSecondaryKeys.toSet, actualSecondaryKeys.toSet)

          // update record
          spark.sql(s"UPDATE $tableName SET city = 'san_francisco' WHERE rider = 'rider-C'")
          // validate secondary index
          expectedSecondaryKeys = spark.sql(s"SELECT _hoodie_record_key, city from $tableName")
            .collect().map(row => SecondaryIndexKeyUtils.constructSecondaryIndexKey(row.getString(1), row.getString(0)))
          actualSecondaryKeys = spark.sql(s"SELECT key FROM hudi_metadata('$basePath') WHERE type=7 AND key LIKE '%$SECONDARY_INDEX_RECORD_KEY_SEPARATOR%'")
            .collect().map(indexKey => indexKey.getString(0))
          assertEquals(expectedSecondaryKeys.toSet, actualSecondaryKeys.toSet)
        }
      }
    }
  }

  private def loadInitialBatchAndCreateSecondaryIndex(tableName: String, basePath: String, dataGen: HoodieTestDataGenerator, numInserts: Integer = 50) = {
    val initialRecords = recordsToStrings(dataGen.generateInserts(getInstantTime, numInserts, true)).asScala
    val initialDf = spark.read.json(spark.sparkContext.parallelize(initialRecords.toSeq, 2))
    val hudiOpts = commonOpts ++ Map(
      TABLE_TYPE.key -> "MERGE_ON_READ",
      HoodieWriteConfig.TBL_NAME.key -> tableName)
    initialDf.write.format("hudi")
      .options(hudiOpts)
      .option(OPERATION.key, INSERT_OPERATION_OPT_VAL)
      .mode(SaveMode.Overwrite)
      .save(basePath)

    // Step 2: Create table and secondary index on 'rider' column
    spark.sql(s"CREATE TABLE $tableName USING hudi LOCATION '$basePath'")
    spark.sql(s"create index idx_rider on $tableName (rider)")
    hudiOpts
  }

  private def validateSecondaryIndex(basePath: String, tableName: String, recordKeys: Array[String], hasDeleteKeys: Boolean = false): Unit = {
    // Check secondary index metadata for the selected keys
    recordKeys.foreach { key =>
      val secondaryKeys = spark.sql(
        s"SELECT key FROM hudi_metadata('$basePath') WHERE type=7 AND key LIKE '%$SECONDARY_INDEX_RECORD_KEY_SEPARATOR$key'"
      ).collect().map(indexKey => SecondaryIndexKeyUtils.getSecondaryKeyFromSecondaryIndexKey(indexKey.getString(0)))

      // Ensure secondary keys are correctly present or deleted
      if (hasDeleteKeys) {
        assertTrue(secondaryKeys.isEmpty)
      } else {
        assertTrue(secondaryKeys.nonEmpty, s"Secondary index entry missing for key: $key")
        secondaryKeys.foreach { secKey =>
          assert(
            spark.sql(s"SELECT _row_key FROM $tableName WHERE _row_key = '$key'").count() > 0,
            s"Record key '$key' with secondary key '$secKey' should be present in the data but is missing"
          )
        }
      }
    }
  }

  private def getInstantTime: String = {
    String.format("%03d", new Integer(instantTime.incrementAndGet()))
  }

  private def validateFieldType(basePath: String, fieldName: String, expectedType: String): Unit = {
    val metaClient = HoodieTableMetaClient.builder()
      .setBasePath(basePath)
      .setConf(HoodieTestUtils.getDefaultStorageConf)
      .build()
    val schemaResolver = new TableSchemaResolver(metaClient)
    val tableSchema = schemaResolver.getTableSchema(false)
    val field = tableSchema.getField(fieldName)
    assertTrue(field.isPresent, s"$fieldName field should exist in table schema")
    val fieldType = field.get().schema()
    assertTrue(
      fieldType.toString.contains(expectedType),
      s"$fieldName field should be of type $expectedType, but got: ${fieldType.toString}"
    )
  }

  private def createTempTableAndInsert(tableName: String, basePath: String) = {
    spark.sql(
      s"""
         |create table $tableName (
         |  ts bigint,
         |  id string,
         |  rider string,
         |  driver string,
         |  fare int,
         |  city string,
         |  state string
         |) using hudi
         | options (
         |  primaryKey ='id',
         |  type = 'mor',
         |  preCombineField = 'ts',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.record.index.enable = 'true',
         |  hoodie.metadata.index.secondary.enable = 'true',
         |  hoodie.datasource.write.recordkey.field = 'id',
         |  hoodie.datasource.write.payload.class = "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload"
         | )
         | partitioned by(state)
         | location '$basePath'
       """.stripMargin)
    spark.sql(
      s"""
         | insert into $tableName
         | values
         | (1695159649087, '334e26e9-8355-45cc-97c6-c31daf0df330', 'rider-A', 'driver-K', 19, 'san_francisco', 'california'),
         | (1695091554787, 'e96c4396-3fad-413a-a942-4cb36106d720', 'rider-B', 'driver-M', 27, 'austin', 'texas')
         | """.stripMargin
    )
  }

  /**
   * Test secondary index with nullable columns covering comprehensive scenarios for both COW and MOR:
   * - Initial creation with null values
   * - Delete by record key, read by data column
   * - Update data column (null to non-null, non-null to null, null to null)
   * - Insert data column (null/non-null)
   * - Validate data at each step
   * - Verify null value indexing behavior (new in HUDI-9543)
   * - Test delete records in log files having null secondary keys
   * - Test index reinitialization filtering delete records
   */
  test("Test Secondary Index With Nullable Columns") {
    Seq("cow", "mor").foreach { tableType =>
      testSecondaryIndexWithNullableColumns(tableType)
    }
  }

  /**
   * Helper method to test secondary index with nullable columns for both COW and MOR table types
   */
  private def testSecondaryIndexWithNullableColumns(tableType: String): Unit = {
    withSparkSqlSessionConfig(
      HoodieWriteConfig.WRITE_TABLE_VERSION.key() -> "9",
      "hoodie.embed.timeline.server" -> "false",
      "hoodie.parquet.small.file.limit" -> "0") {
      withTempDir { tmp =>
        val tableName = generateTableName + s"_nullable_${tableType}"
        val basePath = s"${tmp.getCanonicalPath}/$tableName"

        // Create table with nullable column
        spark.sql(
          s"""
             |CREATE TABLE $tableName (
             |  id INT,
             |  name STRING,
             |  description STRING,
             |  ts LONG
             |) USING HUDI
             |options(
             |  primaryKey = 'id',
             |  type = '$tableType',
             |  preCombineField = 'ts',
             |  hoodie.metadata.enable = 'true',
             |  hoodie.metadata.record.index.enable = 'true',
             |  hoodie.metadata.index.secondary.enable = 'true',
             |  hoodie.datasource.write.payload.class = 'org.apache.hudi.common.model.OverwriteWithLatestAvroPayload'
             |)
             |location '$basePath'
             |""".stripMargin)

        // Step 1: Initial Insertion with null values
        spark.sql(
          s"""
             |INSERT INTO $tableName VALUES
             |  (1, 'record1', 'description1', 1000),
             |  (2, 'record2', NULL, 1001),
             |  (3, 'record3', 'description3', 1002),
             |  (4, 'record4', NULL, 1003)
             |""".stripMargin)

        // Verify initial data
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", "description1", 1000),
          Seq(2, "record2", null, 1001),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", null, 1003)
        )

        // Create secondary index on nullable column
        spark.sql(s"CREATE INDEX idx_description ON $tableName (description)")

        // Verify index is created
        checkAnswer(s"SHOW INDEXES FROM $tableName")(
          Seq("column_stats", "column_stats", ""),
          Seq("secondary_index_idx_description", "secondary_index", "description"),
          Seq("record_index", "record_index", "")
        )

        // Validate initial secondary index entries
        validateSecondaryIndexEntries(basePath, tableName)

        // Verify null entries are indexed (new behavior)
        val initialIndexEntries = getSecondaryIndexEntriesDirectly(basePath)
        assertEquals(4, initialIndexEntries.length, "Should have 4 secondary index entries including nulls")
        val nullEntries = initialIndexEntries.filter(_.contains(s"${SecondaryIndexKeyUtils.NULL_CHAR}${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}"))
        assertEquals(2, nullEntries.length, "Should have 2 null secondary index entries")

        // Test initial queries using secondary index
        // TODO [HUDI-9549] predicate of is null / not null will not leverage index lookup as of today
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NULL ORDER BY id")(
          Seq(2, "record2", null, 1001),
          Seq(4, "record4", null, 1003)
        )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NOT NULL ORDER BY id")(
          Seq(1, "record1", "description1", 1000),
          Seq(3, "record3", "description3", 1002)
        )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description = 'description1'")(
          Seq(1, "record1", "description1", 1000)
        )

        // Step 2: Delete by record key whose secondary index is null and validate secondary index
        spark.sql(s"DELETE FROM $tableName WHERE id = 2")

        // Verify data after delete
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", "description1", 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", null, 1003)
        )

        // Validate secondary index after delete
        validateSecondaryIndexEntries(basePath, tableName)

        // Test queries after delete
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NULL ORDER BY id")(
          Seq(4, "record4", null, 1003)
        )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NOT NULL ORDER BY id")(
          Seq(1, "record1", "description1", 1000),
          Seq(3, "record3", "description3", 1002)
        )

        // Step 3: Update null to non-null
        spark.sql(s"UPDATE $tableName SET description = 'updated_description' WHERE id = 4")

        // Verify data after null to non-null update
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", "description1", 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003)
        )

        // Validate secondary index after null to non-null update
        validateSecondaryIndexEntries(basePath, tableName)

        // Test queries after null to non-null update
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NULL ORDER BY id")(
          // Should return empty result
        )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NOT NULL ORDER BY id")(
          Seq(1, "record1", "description1", 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003)
        )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description = 'updated_description'")(
          Seq(4, "record4", "updated_description", 1003)
        )

        // Step 4: Update non-null to null
        spark.sql(s"UPDATE $tableName SET description = NULL WHERE id = 1")

        // Verify data after non-null to null update
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", null, 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003)
        )

        // Validate secondary index after non-null to null update
        validateSecondaryIndexEntries(basePath, tableName)

        // Test queries after non-null to null update
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NULL ORDER BY id")(
          Seq(1, "record1", null, 1000)
        )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NOT NULL ORDER BY id")(
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003)
        )

        // Step 5: Update null to null (should be no-op but validate)
        spark.sql(s"UPDATE $tableName SET description = NULL WHERE id = 1")

        // Verify data after null to null update (should remain same)
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", null, 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003)
        )

        // Validate secondary index after null to null update
        validateSecondaryIndexEntries(basePath, tableName)

        // Step 6: Insert new record with null description
        spark.sql(s"INSERT INTO $tableName VALUES (5, 'record5', NULL, 1004)")

        // Verify data after inserting null
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", null, 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003),
          Seq(5, "record5", null, 1004)
        )

        // Validate secondary index after inserting null
        validateSecondaryIndexEntries(basePath, tableName)

        // Test queries after inserting null
        // TODO [HUDI-9549]
        // checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NULL ORDER BY id")(
        //   Seq(1, "record1", null, 1000),
        //   Seq(5, "record5", null, 1004)
        // )

        // Step 7: Insert new record with non-null description
        spark.sql(s"INSERT INTO $tableName VALUES (6, 'record6', 'new_description', 1005)")

        // Verify data after inserting non-null
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", null, 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003),
          Seq(5, "record5", null, 1004),
          Seq(6, "record6", "new_description", 1005)
        )

        // Validate secondary index after inserting non-null
        validateSecondaryIndexEntries(basePath, tableName)

        // Final comprehensive test queries
        // TODO [HUDI-9549]
        // checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NULL ORDER BY id")(
        //   Seq(1, "record1", null, 1000),
        //   Seq(5, "record5", null, 1004)
        // )
        // checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description IS NOT NULL ORDER BY id")(
        //   Seq(3, "record3", "description3", 1002),
        //   Seq(4, "record4", "updated_description", 1003),
        //   Seq(6, "record6", "new_description", 1005)
        // )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description = 'new_description'")(
          Seq(6, "record6", "new_description", 1005)
        )

        checkAnswer(s"SELECT id, name, description, ts FROM $tableName WHERE description = 'description3'")(
          Seq(3, "record3", "description3", 1002)
        )

        // Test index reinitialization behavior
        // Drop and recreate index to test initialization from file slices
        spark.sql(s"DROP INDEX idx_description ON $tableName")
        spark.sql(s"CREATE INDEX idx_description ON $tableName (description)")
        checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
          Seq(1, "record1", null, 1000),
          Seq(3, "record3", "description3", 1002),
          Seq(4, "record4", "updated_description", 1003),
          Seq(5, "record5", null, 1004),
          Seq(6, "record6", "new_description", 1005)
        )
        validateSecondaryIndexEntries(basePath, tableName)

        // Additional MOR specific validations
        if (tableType == "mor") {

          // Step 8: Test delete record behavior in log files (MOR specific)
          // Delete records in log files will have null secondary key even if the original record had a non-null value.
          // This is important because the delete record only contains the record key, not the full record data

          // First, test deleting a record with null secondary key
          spark.sql(s"DELETE FROM $tableName WHERE id = 5")
          checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
            Seq(1, "record1", null, 1000),
            Seq(3, "record3", "description3", 1002),
            Seq(4, "record4", "updated_description", 1003),
            Seq(6, "record6", "new_description", 1005)
          )
          validateSecondaryIndexEntries(basePath, tableName)

          // Now test deleting a record with non-null secondary key
          spark.sql(s"DELETE FROM $tableName WHERE id = 3")
          checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
            Seq(1, "record1", null, 1000),
            Seq(4, "record4", "updated_description", 1003),
            Seq(6, "record6", "new_description", 1005)
          )
          validateSecondaryIndexEntries(basePath, tableName)

          // Insert a new record with the same secondary key as a deleted record to test behavior
          spark.sql(s"INSERT INTO $tableName VALUES (7, 'record7', 'description3', 1006)")
          checkAnswer(s"SELECT id, name, description, ts FROM $tableName ORDER BY id")(
            Seq(1, "record1", null, 1000),
            Seq(4, "record4", "updated_description", 1003),
            Seq(6, "record6", "new_description", 1005),
            Seq(7, "record7", "description3", 1006)
          )
          // Test compaction behavior
          spark.sql(s"CALL run_compaction(table => '$tableName', op => 'schedule')")
          spark.sql(s"CALL run_compaction(table => '$tableName', op => 'run')")

          validateSecondaryIndexEntries(basePath, tableName)
        }
      }
    }
  }

  /**
   * Helper method to validate secondary index entries in metadata
   */
  private def validateSecondaryIndexEntries(basePath: String, tableName: String): Unit = {
    val expectedSecondaryKeys = spark.sql(s"SELECT _hoodie_record_key, description FROM $tableName")
      .collect().map(row => {
        val recordKey = row.getString(0)
        val description = if (row.isNullAt(1)) null else row.getString(1)
        SecondaryIndexKeyUtils.constructSecondaryIndexKey(description, recordKey)
      })
    val actualSecondaryKeys = spark.sql(s"SELECT key FROM hudi_metadata('$basePath') WHERE type=7 AND key LIKE '%$SECONDARY_INDEX_RECORD_KEY_SEPARATOR%'")
      .collect().map(indexKey => indexKey.getString(0))

    assertEquals(expectedSecondaryKeys.toSet, actualSecondaryKeys.toSet,
      s"Secondary index entries mismatch for table $tableName")
  }

  /**
   * Helper method to get secondary index entries directly for inspection
   */
  private def getSecondaryIndexEntriesDirectly(basePath: String): Array[String] = {
    spark.sql(s"SELECT key FROM hudi_metadata('$basePath') WHERE type=7")
      .collect()
      .map(_.getString(0))
      .filter(_.contains(SECONDARY_INDEX_RECORD_KEY_SEPARATOR))
  }

  test("Test Secondary Index with Schema Evolution - Column Type Change Should Fail") {
    import spark.implicits._
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"

      // Helper function to validate schema evolution exception
      def validateSchemaEvolutionException(exception: Exception, columnName: String, indexName: String): Unit = {
        assertTrue(
          exception.getMessage.contains("Failed upsert schema compatibility check") ||
            exception.getMessage.contains(s"Column '$columnName' has secondary index '$indexName'") ||
            (exception.getCause != null &&
              exception.getCause.getMessage.contains(s"Column '$columnName' has secondary index '$indexName' and cannot evolve")),
          s"Got unexpected exception message: ${exception.getMessage}"
        )
      }

      // Create table with initial schema where quantity1 and quantity2 are int
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  quantity1 int,
           |  quantity2 int,
           |  ts long
           |) using hudi
           | options (
           |  primaryKey ='id',
           |  type = 'cow',
           |  preCombineField = 'ts',
           |  hoodie.metadata.enable = 'true',
           |  hoodie.metadata.record.index.enable = 'true'
           | )
           | location '$basePath'
   """.stripMargin)

      // Insert initial data with integer quantities
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 100, 1000)")
      spark.sql(s"insert into $tableName values(2, 'a2', 20, 200, 1001)")

      // Create secondary indexes on both quantity columns
      spark.sql(s"create index idx_quantity1 on $tableName (quantity1)")
      spark.sql(s"create index idx_quantity2 on $tableName (quantity2)")
      withSQLConf("hoodie.schema.on.read.enable" -> "true") {

        // Verify indexes exist
        checkAnswer(s"show indexes from default.$tableName")(
          Seq("column_stats", "column_stats", ""),
          Seq("record_index", "record_index", ""),
          Seq("secondary_index_idx_quantity1", "secondary_index", "quantity1"),
          Seq("secondary_index_idx_quantity2", "secondary_index", "quantity2")
        )

        // Validate that both quantity fields are initially int type
        validateFieldType(basePath, "quantity1", "int")
        validateFieldType(basePath, "quantity2", "int")

        // Try SQL ALTER on quantity2 - should fail because of secondary index
        val caughtAlterException = intercept[Exception] {
          spark.sql(s"ALTER TABLE $tableName ALTER COLUMN quantity2 TYPE double")
        }
        validateSchemaEvolutionException(caughtAlterException, "quantity2", "secondary_index_idx_quantity2")
        // The column drop config skips the checks of the write path, but not this one
        withSQLConf(HoodieWriteConfig.SCHEMA_ALLOW_AUTO_EVOLUTION_COLUMN_DROP.key -> "true") {
          val caughtAlterWithColumnDropException = intercept[Exception] {
            spark.sql(s"ALTER TABLE $tableName ALTER COLUMN quantity2 TYPE double")
          }
          validateSchemaEvolutionException(caughtAlterWithColumnDropException, "quantity2", "secondary_index_idx_quantity2")
        }
        // Renaming or dropping the column would leave the index on a column that no longer exists
        Seq(s"ALTER TABLE $tableName RENAME COLUMN quantity2 TO quantity3", s"ALTER TABLE $tableName DROP COLUMN quantity2").foreach { ddl =>
          checkExceptionContain(ddl)("Column 'quantity2' has secondary index 'secondary_index_idx_quantity2' and cannot be renamed or dropped")
        }
        // The check runs before the ALTER starts its commit, so the rejected ALTERs leave no instant behind
        val timeline = HoodieTableMetaClient.builder()
          .setBasePath(basePath)
          .setConf(HoodieTestUtils.getDefaultStorageConf)
          .build()
          .getActiveTimeline
        assertTrue(timeline.filterInflightsAndRequested().empty(),
          s"Pending instants after the rejected ALTERs: ${timeline.filterInflightsAndRequested().getInstants}")

        // Try data source write evolution on quantity1 - should fail because of secondary index
        val caughtDSWriteException = intercept[Exception] {
          val evolvedData = Seq(
            (3, "a3", 30.5, 300, 1002L) // Note: quantity1 is now double (30.5) instead of int
          ).toDF("id", "name", "quantity1", "quantity2", "ts")

          evolvedData.write
            .format("hudi")
            .option("hoodie.table.name", tableName)
            .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
            .option("hoodie.datasource.write.recordkey.field", "id")
            .option(HoodieTableConfig.ORDERING_FIELDS.key(), "ts")
            .option("hoodie.datasource.write.operation", "upsert")
            .option("hoodie.schema.on.read.enable", "true")
            .mode("append")
            .save(basePath)
        }
        validateSchemaEvolutionException(caughtDSWriteException, "quantity1", "secondary_index_idx_quantity1")

        // Verify that the original data is still intact
        checkAnswer(s"SELECT id, name, quantity1, quantity2, ts FROM $tableName ORDER BY id")(
          Seq(1, "a1", 10, 100, 1000),
          Seq(2, "a2", 20, 200, 1001)
        )
      }
    }
  }

  test("Test Create Secondary Index after Savepoint Restore") {
    withTempDir { tmp =>
      Seq(false, true).foreach { withPendingClean =>
        val tableName = generateTableName
        val basePath = s"${tmp.getCanonicalPath}/$tableName"
        withSQLConf("hoodie.clean.automatic" -> "false") {
          spark.sql(
            s"""
               |create table $tableName (
               |  id string,
               |  city string,
               |  ts bigint,
               |  p string
               |) using hudi
               | partitioned by (p)
               | tblproperties (
               |  type = 'cow',
               |  primaryKey = 'id',
               |  preCombineField = 'ts',
               |  'hoodie.metadata.global.record.level.index.enable' = 'true'
               | )
               | location '$basePath'
             """.stripMargin)

          spark.sql(s"insert into $tableName values ('a', 'oslo', 1, 'x'), ('b', 'rome', 1, 'y')")
          spark.sql(s"update $tableName set ts = 2 where id = 'a'")

          val metaClient = HoodieTableMetaClient.builder()
            .setBasePath(basePath)
            .setConf(HoodieTestUtils.getDefaultStorageConf)
            .build()

          if (withPendingClean) {
            spark.sql(s"update $tableName set ts = 3 where id = 'a'")
            spark.sql(s"call run_clean(table => '$tableName', retain_commits => 1)")
            // Remove the completed clean instant to simulate a clean job killed before completion.
            val completedCleans = metaClient.reloadActiveTimeline().getCleanerTimeline
              .filterCompletedInstants().getInstants.asScala
            assertTrue(completedCleans.nonEmpty)
            completedCleans.foreach(metaClient.getActiveTimeline.deleteInstantFileIfExists)
            spark.sql(s"update $tableName set ts = 4 where id = 'b'")
          }

          val savepointCommit = metaClient.reloadActiveTimeline().getCommitsTimeline
            .filterCompletedInstants().lastInstant().get().requestedTime()
          spark.sql(s"call create_savepoint(table => '$tableName', commit_time => '$savepointCommit')")
          spark.sql(s"update $tableName set city = 'lima' where id = 'b'")
          spark.sql(s"call rollback_to_savepoint(table => '$tableName', instant_time => '$savepointCommit')")

          if (withPendingClean) {
            spark.sql(s"insert into $tableName values ('c', 'kyiv', 5, 'z')")
          }

          val mdtMetaClient = HoodieTableMetaClient.builder()
            .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(basePath))
            .setConf(HoodieTestUtils.getDefaultStorageConf)
            .build()
          val mdtRestoresBeforeIndex = mdtMetaClient.reloadActiveTimeline()
            .getRestoreTimeline.filterCompletedInstants().countInstants()
          assertEquals(1, mdtRestoresBeforeIndex)

          spark.sql(s"create index idx_city on $tableName (city)")

          // Catch-up must not replay the already-applied restore into the metadata table.
          assertEquals(mdtRestoresBeforeIndex,
            mdtMetaClient.reloadActiveTimeline().getRestoreTimeline.filterCompletedInstants().countInstants())

          metaClient.reloadTableConfig()
          val completedPartitions = metaClient.getTableConfig.getMetadataPartitions
          assertTrue(completedPartitions.contains("secondary_index_idx_city"))
          assertTrue(completedPartitions.contains(MetadataPartitionType.PARTITION_STATS.getPartitionPath))

          val expectedKeys = if (withPendingClean) {
            Set(
              s"oslo${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}a",
              s"rome${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}b",
              s"kyiv${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}c")
          } else {
            Set(
              s"oslo${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}a",
              s"rome${SECONDARY_INDEX_RECORD_KEY_SEPARATOR}b")
          }
          val actualKeys = spark.sql(s"select key from hudi_metadata('$basePath') where type = 7")
            .collect().map(_.getString(0)).toSet
          assertEquals(expectedKeys, actualKeys)

          val expectedRows = if (withPendingClean) {
            Seq(("a", "oslo"), ("b", "rome"), ("c", "kyiv"))
          } else {
            Seq(("a", "oslo"), ("b", "rome"))
          }
          Seq("true", "false").foreach { metadataEnabled =>
            val rows = spark.read.format("hudi")
              .option(HoodieMetadataConfig.ENABLE.key, metadataEnabled)
              .option(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key, "false")
              .load(basePath)
              .collect()
              .map(r => (r.getAs[String]("id"), r.getAs[String]("city")))
              .sortBy(_._1)
              .toSeq
            assertEquals(expectedRows, rows, s"Mismatch with hoodie.metadata.enable=$metadataEnabled")
          }

          withSQLConf(DataSourceReadOptions.ENABLE_DATA_SKIPPING.key -> "true") {
            checkAnswer(s"select id, city from $tableName where city = 'rome'")(Seq("b", "rome"))
            if (withPendingClean) {
              checkAnswer(s"select id, city from $tableName where city = 'kyiv'")(Seq("c", "kyiv"))
            }
          }

          // Subsequent writes must succeed against the newly created secondary index.
          spark.sql(s"update $tableName set ts = 9 where id = 'a'")
          checkAnswer(s"select id, city, ts from $tableName where id = 'a'")(Seq("a", "oslo", 9L))
        }
      }
    }
  }
}
