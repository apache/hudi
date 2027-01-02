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

import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableVersion}
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.exception.HoodieNotSupportedException
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase

import java.io.{File, FileOutputStream}
import java.util.Properties

import scala.collection.JavaConverters._

/**
 * Commands on a table below version 9 with several ordering fields: a new one is refused, and refused before anything is
 * deleted, while one that exists already can be truncated and renamed.
 */
class TestSeveralOrderingFieldsBelowVersionNine extends HoodieSparkSqlTestBase {

  private val orderingFields = "ts,price"
  // a table created at the version records the fields under the first key, one downgraded from version 9 under the second
  private val existingTableKeys = Seq(HoodieTableConfig.ORDERING_FIELDS.key, HoodieTableConfig.PRECOMBINE_FIELD.key)

  Seq(HoodieTableVersion.SIX, HoodieTableVersion.EIGHT).foreach { version =>
    for (kind <- Seq("command", "procedure"); key <- existingTableKeys) {
      test(s"Truncate $kind keeps a version ${version.versionCode} table with $key usable") {
        withExistingTable(version, key) { (tableName, tablePath) =>
          if (kind == "command") {
            spark.sql(s"truncate table $tableName")
          } else {
            spark.sql(s"call truncate_table(table => '$tableName')").collect()
          }
          assertTableKept(version, tablePath)
          checkAnswer(s"select id from $tableName")()

          spark.sql("select 2 as id, 'a2' as name, 20D as price, 2000L as ts").write.format("hudi")
            .options(writeOptions(tableName, version, orderingFields)).mode(SaveMode.Append).save(tablePath)
          spark.catalog.refreshTable(tableName)
          checkAnswer(s"select id, name, price, ts from $tableName")(Seq(2, "a2", 20.0, 2000L))
        }
      }
    }

    existingTableKeys.foreach { key =>
      test(s"Rename keeps a version ${version.versionCode} table with $key usable") {
        withExistingTable(version, key) { (tableName, tablePath) =>
          val newName = s"${tableName}_renamed"
          spark.sql(s"alter table $tableName rename to $newName")
          assertTableKept(version, tablePath)
          assertResult(newName)(createMetaClient(spark, tablePath).getTableConfig.getTableName)
          checkAnswer(s"select id, name, price, ts from $newName")(Seq(1, "a1", 10.0, 1000L))
        }
      }
    }

    test(s"Repair of the properties keeps a version ${version.versionCode} table usable") {
      withExistingTable(version) { (tableName, tablePath) =>
        withTempDir { tmp =>
          val propsFile = new File(tmp, "new.properties")
          val out = new FileOutputStream(propsFile)
          try createMetaClient(spark, tablePath).getTableConfig.getProps.store(out, "") finally out.close()
          spark.sql(s"call repair_overwrite_hoodie_props(table => '$tableName', " +
            s"new_props_file_path => '${propsFile.getCanonicalPath}')").collect()
        }
        assertTableKept(version, tablePath)
        checkAnswer(s"select id, name, price, ts from $tableName")(Seq(1, "a1", 10.0, 1000L))
      }
    }

    Seq("upsert", "bulk_insert", "bootstrap").foreach { operation =>
      test(s"Overwrite with $operation is refused at version ${version.versionCode} before the old data is deleted") {
        withExistingTable(version) { (tableName, tablePath) =>
          withTempDir { source =>
            val sourcePath = s"${source.getCanonicalPath}/source"
            val df = spark.sql("select 2 as id, 'a2' as name, 20D as price, 2000L as ts")
            df.write.parquet(sourcePath)
            assertThrows[HoodieNotSupportedException] {
              df.write.format("hudi")
                .options(writeOptions(tableName, version, orderingFields))
                .option("hoodie.datasource.write.operation", operation)
                .option("hoodie.bootstrap.base.path", sourcePath)
                .mode(SaveMode.Overwrite).save(tablePath)
            }
          }
          assertTableKept(version, tablePath)
          checkAnswer(s"select id, name, price, ts from $tableName")(Seq(1, "a1", 10.0, 1000L))
        }
      }
    }
  }

  test("Overwrite with a single ordering field or at version 9 replaces the table") {
    Seq((HoodieTableVersion.EIGHT, "ts"), (HoodieTableVersion.NINE, orderingFields)).foreach { case (version, fields) =>
      withExistingTable(HoodieTableVersion.EIGHT) { (tableName, tablePath) =>
        spark.sql("select 2 as id, 'a2' as name, 20D as price, 2000L as ts").write.format("hudi")
          .options(writeOptions(tableName, version, fields)).mode(SaveMode.Overwrite).save(tablePath)
        val tableConfig = createMetaClient(spark, tablePath).getTableConfig
        assertResult(version)(tableConfig.getTableVersion)
        assertResult(fields)(tableConfig.getOrderingFieldsStr.get())
        checkAnswer(spark.read.format("hudi").load(tablePath).select("id", "name", "price", "ts").collect())(
          Seq(2, "a2", 20.0, 2000L))
      }
    }
  }

  private def writeOptions(tableName: String, version: HoodieTableVersion, fields: String): Map[String, String] = Map(
    "hoodie.table.name" -> tableName,
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "hoodie.table.ordering.fields" -> fields,
    "hoodie.write.table.version" -> version.versionCode.toString)

  /** Runs the function on a table with one row, whose config records several ordering fields as earlier writers could. */
  private def withExistingTable(version: HoodieTableVersion, key: String = HoodieTableConfig.ORDERING_FIELDS.key)
                               (f: (String, String) => Unit): Unit = {
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = s"${tmp.getCanonicalPath}/$tableName"
      spark.sql("select 1 as id, 'a1' as name, 10D as price, 1000L as ts").write.format("hudi")
        .options(writeOptions(tableName, version, "ts")).mode(SaveMode.Overwrite).save(tablePath)
      // registered with one field, as the SQL option orderingFields takes no list
      spark.sql(s"create table $tableName using hudi location '$tablePath'")
      val metaClient = createMetaClient(spark, tablePath)
      val several = new Properties()
      several.setProperty(key, orderingFields)
      HoodieTableConfig.updateAndDeleteProps(metaClient.getStorage, metaClient.getMetaPath, several,
        existingTableKeys.filter(_ != key).toSet.asJava)
      withSQLConf("hoodie.write.table.version" -> version.versionCode.toString) {
        f(tableName, tablePath)
      }
    }
  }

  private def assertTableKept(version: HoodieTableVersion, tablePath: String): Unit = {
    val tableConfig = HoodieTestUtils.createMetaClient(tablePath).getTableConfig
    assertResult(version)(tableConfig.getTableVersion)
    assertResult(orderingFields)(tableConfig.getOrderingFieldsStr.get())
  }
}
