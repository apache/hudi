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

import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call

import org.apache.hadoop.fs.Path

/**
 * Guards how often SQL statements probe the table's storage while resolving the catalog table.
 */
class TestSqlCatalogTableStorageAccess extends HoodieSparkSqlTestBase with ExclusiveSuite {

  test("Test SQL statements probe the table meta folder a fixed number of times") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val basePath = s"${tmp.getCanonicalPath}/$tableName"
      val metaPath = s"$basePath/.hoodie"
      spark.sql(
        s"""
           |create table $tableName (id int, name string, price double, ts long, dt string)
           |using hudi
           |partitioned by (dt)
           |location '$basePath'
           |tblproperties (primaryKey = 'id', preCombineField = 'ts')
           |""".stripMargin)
      spark.sql(s"insert into $tableName values (1, 'a1', 10.0, 1000, '2021-01-05'), (2, 'a2', 20.0, 1000, '2021-01-06')")

      val statements = Seq(
        "insert" -> s"insert into $tableName values (3, 'a3', 30.0, 1000, '2021-01-05')",
        "select" -> s"select count(*) from $tableName",
        "update" -> s"update $tableName set price = 11.0 where id = 1",
        "delete" -> s"delete from $tableName where id = 2",
        "merge" ->
          s"""
             |merge into $tableName t
             |using (select 3 as id, 'a3' as name, 33.0 as price, 2000L as ts, '2021-01-05' as dt) s
             |on t.id = s.id
             |when matched then update set *
             |when not matched then insert *
             |""".stripMargin,
        "insert overwrite" -> s"insert overwrite table $tableName partition (dt = '2021-01-06') select 4, 'a4', 40.0, 1000",
        "alter add columns" -> s"alter table $tableName add columns (new_col string)",
        "show partitions" -> s"show partitions $tableName")
      val metaFolderProbe: Call => Boolean = call =>
        Seq("exists", "getFileStatus").contains(call.getOperation) &&
          Path.getPathWithoutSchemeAndAuthority(new Path(call.getPath)).toString == metaPath

      val hadoopConf = spark.sparkContext.hadoopConfiguration
      RecordingLocalFileSystem.register(hadoopConf)
      val probes = try {
        statements.map { case (name, statement) =>
          RecordingLocalFileSystem.reset()
          spark.sql(statement).collect()
          assert(RecordingLocalFileSystem.count(_ => true) > 0, s"no file system call recorded for $name")
          name -> RecordingLocalFileSystem.count(call => metaFolderProbe(call))
        }
      } finally {
        RecordingLocalFileSystem.unregister(hadoopConf)
      }
      assertResult(Seq(
        "insert" -> 3, "select" -> 1, "update" -> 4, "delete" -> 3,
        "merge" -> 4, "insert overwrite" -> 3, "alter add columns" -> 2, "show partitions" -> 1),
        s"probes of $metaPath per statement")(probes)

      checkAnswer(s"select id, name, price, ts, dt, new_col from $tableName order by id")(
        Seq(1, "a1", 11.0, 1000, "2021-01-05", null),
        Seq(3, "a3", 33.0, 2000, "2021-01-05", null),
        Seq(4, "a4", 40.0, 1000, "2021-01-06", null)
      )
    }
  }
}
