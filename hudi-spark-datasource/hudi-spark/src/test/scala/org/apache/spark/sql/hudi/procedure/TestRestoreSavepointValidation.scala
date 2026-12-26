/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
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

class TestRestoreSavepointValidation extends HoodieSparkProcedureTestBase {

  test("Test rollback_to_savepoint refuses a later savepoint before modifying the table") {
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath.replace('\\', '/') + "/" + tableName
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
           |  primaryKey = 'id',
           |  preCombineField = 'ts'
           | )
       """.stripMargin)

      spark.sql(s"insert into $tableName select 1, 'a1', 10, 1000")
      spark.sql(s"insert into $tableName select 2, 'a2', 20, 1500")
      spark.sql(s"insert into $tableName select 3, 'a3', 30, 2000")

      val commits = spark.sql(s"call show_commits(table => '$tableName')")
        .collect().map(_.getString(0)).sorted
      assertResult(3)(commits.length)

      checkAnswer(s"call create_savepoint('$tableName', '${commits(0)}')")(Seq(true))
      checkAnswer(s"call create_savepoint('$tableName', '${commits(1)}')")(Seq(true))

      // Restoring to commits(0) would roll back the savepointed commits(1), so it must be rejected
      // before any commit is rolled back or a pending restore is left behind.
      intercept[Exception] {
        spark.sql(s"call rollback_to_savepoint('$tableName', '${commits(0)}')").collect()
      }

      checkAnswer(s"select id, name, price, ts from $tableName order by id")(
        Seq(1, "a1", 10.0, 1000L),
        Seq(2, "a2", 20.0, 1500L),
        Seq(3, "a3", 30.0, 2000L)
      )

      // No pending restore should block the next write, and the later savepoint must still exist.
      spark.sql(s"insert into $tableName select 4, 'a4', 40, 2500")
      checkAnswer(s"select id, name, price, ts from $tableName order by id")(
        Seq(1, "a1", 10.0, 1000L),
        Seq(2, "a2", 20.0, 1500L),
        Seq(3, "a3", 30.0, 2000L),
        Seq(4, "a4", 40.0, 2500L)
      )

      // After deleting the later savepoint, restoring to commits(0) succeeds and a later write works.
      checkAnswer(s"call delete_savepoint('$tableName', '${commits(1)}')")(Seq(true))
      checkAnswer(s"call rollback_to_savepoint('$tableName', '${commits(0)}')")(Seq(true))
      checkAnswer(s"select id, name, price, ts from $tableName")(
        Seq(1, "a1", 10.0, 1000L)
      )

      spark.sql(s"insert into $tableName select 4, 'a4', 40, 2500")
      checkAnswer(s"select id, name, price, ts from $tableName order by id")(
        Seq(1, "a1", 10.0, 1000L),
        Seq(4, "a4", 40.0, 2500L)
      )
    }
  }
}
