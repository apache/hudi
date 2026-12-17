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

package org.apache.hudi.functional

import org.apache.hudi.functional.WriteScenarioTestUtils.tableMetaClient

import org.apache.spark.sql.SparkSession

import scala.collection.JavaConverters._

/**
 * Helpers of the table service tests of the datasource: a catalog table over a base path for SQL statements and
 * procedures, and the actions of the completed write and table service instants.
 */
object TableServiceTestUtils {

  private val writeAndServiceActions = Set("commit", "deltacommit", "replacecommit", "clean", "rollback")

  /** Runs `f` with the name of a catalog table over the base path, dropping the table afterwards. */
  def withCatalogTable(spark: SparkSession, basePath: String)(f: String => Unit): Unit = {
    val table = "table_service_target"
    spark.sql(s"create table $table using hudi location '$basePath'")
    try {
      f(table)
    } finally {
      spark.sql(s"drop table $table")
    }
  }

  /** Actions of the completed write, clean and rollback instants of the data table, in the order they were requested. */
  def writeAndServiceActionsOf(basePath: String): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.filterCompletedInstants.getInstants.asScala.map(_.getAction)
      .filter(writeAndServiceActions.contains).toSeq
}
