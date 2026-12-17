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

package org.apache.spark.sql.hudi.execution

import org.apache.spark.sql.Row
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.command.DataWritingCommand

/**
 * A write command that runs over the physical plan of its query. The session class Spark hands
 * to a write command differs across Spark versions, so it is named only here.
 */
trait HoodieDataWritingCommand extends DataWritingCommand {

  /** Runs the write over the physical plan of the query. */
  def runWrite(queryPlan: SparkPlan): Seq[Row]

  override final def run(sparkSession: SparkSession, queryPlan: SparkPlan): Seq[Row] = runWrite(queryPlan)
}
