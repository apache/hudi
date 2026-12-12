/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.hudi.command

import org.apache.hudi.DefaultSource
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.hadoop.fs.HadoopFSUtils

import org.apache.spark.sql.{Row, SaveMode}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.command.DataWritingCommand
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.hudi.command.HoodieCommandMetrics.updateCommitMetrics

/**
 * Hudi replacement for Spark's [[org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand]]
 * used by `df.write.format("hudi")`, so the source query is planned as the command's child and the
 * commit metrics are reported in the Spark UI.
 */
case class HoodieSaveIntoDataSourceCommand(query: LogicalPlan,
                                           dataSource: DefaultSource,
                                           options: Map[String, String],
                                           mode: SaveMode) extends DataWritingCommand {

  override def innerChildren: Seq[QueryPlan[_]] = Seq(query)

  override lazy val metrics: Map[String, SQLMetric] = HoodieCommandMetrics.metrics

  override def outputColumnNames: Seq[String] = query.output.map(_.name)

  override def run(sparkSession: SparkSession, child: SparkPlan): Seq[Row] = {
    val df = sparkSession.internalCreateDataFrame(child.execute(), query.schema)
    dataSource.writeDataFrame(sparkSession.sqlContext, mode, options, df).foreach { case (basePath, instant) =>
      val metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HadoopFSUtils.getStorageConf(sparkSession.sessionState.newHadoopConf()))
        .build()
      updateCommitMetrics(metrics, metaClient, instant)
    }
    DataWritingCommand.propogateMetrics(sparkSession.sparkContext, this, metrics)
    Seq.empty[Row]
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = copy(query = newChild)
}
