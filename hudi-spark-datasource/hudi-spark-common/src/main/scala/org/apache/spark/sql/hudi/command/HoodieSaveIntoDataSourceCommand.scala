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

import org.apache.hudi.{DefaultSource, HoodieEmptyRelation}
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.hadoop.fs.HadoopFSUtils

import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession, SQLContext}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.sources.{BaseRelation, CreatableRelationProvider}

import scala.util.control.NonFatal

// scalastyle:off no.clone
/**
 * Spark's [[SaveIntoDataSourceCommand]] for `df.write.format("hudi")` that also reports the commit metrics in the Spark UI.
 * It stays a subclass so tools matching on Spark's command, such as lineage listeners, still recognize the write.
 */
class HoodieSaveIntoDataSourceCommand(sourceQuery: LogicalPlan,
                                      hudiSource: DefaultSource,
                                      writeOptions: Map[String, String],
                                      saveMode: SaveMode)
  extends SaveIntoDataSourceCommand(sourceQuery, hudiSource, writeOptions, saveMode) {

  // Tools also match on the node name.
  override def nodeName: String = "SaveIntoDataSourceCommand"

  override lazy val metrics: Map[String, SQLMetric] = HoodieCommandMetrics.metrics

  override def run(sparkSession: SparkSession): Seq[Row] = {
    var commit: Option[(String, String)] = None
    val commitCapturingSource = new CreatableRelationProvider {
      override def createRelation(sqlContext: SQLContext,
                                  mode: SaveMode,
                                  parameters: Map[String, String],
                                  data: DataFrame): BaseRelation = {
        commit = hudiSource.writeDataFrame(sqlContext, mode, parameters, data)
        new HoodieEmptyRelation(sqlContext, data.schema)
      }
    }
    val result = SaveIntoDataSourceCommand(query, commitCapturingSource, options, mode).run(sparkSession)
    commit.foreach { case (basePath, instantTime) => reportCommitMetrics(sparkSession, basePath, instantTime) }
    result
  }

  // The commit is already durable here, so a failure must not surface as a failed write.
  private def reportCommitMetrics(sparkSession: SparkSession, basePath: String, instantTime: String): Unit = {
    try {
      val sc = sparkSession.sparkContext
      val metaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(HadoopFSUtils.getStorageConfWithCopy(sc.hadoopConfiguration))
        .build()
      val timeline = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
      val instant = timeline.filter(i => i.requestedTime == instantTime).firstInstant()
      if (instant.isPresent) {
        HoodieCommandMetrics.updateCommitMetrics(metrics, timeline.readCommitMetadata(instant.get()))
        SQLMetrics.postDriverMetricUpdates(sc, sc.getLocalProperty(SQLExecution.EXECUTION_ID_KEY), metrics.values.toSeq)
      } else {
        logWarning(s"Skipped write metrics: completed instant $instantTime not found in $basePath")
      }
    } catch {
      case NonFatal(e) => logWarning(s"Failed to report write metrics of instant $instantTime in $basePath", e)
    }
  }

  // Spark's clone would return its own command and drop the metrics.
  override def clone(): LogicalPlan = new HoodieSaveIntoDataSourceCommand(query.clone(), hudiSource, options, mode)
}
// scalastyle:on no.clone
