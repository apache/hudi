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

package org.apache.spark.sql.hudi.streaming

import org.apache.hudi.{DataSourceOptionsHelper, DataSourceReadOptions, HoodieCopyOnWriteCDCHadoopFsRelationFactory, HoodieCopyOnWriteIncrementalHadoopFsRelationFactoryV2, HoodieMergeOnReadCDCHadoopFsRelationFactory, HoodieMergeOnReadIncrementalHadoopFsRelationFactoryV2, HoodieSchemaConversionUtils, HoodieSparkUtils, IncrementalRelationV2, MergeOnReadIncrementalRelationV2, SparkAdapterSupport}
import org.apache.hudi.cdc.HoodieCDCFileIndex
import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry
import org.apache.hudi.common.config.HoodieReaderConfig
import org.apache.hudi.common.model.HoodieTableType
import org.apache.hudi.common.table.{HoodieTableMetaClient, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.table.checkpoint.{CheckpointUtils, StreamerCheckpointV2}
import org.apache.hudi.common.table.log.InstantRange.RangeType
import org.apache.hudi.util.SparkConfigUtils

import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.streaming.Offset
import org.apache.spark.sql.hudi.streaming.HoodieSourceOffset.INIT_OFFSET
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType

/**
  * The Struct Stream Source for Hudi to consume the data by streaming job.
  * @param sqlContext
  * @param metadataPath
  * @param schemaOption
  * @param parameters
  */
class HoodieStreamSourceV2(sqlContext: SQLContext,
                           metaClient: HoodieTableMetaClient,
                           metadataPath: String,
                           schemaOption: Option[StructType],
                           parameters: Map[String, String],
                           offsetRangeLimit: HoodieOffsetRangeLimit,
                           writeTableVersion: HoodieTableVersion)
  extends HoodieSourceAdmissionControl with Logging with Serializable with SparkAdapterSupport {

  // Capture flow-scoped SQLConf once; explicit reader options take precedence.
  private val recoveryStrategy = HoodieStreamingSourceSafety.strategy(
    DataSourceOptionsHelper.collectHoodieAndSparkHoodieConfs(sqlContext, parameters))

  private lazy val tableType = metaClient.getTableType

  private lazy val isBootstrappedTable = ZeroCopyBootstrapRegistry.needsBootstrapReadPath(metaClient)

  private lazy val enableFileGroupReader = SparkConfigUtils
    .getStringWithAltKeys(parameters, HoodieReaderConfig.FILE_GROUP_READER_ENABLED).toBoolean

  private val isCDCQuery = HoodieCDCFileIndex.isCDCEnabled(metaClient) &&
    parameters.get(DataSourceReadOptions.QUERY_TYPE.key).contains(DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL) &&
    parameters.get(DataSourceReadOptions.INCREMENTAL_FORMAT.key).contains(DataSourceReadOptions.INCREMENTAL_FORMAT_CDC_VAL)

  @transient private lazy val initialOffsets = {
    val metadataLog = new HoodieMetadataLog(sqlContext.sparkSession, metadataPath)
    metadataLog.get(0).getOrElse {
      val offset = offsetRangeLimit match {
        case HoodieEarliestOffsetRangeLimit =>
          INIT_OFFSET
        case HoodieLatestOffsetRangeLimit =>
          getLatestOffset.getOrElse(INIT_OFFSET)
        case HoodieSpecifiedOffsetRangeLimit(completionTime) =>
          HoodieSourceOffset(completionTime)
      }
      metadataLog.add(0, offset)
      logInfo(s"The initial offset is $offset")
      offset
    }
  }

  override protected val admissionParameters: Map[String, String] =
    DataSourceOptionsHelper.collectHoodieAndSparkHoodieConfs(sqlContext, parameters)

  override protected def admissionInitialOffset: HoodieSourceOffset = initialOffsets

  override protected def completedWriteOffsets(start: String): Seq[String] = {
    metaClient.reloadActiveTimeline()
    val timeline = HoodieSourceAdmissionControl.readTimeline(metaClient, parameters, start, byCompletionTime = true)
    HoodieSourceAdmissionControl.commitOffsets(timeline, byCompletionTime = true)
  }

  override def schema: StructType = {
    if (isCDCQuery) {
      HoodieCDCFileIndex.FULL_CDC_SPARK_SCHEMA
    } else {
      schemaOption.getOrElse {
        val schemaUtil = new TableSchemaResolver(metaClient)
        HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(schemaUtil.getTableSchema)
      }
    }
  }

  private var legacyEnd: Option[HoodieSourceOffset] = None

  private def getLatestOffset: Option[HoodieSourceOffset] = {
    metaClient.reloadActiveTimeline()
    val latestCompletionTime = metaClient.getActiveTimeline.getWriteTimeline.filterCompletedInstants.getLatestCompletionTime
    if (latestCompletionTime.isPresent) {
      Some(HoodieSourceOffset(latestCompletionTime.get))
    } else {
      None
    }
  }

  /**
    * Get the latest offset from the hoodie table.
    * @return
    */
  override def getOffset: Option[Offset] = {
    val latest = getLatestOffset
    legacyEnd.filter(old => latest.forall(_.offsetCommitTime <= old.offsetCommitTime)).orElse(latest)
  }

  override def getBatch(start: Option[Offset], end: Offset): DataFrame = {
    legacyEnd = HoodieStreamingSourceSafety.legacyOffset(metaClient, HoodieSourceOffset(end),
      completionTime = true)
    val batchStart = start.map(HoodieSourceOffset(_)).getOrElse(initialOffsets)
    if (isCDCQuery) buildBatch(start, end, batchStart) else {
      HoodieStreamingSourceSafety.deferRejection(sqlContext, schema) { buildBatch(start, end, batchStart) }
    }
  }

  private def buildBatch(start: Option[Offset], end: Offset, batchStart: HoodieSourceOffset): DataFrame = {
    var startOffset = batchStart
    var endOffset = HoodieSourceOffset(end)

    val recovery = if (isCDCQuery) None else HoodieStreamingSourceSafety.recover(
      sqlContext, metaClient, schema, parameters, recoveryStrategy, startOffset.offsetCommitTime,
      endOffset.offsetCommitTime, completionTime = true, resumed = start.isDefined)
    recovery.getOrElse {
      // We update the offsets here since until this point the latest offsets have been
      // calculated no matter if it is in the expected version.
      // We translate them here, then the rest logic should be intact.
      startOffset = HoodieSourceOffset(translateCheckpoint(startOffset.offsetCommitTime))
      endOffset = HoodieSourceOffset(translateCheckpoint(endOffset.offsetCommitTime))

      if (startOffset == endOffset) {
        sparkAdapter.internalCreateDataFrame(sqlContext.sparkSession,
          sqlContext.sparkContext.emptyRDD[InternalRow].setName("empty"), schema, isStreaming = true)
      } else {
        val (startCompletionTime, rangeType) = getStartCompletionTimeAndRangeType(startOffset)
        if (isCDCQuery) {
          val cdcOptions = Map(
            DataSourceReadOptions.START_COMMIT.key() -> startCompletionTime,
            DataSourceReadOptions.END_COMMIT.key() -> endOffset.offsetCommitTime
          )
          val relation = if (tableType == HoodieTableType.COPY_ON_WRITE) {
            new HoodieCopyOnWriteCDCHadoopFsRelationFactory(
              sqlContext, metaClient, parameters ++ cdcOptions, schemaOption, isBootstrappedTable, rangeType).build()
          } else {
            new HoodieMergeOnReadCDCHadoopFsRelationFactory(
              sqlContext, metaClient, parameters ++ cdcOptions, schemaOption, isBootstrappedTable, rangeType).build()
          }
          sparkAdapter.createStreamingDataFrame(sqlContext, relation, HoodieCDCFileIndex.FULL_CDC_SPARK_SCHEMA)
        } else {
          // Consume the data between (startCommitTime, endCommitTime]
          val fallbackOptions = if (startOffset == INIT_OFFSET) Map.empty[String, String] else Map(
            DataSourceReadOptions.INCREMENTAL_FALLBACK_TO_FULL_TABLE_SCAN.key() -> "false")
          val incParams = parameters ++ fallbackOptions ++ Map(
            DataSourceReadOptions.QUERY_TYPE.key -> DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL,
            DataSourceReadOptions.START_COMMIT.key -> startCompletionTime,
            DataSourceReadOptions.END_COMMIT.key -> endOffset.offsetCommitTime
          )

          if (enableFileGroupReader) {
            val relation = if (tableType == HoodieTableType.COPY_ON_WRITE) {
              new HoodieCopyOnWriteIncrementalHadoopFsRelationFactoryV2(sqlContext, metaClient, incParams, Option(schema), isBootstrappedTable, rangeType)
                .build()
            } else {
              new HoodieMergeOnReadIncrementalHadoopFsRelationFactoryV2(sqlContext, metaClient, incParams, Option(schema), isBootstrappedTable, rangeType)
                .build()
            }
            sparkAdapter.createStreamingDataFrame(sqlContext, relation, schema)
          } else {
            val requiredColumns = schema.fields.map(_.name)
            val rdd = tableType match {
              case HoodieTableType.COPY_ON_WRITE =>
                val serDe = HoodieSparkUtils.getCatalystRowSerDe(schema)
                new IncrementalRelationV2(sqlContext, incParams, Some(schema), metaClient, rangeType)
                  .buildScan(requiredColumns)
                  .map(serDe.serializeRow)
              case HoodieTableType.MERGE_ON_READ =>
                MergeOnReadIncrementalRelationV2(sqlContext, incParams, metaClient, Some(schema), rangeType = rangeType)
                  .buildScan(requiredColumns, Array.empty[Filter])
                  .asInstanceOf[RDD[InternalRow]]
              case _ => throw new IllegalArgumentException(s"UnSupport tableType: $tableType")
            }
            sparkAdapter.internalCreateDataFrame(sqlContext.sparkSession, rdd, schema, isStreaming = true)}
        }
      }
    }
  }

  private def getStartCompletionTimeAndRangeType(startOffset: HoodieSourceOffset): (String, RangeType) = {
    startOffset match {
      case INIT_OFFSET => (
        startOffset.offsetCommitTime, RangeType.CLOSED_CLOSED)
      case HoodieSourceOffset(completionTime) => (
        completionTime, RangeType.OPEN_CLOSED)
      case _=> throw new IllegalStateException("Unknown offset type.")
    }
  }

  private def translateCheckpoint(commitTime: String): String = {
    if (writeTableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)) {
      commitTime
    } else {
      CheckpointUtils.convertToCheckpointV1ForCommitTime(
        new StreamerCheckpointV2(commitTime), metaClient).getCheckpointKey
    }
  }

  override def stop(): Unit = {

  }
}
