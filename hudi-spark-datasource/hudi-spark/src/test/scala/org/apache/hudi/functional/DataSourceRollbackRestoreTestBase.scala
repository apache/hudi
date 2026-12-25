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

import org.apache.hudi.{DataSourceReadOptions, ScalaAssertionSupport}
import org.apache.hudi.DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.client.WriteStatus
import org.apache.hudi.client.validator.SparkPreCommitValidator
import org.apache.hudi.common.data.HoodieData
import org.apache.hudi.common.engine.HoodieEngineContext
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodiePreCommitValidatorConfig, HoodieWriteConfig}
import org.apache.hudi.exception.HoodieValidationException
import org.apache.hudi.functional.WriteScenarioTestUtils.{tableMetaClient, writeRecords, Rec, TableRow}
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.HoodieSparkTable
import org.apache.hudi.testutils.HoodieSparkClientTestBase
import org.apache.hudi.util.JFunction

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.{Dataset, Row, SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.hudi.HoodieSparkSessionExtension
import org.junit.jupiter.api.{AfterEach, BeforeEach}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}

import java.util.function.Consumer

import scala.collection.JavaConverters._

/**
 * Session setup and table state helpers of the rollback, savepoint and restore tests of the datasource: failed writes
 * left inflight, the data files on storage with the instant that wrote each, and the instants that rollbacks and
 * restores removed.
 */
abstract class DataSourceRollbackRestoreTestBase extends HoodieSparkClientTestBase with ScalaAssertionSupport {
  var spark: SparkSession = _

  override def getSparkSessionExtensionsInjector: HOption[Consumer[SparkSessionExtensions]] =
    toJavaOption(Some(JFunction.toJavaConsumer((receiver: SparkSessionExtensions) =>
      new HoodieSparkSessionExtension().apply(receiver))))

  @BeforeEach override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    initHoodieStorage()
  }

  @AfterEach override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
    FileSystem.closeAll()
  }

  /** Runs an upsert that the rejecting validator fails and returns its instant, which stays inflight. */
  protected def writeRejectedByValidator(records: Seq[Rec], opts: Map[String, String]): String = {
    val pendingBefore = pendingWriteInstants()
    val failure = assertThrows(classOf[Exception])(writeRecords(spark, basePath, records, UPSERT_OPERATION_OPT_VAL,
      opts + (HoodiePreCommitValidatorConfig.VALIDATOR_CLASS_NAMES.key ->
        classOf[DataSourceRollbackRestoreTestBase.RejectingValidator[_, _, _, _ <: HoodieData[WriteStatus]]].getName)))
    assertTrue(causes(failure).exists(_.isInstanceOf[HoodieValidationException]), failure.toString)
    val pending = pendingWriteInstants().filterNot(pendingBefore.contains)
    assertEquals(1, pending.size, s"pending instants: $pending")
    assertEquals(HoodieInstant.State.INFLIGHT, tableMetaClient(basePath).getActiveTimeline.filterInflightsAndRequested
      .getInstants.asScala.find(_.requestedTime == pending.head).get.getState)
    pending.head
  }

  protected def savepoint(instant: String): Unit =
    assertEquals(Seq(Row(true)), spark.sql(s"call create_savepoint(path => '$basePath', commit_time => '$instant')").collect().toSeq)

  protected def restoreToSavepoint(instant: String): Unit =
    assertEquals(Seq(Row(true)),
      spark.sql(s"call rollback_to_savepoint(path => '$basePath', instant_time => '$instant')").collect().toSeq)

  protected def withCatalogTable(f: String => Unit): Unit = {
    val table = "rollback_restore_target"
    spark.sql(s"create table $table using hudi location '$basePath'")
    try {
      f(table)
    } finally {
      spark.sql(s"drop table $table")
    }
  }

  protected def causes(t: Throwable): Seq[Throwable] = Iterator.iterate(t)(_.getCause).takeWhile(_ != null).toSeq

  /** Messages of the failure of a SQL call and of all its causes. */
  protected def callFailureMessages(sql: String): String =
    causes(assertThrows(classOf[Exception])(spark.sql(sql).collect())).map(_.getMessage).mkString("\n")

  protected def readOptimizedRows(): Seq[TableRow] =
    spark.read.format("hudi").option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_READ_OPTIMIZED_OPT_VAL)
      .load(basePath).select("id", "_hoodie_partition_path", "ts", "value").collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted

  protected def completedCommitTimes(): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants.asScala.map(_.requestedTime).toSeq

  protected def pendingWriteInstants(): Seq[String] =
    tableMetaClient(basePath).getActiveTimeline.getCommitsTimeline.filterInflightsAndRequested.getInstants.asScala
      .map(_.requestedTime).toSeq

  /** Instants the completed rollbacks rolled back, oldest rollback first. */
  protected def rolledBackInstants(): Seq[String] = {
    val timeline = tableMetaClient(basePath).getActiveTimeline
    timeline.getRollbackTimeline.filterCompletedInstants.getInstants.asScala
      .flatMap(instant => timeline.readRollbackMetadata(instant).getCommitsRollback.asScala).toSeq
  }

  /** Instants each completed restore rolled back, sorted, oldest restore first. */
  protected def restoredInstants(): Seq[Seq[String]] = {
    val timeline = tableMetaClient(basePath).getActiveTimeline
    timeline.getRestoreTimeline.filterCompletedInstants.getInstants.asScala
      .map(timeline.readRestoreMetadata(_).getInstantsToRollback.asScala.toSeq.sorted).toSeq
  }

  /** Base and log files on storage as (partition, file name, instant that wrote it), sorted. */
  protected def dataFiles(): Seq[(String, String, String)] =
    storage.listDirectEntries(new StoragePath(basePath)).asScala
      .filter(e => e.isDirectory && !e.getPath.getName.startsWith("."))
      .flatMap(partition => storage.listDirectEntries(partition.getPath).asScala.map(_.getPath).filter(FSUtils.isDataFile)
        .map { path =>
          val instant = if (FSUtils.isLogFile(path)) FSUtils.getDeltaCommitTimeFromLogPath(path) else FSUtils.getCommitTime(path.getName)
          (partition.getPath.getName, path.getName, instant)
        }).toSeq.sorted

  protected def filesWrittenBy(instant: String): Seq[(String, String, String)] = dataFiles().filter(_._3 == instant)
}

object DataSourceRollbackRestoreTestBase {

  /** Rejects every commit, so the write fails after writing its data files and leaves its instant inflight. */
  class RejectingValidator[T, I, K, O <: HoodieData[WriteStatus]](table: HoodieSparkTable[T], context: HoodieEngineContext,
                                                                   config: HoodieWriteConfig)
    extends SparkPreCommitValidator[T, I, K, O](table, context, config) {

    override protected def validateRecordsBeforeAndAfter(before: Dataset[Row], after: Dataset[Row],
                                                         partitionsAffected: java.util.Set[String]): Unit =
      throw new HoodieValidationException("the commit is rejected")
  }
}
