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

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.DataSourceWriteOptions.{INSERT_OPERATION_OPT_VAL, UPSERT_OPERATION_OPT_VAL}
import org.apache.hudi.HoodieConversionUtils.toJavaOption
import org.apache.hudi.common.table.timeline.TimelineUtils
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodieCleanConfig, HoodieWriteConfig}
import org.apache.hudi.functional.TableServiceTestUtils.{withCatalogTable, writeAndServiceActionsOf}
import org.apache.hudi.functional.WriteScenarioTestUtils.{rec, scenarioOpts, snapshotRows, tableMetaClient, tableRow, writeRecords}
import org.apache.hudi.testutils.HoodieSparkClientTestBase
import org.apache.hudi.util.JFunction

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.hudi.HoodieSparkSessionExtension
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

import java.util.function.Consumer

import scala.collection.JavaConverters._

/**
 * Rolling metadata of datasource writes: the commit metadata keys named by `hoodie.write.rolling.metadata.keys`, given
 * as write options with the commit metadata key prefix, are carried forward into later commits and cleans.
 */
class TestDataSourceRollingMetadata extends HoodieSparkClientTestBase {
  var spark: SparkSession = _

  private val Offset = "checkpoint.offset"
  private val Partition = "checkpoint.partition"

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

  /**
   * A commit takes the value a write gives for a rolling key, and otherwise the latest value within the lookback of
   * completed instants, an empty value counting as missing; a commit written without rolling keys carries none, and
   * a lookback of one instant does not reach past it. Blank entries and spaces in the list of keys are ignored.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("COPY_ON_WRITE", "MERGE_ON_READ"))
  def testRollingMetadataCarriedForward(tableType: String): Unit = {
    val plainOpts = scenarioOpts(tableType) + (HoodieCleanConfig.AUTO_CLEAN.key -> "false")
    val opts = plainOpts ++ Map(
      HoodieWriteConfig.ROLLING_METADATA_KEYS.key -> s" $Offset, ,$Partition ",
      DataSourceWriteOptions.COMMIT_METADATA_KEYPREFIX.key -> "checkpoint.")
    writeRecords(spark, basePath, Seq(rec("a", 1, "p1", "v1")), INSERT_OPERATION_OPT_VAL,
      opts ++ Map(Offset -> "1000", Partition -> "partition-0"))
    writeRecords(spark, basePath, Seq(rec("a", 2, "p1", "v2")), UPSERT_OPERATION_OPT_VAL, opts + (Offset -> "2000"))
    writeRecords(spark, basePath, Seq(rec("a", 3, "p1", "v3")), UPSERT_OPERATION_OPT_VAL, opts + (Offset -> ""))
    writeRecords(spark, basePath, Seq(rec("a", 4, "p1", "v4")), UPSERT_OPERATION_OPT_VAL, plainOpts)
    writeRecords(spark, basePath, Seq(rec("a", 5, "p1", "v5")), UPSERT_OPERATION_OPT_VAL,
      opts + (HoodieWriteConfig.ROLLING_METADATA_TIMELINE_LOOKBACK_COMMITS.key -> "1"))
    writeRecords(spark, basePath, Seq(rec("a", 6, "p1", "v6")), UPSERT_OPERATION_OPT_VAL, opts)

    val carried = (Some("2000"), Some("partition-0"))
    assertEquals(Seq((Some("1000"), Some("partition-0")), carried, carried, (None, None), (None, None), carried),
      commitValues(Offset, Partition).map(v => (v.head, v(1))))
    assertEquals(Seq(tableRow("a", "p1", 6, "v6")), snapshotRows(spark, basePath))
  }

  /**
   * `run_clean` carries the rolling keys of the commits before it into the clean, and a later commit whose lookback
   * of one instant reaches only that clean takes the value from it: the commit before the clean carries no value.
   */
  @Test
  def testRollingMetadataCarriedThroughClean(): Unit = {
    val plainOpts = scenarioOpts("COPY_ON_WRITE") + (HoodieCleanConfig.AUTO_CLEAN.key -> "false")
    val opts = plainOpts ++ Map(
      HoodieWriteConfig.ROLLING_METADATA_KEYS.key -> Offset,
      DataSourceWriteOptions.COMMIT_METADATA_KEYPREFIX.key -> "checkpoint.")
    writeRecords(spark, basePath, Seq(rec("a", 1, "p1", "v1")), INSERT_OPERATION_OPT_VAL, opts + (Offset -> "1000"))
    writeRecords(spark, basePath, Seq(rec("a", 2, "p1", "v2")), UPSERT_OPERATION_OPT_VAL, opts + (Offset -> "2000"))
    writeRecords(spark, basePath, Seq(rec("a", 3, "p1", "v3")), UPSERT_OPERATION_OPT_VAL, plainOpts)
    // the clean deletes the first version of the file group
    withCatalogTable(spark, basePath) { table =>
      val clean = s"call run_clean(table => '$table', retain_commits => 1, " +
        s"options => '${HoodieWriteConfig.ROLLING_METADATA_KEYS.key}=$Offset')"
      assertEquals(Seq(1), spark.sql(clean).collect().map(_.getAs[Int]("total_files_deleted")).toSeq)
    }
    writeRecords(spark, basePath, Seq(rec("a", 4, "p1", "v4")), UPSERT_OPERATION_OPT_VAL,
      opts + (HoodieWriteConfig.ROLLING_METADATA_TIMELINE_LOOKBACK_COMMITS.key -> "1"))

    assertEquals(Seq("commit", "commit", "commit", "clean", "commit"), writeAndServiceActionsOf(basePath))
    assertEquals(Seq("1000", "2000", null, "2000"), commitValues(Offset).map(_.head.orNull))
    val timeline = tableMetaClient(basePath).getActiveTimeline
    assertEquals(Seq("2000"), timeline.getCleanerTimeline.filterCompletedInstants.getInstants.asScala
      .map(i => timeline.readCleanMetadata(i).getExtraMetadata.get(Offset)).toSeq)
    assertEquals(Seq(tableRow("a", "p1", 4, "v4")), snapshotRows(spark, basePath))
  }

  /** Values of the given extra metadata keys in each completed commit, oldest first. */
  private def commitValues(keys: String*): Seq[Seq[Option[String]]] = {
    val timeline = tableMetaClient(basePath).getActiveTimeline
    timeline.getCommitsTimeline.filterCompletedInstants.getInstants.asScala.map { instant =>
      val metadata = TimelineUtils.getCommitMetadata(instant, timeline)
      keys.map(k => Option(metadata.getMetadata(k)))
    }.toSeq
  }
}
