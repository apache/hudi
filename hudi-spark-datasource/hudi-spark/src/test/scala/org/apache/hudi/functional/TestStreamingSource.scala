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

import org.apache.hudi.{DataSourceReadOptions, HoodieCLIUtils, HoodieSparkUtils, SparkAdapterSupport}
import org.apache.hudi.DataSourceReadOptions.{START_OFFSET, STREAMING_READ_TABLE_VERSION}
import org.apache.hudi.DataSourceWriteOptions.{ORDERING_FIELDS, PARTITIONPATH_FIELD, RECORDKEY_FIELD, TABLE_TYPE}
import org.apache.hudi.client.bootstrap.ZeroCopyBootstrapPartitionRegistrar
import org.apache.hudi.common.config.HoodieReaderConfig
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.HoodieTableType
import org.apache.hudi.common.model.HoodieTableType.{COPY_ON_WRITE, MERGE_ON_READ}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.hudi.config.{HoodieClusteringConfig, HoodieCompactionConfig}
import org.apache.hudi.config.HoodieWriteConfig.{DELETE_PARALLELISM_VALUE, INSERT_PARALLELISM_VALUE, TBL_NAME, UPSERT_PARALLELISM_VALUE, WRITE_TABLE_VERSION}
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.util.JavaConversions

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.{DataFrame, Row, SaveMode}
import org.apache.spark.sql.hudi.streaming.HoodieSourceOffset
import org.apache.spark.sql.streaming.{StreamTest, Trigger}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}

class TestStreamingSource extends StreamTest with SparkAdapterSupport {

  import testImplicits._
  protected val commonOptions: Map[String, String] = Map(
    RECORDKEY_FIELD.key -> "id",
    HoodieTableConfig.ORDERING_FIELDS.key -> "ts",
    INSERT_PARALLELISM_VALUE.key -> "4",
    UPSERT_PARALLELISM_VALUE.key -> "4",
    DELETE_PARALLELISM_VALUE.key -> "4"
  )
  private val columns = Seq("id", "name", "price", "ts")

  org.apache.log4j.Logger.getRootLogger.setLevel(org.apache.log4j.Level.WARN)

  override protected def sparkConf = {
    super.sparkConf
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
      .set("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  }

  for (tableType <- Seq(COPY_ON_WRITE, MERGE_ON_READ); version <- Seq(HoodieTableVersion.SIX, HoodieTableVersion.EIGHT)) {
    test(s"admission control drains pinned AvailableNow backlog for $tableType version $version") {
      withTempDir { dir =>
        val tablePath = s"${dir.getCanonicalPath}/source"
        val checkpoint = s"${dir.getCanonicalPath}/checkpoint"
        HoodieTableMetaClient.newTableBuilder()
          .setTableType(tableType).setTableName(getTableName(tablePath)).setTableVersion(version)
          .setRecordKeyFields("id").setOrderingFields("ts")
          .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)
        (1 to 5).foreach(i => addData(tablePath, Seq((i.toString, s"a$i", "10", "000")), tableVersion = version))
        val batches = scala.collection.mutable.ArrayBuffer.empty[Seq[String]]
        val input = spark.readStream.format("hudi")
          .option(STREAMING_READ_TABLE_VERSION.key, version.versionCode().toString)
          .option(DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key, "2")
          .load(tablePath).select("id")
        def run(addDuringRun: Boolean): Unit = {
          val query = input.writeStream.option("checkpointLocation", checkpoint)
            .foreachBatch { (batch: DataFrame, _: Long) =>
              batches += batch.collect().map(_.getString(0)).sorted.toSeq
              if (addDuringRun && batches.size == 1) {
                addData(tablePath, Seq(("6", "late", "10", "000")), tableVersion = version)
              }
              ()
            }.trigger(Trigger.AvailableNow()).start()
          try {
            assertTrue(query.awaitTermination(60000))
          } finally {
            query.stop()
          }
        }
        run(addDuringRun = true)
        assertEquals(Seq(Seq("1", "2"), Seq("3", "4"), Seq("5")), batches.toSeq)
        batches.clear()
        run(addDuringRun = false)
        assertEquals(Seq(Seq("6")), batches.toSeq, "Restart must resume and consume only the post-pin commit")
        batches.clear()
        run(addDuringRun = false)
        assertTrue(batches.isEmpty, "Quiescent restart replayed data")
      }
    }
  }

  for (tableType <- Seq(COPY_ON_WRITE, MERGE_ON_READ); readVersion <- Seq("6", "8")) {
    test(s"capped recovery keeps the recorded end and rejects cleaned snapshots: $tableType v$readVersion") {
      withTempDir { dir =>
        val tablePath = s"${dir.getCanonicalPath}/capped_recovery"
        val options = commonOptions ++ Map(
          TBL_NAME.key -> "capped_recovery", TABLE_TYPE.key -> tableType.name(), PARTITIONPATH_FIELD.key -> "",
          "hoodie.clean.commits.retained" -> "2", "hoodie.clean.automatic" -> "true", "hoodie.clean.async" -> "false",
          HoodieCompactionConfig.INLINE_COMPACT.key -> (tableType == MERGE_ON_READ).toString,
          HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key -> "1")
        def write(id: String, sequence: Int, operation: String = "upsert"): Unit = {
          Seq((id, s"value$sequence", "10", f"$sequence%03d")).toDF(columns: _*)
            .write.format("hudi").options(options).option("hoodie.datasource.write.operation", operation)
            .mode(SaveMode.Append).save(tablePath)
        }
        def source(strategy: String = "FAIL"): org.apache.spark.sql.execution.streaming.Source = {
          new org.apache.hudi.DefaultSource().createSource(spark.sqlContext,
            s"${dir.getCanonicalPath}/checkpoint", None, "hudi", Map("path" -> tablePath,
              STREAMING_READ_TABLE_VERSION.key -> readVersion,
              DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key -> "1",
              DataSourceReadOptions.INCREMENTAL_READ_SKIP_COMPACT.key -> "true",
              DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key -> strategy))
        }
        write("1", 1)
        val reader = source()
        val saved = reader.getOffset.get
        write("2", 2, "insert_overwrite_table")
        write("3", 3)
        val admission = reader.asInstanceOf[org.apache.spark.sql.connector.read.streaming.SupportsAdmissionControl]
        val end = HoodieSourceOffset.fromJson(admission.latestOffset(saved, admission.getDefaultReadLimit).json())
        assert(end.offsetCommitTime < HoodieSourceOffset(reader.getOffset.get).offsetCommitTime)
        assert(intercept[org.apache.hudi.exception.HoodieException] {
          batchIds(reader.getBatch(Some(saved), end))
        }.getMessage.contains("logical reset"))
        assert(batchIds(source("READ_UPTO_LATEST_COMMIT").getBatch(Some(saved), end)) == Seq("2"))
        assert(batchIds(source("READ_LATEST").getBatch(Some(saved), end)).isEmpty)

        (4 to 8).foreach(sequence => write("2", sequence))
        val metaClient = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf())).setBasePath(tablePath).build()
        val cleans = metaClient.getActiveTimeline.getCleanerTimeline.filterCompletedInstants()
        assert(cleans.getInstantsAsStream.anyMatch(i =>
          org.apache.hudi.common.util.CleanerUtils.getCleanerMetadata(metaClient, i).getTotalFilesDeleted > 0))
        val plan = source("READ_UPTO_LATEST_COMMIT").getBatch(Some(saved), end)
        assert(plan.isStreaming, "Spark must be able to discard a previously committed batch plan")
        assert(intercept[org.apache.hudi.exception.HoodieException] {
          batchIds(plan)
        }.getMessage.contains("recorded batch end is outside cleaner retention"))
        assert(batchIds(source("READ_LATEST").getBatch(Some(saved), end)).isEmpty)
        val caughtUp = source().getOffset.get
        write("2", 9)
        assert(batchIds(source().getBatch(Some(caughtUp), source().getOffset.get)) == Seq("2"))
      }
    }
  }

  Seq("1", "2").foreach { readVersion =>
    test(s"stream continues over a registration of zero copy bootstrap: readVersion=$readVersion") {
      withZeroCopyTable { (tablePath, checkpoint, append, changeRegistration) =>
        def source: org.apache.spark.sql.execution.streaming.Source = new org.apache.hudi.DefaultSource().createSource(
          spark.sqlContext, checkpoint, None, "hudi", Map("path" -> tablePath, STREAMING_READ_TABLE_VERSION.key -> readVersion))
        val beforeRegistration = source.getOffset.get
        changeRegistration(true)
        // the registered rows are not new records, so the stream leaves them out
        val registration = source.getOffset.get
        assert(batchIds(source.getBatch(Some(beforeRegistration), registration)).isEmpty)
        append("2")
        assert(batchIds(source.getBatch(Some(beforeRegistration), source.getOffset.get)) == Seq("2"))
        assert(batchIds(source.getBatch(Some(registration), source.getOffset.get)) == Seq("2"))
      }
    }
  }

  Seq("1", "2").foreach { readVersion =>
    test(s"snapshot recovery to before an unregistration of zero copy bootstrap is deferred: readVersion=$readVersion") {
      withZeroCopyTable { (tablePath, checkpoint, append, changeRegistration) =>
        def source: org.apache.spark.sql.execution.streaming.Source = new org.apache.hudi.DefaultSource().createSource(
          spark.sqlContext, checkpoint, None, "hudi", Map("path" -> tablePath, STREAMING_READ_TABLE_VERSION.key -> readVersion,
            DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key -> "READ_UPTO_LATEST_COMMIT"))
        val saved = source.getOffset.get
        changeRegistration(true)
        append("2")
        val committed = source.getOffset.get
        changeRegistration(false)
        append("3")

        // Spark plans the last committed batch again on restart and discards it, so planning it must not fail
        val discarded = source.getBatch(Some(saved), committed)
        assert(discarded.isStreaming)
        val error = intercept[org.apache.hudi.exception.HoodieException](batchIds(discarded))
        assert(error.getMessage.contains("Cannot reconstruct the recovery snapshot"), error.getMessage)
        assert(error.getCause.getMessage.contains("were unregistered at"), error.getCause.getMessage)
        assert(batchIds(source.getBatch(Some(committed), source.getOffset.get)) == Seq("1", "2", "3"))
      }
    }
  }

  /**
   * Runs the test on a table with the native row "1". `append` adds a native row, and `changeRegistration` registers
   * (true) or unregisters (false) a partition of another directory.
   */
  private def withZeroCopyTable(f: (String, String, String => Unit, Boolean => Unit) => Unit): Unit = withTempDir { dir =>
    val tablePath = s"${dir.getCanonicalPath}/zero_copy"
    val hivePath = s"${dir.getCanonicalPath}/hive"
    val noStats = Map("hoodie.metadata.index.column.stats.enable" -> "false", "hoodie.metadata.index.partition.stats.enable" -> "false")
    def append(id: String): Unit = Seq((id, "native", "10", "001")).toDF(columns: _*).write.format("hudi")
      .options(commonOptions ++ noStats).option(TBL_NAME.key, "zero_copy").option(PARTITIONPATH_FIELD.key, "name")
      .option("hoodie.datasource.write.hive_style_partitioning", "true").mode(SaveMode.Append).save(tablePath)
    Seq(("100", "10", "001")).toDF("id", "price", "ts").write.parquet(s"$hivePath/name=cold")
    def changeRegistration(register: Boolean): Unit = {
      val client = HoodieCLIUtils.createHoodieWriteClient(spark, tablePath, noStats, None)
      try {
        val partitions = java.util.Collections.singletonList("name=cold")
        if (register) {
          ZeroCopyBootstrapPartitionRegistrar.register(client, org.apache.hudi.common.util.Option.of(hivePath), partitions)
        } else {
          ZeroCopyBootstrapPartitionRegistrar.unregister(client, partitions)
        }
      } finally {
        client.close()
      }
    }
    append("1")
    f(tablePath, s"${dir.getCanonicalPath}/checkpoint", append, changeRegistration)
  }

  test("streaming commit caps capture flow SQLConf and explicit options win") {
    withTempDir { dir =>
      val tablePath = s"${dir.getCanonicalPath}/flow_caps"
      (1 to 3).foreach(i => addData(tablePath, Seq((i.toString, "value", "10", "001"))))
      val key = DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key
      for (version <- Seq("6", "8"); prefix <- Seq("", "spark.")) {
        for (explicit <- Seq(false, true)) {
          var reader: org.apache.spark.sql.execution.streaming.Source = null
          withSQLConf(prefix + key -> "1") {
            reader = new org.apache.hudi.DefaultSource().createSource(spark.sqlContext,
              s"${dir.getCanonicalPath}/checkpoint-$version-$prefix-$explicit", None, "hudi",
              Map("path" -> tablePath, STREAMING_READ_TABLE_VERSION.key -> version) ++
                (if (explicit) Map(key -> "2") else Map.empty[String, String]))
          }
          val admission = reader.asInstanceOf[org.apache.spark.sql.connector.read.streaming.SupportsAdmissionControl]
          val end = HoodieSourceOffset.fromJson(admission.latestOffset(null, admission.getDefaultReadLimit).json())
          assert(batchIds(reader.getBatch(None, end)) == (if (explicit) Seq("1", "2") else Seq("1")))
        }
        withSQLConf(prefix + key -> "0") {
          intercept[IllegalArgumentException] { spark.readStream.format("hudi").load(tablePath) }
          assert(spark.readStream.format("hudi").option(key, "2").load(tablePath).isStreaming)
        }
      }
    }
  }

  for (mode <- Seq("BLOCK", "USE_TRANSITION_TIME"); skipCompact <- Seq(false, true)) {
    test(s"cap one drains V1 MOR with out-of-order compaction completion in $mode (skipCompact=$skipCompact)") {
      withTempDir { dir =>
        val tablePath = s"${dir.getCanonicalPath}/source"
        val metaClient = HoodieTableMetaClient.newTableBuilder()
          .setTableType(MERGE_ON_READ).setTableName(getTableName(tablePath))
          .setTableVersion(HoodieTableVersion.SIX).setRecordKeyFields("id").setOrderingFields("ts")
          .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)
        addData(tablePath, Seq(("1", "seed", "10", "000")), tableVersion = HoodieTableVersion.SIX)
        val seed = metaClient.reloadActiveTimeline().getCommitsTimeline.lastInstant().get()
        (1 to 4).foreach(i => addData(tablePath, Seq((i.toString, s"a$i", "10", "001")),
          enableInlineCompaction = i == 1, tableVersion = HoodieTableVersion.SIX))
        // V6 stores completion time in the instant file's mtime. Finish the compaction
        // after the later delta commits, reproducing the review's requested/completion inversion.
        val compaction = metaClient.reloadActiveTimeline().getCommitTimeline.filterCompletedInstants().lastInstant().get()
        val instantPath = java.nio.file.Paths.get(metaClient.getTimelinePath.toString,
          metaClient.getInstantFileNameGenerator.getFileName(compaction))
        java.nio.file.Files.setLastModifiedTime(instantPath,
          java.nio.file.attribute.FileTime.fromMillis(System.currentTimeMillis() + 10000))
        val timeline = metaClient.reloadActiveTimeline().getCommitsTimeline.filterCompletedInstants()
        val lastDelta = timeline.lastInstant().get()
        val reorderedCompaction = timeline.getCommitTimeline.lastInstant().get()
        assertTrue(reorderedCompaction.requestedTime() < lastDelta.requestedTime())
        assertTrue(reorderedCompaction.getCompletionTime > lastDelta.getCompletionTime)

        val batches = scala.collection.mutable.ArrayBuffer.empty[Seq[String]]
        val query = spark.readStream.format("hudi")
          .option(STREAMING_READ_TABLE_VERSION.key, HoodieTableVersion.SIX.versionCode().toString)
          .option(DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key, "1")
          .option(DataSourceReadOptions.INCREMENTAL_READ_HANDLE_HOLLOW_COMMIT.key, mode)
          .option(START_OFFSET.key, if (mode == "BLOCK") seed.requestedTime() else seed.getCompletionTime)
          .option(DataSourceReadOptions.INCREMENTAL_READ_SKIP_COMPACT.key, skipCompact.toString)
          .load(tablePath).writeStream.option("checkpointLocation", s"${dir.getCanonicalPath}/checkpoint")
          .foreachBatch { (batch: DataFrame, _: Long) =>
            batches += batch.select("id").collect().map(_.getString(0)).sorted.toSeq
            ()
          }.trigger(Trigger.ProcessingTime("100 milliseconds")).start()
        try {
          query.processAllAvailable()
          assertEquals(Seq(Seq("1"), Seq("2"), Seq("3"), Seq("4")), batches.filter(_.nonEmpty).toSeq)
          if (mode == "BLOCK") {
            val compactionOffset = HoodieSourceOffset(reorderedCompaction.requestedTime()).json
            assertEquals(!skipCompact, query.recentProgress.exists(_.sources.head.endOffset == compactionOffset))
          }
        } finally {
          query.stop()
        }
      }
    }
  }

  for ((tableType, version) <- Seq(COPY_ON_WRITE -> HoodieTableVersion.SIX, MERGE_ON_READ -> HoodieTableVersion.EIGHT)) {
    test(s"CDC streaming drains one $tableType commit per trigger on table version $version") {
      withTempDir { dir =>
        val tablePath = s"${dir.getCanonicalPath}/source"
        HoodieTableMetaClient.newTableBuilder()
          .setTableType(tableType).setTableName(getTableName(tablePath))
          .setTableVersion(version).setRecordKeyFields("id").setOrderingFields("ts")
          .setCDCEnabled(true).setCDCSupplementalLoggingMode("DATA_BEFORE_AFTER")
          .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)
        addData(tablePath, Seq(("1", "a1", "10", "000")), tableVersion = version)
        addData(tablePath, Seq(("2", "a2", "10", "000")), tableVersion = version)
        addData(tablePath, Seq(("1", "a1", "11", "001")), tableVersion = version)
        Seq("0", "-1", "garbage", "2147483648").foreach { value =>
          intercept[IllegalArgumentException] {
            spark.readStream.format("hudi")
              .option(DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key, value).load(tablePath)
          }
        }
        val batches = scala.collection.mutable.ArrayBuffer.empty[Seq[Row]]
        val query = spark.readStream.format("hudi")
          .option(STREAMING_READ_TABLE_VERSION.key, version.versionCode().toString)
          .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
          .option(DataSourceReadOptions.INCREMENTAL_FORMAT.key, DataSourceReadOptions.INCREMENTAL_FORMAT_CDC_VAL)
          .option(DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key, "1")
          .load(tablePath).writeStream.option("checkpointLocation", s"${dir.getCanonicalPath}/checkpoint")
          .foreachBatch { (batch: DataFrame, _: Long) =>
            batches += batch.selectExpr("op", "get_json_object(after, '$.id')",
              "get_json_object(before, '$.price')", "get_json_object(after, '$.price')").collect().toSeq
            ()
          }.trigger(Trigger.AvailableNow()).start()
        try {
          assertTrue(query.awaitTermination(60000))
          assertEquals(Seq(Seq(Row("i", "1", null, "10")), Seq(Row("i", "2", null, "10")),
            Seq(Row("u", "1", "10", "11"))), batches.toSeq)
        } finally {
          query.stop()
        }
      }
    }
  }

  test("test cow stream source") {
    withTempDir { inputDir =>
      val tablePath = s"${inputDir.getCanonicalPath}/test_cow_stream"
      HoodieTableMetaClient.newTableBuilder()
        .setTableType(COPY_ON_WRITE)
        .setTableName(getTableName(tablePath))
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      addData(tablePath, Seq(("1", "a1", "10", "000")))
      val df = spark.readStream
        .format("org.apache.hudi")
        .load(tablePath)
        .select("id", "name", "price", "ts")

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(Seq(Row("1", "a1", "10", "000")), lastOnly = true, isSorted = false),
        StopStream,

        addDataToQuery(tablePath, Seq(("1", "a1", "12", "000"))),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(Seq(Row("1", "a1", "12", "000")), lastOnly = true, isSorted = false),

        addDataToQuery(tablePath,
          Seq(("2", "a2", "12", "000"),
            ("3", "a3", "12", "000"),
            ("4", "a4", "12", "000"))),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(
          Seq(Row("2", "a2", "12", "000"),
            Row("3", "a3", "12", "000"),
            Row("4", "a4", "12", "000")),
          lastOnly = true, isSorted = false),
        StopStream,

        addDataToQuery(tablePath, Seq(("5", "a5", "12", "000"))),
        addDataToQuery(tablePath, Seq(("6", "a6", "12", "000"))),
        addDataToQuery(tablePath, Seq(("5", "a5", "15", "000"))),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(
          Seq(Row("6", "a6", "12", "000"),
            Row("5", "a5", "15", "000")),
          lastOnly = true, isSorted = false)
      )
    }
  }

  test("test mor stream source") {
    withTempDir { inputDir =>
      val tablePath = s"${inputDir.getCanonicalPath}/test_mor_stream"
      HoodieTableMetaClient.newTableBuilder()
        .setTableType(MERGE_ON_READ)
        .setTableName(getTableName(tablePath))
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      addData(tablePath, Seq(("1", "a1", "10", "000")))
      val df = spark.readStream
        .format("org.apache.hudi")
        .load(tablePath)
        .select("id", "name", "price", "ts")

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(Seq(Row("1", "a1", "10", "000")), lastOnly = true, isSorted = false),
        StopStream,

        addDataToQuery(tablePath,
          Seq(("2", "a2", "12", "000"),
            ("3", "a3", "12", "000"),
            ("2", "a2", "10", "001"))),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(
          Seq(Row("3", "a3", "12", "000"),
            Row("2", "a2", "10", "001")),
          lastOnly = true, isSorted = false),
        StopStream,

        addDataToQuery(tablePath, Seq(("5", "a5", "12", "000"))),
        addDataToQuery(tablePath, Seq(("6", "a6", "12", "000"))),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(
          Seq(Row("5", "a5", "12", "000"),
            Row("6", "a6", "12", "000")),
          lastOnly = true, isSorted = false)
      )
    }
  }

  test("Test cow from latest offset") {
    withTempDir { inputDir =>
      val tablePath = s"${inputDir.getCanonicalPath}/test_cow_stream"
      HoodieTableMetaClient.newTableBuilder()
        .setTableType(COPY_ON_WRITE)
        .setTableName(getTableName(tablePath))
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      addData(tablePath, Seq(("1", "a1", "10", "000")))
      val df = spark.readStream
        .format("org.apache.hudi")
        .option(START_OFFSET.key(), "latest")
        .load(tablePath)
        .select("id", "name", "price", "ts")

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        // Start from the latest, should contains no data
        CheckAnswerRows(Seq(), lastOnly = true, isSorted = false),
        StopStream,

        addDataToQuery(tablePath, Seq(("2", "a1", "12", "000"))),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(Seq(Row("2", "a1", "12", "000")), lastOnly = false, isSorted = false)
      )
    }
  }

  test("Test cow from specified offset") {
    withTempDir { inputDir =>
      val tablePath = s"${inputDir.getCanonicalPath}/test_cow_stream"
      val metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(COPY_ON_WRITE)
        .setTableName(getTableName(tablePath))
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      addData(tablePath, Seq(("1", "a1", "10", "000")))
      addData(tablePath, Seq(("2", "a1", "11", "001")))
      addData(tablePath, Seq(("3", "a1", "12", "002")))

      val timestamp =
        metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants()
          .firstInstant().get().getCompletionTime

      val df = spark.readStream
        .format("org.apache.hudi")
        .option(START_OFFSET.key(), timestamp)
        .load(tablePath)
        .select("id", "name", "price", "ts")

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        // Start after the first commit
        CheckAnswerRows(Seq(Row("2", "a1", "11", "001"), Row("3", "a1", "12", "002")), lastOnly = true, isSorted = false)
      )
    }
  }

  for (limit <- Seq(None, Some("1"))) {
    test(s"MOR streaming drains a backlog with clustering (commit cap=$limit)") {
      withTempDir { dir =>
        val tablePath = s"${dir.getCanonicalPath}/test_mor_stream_cluster"
        val metaClient = HoodieTableMetaClient.newTableBuilder()
          .setTableType(MERGE_ON_READ)
          .setTableName(getTableName(tablePath))
          .setRecordKeyFields("id")
          .setOrderingFields("ts")
          .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

        addData(tablePath, Seq(("1", "a1", "10", "000")))
        addData(tablePath, Seq(("2", "a1", "11", "001")))
        addData(tablePath, Seq(("3", "a1", "12", "002")))
        addData(tablePath, Seq(("4", "a1", "13", "003")), enableInlineCluster = true)
        addData(tablePath, Seq(("5", "a1", "14", "004")))

        val timeline = metaClient.reloadActiveTimeline().getCommitsTimeline.filterCompletedInstants()
        val clustering = timeline.getLastClusteringInstant
        assertTrue(clustering.isPresent, "Expected a completed clustering instant in the backlog")
        val start = timeline.firstInstant().get().getCompletionTime
        val batches = scala.collection.mutable.ArrayBuffer.empty[Seq[Row]]
        val query = spark.readStream.format("hudi")
          .option(START_OFFSET.key, start)
          .options(limit.map(DataSourceReadOptions.STREAMING_MAX_COMMITS_PER_TRIGGER.key -> _).toMap)
          .load(tablePath).select("id", "name", "price", "ts")
          .writeStream.option("checkpointLocation", s"${dir.getCanonicalPath}/checkpoint")
          .foreachBatch { (batch: DataFrame, _: Long) =>
            batches += batch.collect().sortBy(_.getString(0)).toSeq
            ()
          }.trigger(Trigger.AvailableNow()).start()
        try {
          assertTrue(query.awaitTermination(60000))
          val expected = Seq(Row("2", "a1", "11", "001"), Row("3", "a1", "12", "002"),
            Row("4", "a1", "13", "003"), Row("5", "a1", "14", "004"))
          if (limit.isDefined) {
            assertEquals(expected.map(Seq(_)), batches.filter(_.nonEmpty).toSeq)
            val clusteringOffset = HoodieSourceOffset(clustering.get().getCompletionTime).json
            assertTrue(query.recentProgress.exists(_.sources.head.endOffset == clusteringOffset),
              "Clustering should consume an admission slot even though it emits no new rows")
          } else {
            assertEquals(Seq(expected), batches.toSeq)
          }
        } finally {
          query.stop()
        }
      }
    }
  }

  test("test mor stream source with compaction") {
    Array("true", "false").foreach(skipCompact => {
      withTempDir { inputDir =>
        val tablePath = s"${inputDir.getCanonicalPath}/test_mor_stream_$skipCompact"
        val metaClient = HoodieTableMetaClient.newTableBuilder()
          .setTableType(MERGE_ON_READ)
          .setTableName(getTableName(tablePath))
          .setRecordKeyFields("id")
          .setOrderingFields("ts")
          .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

        addData(tablePath, Seq(("1", "a1", "10", "000")))
        val df = spark.readStream
          .format("org.apache.hudi")
          .option(DataSourceReadOptions.INCREMENTAL_READ_SKIP_COMPACT.key(), skipCompact)
          .load(tablePath)
          .select("id", "name", "price", "ts")

        addData(tablePath,
          Seq(("1", "a2", "12", "000"),
            ("2", "a3", "12", "000")))
        addData(tablePath, Seq(("2", "a5", "12", "000"), ("1", "a6", "12", "001")))
        // trigger compaction
        addData(tablePath, Seq(("3", "a6", "12", "000")), enableInlineCompaction = true)

        testStream(df)(
          AssertOnQuery {q => q.processAllAvailable(); true },
          CheckAnswerRows(Seq(Row("1", "a6", "12", "001"),
            Row("2", "a5", "12", "000"),
            Row("3", "a6", "12", "000")), lastOnly = true, isSorted = false),
          StopStream
        )
        assertTrue(metaClient.reloadActiveTimeline
          .filter(JavaConversions.getPredicate(
            e => e.isCompleted && HoodieTimeline.COMMIT_ACTION.equals(e.getAction)))
          .countInstants() > 0)
      }
    })
  }

  /**
   * Exercises the legacy incremental streaming path in [[HoodieStreamSourceV1]] (table version
   * below EIGHT) and [[HoodieStreamSourceV2]] (table version EIGHT and above), taken when the file
   * group reader is disabled. This drives the standalone incremental relations
   * ([[IncrementalRelationV1]] / [[MergeOnReadIncrementalRelationV1]] for version 6,
   * [[IncrementalRelationV2]] / [[MergeOnReadIncrementalRelationV2]] for version 8) via `getBatch`,
   * rather than the newer HadoopFsRelation factory path.
   */
  private def testLegacyIncrementalStreamSource(tableType: HoodieTableType,
                                                tableVersion: HoodieTableVersion): Unit = {
    withTempDir { inputDir =>
      val tablePath = s"${inputDir.getCanonicalPath}/test_${tableType.name}_v${tableVersion.versionCode}_legacy_stream"
      HoodieTableMetaClient.newTableBuilder()
        .setTableType(tableType)
        .setTableName(getTableName(tablePath))
        .setTableVersion(tableVersion)
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      addData(tablePath, Seq(("1", "a1", "10", "000")), tableVersion = tableVersion)
      val df = spark.readStream
        .format("org.apache.hudi")
        .option(WRITE_TABLE_VERSION.key, tableVersion.versionCode().toString)
        .option(STREAMING_READ_TABLE_VERSION.key, tableVersion.versionCode().toString)
        // force the legacy (non file-group-reader) incremental relation path
        .option(HoodieReaderConfig.FILE_GROUP_READER_ENABLED.key, "false")
        .load(tablePath)
        .select("id", "name", "price", "ts")

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(Seq(Row("1", "a1", "10", "000")), lastOnly = true, isSorted = false),
        StopStream,

        addDataToQuery(tablePath,
          Seq(("2", "a2", "12", "000"),
            ("3", "a3", "12", "000")),
          tableVersion = tableVersion),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        // The legacy branch of getBatch materializes the micro batch from an RDD via
        // internalCreateDataFrame, so the physical plan is a "Scan ExistingRDD"; this fails if the
        // legacy branch is dropped and the source silently falls back to the file group reader
        // path, which scans a HadoopFsRelation ("FileScan" / "Scan parquet") instead.
        AssertOnQuery { q =>
          val plan = q.lastExecution.executedPlan.toString
          assertTrue(plan.contains("Scan ExistingRDD"),
            "expected the legacy RDD-backed incremental batch, but got plan: " + plan)
          assertTrue(!plan.contains("FileScan"),
            "expected no file-group-reader HadoopFsRelation scan, but got plan: " + plan)
          true
        },
        CheckAnswerRows(
          Seq(Row("2", "a2", "12", "000"),
            Row("3", "a3", "12", "000")),
          lastOnly = true, isSorted = false),
        StopStream,

        // inline clustering on this write lands a replacecommit inside the next getBatch span, which
        // reaches the replaced-file-group filtering of the legacy incremental relations
        addDataToQuery(tablePath, Seq(("4", "a4", "13", "000")), enableInlineCluster = true,
          tableVersion = tableVersion),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(Seq(Row("4", "a4", "13", "000")), lastOnly = true, isSorted = false)
      )
    }
  }

  test("test cow stream source with legacy file group reader disabled") {
    testLegacyIncrementalStreamSource(COPY_ON_WRITE, HoodieTableVersion.SIX)
  }

  test("test mor stream source with legacy file group reader disabled") {
    testLegacyIncrementalStreamSource(MERGE_ON_READ, HoodieTableVersion.SIX)
  }

  test("test cow stream source with legacy file group reader disabled on table version 8") {
    testLegacyIncrementalStreamSource(COPY_ON_WRITE, HoodieTableVersion.EIGHT)
  }

  test("test mor stream source with legacy file group reader disabled on table version 8") {
    testLegacyIncrementalStreamSource(MERGE_ON_READ, HoodieTableVersion.EIGHT)
  }

  /**
   * #19578: with the file group reader disabled, MOR streaming batches materialize through
   * [[HoodieMergeOnReadRDDV2]], the only user-facing path reading shredded variant base files
   * without a catalyst schema. The first stream covers the base-only split (first batch) and the
   * log-only split (second batch); the second stream covers the merged base + log split.
   *
   * The table carries a variant one struct member down, force-shredded exactly like a top-level
   * one. With a top-level `v` beside it the base-only split is re-routed to the file group reader
   * (HoodieMergeOnReadRDDV2.shouldRerouteVariantSplit), while the nested-only leg keeps that split
   * on requiredSchemaReaderSkipMerging - Spark's own parquet reader with a native VariantType
   * request one struct member down, which the Spark 4.1+ parquet reader reconstructs out of the
   * shredded group; the vectorized one at stock settings, as the legacy file format inherits
   * ParquetFileFormat.supportBatch and VariantType is atomic (#19775). That second leg is the one
   * HoodieMergeOnReadRDDV2's comment relies on.
   */
  private def testLegacyShreddedVariantStream(withTopLevelVariant: Boolean): Unit = {
    assume(HoodieSparkUtils.gteqSpark4_1, "Shredded variant base-file read requires Spark 4.1 or higher")

    withTempDir { inputDir =>
      val suffix = if (withTopLevelVariant) "" else "_nested_only"
      val tablePath = s"${inputDir.getCanonicalPath}/test_mor_variant_legacy_stream$suffix"
      HoodieTableMetaClient.newTableBuilder()
        .setTableType(MERGE_ON_READ)
        .setTableName(getTableName(tablePath))
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      // Whether the top-level `v` column exists at all is decided here and nowhere else: on the
      // nested-only leg the table is (id, s, ts) and every write, projection and expected row
      // below drops it.
      def rowSql(id: Int, topLevelKey: String, nestedKey: String, ts: Long): String = {
        val topLevelCol = if (withTopLevelVariant) s"""parse_json('{"key":"$topLevelKey"}') as v, """ else ""
        s"""select $id as id, ${topLevelCol}named_struct('inner', """ +
          s"""parse_json('{"key":"$nestedKey"}')) as s, ${ts}L as ts"""
      }

      def expectedRow(id: Int, topLevelKey: String, nestedKey: String, ts: Long): Row = {
        val topLevel = if (withTopLevelVariant) Seq(s"""{"key":"$topLevelKey"}""") else Seq.empty
        Row((Seq[Any](id) ++ topLevel ++ Seq(s"""{"key":"$nestedKey"}""", ts)): _*)
      }

      // INMEMORY index routes MOR inserts to log files, so the first base file is the
      // compaction's SHREDDED one; compact = true trips inline compaction on that write.
      def addVariantData(valuesSql: String, compact: Boolean): Unit = {
        // The write must use the short name: it resolves to Spark4DefaultSource, the only
        // provider overriding CreatableRelationProvider.supportsDataType to accept VariantType.
        // The fully qualified "org.apache.hudi" resolves to DefaultSource (short name "hudi_v1"),
        // which has no override, so DataSource.planForWriting on Spark 4.x rejects the variant
        // column with UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE.
        spark.sql(valuesSql).write.format("hudi")
          .options(commonOptions)
          .option(TBL_NAME.key, getTableName(tablePath))
          .option(TABLE_TYPE.key, MERGE_ON_READ.name)
          .option("hoodie.index.type", "INMEMORY")
          .option("hoodie.parquet.variant.write.shredding.enabled", "true")
          .option("hoodie.parquet.variant.force.shredding.schema.for.test", "key string")
          .option(HoodieCompactionConfig.INLINE_COMPACT.key, compact.toString)
          .option(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key, "2")
          .mode(SaveMode.Append)
          .save(tablePath)
      }

      // The read keeps the fully qualified name: it goes through StreamSourceProvider, which
      // never calls supportsDataType.
      def variantStreamDf(): DataFrame = {
        val topLevel = if (withTopLevelVariant) Seq("cast(v as string) as v") else Seq.empty
        spark.readStream
          .format("org.apache.hudi")
          // force the legacy (non file-group-reader) incremental relation path
          .option(HoodieReaderConfig.FILE_GROUP_READER_ENABLED.key, "false")
          .load(tablePath)
          .selectExpr((Seq("id") ++ topLevel ++ Seq("cast(s.inner as string) as inner", "ts")): _*)
      }

      // The legacy branch of getBatch materializes the micro batch from an RDD via
      // internalCreateDataFrame, so the physical plan is a "Scan ExistingRDD"; this fails if the
      // legacy branch is dropped and the source silently falls back to the file group reader
      // path, which scans a HadoopFsRelation ("FileScan" / "Scan parquet") instead.
      val assertLegacyRddPlan = AssertOnQuery { q =>
        val plan = q.lastExecution.executedPlan.toString
        assertTrue(plan.contains("Scan ExistingRDD"),
          "expected the legacy RDD-backed incremental batch, but got plan: " + plan)
        assertTrue(!plan.contains("FileScan"),
          "expected no file-group-reader HadoopFsRelation scan, but got plan: " + plan)
        true
      }

      addVariantData(rowSql(1, "v1", "n1", 1000L), compact = false)
      addVariantData(rowSql(2, "v2", "n2", 1000L), compact = true)
      // Pin that the compacted base file is shredded at every depth the leg carries: without it
      // the streams below would pass just the same over an unshredded base and pin nothing about
      // shredded reads. The listing goes through FSUtils.isBaseFile rather than a ".parquet"
      // suffix test, which a native parquet log file (<fileId>_<token>_<instant>_<v>.log.parquet)
      // also matches - so the assertion would hold even if inline compaction never ran.
      val conf = spark.sessionState.newHadoopConf()
      val baseFiles = new Path(tablePath).getFileSystem(conf).listStatus(new Path(tablePath))
        .map(_.getPath).filter(p => FSUtils.isBaseFile(p.getName))
      assertTrue(baseFiles.nonEmpty,
        "expected a compacted BASE file under " + tablePath + " (log files excluded)")
      baseFiles.foreach { file =>
        val reader = ParquetFileReader.open(HadoopInputFile.fromPath(file, conf))
        val footer = try reader.getFooter.getFileMetaData.getSchema finally reader.close()
        // getFieldIndex + getType(int): the String overload of getType is ambiguous from Scala.
        val s = footer.getType(footer.getFieldIndex("s")).asGroupType()
        val inner = s.getType(s.getFieldIndex("inner")).asGroupType()
        assertTrue(inner.containsField("typed_value"), "s.inner must be shredded in " + file + ":\n" + footer)
        if (withTopLevelVariant) {
          val v = footer.getType(footer.getFieldIndex("v")).asGroupType()
          assertTrue(v.containsField("typed_value"), "v must be shredded in " + file + ":\n" + footer)
        } else {
          // The absence of `v` is what keeps shouldRerouteVariantSplit false on this leg.
          assertTrue(!footer.containsField("v"),
            "the nested-only leg must not carry a top-level v in " + file + ":\n" + footer)
        }
      }

      testStream(variantStreamDf())(
        // Base-only split: this batch spans both deltacommits and the compaction commit, whose
        // affected files resolve to the compacted shredded base file with no log on top. With a
        // top-level `v` this is the split shouldRerouteVariantSplit sends to the file group
        // reader; without one it stays on requiredSchemaReaderSkipMerging, the leg that pins the
        // nested-shredded base read by Spark's own parquet reader.
        AssertOnQuery { q => q.processAllAvailable(); true },
        assertLegacyRddPlan,
        CheckAnswerRows(Seq(
          expectedRow(1, "v1", "n1", 1000L),
          expectedRow(2, "v2", "n2", 1000L)),
          lastOnly = true, isSorted = false),
        StopStream,

        // Log-only split: MergeOnReadIncrementalRelationV2 builds its file system view out of the
        // span's affected files alone, and this span covers only the update deltacommit, so the
        // slice is the appended log file with no base file.
        AssertOnQuery { _ =>
          addVariantData(rowSql(1, "v1-updated", "n1-updated", 1001L), compact = false)
          true
        },
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswerRows(Seq(expectedRow(1, "v1-updated", "n1-updated", 1001L)),
          lastOnly = true, isSorted = false)
      )

      // Merged split: a fresh testStream over a fresh streaming DataFrame gets its own
      // checkpoint, so it replays from the INIT offset and its first batch spans the compaction
      // commit and the update deltacommit together. Only such a span puts the shredded base file
      // and the update log file in one affected-file list, giving the base + log slice that
      // neither batch above produces.
      testStream(variantStreamDf())(
        AssertOnQuery { q => q.processAllAvailable(); true },
        assertLegacyRddPlan,
        CheckAnswerRows(Seq(
          expectedRow(1, "v1-updated", "n1-updated", 1001L),
          expectedRow(2, "v2", "n2", 1000L)),
          lastOnly = true, isSorted = false)
      )
    }
  }

  test("test mor stream source reads shredded variant with legacy file group reader disabled") {
    testLegacyShreddedVariantStream(withTopLevelVariant = true)
  }

  test("test mor stream source reads a nested-only shredded variant with legacy file group reader disabled") {
    testLegacyShreddedVariantStream(withTopLevelVariant = false)
  }

  private def testCheckpointTranslation(tableName: String,
                                        tableType: HoodieTableType,
                                        writeTableVersion: HoodieTableVersion,
                                        streamingReadVersions: List[Int]): Unit = {
    withTempDir { inputDir =>
      val tablePath = s"${inputDir.getCanonicalPath}/$tableName"
      val metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(tableType)
        .setTableName(getTableName(tablePath))
        .setTableVersion(writeTableVersion)
        .setRecordKeyFields("id")
        .setOrderingFields("ts")
        .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)

      // Add initial data
      addData(tablePath, Seq(("1", "a1", "10", "000")), tableVersion = writeTableVersion)
      addData(tablePath, Seq(("2", "a1", "11", "001")), tableVersion = writeTableVersion)
      addData(tablePath, Seq(("3", "a1", "12", "002")), tableVersion = writeTableVersion)

      // Add update for MOR tests
      if (tableType == MERGE_ON_READ) {
        addData(tablePath, Seq(("2", "a2_updated", "16", "003")), tableVersion = writeTableVersion)
      }

      val instants = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants.getInstants
      val expectedInstantCount = if (tableType == MERGE_ON_READ) 4 else 3
      assertEquals(expectedInstantCount, instants.size())

      val startTimestampIndex = if (tableType == MERGE_ON_READ) 2 else 1
      val startTimestamp = instants.get(startTimestampIndex).requestedTime

      for (streamingReadTableVersion <- streamingReadVersions) {
        val df = spark.readStream
          .format("org.apache.hudi")
          .option(START_OFFSET.key, startTimestamp)
          .option(WRITE_TABLE_VERSION.key, writeTableVersion.versionCode().toString)
          .option(STREAMING_READ_TABLE_VERSION.key, streamingReadTableVersion.toString)
          .load(tablePath)
          .select("id", "name", "price", "ts")

        val expectedRows = if (tableType == MERGE_ON_READ) {
          if (streamingReadTableVersion == HoodieTableVersion.current().versionCode()) {
            Seq(Row("3", "a1", "12", "002"), Row("2", "a2_updated", "16", "003"))
          } else {
            Seq(Row("2", "a2_updated", "16", "003"))
          }
        } else {
          if (streamingReadTableVersion == HoodieTableVersion.current().versionCode()) {
            Seq(Row("2", "a1", "11", "001"), Row("3", "a1", "12", "002"))
          } else {
            Seq(Row("3", "a1", "12", "002"))
          }
        }

        testStream(df)(
          AssertOnQuery { q => q.processAllAvailable(); true },
          CheckAnswerRows(expectedRows, lastOnly = true, isSorted = false)
        )
      }
    }
  }

  test("Test checkpoint translation on COW table") {
    testCheckpointTranslation(
      "test_cow_stream_ckpt",
      COPY_ON_WRITE,
      HoodieTableVersion.current(),
      List(HoodieTableVersion.SIX.versionCode(), HoodieTableVersion.current().versionCode())
    )
  }

  test("Test checkpoint translation on MOR table") {
    testCheckpointTranslation(
      "test_mor_stream_ckpt",
      MERGE_ON_READ,
      HoodieTableVersion.current(),
      List(HoodieTableVersion.SIX.versionCode(), HoodieTableVersion.current().versionCode())
    )
  }

  test("Test checkpoint translation on COW table with table version 6") {
    testCheckpointTranslation(
      "test_cow_stream_ckpt_v6",
      COPY_ON_WRITE,
      HoodieTableVersion.SIX,
      List(HoodieTableVersion.SIX.versionCode())
    )
  }

  test("Test checkpoint translation on MOR table with table version 6") {
    testCheckpointTranslation(
      "test_mor_stream_ckpt_v6",
      MERGE_ON_READ,
      HoodieTableVersion.SIX,
      List(HoodieTableVersion.SIX.versionCode())
    )
  }

  test("pin requested-time source version across a v6 to v8 upgrade") {
    withTempDir { dir =>
      val tablePath = s"${dir.getCanonicalPath}/upgrade"
      addData(tablePath, Seq(("1", "old", "10", "001")), tableVersion = HoodieTableVersion.SIX)
      def source(version: Option[String]): org.apache.spark.sql.execution.streaming.Source = {
        val options = Map("path" -> tablePath) ++ version.map(STREAMING_READ_TABLE_VERSION.key() -> _)
        new org.apache.hudi.DefaultSource().createSource(spark.sqlContext,
          s"${dir.getCanonicalPath}/checkpoint", None, "hudi", options)
      }
      val saved = source(Some("6")).getOffset.get
      addData(tablePath, Seq(("2", "new", "20", "002")), tableVersion = HoodieTableVersion.EIGHT)
      val switched = source(None)
      assert(intercept[org.apache.hudi.exception.HoodieException] {
        batchIds(switched.getBatch(Some(saved), switched.getOffset.get))
      }.getMessage.contains("saved offset"))
      val pinned = source(Some("6"))
      assert(batchIds(pinned.getBatch(Some(saved), pinned.getOffset.get)) == Seq("2"))
    }
  }

  Seq("6", "8").foreach { readVersion =>
    test(s"restored write checkpoint is rejected: readVersion=$readVersion") {
      withTempDir { dir =>
        val tablePath = s"${dir.getCanonicalPath}/restore"
        addData(tablePath, Seq(("1", "kept", "10", "001")))
        val metaClient = HoodieTableMetaClient.builder()
          .setConf(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()))
          .setBasePath(tablePath).build()
        val restoreTime = metaClient.getActiveTimeline.getWriteTimeline.filterCompletedInstants().lastInstant().get().requestedTime()
        addData(tablePath, Seq(("2", "removed", "20", "002")))
        val reader = new org.apache.hudi.DefaultSource().createSource(spark.sqlContext,
          s"${dir.getCanonicalPath}/checkpoint", None, "hudi",
          Map("path" -> tablePath, STREAMING_READ_TABLE_VERSION.key() -> readVersion))
        val saved = reader.getOffset.get
        spark.sql(s"call restore_to_instant(path => '$tablePath', instant_time => '$restoreTime')").collect()
        addData(tablePath, Seq(("3", "next", "30", "003")))
        assert(intercept[org.apache.hudi.exception.HoodieException] {
          batchIds(reader.getBatch(Some(saved), reader.getOffset.get))
        }.getMessage.contains("saved offset"))
      }
    }
  }

  Seq("READ_UPTO_LATEST_COMMIT", "READ_LATEST").foreach { recoveryStrategy =>
    test(s"restart failed batch with $recoveryStrategy then return to FAIL") {
      withSQLConf(DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> "FAIL") {
        withTempDir { dir =>
          val tablePath = s"${dir.getCanonicalPath}/restart"
          addData(tablePath, Seq(("1", "old", "10", "001")))
          val df = spark.readStream.format("hudi").load(tablePath).select("id")
          val recoveryRows = if (recoveryStrategy == "READ_LATEST") Seq(Row("1")) else Seq(Row("1"), Row("2"))
          testStream(df)(
            StartStream(additionalConfs = Map(DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> "FAIL")),
            AssertOnQuery { q => q.processAllAvailable(); true },
            CheckAnswerRows(Seq(Row("1")), lastOnly = false, isSorted = false),
            StopStream,
            AssertOnQuery { _ =>
              Seq(("2", "replacement", "20", "002")).toDF(columns: _*).write.format("hudi")
                .options(commonOptions).option(TBL_NAME.key, "restart")
                .option("hoodie.datasource.write.operation", "insert_overwrite_table")
                .mode(SaveMode.Append).save(tablePath)
              true
            },
            StartStream(additionalConfs = Map(DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> "FAIL")),
            // StreamTest checks exact classes; the safety exception is intentionally private.
            ExpectFailure[Throwable]()(scala.reflect.ClassTag(
              Class.forName("org.apache.spark.sql.hudi.streaming.HoodieStreamingSourceSafety$RebuildRequired"))),
            StartStream(additionalConfs = Map(DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> recoveryStrategy)),
            AssertOnQuery { q => q.processAllAvailable(); true },
            CheckAnswerRows(recoveryRows, lastOnly = false, isSorted = false),
            StopStream,
            addDataToQuery(tablePath, Seq(("3", "next", "30", "003"))),
            StartStream(additionalConfs = Map(DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> "FAIL")),
            AssertOnQuery { q => q.processAllAvailable(); true },
            CheckAnswerRows(recoveryRows :+ Row("3"), lastOnly = false, isSorted = false)
          )
        }
      }
    }
  }

  Seq(COPY_ON_WRITE, MERGE_ON_READ).foreach { tableType =>
    Seq(false, true).foreach { completionTime =>
      test(s"guarded source requires recovery after partition overwrite: $tableType completionTime=$completionTime") {
        withTempDir { dir =>
          val tablePath = s"${dir.getCanonicalPath}/partitioned"
          val options = commonOptions ++ Map(
            PARTITIONPATH_FIELD.key -> "name", TBL_NAME.key -> "partitioned",
            TABLE_TYPE.key -> tableType.name())
          Seq(("1", "reloaded", "10", "001"), ("2", "retained", "20", "001"))
            .toDF(columns: _*).write.format("hudi").options(options).mode(SaveMode.Append).save(tablePath)
          val metaClient = HoodieTableMetaClient.builder()
            .setConf(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()))
            .setBasePath(tablePath).build()
          def source(strategy: String = "FAIL"): org.apache.spark.sql.execution.streaming.Source = {
            val readOptions = options ++ Map("path" -> tablePath,
              DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> strategy)
            val checkpoint = s"${dir.getCanonicalPath}/checkpoint"
            if (completionTime) {
              new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV2(spark.sqlContext,
                metaClient, checkpoint, None, readOptions,
                org.apache.spark.sql.hudi.streaming.HoodieEarliestOffsetRangeLimit, HoodieTableVersion.current())
            } else {
              new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV1(spark.sqlContext,
                metaClient, checkpoint, None, readOptions,
                org.apache.spark.sql.hudi.streaming.HoodieEarliestOffsetRangeLimit, HoodieTableVersion.current())
            }
          }
          val reader = source()
          val saved = reader.getOffset.get
          Seq(("3", "reloaded", "30", "002")).toDF(columns: _*).write.format("hudi")
            .options(options).option("hoodie.datasource.write.operation", "insert_overwrite")
            .mode(SaveMode.Append).save(tablePath)
          val end = reader.getOffset.get
          val error = intercept[org.apache.hudi.exception.HoodieException] {
            batchIds(reader.getBatch(Some(saved), end))
          }
          assert(error.getMessage.contains("logical reset"))
          // Snapshot recovery includes the untouched partition; skip recovery drops the new row too.
          assert(batchIds(source("READ_UPTO_LATEST_COMMIT").getBatch(Some(saved), end)) == Seq("2", "3"))
          assert(batchIds(source("READ_LATEST").getBatch(Some(saved), end)).isEmpty)
          val pending = metaClient.getInstantGenerator.createNewInstant(
            org.apache.hudi.common.table.timeline.HoodieInstant.State.INFLIGHT,
            HoodieTimeline.COMMIT_ACTION, "20000101000000000")
          metaClient.getActiveTimeline.createNewInstant(pending)
          val pendingPlan = source("READ_UPTO_LATEST_COMMIT").getBatch(Some(saved), end)
          assert(pendingPlan.isStreaming)
          assert(intercept[org.apache.hudi.exception.HoodieException] {
            batchIds(pendingPlan)
          }.getMessage.contains("pending write"))
          val pendingPath = new Path(metaClient.getTimelinePath.toString,
            metaClient.getInstantFileNameGenerator.getFileName(pending))
          assert(pendingPath.getFileSystem(spark.sessionState.newHadoopConf()).delete(pendingPath, false))
          val cleanTime = "20990101000000000"
          val clean = metaClient.getInstantGenerator.createNewInstant(
            org.apache.hudi.common.table.timeline.HoodieInstant.State.INFLIGHT, HoodieTimeline.CLEAN_ACTION, cleanTime)
          val metadata = org.apache.hudi.avro.model.HoodieCleanMetadata.newBuilder()
            .setVersion(1).setTimeTakenInMillis(1).setTotalFilesDeleted(1).setStartCleanTime(cleanTime)
            .setEarliestCommitToRetain(cleanTime).setPartitionMetadata(new java.util.HashMap()).build()
          metaClient.reloadActiveTimeline().createNewInstant(clean)
          val completedClean = completeTestInstant(metaClient, clean, metadata, "20990101000000001")
          // Service completion cannot advance newly produced offsets.
          assert(source().getOffset.get == end)
          val legacyEnd = org.apache.spark.sql.hudi.streaming.HoodieSourceOffset(
            if (completionTime) completedClean.getCompletionTime else completedClean.requestedTime())
          val legacyReader = source()
          assert(legacyReader.getBatch(Some(end), legacyEnd).isStreaming)
          assert(legacyReader.getOffset.get == legacyEnd)
          assert(batchIds(legacyReader.getBatch(Some(legacyEnd), legacyEnd)).isEmpty)
          val cleanedPlan = source("READ_UPTO_LATEST_COMMIT").getBatch(Some(saved), end)
          assert(cleanedPlan.isStreaming)
          assert(intercept[org.apache.hudi.exception.HoodieException] {
            batchIds(cleanedPlan)
          }.getMessage.contains("recorded batch end is outside cleaner retention"))
          assert(batchIds(source("READ_LATEST").getBatch(Some(saved), end)).isEmpty)
        }
      }

      test(s"guarded source rejects resets and recreation: $tableType completionTime=$completionTime") {
        withTempDir { dir =>
          val tablePath = s"${dir.getCanonicalPath}/guarded"
          val conf = HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf())
          def initialize(): HoodieTableMetaClient = HoodieTableMetaClient.newTableBuilder()
            .setTableType(tableType).setTableName("guarded").setRecordKeyFields("id")
            .setOrderingFields("ts").initTable(conf, tablePath)
          val metaClient = initialize()
          addData(tablePath, Seq(("1", "old", "10", "001")))
          def source(strategy: Option[String] = None): org.apache.spark.sql.execution.streaming.Source = {
            val options = commonOptions + ("path" -> tablePath) ++ strategy.map { value =>
              DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> value
            }
            val checkpoint = s"${dir.getCanonicalPath}/checkpoint"
            if (completionTime) {
              new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV2(spark.sqlContext,
                metaClient, checkpoint, None, options,
                org.apache.spark.sql.hudi.streaming.HoodieEarliestOffsetRangeLimit,
                HoodieTableVersion.current())
            } else {
              new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV1(spark.sqlContext,
                metaClient, checkpoint, None, options,
                org.apache.spark.sql.hudi.streaming.HoodieEarliestOffsetRangeLimit,
                HoodieTableVersion.current())
            }
          }
          val reader = source()
          val saved = reader.getOffset.get
          addData(tablePath, Seq(("2", "new", "20", "002")), enableInlineCluster = true)
          val healthyBatch = reader.getBatch(Some(saved), reader.getOffset.get)
          assert(healthyBatch.queryExecution.logical.exists {
            case _: org.apache.spark.sql.execution.datasources.LogicalRelation => true
            case _ => false
          }, "Healthy batches must expose the scan to pruning and predicate pushdown")
          assert(batchIds(healthyBatch) == Seq("2"))
          assert(metaClient.reloadActiveTimeline().getCompletedReplaceTimeline.countInstants() > 0)
          val beforeResetEnd = reader.getOffset.get
          Seq(("3", "replacement", "30", "003")).toDF(columns: _*).write.format("hudi")
            .options(commonOptions).option(TBL_NAME.key, "guarded")
            .option("hoodie.datasource.write.operation", "insert_overwrite_table")
            .mode(SaveMode.Append).save(tablePath)
          val resetEnd = reader.getOffset.get
          val resetError = intercept[org.apache.hudi.exception.HoodieException] {
            batchIds(reader.getBatch(Some(saved), resetEnd))
          }
          assert(resetError.getMessage.contains("rebuild required"))
          assert(resetError.getMessage.contains("logical reset"))
          val concurrentResetError = intercept[org.apache.hudi.exception.HoodieException] {
            batchIds(reader.getBatch(Some(saved), beforeResetEnd))
          }
          assert(concurrentResetError.getMessage.contains("logical reset"))
          Seq("hoodie.", "spark.hoodie.").foreach { prefix =>
            var sessionReader: org.apache.spark.sql.execution.streaming.Source = null
            withSQLConf(prefix + "datasource.read.streaming.recovery.strategy" -> "READ_LATEST") {
              sessionReader = source(strategy = None)
              val explicitReader = source(strategy = Some("FAIL"))
              intercept[org.apache.hudi.exception.HoodieException] {
                batchIds(explicitReader.getBatch(Some(saved), resetEnd))
              }
            }
            assert(batchIds(sessionReader.getBatch(Some(saved), resetEnd)).isEmpty)
          }
          // Re-planning a committed recovery batch under FAIL must not execute its validation.
          assert(source().getBatch(Some(saved), resetEnd).isStreaming)
          val snapshotReader = source(Some("READ_UPTO_LATEST_COMMIT"))
          assert(batchIds(snapshotReader.getBatch(Some(saved), resetEnd)) == Seq("3"))
          if (completionTime) {
            // A service requested before the snapshot bound may finish after Spark pinned end.
            import org.apache.hudi.common.model.{HoodieCommitMetadata, HoodieReplaceCommitMetadata, WriteOperationType}
            Seq(WriteOperationType.COMPACT, WriteOperationType.LOG_COMPACT, WriteOperationType.CLUSTER,
              WriteOperationType.UPSERT).zipWithIndex.foreach { case (operation, index) =>
              val action = if (operation == WriteOperationType.CLUSTER) HoodieTimeline.REPLACE_COMMIT_ACTION
                else if (operation == WriteOperationType.LOG_COMPACT) HoodieTimeline.DELTA_COMMIT_ACTION
                else HoodieTimeline.COMMIT_ACTION
              val metadata = if (operation == WriteOperationType.CLUSTER) new HoodieReplaceCommitMetadata()
                else new HoodieCommitMetadata()
              metadata.setOperationType(operation)
              val instant = metaClient.getInstantGenerator.createNewInstant(
                org.apache.hudi.common.table.timeline.HoodieInstant.State.INFLIGHT, action, s"2000010100000000$index")
              val timeline = metaClient.reloadActiveTimeline()
              timeline.createNewInstant(instant)
              val completed = completeTestInstant(metaClient, instant, metadata, s"2099010100000000$index")
              if (operation == WriteOperationType.UPSERT) {
                val error = intercept[org.apache.hudi.exception.HoodieException] {
                  batchIds(snapshotReader.getBatch(Some(saved), resetEnd))
                }
                assert(error.getMessage.contains("Cannot reconstruct"))
              } else {
                assert(batchIds(snapshotReader.getBatch(Some(saved), resetEnd)) == Seq("3"))
              }
              val path = new Path(metaClient.getTimelinePath.toString,
                metaClient.getInstantFileNameGenerator.getFileName(completed))
              assert(path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false))
            }
          }
          addData(tablePath, Seq(("5", "after-recovery", "50", "005")))
          // Recovery must remain bounded by Spark's end even if another commit has arrived.
          assert(batchIds(snapshotReader.getBatch(Some(saved), resetEnd)) == Seq("3"))
          assert(batchIds(snapshotReader.getBatch(Some(resetEnd), snapshotReader.getOffset.get)) == Seq("5"))
          val skipped = source(Some("READ_LATEST")).getBatch(Some(saved), resetEnd)
          assert(skipped.queryExecution.logical.collectFirst {
            case relation: org.apache.spark.sql.execution.LogicalRDD => relation.rdd.count()
          }.contains(0L))
          intercept[IllegalArgumentException] { source(Some("invalid")) }
          // A fresh checkpoint rebuilds from the current snapshot instead of rejecting old resets.
          assert(source().getBatch(None, resetEnd).isStreaming)

          val fs = new Path(tablePath).getFileSystem(spark.sessionState.newHadoopConf())
          val savedTime = org.apache.spark.sql.hudi.streaming.HoodieSourceOffset(resetEnd).offsetCommitTime
          val completedReset = metaClient.reloadActiveTimeline().filterCompletedInstants().getInstantsAsStream
            .filter(i => (if (completionTime) i.getCompletionTime else i.requestedTime()) == savedTime)
            .findFirst().get()
          val resetFile = new Path(metaClient.getTimelinePath.toString,
            metaClient.getInstantFileNameGenerator.getFileName(completedReset))
          assert(fs.delete(resetFile, false))
          val expiredError = intercept[org.apache.hudi.exception.HoodieException] {
            batchIds(source().getBatch(Some(resetEnd), resetEnd))
          }
          assert(expiredError.getMessage.contains("history expired"))
          fs.delete(new Path(tablePath), true)
          initialize()
          addData(tablePath, Seq(("4", "recreated", "40", "004")))
          val recreationError = intercept[org.apache.hudi.exception.HoodieException] {
            batchIds(source().getBatch(Some(saved), source().getOffset.get))
          }
          assert(recreationError.getMessage.contains("rebuild required"))
          assert(recreationError.getMessage.contains("recreated"))
          val recreatedReader = source(Some("READ_UPTO_LATEST_COMMIT"))
          assert(batchIds(recreatedReader.getBatch(Some(saved), recreatedReader.getOffset.get)) == Seq("4"))
        }
      }
    }
  }

  Seq(COPY_ON_WRITE, MERGE_ON_READ).foreach { tableType =>
    Seq(false, true).foreach { completionTime =>
      test(s"caught-up source resumes after real cleaning: $tableType completionTime=$completionTime") {
        withTempDir { dir =>
          val tablePath = s"${dir.getCanonicalPath}/cleaned"
          val metaClient = HoodieTableMetaClient.newTableBuilder()
            .setTableType(tableType).setTableName("cleaned").setRecordKeyFields("id").setOrderingFields("ts")
            .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)
          def write(value: Int): Unit = {
            Seq(("1", s"value$value", value.toString, "001")).toDF(columns: _*).write.format("hudi")
              .options(commonOptions).option(TBL_NAME.key, "cleaned")
              .option("hoodie.clean.commits.retained", "2")
              .option("hoodie.clean.automatic", "true")
              .option("hoodie.clean.async", "false")
              .option(HoodieCompactionConfig.INLINE_COMPACT.key(), (tableType == MERGE_ON_READ).toString)
              .option(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key(), "1")
              .mode(SaveMode.Append).save(tablePath)
          }
          write(1)
          val options = commonOptions + ("path" -> tablePath)
          val reader = if (completionTime) {
            new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV2(spark.sqlContext,
              metaClient, s"${dir.getCanonicalPath}/checkpoint", None, options,
              org.apache.spark.sql.hudi.streaming.HoodieEarliestOffsetRangeLimit, HoodieTableVersion.current())
          } else {
            new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV1(spark.sqlContext,
              metaClient, s"${dir.getCanonicalPath}/checkpoint", None, options,
              org.apache.spark.sql.hudi.streaming.HoodieEarliestOffsetRangeLimit, HoodieTableVersion.current())
          }
          val oldStart = reader.getOffset.get
          write(2)
          val oldEnd = reader.getOffset.get
          (3 to 7).foreach(write)
          val cleans = metaClient.reloadActiveTimeline().getCleanerTimeline.filterCompletedInstants()
          assert(cleans.getInstantsAsStream.anyMatch(i =>
            org.apache.hudi.common.util.CleanerUtils.getCleanerMetadata(metaClient, i).getTotalFilesDeleted > 0))
          // Spark discards this plan on restart, even though its range is now cleaned.
          assert(reader.getBatch(Some(oldStart), oldEnd).isStreaming)
          val saved = reader.getOffset.get
          val lastClean = cleans.lastInstant().get()
          val legacySaved = org.apache.spark.sql.hudi.streaming.HoodieSourceOffset(
            if (completionTime) lastClean.getCompletionTime else lastClean.requestedTime())
          assert(reader.getBatch(Some(oldStart), legacySaved).isStreaming)
          val latestWrite = org.apache.spark.sql.hudi.streaming.HoodieSourceOffset(saved)
          assert(reader.getOffset.get == (if (legacySaved.offsetCommitTime > latestWrite.offsetCommitTime) legacySaved else latestWrite))
          write(8)
          assert(batchIds(reader.getBatch(Some(legacySaved), reader.getOffset.get)) == Seq("1"))
          assert(batchIds(reader.getBatch(Some(saved), reader.getOffset.get)) == Seq("1"))
          assert(batchIds(reader.getBatch(None, reader.getOffset.get)) == Seq("1"))
          if (completionTime) {
            val savedTime = org.apache.spark.sql.hudi.streaming.HoodieSourceOffset(saved).offsetCommitTime
            val timeline = metaClient.reloadActiveTimeline()
            val service = metaClient.getInstantGenerator.createNewInstant(
              org.apache.hudi.common.table.timeline.HoodieInstant.State.INFLIGHT,
              HoodieTimeline.COMMIT_ACTION, "20000101000000000")
            val serviceMetadata = new org.apache.hudi.common.model.HoodieCommitMetadata()
            serviceMetadata.setOperationType(org.apache.hudi.common.model.WriteOperationType.COMPACT)
            timeline.createNewInstant(service)
            completeTestInstant(metaClient, service, serviceMetadata, savedTime)
            // The delivered service's requested time is below the cleaner floor; unread rows are retained.
            assert(batchIds(reader.getBatch(Some(saved), reader.getOffset.get)) == Seq("1"))
            val oldClean = metaClient.getInstantGenerator.createNewInstant(
              org.apache.hudi.common.table.timeline.HoodieInstant.State.INFLIGHT,
              HoodieTimeline.CLEAN_ACTION, "20000101000000001")
            val cleanMetadata = org.apache.hudi.avro.model.HoodieCleanMetadata.newBuilder()
              .setVersion(1).setTimeTakenInMillis(1).setTotalFilesDeleted(1).setStartCleanTime("20000101000000001")
              .setEarliestCommitToRetain("19990101000000000").setLastCompletedCommitTimestamp("19990101000000000")
              .setPartitionMetadata(new java.util.HashMap[String, org.apache.hudi.avro.model.HoodieCleanPartitionMetadata]())
              .build()
            timeline.createNewInstant(oldClean)
            completeTestInstant(metaClient, oldClean, cleanMetadata, "20000101000000002")
            val recentStart = (BigInt(savedTime) + 1).toString
            val specifiedReader = new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV2(spark.sqlContext,
              metaClient, s"${dir.getCanonicalPath}/specified-checkpoint", None, options,
              org.apache.spark.sql.hudi.streaming.HoodieSpecifiedOffsetRangeLimit(recentStart), HoodieTableVersion.current())
            assert(batchIds(specifiedReader.getBatch(None, reader.getOffset.get)) == Seq("1"))
          }

        }
      }
    }
  }

  Seq(false, true).foreach { unknownBoundary =>
    test(s"guarded source rejects cleaned history: unknownBoundary=$unknownBoundary") {
      withTempDir { dir =>
        val tablePath = s"${dir.getCanonicalPath}/cleaned"
        val metaClient = HoodieTableMetaClient.newTableBuilder()
          .setTableType(COPY_ON_WRITE).setTableName("cleaned").setRecordKeyFields("id")
          .setOrderingFields("ts")
          .initTable(HadoopFSUtils.getStorageConf(spark.sessionState.newHadoopConf()), tablePath)
        addData(tablePath, Seq(("1", "old", "10", "001")))
        val reader = new org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV2(spark.sqlContext,
          metaClient, s"${dir.getCanonicalPath}/checkpoint", None,
          commonOptions ++ Map("path" -> tablePath,
            DataSourceReadOptions.STREAMING_READ_RECOVERY_STRATEGY.key() -> "FAIL"),
          org.apache.spark.sql.hudi.streaming.HoodieEarliestOffsetRangeLimit, HoodieTableVersion.current())
        val saved = reader.getOffset.get
        addData(tablePath, Seq(("1", "new", "20", "002")))
        val end = reader.getOffset.get
        val timeline = metaClient.reloadActiveTimeline()
        assert(batchIds(reader.getBatch(Some(saved), end)) == Seq("1"))
        addData(tablePath, Seq(("1", "latest", "30", "003")))
        val retained = metaClient.reloadActiveTimeline().getCommitsTimeline.lastInstant().get().requestedTime()
        val cleanTime = "20990101000000000"
        val clean = metaClient.getInstantGenerator.createNewInstant(
          org.apache.hudi.common.table.timeline.HoodieInstant.State.INFLIGHT,
          HoodieTimeline.CLEAN_ACTION, cleanTime)
        val metadata = org.apache.hudi.avro.model.HoodieCleanMetadata.newBuilder()
          .setVersion(1).setTimeTakenInMillis(1).setTotalFilesDeleted(1).setStartCleanTime(cleanTime)
          .setEarliestCommitToRetain(if (unknownBoundary) "" else retained)
          .setLastCompletedCommitTimestamp(retained)
          .setPartitionMetadata(new java.util.HashMap[String, org.apache.hudi.avro.model.HoodieCleanPartitionMetadata]())
          .build()
        timeline.createNewInstant(clean)
        timeline.saveAsComplete(false, clean, org.apache.hudi.common.util.Option.of(metadata))
        val error = intercept[org.apache.hudi.exception.HoodieException] {
          batchIds(reader.getBatch(Some(saved), end))
        }
        assert(error.getMessage.contains("rebuild required"))
        assert(error.getMessage.contains(if (unknownBoundary) "earliest retained commit" else "has been cleaned"))
      }
    }
  }

  // V2 saveAsComplete generates its own completion time; rename the synthetic fixture
  // explicitly and remove its pending marker to model an already-completed service.
  private def completeTestInstant[T](metaClient: HoodieTableMetaClient,
                                     instant: org.apache.hudi.common.table.timeline.HoodieInstant,
                                     metadata: T,
                                     completionTime: String): org.apache.hudi.common.table.timeline.HoodieInstant = {
    val actual = metaClient.getActiveTimeline.saveAsComplete(false, instant, org.apache.hudi.common.util.Option.of(metadata))
    val completed = metaClient.getInstantGenerator.createNewInstant(
      org.apache.hudi.common.table.timeline.HoodieInstant.State.COMPLETED,
      instant.getAction, instant.requestedTime(), completionTime)
    def path(i: org.apache.hudi.common.table.timeline.HoodieInstant): Path =
      new Path(metaClient.getTimelinePath.toString, metaClient.getInstantFileNameGenerator.getFileName(i))
    val fs = path(actual).getFileSystem(spark.sessionState.newHadoopConf())
    assert(fs.rename(path(actual), path(completed)))
    assert(fs.delete(path(instant), false))
    metaClient.reloadActiveTimeline()
    completed
  }

  private def batchIds(batch: org.apache.spark.sql.DataFrame): Seq[String] = {
    batch.queryExecution.logical match {
      case relation: org.apache.spark.sql.execution.LogicalRDD =>
        val idIndex = batch.schema.fieldIndex("id")
        relation.rdd.collect().map(_.getUTF8String(idIndex).toString).toSeq.sorted
      case plan =>
        // Keep incremental filters and projection; the base relation alone reads extra clustered rows.
        val boundedPlan = plan.transform {
          case relation: org.apache.spark.sql.execution.datasources.LogicalRelation => relation.copy(isStreaming = false)
        }
        sparkAdapter.getUnsafeUtils.createDataFrameFrom(spark, boundedPlan)
          .select("id").collect().map(_.getString(0)).toSeq.sorted
    }
  }

  private def addData(inputPath: String,
                      rows: Seq[(String, String, String, String)],
                      enableInlineCompaction: Boolean = false,
                      enableInlineCluster: Boolean = false,
                      tableVersion: HoodieTableVersion = HoodieTableVersion.current) : Unit = {
    rows.toDF(columns: _*)
      .write
      .format("org.apache.hudi")
      .options(commonOptions)
      .option(TBL_NAME.key, getTableName(inputPath))
      .option(WRITE_TABLE_VERSION.key, tableVersion.versionCode().toString)
      .option(HoodieCompactionConfig.INLINE_COMPACT.key(), enableInlineCompaction.toString)
      .option(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key(), "2")
      .option(HoodieClusteringConfig.INLINE_CLUSTERING.key(), enableInlineCluster.toString)
      .option(HoodieClusteringConfig.INLINE_CLUSTERING_MAX_COMMITS.key(), "2")
      .option(HoodieCompactionConfig.PARQUET_SMALL_FILE_LIMIT.key, "0")
      .mode(SaveMode.Append)
      .save(inputPath)
  }

  private def addDataToQuery(inputPath: String,
                             rows: Seq[(String, String, String, String)],
                             enableInlineCluster: Boolean = false,
                             tableVersion: HoodieTableVersion = HoodieTableVersion.current): AssertOnQuery = {
    AssertOnQuery { _=>
      addData(inputPath, rows, enableInlineCluster = enableInlineCluster, tableVersion = tableVersion)
      true
    }
  }

  private def getTableName(inputPath: String): String = {
    val start = inputPath.lastIndexOf('/')
    inputPath.substring(start + 1)
  }
}
