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

package org.apache.hudi.dataframe

import org.apache.hudi.{DataFrameWritePath, DataSourceWriteOptions}
import org.apache.hudi.common.fs.FSUtils

import org.apache.spark.ListenerBusTestUtils
import org.apache.spark.sql.{functions, DataFrame, Row, SaveMode, SparkSession}
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.hudi.execution.{FirstRowOfKeyExec, HoodieDataFrameWriteCommand, LiveCopiesOfKey}
import org.apache.spark.sql.types.{BooleanType, LongType, StringType, StructField, StructType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.junit.jupiter.api.{AfterAll, Assertions, BeforeAll, Test, TestInstance}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource}

import java.nio.file.Path

import scala.collection.JavaConverters._

/**
 * How the DataFrame write path combines the rows of a key that come more than once in the input of a write, with the
 * copies of a key spread over several partitions of the input, compared with the RDD write path.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestDataFrameWriteDedup {

  @TempDir
  var tempDir: Path = _

  private var spark: SparkSession = _

  private type Rec = (String, String, Long, String)

  private val schema = StructType(Seq(
    StructField("key", StringType, nullable = false),
    StructField("partition", StringType, nullable = false),
    StructField("ts", LongType, nullable = false),
    StructField("value", StringType, nullable = false)))

  @BeforeAll
  def setUp(): Unit = {
    Assertions.assertTrue(DataFrameWritePath.isAvailable,
      "hudi-spark-common on the test classpath does not resolve the DataFrame write path; rebuild it from this branch")
    spark = SparkSession.builder()
      .master("local[2, 2]")
      .appName("hoodie-dataframe-write-dedup-test")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  @AfterAll
  def tearDown(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  /** The rows of `slices` as a frame with one partition per slice, in the order they are given. */
  private def frame(slices: Seq[Seq[Rec]]): DataFrame = {
    val rows = slices.map(_.map { case (key, partition, ts, value) => Row(key, partition, ts, value) })
    spark.createDataFrame(spark.sparkContext.parallelize(rows, rows.size).flatMap(identity), schema)
  }

  private def options(operation: String, extra: Map[String, String]): Map[String, String] = Map(
    "hoodie.table.name" -> "test_dedup_table",
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.embed.timeline.server" -> "false",
    "hoodie.compact.inline" -> "false",
    DataSourceWriteOptions.OPERATION.key -> operation) ++ extra

  /** Writes `slices` to `path`, asserting that the write took the DataFrame write path where it is enabled. */
  private def write(slices: Seq[Seq[Rec]], operation: String, path: String, extra: Map[String, String]): Unit = {
    val opts = options(operation, extra)
    val expectedWrites = HoodieDataFrameWriter.writeCount(path) +
      (if (opts(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key).toBoolean) 1 else 0)
    frame(slices).write.format("hudi").options(opts).mode(SaveMode.Append).save(path)
    Assertions.assertEquals(expectedWrites, HoodieDataFrameWriter.writeCount(path), "the write did not take the expected write path")
  }

  private def read(path: String): Seq[Rec] = spark.read.format("hudi").load(path).select("key", "partition", "ts", "value")
    .collect().map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq.sorted

  /** Runs the writes on both write paths, asserts both tables read back the same rows, and returns them. */
  private def writeOnBothPaths(name: String, extra: Map[String, String], writes: Seq[(String, Seq[Seq[Rec]])]): Seq[Rec] = {
    val snapshots = Seq("true", "false").map { enabled =>
      val path = tempDir.resolve(s"${name}_$enabled").toString
      writes.foreach { case (operation, slices) =>
        write(slices, operation, path, extra + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> enabled))
      }
      read(path)
    }
    Assertions.assertEquals(snapshots(1), snapshots.head, s"$name: rows of the DataFrame write path (left) and of the RDD write path")
    snapshots.head
  }

  /**
   * The rows of a table that held `stored` after a write of `incoming` combines the copies of each key: by record key
   * alone where `byKeyAlone`, and by record key and partition otherwise. The copy with the greatest ordering value
   * wins under event-time ordering, and among equal ones, and under commit-time ordering, the one that comes last.
   * Each incoming row is newer than the stored row of its key. With `keepsStoredPartition`, a key the table has stays
   * in the partition it is stored in.
   */
  private def expected(stored: Seq[Rec], incoming: Seq[Seq[Rec]], byKeyAlone: Boolean, eventTime: Boolean, combines: Boolean,
                       keepsStoredPartition: Boolean = false): Seq[Rec] = {
    def keyOf(row: Rec): (String, String) = if (byKeyAlone) (row._1, "") else (row._1, row._2)
    val ordered = incoming.flatten
    val written = if (combines) {
      ordered.zipWithIndex.groupBy(copy => keyOf(copy._1)).values
        .map(_.maxBy { case (row, position) => (if (eventTime) row._3 else 0L, position) }._1).toSeq
    } else {
      ordered
    }
    val placed = written.map { row =>
      stored.find(keyOf(_) == keyOf(row)).filter(_ => keepsStoredPartition).map(kept => row.copy(_2 = kept._2)).getOrElse(row)
    }
    (stored.filterNot(row => written.exists(keyOf(_) == keyOf(row))) ++ placed).sorted
  }

  private val stored: Seq[Rec] = Seq(("a", "p1", 1L, "a1"), ("b", "p1", 1L, "b1"), ("c", "p2", 1L, "c1"))

  /**
   * Copies of existing and new keys over four input partitions: a key with three copies, a new key with two, two
   * copies with the same ordering value, a new key that comes with two partitions, and an existing key that also
   * comes with another partition.
   */
  private val upserts: Seq[Seq[Rec]] = Seq(
    Seq(("a", "p1", 5L, "a5"), ("n", "p1", 3L, "n3"), ("c", "p1", 3L, "c3")),
    Seq(("a", "p1", 9L, "a9"), ("b", "p1", 4L, "b4x")),
    Seq(("n", "p1", 2L, "n2"), ("m", "p1", 6L, "m-p1")),
    Seq(("a", "p1", 7L, "a7"), ("b", "p1", 4L, "b4y"), ("m", "p2", 5L, "m-p2"), ("c", "p2", 2L, "c2")))

  /** Copies of new keys only over four input partitions. */
  private val inserts: Seq[Seq[Rec]] = Seq(
    Seq(("n", "p1", 3L, "n3"), ("d", "p1", 5L, "d5")),
    Seq(("d", "p1", 9L, "d9")),
    Seq(("n", "p1", 2L, "n2"), ("m", "p1", 6L, "m-p1")),
    Seq(("d", "p1", 7L, "d7"), ("m", "p2", 5L, "m-p2"), ("e", "p2", 1L, "e1")))

  private val globalIndexes = Set("GLOBAL_SIMPLE", "RECORD_INDEX")

  private def tableOptions(tableType: String, index: String, mergeMode: String, partitioned: Boolean): Map[String, String] = {
    val indexOptions = index match {
      case "RECORD_INDEX" => Map("hoodie.index.type" -> index, "hoodie.metadata.record.index.enable" -> "true")
      case "BUCKET" => Map("hoodie.index.type" -> index, "hoodie.bucket.index.num.buckets" -> "2", "hoodie.bucket.index.hash.field" -> "key")
      case _ => Map("hoodie.index.type" -> index)
    }
    val partitioning = if (partitioned) {
      Map.empty[String, String]
    } else {
      Map(DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
        DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
    }
    indexOptions ++ partitioning ++ Map(
      DataSourceWriteOptions.TABLE_TYPE.key -> tableType,
      "hoodie.write.record.merge.mode" -> mergeMode)
  }

  /** Runs `body` with the session's configuration set to `conf`. */
  private def withSessionConf[T](conf: Map[String, String])(body: => T): T = {
    val previous = conf.keys.map(key => key -> spark.conf.getOption(key)).toMap
    conf.foreach { case (key, value) => spark.conf.set(key, value) }
    try {
      body
    } finally {
      previous.foreach { case (key, value) => value.map(spark.conf.set(key, _)).getOrElse(spark.conf.unset(key)) }
    }
  }

  /** The session configuration under which the tagging joins the rows with the stored keys by broadcasting them, or not. */
  /**
   * Session conf under which the joins of the tagging broadcast the stored keys or are sort-merge joins, as planned
   * and as adaptive query execution runs them.
   */
  private def joins(broadcast: Boolean): Map[String, String] = {
    val threshold = if (broadcast) "10MB" else "-1"
    Map("spark.sql.adaptive.enabled" -> "true", "spark.sql.autoBroadcastJoinThreshold" -> threshold,
      "spark.sql.adaptive.autoBroadcastJoinThreshold" -> threshold)
  }

  def upsertCases(): java.util.stream.Stream[Arguments] = {
    val cases = for {
      tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ")
      index <- Seq("SIMPLE", "GLOBAL_SIMPLE", "BLOOM", "RECORD_INDEX", "BUCKET")
      mergeMode <- Seq("EVENT_TIME_ORDERING", "COMMIT_TIME_ORDERING")
      partitioned <- Seq(true, false)
      // The stored keys of these tables are small enough to be broadcast to the join that tags the rows.
      broadcast <- if (tableType == "COPY_ON_WRITE" && index != "BUCKET") Seq(true, false) else Seq(true)
    } yield Arguments.of(tableType, index, mergeMode, Boolean.box(partitioned), Boolean.box(broadcast))
    cases.asJava.stream()
  }

  @ParameterizedTest(name = "{0} {1} {2} partitioned: {3} broadcast join: {4}")
  @MethodSource(Array("upsertCases"))
  def testUpsertCombinesTheCopiesOfAKeyAcrossInputPartitions(tableType: String, index: String, mergeMode: String, partitioned: Boolean,
                                                              broadcast: Boolean): Unit = {
    val rows = withSessionConf(joins(broadcast)) {
      writeOnBothPaths(s"upsert_${tableType}_${index}_${mergeMode}_${partitioned}_$broadcast",
        tableOptions(tableType, index, mergeMode, partitioned), Seq("insert" -> Seq(stored), "upsert" -> upserts))
    }
    // The global record index keeps a key in its partition by default.
    Assertions.assertEquals(expected(stored, upserts, byKeyAlone = !partitioned || globalIndexes.contains(index),
      eventTime = mergeMode == "EVENT_TIME_ORDERING", combines = true, keepsStoredPartition = partitioned && index == "RECORD_INDEX"), rows)
  }

  def insertCases(): java.util.stream.Stream[Arguments] = {
    val cases = for {
      tableType <- Seq("COPY_ON_WRITE", "MERGE_ON_READ")
      index <- Seq("SIMPLE", "GLOBAL_SIMPLE", "BUCKET")
      partitioned <- Seq(true, false)
      (mergeMode, combines) <- Seq(("EVENT_TIME_ORDERING", true), ("COMMIT_TIME_ORDERING", true), ("EVENT_TIME_ORDERING", false))
    } yield Arguments.of(tableType, index, mergeMode, Boolean.box(partitioned), Boolean.box(combines))
    cases.asJava.stream()
  }

  @ParameterizedTest(name = "{0} {1} {2} partitioned: {3} combine: {4}")
  @MethodSource(Array("insertCases"))
  def testInsertCombinesTheCopiesOfAKeyAcrossInputPartitions(tableType: String, index: String, mergeMode: String,
                                                              partitioned: Boolean, combines: Boolean): Unit = {
    val opts = tableOptions(tableType, index, mergeMode, partitioned) + ("hoodie.combine.before.insert" -> combines.toString)
    val rows = writeOnBothPaths(s"insert_${tableType}_${index}_${mergeMode}_${partitioned}_$combines", opts,
      Seq("insert" -> Seq(stored), "insert" -> inserts))
    // The inserts of a bucket of a merge-on-read table go to its log, and a read merges the records of a key there.
    Assertions.assertEquals(expected(stored, inserts, byKeyAlone = !partitioned || globalIndexes.contains(index),
      eventTime = mergeMode == "EVENT_TIME_ORDERING", combines = combines || (tableType == "MERGE_ON_READ" && index == "BUCKET")), rows)
  }

  @Test
  def testCopiesOfANewKeyAreCombinedInANewFileGroupUnderAPartialUpdateMode(): Unit = {
    // A deprecated payload class whose merging is a partial update mode combines the copies of a key in the write
    // task, also those of a new key that opens a new file group.
    Seq("COPY_ON_WRITE", "MERGE_ON_READ").foreach { tableType =>
      val rows = writeOnBothPaths(s"partial_update_new_file_group_$tableType",
        Map("hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.OverwriteNonDefaultsWithLatestAvroPayload",
          DataSourceWriteOptions.TABLE_TYPE.key -> tableType),
        Seq("upsert" -> Seq(Seq(("q", "p1", 3L, "x")), Seq(("r", "p1", 1L, "r1"), ("q", "p1", 4L, "y")))))
      Assertions.assertEquals(Seq(("q", "p1", 4L, "y"), ("r", "p1", 1L, "r1")), rows, tableType)
    }
  }

  /** The nodes of a physical plan as it ran, with those of the query stages it ran. An exchange it reuses is counted once. */
  private def nodesOf(plan: SparkPlan): Seq[SparkPlan] = plan match {
    case adaptive: AdaptiveSparkPlanExec => nodesOf(adaptive.executedPlan)
    case stage: QueryStageExec => stage +: nodesOf(stage.plan)
    case reused: ReusedExchangeExec => Seq(reused)
    case other => other +: other.children.flatMap(nodesOf)
  }

  /** The physical plan of the tagged rows of the write `write` runs, as it ran. */
  private def taggedPlanOf(write: => Unit): SparkPlan = {
    val plans = new java.util.concurrent.ConcurrentLinkedQueue[SparkPlan]()
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        qe.executedPlan.collectFirst { case command: DataWritingCommandExec if command.cmd.isInstanceOf[HoodieDataFrameWriteCommand] =>
          command.child
        }.foreach(plans.add)

      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = ()
    }
    ListenerBusTestUtils.waitUntilEmpty(spark.sparkContext)
    spark.listenerManager.register(listener)
    try {
      write
      ListenerBusTestUtils.waitUntilEmpty(spark.sparkContext)
    } finally {
      spark.listenerManager.unregister(listener)
    }
    Assertions.assertEquals(1, plans.size, "write commands of the write")
    plans.peek()
  }

  /** The node names of the plan between a node and the nearest exchange or query stage below it. */
  private def stageBelow(plan: SparkPlan): Seq[String] = plan match {
    case _: Exchange | _: QueryStageExec | _: ReusedExchangeExec => Seq.empty
    case other => other.nodeName +: other.children.flatMap(stageBelow)
  }

  /**
   * Writes the stored rows and then upserts the copies on the DataFrame write path, returning the nodes of the tagged
   * plan of the upsert. The rows of a key are combined, and the table read back is checked, unless `combines` is off,
   * when the upsert has one copy of each key.
   */
  private def taggedPlanOfUpsert(name: String, opts: Map[String, String], combines: Boolean = true): Seq[SparkPlan] = {
    val path = tempDir.resolve(name).toString
    val enabled = opts ++ Map(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true",
      "hoodie.combine.before.upsert" -> combines.toString)
    write(Seq(stored), "insert", path, enabled)
    val incoming = if (combines) upserts else upserts.map(_.filter(row => upserts.flatten.find(_._1 == row._1).contains(row)))
    val plan = taggedPlanOf(write(incoming, "upsert", path, enabled))
    if (combines) {
      val index = opts.getOrElse("hoodie.index.type", "SIMPLE")
      Assertions.assertEquals(expected(stored, upserts, byKeyAlone = globalIndexes.contains(index), eventTime = true, combines = true,
        keepsStoredPartition = index == "RECORD_INDEX"), read(path), name)
    }
    nodesOf(plan)
  }

  private def exchanges(nodes: Seq[SparkPlan]): Int = nodes.count(_.isInstanceOf[ShuffleExchangeExec])

  @Test
  def testTheTaggingJoinCombinesTheCopiesOfAKeyInItsStage(): Unit = {
    // A sort-merge join of the tagging brings the copies of a key together by the exchange and sort of its rows, and
    // the copy to keep is taken right there, with neither a window nor an exchange of its own.
    Seq("SIMPLE", "GLOBAL_SIMPLE", "RECORD_INDEX").foreach { index =>
      val opts = tableOptions("COPY_ON_WRITE", index, "EVENT_TIME_ORDERING", partitioned = true)
      val (nodes, uncombined) = withSessionConf(joins(broadcast = false)) {
        (taggedPlanOfUpsert(s"tagging_stage_$index", opts), taggedPlanOfUpsert(s"tagging_stage_uncombined_$index", opts, combines = false))
      }
      Assertions.assertEquals(Seq.empty, nodes.map(_.nodeName).filter(_ == "Window"), index)
      // Each join over the copies kept takes them on its left in the stage that reads its own exchange.
      val tagging = nodes.collect { case join: SortMergeJoinExec if join.left.exists(_.isInstanceOf[FirstRowOfKeyExec]) => join }
      Assertions.assertFalse(tagging.isEmpty, s"$index: no sort-merge join over the copies kept: ${nodes.map(_.nodeName)}")
      tagging.foreach(join => Assertions.assertTrue(stageBelow(join.left).contains("FirstRowOfKey"), s"$index: ${stageBelow(join.left)}"))
      Assertions.assertEquals(tagging.size, nodes.count(_.isInstanceOf[FirstRowOfKeyExec]), s"$index: ${nodes.map(_.nodeName)}")
      Assertions.assertEquals(exchanges(uncombined), exchanges(nodes), s"$index: exchanges of ${nodes.map(_.nodeName)}")
    }
  }

  /** Writes `setup` and then `incoming` with `operation` on the DataFrame write path, returning the nodes of the tagged plan of the last write. */
  private def taggedPlanOfWrite(name: String, opts: Map[String, String], setup: Seq[Rec], operation: String,
                                incoming: Seq[Seq[Rec]]): (Seq[SparkPlan], Seq[Rec]) = {
    val path = tempDir.resolve(name).toString
    val enabled = opts + (DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true")
    if (setup.nonEmpty) {
      write(Seq(setup), "insert", path, enabled)
    }
    val plan = taggedPlanOf(write(incoming, operation, path, enabled))
    (nodesOf(plan), read(path))
  }

  @Test
  def testWriteTasksCombineTheCopiesOfAKeyWhereNoJoinOfTheTaggingTakesThem(): Unit = {
    // An insert, an upsert into an empty table and an upsert under a bucket index locate their rows without a join,
    // and the routing brings the copies of a key to one write task, which keeps one: the tagged plan reads the input
    // with neither an exchange nor a choice of the copies of its own.
    val eventTime = "EVENT_TIME_ORDERING"
    val cases = Seq(
      ("insert", tableOptions("COPY_ON_WRITE", "SIMPLE", eventTime, partitioned = true) + ("hoodie.combine.before.insert" -> "true"),
        stored, "insert", inserts, false),
      ("upsert_into_an_empty_table", tableOptions("COPY_ON_WRITE", "SIMPLE", eventTime, partitioned = true), Seq.empty[Rec], "upsert",
        upserts, false),
      ("upsert_into_an_empty_unpartitioned_table", tableOptions("MERGE_ON_READ", "GLOBAL_SIMPLE", "COMMIT_TIME_ORDERING", partitioned = false),
        Seq.empty[Rec], "upsert", upserts, true),
      ("bucket_index", tableOptions("MERGE_ON_READ", "BUCKET", eventTime, partitioned = true), stored, "upsert", upserts, false))
    cases.foreach { case (name, opts, setup, operation, incoming, byKeyAlone) =>
      val (nodes, rows) = withSessionConf(joins(broadcast = true)) {
        taggedPlanOfWrite(s"write_task_$name", opts, setup, operation, incoming)
      }
      Assertions.assertEquals(expected(setup, incoming, byKeyAlone, eventTime = opts("hoodie.write.record.merge.mode") == eventTime,
        combines = true), rows, name)
      Assertions.assertEquals(Seq.empty, nodes.map(_.nodeName).filter(node => node == "Window" || node == "FirstRowOfKey"), name)
      Assertions.assertEquals(0, exchanges(nodes), s"$name: exchanges of ${nodes.map(_.nodeName)}")
    }
  }

  @Test
  def testTheCopiesOfAKeyAreOneInsertOfTheSizingOfNewFiles(): Unit = {
    // 100 records of the estimated size fill a base file: 450 keys with three copies each make ceil(450 / 100) = 5
    // new-file buckets, as the distinct keys do, and not ceil(1350 / 100) = 14. An insert counts its inserts by a pass
    // of their own, and an upsert, which routes its rows by file group, as it routes them. The stored base file is
    // past the size of a small file, so no insert pads it.
    val keys = (0 until 450).map(i => f"k$i%03d")
    val stored = (0 until 20).map(i => (f"s$i%03d", "p0", 1L, "s"))
    // Each input partition has two thirds of the keys, so that no map task alone sees every key.
    val copies = (0 until 3).map { slice =>
      keys.indices.flatMap { i =>
        (0 until 3).filter(copy => (i + (if (copy == 2) 1 else 0)) % 3 == slice).map(copy => (keys(i), "p0", 2L + copy, s"v$copy"))
      } ++ stored.map(_.copy(_3 = 2L + slice))
    }
    val opts = Map(
      "hoodie.parquet.max.file.size" -> "10000",
      "hoodie.copyonwrite.record.size.estimate" -> "100",
      "hoodie.combine.before.insert" -> "true",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "",
      DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
    Seq("insert", "upsert").foreach { operation =>
      val name = s"sizing_of_copies_$operation"
      val rows = writeOnBothPaths(name, opts, Seq("insert" -> Seq(stored), operation -> copies))
      // The insert keeps the stored rows next to the copies it combines; the upsert updates them.
      Assertions.assertEquals((keys.map(key => (key, "p0", 4L, "v2")) ++ stored.map(_.copy(_3 = 4L))
        ++ (if (operation == "insert") stored else Seq.empty)).sorted, rows, operation)
      // A bucket names the file groups it opens, and rolls over to more of them on size.
      val buckets = spark.read.format("hudi").load(tempDir.resolve(s"${name}_true").toString)
        .filter(functions.col("key").startsWith("k")).select("_hoodie_file_name").distinct().collect()
        .map(row => FSUtils.getFileId(row.getString(0))).map(fileId => fileId.substring(0, fileId.lastIndexOf('-'))).distinct
      Assertions.assertEquals(5, buckets.length, s"$operation: new-file buckets ${buckets.toSeq}")
    }
  }

  @Test
  def testWriteTasksCombineTheCopiesOfAKeyWhereTheTaggingBroadcastsTheStoredKeys(): Unit = {
    // A join that broadcasts the stored keys leaves the rows where they are, and the routing brings the copies of a
    // key to one write task, which keeps one. A global index of a partitioned table keeps the copy in the tagging.
    val cases = Seq(
      ("simple", tableOptions("COPY_ON_WRITE", "SIMPLE", "EVENT_TIME_ORDERING", partitioned = true), false, true),
      ("bloom_merge_on_read", tableOptions("MERGE_ON_READ", "BLOOM", "COMMIT_TIME_ORDERING", partitioned = true), false, true),
      ("global_simple_unpartitioned", tableOptions("COPY_ON_WRITE", "GLOBAL_SIMPLE", "EVENT_TIME_ORDERING", partitioned = false), true, true),
      ("global_simple_partitioned", tableOptions("COPY_ON_WRITE", "GLOBAL_SIMPLE", "EVENT_TIME_ORDERING", partitioned = true), true, false))
    cases.foreach { case (name, opts, byKeyAlone, inTask) =>
      val (nodes, rows) = withSessionConf(joins(broadcast = true)) {
        taggedPlanOfWrite(s"broadcast_$name", opts, stored, "upsert", upserts)
      }
      Assertions.assertEquals(expected(stored, upserts, byKeyAlone, eventTime = opts("hoodie.write.record.merge.mode") == "EVENT_TIME_ORDERING",
        combines = true), rows, name)
      Assertions.assertTrue(nodes.exists(_.nodeName == "BroadcastHashJoin"), s"$name: ${nodes.map(_.nodeName)}")
      Assertions.assertEquals(Seq.empty, nodes.map(_.nodeName).filter(_ == "Window"), name)
      if (inTask) {
        Assertions.assertEquals(0, nodes.count(_.isInstanceOf[FirstRowOfKeyExec]), s"$name: ${nodes.map(_.nodeName)}")
        Assertions.assertEquals(0, exchanges(nodes), s"$name: exchanges of ${nodes.map(_.nodeName)}")
      } else {
        Assertions.assertTrue(nodes.exists(_.isInstanceOf[FirstRowOfKeyExec]), s"$name: ${nodes.map(_.nodeName)}")
      }
    }
  }

  @Test
  def testTheLiveCopiesOfAKeyRefuseTwoInputRowsOfTheKeyAtADeletedCopy(): Unit = {
    // Input rows of keys joined with the stored rows of the keys, none of them live: key k1 has one input row and two
    // stored rows, key k2 two input rows and one stored row.
    val joined = spark.createDataFrame(Seq(
      Row("k1", "p1", "a", "f2", 3L, false),
      Row("k1", "p1", "a", "f1", 7L, false),
      Row("k2", "p1", "b", "f1", 1L, false),
      Row("k2", "p1", "c", "f1", 1L, false)).asJava, StructType(Seq(
      StructField("key", StringType), StructField("partition", StringType), StructField("input", StringType),
      StructField("file_id", StringType), StructField("position", LongType), StructField("live", BooleanType))))
    def liveCopies(rows: DataFrame): DataFrame = {
      val output = rows.queryExecution.analyzed.output
      def attr(name: String) = output.find(_.name == name).get
      LiveCopiesOfKey.of(rows, Seq(attr("key"), attr("partition")), attr("file_id"), attr("position"), attr("live"),
        insertsAtLocation = true)
    }

    // The input row of a key without a live copy is kept at the first stored row by file id and position.
    Assertions.assertEquals(Seq(Row("k1", "p1", "a", "f1", 7L, false)), liveCopies(joined.filter(functions.col("key") === "k1")).collect().toSeq)
    val failure = Assertions.assertThrows(classOf[Exception], () => liveCopies(joined).collect())
    val messages = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(String.valueOf(_)).toSeq
    Assertions.assertTrue(messages.exists(_.contains("IllegalStateException: 2 input rows of one key are inserted at the location of a deleted copy")),
      messages.mkString("\n"))
  }
}
