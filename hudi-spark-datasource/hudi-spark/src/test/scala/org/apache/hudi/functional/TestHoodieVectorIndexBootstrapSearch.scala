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

import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.client.transaction.lock.InProcessLockProvider
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.WriteConcurrencyMode
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.config.{HoodieCompactionConfig, HoodieIndexConfig, HoodieLockConfig, HoodieWriteConfig}
import org.apache.hudi.core.index.record.HoodieRecordIndex
import org.apache.hudi.exception.HoodieMetadataIndexException
import org.apache.hudi.index.HoodieIndex
import org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_RECORD_INDEX
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.spark.sql.{Row, SaveMode, SparkSession}
import org.apache.spark.sql.types.{ArrayType, DateType, DecimalType, FloatType, IntegerType, LongType, MapType, MetadataBuilder, StringType, StructField, StructType, TimestampType}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

import java.io.File
import java.sql.{Date, Timestamp}

import scala.collection.JavaConverters._

/**
 * End-to-end coverage for the MDT-backed IVF RaBitQ vector index: CREATE INDEX through Spark SQL,
 * then hudi_vector_search against brute force.
 *
 * The fixture has two well-separated groups and the queries probe every cluster, so exact rerank
 * must match brute force exactly. Results are ordered by (distance, key) and distances are compared
 * with an epsilon so ties and floating-point noise cannot make the test flaky.
 */
class TestHoodieVectorIndexBootstrapSearch extends HoodieSparkClientTestBase {

  private val IndexName = "vec_idx"
  private val IndexPartition = s"vector_index_$IndexName"
  private val NumClusters = 2
  private val DistanceEpsilon = 1e-4
  private val GlobalRecordIndex = Map(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true")
  private val NoRecordIndex = Map(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "false")
  // A partitioned RLI is keyed by (partition, record key); several RLI file groups per partition
  // exercise the per-file-group lookup.
  private val PartitionedRecordIndex = Map(
    HoodieMetadataConfig.RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
    HoodieMetadataConfig.RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key -> "4")
  // NBCC with a single bucket writes every partition's bucket under the same fixed file id.
  private val NbccSingleBucketIndex = Map(
    HoodieIndexConfig.INDEX_TYPE.key -> HoodieIndex.IndexType.BUCKET.name,
    HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key -> "1",
    HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key -> WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL.name,
    HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key -> classOf[InProcessLockProvider].getName)

  private var spark: SparkSession = _

  @BeforeEach
  override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    spark.sql("set hoodie.write.lock.provider = org.apache.hudi.client.transaction.lock.InProcessLockProvider")
    initHoodieStorage()
  }

  @AfterEach
  override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
  }

  @ParameterizedTest
  @CsvSource(Array(
    // metric, rabitq bits
    "l2, 4",
    "l2, 1",
    "cosine, 1",
    "dot_product, 1",
    "cosine, 4",
    "dot_product, 4",
    "cosine, 8"))
  def testSearchAfterBootstrap(metric: String, bits: String): Unit = {
    val (tableName, tablePath) = createTableWithRows(s"bootstrap_${metric}_$bits", GlobalRecordIndex)
    createIndex(tableName, Map("vector.metric" -> metric, "vector.rabitq.bits" -> bits))
    assertTrue(metadataPartitions(tablePath).contains(IndexPartition))

    Seq(Array(10.0, 10.0), Array(-10.0, -10.0)).foreach { query =>
      val bruteForce = search(tableName, query, 6, metric, "brute_force", "")
      val exact = search(tableName, query, 6, metric, "ivf_rabitq_mdt",
        s"vector.query.nprobes=$NumClusters,vector.query.mode=exact_rerank")
      assertEquals(bruteForce.map(_._1), exact.map(_._1))
      bruteForce.zip(exact).foreach { case ((_, expected), (_, actual)) =>
        assertEquals(expected, actual, DistanceEpsilon)
      }

      // Every bit width rebuilds each metric from metric-neutral factors on the shared packed-block path.
      val approximate = search(tableName, query, 3, metric, "ivf_rabitq_mdt",
        s"vector.query.nprobes=$NumClusters,vector.query.mode=approximate")
      assertEquals(bruteForce.take(3).map(_._1).toSet, approximate.map(_._1).toSet)
    }
  }

  @Test
  def testCreateIndexWithDefaultOptions(): Unit = {
    val (tableName, tablePath) = createTableWithRows("defaults", GlobalRecordIndex)
    createIndex(tableName, Map.empty)
    assertTrue(metadataPartitions(tablePath).contains(IndexPartition))
  }

  /**
   * Partitioned record index with several RLI file groups per data partition: a partitioned RLI
   * lookup reads one file group per batch, so finalists must be grouped by partition AND RLI file
   * group or live rows are dropped as deleted.
   */
  @Test
  def testSearchWithPartitionedRecordIndex(): Unit = {
    val (tableName, tablePath) = createTableWithRows("partitioned_rli", PartitionedRecordIndex, partitioned = true)
    assertTrue(HoodieTestUtils.createMetaClient(storageConf, tablePath)
      .getIndexForMetadataPartition(PARTITION_NAME_RECORD_INDEX)
      .map[Boolean](indexDefinition => HoodieRecordIndex.isPartitioned(indexDefinition)).orElse(false),
      "fixture must build a partitioned record index")
    createIndex(tableName, Map("vector.metric" -> "l2", "vector.rabitq.bits" -> "4"))

    Seq(Array(10.0, 10.0), Array(-10.0, -10.0)).foreach { query =>
      val bruteForce = search(tableName, query, 6, "l2", "brute_force", "")
      val exact = search(tableName, query, 6, "l2", "ivf_rabitq_mdt",
        s"vector.query.nprobes=$NumClusters,vector.query.mode=exact_rerank")
      assertEquals(bruteForce.map(_._1), exact.map(_._1))
      val approximate = search(tableName, query, 3, "l2", "ivf_rabitq_mdt",
        s"vector.query.nprobes=$NumClusters,vector.query.mode=approximate")
      assertEquals(bruteForce.take(3).map(_._1).toSet, approximate.map(_._1).toSet)
    }
  }

  /**
   * NBCC bucket-index tables reuse one fixed file id per bucket in every partition, so exact rerank
   * must resolve file slices by partition-qualified file group id, not by bare file id.
   */
  @Test
  def testExactSearchWithFileIdsReusedAcrossPartitions(): Unit = {
    val (tableName, tablePath) = createTableWithRows("nbcc_bucket", GlobalRecordIndex ++ NbccSingleBucketIndex,
      partitioned = true, tableType = "mor", writeOptions = Map(OPERATION.key -> BULK_INSERT_OPERATION_OPT_VAL))
    val sharedFileIds = Seq("label=left", "label=right").map(baseFileIds(tablePath, _)).reduce(_ intersect _)
    assertTrue(sharedFileIds.nonEmpty, "fixture must reuse a file id across partitions")
    createIndex(tableName, Map("vector.metric" -> "l2", "vector.rabitq.bits" -> "4"))

    Seq(Array(10.0, 10.0), Array(-10.0, -10.0)).foreach { query =>
      val bruteForce = search(tableName, query, 6, "l2", "brute_force", "")
      val exact = search(tableName, query, 6, "l2", "ivf_rabitq_mdt",
        s"vector.query.nprobes=$NumClusters,vector.query.mode=exact_rerank")
      assertEquals(bruteForce.map(_._1), exact.map(_._1))
      bruteForce.zip(exact).foreach { case ((_, expected), (_, actual)) =>
        assertEquals(expected, actual, DistanceEpsilon)
      }
    }
  }

  /**
   * A row whose embedding is upserted to NULL after indexing can still be an index candidate. Exact
   * rerank must skip it, as brute force does, instead of failing the query.
   */
  @Test
  def testExactSearchSkipsRowsWithNullEmbedding(): Unit = {
    val (tableName, _) = createTableWithRows("null_embedding", GlobalRecordIndex)
    createIndex(tableName, Map("vector.metric" -> "l2", "vector.rabitq.bits" -> "4"))
    spark.sql(s"UPDATE $tableName SET embedding = NULL, ts = 2 WHERE id = 'right-1'")

    val query = Array(10.0, 10.0)
    val bruteForce = search(tableName, query, 5, "l2", "brute_force", "")
    assertFalse(bruteForce.map(_._1).contains("right-1"), "brute force must filter the NULL embedding")
    val exact = search(tableName, query, 5, "l2", "ivf_rabitq_mdt",
      s"vector.query.nprobes=$NumClusters,vector.query.mode=exact_rerank,vector.freshness.policy=warn")
    assertEquals(bruteForce.map(_._1), exact.map(_._1))
  }

  /** The TVF documents catalog.db.table; the index must resolve through a catalog-qualified name too. */
  @Test
  def testSearchResolvesCatalogQualifiedTableName(): Unit = {
    val (tableName, _) = createTableWithRows("catalog_qualified", GlobalRecordIndex)
    createIndex(tableName, Map("vector.metric" -> "l2", "vector.rabitq.bits" -> "4"))

    val query = Array(10.0, 10.0)
    val options = s"vector.query.nprobes=$NumClusters,vector.query.mode=exact_rerank"
    val byName = search(tableName, query, 3, "l2", "ivf_rabitq_mdt", options)
    val qualified = search(s"spark_catalog.default.$tableName", query, 3, "l2", "ivf_rabitq_mdt", options)
    assertEquals(byName.map(_._1), qualified.map(_._1))
    assertEquals(3, qualified.size)
  }

  /**
   * Exact rerank must return every corpus column type that brute force does, not only primitives:
   * timestamp, date, decimal, struct, array and map, from base files (COW) and, after an
   * uncompacted update, from log files (MOR).
   */
  @ParameterizedTest
  @CsvSource(Array("cow", "mor"))
  def testExactSearchReturnsNonPrimitiveColumns(tableType: String): Unit = {
    val tableName = s"vector_search_rich_types_$tableType"
    val tablePath = s"$basePath/$tableName"
    val vectorMetadata = new MetadataBuilder().putString(HoodieSchema.TYPE_METADATA_FIELD, "VECTOR(2)").build()
    val schema = StructType(Seq(
      StructField("id", StringType, nullable = false),
      StructField("ts", LongType, nullable = false),
      StructField("embedding", ArrayType(FloatType, containsNull = false), nullable = true, vectorMetadata),
      StructField("event_time", TimestampType),
      StructField("event_date", DateType),
      StructField("price", DecimalType(10, 2)),
      StructField("info", StructType(Seq(StructField("name", StringType), StructField("score", IntegerType)))),
      StructField("tags", ArrayType(StringType)),
      StructField("attrs", MapType(StringType, IntegerType))))
    val rowsToWrite = Seq(
      Row("left-1", 1L, Seq(-10.0f, -10.0f), Timestamp.valueOf("2026-01-01 10:00:00"), Date.valueOf("2026-01-01"),
        new java.math.BigDecimal("1.50"), Row("a", 1), Seq("x"), Map("k" -> 1)),
      Row("right-1", 1L, Seq(10.0f, 9.7f), Timestamp.valueOf("2026-01-02 11:00:00"), Date.valueOf("2026-01-02"),
        new java.math.BigDecimal("2.25"), Row("b", 2), Seq("y", "z"), Map("k" -> 2)),
      Row("right-2", 1L, Seq(9.4f, 10.0f), null, null, null, null, null, null))
    def write(rows: Seq[Row], operation: String): Unit =
      spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
        .write.format("hudi")
        .option(TABLE_NAME.key, tableName)
        .option(TABLE_TYPE.key, if (tableType == "mor") MOR_TABLE_TYPE_OPT_VAL else COW_TABLE_TYPE_OPT_VAL)
        .option(RECORDKEY_FIELD.key, "id")
        .option(PRECOMBINE_FIELD.key, "ts")
        .option(OPERATION.key, operation)
        .option(HoodieMetadataConfig.ENABLE.key, "true")
        .options(GlobalRecordIndex)
        .mode(SaveMode.Append)
        .save(tablePath)
    write(rowsToWrite, INSERT_OPERATION_OPT_VAL)
    spark.sql(s"CREATE TABLE $tableName USING hudi LOCATION '$tablePath'")
    createIndex(tableName, Map("vector.metric" -> "l2", "vector.rabitq.bits" -> "4"))
    // Changes non-vector values only, so the MOR update lands in a log file with the posting unchanged.
    write(Seq(Row("right-1", 2L, Seq(10.0f, 9.7f), Timestamp.valueOf("2026-01-02 11:00:00"),
      Date.valueOf("2026-01-02"), new java.math.BigDecimal("3.75"), Row("b", 2), Seq("updated"), Map("k" -> 2))),
      UPSERT_OPERATION_OPT_VAL)

    def rows(algorithm: String, options: String): Seq[Row] = {
      val optionArg = if (options.isEmpty) "" else s", '$options'"
      spark.sql(
        s"""
           |SELECT id, event_time, event_date, price, info, tags, attrs, _hudi_distance
           |FROM hudi_vector_search('$tableName', 'embedding', ARRAY(10.0, 10.0), 3, 'l2', '$algorithm'$optionArg)
           |ORDER BY _hudi_distance, id
           |""".stripMargin).collect().toSeq
    }
    val bruteForce = rows("brute_force", "")
    val exact = rows("ivf_rabitq_mdt",
      s"vector.query.nprobes=$NumClusters,vector.query.mode=exact_rerank,vector.freshness.policy=warn")
    assertEquals(bruteForce.map(_.toSeq.dropRight(1)), exact.map(_.toSeq.dropRight(1)))
    bruteForce.zip(exact).foreach { case (expected, actual) =>
      assertEquals(expected.getDouble(7), actual.getDouble(7), DistanceEpsilon)
    }
    assertEquals(Seq("updated"), exact.find(_.getString(0) == "right-1").get.getSeq[String](5))
  }

  /**
   * Table services and rewrites before or after the index is built. Every step keeps the embeddings,
   * so the true neighbours never change. The record index keeps the insert instant across in-place
   * rewrites (COW upsert, compaction), so the arbiter must not need it to match a posting's base
   * instant; clustering moves rows to new file groups. Approximate search must match brute force,
   * and exact rerank must too, by key where the slice changed.
   */
  @ParameterizedTest
  @CsvSource(Array(
    // table type, steps in order ("index" builds the vector index)
    "cow, upsert index",
    "cow, index upsert",
    "mor, upsert compact index",
    "mor, index upsert compact",
    "mor, upsert schedule_compaction index",
    "mor, upsert schedule_compaction index execute_compaction",
    "cow, cluster index",
    "cow, index cluster",
    "mor, upsert cluster index",
    "mor, index upsert cluster"))
  def testSearchAfterTableHistory(tableType: String, steps: String): Unit = {
    val (tableName, tablePath) = createTableWithRows(
      s"history_${tableType}_${steps.replace(' ', '_')}", GlobalRecordIndex, tableType = tableType)
    def timeline = HoodieTestUtils.createMetaClient(storageConf, tablePath).getActiveTimeline
    def completedCompactions = timeline.getCommitTimeline.filterCompletedInstants.countInstants
    def pendingCompactions = timeline.filterPendingCompactionTimeline.countInstants
    // The procedure honours the inline trigger, which waits for five delta commits by default.
    def compaction(op: String): Unit = spark.sql(s"CALL run_compaction(op => '$op', table => '$tableName', " +
      s"options => '${HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key}=1')").collect()
    var ts = 1L
    val stepList = steps.split(" ").toSeq
    stepList.foreach {
      case "index" => createIndex(tableName, Map("vector.metric" -> "l2", "vector.rabitq.bits" -> "4"))
      case "upsert" =>
        // Same embeddings at a newer ordering value: COW writes a new base file, MOR a log file.
        ts += 1
        val before = baseFileInstants(tablePath).size
        writeFixtureRows(tableName, tablePath, ts, tableType, GlobalRecordIndex)
        if (tableType == "cow") {
          assertTrue(baseFileInstants(tablePath).size > before, "upsert must rewrite the base file")
        }
      case "compact" =>
        val before = completedCompactions
        compaction("scheduleandexecute")
        assertTrue(completedCompactions > before, "compaction must complete")
      case "schedule_compaction" =>
        compaction("schedule")
        assertEquals(1, pendingCompactions, "compaction must be pending")
      case "execute_compaction" =>
        compaction("execute")
        assertEquals(0, pendingCompactions, "pending compaction must complete")
      case "cluster" =>
        val before = baseFileIds(tablePath, "")
        spark.sql(s"CALL run_clustering(table => '$tableName', order => 'id')").collect()
        assertEquals(1, timeline.getCompletedReplaceTimeline.countInstants, "clustering must complete")
        assertTrue((baseFileIds(tablePath, "") -- before).nonEmpty, "clustering must move the rows to a new file group")
    }

    val freshness = if (stepList.last == "index") "" else ",vector.freshness.policy=warn"
    Seq(Array(10.0, 10.0), Array(-10.0, -10.0)).foreach { query =>
      val bruteForce = search(tableName, query, 6, "l2", "brute_force", "")
      val exact = search(tableName, query, 6, "l2", "ivf_rabitq_mdt",
        s"vector.query.nprobes=$NumClusters,vector.query.mode=exact_rerank$freshness")
      assertEquals(bruteForce.map(_._1), exact.map(_._1))
      val approximate = search(tableName, query, 3, "l2", "ivf_rabitq_mdt",
        s"vector.query.nprobes=$NumClusters,vector.query.mode=approximate$freshness")
      assertEquals(bruteForce.take(3).map(_._1).toSet, approximate.map(_._1).toSet)
    }
  }

  @Test
  def testCreateIndexRequiresRecordIndex(): Unit = {
    val (tableName, tablePath) = createTableWithRows("no_record_index", NoRecordIndex)
    val exception = assertThrows(classOf[Exception], () => createIndex(tableName, Map.empty))
    assertTrue(causes(exception).exists(_.isInstanceOf[HoodieMetadataIndexException]), s"unexpected failure: $exception")
    assertFalse(indexDefinitions(tablePath).contains(IndexPartition))
  }

  /**
   * Creates a table partitioned by `label` when `partitioned`, applying `tableOptions` to both the
   * table definition and the write, and `writeOptions` to the write only.
   */
  private def createTableWithRows(
      suffix: String,
      tableOptions: Map[String, String],
      partitioned: Boolean = false,
      tableType: String = "cow",
      writeOptions: Map[String, String] = Map.empty): (String, String) = {
    val tableName = s"vector_search_$suffix"
    val tablePath = s"$basePath/$tableName"
    val tableOptionSql = tableOptions.map { case (key, value) => s"$key = '$value'" }.mkString(",\n  ")
    val partitionClause = if (partitioned) "PARTITIONED BY (label)" else ""
    spark.sql(
      s"""
         |CREATE TABLE $tableName (
         |  id STRING,
         |  ts BIGINT,
         |  embedding VECTOR(2),
         |  label STRING
         |) USING hudi
         |OPTIONS (
         |  primaryKey = 'id',
         |  preCombineField = 'ts',
         |  type = '$tableType',
         |  hoodie.metadata.enable = 'true',
         |  $tableOptionSql
         |)
         |$partitionClause
         |LOCATION '$tablePath'
         |""".stripMargin)

    val partitionOptions = if (partitioned) Map(PARTITIONPATH_FIELD.key -> "label") else Map.empty[String, String]
    writeFixtureRows(tableName, tablePath, 1L, tableType, tableOptions ++ partitionOptions ++ writeOptions)
    (tableName, tablePath)
  }

  /** Writes the six fixture rows with ordering value `ts`; the embeddings never change. */
  private def writeFixtureRows(
      tableName: String,
      tablePath: String,
      ts: Long,
      tableType: String,
      options: Map[String, String]): Unit = {
    val metadata = new MetadataBuilder().putString(HoodieSchema.TYPE_METADATA_FIELD, "VECTOR(2)").build()
    val schema = StructType(Seq(
      StructField("id", StringType, nullable = false),
      StructField("ts", LongType, nullable = false),
      StructField("embedding", ArrayType(FloatType, containsNull = false), nullable = true, metadata),
      StructField("label", StringType, nullable = false)))
    val rows = Seq(
      Row("left-1", ts, Seq(-10.2f, -10.1f), "left"),
      Row("left-2", ts, Seq(-10.0f, -9.6f), "left"),
      Row("left-3", ts, Seq(-9.5f, -10.0f), "left"),
      Row("right-1", ts, Seq(10.0f, 9.7f), "right"),
      Row("right-2", ts, Seq(9.4f, 10.0f), "right"),
      Row("right-3", ts, Seq(10.6f, 10.3f), "right"))
    val writeTableType = if (tableType == "mor") MOR_TABLE_TYPE_OPT_VAL else COW_TABLE_TYPE_OPT_VAL
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      .write.format("hudi")
      .option(TABLE_NAME.key, tableName)
      .option(TABLE_TYPE.key, writeTableType)
      .option(RECORDKEY_FIELD.key, "id")
      .option(PRECOMBINE_FIELD.key, "ts")
      .option(HoodieMetadataConfig.ENABLE.key, "true")
      .options(options)
      .mode(SaveMode.Append)
      .save(tablePath)
  }

  private def createIndex(tableName: String, options: Map[String, String]): Unit = {
    val allOptions = options ++ Map(
      "vector.num_clusters" -> NumClusters.toString,
      "vector.query.nprobes" -> NumClusters.toString,
      "vector.max_iter" -> "10",
      "vector.rabitq.seed" -> "42")
    val optionSql = allOptions.map { case (key, value) => s"`$key` = '$value'" }.mkString(", ")
    spark.sql(s"CREATE INDEX $IndexName ON $tableName USING VECTOR (embedding) OPTIONS ($optionSql)")
  }

  private def search(
      tableName: String,
      query: Array[Double],
      k: Int,
      metric: String,
      algorithm: String,
      runtimeOptions: String): Seq[(String, Double)] = {
    // Approximate search returns index-side columns only; the other modes return corpus columns.
    val keyColumn = if (runtimeOptions.contains("approximate")) "_hoodie_record_key" else "id"
    val optionArg = if (runtimeOptions.isEmpty) "" else s", '$runtimeOptions'"
    spark.sql(
      s"""
         |SELECT $keyColumn AS id, _hudi_distance
         |FROM hudi_vector_search(
         |  '$tableName', 'embedding', ${query.mkString("ARRAY(", ",", ")")}, $k, '$metric', '$algorithm'$optionArg
         |)
         |""".stripMargin)
      .collect()
      .map(row => row.getAs[String]("id") -> row.getAs[Double]("_hudi_distance"))
      .sortBy { case (key, distance) => (distance, key) }
      .toSeq
  }

  private def baseFileIds(tablePath: String, partition: String): Set[String] =
    baseFileNames(tablePath, partition).map(FSUtils.getFileId).toSet

  private def baseFileInstants(tablePath: String): Set[String] =
    baseFileNames(tablePath, "").map(FSUtils.getCommitTime).toSet

  private def baseFileNames(tablePath: String, partition: String): Seq[String] =
    Option(new File(s"${tablePath.stripPrefix("file:")}/$partition").listFiles()).toSeq.flatten
      .map(_.getName).filter(_.endsWith(".parquet"))

  private def metadataPartitions(tablePath: String): Set[String] =
    HoodieTestUtils.createMetaClient(storageConf, tablePath).getTableConfig.getMetadataPartitions.asScala.toSet

  private def indexDefinitions(tablePath: String): Set[String] =
    HoodieTestUtils.createMetaClient(storageConf, tablePath).getIndexMetadata
      .map[Set[String]](metadata => metadata.getIndexDefinitions.keySet.asScala.toSet)
      .orElse(Set.empty[String])

  private def causes(throwable: Throwable): Seq[Throwable] =
    Iterator.iterate(throwable)(_.getCause).takeWhile(_ != null).toSeq
}
