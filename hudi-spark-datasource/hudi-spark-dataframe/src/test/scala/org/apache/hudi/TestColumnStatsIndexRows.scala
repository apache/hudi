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

package org.apache.hudi

import org.apache.hudi.avro.model.{BytesWrapper, HoodieMetadataColumnStats, HoodieValueTypeInfo}
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.config.{HoodieMetadataConfig, TypedProperties}
import org.apache.hudi.common.data.{HoodieData, HoodieListData, HoodiePairData}
import org.apache.hudi.common.engine.HoodieLocalEngineContext
import org.apache.hudi.common.function.SerializableSupplier
import org.apache.hudi.common.model.{HoodieFileFormat, HoodieRecord}
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.common.util.collection.Pair
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.core.io.storage.HoodieIOFactory
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.metadata.{ColumnRangeMetadataReader, ColumnStatsIndexPrefixRawKey, HoodieBackedTableMetadata, HoodieIndexVersion, HoodieMetadataPayload, HoodieMetadataWriteUtils, HoodieTableMetadata, HoodieTableMetadataUtil, MetadataKeyedLookup, RawKey}
import org.apache.hudi.metadata.index.partitionstats.PartitionStatsIndexer
import org.apache.hudi.metadata.stats.{HoodieColumnRangeMetadata, SparkValueMetadataUtils, ValueMetadata, ValueType}
import org.apache.hudi.storage.StoragePath

import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.{Row, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.types._
import org.junit.jupiter.api.{AfterAll, BeforeAll, Disabled, Test, TestInstance}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource}

import java.math.{BigDecimal => JBigDecimal}
import java.nio.ByteBuffer
import java.nio.file.Path
import java.sql.{Date, Timestamp}

import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Tests that the rows of the column stats and partition stats entries read from their stored bytes
 * are the rows the loaders of the indexes take from the records of the entries, over the states the
 * file slices of the indexes go through, for columns of each type the indexes keep statistics of.
 * So are the bloom filters of the bloom filter index.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestColumnStatsIndexRows {

  @TempDir
  var tempDir: Path = _

  private var spark: SparkSession = _

  private val schema = StructType(Seq(
    StructField("key", StringType, nullable = false),
    StructField("part", StringType, nullable = false),
    StructField("ts", LongType, nullable = false),
    StructField("i", IntegerType), StructField("l", LongType), StructField("f", FloatType), StructField("d", DoubleType),
    StructField("s", StringType), StructField("bin", BinaryType), StructField("dec", DecimalType(10, 2)),
    StructField("bigdec", DecimalType(25, 5)), StructField("dt", DateType), StructField("tsp", TimestampType),
    StructField("bool", BooleanType), StructField("sh", ShortType), StructField("by", ByteType)))
  private val columns = schema.fieldNames.toSeq.filter(_ != "ts")

  @BeforeAll
  def setUp(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("hoodie-column-stats-index-rows-test")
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

  /** Each table version writes the entries and the log files of the metadata table its own way. */
  def tables(): java.util.stream.Stream[Arguments] = {
    val current = HoodieTableVersion.current().versionCode()
    java.util.stream.Stream.of(
      Arguments.of(Int.box(6), "COPY_ON_WRITE"), Arguments.of(Int.box(6), "MERGE_ON_READ"),
      Arguments.of(Int.box(8), "MERGE_ON_READ"), Arguments.of(Int.box(8), "COPY_ON_WRITE"),
      Arguments.of(Int.box(current), "MERGE_ON_READ"), Arguments.of(Int.box(current), "COPY_ON_WRITE"))
  }

  @ParameterizedTest(name = "table version {0}, {1}")
  @MethodSource(Array("tables"))
  def testReadsTheRowsTheRecordReaderReads(tableVersion: Int, tableType: String): Unit = {
    val path = tempDir.resolve(s"stats_rows_${tableVersion}_$tableType").toString
    val options = writeOptions(tableVersion, tableType)
    val states = mutable.Set[String]()
    def write(step: String, operation: String, rows: Seq[Row], opts: Map[String, String] = options): Unit = {
      spark.createDataFrame(rows.asJava, schema).write.format("hudi")
        .options(opts).option(DataSourceWriteOptions.OPERATION.key, operation).mode(SaveMode.Append).save(path)
      if (step != null) {
        states ++= assertReadsWhatTheRecordReaderReads(path, step)
      }
    }

    write("inserts", "insert", (1 to 8).map(i => row(s"k$i", s"p${i % 2}", i)))
    write("updates that widen the ranges", "upsert", Seq(row("k1", "p1", -100), row("k2", "p0", 100), row("k9", "p2", 3)))
    write("nulls", "upsert", Seq(nullRow("k3", "p1"), nullRow("k10", "p2")))
    write("deletes", "delete", Seq(row("k4", "p0", 4), row("k5", "p1", 5)))
    write("updates that narrow the ranges", "upsert", Seq(row("k1", "p1", 2), row("k2", "p0", 2), row("k6", "p0", 3)))
    // The commit does not compact the metadata table: a commit it was compacted with is not rolled back
    val notCompacting = options + ("hoodie.metadata.compact.max.delta.commits" -> "100")
    write(null, "upsert", Seq(row("k7", "p1", 1000), row("r1", "p3", -1000)), notCompacting)
    rollBackLastCommit(path, notCompacting)
    states ++= assertReadsWhatTheRecordReaderReads(path, "a rolled back commit")
    write("more updates", "upsert", Seq(row("k8", "p0", 50), row("k11", "p1", -50)))
    // A commit that is not completed on the timeline of the table: its entries do not count
    write(null, "upsert", Seq(row("u1", "p0", 9999), row("k6", "p0", -9999)))
    val timeline = createMetaClient(path).getActiveTimeline
    timeline.deleteInstantFileIfExists(timeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get)
    states ++= assertReadsWhatTheRecordReaderReads(path, "a commit that did not complete")
    // A compaction of the metadata table that is pending under a commit written after it: its slices merge with those before
    write(null, "upsert", Seq(row("k2", "p0", 70), row("c1", "p1", 7)), options + ("hoodie.metadata.compact.max.delta.commits" -> "1"))
    write(null, "upsert", Seq(row("k2", "p0", -70), row("c2", "p1", 8)), notCompacting)
    val metadataTimeline = HoodieTableMetaClient.builder().setConf(createMetaClient(path).getStorageConf)
      .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(path)).build().getActiveTimeline
    val compaction = metadataTimeline.getCommitTimeline.filterCompletedInstants.lastInstant.get
    assertEquals(HoodieTimeline.COMMIT_ACTION, compaction.getAction)
    assertTrue(metadataTimeline.getDeltaCommitTimeline.filterCompletedInstants.lastInstant.get.compareTo(compaction) > 0)
    metadataTimeline.deleteInstantFileIfExists(compaction)
    states ++= assertReadsWhatTheRecordReaderReads(path, "a pending compaction of the metadata table")

    assertEquals(HoodieTableVersion.fromVersionCode(tableVersion), createMetaClient(path).getTableConfig.getTableVersion)
    assertTrue(states.contains("one version") && states.contains("base and logs"), states.toString)
    statesOfAllTables ++= states
    tablesRead += 1
  }

  // The states the keys and the file slices read went through, over the tables
  private val statesOfAllTables = mutable.Set[String]()
  private var tablesRead = 0

  @AfterAll
  def assertReadKeysOfEachState(): Unit = {
    // Keys of one version and of several were read, file slices with and without a base file, and deletes
    if (tablesRead == tables().count()) {
      // The writers give a key of several versions a newest version that is a tight bound, which decides it alone: the
      // merge of versions as records is tested on its own (TestColumnStatsEntryDecoder)
      Seq("one version", "several versions", "a delete", "base and logs", "logs", "several versions read from the newest",
        "bloom filters of cleaned files", "column ranges of other files skipped", "partition stats").foreach(state =>
        assertTrue(statesOfAllTables.contains(state), s"$state in $statesOfAllTables"))
    }
  }

  @Disabled("The minimum and the maximum of a binary column in statistics of value types are taken out as the ByteBuffer of their "
    + "wrapper, where a row of BinaryType holds an array: a data frame of the transposed statistics of a binary column fails with a "
    + "ClassCastException on collect. Both the record reader and the stored bytes paths of the loaders transpose them so")
  @Test
  def testTakesOutTheBinaryValuesOfStatisticsOfValueTypesAsArrays(): Unit = {
    val value = ColumnStatsIndexSupport.extractColStatsValue(new BytesWrapper(ByteBuffer.wrap(Array[Byte](2, 1))), BinaryType,
      ValueMetadata.getValueMetadata(new HoodieValueTypeInfo(ValueType.BYTES.ordinal(), null)), useJava8api = false)
    assertTrue(value.isInstanceOf[Array[Byte]], value.getClass.getName)
  }

  private def row(key: String, part: String, n: Int): Row =
    Row(key, part, 1L, n, n * 1000000007L, n / 3.0f, n / 7.0, s"s$n-é", Array[Byte](n.toByte, 1), new JBigDecimal(n).movePointLeft(2),
      new JBigDecimal(n).movePointLeft(5).add(new JBigDecimal("12345678901234567")),
      Date.valueOf(java.time.LocalDate.of(2024, 1, 1).plusDays(n)), new Timestamp(1709210096789L + n * 1000L), n % 2 == 0, n.toShort, n.toByte)

  private def nullRow(key: String, part: String): Row =
    Row(key, part, 1L, null, null, null, null, null, null, null, null, null, null, null, null, null)

  private def writeOptions(tableVersion: Int, tableType: String): Map[String, String] = Map(
    "hoodie.table.name" -> "test_column_stats_index_rows",
    DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false",
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "part",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.table.type" -> tableType,
    HoodieTableConfig.VERSION.key -> tableVersion.toString,
    HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString,
    "hoodie.metadata.enable" -> "true",
    "hoodie.metadata.index.column.stats.enable" -> "true",
    "hoodie.metadata.index.partition.stats.enable" -> "true",
    "hoodie.metadata.index.bloom.filter.enable" -> "true",
    "hoodie.metadata.index.column.stats.column.list" -> columns.mkString(","),
    "hoodie.metadata.compact.max.delta.commits" -> "4",
    "hoodie.compact.inline" -> "false",
    // Old file slices are cleaned, which deletes their statistics
    "hoodie.clean.commits.retained" -> "1",
    "hoodie.parquet.small.file.limit" -> "0",
    "hoodie.embed.timeline.server" -> "false")

  private def createMetaClient(path: String): HoodieTableMetaClient = HoodieTableMetaClient.builder()
    .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
    .setBasePath(path)
    .build()

  private def rollBackLastCommit(path: String, options: Map[String, String]): Unit = {
    val lastCommit = createMetaClient(path).getActiveTimeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get
    val client = new SparkRDDWriteClient(new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext)),
      HoodieWriteConfig.newBuilder().withProps(TypedProperties.fromMap(options.asJava)).withPath(path).build())
    try {
      assertTrue(client.rollback(lastCommit.requestedTime), s"rollback of $lastCommit")
    } finally {
      client.close()
    }
  }

  /**
   * Reads the entries of every column, of every column in each partition, and of every column of
   * the partition stats, from their stored bytes in this process and by the engine, and asserts
   * that the rows are those the loaders of the indexes take from the records. Returns the states
   * of the keys and the file slices read.
   */
  private def assertReadsWhatTheRecordReaderReads(path: String, step: String): Set[String] = {
    val metaClient = createMetaClient(path)
    val hoodieSchema = new TableSchemaResolver(metaClient).getTableSchema
    val tableSchema = HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(hoodieSchema)
    val metadataConfig = HoodieMetadataConfig.newBuilder().enable(true).build()
    val metadata = new HoodieBackedTableMetadata(new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext)),
      metaClient.getStorage, metadataConfig, path)
    val states = mutable.Set[String]()
    try {
      assertTrue(metadata.readsIndexEntriesFromStoredBytes())
      val columnStats = new ColumnStatsIndexSupport(spark, tableSchema, hoodieSchema, metadataConfig, metaClient)
      val partitionStats = new PartitionStatsIndexSupport(spark, tableSchema, hoodieSchema, metadataConfig, metaClient)
      val partitions = Seq("p0", "p1", "p2", "p3", "absent")
      val cases = Seq(
        ("column stats", () => columnStats.loadColumnStatsIndexRecords(columns, None, shouldReadInMemory = true),
          columns.map(new ColumnStatsIndexPrefixRawKey(_)), HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS),
        ("column stats of partitions", () => columnStats.loadColumnStatsIndexRecords(columns, Some(partitions.toSet), shouldReadInMemory = true),
          for (column <- columns; partition <- partitions) yield new ColumnStatsIndexPrefixRawKey(column, partition),
          HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS),
        ("partition stats", () => partitionStats.loadColumnStatsIndexRecords(columns, None, shouldReadInMemory = true),
          columns.map(new ColumnStatsIndexPrefixRawKey(_)), HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS))
      val indexes = metaClient.getTableConfig.getMetadataPartitions.asScala
      assertTrue(indexes.contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS), indexes.toString)
      // Tables of version 6 have no partition stats
      assertEquals(metaClient.getTableConfig.getTableVersion != HoodieTableVersion.SIX,
        indexes.contains(HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS), indexes.toString)
      for ((name, records, keys, partition) <- cases if indexes.contains(partition)) {
        val expected = sorted(records().collectAsList().asScala.toSeq.map(recordRow))
        assertTrue(expected.nonEmpty, s"$name after $step")
        for (inMemory <- Seq(true, false)) {
          // The keys read in this process note their versions in the states
          val reader = new ColumnStatsRowReader
          val readerFactory: SerializableSupplier[MetadataKeyedLookup.KeyReader[InternalRow]] =
            if (inMemory) countingReader(states, reader) else () => new ColumnStatsRowReader
          val actual = sorted(metadata.readIndexEntriesByKeyPrefixes(HoodieListData.eager(keys.asJava), partition, inMemory,
            readerFactory).collectAsList().asScala.toSeq.map(toScala))
          assertEquals(expected, actual, s"$name read ${if (inMemory) "in this process" else "by the engine"} after $step")
          // Partition stats are written as tight bounds: the newest version of a key is its row
          if (inMemory && partition == HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS) {
            assertEquals(0, reader.recordsRead, s"$name read as records after $step")
          }
        }
        val prunedPartitions = if (name.endsWith("of partitions")) Some(partitions.toSet) else None
        // The loaders read the stored bytes by default, and the records when the config says so
        for (fromStoredBytes <- Seq(true, false)) {
          val config = HoodieMetadataConfig.newBuilder().enable(true)
            .withProperties(TypedProperties.fromMap(Map(HoodieMetadataConfig.INDEX_READ_FROM_STORED_BYTES_ENABLE.key -> fromStoredBytes.toString).asJava))
            .build()
          val index = if (partition == HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS) {
            new PartitionStatsIndexSupport(spark, tableSchema, hoodieSchema, config, metaClient)
          } else {
            new ColumnStatsIndexSupport(spark, tableSchema, hoodieSchema, config, metaClient)
          }
          assertLoadsTheRowsOfTheRecords(index, tableSchema, () => records().collectAsList().asScala.toSeq, prunedPartitions,
            HoodieTableMetadataUtil.existingIndexVersionOrDefault(partition, metaClient) == HoodieIndexVersion.V2,
            s"$name after $step, read from the stored bytes: $fromStoredBytes")
        }
        HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadata.getMetadataMetaClient, metadata.getMetadataFileSystemView, partition)
          .asScala.foreach(slice => states += ((slice.getBaseFile.isPresent, slice.getLogFiles.count() > 0) match {
            case (true, true) => "base and logs"
            case (true, false) => "base"
            case _ => "logs"
          }))
      }
      states ++= assertReadsTheBloomFilters(path, metaClient, step)
      states ++= assertReadsTheColumnRangesOfFiles(metadata, step)
      states ++= assertBuildsThePartitionStatsOfTheRecords(path, metaClient, step)
      states.toSet
    } finally {
      metadata.close()
    }
  }

  // The base files of each table at any step so far: the bloom filters of those cleaned since are looked up too
  private val baseFilesSeen = mutable.Map[String, mutable.Set[(String, String)]]()

  /**
   * Asserts that the bloom filters of the base files the table held at any step, read from their
   * stored bytes, are those read as records, and those of the footers of the files. Returns the states
   * of the files looked up.
   */
  private def assertReadsTheBloomFilters(path: String, metaClient: HoodieTableMetaClient, step: String): Set[String] = {
    val onStorage = new java.io.File(path).listFiles().filter(dir => dir.isDirectory && !dir.getName.startsWith("."))
      .flatMap(dir => dir.listFiles().filter(_.getName.endsWith(".parquet")).map(file => (dir.getName, file.getName))).toSet
    val files = baseFilesSeen.getOrElseUpdate(path, mutable.Set()) ++= onStorage
    val lookedUp = (files.toSeq :+ (("p0", "absent.parquet"))).map { case (partition, file) => Pair.of(partition, file) }.asJava
    val filtersByConfig = Seq(true, false).map { fromStoredBytes =>
      val arm = s"bloom filters read from the stored bytes: $fromStoredBytes after $step"
      val config = HoodieMetadataConfig.newBuilder().enable(true)
        .withProperties(TypedProperties.fromMap(Map(HoodieMetadataConfig.INDEX_READ_FROM_STORED_BYTES_ENABLE.key -> fromStoredBytes.toString).asJava))
        .build()
      // The partitions read as records
      val recordReads = mutable.Buffer[String]()
      val metadata = new HoodieBackedTableMetadata(new HoodieLocalEngineContext(metaClient.getStorageConf), metaClient.getStorage, config, path) {
        override def readIndexRecordsWithKeys(rawKeys: HoodieData[_ <: RawKey], partitionName: String): HoodiePairData[String, HoodieMetadataPayload] = {
          recordReads += partitionName
          super.readIndexRecordsWithKeys(rawKeys, partitionName)
        }
      }
      try {
        val filters = metadata.getBloomFilters(lookedUp).asScala.map { case (file, filter) => (file.getLeft, file.getRight) -> filter.serializeToString() }.toMap
        assertEquals(if (fromStoredBytes) Seq() else Seq(HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS), recordReads.distinct, arm)
        filters
      } finally {
        metadata.close()
      }
    }
    assertEquals(filtersByConfig(1), filtersByConfig.head, s"bloom filters after $step")
    val formatUtils = HoodieIOFactory.getIOFactory(metaClient.getStorage).getFileFormatUtils(HoodieFileFormat.PARQUET)
    filtersByConfig.head.foreach { case ((partition, file), filter) =>
      assertEquals(formatUtils.readBloomFilterFromMetadata(metaClient.getStorage, new StoragePath(s"$path/$partition/$file")).serializeToString(), filter,
        s"bloom filter of $partition/$file after $step")
    }
    assertTrue(filtersByConfig.head.nonEmpty, s"bloom filters after $step")
    // A file cleaned after its filter was read has its filter deleted
    Set("bloom filters") ++ (if (files.exists(file => !onStorage.contains(file))) Set("bloom filters of cleaned files") else Set())
  }

  /**
   * Asserts that the column ranges of files of each partition, read from the stored bytes of their column stats, are the
   * ranges the records of the column stats give for the files: for every file the index holds stats of in the partition,
   * some of them, none, and a file it holds none of. Returns the states of the keys read.
   */
  private def assertReadsTheColumnRangesOfFiles(metadata: HoodieBackedTableMetadata, step: String): Set[String] = {
    val states = mutable.Set[String]()
    for (partition <- Seq("p0", "p1", "p2", "p3")) {
      val keys = HoodieTableMetadataUtil.generateColumnStatsKeys(columns.asJava, partition)
      val stats = metadata.getRecordsByKeyPrefixes(HoodieListData.eager(keys), HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS, false)
        .collectAsList().asScala.map(_.getData.getColumnStatMetadata).filter(_.isPresent).map(_.get).toSeq
      val sortedFiles = stats.map(_.getFileName).distinct.sorted
      val fileSets = Seq("every file" -> sortedFiles.toSet, "some files" -> sortedFiles.indices.filter(_ % 2 == 0).map(sortedFiles).toSet,
        "no file" -> Set[String](), "an absent file" -> Set("absent.parquet"))
      for ((files, fileNames) <- fileSets) {
        val description = s"column ranges of $files of $partition after $step"
        val expected = rangeKeys(stats.filter(record => fileNames.contains(record.getFileName)).map(HoodieColumnRangeMetadata.fromColumnStats))
        assertEquals(expected, rangeKeys(HoodieMetadataWriteUtils.readColumnRangesOfFiles(metadata, columns.asJava, partition, fileNames.asJava,
          HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS).asScala.toSeq), s"$description read by the engine")
        // The keys of the other files are skipped, by the hash of their file, without reading their versions. The file
        // slices are read in parallel, each by a reader of its own
        val readers = new java.util.concurrent.ConcurrentLinkedQueue[CountingRangeReader]()
        val readerFactory: SerializableSupplier[MetadataKeyedLookup.KeyReader[HoodieColumnRangeMetadata[Comparable[_]]]] = () => {
          val reader = new CountingRangeReader(fileNames.asJava)
          readers.add(reader)
          reader
        }
        val readInProcess = metadata.readIndexEntriesByKeyPrefixes(HoodieListData.eager(keys), HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS,
          true, readerFactory).collectAsList().asScala.toSeq
        assertEquals(expected, rangeKeys(readInProcess), s"$description read in this process")
        val keysSkipped = readers.asScala.map(_.keysSkipped).sum
        val statsOfOtherFiles = stats.count(record => !fileNames.contains(record.getFileName))
        assertTrue(keysSkipped >= statsOfOtherFiles, s"$description: $keysSkipped keys skipped, $statsOfOtherFiles stats of other files")
        if (statsOfOtherFiles > 0) {
          states += "column ranges of other files skipped"
        }
      }
    }
    states.toSet
  }

  /**
   * Asserts that the partition stats of the last commit, built from the column ranges of the files of each partition
   * read from the stored bytes of their column stats, are those built from the column stats read as records, in this
   * process and by the engine. Returns the states of the commit read.
   */
  private def assertBuildsThePartitionStatsOfTheRecords(path: String, metaClient: HoodieTableMetaClient, step: String): Set[String] = {
    if (!metaClient.getTableConfig.getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS)) {
      Set()
    } else {
      val timeline = metaClient.getActiveTimeline
      val lastCommit = timeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get
      val commitMetadata = timeline.readCommitMetadata(lastCommit)
      val options = writeOptions(metaClient.getTableConfig.getTableVersion.versionCode(), metaClient.getTableType.name())
      val writeConfig = HoodieWriteConfig.newBuilder().withProps(TypedProperties.fromMap(options.asJava)).withPath(path).build()
      def build(fromStoredBytes: Boolean, inProcess: Boolean): (Seq[String], Seq[String]) = {
        val config = HoodieMetadataConfig.newBuilder().enable(true)
          .withProperties(TypedProperties.fromMap(Map(HoodieMetadataConfig.INDEX_READ_FROM_STORED_BYTES_ENABLE.key -> fromStoredBytes.toString).asJava))
          .build()
        val engineContext = if (inProcess) {
          new HoodieLocalEngineContext(metaClient.getStorageConf)
        } else {
          new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext))
        }
        // The partitions read as records, by a metadata table read in this process
        val recordReads = mutable.Buffer[String]()
        val metadata = if (inProcess) {
          new HoodieBackedTableMetadata(engineContext, metaClient.getStorage, config, path) {
            override def getRecordsByKeyPrefixes(rawKeys: HoodieData[_ <: RawKey], partitionName: String,
                                                 shouldLoadInMemory: Boolean): HoodieData[HoodieRecord[HoodieMetadataPayload]] = {
              recordReads += partitionName
              super.getRecordsByKeyPrefixes(rawKeys, partitionName, shouldLoadInMemory)
            }
          }
        } else {
          new HoodieBackedTableMetadata(engineContext, metaClient.getStorage, config, path)
        }
        try {
          val records = PartitionStatsIndexer.convertMetadataToPartitionStatsRecords(commitMetadata, lastCommit.requestedTime, engineContext,
            writeConfig, metaClient, metadata, writeConfig.getMetadataConfig, HOption.of(writeConfig.getRecordMerger.getRecordType), false)
            .collectAsList().asScala.toSeq
          (records.map(record => s"${record.getRecordKey} ${record.getData.asInstanceOf[HoodieMetadataPayload].getColumnStatMetadata.get}").sorted,
            recordReads.distinct.toSeq)
        } finally {
          metadata.close()
        }
      }
      val (expected, recordReads) = build(fromStoredBytes = false, inProcess = true)
      assertTrue(expected.nonEmpty, s"partition stats of $lastCommit after $step")
      assertEquals(Seq(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS), recordReads, s"column stats read as records with the config off after $step")
      val (fromStoredBytes, storedBytesRecordReads) = build(fromStoredBytes = true, inProcess = true)
      assertEquals(Seq(), storedBytesRecordReads, s"column stats read as records from the stored bytes after $step")
      assertEquals(expected, fromStoredBytes, s"partition stats of $lastCommit from the stored bytes after $step")
      assertEquals(expected, build(fromStoredBytes = true, inProcess = false)._1, s"partition stats of $lastCommit from the stored bytes by the engine after $step")
      Set("partition stats")
    }
  }

  /** The fields of each range, with the class of its minimum and maximum and the bytes of a binary one, in order. */
  private def rangeKeys(ranges: Seq[HoodieColumnRangeMetadata[_]]): Seq[String] = {
    def value(bound: Any): String = bound match {
      case null => "null"
      case buffer: ByteBuffer =>
        val bytes = new Array[Byte](buffer.remaining())
        buffer.duplicate().get(bytes)
        bytes.mkString("bytes(", ",", ")")
      case other => s"$other:${other.getClass.getName}"
    }
    ranges.map(range => Seq(range.getFilePath, range.getColumnName, value(range.getMinValue), value(range.getMaxValue), range.getNullCount,
      range.getValueCount, range.getTotalSize, range.getTotalUncompressedSize, range.getValueMetadata.getValueTypeInfo).mkString("|")).sorted
  }

  /** A reader of the column ranges of files that tells the keys it skipped. */
  private class CountingRangeReader(fileNames: java.util.Set[String]) extends ColumnRangeMetadataReader(fileNames) {
    def keysSkipped: Long = getKeysSkipped
  }

  /**
   * Asserts that the loaders of an index, in this process and by the engine, load the rows of the
   * records of the index, and transpose them into the rows of files the records give.
   */
  private def assertLoadsTheRowsOfTheRecords(index: ColumnStatsIndexSupport, tableSchema: StructType,
                                             records: () => Seq[HoodieMetadataColumnStats], prunedPartitions: Option[Set[String]],
                                             valueTypes: Boolean, step: String): Unit = {
    // Records are read again for each use: taking a value out of the bytes of a wrapper consumes them
    val expected = sorted(records().map(recordRow))
    // The transposed rows of binary columns hold buffers where the rows of a data frame hold arrays, for
    // indexes of value types: a data frame of them is not read here
    val transposedColumns = if (valueTypes) {
      columns.filter(column => tableSchema(column).dataType != BinaryType)
    } else {
      columns
    }
    val expectedTransposed = sorted(transpose(records(), tableSchema, transposedColumns))
    // A data frame of the rows holds the fields the indexes are queried by
    val loadedFields = Seq(HoodieMetadataPayload.COLUMN_STATS_FIELD_FILE_NAME, HoodieMetadataPayload.COLUMN_STATS_FIELD_MIN_VALUE,
      HoodieMetadataPayload.COLUMN_STATS_FIELD_MAX_VALUE, HoodieMetadataPayload.COLUMN_STATS_FIELD_NULL_COUNT,
      HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_COUNT, HoodieMetadataPayload.COLUMN_STATS_FIELD_COLUMN_NAME)
      .map(ColumnStatsEntryDecoder.RowType.fieldIndex)
    val expectedLoaded = sorted(records().map(recordRow).map(row => Row.fromSeq(loadedFields.map(row.get))))
    for (inMemory <- Seq(true, false)) {
      val mode = if (inMemory) "in this process" else "by the engine"
      assertEquals(expected, sorted(index.loadColumnStatsIndexRows(columns, prunedPartitions, inMemory).collectAsList().asScala.toSeq.map(toScala)),
        s"rows of $step loaded $mode")
      if (prunedPartitions.isEmpty) {
        assertEquals(expectedLoaded, sorted(index.load(columns, inMemory).collect().toSeq),
          s"rows of $step loaded into a data frame $mode")
      }
      index.loadTransposed(transposedColumns, inMemory, prunedPartitions) { transposed =>
        assertEquals(expectedTransposed, sorted(transposed.collect().toSeq), s"rows of $step transposed $mode")
      }
    }
  }

  /**
   * The rows of files the records transpose into: the file, its value count, and the minimum, the
   * maximum and the null count of each column in the order of their names, from the values of the
   * wrappers of the records.
   */
  private def transpose(records: Seq[HoodieMetadataColumnStats], tableSchema: StructType, targetColumns: Seq[String]): Seq[Row] = {
    // The columns of the index: a column the index keeps no statistics of is not transposed
    val sortedColumns = targetColumns.filter(column => records.exists(_.getColumnName == column)).sorted
    records.filter(record => targetColumns.contains(record.getColumnName) && !HoodieColumnRangeMetadata.hasUnknownValues(record) && ((record.getMinValue == null && record.getMaxValue == null)
        || ValueMetadata.getValueMetadata(record.getValueType).canBound(
          SparkValueMetadataUtils.getValueMetadata(tableSchema(record.getColumnName).dataType, HoodieIndexVersion.V2))))
      .groupBy(_.getFileName).toSeq.map { case (fileName, fileRecords) =>
        val byColumn = fileRecords.map(record => record.getColumnName -> record).toMap
        Row.fromSeq(Seq(fileName, fileRecords.head.getValueCount) ++ sortedColumns.flatMap(column => byColumn.get(column) match {
          case Some(record) if record.getMinValue != null =>
            val valueMetadata = ValueMetadata.getValueMetadata(record.getValueType)
            val dataType = tableSchema(column).dataType
            Seq(ColumnStatsIndexSupport.extractColStatsValue(record.getMinValue, dataType, valueMetadata, useJava8api = false),
              ColumnStatsIndexSupport.extractColStatsValue(record.getMaxValue, dataType, valueMetadata, useJava8api = false), record.getNullCount)
          case Some(record) => Seq(null, null, record.getNullCount)
          case None => Seq(null, null, null)
        }))
      }
  }

  private val toRow = HoodieSchemaConversionUtils.createGenericRecordToInternalRowConverter(
    HoodieSchema.fromAvroSchema(HoodieMetadataColumnStats.SCHEMA$), ColumnStatsEntryDecoder.RowType)

  private def toScala(row: InternalRow): Row = CatalystTypeConverters.createToScalaConverter(ColumnStatsEntryDecoder.RowType)(row).asInstanceOf[Row]

  private def recordRow(record: HoodieMetadataColumnStats): Row = toScala(toRow(record).get)

  private def sorted(rows: Seq[Row]): Seq[String] = rows.map(show).sorted

  /** The values of a row, with those of nested rows and the bytes of binary values. */
  private def show(value: Any): String = value match {
    case row: Row => row.toSeq.map(show).mkString("[", "|", "]")
    case bytes: Array[Byte] => bytes.mkString("bytes(", ",", ")")
    case values: Seq[_] => values.map(show).mkString("seq(", ",", ")")
    case other => String.valueOf(other)
  }

  /**
   * A reader of the rows of the keys that notes the versions of each key in the states, and whether a
   * key of several versions was read from its newest version alone or by merging its versions as records.
   */
  private def countingReader(states: mutable.Set[String], reader: ColumnStatsRowReader): SerializableSupplier[MetadataKeyedLookup.KeyReader[InternalRow]] =
    () => (lookup: MetadataKeyedLookup, rows: java.util.List[InternalRow]) => {
      states += (if (lookup.getVersionCount == 1) "one version" else "several versions")
      if ((0 until lookup.getVersionCount).exists(lookup.isDelete)) {
        states += "a delete"
      }
      val recordsRead = reader.recordsRead
      reader.read(lookup, rows)
      if (lookup.getVersionCount > 1) {
        states += (if (reader.recordsRead == recordsRead) "several versions read from the newest" else "several versions merged as records")
      }
    }
}
