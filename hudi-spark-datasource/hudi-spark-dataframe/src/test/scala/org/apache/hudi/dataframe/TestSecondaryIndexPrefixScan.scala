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

import org.apache.hudi.{ColumnStatsIndexSupport, DataSourceWriteOptions, HoodieSchemaConversionUtils}
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.config.{HoodieMetadataConfig, TypedProperties}
import org.apache.hudi.common.data.HoodieListData
import org.apache.hudi.common.engine.HoodieLocalEngineContext
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{FileSlice, HoodieRecord}
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion, TableSchemaResolver}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.index.HoodieSparkIndexClient
import org.apache.hudi.io.util.IOUtils
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, HoodieIndexVersion, HoodieTableMetadataUtil, MetadataKeyedLookup, SecondaryIndexKeyUtils, SecondaryIndexPrefixRawKey}

import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.{functions, Row, SaveMode, SparkSession}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test, TestInstance}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource}

import java.nio.charset.StandardCharsets
import java.nio.file.Path

import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Tests that the prefix scan of the stored bytes of secondary index entries reads the keys that
 * the record reader of the metadata table reads for the same secondary keys, over the states the
 * file slices of a secondary index go through.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestSecondaryIndexPrefixScan {

  @TempDir
  var tempDir: Path = _

  private var spark: SparkSession = _

  // Secondary keys never written, among them ones that sort before, between and after the ones written
  private val absentSecondaryKeys = Seq("", "a0", "b", "éz", "😁", "zz", "￿￿")

  @BeforeAll
  def setUp(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("hoodie-secondary-index-prefix-scan-test")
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

  /** Secondary indexes are of version 1 on tables of version 8, and of version 2 from version 9 on. */
  def tables(): java.util.stream.Stream[Arguments] = {
    val current = HoodieTableVersion.current().versionCode()
    java.util.stream.Stream.of(
      Arguments.of(Int.box(8), "COPY_ON_WRITE"), Arguments.of(Int.box(8), "MERGE_ON_READ"),
      Arguments.of(Int.box(9), "MERGE_ON_READ"), Arguments.of(Int.box(9), "COPY_ON_WRITE"),
      Arguments.of(Int.box(current), "MERGE_ON_READ"), Arguments.of(Int.box(current), "COPY_ON_WRITE"))
  }

  @ParameterizedTest(name = "table version {0}, {1}")
  @MethodSource(Array("tables"))
  def testScansTheKeysTheRecordReaderReads(tableVersion: Int, tableType: String): Unit = {
    val path = tempDir.resolve(s"si_scan_${tableVersion}_$tableType").toString
    val options = writeOptions(tableVersion, tableType)
    // The secondary key of each record key the table holds, and every secondary key written
    val live = mutable.Map[String, String]()
    val everWritten = mutable.Set[String]()
    val sliceStates = mutable.Set[String]()
    val versionStates = mutable.Set[String]()
    def check(step: String): Unit = {
      val (slices, versions) = assertScansWhatTheRecordReaderReads(path, everWritten.toSet, live.toMap, step)
      sliceStates ++= slices
      versionStates ++= versions
    }
    def upsert(step: String, rows: (String, String)*): Unit = {
      write(path, options, "upsert", rows)
      live ++= rows
      everWritten ++= rows.map(_._2)
      if (step != null) {
        check(step)
      }
    }
    def delete(step: String, keys: String*): Unit = {
      write(path, options, "delete", keys.map(key => (key, live(key))))
      live --= keys
      check(step)
    }

    // Secondary keys with the characters the key of an entry escapes, of one to four UTF-8 bytes per
    // character, and ones that start with others
    upsert(null, ("k01", "a"), ("k02", "ab"), ("k03", "a$b"), ("k04", "x\\y"), ("k05", "été"), ("k06", "😀"),
      ("k07", "￿z"), ("k08", "a"), ("k09", "$"), ("k10", "ab"), ("k11", "a$"), ("k1$", "a"))
    createSecondaryIndex(path, options)
    check("the index built")
    upsert("secondary keys changed and rows inserted", ("k01", "ab"), ("k02", "😀"), ("k12", "a"), ("k13", "cé"), ("k1$", "x\\y"))
    delete("deletes", "k03", "k06", "k10")
    upsert("rows written again after their delete", ("k03", "a$b"), ("k06", "a"), ("k14", "￿z"))
    upsert("secondary keys changed back", ("k01", "a"), ("k13", "ab"))
    upsert("more changes", ("k05", "a"), ("k15", "$$"), ("k09", "ab"))
    // The secondary index entries of a commit that is rolled back are neither added nor deleted
    val beforeRollback = live.toMap
    // The commit does not compact the metadata table: a commit it was compacted with is not rolled back
    val notCompacting = options + ("hoodie.metadata.compact.max.delta.commits" -> "100")
    write(path, notCompacting, "upsert", Seq(("r01", "a"), ("k02", "ab")))
    rollBackLastCommit(path, notCompacting)
    check("a rolled back commit")
    assertEquals(beforeRollback, live.toMap)
    upsert("changes after the rollback", ("k02", "a$"), ("k16", "été"))
    // A commit that is not completed on the timeline of the table, as after a write that failed
    // between the commit to its metadata table and its own: its entries do not count.
    write(path, options, "upsert", Seq(("u01", "a"), ("k01", "😀")))
    val timeline = createMetaClient(path).getActiveTimeline
    timeline.deleteInstantFileIfExists(timeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get)
    check("a commit that did not complete")

    val metaClient = createMetaClient(path)
    assertEquals(HoodieTableVersion.fromVersionCode(tableVersion), metaClient.getTableConfig.getTableVersion)
    assertEquals(if (tableVersion == 8) HoodieIndexVersion.V1 else HoodieIndexVersion.V2,
      HoodieTableMetadataUtil.existingIndexVersionOrDefault(indexPartition, metaClient))
    // The scans ran over file slices of base files alone and of base files and log files
    assertEquals(Set("base", "base and logs"), sliceStates.toSet)
    // Keys whose newest version is a delete were scanned, and keys of several versions
    assertTrue(versionStates.contains("deleted"), versionStates.toString)
    assertTrue(versionStates.contains("several versions"), versionStates.toString)
  }

  @Test
  def testScansManyKeysOfASecondaryKeyInABaseFileOfSeveralBlocksUnderLogFiles(): Unit = {
    val path = tempDir.resolve("si_scan_many_keys").toString
    val options = writeOptions(HoodieTableVersion.current().versionCode(), "MERGE_ON_READ")
    // The keys take more than 3 MB, and a block of an HFile holds 1 MB of keys and values at most:
    // the base file of the index has four blocks or more, and the keys of a secondary key span blocks.
    val keyCount = 40000
    val key = (i: Int) => f"key-$i%06d-${"x" * 80}"
    val live = mutable.Map[String, String]() ++ (0 until keyCount).map(i => key(i) -> s"s${i % 7}")
    write(path, options, "bulk_insert", live.toSeq)
    createSecondaryIndex(path, options)
    val changed = (0 until keyCount by 101).map(i => key(i) -> "s7")
    write(path, options, "upsert", changed)
    live ++= changed
    val deleted = (0 until keyCount by 97).map(i => key(i) -> live(key(i)))
    write(path, options, "delete", deleted)
    live --= deleted.map(_._1)
    val (slices, _) = assertScansWhatTheRecordReaderReads(path, (0 to 7).map(i => s"s$i").toSet, live.toMap, "updates and deletes")
    assertEquals(Set("base and logs"), slices)
    // Secondary keys that skip over the keys of others, so that each scan seeks past keys of the blocks
    assertScansWhatTheRecordReaderReads(path, Set("s3", "s35", "s6"), live.filter(row => Set("s3", "s6").contains(row._2)).toMap,
      "updates and deletes, for some of the secondary keys")
  }

  @Test
  def testReadsTheIndexesFromTheStoredBytesOrAsRecordsAsConfigured(): Unit = {
    val path = tempDir.resolve("index_reads_switch").toString
    val options = writeOptions(HoodieTableVersion.current().versionCode(), "MERGE_ON_READ") ++ Map(
      "hoodie.metadata.index.column.stats.enable" -> "true",
      "hoodie.metadata.index.column.stats.column.list" -> "ts")
    val live = mutable.Map[String, String]() ++ (1 to 12).map(i => f"k$i%02d" -> s"s${i % 4}")
    write(path, options, "insert", live.toSeq)
    createSecondaryIndex(path, options)
    // An insert, which goes to the small base file with the update next to it, and then an update alone, which goes to a
    // log file
    for (changed <- Seq(Seq("k05" -> "s1", "k13" -> "s1"), Seq("k01" -> "s9"))) {
      write(path, options, "upsert", changed)
      live ++= changed
    }
    val deleted = Seq("k02", "k07")
    write(path, options, "delete", deleted.map(key => key -> live(key)))
    live --= deleted

    // The expectations come from the table: the file group of each row by its meta fields, and the stats of each base
    // file from the file itself
    val rows = spark.read.format("hudi").load(path).collect()
    assertEquals(live.toMap, rows.map(row => row.getAs[String]("key") -> row.getAs[String]("sec")).toMap)
    val locations = rows.map(row => row.getAs[String](HoodieRecord.RECORD_KEY_METADATA_FIELD) ->
      (row.getAs[String](HoodieRecord.PARTITION_PATH_METADATA_FIELD), FSUtils.getFileId(row.getAs[String](HoodieRecord.FILENAME_METADATA_FIELD)))).toMap
    val secondaryKeys = (live.values.toSeq ++ Seq("s2", "absent")).distinct
    val baseFileStats = new java.io.File(path, "p1").listFiles().map(_.getName).filter(_.endsWith(".parquet")).map { name =>
      name -> statsOf(spark.read.parquet(s"$path/p1/$name").agg(functions.count("ts"), functions.min("ts"), functions.max("ts")).head())
    }.toMap
    val metaClient = createMetaClient(path)
    val hoodieSchema = new TableSchemaResolver(metaClient).getTableSchema
    val tableSchema = HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(hoodieSchema)

    // The stored bytes are read by default, and the records when the config says so
    val statsOfReads = Seq((None, true), (Some("false"), false)).map { case (setting, fromStoredBytes) =>
      val arm = s"read from the stored bytes: $fromStoredBytes"
      val props = new TypedProperties()
      setting.foreach(props.setProperty("hoodie.metadata.index.read.from.stored.bytes.enable", _))
      val metadataConfig = HoodieMetadataConfig.newBuilder().fromProperties(props).enable(true).build()
      val metadata = new HoodieBackedTableMetadata(new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext)),
        metaClient.getStorage, metadataConfig, path)
      try {
        assertEquals(fromStoredBytes, metadata.readsIndexEntriesFromStoredBytes(), arm)
        val keys = live.keys.toSeq ++ deleted :+ "absent"
        assertEquals(locations, metadata.readRecordIndexLocationsWithKeys(HoodieListData.eager(keys.asJava)).collectAsList().asScala
          .map(pair => pair.getKey -> (pair.getValue.getPartitionPath, pair.getValue.getFileId)).toMap, s"record index, $arm")
        assertEquals(live.toSeq.map(_.swap).sorted, metadata.readSecondaryIndexDataTableRecordKeysWithKeys(
          HoodieListData.eager(secondaryKeys.asJava), indexPartition).collectAsList().asScala.map(pair => (pair.getKey, pair.getValue)).sorted,
          s"secondary index, $arm")
        val stats = new ColumnStatsIndexSupport(spark, tableSchema, hoodieSchema, metadataConfig, metaClient)
          .loadTransposed(Seq("ts"), shouldReadInMemory = false) { transposed =>
            transposed.select("fileName", "valueCount", "ts_minValue", "ts_maxValue").collect()
              .map(row => row.getString(0) -> statsOf(Row(row.get(1), row.get(2), row.get(3)))).toMap
          }
        assertEquals(baseFileStats, stats.filter(_._1.endsWith(".parquet")), s"column stats of the base files, $arm")
        stats
      } finally {
        metadata.close()
      }
    }
    // The log file the update was appended to has its stats too, which both reads return
    assertTrue(statsOfReads.head.exists(entry => FSUtils.isLogFile(entry._1)), statsOfReads.head.toString)
    assertEquals(statsOfReads.head, statsOfReads(1))
  }

  /** The value count, minimum and maximum of a row of them, the bounds null for a file without a value. */
  private def statsOf(row: Row): (Long, Option[Long], Option[Long]) =
    (row.getLong(0), Option(row.get(1)).map(_.asInstanceOf[Long]), Option(row.get(2)).map(_.asInstanceOf[Long]))

  private val indexPartition = "secondary_index_idx_sec"

  private val schema = StructType(Seq(
    StructField("key", StringType, nullable = false),
    StructField("sec", StringType, nullable = false),
    StructField("ts", LongType, nullable = false),
    StructField("part", StringType, nullable = false)))

  private def writeOptions(tableVersion: Int, tableType: String): Map[String, String] = Map(
    "hoodie.table.name" -> "test_secondary_index_prefix_scan",
    // The tables are written on the record write path
    DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false",
    DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key",
    DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "part",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.table.type" -> tableType,
    HoodieTableConfig.VERSION.key -> tableVersion.toString,
    HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString,
    "hoodie.metadata.enable" -> "true",
    "hoodie.index.type" -> "RECORD_INDEX",
    "hoodie.metadata.record.index.enable" -> "true",
    "hoodie.metadata.index.secondary.enable" -> "true",
    "hoodie.metadata.global.record.level.index.min.filegroup.count" -> "2",
    "hoodie.metadata.global.record.level.index.max.filegroup.count" -> "2",
    "hoodie.metadata.compact.max.delta.commits" -> "6",
    "hoodie.compact.inline" -> "false",
    // Building an index takes a lock, as for a writer next to others
    "hoodie.write.lock.provider" -> "org.apache.hudi.core.transaction.lock.InProcessLockProvider",
    "hoodie.embed.timeline.server" -> "false")

  private var ts = 0L

  private def write(path: String, options: Map[String, String], operation: String, rows: Seq[(String, String)]): Unit = {
    ts += 1
    spark.createDataFrame(rows.map { case (key, sec) => Row(key, sec, ts, "p1") }.asJava, schema).write.format("hudi")
      .options(options).option(DataSourceWriteOptions.OPERATION.key, operation).mode(SaveMode.Append).save(path)
  }

  /** Creates the secondary index on the column of secondary keys, as CREATE INDEX does. */
  private def createSecondaryIndex(path: String, options: Map[String, String]): Unit = {
    val columns = new java.util.LinkedHashMap[String, java.util.Map[String, String]]()
    columns.put("sec", new java.util.HashMap[String, String]())
    // The index is built with the write configuration of the session
    options.foreach { case (key, value) => spark.conf.set(key, value) }
    try {
      new HoodieSparkIndexClient(spark).create(createMetaClient(path), "idx_sec", HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX,
        columns, new java.util.HashMap[String, String](), options.asJava)
    } finally {
      options.keys.foreach(spark.conf.unset)
    }
  }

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
   * Scans each file slice of the secondary index for every secondary key ever written and the
   * absent ones, and asserts that the scan reads the keys of the entries the record reader reads,
   * which are those of the rows the table holds. Returns the states of the file slices scanned and
   * of the keys read.
   */
  private def assertScansWhatTheRecordReaderReads(path: String,
                                                  everWritten: Set[String],
                                                  live: Map[String, String],
                                                  step: String): (Set[String], Set[String]) = {
    val metaClient = createMetaClient(path)
    val metadata = new HoodieBackedTableMetadata(new HoodieLocalEngineContext(metaClient.getStorageConf), metaClient.getStorage,
      HoodieMetadataConfig.newBuilder().enable(true).build(), path)
    try {
      val secondaryKeys = (everWritten.toSeq ++ absentSecondaryKeys).distinct
      val prefixes = secondaryKeys.map(new SecondaryIndexPrefixRawKey(_))
      val expected = metadata.getRecordsByKeyPrefixes(HoodieListData.eager(prefixes.asJava), indexPartition, true)
        .collectAsList().asScala.map(_.getRecordKey).toSet
      val slices = HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(metadata.getMetadataMetaClient,
        metadata.getMetadataFileSystemView, indexPartition).asScala.toSeq
      assertEquals(2, slices.size)
      val sliceStates = mutable.Set[String]()
      val versionStates = mutable.Set[String]()
      val actual = slices.flatMap { slice =>
        sliceStates += ((slice.getBaseFile.isPresent, slice.getLogFiles.count() > 0) match {
          case (true, true) => "base and logs"
          case (true, false) => "base"
          case _ => "logs"
        })
        val scanned = scan(metadata, slice, prefixes.map(_.encode()), versionStates)
        assertEquals(scanned, scanKeyByKey(metadata, slice, prefixes.map(_.encode())), s"keys of the scan key by key after $step")
        scanned
      }
      assertEquals(actual.size, actual.toSet.size, s"keys scanned twice after $step")
      assertEquals(expected, actual.toSet, s"keys scanned after $step")
      assertEquals(live.map { case (key, sec) => SecondaryIndexKeyUtils.constructSecondaryIndexKey(sec, key) }.toSet,
        actual.toSet, s"keys of the rows after $step")
      assertReadsWhatTheRecordReaderReads(path, secondaryKeys, expected, step)
      (sliceStates.toSet, versionStates.toSet)
    } finally {
      metadata.close()
    }
  }

  /**
   * Asserts that the reads of the secondary index of the metadata table, which read the entries
   * from their stored bytes, return what the record reader returns for the secondary keys: the
   * keys of the entries it reads, the record keys of those, and their locations in the record index.
   * The engine reads the file slices.
   */
  private def assertReadsWhatTheRecordReaderReads(path: String, secondaryKeys: Seq[String], entryKeys: Set[String], step: String): Unit = {
    val metaClient = createMetaClient(path)
    val metadata = new HoodieBackedTableMetadata(new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext)),
      metaClient.getStorage, HoodieMetadataConfig.newBuilder().enable(true).build(), path)
    try {
      assertTrue(metadata.readsIndexEntriesFromStoredBytes())
      val pairs = entryKeys.toSeq.map(SecondaryIndexKeyUtils.getSecondaryKeyRecordKeyPair).map(pair => (pair.getKey, pair.getValue))
      assertEquals(pairs.sorted, metadata.readSecondaryIndexDataTableRecordKeysWithKeys(HoodieListData.eager(secondaryKeys.asJava), indexPartition)
        .collectAsList().asScala.map(pair => (pair.getKey, pair.getValue)).sorted, s"secondary and record keys after $step")
      val recordKeys = pairs.map(_._2)
      val locations = metadata.readRecordIndexLocationsWithKeys(HoodieListData.eager(recordKeys.asJava))
        .collectAsList().asScala.map(pair => (pair.getKey, pair.getValue)).toMap
      assertEquals(recordKeys.toSet, locations.keySet, s"located record keys after $step")
      assertEquals(locations, metadata.readSecondaryIndexLocationsWithKeys(HoodieListData.eager(secondaryKeys.asJava), indexPartition)
        .collectAsList().asScala.map(pair => (pair.getKey, pair.getValue)).toMap, s"locations after $step")
      if (HoodieTableMetadataUtil.existingIndexVersionOrDefault(indexPartition, metaClient) == HoodieIndexVersion.V2) {
        // The record reader of an index of version 2 reads the file slice each secondary key is routed to
        val routed = metadata.readIndexRecordsWithKeys(HoodieListData.eager(secondaryKeys.map(new SecondaryIndexPrefixRawKey(_)).asJava),
          indexPartition).collectAsList().asScala.map(pair => SecondaryIndexKeyUtils.getRecordKeyFromSecondaryIndexKey(pair.getKey))
        assertEquals(recordKeys.sorted, routed.sorted, s"record keys of the routed read after $step")
        assertEquals(recordKeys.sorted, metadata.readSecondaryIndexDataTableRecordKeysV2(HoodieListData.eager(secondaryKeys.asJava), indexPartition)
          .collectAsList().asScala.sorted, s"record keys after $step")
        assertEquals(locations.values.toSeq.map(_.toString).sorted,
          metadata.readSecondaryIndexLocations(HoodieListData.eager(secondaryKeys.asJava), indexPartition).collectAsList().asScala.map(_.toString).sorted,
          s"locations without keys after $step")
      }
    } finally {
      metadata.close()
    }
  }

  /**
   * The keys of the entries a file slice of a secondary index holds under the prefixes, by a scan
   * of their stored bytes: the newest version of a key decides, as the payload of the index merges
   * them, and the key is held unless that version is a delete.
   */
  private def scan(metadata: HoodieBackedTableMetadata, slice: FileSlice, prefixes: Seq[String], versionStates: mutable.Set[String]): Seq[String] = {
    val lookup = metadata.openIndexLookup(slice)
    val keys = mutable.ArrayBuffer[String]()
    try {
      prefixes.map(_.getBytes(StandardCharsets.UTF_8)).sortWith((left, right) => IOUtils.compareTo(left, right) < 0).foreach { prefix =>
        lookup.startPrefixScan(prefix)
        while (lookup.nextKey()) {
          if (lookup.getVersionCount > 1) {
            versionStates += "several versions"
          }
          if (lookup.isDelete(0)) {
            versionStates += "deleted"
          } else {
            keys += new String(lookup.getKeyBytes, lookup.getKeyOffset, lookup.getKeyLength, StandardCharsets.UTF_8)
          }
        }
      }
    } finally {
      lookup.close()
    }
    keys.toSeq
  }

  /**
   * The keys of [[scan]], from the results of a scan of the prefixes, which read one key of the
   * file slice for each result they return.
   */
  private def scanKeyByKey(metadata: HoodieBackedTableMetadata, slice: FileSlice, prefixes: Seq[String]): Seq[String] = {
    var keysRead = 0
    val reader: MetadataKeyedLookup.KeyReader[(String, Boolean)] = (lookup, results) => {
      keysRead += 1
      results.add((new String(lookup.getKeyBytes, lookup.getKeyOffset, lookup.getKeyLength, StandardCharsets.UTF_8), lookup.isDelete(0)))
    }
    val sortedPrefixes = prefixes.sortWith((left, right) =>
      IOUtils.compareTo(left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8)) < 0)
    val results = metadata.openIndexLookup(slice).scanPrefixes(sortedPrefixes.asJava, reader)
    val keys = mutable.ArrayBuffer[(String, Boolean)]()
    try {
      while (results.hasNext) {
        keys += results.next()
        assertEquals(keys.size, keysRead, s"keys read for ${keys.size} results")
      }
    } finally {
      results.close()
    }
    keys.filterNot(_._2).map(_._1).toSeq
  }
}
