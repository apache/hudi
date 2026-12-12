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

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.config.{HoodieMetadataConfig, TypedProperties}
import org.apache.hudi.common.data.HoodieListData
import org.apache.hudi.common.engine.HoodieLocalEngineContext
import org.apache.hudi.common.model.{FileSlice, HoodieRecordGlobalLocation}
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient, HoodieTableVersion}
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.io.util.IOUtils
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, HoodieTableMetadataUtil, MetadataPartitionType, RecordIndexRawKey, RecordIndexValueDecoder}

import org.apache.avro.util.Utf8
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.{Row, SaveMode, SparkSession}
import org.apache.spark.sql.hudi.execution.{RecordIndexLookup, RecordIndexShards}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.junit.jupiter.api.{AfterAll, Assertions, BeforeAll, Test, TestInstance}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource}

import java.nio.charset.StandardCharsets
import java.nio.file.Path

import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Tests that the keyed lookup of the stored bytes of record index entries locates the keys that
 * the record reader of the metadata table locates, in the same file groups, over the states the
 * file slices of a record index go through, and that the lookup node of the write path returns
 * them as its rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestMetadataKeyedLookup {

  @TempDir
  var tempDir: Path = _

  private var spark: SparkSession = _

  private val schema = StructType(Seq(
    StructField("key", StringType, nullable = false),
    StructField("partition", StringType, nullable = false),
    StructField("ts", LongType, nullable = false)))

  // Keys never written, among them ones that sort before, between and after the keys written.
  private val absentKeys = Seq("", "a0", "absent", "\u00e9", "\ud83d\ude00", "zz", "\uffff\uffff")

  @BeforeAll
  def setUp(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("hoodie-metadata-keyed-lookup-test")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.shuffle.partitions", "2")
      // The plan of the lookup node is planned adaptively here, as the plan of a write is unless that is turned off
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  @AfterAll
  def tearDown(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  /**
   * Each table version writes the log files of the metadata table its own way. The table type
   * and the kind of the index alternate over the versions, so that each pair of them is covered.
   */
  def tables(): java.util.stream.Stream[Arguments] = {
    val current = HoodieTableVersion.current().versionCode()
    java.util.stream.Stream.of(
      Arguments.of(Int.box(6), "COPY_ON_WRITE", Boolean.box(false)), Arguments.of(Int.box(6), "MERGE_ON_READ", Boolean.box(true)),
      Arguments.of(Int.box(8), "MERGE_ON_READ", Boolean.box(false)), Arguments.of(Int.box(8), "COPY_ON_WRITE", Boolean.box(true)),
      Arguments.of(Int.box(9), "COPY_ON_WRITE", Boolean.box(false)), Arguments.of(Int.box(9), "MERGE_ON_READ", Boolean.box(true)),
      Arguments.of(Int.box(current), "MERGE_ON_READ", Boolean.box(false)), Arguments.of(Int.box(current), "COPY_ON_WRITE", Boolean.box(true)))
  }

  @ParameterizedTest(name = "table version {0}, {1}, index per partition: {2}")
  @MethodSource(Array("tables"))
  def testLocatesTheKeysTheRecordReaderLocates(tableVersion: Int, tableType: String, partitioned: Boolean): Unit = {
    val path = tempDir.resolve(s"lookup_${tableVersion}_${tableType}_$partitioned").toString
    val indexOptions = if (partitioned) {
      Map("hoodie.index.type" -> "RECORD_LEVEL_INDEX",
        "hoodie.metadata.global.record.level.index.enable" -> "false",
        "hoodie.metadata.record.level.index.enable" -> "true",
        "hoodie.metadata.record.level.index.min.filegroup.count" -> "2",
        "hoodie.metadata.record.level.index.max.filegroup.count" -> "2")
    } else {
      Map("hoodie.index.type" -> "RECORD_INDEX",
        "hoodie.metadata.record.index.enable" -> "true",
        "hoodie.metadata.record.index.min.filegroup.count" -> "2",
        "hoodie.metadata.record.index.max.filegroup.count" -> "2")
    }
    val options = indexOptions ++ Map(
      "hoodie.table.name" -> "test_keyed_lookup_table",
      // The tables are written on the record write path, which does not look keys up this way.
      DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false",
      DataSourceWriteOptions.RECORDKEY_FIELD.key -> "key",
      DataSourceWriteOptions.PARTITIONPATH_FIELD.key -> "partition",
      "hoodie.datasource.write.precombine.field" -> "ts",
      "hoodie.datasource.write.table.type" -> tableType,
      HoodieTableConfig.VERSION.key -> tableVersion.toString,
      HoodieWriteConfig.WRITE_TABLE_VERSION.key -> tableVersion.toString,
      "hoodie.compact.inline" -> "false",
      "hoodie.metadata.compact.max.delta.commits" -> "4",
      "hoodie.embed.timeline.server" -> "false")
    // The rows the table holds, by partition and key.
    val live = mutable.Set[(String, String)]()
    val everWritten = mutable.Set[(String, String)]()
    val sliceStates = mutable.Set[String]()
    var ts = 0L

    def write(operation: String, rows: Seq[(String, String)]): Unit = {
      ts += 1
      spark.createDataFrame(rows.map(row => Row(row._2, row._1, ts)).asJava, schema).write.format("hudi")
        .options(options).option(DataSourceWriteOptions.OPERATION.key, operation).mode(SaveMode.Append).save(path)
      everWritten ++= rows
    }

    def upsert(step: String, rows: (String, String)*): Unit = {
      write("upsert", rows)
      live ++= rows
      sliceStates ++= assertLocatesWhatTheRecordReaderLocates(path, partitioned, everWritten.toSet, live.toSet, step)
    }

    def delete(step: String, rows: (String, String)*): Unit = {
      write("delete", rows)
      live --= rows
      sliceStates ++= assertLocatesWhatTheRecordReaderLocates(path, partitioned, everWritten.toSet, live.toSet, step)
    }

    def rollBackLastCommit(step: String): Unit = {
      val metaClient = createMetaClient(path)
      val lastCommit = metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get
      val client = new SparkRDDWriteClient(new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext)),
        HoodieWriteConfig.newBuilder().withProps(TypedProperties.fromMap(options.asJava)).withPath(path).build())
      try {
        Assertions.assertTrue(client.rollback(lastCommit.requestedTime), s"rollback of $lastCommit")
      } finally {
        client.close()
      }
      sliceStates ++= assertLocatesWhatTheRecordReaderLocates(path, partitioned, everWritten.toSet, live.toSet, step)
    }

    // Keys of one, two, three and four UTF-8 bytes per character. A character outside of the
    // basic plane sorts after U+FFFF by its bytes and before it by its UTF-16 code units.
    val unicodeKeys = Seq("\u043a\u043b\u044e\u0447", "\u30ad\u30fc1", "\uffffz", "k\ud83d\ude00", "\ud835\udd18n", "\u00e9t\u00e9")
    val first = (1 to 12).map(i => (s"p${i % 2 + 1}", f"a$i%02d")) ++ unicodeKeys.zipWithIndex.map { case (key, i) => (s"p${i % 2 + 1}", key) }
    upsert("first write", first: _*)
    upsert("updates and inserts", ("p2", "a01"), ("p1", "a02"), ("p1", "\u043a\u043b\u044e\u0447"), ("p1", "b01"), ("p2", "b\ud83d\ude00"), ("p1", "\uffffy"))
    delete("deletes", ("p2", "a03"), ("p1", "\u043a\u043b\u044e\u0447"), ("p2", "k\ud83d\ude00"), ("p1", "a04"))
    upsert("keys written again after their delete", ("p2", "a03"), ("p2", "k\ud83d\ude00"), ("p2", "c01"))
    // This write compacts the metadata table, so that the writes rolled back next do not: a table
    // of version 6 does not roll a commit back that its metadata table was compacted with.
    upsert("updates over the first base files", ("p1", "a02"), ("p2", "e01"))
    // The rows of a commit that is rolled back are neither added nor deleted.
    val beforeRollbacks = live.toSet
    write("upsert", Seq(("p1", "r01"), ("p2", "r\ud83d\ude00"), ("p2", "a05")))
    rollBackLastCommit("rolled back inserts")
    write("delete", Seq(("p2", "a05"), ("p2", "\u30ad\u30fc1")))
    rollBackLastCommit("rolled back deletes")
    Assertions.assertEquals(beforeRollbacks, live.toSet)
    delete("deletes after the rollbacks", ("p1", "a06"), ("p1", "\uffffz"))
    upsert("inserts after the rollbacks", ("p1", "d01"), ("p1", "a06"), ("p2", "d\ud83d\ude00"))
    if (partitioned) {
      // A key of an index kept per data partition is located in each partition that has it.
      upsert("a key in two partitions", ("p1", "c01"), ("p2", "\u043a\u043b\u044e\u0447"))
      delete("a key deleted in one of its partitions", ("p2", "c01"))
    }
    // A commit that is not completed on the timeline of the table, as after a write that failed
    // between the commit to its metadata table and its own: its entries do not count.
    write("upsert", Seq(("p1", "u01"), ("p2", "u\ud83d\ude00")))
    val timeline = createMetaClient(path).getActiveTimeline
    timeline.deleteInstantFileIfExists(timeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get)
    sliceStates ++= assertLocatesWhatTheRecordReaderLocates(path, partitioned, everWritten.toSet, live.toSet, "a commit that did not complete")

    Assertions.assertEquals(HoodieTableVersion.fromVersionCode(tableVersion), createMetaClient(path).getTableConfig.getTableVersion)
    // The lookups ran over file slices of base files alone, of log files alone and of both.
    Assertions.assertEquals(Set("base", "logs", "base and logs"), sliceStates.toSet)
  }

  @Test
  def testLocatesManyKeysInABaseFileOfSeveralBlocksUnderSeveralLogFiles(): Unit = {
    val path = tempDir.resolve("lookup_many_keys").toString
    var ts = 0L
    def write(operation: String, keys: Seq[String], compactAfterDeltaCommits: Int): Unit = {
      ts += 1
      spark.createDataFrame(keys.map(key => Row(key, "p1", ts)).asJava, schema).write.format("hudi")
        .option("hoodie.table.name", "test_keyed_lookup_table")
        .option(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key, "false")
        .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "key")
        .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "partition")
        .option("hoodie.datasource.write.precombine.field", "ts")
        .option(DataSourceWriteOptions.OPERATION.key, operation)
        .option("hoodie.index.type", "RECORD_INDEX")
        .option("hoodie.metadata.record.index.enable", "true")
        .option("hoodie.metadata.record.index.min.filegroup.count", "1")
        .option("hoodie.metadata.record.index.max.filegroup.count", "1")
        .option("hoodie.metadata.compact.max.delta.commits", compactAfterDeltaCommits.toString)
        .option("hoodie.embed.timeline.server", "false")
        .mode(SaveMode.Append)
        .save(path)
    }

    // The keys of the first write take more than 3 MB, and a block of an HFile holds 1 MB of
    // keys and values at most: the base file they are compacted into has four blocks or more.
    val random = new java.util.Random(5)
    val keys = (0 until 40000).map(i => f"key-$i%06d-${new java.util.UUID(random.nextLong(), random.nextLong())}-${new java.util.UUID(random.nextLong(), random.nextLong())}")
    Assertions.assertTrue(keys.map(_.length.toLong).sum > 3L * 1024 * 1024)
    write("bulk_insert", keys, compactAfterDeltaCommits = 1)
    write("upsert", Seq("late-0"), compactAfterDeltaCommits = 1)
    write("upsert", Seq("late-1"), compactAfterDeltaCommits = 1)
    // The entries of the writes from here on stay in log files, over the base file
    val inserted = (0 until 300).map(i => f"key-${i * 133}%06d-inserted")
    write("upsert", inserted, compactAfterDeltaCommits = 100)
    val deleted = keys.zipWithIndex.filter(_._2 % 97 == 0).map(_._1) ++ inserted.take(100)
    write("delete", deleted, compactAfterDeltaCommits = 100)
    val writtenAgain = deleted.zipWithIndex.filter(_._2 % 2 == 0).map(_._1)
    write("upsert", writtenAgain, compactAfterDeltaCommits = 100)
    val deletedLater = keys.zipWithIndex.filter(_._2 % 211 == 5).map(_._1)
    write("delete", deletedLater, compactAfterDeltaCommits = 100)
    val live = keys.toSet ++ Set("late-0", "late-1") ++ inserted -- deleted ++ writtenAgain -- deletedLater

    // Keys of every block of the base file, the keys of the log files, and keys of neither between them
    val absent = (0 until 500).map(i => f"key-${i * 79}%06d-absent") ++ absentKeys
    val lookedUp = (keys.zipWithIndex.filter(_._2 % 7 == 0).map(_._1) ++ inserted ++ deleted ++ deletedLater ++ absent ++ Seq("late-0", "late-1")).distinct
    val metaClient = createMetaClient(path)
    val metadata = new HoodieBackedTableMetadata(new HoodieLocalEngineContext(metaClient.getStorageConf), metaClient.getStorage,
      HoodieMetadataConfig.newBuilder().enable(true).build(), path)
    try {
      val slices = metadata.getFilegroupsForPartition(MetadataPartitionType.RECORD_INDEX)
      Assertions.assertEquals(1, slices.size)
      val slice = slices.get(0)
      Assertions.assertTrue(slice.getBaseFile.isPresent, s"base file of $slice")
      Assertions.assertTrue(slice.getLogFiles.count() >= 4, s"log files of $slice")
      val expected = readRecords(metadata, lookedUp, None)
      val actual = lookUp(metadata, slice, lookedUp)
      Assertions.assertEquals(expected, actual)
      Assertions.assertEquals(expected, readLocations(metadata, lookedUp, None))
      Assertions.assertEquals(lookedUp.filter(live).toSet, actual.keySet)
      Assertions.assertTrue(actual.size > 5000 && actual.size < lookedUp.size - 500, s"${actual.size} of ${lookedUp.size} keys located")
    } finally {
      metadata.close()
    }
  }

  @Test
  def testLookupIsNotOpenedWithoutARecordIndex(): Unit = {
    val path = tempDir.resolve("lookup_without_record_index").toString
    spark.createDataFrame(Seq(Row("a01", "p1", 1L)).asJava, schema).write.format("hudi")
      .option("hoodie.table.name", "test_keyed_lookup_table")
      .option(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key, "false")
      .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "key")
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "partition")
      .option("hoodie.datasource.write.precombine.field", "ts")
      .mode(SaveMode.Append)
      .save(path)
    val metaClient = createMetaClient(path)
    val metadata = new HoodieBackedTableMetadata(new HoodieLocalEngineContext(metaClient.getStorageConf), metaClient.getStorage,
      HoodieMetadataConfig.newBuilder().enable(true).build(), path)
    try {
      // The metadata table has file slices, of the index of the files of the table, and none of a record index
      val fileSlice = metadata.getFilegroupsForPartition(MetadataPartitionType.FILES).get(0)
      val failure = Assertions.assertThrows(classOf[IllegalStateException], () => metadata.openRecordIndexLookup(fileSlice).close())
      Assertions.assertEquals("Record index is not initialized in MDT", failure.getMessage)
    } finally {
      metadata.close()
    }
  }

  private def createMetaClient(path: String): HoodieTableMetaClient = HoodieTableMetaClient.builder()
    .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
    .setBasePath(path)
    .build()

  /**
   * Looks every key ever written and the absent keys up in each file slice of the record index,
   * with the keyed lookup and with the record reader, and asserts that both locate the keys the
   * table holds, in the same places, and that the lookup node returns those keys and places for
   * all of the keys at once. Returns the states of the file slices looked up in.
   */
  private def assertLocatesWhatTheRecordReaderLocates(path: String,
                                                      partitioned: Boolean,
                                                      everWritten: Set[(String, String)],
                                                      live: Set[(String, String)],
                                                      step: String): Set[String] = {
    val metaClient = createMetaClient(path)
    val metadata = new HoodieBackedTableMetadata(new HoodieLocalEngineContext(metaClient.getStorageConf), metaClient.getStorage,
      HoodieMetadataConfig.newBuilder().enable(true).build(), path)
    try {
      // The file slices of each data partition for an index kept per data partition, and all of them otherwise.
      val shards: Seq[(Option[String], Seq[FileSlice])] = if (partitioned) {
        metadata.getBucketizedFileGroupsForPartitionedRLI(MetadataPartitionType.RECORD_INDEX).asScala.toSeq
          .map { case (partition, slices) => (Some(partition), slices.asScala.toSeq) }
      } else {
        Seq((None, metadata.getFilegroupsForPartition(MetadataPartitionType.RECORD_INDEX).asScala.toSeq))
      }
      val located = mutable.Set[(String, String)]()
      val locatedByRecordReader = mutable.Set[(String, String, String, String, Boolean)]()
      val states = mutable.Set[String]()
      for ((dataPartition, slices) <- shards; (slice, index) <- slices.zipWithIndex) {
        val keys = (everWritten.filter(row => dataPartition.forall(_ == row._1)).map(_._2).toSeq ++ absentKeys).distinct
          .filter(key => HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(key, slices.size) == index)
        // The record reader takes the file slice of its keys from the first of them, so it is not given none
        val expected = if (keys.isEmpty) {
          Map.empty[String, HoodieRecordGlobalLocation]
        } else {
          readRecords(metadata, keys, dataPartition)
        }
        val actual = lookUp(metadata, slice, keys)
        val state = s"file slice ${slice.getFileId} with base file ${slice.getBaseFile.isPresent} and ${slice.getLogFiles.count()} log files after $step"
        Assertions.assertEquals(expected, actual, state)
        if (keys.nonEmpty) {
          Assertions.assertEquals(expected, readLocations(metadata, keys, dataPartition), state)
        }
        located ++= actual.toSeq.map { case (key, location) => (location.getPartitionPath, key) }
        locatedByRecordReader ++= expected.toSeq.map { case (key, location) =>
          (key, location.getPartitionPath, location.getFileId, location.getInstantTime, true)
        }
        states += ((slice.getBaseFile.isPresent, slice.getLogFiles.count() > 0) match {
          case (true, true) => "base and logs"
          case (true, false) => "base"
          case _ => "logs"
        })
      }
      Assertions.assertEquals(live, located.toSet, s"located keys after $step")

      // The lookup node routes the keys to the shards and writes the rows of the located keys itself
      val lookedUp = everWritten.toSeq ++ (for (partition <- Seq("p1", "p2"); key <- absentKeys) yield (partition, key))
      val keyRows = spark.createDataFrame(lookedUp.map(row => Row(row._2, row._1)).asJava,
        StructType(Seq(StructField("key", StringType), StructField("partition", StringType))))
      val nodeRows = RecordIndexLookup.locate(if (partitioned) keyRows else keyRows.select("key"),
        RecordIndexShards.of(metadata, partitioned, HOption.empty()), Seq("key", "partition", "file_id", "instant", "position"))
        .collect().map(row => (row.getString(0), row.getString(1), row.getString(2), row.getString(3), row.isNullAt(4))).toSet
      Assertions.assertEquals(locatedByRecordReader.toSet, nodeRows, s"rows of the lookup node after $step")
      states.toSet
    } finally {
      metadata.close()
    }
  }

  /** The locations of the keys in the record index, from the records the record reader reads for them. */
  private def readRecords(metadata: HoodieBackedTableMetadata, keys: Seq[String], dataPartition: Option[String]): Map[String, HoodieRecordGlobalLocation] =
    metadata.readIndexRecordsWithKeys(HoodieListData.eager(keys.map(new RecordIndexRawKey(_)).asJava),
      MetadataPartitionType.RECORD_INDEX.getPartitionPath, HOption.ofNullable(dataPartition.orNull))
      .collectAsList().asScala.map(pair => pair.getKey -> pair.getValue.getRecordGlobalLocation).toMap

  /** The locations of the keys in the record index, as the metadata table reads them. */
  private def readLocations(metadata: HoodieBackedTableMetadata, keys: Seq[String], dataPartition: Option[String]): Map[String, HoodieRecordGlobalLocation] = {
    val locations = metadata.readRecordIndexLocationsWithKeys(HoodieListData.eager(keys.asJava), HOption.ofNullable(dataPartition.orNull))
      .collectAsList().asScala.map(pair => pair.getKey -> pair.getValue)
    Assertions.assertEquals(locations.map(_._1).distinct.size, locations.size, "keys located twice")
    if (dataPartition.isEmpty) {
      Assertions.assertEquals(locations.map(_._2.toString).sorted,
        metadata.readRecordIndexLocations(HoodieListData.eager(keys.asJava)).collectAsList().asScala.map(_.toString).sorted)
    }
    locations.toMap
  }

  /** The locations of the keys a file slice of the record index holds, by the keyed lookup of their stored bytes. */
  private def lookUp(metadata: HoodieBackedTableMetadata, slice: FileSlice, keys: Seq[String]): Map[String, HoodieRecordGlobalLocation] = {
    val decoders = new java.util.IdentityHashMap[HoodieSchema, RecordIndexValueDecoder]()
    val lookup = metadata.openRecordIndexLookup(slice)
    try {
      keys.map(key => (key, key.getBytes(StandardCharsets.UTF_8)))
        .sortWith((left, right) => IOUtils.compareTo(left._2, right._2) < 0)
        .flatMap { case (key, bytes) =>
          if (lookup.seekTo(bytes)) {
            var location: HoodieRecordGlobalLocation = null
            decoders.computeIfAbsent(lookup.getValueSchema, (schema: HoodieSchema) => new RecordIndexValueDecoder(schema))
              .decode(lookup.getValueBytes, lookup.getValueOffset, lookup.getValueLength, new RecordIndexValueDecoder.Sink {
                override def accept(partitionName: Utf8, fileIdEncoding: Int, fileIdHighBits: Long, fileIdLowBits: Long,
                                    fileIndex: Int, fileId: Utf8, instantTime: Long): Unit = {
                  location = HoodieTableMetadataUtil.getLocationFromRecordIndexInfo(partitionName.toString, fileIdEncoding,
                    fileIdHighBits, fileIdLowBits, fileIndex, fileId.toString, instantTime)
                }
              })
            Some(key -> location)
          } else {
            None
          }
        }.toMap
    } finally {
      lookup.close()
    }
  }
}
