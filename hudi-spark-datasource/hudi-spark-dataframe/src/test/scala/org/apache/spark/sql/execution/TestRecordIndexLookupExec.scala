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

package org.apache.spark.sql.execution

import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.common.config.{HoodieMetadataConfig, HoodieReaderConfig}
import org.apache.hudi.common.engine.HoodieLocalEngineContext
import org.apache.hudi.common.model.FileSlice
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.hudi.metadata.{HoodieBackedTableMetadata, HoodieMetadataPayload, HoodieTableMetadata, HoodieTableMetadataUtil, MetadataPartitionType}

import org.apache.avro.util.Utf8
import org.apache.hadoop.fs.FileSystem
import org.apache.spark.{ShuffleDependency, SparkEnv}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}
import org.apache.spark.sql.hudi.execution.{LocatedKeyWriter, RecordIndexLookup, RecordIndexLookupExec, RecordIndexRouter, RecordIndexShards}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String
import org.junit.jupiter.api.{AfterAll, Assertions, BeforeAll, Test, TestInstance}
import org.junit.jupiter.api.io.TempDir

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.{Random, UUID}

import scala.collection.JavaConverters._

/**
 * Tests the lookup of record keys in the record index by a node of the plan: the shard a key is
 * looked up in, the rows of the located keys, and that a lookup reads the part of the index its
 * keys are in.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestRecordIndexLookupExec {

  @TempDir
  var tempDir: Path = _

  private var spark: SparkSession = _

  private val schema = StructType(Seq(
    StructField("key", StringType, nullable = false),
    StructField("partition", StringType, nullable = false),
    StructField("ts", LongType, nullable = false)))

  private val locationColumns = Seq("located_key", "located_partition", "located_file_id", "located_instant", "located_position")

  @BeforeAll
  def setUp(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("hoodie-record-index-lookup-test")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.shuffle.partitions", "2")
      // The node of a lookup is read out of the executed plan
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  @AfterAll
  def tearDown(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  @Test
  def testShardOfKeyBytesIsTheShardOfTheKeyString(): Unit = {
    // A key that maps to another shard than the one the index holds it in is not found there,
    // and its row is written as an insert next to the row it should have updated.
    val fileGroupCounts = Seq(1, 2, 3, 7, 10, 1000, Int.MaxValue)
    def assertSameShard(key: String): Unit = {
      val bytes = UTF8String.fromString(key)
      fileGroupCounts.foreach { numFileGroups =>
        Assertions.assertEquals(HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(key, numFileGroups),
          RecordIndexShards.fileGroupIndex(bytes, numFileGroups),
          () => s"shard among $numFileGroups of the key with code points ${key.codePoints().toArray.map(_.toHexString).mkString(" ")}")
      }
    }

    // Every code point that a string encodes, on its own and between other characters
    (0 to Character.MAX_CODE_POINT).filterNot(codePoint => codePoint >= 0xd800 && codePoint <= 0xdfff).foreach { codePoint =>
      val character = new String(Character.toChars(codePoint))
      val bytes = UTF8String.fromString(s"k${character}z")
      Assertions.assertEquals(HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(s"k${character}z", Int.MaxValue),
        RecordIndexShards.fileGroupIndex(bytes, Int.MaxValue), () => s"shard of a key with the code point ${codePoint.toHexString}")
      Assertions.assertEquals(HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(character, 1009),
        RecordIndexShards.fileGroupIndex(UTF8String.fromString(character), 1009), () => s"shard of the code point ${codePoint.toHexString}")
    }

    // The hash of the first of these is the smallest integer, which has no absolute value
    Seq("", "polygenelubricants", "a", "key-1", "\u00e9t\u00e9", "\uffff\uffff", "\ud83d\ude00", "k\ud83d\ude00\ud835\udd18").foreach(assertSameShard)
    Assertions.assertEquals(Int.MinValue, "polygenelubricants".hashCode)

    // Random strings of characters of one to four bytes
    val random = new Random(20241)
    val firstCodePoints = Array(0x0, 0x80, 0x800, 0xe000, 0x10000)
    val codePointCounts = Array(0x80, 0x780, 0xd000, 0x2000, 0x100000)
    (1 to 20000).foreach { _ =>
      val key = new java.lang.StringBuilder()
      (0 until random.nextInt(24)).foreach { _ =>
        val range = random.nextInt(firstCodePoints.length)
        key.appendCodePoint(firstCodePoints(range) + random.nextInt(codePointCounts(range)))
      }
      assertSameShard(key.toString)
    }

    // Bytes that are not well-formed UTF-8 map as the string they decode to does
    (1 to 20000).foreach { _ =>
      val bytes = new Array[Byte](random.nextInt(12))
      random.nextBytes(bytes)
      if (random.nextBoolean()) {
        // More bytes in the ranges of the first and the later bytes of the longer characters
        bytes.indices.foreach(i => bytes(i) = (0x80 + random.nextInt(0x80)).toByte)
      }
      fileGroupCounts.foreach { numFileGroups =>
        Assertions.assertEquals(
          HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex(new String(bytes, StandardCharsets.UTF_8), numFileGroups),
          RecordIndexShards.fileGroupIndex(UTF8String.fromBytes(bytes), numFileGroups),
          () => s"shard among $numFileGroups of the bytes ${bytes.map(byte => (byte & 0xff).toHexString).mkString(" ")}")
      }
    }
  }

  @Test
  def testLocatedKeyRowHasTheLocationOfTheEntry(): Unit = {
    // Few strings are kept, so that the rows are written both from kept strings and from ones built again
    val writer = new LocatedKeyWriter(maxKeptStrings = 3)
    val random = new Random(7)
    val fileIds = (1 to 5).map(_ => UUID.randomUUID())
    val instants = (1 to 5).map(i => 1709210096789L + i * 1000L)
    (1 to 200).foreach { i =>
      val key = s"key-$i-\u00e9\ud83d\ude00"
      val partition = s"p${i % 3}/\u30ad"
      val instant = instants(random.nextInt(instants.size))
      writer.recordKey = key.getBytes(StandardCharsets.UTF_8)
      val expectedFileId = if (i % 4 == 0) {
        val fileId = s"file-\u00fc-$i"
        writer.accept(new Utf8(partition), HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING_RAW_STRING, -1L, -1L, -1, new Utf8(fileId), instant)
        fileId
      } else {
        val uuid = fileIds(random.nextInt(fileIds.size))
        val fileIndex = if (i % 4 == 1) -1 else random.nextInt(3)
        writer.accept(new Utf8(partition), HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING_UUID,
          uuid.getMostSignificantBits, uuid.getLeastSignificantBits, fileIndex, new Utf8(""), instant)
        HoodieTableMetadataUtil.getLocationFromRecordIndexInfo(partition, HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING_UUID,
          uuid.getMostSignificantBits, uuid.getLeastSignificantBits, fileIndex, "", instant).getFileId
      }
      val row = writer.row
      Assertions.assertEquals(5, row.numFields)
      Assertions.assertEquals(key, row.getString(0))
      Assertions.assertEquals(partition, row.getString(1))
      Assertions.assertEquals(expectedFileId, row.getString(2))
      Assertions.assertEquals(HoodieMetadataPayload.formatRecordIndexInstantTime(instant), row.getString(3))
      Assertions.assertTrue(row.isNullAt(4))
    }
  }

  @Test
  def testLookupOverStoredBytesReturnsTheRowsOfTheLookupOverRecords(): Unit = {
    Seq(false, true).foreach { partitioned =>
      val path = tempDir.resolve(s"lookup_rows_$partitioned").toString
      val indexOptions = recordIndex(partitioned, numFileGroups = 3)
      val keys = (1 to 40).map(i => (s"p${i % 3}", if (i % 5 == 0) s"\u30ad\u30fc$i\ud83d\ude00" else s"key-$i"))
      write(path, indexOptions, "upsert", keys)
      write(path, indexOptions, "upsert", keys.take(10) ++ Seq(("p1", "late-1"), ("p2", "late-\u00e9")))
      write(path, indexOptions, "delete", keys.slice(20, 25))
      // Keys the index does not hold, a key in a partition the index has no file group for, and a key twice
      val lookedUp = keys ++ Seq(("p1", "late-1"), ("p2", "late-\u00e9"), ("p0", "absent"), ("p1", "\ud83d\ude00"), ("p9", "key-1"), ("p1", "key-1"))
      val keyRows = spark.createDataFrame(lookedUp.map(row => Row(row._2, row._1)).asJava,
        StructType(Seq(StructField("key", StringType), StructField("partition", StringType))))
      val keyColumns = if (partitioned) keyRows else keyRows.select("key")

      val metadata = tableMetadata(path, Map.empty)
      try {
        val overStoredBytes = RecordIndexLookup.locate(keyColumns, RecordIndexShards.of(metadata, partitioned, HOption.empty()), locationColumns)
        val overRecords = RecordIndexLookup.locate(keyColumns,
          RecordIndexShards.of(TestRecordIndexLookupExec.delegateTo(metadata), partitioned, HOption.empty()), locationColumns)
        val located = overStoredBytes.collect().map(_.toSeq).toSet
        Assertions.assertEquals(overRecords.collect().map(_.toSeq).toSet, located, s"index per partition: $partitioned")
        val expectedKeys: Set[(Any, Any)] = (keys.toSet -- keys.slice(20, 25) ++ Set(("p1", "late-1"), ("p2", "late-\u00e9")))
          .map(row => (row._2: Any, row._1: Any))
        Assertions.assertEquals(expectedKeys, located.map(row => (row(0), row(1))), s"index per partition: $partitioned")
        Assertions.assertTrue(located.forall(row => row(4) == null))
        val node = lookupNode(overStoredBytes)
        // The map tasks of the lookup are sent what routes the keys, and the reducers the reader of the metadata table too
        val reduceSide = node.execute()
        val mapSide = reduceSide.dependencies.head.rdd.dependencies.collectFirst { case shuffle: ShuffleDependency[_, _, _] => shuffle.rdd }.get
        Assertions.assertFalse(serializedForATask(mapSide).contains("TableMetadata"))
        Assertions.assertTrue(serializedForATask(mapSide).contains(classOf[RecordIndexRouter].getName))
        Assertions.assertTrue(serializedForATask(reduceSide).contains(classOf[HoodieBackedTableMetadata].getName))
        Assertions.assertEquals(lookedUp.count(row => !partitioned || row._1 != "p9").toLong, node.metrics("numKeys").value)
        Assertions.assertEquals(expectedKeys.size.toLong, node.metrics("numDecodedEntries").value)
        Assertions.assertEquals(0L, lookupNode(overRecords).metrics("numDecodedEntries").value)
      } finally {
        metadata.close()
      }
    }
  }

  @Test
  def testLookupInAMetadataTableOfTheLsmLayoutGoesThroughRecords(): Unit = {
    val path = tempDir.resolve("lsm_layout").toString
    val keys = (1 to 20).map(i => (s"p${i % 2}", s"key-$i"))
    write(path, recordIndex(partitioned = false, numFileGroups = 2), "upsert", keys)
    val keyRows = spark.createDataFrame((keys :+ (("p1", "absent"))).map(row => Row(row._2)).asJava, StructType(Seq(StructField("key", StringType))))

    val metadataOfDefaultLayout = tableMetadata(path, Map.empty)
    val expected = try {
      val shards = RecordIndexShards.of(metadataOfDefaultLayout, partitioned = false, HOption.empty())
      Assertions.assertTrue(shards.readsStoredBytes)
      val locations = RecordIndexLookup.locate(keyRows, shards, locationColumns)
      val located = locations.collect().map(_.toSeq).toSet
      Assertions.assertEquals(keys.size.toLong, lookupNode(locations).metrics("numDecodedEntries").value)
      located
    } finally {
      metadataOfDefaultLayout.close()
    }
    Assertions.assertEquals(keys.map(_._2).toSet, expected.map(_.head))

    // The layout a metadata table has when a writer of another engine created it
    val metadataMetaClient = HoodieTableMetaClient.builder()
      .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
      .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(path))
      .build()
    val layout = new java.util.Properties()
    layout.setProperty(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key, HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue())
    HoodieTableConfig.update(metadataMetaClient.getStorage, metadataMetaClient.getMetaPath, layout)

    val metadata = tableMetadata(path, Map.empty)
    try {
      Assertions.assertTrue(metadata.getMetadataMetaClient.getTableConfig.isLSMTreeStorageLayout)
      val shards = RecordIndexShards.of(metadata, partitioned = false, HOption.empty())
      Assertions.assertFalse(shards.readsStoredBytes)
      val locations = RecordIndexLookup.locate(keyRows, shards, locationColumns)
      Assertions.assertEquals(expected, locations.collect().map(_.toSeq).toSet)
      Assertions.assertEquals(keys.size + 1L, lookupNode(locations).metrics("numKeys").value)
      Assertions.assertEquals(0L, lookupNode(locations).metrics("numDecodedEntries").value)
    } finally {
      metadata.close()
    }
  }

  @Test
  def testShardIsNotReadFromAnIndexOfAnotherNumberOfFileGroups(): Unit = {
    Seq(false, true).foreach { partitioned =>
      // The tables whose index the keys are routed by and a task reads, which are the same table in a write
      val routedPath = tempDir.resolve(s"routed_$partitioned").toString
      val readPath = tempDir.resolve(s"read_$partitioned").toString
      write(routedPath, recordIndex(partitioned, numFileGroups = 2), "upsert", Seq(("p1", "key-1"), ("p2", "key-2")))
      write(readPath, recordIndex(partitioned, numFileGroups = 1), "upsert", Seq(("p1", "key-1"), ("p2", "key-2")))
      val routed = tableMetadata(routedPath, Map.empty)
      val read = tableMetadata(readPath, Map.empty)
      try {
        val shards = RecordIndexShards.of(routed, partitioned, HOption.empty())
        Assertions.assertEquals(if (partitioned) 4 else 2, shards.numShards)
        (0 until shards.numShards).foreach(shard => Assertions.assertNotNull(shards.fileSlice(routed, shard)))
        val failure = Assertions.assertThrows(classOf[IllegalStateException], () => shards.fileSlice(read, 1))
        val fileGroups = if (partitioned) "has 1 file groups for the partition p1, and the keys of shard 1 were routed among 2" else "has 1 file groups, and the keys of shard 1 were routed among 2"
        Assertions.assertTrue(failure.getMessage.contains(fileGroups), failure.getMessage)
        Assertions.assertTrue(failure.getMessage.contains(s"read_$partitioned"), failure.getMessage)
      } finally {
        routed.close()
        read.close()
      }
    }
  }

  @Test
  def testLookupOfOneKeyReadsThePartOfTheFileTheKeyIsIn(): Unit = {
    val path = tempDir.resolve("point_lookup").toString
    val indexOptions = Map("hoodie.index.type" -> "RECORD_INDEX",
      "hoodie.metadata.record.index.enable" -> "true",
      "hoodie.metadata.record.index.min.filegroup.count" -> "1",
      "hoodie.metadata.record.index.max.filegroup.count" -> "1",
      // The entries of the first write are compacted into a base file by the second write
      "hoodie.metadata.compact.max.delta.commits" -> "1")
    val random = new Random(11)
    val keys = (1 to 120000).map(i => ("p1", f"key-$i%06d-${new UUID(random.nextLong(), random.nextLong())}-${new UUID(random.nextLong(), random.nextLong())}"))
    write(path, indexOptions, "bulk_insert", keys)
    write(path, indexOptions, "upsert", Seq(("p1", "late-1")))
    write(path, indexOptions, "upsert", Seq(("p1", "late-2")))
    val lookedUp = keys(77777)._2

    // How many bytes a lookup of the key reads from the files of the table, and how many entries it decodes.
    // The blocks of the files are not kept from one reader to the next, so that each lookup reads its own.
    def lookUp(metadataOptions: Map[String, String]): (Long, Long, Long) = {
      val metadata = tableMetadata(path, metadataOptions + (HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED.key -> "false"))
      try {
        val slices = metadata.getFilegroupsForPartition(MetadataPartitionType.RECORD_INDEX)
        Assertions.assertEquals(1, slices.size)
        val slice: FileSlice = slices.get(0)
        Assertions.assertTrue(slice.getBaseFile.isPresent, s"base file of $slice")
        val baseFileSize = metadata.getMetadataMetaClient.getStorage.getPathInfo(slice.getBaseFile.get.getStoragePath).getLength
        val locations = RecordIndexLookup.locate(
          spark.createDataFrame(Seq(Row(lookedUp)).asJava, StructType(Seq(StructField("key", StringType)))),
          RecordIndexShards.of(metadata, partitioned = false, HOption.empty()), locationColumns)
        val bytesReadBefore = localBytesRead()
        val located = locations.collect()
        val bytesRead = localBytesRead() - bytesReadBefore
        Assertions.assertEquals(Seq(lookedUp), located.map(_.getString(0)).toSeq)
        Assertions.assertEquals("p1", located.head.getString(1))
        (bytesRead, baseFileSize, lookupNode(locations).metrics("numDecodedEntries").value)
      } finally {
        metadata.close()
      }
    }

    // A file above the size that is read into memory whole is read by seeks
    val (bytesRead, baseFileSize, decodedEntries) = lookUp(Map(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key -> "0"))
    Assertions.assertTrue(baseFileSize > 4L * 1024 * 1024, s"size of the base file: $baseFileSize")
    Assertions.assertEquals(1L, decodedEntries)
    Assertions.assertTrue(bytesRead < baseFileSize / 2, s"read $bytesRead bytes for one key of a base file of $baseFileSize bytes")
    // A file up to that size is read whole, which the count of the bytes read shows
    val (bytesReadOfCachedFile, _, decodedEntriesOfCachedFile) = lookUp(Map.empty)
    Assertions.assertEquals(1L, decodedEntriesOfCachedFile)
    Assertions.assertTrue(bytesReadOfCachedFile >= baseFileSize,
      s"read $bytesReadOfCachedFile bytes of a base file of $baseFileSize bytes that is read into memory")
  }

  /** The write options of a record index of the given number of file groups, in all or per data partition. */
  private def recordIndex(partitioned: Boolean, numFileGroups: Int): Map[String, String] = if (partitioned) {
    Map("hoodie.index.type" -> "RECORD_LEVEL_INDEX",
      "hoodie.metadata.global.record.level.index.enable" -> "false",
      "hoodie.metadata.record.level.index.enable" -> "true",
      "hoodie.metadata.record.level.index.min.filegroup.count" -> numFileGroups.toString,
      "hoodie.metadata.record.level.index.max.filegroup.count" -> numFileGroups.toString)
  } else {
    Map("hoodie.index.type" -> "RECORD_INDEX",
      "hoodie.metadata.record.index.enable" -> "true",
      "hoodie.metadata.record.index.min.filegroup.count" -> numFileGroups.toString,
      "hoodie.metadata.record.index.max.filegroup.count" -> numFileGroups.toString)
  }

  private def write(path: String, indexOptions: Map[String, String], operation: String, rows: Seq[(String, String)]): Unit = {
    spark.createDataFrame(rows.map(row => Row(row._2, row._1, 1L)).asJava, schema).write.format("hudi")
      .options(indexOptions)
      .option("hoodie.table.name", "test_record_index_lookup_table")
      // The tables are written on the record write path, which does not look keys up with the node
      .option(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key, "false")
      .option(DataSourceWriteOptions.RECORDKEY_FIELD.key, "key")
      .option(DataSourceWriteOptions.PARTITIONPATH_FIELD.key, "partition")
      .option("hoodie.datasource.write.precombine.field", "ts")
      .option(DataSourceWriteOptions.OPERATION.key, operation)
      .option("hoodie.embed.timeline.server", "false")
      .mode(SaveMode.Append)
      .save(path)
  }

  private def tableMetadata(path: String, metadataOptions: Map[String, String]): HoodieBackedTableMetadata = {
    val storageConf = HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration)
    // A stream of a local file reads ahead by the block size of the file system, which is 32 MB
    // unless set, so that a seek into a smaller file reads the rest of it. The files are read
    // through a file system of their own with a block size of 64 KB.
    storageConf.set("fs.file.impl.disable.cache", "true")
    storageConf.set("fs.local.block.size", (64 * 1024).toString)
    val metaClient = HoodieTableMetaClient.builder()
      .setConf(storageConf)
      .setBasePath(path)
      .build()
    val properties = new java.util.Properties()
    metadataOptions.foreach { case (key, value) => properties.setProperty(key, value) }
    new HoodieBackedTableMetadata(new HoodieLocalEngineContext(metaClient.getStorageConf), metaClient.getStorage,
      HoodieMetadataConfig.newBuilder().fromProperties(properties).enable(true).build(), path)
  }

  /** The bytes a task is sent of an RDD, as text of one character per byte. */
  private def serializedForATask(rdd: RDD[_]): String = {
    val bytes = SparkEnv.get.closureSerializer.newInstance().serialize(rdd: AnyRef)
    new String(bytes.array(), bytes.arrayOffset() + bytes.position(), bytes.remaining(), StandardCharsets.ISO_8859_1)
  }

  private def lookupNode(locations: DataFrame): RecordIndexLookupExec =
    locations.queryExecution.executedPlan.collectFirst { case lookup: RecordIndexLookupExec => lookup }.get

  /** The bytes read from local files by this JVM. */
  private def localBytesRead(): Long =
    FileSystem.getAllStatistics.asScala.filter(_.getScheme == "file").map(_.getBytesRead).sum
}

object TestRecordIndexLookupExec {

  /**
   * A table metadata that is not the metadata table reader, and reads what the given one reads:
   * the lookup has the records of the index to go by, and not the files they are stored in.
   */
  def delegateTo(metadata: HoodieTableMetadata): HoodieTableMetadata =
    Proxy.newProxyInstance(classOf[HoodieTableMetadata].getClassLoader, Array[Class[_]](classOf[HoodieTableMetadata]),
      new Delegate(metadata)).asInstanceOf[HoodieTableMetadata]

  private class Delegate(metadata: HoodieTableMetadata) extends InvocationHandler with Serializable {
    override def invoke(proxy: AnyRef, method: Method, arguments: Array[AnyRef]): AnyRef = {
      try {
        if (arguments == null) method.invoke(metadata) else method.invoke(metadata, arguments: _*)
      } catch {
        case e: InvocationTargetException => throw e.getCause
      }
    }
  }
}
