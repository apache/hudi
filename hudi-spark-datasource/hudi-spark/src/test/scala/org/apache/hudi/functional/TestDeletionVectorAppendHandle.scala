/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.functional

import org.apache.hudi.client.WriteStatus
import org.apache.hudi.common.ResolvedDeletionVectors
import org.apache.hudi.common.engine.LocalTaskContextSupplier
import org.apache.hudi.common.model._
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.table.{HoodieTableMetaClient, TableSchemaResolver}
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.config.{HoodieIndexConfig, HoodieWriteConfig}
import org.apache.hudi.exception.{HoodieAppendException, HoodieNotSupportedException}
import org.apache.hudi.io.{AppendHandleFactory, DeletionVectorAppendHandle, HoodieAppendHandle}
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.table.{HoodieSparkTable, HoodieTable}
import org.apache.hudi.table.action.TableServiceDeletionVectors
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness.getSparkSqlConf

import org.apache.spark.SparkConf
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertNull, assertTrue}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

import java.util.Collections

import scala.collection.JavaConverters._

/**
 * The append handle that writes the deletes of a file group as a deletion vector of its base file.
 */
class TestDeletionVectorAppendHandle extends SparkClientFunctionalTestHarness with DeletionVectorTables {

  private type Payload = EmptyHoodieRecordPayload
  private type AnyTable = HoodieTable[Payload, Any, Any, Any]

  private val instantTime = "20990101000000000"
  private val modeOptions = Map(
    HoodieWriteConfig.RECORD_MERGE_MODE.key -> "COMMIT_TIME_ORDERING",
    HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "true")

  override def conf: SparkConf = conf(getSparkSqlConf)

  @BeforeEach
  def setUpFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  @AfterEach
  def clearFormat(): Unit = {
    DeletionVectorTestTableFormat.clear()
  }

  /**
   * The new deletion vector holds the positions of the previous one and of the deletes. A row deleted twice, before or
   * in this write, counts once. Nothing is written in the partition.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testWritesOneDeletionVector(withPrevious: Boolean): Unit = {
    val commit = createTable()
    val file = baseFile("a")
    val keys = rowsInFileOrder(file).map(_._1)
    val before = if (withPrevious) Set(0L) else Set.empty[Long]
    if (withPrevious) {
      deletePositions("a", commit, before)
    }
    val filesBefore = partitionFiles()

    val deletes = Seq(5L, 0L, 2L, 5L).map(position => delete(keys(position.toInt), location(file, position)))
    val statuses = append(deletes, file)

    assertEquals(1, statuses.size)
    assertFalse(statuses.head.hasErrors)
    val stat = statuses.head.getStat.asInstanceOf[HoodieDeltaWriteStat]
    assertEquals(1, stat.getDeletionVectors.size)
    val result = stat.getDeletionVectors.get(0)
    assertEquals(file.getPath, result.dataFilePath)
    val positions = DeletionVectorTestTableFormat.positions(result.ref).asScala.map(_.longValue).toSet
    assertEquals(Set(0L, 2L, 5L), positions)

    assertEquals(3L - before.size, stat.getNumDeletes)
    assertEquals(Seq(0L, 0L, 0L), Seq(stat.getNumWrites, stat.getNumInserts, stat.getNumUpdateWrites))
    assertEquals(file.getFileId, stat.getFileId)
    assertEquals("a", stat.getPartitionPath)
    assertEquals(commit.requestedTime, stat.getPrevCommit)
    assertNull(stat.getPath)
    assertTrue(stat.getLogFiles.isEmpty)
    assertEquals(0L, stat.getFileSizeInBytes)

    val metaClient = newMetaClient()
    val folder = new StoragePath(new StoragePath(metaClient.getBasePath, HoodieTableMetaClient.DELETION_VECTORS_FOLDER_NAME), instantTime)
    val dvFiles = metaClient.getStorage.listDirectEntries(folder).asScala
    assertEquals(1, dvFiles.size)
    assertTrue(dvFiles.head.getPath.getName.startsWith(file.getFileId + "_"), dvFiles.head.getPath.toString)
    assertEquals(dvFiles.head.getLength, stat.getTotalWriteBytes)
    assertEquals(filesBefore, partitionFiles())
    assertEquals(0, DeletionVectorTestTableFormat.openWriters)

    // A read that applies the returned deletion vector returns the other rows
    assumeParquetRowIndex()
    DeletionVectorTestTableFormat.delete(file.getFileName, commit, positions.map(Long.box).asJava)
    val deletedKeys = positions.map(position => keys(position.toInt))
    assertEquals(rows(0 until 20).filterNot(row => deletedKeys.contains(row._1)), readRows(spark.read.format("hudi").load(basePath)))
  }

  /** Deletes of rows that are all deleted already write no deletion vector, and the write status still reports the file group. */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testWritesNothingForDeletedRows(allRowsDeleted: Boolean): Unit = {
    val commit = createTable()
    val file = baseFile("a")
    DeletionVectorTestTableFormat.delete(file.getFileName, commit, if (allRowsDeleted) null else Collections.singleton(Long.box(3L)))

    val statuses = append(Seq(delete("any", location(file, 3L))), file)

    assertEquals(1, statuses.size)
    val stat = statuses.head.getStat.asInstanceOf[HoodieDeltaWriteStat]
    assertEquals(file.getFileId, stat.getFileId)
    assertTrue(stat.getDeletionVectors.isEmpty)
    assertEquals(0L, stat.getNumDeletes)
    assertFalse(newMetaClient().getStorage.exists(new StoragePath(basePath, HoodieTableMetaClient.DELETION_VECTORS_FOLDER_NAME)))
  }

  /**
   * A record the deletion vector cannot represent fails the write, also when it ignores failed records, since the row
   * would come back.
   */
  @ParameterizedTest
  @CsvSource(Array("noPosition,true", "noPosition,false", "noLocation,true", "staleBaseFile,true", "otherFileGroup,true", "otherPartition,true", "otherPartition,false", "update,true", "update,false"))
  def testFailsOnRecordItCannotWrite(kind: String, ignoreFailed: Boolean): Unit = {
    createTable()
    val file = baseFile("a")
    val (record, message) = kind match {
      case "noPosition" => (delete("1", new HoodieRecordLocation(file.getCommitTime, file.getFileId)), "has no row position")
      case "noLocation" => (delete("1", null), "has no row position")
      case "staleBaseFile" => (delete("1", new HoodieRecordLocation("001", file.getFileId, 1L)), "is not the latest base file")
      case "otherFileGroup" => (delete("1", new HoodieRecordLocation(file.getCommitTime, "other", 1L)), "is not the latest base file")
      case "otherPartition" => (delete("1", location(file, 1L), "b"), "Failed to write the delete")
      case "update" => (update("1", location(file, 1L)), "Only deletes can be written")
    }
    assertRefused(() => append(Seq(delete("0", location(file, 0L)), record), file, Map(HoodieWriteConfig.IGNORE_FAILED.key -> ignoreFailed.toString)),
      message, classOf[HoodieAppendException])
    assertFalse(newMetaClient().getStorage.exists(new StoragePath(basePath, HoodieTableMetaClient.DELETION_VECTORS_FOLDER_NAME)))
  }

  /**
   * A record that no clause of a MERGE INTO accepts leaves its row, and a delete is reported without a new location,
   * from which the record index learns that the key is gone.
   */
  @Test
  def testSkipsIgnoredRecordAndReportsDeletedKey(): Unit = {
    createTable()
    val file = baseFile("a")
    val ignored = located(new HoodieAvroRecord[IgnoredPayload](new HoodieKey("1", "a"), new IgnoredPayload).asInstanceOf[HoodieRecord[Payload]],
      location(file, 1L))
    val statuses = append(Seq(ignored, delete("2", location(file, 2L))), file, Map(HoodieIndexConfig.INDEX_TYPE.key -> "INMEMORY"))

    val result = statuses.head.getStat.asInstanceOf[HoodieDeltaWriteStat].getDeletionVectors.get(0)
    assertEquals(Collections.singleton(2L), DeletionVectorTestTableFormat.positions(result.ref))
    val withNewLocation = statuses.head.getIndexStats.getWrittenRecordDelegates.asScala
      .map(delegate => (delegate.getRecordKey, delegate.getNewLocation.isPresent)).toMap
    assertEquals(Map("1" -> true, "2" -> false), withNewLocation)
  }

  /** Records can be written one by one; closing writes the deletion vector once, and a handle without records writes none. */
  @Test
  def testWritesOnClose(): Unit = {
    createTable()
    val file = baseFile("a")
    val table = newTable()
    val resolved = resolve(table, file)
    val handle = newHandle(table, file.getFileId, Nil, HOption.of(resolved))
    val schema = org.apache.hudi.common.schema.HoodieSchema.parse(table.getConfig.getSchema)
    Seq(1L, 2L).foreach(position => handle.write(delete(position.toString, location(file, position)), schema, table.getConfig.getProps))
    val statuses = handle.close()
    assertEquals(statuses, handle.close())
    assertEquals(1, statuses.size)
    val vectors = statuses.get(0).getStat.asInstanceOf[HoodieDeltaWriteStat].getDeletionVectors
    assertEquals(1, vectors.size)
    assertEquals(Set(1L, 2L), DeletionVectorTestTableFormat.positions(vectors.get(0).ref).asScala.map(_.longValue).toSet)

    assertTrue(append(Nil, file).isEmpty)
  }

  /** Closing the handle after a record failed writes no deletion vector, which would miss the delete of the record. */
  @Test
  def testWritesNothingOnCloseAfterAFailure(): Unit = {
    createTable()
    val file = baseFile("a")
    val table = newTable()
    val handle = newHandle(table, file.getFileId, Nil, HOption.of(resolve(table, file)))
    val schema = org.apache.hudi.common.schema.HoodieSchema.parse(table.getConfig.getSchema)
    handle.write(delete("1", location(file, 1L)), schema, table.getConfig.getProps)
    assertRefused(() => handle.write(delete("2", location(file, 2L), "b"), schema, table.getConfig.getProps), "Failed to write the delete",
      classOf[HoodieAppendException])
    handle.close()
    assertFalse(newMetaClient().getStorage.exists(new StoragePath(basePath, HoodieTableMetaClient.DELETION_VECTORS_FOLDER_NAME)))
  }

  /** A delete that comes after the deletion vector is written fails, as it would be lost. */
  @Test
  def testFailsOnDeleteAfterTheWrite(): Unit = {
    createTable()
    val file = baseFile("a")
    val table = newTable()
    val handle = newHandle(table, file.getFileId, Seq(delete("1", location(file, 1L))), HOption.of(resolve(table, file)))
    handle.doAppend()
    val schema = org.apache.hudi.common.schema.HoodieSchema.parse(table.getConfig.getSchema)
    assertRefused(() => handle.write(delete("2", location(file, 2L)), schema, table.getConfig.getProps), "is already written",
      classOf[HoodieAppendException])
  }

  /** A writer that does not return the deletion vector of the base file fails the write, and is closed. */
  @Test
  def testFailsWithoutTheWriteResult(): Unit = {
    createTable()
    val file = baseFile("a")
    DeletionVectorTestTableFormat.loseWriteResults()
    assertRefused(() => append(Seq(delete("1", location(file, 1L))), file), "returned 0 deletion vectors", classOf[HoodieAppendException])
    assertEquals(0, DeletionVectorTestTableFormat.openWriters)
  }

  @Test
  def testRequiresTheWriteModeAndABaseFile(): Unit = {
    createTable()
    val file = baseFile("a")
    assertRefused(() => append(Nil, file, Map(HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key -> "false")),
      HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key, classOf[HoodieNotSupportedException])
    val table = newTable()
    val resolved = resolve(table, file)
    assertRefused(() => newHandle(table, "unknown-file-group", Nil, HOption.of(resolved)), "has no base file", classOf[HoodieAppendException])
    // The deletion vector of the base file was not resolved
    assertRefused(() => newHandle(table, file.getFileId, Nil, HOption.of(new ResolvedDeletionVectors(Collections.emptyMap(), "state"))),
      "resolved no deletion vector entry", classOf[org.apache.hudi.exception.HoodieException])
  }

  /** Without resolved deletion vectors the factory creates the handles that write log files. */
  @Test
  def testFactoryWritesLogFilesWithoutDeletionVectors(): Unit = {
    createTable()
    val file = baseFile("a")
    val table = newTable()
    assertTrue(newHandle(table, file.getFileId, Nil, HOption.of(resolve(table, file))).isInstanceOf[DeletionVectorAppendHandle[_, _, _, _]])
    assertFalse(newHandle(table, file.getFileId, Nil, HOption.empty()).isInstanceOf[DeletionVectorAppendHandle[_, _, _, _]])
  }

  private def createTable() = {
    val commit = write("MERGE_ON_READ", rows(0 until 20), "insert", modeOptions)
    enableDeletionVectors()
    commit
  }

  private def newMetaClient(): HoodieTableMetaClient = HoodieTestUtils.createMetaClient(storageConf(), basePath)

  private def newTable(extraOptions: Map[String, String] = Map.empty): AnyTable = {
    val client = writeClient(modeOptions ++ extraOptions)
    try {
      val metaClient = newMetaClient()
      val config = client.getConfig
      config.setSchema(new TableSchemaResolver(metaClient).getTableSchema(false).toString)
      HoodieSparkTable.create(config, context(), metaClient).asInstanceOf[AnyTable]
    } finally {
      client.close()
    }
  }

  private def resolve(table: AnyTable, file: HoodieBaseFile): ResolvedDeletionVectors =
    TableServiceDeletionVectors.resolve(table.getMetaClient, Collections.singletonMap("a", Collections.singletonList(file))).get

  private def newHandle(table: AnyTable, fileId: String, records: Seq[HoodieRecord[Payload]],
                        deletionVectors: HOption[ResolvedDeletionVectors]): HoodieAppendHandle[Payload, Any, Any, Any] =
    new AppendHandleFactory[Payload, Any, Any, Any](deletionVectors)
      .create(table.getConfig, instantTime, table, "a", fileId, records.iterator.asJava, new LocalTaskContextSupplier)

  private def append(records: Seq[HoodieRecord[Payload]], file: HoodieBaseFile, extraOptions: Map[String, String] = Map.empty): Seq[WriteStatus] = {
    val table = newTable(extraOptions)
    val handle = newHandle(table, file.getFileId, records, HOption.of(resolve(table, file)))
    handle.doAppend()
    handle.close().asScala.toSeq
  }

  private def location(file: HoodieBaseFile, position: Long) = new HoodieRecordLocation(file.getCommitTime, file.getFileId, position)

  private def delete(key: String, location: HoodieRecordLocation, partition: String = "a"): HoodieRecord[Payload] =
    located(new HoodieEmptyRecord[Payload](new HoodieKey(key, partition), HoodieRecordType.AVRO), location)

  private def update(key: String, location: HoodieRecordLocation): HoodieRecord[Payload] = {
    val schema = new org.apache.avro.Schema.Parser().parse("""{"type":"record","name":"r","fields":[{"name":"id","type":"string"}]}""")
    val data = new org.apache.avro.generic.GenericData.Record(schema)
    data.put("id", key)
    val payload = new OverwriteWithLatestAvroPayload(data, java.lang.Long.valueOf(1L))
    located(new HoodieAvroRecord[OverwriteWithLatestAvroPayload](new HoodieKey(key, "a"), payload).asInstanceOf[HoodieRecord[Payload]], location)
  }

  private def located(record: HoodieRecord[Payload], location: HoodieRecordLocation): HoodieRecord[Payload] = {
    if (location != null) {
      record.setCurrentLocation(location)
    }
    record
  }

  private def partitionFiles(): Set[String] =
    newMetaClient().getStorage.listDirectEntries(new StoragePath(basePath, "a")).asScala.map(_.getPath.getName).toSet
}

/** Payload of a record that no clause of a MERGE INTO accepts. */
private class IgnoredPayload extends OverwriteWithLatestAvroPayload(null, java.lang.Long.valueOf(1L)) {
  override def canProduceSentinel(): Boolean = true

  override def isDeleted(schema: org.apache.avro.Schema, props: java.util.Properties): Boolean = false

  override def getInsertValue(schema: org.apache.avro.Schema): HOption[org.apache.avro.generic.IndexedRecord] = HOption.of(HoodieRecord.SENTINEL)
}
