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

package org.apache.spark.sql.hudi.dml.others

import org.apache.hudi.{DataSourceWriteOptions, HoodieSparkUtils}
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.data.HoodieData
import org.apache.hudi.common.engine.ReaderContextFactory
import org.apache.hudi.common.function.SerializableFunction
import org.apache.hudi.common.model.{FileSlice, HoodieRecord, HoodieRecordLocation}
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaUtils}
import org.apache.hudi.common.table.TableSchemaResolver
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.common.util.collection.{Pair => HoodiePair}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.data.HoodieJavaRDD
import org.apache.hudi.index.HoodieIndexUtils
import org.apache.hudi.table.{HoodieSparkTable, HoodieTable}
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.HoodieInternalRowUtils
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase
import org.apache.spark.sql.hudi.dml.others.TestMergedFileSliceScan.Scanned
import org.apache.spark.sql.hudi.execution.{MergedFileSlices, MergedFileSliceScan}

import scala.collection.JavaConverters._

/**
 * The rows of a scan of merged file slices against the records `HoodieIndexUtils` reads from the same slices for a
 * MERGE INTO that reads the target records: the live rows with their positions and values, and the base rows the
 * log files delete.
 */
class TestMergedFileSliceScan extends HoodieSparkSqlTestBase {

  private val columns = Seq("key", "partition", "file_id", "instant", "position", "c1", "ts", "live")

  /**
   * Scans the latest merged file slices of the table at `tablePath` that have log files, checks the scan against the
   * records `HoodieIndexUtils` reads from them and against the base files, and returns its rows.
   */
  private def scanned(tablePath: String): Seq[Scanned] = {
    val metaClient = createMetaClient(spark, tablePath)
    val engineContext = new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext))
    val tableSchema = new TableSchemaResolver(metaClient).getTableSchema(false)
    val writeConfig = HoodieWriteConfig.newBuilder().withPath(tablePath).withSchema(tableSchema.toString)
      .withProps(metaClient.getTableConfig.getProps).build()
    val table = HoodieSparkTable.create(writeConfig, engineContext, metaClient)
    val latestInstant = metaClient.getActiveTimeline.filterCompletedInstants().lastInstant()
    val dataSchema = HoodieSchemaUtils.addMetadataFields(tableSchema)
    val factory = engineContext.getReaderContextFactoryForWrite(metaClient, HoodieRecordType.SPARK, metaClient.getTableConfig.getProps)
      .asInstanceOf[ReaderContextFactory[InternalRow]]
    val slices: Seq[FileSlice] = if (latestInstant.isPresent) {
      table.getTableMetadata.getAllPartitionPaths.asScala.toSeq.flatMap(partition => table.getHoodieView
        .getLatestMergedFileSlicesBeforeOrOn(partition, latestInstant.get.requestedTime).iterator().asScala
        .filter(slice => slice.getBaseFile.isPresent && slice.hasLogFiles))
    } else {
      Seq.empty
    }
    val rows = MergedFileSliceScan.scan(spark, MergedFileSlices(metaClient, factory, latestInstant.map[String](_.requestedTime).orElse(""),
      slices, dataSchema.toString, Seq("c1", "ts"), useRecordPositions = true, None), columns).collect()
    val scannedRows = rows.map(row => Scanned(row.getString(2), row.getLong(4), row.getString(0), row.getBoolean(7), row.getString(5),
      if (row.isNullAt(6)) null else row.getLong(6))).toSeq
    rows.foreach { row =>
      val slice = slices.find(_.getFileId == row.getString(2)).get
      assertResult((slice.getPartitionPath, slice.getBaseInstantTime))((row.getString(1), row.getString(3)))
    }

    // Every base row is scanned once, at its position, unless a log file deletes a later copy of its key.
    val baseRows = slices.flatMap { slice =>
      spark.read.parquet(slice.getBaseFile.get.getPath).select(col(HoodieRecord.RECORD_KEY_METADATA_FIELD), col("_metadata.row_index"))
        .collect().map(row => (slice.getFileId, row.getLong(1), row.getString(0)))
    }
    assertResult(baseRows.toSet, "the scanned rows against the rows of the base files")(
      scannedRows.map(row => (row.fileId, row.position, row.key)).toSet)

    // The live rows are the records the index reads, at the same positions and with the same values.
    val keysOfSlices = slices.map(slice => HoodiePair.of(HoodiePair.of(slice.getPartitionPath, slice.getFileId),
      HOption.of(new java.util.HashSet[String](baseRows.filter(_._1 == slice.getFileId).map(_._3).asJava): java.util.Set[String])))
    val existingRecords = classOf[HoodieIndexUtils].getDeclaredMethod("getExistingRecords", classOf[HoodieData[_]],
      classOf[HoodieWriteConfig], classOf[HoodieTable[_, _, _, _]], classOf[ReaderContextFactory[_]], classOf[HoodieSchema],
      java.lang.Boolean.TYPE)
    existingRecords.setAccessible(true)
    val struct = HoodieInternalRowUtils.getCachedSchema(dataSchema)
    val (c1, ts) = (struct.fieldIndex("c1"), struct.fieldIndex("ts"))
    // The reader reuses the row of a record, so each record is read out before the next one.
    val existing = existingRecords.invoke(null, HoodieJavaRDD.of(keysOfSlices.asJava, engineContext, 1), writeConfig, table, factory,
      dataSchema, java.lang.Boolean.FALSE).asInstanceOf[HoodieData[HoodieRecord[InternalRow]]].map[Scanned](
      new SerializableFunction[HoodieRecord[InternalRow], Scanned] {
        override def apply(record: HoodieRecord[InternalRow]): Scanned = {
          val data = record.getData
          Scanned(record.getCurrentLocation.getFileId, record.getCurrentLocation.getPosition, record.getRecordKey, live = true,
            data.getUTF8String(c1).toString, if (data.isNullAt(ts)) null else data.getLong(ts))
        }
      }).collectAsList().asScala
    // The records only the log files hold have no position, and no base row.
    assertResult(existing.filter(row => HoodieRecordLocation.isPositionValid(row.position)).toSet,
      "the live rows against the records the index reads")(scannedRows.filter(_.live).toSet)
    scannedRows.filterNot(_.live).foreach(row => assertResult((null, null), s"stored values of a deleted row: $row")((row.c1, row.ts)))
    scannedRows.sortBy(row => (row.fileId, row.position))
  }

  /**
   * Creates a merge-on-read table without partitions whose first write puts the `rows` in one base file, in order,
   * runs the `statements` and returns the scanned rows.
   */
  private def scanAfter(rows: Seq[(Int, String, Int)], statements: Seq[String => String], orderingField: Boolean = false): Seq[Scanned] = {
    assume(HoodieSparkUtils.gteqSpark3_5, "The merged file slices are scanned with the row index of the file source of Spark 3.5")
    var result: Seq[Scanned] = Seq.empty
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = s"${tmp.getCanonicalPath}/$tableName"
      spark.sql(s"create table $tableName (id int, c1 string, ts bigint) using hudi tblproperties (type = 'mor', primaryKey = 'id'"
        + s"${if (orderingField) ", preCombineField = 'ts'" else ""}) location '$tablePath'")
      if (rows.nonEmpty) {
        withSQLConf("hoodie.spark.sql.insert.into.operation" -> "insert", "hoodie.combine.before.insert" -> "false") {
          spark.sql(s"insert into $tableName values ${rows.map { case (id, c1, ts) => s"($id, '$c1', $ts)" }.mkString(", ")}")
        }
      }
      statements.foreach(statement => spark.sql(statement(tableName)))
      result = scanned(tablePath)
    }
    result
  }

  /** The key, live flag and `c1` of each scanned row, by key and `c1`: the positions are checked against the base files. */
  private def keyOfRow(scanned: Seq[Scanned]): Seq[(String, Boolean, String)] =
    scanned.map(row => (row.key, row.live, row.c1)).sortBy(row => (row._1, Option(row._3).getOrElse("")))

  for (logBlockFormat <- Seq("avro", "parquet")) {
    test(s"Test merged file slice scan of a key a base file holds twice, one copy updated at its position ($logBlockFormat log blocks)") {
      withSQLConf("hoodie.logfile.data.block.format" -> logBlockFormat, "hoodie.index.type" -> "SIMPLE",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false") {
        // The statement reads the target, which the update of the copy at position 1 follows.
        val rows = scanAfter(Seq((1, "keep", 10), (1, "purge", 10), (2, "keep", 10)), Seq(tableName =>
          s"merge into $tableName t using (select 1 as id) s on t.id = s.id when matched and t.c1 = 'purge' then update set c1 = 'updated'"))
        assertResult(Seq(("1", true, "keep"), ("1", true, "updated"), ("2", true, "keep")))(keyOfRow(rows))
      }
    }

    test(s"Test merged file slice scan of a delete in a log file and an insert at the position of the deleted row "
      + s"($logBlockFormat log blocks)") {
      withSQLConf("hoodie.logfile.data.block.format" -> logBlockFormat, "hoodie.index.type" -> "SIMPLE",
        DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false") {
        val deleted = scanAfter(Seq((1, "a", 10), (2, "b", 10), (3, "c", 10)), Seq(tableName => s"delete from $tableName where id in (1, 3)"))
        assertResult(Seq(("1", false, null), ("2", true, "b"), ("3", false, null)))(keyOfRow(deleted))
        // Under commit time ordering the insert of a key whose copy was deleted is written at the position of the copy.
        val reinserted = scanAfter(Seq((1, "a", 10), (2, "b", 10), (3, "c", 10)), Seq(
          tableName => s"delete from $tableName where id = 1",
          tableName => s"merge into $tableName t using (select 1 as id, 'again' as c1, 5L as ts) s on t.id = s.id "
            + "when not matched then insert *"))
        assertResult(Seq(("1", true, "again"), ("2", true, "b"), ("3", true, "c")))(keyOfRow(reinserted))
      }
    }
  }

  test("Test merged file slice scan of a file slice merged across a pending compaction") {
    withSQLConf("hoodie.index.type" -> "SIMPLE", "hoodie.compact.inline" -> "false",
      DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false") {
      // The update before the compaction is scheduled and the delete after it are both merged into the base rows.
      val rows = scanAfter(Seq((1, "a", 10), (2, "b", 10), (3, "c", 10)), Seq(
        tableName => s"update $tableName set c1 = 'u', ts = 20 where id = 1",
        tableName => s"call run_compaction(op => 'schedule', table => '$tableName')",
        tableName => s"delete from $tableName where id = 2",
        tableName => s"update $tableName set c1 = 'v', ts = 30 where id = 3"), orderingField = true)
      assertResult(Seq(("1", true, "u"), ("2", false, null), ("3", true, "v")))(keyOfRow(rows))
      assertResult(Seq(20L, null, 30L))(rows.sortBy(_.key).map(_.ts))
    }
  }

  test("Test merged file slice scan of a file slice whose log files hold a record of a key its base file does not hold") {
    // The bucket index writes a new key of the bucket of a file group to its log files.
    withSQLConf("hoodie.index.type" -> "BUCKET", "hoodie.bucket.index.num.buckets" -> "1",
      DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false") {
      val rows = scanAfter(Seq((1, "a", 10), (2, "b", 10)), Seq(tableName => s"insert into $tableName values (3, 'c', 10)"))
      assertResult(Seq(("1", true, "a"), ("2", true, "b")))(keyOfRow(rows))
    }
  }

  test("Test merged file slice scan of a table without file slices") {
    assertResult(Seq.empty)(scanAfter(Seq.empty, Seq.empty))
  }
}

object TestMergedFileSliceScan {

  /** A scanned row: its file id, position, key, live flag and stored `c1` and `ts`. */
  case class Scanned(fileId: String, position: Long, key: String, live: Boolean, c1: String, ts: java.lang.Long)
}
