/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.sql.hudi.dml.schema

import org.apache.hudi.{DataSourceReadOptions, HoodieSparkUtils}
import org.apache.hudi.common.avro.VariantShreddingRuntime
import org.apache.hudi.common.config.RecordMergeMode
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{DefaultHoodieRecordPayload, HoodieRecord, HoodieRecordMerger, WriteOperationType}
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.schema.internal.HoodieSchemaException
import org.apache.hudi.common.table.TableSchemaResolver
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType
import org.apache.hudi.common.table.read.CustomPayloadForTesting
import org.apache.hudi.common.testutils.HoodieTestUtils
import org.apache.hudi.common.util.{Option => HOption, OrderingValues, StringUtils}
import org.apache.hudi.testutils.DataSourceTestUtils
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.avro.Schema
import org.apache.avro.generic.{GenericData, GenericRecord, IndexedRecord}
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.parquet.schema.Type
import org.apache.spark.sql.{Row, SaveMode}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.hudi.command.CreateHoodieTableCommand
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase.getLastCommitMetadata
import org.apache.spark.sql.types.{ArrayType, BinaryType, DataType, LongType, MapType, MetadataBuilder, StringType, StructField, StructType}

import java.util.Properties

import scala.collection.JavaConverters._

class TestVariantDataType extends HoodieSparkSqlTestBase with VariantShreddingTestSupport {

  test(s"Test Table with Variant Data Type") {
    // Variant type is only supported in Spark 4.0+
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    Seq("cow", "mor").foreach { tableType =>
      withRecordType()(withTempDir { tmp =>
        val tableName = generateTableName
        // Create a table with a Variant column
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  name string,
             |  v variant,
             |  ts long
             |) using hudi
             | location '${tmp.getCanonicalPath}'
             | tblproperties (
             |  primaryKey ='id',
             |  type = '$tableType',
             |  preCombineField = 'ts'
             | )
         """.stripMargin)

        // Insert data with Variant values using parse_json (Spark 4.0+)
        spark.sql(
          s"""
             |insert into $tableName
             |values
             |  (1, 'row1', parse_json('{"key": "value1", "num": 1}'), 1000),
             |  (2, 'row2', parse_json('{"key": "value2", "list": [1, 2, 3]}'), 1000)
         """.stripMargin)

        // Verify the data by casting Variant to String for deterministic comparison
        checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
          Seq(1, "row1", "{\"key\":\"value1\",\"num\":1}", 1000),
          Seq(2, "row2", "{\"key\":\"value2\",\"list\":[1,2,3]}", 1000)
        )

        // Test Updates on Variant column, MOR will generate logs
        spark.sql(
          s"""
             |update $tableName
             |set v = parse_json('{"updated": true, "new_field": 123}')
             |where id = 1
         """.stripMargin)

        checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
          Seq(1, "row1", "{\"new_field\":123,\"updated\":true}", 1000),
          Seq(2, "row2", "{\"key\":\"value2\",\"list\":[1,2,3]}", 1000)
        )

        // Test Delete
        spark.sql(s"delete from $tableName where id = 2")

        checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
          Seq(1, "row1", "{\"new_field\":123,\"updated\":true}", 1000)
        )

        // Test MergeInto: exercises both MATCHED (UPDATE SET on the Variant
        // column) and NOT MATCHED (INSERT of a new row carrying a Variant
        // literal).
        spark.sql(
          s"""
             |merge into $tableName t
             |using (
             |  select 1 as id, 'row1' as name, parse_json('{"key":"v1-merged"}') as v, 2000L as ts
             |  union all
             |  select 3 as id, 'row3' as name, parse_json('{"key":"v3"}') as v, 2000L as ts
             |) s
             |on t.id = s.id
             |when matched then update set t.v = s.v, t.ts = s.ts
             |when not matched then insert (id, name, v, ts) values (s.id, s.name, s.v, s.ts)
             """.stripMargin)

        checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
          Seq(1, "row1", "{\"key\":\"v1-merged\"}", 2000),
          Seq(3, "row3", "{\"key\":\"v3\"}", 2000)
        )
      })
    }
  }

  test("Test MOR Table with Variant Data Type and Avro log blocks") {
    // Variant type is only supported in Spark 4.0+
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    // On the current table version the append handle writes native parquet log files and ignores
    // hoodie.logfile.data.block.format, so the AVRO leg of the MOR cases above never produces an
    // avro data block. Pin a pre-native table version so the update below lands in a
    // HoodieAvroDataBlock and the read goes through projectLogBlockRecords (Spark 4.1+ applies the
    // PushVariantIntoScan rewrite there; Spark 4.0 reads the block unprojected).
    withRecordType(Seq(HoodieRecordType.AVRO))(withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  v variant,
           |  ts long
           |) using hudi
           | location '$tablePath'
           | tblproperties (
           |  primaryKey = 'id',
           |  type = 'mor',
           |  preCombineField = 'ts',
           |  hoodie.write.table.version = '9'
           | )
       """.stripMargin)

      spark.sql(
        s"""
           |insert into $tableName
           |values
           |  (1, 'row1', parse_json('{"key": "value1", "num": 1}'), 1000),
           |  (2, 'row2', parse_json('{"key": "value2", "list": [1, 2, 3]}'), 1000)
         """.stripMargin)
      checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
        Seq(1, "row1", "{\"key\":\"value1\",\"num\":1}", 1000),
        Seq(2, "row2", "{\"key\":\"value2\",\"list\":[1,2,3]}", 1000)
      )

      // The update is what produces the log block; the insert above only wrote base files.
      spark.sql(
        s"""
           |update $tableName
           |set v = parse_json('{"updated": true, "new_field": 123}')
           |where id = 1
         """.stripMargin)

      // Pin the log format. A table version that routed the update through the native log writer
      // would turn this leg back into a parquet one and pass without touching projectLogBlockRecords.
      val blockTypes = listLogBlockTypes(tablePath)
      assert(blockTypes.contains(HoodieLogBlockType.AVRO_DATA_BLOCK),
        s"expected an avro data block in the log files, found: $blockTypes")
      assert(!blockTypes.contains(HoodieLogBlockType.PARQUET_DATA_BLOCK),
        s"table version 9 with the avro block format must not write parquet data blocks, found: $blockTypes")

      // Merged read: row 1 comes from the avro log block, row 2 from the parquet base file.
      checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
        Seq(1, "row1", "{\"new_field\":123,\"updated\":true}", 1000),
        Seq(2, "row2", "{\"key\":\"value2\",\"list\":[1,2,3]}", 1000)
      )

      spark.sql(s"delete from $tableName where id = 2")
      checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
        Seq(1, "row1", "{\"new_field\":123,\"updated\":true}", 1000)
      )
    })
  }

  test("Test payload-based MOR table reads VARIANT under PushVariantIntoScan") {
    assume(HoodieSparkUtils.gteqSpark4_1, "PushVariantIntoScan requires Spark 4.1 or higher")

    val mergePayloadClass = classOf[RetainOlderVariantOnNullPayload].getName
    // Sweep native shredded parquet logs (default table version) and avro data blocks (table
    // version 9). Both log paths must keep native VariantVal during the payload Avro merge and
    // apply the PushVariantIntoScan projection once on reader output.
    Seq(
      ("parquet-logs-shredded", HoodieRecordType.SPARK, Seq(
        "hoodie.parquet.variant.write.shredding.enabled = 'true'",
        "hoodie.parquet.variant.force.shredding.schema.for.test = 'key string'",
        "hoodie.parquet.small.file.limit = '0'")),
      ("avro-logs", HoodieRecordType.AVRO, Seq(
        "hoodie.write.table.version = '9'",
        "hoodie.parquet.small.file.limit = '0'"))
    ).foreach { case (leg, recordType, extraProps) =>
      withRecordType(Seq(recordType))(withTempDir { tmp =>
        val tableName = generateTableName
        val tablePath = tmp.getCanonicalPath
        createVariantTable(tableName, tablePath, "mor", props = Seq(
          s"payloadClass = '$mergePayloadClass'",
          "hoodie.compact.inline = 'false'") ++ extraProps)

        val tableConfig = createMetaClient(spark, tablePath).getTableConfig
        assertResult(RecordMergeMode.CUSTOM)(tableConfig.getRecordMergeMode)
        assertResult(HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID)(tableConfig.getRecordMergeStrategyId)

        // Commit 1 -> file group 1 (base file, later merged with logs).
        spark.sql(
          s"""
             |insert into $tableName values
             |  (1, parse_json('{"key":"value1","num":1}'), 1000),
             |  (2, parse_json('{"key":"value2","num":2}'), 1000),
             |  (3, parse_json('{"key":"base3","num":3}'), 1000),
             |  (4, parse_json('{"key":"keep4","num":4}'), 1000),
             |  (5, null, 1000)
           """.stripMargin)

        // Commit 2 -> file group 2 (base-only slice with no log files, keeps native Parquet projection).
        spark.sql(
          s"""
             |insert into $tableName values
             |  (7, parse_json('{"key":"base7","num":7}'), 1000)
           """.stripMargin)

        // Updates into file group 1 exercising every HoodieAvroRecordMerger return branch:
        // id=1: log wins (newer returned); id=2: untouched base-only key in a slice with log;
        // id=3: base wins (older returned via SENTINEL); id=4: payload reads base's variant from
        // convertToAvroRecord(baseRow) and returns a newly constructed merged GenericRecord;
        // id=5: SQL NULL variant stays NULL struct.
        spark.sql(s"""update $tableName set v = parse_json('{"key":"updated1","num":10}'), ts = 1001 where id = 1""")
        spark.sql(s"""update $tableName set v = parse_json('{"key":"stale3","num":99}'), ts = 500 where id = 3""")
        spark.sql(s"""update $tableName set v = null, ts = 1002 where id = 4""")

        if (leg == "parquet-logs-shredded") {
          assertVariantLayout(tablePath, shredded = true, leg)
        } else {
          val blockTypes = listLogBlockTypes(tablePath)
          assert(blockTypes.contains(HoodieLogBlockType.AVRO_DATA_BLOCK),
            s"[$leg] expected an avro data block, found: $blockTypes")
          assert(!blockTypes.contains(HoodieLogBlockType.PARQUET_DATA_BLOCK),
            s"[$leg] expected no parquet data block, found: $blockTypes")
        }

        Seq(true, false).foreach { pushed =>
          Seq("true", "false").foreach { usePositions =>
            withSQLConf(
              "spark.sql.variant.pushVariantIntoScan" -> pushed.toString,
              "hoodie.merge.use.record.positions" -> usePositions) {
              val castSql = s"select id, cast(v as string), ts from $tableName order by id"
              assert(variantProjectionPushedIntoScan(castSql) == pushed,
                s"[$leg, pushed=$pushed, pos=$usePositions] unexpected PushVariantIntoScan state for $castSql")
              checkAnswer(castSql)(
                Seq(1, "{\"key\":\"updated1\",\"num\":10}", 1001),
                Seq(2, "{\"key\":\"value2\",\"num\":2}", 1000),
                Seq(3, "{\"key\":\"base3\",\"num\":3}", 1000),
                Seq(4, "{\"key\":\"keep4\",\"num\":4}", 1002),
                Seq(5, null, 1000),
                Seq(7, "{\"key\":\"base7\",\"num\":7}", 1000)
              )

              val extractSql =
                s"select id, variant_get(v, '$$.key', 'string'), variant_get(v, '$$.num', 'int') from $tableName order by id"
              assert(variantProjectionPushedIntoScan(extractSql) == pushed,
                s"[$leg, pushed=$pushed, pos=$usePositions] unexpected PushVariantIntoScan state for $extractSql")
              checkAnswer(extractSql)(
                Seq(1, "updated1", 10),
                Seq(2, "value2", 2),
                Seq(3, "base3", 3),
                Seq(4, "keep4", 4),
                Seq(5, null, null),
                Seq(7, "base7", 7)
              )

              val nullFilterSql = s"select id from $tableName where v is null order by id"
              assert(variantProjectionPushedIntoScan(nullFilterSql) == pushed,
                s"[$leg, pushed=$pushed, pos=$usePositions] unexpected PushVariantIntoScan state for $nullFilterSql")
              checkAnswer(nullFilterSql)(Seq(5))

              val valueFilterSql = s"select id from $tableName where variant_get(v, '$$.key', 'string') = 'keep4' order by id"
              assert(variantProjectionPushedIntoScan(valueFilterSql) == pushed,
                s"[$leg, pushed=$pushed, pos=$usePositions] unexpected PushVariantIntoScan state for $valueFilterSql")
              checkAnswer(valueFilterSql)(Seq(4))

              // Request all table columns (including meta fields) so requiredSchema and
              // requestedSchema are projection-equivalent when positional merge is off.
              val fullSchemaSql =
                s"select _hoodie_commit_time, _hoodie_commit_seqno, _hoodie_record_key, " +
                  s"_hoodie_partition_path, _hoodie_file_name, id, cast(v as string), ts from $tableName order by id"
              assert(variantProjectionPushedIntoScan(fullSchemaSql) == pushed,
                s"[$leg, pushed=$pushed, pos=$usePositions] unexpected PushVariantIntoScan state for $fullSchemaSql")
              val fullRows = spark.sql(fullSchemaSql).collect()
              assertResult(Seq(
                (1, "{\"key\":\"updated1\",\"num\":10}", 1001L),
                (2, "{\"key\":\"value2\",\"num\":2}", 1000L),
                (3, "{\"key\":\"base3\",\"num\":3}", 1000L),
                (4, "{\"key\":\"keep4\",\"num\":4}", 1002L),
                (5, null, 1000L),
                (7, "{\"key\":\"base7\",\"num\":7}", 1000L)
              ))(fullRows.map(r => (r.getInt(5), r.getString(6), r.getLong(7))).toSeq)
            }
          }
        }
      })
    }

    // Log-only MOR table with custom payload (exercises PayloadUpdateProcessor.handleNonDeletes
    // with both column-subset projection and full-schema projection).
    withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      createVariantTable(tableName, tablePath, "mor", props = Seq(
        s"payloadClass = '${classOf[CustomPayloadForTesting].getName}'",
        "hoodie.index.type = 'INMEMORY'",
        "hoodie.compact.inline = 'false'"))

      spark.sql(
        s"""
           |insert into $tableName values
           |  (1, parse_json('{"key":"log1","num":11}'), 1000),
           |  (2, null, 1000)
         """.stripMargin)
      assertResult(true)(DataSourceTestUtils.isLogFileOnly(tablePath))

      Seq(true, false).foreach { pushed =>
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushed.toString) {
          val subsetSql = s"select id, cast(v as string) from $tableName order by id"
          assert(variantProjectionPushedIntoScan(subsetSql) == pushed,
            s"[log-only, pushed=$pushed] unexpected PushVariantIntoScan state for $subsetSql")
          checkAnswer(subsetSql)(
            Seq(1, "{\"key\":\"log1\",\"num\":11}"),
            Seq(2, null)
          )

          val extractSql = s"select id, variant_get(v, '$$.key', 'string') from $tableName order by id"
          assert(variantProjectionPushedIntoScan(extractSql) == pushed,
            s"[log-only, pushed=$pushed] unexpected PushVariantIntoScan state for $extractSql")
          checkAnswer(extractSql)(
            Seq(1, "log1"),
            Seq(2, null)
          )

          val fullSql =
            s"select _hoodie_commit_time, _hoodie_commit_seqno, _hoodie_record_key, " +
              s"_hoodie_partition_path, _hoodie_file_name, id, cast(v as string), ts from $tableName order by id"
          val fullRows = spark.sql(fullSql).collect()
          assertResult(Seq((1, "{\"key\":\"log1\",\"num\":11}", 1000L), (2, null, 1000L)))(
            fullRows.map(r => (r.getInt(5), r.getString(6), r.getLong(7))).toSeq)
        }
      }

      // Compact the log-only slice into a base file, then append a new log-only key into that
      // same slice so positional merge (requiredSchema with _tmp_metadata_row_index) also runs
      // PayloadUpdateProcessor on a log-only key.
      spark.sql(s"call run_compaction(op => 'scheduleandexecute', table => '$tableName', " +
        "options => 'hoodie.compact.inline.max.delta.commits=1')")
      assertResult(false)(DataSourceTestUtils.isLogFileOnly(tablePath))
      spark.sql(s"""insert into $tableName values (3, parse_json('{"key":"log3","num":33}'), 1000)""")
      assertSingleFileGroup(tablePath, "base+log log-only key")

      Seq(true, false).foreach { pushed =>
        withSQLConf(
          "spark.sql.variant.pushVariantIntoScan" -> pushed.toString,
          "hoodie.merge.use.record.positions" -> "true") {
          val subsetSql = s"select id, cast(v as string) from $tableName order by id"
          assert(variantProjectionPushedIntoScan(subsetSql) == pushed,
            s"[base+log log-only key, pushed=$pushed] unexpected PushVariantIntoScan state for $subsetSql")
          checkAnswer(subsetSql)(
            Seq(1, "{\"key\":\"log1\",\"num\":11}"),
            Seq(2, null),
            Seq(3, "{\"key\":\"log3\",\"num\":33}")
          )
        }
      }
    }
  }

  test("Test payload-based MOR table reads nested struct VARIANT under PushVariantIntoScan") {
    assume(HoodieSparkUtils.gteqSpark4_1, "PushVariantIntoScan requires Spark 4.1 or higher")

    withNestedOnlyVariantTable(
      "payload nested mor",
      "mor",
      props = Seq(
        s"payloadClass = '${classOf[CustomPayloadForTesting].getName}'",
        "hoodie.compact.inline = 'false'"),
      recordTypes = Seq(HoodieRecordType.SPARK),
      structMembers = "inner: variant, other: int") { (tableName, _, leg) =>
      spark.sql(
        s"""
           |insert into $tableName values
           |  (1, named_struct('inner', parse_json('{"k":"n1"}'), 'other', 10), 1000),
           |  (2, named_struct('inner', parse_json('{"k":"n2"}'), 'other', 20), 1000),
           |  (3, null, 1000),
           |  (4, named_struct('inner', cast(null as variant), 'other', 40), 1000)
         """.stripMargin)
      spark.sql(
        s"""
           |update $tableName
           |set s = named_struct('inner', parse_json('{"k":"n1-upd"}'), 'other', 11), ts = 1001
           |where id = 1
         """.stripMargin)

      Seq(true, false).foreach { pushed =>
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushed.toString) {
          // Prunes sibling `s.other` while pushing extraction into `s.inner`.
          val prunedSql = s"select id, variant_get(s.inner, '$$.k', 'string') from $tableName order by id"
          assert(variantProjectionPushedIntoScan(prunedSql) == pushed,
            s"[$leg, pushed=$pushed] unexpected PushVariantIntoScan state for $prunedSql")
          checkAnswer(prunedSql)(
            Seq(1, "n1-upd"),
            Seq(2, "n2"),
            Seq(3, null),
            Seq(4, null)
          )

          // Keeps sibling `s.other` and verifies null enclosing struct vs null inner variant.
          val fullStructSql =
            s"select id, variant_get(s.inner, '$$.k', 'string'), s.other, s is null, s.inner is null " +
              s"from $tableName order by id"
          assert(variantProjectionPushedIntoScan(fullStructSql) == pushed,
            s"[$leg, pushed=$pushed] unexpected PushVariantIntoScan state for $fullStructSql")
          checkAnswer(fullStructSql)(
            Seq(1, "n1-upd", 11, false, false),
            Seq(2, "n2", 20, false, false),
            Seq(3, null, null, true, true),
            Seq(4, null, 40, false, true)
          )
        }
      }
    }
  }

  test("Test variants nested in structs, arrays and maps read back after an update") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")
    // Spark 4.0 reads a variant group by position as [value, metadata] and Hudi reorders the
    // requested group to match. Before #20157 only top-level variant columns were reordered on the
    // row-based path, so once an update sent the read through the file group reader (MOR) or the
    // Spark-record merge handle (COW), a variant below a struct, an array or a map came back with
    // its bytes swapped: MALFORMED_VARIANT on read, and swapped bytes on disk after the COW rewrite.
    Seq("cow", "mor").foreach { tableType =>
      withRecordType()(withTempDir { tmp =>
        val tableName = generateTableName
        spark.sql(
          s"""
             |create table $tableName (
             |  id int,
             |  v variant,
             |  s struct<inner: variant>,
             |  arr array<variant>,
             |  m map<string, variant>,
             |  ts long
             |) using hudi
             | location '${tmp.getCanonicalPath}'
             | tblproperties (
             |  primaryKey = 'id',
             |  preCombineField = 'ts',
             |  type = '$tableType',
             |  hoodie.compact.inline = 'false'
             | )
           """.stripMargin)
        spark.sql(s"insert into $tableName select cast(id as int) as id, " +
          """parse_json(concat('{"k":"v', id, '"}')) as v, """ +
          """named_struct('inner', parse_json(concat('{"k":"s', id, '"}'))) as s, """ +
          """array(parse_json(concat('{"k":"a', id, '"}'))) as arr, """ +
          """map('a', parse_json(concat('{"k":"m', id, '"}'))) as m, """ +
          "1000L as ts from range(0, 4, 1, 1)")
        // Assigns ts alone: ids 0 and 1 are carried over by the COW rewrite, ids 2 and 3 go through
        // the merge (a log file on MOR).
        spark.sql(s"update $tableName set ts = 1001 where id >= 2")

        checkAnswer(s"select id, variant_get(v, '$$.k', 'string'), variant_get(s.inner, '$$.k', 'string'), " +
          s"variant_get(arr[0], '$$.k', 'string'), variant_get(m['a'], '$$.k', 'string'), ts " +
          s"from $tableName order by id")(
          (0 until 4).map(id => Seq(id, s"v$id", s"s$id", s"a$id", s"m$id", if (id >= 2) 1001L else 1000L)): _*)
      })
    }
  }

  test("Test Spark 4.0 rejects reads rewritten by pushVariantIntoScan") {
    // The conf is off by default on Spark 4.0 and on from 4.1 (SPARK-54454). Spark 4.0 still runs
    // the rewrite once it is set but cannot read the projection struct it produces, so Hudi fails
    // the scan up front instead of falling through to schema-change handling (#20032).
    assume(HoodieSparkUtils.isSpark4_0, "Guards the Spark 4.0 read path only")

    Seq("cow", "mor").foreach { tableType =>
      withVariantTable(s"pushVariantIntoScan $tableType", tableType) { (tableName, _, _) =>
        spark.sql(s"""insert into $tableName values (1, parse_json('{"key": "v1"}'), 1000)""")
        // A second write so the MOR leg reads a log file too.
        spark.sql(s"""update $tableName set v = parse_json('{"key": "v2"}') where id = 1""")

        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> "true") {
          // An extraction and a whole-variant read are both rewritten into a projection struct.
          // So is a query that never reads v: the rule rewrites every variant column of the
          // relation, and one no expression asks for becomes a placeholder struct in the data
          // schema of the scan. Without the guard that read dies on the placeholder's field name
          // ("Illegal initial character: 0") instead of naming the conf.
          Seq(s"select id, variant_get(v, '$$.key', 'string') from $tableName",
            s"select id, cast(v as string) from $tableName",
            s"select id, ts from $tableName").foreach { sql =>
            checkNestedExceptionContains(() => spark.sql(sql).collect())(
              "spark.sql.variant.pushVariantIntoScan")
          }
        }
        // Back on the default the same reads work.
        checkAnswer(s"select id, cast(v as string) from $tableName")(Seq(1, "{\"key\":\"v2\"}"))
      }
    }
  }

  test("Test Query Log Only MOR Table With VARIANT column triggers compaction") {
    // Gated on Spark >= 4.1. Compaction writes the base file via the AVRO shredding writer, which
    // lays the variant group out as [metadata, value, typed_value]. Hudi's Spark 4.0 reader does not
    // read that back: Spark40ParquetReader calls
    // Spark40HoodieParquetReadSupport.rejectShreddedVariants (catalyst-anchored, recursing into
    // structs, arrays and maps) off the footer before it picks the vectorized or the row reader, so
    // the read fails with a HoodieException naming the column on either branch. The reorder step
    // leaves a shredded group untouched. Spark 4.1+ reads variant fields by name (SPARK-54410) and
    // reconstructs correctly.
    // TODO(voon): drop this comment once Spark 4.0 is removed.
    assume(HoodieSparkUtils.gteqSpark4_1, "Shredded variant base-file read requires Spark 4.1 or higher")

    withRecordType()(withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      // Shred variants on write so the compacted base file is shredded, then read it back. Note the
      // Spark SQL read here goes through the InternalRow reader (SparkFileFormatInternalRowReaderContext),
      // which reconstructs the shredded variant natively - it does NOT exercise the AVRO read-path
      // reconstruction (#18931, HoodieVariantReconstruction), which Spark compaction never reaches.
      // That path is covered directly by TestSpark4VariantShreddingProvider and
      // TestHoodieVariantReconstruction.
      createVariantTable(tableName, tablePath, "mor", props = Seq(
        "hoodie.parquet.variant.write.shredding.enabled = 'true'",
        "hoodie.parquet.variant.force.shredding.schema.for.test = 'key string'",
        "hoodie.index.type = 'INMEMORY'",
        "hoodie.compact.inline = 'true'",
        "hoodie.compact.inline.max.delta.commits = '5'",
        "hoodie.clean.commits.retained = '1'"))

      spark.sql(
        s"insert into $tableName values " +
          "(1, parse_json('{\"key\":\"value1\"}'), 1000)")
      spark.sql(
        s"insert into $tableName values " +
          "(2, parse_json('{\"key\":\"value2\"}'), 1000)")
      spark.sql(
        s"insert into $tableName values " +
          "(3, parse_json('{\"key\":\"value3\"}'), 1000)")
      // 3 commits will not trigger compaction, so it should be log only.
      assertResult(true)(DataSourceTestUtils.isLogFileOnly(tablePath))
      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"value1\"}", 1000),
        Seq(2, "{\"key\":\"value2\"}", 1000),
        Seq(3, "{\"key\":\"value3\"}", 1000)
      )

      spark.sql(
        s"""
           |merge into $tableName h0
           |using (
           |  select 1 as id,
           |         parse_json('{"key":"v1-merged"}') as v,
           |         1001L as ts
           |) s0
           | on h0.id = s0.id
           | when matched then update set *
           |""".stripMargin)
      // 4 commits will not trigger compaction, so it should be log only.
      assertResult(true)(DataSourceTestUtils.isLogFileOnly(tablePath))
      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"v1-merged\"}", 1001),
        Seq(2, "{\"key\":\"value2\"}", 1000),
        Seq(3, "{\"key\":\"value3\"}", 1000)
      )

      spark.sql(
        s"""
           |merge into $tableName h0
           |using (
           |  select 4 as id,
           |         parse_json('{"key":"value4"}') as v,
           |         1000L as ts
           |) s0
           | on h0.id = s0.id
           | when not matched then insert *
           |""".stripMargin)

      // 5 commits will trigger compaction.
      assertResult(false)(DataSourceTestUtils.isLogFileOnly(tablePath))
      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"v1-merged\"}", 1001),
        Seq(2, "{\"key\":\"value2\"}", 1000),
        Seq(3, "{\"key\":\"value3\"}", 1000),
        Seq(4, "{\"key\":\"value4\"}", 1000)
      )

      // VARIANT must round-trip as native VariantType through the compacted base-file read path.
      val variantField = spark.table(tableName).schema.find(_.name == "v").get
      assertResult("variant")(variantField.dataType.typeName)

      // 6th commit drives an auto-clean that retires the now-superseded log-only slice.
      // Inline compaction on commit 5 ran AFTER its own postCommit clean, so the prior
      // slice was not yet superseded when that clean fired and no .clean instant was
      // written. This deltacommit's postCommit clean writes the .clean instant.
      spark.sql(
        s"""
           |merge into $tableName h0
           |using (
           |  select 2 as id,
           |         parse_json('{"key":"v2-merged"}') as v,
           |         1002L as ts
           |) s0
           | on h0.id = s0.id
           | when matched then update set *
           |""".stripMargin)
      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"v1-merged\"}", 1001),
        Seq(2, "{\"key\":\"v2-merged\"}", 1002),
        Seq(3, "{\"key\":\"value3\"}", 1000),
        Seq(4, "{\"key\":\"value4\"}", 1000)
      )

      val metaClient = createMetaClient(spark, tablePath)
      metaClient.reloadActiveTimeline()
      assert(metaClient.getActiveTimeline.getCleanerTimeline.countInstants() > 0,
        "Expected at least one .clean instant on the timeline after compaction")

      // Round 2: the compaction above compacted a log-only slice, so it never read a
      // parquet base file. Pin that the compacted base file is shredded, then drive a
      // second compaction that reads it through the internal reader
      // (SparkFileFormatInternalRowReaderContext) and must carry rows 3 and 4, which
      // exist only in that base file, forward (#19556).
      assertVariantLayout(tablePath, shredded = true, "compacted base")

      // The v2-merged deltacommit above was the first after the compaction; four more
      // reach max.delta.commits = 5 and trip the second compaction inline.
      spark.sql(s"""update $tableName set v = parse_json('{"key":"v1-r2"}'), ts = 1003 where id = 1""")
      spark.sql(s"""update $tableName set v = parse_json('{"key":"v2-r2"}'), ts = 1004 where id = 2""")
      spark.sql(s"""update $tableName set v = parse_json('{"key":"v1-r3"}'), ts = 1005 where id = 1""")
      spark.sql(s"""update $tableName set v = parse_json('{"key":"v2-r3"}'), ts = 1006 where id = 2""")

      metaClient.reloadActiveTimeline()
      assertResult(2)(metaClient.getActiveTimeline.getCommitTimeline.filterCompletedInstants.countInstants)

      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"v1-r3\"}", 1005),
        Seq(2, "{\"key\":\"v2-r3\"}", 1006),
        Seq(3, "{\"key\":\"value3\"}", 1000),
        Seq(4, "{\"key\":\"value4\"}", 1000)
      )

      // Incremental round trip over the shredded table: batch incremental reads the
      // shredded base file through the file-group-reader file format with a catalyst
      // schema, a stack nothing else in this suite pins for variant columns. The
      // no-catalyst-schema legs are covered by the CDC round trip below and, for
      // streaming with hoodie.file.group.reader.enabled=false, by
      // TestStreamingSource#"test mor stream source reads shredded variant with legacy
      // file group reader disabled".
      val incRows = spark.read.format("hudi")
        .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
        .option(DataSourceReadOptions.START_COMMIT.key, "000")
        .load(tablePath)
        .selectExpr("id", "cast(v as string) as v", "ts")
        .orderBy("id")
        .collect()
      assertResult(4)(incRows.length)
      assertResult("{\"key\":\"v1-r3\"}")(incRows(0).getString(1))
      assertResult("{\"key\":\"v2-r3\"}")(incRows(1).getString(1))
      assertResult("{\"key\":\"value3\"}")(incRows(2).getString(1))
      assertResult("{\"key\":\"value4\"}")(incRows(3).getString(1))
    })
  }

  test("Test COW clustering preserves VARIANT values") {
    // Same Spark 4.1 gate as the compaction test above: clustering reads the shredded
    // base files back through the native reader, which rejects the 3-field shredded
    // layout before SPARK-54410 (Spark 4.1+).
    //
    // This test pins the INLINE clustering trigger; the run_clustering procedure over
    // heterogeneous inputs is covered by TestVariantShreddingMixedLayouts.
    assume(HoodieSparkUtils.gteqSpark4_1, "Shredded variant base-file read requires Spark 4.1 or higher")

    withRecordType()(withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      val leg = "shredded clustering"
      // Clustering rewrites ALL rows of the clustered file groups through the internal
      // write-side reader context (SparkReaderContextFactory ->
      // SparkFileFormatInternalRowReaderContext), the stack whose blob handling silently
      // lost bytes in #19232. Nothing pinned its VARIANT behavior: this is the first
      // clustering coverage for the type. Shredding is forced so the rewrite reads and
      // rewrites the shredded layout, the default in production.
      createVariantTable(tableName, tablePath, "cow", props = Seq(
        "hoodie.parquet.variant.write.shredding.enabled = 'true'",
        "hoodie.parquet.variant.force.shredding.schema.for.test = 'key string'",
        "hoodie.index.type = 'INMEMORY'",
        "hoodie.parquet.small.file.limit = '0'",
        "hoodie.clustering.inline = 'true'",
        "hoodie.clustering.inline.max.commits = '2'"))

      // small.file.limit = 0 keeps the second insert in its own file group. Otherwise the
      // second commit bin-packs into the first file group and rewrites it through the CoW
      // small-file MERGE (a different internal read stack), conflating that path's variant
      // handling with the clustering rewrite this test isolates.
      spark.sql(s"insert into $tableName values " +
        "(1, parse_json('{\"key\":\"value1\"}'), 1000), " +
        "(2, parse_json('{\"key\":\"value2\"}'), 1000)")

      // Pin the layout: these files must carry typed_value, or this test silently degrades
      // into the unshredded twin below if the forced shredding schema ever stops taking
      // effect.
      assertVariantLayout(tablePath, shredded = true, leg)

      // Second commit trips inline clustering (max.commits = 2), which rewrites the rows
      // of the first commit too.
      spark.sql(s"insert into $tableName values " +
        "(3, parse_json('{\"key\":\"value3\"}'), 1000), " +
        "(4, parse_json('{\"key\":\"value4\"}'), 1000)")

      // Asserts a COMPLETED replacecommit exists: without a finished rewrite the round trip
      // below proves nothing.
      completedClusteringInstant(tablePath, leg)

      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"value1\"}", 1000),
        Seq(2, "{\"key\":\"value2\"}", 1000),
        Seq(3, "{\"key\":\"value3\"}", 1000),
        Seq(4, "{\"key\":\"value4\"}", 1000)
      )

      // VARIANT must still surface as the native type after the clustering rewrite.
      val variantField = spark.table(tableName).schema.find(_.name == "v").get
      assertResult("variant")(variantField.dataType.typeName)
    })
  }

  test("Test COW clustering preserves unshredded VARIANT values") {
    // Companion to the shredded clustering test above, with shredding disabled. If this
    // passes while the shredded one fails, the loss is specific to reading the shredded
    // layout inside the clustering rewrite, not to variant clustering in general.
    //
    // The procedure-driven unshredded rewrite lives in TestVariantShreddingMixedLayouts; this
    // is the only leg that reaches it through the INLINE clustering trigger.
    assume(HoodieSparkUtils.gteqSpark4_1, "Variant clustering read-back requires Spark 4.1 or higher")

    withRecordType()(withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      val leg = "unshredded clustering"
      createVariantTable(tableName, tablePath, "cow", props = Seq(
        "hoodie.parquet.variant.write.shredding.enabled = 'false'",
        "hoodie.index.type = 'INMEMORY'",
        "hoodie.parquet.small.file.limit = '0'",
        "hoodie.clustering.inline = 'true'",
        "hoodie.clustering.inline.max.commits = '2'"))

      spark.sql(s"insert into $tableName values " +
        "(1, parse_json('{\"key\":\"value1\"}'), 1000), " +
        "(2, parse_json('{\"key\":\"value2\"}'), 1000)")

      // Pin the layout: these files must NOT carry typed_value, or this twin silently
      // becomes a copy of the shredded test above and the unshredded leg of the rewrite
      // goes uncovered.
      assertVariantLayout(tablePath, shredded = false, leg)

      // Second commit trips inline clustering (max.commits = 2), which rewrites the rows
      // of the first commit too.
      spark.sql(s"insert into $tableName values " +
        "(3, parse_json('{\"key\":\"value3\"}'), 1000), " +
        "(4, parse_json('{\"key\":\"value4\"}'), 1000)")

      // Asserts a COMPLETED replacecommit exists: without a finished rewrite the round trip
      // below proves nothing.
      completedClusteringInstant(tablePath, leg)

      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"value1\"}", 1000),
        Seq(2, "{\"key\":\"value2\"}", 1000),
        Seq(3, "{\"key\":\"value3\"}", 1000),
        Seq(4, "{\"key\":\"value4\"}", 1000)
      )
    })
  }

  test("Test CDC captures VARIANT values from shredded and unshredded base files") {
    // #19578: CDC is the only default-config query path that builds the internal reader
    // context without a catalyst schema, and its BASE_FILE_INSERT case additionally reads
    // the new base file directly, bypassing the context, so it needs its own full-variant
    // rewrite. That rewrite is picked from the spark adapter and the requested schema alone,
    // never from the file, so the unshredded leg runs through it too; both layouts are swept
    // below so neither side of that branch goes uncovered.
    assume(HoodieSparkUtils.gteqSpark4_1, "Shredded variant base-file read requires Spark 4.1 or higher")

    // OP_KEY_ONLY reconstructs both images by reading the file slices; DATA_BEFORE_AFTER
    // (the default) reads the update images from the cdc log instead. The insert leg takes
    // BASE_FILE_INSERT in both modes.
    Seq(true, false).foreach { shredded =>
      Seq("OP_KEY_ONLY", "DATA_BEFORE_AFTER").foreach { loggingMode =>
        // SPARK is pinned instead of sweeping both record types: a cdc-enabled table always
        // writes through FileGroupReaderBasedMergeHandle, and the merger's record type picks
        // that handle's reader context. AVRO would route the update's base-file read through
        // HoodieAvroParquetReader, whose shredded read is the separate defect tracked as
        // #19567/#19582; SPARK routes it through SparkFileFormatInternalRowReaderContext,
        // fixed in #19558. The CDC read path under test is independent of that choice.
        withRecordType(Seq(HoodieRecordType.SPARK))(withTempDir { tmp =>
          val leg = s"$loggingMode, shredded=$shredded"
          val tableName = generateTableName
          val tablePath = tmp.getCanonicalPath
          // The forced shredding schema belongs to the shredded leg only; the unshredded leg
          // must reach the writer with shredding off and no forced schema.
          val forceShreddingProps =
            if (shredded) Seq("hoodie.parquet.variant.force.shredding.schema.for.test = 'key string'") else Seq.empty
          createVariantTable(tableName, tablePath, "cow", props = Seq(
            "'hoodie.table.cdc.enabled' = 'true'",
            s"'hoodie.table.cdc.supplemental.logging.mode' = '$loggingMode'",
            s"hoodie.parquet.variant.write.shredding.enabled = '$shredded'") ++
            forceShreddingProps :+
            "hoodie.index.type = 'INMEMORY'")

          spark.sql(s"""insert into $tableName values (1, parse_json('{"key":"value1"}'), 1000)""")

          // Pin the layout the CDC reads: without this, one leg silently degrades into a
          // second copy of the other and its half of the rewrite branch goes uncovered.
          assertVariantLayout(tablePath, shredded, leg)

          spark.sql(s"""update $tableName set v = parse_json('{"key":"value2"}'), ts = 1001 where id = 1""")

          // Second update under the FLIPPED layout (session confs override tblproperties):
          // the updated file's layout now differs from the write layout, the mixed-layout
          // CDC case (images must survive whichever physical slot serves them).
          withSQLConf(
            "hoodie.parquet.variant.write.shredding.enabled" -> (!shredded).toString,
            "hoodie.parquet.variant.force.shredding.schema.for.test" ->
              (if (shredded) "" else "key string")) {
            spark.sql(s"""update $tableName set v = parse_json('{"key":"value3"}'), ts = 1002 where id = 1""")
          }

          // Pin the flip too: if the session confs never reached the update writer this leg
          // would just be a second copy of the other one.
          assertLayoutsByInstant(baseLayouts(tablePath), leg)(
            latestCompletedInstant(tablePath) -> (if (shredded) None else Some(Seq("key"))))

          val cdc = spark.read.format("hudi")
            .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
            .option(DataSourceReadOptions.INCREMENTAL_FORMAT.key, DataSourceReadOptions.INCREMENTAL_FORMAT_CDC_VAL)
            .option(DataSourceReadOptions.START_COMMIT.key, "000")
            .load(tablePath)

          // Insert leg: the after-image comes from BASE_FILE_INSERT's direct read of the
          // base file; a null here means that read dropped the variant payload.
          val insertRows = cdc.where("op = 'i'")
            .selectExpr("get_json_object(after, '$.v.key') as after_key").collect()
          assert(insertRows.length == 1, s"[$leg] expected exactly one insert cdc row")
          assert(insertRows(0).getString(0) == "value1",
            s"[$leg] insert after-image lost the variant payload: ${insertRows(0)}")

          // Update leg: images come from slice reads (OP_KEY_ONLY) or the cdc log
          // (DATA_BEFORE_AFTER); both must carry the variant payloads.
          val updateRows = cdc.where("op = 'u'")
            .selectExpr(
              "get_json_object(before, '$.v.key') as before_key",
              "get_json_object(after, '$.v.key') as after_key")
            .orderBy("after_key")
            .collect()
          assert(updateRows.length == 2, s"[$leg] expected two update cdc rows")
          assert(updateRows(0).getString(0) == "value1" && updateRows(0).getString(1) == "value2",
            s"[$leg] first update images lost the variant payload: ${updateRows(0)}")
          assert(updateRows(1).getString(0) == "value2" && updateRows(1).getString(1) == "value3",
            s"[$leg] second (layout-flipped) update images lost the variant payload: ${updateRows(1)}")
        })
      }
    }
  }

  test("Test COW small-file merge preserves VARIANT values") {
    // The #19567 repro. The second insert bin-packs into the existing small file group, and the
    // small-file merge (HoodieConcatHandle -> HoodieMergeHelper) rewrites the old base file.
    // Before the fix the footer-derived reader schema lost the variant logical type, so the
    // strict-projection check failed and degenerated the requested schema to the footer schema
    // itself; reconstruction had no variant column to anchor on, and the writer-schema rewrite
    // silently dropped typed_value, nulling rows 1-2 after the second commit.
    //
    // Swept over both dimensions because each leg pins something different:
    // - AVRO + shredded: the bug itself. Goes red without the HoodieMergeHelper alignment.
    // - AVRO + unshredded: the other direction. alignShreddedVariants runs on every runMerge, so
    //   an ordinary variant table must round-trip exactly as it did before. Red here while the
    //   shredded leg stays green means the alignment is reaching columns it should not.
    // - SPARK: HoodieSparkParquetReader.getSchema returns a nullable UNION rather than a RECORD,
    //   so alignShreddedVariants bails at its RECORD/RECORD guard and is a strict no-op on that
    //   reader - this leg is byte-for-byte unchanged by the fix, and Spark's own parquet read
    //   handles the shredded column. Swept anyway because nothing else covers it, and because
    //   that guard is what scopes the fix to the AVRO reader; if it ever changes, this catches it.
    //
    // Unlike the clustering tests above, small.file.limit stays at its default on purpose: the
    // bin-pack is the trigger.
    assume(HoodieSparkUtils.gteqSpark4_1, "Shredded variant base-file read requires Spark 4.1 or higher")

    Seq(HoodieRecordType.AVRO, HoodieRecordType.SPARK).foreach { recordType =>
      Seq(true, false).foreach { shredded =>
        withRecordType(Seq(recordType))(withTempDir { tmp =>
          val leg = s"$recordType, shredded=$shredded"
          val tableName = generateTableName
          val tablePath = tmp.getCanonicalPath
          // The forced shredding schema belongs to the shredded leg only; the unshredded leg must
          // reach the writer with shredding off and no forced schema.
          val forceShreddingProps =
            if (shredded) Seq("hoodie.parquet.variant.force.shredding.schema.for.test = 'key string'") else Seq.empty
          createVariantTable(tableName, tablePath, "cow", props = Seq(
            s"hoodie.parquet.variant.write.shredding.enabled = '$shredded'") ++
            forceShreddingProps :+
            "hoodie.index.type = 'INMEMORY'")

          spark.sql(s"insert into $tableName values " +
            "(1, parse_json('{\"key\":\"value1\"}'), 1000), " +
            "(2, parse_json('{\"key\":\"value2\"}'), 1000)")

          // Pin the trigger: without this the shredded leg can silently degenerate into a plain
          // unshredded merge, or the unshredded leg into a copy of the shredded one.
          assertVariantLayout(tablePath, shredded, leg)

          spark.sql(s"insert into $tableName values " +
            "(3, parse_json('{\"key\":\"value3\"}'), 1000), " +
            "(4, parse_json('{\"key\":\"value4\"}'), 1000)")

          // Pin that the second commit went through the small-file merge: both parquet versions
          // belong to one file group, no second group was created.
          assertSingleFileGroup(tablePath, leg)

          // Rows 1 and 2 survive only if the merge carried them out of the base file; nulls here
          // mean the read path dropped typed_value (#19567).
          checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
            Seq(1, "{\"key\":\"value1\"}", 1000),
            Seq(2, "{\"key\":\"value2\"}", 1000),
            Seq(3, "{\"key\":\"value3\"}", 1000),
            Seq(4, "{\"key\":\"value4\"}", 1000)
          )
        })
      }
    }
  }

  test("Test COW small-file merge preserves shredded VARIANT values when the schema evolves") {
    // The evolving-schema leg of the same merge. Adding a column makes the writer schema stop
    // being a strict projection of the base file's, so runMerge takes the other branch of
    // recordSchema = isPureProjection ? writerSchema : readerSchema. That branch used to hand the
    // reader the raw footer schema, where the variant column is a plain record, so reconstruction
    // could not anchor and rewriteRecordWithNewSchema copied {metadata, value} by name and dropped
    // typed_value - the same silent corruption as the un-evolved case, reached without any
    // schema-on-read config. Aligning the reader schema up front covers both branches.
    assume(HoodieSparkUtils.gteqSpark4_1, "Shredded variant base-file read requires Spark 4.1 or higher")

    withRecordType(Seq(HoodieRecordType.AVRO))(withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      createVariantTable(tableName, tablePath, "cow", props = Seq(
        "hoodie.parquet.variant.write.shredding.enabled = 'true'",
        "hoodie.parquet.variant.force.shredding.schema.for.test = 'key string'",
        "hoodie.index.type = 'INMEMORY'"))

      spark.sql(s"insert into $tableName values " +
        "(1, parse_json('{\"key\":\"value1\"}'), 1000), " +
        "(2, parse_json('{\"key\":\"value2\"}'), 1000)")

      assertVariantLayout(tablePath, shredded = true, "schema evolves")

      // The added column is what breaks the strict projection: the writer schema now carries a
      // field the base file does not have.
      spark.sql(s"alter table $tableName add columns (note string)")

      spark.sql(s"insert into $tableName values " +
        "(3, parse_json('{\"key\":\"value3\"}'), 1000, 'n3'), " +
        "(4, parse_json('{\"key\":\"value4\"}'), 1000, 'n4')")

      assertSingleFileGroup(tablePath, "schema evolves")

      // Rows 1-2 keep their variants and pick up a null for the new column; rows 3-4 carry it.
      checkAnswer(s"select id, cast(v as string), ts, note from $tableName order by id")(
        Seq(1, "{\"key\":\"value1\"}", 1000, null),
        Seq(2, "{\"key\":\"value2\"}", 1000, null),
        Seq(3, "{\"key\":\"value3\"}", 1000, "n3"),
        Seq(4, "{\"key\":\"value4\"}", 1000, "n4")
      )
    })
  }

  test("Test bulk_insert row-writer round-trips VARIANT") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    // bulk_insert takes the row-writer path (HoodieRowParquetWriteSupport), which has its
    // own variant writers (unshredded and shredded); no end-to-end test covered it for
    // either layout, only writer-level units (TestHoodieRowParquetWriteSupportVariant).

    // Unshredded bulk_insert: full round trip on any Spark 4.x.
    withTempDir { tmp =>
      val df = spark.sql(
        """
          |SELECT 1L AS id, parse_json('{"key":"value1"}') AS v, 1000L AS ts
          |UNION ALL
          |SELECT 2L AS id, parse_json('{"key":"value2"}') AS v, 1000L AS ts
          |""".stripMargin)
      df.write.format("hudi")
        .option("hoodie.table.name", "variant_bulk_insert_unshredded")
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.precombine.field", "ts")
        .option("hoodie.datasource.write.operation", "bulk_insert")
        .option("hoodie.datasource.write.row.writer.enable", "true")
        .option("hoodie.parquet.variant.write.shredding.enabled", "false")
        .mode(SaveMode.Overwrite)
        .save(tmp.getCanonicalPath)

      val readDf = spark.read.format("hudi").load(tmp.getCanonicalPath)
      assert(readDf.schema("v").dataType.typeName == "variant",
        s"v should round-trip as native VariantType, got ${readDf.schema("v").dataType}")
      val rows = readDf.selectExpr("id", "cast(v as string) as v").orderBy("id").collect()
      assert(rows.length == 2)
      assert(rows(0).getString(1) == "{\"key\":\"value1\"}")
      assert(rows(1).getString(1) == "{\"key\":\"value2\"}")
    }

    // Shredded bulk_insert exercises the row-writer shredding path end to end; reading
    // the shredded file back needs Spark 4.1+ (SPARK-54410).
    if (HoodieSparkUtils.gteqSpark4_1) {
      withTempDir { tmp =>
        val df = spark.sql(
          """
            |SELECT 1L AS id, parse_json('{"key":"value1"}') AS v, 1000L AS ts
            |UNION ALL
            |SELECT 2L AS id, parse_json('{"key":"value2"}') AS v, 1000L AS ts
            |""".stripMargin)
        df.write.format("hudi")
          .option("hoodie.table.name", "variant_bulk_insert_shredded")
          .option("hoodie.datasource.write.recordkey.field", "id")
          .option("hoodie.datasource.write.precombine.field", "ts")
          .option("hoodie.datasource.write.operation", "bulk_insert")
          .option("hoodie.datasource.write.row.writer.enable", "true")
          .option("hoodie.parquet.variant.write.shredding.enabled", "true")
          .option("hoodie.parquet.variant.force.shredding.schema.for.test", "key string")
          .mode(SaveMode.Overwrite)
          .save(tmp.getCanonicalPath)

        // The written parquet must actually carry the shredded layout; otherwise the
        // read-back below silently validates the unshredded path a second time.
        assertVariantLayout(tmp.getCanonicalPath, shredded = true, "bulk_insert forced")

        val readDf = spark.read.format("hudi").load(tmp.getCanonicalPath)
        val rows = readDf.selectExpr("id", "cast(v as string) as v").orderBy("id").collect()
        assert(rows.length == 2)
        assert(rows(0).getString(1) == "{\"key\":\"value1\"}")
        assert(rows(1).getString(1) == "{\"key\":\"value2\"}")
      }
    }
  }

  test("Test toHiveCompatibleSchema converts VariantType to physical struct") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    val variantType = DataType.fromDDL("variant")
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("name", StringType),
      StructField("variant_col", variantType, nullable = true),
      StructField("nested_struct", StructType(Seq(
        StructField("inner_variant", variantType)
      ))),
      StructField("variant_array", ArrayType(variantType)),
      StructField("variant_map", MapType(StringType, variantType)),
      StructField("ts", LongType)
    ))

    val hiveSchema = CreateHoodieTableCommand.toHiveCompatibleSchema(schema)

    // Non-variant fields should be unchanged
    assert(hiveSchema("id").dataType == LongType)
    assert(hiveSchema("name").dataType == StringType)
    assert(hiveSchema("ts").dataType == LongType)

    // Top-level variant should be converted with canonical (metadata, value) field order.
    val variantStruct = assertVariantStruct(hiveSchema("variant_col").dataType)
    assert(variantStruct.fields(0).name == HoodieSchema.Variant.VARIANT_METADATA_FIELD)
    assert(variantStruct.fields(1).name == HoodieSchema.Variant.VARIANT_VALUE_FIELD)

    // Variant nested inside a StructType should be converted recursively.
    val nestedStruct = hiveSchema("nested_struct").dataType.asInstanceOf[StructType]
    assertVariantStruct(nestedStruct("inner_variant").dataType)

    // Variant as ArrayType element should be converted.
    val arrayType = hiveSchema("variant_array").dataType.asInstanceOf[ArrayType]
    assertVariantStruct(arrayType.elementType)

    // Variant as MapType value should be converted.
    val mapType = hiveSchema("variant_map").dataType.asInstanceOf[MapType]
    assert(mapType.keyType == StringType)
    assertVariantStruct(mapType.valueType)
  }

  private def assertVariantStruct(dataType: DataType): StructType = {
    assert(dataType.isInstanceOf[StructType])
    val structType = dataType.asInstanceOf[StructType]
    assert(structType.length == 2)
    assert(structType(HoodieSchema.Variant.VARIANT_METADATA_FIELD).dataType == BinaryType)
    assert(structType(HoodieSchema.Variant.VARIANT_VALUE_FIELD).dataType == BinaryType)
    structType
  }

  test("Test buildHiveCompatibleCatalogTable converts schema and merges properties") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    val variantType = DataType.fromDDL("variant")
    val table = CatalogTable(
      identifier = TableIdentifier("test_table", Some("default")),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = StructType(Seq(
        StructField("id", LongType, nullable = false),
        StructField("variant_col", variantType, nullable = true)
      )),
      provider = Some("hudi"),
      properties = Map("existing_key" -> "table_value", "shared_key" -> "table_value"))

    val dataSourceProps = Map(
      "spark.sql.sources.provider" -> "hudi",
      "shared_key" -> "datasource_value")

    val result = CreateHoodieTableCommand.buildHiveCompatibleCatalogTable(table, dataSourceProps)

    // VariantType replaced with the canonical (metadata, value) struct.
    assertVariantStruct(result.schema("variant_col").dataType)
    // Non-variant columns preserved.
    assert(result.schema("id").dataType == LongType)
    // Existing-only table properties survive.
    assert(result.properties("existing_key") == "table_value")
    // dataSource-only keys are merged in.
    assert(result.properties("spark.sql.sources.provider") == "hudi")
    // On conflict, CatalogTable.properties wins over dataSourceProps (right-biased `++`).
    assert(result.properties("shared_key") == "table_value")
    // Identity/provider fields pass through unchanged.
    assert(result.identifier == table.identifier)
    assert(result.provider == table.provider)
  }

  test("Test DataFrame writer with native VariantType round-trips through the V1 save path") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    withTempDir { tmp =>
      val df = spark.sql(
        """
          |SELECT
          |  1L AS id,
          |  'row1' AS name,
          |  parse_json('{"key":"value1"}') AS variant_data,
          |  1000L AS ts
          |UNION ALL
          |SELECT
          |  2L AS id,
          |  'row2' AS name,
          |  parse_json('{"key":"value2"}') AS variant_data,
          |  1000L AS ts
          |""".stripMargin)

      // Sanity: the DataFrame carries a native VariantType column, not a metadata-tagged struct.
      assert(df.schema("variant_data").dataType.typeName == "variant",
        s"expected native VariantType, got ${df.schema("variant_data").dataType}")

      df.write.format("hudi")
        .option("hoodie.table.name", "variant_native_df_test")
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.precombine.field", "ts")
        .mode(SaveMode.Overwrite)
        .save(tmp.getCanonicalPath)

      val readDf = spark.read.format("hudi").load(tmp.getCanonicalPath)
      assert(readDf.schema("variant_data").dataType.typeName == "variant",
        s"variant_data should round-trip as native VariantType, got ${readDf.schema("variant_data").dataType}")
      assert(readDf.count() == 2)

      val rows = readDf.selectExpr("id", "cast(variant_data as string) as v")
        .orderBy("id").collect()
      assert(rows(0).getString(1) == "{\"key\":\"value1\"}")
      assert(rows(1).getString(1) == "{\"key\":\"value2\"}")
    }
  }

  test("Test StructType with hudi_type=VARIANT metadata is promoted to VARIANT logical type") {
    // A StructType field in the DataFrame API tagged with hudi_type=VARIANT is treated as a first-class
    // VARIANT (like BLOB/VECTOR), not a plain struct. On Spark 4.0+ the column round-trips as native VariantType.
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    withTempDir { tmp =>
      val variantMetadata = new MetadataBuilder()
        .putString(HoodieSchema.TYPE_METADATA_FIELD, "VARIANT")
        .build()

      val variantStruct = StructType(Seq(
        StructField("metadata", BinaryType, nullable = false),
        StructField("value", BinaryType, nullable = false)
      ))

      val schema = StructType(Seq(
        StructField("id", LongType, nullable = false),
        StructField("name", StringType),
        StructField("variant_data", variantStruct, nullable = false, metadata = variantMetadata),
        StructField("ts", LongType)
      ))

      val data = Seq(
        Row(1L, "row1", Row(Array[Byte](1, 0), """{"key":"value1"}""".getBytes), 1000L)
      )
      val df = spark.createDataFrame(spark.sparkContext.parallelize(data), schema)

      df.write.format("hudi")
        .option("hoodie.table.name", "variant_struct_test")
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.precombine.field", "ts")
        .mode(SaveMode.Overwrite)
        .save(tmp.getCanonicalPath)

      val readDf = spark.read.format("hudi").load(tmp.getCanonicalPath)
      val readFieldType = readDf.schema("variant_data").dataType
      assert(readFieldType.typeName == "variant",
        s"variant_data should round-trip as native VariantType on Spark 4.0+, got $readFieldType")
      assert(readDf.count() == 1)
    }
  }

  test("Test StructType with hudi_type=VARIANT metadata rejects malformed struct") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    withTempDir { tmp =>
      val variantMetadata = new MetadataBuilder()
        .putString(HoodieSchema.TYPE_METADATA_FIELD, "VARIANT")
        .build()

      // VARIANT structure must be {metadata: binary, value: binary}; a single string field is malformed.
      val malformedVariantStruct = StructType(Seq(
        StructField("wrong_field", StringType, nullable = false)
      ))

      val schema = StructType(Seq(
        StructField("id", LongType, nullable = false),
        StructField("variant_data", malformedVariantStruct, nullable = false, metadata = variantMetadata),
        StructField("ts", LongType)
      ))

      val data = Seq(Row(1L, Row("oops"), 1000L))
      val df = spark.createDataFrame(spark.sparkContext.parallelize(data), schema)

      val ex = intercept[Exception] {
        df.write.format("hudi")
          .option("hoodie.table.name", "variant_malformed_test")
          .option("hoodie.datasource.write.recordkey.field", "id")
          .option("hoodie.datasource.write.precombine.field", "ts")
          .mode(SaveMode.Overwrite)
          .save(tmp.getCanonicalPath)
      }
      val causes = Iterator.iterate[Throwable](ex)(e => e.getCause).takeWhile(_ != null).toList
      assert(causes.exists(c => c.isInstanceOf[IllegalArgumentException]
        && c.getMessage != null
        && c.getMessage.contains("Invalid variant schema structure")),
        s"Expected IllegalArgumentException with 'Invalid variant schema structure', got: ${causes.map(_.getMessage)}")
    }
  }

  test("Test Spark 3.x throws when auto-resolving Variant schema from commit metadata") {
    assume(HoodieSparkUtils.isSpark3, "This test verifies Spark 3.x rejects VARIANT type during schema resolution")

    withTempDir { tmpDir =>
      HoodieTestUtils.extractZipToDirectory("variant_backward_compat/variant_cow.zip", tmpDir.toPath, getClass)
      val cowPath = tmpDir.toPath.resolve("variant_cow").toString

      // Read without specifying schema — Hudi resolves it from commit metadata,
      // which contains the Avro VariantLogicalType. This triggers the
      // HoodieSchema → Spark StructType conversion that throws on Spark 3.x.
      val ex = intercept[HoodieSchemaException] {
        spark.read.format("hudi").load(cowPath).collect()
      }
      assert(ex.getCause.getMessage.contains("VARIANT type is only supported in Spark 4.0+"))
    }
  }

  test("Test Spark 3.x schema-on-read reads of a variant table with a committed internal schema") {
    // #18021: hoodie.schema.on.read.enable resolves the schema through the InternalSchema round
    // trip, whose sentinel detection restores the VARIANT logical type - the exact input
    // HoodieSparkSchemaConverters rejects on Spark 3.x. Verified 2026-08-20: every leg fails
    // LOUDLY with the same actionable error as the plain auto-resolve path; there is no silent
    // wrong data and no obscure secondary failure. Notably that includes the documented
    // struct-DDL compat mode, which works on this same table with the conf off (pinned below)
    // but breaks once it is on, because internal-schema resolution overrides the user's DDL.
    // Real support is #18285; until then Spark 3.x compat-mode readers must keep
    // hoodie.schema.on.read.enable off - necessary, but only sufficient off a Hive catalog:
    // DefaultSource discards the user schema outright when isUsingHiveCatalog, so under HMS the
    // struct DDL below is never seen and the read throws with the conf off too. This test runs
    // on the in-memory catalog, so it pins the non-Hive half only.
    assume(HoodieSparkUtils.isSpark3, "This test verifies Spark 3.x behavior with schema-on-read")

    withTempDir { tmpDir =>
      HoodieTestUtils.extractZipToDirectory("variant_backward_compat/variant_schema_on_read_cow.zip", tmpDir.toPath, getClass)
      val tablePath = tmpDir.toPath.resolve("variant_schema_on_read_cow").toString

      // HoodieBaseHadoopFsRelationFactory (reached here via
      // HoodieCopyOnWriteSnapshotHadoopFsRelationFactory, not HoodieBaseRelation) swallows an
      // internal-schema load failure into None and then falls back to getTableSchema, which
      // throws the same exception - so neither auto-resolve leg can, on its own, prove the
      // InternalSchema path ran. This assert only pins that the fixture still carries a loadable
      // internal schema; the conf-off/conf-on catalog-DDL pair below is what discriminates,
      // because with a DDL present the None fallback resolves to the user schema and succeeds.
      val schemaResolver = new TableSchemaResolver(createMetaClient(spark, tablePath))
      assert(schemaResolver.getTableInternalSchemaFromCommitMetadata.isPresent,
        "fixture must carry a committed internal schema; regenerate it per the README")

      def assertVariantRejected(label: String)(f: => Unit): Unit = {
        val ex = intercept[HoodieSchemaException](f)
        assert(ex.getCause.getMessage.contains("VARIANT type is only supported in Spark 4.0+"),
          s"[$label] expected the actionable variant rejection, got: ${ex.getCause}")
      }

      assertVariantRejected("auto-resolve, plain") {
        spark.read.format("hudi").load(tablePath).collect()
      }
      assertVariantRejected("auto-resolve, schema-on-read") {
        spark.read.format("hudi").option("hoodie.schema.on.read.enable", "true").load(tablePath).collect()
      }

      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  v struct<value: binary, metadata: binary>,
           |  ts long,
           |  note string
           |) using hudi
           |location '$tablePath'
           |tblproperties (
           |  primaryKey = 'id',
           |  preCombineField = 'ts'
           |)
         """.stripMargin)
      try {
        // With the conf off the compat struct DDL works even though the table carries an
        // internal schema - pinning that the conf, not the committed internal schema itself,
        // is what breaks compat mode.
        val rows = spark.sql(s"select id, v, note from $tableName order by id").collect()
        assert(rows.map(r => (r.getInt(0), r.getString(2))).toSeq == Seq((1, null), (2, "n2")),
          "[compat struct DDL, conf off] expected both rows readable through the struct DDL")

        // Pin the variant bytes, not just non-nullness, so a swapped or structurally wrong
        // value/metadata pair cannot pass as "no silent wrong data". The DDL orders the struct
        // as (value, metadata); Spark resolves the parquet fields by name.
        // metadata: v1 header, 1-entry dictionary holding "key" (shared by both rows).
        val expectedMetadata = Array[Byte](0x01, 0x01, 0x00, 0x03, 0x6B, 0x65, 0x79)
        // value: 1-field object, field id 0, data offsets 0..3, short-string "v1" / "v2".
        val expectedValues = Map(
          1 -> Array[Byte](0x02, 0x01, 0x00, 0x00, 0x03, 0x09, 0x76, 0x31),
          2 -> Array[Byte](0x02, 0x01, 0x00, 0x00, 0x03, 0x09, 0x76, 0x32))
        rows.foreach { row =>
          val id = row.getInt(0)
          assert(!row.isNullAt(1), s"[compat struct DDL, conf off] variant column null for id=$id")
          val variant = row.getStruct(1)
          assert(variant.size == 2, s"[compat struct DDL, conf off] expected (value, metadata) for id=$id")
          val valueBytes = variant.getAs[Array[Byte]](0)
          val metadataBytes = variant.getAs[Array[Byte]](1)
          assert(valueBytes.sameElements(expectedValues(id)),
            s"[compat struct DDL, conf off] variant value bytes mismatch for id=$id, got: "
              + valueBytes.map("0x%02X".format(_)).mkString(", "))
          assert(metadataBytes.sameElements(expectedMetadata),
            s"[compat struct DDL, conf off] variant metadata bytes mismatch for id=$id, got: "
              + metadataBytes.map("0x%02X".format(_)).mkString(", "))
        }

        assertVariantRejected("compat struct DDL, schema-on-read") {
          withSQLConf("hoodie.schema.on.read.enable" -> "true") {
            spark.sql(s"select id, v, note from $tableName order by id").collect()
          }
        }
      } finally {
        spark.sql(s"drop table $tableName")
      }
    }
  }

  test(s"Test Backward Compatibility: Read Spark 4.0 Variant Table in Spark 3.x") {
    // This test only runs on Spark 3.x to verify backward compatibility
    assume(HoodieSparkUtils.isSpark3, "This test verifies Spark 3.x can read Spark 4.0 Variant tables")

    withTempDir { tmpDir =>
      // Test COW table - record type does not affect file metadata for COW, only need one test
      HoodieTestUtils.extractZipToDirectory("variant_backward_compat/variant_cow.zip", tmpDir.toPath, getClass)
      val cowPath = tmpDir.toPath.resolve("variant_cow").toString
      verifyVariantBackwardCompatibility(cowPath, "cow", "COW table")

      // Test MOR table with AVRO record type
      HoodieTestUtils.extractZipToDirectory("variant_backward_compat/variant_mor_avro.zip", tmpDir.toPath, getClass)
      val morAvroPath = tmpDir.toPath.resolve("variant_mor_avro").toString
      verifyVariantBackwardCompatibility(morAvroPath, "mor", "MOR table with AVRO record type")

      // Test MOR table with SPARK record type
      HoodieTestUtils.extractZipToDirectory("variant_backward_compat/variant_mor_spark.zip", tmpDir.toPath, getClass)
      val morSparkPath = tmpDir.toPath.resolve("variant_mor_spark").toString
      verifyVariantBackwardCompatibility(morSparkPath, "mor", "MOR table with SPARK record type")
    }
  }

  test(s"Test Backward Compatibility: Shredded Variant Table Read Fails Fast in Spark 3.x") {
    // The compat recipe above (declare the variant column as its two binary members) returns a null
    // `value` for every shredded row, because parquet matches the request against the file by name
    // and simply leaves typed_value behind. Spark 3.x cannot reconstruct one - no
    // VariantShreddingProvider on its classpath - so the read must fail instead, through
    // ParquetSchemaEvolutionUtils.validateNoShreddedVariantStructs. This is the leg that pins the
    // guard's call sites; the schema walk itself is covered by TestParquetSchemaEvolutionUtils.
    assume(HoodieSparkUtils.isSpark3, "This test verifies Spark 3.x rejects shredded Variant tables")

    withTempDir { tmpDir =>
      // The fixture's first file group is shredded and its second is not, so the failure has to come
      // from the shredded file rather than from the table being uniformly unreadable.
      HoodieTestUtils.extractZipToDirectory(
        "variant_backward_compat/variant_shredded_mixed_cow.zip", tmpDir.toPath, getClass)
      val tablePath = tmpDir.toPath.resolve("variant_shredded_mixed_cow").toString
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  v struct<value: binary, metadata: binary>,
           |  ts long
           |) using hudi
           |location '$tablePath'
           |tblproperties (
           |  primaryKey = 'id',
           |  tableType = 'cow',
           |  preCombineField = 'ts'
           |)
       """.stripMargin)

      Seq("select id, v from %s order by id", "select id, v.value from %s order by id").foreach { query =>
        val failure = intercept[Exception](spark.sql(query.format(tableName)).collect())
        // Assert the guard's own message, not just any failure naming the column: the second query
        // is pruned to a single member, which must land on the guard rather than read past it.
        val messages = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
          .map(t => if (t.getMessage == null) "" else t.getMessage)
        assert(messages.exists(m => m.contains("shredded variant") && m.contains("'v'")),
          s"The read must fail with the shredded-variant guard, got: ${failure}")
      }
    }
  }

  /**
   * Helper method to verify backward compatibility of reading Spark 4.0 Variant tables in Spark 3.x
   */
  private def verifyVariantBackwardCompatibility(resourcePath: String, tableType: String, testDescription: String): Unit = {
    val tableName = generateTableName

    // Create a Hudi table pointing to the saved data location
    // In Spark 3.x, we define the Variant column as a struct with binary fields since Variant type is not available
    spark.sql(
      s"""
         |create table $tableName (
         |  id int,
         |  name string,
         |  v struct<value: binary, metadata: binary>,
         |  ts long
         |) using hudi
         |location '$resourcePath'
         |tblproperties (
         |  primaryKey = 'id',
         |  tableType = '$tableType',
         |  preCombineField = 'ts'
         |)
       """.stripMargin)

    // Verify we can read the basic columns
    checkAnswer(s"select id, name, ts from $tableName order by id")(Seq(1, "row1", 1000))

    // Read and verify the variant column as a struct with binary fields
    val rows = spark.sql(s"select id, v from $tableName order by id").collect()
    assert(rows.length == 1, s"Should have 1 row after delete operation in Spark 4.0 ($testDescription)")
    assert(rows(0).getInt(0) == 1, "First column should be id=1")
    assert(!rows(0).isNullAt(1), "Variant column should not be null")

    val variantStruct = rows(0).getStruct(1)
    assert(variantStruct.size == 2, "Variant struct should have 2 fields: value and metadata")

    val valueBytes = variantStruct.getAs[Array[Byte]](0)
    val metadataBytes = variantStruct.getAs[Array[Byte]](1)

    // Expected byte values from Spark 4.0 Variant representation: {"updated": true, "new_field": 123}
    val expectedValueBytes = Array[Byte](0x02, 0x02, 0x01, 0x00, 0x01, 0x00, 0x03, 0x04, 0x0C, 0x7B)
    val expectedMetadataBytes = Array[Byte](0x01, 0x02, 0x00, 0x07, 0x10, 0x75, 0x70, 0x64, 0x61,
      0x74, 0x65, 0x64, 0x6E, 0x65, 0x77, 0x5F, 0x66, 0x69, 0x65, 0x6C, 0x64)

    assert(valueBytes.sameElements(expectedValueBytes),
      s"Variant value bytes mismatch ($testDescription). " +
        s"Expected: ${StringUtils.encodeHex(expectedValueBytes).mkString("Array(", ", ", ")")}, " +
        s"Got: ${StringUtils.encodeHex(valueBytes).mkString("Array(", ", ", ")")}")

    assert(metadataBytes.sameElements(expectedMetadataBytes),
      s"Variant metadata bytes mismatch ($testDescription). " +
        s"Expected: ${StringUtils.encodeHex(expectedMetadataBytes).mkString("Array(", ", ", ")")}, " +
        s"Got: ${StringUtils.encodeHex(metadataBytes).mkString("Array(", ", ", ")")}")

    // Verify we can select all columns without errors
    assert(spark.sql(s"select * from $tableName").count() == 1, "Should be able to read all columns including variant")

    spark.sql(s"drop table $tableName")
  }

  test("Test Shredded Variant Write and Read + Validate Parquet Schema after Write") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")

    // Test 1: Shredding enabled with forced schema → parquet should have typed_value
    withRecordType()(withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  v variant,
           |  ts long
           |) using hudi
           | location '${tmp.getCanonicalPath}'
           | tblproperties (
           |  primaryKey = 'id',
           |  type = 'cow',
           |  preCombineField = 'ts'
           | )
        """.stripMargin)

      withSQLConf(
        "hoodie.parquet.variant.write.shredding.enabled" -> "true",
        "hoodie.parquet.variant.allow.reading.shredded" -> "true",
        "hoodie.parquet.variant.force.shredding.schema.for.test" -> "a int, b string") {
        spark.sql(
          s"""
             |insert into $tableName values
             |  (1, 'row1', parse_json('{"a": 1, "b": "hello"}'), 1000)
          """.stripMargin)
        // Reading shredded variants back via Spark SQL needs Spark 4.1+ (spark.sql.variant.allowReadingShredded,
        // SPARK-54410); Spark 4.0's native reader rejects the 3-field shredded layout. The shredded write is
        // still validated below.
        if (HoodieSparkUtils.gteqSpark4_1) {
          checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
            Seq(1, "row1", "{\"a\":1,\"b\":\"hello\"}", 1000)
          )
        } else {
          // Hudi's Spark 4.0 reader cannot reconstruct shredded variants; the read must fail
          // loudly instead of returning a partial payload. Spark40ParquetReader runs the guard off
          // the footer before it picks the vectorized or the row reader, so the failure is Hudi's
          // own wording naming the column on either branch - not Spark's column-less
          // INVALID_VARIANT_FROM_PARQUET.WRONG_NUM_FIELDS, which used to be what the vectorized
          // branch produced. No CI lane builds Spark 4.0, so this arm only runs locally.
          val failure = intercept[Throwable] {
            spark.sql(s"select id, name, cast(v as string), ts from $tableName order by id").collect()
          }
          val messages = Iterator.iterate(failure)(_.getCause).takeWhile(_ != null)
            .map(t => Option(t.getMessage).getOrElse("")).mkString("\n")
          assert(messages.contains("shredded variant"),
            s"spark 4.0 shredded read: expected Hudi's shredded-variant guard, got:\n$messages")
        }

        // Verify parquet schema has shredded structure with typed_value
        val parquetFiles = listDataParquetFiles(tmp.getCanonicalPath)
        assert(parquetFiles.nonEmpty, "Should have at least one data parquet file")

        parquetFiles.foreach { filePath =>
          val schema = readParquetSchema(filePath)
          val variantGroup = getFieldAsGroup(schema, "v")
          assert(variantGroup.containsField("typed_value"),
            s"Shredded variant should have typed_value field. Schema:\n$variantGroup")
          val valueField = variantGroup.getType(variantGroup.getFieldIndex("value"))
          assert(valueField.getRepetition == Type.Repetition.OPTIONAL,
            "Shredded variant value field should be OPTIONAL")
          val metadataField = variantGroup.getType(variantGroup.getFieldIndex("metadata"))
          assert(metadataField.getRepetition == Type.Repetition.REQUIRED,
            "Shredded variant metadata field should be REQUIRED")
        }
      }
    })
  }

  test("Test Unshredded Variant Write and Read + Validate Parquet Schema after Write") {
    assume(HoodieSparkUtils.gteqSpark4_0, "Variant type requires Spark 4.0 or higher")
    // Shredding disabled parquet should NOT have typed_value
    withRecordType()(withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  name string,
           |  v variant,
           |  ts long
           |) using hudi
           | location '${tmp.getCanonicalPath}'
           | tblproperties (
           |  primaryKey = 'id',
           |  type = 'cow',
           |  preCombineField = 'ts'
           | )
              """.stripMargin)

      withSQLConf(
        "hoodie.parquet.variant.write.shredding.enabled" -> "false") {
        spark.sql(
          s"""
             |insert into $tableName values
             |  (1, 'row1', parse_json('{"a": 1, "b": "hello"}'), 1000)
                """.stripMargin)

        checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
          Seq(1, "row1", "{\"a\":1,\"b\":\"hello\"}", 1000)
        )

        // Verify parquet schema does NOT have typed_value
        val parquetFiles = listDataParquetFiles(tmp.getCanonicalPath)
        assert(parquetFiles.nonEmpty, "Should have at least one data parquet file")

        parquetFiles.foreach { filePath =>
          val schema = readParquetSchema(filePath)
          val variantGroup = getFieldAsGroup(schema, "v")
          assert(!variantGroup.containsField("typed_value"),
            s"Non-shredded variant should NOT have typed_value field. Schema:\n$variantGroup")
          val valueField = variantGroup.getType(variantGroup.getFieldIndex("value"))
          assert(valueField.getRepetition == Type.Repetition.REQUIRED,
            "Non-shredded variant value field should be REQUIRED")
        }

        // Verify data can still be read back for the non-shredded case
        checkAnswer(s"select id, name, cast(v as string), ts from $tableName order by id")(
          Seq(1, "row1", "{\"a\":1,\"b\":\"hello\"}", 1000)
        )
      }
    })
  }

  test("Test Auto-Inferred Variant Shredding on COW") {
    // Inference reuses Spark's InferVariantShreddingSchema (SPARK-53659, Spark 4.1+); without an
    // inferrer on the classpath, writes silently stay unshredded. Gate on the capability rather
    // than the Spark version: each spark4.x profile only builds its own version module, so a
    // profile whose module ships no inferrer (4.0 and older) must skip here rather than fail.
    assume(VariantShreddingRuntime.lookupInferrer.isPresent,
      "Variant shredding schema inference requires a VariantShreddingSchemaInferrer on the classpath")

    withRecordType()(withTempDir { tmp =>
      val tableName = generateTableName
      // Deliberately no hoodie.parquet.variant.shredding.schema.inference.enabled here: this leg
      // relies on the default (on since #19690) so the flip is pinned end to end - the inferred
      // footers asserted below would stop appearing if the default went back to false.
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  v1 variant,
           |  v2 variant,
           |  v3 variant,
           |  ts long
           |) using hudi
           | location '${tmp.getCanonicalPath}'
           | tblproperties (
           |  primaryKey = 'id',
           |  type = 'cow',
           |  preCombineField = 'ts'
           | )
        """.stripMargin)

      // v1: consistent objects incl. a nested object and an avro-illegal key (dropped from
      // typed_value, falls back to the residual value column). v2: empty objects (inference
      // declines empty structs). v3: all null (inference declines). The declines must hold per
      // ROW, not just across rows: inference is per file and a multi-row insert can fan out to
      // one file per row, so a cross-row type conflict would not reach a single inference call.
      spark.sql(
        s"""
           |insert into $tableName values
           |  (1, parse_json('{"a": 1, "b": "x", "bad-key": true, "nested": {"c": 5}}'), parse_json('{}'), null, 1000),
           |  (2, parse_json('{"a": 2, "b": "y", "bad-key": false, "nested": {"c": 6}}'), parse_json('{}'), null, 1000)
        """.stripMargin)
      checkAnswer(s"select id, cast(v1 as string), cast(v2 as string), cast(v3 as string), ts from $tableName order by id")(
        Seq(1, "{\"a\":1,\"b\":\"x\",\"bad-key\":true,\"nested\":{\"c\":5}}", "{}", null, 1000),
        Seq(2, "{\"a\":2,\"b\":\"y\",\"bad-key\":false,\"nested\":{\"c\":6}}", "{}", null, 1000)
      )

      def assertInferredFooters(): Unit = {
        // v1: inferred, with the avro-illegal key dropped from typed_value (it falls back to value).
        assertInferredTypedValue(tmp.getCanonicalPath, "v1", "cow v1",
          present = Seq("a", "b", "nested"), absent = Seq("bad-key"))
        // v2 holds empty objects and v3 is all null: inference declines both, per file.
        assertVariantLayout(tmp.getCanonicalPath, shredded = false, "cow v2 (declined)", column = "v2")
        assertVariantLayout(tmp.getCanonicalPath, shredded = false, "cow v3 (declined)", column = "v3")
      }
      assertInferredFooters()

      // The update reads the shredded base (reconstruction on the AVRO path, native on SPARK),
      // re-infers and writes a new shredded base file.
      spark.sql(s"update $tableName set " +
        "v1 = parse_json('{\"a\": 9, \"b\": \"z\", \"bad-key\": true, \"nested\": {\"c\": 7}}'), ts = 1001 " +
        "where id = 1")
      checkAnswer(s"select id, cast(v1 as string), cast(v2 as string), ts from $tableName order by id")(
        Seq(1, "{\"a\":9,\"b\":\"z\",\"bad-key\":true,\"nested\":{\"c\":7}}", "{}", 1001),
        Seq(2, "{\"a\":2,\"b\":\"y\",\"bad-key\":false,\"nested\":{\"c\":6}}", "{}", 1000)
      )
      assertInferredFooters()
    })
  }

  test("Test Auto-Inferred Variant Shredding via MOR Compaction") {
    assume(VariantShreddingRuntime.lookupInferrer.isPresent,
      "Variant shredding schema inference requires a VariantShreddingSchemaInferrer on the classpath")

    withRecordType()(withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      // Inference is per parquet file. On the default table version the log files of this MOR
      // table are native parquet too (*.log.parquet, written through the same factory), so each
      // log file infers its own layout; the compaction then writes the base file with its own.
      createVariantTable(tableName, tablePath, "mor", props = Seq(
        "hoodie.parquet.variant.shredding.schema.inference.enabled = 'true'",
        "hoodie.index.type = 'INMEMORY'",
        "hoodie.compact.inline = 'true'",
        "hoodie.compact.inline.max.delta.commits = '3'"))

      spark.sql(s"insert into $tableName values " + "(1, parse_json('{\"key\":\"value1\"}'), 1000)")
      spark.sql(s"insert into $tableName values " + "(2, parse_json('{\"key\":\"value2\"}'), 1000)")
      assertResult(true)(DataSourceTestUtils.isLogFileOnly(tablePath))

      // 3rd commit triggers inline compaction; the base file is written with inferred shredding.
      spark.sql(s"insert into $tableName values " + "(3, parse_json('{\"key\":\"value3\"}'), 1000)")
      assertResult(false)(DataSourceTestUtils.isLogFileOnly(tablePath))

      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"key\":\"value1\"}", 1000),
        Seq(2, "{\"key\":\"value2\"}", 1000),
        Seq(3, "{\"key\":\"value3\"}", 1000)
      )

      // Split by file kind so the base-file leg cannot pass on the shredded log files alone. Only
      // native DATA logs (*.log.parquet) are checked on the log side: delete and CDC logs are
      // parquet too but carry no variant column.
      val parquetFiles = listDataParquetFiles(tablePath)
      val baseFiles = parquetFiles.filter(f => FSUtils.isBaseFile(new HadoopPath(f).getName))
      val nativeDataLogs = parquetFiles.filter(_.endsWith(".log.parquet"))
      assert(baseFiles.nonEmpty, "Compaction should have produced a base parquet file")
      assertInferredTypedValueIn(baseFiles, "v", "mor compacted base", present = Seq("key"))
      // The default table version (10) writes native parquet log files, which are shredded per
      // file by the same factory path. Asserted rather than guarded: a table version that wrote
      // Avro log blocks here would silently turn this leg off.
      assert(nativeDataLogs.nonEmpty, "table version 10 MOR tables write native parquet log files")
      assertInferredTypedValueIn(nativeDataLogs, "v", "mor native log", present = Seq("key"))
    })
  }

  test("A shredding-schema inferrer is registered for every Spark version that ships one") {
    // Spark 4.1+ ships InferVariantShreddingSchema. A Spark version module without a registered
    // inferrer silently writes unshredded with the flag on and turns every inference test above
    // into a skip, which is how the spark4.2 module first shipped without one. Deliberately not
    // gated on the inferrer itself: this is the leg that notices the gap.
    assertResult(HoodieSparkUtils.gteqSpark4_1)(VariantShreddingRuntime.lookupInferrer.isPresent)
  }

  test("Test Auto-Inferred Variant Shredding with Bulk Insert Row Writer") {
    assume(VariantShreddingRuntime.lookupInferrer.isPresent,
      "Variant shredding schema inference requires a VariantShreddingSchemaInferrer on the classpath")

    // The row-writer path (HoodieInternalRowFileWriterFactory) is record-type independent.
    withTempDir { tmp =>
      val tableName = generateTableName
      withSQLConf("hoodie.spark.sql.insert.into.operation" -> "bulk_insert") {
        createVariantTable(tableName, tmp.getCanonicalPath, "cow", props = Seq(
          "hoodie.parquet.variant.shredding.schema.inference.enabled = 'true'",
          "hoodie.datasource.write.row.writer.enable = 'true'"))

        spark.sql(
          s"""
             |insert into $tableName values
             |  (1, parse_json('{"a": 1, "b": "x"}'), 1000),
             |  (2, parse_json('{"a": 2, "b": "y"}'), 1000)
          """.stripMargin)
      }

      // Pin the path: the footer would look the same if the insert silently fell back to the
      // record-based writers, which infer through a different decorator.
      assertResult(WriteOperationType.BULK_INSERT)(getLastCommitMetadata(spark, tmp.getCanonicalPath).getOperationType)
      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, "{\"a\":1,\"b\":\"x\"}", 1000),
        Seq(2, "{\"a\":2,\"b\":\"y\"}", 1000)
      )

      assertInferredTypedValue(tmp.getCanonicalPath, "v", "row writer", present = Seq("a", "b"))
    }
  }

}

/**
 * Custom payload used to exercise Avro round-trip merging of base and log VARIANT values:
 * when the incoming update carries a null `v`, it copies `v` from the persisted base record
 * into a newly constructed GenericRecord rather than returning either input reference directly.
 */
class RetainOlderVariantOnNullPayload(record: GenericRecord, orderingVal: Comparable[_])
    extends DefaultHoodieRecordPayload(record, orderingVal) {

  def this(record: HOption[GenericRecord]) =
    this(if (record.isPresent) record.get else null, OrderingValues.getDefault)

  override def combineAndGetUpdateValue(
      currentValue: IndexedRecord,
      schema: Schema,
      properties: Properties): HOption[IndexedRecord] = {
    val result = super.combineAndGetUpdateValue(currentValue, schema, properties)
    if (!result.isPresent || (result.get eq HoodieRecord.SENTINEL)) {
      result
    } else {
      val incoming = result.get.asInstanceOf[GenericRecord]
      val current = currentValue.asInstanceOf[GenericRecord]
      val variantField = schema.getField("v")
      if (variantField != null && incoming.get(variantField.pos()) == null && current.get(variantField.pos()) != null) {
        val merged = new GenericData.Record(schema)
        schema.getFields.asScala.foreach { f =>
          val value = if (f.pos() == variantField.pos()) current.get(f.pos()) else incoming.get(f.pos())
          merged.put(f.pos(), value)
        }
        HOption.of(merged)
      } else {
        result
      }
    }
  }
}
