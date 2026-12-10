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

import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, DefaultSparkRecordMerger, HoodieSchemaConversionUtils, HoodieSparkUtils, HoodieTableSchema, SparkAdapterSupport}
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model.{HoodieAvroRecordMerger, HoodieCommitMetadata, HoodieFileFormat, WriteOperationType}
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaField, HoodieSchemaType}
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType
import org.apache.hudi.config.{HoodieBootstrapConfig, HoodieWriteConfig}
import org.apache.hudi.core.io.storage.VariantShreddingInferenceFileWriter
import org.apache.hudi.dataframe.HoodieDataFrameWriter
import org.apache.hudi.keygen.NonpartitionedKeyGenerator
import org.apache.hudi.testutils.DataSourceTestUtils
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type
import org.apache.spark.sql.Row
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.parquet.HoodieFileGroupReaderBasedFileFormat
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase.getLastCommitMetadata
import org.apache.spark.sql.types.{ArrayType, DataType, IntegerType, LongType, MapType, StructField, StructType}

import scala.collection.JavaConverters._

/**
 * Mixed-layout variant shredding matrix: files with DIFFERENT typed_value layouts in one table,
 * shredded/unshredded splits between base and log files, and rows inside one file that fell back
 * to the residual value column, driven through compaction, clustering, merges and every Spark
 * read mode. Complements [[TestVariantDataType]], whose shredded tests force ONE layout per
 * table.
 *
 * Layouts are toggled per commit or table service through session confs (session hoodie.* confs
 * override tblproperties for SQL DML and for the run_compaction/run_clustering procedures alike).
 * Every test is gated on Spark 4.1+, which is exactly the set of profiles that register #18961's
 * per-file shredding-schema inferrer (pinned by TestVariantDataType's "A shredding-schema
 * inferrer is registered for every Spark version that ships one"), so an [[Inferred]] leg here
 * always infers rather than silently degrading to an unshredded write.
 *
 * Deliberately not covered here:
 * - Custom payloads: FileGroupRecordBuffer.getProjectedTransformer short-circuits the variant
 *   log-block projection when payload classes are present (#18674), so that is a real,
 *   explicitly UNTESTED variant branch; PartialUpdateMode and the CUSTOM merge mode are
 *   likewise unreached (EVENT_TIME ordering is swept throughout, COMMIT_TIME in the one leg
 *   that sets hoodie.record.merge.mode).
 * - Multi-writer OCC: conflict resolution is key/instant based and never inspects layouts; the
 *   mixed-file outcomes it can produce are the same ones pinned here.
 */
class TestVariantShreddingMixedLayouts extends HoodieSparkSqlTestBase with VariantShreddingTestSupport {

  import VariantShreddingTestSupport._
  import VariantShreddingTestSupport.VariantShape._

  private val SPARK_4_1_GATE = "Shredded variant read-back requires Spark 4.1 or higher"

  /** One insert commit per layout; returns the completed instant of each commit, in order. */
  private def seedMixedLayoutTable(tableName: String,
                                   tablePath: String,
                                   layouts: Seq[(WriteLayout, Seq[(Range, VariantShape)])]): Seq[String] = {
    layouts.map { case (layout, segments) =>
      withWriteLayout(layout) {
        spark.sql(s"insert into $tableName ${variantSourceSql(segments)}")
      }
      latestCompletedInstant(tablePath)
    }
  }

  /** scheduleAndExecute compaction; the options carry the NUM_COMMITS trigger so one delta commit suffices. */
  private def runCompaction(tableName: String): Unit = {
    spark.sql(s"call run_compaction(op => 'scheduleandexecute', table => '$tableName', " +
      "options => 'hoodie.compact.inline.max.delta.commits=1')")
  }

  private def runClustering(tableName: String, rowWriter: Boolean): Unit = {
    spark.sql(s"call run_clustering(table => '$tableName', " +
      s"options => 'hoodie.datasource.write.row.writer.enable=$rowWriter')")
  }

  /**
   * Pins the layout of a NESTED variant column (a dotted path) in the base files written by one
   * instant. [[variantFileLayouts]] and its derivatives resolve their column as a TOP-LEVEL footer
   * field, so the nested path is walked here with [[variantGroupOf]] instead.
   */
  private def assertNestedBaseLayout(tablePath: String, instant: String, shredded: Boolean,
                                     leg: String, column: String = "s.inner"): Unit = {
    val files = listDataParquetFiles(tablePath).filter { file =>
      val name = new HadoopPath(file).getName
      FSUtils.isBaseFile(name) && FSUtils.getCommitTime(name) == instant
    }
    assert(files.nonEmpty, s"[$leg] expected at least one base file written by instant $instant")
    files.foreach { file =>
      val group = variantGroupOf(file, column)
      val expected = if (shredded) "shredded" else "unshredded"
      assert(group.containsField("typed_value") == shredded,
        s"[$leg] base file of instant $instant should be $expected at $column: $file\n$group")
    }
  }

  /**
   * The declared write schema of the array-element leg: the `(id int, arr array<variant>, ts long)`
   * table schema with the ELEMENT of `arr` replaced by a variant whose shredded object declares
   * `k string`. No DDL and no forced-schema conf can express that shape, so it is built through the
   * HoodieSchema API and handed to the write as `hoodie.write.schema`.
   */
  private def arrayElementWriteSchema(): String = {
    // fromDDL parses `variant` on Spark 4.x only, which is all this suite runs on.
    val base = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(
      StructType.fromDDL("id int, arr array<variant>, ts long"), "hoodie.test.record")
    val shreddedFields = new java.util.LinkedHashMap[String, HoodieSchema]()
    shreddedFields.put("k", HoodieSchema.create(HoodieSchemaType.STRING))
    val shreddedElement = HoodieSchema.createVariantShreddedObject(null, null, null, shreddedFields)
    val fields = base.getFields.asScala.map { field =>
      if (field.name() == "arr") {
        HoodieSchemaField.of("arr",
          HoodieSchema.createNullable(HoodieSchema.createArray(HoodieSchema.createNullable(shreddedElement))),
          null, HoodieSchema.NULL_VALUE)
      } else {
        HoodieSchemaField.of(field.name(), field.schema(), field.doc().orElse(null),
          field.defaultVal().orElse(null))
      }
    }.asJava
    HoodieSchema.createRecord(base.getName, "hoodie.test", null, fields).toString
  }

  // -----------------------------------------------------------------------------------------------
  // A. Mixed records inside one file
  // -----------------------------------------------------------------------------------------------

  test("Forced shredding: non-matching rows fall back to the residual in the same file") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    withVariantTable("same-file mix", "cow") { (tableName, tablePath, leg) =>
      // One insert, one file: rows 0-9 match the forced schema exactly; 10-14 conflict on the
      // type of a (string into a bigint slot -> per-field residual); 15-19 carry disjoint keys
      // (root residual); 20-22 are root scalars and 23 a JSON null (no object typed_value);
      // 24 is a SQL NULL variant.
      val segments = Seq(
        (0 until 10, ObjA),
        (10 until 15, ObjAConflict),
        (15 until 20, ObjB),
        (20 until 23, RootScalar),
        (23 until 24, JsonNull),
        (24 until 25, SqlNull))
      withWriteLayout(Forced("a bigint, b string")) {
        spark.sql(s"insert into $tableName ${variantSourceSql(segments)}")
      }

      val files = listDataParquetFiles(tablePath)
      assert(files.size == 1, s"[$leg] expected exactly one data file, got $files")
      assertVariantLayout(tablePath, shredded = true, leg)

      // Physical placement per the shredding spec: objects always materialize typed_value;
      // unmatched FIELDS go to the per-field residual, unmatched KEYS to the root residual;
      // non-objects (scalars, arrays, JSON null) live entirely in the root residual.
      val stats = inspectVariantRows(files.head)
      assert(stats.rows == 25, s"[$leg] rows: $stats")
      assert(stats.nullVariants == 1, s"[$leg] null variants: $stats")
      assert(stats.rootTyped == 20, s"[$leg] object rows with typed_value: $stats")
      assert(stats.rootResidual == 9, s"[$leg] root residual rows (ObjB 5 + scalars 3 + json null 1): $stats")
      assert(stats.fieldTyped("a") == 10, s"[$leg] typed a: $stats")
      assert(stats.fieldResidual("a") == 5, s"[$leg] residual a (type conflict): $stats")
      assert(stats.fieldTyped("b") == 15, s"[$leg] typed b: $stats")

      assertVariantSegments(tableName, leg, Seq(("v", segments)))

      // Update rows served from the typed slot and from the residual: the AVRO record type
      // reconstructs both through HoodieVariantReconstruction, SPARK natively.
      withWriteLayout(Forced("a bigint, b string")) {
        spark.sql(s"""update $tableName set v = parse_json('{"a":100,"b":"bu"}'), ts = 1001 where id = 20""")
        spark.sql(s"""update $tableName set v = parse_json('{"a":101,"b":"bv"}'), ts = 1001 where id = 5""")
      }
      checkAnswer(s"select id, cast(v as string), ts from $tableName where id in (5, 12, 20) order by id")(
        Seq(5, """{"a":101,"b":"bv"}""", 1001),
        Seq(12, """{"a":"s12","b":"b12"}""", 1000),
        Seq(20, """{"a":100,"b":"bu"}""", 1001)
      )
      assertVariantLayout(tablePath, shredded = true, leg)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // B. Mixed files inside one table
  // -----------------------------------------------------------------------------------------------

  test("Each commit keeps its own layout; snapshot, time travel, incremental and RO read them all") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Read-mode test: layouts are writer-side and every layout is written identically by both
    // record types, so the sweep would only re-run the same reads. SPARK pinned.
    withVariantTable("mixed-files", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT),
      recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
      // Four commits, four layouts, one file each (small.file.limit=0 keeps every commit in its
      // own file group). The last commit infers {c, d} from its own ObjB rows.
      val instants = seedMixedLayoutTable(tableName, tablePath, Seq(
        (Unshredded, Seq((0 until 2, ObjA))),
        (Forced("a bigint, b string"), Seq((2 until 4, ObjA))),
        (Forced("b string"), Seq((4 until 6, ObjA))),
        (Inferred, Seq((6 until 8, ObjB)))))

      assertLayoutsByInstant(baseLayouts(tablePath), leg)(
        instants(0) -> None,
        instants(1) -> Some(Seq("a", "b")),
        instants(2) -> Some(Seq("b")),
        instants(3) -> Some(Seq("c", "d")))

      // Snapshot reads every layout.
      assertVariantSegments(tableName, leg, Seq(("v", Seq(
        (0 until 6, ObjA), (6 until 8, ObjB)))))

      // Time travel at the second commit sees only the first two layouts.
      checkAnswer(s"select id, cast(v as string) from $tableName timestamp as of '${instants(1)}' order by id")(
        Seq(0, """{"a":0,"b":"b0"}"""),
        Seq(1, """{"a":1,"b":"b1"}"""),
        Seq(2, """{"a":2,"b":"b2"}"""),
        Seq(3, """{"a":3,"b":"b3"}""")
      )

      // Incremental over the full range returns the latest state of all eight keys, values
      // intact (a count alone would pass even if v reconstructed as all-null).
      val incRows = incrementalIdAndVariant(tablePath)
      assert(incRows.length == 8, s"[$leg] incremental over the full range should see all rows")
      incRows.foreach { row =>
        val id = row.getInt(0)
        val expected = if (id < 6) s"""{"a":$id,"b":"b$id"}""" else s"""{"c":$id,"d":true}"""
        assert(row.getString(1) == expected,
          s"[$leg] incremental id=$id: expected $expected, got ${row.getString(1)}")
      }

      // Read-optimized on COW equals the snapshot, values intact.
      checkAnswer(s"select id, cast(v as string) from hudi_query('$tableName', 'read_optimized') " +
        "where id in (0, 6) order by id")(
        Seq(0, """{"a":0,"b":"b0"}"""),
        Seq(6, """{"c":6,"d":true}""")
      )
    }
  }

  test("Small-file bin-pack rewrites the file under the layout of the incoming commit") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Default small.file.limit on purpose: each insert bin-packs into the first file group
    // and rewrites it (HoodieConcatHandle -> HoodieMergeHelper on the AVRO record type).
    // The value round-trip of that merge is owned by TestVariantDataType's small-file test;
    // this one exists for the per-instant LAYOUT pin below.
    withVariantTable("bin-pack layout flip", "cow") { (tableName, tablePath, leg) =>
      withWriteLayout(Forced("a bigint, b string")) {
        spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1,"b":"b1"}'), 1000)""")
      }
      val instant1 = latestCompletedInstant(tablePath)
      withWriteLayout(Unshredded) {
        spark.sql(s"""insert into $tableName values (2, parse_json('{"a":2,"b":"b2"}'), 1000)""")
      }
      val instant2 = latestCompletedInstant(tablePath)
      withWriteLayout(Forced("a bigint")) {
        spark.sql(s"""insert into $tableName values (3, parse_json('{"a":3,"b":"b3"}'), 1000)""")
      }
      val instant3 = latestCompletedInstant(tablePath)

      assertSingleFileGroup(tablePath, leg)
      // The rewrite re-derives the layout from the CURRENT write config; the input file's
      // layout is never consulted. Older file versions keep their own layouts.
      assertLayoutsByInstant(baseLayouts(tablePath), leg)(
        instant1 -> Some(Seq("a", "b")),
        instant2 -> None,
        instant3 -> Some(Seq("a")))

      checkAnswer(s"select id, cast(v as string), ts from $tableName order by id")(
        Seq(1, """{"a":1,"b":"b1"}""", 1000),
        Seq(2, """{"a":2,"b":"b2"}""", 1000),
        Seq(3, """{"a":3,"b":"b3"}""", 1000)
      )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // C. MOR compaction over base/log layout splits
  // -----------------------------------------------------------------------------------------------

  test("MOR compaction merges logs of three layouts and re-derives the base layout per service run") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // INMEMORY sends MOR inserts to log files; compaction runs via the procedure so each run
    // can happen under its own layout confs.
    withVariantTable("compaction layout split", "mor", props = Seq(
      "hoodie.index.type = 'INMEMORY'", "hoodie.compact.inline = 'false'")) { (tableName, tablePath, leg) =>
      withWriteLayout(Forced("a bigint, b string")) {
        spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1,"b":"b1"}'), 1000)""")
      }
      val instant1 = latestCompletedInstant(tablePath)
      withWriteLayout(Unshredded) {
        spark.sql(s"""insert into $tableName values (2, parse_json('{"a":2,"b":"b2"}'), 1000), """ +
          """(3, parse_json('{"a":3,"b":"b3"}'), 1000), (4, parse_json('{"a":4,"b":"b4"}'), 1000)""")
      }
      val instant2 = latestCompletedInstant(tablePath)
      withWriteLayout(Inferred) {
        spark.sql(s"""insert into $tableName values (5, parse_json('{"c":5,"d":true}'), 1000), """ +
          """(6, parse_json('{"c":6,"d":true}'), 1000)""")
      }
      val instant3 = latestCompletedInstant(tablePath)

      assertResult(true)(DataSourceTestUtils.isLogFileOnly(tablePath))
      // On the default table version the data logs are native parquet, each with the layout of
      // its own commit. (The SPARK withRecordType leg sets the parquet log block format, the
      // AVRO leg avro blocks, but write version >= 10 writes native log FILES either way.)
      assertLayoutsByInstant(nativeLogLayouts(tablePath), leg)(
        instant1 -> Some(Seq("a", "b")),
        instant2 -> None,
        instant3 -> Some(Seq("c", "d")))

      // Merge-on-read snapshot over the three-layout split, before any base file exists.
      checkAnswer(s"select id, cast(v as string) from $tableName order by id")(
        Seq(1, """{"a":1,"b":"b1"}"""),
        Seq(2, """{"a":2,"b":"b2"}"""),
        Seq(3, """{"a":3,"b":"b3"}"""),
        Seq(4, """{"a":4,"b":"b4"}"""),
        Seq(5, """{"c":5,"d":true}"""),
        Seq(6, """{"c":6,"d":true}""")
      )

      // Compaction 1 under Inferred: reads all three log layouts, infers the base layout from
      // the merged rows.
      withWriteLayout(Inferred) {
        runCompaction(tableName)
      }
      assertResult(false)(DataSourceTestUtils.isLogFileOnly(tablePath))
      assertCompactionCount(tablePath, 1, leg)
      val base1 = baseLayouts(tablePath)
      assertAllShredded(base1, shredded = true, s"$leg compacted base under Inferred")
      // 6 rows: a and b on 4 (66 percent), c and d on 2 (33 percent) - all clear the 10
      // percent inference bar.
      base1.foreach(l => assert(l.typedFields.toSet == Set("a", "b", "c", "d"),
        s"[$leg] inferred typed_value should carry all four keys: ${l.typedFields}"))
      checkAnswer(s"select id, cast(v as string) from $tableName where id in (1, 5) order by id")(
        Seq(1, """{"a":1,"b":"b1"}"""),
        Seq(5, """{"c":5,"d":true}""")
      )
      checkAnswer(s"select id, cast(v as string) from hudi_query('$tableName', 'read_optimized') " +
        "where id in (1, 5) order by id")(
        Seq(1, """{"a":1,"b":"b1"}"""),
        Seq(5, """{"c":5,"d":true}""")
      )

      // Round 2: updates under two further layouts, compaction under Unshredded. The service
      // reads a shredded base plus mixed logs and must strip typed_value on the way out.
      withWriteLayout(Forced("a bigint")) {
        spark.sql(s"""update $tableName set v = parse_json('{"a":22,"b":"b22"}'), ts = 1001 where id = 2""")
      }
      withWriteLayout(Unshredded) {
        spark.sql(s"""update $tableName set v = parse_json('{"a":33,"b":"b33"}'), ts = 1001 where id = 3""")
      }
      // A delete block (no data column) between the differently-shredded logs: the merged read
      // and the following compaction must step over it without a layout to anchor on.
      withWriteLayout(Forced("a bigint")) {
        spark.sql(s"delete from $tableName where id = 6")
      }
      // Merge-on-read over shredded base + {a}-shredded log + unshredded log + delete block.
      checkAnswer(s"select id, cast(v as string) from $tableName where id in (2, 3, 5) order by id")(
        Seq(2, """{"a":22,"b":"b22"}"""),
        Seq(3, """{"a":33,"b":"b33"}"""),
        Seq(5, """{"c":5,"d":true}""")
      )
      withWriteLayout(Unshredded) {
        runCompaction(tableName)
      }
      assertCompactionCount(tablePath, 2, leg)
      val compact2Instant = latestCompletedInstant(tablePath)
      val base2 = baseLayouts(tablePath).filter(_.instantTime == compact2Instant)
      assertAllShredded(base2, shredded = false, s"$leg base of the compaction under Unshredded")
      checkAnswer(s"select id, cast(v as string) from $tableName where id in (2, 3) order by id")(
        Seq(2, """{"a":22,"b":"b22"}"""),
        Seq(3, """{"a":33,"b":"b33"}""")
      )

      // Round 3: compaction under Inferred again, this time reading an UNSHREDDED base plus a
      // shredded log.
      withWriteLayout(Inferred) {
        spark.sql(s"""update $tableName set v = parse_json('{"a":44,"b":"b44"}'), ts = 1001 where id = 4""")
        runCompaction(tableName)
      }
      assertCompactionCount(tablePath, 3, leg)
      val compact3Instant = latestCompletedInstant(tablePath)
      val base3 = baseLayouts(tablePath).filter(_.instantTime == compact3Instant)
      assertAllShredded(base3, shredded = true, s"$leg base of the second compaction under Inferred")

      checkAnswer(s"select id, cast(v as string) from $tableName order by id")(
        Seq(1, """{"a":1,"b":"b1"}"""),
        Seq(2, """{"a":22,"b":"b22"}"""),
        Seq(3, """{"a":33,"b":"b33"}"""),
        Seq(4, """{"a":44,"b":"b44"}"""),
        Seq(5, """{"c":5,"d":true}""")
      )
      // Incremental over the full range sees the latest value of every LIVE key (id 6 deleted),
      // values intact - a bare count would pass with v all-null.
      val incRows = incrementalIdAndVariant(tablePath)
      assert(incRows.map(r => (r.getInt(0), r.getString(1))).toSeq == Seq(
        (1, """{"a":1,"b":"b1"}"""),
        (2, """{"a":22,"b":"b22"}"""),
        (3, """{"a":33,"b":"b33"}"""),
        (4, """{"a":44,"b":"b44"}"""),
        (5, """{"c":5,"d":true}""")
      ), s"[$leg] incremental over the full range, got: ${incRows.mkString(", ")}")
    }
  }

  test("COMMIT_TIME ordering lets a lower-ts update win across layouts, in the log merge and after compaction") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Every table in the suite carries preCombineField = 'ts'; the others merge under EVENT_TIME
    // ordering, this one sets hoodie.record.merge.mode to COMMIT_TIME_ORDERING, where the later
    // commit wins whatever its ts: the update below carries a LOWER ts (500) than the row it
    // replaces (1000) and must still win - under EVENT_TIME the read would keep {"a":1}. The
    // ordering field has to stay: with none, getOrderingValue returns the same default for both
    // records and both modes keep the newer one, so the leg would not discriminate. Pinned once
    // in the log merge over two layouts and again on the compacted base.
    withVariantTable("commit-time ordering", "mor", props = Seq(
      "hoodie.index.type = 'INMEMORY'", "hoodie.compact.inline = 'false'",
      "hoodie.record.merge.mode = 'COMMIT_TIME_ORDERING'")) {
      (tableName, tablePath, leg) =>
      withWriteLayout(Forced("a bigint")) {
        spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1}'), 1000)""")
      }
      withWriteLayout(Unshredded) {
        spark.sql(s"""update $tableName set v = parse_json('{"a":2}'), ts = 500 where id = 1""")
      }
      assertResult(true)(DataSourceTestUtils.isLogFileOnly(tablePath))
      checkAnswer(s"select id, cast(v as string) from $tableName")(Seq(1, """{"a":2}"""))

      withWriteLayout(Forced("a bigint")) {
        runCompaction(tableName)
      }
      assertCompactionCount(tablePath, 1, leg)
      assertAllShredded(baseLayouts(tablePath), shredded = true, s"$leg compacted base")
      checkAnswer(s"select id, cast(v as string) from $tableName")(Seq(1, """{"a":2}"""))
      checkAnswer(s"select id, cast(v as string) from hudi_query('$tableName', 'read_optimized')")(
        Seq(1, """{"a":2}"""))
    }
  }

  test("Table version 9 legacy log blocks stay unshredded and compact onto a shredded base") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    withVariantTable("table version 9", "mor", props = Seq(
      "hoodie.write.table.version = '9'",
      "hoodie.index.type = 'INMEMORY'",
      "hoodie.compact.inline = 'false'")) { (tableName, tablePath, leg) =>
      withWriteLayout(Inferred) {
        spark.sql(s"""insert into $tableName values (1, parse_json('{"key":"value1"}'), 1000)""")
        spark.sql(s"""insert into $tableName values (2, parse_json('{"key":"value2"}'), 1000)""")
      }
      assertResult(true)(DataSourceTestUtils.isLogFileOnly(tablePath))
      // Write version 9 writes the legacy inline log format (avro blocks on the AVRO record
      // type leg, inline parquet data blocks on the SPARK leg), never native parquet log files;
      // neither inline form shreds, so the shredded layout materializes only at compaction.
      assert(nativeLogLayouts(tablePath).isEmpty,
        s"[$leg] table version 9 must not write native parquet log files")

      withWriteLayout(Inferred) {
        runCompaction(tableName)
      }
      assertResult(false)(DataSourceTestUtils.isLogFileOnly(tablePath))
      val base1 = baseLayouts(tablePath)
      assertAllShredded(base1, shredded = true, s"$leg compacted base")
      base1.foreach(l => assert(l.typedFields == Seq("key"),
        s"[$leg] typed_value should carry key: ${l.typedFields}"))

      // Legacy log over the shredded base, then a second compaction reads base + legacy log.
      withWriteLayout(Inferred) {
        spark.sql(s"""update $tableName set v = parse_json('{"key":"v1-updated"}'), ts = 1001 where id = 1""")
      }
      checkAnswer(s"select id, cast(v as string) from $tableName order by id")(
        Seq(1, """{"key":"v1-updated"}"""),
        Seq(2, """{"key":"value2"}""")
      )
      withWriteLayout(Inferred) {
        runCompaction(tableName)
      }
      checkAnswer(s"select id, cast(v as string) from $tableName order by id")(
        Seq(1, """{"key":"v1-updated"}"""),
        Seq(2, """{"key":"value2"}""")
      )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // D. Clustering over heterogeneous inputs
  // -----------------------------------------------------------------------------------------------

  test("Clustering rewrites heterogeneous files into the configured layout") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    Seq(true, false).foreach { rowWriter =>
      val recordTypes = clusteringRecordTypes(rowWriter)
      Seq(Unshredded, Inferred).foreach { outLayout =>
        // The unshredded output cell only re-pins the unshredded rewrite, which the evolution
        // test's clustering leg already sweeps over both record types; SPARK alone here, so this
        // test runs 5 clustering jobs instead of 6.
        val cellRecordTypes = if (outLayout == Unshredded) Seq(HoodieRecordType.SPARK) else recordTypes
        withVariantTable(s"clustering rowWriter=$rowWriter out=$outLayout", "cow",
          props = Seq(NEW_FILE_GROUP_PER_COMMIT), recordTypes = cellRecordTypes) { (tableName, tablePath, leg) =>
          val instants = seedMixedLayoutTable(tableName, tablePath, Seq(
            (Forced("a bigint, b string"), Seq((0 until 2, ObjA))),
            (Unshredded, Seq((2 until 4, ObjA))),
            (Inferred, Seq((4 until 6, ObjB)))))

          withWriteLayout(outLayout) {
            runClustering(tableName, rowWriter)
          }
          val clusteringInstant = completedClusteringInstant(tablePath, leg)
          val outFiles = baseLayouts(tablePath).filter(_.instantTime == clusteringInstant)
          assert(outFiles.nonEmpty, s"[$leg] clustering should have written base files")
          if (outLayout == Unshredded) {
            outFiles.foreach(l => assert(!l.isShredded,
              s"[$leg] clustering under Unshredded must write unshredded output: ${l.path}"))
          } else {
            // 6 rows: a, b on 4 and c, d on 2 - all clear the 10 percent bar.
            outFiles.foreach(l => assert(l.typedFields.toSet == Set("a", "b", "c", "d"),
              s"[$leg] inferred output typed_value should carry all keys: ${l.typedFields}"))
          }

          // Values survive the rewrite; the pre-clustering slice stays readable via time travel.
          assertVariantSegments(tableName, leg, Seq(("v", Seq(
            (0 until 4, ObjA), (4 until 6, ObjB)))))
          checkAnswer(s"select id, cast(v as string) from $tableName " +
            s"timestamp as of '${instants(2)}' where id in (0, 4) order by id")(
            Seq(0, """{"a":0,"b":"b0"}"""),
            Seq(4, """{"c":4,"d":true}""")
          )
        }
      }
    }
  }

  test("MOR clustering folds log files of another layout into the rewritten base") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    Seq(true, false).foreach { rowWriter =>
      val recordTypes = clusteringRecordTypes(rowWriter)
      // No INMEMORY index: the first insert creates a base file, the update goes to a log.
      withVariantTable(s"mor clustering rowWriter=$rowWriter", "mor",
        props = Seq("hoodie.compact.inline = 'false'"), recordTypes = recordTypes) { (tableName, tablePath, leg) =>
        withWriteLayout(Forced("a bigint, b string")) {
          spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1,"b":"b1"}'), 1000), """ +
            """(2, parse_json('{"a":2,"b":"b2"}'), 1000)""")
        }
        withWriteLayout(Unshredded) {
          spark.sql(s"""update $tableName set v = parse_json('{"a":10,"b":"b10"}'), ts = 1001 where id = 1""")
        }
        // The slice going into clustering: a shredded base plus an unshredded native log.
        assertAllShredded(baseLayouts(tablePath), shredded = true, s"$leg pre-clustering base")
        assertAllShredded(nativeLogLayouts(tablePath), shredded = false, s"$leg pre-clustering log")

        withWriteLayout(Inferred) {
          runClustering(tableName, rowWriter)
        }
        val clusteringInstant = completedClusteringInstant(tablePath, leg)
        val outFiles = baseLayouts(tablePath).filter(_.instantTime == clusteringInstant)
        assert(outFiles.nonEmpty, s"[$leg] clustering should have written base files")
        outFiles.foreach(l => assert(l.isShredded,
          s"[$leg] clustering under Inferred must write shredded output: ${l.path}"))

        // The clustered base carries the merged (updated) row.
        checkAnswer(s"select id, cast(v as string) from $tableName order by id")(
          Seq(1, """{"a":10,"b":"b10"}"""),
          Seq(2, """{"a":2,"b":"b2"}""")
        )
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // E. Read modes over mixed layouts
  // -----------------------------------------------------------------------------------------------

  test("variant_get filters and projections resolve per file across mixed layouts") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Both arms of a leg expect the very same rows, so the scan is what tells them apart: with the
    // rule on, its ReadSchema carries v as a projection struct with one member per pushed path. A
    // true arm that silently fell back to reading the whole variant would show `v:variant` there.
    def assertScanReadsV(sql: String, pushIntoScan: String, pushedPaths: Int, leg: String): Unit = {
      val readV = if (pushIntoScan.toBoolean) {
        (0 until pushedPaths).map(i => s"$i:bigint").mkString("struct<", ",", ">")
      } else {
        "variant"
      }
      assert(scanReadSchema(sql) == s"struct<id:int,v:$readV>", s"[$leg] ReadSchema of the scan of: $sql")
    }

    // The scan reports the base file format as its short name (#20029), so Spark pushes nested
    // predicates: with the rule on, a variant_get predicate arrives as a filter on the projection
    // struct's ordinal-named member, a name no file carries as a parquet leaf. ParquetFilters drops
    // it per file - it neither skips a row group nor lands on another column - and the checkAnswer
    // counts in each leg, identical on both arms, are what pin that. This pins that the filter
    // really was pushed, so those counts cannot go vacuous if the pushdown is lost again.
    def assertPushedFilters(sql: String, pushIntoScan: String, on: String, off: String, leg: String): Unit = {
      val expected = if (pushIntoScan.toBoolean) on else off
      assert(scanPushedFilters(sql) == expected, s"[$leg] PushedFilters of the scan of: $sql")
    }

    // Read-mode test; SPARK pinned (see the mixed-files test above).
    Seq("true", "false").foreach { pushIntoScan =>
      withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
        withVariantTable(s"cow pushVariantIntoScan=$pushIntoScan", "cow",
          props = Seq(NEW_FILE_GROUP_PER_COMMIT), recordTypes = Seq(HoodieRecordType.SPARK)) {
          (tableName, tablePath, leg) =>
          // $.a is typed in file 1, residual (unshredded) in file 2, a type-conflicted residual
          // in file 3 and absent in file 4.
          seedMixedLayoutTable(tableName, tablePath, Seq(
            (Forced("a bigint"), Seq((0 until 10, ObjA))),
            (Unshredded, Seq((10 until 20, ObjA))),
            (Forced("a bigint"), Seq((20 until 30, ObjAConflict))),
            (Inferred, Seq((30 until 40, ObjB)))))

          // Typed and residual rows answer alike; the string a declines the cast, the missing
          // a returns null.
          val aValues = spark.sql(
            s"select id, try_variant_get(v, '$$.a', 'bigint') from $tableName order by id").collect()
          assert(aValues.length == 40, s"[$leg] row count")
          aValues.foreach { row =>
            val id = row.getInt(0)
            val expected: Any = if (id < 20) id.toLong else null
            val actual = if (row.isNullAt(1)) null else row.getLong(1)
            assert(actual == expected, s"[$leg] id=$id: expected $expected, got $actual")
          }

          checkAnswer(
            s"select count(*) from $tableName where try_variant_get(v, '$$.a', 'bigint') > 5")(Seq(14))
          checkAnswer(
            s"select id from $tableName where variant_get(v, '$$.b', 'string') = 'b25'")(Seq(25))
          checkAnswer(
            s"select count(*) from $tableName where try_variant_get(v, '$$.d', 'boolean')")(Seq(10))
          checkAnswer(s"select count(*) from $tableName where v is null")(Seq(0))
          // An IsNull filter is the one that would drop rows if it resolved against the wrong leaf.
          checkAnswer(
            s"select count(*) from $tableName where try_variant_get(v, '$$.a', 'bigint') is null")(Seq(20))
          assertPushedFilters(s"select count(*) from $tableName where try_variant_get(v, '$$.a', 'bigint') > 5",
            pushIntoScan, on = "[IsNotNull(v), GreaterThan(v.`0`,5)]", off = "[IsNotNull(v)]", leg)
          assertPushedFilters(s"select count(*) from $tableName where try_variant_get(v, '$$.a', 'bigint') is null",
            pushIntoScan, on = "[IsNull(v.`0`)]", off = "[]", leg)
          assertVariantSegments(tableName, leg, Seq(("v", Seq(
            (0 until 20, ObjA), (20 until 30, ObjAConflict), (30 until 40, ObjB)))))
          assertScanReadsV(s"select id, try_variant_get(v, '$$.a', 'bigint') from $tableName",
            pushIntoScan, pushedPaths = 1, leg)
        }
      }
    }

    // MOR: the same path is typed in the base, then updated through an unshredded log and a
    // shredded log; the merged read serves each row from a different physical slot.
    Seq("true", "false").foreach { pushIntoScan =>
      withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
        withVariantTable(s"mor pushVariantIntoScan=$pushIntoScan", "mor",
          props = Seq("hoodie.compact.inline = 'false'"), recordTypes = Seq(HoodieRecordType.SPARK)) {
          (tableName, tablePath, leg) =>
          withWriteLayout(Forced("a bigint")) {
            spark.sql(s"insert into $tableName ${variantSourceSql(Seq((0 until 10, ObjA)))}")
          }
          withWriteLayout(Unshredded) {
            spark.sql(s"update $tableName set " +
              s"""v = parse_json(concat('{"a":"s', id, '","b":"b', id, '"}')), ts = 1001 """ +
              "where id >= 5")
          }
          withWriteLayout(Forced("a bigint")) {
            spark.sql(s"update $tableName set " +
              s"""v = parse_json(concat('{"a":', 100 + id, ',"b":"b', id, '"}')), ts = 1002 """ +
              "where id < 3")
          }

          val aValues = spark.sql(
            s"select id, try_variant_get(v, '$$.a', 'bigint') from $tableName order by id").collect()
          assert(aValues.length == 10, s"[$leg] row count")
          aValues.foreach { row =>
            val id = row.getInt(0)
            val expected: Any = if (id < 3) 100L + id else if (id < 5) id.toLong else null
            val actual = if (row.isNullAt(1)) null else row.getLong(1)
            assert(actual == expected, s"[$leg] id=$id: expected $expected, got $actual")
          }
          checkAnswer(
            s"select count(*) from $tableName where try_variant_get(v, '$$.a', 'bigint') > 100")(Seq(2))
          checkAnswer(
            s"select id from $tableName where variant_get(v, '$$.b', 'string') = 'b7'")(Seq(7))
          assertScanReadsV(s"select id, try_variant_get(v, '$$.a', 'bigint') from $tableName",
            pushIntoScan, pushedPaths = 1, leg)
          assertPushedFilters(s"select count(*) from $tableName where try_variant_get(v, '$$.a', 'bigint') > 100",
            pushIntoScan, on = "[IsNotNull(v), GreaterThan(v.`0`,100)]", off = "[IsNotNull(v)]", leg)

          // A MERGE INTO that assigns ts alone writes a partial log block
          // (hoodie.spark.sql.merge.into.partial.updates defaults to true on MOR), so the read
          // rebuilds id 4 field by field (SparkRecordMergingUtils.mergePartialRecords) with v taken
          // from the base-file record, which carries the projection struct on the pushed arm. Eight
          // pushed paths of which the row holds one make seven of its fields null, as in the read
          // paths legs below.
          spark.sql(s"merge into $tableName t using (select 4 as id, 1003L as ts) s on t.id = s.id " +
            "when matched then update set ts = s.ts")
          assert(hasPartialLogBlock(tablePath), s"[$leg] expected the MERGE INTO to write a partial log block")
          checkAnswer(s"select id, variant_get(v, '$$.a', 'bigint'), ts from $tableName where id = 4")(
            Seq(4, 4L, 1003L))
          val widePaths = ('a' to 'h').map(c => s"try_variant_get(v, '$$.$c', 'bigint')").mkString(", ")
          checkAnswer(s"select $widePaths from $tableName where id = 4")(
            Seq(4L, null, null, null, null, null, null, null))
          // The eight paths are what the scan was asked for, not what the row happens to hold.
          assertScanReadsV(s"select $widePaths from $tableName where id = 4", pushIntoScan, pushedPaths = 8, leg)
        }
      }
    }
  }

  test("Time travel and incremental V1/V2 reads carry the variant projection on both pushVariantIntoScan arms") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // PushVariantIntoScan matches every LogicalRelation whose HadoopFsRelation carries a
    // ParquetFileFormat, and each Hudi read relation - snapshot, time travel, incremental V1 and
    // V2 - is exactly that over HoodieFileGroupReaderBasedFileFormat, so all of them get the
    // projection struct pushed into the scan. The legs above pin the snapshot relation only.
    // Read-mode test; SPARK pinned (see the mixed-files test above).
    Seq("true", "false").foreach { pushIntoScan =>
      withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
        withVariantTable(s"read paths pushVariantIntoScan=$pushIntoScan", "mor",
          props = Seq("hoodie.compact.inline = 'false'"), recordTypes = Seq(HoodieRecordType.SPARK)) {
          (tableName, tablePath, leg) =>
          withWriteLayout(Forced("a bigint")) {
            spark.sql(s"insert into $tableName ${variantSourceSql(Seq((0 until 10, ObjA)))}")
          }
          val baseInstant = latestCompletedInstant(tablePath)
          // One unshredded log over the shredded base: ids 0-4 stay in the base file's typed slot,
          // ids 5-8 come out of the log's residual and id 9's variant is nulled out by the log.
          withWriteLayout(Unshredded) {
            spark.sql(s"update $tableName set " +
              s"""v = case when id = 9 then null else parse_json(concat('{"a":', 100 + id, '}')) end, """ +
              "ts = 1001 where id >= 5")
          }

          // Every leg below expects the same rows on both arms, so the plan assertions are what
          // tell them apart.
          val pushed = pushIntoScan.toBoolean
          val verdict = if (pushed) "should have" else "must not have"
          val projectedA = s"id, variant_get(v, '$$.a', 'bigint')"
          val latestRows: Seq[Seq[Any]] =
            (0 until 9).map(id => Seq(id, if (id < 5) id.toLong else 100L + id)) :+ Seq(9, null)
          val preLogRows: Seq[Seq[Any]] = (0 until 10).map(id => Seq(id, id.toLong))

          // Time travel builds its own relation, at an instant before the log existed.
          val asOfSql = s"select $projectedA from $tableName timestamp as of '$baseInstant' order by id"
          checkAnswer(asOfSql)(preLogRows: _*)
          checkAnswer(s"select count(*) from $tableName timestamp as of '$baseInstant' where v is null")(Seq(0))
          assert(variantProjectionPushedIntoScan(asOfSql) == pushed,
            s"[$leg] PushVariantIntoScan $verdict rewritten v into a projection struct (time travel)")

          // The latest snapshot is the reference both incremental relations have to reproduce.
          checkAnswer(s"select $projectedA from $tableName order by id")(latestRows: _*)
          checkAnswer(s"select id from $tableName where v is null")(Seq(9))
          // Eight pushed paths of which the row holds one, so seven fields of the projection struct
          // are null. Before the record context typed its row writers over the projected shape, the
          // output converter (the reader's required schema down to the requested one) rebuilt that
          // struct through a VariantType-typed writer, which read the null bitset as a variant
          // length and threw NegativeArraySizeException.
          val widePaths = ('a' to 'h').map(c => s"try_variant_get(v, '$$.$c', 'bigint')").mkString(", ")
          checkAnswer(s"select $widePaths from $tableName where id = 2")(
            Seq(2L, null, null, null, null, null, null, null))

          // Incremental V2 is the completion-time relation used on table version 8+, and over the
          // whole timeline it returns the latest state of every key. V1 is the requested-time
          // relation, which DefaultSource selects on this same table once the read option asks
          // for a table version below 8: it is bounded at the base instant's REQUESTED time and
          // must come back with the pre-log rows. Both relations feed the same file format, the
          // V1 one through required filters on _hoodie_commit_time that the format adds back as
          // filter-only read columns beside the projected variant.
          Seq(
            ("v2", Map.empty[String, String], latestRows, 1),
            ("v1", Map(DataSourceReadOptions.INCREMENTAL_READ_TABLE_VERSION.key -> "6",
              DataSourceReadOptions.END_COMMIT.key -> baseInstant), preLogRows, 0)
          ).foreach { case (version, versionOpts, expectedRows, nullCount) =>
            val view = s"${tableName}_inc_$version"
            spark.read.format("hudi")
              .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
              .option(DataSourceReadOptions.START_COMMIT.key, "000")
              .options(versionOpts)
              .load(tablePath)
              .createOrReplaceTempView(view)
            val incSql = s"select $projectedA from $view order by id"
            checkAnswer(incSql)(expectedRows: _*)
            checkAnswer(s"select count(*) from $view where v is null")(Seq(nullCount))
            assert(variantProjectionPushedIntoScan(incSql) == pushed,
              s"[$leg] PushVariantIntoScan $verdict rewritten v into a projection struct " +
                s"(incremental $version)")
            spark.catalog.dropTempView(view)
          }

          // What proves the read option really selected V1 rather than falling through to V2:
          // the same END_COMMIT bound read by V2 is a COMPLETION time, and the base commit
          // completed after its own requested time, so that read selects nothing.
          val v2AtRequestedTime = spark.read.format("hudi")
            .option(DataSourceReadOptions.QUERY_TYPE.key, DataSourceReadOptions.QUERY_TYPE_INCREMENTAL_OPT_VAL)
            .option(DataSourceReadOptions.START_COMMIT.key, "000")
            .option(DataSourceReadOptions.END_COMMIT.key, baseInstant)
            .load(tablePath)
          assert(v2AtRequestedTime.count() == 0,
            s"[$leg] V2 reads END_COMMIT as a completion time, which the base commit's requested time precedes")
        }
      }
    }
  }

  test("Bootstrapped tables read the variant projection through the skeleton and data file join") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // A METADATA_ONLY bootstrap leaves the data in the source parquet file and writes a skeleton
    // base file holding the meta columns only, so HoodieFileGroupReader joins the two
    // (mergeBootstrapReaders) whenever a meta column is required beside the data columns: always
    // on MOR, where the record key drives the log merge, and on COW whenever the query asks for
    // one. The bootstrap relation is a HadoopFsRelation over the same file format, so it receives
    // the PushVariantIntoScan projection struct too, and the variant then has to survive that
    // skeleton/data join rather than a plain single-file read.
    Seq("cow", "mor").foreach { tableType =>
      Seq("true", "false").foreach { pushIntoScan =>
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
          withTempDir { tmp =>
            val tableName = generateTableName
            val leg = s"bootstrap $tableType pushVariantIntoScan=$pushIntoScan, $tableName"
            val srcPath = s"${tmp.getCanonicalPath}/source"
            val tablePath = s"${tmp.getCanonicalPath}/hudi"

            // The source is written by Spark's own parquet writer: a variant column that no Hudi
            // write path ever touched, shredded by Spark 4.1's default inference and REQUIRED.
            spark.sql("""select cast(id as int) as id, parse_json(concat('{"a":', id, '}')) as v, """ +
              "1000L as ts from range(0, 10, 1, 1)")
              .write.parquet(srcPath)

            // The leg runs on the default record type, like TestDataSourceForBootstrap's own
            // metadata-only legs: a METADATA_ONLY bootstrap on the SPARK record type fails in the
            // skeleton-file write (HUDI-5807 - HoodieRowParquetWriteSupport cannot resolve the
            // meta-only schema), which is not a variant matter, so the record type is not swept
            // here. On the default write version the MOR upsert below writes a native parquet log
            // file either way (pinned below), so the log side is projected natively like a base
            // file; the avro rewrite path is owned by the avro-block legs elsewhere in this suite.
            val writeOpts = Map(
              DataSourceWriteOptions.TABLE_TYPE.key ->
                (if (tableType == "mor") DataSourceWriteOptions.MOR_TABLE_TYPE_OPT_VAL
                 else DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL),
              HoodieWriteConfig.TBL_NAME.key -> tableName,
              DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
              DataSourceWriteOptions.ORDERING_FIELDS.key -> "ts",
              DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> classOf[NonpartitionedKeyGenerator].getName,
              // The writer's default column-stats index is rejected by the bootstrap commit
              // ("col stats is not supported with bootstrap operation"), as in TestDataSourceForBootstrap.
              HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key -> "false")

            // METADATA_ONLY is the default bootstrap mode selector, so the data stays in srcPath.
            spark.emptyDataFrame.write.format("hudi")
              .options(writeOpts)
              .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.BOOTSTRAP_OPERATION_OPT_VAL)
              .option(HoodieBootstrapConfig.BASE_PATH.key, srcPath)
              .mode(SaveMode.Overwrite)
              .save(tablePath)

            if (tableType == "mor") {
              // A log over the bootstrapped file group, so the merged read joins skeleton, source
              // file and log. COW stays read-only until its last step: an upsert rewrites the file
              // group into a regular base file and the bootstrap read path would be gone.
              spark.sql("""select cast(id as int) as id, case when id = 9 then null """ +
                """else parse_json(concat('{"a":', 100 + id, '}')) end as v, """ +
                "1001L as ts from range(5, 10, 1, 1)")
                .write.format("hudi")
                .options(writeOpts)
                .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
                .mode(SaveMode.Append)
                .save(tablePath)
              assert(listDataParquetFiles(tablePath).exists(_.endsWith(".log.parquet")),
                s"[$leg] expected the upsert to write a native parquet log file")
            }

            // The data is still served out of the source file: every base file the table itself
            // wrote is a skeleton, meta columns only. Log files are left out - the MOR upsert's
            // log block carries the whole record, variant included.
            val skeletonFiles = listDataParquetFiles(tablePath)
              .filter(f => FSUtils.isBaseFile(new HadoopPath(f).getName))
            assert(skeletonFiles.nonEmpty, s"[$leg] expected at least one skeleton base file")
            skeletonFiles.foreach(f => assert(!readParquetSchema(f).containsField("v"),
              s"[$leg] skeleton file must not carry the data column: $f"))

            val view = s"${tableName}_view"
            spark.read.format("hudi").load(tablePath).createOrReplaceTempView(view)
            val pushed = pushIntoScan.toBoolean
            val verdict = if (pushed) "should have" else "must not have"
            val expected: Seq[Seq[Any]] = if (tableType == "mor") {
              (0 until 9).map(id => Seq(id, if (id < 5) id.toLong else 100L + id)) :+ Seq(9, null)
            } else {
              (0 until 10).map(id => Seq(id, id.toLong))
            }
            val projectedSql = s"select id, variant_get(v, '$$.a', 'bigint') from $view order by id"
            checkAnswer(projectedSql)(expected: _*)
            // A meta column beside the variant forces the skeleton/data join on COW as well; on
            // MOR the record key is already required for the log merge.
            checkAnswer(s"select _hoodie_record_key, variant_get(v, '$$.a', 'bigint') from $view " +
              "where id in (2, 7) order by id")(
              Seq("2", 2L), Seq("7", if (tableType == "mor") 107L else 7L))
            checkAnswer(s"select count(*) from $view where v is null")(Seq(if (tableType == "mor") 1 else 0))
            // Eight pushed paths of which the row holds one, so seven fields of the projection
            // struct are null. Before the record context typed its row writers over the projected
            // shape, the bootstrap skeleton/data join rebuilt that struct through a VariantType-typed
            // writer, which read the null bitset as a variant length and threw NegativeArraySizeException.
            val widePaths = ('a' to 'h').map(c => s"try_variant_get(v, '$$.$c', 'bigint')").mkString(", ")
            checkAnswer(s"select _hoodie_record_key, $widePaths from $view where id = 2")(
              Seq("2", 2L, null, null, null, null, null, null, null))
            assert(variantProjectionPushedIntoScan(projectedSql) == pushed,
              s"[$leg] PushVariantIntoScan $verdict rewritten v into a projection struct")

            if (tableType == "cow") {
              // Spark 4.1 writes the non-null parse_json source column REQUIRED, while the
              // bootstrapped table schema has it nullable, so the COW merge reads the source file
              // through a nullable request (#20349).
              spark.sql("""select 2 as id, parse_json('{"a":102}') as v, 1001L as ts""")
                .write.format("hudi")
                .options(writeOpts)
                .option(DataSourceWriteOptions.OPERATION.key, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
                .mode(SaveMode.Append)
                .save(tablePath)
              spark.read.format("hudi").load(tablePath).createOrReplaceTempView(view)
              checkAnswer(s"select id, variant_get(v, '$$.a', 'bigint') from $view where id in (1, 2) order by id")(
                Seq(1, 1L), Seq(2, 102L))
            }
            spark.catalog.dropTempView(view)
          }
        }
      }
    }
  }

  test("An upsert merges against a base file that holds the shredded variant REQUIRED") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // In Spark 4.1 parse_json over a non-null expression is a non-nullable column and Hudi keeps
    // that nullability, so a DataFrame insert writes `v` REQUIRED. An upsert whose `v` is nullable
    // then merges against that file through a nullable requested schema (#20349). Default layout
    // configs; a DataFrame write takes the merger as an option, not as a session conf.
    Seq(HoodieRecordType.AVRO, HoodieRecordType.SPARK).foreach { recordType =>
      withTempDir { tmp =>
        val tableName = generateTableName
        val tablePath = tmp.getCanonicalPath
        val leg = s"$recordType, $tableName"
        val writeOpts = Map(
          HoodieWriteConfig.TBL_NAME.key -> tableName,
          DataSourceWriteOptions.RECORDKEY_FIELD.key -> "id",
          DataSourceWriteOptions.ORDERING_FIELDS.key -> "ts",
          DataSourceWriteOptions.KEYGENERATOR_CLASS_NAME.key -> classOf[NonpartitionedKeyGenerator].getName) ++
          (if (recordType == HoodieRecordType.SPARK) {
            Map(HoodieWriteConfig.RECORD_MERGE_IMPL_CLASSES.key -> classOf[DefaultSparkRecordMerger].getName)
          } else {
            Map.empty[String, String]
          })
        def write(sql: String, operation: String, mode: SaveMode): Unit =
          spark.sql(sql).write.format("hudi").options(writeOpts)
            .option(DataSourceWriteOptions.OPERATION.key, operation).mode(mode).save(tablePath)

        write("""select cast(id as int) as id, parse_json(concat('{"a":', id, '}')) as v, 1000L as ts """ +
          "from range(0, 10, 1, 1)", DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL, SaveMode.Overwrite)
        val baseFiles = listDataParquetFiles(tablePath)
        assert(baseFiles.size == 1, s"[$leg] expected one base file: $baseFiles")
        val v = variantGroupOf(baseFiles.head, "v")
        assert(v.isRepetition(Type.Repetition.REQUIRED) && v.containsField("typed_value"),
          s"[$leg] expected a REQUIRED shredded v: $v")

        write("""select cast(id as int) as id, case when id = 6 then null """ +
          """else parse_json(concat('{"a":', 100 + id, '}')) end as v, 1001L as ts from range(5, 7, 1, 1)""",
          DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL, SaveMode.Append)

        val view = s"${tableName}_view"
        spark.read.format("hudi").load(tablePath).createOrReplaceTempView(view)
        checkAnswer(s"select id, variant_get(v, '$$.a', 'bigint') from $view order by id")(
          (0 until 10).map(id => Seq(id, if (id == 5) 105L else if (id == 6) null else id.toLong)): _*)
        spark.catalog.dropTempView(view)
      }
    }
  }

  test("Schema-on-read reads of shredded variant files fail fast") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    withVariantTable("schema-on-read", "cow", recordTypes = Seq(HoodieRecordType.SPARK)) {
      (tableName, tablePath, leg) =>
      withWriteLayout(Forced("a bigint")) {
        spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1}'), 1000)""")
      }

      withSQLConf("hoodie.schema.on.read.enable" -> "true") {
        // Committing a schema-on-read DDL stores the internal schema; reads under
        // hoodie.schema.on.read.enable then request the internal-schema form of the variant
        // ({metadata, value}), which clips typed_value away. With PushVariantIntoScan disabled,
        // that would return silent nulls for the typed rows - the guard must fire instead
        // (#18285 tracks real reconstruction under schema-on-read).
        spark.sql(s"alter table $tableName add columns (note string)")
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> "false") {
          checkNestedExceptionContains(
            () => spark.sql(s"select id, cast(v as string), note from $tableName").collect())(
            "shredded variant")
        }
        // Under the default PushVariantIntoScan rewrite the read fails through the guard as
        // well: pruning treats the rewritten ordinal-named struct as the variant column itself
        // (SparkInternalSchemaConverter.isVariantRewriteStruct), so the guard sees the request
        // and rejects it up front instead of an engine-internal pruning error or codegen NPE.
        // Pinned on the rewrite arm's own wording: both messages carry "cannot reconstruct", so
        // matching on that alone would stay green with the rewrite arm gone. Fix is #18285.
        checkNestedExceptionContains(
          () => spark.sql(s"select id, cast(v as string), note from $tableName").collect())(
          "pushVariantIntoScan")
        // A variant_get predicate reaches the reader as a pushed filter on the projection struct's
        // ordinal-named member, a name the query schema does not hold. The filter rebuild
        // (ParquetSchemaEvolutionUtils.rebuildFilterFromParquet) runs before the guard and drops it
        // rather than failing on the unknown name, so this read is rejected by the guard as well
        // instead of an IllegalArgumentException from the rebuild.
        val filtered = s"select id from $tableName where variant_get(v, '$$.a', 'int') > 0"
        assert(scanPushedFilters(filtered) == "[IsNotNull(v), GreaterThan(v.`0`,0)]",
          s"[$leg] PushedFilters of the scan of: $filtered")
        checkNestedExceptionContains(() => spark.sql(filtered).collect())("pushVariantIntoScan")
        // The guard's empty-projection carve-out: count(*) reads no column data, and the query
        // schema it would be checked against is the UNPRUNED table schema, variant included, so
        // the guard must not run at all. Drop the requiredSchema.nonEmpty gate at any of its five
        // sites and this count fails on the shredded file.
        checkAnswer(s"select count(*) from $tableName")(Seq(1))
      }

      // Known #18285 residue, documented rather than pinned: the schema-on-read DDL also
      // rewrites the CATALOG schema through the internal-schema converter, which has no VARIANT
      // arm, so the catalog column degrades to a plain struct<metadata,value> (the resolved
      // avro table schema keeps its variant logical type). Plain reads of the table after the
      // DDL request that struct and fail in Spark before any Hudi hook.
    }

    // The guard recurses: a NESTED shredded variant (struct<inner: variant>, seeded here by the
    // bulk-insert row writer, though both write paths shred below the top level) fails fast too,
    // instead of slipping past a top-level-only walk.
    withNestedVariantTable("nested schema-on-read", recordTypes = Seq(HoodieRecordType.SPARK)) {
      (tableName, tablePath, leg) =>
      assertVariantLayout(tablePath, shredded = true, s"$leg setup", column = "s.inner")

      withSQLConf("hoodie.schema.on.read.enable" -> "true") {
        spark.sql(s"alter table $tableName add columns (note string)")
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> "false") {
          checkNestedExceptionContains(
            () => spark.sql(s"select id, cast(s.inner as string), note from $tableName").collect())(
            "shredded variant")
        }
      }
    }
  }

  test("Rename of the variant column under schema-on-read fails fast on both pushVariantIntoScan arms") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // A rename is the schema-on-read DDL whose file and query disagree on the variant's NAME: the
    // footer keeps `v`, the internal schema maps it to `w` by field id. Nothing reconstructs a
    // variant under schema-on-read until #18285, so what is pinned is how each read of the renamed
    // column fails - loudly, never with silent nulls - and that reads without it still work. Every
    // failure below, and what unblocks it, is tracked in #20141. The legs cover a shredded COW base,
    // an unshredded one, and a shredded MOR base merged with a log block through the file group
    // reader.
    Seq(("cow", Forced("a bigint")), ("cow", Unshredded), ("mor", Forced("a bigint"))).foreach {
      case (tableType, layout) =>
      withVariantTable(s"rename under schema-on-read, $tableType, $layout", tableType,
        recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
        withWriteLayout(layout) {
          spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1}'), 1000), (2, parse_json('{"a":2}'), 1000)""")
          if (tableType == "mor") {
            // An update puts a log block under the base file so the read merges through the file
            // group reader.
            spark.sql(s"""update $tableName set v = parse_json('{"a":22}') where id = 2""")
          }
        }
        assertVariantLayout(tablePath, shredded = layout != Unshredded, leg)
        if (tableType == "mor") {
          assert(logBlockSchemas(tablePath).nonEmpty, s"[$leg] the update must have written a log block")
        }

        withSQLConf("hoodie.schema.on.read.enable" -> "true") {
          val instantBefore = latestCompletedInstant(tablePath)
          val filesBefore = listDataParquetFiles(tablePath)
          spark.sql(s"alter table $tableName rename column v to w")
          assert(latestCompletedInstant(tablePath) != instantBefore,
            s"[$leg] the rename must commit on its own instant")
          assert(listDataParquetFiles(tablePath) == filesBefore, s"[$leg] a rename rewrites no data file")
          assert(variantGroupOf(filesBefore.head, "v").containsField("metadata"),
            s"[$leg] the file keeps the old column name")
          val columns = spark.sql(s"describe $tableName").collect()
            .map(r => r.getString(0) -> r.getString(1)).toMap
          assert(columns.get("w").contains("variant") && !columns.contains("v"),
            s"[$leg] catalog columns: $columns")

          // Pushdown on (the default): both full-variant-shape reads fail through the guard
          // (ParquetSchemaEvolutionUtils.validateNoShreddedVariants). On COW it fires from the
          // base-file reader, on MOR from SparkFileFormatInternalRowReaderContext through the file
          // group reader; matching on `w` also pins that the guard resolved the renamed name.
          checkNestedExceptionContains(() => spark.sql(s"select id, w from $tableName").collect())(
            "Column 'w' is a variant requested in Spark's full-variant projection shape")
          checkNestedExceptionContains(
            () => spark.sql(s"select id, variant_get(w, '$$.a', 'int') from $tableName").collect())(
            "Column 'w' is a variant requested in Spark's full-variant projection shape")

          // Pushdown off: the guard's shredded-file arm skips a renamed column (it resolves footer
          // columns by the query-schema name), so the read goes on and dies in the generated
          // projection's variant cast. Loud, engine-internal, on every leg; see #20141, item 3.
          withSQLConf("spark.sql.variant.pushVariantIntoScan" -> "false") {
            checkNestedExceptionContains(
              () => spark.sql(s"select id, cast(w as string) from $tableName").collect())(
              "cannot be cast to class org.apache.spark.unsafe.types.VariantVal")
          }

          // A projection without the variant still reads correctly after the rename, on both arms.
          checkAnswer(s"select id, ts from $tableName order by id")(Seq(1, 1000), Seq(2, 1000))
          withSQLConf("spark.sql.variant.pushVariantIntoScan" -> "false") {
            checkAnswer(s"select id, ts from $tableName order by id")(Seq(1, 1000), Seq(2, 1000))
          }
          // count(*) reads no column data, so it skips the schema-on-read merge
          // (ParquetSchemaEvolutionUtils.shouldUseInternalSchema) and counts on every leg. The merge
          // used to request the variant as a plain struct, which Spark 4.x's vectorized reader rejects
          // for a VARIANT-annotated group, so COW counts failed whether the file was shredded or not.
          checkAnswer(s"select count(*) from $tableName")(Seq(2))
        }
      }
    }
  }

  test("Inline compaction and clustering under schema-on-read fail fast on the variant column") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Hudi's own base-file reads request the same full-variant shape as Spark's PushVariantIntoScan
    // rewrite (SparkFileFormatInternalRowReaderContext), and a table service's reader context
    // carries the table's internal schema once one is committed (SparkReaderContextFactory puts
    // the table path and the valid commits on the conf), so an inline service under a schema-on-read
    // write reaches the guard's rewrite arm on a variant column that was never shredded. It cannot be
    // served until #18285 - the merged internal-schema request comes back as {metadata, value} where
    // the restore projection expects the ordinal struct - and before the guard the same read died
    // inside pruning ("cannot prune col: v.0"). What is pinned here is that the failure names this
    // route rather than a Spark conf the service never set. Upserts are unaffected (the merge
    // handle's base-file read never enters the reader's schema-on-read branch), and so are
    // run_compaction / run_clustering, whose clients carry no internal schema.
    def writeThroughDataFrame(tableName: String, tablePath: String, tableType: String, id: Int,
                              serviceOptions: (String, String)*): Unit = {
      var writer = spark.sql(s"""select $id as id, parse_json('{"a":$id}') as v, 2000L as ts, cast(null as string) as note""")
        .write.format("hudi")
        .option("hoodie.table.name", tableName)
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.precombine.field", "ts")
        .option("hoodie.datasource.write.operation", "upsert")
        .option("hoodie.datasource.write.table.type", tableType)
        .option("hoodie.schema.on.read.enable", "true")
      serviceOptions.foreach { case (key, value) => writer = writer.option(key, value) }
      writer.mode("append").save(tablePath)
    }
    def seedWithCommittedInternalSchema(tableName: String): Unit = {
      withSQLConf("hoodie.schema.on.read.enable" -> "true") {
        spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1}'), 1000)""")
        // The schema-on-read DDL is what commits the internal schema; the insert alone does not.
        spark.sql(s"alter table $tableName add columns (note string)")
      }
    }

    withVariantTable("inline clustering under schema-on-read", "cow", recordTypes = Seq(HoodieRecordType.SPARK)) {
      (tableName, tablePath, leg) =>
      seedWithCommittedInternalSchema(tableName)
      // With the default small-file limit a new key bin-packs into the seed file, so the upsert's
      // own base-file read (the merge handle) takes the very file the service would. That write
      // passes on its own; only the one that also schedules clustering fails, and it fails after
      // its commit completed, leaving the scheduled clustering incomplete - which pins the failure
      // on the clustering read and not on the write.
      writeThroughDataFrame(tableName, tablePath, "COPY_ON_WRITE", 2)
      val beforeClustering = latestCompletedInstant(tablePath)
      checkNestedExceptionContains(() => writeThroughDataFrame(tableName, tablePath, "COPY_ON_WRITE", 3,
        "hoodie.clustering.inline" -> "true", "hoodie.clustering.inline.max.commits" -> "1"))(
        "Hudi's own base-file reads")
      assert(latestCompletedInstant(tablePath) != beforeClustering, s"[$leg] the upsert itself must commit")
      assertPendingClustering(tablePath, leg)
    }
    withVariantTable("inline compaction under schema-on-read", "mor", recordTypes = Seq(HoodieRecordType.SPARK)) {
      (tableName, tablePath, leg) =>
      seedWithCommittedInternalSchema(tableName)
      checkNestedExceptionContains(() => writeThroughDataFrame(tableName, tablePath, "MERGE_ON_READ", 1,
        "hoodie.compact.inline" -> "true", "hoodie.compact.inline.max.delta.commits" -> "1"))(
        "Hudi's own base-file reads")
    }
  }

  test("Explicit ALTER COLUMN TYPE beside a variant is refused without schema-on-read") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The explicit twin of the two "Implicit widening" tests. Without hoodie.schema.on.read.enable
    // HoodieCatalog.loadTable hands the table back as a V1Table and BaseResolveHudiAlterTableCommand
    // leaves ALTER plans alone, so Spark's ResolveSessionCatalog turns ALTER COLUMN ... TYPE (and the
    // Hive-style CHANGE COLUMN) into its v1 AlterTableChangeColumnCommand, which
    // HoodiePostAnalysisRule swaps for AlterHoodieTableChangeColumnCommand; Spark's own up-cast check
    // on AlterColumns never runs on this route. That command
    // requires name AND type to match (columnEqual) before commitWithSchema, so every type change
    // is refused with no instant written and the catalog schema untouched: re-typing the variant
    // and re-typing the sibling into a variant hit the same check as the widening. The explicit
    // path therefore cannot widen a sibling of a variant; the DataFrame write in the "Implicit
    // widening" tests is the only way a table gets there. A struct member never reaches Hudi at
    // all: ResolveSessionCatalog refuses a qualified column on a v1 table outright.
    // A refused DDL does not depend on the record type, so the SPARK record type alone is swept.
    def hudiRefusal(column: String, from: String, to: String): String =
      "ALTER TABLE CHANGE COLUMN is not supported for changing column " +
        s"'$column' with type '$from' to '$column' with type '$to'"

    // The refused DDLs must leave the table readable on both PushVariantIntoScan arms: the value
    // and filter reads, the full variant, and the plan shape of the projection.
    def assertReadsOnBothArms(tableName: String, leg: String, variantExpr: String, nExpr: String): Unit = {
      Seq("true", "false").foreach { pushIntoScan =>
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
          val projection = s"select id, variant_get($variantExpr, '$$.k', 'string'), $nExpr from $tableName"
          checkAnswer(s"$projection order by id")(Seq(0, "x0", 0), Seq(1, "y1", 1), Seq(2, "y2", 2))
          checkAnswer(s"select id from $tableName where variant_get($variantExpr, '$$.k', 'string') = 'y2'")(
            Seq(2))
          checkAnswer(s"select id from $tableName where $nExpr >= 1 order by id")(Seq(1), Seq(2))
          checkAnswer(s"select id, cast($variantExpr as string) from $tableName order by id")(
            Seq(0, """{"k":"x0"}"""), Seq(1, """{"k":"y1"}"""), Seq(2, """{"k":"y2"}"""))
          val pushed = pushIntoScan.toBoolean
          assert(variantProjectionPushedIntoScan(projection) == pushed,
            s"[$leg] PushVariantIntoScan ${if (pushed) "should have" else "must not have"} rewritten " +
              s"$variantExpr into a projection struct")
        }
      }
    }

    Seq("cow", "mor").foreach { tableType =>
      // On MOR the update of commit 2 lands in a log block; keeping inline compaction off keeps it
      // there, so the reads after the refused DDLs merge a log over the base.
      val props = if (tableType == "mor") Seq("hoodie.compact.inline = 'false'") else Seq.empty

      withVariantTable(s"alter column type beside a top-level variant $tableType", tableType, props = props,
        extraCols = "n int", recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
        def rowsSql(lo: Int, hi: Int, nType: String, kPrefix: String, ts: Long): String =
          s"""select cast(id as int) as id, parse_json(concat('{"k":"$kPrefix', id, '"}')) as v,
             | cast(id as $nType) as n, ${ts}L as ts from range($lo, $hi, 1, 1)""".stripMargin
        withWriteLayout(Forced("k string")) {
          spark.sql(s"insert into $tableName ${rowsSql(0, 3, "int", "x", 1000L)}")
        }
        assertVariantLayout(tablePath, shredded = true, leg)
        // On MOR this is the log block the reads below merge; on COW it rewrites the base file.
        withWriteLayout(Forced("k string")) {
          spark.sql(s"""update $tableName set v = parse_json(concat('{"k":"y', id, '"}')),
                       | n = cast(id as int), ts = 1001 where id >= 1""".stripMargin)
        }
        val before = latestCompletedInstant(tablePath)

        // Widening the sibling: columnEqual refuses it, and the Hive-style CHANGE COLUMN syntax lands
        // on the same command and the same refusal.
        val widening = hudiRefusal("n", "IntegerType", "LongType")
        checkExceptionContain(s"alter table $tableName alter column n type bigint")(widening)
        checkExceptionContain(s"alter table $tableName change column n n bigint")(widening)
        // Re-typing the variant, or the sibling into a variant, meets the same check.
        checkExceptionContain(s"alter table $tableName alter column v type string")(
          hudiRefusal("v", "VariantType", "StringType"))
        checkExceptionContain(s"alter table $tableName alter column n type variant")(
          hudiRefusal("n", "IntegerType", "VariantType"))

        val schema = spark.table(tableName).schema
        assert(schema("n").dataType == IntegerType, s"[$leg] n must stay int, got ${schema("n").dataType}")
        assert(schema("v").dataType.simpleString == "variant",
          s"[$leg] v must stay a variant, got ${schema("v").dataType}")
        assert(latestCompletedInstant(tablePath) == before, s"[$leg] a refused DDL must not commit an instant")

        assertReadsOnBothArms(tableName, leg, "v", "n")

        // The table still takes writes after the refusals.
        withWriteLayout(Forced("k string")) {
          spark.sql(s"insert into $tableName ${rowsSql(3, 5, "int", "z", 1002L)}")
        }
        assertVariantLayout(tablePath, shredded = true, leg)
        checkAnswer(s"select id, variant_get(v, '$$.k', 'string'), n from $tableName order by id")(
          Seq(0, "x0", 0), Seq(1, "y1", 1), Seq(2, "y2", 2), Seq(3, "z3", 3), Seq(4, "z4", 4))
      }

      withNestedOnlyVariantTable(s"alter column type beside a nested variant $tableType", tableType,
        props = props, recordTypes = Seq(HoodieRecordType.SPARK), structMembers = "inner: variant, n: int") {
        (tableName, tablePath, leg) =>
        def rowsSql(lo: Int, hi: Int, nType: String, kPrefix: String, ts: Long): String =
          s"""select cast(id as int) as id,
             | named_struct('inner', parse_json(concat('{"k":"$kPrefix', id, '"}')), 'n', cast(id as $nType)) as s,
             | ${ts}L as ts from range($lo, $hi, 1, 1)""".stripMargin
        withWriteLayout(Forced("k string")) {
          spark.sql(s"insert into $tableName ${rowsSql(0, 3, "int", "x", 1000L)}")
        }
        assertVariantLayout(tablePath, shredded = true, leg, column = "s.inner")
        withWriteLayout(Forced("k string")) {
          spark.sql(s"""update $tableName
                       | set s = named_struct('inner', parse_json(concat('{"k":"y', id, '"}')), 'n', cast(id as int)),
                       | ts = 1001 where id >= 1""".stripMargin)
        }
        val before = latestCompletedInstant(tablePath)

        // Spark refuses a qualified column on a v1 table at analysis, so neither the sibling nor the
        // variant inside `s` can be re-typed, and Hudi's command is never reached.
        val qualifiedRefusal = "does not support ALTER COLUMN with qualified column"
        checkExceptionContain(s"alter table $tableName alter column s.n type bigint")(qualifiedRefusal)
        checkExceptionContain(s"alter table $tableName alter column s.inner type string")(qualifiedRefusal)

        val structType = spark.table(tableName).schema("s").dataType.asInstanceOf[StructType]
        assert(structType("n").dataType == IntegerType, s"[$leg] s.n must stay int, got ${structType("n").dataType}")
        assert(structType("inner").dataType.simpleString == "variant",
          s"[$leg] s.inner must stay a variant, got ${structType("inner").dataType}")
        assert(latestCompletedInstant(tablePath) == before, s"[$leg] a refused DDL must not commit an instant")

        assertReadsOnBothArms(tableName, leg, "s.inner", "s.n")

        withWriteLayout(Forced("k string")) {
          spark.sql(s"insert into $tableName ${rowsSql(3, 5, "int", "z", 1002L)}")
        }
        assertVariantLayout(tablePath, shredded = true, leg, column = "s.inner")
        checkAnswer(s"select id, variant_get(s.inner, '$$.k', 'string'), s.n from $tableName order by id")(
          Seq(0, "x0", 0), Seq(1, "y1", 1), Seq(2, "y2", 2), Seq(3, "z3", 3), Seq(4, "z4", 4))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // F. Nested variant
  // -----------------------------------------------------------------------------------------------

  test("Row-writer forced shredding of a nested variant reads back and merges") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Both forced hooks shred a NESTED variant - the row writer's and, since the #19689 fix, the
    // AVRO write support's - so this leg is about the row-writer seed and what the merge below
    // does to it; #18961's inference never shreds nested columns either way.
    withNestedVariantTable("nested forced shredding") { (tableName, tablePath, leg) =>
      val files = listDataParquetFiles(tablePath)
      assert(files.size == 1, s"[$leg] expected one base file, got $files")
      assertVariantLayout(tablePath, shredded = true, leg, column = "s.inner")
      val innerGroup = variantGroupOf(files.head, "s.inner")
      assert(getFieldAsGroup(innerGroup, "typed_value").containsField("k"),
        s"[$leg] nested typed_value should carry k:\n$innerGroup")

      // One read, whatever spark.sql.parquet.enableVectorizedReader says: supportBatch vetoes
      // batch reads for a variant at any depth before that conf is consulted, and section F2 pins
      // that decision directly.
      checkAnswer(s"select id, cast(s.inner as string) from $tableName")(
        Seq(1, """{"k":"x1"}""")
      )

      // A plain insert bin-packs into the same file group: the small-file merge must read the
      // nested-shredded base back (nested reconstruction on the AVRO record type leg).
      withWriteLayout(Forced("k string")) {
        spark.sql(s"""insert into $tableName values (2, named_struct('inner', parse_json('{"k":"x2"}')), 1000)""")
      }
      assertSingleFileGroup(tablePath, leg)
      // The merge rewrote the whole file group under the INCOMING layout, so the layout below is
      // the record writer's, not the row writer's seed. On the AVRO leg that write goes through
      // HoodieAvroWriteSupport, whose forced hook now reaches the nested member; before the #19689
      // fix it silently rewrote s.inner unshredded and nothing here noticed. It pins the
      // small-file MERGE handle's write, while the record-writer test below pins a fresh INSERT
      // handle, so the two are not interchangeable.
      assertVariantLayout(tablePath, shredded = true, leg, column = "s.inner")
      checkAnswer(s"select id, cast(s.inner as string) from $tableName order by id")(
        Seq(1, """{"k":"x1"}"""),
        Seq(2, """{"k":"x2"}""")
      )
    }
  }

  test("Both record types force-shred a nested variant through the record writer") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // A plain insert, so the write goes through the record writers rather than the row writer: the
    // AVRO leg is HoodieAvroWriteSupport end to end, the SPARK leg HoodieRowParquetWriteSupport,
    // and the #19689 fix is what made their forced hooks agree. The DDL reaches a variant that is
    // a record MEMBER at any depth - s.inner, and the inner of the struct element of items - but
    // never one that is directly a collection element, which is why arr stays unshredded on both
    // paths.
    withVariantTable("record-writer nested forced shredding", "cow",
      extraCols = "s struct<inner: variant>, items array<struct<inner: variant>>, arr array<variant>") {
      (tableName, tablePath, leg) =>
      withWriteLayout(Forced("k string")) {
        spark.sql(
          s"""insert into $tableName values (1, parse_json('{"k":"top"}'),
             | named_struct('inner', parse_json('{"k":"nested"}')),
             | array(named_struct('inner', parse_json('{"k":"element"}'))),
             | array(parse_json('{"k":"bare"}')), 1000)""".stripMargin)
      }

      val files = listDataParquetFiles(tablePath)
      assert(files.size == 1, s"[$leg] expected one base file, got $files")
      Seq("s.inner", "items.inner").foreach { column =>
        assertVariantLayout(tablePath, shredded = true, leg, column = column)
        val group = variantGroupOf(files.head, column)
        assert(getFieldAsGroup(group, "typed_value").containsField("k"),
          s"[$leg] typed_value of $column should carry k:\n$group")
      }
      assertVariantLayout(tablePath, shredded = false, leg, column = "arr")

      checkAnswer(s"select id, cast(v as string), cast(s.inner as string), " +
        s"cast(items[0].inner as string), cast(arr[0] as string) from $tableName")(
        Seq(1, """{"k":"top"}""", """{"k":"nested"}""", """{"k":"element"}""", """{"k":"bare"}""")
      )
    }
  }

  test("MOR merge, compaction and clustering carry a nested-shredded base through the internal reader") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The nested variant is the ONLY variant in the table, so no top-level rewrite carries it (see
    // withNestedOnlyVariantTable): every read below has to resolve s.inner on its own - through the
    // nested projection struct PushVariantIntoScan pushes into the scan for the user queries, and
    // natively for the internal reads that have no catalyst schema (compaction, clustering, the
    // legacy RDD) - which is what makes these paths say anything about nested shredding at all.
    // The projected arm crashed the JVM before #19775 (the projection was applied at the top level
    // only, so the merged row still held a raw variant where the plan read a struct).
    val mergedRows = Seq(
      Seq(1, """{"k":"n1"}"""), Seq(2, """{"k":"n2b"}"""), Seq(3, """{"k":"n3"}"""))
    val finalRows = Seq(
      Seq(1, """{"k":"n1"}"""), Seq(2, """{"k":"n2b"}"""), Seq(3, """{"k":"n3c"}"""))

    Seq(true, false).foreach { rowWriter =>
      // No INMEMORY index: the first insert creates a base file, the updates go to log files.
      withNestedOnlyVariantTable(s"mor nested rowWriter=$rowWriter", "mor",
        props = Seq("hoodie.compact.inline = 'false'"),
        recordTypes = clusteringRecordTypes(rowWriter)) { (tableName, tablePath, leg) =>
        val snapshotQuery = s"select id, cast(s.inner as string) from $tableName order by id"
        val readOptimizedQuery = s"select id, cast(s.inner as string) from " +
          s"hudi_query('$tableName', 'read_optimized') order by id"

        withWriteLayout(Forced("k string")) {
          spark.sql(s"insert into $tableName values " +
            """(1, named_struct('inner', parse_json('{"k":"n1"}')), 1000), """ +
            """(2, named_struct('inner', parse_json('{"k":"n2"}')), 1000), """ +
            """(3, named_struct('inner', parse_json('{"k":"n3"}')), 1000)""")
        }
        val baseFiles = listDataParquetFiles(tablePath)
        assert(baseFiles.size == 1, s"[$leg] expected one base file, got $baseFiles")
        assertVariantLayout(tablePath, shredded = true, leg, column = "s.inner")
        val innerGroup = variantGroupOf(baseFiles.head, "s.inner")
        assert(getFieldAsGroup(innerGroup, "typed_value").containsField("k"),
          s"[$leg] nested typed_value should carry k:\n$innerGroup")

        // A nested-shredded native log on top of the nested-shredded base.
        withWriteLayout(Forced("k string")) {
          spark.sql(s"update $tableName set " +
            """s = named_struct('inner', parse_json('{"k":"n2b"}')), ts = 1001 where id = 2""")
        }
        assert(listDataParquetFiles(tablePath).exists(_.endsWith(".log.parquet")),
          s"[$leg] the update should have written a native parquet log file")

        // The conf only says what the reader MAY do - supportBatch vetoes vectorization for a
        // variant at any depth (pinned in F2) - so the sweep is the control if that guard is ever
        // narrowed back to top-level columns.
        Seq("true", "false").foreach { vectorizedReader =>
          withSQLConf("spark.sql.parquet.enableVectorizedReader" -> vectorizedReader) {
            checkAnswer(snapshotQuery)(mergedRows: _*)
          }
        }

        // Not swept here: hoodie.file.group.reader.enabled=false, which no longer routes a batch
        // read anywhere (only the streaming sources consult it). The legacy RDD path over a
        // nested-shredded base - HoodieMergeOnReadRDDV2, whose shouldRerouteVariantSplit stays
        // false without a top-level variant - is pinned by TestStreamingSource's nested-only
        // legacy leg (the leg with a top-level variant beside it is re-routed to the file-group
        // reader instead).

        // Read-optimized serves the base file alone: id 2 is still the pre-update value.
        checkAnswer(readOptimizedQuery)(
          Seq(1, """{"k":"n1"}"""), Seq(2, """{"k":"n2"}"""), Seq(3, """{"k":"n3"}"""))

        // Compaction merges the nested-shredded log onto the nested-shredded base and re-derives
        // the layout from the forced DDL. On the AVRO record type that write goes through
        // HoodieAvroWriteSupport, whose nested forced hook is #19689's parity fix.
        withWriteLayout(Forced("k string")) {
          runCompaction(tableName)
        }
        assertCompactionCount(tablePath, 1, leg)
        assertNestedBaseLayout(tablePath, latestCompletedInstant(tablePath), shredded = true, leg)
        checkAnswer(snapshotQuery)(mergedRows: _*)

        // Unshredded round: the update and the compaction both run with shredding off, so
        // typed_value has to be stripped at depth on the way out.
        withWriteLayout(Unshredded) {
          spark.sql(s"update $tableName set " +
            """s = named_struct('inner', parse_json('{"k":"n3c"}')), ts = 1002 where id = 3""")
          runCompaction(tableName)
        }
        assertCompactionCount(tablePath, 2, leg)
        assertNestedBaseLayout(tablePath, latestCompletedInstant(tablePath), shredded = false, leg)
        checkAnswer(snapshotQuery)(finalRows: _*)

        // Clustering re-derives the nested layout from the forced DDL over that unshredded input:
        // the row-writer path when rowWriter is true, the record writers otherwise.
        withWriteLayout(Forced("k string")) {
          runClustering(tableName, rowWriter)
        }
        val clusteringInstant = completedClusteringInstant(tablePath, leg)
        assertNestedBaseLayout(tablePath, clusteringInstant, shredded = true, leg)
        checkAnswer(snapshotQuery)(finalRows: _*)
        checkAnswer(readOptimizedQuery)(finalRows: _*)
      }
    }
  }

  test("CDC images carry a nested-shredded variant") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The nested twin of TestVariantDataType's CDC test. OP_KEY_ONLY reconstructs both images by
    // reading the file slices; DATA_BEFORE_AFTER (the default) reads the update images from the cdc
    // log instead. The insert leg takes BASE_FILE_INSERT in both modes, which reads the new base
    // file directly rather than through the reader context.
    Seq("OP_KEY_ONLY", "DATA_BEFORE_AFTER").foreach { loggingMode =>
      // SPARK pinned: a cdc-enabled table always writes through FileGroupReaderBasedMergeHandle and
      // the merger's record type picks that handle's reader context; AVRO would route the update's
      // base-file read through HoodieAvroParquetReader, the separate defect tracked as #19567.
      withNestedOnlyVariantTable(s"cdc nested $loggingMode", "cow", props = Seq(
        "'hoodie.table.cdc.enabled' = 'true'",
        s"'hoodie.table.cdc.supplemental.logging.mode' = '$loggingMode'",
        "hoodie.index.type = 'INMEMORY'"),
        recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
        withWriteLayout(Forced("k string")) {
          spark.sql(s"insert into $tableName values " +
            """(1, named_struct('inner', parse_json('{"k":"c1"}')), 1000)""")
        }
        assertVariantLayout(tablePath, shredded = true, leg, column = "s.inner")

        withWriteLayout(Forced("k string")) {
          spark.sql(s"update $tableName set " +
            """s = named_struct('inner', parse_json('{"k":"c2"}')), ts = 1001 where id = 1""")
        }
        // Layout flip: the second update rewrites the file unshredded, so the images below span
        // both physical slots.
        withWriteLayout(Unshredded) {
          spark.sql(s"update $tableName set " +
            """s = named_struct('inner', parse_json('{"k":"c3"}')), ts = 1002 where id = 1""")
        }
        assertNestedBaseLayout(tablePath, latestCompletedInstant(tablePath), shredded = false, leg)

        val cdc = spark.sql(s"select op, get_json_object(before, '$$.s.inner.k') as before_k, " +
          s"get_json_object(after, '$$.s.inner.k') as after_k " +
          s"from hudi_table_changes('$tableName', 'cdc', 'earliest')")
        val insertRows = cdc.where("op = 'i'").collect()
        assert(insertRows.length == 1, s"[$leg] expected exactly one insert cdc row")
        assert(insertRows(0).getString(2) == "c1",
          s"[$leg] insert after-image lost the nested variant payload: ${insertRows(0)}")

        val updateRows = cdc.where("op = 'u'").orderBy("after_k").collect()
        assert(updateRows.length == 2, s"[$leg] expected two update cdc rows")
        assert(updateRows(0).getString(1) == "c1" && updateRows(0).getString(2) == "c2",
          s"[$leg] first update images lost the nested variant payload: ${updateRows(0)}")
        assert(updateRows(1).getString(1) == "c2" && updateRows(1).getString(2) == "c3",
          s"[$leg] second (layout-flipped) update images lost the nested variant payload: ${updateRows(1)}")
      }
    }
  }

  test("variant_get projections and filters resolve a nested-shredded variant") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The nested twin of the mixed-layout variant_get test above; SPARK pinned for the same reason.
    // pushVariantIntoScan is swept because the two arms reach the file differently: on, Spark
    // rewrites the s.inner struct path into its own projection struct and pushes it into the scan;
    // off, the whole variant is read and variant_get evaluates on top of it.
    def nestedRowsSql(lo: Int, hi: Int): String =
      s"""select cast(id as int) as id,
         | named_struct('inner', parse_json(concat('{"k":"x', id, '"}'))) as s,
         | 1000L as ts from range($lo, $hi, 1, 1)""".stripMargin

    Seq("true", "false").foreach { pushIntoScan =>
      withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
        withNestedOnlyVariantTable(s"nested pushVariantIntoScan=$pushIntoScan", "cow",
          props = Seq(NEW_FILE_GROUP_PER_COMMIT), recordTypes = Seq(HoodieRecordType.SPARK)) {
          (tableName, tablePath, leg) =>
          withWriteLayout(Forced("k string")) {
            spark.sql(s"insert into $tableName ${nestedRowsSql(0, 5)}")
          }
          val shreddedInstant = latestCompletedInstant(tablePath)
          withWriteLayout(Unshredded) {
            spark.sql(s"insert into $tableName ${nestedRowsSql(5, 10)}")
          }
          val unshreddedInstant = latestCompletedInstant(tablePath)
          // One file per commit (small.file.limit = 0) and one layout each, so $.k is typed in the
          // first file and residual in the second: both slots answer the queries below.
          assertNestedBaseLayout(tablePath, shreddedInstant, shredded = true, leg)
          assertNestedBaseLayout(tablePath, unshreddedInstant, shredded = false, leg)

          checkAnswer(s"select id, variant_get(s.inner, '$$.k', 'string') from $tableName order by id")(
            (0 until 10).map(id => Seq(id, s"x$id")): _*)
          // A filter served out of the residual file, and one out of the typed file.
          checkAnswer(s"select id from $tableName where variant_get(s.inner, '$$.k', 'string') = 'x7'")(
            Seq(7))
          checkAnswer(s"select id from $tableName where variant_get(s.inner, '$$.k', 'string') = 'x2'")(
            Seq(2))
          checkAnswer(s"select count(*) from $tableName " +
            s"where try_variant_get(s.inner, '$$.missing', 'string') is null")(Seq(10))
          checkAnswer(s"select count(*) from $tableName where s.inner is null")(Seq(0))
          checkAnswer(s"select id, cast(s.inner as string) from $tableName order by id")(
            (0 until 10).map(id => Seq(id, s"""{"k":"x$id"}""")): _*)
          // Both arms expect the very same rows, so this is what tells them apart: whether the
          // rule actually rewrote s.inner into a projection struct inside the scan.
          val pushed = pushIntoScan.toBoolean
          val verdict = if (pushed) "should have" else "must not have"
          assert(variantProjectionPushedIntoScan(
            s"select id, variant_get(s.inner, '$$.k', 'string') from $tableName") == pushed,
            s"[$leg] PushVariantIntoScan $verdict rewritten s.inner into a projection struct")
          // The nested twin of the top-level pin: the member filter sits one struct further down
          // and is dropped the same way; IsNotNull(s.inner) is itself a nested filter on a group,
          // which ParquetFilters does not serve either.
          val filtered = s"select id from $tableName where variant_get(s.inner, '$$.k', 'string') = 'x7'"
          val expectedFilters = if (pushed) "[IsNotNull(s.inner), EqualTo(s.inner.`0`,x7)]" else "[IsNotNull(s.inner)]"
          assert(scanPushedFilters(filtered) == expectedFilters, s"[$leg] PushedFilters of the scan of: $filtered")
        }
      }
    }

    // MOR: a nested-shredded base under an unshredded log update, so the merged read has to serve
    // ids 0-2 from the base file and ids 3-4 from the log. Before #19775 the pushIntoScan=true arms
    // here crashed the JVM (SIGSEGV/SIGBUS inside an unsafe copy stub, or a java.lang.InternalError
    // about a fault in a recent unsafe memory access): the internal reader applied the
    // PushVariantIntoScan projection to TOP-LEVEL fields only, so the merged row still held a raw
    // VariantVal at s.inner while the plan read that memory as the projected struct s.inner.0.
    def seedNestedMor(tableName: String, tablePath: String, leg: String): Unit = {
      withWriteLayout(Forced("k string")) {
        spark.sql(s"insert into $tableName ${nestedRowsSql(0, 5)}")
      }
      assertNestedBaseLayout(tablePath, latestCompletedInstant(tablePath), shredded = true, leg)
      // id 4's variant is nulled out on the way through the log: before #19775 the avro-path
      // projector emitted a non-null struct of nulls for it rather than a NULL struct, which is
      // what the `s.inner is null` assertion below catches.
      withWriteLayout(Unshredded) {
        spark.sql(s"update $tableName set " +
          """s = named_struct('inner', parse_json(case when id = 4 then cast(null as string) """ +
          """else concat('{"k":"y', id, '"}') end)), ts = 1001 """ +
          "where id >= 3")
      }
    }
    def assertNestedMorReads(tableName: String, leg: String, pushed: Boolean): Unit = {
      // ids 0-2 come off the base file, id 3 off the log, and id 4's variant is the log's NULL.
      def merged(id: Int): String = if (id < 3) s"x$id" else if (id == 3) "y3" else null
      def mergedJson(id: Int): String = Option(merged(id)).map(k => s"""{"k":"$k"}""").orNull
      checkAnswer(s"select id, variant_get(s.inner, '$$.k', 'string') from $tableName order by id")(
        (0 until 5).map(id => Seq(id, merged(id))): _*)
      // A filter served out of the log row, then one out of the base row.
      checkAnswer(s"select id from $tableName where variant_get(s.inner, '$$.k', 'string') = 'y3'")(
        Seq(3))
      checkAnswer(s"select id from $tableName where variant_get(s.inner, '$$.k', 'string') = 'x1'")(
        Seq(1))
      checkAnswer(s"select id, cast(s.inner as string) from $tableName order by id")(
        (0 until 5).map(id => Seq(id, mergedJson(id))): _*)
      // PushVariantIntoScan rewrites `s.inner is null` onto the projection struct itself, so a
      // null variant projected as a struct OF nulls rather than a NULL struct made this row
      // disappear: the avro-block leg with the rule on is the one that failed before the fix.
      checkAnswer(s"select id from $tableName where s.inner is null")(Seq(4))
      checkAnswer(s"select count(*) from $tableName where s.inner is not null")(Seq(4))
      // The whole struct: no extraction, so nothing is rewritten even with pushVariantIntoScan on,
      // and the merge is read through a plain native VariantType at depth. `s` itself is never
      // null - only its `inner` member is, and only for id 4 - and the payload has to be the
      // merged one, not a stale or nulled-out variant (VariantVal.toString is its JSON).
      val wholeStruct = spark.sql(s"select id, s from $tableName order by id").collect()
      assert(wholeStruct.length == 5, s"[$leg] whole-struct read should return 5 rows")
      wholeStruct.foreach { row =>
        val id = row.getInt(0)
        assert(!row.isNullAt(1), s"[$leg] whole-struct read nulled out s for id $id")
        val inner = row.getStruct(1).getAs[Any]("inner")
        assert(Option(inner).map(_.toString).orNull == mergedJson(id),
          s"[$leg] whole-struct read of s.inner for id $id should be ${mergedJson(id)}, got $inner")
      }
      // Both arms expect the very same rows; only the plan tells them apart.
      val verdict = if (pushed) "should have" else "must not have"
      assert(variantProjectionPushedIntoScan(
        s"select id, variant_get(s.inner, '$$.k', 'string') from $tableName") == pushed,
        s"[$leg] PushVariantIntoScan $verdict rewritten s.inner into a projection struct")
    }

    Seq("true", "false").foreach { pushIntoScan =>
      withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
        // Parquet log files: the log block is read by HoodieSparkParquetReader.getUnsafeRowIterator
        // with the projected struct threaded into the requested schema.
        withNestedOnlyVariantTable(s"nested mor pushVariantIntoScan=$pushIntoScan", "mor",
          props = Seq("hoodie.compact.inline = 'false'"), recordTypes = Seq(HoodieRecordType.SPARK)) {
          (tableName, tablePath, leg) =>
          seedNestedMor(tableName, tablePath, leg)
          assert(listDataParquetFiles(tablePath).exists(_.endsWith(".log.parquet")),
            s"[$leg] the update should have written a native parquet log file")
          assertNestedMorReads(tableName, leg, pushIntoScan.toBoolean)
        }

        // Avro data blocks: the other projection site, HoodieReaderContext.projectLogBlockRecords.
        // On the current table version the append handle writes native parquet log files whatever
        // the block format says, so this leg only exists on a pre-native table version.
        withNestedOnlyVariantTable(s"nested mor avro blocks pushVariantIntoScan=$pushIntoScan", "mor",
          props = Seq("hoodie.compact.inline = 'false'",
            "hoodie.write.table.version = '9'",
            "hoodie.logfile.data.block.format = 'avro'"),
          recordTypes = Seq(HoodieRecordType.AVRO)) { (tableName, tablePath, leg) =>
          seedNestedMor(tableName, tablePath, leg)
          val blockTypes = listLogBlockTypes(tablePath)
          assert(blockTypes.contains(HoodieLogBlockType.AVRO_DATA_BLOCK),
            s"[$leg] expected an avro data block in the log files, found: $blockTypes")
          assert(!blockTypes.contains(HoodieLogBlockType.PARQUET_DATA_BLOCK),
            s"[$leg] this leg must not write parquet data blocks, found: $blockTypes")
          assertNestedMorReads(tableName, leg, pushIntoScan.toBoolean)
        }
      }
    }
  }

  test("Implicit widening of a top-level sibling keeps the variant projection") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The nested leg below needs the struct walk in SparkSchemaTransformUtils.addMissingFields: a
    // type change on one member of `s` makes the whole struct an implicit type change, so every
    // member is reconciled. A TOP-LEVEL variant beside a widened top-level column takes a
    // different path: buildImplicitSchemaChangeInfo reconciles per top-level column, `v` requested
    // as the PushVariantIntoScan projection struct is declared equal to the file's VariantType and
    // never walked, and only `n` gets a type-change Cast. Expected to pass, but nothing pinned it.
    // This leg pins it on COW (base files only) and on MOR, where the widened rows also arrive
    // through log blocks and the file-group reader merges rows from an int base file, an int log
    // block and a bigint log block.
    def rowsSql(lo: Int, hi: Int, nType: String, kPrefix: String, ts: Long): String =
      s"""select cast(id as int) as id,
         | parse_json(concat('{"k":"$kPrefix', id, '"}')) as v,
         | cast(id as $nType) as n,
         | ${ts}L as ts from range($lo, $hi, 1, 1)""".stripMargin

    def runLeg(label: String, tableType: String, recordType: HoodieRecordType, tableProps: Seq[String],
               writeOptions: Seq[(String, String)], widenFrom: Int,
               assertLogs: (String, String) => Unit): Unit = {
      Seq("true", "false").foreach { pushIntoScan =>
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
          withVariantTable(s"$label pushVariantIntoScan=$pushIntoScan", tableType, props = tableProps,
            extraCols = "n int", recordTypes = Seq(recordType)) { (tableName, tablePath, leg) =>
            // Commit 1: the int base file.
            withWriteLayout(Forced("k string")) {
              spark.sql(s"insert into $tableName ${rowsSql(0, 3, "int", "x", 1000L)}")
            }
            assertVariantLayout(tablePath, shredded = true, leg)

            // Commit 2, still int (a SQL update coerces to the table schema): the int log block on
            // MOR, a rewrite of the base file on COW.
            withWriteLayout(Forced("k string")) {
              spark.sql(s"update $tableName set " +
                """v = parse_json(concat('{"k":"y', id, '"}')), n = cast(id as int), ts = 1001 """ +
                "where id >= 1")
            }

            // Commit 3, the widening, through the DataFrame API like the nested leg: a SQL write
            // coerces to the table schema, a DataFrame whose n is bigint evolves it in place. On
            // COW the upsert carries only NEW keys (widenFrom = 3): an upsert of an existing key
            // would rewrite the int file group as bigint and lose the int arm. On MOR it also
            // carries id 2 (widenFrom = 2), which lands as a bigint log block on the int file
            // group. The new keys open a second file group with a bigint base file because the
            // small-file limit is 0. Every knob is an explicit option: df.write collects
            // spark.hoodie.* only and drops bare hoodie.* session confs, so neither
            // withWriteLayout, withRecordType's merger and block-format confs nor the
            // tblproperties reach it.
            var writer = spark.sql(rowsSql(widenFrom, 6, "bigint", "z", 1002L)).write.format("hudi")
              .options(layoutConfs(Forced("k string")).toMap)
              .option("hoodie.table.name", tableName)
              .option("hoodie.datasource.write.recordkey.field", "id")
              .option("hoodie.datasource.write.precombine.field", "ts")
              .option("hoodie.datasource.write.operation", "upsert")
              .option("hoodie.datasource.write.table.type",
                if (tableType == "cow") "COPY_ON_WRITE" else "MERGE_ON_READ")
              .option("hoodie.parquet.small.file.limit", "0")
              .option("hoodie.compact.inline", "false")
            writeOptions.foreach { case (key, value) => writer = writer.option(key, value) }
            writer.mode(SaveMode.Append).save(tablePath)

            // Every parquet file, base versions and parquet logs alike, is shredded under the
            // forced layout. COW keeps older base-file versions of the first group, so the file
            // groups are counted by file id, not by file.
            assertVariantLayout(tablePath, shredded = true, leg)
            val fileGroups = listDataParquetFiles(tablePath).map(new HadoopPath(_).getName)
              .filter(FSUtils.isBaseFile(_)).map(FSUtils.getFileId(_)).distinct
            assert(fileGroups.size == 2, s"[$leg] expected the int and the bigint file group, got $fileGroups")
            assertLogs(tablePath, leg)

            // Same reason as the nested leg: the SQL catalog keeps reporting n as int, so the
            // reads go through a path-based view that sees the widened table schema.
            val widenedView = s"${tableName}_widened"
            spark.read.format("hudi").load(tablePath).createOrReplaceTempView(widenedView)
            val widenedN = spark.table(widenedView).schema("n").dataType
            assert(widenedN == LongType,
              s"[$leg] the DataFrame write should have widened n to bigint, got $widenedN")

            // id 0 from the int base file, ids 1 to widenFrom-1 from the update, the rest from the
            // bigint write.
            def expectedK(id: Int): String = if (id == 0) "x0" else if (id < widenFrom) s"y$id" else s"z$id"
            checkAnswer(s"select id, variant_get(v, '$$.k', 'string'), n from $widenedView order by id")(
              (0 until 6).map(id => Seq(id, expectedK(id), id.toLong)): _*)
            // One filter per slot: the int base, the update, id 2 (the update on COW, the bigint
            // log block on MOR) and the bigint base file.
            checkAnswer(s"select id from $widenedView where variant_get(v, '$$.k', 'string') = 'x0'")(Seq(0))
            checkAnswer(s"select id from $widenedView where variant_get(v, '$$.k', 'string') = 'y1'")(Seq(1))
            checkAnswer(s"select id from $widenedView " +
              s"where variant_get(v, '$$.k', 'string') = '${expectedK(2)}'")(Seq(2))
            checkAnswer(s"select id from $widenedView where variant_get(v, '$$.k', 'string') = 'z4'")(Seq(4))
            checkAnswer(s"select id from $widenedView where n >= 3 order by id")(Seq(3), Seq(4), Seq(5))
            checkAnswer(s"select id, cast(v as string) from $widenedView order by id")(
              (0 until 6).map(id => Seq(id, s"""{"k":"${expectedK(id)}"}""")): _*)
            // Both arms expect the very same rows; only the plan tells them apart.
            val pushed = pushIntoScan.toBoolean
            val verdict = if (pushed) "should have" else "must not have"
            assert(variantProjectionPushedIntoScan(
              s"select id, variant_get(v, '$$.k', 'string'), n from $widenedView") == pushed,
              s"[$leg] PushVariantIntoScan $verdict rewritten v into a projection struct")
            spark.catalog.dropTempView(widenedView)
          }
        }
      }
    }

    // COW, SPARK records: base files only, the int file group and the bigint one.
    runLeg("cow top-level widening", "cow", HoodieRecordType.SPARK, Seq.empty,
      Seq("hoodie.write.record.merge.impl.classes" -> classOf[DefaultSparkRecordMerger].getName),
      widenFrom = 3, assertLogs = (_, _) => ())
    // COW, AVRO records: the same two file groups written and merged through the avro record path.
    runLeg("cow top-level widening, avro records", "cow", HoodieRecordType.AVRO, Seq.empty,
      Seq("hoodie.write.record.merge.impl.classes" -> classOf[HoodieAvroRecordMerger].getName),
      widenFrom = 3, assertLogs = (_, _) => ())
    // MOR, SPARK records on the current table version: native parquet log files. The two data
    // blocks are the update (int, coerced to the table schema) and the upsert (bigint).
    runLeg("mor top-level widening, parquet log blocks", "mor", HoodieRecordType.SPARK,
      Seq("hoodie.compact.inline = 'false'"),
      Seq("hoodie.write.record.merge.impl.classes" -> classOf[DefaultSparkRecordMerger].getName),
      widenFrom = 2, assertLogs = { (tablePath, leg) =>
        val blockTypes = listLogBlockTypes(tablePath)
        assert(blockTypes.count(_ == HoodieLogBlockType.PARQUET_DATA_BLOCK) == 2,
          s"[$leg] expected the update's int block and the upsert's bigint block as parquet data blocks, " +
            s"found: $blockTypes")
      })
    // MOR, avro data blocks: mirrors the nested MOR avro leg (table version 9 is the only way to
    // get avro blocks). The DataFrame write pins hoodie.write.table.version too, because
    // hoodie.write.auto.upgrade defaults to true and a default write config would upgrade the
    // table and switch it to native parquet logs.
    runLeg("mor top-level widening, avro data blocks", "mor", HoodieRecordType.AVRO,
      Seq("hoodie.compact.inline = 'false'",
        "hoodie.write.table.version = '9'",
        "hoodie.logfile.data.block.format = 'avro'"),
      Seq("hoodie.write.record.merge.impl.classes" -> classOf[HoodieAvroRecordMerger].getName,
        "hoodie.logfile.data.block.format" -> "avro",
        "hoodie.write.table.version" -> "9"),
      widenFrom = 2, assertLogs = { (tablePath, leg) =>
        val blockTypes = listLogBlockTypes(tablePath)
        assert(blockTypes.count(_ == HoodieLogBlockType.AVRO_DATA_BLOCK) == 2,
          s"[$leg] expected two avro data blocks, found: $blockTypes")
        assert(!blockTypes.contains(HoodieLogBlockType.PARQUET_DATA_BLOCK),
          s"[$leg] this leg must not write parquet data blocks, found: $blockTypes")
      })
  }

  test("Implicit widening of a sibling keeps the nested variant projection") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // A file written with s.n as int under a table that has since widened s.n to long makes `s`
    // an implicit type change on that file, so every member of `s` is reconciled by
    // SparkSchemaTransformUtils.addMissingFields. Before #19775 that walk handed the reader the
    // file's VariantType at s.inner instead of the PushVariantIntoScan projection struct, and
    // the widening Cast then cast the variant value to the projected struct: nulls.
    withSQLConf("spark.sql.variant.pushVariantIntoScan" -> "true") {
      withNestedOnlyVariantTable("implicit widening beside a nested variant", "cow",
        props = Seq(NEW_FILE_GROUP_PER_COMMIT), recordTypes = Seq(HoodieRecordType.SPARK),
        structMembers = "inner: variant, n: int") { (tableName, tablePath, leg) =>
        def rowsSql(lo: Int, hi: Int, nType: String): String =
          s"""select cast(id as int) as id,
             | named_struct('inner', parse_json(concat('{"k":"x', id, '"}')),
             |   'n', cast(id as $nType)) as s,
             | 1000L as ts from range($lo, $hi, 1, 1)""".stripMargin
        withWriteLayout(Forced("k string")) {
          spark.sql(s"insert into $tableName ${rowsSql(0, 3, "int")}")
        }
        val intInstant = latestCompletedInstant(tablePath)
        assertNestedBaseLayout(tablePath, intInstant, shredded = true, leg)

        // The widening goes through the DataFrame API: a SQL insert coerces to the table schema,
        // while a DataFrame whose s.n is bigint evolves the table schema in place. Every knob the
        // write needs is an explicit option here - the write path collects spark.hoodie.* only and
        // drops bare hoodie.* session confs, so neither withWriteLayout nor the small-file
        // tblproperty of NEW_FILE_GROUP_PER_COMMIT reaches a df.write (see layoutConfs).
        spark.sql(rowsSql(3, 6, "bigint")).write.format("hudi")
          .options(layoutConfs(Forced("k string")).toMap)
          .option("hoodie.table.name", tableName)
          .option("hoodie.datasource.write.recordkey.field", "id")
          .option("hoodie.datasource.write.precombine.field", "ts")
          .option("hoodie.datasource.write.operation", "insert")
          .option("hoodie.parquet.small.file.limit", "0")
          .mode(SaveMode.Append)
          .save(tablePath)
        // The widening lands in the commit schema (a path-based relation reads s.n back as bigint)
        // while the SQL catalog's view of the table keeps reporting it as int, so the reads go
        // through a path-based view: that is the reader that sees the widened table schema over
        // the int file, which is what makes `s` an implicit type change there.
        val widenedView = s"${tableName}_widened"
        spark.read.format("hudi").load(tablePath).createOrReplaceTempView(widenedView)
        val widenedN = spark.table(widenedView).schema("s").dataType.asInstanceOf[StructType]("n").dataType
        assert(widenedN == LongType,
          s"[$leg] the DataFrame write should have widened s.n to bigint, got $widenedN")

        checkAnswer(s"select id, variant_get(s.inner, '$$.k', 'string'), s.n from $widenedView order by id")(
          (0 until 6).map(id => Seq(id, s"x$id", id.toLong)): _*)
        // One filter served out of the int file and one out of the bigint file.
        checkAnswer(s"select id from $widenedView where variant_get(s.inner, '$$.k', 'string') = 'x1'")(Seq(1))
        checkAnswer(s"select id from $widenedView where variant_get(s.inner, '$$.k', 'string') = 'x4'")(Seq(4))
        assert(variantProjectionPushedIntoScan(
          s"select id, variant_get(s.inner, '$$.k', 'string'), s.n from $widenedView"),
          s"[$leg] the projection must still be pushed into the scan")
      }
    }
  }

  test("Implicit widening of a sibling keeps the nested variant projection through MOR log blocks") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The MOR twin of the COW leg above, which pins the base-file arm of the addMissingFields fix.
    // Here the file-group reader merges rows from base files and log blocks, and each source
    // reconciles its own file schema against the widened requested schema: base parquet and
    // parquet log blocks through the parquet reader's implicit type-change path, avro data blocks
    // through Avro schema resolution followed by the avro-path variant projector. The merge needs
    // one row shape out of all of them - with pushVariantIntoScan on, the projection struct at
    // s.inner next to a long s.n - which is where #19775's crashes lived. So the slots below span
    // an int base file, an int log block, a bigint log block and a bigint base file, and every
    // read has to find the variant payload of each.
    def rowsSql(lo: Int, hi: Int, nType: String, kPrefix: String, ts: Long): String =
      s"""select cast(id as int) as id,
         | named_struct('inner', parse_json(concat('{"k":"$kPrefix', id, '"}')),
         |   'n', cast(id as $nType)) as s,
         | ${ts}L as ts from range($lo, $hi, 1, 1)""".stripMargin
    // id 0 is served by the int base file, id 1 by the int log block, id 2 by the bigint log
    // block, and ids 3-4 by the bigint base file.
    def expectedK(id: Int): String = if (id == 0) "x0" else if (id == 1) "y1" else s"z$id"
    def nTypeOf(schema: HoodieSchema): HoodieSchemaType =
      schema.getField("s").get.schema().getNonNullType.getField("n").get.schema().getNonNullType.getType

    def runLeg(label: String,
               recordType: HoodieRecordType,
               tableProps: Seq[String],
               writeOptions: Seq[(String, String)],
               assertLogs: (String, String) => Unit): Unit = {
      Seq("true", "false").foreach { pushIntoScan =>
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
          withNestedOnlyVariantTable(s"$label pushVariantIntoScan=$pushIntoScan", "mor",
            props = Seq("hoodie.compact.inline = 'false'") ++ tableProps,
            recordTypes = Seq(recordType), structMembers = "inner: variant, n: int") {
            (tableName, tablePath, leg) =>
            withWriteLayout(Forced("k string")) {
              spark.sql(s"insert into $tableName ${rowsSql(0, 3, "int", "x", 1000L)}")
            }
            val intInstant = latestCompletedInstant(tablePath)
            assertNestedBaseLayout(tablePath, intInstant, shredded = true, leg)

            // A log block written BEFORE the widening: a SQL update coerces to the table schema,
            // so s.n is still int in it.
            withWriteLayout(Unshredded) {
              spark.sql(s"update $tableName set " +
                """s = named_struct('inner', parse_json(concat('{"k":"y', id, '"}')), """ +
                "'n', cast(id as int)), ts = 1001 where id >= 1")
            }

            // The widening goes through the DataFrame API, as in the COW leg: a SQL insert would
            // coerce to int. Every knob the write needs is an explicit option - the write path
            // collects spark.hoodie.* only and drops bare hoodie.* session confs, so neither
            // withWriteLayout, nor the merger and block-format confs withRecordType sets, nor the
            // tblproperties reach a df.write. id 2 is an existing key and lands in a second, bigint
            // log block of the first file group; ids 3-4 open a new file group with a bigint base
            // file because the small-file limit is 0.
            var writer = spark.sql(rowsSql(2, 5, "bigint", "z", 1002L)).write.format("hudi")
              .options(layoutConfs(Forced("k string")).toMap)
              .option("hoodie.table.name", tableName)
              .option("hoodie.datasource.write.recordkey.field", "id")
              .option("hoodie.datasource.write.precombine.field", "ts")
              .option("hoodie.datasource.write.operation", "upsert")
              .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
              .option("hoodie.parquet.small.file.limit", "0")
              .option("hoodie.compact.inline", "false")
            writeOptions.foreach { case (key, value) => writer = writer.option(key, value) }
            writer.mode(SaveMode.Append).save(tablePath)
            assertLogs(tablePath, leg)
            // Two file groups: the int base file with its two log blocks, and the bigint base file
            // the upsert opened for ids 3-4.
            val baseFiles = listDataParquetFiles(tablePath).map(new HadoopPath(_).getName).filter(FSUtils.isBaseFile(_))
            assert(baseFiles.size == 2, s"[$leg] expected an int and a bigint base file, got $baseFiles")
            // The log blocks really disagree on s.n: the update's block is int, the upsert's bigint.
            val logNTypes = logBlockSchemas(tablePath).map(nTypeOf).toSet
            assert(logNTypes == Set(HoodieSchemaType.INT, HoodieSchemaType.LONG),
              s"[$leg] expected one int and one bigint log block for s.n, got $logNTypes")

            // Path-based view for the same reason as the COW leg: the SQL catalog keeps reporting
            // s.n as int, while the path-based relation reads the widened commit schema.
            val widenedView = s"${tableName}_widened"
            spark.read.format("hudi").load(tablePath).createOrReplaceTempView(widenedView)
            val widenedN = spark.table(widenedView).schema("s").dataType.asInstanceOf[StructType]("n").dataType
            assert(widenedN == LongType,
              s"[$leg] the DataFrame write should have widened s.n to bigint, got $widenedN")

            checkAnswer(s"select id, variant_get(s.inner, '$$.k', 'string'), s.n from $widenedView order by id")(
              (0 until 5).map(id => Seq(id, expectedK(id), id.toLong)): _*)
            // One filter per physical slot: int base, int log, bigint log, bigint base.
            checkAnswer(s"select id from $widenedView where variant_get(s.inner, '$$.k', 'string') = 'x0'")(Seq(0))
            checkAnswer(s"select id from $widenedView where variant_get(s.inner, '$$.k', 'string') = 'y1'")(Seq(1))
            checkAnswer(s"select id from $widenedView where variant_get(s.inner, '$$.k', 'string') = 'z2'")(Seq(2))
            checkAnswer(s"select id from $widenedView where variant_get(s.inner, '$$.k', 'string') = 'z4'")(Seq(4))
            // The widened sibling itself, read back across every slot.
            checkAnswer(s"select id from $widenedView where s.n >= 1 order by id")(
              Seq(1), Seq(2), Seq(3), Seq(4))
            checkAnswer(s"select id, cast(s.inner as string) from $widenedView order by id")(
              (0 until 5).map(id => Seq(id, s"""{"k":"${expectedK(id)}"}""")): _*)
            // Both arms expect the very same rows; only the plan tells them apart.
            val pushed = pushIntoScan.toBoolean
            val verdict = if (pushed) "should have" else "must not have"
            assert(variantProjectionPushedIntoScan(
              s"select id, variant_get(s.inner, '$$.k', 'string'), s.n from $widenedView") == pushed,
              s"[$leg] PushVariantIntoScan $verdict rewritten s.inner into a projection struct")
            spark.catalog.dropTempView(widenedView)
          }
        }
      }
    }

    // Parquet log blocks: the SPARK record type on the current table version, where the append
    // handle writes native parquet log files. They are read by the parquet reader with the
    // projected struct threaded into the requested schema, like the base files.
    runLeg("mor widening beside a nested variant, parquet log blocks", HoodieRecordType.SPARK, Seq.empty,
      Seq("hoodie.write.record.merge.impl.classes" -> classOf[DefaultSparkRecordMerger].getName),
      (tablePath, leg) => assert(listDataParquetFiles(tablePath).exists(_.endsWith(".log.parquet")),
        s"[$leg] the update and the upsert should have written native parquet log files"))

    // Avro data blocks: mirrors the nested MOR avro leg, since a pre-native table version 9 is the
    // only way to get them. The DataFrame write pins hoodie.write.table.version as well:
    // hoodie.write.auto.upgrade defaults to true, and a default write config would upgrade the
    // table and switch it to native parquet logs.
    runLeg("mor widening beside a nested variant, avro data blocks", HoodieRecordType.AVRO,
      Seq("hoodie.write.table.version = '9'", "hoodie.logfile.data.block.format = 'avro'"),
      Seq("hoodie.write.record.merge.impl.classes" -> classOf[HoodieAvroRecordMerger].getName,
        "hoodie.logfile.data.block.format" -> "avro",
        "hoodie.write.table.version" -> "9"),
      (tablePath, leg) => {
        val blockTypes = listLogBlockTypes(tablePath)
        assert(blockTypes.contains(HoodieLogBlockType.AVRO_DATA_BLOCK),
          s"[$leg] expected an avro data block in the log files, found: $blockTypes")
        assert(!blockTypes.contains(HoodieLogBlockType.PARQUET_DATA_BLOCK),
          s"[$leg] this leg must not write parquet data blocks, found: $blockTypes")
      })
  }

  test("An array element shredded through a declared write schema reads natively and survives compaction") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // No DDL forces a variant that is directly an ARRAY ELEMENT - the forced hook reaches record
    // members only, pinned by the record-writer test above - and Spark's PushVariantIntoScan
    // rewrites struct paths only, so array<variant> is the shape every reader has to handle
    // NATIVELY, shredded or not. The only write that produces a shredded element is one whose write
    // schema already declares typed_value there, which the row write support honours through
    // hoodie.write.schema (HoodieWriteConfig.WRITE_SCHEMA_OVERRIDE). SPARK record type only: the
    // AVRO insert cannot take a write-schema override of a different shape (its records are
    // serialized under hoodie.avro.schema and deserialized under the writer schema, which throws
    // ArrayIndexOutOfBounds inside SerializableIndexedRecord).
    withRecordType(Seq(HoodieRecordType.SPARK))(withTempDir { tmp =>
      val tableName = generateTableName
      val tablePath = tmp.getCanonicalPath
      val leg = s"array element shredding, $tableName"
      spark.sql(
        s"""
           |create table $tableName (
           |  id int,
           |  arr array<variant>,
           |  ts long
           |) using hudi
           | location '$tablePath'
           | tblproperties (
           |  primaryKey = 'id',
           |  preCombineField = 'ts',
           |  type = 'mor',
           |  hoodie.compact.inline = 'false'
           | )
       """.stripMargin)

      val declaredLayout = Seq(
        "hoodie.write.schema" -> arrayElementWriteSchema(),
        WRITE_SHREDDING_KEY -> "true",
        FORCE_SCHEMA_KEY -> "",
        INFERENCE_KEY -> "false")
      // get(arr, 1) rather than arr[1]: under ANSI mode the subscript on the one-element array of
      // id 2 throws instead of returning null.
      val elementsQuery = s"select id, cast(arr[0] as string), cast(get(arr, 1) as string), size(arr) " +
        s"from $tableName order by id"
      // pushVariantIntoScan is swept alongside the vectorized reader although an array element is
      // never rewritten: both arms must read the element the same way.
      def withReadSweep(f: => Unit): Unit = {
        Seq("true", "false").foreach { pushIntoScan =>
          Seq("true", "false").foreach { vectorizedReader =>
            withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan,
              "spark.sql.parquet.enableVectorizedReader" -> vectorizedReader)(f)
          }
        }
      }

      withSQLConf(declaredLayout: _*) {
        spark.sql(s"""insert into $tableName values """ +
          """(1, array(parse_json('{"k":"a1"}'), parse_json('{"k":"a2"}')), 1000), """ +
          """(2, array(parse_json('{"k":"b1"}')), 1000)""")
      }
      assertVariantLayout(tablePath, shredded = true, leg, column = "arr")
      listDataParquetFiles(tablePath).foreach { file =>
        val elementGroup = variantGroupOf(file, "arr")
        assert(getFieldAsGroup(elementGroup, "typed_value").containsField("k"),
          s"[$leg] typed_value of the array element should carry k:\n$elementGroup")
      }

      withReadSweep {
        checkAnswer(elementsQuery)(
          Seq(1, """{"k":"a1"}""", """{"k":"a2"}""", 2),
          Seq(2, """{"k":"b1"}""", null, 1)
        )
        checkAnswer(s"select id, variant_get(arr[0], '$$.k', 'string') from $tableName order by id")(
          Seq(1, "a1"),
          Seq(2, "b1")
        )
        checkAnswer(s"select id from $tableName where variant_get(arr[0], '$$.k', 'string') = 'b1'")(
          Seq(2))
      }

      // A shredded native log over the shredded base: the merged read serves id 2 out of the log.
      withSQLConf(declaredLayout: _*) {
        spark.sql(s"""update $tableName set arr = array(parse_json('{"k":"b1x"}')), ts = 1001 where id = 2""")
      }
      assert(listDataParquetFiles(tablePath).exists(_.endsWith(".log.parquet")),
        s"[$leg] the update should have written a native parquet log file")
      val updatedRows = Seq(
        Seq(1, """{"k":"a1"}""", """{"k":"a2"}""", 2),
        Seq(2, """{"k":"b1x"}""", null, 1))
      withReadSweep {
        checkAnswer(elementsQuery)(updatedRows: _*)
      }
      checkAnswer(s"select id, cast(arr[0] as string) from " +
        s"hudi_query('$tableName', 'read_optimized') order by id")(
        Seq(1, """{"k":"a1"}"""),
        Seq(2, """{"k":"b1"}""")
      )

      // Compaction under the same declared schema: the row write support honours it at depth again.
      withSQLConf(declaredLayout: _*) {
        runCompaction(tableName)
      }
      assertCompactionCount(tablePath, 1, leg)
      assertNestedBaseLayout(tablePath, latestCompletedInstant(tablePath), shredded = true, leg,
        column = "arr")
      checkAnswer(elementsQuery)(updatedRows: _*)

      // And with no declared schema the element goes back to unshredded, values intact.
      withWriteLayout(Unshredded) {
        spark.sql(s"""update $tableName set """ +
          """arr = array(parse_json('{"k":"a1y"}'), parse_json('{"k":"a2y"}')), ts = 1002 where id = 1""")
        runCompaction(tableName)
      }
      assertCompactionCount(tablePath, 2, leg)
      assertNestedBaseLayout(tablePath, latestCompletedInstant(tablePath), shredded = false, leg,
        column = "arr")
      checkAnswer(elementsQuery)(
        Seq(1, """{"k":"a1y"}""", """{"k":"a2y"}""", 2),
        Seq(2, """{"k":"b1x"}""", null, 1)
      )
    })
  }

  test("Variants reached through array elements and map values read correctly on every path") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // PushVariantIntoScan rewrites struct paths only (VariantInRelation.rewriteType), so a variant
    // that is an array element or a map value reaches the reader as native VariantType on both
    // arms, and the reader context's overlay and row projector leave it alone (#19783). "Left
    // alone" has to mean read correctly, not merely unrewritten, so every path is checked for the
    // values themselves: parquet base files, parquet and avro log blocks, and the merged MOR row,
    // including a null element, a null map value and a null struct member that arrive through the
    // log, beside a top-level variant that IS rewritten on the conf-on arm in the very same scan.
    val collectionCols = "arr array<variant>, m map<string, variant>, items array<struct<inner: variant>>"
    def rowsSql(lo: Int, hi: Int): String =
      s"""select cast(id as int) as id, parse_json(concat('{"k":"t', id, '"}')) as v,
         | array(parse_json(concat('{"k":"a', id, '"}')), parse_json(concat('{"k":"b', id, '"}'))) as arr,
         | map('p', parse_json(concat('{"k":"p', id, '"}')), 'q', parse_json(concat('{"k":"q', id, '"}'))) as m,
         | array(named_struct('inner', parse_json(concat('{"k":"i', id, '"}')))) as items,
         | 1000L as ts from range($lo, $hi, 1, 1)""".stripMargin

    // ids 0-2 keep their inserted values, id 3 is updated, and id 4's update nulls the map value
    // under 'q', the struct member inside the array element and, on the SPARK legs, the second
    // array element. The AVRO legs keep that element non-null: the Avro write path forces
    // parquet-avro's old list structure, which cannot write a null array element of ANY type
    // ("Array contains a null element at 1"), a write-side limit unrelated to variants.
    def top(id: Int): String = if (id < 3) s"t$id" else s"T$id"
    def first(id: Int): String = if (id < 3) s"a$id" else s"A$id"
    def second(id: Int, nullElement: Boolean): String =
      if (id < 3) s"b$id" else if (id == 3 || !nullElement) s"B$id" else null
    def pVal(id: Int): String = if (id < 3) s"p$id" else s"P$id"
    def qVal(id: Int): String = if (id < 3) s"q$id" else if (id == 3) "Q3" else null
    def item(id: Int): String = if (id < 3) s"i$id" else if (id == 3) "I3" else null
    def json(k: String): String = Option(k).map(k => s"""{"k":"$k"}""").orNull

    def assertCollectionsNative(sql: String, pushed: Boolean, leg: String): Unit = {
      val scans = spark.sql(sql).queryExecution.sparkPlan.collect { case scan: FileSourceScanExec => scan }
      assert(scans.nonEmpty, s"[$leg] expected a file scan in the plan of: $sql")
      val required = scans.head.requiredSchema
      def field(name: String): DataType = required.fields.find(_.name == name)
        .getOrElse(fail(s"[$leg] scan does not read '$name': ${required.treeString}")).dataType
      val adapter = SparkAdapterSupport.sparkAdapter
      // The array element, the map value and the struct member inside the array element are all
      // native VariantType in the scan on both arms; only the top-level column follows the conf.
      assert(adapter.isVariantType(field("arr").asInstanceOf[ArrayType].elementType),
        s"[$leg] arr's element should be native VariantType in the scan: ${required.treeString}")
      assert(adapter.isVariantType(field("m").asInstanceOf[MapType].valueType),
        s"[$leg] m's value should be native VariantType in the scan: ${required.treeString}")
      val itemsElement = field("items").asInstanceOf[ArrayType].elementType.asInstanceOf[StructType]
      assert(adapter.isVariantType(itemsElement("inner").dataType),
        s"[$leg] items' element member should be native VariantType in the scan: ${required.treeString}")
      assert(adapter.containsVariantProjection(field("v")) == pushed,
        s"[$leg] the top-level v ${if (pushed) "should" else "must not"} be a projection struct: ${required.treeString}")
    }

    def runLeg(tableName: String, tablePath: String, pushed: Boolean, nullElement: Boolean,
               expectedBlock: Option[HoodieLogBlockType], leg: String): Unit = {
      def secondOf(id: Int): String = second(id, nullElement)
      val secondElementSql = if (nullElement) {
        """case when id = 4 then null else parse_json(concat('{"k":"B', id, '"}')) end"""
      } else {
        """parse_json(concat('{"k":"B', id, '"}'))"""
      }
      spark.sql(s"insert into $tableName ${rowsSql(0, 5)}")
      spark.sql(s"update $tableName set " +
        """v = parse_json(concat('{"k":"T', id, '"}')), """ +
        s"""arr = array(parse_json(concat('{"k":"A', id, '"}')), $secondElementSql), """ +
        """m = map('p', parse_json(concat('{"k":"P', id, '"}')), """ +
        """  'q', case when id = 4 then null else parse_json(concat('{"k":"Q', id, '"}')) end), """ +
        """items = array(named_struct('inner', """ +
        """  case when id = 4 then null else parse_json(concat('{"k":"I', id, '"}')) end)), """ +
        "ts = 1001 where id >= 3")
      expectedBlock.foreach { block =>
        val blockTypes = listLogBlockTypes(tablePath)
        assert(blockTypes.contains(block), s"[$leg] expected a $block in the log files, found: $blockTypes")
      }

      // Every read below runs against the merged MOR row first and, on the MOR legs, once more
      // after compaction has rewritten the merged collections into a base file.
      def assertReads(phase: String): Unit = {
        val legPhase = s"$leg, $phase"
        // Extractions. get(arr, 1) rather than arr[1] only for symmetry with the shredded array test
        // above; every row here has two elements.
        val extractions = s"select id, variant_get(v, '$$.k', 'string'), " +
          s"variant_get(arr[0], '$$.k', 'string'), variant_get(get(arr, 1), '$$.k', 'string'), size(arr), " +
          s"variant_get(m['p'], '$$.k', 'string'), variant_get(element_at(m, 'q'), '$$.k', 'string'), size(m), " +
          s"variant_get(items[0].inner, '$$.k', 'string') from $tableName order by id"
        checkAnswer(extractions)(
          (0 until 5).map(id => Seq(id, top(id), first(id), secondOf(id), 2, pVal(id), qVal(id), 2, item(id))): _*)
        assertCollectionsNative(extractions, pushed, legPhase)
        // Casts of the whole element / value.
        checkAnswer(s"select id, cast(arr[0] as string), cast(get(arr, 1) as string), " +
          s"cast(m['p'] as string), cast(m['q'] as string), cast(items[0].inner as string) " +
          s"from $tableName order by id")(
          (0 until 5).map(id => Seq(id, json(first(id)), json(secondOf(id)), json(pVal(id)), json(qVal(id)), json(item(id)))): _*)
        // Filters served off a log row (ids 3, 4) and off a base row (id 1).
        checkAnswer(s"select id from $tableName where variant_get(arr[0], '$$.k', 'string') = 'A3'")(Seq(3))
        checkAnswer(s"select id from $tableName where variant_get(arr[0], '$$.k', 'string') = 'a1'")(Seq(1))
        checkAnswer(s"select id from $tableName where variant_get(m['p'], '$$.k', 'string') = 'P3'")(Seq(3))
        checkAnswer(s"select id from $tableName where variant_get(m['p'], '$$.k', 'string') = 'p1'")(Seq(1))
        checkAnswer(s"select id from $tableName where variant_get(items[0].inner, '$$.k', 'string') = 'I3'")(Seq(3))
        // Nulls that arrived through the log: the element, the map value and the struct member.
        checkAnswer(s"select id from $tableName where get(arr, 1) is null")(
          (if (nullElement) Seq(Seq(4)) else Seq.empty): _*)
        checkAnswer(s"select count(*) from $tableName where get(arr, 1) is not null")(
          Seq(if (nullElement) 4 else 5))
        checkAnswer(s"select id from $tableName where m['q'] is null")(Seq(4))
        checkAnswer(s"select count(*) from $tableName where m['q'] is not null")(Seq(4))
        checkAnswer(s"select id from $tableName where items[0].inner is null")(Seq(4))
        checkAnswer(s"select id from $tableName where arr[0] is null or m['p'] is null")()
        // Exploded elements and entries keep their values and their nulls.
        checkAnswer(s"select id, pos, variant_get(e, '$$.k', 'string') from $tableName " +
          s"lateral view posexplode(arr) as pos, e order by id, pos")(
          (0 until 5).flatMap(id => Seq(Seq(id, 0, first(id)), Seq(id, 1, secondOf(id)))): _*)
        checkAnswer(s"select id, k, variant_get(mv, '$$.k', 'string') from $tableName " +
          s"lateral view explode(m) as k, mv order by id, k")(
          (0 until 5).flatMap(id => Seq(Seq(id, "p", pVal(id)), Seq(id, "q", qVal(id)))): _*)
        // The whole collections: no extraction anywhere, so nothing is rewritten on either arm, and
        // the values come back as VariantVal (toString is the JSON) with the nulls in place.
        val whole = spark.sql(s"select id, arr, m, items from $tableName order by id").collect()
        assert(whole.length == 5, s"[$legPhase] whole-collection read should return 5 rows")
        whole.foreach { row =>
          val id = row.getInt(0)
          val arr = row.getSeq[Any](1).map(e => Option(e).map(_.toString).orNull)
          assert(arr == Seq(json(first(id)), json(secondOf(id))), s"[$legPhase] arr of id $id: $arr")
          val m = row.getMap[String, Any](2).map { case (k, e) => k -> Option(e).map(_.toString).orNull }
          assert(m == Map("p" -> json(pVal(id)), "q" -> json(qVal(id))), s"[$legPhase] m of id $id: $m")
          val items = row.getSeq[Row](3).map(s => Option(s.getAs[Any]("inner")).map(_.toString).orNull)
          assert(items == Seq(json(item(id))), s"[$legPhase] items of id $id: $items")
        }
      }

      assertReads("merged read")
      // Compaction carries the collections, nulls included, through the compaction merge path
      // into a base file; the same reads then have to hold over that file.
      expectedBlock.foreach { _ =>
        runCompaction(tableName)
        assertCompactionCount(tablePath, 1, leg)
        assertReads("after compaction")
      }
    }

    Seq("cow", "mor").foreach { tableType =>
      Seq("true", "false").foreach { pushIntoScan =>
        Seq(HoodieRecordType.AVRO, HoodieRecordType.SPARK).foreach { recordType =>
          withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
            withVariantTable(s"collections $tableType pushVariantIntoScan=$pushIntoScan", tableType,
              props = Seq("hoodie.compact.inline = 'false'"), extraCols = collectionCols,
              recordTypes = Seq(recordType)) { (tableName, tablePath, leg) =>
              // On the current table version the append handle writes native parquet log files
              // whatever the record type, so both MOR record types read parquet data blocks here.
              runLeg(tableName, tablePath, pushIntoScan.toBoolean,
                nullElement = recordType == HoodieRecordType.SPARK,
                expectedBlock = if (tableType == "mor") Some(HoodieLogBlockType.PARQUET_DATA_BLOCK) else None,
                leg)
            }
          }
        }
      }
    }

    // Avro data blocks: the other log path, HoodieReaderContext.projectLogBlockRecords plus the
    // avro deserializer's variant arm reached through an array element and a map value. Only a
    // pre-native table version writes them.
    Seq("true", "false").foreach { pushIntoScan =>
      withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
        withVariantTable(s"collections mor avro blocks pushVariantIntoScan=$pushIntoScan", "mor",
          props = Seq("hoodie.compact.inline = 'false'",
            "hoodie.write.table.version = '9'",
            "hoodie.logfile.data.block.format = 'avro'"),
          extraCols = collectionCols, recordTypes = Seq(HoodieRecordType.AVRO)) { (tableName, tablePath, leg) =>
          runLeg(tableName, tablePath, pushIntoScan.toBoolean, nullElement = false,
            expectedBlock = Some(HoodieLogBlockType.AVRO_DATA_BLOCK), leg)
        }
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // F2. Vectorized read decision
  // -----------------------------------------------------------------------------------------------

  test("supportBatch turns off vectorization for a variant at any depth") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The read legs above take one read and let supportBatch decide, whatever
    // spark.sql.parquet.enableVectorizedReader says; this pins the decision itself, which is what
    // vetoes their batch reads in the first place. Spark's ParquetUtils.isBatchReadSupported
    // calls VariantType atomic and, once spark.sql.parquet.enableNestedColumnVectorizedReader is
    // on, nested columns batch-readable, so a variant one struct, array or map deep used to reach
    // the vectorized reader even though a top-level one did not - while #18605's SIGBUS is in the
    // UnsafeRow encoding of the variant vectors RangePartitioner samples, and it samples WHOLE
    // rows, which a nesting level does nothing to hide. That setting has been on by default since
    // Spark 3.4.0 (added in 3.3.0, off), so the hole was reachable at stock settings and not only
    // once a user opted in.
    // The withSQLConf below turns it and the vectorized reader itself on as an explicit pin rather
    // than as an opt-in - the shared test session does not promise Spark's defaults - so the
    // variant-free twins are vectorized and only the guard can say no.
    //
    // Nothing below opens a table: supportBatch decides off the schema it is handed, so the
    // constructor arguments only have to be well-formed.
    val unusedSchema = StructType.fromDDL("id int, ts long")
    val format = new HoodieFileGroupReaderBasedFileFormat(
      "unused", HoodieTableSchema(unusedSchema,
        HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(unusedSchema, "unused", "hoodie.test")),
      "unused", None, Seq.empty, isMOR = false, isBootstrap = false, isIncremental = false,
      "", shouldUseRecordPosition = false, Seq.empty, isMultipleBaseFileFormatsEnabled = false,
      HoodieFileFormat.PARQUET)

    withSQLConf(
      "spark.sql.parquet.enableVectorizedReader" -> "true",
      "spark.sql.parquet.enableNestedColumnVectorizedReader" -> "true") {
      // Each shape is asserted against its own variant-free twin, so a schema that lost vectorization
      // for some other reason cannot pass as the variant guard doing its job.
      def shapes(elementType: String): Seq[String] = Seq(
        s"id int, s struct<inner: $elementType>",
        s"id int, arr array<$elementType>",
        s"id int, m map<string, $elementType>")

      shapes("string").zip(shapes("variant")).foreach { case (control, nested) =>
        assert(format.supportBatch(spark, StructType.fromDDL(control)),
          s"the variant-free $control must stay vectorized")
        assert(!format.supportBatch(spark, StructType.fromDDL(nested)),
          s"$nested must fall back to row-based reads")
      }

      // And the same for the other arm, PushVariantIntoScan's projection struct. A field whose own
      // type is that struct is the control the top-level-only check already matched; the recursion
      // is what the leg below adds, where the struct sits one member deeper.
      val projection = SparkAdapterSupport.sparkAdapter.buildFullVariantReadSchema(StructType.fromDDL("v variant"))
      assert(projection.isDefined, "Spark 4.1+ must rewrite a top-level variant for a full read")
      val projectionStruct = projection.get.fields.head.dataType
      val topLevelProjection = StructType(Array(
        StructField("id", IntegerType),
        StructField("s", projectionStruct)))
      assert(!format.supportBatch(spark, topLevelProjection),
        "a top-level variant projection struct must fall back to row-based reads")
      val nestedProjection = StructType(Array(
        StructField("id", IntegerType),
        StructField("s", StructType(Array(StructField("inner", projectionStruct))))))
      assert(!format.supportBatch(spark, nestedProjection),
        "a nested variant projection struct must fall back to row-based reads")
    }
  }

  test("Variant read does not mutate the session vectorized reader configuration") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // A variant read falls back to row-based reads. That decision belongs to the scan alone: it used
    // to be written into spark.sql.parquet.enableVectorizedReader, so every later read in the session
    // lost vectorization.
    withVariantTable(
      "vectorized reader session conf",
      "cow",
      recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, _, _) =>

      spark.sql(
        s"""insert into $tableName values (1, parse_json('{"key":"v1"}'), 1000)""")

      withSQLConf("spark.sql.parquet.enableVectorizedReader" -> "true") {
        checkAnswer(
          s"select id, cast(v as string) from $tableName")(
          Seq(1, """{"key":"v1"}"""))

        assert(
          spark.conf.get("spark.sql.parquet.enableVectorizedReader") == "true",
          "A query-local vectorization fallback must not mutate the session configuration")
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // G. Schema evolution
  // -----------------------------------------------------------------------------------------------

  test("Add-column evolution followed by compaction and clustering over mixed layouts") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    withVariantTable("evolution + services", "mor", props = Seq(
      "hoodie.index.type = 'INMEMORY'", "hoodie.compact.inline = 'false'")) { (tableName, tablePath, leg) =>
      withWriteLayout(Forced("a bigint, b string")) {
        spark.sql(s"""insert into $tableName values (1, parse_json('{"a":1,"b":"b1"}'), 1000), """ +
          """(2, parse_json('{"a":2,"b":"b2"}'), 1000)""")
      }
      spark.sql(s"alter table $tableName add columns (note string)")
      withWriteLayout(Inferred) {
        spark.sql(s"""insert into $tableName values (3, parse_json('{"c":3,"d":true}'), 1000, 'n3')""")
      }

      withWriteLayout(Inferred) {
        runCompaction(tableName)
      }
      assertCompactionCount(tablePath, 1, leg)
      checkAnswer(s"select id, cast(v as string), note from $tableName order by id")(
        Seq(1, """{"a":1,"b":"b1"}""", null),
        Seq(2, """{"a":2,"b":"b2"}""", null),
        Seq(3, """{"c":3,"d":true}""", "n3")
      )
      assertAllShredded(baseLayouts(tablePath), shredded = true, s"$leg compacted base under Inferred")

      withWriteLayout(Unshredded) {
        runClustering(tableName, rowWriter = true)
      }
      val clusteringInstant = completedClusteringInstant(tablePath, leg)
      val clustered = baseLayouts(tablePath).filter(_.instantTime == clusteringInstant)
      assertAllShredded(clustered, shredded = false, s"$leg output of the clustering under Unshredded")
      checkAnswer(s"select id, cast(v as string), note from $tableName order by id")(
        Seq(1, """{"a":1,"b":"b1"}""", null),
        Seq(2, """{"a":2,"b":"b2"}""", null),
        Seq(3, """{"c":3,"d":true}""", "n3")
      )
    }
  }

  test("A second variant column added by DDL reads through old and new files") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Without hoodie.schema.on.read.enable, `alter table add columns` takes the v1 route:
    // HoodieCatalog.loadTable hands back a V1Table, Spark plans AlterTableAddColumnsCommand, and
    // HoodiePostAnalysisRule swaps in AlterHoodieTableAddColumnsCommand, which writes an EMPTY
    // ALTER_SCHEMA commit carrying the new schema and touches no data file. A VARIANT column added
    // that way is its own case: the table has v2 before any file does, so every read of an old
    // file has to yield a null v2 and, with PushVariantIntoScan on, a null projection struct that
    // variant_get turns into null rather than an error. Hudi's readers switch Spark's nested schema
    // pruning off, so the missing column has to leave the parquet read schema through
    // HoodieParquetReadSupport.trimParquetSchema; kept there it becomes a plain group over which
    // Spark builds its variant converter and fails (INVALID_VARIANT_SHREDDING_SCHEMA, #20135). The
    // same base-file read sits under the COW merge handle and under MOR compaction, and the MOR
    // legs write a log block before the DDL as well: a native parquet log without v2 goes through
    // the same read support from HoodieSparkParquetReader. New files shred v2 under the forced
    // layout (which applies to every variant column), a COW update rewrites an old file group with
    // v2 added, and on MOR a log block carrying v2 merges over a base file and a log block without
    // it until compaction folds them together.
    def rowsSql(lo: Int, hi: Int, kPrefix: String, ts: Long, v2Prefix: Option[String]): String = {
      val v2Col = v2Prefix.map(p => s""", parse_json(concat('{"k":"$p', id, '"}')) as v2""").getOrElse("")
      s"""select cast(id as int) as id,
         | parse_json(concat('{"k":"$kPrefix', id, '"}')) as v,
         | ${ts}L as ts$v2Col from range($lo, $hi, 1, 1)""".stripMargin
    }
    // ids 0-2 come from commit 1 (on MOR through the log block written before the DDL), ids 3-5
    // from the insert after the DDL.
    def vOf(id: Int): String = if (id < 3) s"a$id" else s"b$id"

    // The reads every state is checked with, on both pushVariantIntoScan arms; `v2Of` gives the
    // expected $.k of v2 per id, null where the row has no v2. `v2FilterIds` names one row per
    // file or block that holds a non-null v2, each with its own filter, so a slot that reads back
    // through the wrong file or block cannot hide behind the others.
    def assertReads(tableName: String, leg: String, ids: Range, v2Of: Int => String,
                    v2FilterIds: Seq[Int] = Seq.empty): Unit = {
      Seq("true", "false").foreach { pushIntoScan =>
        withSQLConf("spark.sql.variant.pushVariantIntoScan" -> pushIntoScan) {
          checkAnswer(s"select id, variant_get(v, '$$.k', 'string'), variant_get(v2, '$$.k', 'string') " +
            s"from $tableName order by id")(ids.map(id => Seq(id, vOf(id), v2Of(id))): _*)
          checkAnswer(s"select id from $tableName where v2 is null order by id")(
            ids.filter(v2Of(_) == null).map(Seq(_)): _*)
          checkAnswer(s"select id from $tableName where variant_get(v, '$$.k', 'string') = 'a1'")(Seq(1))
          // A v2 filter that matches no row, so a state without any v2 value filters on v2 too.
          checkAnswer(s"select id from $tableName where variant_get(v2, '$$.k', 'string') = 'none'")()
          v2FilterIds.foreach { id =>
            checkAnswer(
              s"select id from $tableName where variant_get(v2, '$$.k', 'string') = '${v2Of(id)}'")(Seq(id))
          }
          checkAnswer(s"select id, cast(v2 as string) from $tableName order by id")(
            ids.map(id => Seq(id, Option(v2Of(id)).map(k => s"""{"k":"$k"}""").orNull)): _*)
          // Both arms expect the very same rows; only the plan tells them apart.
          val pushed = pushIntoScan.toBoolean
          val verdict = if (pushed) "should have" else "must not have"
          Seq("v", "v2").foreach { column =>
            assert(variantProjectionPushedIntoScan(
              s"select id, variant_get($column, '$$.k', 'string') from $tableName") == pushed,
              s"[$leg, pushVariantIntoScan=$pushIntoScan] PushVariantIntoScan $verdict rewritten $column " +
                "into a projection struct")
          }
        }
      }
    }

    def runLeg(label: String, tableType: String, recordTypes: Seq[HoodieRecordType], tableProps: Seq[String],
               expectLogBlockType: Option[HoodieLogBlockType]): Unit = {
      // The table is built once, with the rule on as it is by default on Spark 4.1+; only the reads
      // are swept over both arms (assertReads).
      withSQLConf("spark.sql.variant.pushVariantIntoScan" -> "true") {
        withVariantTable(label, tableType, props = tableProps,
          recordTypes = recordTypes) { (tableName, tablePath, leg) =>
          val isMor = expectLogBlockType.isDefined

          // Commit 1: v only, shredded. The MOR legs seed values that the log block below
          // replaces, so a merged read that skipped that block would show the stale ones.
          withWriteLayout(Forced("k string")) {
            spark.sql(s"insert into $tableName ${rowsSql(0, 3, if (isMor) "o" else "a", 1000L, None)}")
          }
          assertVariantLayout(tablePath, shredded = true, leg)
          val commit1 = latestCompletedInstant(tablePath)
          val firstFileIds = baseLayouts(tablePath).filter(_.instantTime == commit1).map(_.fileId).distinct
          assert(firstFileIds.size == 1, s"[$leg] commit 1 should write one file group, got $firstFileIds")
          val firstFileId = firstFileIds.head

          // MOR: a log block written before the DDL, so the old file group reads v2 through a log
          // file that lacks the column as well as through a base file that lacks it.
          val preDdlLogInstant = if (isMor) {
            withWriteLayout(Forced("k string")) {
              spark.sql(s"update $tableName set " +
                """v = parse_json(concat('{"k":"a', id, '"}')), ts = 1001""")
            }
            Some(latestCompletedInstant(tablePath))
          } else {
            None
          }
          val filesBeforeDdl = listDataParquetFiles(tablePath).sorted
          val instantBeforeDdl = latestCompletedInstant(tablePath)

          // The DDL: an empty ALTER_SCHEMA commit whose metadata carries v2 as a VARIANT.
          spark.sql(s"alter table $tableName add columns (v2 variant)")
          val alterInstant = latestCompletedInstant(tablePath)
          assert(alterInstant != instantBeforeDdl, s"[$leg] the DDL should have completed its own commit")
          val metaClient = createMetaClient(spark, tablePath)
          val alterMetadata = metaClient.getActiveTimeline.readCommitMetadata(
            metaClient.getActiveTimeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get)
          assert(alterMetadata.getOperationType == WriteOperationType.ALTER_SCHEMA,
            s"[$leg] the DDL commit should be ALTER_SCHEMA, got ${alterMetadata.getOperationType}")
          assert(listDataParquetFiles(tablePath).sorted == filesBeforeDdl,
            s"[$leg] the DDL must not add or rewrite data files")
          val committedV2 = HoodieSchema.parse(alterMetadata.getMetadata(HoodieCommitMetadata.SCHEMA_KEY))
            .getField("v2").get.schema().getNonNullType.getType
          assert(committedV2 == HoodieSchemaType.VARIANT,
            s"[$leg] the committed table schema should carry v2 as a VARIANT, got $committedV2")
          val catalogSchema = spark.table(tableName).schema
          assert(catalogSchema("v2").dataType.simpleString == "variant",
            s"[$leg] the catalog should report v2 as variant, got ${catalogSchema("v2").dataType}")
          val dataColumns = catalogSchema.fieldNames.filterNot(_.startsWith("_hoodie")).toSeq
          assert(dataColumns == Seq("id", "v", "ts", "v2"),
            s"[$leg] the DDL appends v2 after the data columns, got $dataColumns")

          // Old files only: every row reads v2 through a file that lacks the column.
          assertReads(tableName, leg, 0 until 3, _ => null)

          // Commit 3: rows that carry v2. The small-file limit of 0 keeps them out of the old
          // file group, so they land in a second file group whose base file has v2.
          withSQLConf("hoodie.parquet.small.file.limit" -> "0") {
            withWriteLayout(Forced("k string")) {
              spark.sql(s"insert into $tableName ${rowsSql(3, 6, "b", 1000L, Some("z"))}")
            }
          }
          val commit3 = latestCompletedInstant(tablePath)
          val v2Bases = baseLayouts(tablePath, "v2")
          assert(v2Bases.map(_.fileId).distinct.size == 2,
            s"[$leg] expected the old and the new file group, got ${v2Bases.map(_.path)}")
          val oldBase = v2Bases.filter(_.instantTime == commit1)
          assert(oldBase.size == 1 && !oldBase.head.hasColumn,
            s"[$leg] the commit-1 base file must not have v2: ${oldBase.map(_.path)}")
          val newBase = v2Bases.filter(_.instantTime == commit3)
          assert(newBase.size == 1 && newBase.head.hasColumn && newBase.head.typedFields.contains("k"),
            s"[$leg] the commit-3 base file should carry v2 shredded on k: ${newBase.map(_.path)}")
          assertAllShredded(baseLayouts(tablePath), shredded = true, s"$leg v in both base files")

          // id 3 stands for the one slot that holds a v2 value, the new base file.
          assertReads(tableName, leg, 0 until 6, id => if (id < 3) null else s"z$id", v2FilterIds = Seq(3))

          // Commit 4: an update of v2 on one row of each file group.
          withWriteLayout(Forced("k string")) {
            spark.sql(s"update $tableName set " +
              """v2 = parse_json(concat('{"k":"u', id, '"}')), ts = 1002 where id in (2, 4)""")
          }
          val commit4 = latestCompletedInstant(tablePath)
          expectLogBlockType match {
            case None =>
              // COW rewrites both groups; the old group's new version gains v2 while the
              // version it replaces (kept until clean) still lacks it.
              val firstGroup = baseLayouts(tablePath, "v2").filter(_.fileId == firstFileId)
              assert(firstGroup.map(_.instantTime).toSet == Set(commit1, commit4),
                s"[$leg] the update should rewrite the commit-1 file group: ${firstGroup.map(_.path)}")
              firstGroup.foreach { layout =>
                if (layout.instantTime == commit1) {
                  assert(!layout.hasColumn, s"[$leg] the replaced version must not have v2: ${layout.path}")
                } else {
                  assert(layout.hasColumn && layout.typedFields.contains("k"),
                    s"[$leg] the rewritten version should carry v2 shredded on k: ${layout.path}")
                }
              }
              val rewritten = baseLayouts(tablePath, "v2").filter(_.instantTime == commit4)
              assert(rewritten.map(_.fileId).distinct.size == 2,
                s"[$leg] the update should rewrite both file groups: ${rewritten.map(_.path)}")
              assertAllShredded(rewritten, shredded = true, s"$leg v2 in the rewritten base files")
              assertAllShredded(baseLayouts(tablePath).filter(_.instantTime == commit4), shredded = true,
                s"$leg v in the rewritten base files")
            case Some(blockType) =>
              // MOR: the log block from before the DDL plus one per file group from this update;
              // the base files stay as they were.
              val blockTypes = listLogBlockTypes(tablePath)
              assert(blockTypes.count(_ == blockType) == 3 && blockTypes.forall(_ == blockType),
                s"[$leg] expected exactly three $blockType blocks, found: $blockTypes")
              if (blockType == HoodieLogBlockType.PARQUET_DATA_BLOCK) {
                val (preDdlLogs, updateLogs) = nativeLogLayouts(tablePath, "v2")
                  .partition(log => preDdlLogInstant.contains(log.instantTime))
                assert(preDdlLogs.size == 1 && !preDdlLogs.head.hasColumn,
                  s"[$leg] the log file written before the DDL must not have v2: ${preDdlLogs.map(_.path)}")
                assert(updateLogs.size == 2 && updateLogs.forall(_.hasColumn),
                  s"[$leg] both log files of the update should carry v2: ${updateLogs.map(_.path)}")
                assertAllShredded(updateLogs, shredded = true, s"$leg v2 in the log files of the update")
              }
          }

          def updatedV2(id: Int): String = id match {
            case 2 | 4 => s"u$id"
            case _ if id < 3 => null
            case _ => s"z$id"
          }
          // One filter per slot: the update of each file group (ids 2 and 4) and the new base file.
          assertReads(tableName, leg, 0 until 6, updatedV2, v2FilterIds = Seq(2, 3, 4))

          if (expectLogBlockType.isDefined) {
            // Compaction folds each log block into a base file without v2 (old group) or with it.
            withWriteLayout(Forced("k string")) {
              runCompaction(tableName)
            }
            assertCompactionCount(tablePath, 1, leg)
            val compactionInstant = latestCompletedInstant(tablePath)
            val compacted = baseLayouts(tablePath, "v2").filter(_.instantTime == compactionInstant)
            assert(compacted.map(_.fileId).distinct.size == 2 && compacted.forall(_.hasColumn),
              s"[$leg] compaction should write both file groups with v2: ${compacted.map(_.path)}")
            assertAllShredded(compacted, shredded = true, s"$leg v2 in the compacted base files")
            assertAllShredded(baseLayouts(tablePath).filter(_.instantTime == compactionInstant),
              shredded = true, s"$leg v in the compacted base files")
            assertReads(tableName, leg, 0 until 6, updatedV2, v2FilterIds = Seq(2, 3, 4))
          }
        }
      }
    }

    // COW, SPARK records: the update goes through the merge handle, which has to add a null v2 for
    // the untouched rows while keeping v shredded.
    runLeg("cow, second variant by DDL", "cow", Seq(HoodieRecordType.SPARK),
      Seq.empty, expectLogBlockType = None)
    // MOR, SPARK records on the current table version: native parquet log files.
    runLeg("mor, parquet log blocks", "mor", Seq(HoodieRecordType.SPARK),
      Seq("hoodie.compact.inline = 'false'"), expectLogBlockType = Some(HoodieLogBlockType.PARQUET_DATA_BLOCK))
    // MOR, avro data blocks: table version 9 is the only way to get them; SQL DML and the DDL both
    // pick the version and block format up from the tblproperties.
    runLeg("mor, avro data blocks", "mor", Seq(HoodieRecordType.AVRO),
      Seq("hoodie.compact.inline = 'false'",
        "hoodie.write.table.version = '9'",
        "hoodie.logfile.data.block.format = 'avro'"),
      expectLogBlockType = Some(HoodieLogBlockType.AVRO_DATA_BLOCK))
  }

  // -----------------------------------------------------------------------------------------------
  // H. Robustness
  // -----------------------------------------------------------------------------------------------

  test("Rollback and savepoint restore across layout changes") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    withVariantTable("rollback/savepoint", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT),
      recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
      val instants = seedMixedLayoutTable(tableName, tablePath, Seq(
        (Forced("a bigint, b string"), Seq((0 until 2, ObjA))),
        (Inferred, Seq((2 until 4, ObjB)))))
      spark.sql(s"call create_savepoint(table => '$tableName', commit_time => '${instants(1)}')")

      withWriteLayout(Unshredded) {
        spark.sql(s"insert into $tableName ${variantSourceSql(Seq((4 until 6, ObjA)))}")
      }
      val instant3 = latestCompletedInstant(tablePath)
      checkAnswer(s"select count(*) from $tableName")(Seq(6))

      // Rollback of the unshredded commit removes its files; the shredded ones stay readable.
      spark.sql(s"call rollback_to_instant(table => '$tableName', instant_time => '$instant3')")
      checkAnswer(s"select count(*) from $tableName")(Seq(4))
      val remainingInstants = variantFileLayouts(tablePath).map(_.instantTime).distinct.sorted
      assert(remainingInstants == instants.sorted,
        s"[$leg] only the first two commits' files should remain, got $remainingInstants")

      // New writes work after the rollback, under yet another layout.
      withWriteLayout(Forced("a bigint")) {
        spark.sql(s"insert into $tableName ${variantSourceSql(Seq((4 until 6, ObjA)))}")
      }
      checkAnswer(s"select count(*) from $tableName")(Seq(6))

      // Restore to the savepoint drops everything after the second commit.
      spark.sql(s"call rollback_to_savepoint(table => '$tableName', instant_time => '${instants(1)}')")
      checkAnswer(s"select id, cast(v as string) from $tableName order by id")(
        Seq(0, """{"a":0,"b":"b0"}"""),
        Seq(1, """{"a":1,"b":"b1"}"""),
        Seq(2, """{"c":2,"d":true}"""),
        Seq(3, """{"c":3,"d":true}""")
      )

      // And the table accepts writes again.
      withWriteLayout(Unshredded) {
        spark.sql(s"insert into $tableName ${variantSourceSql(Seq((6 until 8, ObjA)))}")
      }
      checkAnswer(s"select count(*) from $tableName")(Seq(6))
    }
  }

  // -----------------------------------------------------------------------------------------------
  // I. Inference
  // -----------------------------------------------------------------------------------------------

  test("Inference samples the head of a file; keys that only appear past the sample stay residual and read back") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The inferrer only ever sees the buffered head of a file: MAX_BUFFERED_RECORDS records, or
    // MAX_BUFFERED_BYTES (capped by the max file size) worth of them, whichever comes first.
    val cap = VariantShreddingInferenceFileWriter.MAX_BUFFERED_RECORDS
    val total = cap + 500
    val tailJson = """concat('{"a":', id, ',"b":"b', id, '","late":', id, '}')"""
    // Ids below the cap are plain ObjA - everything the sample can see; the tail adds a "late"
    // key the inferred typed_value therefore cannot carry.
    val rowJson = s"case when id < $cap then ${ObjA.jsonExpr} else $tailJson end"
    val sourceSql = s"select cast(id as int) as id, parse_json($rowJson) as v, 1000L as ts " +
      s"from range(0, $total, 1, 1)"

    def assertHeadAndTailReads(tableName: String, leg: String): Unit = {
      checkAnswer(s"select count(*) from $tableName")(Seq(total))
      // Whole-table round trip: every row renders what was written, typed keys and residual
      // "late" alike (a spot check would miss a systematically dropped residual). `is distinct
      // from` rather than `<>`: a row whose variant reconstructed as NULL would make `<>` NULL
      // too and slip past the count.
      checkAnswer(
        s"select count(*) from $tableName where cast(v as string) is distinct from $rowJson")(Seq(0))
      // $.late resolves out of the residual for every tail row...
      checkAnswer(s"select count(*) from $tableName " +
        s"where id >= $cap and coalesce(variant_get(v, '$$.late', 'int'), -1) <> id")(Seq(0))
      // ...and stays null over the sampled head, which never carried the key.
      checkAnswer(s"select count(*) from $tableName " +
        s"where id < $cap and variant_get(v, '$$.late', 'int') is not null")(Seq(0))
      checkAnswer(s"select id, cast(v as string) from $tableName where id in (0, ${total - 1}) order by id")(
        Seq(0, ObjA.expected(0)),
        Seq(total - 1, s"""{"a":${total - 1},"b":"b${total - 1}","late":${total - 1}}""")
      )
    }

    // The head sample is the first rows of the insert in input order, which is the order the record
    // based write keeps; the DataFrame write path writes the inserts of a file group in record key order.
    withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "false") {
      // The AVRO read reconstructs the residual rows through HoodieVariantReconstruction, SPARK
      // natively, so both record types have to serve the split.
      withVariantTable("head sample cow", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT)) {
        (tableName, tablePath, leg) =>
        withWriteLayout(Inferred) {
          spark.sql(s"insert into $tableName $sourceSql")
        }
        val instant = latestCompletedInstant(tablePath)
        assertLayoutsByInstant(baseLayouts(tablePath), leg)(instant -> Some(Seq("a", "b")))
        assertHeadAndTailReads(tableName, leg)

        // The split is physical, not just a read-side artifact: every row types a and b, only the
        // tail rows also carry a root residual (the unmatched "late" key).
        val stats = baseLayouts(tablePath).map(l => inspectVariantRows(l.path))
        assert(stats.map(_.rows).sum == total, s"[$leg] rows: $stats")
        assert(stats.map(_.fieldTyped("a")).sum == total, s"[$leg] every row should type a: $stats")
        assert(stats.map(_.rootResidual).sum == total - cap,
          s"[$leg] only the tail rows should carry a root residual: $stats")
      }

      // MOR twin: the same rows in a base file, the late keys re-applied through a log file, then
      // a compaction that re-infers from the merged rows. Whatever the compacted base types, the
      // reads must hold.
      // SPARK pinned: AVRO compaction over a shredded base is swept by the MOR compaction and declines tests.
      withVariantTable("head sample mor", "mor",
        props = Seq(NEW_FILE_GROUP_PER_COMMIT, "hoodie.compact.inline = 'false'"),
        recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
        withWriteLayout(Inferred) {
          spark.sql(s"insert into $tableName $sourceSql")
        }
        val baseInstant = latestCompletedInstant(tablePath)
        assertLayoutsByInstant(baseLayouts(tablePath), leg)(baseInstant -> Some(Seq("a", "b")))

        withWriteLayout(Inferred) {
          spark.sql(s"update $tableName set v = parse_json($tailJson), ts = 1001 where id >= $cap")
          runCompaction(tableName)
        }
        assertCompactionCount(tablePath, 1, leg)
        assertHeadAndTailReads(tableName, leg)
      }

      // The row writer buffers through a decorator of its own, sharing the same cap constants.
      // Record-type independent, SPARK pinned.
      withVariantTable("head sample row writer", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT),
        recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
        withBulkInsertRowWriter {
          withWriteLayout(Inferred) {
            spark.sql(s"insert into $tableName $sourceSql")
          }
        }
        assertBulkInsertOperation(tablePath, leg)
        val instant = latestCompletedInstant(tablePath)
        assertLayoutsByInstant(baseLayouts(tablePath), leg)(instant -> Some(Seq("a", "b")))
        assertHeadAndTailReads(tableName, leg)
      }
    }

    // On the DataFrame write path the head sample is the first keys in record key order, so the
    // inferred layout is not pinned; every row still reads back as written.
    withSQLConf(DataSourceWriteOptions.DATAFRAME_WRITE_PATH_ENABLE.key -> "true") {
      withVariantTable("head sample dataframe write", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT),
        recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
        val dataFrameWrites = HoodieDataFrameWriter.writeCount(tablePath)
        withWriteLayout(Inferred) {
          spark.sql(s"insert into $tableName $sourceSql")
        }
        assertResult(dataFrameWrites + 1, s"[$leg] the insert did not take the DataFrame write path")(
          HoodieDataFrameWriter.writeCount(tablePath))
        assertHeadAndTailReads(tableName, leg)
      }
    }
  }

  test("An insert that rolls over infers each file on its own and keeps every row") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // The inference buffer's byte cap is min(MAX_BUFFERED_BYTES, max file size), so with a 256KB
    // max file size the cap coincides with the file-size rollover by construction - materializing
    // the buffer mid-insert is not what this leg pins. What it pins is the rollover itself: the
    // insert spreads over several base files, each infers its own schema, and the record counts
    // and distinct ids across those files still add up to the input.
    // Dictionary encoding is off on purpose: the pad is the same 1KB string in every row, and a
    // one-entry dictionary keeps the writer's data-size estimate near zero, so the file-size
    // rollover the row-writer leg depends on would never trip.
    val maxFileSize = 256 * 1024
    val rows = 2000
    val pad = "x" * 1024
    val padJson = """concat('{"a":', id, ',"pad":"', repeat('x', 1024), '"}')"""
    val sourceSql = s"select cast(id as int) as id, parse_json($padJson) as v, 1000L as ts " +
      s"from range(0, $rows, 1, 1)"
    val props = Seq(
      NEW_FILE_GROUP_PER_COMMIT,
      s"hoodie.parquet.max.file.size = '$maxFileSize'",
      "hoodie.parquet.dictionary.enabled = 'false'")

    def assertRolledOver(tableName: String, tablePath: String, leg: String): Unit = {
      val layouts = baseLayouts(tablePath)
      assert(layouts.size > 1,
        s"[$leg] the insert should have rolled over into several base files, got ${layouts.map(_.path)}")
      layouts.foreach { layout =>
        assert(layout.isShredded, s"[$leg] every base file should infer its own schema: ${layout.path}")
        assert(layout.typedFields.toSet == Set("a", "pad"),
          s"[$leg] typed_value should carry a and pad, got ${layout.typedFields}: ${layout.path}")
      }
      // Nothing is dropped or duplicated across the rollover.
      checkAnswer(s"select count(*), count(distinct id) from $tableName")(Seq(rows, rows))
      assertResult(rows.toLong)(getLastCommitMetadata(spark, tablePath).fetchTotalRecordsWritten)
      checkAnswer(s"select id, cast(v as string) from $tableName where id in (0, 999, 1999) order by id")(
        Seq(0, s"""{"a":0,"pad":"$pad"}"""),
        Seq(999, s"""{"a":999,"pad":"$pad"}"""),
        Seq(1999, s"""{"a":1999,"pad":"$pad"}""")
      )
    }

    withVariantTable("buffer cap", "cow", props = props) { (tableName, tablePath, leg) =>
      withWriteLayout(Inferred) {
        spark.sql(s"insert into $tableName $sourceSql")
      }
      assertRolledOver(tableName, tablePath, leg)
    }

    withVariantTable("buffer cap row writer", "cow", props = props,
      recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
      withBulkInsertRowWriter {
        withWriteLayout(Inferred) {
          spark.sql(s"insert into $tableName $sourceSql")
        }
      }
      assertBulkInsertOperation(tablePath, leg)
      assertRolledOver(tableName, tablePath, leg)
    }
  }

  test("The inference tblproperty alone reaches run_clustering by table name") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // No withWriteLayout and no session confs anywhere in this test. The flag is a WRITE config,
    // not a table config, so it is never persisted in hoodie.properties: SQL DML and procedures
    // called by TABLE NAME pick it up from the table's catalog properties, while path-based
    // procedures, the DataSource writer and the streamer have to be handed it explicitly. The
    // DML half is pinned by TestVariantDataType's inference tests; this one is about the
    // procedure.
    withVariantTable("tblproperty inference", "cow",
      props = Seq(NEW_FILE_GROUP_PER_COMMIT, s"$INFERENCE_KEY = 'true'"),
      recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
      spark.sql(s"insert into $tableName ${variantSourceSql(Seq((0 until 4, ObjA)))}")

      // The procedure resolves the table by name, so the same catalog properties reach the
      // clustering write: no options are passed here at all.
      spark.sql(s"call run_clustering(table => '$tableName')")
      val clusteringInstant = completedClusteringInstant(tablePath, leg)
      assertLayoutsByInstant(baseLayouts(tablePath), leg)(clusteringInstant -> Some(Seq("a", "b")))
      assertVariantSegments(tableName, leg, Seq(("v", Seq((0 until 4, ObjA)))))
    }
  }

  test("Nested variants stay unshredded under inference") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Inference is top-level only (VariantSchemaUtils.getInferableVariantColumns), so the nested
    // variant keeps the plain {metadata, value} shape in the very file where the top-level one
    // shredded. Only the forced hooks shred below the top level - both of them, into record
    // members at any depth; a variant that is directly a collection element needs a write schema
    // that already declares it.
    val nestedSourceSql = s"select cast(id as int) as id, parse_json(${ObjA.jsonExpr}) as v, " +
      s"named_struct('inner', parse_json(${ObjA.jsonExpr})) as s, 1000L as ts from range(0, 4, 1, 1)"

    def assertNestedUnshredded(tableName: String, tablePath: String, leg: String): Unit = {
      val instant = latestCompletedInstant(tablePath)
      assertLayoutsByInstant(baseLayouts(tablePath), leg)(instant -> Some(Seq("a", "b")))
      assertVariantLayout(tablePath, shredded = false, leg, column = "s.inner")
      checkAnswer(s"select id, cast(v as string), cast(s.inner as string) from $tableName order by id")(
        (0 until 4).map(id => Seq(id, ObjA.expected(id), ObjA.expected(id))): _*)
    }

    withVariantTable("nested inference", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT),
      extraCols = "s struct<inner: variant>") { (tableName, tablePath, leg) =>
      withWriteLayout(Inferred) {
        spark.sql(s"insert into $tableName $nestedSourceSql")
      }
      assertNestedUnshredded(tableName, tablePath, leg)
    }

    // The row writer shreds a nested variant when the forced DDL asks it to; under inference it
    // must not, because inference never asks.
    withVariantTable("nested inference row writer", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT),
      extraCols = "s struct<inner: variant>", recordTypes = Seq(HoodieRecordType.SPARK)) {
      (tableName, tablePath, leg) =>
      withBulkInsertRowWriter {
        withWriteLayout(Inferred) {
          spark.sql(s"insert into $tableName $nestedSourceSql")
        }
      }
      assertBulkInsertOperation(tablePath, leg)
      assertNestedUnshredded(tableName, tablePath, leg)
    }
  }

  test("Files whose inference declined sit next to inferred ones; reads and compaction span them") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Read-mode heavy; SPARK pinned for the COW half (see the mixed-files test above).
    withVariantTable("declined beside inferred cow", "cow", props = Seq(NEW_FILE_GROUP_PER_COMMIT),
      recordTypes = Seq(HoodieRecordType.SPARK)) { (tableName, tablePath, leg) =>
      val objSegments: Seq[(Range, VariantShape)] = Seq((0 until 4, ObjA))
      val nullSegments: Seq[(Range, VariantShape)] = Seq((4 until 8, JsonNull), (8 until 10, SqlNull))
      val instants = seedMixedLayoutTable(tableName, tablePath, Seq(
        (Inferred, objSegments),
        (Inferred, nullSegments)))
      // Pinned before the empty-object commit: assertVariantSegments spans the whole table and
      // there is no shape for {}.
      assertVariantSegments(tableName, leg, Seq(("v", objSegments ++ nullSegments)))
      // JSON-null rows are non-null variants; only the two SQL NULL rows may count, so a declined
      // file that reconstructed as all-null would show up here.
      checkAnswer(s"select count(*) from $tableName where v is null")(Seq(2))

      withWriteLayout(Inferred) {
        spark.sql(s"insert into $tableName select cast(id as int) as id, parse_json('{}') as v, " +
          "1000L as ts from range(10, 13, 1, 1)")
      }
      val emptyObjectInstant = latestCompletedInstant(tablePath)
      // Inference declines a file of nulls and a file of empty objects (nothing survives the
      // sample), and those files sit unshredded beside the inferred one.
      assertLayoutsByInstant(baseLayouts(tablePath), leg)(
        instants(0) -> Some(Seq("a", "b")),
        instants(1) -> None,
        emptyObjectInstant -> None)

      checkAnswer(s"select id, cast(v as string) from $tableName where id >= 10 order by id")(
        Seq(10, "{}"),
        Seq(11, "{}"),
        Seq(12, "{}")
      )
      // Incremental over the full range spans all three files; ids 0-3 and 10-12 carry values,
      // the null file is pinned by the is-null count above.
      val incRows = incrementalIdAndVariant(tablePath)
      assert(incRows.length == 13,
        s"[$leg] incremental over the full range should span all three files, got ${incRows.length}")
      incRows.foreach { row =>
        val id = row.getInt(0)
        val expected = if (id < 10) expectedVariantString(objSegments ++ nullSegments, id) else "{}"
        val actual = if (row.isNullAt(1)) null else row.getString(1)
        assert(actual == expected, s"[$leg] incremental id=$id: expected $expected, got $actual")
      }

      // A file of root scalars is the third inference outcome beside inferred-object and
      // declined: Spark types the root and Spark41VariantShreddingSchemaInferrer.sanitizeTypedValue
      // passes scalars through, so the file IS shredded, with a typed_value that is a leaf rather
      // than an object.
      withWriteLayout(Inferred) {
        spark.sql(s"insert into $tableName ${variantSourceSql(Seq((13 until 16, RootScalar)))}")
      }
      val scalarInstant = latestCompletedInstant(tablePath)
      val scalarFiles = baseLayouts(tablePath).filter(_.instantTime == scalarInstant)
      assert(scalarFiles.nonEmpty, s"[$leg] the scalar insert should have written a base file")
      scalarFiles.foreach { layout =>
        assert(layout.typedValue.exists(_.isPrimitive),
          s"[$leg] an all-scalar file should shred with a scalar typed_value, not decline: " +
            s"${layout.typedValue}: ${layout.path}")
        // Spark reads the JSON integers as Decimal(2,0) and finalizeSimpleSchema widens that
        // back to a long, so the leaf lands on parquet INT64.
        assert(layout.typedValue.exists(_.asPrimitiveType().getPrimitiveTypeName == PrimitiveTypeName.INT64),
          s"[$leg] the scalar typed_value should be an INT64 leaf, got ${layout.typedValue}: ${layout.path}")
      }
      checkAnswer(s"select id, cast(v as string) from $tableName where id >= 13 order by id")(
        (13 until 16).map(id => Seq(id, RootScalar.expected(id))): _*)
    }

    // MOR twin: an inferred base file, a log file the inference declined, and a compaction that
    // has to merge across the two.
    withVariantTable("declined beside inferred mor", "mor",
      props = Seq(NEW_FILE_GROUP_PER_COMMIT, "hoodie.compact.inline = 'false'")) { (tableName, tablePath, leg) =>
      withWriteLayout(Inferred) {
        spark.sql(s"insert into $tableName ${variantSourceSql(Seq((0 until 10, ObjA)))}")
      }
      val baseInstant = latestCompletedInstant(tablePath)
      assertLayoutsByInstant(baseLayouts(tablePath), leg)(baseInstant -> Some(Seq("a", "b")))

      withWriteLayout(Inferred) {
        spark.sql(s"update $tableName set v = parse_json('null'), ts = 1001 where id < 5")
      }
      val logInstant = latestCompletedInstant(tablePath)
      assertLayoutsByInstant(nativeLogLayouts(tablePath), leg)(logInstant -> None)

      withWriteLayout(Inferred) {
        runCompaction(tableName)
      }
      assertCompactionCount(tablePath, 1, leg)
      assertVariantSegments(tableName, leg, Seq(("v", Seq((0 until 5, JsonNull), (5 until 10, ObjA)))))
      // The updated rows hold a JSON null, not a SQL NULL variant: the merge kept the value the
      // declined log file wrote, it did not lose the column.
      checkAnswer(s"select count(*) from $tableName where v is null")(Seq(0))
    }
  }

  test("Inference types decimal leaves and they read back") {
    assume(HoodieSparkUtils.gteqSpark4_1, SPARK_4_1_GATE)

    // Issue #19442 reports FIXED-typed typed_value broken on the Avro paths; an inferred decimal
    // leaf is how that type reaches a typed_value without a forced schema, so pin that it still
    // round-trips today.
    withVariantTable("inferred decimal", "cow") { (tableName, tablePath, leg) =>
      withWriteLayout(Inferred) {
        spark.sql(s"insert into $tableName select cast(id as int) as id, parse_json(" +
          """concat('{"amt":', cast(id as string), '.25,"n":', cast(id as string), '}')) as v, """ +
          "1000L as ts from range(0, 4, 1, 1)")
      }
      assertLayoutsByInstant(baseLayouts(tablePath), leg)(
        latestCompletedInstant(tablePath) -> Some(Seq("amt", "n")))
      checkAnswer(s"select id, cast(v as string), variant_get(v, '$$.amt', 'decimal(5,2)') " +
        s"from $tableName order by id")(
        (0 until 4).map(id =>
          Seq(id, s"""{"amt":$id.25,"n":$id}""", new java.math.BigDecimal(s"$id.25"))): _*)
    }
  }
}
