// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Builds the fixture tables of the timeline and commit tools' integration tests: table versions
// 6, 8 and 9, copy-on-write and merge-on-read, partitioned and non-partitioned. Run by
// build_timeline_fixtures.py, which sets the environment.
// Each table gets completed inserts, upserts and a delete, archived instants, a clean, an
// inline compaction (MOR), an inline clustering, a rollback of a failed write, a savepoint,
// a requested clustering (and compaction on MOR), and one inflight write.
import org.apache.spark.sql.SaveMode
import java.nio.file.{Files, Paths}

val root = sys.env("FIXTURE_ROOT")
val only = sys.env.getOrElse("FIXTURE_ONLY", "")
val versions = Seq(6, 8, 9)
val types = Seq("cow" -> "COPY_ON_WRITE", "mor" -> "MERGE_ON_READ")
val mdtCompact = sys.env.getOrElse("MDT_COMPACT_DELTA_COMMITS", "4")
val layouts = Seq("p" -> true, "np" -> false)

def batch(ids: Range, parts: Seq[String], ts: Long, tag: String) = {
  val rows = ids.map(i => (i, parts(i % parts.size), ts, s"$tag-$i"))
  spark.createDataFrame(rows).toDF("id", "p", "ts", "v")
}

def opts(name: String, tableType: String, version: Int, partitioned: Boolean,
         clustering: Boolean, operation: String): Map[String, String] = {
  val keys = if (partitioned) Map(
    "hoodie.datasource.write.partitionpath.field" -> "p",
    "hoodie.datasource.write.hive_style_partitioning" -> "true",
    "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.SimpleKeyGenerator")
  else Map(
    "hoodie.datasource.write.partitionpath.field" -> "",
    "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
  keys ++ Map(
    "hoodie.table.name" -> name,
    "hoodie.datasource.write.table.type" -> tableType,
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.operation" -> operation,
    "hoodie.write.table.version" -> version.toString,
    "hoodie.write.auto.upgrade" -> "false",
    "hoodie.upsert.shuffle.parallelism" -> "2",
    "hoodie.insert.shuffle.parallelism" -> "2",
    "hoodie.delete.shuffle.parallelism" -> "2",
    // archive early so that every table has archived instants
    "hoodie.clean.commits.retained" -> "1",
    "hoodie.keep.min.commits" -> "2",
    "hoodie.keep.max.commits" -> "3",
    "hoodie.metadata.keep.min.commits" -> "2",
    "hoodie.metadata.keep.max.commits" -> "3",
    // Archival of the data table waits for a metadata table compaction, so the metadata table
    // compacts every few commits (MDT_COMPACT_DELTA_COMMITS, default 4). 1000 avoids a
    // metadata table compaction crash some 1.2.1 setups hit, at the cost of the archive.
    "hoodie.metadata.compact.max.delta.commits" -> mdtCompact,
    "hoodie.compact.inline" -> (tableType == "MERGE_ON_READ").toString,
    "hoodie.compact.inline.max.delta.commits" -> "3",
    "hoodie.clustering.inline" -> clustering.toString,
    "hoodie.clustering.inline.max.commits" -> "1"
  )
}

for (version <- versions; (short, tableType) <- types; (lay, partitioned) <- layouts) {
  val name = s"fx_v${version}_${short}_$lay"
  if (only.isEmpty || only.split(",").contains(name)) {
    val path = s"$root/$name"
    println(s"==== $name -> $path")
    val parts3 = if (partitioned) Seq("a", "b", "c") else Seq("a")
    val parts4 = if (partitioned) Seq("a", "b", "c", "d") else Seq("a")
    def write(df: org.apache.spark.sql.DataFrame, clustering: Boolean = false,
              mode: SaveMode = SaveMode.Append, operation: String = "upsert",
              extra: Map[String, String] = Map.empty) =
      df.write.format("hudi").options(opts(name, tableType, version, partitioned, clustering, operation) ++ extra)
        .mode(mode).save(path)

    write(batch(0 until 30, parts3, 1L, "w1"), mode = SaveMode.Overwrite, operation = "insert")
    write(batch(0 until 10, parts3, 2L, "w2"))
    write(batch(5 until 20, parts3, 3L, "w3"))
    write(batch(30 until 40, parts4, 4L, "w4"))                      // new partition p=d
    write(batch(0 until 40 by 3, parts4, 5L, "w5"))
    write(batch(10 until 25, parts4, 6L, "w6"), clustering = true)  // one inline clustering
    write(batch(40 until 50, parts4, 7L, "w7"))
    write(batch(0 until 6, parts4, 8L, "w8"), operation = "delete")  // deletes
    write(batch(0 until 50 by 2, parts4, 9L, "w9"))

    // a rollback, as production gets one: a writer dies after its inflight file, and the
    // next write rolls the failed instant back (failed writes are cleaned eagerly)
    val timelineDir = if (version >= 8) s"$path/.hoodie/timeline" else s"$path/.hoodie"
    val failed = new java.text.SimpleDateFormat("yyyyMMddHHmmssSSS").format(new java.util.Date())
    val pending = if (short == "mor") Seq(s"$failed.deltacommit.requested", s"$failed.deltacommit.inflight")
                  else Seq(s"$failed.commit.requested", s"$failed.inflight")
    pending.foreach(f => Files.createFile(Paths.get(timelineDir, f)))
    Thread.sleep(1500)

    write(batch(0 until 50 by 5, parts4, 10L, "w10"))
    write(batch(1 until 50 by 4, parts4, 11L, "w11"))

    // Procedures start their own write client: keep it on this table version.
    spark.sql(s"set hoodie.write.table.version=$version")
    spark.sql("set hoodie.write.auto.upgrade=false")
    spark.sql(s"set hoodie.metadata.compact.max.delta.commits=$mdtCompact")
    spark.sql(s"drop table if exists $name")
    spark.sql(s"create table $name using hudi location '$path'")
    // a savepoint on the newest commit, after archival has run
    val latest = spark.sql(s"call show_commits(table => '$name', limit => 1)").collect()(0).getString(0)
    spark.sql(s"call create_savepoint(table => '$name', commit_time => '$latest')").show(false)
    // pending instants made by Hudi itself: a requested clustering, and on MOR a requested
    // compaction (needs a delta commit since the last compaction)
    if (short == "mor") {
      write(batch(2 until 50 by 7, parts4, 12L, "w12"), extra = Map("hoodie.compact.inline" -> "false"))
      spark.sql("set hoodie.compact.inline.max.delta.commits=1")
      spark.sql(s"call run_compaction(op => 'schedule', table => '$name')").show(false)
    }
    spark.sql(s"call run_clustering(table => '$name', op => 'schedule')").show(false)
    // one inflight write left by a writer that died, after every other instant
    Thread.sleep(1000)
    val dead = new java.text.SimpleDateFormat("yyyyMMddHHmmssSSS").format(new java.util.Date())
    val deadFiles = if (short == "mor") Seq(s"$dead.deltacommit.requested", s"$dead.deltacommit.inflight")
                    else Seq(s"$dead.commit.requested", s"$dead.inflight")
    deadFiles.foreach(f => Files.createFile(Paths.get(timelineDir, f)))
    println(s"==== built $name")
  }
}
println("FIXTURES DONE")
System.exit(0)
