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

// Builds the table-service and recovery fixtures: COW and MOR, partitioned and not, at the
// table versions in $FIXTURE_VERSIONS (default 6,8,9). Every instant is made by Hudi itself.
//
// Phase 1, archived history: writes with early cleaning and archiving, an inline compaction
//   (MOR), an inline clustering and a rollback of a failed write, so that completed
//   compactions, cleans and rollbacks reach the archive.
// Phase 2, recovery: a savepoint, two more writes, a restore to that savepoint, one more
//   write and a second savepoint. Both savepoints stay, so nothing after the first is archived:
//   an inline clustering, a rollback of a failed write, (MOR) an inline compaction and a
//   rollback of a completed write follow and stay on the active timeline.
// Phase 3, pending: automatic cleaning off for three writes, then (MOR) a requested compaction,
//   a requested clean and a requested clustering. Each is scheduled only if Hudi finds work
//   for it; build_fixtures.py checks which ones exist.
// Run through build_fixtures.py.
import org.apache.spark.sql.SaveMode
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.common.model.TableServiceType
import org.apache.hudi.common.util.{Option => HOption}
import java.nio.file.{Files, Paths}

val root = sys.env("FIXTURE_ROOT")
val versions = sys.env.getOrElse("FIXTURE_VERSIONS", "6,8,9").split(",").map(_.trim.toInt).toSeq
val types = Seq("cow" -> "COPY_ON_WRITE", "mor" -> "MERGE_ON_READ")
val layouts = Seq("p" -> true, "np" -> false)

def batch(ids: Range, parts: Seq[String], ts: Long, tag: String) = {
  val rows = ids.map(i => (i, parts(i % parts.size), ts, s"$tag-$i"))
  spark.createDataFrame(rows).toDF("id", "p", "ts", "v")
}

def opts(name: String, tableType: String, version: Int, partitioned: Boolean): Map[String, String] = {
  val keys = if (partitioned) Map(
      "hoodie.datasource.write.partitionpath.field" -> "p",
      "hoodie.datasource.write.hive_style_partitioning" -> "true",
      "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.SimpleKeyGenerator")
    else Map(
      "hoodie.datasource.write.partitionpath.field" -> "",
      "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
  val base = keys ++ Map(
    "hoodie.table.name" -> name,
    "hoodie.datasource.write.table.type" -> tableType,
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.operation" -> "upsert",
    "hoodie.upsert.shuffle.parallelism" -> "2",
    "hoodie.insert.shuffle.parallelism" -> "2",
    "hoodie.write.auto.upgrade" -> "false",
    // after a restore, a version-6 MOR write fails to create its markers through the embedded
    // timeline server (404); direct markers avoid it
    "hoodie.write.markers.type" -> "DIRECT",
    "hoodie.embed.timeline.server" -> "false",
    // A known 1.2.1 crash when the metadata table compacts. Keeping it from compacting would also
    // stop archival on version 8 and above, so the fixtures run without a metadata table: the
    // tools read the timeline and the plans, not the metadata table.
    "hoodie.metadata.compact.max.delta.commits" -> "1000",
    "hoodie.metadata.enable" -> "false",
    // clean and archive early, so that every table has archived instants
    "hoodie.clean.commits.retained" -> "1",
    "hoodie.keep.min.commits" -> "2",
    "hoodie.keep.max.commits" -> "3",
    "hoodie.compact.inline" -> (tableType == "MERGE_ON_READ").toString,
    "hoodie.compact.inline.max.delta.commits" -> "3",
    "hoodie.clustering.inline.max.commits" -> "1",
    "hoodie.clustering.plan.strategy.sort.columns" -> "id"
  )
  base + ("hoodie.write.table.version" -> version.toString)
}

for (version <- versions; (short, tableType) <- types; (lay, partitioned) <- layouts) {
  val name = s"svc_v${version}_${short}_$lay"
  val path = s"$root/$name"
  println(s"==== $name -> $path")
  val parts = if (partitioned) Seq("a", "b", "c") else Seq("a")
  val o = opts(name, tableType, version, partitioned)
  def write(df: org.apache.spark.sql.DataFrame, extra: Map[String, String] = Map.empty,
            mode: SaveMode = SaveMode.Append) =
    df.write.format("hudi").options(o ++ extra).mode(mode).save(path)
  val timelineDir = if (version >= 8) s"$path/.hoodie/timeline" else s"$path/.hoodie"

  // phase 1
  write(batch(0 until 30, parts, 1L, "w1"), mode = SaveMode.Overwrite)
  write(batch(0 until 10, parts, 2L, "w2"))
  write(batch(5 until 20, parts, 3L, "w3"))
  write(batch(30 until 40, parts, 4L, "w4"))
  write(batch(0 until 40 by 3, parts, 5L, "w5"), Map("hoodie.clustering.inline" -> "true"))
  // a writer that died after its inflight file; the next write rolls it back
  val failed = new java.text.SimpleDateFormat("yyyyMMddHHmmssSSS").format(new java.util.Date())
  val pendingFiles = if (short == "mor") Seq(s"$failed.deltacommit.requested", s"$failed.deltacommit.inflight")
                     else Seq(s"$failed.commit.requested", s"$failed.inflight")
  pendingFiles.foreach(f => Files.createFile(Paths.get(timelineDir, f)))
  Thread.sleep(1500)
  write(batch(10 until 25, parts, 6L, "w6"))
  write(batch(40 until 50, parts, 7L, "w7"))
  write(batch(0 until 50 by 2, parts, 8L, "w8"))
  write(batch(1 until 50 by 4, parts, 9L, "w9"))
  write(batch(2 until 50 by 5, parts, 10L, "w10"))

  // phase 2: procedures start their own write client; keep it on this table version
  spark.sql(s"set hoodie.write.table.version=$version")
  spark.sql("set hoodie.write.auto.upgrade=false")
  spark.sql("set hoodie.metadata.compact.max.delta.commits=1000")
  spark.sql("set hoodie.metadata.enable=false")
  spark.sql("set hoodie.write.markers.type=DIRECT")
  spark.sql("set hoodie.embed.timeline.server=false")
  spark.sql(s"drop table if exists $name")
  spark.sql(s"create table $name using hudi location '$path'")
  def latestCommit(): String = spark.sql(s"call show_commits(table => '$name', limit => 1)")
    .collect()(0).getAs[String]("commit_time")
  val sp1 = latestCommit()
  spark.sql(s"call create_savepoint(table => '$name', commit_time => '$sp1', user => 'fixture', comments => 'before w11')").show(false)
  write(batch(0 until 20, parts, 11L, "w11"))
  write(batch(20 until 40, parts, 12L, "w12"))
  spark.sql(s"call rollback_to_savepoint(table => '$name', instant_time => '$sp1')").show(false)
  write(batch(0 until 50 by 7, parts, 13L, "w13"))
  val sp2 = latestCommit()
  spark.sql(s"call create_savepoint(table => '$name', commit_time => '$sp2', user => 'fixture', comments => 'after restore')").show(false)

  // completed table services and a rollback that stay on the active timeline: archival never
  // passes the earliest savepoint
  write(batch(0 until 50 by 4, parts, 14L, "w14"), Map("hoodie.clustering.inline" -> "true"))
  val failed2 = new java.text.SimpleDateFormat("yyyyMMddHHmmssSSS").format(new java.util.Date())
  val pending2 = if (short == "mor") Seq(s"$failed2.deltacommit.requested", s"$failed2.deltacommit.inflight")
                 else Seq(s"$failed2.commit.requested", s"$failed2.inflight")
  pending2.foreach(f => Files.createFile(Paths.get(timelineDir, f)))
  Thread.sleep(1500)
  write(batch(3 until 50 by 4, parts, 15L, "w15"), Map("hoodie.compact.inline.max.delta.commits" -> "1"))
  // a rollback that deletes files: roll back a completed write
  write(batch(0 until 50 by 6, parts, 15L, "w15b"), Map("hoodie.compact.inline" -> "false"))
  // through the write client: the rollback_to_instant procedure of 1.2.1 looks for
  // .hoodie/timeline, which a version-6 table does not have
  val toRollBack = latestCommit()
  val rbClient = new SparkRDDWriteClient(new HoodieSparkEngineContext(spark.sparkContext),
    HoodieWriteConfig.newBuilder().withPath(path)
      .withProps(scala.collection.JavaConverters.mapAsJavaMap(o)).build())
  try println("\n==== rolled back " + toRollBack + ": " + rbClient.rollback(toRollBack))
  finally rbClient.close()

  // phase 3
  val noClean = Map("hoodie.clean.automatic" -> "false", "hoodie.compact.inline" -> "false")
  write(batch(0 until 30 by 2, parts, 16L, "w16"), noClean)
  write(batch(1 until 30 by 2, parts, 17L, "w17"), noClean)
  write(batch(0 until 30 by 3, parts, 18L, "w18"), noClean)
  // the write client schedules with this table's settings (the procedures would use defaults)
  val cfg = HoodieWriteConfig.newBuilder().withPath(path)
    .withProps(scala.collection.JavaConverters.mapAsJavaMap(
      o ++ Map("hoodie.compact.inline.max.delta.commits" -> "1"))).build()
  // a pending compaction first (clustering then leaves out its file groups), then a clean and a
  // clustering; each scheduled by its own write client
  def schedule(label: String, f: SparkRDDWriteClient[_] => Any): Unit = {
    val client = new SparkRDDWriteClient(new HoodieSparkEngineContext(spark.sparkContext), cfg)
    try println(s"\n==== $label scheduled: " + f(client)) finally client.close()
  }
  if (short == "mor") schedule("compaction", _.scheduleCompaction(HOption.empty()))
  schedule("clean", _.scheduleTableService(HOption.empty(), TableServiceType.CLEAN))
  schedule("clustering", _.scheduleClustering(HOption.empty()))
  println(s"==== built $name")
}
println("FIXTURES DONE")
System.exit(0)
