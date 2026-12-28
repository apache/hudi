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

// Writes what Hudi's Java implementation answers on every service fixture, to
// $REF_ROOT/<table>/<name>.json:
//   the Spark SQL procedures the tools port: show_compaction, show_clustering, show_cleans
//   (active, and with the archive), show_cleans_metadata, show_clean_plans, show_rollbacks,
//   show_rollback_detail for each rollback, show_savepoints;
//   and, read through the Java timeline where no procedure exists: the archived instants, the
//   restores with their files, every compaction plan, and CompactionAdminClient's validation of
//   each pending compaction (hudi-cli compaction validate).
// The tables under $BROKEN_ROOT are copies with one planned log file deleted before validation.
// Run through build_service_fixtures.py.
import org.json4s._
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods.{compact, render}
import org.apache.hudi.client.CompactionAdminClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.common.table.timeline.HoodieInstant
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration
import scala.collection.JavaConverters._
import java.io.File
import java.nio.file.{Files, Paths}

val refRoot = sys.env("REF_ROOT")
val roots = Seq(sys.env("FIXTURE_ROOT"), sys.env("BROKEN_ROOT"))
spark.sql("set hoodie.write.auto.upgrade=false")
spark.sql("set hoodie.metadata.enable=false")

def toJ(v: Any): JValue = v match {
  case null => JNull
  case b: Boolean => JBool(b)
  case i: Int => JInt(i)
  case l: Long => JInt(l)
  case d: Double => JDouble(d)
  case s: Seq[_] => JArray(s.map(toJ).toList)
  case other => JString(other.toString)
}

def save(table: String, name: String, value: JValue): Unit = {
  val dir = new File(s"$refRoot/$table")
  dir.mkdirs()
  Files.write(Paths.get(dir.getPath, s"$name.json"), compact(render(value)).getBytes("UTF-8"))
}

def sqlRef(table: String, name: String, call: String): Unit = {
  val value: JValue = try {
    val df = spark.sql(call)
    val cols = df.columns.toList
    ("columns" -> cols) ~ ("rows" -> JArray(df.collect().toList.map(r =>
      JArray(cols.indices.map(i => toJ(r.get(i))).toList))))
  } catch {
    case e: Throwable => "error" -> JString(String.valueOf(e.getMessage).take(2000))
  }
  save(table, name, value)
}

def instantJ(i: HoodieInstant): JValue =
  ("time" -> i.requestedTime) ~ ("action" -> i.getAction) ~ ("state" -> i.getState.name)

val engine = new HoodieSparkEngineContext(spark.sparkContext)
for (root <- roots; dir <- Option(new File(root).listFiles).getOrElse(Array.empty).sortBy(_.getName)
     if new File(dir, ".hoodie").isDirectory) {
  val name = dir.getName
  val path = dir.getPath
  println(s"==== refs $name")
  spark.sql(s"drop table if exists $name")
  spark.sql(s"create table $name using hudi location '$path'")
  val meta = HoodieTableMetaClient.builder()
    .setConf(new HadoopStorageConfiguration(spark.sparkContext.hadoopConfiguration))
    .setBasePath(path).build()
  val active = meta.getActiveTimeline
  val broken = root == sys.env("BROKEN_ROOT")

  if (!broken) {
    sqlRef(name, "show_compaction", s"call show_compaction(table => '$name', limit => 1000)")
    sqlRef(name, "show_clustering",
      s"call show_clustering(table => '$name', limit => 1000, show_involved_partition => true)")
    sqlRef(name, "show_cleans", s"call show_cleans(table => '$name', limit => 1000)")
    sqlRef(name, "show_cleans_archived",
      s"call show_cleans(table => '$name', limit => 1000, showArchived => true)")
    sqlRef(name, "show_cleans_metadata", s"call show_cleans_metadata(table => '$name', limit => 100000)")
    sqlRef(name, "show_clean_plans", s"call show_clean_plans(table => '$name', limit => 1000)")
    sqlRef(name, "show_rollbacks", s"call show_rollbacks(table => '$name', limit => 1000)")
    sqlRef(name, "show_savepoints", s"call show_savepoints(table => '$name')")
    for (i <- active.getRollbackTimeline.filterCompletedInstants.getInstants.asScala)
      sqlRef(name, s"show_rollback_detail_${i.requestedTime}",
        s"call show_rollback_detail(table => '$name', instant_time => '${i.requestedTime}', limit => 100000)")

    save(name, "java_archived", JArray(meta.getArchivedTimeline.getInstants.asScala.toList.map(instantJ)))

    val restores = active.getRestoreTimeline.filterCompletedInstants.getInstants.asScala.toList.map { i =>
      val m = active.readRestoreMetadata(i)
      val files = m.getHoodieRestoreMetadata.asScala.toList.flatMap { case (removed, rbs) =>
        rbs.asScala.toList.flatMap(rb => rb.getPartitionMetadata.asScala.toList.flatMap { case (p, pm) =>
          pm.getSuccessDeleteFiles.asScala.map(f => JArray(List(removed, p, f, JBool(true)))) ++
            pm.getFailedDeleteFiles.asScala.map(f => JArray(List(removed, p, f, JBool(false))))
        })
      }
      ("time" -> i.requestedTime) ~ ("removed" -> m.getInstantsToRollback.asScala.toList) ~
        ("time_taken_ms" -> m.getTimeTakenInMillis.longValue) ~ ("files" -> JArray(files))
    }
    save(name, "java_restores", JArray(restores))

    // every compaction plan still on the active timeline, pending or completed
    val plans = active.getInstants.asScala.toList
      .filter(i => i.getAction == "compaction" || i.getAction == "commit").flatMap { i =>
        try {
          val req = meta.getInstantGenerator.getCompactionRequestedInstant(i.requestedTime)
          val plan = active.readCompactionPlan(req)
          Some(("time" -> i.requestedTime) ~ ("operations" -> plan.getOperations.size))
        } catch { case _: Throwable => None }
      }
    save(name, "java_compaction_plans", JArray(plans))
  }

  if (meta.getTableType.name == "MERGE_ON_READ") {
    val pending = active.filterPendingCompactionTimeline.getInstants.asScala.toList
    val admin = new CompactionAdminClient(engine, path)
    val results = pending.map { i =>
      if (broken) {
        // delete the first planned log file of the first operation
        val op = active.readCompactionPlan(i).getOperations.get(0)
        val log = new File(new File(path, op.getPartitionPath), op.getDeltaFilePaths.get(0))
        println(s"==== deleting ${log.getName}: ${log.delete()}")
      }
      val ops = admin.validateCompactionPlan(meta, i.requestedTime, 1).asScala.toList.map { r =>
        val error = if (r.getException.isPresent) String.valueOf(r.getException.get.getMessage) else null
        JArray(List(r.getOperation.getFileId, JBool(r.isSuccess), toJ(error)))
      }
      ("time" -> i.requestedTime) ~ ("operations" -> JArray(ops))
    }
    admin.close()
    save(name, "java_validate", JArray(results))
  }
}
println("FIXTURES DONE")
System.exit(0)
