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

// Builds the fixture tables of the lakehouse-hudi-tools integration tests, and the reference
// answers Spark gives on them. Run by build_fixtures.py, which sets the environment.
//
// For each table version in FIXTURE_VERSIONS, COW and MOR, partitioned and not:
//   three writes (insert, upsert, upsert that adds a nested column), synced to the Hive
//   metastore at HMS_URI after each write; then one more write with sync off, so the
//   catalog lags storage by one commit and, on partitioned tables, one partition.
// References under REF_ROOT/<table>/: show_table_properties, the Spark read schema, and the
// partitions Spark lists for the table. catalog_refs.scala adds what the metastore holds.
import org.apache.spark.sql.{DataFrame, SaveMode}
import org.apache.spark.sql.functions._
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

val root = sys.env("FIXTURE_ROOT")
val refRoot = sys.env("REF_ROOT")
val hmsUri = sys.env("HMS_URI")
val versions = sys.env.getOrElse("FIXTURE_VERSIONS", "6,8,9").split(",").map(_.trim.toInt).toSeq
val types = Seq("cow" -> "COPY_ON_WRITE", "mor" -> "MERGE_ON_READ")
val layouts = Seq("p" -> true, "np" -> false)
val db = "fx"

spark.sql(s"create database if not exists $db")

def batch(ids: Range, parts: Seq[String], ts: Long, tag: String, nested: Boolean): DataFrame = {
  val df = spark.createDataFrame(ids.map(i => (i, parts(i % parts.size), ts, s"$tag-$i", i * 1.5)))
    .toDF("id", "region", "ts", "name", "amount")
  if (nested) df.withColumn("address", struct(lit("street").as("street"), col("id").cast("int").as("zip")))
  else df
}

def opts(name: String, tableType: String, version: Int, partitioned: Boolean, sync: Boolean) = {
  val base = Map(
    "hoodie.table.name" -> name,
    "hoodie.datasource.write.table.type" -> tableType,
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.operation" -> "upsert",
    "hoodie.write.table.version" -> version.toString,
    "hoodie.write.auto.upgrade" -> "false",
    "hoodie.upsert.shuffle.parallelism" -> "2",
    "hoodie.insert.shuffle.parallelism" -> "2",
    // Hudi 1.2.1 can fail compacting the metadata table on a fresh table; keep it from compacting.
    "hoodie.metadata.compact.max.delta.commits" -> "1000",
    "hoodie.compact.inline" -> "false",
    "hoodie.datasource.hive_sync.enable" -> sync.toString,
    "hoodie.datasource.hive_sync.mode" -> "hms",
    "hoodie.datasource.hive_sync.metastore.uris" -> hmsUri,
    "hoodie.datasource.hive_sync.database" -> db,
    "hoodie.datasource.hive_sync.table" -> name
  )
  if (partitioned) base ++ Map(
    "hoodie.datasource.write.partitionpath.field" -> "region",
    "hoodie.datasource.write.hive_style_partitioning" -> "true",
    "hoodie.datasource.hive_sync.partition_fields" -> "region",
    "hoodie.datasource.hive_sync.partition_extractor_class" -> "org.apache.hudi.hive.MultiPartKeysValueExtractor")
  else base ++ Map(
    "hoodie.datasource.write.partitionpath.field" -> "",
    "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "hoodie.datasource.hive_sync.partition_extractor_class" -> "org.apache.hudi.hive.NonPartitionedExtractor")
}

def writeJson(path: String, json: String): Unit = {
  Files.createDirectories(Paths.get(path).getParent)
  Files.write(Paths.get(path), json.getBytes(StandardCharsets.UTF_8))
}

def rowsJson(df: DataFrame): String = df.toJSON.collect().mkString("[", ",", "]")

for (version <- versions; (short, tableType) <- types; (layout, partitioned) <- layouts) {
  val name = s"fx_v${version}_${short}_$layout"
  val path = s"$root/$name"
  println(s"==== $name -> $path")
  def write(df: DataFrame, sync: Boolean = true, mode: SaveMode = SaveMode.Append) =
    df.write.format("hudi").options(opts(name, tableType, version, partitioned, sync)).mode(mode).save(path)

  write(batch(0 until 20, Seq("eu", "us"), 1L, "w1", nested = false), mode = SaveMode.Overwrite)
  write(batch(5 until 15, Seq("eu", "us"), 2L, "w2", nested = false))
  write(batch(10 until 25, Seq("eu", "us"), 3L, "w3", nested = true))
  write(batch(25 until 30, Seq("apac"), 4L, "w4", nested = true), sync = false)

  val ref = s"$refRoot/$name"
  writeJson(s"$ref/show_table_properties.json",
    rowsJson(spark.sql(s"call show_table_properties(path => '$path', limit => 1000)")))
  writeJson(s"$ref/read_schema.json", spark.read.format("hudi").load(path).schema.json)
  // On a Hudi table, SHOW PARTITIONS is answered by the Hudi catalog from storage.
  val synced = if (tableType == "MERGE_ON_READ") s"${name}_rt" else name
  writeJson(s"$ref/storage_partitions.json",
    if (partitioned) rowsJson(spark.sql(s"show partitions $db.$synced")) else "[]")
  println(s"==== built $name")
}
println("FIXTURES DONE")
System.exit(0)
