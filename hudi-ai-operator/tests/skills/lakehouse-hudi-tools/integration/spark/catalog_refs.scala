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

// Records what the Hive metastore itself holds for each fixture table, through Spark's external
// catalog, which reads the metastore directly. (SHOW PARTITIONS and SHOW TBLPROPERTIES on a Hudi
// table are answered by the Hudi catalog from storage, so they are not the catalog's view.)
// Writes REF_ROOT/<table>/hms/<registration>.json. Run by build_fixtures.py.
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

val refRoot = sys.env("REF_ROOT")
val db = "fx"
val external = spark.sharedState.externalCatalog

def quote(s: String): String =
  "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

for (name <- external.listTables(db)) {
  val table = external.getTable(db, name)
  val parts = if (table.partitionColumnNames.isEmpty) Seq.empty
              else external.listPartitions(db, name)
  val json = Seq(
    "\"location\":" + quote(table.location.toString),
    "\"last_commit_time_sync\":" + table.properties.get("last_commit_time_sync").map(quote).getOrElse("null"),
    "\"partition_keys\":" + table.partitionColumnNames.map(quote).mkString("[", ",", "]"),
    "\"columns\":" + table.schema.fields.map(f => quote(f.name)).mkString("[", ",", "]"),
    "\"partitions\":" + parts.map(p => quote(p.location.toString)).mkString("[", ",", "]")
  ).mkString("{", ",", "}")
  val base = name.stripSuffix("_ro").stripSuffix("_rt")
  val out = Paths.get(refRoot, base, "hms", name + ".json")
  Files.createDirectories(out.getParent)
  Files.write(out, json.getBytes(StandardCharsets.UTF_8))
  println(s"==== $db.$name")
}
println("FIXTURES DONE")
System.exit(0)
