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

// Runs every CALL in $REF_ROOT/jobs.json in one Spark session and writes the rows, or the error,
// of each to $REF_ROOT/procedures.json. Each fixture is registered as a catalog table named
// after its folder, which is also its hoodie.table.name. Run by timeline_harness.py.
import org.json4s._
import org.json4s.jackson.JsonMethods.{compact, parse, render}

implicit val formats: Formats = DefaultFormats
val refRoot = sys.env("REF_ROOT")
val jobsJson = parse(scala.io.Source.fromFile(s"$refRoot/jobs.json").mkString)
val fixtures = (jobsJson \ "fixtures").extract[List[String]]
val jobs = (jobsJson \ "jobs").extract[List[Map[String, String]]]

// the CALLs only read; never let a procedure's write client upgrade a fixture
spark.sql("set hoodie.write.auto.upgrade=false")
for (path <- fixtures) {
  val name = new java.io.File(path).getName
  spark.sql(s"drop table if exists $name")
  spark.sql(s"create table $name using hudi location '$path'")
}

def toJ(v: Any): JValue = v match {
  case null => JNull
  case b: Boolean => JBool(b)
  case i: Int => JInt(i)
  case l: Long => JInt(l)
  case s: Short => JInt(s.toInt)
  case d: Double => JDouble(d)
  case f: Float => JDouble(f.toDouble)
  case other => JString(other.toString)
}

val results = jobs.map { job =>
  val id = job("id")
  try {
    val df = spark.sql(job("call"))
    val cols = df.columns.toList
    val rows = df.collect().toList.map(r => JArray(cols.indices.map(i => toJ(r.get(i))).toList))
    println(s"OK   $id (${rows.size} rows)")
    JObject("id" -> JString(id), "columns" -> JArray(cols.map(JString(_))), "rows" -> JArray(rows))
  } catch {
    case e: Throwable =>
      println(s"FAIL $id: ${e.getMessage}")
      JObject("id" -> JString(id), "error" -> JString(String.valueOf(e.getMessage).take(2000)))
  }
}
val out = new java.io.PrintWriter(s"$refRoot/procedures.json")
out.write(compact(render(JArray(results))))
out.close()
println("FIXTURES DONE")
System.exit(0)
