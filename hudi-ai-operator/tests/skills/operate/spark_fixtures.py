# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Optional local Spark check. Create disposable tables and never execute generated SQL."""

import itertools
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from test_operation_safety import plan as sample_plan

SCRIPTS = Path(__file__).resolve().parents[3] / "skills/operate/scripts"


def tool(name, plan, *args):
    proc = subprocess.run([sys.executable, str(SCRIPTS / f"{name}.py"), "--plan", "-", *args],
                          input=json.dumps(plan), capture_output=True, text=True, check=False)
    result = json.loads(proc.stdout)
    assert not proc.returncode, result
    return result


def check_procedures(spark):
    registry = spark._jvm.org.apache.spark.sql.hudi.command.procedures.HoodieProcedures
    for action in ("schedule-compaction", "schedule-clustering", "compaction", "clustering", "clean",
                   "archive", "create-savepoint", "delete-savepoint", "rollback", "restore", "repair-orphan-files"):
        book = tool("runbook_render", sample_plan(action))
        assert book["status"] == "REVIEW", book
        for _, _, sql, _ in book["rows"]:
            if sql:
                spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
                name = sql.split("(")[0].split()[1]
                params = registry.newBuilder(name).build().parameters()
                supplied = set(re.findall(r"(\w+) =>", sql))
                assert {p.name() for p in params if p.required()} <= supplied <= {p.name() for p in params}, sql
        print("Verified SQL for", action)


def exercise(spark, root, version, kind, partitioned):
    name = f"orders_{version}_{kind.lower()}_{int(partitioned)}"
    path = str(root / name)
    writer = (spark.range(4).selectExpr("id", "cast(id % 2 as string) as region", "id as ts")
              .write.format("hudi")
              .option("hoodie.table.name", name)
              .option("hoodie.write.table.version", version)
              .option("hoodie.datasource.write.table.type", kind)
              .option("hoodie.datasource.write.recordkey.field", "id")
              .option("hoodie.datasource.write.partitionpath.field", "region" if partitioned else "")
              .option("hoodie.datasource.write.operation", "insert")
              .option("hoodie.metadata.enable", "false")
              .option("hoodie.insert.shuffle.parallelism", 1))
    if not partitioned:
        writer = writer.option("hoodie.datasource.write.keygenerator.class",
                               "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
    writer.save(path)
    hudi = spark._jvm.org.apache.hudi
    conf = hudi.storage.hadoop.HadoopStorageConfiguration(spark.sparkContext._jsc.hadoopConfiguration())
    meta = hudi.common.table.HoodieTableMetaClient.builder().setConf(conf).setBasePath(path).build()
    rows = spark.sql(f"CALL show_table_properties(path => '{path}', limit => 1000)").collect()
    props = {row.key: row.value for row in rows}
    assert props == dict(meta.getTableConfig().getProps())
    assert int(props["hoodie.table.version"]) == version and props["hoodie.table.type"] == kind
    assert bool(props.get("hoodie.table.partition.fields")) == partitioned
    assert meta.getActiveTimeline().filterInflightsAndRequested().empty()
    assert meta.getActiveTimeline().getCleanerTimeline().empty()
    instant = meta.getCommitsTimeline().filterCompletedInstants().lastInstant().get().requestedTime()
    plan = {"table": name, "action": "create-savepoint", "instant": instant, "commits": [instant],
            "earliest_commit_to_retain": instant,
            "pending": [], "heartbeats": [], "savepoints": [], "complete": True,
            "writers_stopped": True, "lock_held": False, "writer_version": version, "readers_safe": True}
    check = tool("operation_precheck", dict(plan, properties=props))
    assert check["status"] == "REVIEW", check
    if version != 10:  # hudi==0.7.0 cannot open version 10
        assert tool("operation_precheck", plan, "--path", path)["rows"] == check["rows"]
    plan["properties"] = props
    assert tool("operation_preview", plan)["rows"][0][1] == instant
    runbook = tool("runbook_render", plan)
    assert runbook["status"] == "REVIEW", runbook
    assert any(row[2] and f"commit_time => '{instant}'" in row[2] for row in runbook["rows"])
    print("PASS", name)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        session = (SparkSession.builder.appName("operation-safety-fixtures")
                   .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                   .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
                   .config("spark.sql.warehouse.dir", (Path(tmp) / "warehouse").as_uri())
                   .config("spark.hadoop.fs.defaultFS", "file:///")
                   .config("spark.ui.enabled", "false").getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            check_procedures(session)
            for case in itertools.product((6, 8, 9, 10), ("COPY_ON_WRITE", "MERGE_ON_READ"), (False, True)):
                exercise(session, Path(tmp), *case)
        finally:
            session.stop()
