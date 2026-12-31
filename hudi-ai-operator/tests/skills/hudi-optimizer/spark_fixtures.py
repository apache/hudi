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
"""Write and query the Hudi table matrix in one Spark application, recording a local event log."""

import itertools
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession


def exercise(spark, root, version, table_type, partitioned):
    name = f"orders_{version}_{table_type}_{int(partitioned)}"
    path = str(root / name)
    options = {
        "hoodie.table.name": name,
        "hoodie.write.table.version": str(version),
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.partitionpath.field": "region" if partitioned else "",
        "hoodie.datasource.write.operation": "insert",
        "hoodie.metadata.enable": "false",
        "hoodie.insert.shuffle.parallelism": "1",
    }
    if not partitioned:
        options["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    data = spark.range(8).selectExpr("id", "cast(id % 2 as string) as region", "id as ts")
    data.write.format("hudi").options(**options).mode("overwrite").save(path)

    hudi = spark._jvm.org.apache.hudi
    conf = hudi.storage.hadoop.HadoopStorageConfiguration(spark.sparkContext._jsc.hadoopConfiguration())
    meta = hudi.common.table.HoodieTableMetaClient.builder().setConf(conf).setBasePath(path).build()
    props = dict(meta.getTableConfig().getProps())
    assert int(props["hoodie.table.version"]) == version
    assert props["hoodie.table.type"] == table_type
    assert bool(props.get("hoodie.table.partition.fields")) == partitioned
    scan = spark.read.format("hudi").load(path).where("region = '0'").select("id")
    assert sorted(row.id for row in scan.collect()) == [0, 2, 4, 6]
    print(f"PASS {name}", flush=True)


def sampled_heap(path):
    peaks = {}
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            if event["Event"] == "SparkListenerTaskEnd":
                executor = event["Task Info"]["Executor ID"]
                metrics = event.get("Task Executor Metrics", {})
            elif event["Event"] == "SparkListenerStageExecutorMetrics":
                executor = event["Executor ID"]
                metrics = event["Executor Metrics"]
            else:
                continue
            heap = metrics.get("JVMHeapMemory", 0)
            if heap > 0:
                key = event["Stage ID"], event["Stage Attempt ID"], executor
                peaks[key] = max(heap, peaks.get(key, 0))
    return peaks


def check_log(path):
    scripts = Path(__file__).resolve().parents[3] / "skills" / "hudi-optimizer" / "scripts"

    def rows(tool):
        result = subprocess.check_output([sys.executable, "-B", str(scripts / f"{tool}.py"),
                                          "--event-log", str(path), "--limit", "-1"])
        report = json.loads(result)
        assert not report["truncated"]
        return [dict(zip(report["columns"], row)) for row in report["rows"]]

    stages = rows("event_log_analyze")
    assert any(row["operation"] == "WRITE_OPERATION" for row in stages)
    memory = rows("memory_budget")
    assert {(r["stageId"], r["attemptId"]) for r in stages} == {(r["stageId"], r["attemptId"]) for r in memory}
    assert all(r["executorId"] == "driver" and r["heapBudgetBytes"] is None for r in memory)
    peaks = sampled_heap(path)
    assert peaks == {(r["stageId"], r["attemptId"], r["executorId"]): r["heapPeakBytes"]
                     for r in memory if r["heapPeakBytes"] is not None}
    scans = rows("query_plan_analyze")
    assert len(scans) == len({r["executionId"] for r in scans}) == 16
    # Each case reads one file. The region filter prunes one partition in every second case.
    for i, row in enumerate(scans):
        assert row["filesRead"] == 1 and row["bytesRead"] > 0, row
        assert row["partitionsRead"] == (1 if i % 2 else None), row
    print(f"PASS {len(stages)} attempts, {len(memory)} memory rows, {len(scans)} scans")

    classpath = os.environ.get("HUDI_ANALYZER_CLASSPATH")
    if not classpath:
        print("Java comparison skipped. Set HUDI_ANALYZER_CLASSPATH to enable it.")
        return peaks
    with tempfile.TemporaryDirectory() as directory:
        report = Path(directory) / "reference.json"
        subprocess.run(["java", "-cp", classpath, "org.apache.hudi.utilities.HoodieSparkEventLogAnalyzer",
                        "--event-log", path.as_uri(), "--output", "JSON", "--output-file", str(report)], check=True)
        reference = json.loads(report.read_text(encoding="utf-8"))["stages"]
    assert len(stages) == len(reference)
    for row, stage in zip(stages, reference):
        observed = stage["observed"]
        expected = {**stage, **observed, "p50Millis": observed["taskDurationMillis"]["p50"],
                    "p95Millis": observed["taskDurationMillis"]["p95"]}
        for key in row.keys() - {"status", "failureReason"}:
            value = expected[key]
            assert row[key] == (None if value == -1 else value), (row["stageId"], key, row[key], value)
    print(f"PASS {len(stages)} stage attempts compared to Java")
    return peaks


if __name__ == "__main__":
    logs = Path(sys.argv[1]).resolve()
    logs.mkdir()
    session = (SparkSession.builder.appName("hudi-optimizer-fixtures")
               .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
               .config("spark.sql.warehouse.dir", (logs.parent / "warehouse").as_uri())
               .config("spark.hadoop.fs.defaultFS", "file:///")
               .config("spark.eventLog.enabled", "true")
               .config("spark.eventLog.rolling.enabled", "false")
               .config("spark.eventLog.dir", logs.as_uri())
               .config("spark.eventLog.compress", "false")
               .config("spark.eventLog.logStageExecutorMetrics", "true")
               .config("spark.executor.metrics.pollingInterval", "10ms")
               .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as tables:
            for case in itertools.product((6, 8, 9, 10), ("COPY_ON_WRITE", "MERGE_ON_READ"), (False, True)):
                exercise(session, Path(tables), *case)
    finally:
        session.stop()
    sampled = check_log(next(logs.glob("local-*")))
    assert sampled, "Expected a positive JVM heap sample in the local fixture"
    print(f"PASS {len(sampled)} executor heap peaks compared to raw metrics")
