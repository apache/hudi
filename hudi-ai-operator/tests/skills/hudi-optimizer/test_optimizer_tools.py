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
"""Offline CLI tests. Exercise the real argument parser and JSON writer in process."""

import gzip
import io
import json
import runpy
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[3] / "skills" / "hudi-optimizer" / "scripts"
TOOLS = ("event_log_analyze", "memory_budget", "query_plan_analyze", "workload_classify",
         "index_sizing", "capacity_size", "partition_estimate")
MIB = 1024**2


def encode(events):
    return "".join(json.dumps(e) + "\n" for e in events)


def job(number, description, group=""):
    return {"Event": "SparkListenerJobStart", "Job ID": number, "Stage IDs": [number],
            "Properties": {"spark.job.description": description, "spark.jobGroup.id": group}}


def stage(number=7, name="", attempt=0, failure=None, **info):
    return {"Event": "SparkListenerStageCompleted", "Stage Info": {
        "Stage ID": number, "Stage Attempt ID": attempt, "Stage Name": name, "Failure Reason": failure,
        "Submission Time": 20, "Completion Time": 100, **info}}


def task(duration=10, attempt=0, executor="1", reason="Success", metrics=None):
    return {"Event": "SparkListenerTaskEnd", "Stage ID": 7, "Stage Attempt ID": attempt,
            "Task End Reason": {"Reason": reason}, "Task Executor Metrics": metrics,
            "Task Info": {"Executor ID": executor, "Launch Time": 20, "Finish Time": 20 + duration},
            "Task Metrics": {"Executor Run Time": duration, "JVM GC Time": 2, "Memory Bytes Spilled": 100,
                             "Disk Bytes Spilled": 50}}


def scan(name="Scan parquet db.orders", metrics=("scan time",), **extra):
    return {"nodeName": name, "metrics": [{"name": label, "accumulatorId": i} for i, label in enumerate(metrics)], **extra}


def sql(plan, execution=1, adaptive=False):
    kind = "SQLAdaptiveExecutionUpdate" if adaptive else "SQLExecutionStart"
    return {"Event": "SparkListener" + kind, "executionId": execution, "sparkPlanInfo": plan}


def driver(*values, execution=1):
    return {"Event": "SparkListenerDriverAccumUpdates", "executionId": execution,
            "accumUpdates": [[i, v] for i, v in enumerate(values) if v is not None]}


def update(ms, partition=0, attempt=0, reason="Success"):
    event = task(attempt=attempt, reason=reason)
    event["Task Info"].update({"Index": partition, "Partition ID": partition,
                               "Accumulables": [{"Name": "scan time", "ID": 0, "Update": str(ms), "Value": "999"}]})
    return event


class OptimizerTest(unittest.TestCase):
    def cli(self, command, *args, stdin="", error=None):
        path = SCRIPTS / f"{command}.py"
        with patch.object(sys, "argv", [str(path), *map(str, args)]), patch.object(sys, "stdin", io.StringIO(stdin)), \
                patch.object(sys, "path", [str(SCRIPTS), *sys.path]), redirect_stdout(io.StringIO()) as out, \
                self.assertRaises(SystemExit) as exit_status:
            runpy.run_path(str(path), run_name="__main__")
        self.assertNotIn("DO_NOT_ECHO", out.getvalue())
        result = json.loads(out.getvalue())
        self.assertEqual(exit_status.exception.code, 1 if error else 0, result)
        self.assertEqual(result["command"], command)
        if error:
            self.assertEqual(result["error"]["code"], error)
            self.assertTrue(result["error"]["message"] and result["error"]["remedy"])
            self.assertNotIn("rows", result)
            return result
        cols, rows = result["columns"], result["rows"]
        self.assertEqual(result["engine"], "python")
        self.assertIsInstance(cols, list)
        self.assertIsInstance(rows, list)
        self.assertEqual(len(cols), len(set(cols)))
        self.assertEqual(result["row_count"], len(rows))
        self.assertGreaterEqual(result["total_rows"], len(rows))
        self.assertEqual(result["truncated"], result["total_rows"] > len(rows))
        for row in rows:
            self.assertIsInstance(row, list)
            self.assertEqual(len(row), len(cols))
        result["rows"] = [dict(zip(cols, row)) for row in rows]
        return result

    def log(self, tool, events, *args, error=None):
        return self.cli(tool, "--event-log", "-", *args, stdin=encode(events), error=error).get("rows")

    def query(self, events, *args, error=None):
        return self.log("query_plan_analyze", events, *args, error=error)

    def test_contract_and_errors(self):
        for name in TOOLS:
            with self.subTest(tool=name):
                source = (SCRIPTS / f"{name}.py").read_text(encoding="utf-8")
                self.assertRegex(source, r"# Tool: metadata \| Formats: .+ \| Backends: python \| Benefits from Spark: no")
                self.cli(name, error="INVALID_ARGUMENT")
        self.cli("memory_budget", "--event-log", "-", "--input", "s3://DO_NOT_ECHO", error="INVALID_ARGUMENT")
        self.cli("query_plan_analyze", "--sql-ui", "-", "--execution-id", "DO_NOT_ECHO", error="INVALID_ARGUMENT")
        self.cli("index_sizing", "--records", 100, "--codec", "DO_NOT_ECHO", error="INVALID_ARGUMENT")
        self.cli("event_log_analyze", "--event-log", "/missing/DO_NOT_ECHO", error="INPUT_ERROR")
        self.cli("memory_budget", "--event-log", "-", stdin="bad", error="INVALID_EVENT_LOG")
        self.log("memory_budget", [{"Event": "SparkListenerApplicationStart"}] * 2, error="INVALID_EVENT_LOG")
        self.log("event_log_analyze", [job(1, "x")], error="NO_STAGE_DATA")
        self.log("event_log_analyze", [], "--limit", 0, error="INVALID_ARGUMENT")
        for suffix in (".lz4", ".lzf", ".snappy", ".zstd", ".zst", ".zstd.compact"):
            self.cli("memory_budget", "--event-log", "sample" + suffix, error="CAPABILITY_NOT_AVAILABLE")

    def test_task_metrics_and_retries(self):
        log = [job(7, "HoodieWriteHelper:Tagging: DO_NOT_ECHO"), task(reason="TaskResultLost"),
               stage(failure="FetchFailed DO_NOT_ECHO"), task(0, 1, reason="TaskKilled"),
               task(70, 1), task(70, 1, reason="Resubmitted"), task(10, 1), stage(attempt=1)]
        failed, retry = self.log("event_log_analyze", log)
        self.assertEqual((failed["status"], failed["failureReason"], failed["tasksFailed"]), ("failed", "FetchFailed", 1))
        self.assertEqual((retry["attemptId"], retry["status"], retry["durationMillis"]), (1, "succeeded", 80))
        self.assertEqual((retry["tasksSucceeded"], retry["tasksKilled"]), (2, 1))
        self.assertEqual((retry["p50Millis"], retry["p95Millis"], retry["skewRatio"]), (10, 70, 7))
        self.assertEqual((retry["executorRunTimeMillis"], retry["jvmGcTimeMillis"]), (80, 6))
        self.assertEqual((retry["memoryBytesSpilled"], retry["diskBytesSpilled"]), (300, 150))
        row, = self.log("event_log_analyze", [task(0)])
        self.assertEqual((row["status"], row["skewRatio"], row["durationMillis"]), ("incomplete", None, None))

    def test_java_mapping(self):
        cases = [
            ("Tagging: t", "HoodieWriteHelper", "SparkMetadataTableGlobalRecordLevelIndex.java",
             "DEDUP_AND_INDEX_TAGGING", "recordIndexLookup", "WRITE_OPERATION", "module"),
            ("SparkUpsertCommitActionExecutor:Building workload profile:t", "", "HoodieBloomIndex",
             "DEDUP_AND_INDEX_TAGGING", "bloomIndexLookup", "WRITE_OPERATION", "module"),
            ("HoodieCompactor:Compacting file slices: t", "", "",
             "EXECUTION", "compaction", "COMPACTION", "module"),
            ("Perform cleaning of table: t", "", "", "EXECUTION", "cleaning", "CLEANING", "sequence"),
            ("Clustering records for t", "", "", "EXECUTION", "clustering", "CLUSTERING", "sequence"),
            ("Listing 123 partitions from filesystem", "", "", "METADATA_TABLE_WRITE", None, "INDEXING", "sequence"),
            ("FSUtils:Parallel listing paths /t/.hoodie/metadata/files", "", "",
             "METADATA_TABLE_WRITE", "metadataListing", "INDEXING", "sequence"),
            ("Listing leaf files for t", "", "SparkStreamingMetadataWriteHandler",
             "UNKNOWN", "streamingMetadataWrite", "UNKNOWN", "none"),
            ("Other:Doing something", "", "", "UNKNOWN", None, "UNKNOWN", "none"),
        ]
        log = [e for i, (desc, group, name, *_) in enumerate(cases) for e in (job(i, desc, group), stage(i, name))]
        rows = self.log("event_log_analyze", log)
        self.assertEqual([(r["phase"], r["subPhase"], r["operation"], r["operationSource"]) for r in rows],
                         [case[3:] for case in cases])

    def test_stage_owner_and_labels_are_fixed_at_submission(self):
        tagging = job(0, "HoodieWriteHelper:Tagging: t")
        cleaning = job(1, "CleanActionExecutor:Perform cleaning of table: t")
        tagging["Stage IDs"] = cleaning["Stage IDs"] = [7]
        submitted = {"Event": "SparkListenerStageSubmitted", "Stage Info": {"Stage ID": 7},
                     "Properties": tagging["Properties"]}
        retry = {**submitted, "Stage Info": {"Stage ID": 7, "Stage Attempt ID": 1},
                 "Properties": cleaning["Properties"]}
        for first in ([tagging, submitted, cleaning], [tagging, cleaning, submitted]):
            log = [*first, stage(7, failure="FetchFailed"), retry, stage(7, attempt=1)]
            rows = self.log("event_log_analyze", log)
            self.assertEqual([(r["jobId"], r["operation"], r["phase"]) for r in rows],
                             [(0, "WRITE_OPERATION", "DEDUP_AND_INDEX_TAGGING"), (1, "CLEANING", "EXECUTION")])

    def test_rolling_log_and_restore(self):
        with tempfile.TemporaryDirectory() as folder:
            parts = Path(folder)
            log = [e for i in range(3) for e in (job(i, "RollbackHelper:Perform rollback actions: t"), stage(i))]
            (parts / "events_9_app").write_text(encode(log[:2]))
            (parts / "events_10_app.gz").write_bytes(gzip.compress(encode(log[2:]).encode() + b'{"Event":"\xe5'))
            result = self.cli("event_log_analyze", "--event-log", folder, "--stage-id", 1)
            self.assertEqual(result["rows"][0]["operation"], "RESTORE")
            self.assertIn("earlier parts", str(result["notes"]))
            self.assertIn("Skipped 1", str(result["notes"]))
            (parts / "events_11_other").write_text(encode(log))
            self.cli("event_log_analyze", "--event-log", folder, error="INVALID_EVENT_LOG")

    def test_compacted_log_and_gaps(self):
        with tempfile.TemporaryDirectory() as folder:
            parts = Path(folder)
            start = {"Event": "SparkListenerApplicationStart"}
            for name, events in [("1_app", [start]), ("2_app", [task()]), ("2_app.compact", [start, task()]),
                                 ("3_app", [stage()])]:
                (parts / ("events_" + name)).write_text(encode(events))
            result = self.cli("event_log_analyze", "--event-log", folder)
            self.assertIn("compacted", str(result["notes"]))
            self.assertEqual(result["rows"][0]["tasksSucceeded"], 1)
            (parts / "events_5_app").write_text(encode([stage(9)]))
            self.cli("event_log_analyze", "--event-log", folder, error="INVALID_EVENT_LOG")

    def test_limit_is_a_prefix_even_for_out_of_order_events(self):
        log = [stage(9), stage(7, attempt=1), task(20, 1), task(12, executor="2"), task(14), stage(7)]
        for command, count in [("memory_budget", 4), ("event_log_analyze", 3)]:
            full = self.log(command, log, "--limit", -1)
            limited = self.cli(command, "--event-log", "-", "--limit", 1, stdin=encode(log))
            self.assertEqual((limited["total_rows"], limited["rows"]), (count, full[:1]))
            self.assertEqual(full[0]["attemptId"], 0)

    def test_executor_peaks_are_per_attempt(self):
        settings = {"spark.executor.memory": "1g", "spark.executor.memoryOverhead": "384",
                    "spark.memory.offHeap.enabled": "true", "spark.memory.offHeap.size": str(256 * MIB)}
        log = [{"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": settings},
               {"Event": "SparkListenerStageExecutorMetrics", "Stage ID": 7, "Executor ID": "1",
                "Executor Metrics": {"JVMHeapMemory": 650 * MIB, "JVMOffHeapMemory": 96 * MIB, "OffHeapUnifiedMemory": 0}},
               task(metrics={"JVMHeapMemory": 600 * MIB, "OffHeapUnifiedMemory": 80 * MIB}),
               task(attempt=1, metrics={"JVMHeapMemory": 800 * MIB}), task(attempt=1, executor="2")]
        a, b, c = self.log("memory_budget", log)
        self.assertEqual((a["heapPeakBytes"], a["offHeapHeadroomBytes"]), (650 * MIB, 176 * MIB))
        self.assertEqual((a["overheadBudgetBytes"], a["overheadEvidence"]), (384 * MIB, "partial"))
        self.assertEqual((b["attemptId"], b["heapHeadroomBytes"], b["offHeapPeakBytes"]), (1, 224 * MIB, None))
        self.assertEqual((c["executorId"], c["heapPeakBytes"], c["heapHeadroomBytes"]), ("2", None, None))

    def test_unsampled_and_driver(self):
        start = {"Event": "SparkListenerTaskStart", "Stage ID": 7, "Task Info": {"Executor ID": "1"}}
        env = {"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {"spark.executor.memory": "1g"}}
        log = [env, start, task(executor="2", metrics={"JVMHeapMemory": -1, "OffHeapUnifiedMemory": 0}),
               task(executor="3", metrics={"JVMHeapMemory": 0, "OffHeapUnifiedMemory": 0}),
               task(executor="driver", metrics={"JVMHeapMemory": 12, "OffHeapUnifiedMemory": 0})]
        rows = self.log("memory_budget", log)
        self.assertEqual([r["heapPeakBytes"] for r in rows], [None, None, None, 12])
        self.assertEqual([r["offHeapPeakBytes"] for r in rows], [None, None, None, 0])
        self.assertEqual(rows[0]["heapBudgetBytes"], 1024 * MIB)
        self.assertIsNone(rows[-1]["heapBudgetBytes"])
        self.assertEqual(self.log("event_log_analyze", [start])[0]["status"], "incomplete")

    def test_profile_precedence_and_units(self):
        props = {"spark.executor.memory": "1500000000b", "spark.yarn.executor.memoryOverhead": "384",
                 "spark.memory.offHeap.enabled": "true", "spark.memory.offHeap.size": "100000000"}
        env = {"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": props}
        default = {"Event": "SparkListenerResourceProfileAdded", "Resource Profile Id": 0,
                   "Executor Resource Requests": {"offHeap": {"Amount": 95}}}
        custom = {**default, "Resource Profile Id": 1,
                  "Executor Resource Requests": {"offHeap": {"Amount": 128}, "memory": {"Amount": 2048}}}
        registered = {"Event": "SparkListenerExecutorAdded", "Executor ID": "1", "Executor Info": {"Resource Profile Id": 0}}
        samples = {"OffHeapUnifiedMemory": 99_900_000, "JVMOffHeapMemory": 599_950_000}
        events = [default, custom, registered, stage(**{"Resource Profile Id": 1}), task(metrics=samples),
                  task(executor="2"), task(attempt=1, executor="2")]
        a, b, c = self.log("memory_budget", [env, *events])
        self.assertEqual((a["heapBudgetBytes"], a["overheadBudgetBytes"]), (1430 * MIB, 384 * MIB))
        self.assertEqual(a["offHeapHeadroomBytes"], 100_000)
        self.assertEqual((b["heapBudgetBytes"], b["offHeapBudgetBytes"]), (2048 * MIB, 128 * MIB))
        self.assertIsNone(c["offHeapBudgetBytes"])
        props["spark.executor.memoryOverhead"] = "600000000b"
        row, = self.log("memory_budget", [env, task(metrics=samples)])
        self.assertEqual((row["overheadBudgetBytes"], row["overheadEvidence"]), (572 * MIB, "non_heap_alone_above_budget"))
        for settings in ({}, {"spark.unsafe.offHeap": "false"}, {"spark.memory.offHeap.enabled": "false"}):
            rows = self.log("memory_budget", [{**env, "Spark Properties": settings}, *events])
            self.assertEqual(rows[1]["offHeapBudgetBytes"], 0)
        self.assertIsNone(self.log("memory_budget", events)[1]["offHeapBudgetBytes"])

    def test_stage_filter_does_not_hide_profile_ambiguity(self):
        env = {"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {"spark.executor.memory": "1g"}}
        for other in [stage(8, **{"Resource Profile Id": 1}),
                      {"Event": "SparkListenerExecutorAdded", "Executor ID": "1", "Executor Info": {"Resource Profile Id": 9}}]:
            row, = self.log("memory_budget", [env, task(), other], "--stage-id", 7)
            self.assertIsNone(row["heapBudgetBytes"])

    def test_explain_scan_identity_and_pruning(self):
        for label in ("FileScan hoodie-parquet", "BatchScan", "Scan parquet"):
            plan = f"== Physical Plan ==\n+- {label} db.orders[id] PartitionFilters: [region = DO_NOT_ECHO]"
            row, = self.cli("query_plan_analyze", "--explain", "-", stdin=plan)["rows"]
            self.assertEqual((row["table"], row["scan"], row["partitionFilters"]), ("db.orders", label, True))
            for field in ("filesRead", "bytesRead", "partitionsPruned", "dataSkippingApplied", "scanTimeMillis"):
                self.assertIsNone(row[field])
        self.cli("query_plan_analyze", "--explain", "-", stdin="Scan ExistingRDD[id]", error="NO_SCAN")
        row, = self.cli("query_plan_analyze", "--explain", "-", stdin="BatchScan /tmp/DO_NOT_ECHO[id]")["rows"]
        self.assertIsNone(row["table"])

    def test_adaptive_plan_keeps_filter_subquery_and_omits_cached_input(self):
        simple = """+- == Final Plan ==
   +- Scan In-memory table orders
      :- InMemoryRelation
      :  +- FileScan parquet db.orders[id]
      +- Subquery subquery#7
         +- == Final Plan ==
            FileScan parquet db.items[id]
         +- == Initial Plan ==
            FileScan parquet db.old[id]
+- == Initial Plan ==
   FileScan parquet db.old[id]"""
        formatted = """ReusedExchange (1)
(1) ReusedExchange [Reuses operator id: 3]
===== Adaptively Optimized Out Exchanges =====
Subplan:1
BroadcastExchange (3)
+- Scan parquet db.items (2)
(2) Scan parquet db.items
(3) BroadcastExchange"""
        for text in (simple, formatted, formatted.replace("Subplan:1", "Subquery:1 Hosting operator id = 1")):
            row, = self.cli("query_plan_analyze", "--explain", "-", stdin=text)["rows"]
            self.assertEqual(row["table"], "db.items")

    def test_ui_formats_and_directory_units(self):
        label = ("<b>Scan parquet</b><br>number of files read: 1,200<br>size of files read: 2.5 MiB"
                 "<br>number of partitions read: 3<br>scan time total (min, med, max (stageId: taskId))<br>1.5 s (0 ms)")
        desc = "FileScan parquet [id] Location: HoodieFileIndex(1 paths)[s3://DO_NOT_ECHO], PartitionFilters: [region]"
        page = f'4 [label="{label}"];<div id="plan-meta-data-4">{desc}</div>'
        node = {"nodeId": 4, "nodeName": "Scan parquet", "metrics": [
            {"name": "number of files read", "value": "1200"}, {"name": "number of partitions read", "value": "3"},
            {"name": "size of files read", "value": "2.5 MiB"}, {"name": "scan time", "value": "1500 ms"}]}
        rest = {"nodes": [node], "planDescription": desc}
        for text in (page, json.dumps(rest)):
            row, = self.cli("query_plan_analyze", "--sql-ui", "-", "--total-partitions", 2, stdin=text)["rows"]
            self.assertEqual((row["filesRead"], row["bytesRead"], row["scanTimeMillis"]), (1200, 2621440, 1500))
            self.assertEqual((row["nodeId"], row["partitionFilters"], row["bytesBasis"]), (4, True, "spark_delegate_size"))
            self.assertIsNone(row["partitionsPruned"])
        rest["nodes"] = []
        row, = self.cli("query_plan_analyze", "--sql-ui", "-", stdin=json.dumps(rest))["rows"]
        self.assertEqual(row["scanStatus"], "unknown")

    def test_ui_metric_boundaries(self):
        text = """Scan parquet orders
scan time: 0 ms
HashAggregate
number of output rows: 12
BatchScan db.items
number of files read: 5
bytes read: 5341
data skipping applied: true"""
        a, b = self.cli("query_plan_analyze", "--sql-ui", "-", stdin=text)["rows"]
        self.assertEqual((a["scanStatus"], a["scanTimeMillis"]), ("unknown", 0))
        self.assertEqual((b["scanStatus"], b["filesRead"], b["bytesRead"], b["bytesBasis"]),
                         ("observed", 5, 5341, "bytes_read"))
        self.assertTrue(b["dataSkippingApplied"])
        self.cli("query_plan_analyze", "--sql-ui", "-", "--total-partitions", 10, stdin=text, error="INVALID_ARGUMENT")

    def test_copied_ui_description_belongs_to_its_scan(self):
        for index, basis, pruned in [("HoodieFileIndex", "spark_delegate_size", None),
                                     ("InMemoryFileIndex", "selected_file_size", 2)]:
            text = (f"Scan parquet db.orders\nLocation: {index}(1 paths)[s3://DO_NOT_ECHO]\n"
                    "PartitionFilters: [region]\nnumber of partitions read: 2\nsize of files read: 10 KiB")
            row, = self.cli("query_plan_analyze", "--sql-ui", "-", "--total-partitions", 4, stdin=text)["rows"]
            self.assertEqual((row["partitionFilters"], row["bytesBasis"], row["partitionsPruned"]), (True, basis, pruned))

    def test_ui_cache_and_runtime_evidence(self):
        html = ('1 [label="InMemoryTableScan"]; 2 [label="Scan parquet t<br>scan time: 0 ms"]; 2-&gt;1;'
                '3 [label="Scan parquet u<br>number of files read: 2"];')
        row, = self.cli("query_plan_analyze", "--sql-ui", "-", stdin=html)["rows"]
        self.assertEqual((row["table"], row["scanStatus"]), ("u", "selected"))
        self.assertIsNone(row["dataSkippingApplied"])

    def test_directory_count_and_explicit_zero(self):
        plan = scan("Scan HudiFileGroup", ("number of files read", "number of partitions read"))
        args = ["--total-partitions", 10]
        for files, read, flags, expected in [(9, 3, [], None), (9, 3, ["--one-directory-per-partition"], 7),
                                            (0, 0, [], 10)]:
            row, = self.query([sql(plan), driver(files, read)], *args, *flags)
            self.assertEqual((row["scanStatus"], row["partitionsPruned"]), ("selected", expected))
        self.query([sql(plan), driver(9, 12)], *args, "--one-directory-per-partition", error="INVALID_ARGUMENT")

    def test_scan_counts_successful_tasks_once(self):
        log = [sql(scan()), update(20, reason="TaskResultLost"), update(10), update(50),
               update(90, 1, reason="TaskKilled"), update(5, 1), stage()]
        row, = self.query(log)
        self.assertEqual(row["scanTimeMillis"], 15)

    def test_uncertain_task_totals_preserve_driver_metrics(self):
        plan = scan(metrics=("scan time", "number of files read", "size of files read"))
        for events in ([update(10), stage(), update(20, attempt=1), stage(attempt=1)],
                       [update(10), stage(failure="FetchFailed")],
                       [update(10), update(10, reason="Resubmitted"), stage()], [update(10)]):
            # A different stage cannot turn a partial result for this counter into a total.
            log = [sql(plan), driver(None, 3, 1024), *events, {**update(5), "Stage ID": 8}, stage(8)]
            row, = self.query(log)
            self.assertIsNone(row["scanTimeMillis"])
            self.assertEqual((row["filesRead"], row["bytesRead"], row["scanStatus"]), (3, 1024, "selected"))

    def test_aqe_reuse_and_cache(self):
        source = scan()
        cached = {"nodeName": "Scan In-memory table orders", "children": [source]}
        self.assertEqual(self.query([sql(cached)]), [])
        for parent in ("ReusedExchange", "ReusedSubquery", "InMemoryTableScan"):
            reused = {"nodeName": parent, "children": [source]}
            join = {"nodeName": "Join", "children": [source, reused, scan("Scan parquet other", ())]}
            empty = {"nodeName": "LocalTableScan"}
            for initial, final in [(join, empty), (empty, reused)]:
                row, = self.query([sql(initial), update(14), stage(), sql(final, adaptive=True)])
                self.assertEqual((row["table"], row["scanTimeMillis"]), ("db.orders", 14))

    def test_query_ownership_and_late_job_end(self):
        plan = scan()
        first, second = job(7, ""), job(8, "")
        for i, event in enumerate((first, second), 1):
            event["Properties"]["spark.sql.execution.id"] = str(i)
        later = {**update(9), "Stage ID": 8}
        events = [sql(plan), first, {"Event": "SparkListenerSQLExecutionEnd", "executionId": 1}, sql(plan, 2), second,
                  update(17), update(18, 1), stage(), {"Event": "SparkListenerJobEnd", "Job ID": 7}, later, stage(8)]
        rows = self.query(events)
        self.assertEqual([(r["executionId"], r["scanTimeMillis"]) for r in rows], [(1, 35), (2, 9)])
        self.assertEqual(self.query(events, "--execution-id", 2), rows[1:])
        self.query(events, "--execution-id", 3, error="NO_SCAN")
        row, = self.query([sql(plan), job(7, "Other"), update(88), stage()])
        self.assertIsNone(row["scanTimeMillis"])

    def test_job_start_before_first_adaptive_plan(self):
        # A truncated log can omit SQLExecutionStart. The next query has no JobStart.
        first = job(7, "")
        first["Properties"]["spark.sql.execution.id"] = "1"
        events = [first, sql(scan(), adaptive=True), update(5), stage(), {"Event": "SparkListenerJobEnd", "Job ID": 7},
                  {"Event": "SparkListenerSQLExecutionEnd", "executionId": 1}, sql(scan(), 2),
                  {**update(42), "Stage ID": 8}, stage(8)]
        self.assertEqual([(r["executionId"], r["scanTimeMillis"]) for r in self.query(events)], [(1, 5), (2, 42)])

    def test_concurrent_stage_submitted_before_first_adaptive_plan(self):
        # Execution 2 has no SQLExecutionStart. Its stage is already running when AQE reveals the scan.
        first = job(7, "")
        first["Properties"]["spark.sql.execution.id"] = "2"
        submitted = {"Event": "SparkListenerStageSubmitted", "Stage Info": {"Stage ID": 7}}
        events = [sql(scan()), first, submitted, sql(scan(), 2, adaptive=True), update(9), update(7, 1), stage(),
                  {"Event": "SparkListenerJobEnd", "Job ID": 7}, {"Event": "SparkListenerSQLExecutionEnd", "executionId": 2}]
        rows = self.query(events)
        self.assertEqual([(r["executionId"], r["scanTimeMillis"]) for r in rows], [(2, 16), (1, None)])
        self.assertEqual(self.query(events, "--execution-id", 2), rows[:1])

    def test_nanoseconds_sum_before_conversion(self):
        plan = scan()
        plan["metrics"][0]["metricType"] = "nsTiming"
        for times, ms in [([700_000], 0), ([36_500_000, 36_500_000], 73)]:
            row, = self.query([sql(plan), *(update(t, i) for i, t in enumerate(times)), stage()])
            self.assertEqual((row["scanStatus"], row["scanTimeMillis"]), ("observed", ms))

    def test_workload_boundaries(self):
        base = ["--table-type", "COPY_ON_WRITE", "--deletes", 0, "--partitions", 10]
        for updates, pattern in [(0, "append_only"), (9, "insert_heavy"), (10, "mixed"), (50, "update_heavy")]:
            row, = self.cli("workload_classify", *base, "--inserts", 100 - updates, "--updates", updates)["rows"]
            self.assertEqual(row["writePattern"], pattern)
            self.assertEqual(row["mutationShare"], updates / 100)
            self.assertIsNone(row["highAmplification"])
        row, = self.cli("workload_classify", "--table-type", "COPY_ON_WRITE", "--partitions", 10,
                        "--inserts", 50, "--updates", 1, "--deletes", 49)["rows"]
        self.assertEqual((row["writePattern"], row["mutationShare"]), ("update_heavy", 0.5))
        counts = [*base, "--updates", 100, "--inserts", 0, "--write-amplification", 4]
        for recent, touched, locality in [(80, 5, "recent"), (79, 5, "spread"), (79, 4, "localized")]:
            row, = self.cli("workload_classify", *counts, "--updated-partitions", touched,
                            "--recent-updates", recent)["rows"]
            self.assertEqual(row["updateLocality"], locality)
            self.assertTrue(row["highAmplification"])
        self.cli("workload_classify", *counts, "--updated-partitions", 11, error="INVALID_ARGUMENT")
        self.cli("workload_classify", *counts, "--recent-updates", 101, error="INVALID_ARGUMENT")
        row, = self.cli("workload_classify", "--table-type", "MERGE_ON_READ", "--updates", 0,
                        "--inserts", 0, "--deletes", 0, "--partitions", 0)["rows"]
        self.assertIsNone(row["mutationShare"])
        self.assertEqual(row["writePattern"], "no_writes")
        self.cli("workload_classify", *base, "--inserts", 0, "--updates", 0,
                 "--write-amplification", 5, error="INVALID_ARGUMENT")
        row, = self.cli("workload_classify", "--table-type", "merge-on-read", "--updates", 4,
                        "--inserts", 1, "--deletes", 5, "--partitions", 0)["rows"]
        self.assertEqual((row["writePattern"], row["tableShape"], row["updateLocality"]),
                         ("delete_heavy", "dimension_like", "unpartitioned"))
        deleted = ["--table-type", "COPY_ON_WRITE", "--updates", 0, "--inserts", 0, "--deletes", 5, "--partitions", 1]
        row, = self.cli("workload_classify", *deleted, "--write-amplification", 0)["rows"]
        self.assertEqual((row["writeAmplification"], row["highAmplification"]), (0, False))
        for value in (-1, "nan", "inf"):
            self.cli("workload_classify", *deleted, "--write-amplification", value, error="INVALID_ARGUMENT")

    def test_record_index_sizing(self):
        # 8 bytes of framing + ceil(1.30 * 0.5 * 36) = 32 bytes, 10 records/group.
        args = ["--records", 123, "--key-bytes", 36, "--codec", "zstd", "--compression-ratio", 0.5,
                "--current-groups", 12, "--current-bytes", 4000, "--group-bytes", 320]
        row, = self.cli("index_sizing", *args)["rows"]
        self.assertEqual((row["entryBytes"], row["estimatedBytes"], row["bytesDelta"]), (32, 3936, -64))
        self.assertEqual((row["estimatedGroups"], row["groupsDelta"]), (24, 12))
        row, = self.cli("index_sizing", *args, "--file-id-encoding", "raw-string")["rows"]
        self.assertEqual((row["entryBytes"], row["estimatedGroups"]), (48, 41))
        row, = self.cli("index_sizing", "--records", 123, "--file-id-encoding", "raw-string",
                        "--entry-bytes", 77)["rows"]
        self.assertEqual(row["entryBytes"], 77)
        self.cli("index_sizing", *args, "--partitioned", error="INVALID_ARGUMENT")
        row, = self.cli("index_sizing", "--partitioned", "--records", 123,
                        "--entry-bytes", 32, "--group-bytes", 320)["rows"]
        self.assertEqual((row["scope"], row["bound"], row["estimatedGroups"]), ("partition", "maximum", 10))
        row, = self.cli("index_sizing", "--records", 0)["rows"]
        self.assertEqual((row["entryBytes"], row["bound"], row["estimatedGroups"]), (48, "minimum", 10))
        row, = self.cli("index_sizing", *args, "--min-groups", 6, "--max-groups", 6)["rows"]
        self.assertEqual((row["bound"], row["estimatedGroups"]), ("fixed", 6))
        self.cli("index_sizing", "--records", 20, "--codec", "ZSTD", error="INVALID_ARGUMENT")
        self.cli("index_sizing", "--records", 20, "--max-groups", 9, error="INVALID_ARGUMENT")
        self.cli("index_sizing", "--records", 20, "--growth-factor", "nan", error="INVALID_ARGUMENT")

    def test_capacity_groups_constrain_different_phases(self):
        args = ["--records", 1024 * 1024, "--file-groups", 8, "--record-bytes", 1024, "--task-slots", 4]
        row, = self.cli("capacity_size", *args, "--index-file-groups", 2)["rows"]
        self.assertEqual((row["shuffleTasks"], row["writeGroups"], row["indexLookupTasks"]), (9, 8, 2))
        self.assertEqual((row["largestTaskBytes"], row["executorHeapMiB"]), (512 * MIB, 2860))
        row, = self.cli("capacity_size", *args, "--index-file-groups", 0)["rows"]
        self.assertEqual((row["largestTaskBytes"], row["executorHeapMiB"]), (128 * MIB, 1580))
        self.cli("capacity_size", *args, "--index-file-groups", -1, error="INVALID_ARGUMENT")

    def test_capacity_separates_scheduled_and_active_index_groups(self):
        args = ["--records", 1024, "--file-groups", 8, "--index-file-groups", 100, "--record-bytes", MIB]
        row, = self.cli("capacity_size", *args, "--active-index-file-groups", 2)["rows"]
        self.assertEqual((row["indexLookupTasks"], row["activeIndexGroups"], row["largestTaskBytes"]),
                         (100, 2, 512 * MIB))
        self.cli("capacity_size", *args, "--active-index-file-groups", 101, error="INVALID_ARGUMENT")

    def test_capacity_counts_only_the_tasks_with_an_extra_record(self):
        args = ["--records", 5, "--file-groups", 4, "--record-bytes", 100 * MIB, "--index-file-groups", 0]
        for slots, heap in [(2, 1050), (5, 1550)]:
            row, = self.cli("capacity_size", *args, "--task-slots", slots)["rows"]
            self.assertEqual((row["largestTaskBytes"], row["executorHeapMiB"]), (200 * MIB, heap))

    def test_capacity_cannot_split_one_large_record_between_tasks(self):
        row, = self.cli("capacity_size", "--records", 1, "--record-bytes", 512 * MIB,
                        "--file-groups", 0, "--index-file-groups", 0)["rows"]
        self.assertEqual((row["shuffleTasks"], row["largestTaskBytes"], row["executorHeapMiB"]), (1, 512 * MIB, 1580))

    def test_partition_estimate(self):
        args = ["--cardinality", 10, "--time-buckets", 3]
        row, = self.cli("partition_estimate", *args, "--data-bytes", 30 * 120 * MIB + 1)["rows"]
        self.assertEqual((row["partitionCount"], row["filesPerPartition"], row["estimatedFiles"]), (30, 2, 60))
        self.assertFalse(row["overPartitioned"])
        for count, volume in [(100, 10 * MIB), (50001, 50001 * 120 * MIB)]:
            row, = self.cli("partition_estimate", "--cardinality", count, "--data-bytes", volume)["rows"]
            self.assertTrue(row["overPartitioned"])
        self.cli("partition_estimate", "--cardinality", 0, "--data-bytes", 1, error="INVALID_ARGUMENT")
