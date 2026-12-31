#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Run the documented tool calls. See troubleshooting-scenarios.md for agent judgements."""

import json
import os
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from string import Template

SKILLS = Path(__file__).resolve().parents[3] / "skills"
INSTRUCTIONS = SKILLS / "hudi-rca" / "sub-skills"
TOOLS = Path(os.environ.get("HUDI_TEST_SKILLS", SKILLS)).resolve()
MIB = 1024**2


def requires_scripts(skill, *scripts):
    """Check prerequisites before creating fixtures or importing table dependencies."""
    missing = [name for name in scripts if not (TOOLS / skill / "scripts" / name).is_file()]
    return unittest.skipIf(bool(missing), f"Install {', '.join(missing)} or set HUDI_TEST_SKILLS")


class TestTroubleshootingSubskills(unittest.TestCase):
    def setUp(self):
        if output := os.environ.get("HUDI_RCA_SCENARIOS"):
            self.caller = Path(output).resolve() / self._testMethodName
            self.caller.mkdir(parents=True)
        else:
            directory = tempfile.TemporaryDirectory(prefix="rca tests ")
            self.addCleanup(directory.cleanup)
            self.caller = Path(directory.name)
        self.table = self.caller / "orders"

    def invoke(self, skill, tool, *, option="", error=None, **inputs):
        """Run a command from the instructions in the caller's directory without a shell."""
        path = INSTRUCTIONS / (skill + ".md")
        lines = path.read_text(encoding="utf-8").splitlines()
        (line,) = [s for s in lines if s.startswith("python3 ") and f"/{tool}.py" in s and option in s]
        paths = {
            "rca_dir": TOOLS / "hudi-rca",
            "health_dir": TOOLS / "hudi-table-health",
            "mdt_dir": TOOLS / "hudi-mdt-health",
            "optimizer_dir": TOOLS / "hudi-optimizer",
            "table": self.table,
        }
        # Check quoting before shlex removes it, including paths with spaces.
        for name in inputs:
            self.assertIn(f'"${name}"', line.split())
        args = [Template(word).substitute(paths, **inputs) for word in shlex.split(line)[1:]]
        self.assertEqual(Path(args[0]).name, f"{tool}.py")
        result = subprocess.run(
            [sys.executable, "-B", *args], cwd=self.caller, capture_output=True, text=True, check=False
        )
        self.assertEqual(result.returncode, int(error is not None), result.stderr or result.stdout[:500])
        data = json.loads(result.stdout)
        self.assertEqual(data["command"], tool)
        if error:
            self.assertEqual(data["error"]["code"], error)
            self.assertTrue(data["error"]["remedy"])
            return
        self.assertFalse(data["truncated"])
        return [row if isinstance(row, dict) else dict(zip(data["columns"], row, strict=True)) for row in data["rows"]]

    def create_table(self, kind="cow", *, record_index=False):
        import pyarrow as pa
        from hudi import HudiTable

        table = HudiTable.create(
            str(self.table),
            table_name="orders",
            record_key="id",
            ordering_fields="ts",
            table_version=8,
            table_type=kind,
            metadata_table_enabled=record_index,
            record_index_enabled=record_index,
        )
        times = [table.append(pa.table({"id": [key], "ts": [1]})).requested_time for key in ("7", "8")]
        return table, times

    @requires_scripts("hudi-mdt-health", "record_index_lookup.py")
    def test_record_index_lookup(self):
        table, (first, _) = self.create_table(record_index=True)
        file_id = next(s.file_id for s in table.get_file_slices() if s.creation_instant_time == first)
        export = self.caller / "record lookup.txt"
        # Replay the CLI's UTF-8 hit and explicit miss formats without starting a JVM.
        export.write_text(f"║ 7 │  │ {file_id} │ {first} ║\n", encoding="utf-8")
        (hit,) = self.invoke("data-correctness-debugger", "record_index_lookup", key="7", lookup=export.name)
        self.assertEqual((hit["record_key"], hit["file_id"], hit["instant_time"]), ("7", file_id, first))
        self.invoke(
            "data-correctness-debugger", "record_index_lookup", key="404", lookup=export.name, error="INVALID_RESULT"
        )
        export.write_text("[INFO] Record key 404 not found in Record Index\n", encoding="utf-8")
        (miss,) = self.invoke("data-correctness-debugger", "record_index_lookup", key="404", lookup=export.name)
        self.assertIsNone(miss["file_id"])

    @requires_scripts("hudi-optimizer", "event_log_analyze.py", "memory_budget.py")
    def test_memory_budget(self):
        events = [{"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {"spark.executor.memory": "1g"}}]
        for attempt, peak in enumerate((650, 800)):
            stage = {"Stage ID": 7, "Stage Attempt ID": attempt}
            info = {**stage, "Completion Time": 100 + attempt * 10}
            if attempt == 0:
                info["Failure Reason"] = "FetchFailed"
            events.append({"Event": "SparkListenerStageCompleted", "Stage Info": info})
            events.append(
                {
                    "Event": "SparkListenerStageExecutorMetrics",
                    **stage,
                    "Executor ID": "1",
                    "Executor Metrics": {"JVMHeapMemory": peak * MIB},
                }
            )
        log = self.caller / "spark events.jsonl"
        log.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
        args = {"log": log.name, "stage": 7, "limit": 100}
        stages = self.invoke("memory-budget-check", "event_log_analyze", **args)
        budgets = self.invoke("memory-budget-check", "memory_budget", **args)
        (failed,) = [row for row in stages if row["status"] == "failed"]
        (sample,) = [
            row for row in budgets if (row["stageId"], row["attemptId"]) == (failed["stageId"], failed["attemptId"])
        ]
        self.assertEqual((failed["failureReason"], failed["attemptId"]), ("FetchFailed", 0))
        self.assertEqual((sample["heapPeakBytes"], sample["heapBudgetBytes"]), (650 * MIB, 1024 * MIB))

    @requires_scripts("hudi-rca", "heartbeats_list.py", "locks_audit.py")
    def test_concurrency(self):
        skill = "concurrency-debugger"
        self.invoke(skill, "heartbeats_list", error="TABLE_NOT_FOUND")
        self.create_table()
        meta = self.table / ".hoodie"
        beat = meta / ".heartbeat" / "20260101000000000"
        beat.parent.mkdir(exist_ok=True)
        beat.touch()
        os.utime(beat, (100, 100))
        self.assertEqual(self.invoke(skill, "heartbeats_list"), [{"instant": beat.name, "last_updated_ms": 100000}])

        audit = meta / ".locks" / "audit"
        audit.mkdir(parents=True, exist_ok=True)
        for name, start, end in [("a", 10, 30), ("b", 20, 40)]:
            records = [{"state": "START", "timestamp": start}, {"state": "END", "timestamp": end}]
            (audit / f"{name}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
        writer = self.caller / "writer settings.properties"
        writer.write_text("hoodie.write.lock.provider=sample.StorageLock\n", encoding="utf-8")
        (row,) = self.invoke(skill, "locks_audit", writer=writer.name)
        self.assertEqual(
            (row["provider"], row["audit_enabled"], row["overlap_count"]), ("sample.StorageLock", False, 1)
        )

    @requires_scripts("hudi-rca", "schema_history.py", "schema_diff.py")
    def test_schema_evolution(self):
        table, (first, last) = self.create_table("mor")
        skill = "schema-evolution-debugger"
        self.assertEqual(self.invoke(skill, "schema_history", first=first, last=last), [])
        self.assertEqual(self.invoke(skill, "schema_diff", option="--to", base=first, target=last), [])
        self.invoke(skill, "schema_diff", option="--to", base="123", target=last, error="INSTANT_NOT_FOUND")

        incoming = self.caller / "next batch.avsc"
        schema = json.loads(table.get_schema_in_avro_str())
        schema["fields"].append({"name": "status", "type": "string"})
        incoming.write_text(json.dumps(schema), encoding="utf-8")
        (row,) = self.invoke(skill, "schema_diff", option="--incoming", base=last, incoming=incoming.name)
        self.assertEqual((row["from_instant"], row["to_instant"]), (last, "incoming"))
        self.assertEqual((row["column"], row["change"], row["compatible"]), ("status", "added", False))

    @requires_scripts("hudi-table-health", "compat_check.py")
    def test_engine_compatibility(self):
        self.create_table()
        for engine, runtime, feature, status in [
            ("spark", "3.5.4", "index-v2", "INCOMPATIBLE"),
            ("spark", "3.5.4", "unlisted", "UNKNOWN"),
            ("flink", "1.20.1", "files", "COMPATIBLE"),
        ]:
            with self.subTest(engine=engine, feature=feature):
                rows = self.invoke(
                    "engine-compatibility-analysis",
                    "compat_check",
                    engine=engine,
                    runtime=runtime,
                    bundle="1.1.2",
                    feature=feature,
                )
                self.assertEqual({r["mode"] for r in rows}, {"read", "write"})
                for row in rows:
                    self.assertEqual((row["engine"], row["engine_version"], row["status"]), (engine, runtime, status))


if __name__ == "__main__":
    unittest.main()
