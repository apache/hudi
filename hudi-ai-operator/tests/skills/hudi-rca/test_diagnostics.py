# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Exercise the actual script entry points, including argument parsing and JSON errors."""

import contextlib
import io
import json
import os
import re
import runpy
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from jsonschema import Draft202012Validator
from spark_fixtures import layouts

SCRIPTS = Path(__file__).resolve().parents[3] / "skills/hudi-rca/scripts"
CONTRACT = Draft202012Validator(json.loads(Path(__file__).with_name("contract.json").read_text()))
TOOLS = [
    "markers_list",
    "heartbeats_list",
    "locks_audit",
    "schema_history",
    "schema_diff",
    "failure_classify",
    "evidence_collect",
]


def record(**fields):
    return json.dumps(
        {
            "type": "record",
            "name": "batch",
            "fields": [{"name": name, "type": kind} for name, kind in fields.items()],
        }
    )


class TestDiagnostics(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.base = self.root / "table"
        self.meta = self.base / ".hoodie"
        self.meta.mkdir(parents=True)
        (self.meta / "hoodie.properties").write_text(
            "hoodie.table.version=9\nhoodie.table.name=orders\nhoodie.table.type=COPY_ON_WRITE\nsecret=hidden\n"
        )

    def invoke(self, command, *args, stdin="", error=None):
        script = str(SCRIPTS / (command + ".py"))
        output = io.StringIO()
        with (
            patch.object(sys, "path", [str(SCRIPTS), *sys.path]),
            patch.object(sys, "argv", [script, *map(str, args)]),
            patch.object(sys, "stdin", io.StringIO(stdin)),
            contextlib.redirect_stdout(output),
            self.assertRaises(SystemExit) as exit_status,
        ):
            runpy.run_path(script, run_name="__main__")
        data = json.loads(output.getvalue())
        CONTRACT.validate(data)
        self.assertEqual(data["command"], command)
        self.assertEqual(exit_status.exception.code, 1 if error else 0, data)
        if error:
            self.assertEqual(data["error"]["code"], error, data)
        else:
            self.assertEqual(data["row_count"], len(data["rows"]))
            self.assertGreaterEqual(data["total_rows"], data["row_count"])
            self.assertEqual(data["truncated"], data["total_rows"] > data["row_count"])
            for row in data["rows"]:
                self.assertEqual(len(row), len(data["columns"]))
        return data

    def test_headers_and_bad_arguments(self):
        for command in TOOLS:
            with self.subTest(command=command):
                script = (SCRIPTS / (command + ".py")).read_text()
                self.assertIn(
                    "# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no", script
                )
                self.invoke(command, error="BAD_ARGUMENT")
        self.invoke("schema_history", "--path", self.base, "--start", "2", "--end", "1", error="BAD_ARGUMENT")
        self.invoke("schema_diff", "--path", self.base, "--to", "1", error="BAD_ARGUMENT")
        self.invoke("heartbeats_list", "--path", self.base, "--limit", "0", error="BAD_ARGUMENT")
        self.invoke("markers_list", "--path", self.base, "--instant", "../bad", error="BAD_ARGUMENT")
        self.invoke("heartbeats_list", "--path", self.root, error="TABLE_NOT_FOUND")
        self.invoke("markers_list", "--path", self.base, "--instant", "1", error="INSTANT_NOT_FOUND")
        (self.meta / "hoodie.properties").write_text("hoodie.table.version=42")
        self.invoke("locks_audit", "--path", self.base, error="CAPABILITY_NOT_AVAILABLE")

    def test_direct_and_batched_markers(self):
        folder = self.meta / ".temp/001"
        (folder / "part").mkdir(parents=True)
        (folder / "part/a.parquet.marker.CREATE").touch()
        (folder / "part/.a.parquet.marker.CREATE.crc").touch()
        (folder / "MARKERS.type").write_text("TIMELINE_SERVER_BASED")
        (folder / "MARKERS0").write_text("part/a.parquet.marker.CREATE\nb.marker.MERGE\nc.marker.APPEND\n")
        (self.base / "part").mkdir()
        (self.base / "part/a.parquet").touch()
        args = ("markers_list", "--path", self.base, "--instant", "001")
        self.assertEqual(
            self.invoke(*args)["rows"],
            [
                ["001", "b.marker.MERGE", "MERGE", "b", False],
                ["001", "c.marker.APPEND", "APPEND", "c", None],
                ["001", "part/a.parquet.marker.CREATE", "CREATE", "part/a.parquet", True],
            ],
        )
        (folder / "MARKERS1").write_text("../escape.marker.CREATE\n")
        self.invoke(*args, error="INVALID_MARKER")

    def test_wide_marker_listing(self):
        folder = self.meta / ".temp/001"
        folder.mkdir(parents=True)
        (folder / "MARKERS0").write_text("".join(f"p/{i}.marker.CREATE\n" for i in range(700)))
        args = ("markers_list", "--path", self.base, "--instant", "001")
        data = self.invoke(*args)
        self.assertEqual((data["row_count"], data["total_rows"]), (100, 700))
        self.assertEqual(self.invoke(*args, "--limit", "-1")["rows"][-1][-1], False)

    def test_heartbeat_sort_limit_and_filter(self):
        args = ("heartbeats_list", "--path", self.base.as_uri())
        self.assertEqual(self.invoke(*args)["rows"], [])
        folder = self.meta / ".heartbeat"
        folder.mkdir()
        for i, name in enumerate(["002", "001", ".001.crc"]):
            (folder / name).touch()
            os.utime(folder / name, (i, i))
        data = self.invoke(*args, "--limit", 1)
        self.assertEqual(data["rows"], [["001", 1000]])
        self.assertEqual(data["total_rows"], 2)

    def test_lock_audit(self):
        args = ("locks_audit", "--path", self.base)
        self.assertEqual(self.invoke(*args)["rows"][0][:5], [None, False, "PASSED", 0, 0])
        folder = self.meta / ".locks/audit"
        folder.mkdir(parents=True)
        (folder.parent / "audit_enabled.json").write_text('{"STORAGE_LOCK_AUDIT_SERVICE_ENABLED":true}')
        props = self.root / "writer.properties"
        props.write_text("hoodie.write.lock.provider: storage\nsecret=hidden")
        for start, end in [(1, None), (2, 3), (3, 5), (5, 7)]:
            entries = [{"state": "START", "timestamp": start, "lockExpiration": 5}]
            if end:
                entries.append({"state": "END", "timestamp": end, "lockExpiration": 9})
            (folder / f"{start}.jsonl").write_text("\n".join(map(json.dumps, entries)))
            if start == 1:
                self.assertEqual(self.invoke(*args)["rows"][0][2], "WARNING")
        (folder / "bad.jsonl").write_text("not json")
        data = self.invoke(*args, "--writer-props", props)
        self.assertEqual(
            data["rows"][0],
            ["storage", True, "FAILED", 4, 2, [["1.jsonl", "2.jsonl"]], ["1.jsonl"], ["bad.jsonl"]],
        )
        self.assertNotIn("hidden", str(data))

    def test_innermost_cause_and_catalog(self):
        cases = {
            "001": "Cannot encode decimal with precision 14 as max precision 12",
            "002": "HoodieKeyException: Record key has to be non-null!",
            "003": "MissingSchemaFieldException: Schema validation failed",
            "006": "HoodieLockException: Unable to acquire lock",
            "007": "Could not sync using the meta sync class",
            "008": "Config conflict(key\tcurrent value\texisting value):",
            "015": "OutOfMemoryError\n at org.apache.hudi.common.util.collection.ExternalSpillableMap.put",
            "024": "SdkClientException: Timeout waiting for connection from pool",
            "026": "Validation of record index content failed",
            "027": "HoodieRollbackException: Failed to rollback\n at org.apache.hudi.BaseHoodieWriteClient.rollback",
            "031": "Failed to read MARKERS file",
            "035": "NoSuchMethodError: scala.collection",
            "039": "Failing commit 123 due to presence of spurious data files in addition to markers",
        }
        for pattern, text in cases.items():
            with self.subTest(pattern=pattern):
                result = self.invoke(
                    "failure_classify", stdin="HoodieLockException: hidden\nCaused by: " + text
                )
                self.assertEqual(result["rows"][0][0], "HUDI-RCA-" + pattern)
                self.assertGreaterEqual(len(result["rows"][0][-1]), 2)
                self.assertNotIn("hidden", str(result))
        for text in ["HoodieLockException\nCaused by: unknown", "OutOfMemoryError", "HoodieUpsertException"]:
            self.assertEqual(self.invoke("failure_classify", stdin=text)["rows"], [])

    def test_specific_wrappers_and_schema_ambiguity(self):
        cases = [
            ("031", "HoodieRemoteException: Failed to create marker file a.marker.CREATE"),
            ("007", "HoodieMetaSyncException: Could not sync using the meta sync class HiveSyncTool"),
            (
                "027",
                ("HoodieRollbackException: Failed to rollback table commits 123\n"
                 " at org.apache.hudi.client.BaseHoodieTableServiceClient.rollback(Client.java:1320)"),
            ),
        ]
        for pattern, message in cases:
            with self.subTest(pattern=pattern):
                trace = f"HoodieException\nCaused by: {message}\nCaused by: java.net.SocketTimeoutException: Read timed out"
                self.assertEqual(self.invoke("failure_classify", stdin=trace)["rows"][0][0], "HUDI-RCA-" + pattern)
        trace = (
            "HoodieRollbackException: Failed to rollback\nCaused by: IOException\n"
            " at org.apache.hudi.client.BaseHoodieTableServiceClient.rollback"
        )
        self.assertEqual(self.invoke("failure_classify", stdin=trace)["rows"], [])
        trace = "SchemaCompatibilityException: Incoming batch schema is not compatible with the table's one"
        row = self.invoke("failure_classify", stdin=trace)["rows"][0]
        self.assertEqual(row[0], "HUDI-RCA-003")
        self.assertIn("type", row[3])
        self.assertIn("schemas", row[4][0])

    def test_lock_failure_during_rollback(self):
        trace = (
            "HoodieRollbackException: Failed to rollback table commits 123\n"
            " at org.apache.hudi.client.BaseHoodieTableServiceClient.rollback(Client.java:1320)\n"
            "Caused by: java.lang.IllegalArgumentException: ALREADY_ACQUIRED\n"
            " at org.apache.hudi.common.util.ValidationUtils.checkArgument(ValidationUtils.java:40)\n"
            " at org.apache.hudi.hive.HiveMetastoreBasedLockProvider.acquireLock(HiveMetastoreBasedLockProvider.java:136)"
        )
        result = self.invoke("failure_classify", stdin=trace)
        self.assertEqual(result["columns"][0], "pattern")
        self.assertEqual(result["rows"][0][0], "HUDI-RCA-006")
        self.assertIn("Unverified", result["notes"][0])

    def test_stack_trace_corpus(self):
        corpus = (SCRIPTS.parent / "references/test-corpus.md").read_text(encoding="utf-8")
        # The script covers a subset of the full skill. Unimplemented variants
        # may abstain, but any positive match must agree with the catalog.
        manual_cases = {3, 8, 9, 13, 18, 19, 22, 23}
        tested = set()
        for line in corpus.splitlines():
            if not re.match(r"^\| \d+ \|", line):
                continue
            number, _, excerpt, expected, _ = line.strip("|").split(" | ")
            if "no stacktrace" in excerpt:
                continue
            case = int(number)
            tested.add(case)
            with self.subTest(case=case):
                trace = excerpt.replace("<br>", "\n").replace("`", "")
                rows = self.invoke("failure_classify", stdin=trace)["rows"]
                if not rows and case in manual_cases:
                    continue
                pattern = re.match(r"HUDI-RCA-\d+", expected.strip())
                self.assertEqual([r[0] for r in rows], [pattern.group()] if pattern else [])
        self.assertTrue(set(range(1, 24)).issubset(tested))

    def test_evidence_is_opt_in_and_outside_table(self):
        args = ("evidence_collect", "--symptom", "write", "--path", self.base, "--instant", "1")
        self.assertTrue(all(row[2] == "needed" for row in self.invoke(*args)["rows"]))
        log = self.root / "clean.log"
        log.write_text("Failure")
        folder = self.root / "evidence"
        data = self.invoke(*args, "--output", folder, "--artifact", f"driver={log}")
        self.assertEqual((folder / "driver").read_text(), "Failure")
        self.assertNotIn("hidden", (folder / "table.json").read_text())
        self.assertEqual(folder.stat().st_mode & 0o077, 0)
        self.assertEqual(
            {row[0]: row[2] for row in data["rows"]},
            {
                "table": "collected",
                "driver": "collected",
                "engine": "needed",
                "writer": "needed",
                "markers": "INSTANT_NOT_FOUND",
                "heartbeats": "collected",
            },
        )
        self.invoke(*args, "--output", folder, error="BAD_ARGUMENT")
        self.invoke(*args, "--output", self.base / "out", error="BAD_ARGUMENT")
        self.assertFalse((self.base / "out").exists())

    def test_unavailable_table_still_collects_local_files(self):
        log = self.root / "driver.log"
        log.write_text("Failed to read MARKERS file")
        self.assertEqual(self.invoke("failure_classify", "--log", log)["rows"][0][0], "HUDI-RCA-031")
        folder = self.root / "evidence"
        data = self.invoke(
            "evidence_collect",
            "--symptom",
            "concurrency",
            "--path",
            self.root,
            "--output",
            folder,
            "--artifact",
            f"driver={log}",
        )
        self.assertEqual((folder / "driver").read_text(), log.read_text())
        self.assertEqual(data["rows"][2][2], "TABLE_NOT_FOUND")

    def mock_commit_schemas(self, schemas):
        timeline = Mock()
        one, two, three = [SimpleNamespace(timestamp=t) for t in ["001", "002", "003"]]
        timeline.get_completed_commits.return_value = [one]
        timeline.get_completed_deltacommits.return_value = [two]
        timeline.get_completed_replacecommits.return_value = [three]
        timeline.get_completed_clustering_commits.return_value = [three]
        timeline.get_instant_metadata_in_json.side_effect = lambda t: json.dumps(
            {"extraMetadata": {"schema": schemas[t.timestamp]}}
        )
        table = Mock()
        table.hudi_options.return_value = {"hoodie.table.version": "9"}
        table.get_timeline.return_value = timeline
        fake = SimpleNamespace(HudiTable=lambda path: table, HudiCoreError=RuntimeError)
        return patch.dict(sys.modules, hudi=fake)

    def test_schema_changes_ignore_hudi_metadata_after_alter_table(self):
        # ALTER_SCHEMA and subsequent writes can include metadata absent from the initial write.
        altered = record(
            _hoodie_commit_time="string",
            _hoodie_commit_seqno="string",
            _hoodie_record_key="string",
            _hoodie_partition_path="string",
            _hoodie_file_name="string",
            _hoodie_operation="string",
            id="int",
            score="long",
        )
        schemas = {"001": record(id="int"), "002": altered, "003": altered}
        with self.mock_commit_schemas(schemas):
            expected = [["001", "002", "score", "added", None, "long", False]]
            self.assertEqual(self.invoke("schema_history", "--path", self.base)["rows"], expected)
            diff = ("schema_diff", "--path", self.base)
            self.assertEqual(self.invoke(*diff, "--from", "001", "--to", "002")["rows"], expected)
            incoming = self.root / "incoming.avsc"
            incoming.write_text(record(id="int", score="long", _hoodie_custom="string"))
            self.assertEqual(
                self.invoke(*diff, "--incoming", incoming)["rows"],
                [["003", "incoming", "_hoodie_custom", "added", None, "string", False]],
            )

    def test_history_and_schema_directions(self):
        schemas = {"001": record(id="int"), "002": record(id="int"), "003": record(id="long", name="string")}
        history = ("schema_history", "--path", self.base)
        diff = ("schema_diff", "--path", self.base)
        with self.mock_commit_schemas(schemas):
            expected = [
                ["002", "003", "id", "type_changed", "int", "long", True],
                ["002", "003", "name", "added", None, "string", False],
            ]
            self.assertEqual(self.invoke(*history)["rows"], expected)
            self.assertEqual(self.invoke(*history, "--start", "003", "--end", "003")["rows"], expected)
            self.assertEqual(self.invoke(*diff, "--from", "002", "--to", "003")["rows"], expected)
            self.invoke(*history, "--start", "099", error="INSTANT_NOT_FOUND")
            incoming = self.root / "incoming.avsc"
            incoming.write_text(record(id="int"))
            self.assertEqual(
                self.invoke(*diff, "--incoming", incoming)["rows"],
                [
                    ["003", "incoming", "id", "type_changed", "long", "int", False],
                    ["003", "incoming", "name", "removed", "string", None, False],
                ],
            )
            incoming.write_text("[]")
            self.invoke(*diff, "--incoming", incoming, error="INVALID_SCHEMA")
            decimal = {"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2}
            schemas["003"] = record(amount=["null", decimal])
            incoming.write_text(record(amount=["null", {**decimal, "scale": 3}]))
            self.assertFalse(self.invoke(*diff, "--incoming", incoming)["rows"][0][-1])
            schemas["002"] = None
            self.invoke(*history, error="CAPABILITY_NOT_AVAILABLE")

    @unittest.skipUnless(os.environ.get("HUDI_RCA_FIXTURES"), "Set HUDI_RCA_FIXTURES to run the Spark matrix")
    def test_spark_tables(self):
        for name, version, kind, partitioned in layouts():
            with self.subTest(table=name):
                base = Path(os.environ["HUDI_RCA_FIXTURES"]) / name
                args = ("--path", base)
                beats = self.invoke("heartbeats_list", *args)
                self.assertEqual(beats["rows"][0][0], "123")
                info = beats["table"]
                self.assertEqual((info["version"], info["type"]), (version, kind))
                marker = self.invoke("markers_list", *args, "--instant", "123")["rows"][0]
                self.assertEqual(marker[3:], [("a/" if partitioned else "") + "next.parquet", False])
                row = self.invoke("locks_audit", *args)["rows"][0]
                self.assertEqual(row[4], int(kind == "MERGE_ON_READ"))
                reference = base.with_suffix(".txt")
                if reference.exists():
                    report = reference.read_text()
                    self.assertIn("Lock Audit Status: " + ("ENABLED" if row[1] else "DISABLED"), report)
                    self.assertIn(f"Validation Result: {row[2]}", report)
                    self.assertIn(f"Transactions Validated: {row[3]}", report)
                    self.assertIn(f"Issues Found: {row[4] + len(row[6]) + len(row[7])}", report)
                    for first, second in row[5]:
                        self.assertIn(f"{first} => overlaps with {second}", report)
                if version == "10":
                    self.invoke("schema_history", *args, error="CAPABILITY_NOT_AVAILABLE")
                    self.invoke(
                        "schema_diff", *args, "--from", "1", "--to", "2", error="CAPABILITY_NOT_AVAILABLE"
                    )
                    continue
                history = self.invoke("schema_history", *args)
                self.assertEqual(history["row_count"], 1)
                start, end, *change = history["rows"][0]
                self.assertEqual(change, ["note", "added", None, ["null", "string"], True])
                diff = self.invoke("schema_diff", *args, "--from", start, "--to", end)
                self.assertEqual(diff["rows"], history["rows"])
