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

"""Unit tests of the timeline and commit tools.

Each tool runs in-process against a fake ``hudi`` module that serves tables described here, so
the arguments, the logic over what hudi-rs returns, and every error kind are checked without
Spark or a real table. Every output, result or error, is checked against the contract.
"""

import contextlib
import importlib
import io
import json
import os
import re
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parents[2] / "skills" / "lakehouse-hudi-tools" / "scripts"
sys.path.insert(0, str(HERE.parent / "contract"))
sys.path.insert(0, str(SCRIPTS))

import lakehouse_tool as lt  # noqa: E402
import timeline_support as ts  # noqa: E402
from output_contract import assert_contract, parse_output  # noqa: E402

ARCHIVE = ts.ARCHIVE_OPTION


class HudiTableNotFoundError(Exception):
    pass


class HudiCoreError(Exception):
    """What hudi-rs raises for a read failure; the helper maps it by its type name."""


class FakeInstant:
    def __init__(self, time_, action, state="", completion=None, epoch_millis=None):
        self.requested_time, self.action, self.state = time_, action, state
        self.completion_time = completion
        self.epoch_millis = epoch_millis if epoch_millis is not None else 0

    def key(self):
        return self.requested_time, self.action, self.state


class FakeSpec:
    """A table the fake hudi module serves: its version, timelines and instant contents."""

    def __init__(self, version=8, table_type="COPY_ON_WRITE", name="t", active=(), archived=(),
                 contents=None, legacy=False):
        self.version, self.table_type, self.name = version, table_type, name
        self.active, self.archived = list(active), list(archived)
        self.contents = contents or {}
        self.legacy = legacy  # an older hudi-rs without the timeline listing and the archive


class FakeTimeline:
    def __init__(self, spec, archived_enabled):
        self.spec, self.archived_enabled = spec, archived_enabled

    def get_instants(self, actions=None, states=None, desc=False):
        states = ["" if s == "completed" else s for s in (states or [])]
        out = [i for i in self.spec.active if (not actions or i.action in actions)
               and (not states or i.state in states)]
        return sorted(out, key=lambda i: i.requested_time, reverse=desc)

    def get_archived_instants(self, desc=False):
        if not self.archived_enabled:
            raise RuntimeError("Set %s to read the archived timeline" % ARCHIVE)
        return sorted(self.spec.archived, key=lambda i: i.requested_time, reverse=desc)

    def get_instant_metadata_in_json(self, instant):
        value = self.spec.contents.get(instant.key(), "")
        if isinstance(value, Exception):
            raise value
        return value if isinstance(value, str) else json.dumps(value)


class LegacyTimeline:
    """What an older hudi-rs offers: completed commits only, no state filter, no archive."""

    def __init__(self, spec):
        self.spec = spec

    def get_completed_commits(self, desc=False):
        return [i for i in self.spec.active if i.action == "commit" and not i.state]


class FakeHudi:
    """Stands in for the ``hudi`` package."""

    __version__ = "0.8.0-test"
    READABLE_TABLE_VERSIONS = [6, 8, 9]
    HudiTableNotFoundError = HudiTableNotFoundError

    def __init__(self, tables):
        self.tables = tables
        fake = self

        class HudiTable:
            def __init__(self, path, options=None):
                if path not in fake.tables:
                    raise HudiTableNotFoundError("Table not found: " + path)
                self.spec = fake.tables[path]
                self.options = options or {}

            def hudi_options(self):
                return {"hoodie.table.version": str(self.spec.version),
                        "hoodie.table.type": self.spec.table_type,
                        "hoodie.table.name": self.spec.name}

            def get_timeline(self):
                if self.spec.legacy:
                    return LegacyTimeline(self.spec)
                return FakeTimeline(self.spec, self.options.get(ARCHIVE) == "true")

        self.HudiTable = HudiTable

    def read_table_version(self, path, options=None):
        if path not in self.tables:
            raise HudiTableNotFoundError("Table not found: " + path)
        return self.tables[path].version


def stat(partition, file_id, prev="null", writes=0, inserts=0, updates=0, deletes=0, nbytes=0,
         errors=0, size=None, **extra):
    out = {"partitionPath": partition, "fileId": file_id, "prevCommit": prev,
           "path": "%s/%s.parquet" % (partition, file_id), "numWrites": writes,
           "numInserts": inserts, "numUpdateWrites": updates, "numDeletes": deletes,
           "totalWriteBytes": nbytes, "totalWriteErrors": errors,
           "fileSizeInBytes": nbytes + 1000 if size is None else size}
    out.update(extra)
    return out


def commit_metadata(op, *stats, replaced=None):
    by_partition = {}
    for s in stats:
        by_partition.setdefault(s["partitionPath"], []).append(s)
    out = {"operationType": op, "partitionToWriteStats": by_partition}
    if replaced:
        out["partitionToReplaceFileIds"] = replaced
    return out


def nested(depth):
    return '{"partitionToWriteStats": {}, "x": ' + "[" * depth + "]" * depth + "}"


# Commit metadata the totals cannot use. The stored JSON of table version 6 can hold Infinity.
UNUSABLE = {
    "not json": "{not json",
    "overflow": '{"partitionToWriteStats": {"p=a": [{"numWrites": Infinity, "prevCommit": "x"}]}}',
    "file id": '{"partitionToWriteStats": {"p=a": [{"fileId": 7, "prevCommit": "x"}]}}',
    "replaced": '{"partitionToReplaceFileIds": {"p=a": ["a", 1]}}',
    "too deep to parse": nested(200000),
    "too deep to print": nested(2000),
}

T1, T2, T3, T4, T5, T6 = ("20240101000000001", "20240101000000002", "20240101000000003",
                          "20240101000000004", "20240101000000005", "20240101000000006")
A1, A2 = "20231231000000001", "20231231000000002"


def sample_table(version=8):
    """A copy-on-write table with archived commits, a replace commit, a clean, a savepoint that
    shares its commit's time, and two pending instants."""
    completion = (lambda t: t[:-3] + "999") if version >= 8 else (lambda t: None)
    active = [
        FakeInstant(T1, "commit", "", completion(T1)),
        FakeInstant(T2, "commit", "", completion(T2)),
        FakeInstant(T3, "replacecommit", "", completion(T3)),
        FakeInstant(T3, "savepoint", "", completion(T3)),
        FakeInstant(T4, "clean", "", completion(T4)),
        FakeInstant(T5, "clustering", "requested", None, epoch_millis=0),
        FakeInstant(T6, "commit", "inflight", None, epoch_millis=int(time.time() * 1000)),
    ]
    archived = [
        FakeInstant(A1, "commit", "requested"), FakeInstant(A1, "commit", "inflight"),
        FakeInstant(A1, "commit", "", completion(A1)),
        FakeInstant(A2, "compaction", "requested"), FakeInstant(A2, "compaction", "inflight"),
        FakeInstant(A2, "commit", "", completion(A2)),
        # an instant still on the active timeline as well: listed once, from the active one
        FakeInstant(T1, "commit", "", completion(T1)),
    ]
    contents = {
        (A1, "commit", ""): commit_metadata("INSERT", stat("p=a", "f1", writes=10, inserts=10,
                                                           nbytes=1000)),
        (A2, "commit", ""): commit_metadata("COMPACT", stat("p=a", "f1", prev=A1, writes=10,
                                                            updates=2, nbytes=900)),
        (T1, "commit", ""): commit_metadata(
            "UPSERT",
            stat("p=a", "f1", prev=A2, writes=12, inserts=2, updates=3, nbytes=1200,
                 runtimeStats={"totalScanTime": 5, "totalCreateTime": 0, "totalUpsertTime": 7}),
            stat("p=b", "f2", prev="NULL", writes=4, inserts=4, nbytes=400, errors=1),
            stat("p=b", "f3", prev="null", writes=6, inserts=6, nbytes=600,
                 runtimeStats={"totalScanTime": 1, "totalCreateTime": 2})),
        (T2, "commit", ""): commit_metadata(
            "DELETE", stat("p=a", "f1", prev=T1, writes=9, deletes=3, nbytes=1100)),
        (T3, "replacecommit", ""): commit_metadata(
            "CLUSTER", stat("p=b", "f4", writes=10, inserts=10, nbytes=950),
            replaced={"p=b": ["f2", "f3"]}),
        (T3, "savepoint", ""): {"savepointedBy": "me", "partitionMetadata": {}},
        (T4, "clean", ""): {"earliestCommitToRetain": T2, "totalFilesDeleted": 2},
        (T5, "clustering", "requested"): {"clusteringPlan": {"inputGroups": [{}]}},
    }
    return FakeSpec(version=version, name="sample", active=active, archived=archived,
                    contents=contents)


class ToolCase(unittest.TestCase):
    """Runs a tool in-process against the fake hudi module."""

    TABLES = {}

    def setUp(self):
        self.tables = {"/t/cow": sample_table(8), "/t/v6": sample_table(6),
                       "/t/v10": FakeSpec(version=10),
                       "/t/legacy": FakeSpec(version=8, legacy=True,
                                             active=[FakeInstant(T1, "commit")])}
        self.tables.update(self.TABLES)
        self.hudi = FakeHudi(self.tables)
        patcher = mock.patch.object(lt, "hudi_module", return_value=self.hudi)
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_tool(self, name, *argv):
        module = importlib.import_module(name)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = lt.run(module.COMMAND, module.parser(), module.execute, list(argv))
        result = parse_output(out.getvalue())
        assert_contract(result, code)
        self.assertEqual(result["command"], module.COMMAND)
        self.assertEqual(result["engine"], "python")
        return result

    def ok(self, name, *argv):
        result = self.run_tool(name, *argv)
        self.assertNotIn("error", result, result.get("error"))
        return result

    def error(self, name, code, *argv):
        result = self.run_tool(name, *argv)
        self.assertIn("error", result, "expected %s, got a result" % code)
        self.assertEqual(result["error"]["code"], code, result["error"])
        return result["error"]

    @staticmethod
    def records(result):
        return [dict(zip(result["columns"], row)) for row in result["rows"]]


class CommitsShowTest(ToolCase):

    def test_totals_follow_commit_metadata(self):
        rows = self.records(self.ok("commits_show", "--path", "/t/cow"))
        self.assertEqual([r["instant"] for r in rows], [T3, T2, T1])  # newest first
        t1 = rows[2]
        self.assertEqual(t1["operation_type"], "UPSERT")
        self.assertEqual(t1["completion_time"], T1[:-3] + "999")
        # "null" in any case marks a new file group, as fetchTotalFilesInsert does
        self.assertEqual((t1["total_files_added"], t1["total_files_updated"]), (2, 1))
        self.assertEqual((t1["total_bytes_written"], t1["total_partitions_written"]), (2200, 2))
        self.assertEqual((t1["total_records_written"], t1["total_inserts"],
                          t1["total_update_records_written"], t1["total_errors"]), (22, 12, 3, 1))
        self.assertEqual(rows[1]["total_deletes"], 3)
        self.assertEqual({r["timeline"] for r in rows}, {"active"})

    def test_archived_commits_are_merged_once(self):
        rows = self.records(self.ok("commits_show", "--path", "/t/cow", "--include-archived"))
        self.assertEqual([(r["instant"], r["timeline"]) for r in rows],
                         [(T3, "active"), (T2, "active"), (T1, "active"), (A2, "archived"),
                          (A1, "archived")])
        archived_only = self.ok("commits_show", "--path", "/t/cow", "--archived-only")
        self.assertEqual([r[0] for r in archived_only["rows"]], [T1, A2, A1])

    def test_limit_window_and_action(self):
        out = self.ok("commits_show", "--path", "/t/cow", "--limit", "1")
        self.assertEqual((out["row_count"], out["total_rows"], out["truncated"]), (1, 3, True))
        out = self.ok("commits_show", "--path", "/t/cow", "--start", T2, "--end", T2)
        self.assertEqual([r[0] for r in out["rows"]], [T2])
        out = self.ok("commits_show", "--path", "/t/cow", "--action", "replacecommit")
        self.assertEqual([r[0] for r in out["rows"]], [T3])

    def test_unreadable_metadata_is_a_warning_not_a_failure(self):
        self.tables["/t/cow"].contents[(T2, "commit", "")] = HudiCoreError("bad Avro")
        out = self.ok("commits_show", "--path", "/t/cow")
        row = self.records(out)[1]
        self.assertEqual(row["instant"], T2)
        self.assertIsNone(row["total_bytes_written"])
        self.assertTrue(any("HudiCoreError" in w for w in out["warnings"]))
        for label, bad in UNUSABLE.items():
            self.tables["/t/v6"].contents[(T2, "commit", "")] = bad
            with self.subTest(label):
                out = self.ok("commits_show", "--path", "/t/v6")
                self.assertIsNone(self.records(out)[1]["total_bytes_written"])
                self.assertTrue(any(T2 in w for w in out["warnings"]))

    def test_version_6_reports_the_completion_time_gap(self):
        out = self.ok("commits_show", "--path", "/t/v6")
        self.assertTrue(all(r[1] is None for r in out["rows"]))
        self.assertEqual(out["gaps"][0]["tracked_in"], "apache/hudi#21214")
        self.assertNotIn("gaps", self.ok("commits_show", "--path", "/t/cow"))

    def test_compare(self):
        other = sample_table(8)
        other.active = [i for i in other.active if i.requested_time != T2]
        other.active.append(FakeInstant(T6, "commit", "", T6))
        self.tables["/t/other"] = other
        out = self.ok("commits_show", "--path", "/t/cow", "--compare-path", "/t/other")
        self.assertEqual(out["rows"], [[T6, "commit", False, True], [T2, "commit", True, False]])
        same = self.ok("commits_show", "--path", "/t/cow", "--compare-path", "/t/cow")
        self.assertEqual(same["rows"], [])
        self.assertEqual(same["warnings"], ["The two tables have the same 5 commits."])

    def test_compare_reads_the_archive_of_both_tables(self):
        # one table archived the commits that its copy, which stopped earlier, still has active
        copied = sample_table(8)
        completed = [i for i in copied.archived if not i.state and i.requested_time != T1]
        copied.active = completed + [i for i in copied.active if i.requested_time in (T1, T2)]
        copied.archived = []
        self.tables["/t/copied"] = copied
        for path, other, here in (("/t/cow", "/t/copied", True), ("/t/copied", "/t/cow", False)):
            for flags in ([], ["--include-archived"]):
                with self.subTest(path, flags=flags):
                    out = self.ok("commits_show", "--path", path, "--compare-path", other, *flags)
                    self.assertEqual(out["rows"], [[T3, "replacecommit", here, not here]])
        out = self.ok("commits_show", "--path", "/t/cow", "--compare-path", "/t/copied", "--end",
                      A2)
        self.assertEqual(out["warnings"], ["The two tables have the same 2 commits."])
        error = self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/cow",
                           "--compare-path", "/t/copied", "--archived-only")
        self.assertIn("--archived-only", error["message"])

    def test_every_instant_time_that_a_timeline_lists_is_an_argument(self):
        for suffix in ("", "010", "010001"):
            instant = T2 + suffix
            self.tables["/t/mdt"] = FakeSpec(version=6, active=[
                FakeInstant(instant, "deltacommit")])
            with self.subTest(len(instant)):
                out = self.ok("commits_show", "--path", "/t/mdt", "--start", instant, "--end",
                              instant)
                self.assertEqual([r[0] for r in out["rows"]], [instant])

    def test_argument_errors(self):
        self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/cow", "--start", T3,
                   "--end", T1)
        self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/cow", "--archived-only",
                   "--include-archived")
        self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/cow", "--start", "2024")
        self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/cow", "--limit", "0")
        self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/cow", "--action", "clean")
        self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/p\udcff")
        self.error("commits_show", "INVALID_ARGUMENT", "--path", "/t/cow", "--compare-path",
                   "/t/p\udcff")
        self.error("commits_show", "INVALID_ARGUMENT")


class ErrorKindsTest(ToolCase):
    """Each error kind, on every tool that can raise it."""

    TOOLS = [("commits_show", [])]

    def test_table_not_found(self):
        for name, extra in self.TOOLS:
            with self.subTest(name):
                self.error(name, "TABLE_NOT_FOUND", "--path", "/t/missing", *extra)

    def test_unsupported_table_version(self):
        for name, extra in self.TOOLS:
            with self.subTest(name):
                err = self.error(name, "UNSUPPORTED_TABLE_VERSION", "--path", "/t/v10", *extra)
                self.assertIn("table version 10", err["message"])

    def test_capability_not_available_on_an_older_hudi_rs(self):
        for name, extra in self.TOOLS:
            with self.subTest(name):
                err = self.error(name, "CAPABILITY_NOT_AVAILABLE", "--path", "/t/legacy", *extra)
                self.assertIn("get_instants", err["message"])

    def test_a_properties_file_that_is_a_pipe_is_not_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.mkdir(os.path.join(tmp, ".hoodie"))
            os.mkfifo(os.path.join(tmp, ".hoodie", "hoodie.properties"))
            for path in (tmp, "file://" + tmp, "FILE://" + tmp):
                self.tables[path] = sample_table()
                for name, extra in self.TOOLS:
                    with self.subTest(name, path=path):
                        err = self.error(name, "TABLE_NOT_READABLE", "--path", path, *extra)
                        self.assertIn("not a regular file", err["message"])


class HeaderTest(unittest.TestCase):
    NAMES = ["commits_show"]

    def test_every_tool_has_a_metadata_header(self):
        import check_tool_headers as headers
        for name in self.NAMES:
            text = (SCRIPTS / (name + ".py")).read_text(encoding="utf-8")
            with self.subTest(name):
                self.assertEqual(headers.header_problems(text), [])
                self.assertEqual(headers.parse_header(text)["cls"], "metadata")

    def test_every_tool_pins_the_same_hudi_rs(self):
        pins = {script.name: re.findall(r'"(hudi\b[^"]*)"', line)
                for script in SCRIPTS.glob("*.py")
                for line in script.read_text(encoding="utf-8").splitlines()
                if line.startswith("# dependencies = ") and '"hudi' in line}
        self.assertLessEqual({name + ".py" for name in self.NAMES}, set(pins))
        self.assertEqual({pin for found in pins.values() for pin in found}, {"hudi==0.7.0"})

    def test_every_tool_and_column_is_described(self):
        text = (SCRIPTS.parent / "references" / "tools.md").read_text(encoding="utf-8")
        sections = {part.split(".py", 1)[0]: part for part in text.split("\n## ")[1:]}
        for name in self.NAMES:
            with self.subTest(name):
                self.assertIn("| `%s.py` |" % name, text)
                module = importlib.import_module(name)
                columns = {c for key, value in vars(module).items() if key.endswith("COLUMNS")
                           for c in value}
                self.assertEqual({c for c in columns if "`%s`" % c not in sections[name]}, set())


if __name__ == "__main__":
    unittest.main()
