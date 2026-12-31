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
Spark or a real table. Every output, result or error, is checked against the contract. The
integration tests compare the same tools with the Spark SQL procedures on Spark-written tables.
"""

import contextlib
import gzip
import importlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import threading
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
                 contents=None, file_groups=(), legacy=False):
        self.version, self.table_type, self.name = version, table_type, name
        self.active, self.archived = list(active), list(archived)
        self.contents = contents or {}
        self.file_groups = list(file_groups)
        self.timezone, self.plans = None, None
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


class PlanTimeline(FakeTimeline):
    """What a later hudi-rs adds: the plan in an instant's requested file."""

    def get_instant_plan_in_json(self, instant):
        value = self.spec.plans[instant.key()]
        if isinstance(value, Exception):
            raise value
        return value if isinstance(value, str) else json.dumps(value)


class LegacyTimeline:
    """What an older hudi-rs offers: completed commits only, no state filter, no archive."""

    def __init__(self, spec):
        self.spec = spec

    def get_completed_commits(self, desc=False):
        return [i for i in self.spec.active if i.action == "commit" and not i.state]


class FakeSlice:
    def __init__(self, base_instant, base_file_name, base_file_size=10, log_file_names=(),
                 log_file_sizes=()):
        self.base_instant_time, self.base_file_name = base_instant, base_file_name
        self.base_file_size = base_file_size
        self.log_file_names, self.log_file_sizes = list(log_file_names), list(log_file_sizes)


class FakeGroup:
    def __init__(self, partition, file_id, slices, replaced=None, compaction=None,
                 clustering=None):
        self.partition_path, self.file_id, self.file_slices = partition, file_id, slices
        self.replaced_instant = replaced
        self.pending_compaction_instant, self.pending_clustering_instant = compaction, clustering


class FakeHudi:
    """Stands in for the ``hudi`` package."""

    __version__ = "0.8.0-test"
    READABLE_TABLE_VERSIONS = [6, 8, 9]
    HudiTableNotFoundError = HudiTableNotFoundError

    def __init__(self, tables):
        self.tables = tables
        self.copied = None  # the table that a path outside `tables` is a copy of
        fake = self

        class HudiTable:
            def __init__(self, path, options=None):
                self.spec = fake.find(path)
                self.options = options or {}

            def hudi_options(self):
                options = {"hoodie.table.version": str(self.spec.version),
                           "hoodie.table.type": self.spec.table_type,
                           "hoodie.table.name": self.spec.name}
                if self.spec.timezone:
                    options["hoodie.table.timeline.timezone"] = self.spec.timezone
                return options

            def get_timeline(self):
                if self.spec.legacy:
                    return LegacyTimeline(self.spec)
                kind = FakeTimeline if self.spec.plans is None else PlanTimeline
                return kind(self.spec, self.options.get(ARCHIVE) == "true")

            def get_file_groups(self, partition_path=None):
                return [g for g in self.spec.file_groups
                        if partition_path is None or g.partition_path == partition_path]

        self.HudiTable = HudiTable

    def find(self, path):
        if path not in self.tables and self.copied and \
                os.path.isfile(os.path.join(path, ".hoodie", "hoodie.properties")):
            return self.tables[self.copied]
        if path not in self.tables:
            raise HudiTableNotFoundError("Table not found: " + path)
        return self.tables[path]

    def read_table_version(self, path, options=None):
        return self.find(path).version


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
    groups = [FakeGroup("p=a", "f1", [FakeSlice(T2, "f1_0-1-2_%s.parquet" % T2, 1100,
                                                [".f1_%s.log.1_0-1-1" % T2], [77])]),
              FakeGroup("p=b", "f4", [FakeSlice(T3, "f4_0-1-2_%s.parquet" % T3, 950)],
                        clustering=T5)]
    return FakeSpec(version=version, name="sample", active=active, archived=archived,
                    contents=contents, file_groups=groups)


class ToolCase(unittest.TestCase):
    """Runs a tool in-process against the fake hudi module."""

    TABLES = {}

    def setUp(self):
        self.tables = {"/t/cow": sample_table(8), "/t/v6": sample_table(6),
                       "/t/v10": FakeSpec(version=10),
                       "/t/legacy": FakeSpec(version=8, legacy=True,
                                             active=[FakeInstant(T1, "commit")]),
                       "/t/cow/.hoodie/metadata": FakeSpec(
                           version=8, table_type="MERGE_ON_READ", name="sample_metadata",
                           active=[FakeInstant(T1, "deltacommit", "", T1[:-3] + "998")])}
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

    TOOLS = [("commits_show", []), ("commit_showpartitions", ["--latest", "1"]),
             ("commit_showfiles", ["--commit", T1]), ("commit_write_stats", ["--commit", T1]),
             ("write_amplification", []), ("timeline_inspect", [])]

    def test_table_not_found(self):
        for name, extra in self.TOOLS + [("timeline_copy", ["--dest", "/nonexistent/x"])]:
            with self.subTest(name):
                self.error(name, "TABLE_NOT_FOUND", "--path", "/t/missing", *extra)

    def test_unsupported_table_version(self):
        for name, extra in self.TOOLS:
            with self.subTest(name):
                err = self.error(name, "UNSUPPORTED_TABLE_VERSION", "--path", "/t/v10", *extra)
                self.assertIn("table version 10", err["message"])

    def test_instant_not_found(self):
        for name in ("commit_showpartitions", "commit_showfiles", "commit_write_stats"):
            with self.subTest(name):
                err = self.error(name, "INSTANT_NOT_FOUND", "--path", "/t/cow", "--commit",
                                 "20200101000000000")
                self.assertIn("--include-archived", err["remedy"])
                err = self.error(name, "INSTANT_NOT_FOUND", "--path", "/t/cow", "--commit", T6)
                self.assertIn("inflight", err["message"])
        self.error("timeline_inspect", "INSTANT_NOT_FOUND", "--path", "/t/cow", "--instant",
                   "20200101000000000")

    def test_capability_not_available_on_an_older_hudi_rs(self):
        for name, extra in self.TOOLS:
            with self.subTest(name):
                err = self.error(name, "CAPABILITY_NOT_AVAILABLE", "--path", "/t/legacy", *extra)
                self.assertIn("get_instants", err["message"])

    def test_table_not_readable_when_hudi_rs_fails(self):
        self.tables["/t/cow"].contents[(T1, "commit", "")] = HudiCoreError("corrupt file")
        err = self.error("commit_write_stats", "TABLE_NOT_READABLE", "--path", "/t/cow",
                         "--commit", T1)
        self.assertNotIn("corrupt file", err["message"])  # hudi-rs text is not echoed
        self.assertIn("HudiCoreError", err["message"])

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

    def test_a_bug_is_a_tool_error_not_a_read_failure(self):
        self.tables["/t/cow"].contents[(T1, "commit", "")] = TypeError("api changed")
        err = self.error("commit_write_stats", "TOOL_ERROR", "--path", "/t/cow", "--commit", T1)
        self.assertNotIn("api changed", err["message"])


class CommitShowPartitionsTest(ToolCase):

    def test_rows_per_partition(self):
        rows = self.records(self.ok("commit_showpartitions", "--path", "/t/cow", "--commit", T1))
        self.assertEqual([r["partition"] for r in rows], ["p=a", "p=b"])
        a, b = rows
        self.assertEqual((a["total_files_added"], a["total_files_updated"],
                          a["total_records_updated"], a["total_records_inserted"]), (0, 1, 3, 2))
        # the procedure compares with "null" exactly, so "NULL" counts as an updated file
        self.assertEqual((b["total_files_added"], b["total_files_updated"], b["total_errors"]),
                         (1, 1, 1))

    def test_latest_roll_up_and_partition(self):
        out = self.ok("commit_showpartitions", "--path", "/t/cow", "--latest", "3",
                      "--by-partition")
        rows = self.records(out)
        self.assertEqual([(r["partition"], r["commit_count"], r["latest_instant"]) for r in rows],
                         [("p=a", 2, T2), ("p=b", 2, T3)])
        self.assertEqual(rows[1]["total_bytes_written"], 950 + 1000)
        out = self.ok("commit_showpartitions", "--path", "/t/cow", "--commit", T1, "--commit", T2,
                      "--partition", "/p=a/")
        self.assertEqual([(r[0], r[2]) for r in out["rows"]], [(T1, "p=a"), (T2, "p=a")])
        out = self.ok("commit_showpartitions", "--path", "/t/cow", "--commit", T2,
                      "--partition", "p=z")
        self.assertEqual(out["rows"], [])
        self.assertTrue(out["warnings"])

    def test_partitions_with_files_replaced_and_none_written_are_named(self):
        overwrite = commit_metadata(
            "INSERT_OVERWRITE_TABLE", stat("p=a", "f9", writes=1, inserts=1),
            replaced={"p=a": ["f1"], "p=b": ["f2"], "p=c": []})
        dropped = commit_metadata("DELETE_PARTITION",
                                  replaced={"p=%02d" % i: ["f"] for i in range(22)})
        dropped["partitionToWriteStats"] = None
        self.tables["/t/replace"] = FakeSpec(
            active=[FakeInstant(T1, "replacecommit", "", T1),
                    FakeInstant(T2, "replacecommit", "", T2)],
            contents={(T1, "replacecommit", ""): overwrite, (T2, "replacecommit", ""): dropped})
        path = ("--path", "/t/replace")
        one = ("Commit %s (INSERT_OVERWRITE_TABLE) replaced files and wrote none in 1 "
               "partition(s), which have no row: 'p=b'." % T1)
        many = ("Commit %s (DELETE_PARTITION) replaced files and wrote none in 22 partition(s), "
                "which have no row: %s and 2 more."
                % (T2, ", ".join("'p=%02d'" % i for i in range(20))))
        out = self.ok("commit_showpartitions", *path, "--commit", T1)
        self.assertEqual(([r[2] for r in out["rows"]], out["warnings"]), (["p=a"], [one]))
        for tool in ("commit_showpartitions", "commit_showfiles"):
            with self.subTest(tool):
                out = self.ok(tool, *path, "--commit", T2)
                self.assertEqual((out["rows"], out["warnings"]), ([], [many]))
        out = self.ok("commit_showpartitions", *path, "--latest", "2", "--by-partition")
        self.assertEqual(out["warnings"][:2], [many, one])
        for tool in ("commit_showpartitions", "commit_showfiles"):
            with self.subTest(tool, partition=True):
                out = self.ok(tool, *path, "--commit", T1, "--partition", "/p=b")
                self.assertEqual((out["rows"], out["warnings"][0]), ([], one))
                out = self.ok(tool, *path, "--commit", T1, "--partition", "p=a")
                self.assertNotIn("warnings", out)

    def test_archived_commit_needs_the_flag(self):
        self.error("commit_showpartitions", "INSTANT_NOT_FOUND", "--path", "/t/cow", "--commit",
                   A1)
        out = self.ok("commit_showpartitions", "--path", "/t/cow", "--commit", A1,
                      "--include-archived")
        self.assertEqual(out["rows"][0][:3], [A1, "commit", "p=a"])

    def test_arguments(self):
        self.error("commit_showpartitions", "INVALID_ARGUMENT", "--path", "/t/cow")
        self.error("commit_showpartitions", "INVALID_ARGUMENT", "--path", "/t/cow", "--commit",
                   T1, "--latest", "1")
        self.error("commit_showpartitions", "INVALID_ARGUMENT", "--path", "/t/cow", "--latest",
                   "0")


class CommitShowFilesTest(ToolCase):

    def test_files_of_one_commit(self):
        rows = self.records(self.ok("commit_showfiles", "--path", "/t/cow", "--commit", T1))
        self.assertEqual([(r["partition"], r["file_id"]) for r in rows],
                         [("p=a", "f1"), ("p=b", "f2"), ("p=b", "f3")])
        self.assertEqual((rows[0]["previous_commit"], rows[0]["total_records_written"],
                          rows[0]["file_size"], rows[0]["path"]), (A2, 12, 2200, "p=a/f1.parquet"))
        self.assertEqual(rows[0]["total_bytes_written"], 1200)
        out = self.ok("commit_showfiles", "--path", "/t/cow", "--commit", T1, "--partition",
                      "p=b", "--limit", "1")
        self.assertEqual((out["row_count"], out["total_rows"]), (1, 2))

    def test_replace_commit_wins_the_lookup_order(self):
        rows = self.records(self.ok("commit_showfiles", "--path", "/t/cow", "--commit", T3))
        self.assertEqual({r["action"] for r in rows}, {"replacecommit"})


class CommitWriteStatsTest(ToolCase):

    def test_totals_and_runtime(self):
        out = self.ok("commit_write_stats", "--path", "/t/cow", "--commit", T1)
        row = self.records(out)[0]
        self.assertEqual((row["total_bytes_written"], row["total_records_written"],
                          row["avg_record_size"]), (2200, 22, 100))
        self.assertEqual((row["total_files_written"], row["total_partitions_written"]), (3, 2))
        self.assertEqual((row["total_scan_time_ms"], row["total_create_time_ms"],
                          row["total_upsert_time_ms"]), (6, 2, 7))
        self.assertIn("Duration", out["gaps"][-1]["capability"])
        row = self.records(self.ok("commit_write_stats", "--path", "/t/cow", "--commit", T2))[0]
        self.assertEqual(row["avg_record_size"], 123)  # ceil(1100 / 9)
        self.assertIsNone(row["total_scan_time_ms"])

    def test_no_records_written(self):
        self.tables["/t/cow"].contents[(T2, "commit", "")] = commit_metadata("DELETE")
        row = self.records(self.ok("commit_write_stats", "--path", "/t/cow", "--commit", T2))[0]
        self.assertEqual((row["total_records_written"], row["avg_record_size"]), (0, None))

    def test_runtime_stats_warning_on_version_8_only(self):
        out = self.ok("commit_write_stats", "--path", "/t/cow", "--commit", T1)
        self.assertTrue(any("runtimeStats" in w for w in out.get("warnings", [])))
        self.tables["/t/v6"] = sample_table(6)
        out = self.ok("commit_write_stats", "--path", "/t/v6", "--commit", T1)
        self.assertFalse(any("runtimeStats" in w for w in out.get("warnings", [])))

    def test_malformed_metadata_is_not_readable(self):
        bad = {"partitionToWriteStats": {"p=a": [{"numWrites": "abc", "prevCommit": "x"}]}}
        self.tables["/t/cow"].contents[(T2, "commit", "")] = bad
        for name in ("commit_write_stats", "commit_showfiles", "commit_showpartitions"):
            with self.subTest(name):
                self.error(name, "TABLE_NOT_READABLE", "--path", "/t/cow", "--commit", T2)
        out = self.ok("commits_show", "--path", "/t/cow")
        self.assertTrue(any(T2 in w for w in out["warnings"]))
        self.tables["/t/cow"].contents[(T2, "commit", "")] = {"partitionToWriteStats": [1]}
        self.error("commit_write_stats", "TABLE_NOT_READABLE", "--path", "/t/cow", "--commit", T2)

    def test_field_types_the_totals_cannot_use_are_not_readable(self):
        for label, bad in UNUSABLE.items():
            self.tables["/t/v6"].contents[(T2, "commit", "")] = bad
            with self.subTest(label):
                for name in ("commit_write_stats", "commit_showfiles", "commit_showpartitions"):
                    self.error(name, "TABLE_NOT_READABLE", "--path", "/t/v6", "--commit", T2)
                self.error("write_amplification", "TABLE_NOT_READABLE", "--path", "/t/v6")

    def test_counts_beyond_a_long_and_odd_operation_types(self):
        spec = self.tables["/t/v6"]
        for label, bad in (("5e38", '{"partitionToWriteStats": {"p=a": [{"numWrites": 5e38, '
                                    '"numUpdateWrites": 1, "prevCommit": "x"}]}}'),
                           ("401 digits", '{"partitionToWriteStats": {"p=a": [{"numWrites": '
                                          + "9" * 401 + ', "prevCommit": "x"}]}}'),
                           ("operation", '{"operationType": {"a": [1, 2]}}')):
            spec.contents[(T2, "commit", "")] = bad
            with self.subTest(label):
                self.error("write_amplification", "TABLE_NOT_READABLE", "--path", "/t/v6")
                self.error("commit_write_stats", "TABLE_NOT_READABLE", "--path", "/t/v6",
                           "--commit", T2)

    def test_empty_file_note_only_on_version_8_or_later(self):
        self.tables["/t/v6"].contents[(T2, "commit", "")] = HudiCoreError("bad utf-8")
        err = self.error("commit_write_stats", "TABLE_NOT_READABLE", "--path", "/t/v6",
                         "--commit", T2)
        self.assertNotIn("version 8 or 9", err["message"])

    def test_unreadable_completed_commit_names_the_empty_file_case(self):
        self.tables["/t/cow"].contents[(T2, "commit", "")] = HudiCoreError("Avro reader")
        err = self.error("commit_write_stats", "TABLE_NOT_READABLE", "--path", "/t/cow",
                         "--commit", T2)
        self.assertIn("empty metadata file of table version 8 or 9", err["message"])

    def test_empty_metadata_counts_as_nothing_with_a_warning(self):
        # hudi-rs returns empty contents for an empty file on table version 6 only
        self.tables["/t/v6"].contents[(T2, "commit", "")] = ""
        for name, extra in (("commit_write_stats", ["--commit", T2]),
                            ("commit_showfiles", ["--commit", T2]),
                            ("commit_showpartitions", ["--commit", T2]),
                            ("commits_show", []), ("write_amplification", [])):
            with self.subTest(name):
                out = self.ok(name, "--path", "/t/v6", *extra)
                self.assertTrue(any("empty metadata file" in w for w in out["warnings"]))
        row = self.records(self.ok("commits_show", "--path", "/t/v6"))[1]
        self.assertEqual((row["instant"], row["total_bytes_written"]), (T2, 0))

    def test_inserts_need_a_previous_commit(self):
        self.tables["/t/cow"].contents[(T2, "commit", "")] = commit_metadata(
            "INSERT", stat("p=a", "f1", writes=5, inserts=5), stat("p=a", "f5", prev=None,
                                                                   writes=3, inserts=3))
        row = self.records(self.ok("commit_write_stats", "--path", "/t/cow", "--commit", T2))[0]
        self.assertEqual((row["total_records_written"], row["total_inserts"]), (8, 5))

    def test_pending_table_service_is_named(self):
        err = self.error("commit_write_stats", "INSTANT_NOT_FOUND", "--path", "/t/cow",
                         "--commit", T5)
        self.assertIn("clustering", err["message"])
        self.assertIn("requested", err["message"])


class WriteAmplificationTest(ToolCase):

    def test_factor_and_total(self):
        rows = self.records(self.ok("write_amplification", "--path", "/t/cow",
                                    "--include-archived"))
        self.assertEqual([r["instant"] for r in rows], [T3, T2, T1, A2, A1, "Total"])
        by = {r["instant"]: r for r in rows}
        self.assertEqual((by[T1]["write_amplification_factor"],
                          by[T1]["bytes_per_upserted_record"]), (7.33, 734))
        self.assertIsNone(by[T3]["write_amplification_factor"])
        self.assertEqual((by["Total"]["total_upserted"], by["Total"]["total_written"]),
                         (5, 22 + 9 + 10 + 10 + 10))
        self.assertIsNone(by["Total"]["action"])

    def test_delta_commits_only_when_asked(self):
        mor = FakeSpec(table_type="MERGE_ON_READ", active=[FakeInstant(T1, "deltacommit", "", T1)],
                       contents={(T1, "deltacommit", ""): commit_metadata(
                           "UPSERT", stat("p", "f", prev=A1, writes=4, updates=2))})
        self.tables["/t/mor"] = mor
        out = self.ok("write_amplification", "--path", "/t/mor")
        self.assertEqual([r[0] for r in out["rows"]], ["Total"])
        self.assertTrue(out["warnings"])
        out = self.ok("write_amplification", "--path", "/t/mor", "--include-deltacommits")
        self.assertEqual(out["rows"][0][5], 2.0)

    def test_updates_that_a_compaction_merges_count_once_in_the_total(self):
        def spec(*commits):
            return FakeSpec(
                table_type="MERGE_ON_READ",
                active=[FakeInstant(t, action, "", t) for t, action, *_ in commits],
                contents={(t, action, ""): commit_metadata(
                    op, stat("p", "f", prev=A1, writes=writes, updates=updates, nbytes=writes))
                    for t, action, op, writes, updates in commits})
        self.tables["/t/mor"] = spec((T1, "deltacommit", "UPSERT", 100, 100),
                                     (T2, "deltacommit", "LOG_COMPACT", 100, 100),
                                     (T3, "commit", "COMPACT", 10000, 100),
                                     (T4, "replacecommit", "CLUSTER", 50, 0))
        path = ("--path", "/t/mor")
        archived = self.ok("write_amplification", *path, "--include-deltacommits",
                           "--include-archived")
        self.assertNotIn("warnings", archived)
        out = self.ok("write_amplification", *path, "--include-deltacommits")
        self.assertEqual(archived["rows"], out["rows"])
        self.assertEqual([r[2] for r in out["rows"]], [0, 100, 100, 100, 100])
        self.assertEqual(out["rows"][-1], ["Total", None, 100, 10250, 10250, 102.5, 103])
        # some delta commits of the first compaction can be archived, and the others not
        self.assertIn("may have merged delta commits that are not listed", out["warnings"][0])
        # without the flag the compaction is the only one to count them
        out = self.ok("write_amplification", *path)
        self.assertEqual(out["rows"][-1][2:4], [100, 10050])
        self.assertNotIn("warnings", out)
        for narrowed in (["--start", T1], ["--start", T3], ["--limit", "2"]):
            with self.subTest(narrowed):
                out = self.ok("write_amplification", *path, "--include-deltacommits", *narrowed)
                self.assertIn("may have merged delta commits that are not listed",
                              out["warnings"][0])
        self.assertIsNone(out["rows"][-1][5], "no update is listed")
        out = self.ok("write_amplification", *path, "--include-deltacommits", "--limit", "1")
        self.assertNotIn("warnings", out, "no compaction is listed")
        # the delta commits before the first compaction are archived
        self.tables["/t/mor"] = spec((T3, "commit", "COMPACT", 10000, 100),
                                     (T4, "deltacommit", "UPSERT", 10, 10))
        out = self.ok("write_amplification", *path, "--include-deltacommits")
        self.assertEqual(len(out["warnings"]), 1)

    def test_factor_rounds_as_stats_wa(self):
        import write_amplification as wa
        # 43 / 40 is 1.075: a 32-bit float holds it just above, so DecimalFormat gives 1.08
        self.assertEqual([wa.factor(43, 40), wa.factor(1, 3), wa.factor(5, 0)], [1.08, 0.33, None])

    def test_limit_keeps_the_total_row(self):
        out = self.ok("write_amplification", "--path", "/t/cow", "--limit", "1")
        self.assertEqual([r[0] for r in out["rows"]], [T3, "Total"])
        self.assertEqual((out["row_count"], out["total_rows"], out["truncated"]), (2, 4, True))
        usage = " ".join(self.ok("write_amplification", "--help")["rows"][0][0].split())
        self.assertIn("the Total row over them is extra", usage)


class TimelineInspectTest(ToolCase):

    def test_list_latest_states_newest_first(self):
        out = self.ok("timeline_inspect", "--path", "/t/cow")
        self.assertEqual([tuple(r[:3]) for r in out["rows"]],
                         [(T6, "commit", "inflight"), (T5, "clustering", "requested"),
                          (T4, "clean", "completed"), (T3, "savepoint", "completed"),
                          (T3, "replacecommit", "completed"), (T2, "commit", "completed"),
                          (T1, "commit", "completed")])
        self.assertEqual([g["capability"] for g in out["gaps"]],
                         ["Time of each state transition", "Indexing instants"])

    def test_filters(self):
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--state", "pending")
        self.assertEqual([r[0] for r in out["rows"]], [T6, T5])
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--action", "clean",
                      "--action", "savepoint")
        self.assertEqual([r[1] for r in out["rows"]], ["clean", "savepoint"])
        # T5 was requested at epoch 0, T6 just now
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--min-age-minutes", "5")
        self.assertEqual([r[0] for r in out["rows"]], [T5])

    def test_archived_timeline_shows_each_instant_once(self):
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--archived-only")
        self.assertEqual([tuple(r[:3]) for r in out["rows"]],
                         [(T1, "commit", "completed"), (A2, "commit", "completed"),
                          (A1, "commit", "completed")])
        self.assertTrue(any("LSM" in g["detail"] for g in out["gaps"]))
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--include-archived",
                      "--state", "completed", "--end", A2)
        self.assertEqual([r[4] for r in out["rows"]], ["archived", "archived"])

    def test_metadata_table(self):
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--metadata-table")
        self.assertEqual(out["rows"], [[T1, "deltacommit", "completed", T1[:-3] + "998",
                                        "active"]])
        self.assertEqual(out["table"]["name"], "sample_metadata")
        self.error("timeline_inspect", "TABLE_NOT_FOUND", "--path", "/t/v6", "--metadata-table")

    def test_one_instant(self):
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--instant", T3)
        rows = self.records(out)
        self.assertEqual([r["action"] for r in rows], ["savepoint", "replacecommit"])
        self.assertEqual(rows[0]["metadata"]["savepointedBy"], "me")
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--instant", T5)
        self.assertEqual(self.records(out)[0]["metadata"]["clusteringPlan"], {"inputGroups": [{}]})
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--instant", T6)
        self.assertIsNone(self.records(out)[0]["metadata"])
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--instant", A1,
                      "--include-archived")
        self.assertEqual(self.records(out)[0]["timeline"], "archived")

    def test_the_plan_of_an_inflight_table_service(self):
        spec = self.tables["/t/cow"]
        spec.active += [FakeInstant(T6, "compaction", "inflight"),
                        FakeInstant(T6, "rollback", "inflight")]
        argv = ("timeline_inspect", "--path", "/t/cow", "--instant", T6, "--action")
        for action in ("compaction", "rollback"):
            with self.subTest(action):
                out = self.ok(*argv, action)
                self.assertIsNone(out["rows"][0][5])
                self.assertIn("(%s, inflight): its plan was not read" % action,
                              out["warnings"][0])
                self.assertIn("apache/hudi-rs#1718", out["warnings"][0])
        # an inflight commit has no plan, and an empty file says nothing is wrong
        self.assertNotIn("warnings", self.ok(*argv, "commit"))
        spec.plans = {(T6, "compaction", "inflight"): {"operations": [{"fileId": "f1"}]},
                      (T6, "rollback", "inflight"): HudiCoreError("no requested file")}
        out = self.ok(*argv, "compaction")
        self.assertEqual(out["rows"][0][5], {"operations": [{"fileId": "f1"}]})
        self.assertNotIn("warnings", out)
        out = self.ok(*argv, "rollback")
        self.assertIsNone(out["rows"][0][5])
        self.assertIn("HudiCoreError", out["warnings"][0])
        spec.plans[(T6, "compaction", "inflight")] = ""
        self.assertIn("no plan to show", self.ok(*argv, "compaction")["warnings"][0])

    def test_indexing_instants_are_a_gap(self):
        def names(*argv):
            out = self.ok("timeline_inspect", "--path", "/t/cow", *argv)
            return [g["capability"] for g in out["gaps"]]
        self.assertIn("Indexing instants", names())
        self.assertIn("Indexing instants", names("--state", "pending"))
        self.assertNotIn("Indexing instants", names("--action", "clean"))
        self.assertNotIn("Indexing instants", names("--metadata-table"))

    def test_an_age_in_local_time_is_a_warning(self):
        path = ("timeline_inspect", "--path", "/t/cow")
        for timezone, warned in ((None, True), ("LOCAL", True), ("UTC", False), ("utc", False)):
            self.tables["/t/cow"].timezone = timezone
            with self.subTest(timezone):
                self.assertNotIn("warnings", self.ok(*path))
                out = self.ok(*path, "--min-age-minutes", "5")
                self.assertEqual("warnings" in out, warned)

    def test_a_trace_says_that_the_archive_was_not_read(self):
        for argv in (["--file-group", "f1"], ["--trace-partition", "p=a"]):
            with self.subTest(argv):
                out = self.ok("timeline_inspect", "--path", "/t/cow", *argv)
                self.assertEqual(len(out["warnings"]), 1)
                self.assertIn("--include-archived", out["warnings"][0])
                out = self.ok("timeline_inspect", "--path", "/t/cow", *argv, "--include-archived")
                self.assertNotIn("warnings", out)
        error = self.error("timeline_inspect", "INVALID_ARGUMENT", "--path", "/t/cow", "--file",
                           "gone.parquet")
        self.assertIn("--include-archived", error["remedy"])

    def test_trace_file_group(self):
        rows = self.records(self.ok("timeline_inspect", "--path", "/t/cow", "--file-group", "f1",
                                    "--include-archived"))
        self.assertEqual([(r["instant"], r["event"], r["previous_commit"]) for r in rows],
                         [(T2, "written", T1), (T1, "written", A2), (A2, "written", A1),
                          (A1, "written", "null")])
        rows = self.records(self.ok("timeline_inspect", "--path", "/t/cow", "--file-group", "f2"))
        self.assertEqual([(r["instant"], r["event"]) for r in rows],
                         [(T3, "replaced"), (T1, "written")])
        self.assertIsNone(rows[0]["num_writes"])
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--file-group", "f1",
                      "--partition", "p=b")
        self.assertEqual(out["rows"], [])
        self.assertTrue(out["warnings"])

    def test_trace_partition(self):
        rows = self.records(self.ok("timeline_inspect", "--path", "/t/cow", "--trace-partition",
                                    "p=b"))
        self.assertEqual([(r["instant"], r["event"], r["file_id"]) for r in rows],
                         [(T3, "written", "f4"), (T3, "replaced", "f2"), (T3, "replaced", "f3"),
                          (T1, "written", "f2"), (T1, "written", "f3")])

    def test_find_file(self):
        rows = self.records(self.ok("timeline_inspect", "--path", "/t/cow", "--file",
                                    "p=a/.f1_%s.log.1_0-1-1" % T2))
        self.assertEqual((rows[0]["kind"], rows[0]["file_id"], rows[0]["base_instant"],
                          rows[0]["size_bytes"]), ("log", "f1", T2, 77))
        rows = self.records(self.ok("timeline_inspect", "--path", "/t/cow", "--file",
                                    "f4_0-1-2_%s.parquet" % T3, "--partition", "p=b"))
        self.assertEqual((rows[0]["kind"], rows[0]["pending_clustering"]), ("base", T5))
        err = self.error("timeline_inspect", "INVALID_ARGUMENT", "--path", "/t/cow",
                         "--file", "f9_0-1-2_%s.parquet" % T1)
        self.assertIn("not a file of any slice", err["message"])
        self.error("timeline_inspect", "INVALID_ARGUMENT", "--path", "/t/cow", "--file", "")
        self.error("timeline_inspect", "INVALID_ARGUMENT", "--path", "/t/cow", "--file-group", "")
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--file",
                      "f4_0-1-2_%s.parquet" % T3)
        self.assertTrue(any("parses a file name" in w for w in out["warnings"]))

    def test_archive_entries_keep_every_state(self):
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--archive-entries")
        self.assertEqual([tuple(r[:3]) for r in out["rows"]][-3:],
                         [(A1, "commit", "completed"), (A1, "commit", "inflight"),
                          (A1, "commit", "requested")])
        self.assertEqual(out["total_rows"], 7)
        self.assertEqual(self.records(out)[-3]["metadata"]["operationType"], "INSERT")

    def test_empty_metadata(self):
        spec = self.tables["/t/cow"]
        spec.contents[(T2, "commit", "")] = ""
        spec.contents[(T1, "commit", "")] = HudiCoreError("truncated Avro")
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--empty-metadata")
        self.assertEqual([(r[0], r[5] is None) for r in out["rows"]], [(T2, True), (T1, False)])
        self.assertIn("HudiCoreError", out["rows"][1][5])

    def test_contents_the_totals_cannot_use_are_still_shown(self):
        spec = self.tables["/t/v6"]
        shown = {"not json": "{not json", "too deep to parse": None, "too deep to print": None}
        for label, bad in UNUSABLE.items():
            spec.contents[(T2, "commit", "")] = bad
            with self.subTest(label):
                err = self.error("commit_write_stats", "TABLE_NOT_READABLE", "--path", "/t/v6",
                                 "--commit", T2)
                self.assertIn("timeline_inspect.py --instant " + T2, err["remedy"])
                out = self.ok("timeline_inspect", "--path", "/t/v6", "--instant", T2)
                self.assertEqual(out["rows"][0][5], shown.get(label, out["rows"][0][5]))
                self.assertEqual("warnings" in out, label in shown)
                out = self.ok("timeline_inspect", "--path", "/t/v6", "--trace-partition", "p=a")
                self.assertTrue(any(T2 in w for w in out["warnings"]))
                out = self.ok("timeline_inspect", "--path", "/t/v6", "--empty-metadata")
                self.assertIn(T2, [r[0] for r in out["rows"]])

    def test_an_instant_hudi_rs_cannot_read_is_null_with_a_warning(self):
        self.tables["/t/cow"].contents[(T2, "commit", "")] = HudiCoreError("Avro reader")
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--instant", T2)
        self.assertIsNone(out["rows"][0][5])
        self.assertTrue(any("empty metadata file" in w for w in out["warnings"]))

    def test_a_json_null_is_shown_as_null(self):
        self.tables["/t/v6"].contents[(T2, "commit", "")] = "null"
        out = self.ok("timeline_inspect", "--path", "/t/v6", "--instant", T2)
        self.assertIsNone(out["rows"][0][5])
        self.assertNotIn("warnings", out)

    def test_partition_that_is_not_utf8(self):
        self.error("timeline_inspect", "INVALID_ARGUMENT", "--path", "/t/cow", "--file", "x",
                   "--partition", "p=\udcff")

    def test_metadata_table_instants_of_version_6(self):
        mdt_instant = T1 + "001"
        self.tables["/t/cow"].active.append(FakeInstant(mdt_instant, "deltacommit", "", None))
        self.tables["/t/cow"].contents[(mdt_instant, "deltacommit", "")] = commit_metadata("UPSERT")
        out = self.ok("timeline_inspect", "--path", "/t/cow", "--instant", mdt_instant)
        self.assertEqual(out["rows"][0][0], mdt_instant)
        self.ok("timeline_inspect", "--path", "/t/cow", "--start", mdt_instant)
        self.error("timeline_inspect", "INVALID_ARGUMENT", "--path", "/t/cow", "--instant",
                   T1 + "0")

    def test_options_that_do_not_apply(self):
        for argv in (["--file", "x", "--action", "clean"], ["--instant", T1, "--state", "pending"],
                     ["--file-group", "f1", "--min-age-minutes", "1"],
                     ["--archive-entries", "--include-archived"], ["--partition", "p=a"],
                     ["--file", "x", "--metadata-table"],
                     ["--instant", T1, "--file-group", "f1"],
                     ["--state", "completed", "--min-age-minutes", "1"],
                     ["--archived-only", "--include-archived"],
                     ["--archived-only", "--state", "pending"],
                     ["--include-archived", "--min-age-minutes", "1"]):
            with self.subTest(argv):
                self.error("timeline_inspect", "INVALID_ARGUMENT", "--path", "/t/cow", *argv)


class TimelineCopyTest(ToolCase):

    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.table = self.root / "table"
        files = {".hoodie/hoodie.properties": "hoodie.table.version=8\n",
                 ".hoodie/timeline/%s_%s.commit" % (T1, T1): "{}",
                 ".hoodie/timeline/history/manifest_1": "m",
                 ".hoodie/metadata/files/files-0000_0-1-1_x.hfile": "index data",
                 ".hoodie/metadata/.hoodie/hoodie.properties": "hoodie.table.version=8\n",
                 "p=a/f1_0-1-2_%s.parquet" % T1: "table data"}
        for relative, text in files.items():
            target = self.table / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text)
        spec = sample_table(8)
        self.tables[str(self.table)] = spec
        self.hudi.copied = str(self.table)
        self.tables[str(self.table / ".hoodie" / "metadata")] = FakeSpec(version=8)

    def test_copies_the_timeline_without_data(self):
        dest = self.root / "copy"
        out = self.ok("timeline_copy", "--path", str(self.table), "--dest", str(dest))
        self.assertEqual([r[0] for r in out["rows"]],
                         [".hoodie/hoodie.properties", ".hoodie/timeline/%s_%s.commit" % (T1, T1),
                          ".hoodie/timeline/history/manifest_1"])
        self.assertEqual((dest / ".hoodie/hoodie.properties").read_text(),
                         "hoodie.table.version=8\n")
        self.assertFalse((dest / "p=a").exists())
        self.assertFalse((dest / ".hoodie/metadata").exists())

    def archive(self, version, *manifests, folder=".hoodie/timeline/history"):
        folder = self.table / folder
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "_version_").write_text(version)
        for number in manifests:
            (folder / ("manifest_%d" % number)).write_text("m")

    def test_an_archived_timeline_that_moves_on_during_the_copy(self):
        import timeline_copy as tc
        listed = tc.timeline_files
        for folder in (".hoodie/timeline/history", ".hoodie/metadata/.hoodie/timeline/history"):
            self.archive("1", 1, folder=folder)

            def then_archive(*args, folder=folder):
                files = listed(*args)
                self.archive("2", 2, folder=folder)
                return files
            argv = ("timeline_copy", "--path", str(self.table), "--include-metadata-table",
                    "--dest", str(self.root / "copy"))
            with self.subTest(folder):
                with mock.patch.object(tc, "timeline_files", then_archive):
                    err = self.error(argv[0], "TABLE_NOT_READABLE", *argv[1:])
                self.assertIn(folder + "/manifest_2", err["message"])
                self.assertIn("run the copy again", err["remedy"])
                self.assertFalse((self.root / "copy").exists())
                self.ok(*argv)
                shutil.rmtree(str(self.root / "copy"))

    def test_an_archived_file_that_the_copy_lacks(self):
        import timeline_copy as tc
        history = self.table / ".hoodie" / "timeline" / "history"
        listed = tc.timeline_files

        def manifest(number):
            (history / ("manifest_%d" % number)).write_text(
                json.dumps({"files": [{"fileName": "%d.parquet" % number, "fileLen": 1}]}))

        def without_the_file(*args):
            files, *rest = listed(*args)
            return ([f for f in files if not f[0].endswith("/1.parquet")], *rest)

        def then_two_archivals(*args):
            files = without_the_file(*args)
            self.archive("3", 3)
            manifest(3)
            (history / "1.parquet").unlink()
            return files
        self.archive("1", 1)
        manifest(1)
        argv = ("--path", str(self.table), "--dest", str(self.root / "copy"))
        for versioned in (True, False):
            for changed in (without_the_file, then_two_archivals):
                with self.subTest(changed.__name__, versioned=versioned):
                    self.archive("1", 1)
                    manifest(1)
                    (history / "1.parquet").write_text("p")
                    if not versioned:
                        (history / "_version_").unlink()
                        (history / "manifest_3").unlink(missing_ok=True)
                    with mock.patch.object(tc, "timeline_files", changed):
                        err = self.error("timeline_copy", "TABLE_NOT_READABLE", *argv)
                    self.assertIn("changed during the copy, which lacks .hoodie/timeline/history/",
                                  err["message"])
                    self.assertIn("run the copy again", err["remedy"])
                    self.assertFalse((self.root / "copy").exists())
        # the manifest that the copied _version_ names is gone from the table, which moved on
        self.archive("1")
        (history / "manifest_1").unlink()
        check = tc.check_archive_versions

        def after_an_archival(*args):
            self.archive("3", 3)
            return check(*args)
        with mock.patch.object(tc, "check_archive_versions", after_an_archival):
            err = self.error("timeline_copy", "TABLE_NOT_READABLE", *argv)
        self.assertIn("lacks .hoodie/timeline/history/manifest_1;", err["message"])
        # the table lacks it as well, and did not change
        self.archive("1", 1)
        manifest(1)
        (history / "1.parquet").unlink(missing_ok=True)
        out = self.ok("timeline_copy", *argv)
        self.assertIn("1.parquet, which the table does not have", " ".join(out["warnings"]))

    def test_an_archived_timeline_that_was_damaged_is_copied_as_it_is(self):
        for number, (version, warned) in enumerate((("7", True), ("1\n", False), ("", False),
                                                    ("x", False), ("\u00b2", False))):
            self.archive(version)
            with self.subTest(version):
                out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                              str(self.root / ("copy%d" % number)))
                self.assertEqual(any("manifest_7, which the table does not have" in w
                                     for w in out["warnings"]), warned)

    def test_the_json_is_read_from_the_copy(self):
        dest = self.root / "copy"
        opened = []
        real = ts.open_table
        with mock.patch.object(ts, "open_table",
                               lambda path, **kw: opened.append(path) or real(path, **kw)):
            self.ok("timeline_copy", "--path", str(self.table), "--dest", str(dest),
                    "--export-json")
        self.assertEqual(opened, [str(self.table), str(dest)])

    def test_a_compressed_file_is_copied_as_it_is(self):
        packed = gzip.compress(b"text")
        (self.table / ".hoodie" / "old.gz").write_bytes(packed)
        self.ok("timeline_copy", "--path", str(self.table), "--dest", str(self.root / "copy"))
        self.assertEqual((self.root / "copy" / ".hoodie" / "old.gz").read_bytes(), packed)

    def test_hadoop_names_for_s3(self):
        import timeline_copy as tc
        from pyarrow import fs as pafs
        opened = []
        with mock.patch.object(pafs, "FileSystem", mock.Mock(
                from_uri=lambda uri: opened.append(uri) or (None, "b/t"))):
            for scheme in ("s3a", "S3N", "s3", "gs"):
                self.assertEqual(tc.storage(scheme + "://b/t")[1:], ("b/t", None))
        self.assertEqual(opened, ["s3://b/t", "s3://b/t", "s3://b/t", "gs://b/t"])

    def test_metadata_table_timeline_and_json(self):
        dest = self.root / "copy"
        out = self.ok("timeline_copy", "--path", str(self.table), "--dest", str(dest),
                      "--include-metadata-table", "--export-json", "--action", "commit")
        paths = [r[0] for r in out["rows"]]
        self.assertIn(".hoodie/metadata/.hoodie/hoodie.properties", paths)
        self.assertNotIn(".hoodie/metadata/files/files-0000_0-1-1_x.hfile", paths)
        exported = sorted(p for p in paths if p.startswith("instants/"))
        self.assertEqual(exported, sorted(
            "instants/%s.commit.%s.json" % (t, s)
            for t, s in [(T1, "completed"), (T2, "completed"), (T6, "inflight"),
                         (A1, "requested"), (A1, "inflight"), (A1, "completed"),
                         (A2, "completed")]))
        body = json.loads((dest / ("instants/%s.commit.completed.json" % T1)).read_text())
        self.assertEqual((body["timeline"], body["metadata"]["operationType"]),
                         ("active", "UPSERT"))

    def test_refusals(self):
        busy = self.root / "busy"
        busy.mkdir()
        (busy / "x").write_text("x")
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   str(busy))
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   str(self.table / "inside"))
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   str(self.root / "c"), "--max-bytes", "3")
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   "s3://bucket/copy")
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest", "")
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   "file:" + str(self.root / "c"))
        self.assertFalse((self.root / "c").exists())
        blocker = self.root / "file"
        blocker.write_text("x")
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   str(blocker / "sub"))

    def test_a_file_uri_cannot_copy_into_the_table(self):
        uri = "file://" + str(self.table)
        self.tables[uri] = self.tables[str(self.table)]
        err = self.error("timeline_copy", "INVALID_ARGUMENT", "--path", uri, "--dest",
                         str(self.table / ".hoodie" / "inside"))
        self.assertIn("inside the table", err["message"])
        self.assertFalse((self.table / ".hoodie" / "inside").exists())

    def test_dest_inside_the_table_in_other_case(self):
        probe = self.root / "CaseProbe"
        probe.mkdir()
        if not (self.root / "caseprobe").exists():
            self.skipTest("the file system here is case-sensitive")
        for dest in (str(self.table).upper() + "/inside",
                     str(self.table) + "/.HOODIE/x"):
            with self.subTest(dest):
                self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                           "--dest", dest)
        self.assertFalse((self.table / "inside").exists())
        self.assertFalse((self.table / ".hoodie" / "x").exists())

    def test_export_counts_against_max_bytes(self):
        dest = self.root / "copy"
        err = self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                         str(dest), "--export-json", "--max-bytes", "60")
        self.assertIn("exported", err["message"])
        self.assertFalse(dest.exists())

    def test_export_reports_archive_gap(self):
        out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                      str(self.root / "copy"), "--export-json")
        self.assertTrue(any("archived timeline" in g["capability"] for g in out["gaps"]))

    def test_links_are_not_followed(self):
        outside = self.root / "outside"
        outside.mkdir()
        (outside / "secret.txt").write_text("s")
        os.symlink(str(self.table), str(self.table / ".hoodie" / "up"))
        os.symlink(str(outside), str(self.table / ".hoodie" / "linkdir"))
        os.symlink(str(outside / "secret.txt"), str(self.table / ".hoodie" / "secret"))
        os.symlink(str(self.root / "gone"), str(self.table / ".hoodie" / "dangling"))
        dest = self.root / "copy"
        out = self.ok("timeline_copy", "--path", str(self.table), "--dest", str(dest))
        self.assertEqual([r[0] for r in out["rows"]],
                         [".hoodie/hoodie.properties", ".hoodie/timeline/%s_%s.commit" % (T1, T1),
                          ".hoodie/timeline/history/manifest_1"])
        self.assertTrue(any("links" in w for w in out["warnings"]))

    def test_keys_that_leave_the_folder_are_skipped(self):
        import timeline_copy as tc
        self.assertIsNone(tc._safe_relative(".hoodie/../../evil.txt"))
        self.assertIsNone(tc._safe_relative("/abs"))
        self.assertEqual(tc._safe_relative(".hoodie/a/b"), ".hoodie/a/b")
        self.assertFalse((self.root / "c").exists())
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   str(self.root / "c"), "--action", "commit")
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table))

    def test_an_unreadable_instant_is_exported_with_a_warning(self):
        dest = self.root / "copy"
        spec = self.tables[str(self.table)]
        spec.contents[(T1, "commit", "")] = HudiCoreError("boom")
        spec.contents[(T2, "commit", "")] = '{"extraMetadata": {"x": NaN}}'
        out = self.ok("timeline_copy", "--path", str(self.table), "--dest", str(dest),
                      "--export-json")
        self.assertTrue(any(T1 in w and "HudiCoreError" in w for w in out["warnings"]))
        body = json.loads((dest / ("instants/%s.commit.completed.json" % T1)).read_text())
        self.assertIsNone(body["metadata"])
        text = (dest / ("instants/%s.commit.completed.json" % T2)).read_text()
        self.assertIn("NaN", text)

    def test_a_file_that_cannot_be_written_is_a_dest_error(self):
        dest = self.root / "copy"
        real_open = open
        full = OSError(28, "No space left on device")
        opened = mock.MagicMock()  # a buffered file fails again when it is closed
        opened.write.side_effect = opened.close.side_effect = full
        opened.__exit__.side_effect = full
        for failure in (full, [opened] * 9):
            fake = mock.Mock(side_effect=failure)

            def on_full_disk(path, mode="r", fake=fake, **kwargs):
                writes = "x" in mode and str(path).startswith(str(dest))
                return (fake if writes else real_open)(path, mode, **kwargs)

            with self.subTest(failure=failure), mock.patch("builtins.open", on_full_disk):
                err = self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                                 "--dest", str(dest))
                self.assertIn("in --dest", err["message"])
            self.assertFalse(dest.exists())

    def test_a_failed_copy_leaves_nothing(self):
        dest = self.root / "copy"
        with mock.patch("json.dump", side_effect=OSError("disk full")):
            self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                       "--dest", str(dest), "--export-json")
        self.assertFalse(dest.exists())
        dest.mkdir()
        with mock.patch("json.dump", side_effect=OSError("disk full")):
            self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                       "--dest", str(dest), "--export-json")
        self.assertEqual(os.listdir(dest), [])

    def test_export_is_refused_when_hoodie_holds_links(self):
        outside = self.root / "outside"
        outside.mkdir()
        (outside / "secret.txt").write_text("s")
        os.symlink(str(outside / "secret.txt"),
                   str(self.table / ".hoodie" / ("%s.commit.requested" % T6)))
        dest = self.root / "copy"
        err = self.error("timeline_copy", "TABLE_NOT_READABLE", "--path", str(self.table),
                         "--dest", str(dest), "--export-json")
        self.assertIn("links", err["message"])
        self.assertFalse(dest.exists())
        self.ok("timeline_copy", "--path", str(self.table), "--dest", str(dest))

    def test_a_table_hudi_rs_cannot_open_is_still_copied(self):
        with mock.patch.object(ts, "open_table", side_effect=lt.ToolError(
                "UNSUPPORTED_TABLE_VERSION", "version 5", "use Spark")):
            out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                          str(self.root / "copy"))
            self.assertNotIn("table", out)
            self.assertTrue(any("cannot open" in w for w in out["warnings"]))
            self.error("timeline_copy", "UNSUPPORTED_TABLE_VERSION", "--path", str(self.table),
                       "--dest", str(self.root / "copy2"), "--export-json")
        with mock.patch.object(ts, "open_table", side_effect=lt.ToolError(
                "TABLE_NOT_FOUND", "none", "check")):
            # such as a table left with only hoodie.properties.backup after a crash
            out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                          str(self.root / "copy3"))
            self.assertTrue(any("TABLE_NOT_FOUND" in w for w in out["warnings"]))
        self.error("timeline_copy", "TABLE_NOT_FOUND", "--path", str(self.root), "--dest",
                   str(self.root.parent / (self.root.name + "-copy4")))

    def test_a_damaged_metadata_table_keeps_the_data_table(self):
        with mock.patch.object(ts, "open_metadata_table", side_effect=lt.ToolError(
                "UNSUPPORTED_TABLE_VERSION", "version 99", "use Spark")):
            out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                          str(self.root / "copy"), "--include-metadata-table")
        self.assertEqual(out["table"]["name"], "sample")
        self.assertTrue(any("metadata table" in w for w in out["warnings"]))

    def test_a_linked_properties_file_is_not_read(self):
        props = self.table / ".hoodie" / "hoodie.properties"
        outside = self.root / "outside.properties"
        props.rename(outside)
        os.symlink(str(outside), str(props))
        with mock.patch.object(ts, "open_table") as opened:
            out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                          str(self.root / "copy"))
        opened.assert_not_called()
        self.assertNotIn("table", out)
        self.assertNotIn(".hoodie/hoodie.properties", [r[0] for r in out["rows"]])

    def test_a_pipe_under_hoodie_is_never_read(self):
        props = self.table / ".hoodie" / "hoodie.properties"
        props.unlink()
        os.mkfifo(str(props))
        with mock.patch.object(ts, "open_table") as opened:
            out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                          str(self.root / "copy"))
            self.error("timeline_copy", "TABLE_NOT_READABLE", "--path", str(self.table),
                       "--dest", str(self.root / "copy2"), "--export-json")
        opened.assert_not_called()
        self.assertTrue(any("not opened" in w for w in out["warnings"]))

    def test_metadata_table_presence_comes_from_the_files(self):
        shutil.rmtree(str(self.table / ".hoodie" / "metadata" / ".hoodie"))
        self.error("timeline_copy", "TABLE_NOT_FOUND", "--path", str(self.table), "--dest",
                   str(self.root / "copy"), "--include-metadata-table")
        (self.table / ".hoodie" / "metadata" / ".hoodie").mkdir()
        (self.table / ".hoodie" / "metadata" / ".hoodie" / "hoodie.properties.backup") \
            .write_text("hoodie.table.version=8\n")
        with mock.patch.object(ts, "open_metadata_table", side_effect=lt.ToolError(
                "TABLE_NOT_FOUND", "none", "check")):
            out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                          str(self.root / "copy"), "--include-metadata-table")
        self.assertIn(".hoodie/metadata/.hoodie/hoodie.properties.backup",
                      [r[0] for r in out["rows"]])

    def remove_while_listing(self, folder, gone):
        """Patches os.walk so that a writer removes ``gone`` once ``folder`` has been listed."""
        real = os.walk

        def walk(top, **kwargs):
            for entry in real(top, **kwargs):
                if entry[0] == os.path.realpath(folder):
                    shutil.rmtree(gone) if gone.is_dir() else gone.unlink()
                yield entry
        return mock.patch("os.walk", walk)

    def test_a_table_that_changes_during_the_listing(self):
        meta = self.table / ".hoodie"
        # the file first: the folder that holds it goes next
        for folder, gone in ((meta / "timeline", meta / "timeline" / ("%s_%s.commit" % (T1, T1))),
                             (meta, meta / "timeline")):
            dest = self.root / ("copy-" + gone.name)
            with self.subTest(gone.name), self.remove_while_listing(folder, gone):
                err = self.error("timeline_copy", "TABLE_NOT_READABLE", "--path", str(self.table),
                                 "--dest", str(dest))
                self.assertIn("changed", err["message"])
                self.assertIn("again", err["remedy"])
                self.assertFalse(gone.exists())
                self.assertFalse(dest.exists())

    def test_write_markers_are_left_out(self):
        import timeline_copy as tc
        from pyarrow import fs as pafs
        for base in (".hoodie", ".hoodie/metadata/.hoodie"):
            marker = self.table / base / ".temp" / T6 / "MARKERS0"
            marker.parent.mkdir(parents=True)
            marker.write_text("m")
        # a storage listing gives the same files as a local one
        remote = tc.timeline_files(pafs.LocalFileSystem(), str(self.table), None, True)
        self.assertEqual(remote, tc.timeline_files(pafs.LocalFileSystem(), str(self.table),
                                                   str(self.table), True))
        self.assertEqual(len(remote[0]), 4)
        self.assertFalse([f for f, _ in remote[0] if ".temp" in f])
        temp = self.table / ".hoodie" / ".temp"
        with self.remove_while_listing(self.table / ".hoodie", temp):
            self.ok("timeline_copy", "--path", str(self.table), "--dest", str(self.root / "copy"))
        self.assertFalse(temp.exists())

    def test_a_linked_hoodie_folder_is_refused(self):
        (self.table / ".hoodie").rename(self.root / "elsewhere")
        os.symlink(str(self.root / "elsewhere"), str(self.table / ".hoodie"))
        err = self.error("timeline_copy", "TABLE_NOT_READABLE", "--path", str(self.table),
                         "--dest", str(self.root / "copy"))
        self.assertIn("is a link", err["message"])
        self.assertFalse((self.root / "copy").exists())

    def test_a_storage_listing_that_finds_nothing(self):
        import timeline_copy as tc
        from pyarrow import fs as pafs

        def code(fs, root):
            with self.assertRaises(lt.ToolError) as caught:
                tc.timeline_files(fs, root, None, False)
            return caught.exception.code
        self.assertEqual(code(pafs.LocalFileSystem(), str(self.root / "none")), "TABLE_NOT_FOUND")

        class Changing:
            """A folder below .hoodie went away: the listing fails, .hoodie is still there."""
            answer = pafs.FileInfo("bucket/t/.hoodie", pafs.FileType.Directory)

            def get_file_info(self, what):
                if isinstance(what, pafs.FileSelector):
                    raise FileNotFoundError(what.base_dir)
                if isinstance(self.answer, Exception):
                    raise self.answer
                return self.answer
        fs = Changing()
        self.assertEqual(code(fs, "bucket/t"), "TABLE_NOT_READABLE")
        fs.answer = PermissionError("denied")
        self.assertEqual(code(fs, "bucket/t"), "TABLE_NOT_READABLE")

    def test_a_table_root_that_cannot_be_read(self):
        parent = self.root / "closed"
        (parent / "t" / ".hoodie").mkdir(parents=True)
        os.chmod(str(parent), 0)
        self.addCleanup(os.chmod, str(parent), 0o755)
        import timeline_copy as tc
        with self.assertRaises(lt.ToolError) as caught:
            tc.check_local_table(str(parent / "t"), "t")
        self.assertEqual(caught.exception.code, "TABLE_NOT_READABLE")

    def test_a_path_that_is_not_utf8(self):
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", "/t/p\udcff", "--dest",
                   str(self.root / "copy"))

    def test_dest_that_cannot_be_read(self):
        locked = self.root / "locked"
        locked.mkdir()
        os.chmod(str(locked), 0)
        self.addCleanup(os.chmod, str(locked), 0o755)
        self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                   str(locked))

    def test_a_failed_copy_removes_the_folders_it_made(self):
        dest = self.root / "new" / "a" / "b"
        with mock.patch("json.dump", side_effect=OSError("disk full")):
            self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                       "--dest", str(dest), "--export-json")
        self.assertFalse((self.root / "new").exists())

    TIMELINE = {".hoodie/hoodie.properties": "hoodie.table.version=8\n",
                ".hoodie/timeline/%s_%s.commit" % (T1, T1): "{}",
                ".hoodie/timeline/history/manifest_1": "m"}

    def copy_beside(self, dest):
        """Another run of the tool, started while the one under test is at work."""
        import timeline_copy as tc
        return tc.execute(tc.parser().parse_args(["--path", str(self.table), "--dest",
                                                  str(dest)]))

    def fail_after(self, dest, action, code="INVALID_ARGUMENT", error=None):
        """A copy to ``dest`` that fails once its timeline is written and ``action`` has run."""
        def dump(*_, **__):
            action()
            raise error or OSError("disk full")
        with mock.patch("json.dump", side_effect=dump):
            return self.error("timeline_copy", code, "--path", str(self.table), "--dest",
                              str(dest), "--export-json")

    @staticmethod
    def contents(folder):
        return {p.relative_to(folder).as_posix(): p.read_text()
                for p in Path(folder).rglob("*") if p.is_file()}

    def test_a_failed_copy_keeps_a_copy_beside_it(self):
        for error, code in ((None, "INVALID_ARGUMENT"), (KeyboardInterrupt(), "TOOL_ERROR")):
            new = self.root / ("new-" + code)
            with self.subTest(code):
                self.fail_after(new / "x" / "a", lambda new=new: self.copy_beside(new / "b"),
                                code, error)
                self.assertEqual(self.contents(new / "b"), self.TIMELINE)
                self.assertEqual(os.listdir(new), ["b"])

    def test_a_failed_copy_does_not_disturb_a_copy_in_progress(self):
        import timeline_copy as tc
        new = self.root / "new"
        started, resume, results = threading.Event(), threading.Event(), []
        real_copy_file = tc.copy_file

        def copy_file(*args):
            size = real_copy_file(*args)
            if threading.current_thread() is other:
                started.set()
                resume.wait(30)
            return size

        def start_other():
            other.start()
            self.assertTrue(started.wait(30))

        other = threading.Thread(target=lambda: results.append(self.copy_beside(new / "b")))
        with mock.patch.object(tc, "copy_file", copy_file):
            try:
                self.fail_after(new / "a", start_other)
            finally:
                resume.set()
                other.join(30)
        self.assertEqual(len(results), 1)
        self.assertEqual(self.contents(new / "b"), self.TIMELINE)
        self.assertEqual(os.listdir(new), ["b"])

    def test_two_copies_to_one_dest(self):
        import timeline_copy as tc
        real_check = tc.check_dest
        for exists in (False, True):
            dest = self.root / ("copy-%s" % exists)
            if exists:
                dest.mkdir()

            def check(path, table, dest=dest):
                checked = real_check(path, table)
                with mock.patch.object(tc, "check_dest", real_check):
                    self.copy_beside(dest)
                (dest / ".hoodie" / "hoodie.properties").write_text("the other copy")
                return checked

            with self.subTest(exists=exists), mock.patch.object(tc, "check_dest", check):
                err = self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                                 "--dest", str(dest))
                self.assertIn("not an empty folder", err["message"])
                self.assertEqual(self.contents(dest), dict(
                    self.TIMELINE, **{".hoodie/hoodie.properties": "the other copy"}))

    def test_a_failed_copy_keeps_files_it_did_not_write(self):
        for exists in (False, True):
            dest = self.root / ("copy-%s" % exists)
            if exists:
                dest.mkdir()

            def add_notes(dest=dest):
                (dest / "notes.txt").write_text("mine")
                (dest / ".hoodie" / "timeline" / "notes.txt").write_text("mine too")

            with self.subTest(exists=exists):
                self.fail_after(dest, add_notes)
                self.assertEqual(self.contents(dest), {"notes.txt": "mine",
                                                       ".hoodie/timeline/notes.txt": "mine too"})

    def test_a_dest_replaced_by_another_copy(self):
        dest = self.root / "copy"

        def replace():
            shutil.rmtree(dest)
            self.copy_beside(dest)

        self.fail_after(dest, replace)
        self.assertEqual(self.contents(dest), self.TIMELINE)

    def test_a_dest_removed_during_the_copy_is_not_reported_as_complete(self):
        import timeline_copy as tc
        real_copy_file = tc.copy_file
        for last in (False, True):
            dest = self.root / ("copy-%s" % last)

            def copy_file(fs, source, copy, name, dest=dest, last=last):
                size = real_copy_file(fs, source, copy, name)
                if name.endswith("manifest_1" if last else "hoodie.properties"):
                    shutil.rmtree(dest)
                return size

            with self.subTest(last=last), mock.patch.object(tc, "copy_file", copy_file):
                self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                           "--dest", str(dest))
                self.assertFalse(dest.exists())

    def test_files_removed_during_the_copy_are_not_reported_as_complete(self):
        import timeline_copy as tc
        real_copy_file = tc.copy_file
        for removed in ("hoodie.properties", "timeline"):
            dest = self.root / ("copy-" + removed)

            def copy_file(fs, source, copy, name, dest=dest, removed=removed):
                size = real_copy_file(fs, source, copy, name)
                if name.endswith("manifest_1"):
                    target = dest / ".hoodie" / removed
                    shutil.rmtree(target) if target.is_dir() else target.unlink()
                return size

            with self.subTest(removed), mock.patch.object(tc, "copy_file", copy_file):
                err = self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table),
                                 "--dest", str(dest))
                self.assertIn("during the copy", err["message"])
                self.assertFalse(dest.exists())

    def test_a_dest_that_is_created_only_in_part(self):
        new = self.root / "new"
        real_mkdir = os.mkdir

        def mkdir(path, *args, **kwargs):
            if os.path.basename(path) == "b":
                raise PermissionError("denied")
            real_mkdir(path, *args, **kwargs)

        with mock.patch("os.mkdir", mkdir):
            self.error("timeline_copy", "INVALID_ARGUMENT", "--path", str(self.table), "--dest",
                       str(new / "a" / "b"))
        self.assertFalse(new.exists())

    def test_a_failed_cleanup_keeps_the_first_error(self):
        dest = self.root / "copy"
        locked = dest / ".hoodie" / "timeline" / "history"
        self.addCleanup(lambda: locked.exists() and os.chmod(locked, 0o755))
        err = self.fail_after(dest, lambda: os.chmod(locked, 0o555))
        self.assertIn("instants/", err["message"])
        self.assertEqual(self.contents(dest), {".hoodie/timeline/history/manifest_1": "m"})

    def test_a_failed_copy_to_a_linked_dest(self):
        target = self.root / "target"
        target.mkdir()
        dest = self.root / "link"
        os.symlink(str(target), str(dest))
        self.fail_after(dest, lambda: (target / "notes.txt").write_text("mine"))
        self.assertTrue(dest.is_symlink())
        self.assertEqual(self.contents(target), {"notes.txt": "mine"})
        self.assertEqual(os.listdir(target), ["notes.txt"])

    def test_paths_that_differ_only_in_case(self):
        import timeline_copy as tc
        files = [(".hoodie/A", 1), (".hoodie/a", 1)]
        with mock.patch.object(tc, "_ignores_case", return_value=True):
            with self.assertRaises(lt.ToolError):
                tc._check_case_collisions(files, str(self.root / "copy"))
        with mock.patch.object(tc, "_ignores_case", return_value=False):
            tc._check_case_collisions(files, str(self.root / "copy"))
        clash = [(".hoodie/.aux/A", 1), (".hoodie/.aux/a/x", 1)]
        with mock.patch.object(tc, "_ignores_case", return_value=True):
            with self.assertRaises(lt.ToolError):
                tc._check_case_collisions(clash, str(self.root / "copy"))
        forms = [(".hoodie/.aux/\u00e9", 1), (".hoodie/.aux/e\u0301", 1)]
        with mock.patch.object(tc, "_ignores_case", return_value=False):
            with self.assertRaises(lt.ToolError):
                tc._check_case_collisions(forms, str(self.root / "copy"))
        self.assertTrue(tc._ignores_case(str(self.root)) in (True, False))

    def test_special_files_and_metadata_table_folders(self):
        os.mkfifo(str(self.table / ".hoodie" / "pipe"))
        os.symlink("/etc", str(self.table / ".hoodie" / "metadata" / "files" / "etc"))
        out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                      str(self.root / "copy"))
        self.assertFalse(any(w.startswith("Skipped") and "links" in w for w in out["warnings"]))
        self.assertTrue(any("not regular files" in w for w in out["warnings"]))

    def test_dest_inside_an_enclosing_table(self):
        mdt = str(self.table / ".hoodie" / "metadata")
        for dest in (self.table / ".hoodie" / "copy", self.table / "newdir"):
            with self.subTest(str(dest)):
                err = self.error("timeline_copy", "INVALID_ARGUMENT", "--path", mdt, "--dest",
                                 str(dest))
                self.assertIn("inside the table", err["message"])
                self.assertFalse(dest.exists())

    def test_linked_folders_are_not_listed(self):
        unreadable = self.root / "unreadable"
        (unreadable / "deep").mkdir(parents=True)
        os.chmod(str(unreadable / "deep"), 0)
        self.addCleanup(os.chmod, str(unreadable / "deep"), 0o755)
        os.symlink(str(unreadable), str(self.table / ".hoodie" / "aux2"))
        out = self.ok("timeline_copy", "--path", str(self.table), "--dest",
                      str(self.root / "copy"))
        self.assertTrue(any("links" in w for w in out["warnings"]))


class HeaderTest(unittest.TestCase):
    NAMES = ["commits_show", "commit_showfiles", "commit_showpartitions", "commit_write_stats",
             "write_amplification", "timeline_inspect", "timeline_copy"]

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
