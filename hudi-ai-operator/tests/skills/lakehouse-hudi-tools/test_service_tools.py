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
"""Unit tests of the table-service and recovery tools, on a fake hudi-rs.

The fake ``hudi`` module serves timelines described in each test: instants with their
metadata JSON, an archive, and file groups. Every output, result or error, is checked against
the output contract. The integration tests run the same tools on tables a Spark writer made.
"""

import contextlib
import io
import json
import sys
import types
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parents[2] / "skills" / "lakehouse-hudi-tools" / "scripts"
sys.path.insert(0, str(HERE.parent / "contract"))
sys.path.insert(0, str(SCRIPTS))

from output_contract import assert_contract, parse_output  # noqa: E402


# ---- the fake hudi-rs ---------------------------------------------------------------------

class HudiCoreError(Exception):
    pass


class HudiTableNotFoundError(Exception):
    pass


class Instant:
    def __init__(self, time, action, state="", completion=None):
        self.requested_time, self.action, self.state = time, action, state
        self.completion_time = completion

    def __repr__(self):
        return "Instant(%s, %s, %r)" % (self.requested_time, self.action, self.state)


class Raw:
    """Metadata text as stored, for a file that is not JSON."""

    def __init__(self, text):
        self.text = text


class Timeline:
    def __init__(self, spec):
        self.spec = spec

    def get_instants(self, actions=None, states=None, desc=False):
        out = [i for i, _ in self.spec.get("active", [])
               if not actions or i.action in actions]
        return sorted(out, key=lambda i: i.requested_time, reverse=desc)

    def get_archived_instants(self, desc=False):
        if self.spec.get("archive_error"):
            raise HudiCoreError("cannot read the archive: " + self.spec["archive_error"])
        return [i for i, _ in self.spec.get("archived", [])]

    def get_instant_metadata_in_json(self, instant):
        for i, meta in self.spec.get("active", []) + self.spec.get("archived", []):
            if i is instant:
                if isinstance(meta, Raw):
                    return meta.text
                return "" if meta is None else json.dumps(meta)
        raise HudiCoreError("unknown instant %r" % instant)


class OldTimeline:
    """The timeline of a hudi-rs release without the archived timeline."""

    def __init__(self, spec):
        self.spec = spec

    def get_instants(self, actions=None, states=None, desc=False):
        return []

    def get_instant_metadata_in_json(self, instant):
        return ""


class Slice:
    def __init__(self, base_instant, base_file="", logs=()):
        self.base_instant_time, self.base_file_name = base_instant, base_file
        self.log_file_names = list(logs)


class Group:
    def __init__(self, partition, file_id, slices, pending_compaction=None):
        self.partition_path, self.file_id = partition, file_id
        self.file_slices = slices
        self.pending_compaction_instant = pending_compaction
        self.pending_clustering_instant = None
        self.replaced_instant = None


TABLES = {}


class HudiTable:
    def __init__(self, base_uri, options=None):
        spec = TABLES.get(base_uri)
        if spec is None:
            raise HudiTableNotFoundError("hoodie.properties not found at " + base_uri)
        if spec.get("version", "8") == "10":
            raise HudiCoreError("Unsupported table version: Only support table versions 6, 8, "
                                "9. Found: 10")
        self.spec, self.options = spec, dict(options or {})

    @property
    def is_mor(self):
        return self.spec.get("type", "MERGE_ON_READ") == "MERGE_ON_READ"

    def hudi_options(self):
        return {"hoodie.table.name": "t", "hoodie.table.type": self.spec.get("type",
                                                                            "MERGE_ON_READ"),
                "hoodie.table.version": self.spec.get("version", "8")}

    def get_timeline(self):
        if self.spec.get("old_hudi_rs"):
            return OldTimeline(self.spec)
        return Timeline(self.spec)

    def get_file_group(self, partition, file_id):
        for group in self.spec.get("groups", []):
            if group.partition_path == partition and group.file_id == file_id:
                return group
        return None


fake = types.ModuleType("hudi")
fake.HudiTable, fake.HudiCoreError = HudiTable, HudiCoreError
fake.HudiTableNotFoundError = HudiTableNotFoundError
fake.HudiTimeline = Timeline
fake.__version__ = "0.8.0"

# The fake stands in for hudi-rs only while this module's tests run, so that other test modules
# in the same run see the real package (the tools import hudi when they open a table). Only the
# hudi entry of sys.modules is swapped and put back.
_SAVED = {}


def setUpModule():
    _SAVED["hudi"] = sys.modules.get("hudi")
    sys.modules["hudi"] = fake


def tearDownModule():
    if _SAVED.get("hudi") is None:
        sys.modules.pop("hudi", None)
    else:
        sys.modules["hudi"] = _SAVED["hudi"]


import clean_show  # noqa: E402
import clustering_plan_show  # noqa: E402
import compaction_show  # noqa: E402
import compaction_validate  # noqa: E402
import lakehouse_tool as lt  # noqa: E402
import restores_show  # noqa: E402
import rollbacks_show  # noqa: E402
import savepoints_show  # noqa: E402


def table(path, **spec):
    TABLES[path] = spec
    return path


def run(tool, *argv):
    """(exit code, output) of one tool run, after checking the output against the contract."""
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = lt.run(tool.COMMAND, tool.parser(), tool.execute, argv=list(argv))
    out = parse_output(buf.getvalue())
    assert_contract(out, code)
    return code, out


def rows(out):
    return [dict(zip(out["columns"], r)) for r in out["rows"]]


# ---- metadata as hudi-rs returns it -------------------------------------------------------

def compaction_plan(*ops):
    return {"operations": [{"partitionPath": p, "fileId": f, "baseInstantTime": b,
                            "dataFilePath": d, "deltaFilePaths": list(logs),
                            "metrics": {"TOTAL_LOG_FILES_SIZE": 100.0 * len(logs)}}
                           for p, f, b, d, logs in ops],
            "extraMetadata": {"engine": "SPARK"}}


def commit(operation):
    return {"operationType": operation, "partitionToWriteStats": {}}


T1, T2, T3, T4, T5, T6 = ("20240101000001000", "20240101000002000", "20240101000003000",
                          "20240101000004000", "20240101000005000", "20240101000006000")
PLAN_OPS = (("p=a", "f1", T1, "f1_0-1-1_%s.parquet" % T1, [".f1_%s.log.1" % T2]),
            ("p=b", "f2", T1, None, [".f2_%s.log.1" % T2, ".f2_%s.log.2" % T2]))
PLAN = compaction_plan(*PLAN_OPS)

MOR = table("/t/mor", active=[
    (Instant(T2, "deltacommit", "", T2), commit("UPSERT")),
    (Instant(T3, "commit", "", T3), commit("COMPACT")),
    (Instant(T4, "commit", "", T4), commit("UPSERT")),   # not a compaction (e.g. a bulk insert)
    (Instant(T5, "compaction", "requested"), PLAN),
    (Instant(T6, "compaction", "inflight"), None),
], archived=[
    (Instant(T1, "compaction", "requested"), PLAN),
    (Instant(T1, "compaction", "inflight"), None),
    (Instant(T1, "commit", ""), commit("COMPACT")),
], version="6", groups=[
    Group("p=a", "f1", [Slice(T1, "f1_0-1-1_%s.parquet" % T1, [".f1_%s.log.1" % T2]),
                        Slice(T5)], T5),
    Group("p=b", "f2", [Slice(T1, "", [".f2_%s.log.1" % T2, ".f2_%s.log.2" % T2]), Slice(T5)],
          T5),
])
COW = table("/t/cow", type="COPY_ON_WRITE")
MISSING = "/t/none"
V10 = table("/t/v10", version="10")
BROKEN_ARCHIVE = table("/t/broken", active=[(Instant(T5, "clean", "requested"), {})],
                       archive_error="damaged file")


class CommonErrorsTest(unittest.TestCase):
    TOOLS = (compaction_show, compaction_validate, clean_show, clustering_plan_show,
             rollbacks_show, restores_show, savepoints_show)

    def args(self, tool, path):
        return ["--path", path] + (["--instant", T1] if tool is compaction_validate else [])

    def test_table_not_found(self):
        for tool in self.TOOLS:
            code, out = run(tool, *self.args(tool, MISSING))
            self.assertEqual((code, out["error"]["code"]), (1, "TABLE_NOT_FOUND"), tool.COMMAND)

    def test_unsupported_table_version(self):
        for tool in self.TOOLS:
            code, out = run(tool, *self.args(tool, V10))
            self.assertEqual(out["error"]["code"], "UNSUPPORTED_TABLE_VERSION", tool.COMMAND)

    def test_invalid_arguments(self):
        for tool in self.TOOLS:
            for argv in (["--bogus"], ["--path", MOR, "--limit", "0"], []):
                code, out = run(tool, *argv)
                self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT", (tool.COMMAND, argv))
            if tool not in (compaction_validate, savepoints_show):
                for argv in (["--instant", "2024"], ["--start", T2, "--end", T1],
                             ["--state", "done"]):
                    code, out = run(tool, "--path", MOR, *argv)
                    self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT",
                                     (tool.COMMAND, argv))

    def test_unreadable_archive(self):
        code, out = run(clean_show, "--path", BROKEN_ARCHIVE, "--include-archived")
        self.assertEqual(out["error"]["code"], "TABLE_NOT_READABLE")
        # without the archive the same table lists fine
        code, out = run(clean_show, "--path", BROKEN_ARCHIVE)
        self.assertEqual((code, out["row_count"]), (0, 1))

    def test_help_is_a_result(self):
        for tool in self.TOOLS:
            code, out = run(tool, "--help")
            self.assertEqual((code, out["columns"]), (0, ["usage"]))


class CompactionShowTest(unittest.TestCase):
    def test_list(self):
        code, out = run(compaction_show, "--path", MOR, "--include-archived")
        got = [(r["instant"], r["state"], r["timeline"], r["file_groups"]) for r in rows(out)]
        self.assertEqual(got, [(T6, "inflight", "active", None), (T5, "requested", "active", 2),
                               (T3, "completed", "active", None),
                               (T1, "completed", "archived", 2)])
        self.assertEqual(rows(out)[1]["extra_metadata"], {"engine": "SPARK"})
        self.assertEqual([g["tracked_in"] for g in out["gaps"]], ["apache/hudi#21216"])

    def test_list_active_only_and_filters(self):
        _, out = run(compaction_show, "--path", MOR)
        self.assertEqual([r[0] for r in out["rows"]], [T6, T5, T3])
        _, out = run(compaction_show, "--path", MOR, "--state", "pending")
        self.assertEqual([r[0] for r in out["rows"]], [T6, T5])
        _, out = run(compaction_show, "--path", MOR, "--state", "completed")
        self.assertEqual([r[0] for r in out["rows"]], [T3])
        _, out = run(compaction_show, "--path", MOR, "--start", T4, "--end", T5)
        self.assertEqual([r[0] for r in out["rows"]], [T5])
        _, out = run(compaction_show, "--path", MOR, "--limit", "1")
        self.assertEqual((out["row_count"], out["total_rows"], out["truncated"]), (1, 3, True))

    def test_cow_has_none(self):
        code, out = run(compaction_show, "--path", COW)
        self.assertEqual((code, out["rows"]), (0, []))
        self.assertIn("copy-on-write", out["warnings"][0])
        code, out = run(compaction_show, "--path", COW, "--instant", T1)
        self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND")

    def test_plan(self):
        code, out = run(compaction_show, "--path", MOR, "--instant", T5)
        self.assertEqual(rows(out), [
            {"partition": "p=a", "file_id": "f1", "base_instant": T1,
             "base_file": "f1_0-1-1_%s.parquet" % T1, "log_files": [".f1_%s.log.1" % T2],
             "log_file_count": 1, "total_log_files_size": 100,
             "metrics": {"TOTAL_LOG_FILES_SIZE": 100.0}},
            {"partition": "p=b", "file_id": "f2", "base_instant": T1, "base_file": None,
             "log_files": [".f2_%s.log.1" % T2, ".f2_%s.log.2" % T2], "log_file_count": 2,
             "total_log_files_size": 200, "metrics": {"TOTAL_LOG_FILES_SIZE": 200.0}}])
        _, out = run(compaction_show, "--path", MOR, "--instant", T5, "--partition", "p=b/")
        self.assertEqual([r[1] for r in out["rows"]], ["f2"])

    def test_plan_from_the_archive(self):
        _, out = run(compaction_show, "--path", MOR, "--instant", T1)
        self.assertEqual(out["row_count"], 2)

    def test_plan_not_reachable(self):
        for instant in (T3, T6):   # completed on the active timeline; inflight
            code, out = run(compaction_show, "--path", MOR, "--instant", instant)
            self.assertEqual(out["error"]["code"], "CAPABILITY_NOT_AVAILABLE")
            self.assertIn("apache/hudi#21216", out["error"]["remedy"])
            self.assertIn("'compaction show --instant %s'" % instant, out["error"]["remedy"])
        path = table("/t/compaction_v8", archived=[(Instant(T1, "commit", "", T1),
                                                    commit("COMPACT"))])
        _, out = run(compaction_show, "--path", path, "--instant", T1)
        self.assertIn("'compaction showarchived --instant %s'" % T1, out["error"]["remedy"])

    def test_not_a_compaction(self):
        for instant in (T2, T4, "20991231000000000"):
            code, out = run(compaction_show, "--path", MOR, "--instant", instant)
            self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND", instant)

    def test_partition_needs_instant(self):
        code, out = run(compaction_show, "--path", MOR, "--partition", "p=a")
        self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT")


def validate_table(path, groups, plan=PLAN):
    return table(path, active=[(Instant(T3, "commit", "", T3), commit("COMPACT")),
                               (Instant(T5, "compaction", "requested"), plan),
                               (Instant(T6, "compaction", "inflight"), None)], groups=groups)


class CompactionValidateTest(unittest.TestCase):
    def check(self, groups):
        path = validate_table("/t/validate", groups)
        code, out = run(compaction_validate, "--path", path, "--instant", T5)
        self.assertEqual(code, 0)
        return {r["file_id"]: (r["valid"], r["error"]) for r in rows(out)}

    def test_valid(self):
        self.assertEqual(self.check(TABLES[MOR]["groups"]), {"f1": (True, None),
                                                             "f2": (True, None)})

    def test_failures(self):
        good_b = TABLES[MOR]["groups"][1]
        cases = {
            "missing group": [],
            "other compaction": [Group("p=a", "f1", [Slice(T1, "x"), Slice(T6)], T6)],
            "no slice before": [Group("p=a", "f1", [Slice(T5)], T5)],
            "base replaced": [Group("p=a", "f1", [Slice(T1, "other.parquet",
                                                        [".f1_%s.log.1" % T2]), Slice(T5)], T5)],
            "log missing": [Group("p=a", "f1", [Slice(T1, "f1_0-1-1_%s.parquet" % T1), Slice(T5)],
                                  T5)],
            "log not planned": [Group("p=a", "f1", [Slice(T1, "f1_0-1-1_%s.parquet" % T1,
                                                          [".f1_%s.log.1" % T2, ".f1_x.log.2"]),
                                                    Slice(T5)], T5)],
        }
        expected = {"missing group": "is not in partition", "other compaction": "not under",
                    "no slice before": "no file slice before", "base replaced": "missing or was",
                    "log missing": "are missing", "log not planned": "not in the plan"}
        for name, groups in cases.items():
            got = self.check(groups + [good_b])
            self.assertFalse(got["f1"][0], name)
            self.assertIn(expected[name], got["f1"][1], name)
            self.assertEqual(got["f2"], (True, None), name)

    def test_errors(self):
        path = validate_table("/t/validate", TABLES[MOR]["groups"])
        for instant, code in ((T3, "INSTANT_NOT_FOUND"), (T1, "INSTANT_NOT_FOUND"),
                              (T6, "CAPABILITY_NOT_AVAILABLE")):
            _, out = run(compaction_validate, "--path", path, "--instant", instant)
            self.assertEqual(out["error"]["code"], code, instant)
        _, out = run(compaction_validate, "--path", path, "--instant", T3)
        self.assertIn("already completed", out["error"]["message"])
        _, out = run(compaction_validate, "--path", COW, "--instant", T5)
        self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND")
        _, out = run(compaction_validate, "--path", MOR)
        self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT")

    def test_lists_storage(self):
        validate_table("/t/validate", TABLES[MOR]["groups"])
        seen = []
        original = HudiTable.__init__

        def spy(self, base_uri, options=None):
            seen.append(dict(options or {}))
            original(self, base_uri, options)
        HudiTable.__init__ = spy
        try:
            run(compaction_validate, "--path", "/t/validate", "--instant", T5)
        finally:
            HudiTable.__init__ = original
        self.assertEqual(seen[0].get("hoodie.metadata.enable"), "false")


CLEAN_DONE = {"earliestCommitToRetain": T1, "lastCompletedCommitTimestamp": T2,
              "totalFilesDeleted": 3, "timeTakenInMillis": 40,
              "partitionMetadata": {
                  "p=b": {"policy": "KEEP_LATEST_COMMITS", "successDeleteFiles": ["x", "y"],
                          "failedDeleteFiles": ["z"], "isPartitionDeleted": False},
                  "p=a": {"policy": "KEEP_LATEST_COMMITS", "successDeleteFiles": ["w"],
                          "failedDeleteFiles": [], "isPartitionDeleted": True}}}
CLEAN_PLAN_V2 = {"earliestInstantToRetain": {"timestamp": T3, "action": "commit"},
                 "lastCompletedCommitTimestamp": T4, "policy": "KEEP_LATEST_COMMITS",
                 "filePathsToBeDeletedPerPartition": {"p=a": [{"filePath": "/t/a/1"}],
                                                      "p=b": [{"filePath": "/t/b/1"},
                                                              {"filePath": "/t/b/2"}]},
                 "filesToBeDeletedPerPartition": {}, "partitionsToBeDeleted": ["p=c"]}
CLEAN_PLAN_V1 = {"earliestInstantToRetain": None, "lastCompletedCommitTimestamp": T4,
                 "policy": "KEEP_LATEST_FILE_VERSIONS",
                 "filesToBeDeletedPerPartition": {"p=a": ["1", "2", "3"]}}
CLEANS = table("/t/cleans", active=[
    (Instant(T2, "clean", "", T2), CLEAN_DONE),
    (Instant(T4, "clean", "requested"), CLEAN_PLAN_V2),
    (Instant(T5, "clean", "requested"), CLEAN_PLAN_V1),
    (Instant(T6, "clean", "inflight"), None),
], archived=[
    (Instant(T1, "clean", "requested"), None),
    (Instant(T1, "clean", "inflight"), None),
    (Instant(T1, "clean", ""), CLEAN_DONE),
])


class CleanShowTest(unittest.TestCase):
    def test_list(self):
        _, out = run(clean_show, "--path", CLEANS, "--include-archived")
        got = [(r["instant"], r["state"], r["timeline"], r["earliest_commit_to_retain"],
                r["partitions"], r["files_deleted"], r["files_to_delete"], r["time_taken_ms"])
               for r in rows(out)]
        self.assertEqual(got, [
            (T6, "inflight", "active", None, None, None, None, None),
            (T5, "requested", "active", None, 1, None, 3, None),
            (T4, "requested", "active", T3, 3, None, 3, None),
            (T2, "completed", "active", T1, 2, 3, None, 40),
            (T1, "completed", "archived", T1, 2, 3, None, 40)])
        self.assertEqual(out["gaps"][0]["tracked_in"], "apache/hudi#21216")

    def test_partitions_of_a_completed_clean(self):
        _, out = run(clean_show, "--path", CLEANS, "--instant", T2)
        self.assertEqual(out["rows"], [["p=a", "KEEP_LATEST_COMMITS", 1, 0, None, True],
                                       ["p=b", "KEEP_LATEST_COMMITS", 2, 1, None, False]])
        _, archived = run(clean_show, "--path", CLEANS, "--instant", T1)
        self.assertEqual(archived["rows"], out["rows"])

    def test_partitions_of_a_pending_clean(self):
        _, out = run(clean_show, "--path", CLEANS, "--instant", T4)
        self.assertEqual(out["rows"], [["p=a", "KEEP_LATEST_COMMITS", None, None, 1, False],
                                       ["p=b", "KEEP_LATEST_COMMITS", None, None, 2, False],
                                       ["p=c", "KEEP_LATEST_COMMITS", None, None, 0, True]])
        _, out = run(clean_show, "--path", CLEANS, "--instant", T6)
        self.assertEqual(out["error"]["code"], "CAPABILITY_NOT_AVAILABLE")
        _, out = run(clean_show, "--path", CLEANS, "--instant", T3)
        self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND")


def clustering_request(*groups, sort=None):
    return {"operationType": "CLUSTER", "clusteringPlan": {
        "inputGroups": [{"slices": [{"partitionPath": p, "fileId": f} for p, f in slices],
                         "numOutputFileGroups": n, "metrics": {"TOTAL_IO_MB": 1.0}}
                        for slices, n in groups],
        "strategy": {"strategyClassName": "SortStrategy",
                     "strategyParams": {"hoodie.clustering.plan.strategy.sort.columns": sort}
                     if sort else {}},
        "preserveHoodieMetadata": True}}


CLUSTERING = table("/t/clustering", type="COPY_ON_WRITE", active=[
    (Instant(T1, "replacecommit", "", T1), commit("CLUSTER")),
    (Instant(T2, "replacecommit", "", T2), commit("INSERT_OVERWRITE")),
    (Instant(T3, "clustering", "requested"),
     clustering_request(([("p=a", "f1"), ("p=a", "f2")], 1), ([("p=b", "f3")], 2), sort="id,ts")),
    (Instant(T4, "replacecommit", "requested"), clustering_request(([("p=c", "f4")], 1))),
    (Instant(T5, "replacecommit", "requested"), {"operationType": "INSERT_OVERWRITE"}),
    (Instant(T6, "replacecommit", "inflight"), None),
])


class ClusteringPlanShowTest(unittest.TestCase):
    def test_list(self):
        _, out = run(clustering_plan_show, "--path", CLUSTERING)
        self.assertEqual([(r["instant"], r["state"], r["input_groups"], r["partitions"])
                          for r in rows(out)],
                         [(T4, "requested", 1, ["p=c"]), (T3, "requested", 2, ["p=a", "p=b"]),
                          (T1, "completed", None, None)])
        self.assertIn("1 replace commit", out["warnings"][0])
        self.assertEqual(out["gaps"][0]["tracked_in"], "apache/hudi#21216")

    def test_plan(self):
        _, out = run(clustering_plan_show, "--path", CLUSTERING, "--instant", T3)
        self.assertEqual(out["rows"], [
            [0, "p=a", ["f1", "f2"], 2, 1, {"TOTAL_IO_MB": 1.0}, "SortStrategy", "id,ts", True],
            [1, "p=b", ["f3"], 1, 2, {"TOTAL_IO_MB": 1.0}, "SortStrategy", "id,ts", True]])
        _, out = run(clustering_plan_show, "--path", CLUSTERING, "--instant", T4)
        self.assertEqual(out["rows"][0][7], None)

    def test_errors(self):
        for instant, code in ((T1, "CAPABILITY_NOT_AVAILABLE"), (T6, "CAPABILITY_NOT_AVAILABLE"),
                              (T2, "INSTANT_NOT_FOUND"), (T5, "INSTANT_NOT_FOUND")):
            _, out = run(clustering_plan_show, "--path", CLUSTERING, "--instant", instant)
            self.assertEqual(out["error"]["code"], code, instant)

    def test_the_remedy_depends_on_the_timeline(self):
        _, out = run(clustering_plan_show, "--path", CLUSTERING, "--instant", T1)
        self.assertIn("run CALL show_clustering", out["error"]["remedy"])
        path = table("/t/clustering_v8", archived=[(Instant(T1, "replacecommit", "", T1),
                                                    commit("CLUSTER"))])
        _, out = run(clustering_plan_show, "--path", path, "--instant", T1)
        self.assertIn("does not list this one", out["error"]["remedy"])


def rollback(rolled_back, partitions, deleted=0):
    return {"commitsRollback": rolled_back, "totalFilesDeleted": deleted,
            "timeTakenInMillis": 12, "partitionMetadata": partitions}


ROLLBACKS = table("/t/rollbacks", active=[
    (Instant(T3, "rollback", "", T3), rollback([T1, T2], {
        "p=b": {"successDeleteFiles": ["/t/b/2", "/t/b/1"], "failedDeleteFiles": ["/t/b/3"]},
        "p=a": {"successDeleteFiles": ["/t/a/1"], "failedDeleteFiles": []}}, 3)),
    (Instant(T5, "rollback", "requested"), {
        "instantToRollback": {"commitTime": T4, "action": "commit"},
        "RollbackRequests": [{"partitionPath": "p=a", "filesToBeDeleted": ["/t/a/9"]}]}),
    (Instant(T6, "rollback", "inflight"), None),
])


class RollbacksShowTest(unittest.TestCase):
    def test_list(self):
        _, out = run(rollbacks_show, "--path", ROLLBACKS)
        self.assertEqual([(r["instant"], r["state"], r["rolled_back_instant"], r["files_deleted"],
                           r["partitions"]) for r in rows(out)],
                         [(T6, "inflight", None, None, None), (T5, "requested", T4, None, None),
                          (T3, "completed", T1, 3, 2), (T3, "completed", T2, 3, 2)])
        self.assertEqual(len(out["gaps"]), 1)

    def test_files(self):
        _, out = run(rollbacks_show, "--path", ROLLBACKS, "--instant", T3)
        self.assertEqual(out["rows"], [[T3, "%s,%s" % (T1, T2), "p=a", "/t/a/1", True],
                                       [T3, "%s,%s" % (T1, T2), "p=b", "/t/b/1", True],
                                       [T3, "%s,%s" % (T1, T2), "p=b", "/t/b/2", True],
                                       [T3, "%s,%s" % (T1, T2), "p=b", "/t/b/3", False]])
        _, out = run(rollbacks_show, "--path", ROLLBACKS, "--instant", T5)
        self.assertEqual(out["rows"], [[T5, T4, "p=a", "/t/a/9", None]])
        for instant, code in ((T6, "CAPABILITY_NOT_AVAILABLE"), (T1, "INSTANT_NOT_FOUND")):
            _, out = run(rollbacks_show, "--path", ROLLBACKS, "--instant", instant)
            self.assertEqual(out["error"]["code"], code)


    def test_log_files_that_a_rollback_keeps(self):
        completed = rollback([T1], {
            "p=a": {"successDeleteFiles": ["s3://b/t/p=a/.f0_1.log.1"], "failedDeleteFiles": [],
                    "rollbackLogFiles": {"s3://b/t/p=a/.f1_1.log.3": 9},
                    "logFilesFromFailedCommit": {".f0_1.log.1": 1, ".f1_1.log.2": 5}},
            "p=b": {"successDeleteFiles": [], "failedDeleteFiles": [], "rollbackLogFiles": None,
                    "logFilesFromFailedCommit": {".f1_1.log.2": 5}}, "p=c": None})
        deleted = rollback([T2], {"p=a": {
            "successDeleteFiles": ["s3://b/t/p=a/.f0_1.log.1"], "failedDeleteFiles": [],
            "rollbackLogFiles": {}, "logFilesFromFailedCommit": {".f0_1.log.1": 1}}})
        requests = [{"partitionPath": "p=a", "filesToBeDeleted": [],
                     "logBlocksToBeDeleted": {"s3://b/t/p=a/.f%d_1.log.2" % n: 5}} for n in (1, 2)]
        path = table("/t/log_blocks", version="6", active=[
            (Instant(T3, "rollback", "", T3), completed),
            (Instant(T4, "rollback", "", T4), deleted),
            (Instant(T5, "rollback", "requested"), {
                "instantToRollback": {"commitTime": T4, "action": "deltacommit"},
                "RollbackRequests": requests}),
            (Instant(T6, "restore", "", T6), {"hoodieRestoreMetadata": {T1: [completed]}})])
        counts = ("2 log file(s) of what it rolled back, with rollback blocks written to 1 log "
                  "file(s).")
        for tool, instant, expected, warning in (
                (rollbacks_show, T5, 0, "will also roll back blocks in 2 log file(s)"),
                (rollbacks_show, T3, 1, counts), (rollbacks_show, T4, 1, None),
                (restores_show, T6, 1, counts)):
            with self.subTest(instant):
                _, out = run(tool, "--path", path, "--instant", instant)
                self.assertEqual(out["row_count"], expected)
                self.assertEqual("warnings" in out, warning is not None)
                if warning:
                    self.assertIn(warning, out["warnings"][0])


RESTORES = table("/t/restores", active=[
    (Instant(T4, "restore", "", T4), {
        "instantsToRollback": [T3, T2], "timeTakenInMillis": 300,
        "restoreInstantInfo": [{"action": "commit", "commitTime": T3},
                               {"action": "deltacommit", "commitTime": T2}],
        "hoodieRestoreMetadata": {
            T3: [{"partitionMetadata": {"p=a": {"successDeleteFiles": ["/t/a/3"],
                                                "failedDeleteFiles": []}}}],
            T2: [{"partitionMetadata": {"p=a": {"successDeleteFiles": ["/t/a/2"],
                                                "failedDeleteFiles": ["/t/a/x"]}}}]}}),
    (Instant(T6, "restore", "requested"), {
        "savepointToRestoreTimestamp": T1,
        "instantsToRollback": [{"action": "commit", "commitTime": T5}]}),
])


class RestoresShowTest(unittest.TestCase):
    def test_list(self):
        _, out = run(restores_show, "--path", RESTORES)
        self.assertEqual([(r["instant"], r["state"], r["restored_to"], r["instant_removed"],
                           r["action_removed"], r["time_taken_ms"]) for r in rows(out)],
                         [(T6, "requested", T1, T5, "commit", None),
                          (T4, "completed", None, T3, "commit", 300),
                          (T4, "completed", None, T2, "deltacommit", 300)])
        self.assertIn("restored to", out["gaps"][0]["detail"])
        self.assertIn("only the instants of its last attempt", out["gaps"][0]["detail"])

    def test_a_restore_that_deletes_the_log_files_it_wrote_to(self):
        appended = rollback([T2], {"p=a": {
            "successDeleteFiles": [], "failedDeleteFiles": [],
            "rollbackLogFiles": {"s3://b/t/p=a/.f1_1.log.2": 9},
            "logFilesFromFailedCommit": {".f1_1.log.1": 5}}})
        whole = rollback([T1], {"p=a": {"failedDeleteFiles": [], "successDeleteFiles": [
            "s3://b/t/p=a/.f1_1.log.1", "s3://b/t/p=a/.f1_1.log.2", "s3://b/t/p=a/f1_1.parquet"]}})
        path = table("/t/restored_slice", version="6", active=[(Instant(T4, "restore", "", T4), {
            "hoodieRestoreMetadata": {T1: [whole], T2: [appended]}})])
        _, out = run(restores_show, "--path", path, "--instant", T4)
        self.assertEqual(out["row_count"], 3)
        self.assertNotIn("warnings", out)

    def test_a_resumed_restore_whose_plan_is_readable(self):
        plan = {"savepointToRestoreTimestamp": T1, "instantsToRollback": [
            {"action": "commit", "commitTime": t} for t in (T4, T3, T2)]}
        path = table("/t/resumed_v6", version="6", archived=[
            (Instant(T5, "restore", "requested"), plan),
            (Instant(T5, "restore", ""), {
                "restoreInstantInfo": [{"action": "commit", "commitTime": T2}],
                "hoodieRestoreMetadata": {T2: [rollback([T2], {})]}})])
        _, out = run(restores_show, "--path", path, "--include-archived")
        self.assertEqual([(r["restored_to"], r["instant_removed"]) for r in rows(out)],
                         [(T1, T4), (T1, T3), (T1, T2)])
        self.assertNotIn("gaps", out)
        _, out = run(restores_show, "--path", path, "--instant", T5)
        self.assertIn("2 instant(s) whose files are not listed: %s, %s." % (T3, T4),
                      out["warnings"][0])

    def test_a_restore_that_names_no_instant(self):
        path = table("/t/resumed", active=[(Instant(T4, "restore", "", T4), {
            "instantsToRollback": [], "restoreInstantInfo": [], "hoodieRestoreMetadata": {}})])
        _, out = run(restores_show, "--path", path, "--instant", T4)
        self.assertEqual(out["rows"], [])
        self.assertIn("names no instant that it removed", out["warnings"][0])

    def test_files(self):
        _, out = run(restores_show, "--path", RESTORES, "--instant", T4)
        self.assertEqual(out["rows"], [[T4, T2, "p=a", "/t/a/2", True],
                                       [T4, T2, "p=a", "/t/a/x", False],
                                       [T4, T3, "p=a", "/t/a/3", True]])
        code, out = run(restores_show, "--path", RESTORES, "--instant", T6)
        self.assertEqual((code, out["rows"]), (0, []))
        self.assertIn("deleted no files yet", out["warnings"][0])
        _, out = run(restores_show, "--path", RESTORES, "--instant", T3)
        self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND")

    def test_archived_restore_on_version_8(self):
        path = table("/t/restore_v8", version="8", archived=[
            (Instant(T4, "restore", "", T5), {"restoreInstantInfo": [
                {"action": "commit", "commitTime": T2}], "timeTakenInMillis": 5})])
        _, out = run(restores_show, "--path", path, "--include-archived")
        self.assertEqual([g["tracked_in"] for g in out["gaps"]], ["apache/hudi#21215"])
        self.assertIn("last attempt", out["gaps"][0]["detail"])
        self.assertEqual([(r["instant"], r["instant_removed"]) for r in rows(out)], [(T4, T2)])


SAVEPOINTS = table("/t/savepoints", active=[
    (Instant(T2, "savepoint", "", T3), {
        "savepointedAt": 1704067200000, "savepointedBy": "ops", "comments": "before backfill",
        "partitionMetadata": {"p=a": {"savepointDataFile": ["1", "2"]},
                              "p=b": {"savepointDataFile": ["3"]}}}),
    (Instant(T4, "savepoint", "inflight"), None),
])


class SavepointsShowTest(unittest.TestCase):
    def test_list(self):
        _, out = run(savepoints_show, "--path", SAVEPOINTS)
        self.assertEqual(out["rows"], [[T2, T3, 1704067200000, "ops", "before backfill", 2, 3]])
        self.assertIn("1 savepoint", out["warnings"][0])


class EdgeCasesTest(unittest.TestCase):
    LIST_TOOLS = (compaction_show, clean_show, clustering_plan_show, rollbacks_show,
                  restores_show)

    def test_list_filters_with_instant(self):
        for tool in self.LIST_TOOLS:
            for extra in (["--state", "completed"], ["--state", "all"], ["--start", T1],
                          ["--end", T6], ["--include-archived"]):
                code, out = run(tool, "--path", MOR, "--instant", T5, *extra)
                self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT", (tool.COMMAND, extra))
                self.assertIn(extra[0], out["error"]["message"])

    def test_times_in_seconds(self):
        second = T5[:14]
        _, out = run(compaction_show, "--path", MOR, "--start", second, "--end", second)
        self.assertEqual([r[0] for r in out["rows"]], [T5])
        # an instant of 14 digits is the last millisecond of its second, as the timeline has it
        path = table("/t/seconds", active=[
            (Instant(second, "compaction", "requested"), PLAN),
            (Instant(second + "500", "compaction", "requested"), PLAN)])
        _, out = run(compaction_show, "--path", path)
        self.assertEqual([r[0] for r in out["rows"]], [second, second + "500"])
        _, out = run(compaction_show, "--path", path, "--end", second + "600")
        self.assertEqual([r[0] for r in out["rows"]], [second + "500"])

    def test_hudi_rs_without_the_api(self):
        path = table("/t/old", old_hudi_rs=True)
        for tool in CommonErrorsTest.TOOLS:
            argv = ["--path", path] + (["--instant", T1] if tool is compaction_validate else [])
            code, out = run(tool, *argv)
            self.assertEqual(out["error"]["code"], "CAPABILITY_NOT_AVAILABLE", tool.COMMAND)
            self.assertIn("get_archived_instants", out["error"]["message"])
            self.assertIn("apache/hudi-rs#1411, apache/hudi-rs#1412 and apache/hudi-rs#1700",
                          out["error"]["remedy"])

    def test_metadata_not_json(self):
        path = table("/t/garbled", active=[(Instant(T5, "clean", "requested"), Raw("{oops"))])
        code, out = run(clean_show, "--path", path)
        self.assertEqual((code, out["error"]["code"]), (1, "TABLE_NOT_READABLE"))
        self.assertNotIn("oops", json.dumps(out))

    def test_replaced_file_group_is_invalid(self):
        replaced = Group("p=a", "f1", [Slice(T1, "f1_0-1-1_%s.parquet" % T1,
                                             [".f1_%s.log.1" % T2]), Slice(T5)], T5)
        replaced.replaced_instant = T6
        path = table("/t/replaced", active=[(Instant(T5, "compaction", "requested"),
                                             compaction_plan(PLAN_OPS[0]))],
                     groups=[replaced])
        _, out = run(compaction_validate, "--path", path, "--instant", T5)
        self.assertEqual([(r["valid"], "replaced" in r["error"]) for r in rows(out)],
                         [(False, True)])

    def test_empty_requested_replacecommit(self):
        path = table("/t/overwrite", type="COPY_ON_WRITE", version="6",
                     active=[(Instant(T5, "replacecommit", "requested"), None)])
        _, out = run(clustering_plan_show, "--path", path)
        self.assertEqual((out["rows"], "warnings" in out), ([], False))
        code, out = run(clustering_plan_show, "--path", path, "--instant", T5)
        self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND")

    def test_unknown_archived_state_is_not_latest(self):
        path = table("/t/odd", archived=[
            (Instant(T1, "clean", ""), {"totalFilesDeleted": 1}),
            (Instant(T1, "clean", "unknown"), None)])
        _, out = run(clean_show, "--path", path, "--include-archived")
        self.assertEqual([(r["instant"], r["state"]) for r in rows(out)], [(T1, "completed")])


class EmptyFilesTest(unittest.TestCase):
    def test_empty_completed_files_give_null_counts(self):
        path = table("/t/empty", type="COPY_ON_WRITE", active=[
            (Instant(T1, "clean", "", T1), None),
            (Instant(T2, "rollback", "", T2), None),
            (Instant(T3, "savepoint", "", T3), None)])
        _, out = run(clean_show, "--path", path)
        self.assertEqual((rows(out)[0]["partitions"], rows(out)[0]["files_deleted"]),
                         (None, None))
        _, out = run(rollbacks_show, "--path", path)
        self.assertEqual((rows(out)[0]["partitions"], rows(out)[0]["files_deleted"]),
                         (None, None))
        _, out = run(savepoints_show, "--path", path)
        self.assertEqual((rows(out)[0]["partitions"], rows(out)[0]["files"]), (None, None))

    def test_hudi_rs_not_installed(self):
        saved = sys.modules.pop("hudi")
        sys.modules["hudi"] = None          # import hudi raises ImportError
        try:
            _, out = run(clean_show, "--path", MOR)
        finally:
            sys.modules["hudi"] = saved
        self.assertEqual(out["error"]["code"], "CAPABILITY_NOT_AVAILABLE")
        self.assertIn(lt.HUDI_RS_REQUIREMENT, out["error"]["remedy"])

    def test_every_tool_pins_the_same_hudi_rs(self):
        for tool in CommonErrorsTest.TOOLS:
            header = Path(tool.__file__).read_text(encoding="utf-8").split('"""')[0]
            self.assertIn('"%s"' % lt.HUDI_RS_REQUIREMENT, header, tool.COMMAND)

    def test_older_hudi_rs_is_refused_before_opening(self):
        opened = []
        original = HudiTable.__init__

        def spy(self, base_uri, options=None):
            opened.append(base_uri)
            original(self, base_uri, options)

        saved = Timeline.get_archived_instants
        del Timeline.get_archived_instants
        HudiTable.__init__ = spy
        try:
            _, out = run(clean_show, "--path", MOR)
        finally:
            Timeline.get_archived_instants = saved
            HudiTable.__init__ = original
        self.assertEqual((out["error"]["code"], opened), ("CAPABILITY_NOT_AVAILABLE", []))


    def test_detail_of_an_empty_completed_file_is_not_readable(self):
        path = table("/t/empty_detail", active=[
            (Instant(T2, "rollback", "", T2), None), (Instant(T4, "restore", "", T4), None)])
        for tool, instant in ((rollbacks_show, T2), (restores_show, T4)):
            code, out = run(tool, "--path", path, "--instant", instant)
            self.assertEqual((code, out["error"]["code"]), (1, "TABLE_NOT_READABLE"),
                             tool.COMMAND)

    def test_completed_commits_with_empty_files_are_counted(self):
        path = table("/t/empty_commits", active=[
            (Instant(T1, "replacecommit", "", T1), None), (Instant(T3, "commit", "", T3), None),
            (Instant(T4, "commit", "", T4), commit("UPSERT"))])
        _, out = run(compaction_show, "--path", path)
        self.assertEqual(out["rows"], [])
        self.assertIn("1 completed commit", out["warnings"][0])
        _, out = run(clustering_plan_show, "--path", path)
        self.assertEqual(out["rows"], [])
        self.assertIn("1 replace commit", out["warnings"][0])
        # asked for directly, they are unknown, not absent
        for tool, instant in ((clustering_plan_show, T1), (compaction_show, T3)):
            code, out = run(tool, "--path", path, "--instant", instant)
            self.assertEqual((code, out["error"]["code"]), (1, "TABLE_NOT_READABLE"),
                             tool.COMMAND)
        _, out = run(compaction_show, "--path", path, "--instant", T4)
        self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND")
        archived = table("/t/empty_archived", archived=[
            (Instant(T1, "replacecommit", "", T1), None), (Instant(T3, "commit", "", T3), None)])
        for tool, instant in ((clustering_plan_show, T1), (compaction_show, T3)):
            _, out = run(tool, "--path", archived, "--instant", instant)
            self.assertEqual(out["error"]["code"], "TABLE_NOT_READABLE", tool.COMMAND)

    def test_active_instant_decides_over_an_archived_copy(self):
        # an interrupted archival leaves the instant on both timelines; the active copy says
        # it is neither a compaction nor a clustering
        path = table("/t/both_empty", active=[
            (Instant(T3, "commit", "", T3), commit("UPSERT")),
            (Instant(T1, "replacecommit", "", T1), commit("INSERT_OVERWRITE"))], archived=[
            (Instant(T3, "commit", "", T3), None), (Instant(T1, "replacecommit", "", T1), None)])
        for tool, instant in ((compaction_show, T3), (clustering_plan_show, T1)):
            _, out = run(tool, "--path", path, "--instant", instant)
            self.assertEqual(out["error"]["code"], "INSTANT_NOT_FOUND", tool.COMMAND)
            _, out = run(tool, "--path", path, "--include-archived")
            self.assertEqual((out["rows"], "warnings" in out), ([], False), tool.COMMAND)


class SelectionTest(unittest.TestCase):
    def test_validate_uses_the_slice_just_before_the_compaction(self):
        # an older slice kept by a savepoint comes first and must not be compared
        group = Group("p=a", "f1", [Slice("20231231000000000", "f1_old.parquet", [".old.log.1"]),
                                    Slice(T1, "f1_0-1-1_%s.parquet" % T1,
                                          [".f1_%s.log.1" % T2]), Slice(T5)], T5)
        path = validate_table("/t/three_slices", [group], compaction_plan(PLAN_OPS[0]))
        _, out = run(compaction_validate, "--path", path, "--instant", T5)
        self.assertEqual([(r["valid"], r["error"]) for r in rows(out)], [(True, None)])

    def test_an_instant_on_both_timelines_comes_from_the_active_one(self):
        path = table("/t/both", active=[(Instant(T2, "clean", "", T2), {"totalFilesDeleted": 2})],
                     archived=[(Instant(T2, "clean", "", T2), {"totalFilesDeleted": 9})])
        _, out = run(clean_show, "--path", path, "--include-archived")
        self.assertEqual([(r["timeline"], r["files_deleted"]) for r in rows(out)],
                         [("active", 2)])

    def test_restore_without_instant_info(self):
        # older restore metadata names the instants removed in instantsToRollback only
        path = table("/t/old_restore", active=[(Instant(T4, "restore", "", T4), {
            "instantsToRollback": [T3], "timeTakenInMillis": 7})])
        _, out = run(restores_show, "--path", path)
        self.assertEqual([(r["instant_removed"], r["action_removed"]) for r in rows(out)],
                         [(T3, None)])


if __name__ == "__main__":
    unittest.main()
