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
"""The table-service and recovery tools on Spark-written tables, compared with Hudi's Java
implementation on the same tables.

Every table of build_service_fixtures.py: table versions 6, 8 and 9, COW and MOR, partitioned
and not. Every output is checked against the contract. References (spark/service_refs.scala):

  compaction_show       show_compaction; the plans the Java timeline reads
  compaction_validate   CompactionAdminClient.validateCompactionPlan (hudi-cli compaction
                        validate), on each table and on a copy that lost a planned log file
  clean_show            show_cleans, show_cleans_metadata, show_clean_plans
  clustering_plan_show  show_clustering
  rollbacks_show        show_rollbacks, show_rollback_detail
  restores_show         the restore metadata the Java timeline reads (no procedure exists)
  savepoints_show       show_savepoints
  --include-archived    the instants of the Java archived timeline

Where a value is null with a gap (a plan hudi-rs cannot reach), the test checks that the gap is
reported and that the Java implementation does hold the value, so that the gap is real.
"""

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "contract"))

import service_harness as h  # noqa: E402
from output_contract import assert_contract  # noqa: E402

PLAN_GAP = "apache/hudi#21216"
ARCHIVED_GAP = "apache/hudi#21215"


def setUpModule():
    h.skip_unless_fixtures()


def tool(script, *args):
    out, code = h.run_tool(script, *args)
    assert_contract(out, code)
    return out, code


def rows(out):
    return [dict(zip(out["columns"], r)) for r in out["rows"]]


def ref_rows(ref):
    if ref is None or "error" in ref:
        raise AssertionError("no reference: %s" % (ref or {}).get("error"))
    return [dict(zip(ref["columns"], r)) for r in ref["rows"]]


def gaps(out):
    return {g["tracked_in"] for g in out.get("gaps", [])}


def version(table):
    return int(table.name.split("_")[1][1:])


def timeline_files(table, time):
    """The timeline files of the instant requested at ``time``."""
    found = []
    for folder in (table / ".hoodie", table / ".hoodie" / "timeline"):
        if folder.is_dir():
            found += [f for f in folder.iterdir() if f.is_file() and f.name.startswith(time)]
    return found


def copy_table(table, into):
    # copytree keeps file times, which Hudi's Java timeline reads on table version 6
    return Path(shutil.copytree(table, Path(into) / table.name))


class ServiceToolsTest(unittest.TestCase):
    def each_table(self, kind=None):
        found = [t for t in h.tables() if kind is None or "_%s_" % kind in t.name]
        self.assertTrue(found, "no fixture tables")
        return found

    def test_compactions(self):
        for table in self.each_table("mor"):
            with self.subTest(table=table.name):
                out, code = tool("compaction_show.py", "--path", str(table))
                self.assertEqual(code, 0)
                mine = {r["instant"]: r for r in rows(out)}
                ref = {r["timestamp"]: r for r in ref_rows(h.reference(table.name,
                                                                      "show_compaction"))}
                self.assertEqual(set(mine), set(ref))
                plans = {p["time"]: p["operations"]
                         for p in h.reference(table.name, "java_compaction_plans")}
                for instant, r in mine.items():
                    self.assertEqual(r["state"].upper(), ref[instant]["state"])
                    if r["state"] == "completed":
                        # the plan of a completed compaction is the gap; Java holds it
                        self.assertIsNone(r["file_groups"])
                        self.assertIn(PLAN_GAP, gaps(out))
                        self.assertIn(instant, plans)
                    else:
                        self.assertEqual(r["file_groups"], ref[instant]["operation_size"])
                        detail, code = tool("compaction_show.py", "--path", str(table),
                                            "--instant", instant)
                        self.assertEqual(detail["row_count"], plans[instant])
                for r in mine.values():
                    if r["state"] == "completed":
                        err, code = tool("compaction_show.py", "--path", str(table),
                                         "--instant", r["instant"])
                        self.assertEqual(err["error"]["code"], "CAPABILITY_NOT_AVAILABLE")

    def test_cow_tables_have_no_compactions(self):
        for table in self.each_table("cow"):
            out, code = tool("compaction_show.py", "--path", str(table))
            self.assertEqual((code, out["rows"]), (0, []))
            self.assertIn("error", h.reference(table.name, "show_compaction"))

    def test_compaction_validate(self):
        tables = self.each_table("mor") + h.tables("broken")
        for table in tables:
            with self.subTest(table=table.name):
                for ref in h.reference(table.name, "java_validate"):
                    out, code = tool("compaction_validate.py", "--path", str(table),
                                     "--instant", ref["time"])
                    self.assertEqual(code, 0)
                    mine = {r["file_id"]: r["valid"] for r in rows(out)}
                    self.assertEqual(mine, {op[0]: op[1] for op in ref["operations"]},
                                     ref["operations"])
        broken = h.tables("broken")
        self.assertTrue(broken)
        out, _ = tool("compaction_validate.py", "--path", str(broken[0]), "--instant",
                      h.reference(broken[0].name, "java_validate")[0]["time"])
        self.assertIn("are missing", [r for r in rows(out) if not r["valid"]][0]["error"])

    def test_cleans(self):
        for table in self.each_table():
            with self.subTest(table=table.name):
                out, _ = tool("clean_show.py", "--path", str(table), "--state", "completed")
                mine = [(r["instant"], r["earliest_commit_to_retain"], r["files_deleted"],
                         r["time_taken_ms"], r["last_completed_commit"]) for r in rows(out)]
                ref = [(r["clean_time"], r["earliest_commit_to_retain"],
                        r["total_files_deleted"], r["time_taken_in_millis"],
                        r["last_completed_commit_timestamp"])
                       for r in ref_rows(h.reference(table.name, "show_cleans"))]
                self.assertEqual(mine, ref)
                partitions = {}
                for r in ref_rows(h.reference(table.name, "show_cleans_metadata")):
                    partitions.setdefault(r["clean_time"], []).append(
                        [r["partition_path"], r["policy"], r["success_delete_files"],
                         r["failed_delete_files"], None, r["is_partition_deleted"]])
                for instant, expected in partitions.items():
                    detail, _ = tool("clean_show.py", "--path", str(table), "--instant", instant)
                    self.assertEqual(detail["rows"], sorted(expected))
                plans = [r for r in ref_rows(h.reference(table.name, "show_clean_plans"))
                         if r["state"] != "COMPLETED"]
                out, _ = tool("clean_show.py", "--path", str(table), "--state", "pending")
                self.assertEqual([(r["instant"], r["earliest_commit_to_retain"],
                                   r["last_completed_commit"], r["partitions"])
                                  for r in rows(out)],
                                 [(r["plan_time"], r["earliest_instant_to_retain"],
                                   r["last_completed_commit_timestamp"],
                                   r["total_partitions_to_clean"] + r["total_partitions_to_delete"])
                                  for r in plans])

    def test_clustering(self):
        for table in self.each_table():
            with self.subTest(table=table.name):
                out, _ = tool("clustering_plan_show.py", "--path", str(table))
                mine = {r["instant"]: r for r in rows(out)}
                ref = {r["timestamp"]: r for r in ref_rows(h.reference(table.name,
                                                                      "show_clustering"))}
                self.assertEqual(set(mine), set(ref))
                for instant, r in mine.items():
                    self.assertEqual(r["state"].upper(), ref[instant]["state"])
                    if r["state"] == "completed":
                        self.assertIsNone(r["input_groups"])
                        self.assertIn(PLAN_GAP, gaps(out))
                        continue
                    self.assertEqual(r["input_groups"], ref[instant]["input_group_size"])
                    self.assertEqual(",".join(r["partitions"]), ref[instant]["involved_partitions"])
                    plan, _ = tool("clustering_plan_show.py", "--path", str(table), "--instant",
                                   instant)
                    self.assertEqual(plan["row_count"], ref[instant]["input_group_size"])
                    self.assertEqual({row[7] for row in plan["rows"]}, {"id"})

    def test_rollbacks(self):
        for table in self.each_table():
            with self.subTest(table=table.name):
                out, _ = tool("rollbacks_show.py", "--path", str(table))
                mine = sorted((r["instant"], r["rolled_back_instant"], r["files_deleted"],
                               r["time_taken_ms"], r["partitions"]) for r in rows(out))
                ref = sorted((r["instant"], r["rollback_instant"], r["total_files_deleted"],
                              r["time_taken_in_millis"], r["total_partitions"])
                             for r in ref_rows(h.reference(table.name, "show_rollbacks")))
                self.assertEqual(mine, ref)
                if not ("_mor_" in table.name and version(table) < 8):
                    # before table version 8 a MOR rollback appends rollback blocks instead
                    self.assertTrue(any(r[2] for r in mine), "a rollback that deleted files")
                for instant in {r[0] for r in mine}:
                    detail, _ = tool("rollbacks_show.py", "--path", str(table), "--instant",
                                     instant)
                    expected = ref_rows(h.reference(table.name,
                                                    "show_rollback_detail_" + instant))
                    self.assertEqual(sorted((r["partition"], r["file"], r["succeeded"])
                                            for r in rows(detail)),
                                     sorted((r["partition"], r["deleted_file"], r["succeeded"])
                                            for r in expected))

    def test_restores(self):
        for table in self.each_table():
            with self.subTest(table=table.name):
                out, _ = tool("restores_show.py", "--path", str(table))
                refs = h.reference(table.name, "java_restores")
                self.assertEqual(len(refs), 1)
                self.assertEqual([(r["instant"], r["instant_removed"], r["time_taken_ms"])
                                  for r in rows(out)],
                                 [(ref["time"], removed, ref["time_taken_ms"])
                                  for ref in refs for removed in ref["removed"]])
                self.assertIn(PLAN_GAP, gaps(out))   # restored_to needs the plan
                detail, _ = tool("restores_show.py", "--path", str(table), "--instant",
                                 refs[0]["time"])
                self.assertEqual(sorted(tuple(r[1:]) for r in detail["rows"]),
                                 sorted(tuple(f) for f in refs[0]["files"]))
                self.assertTrue(detail["rows"])

    def test_savepoints(self):
        for table in self.each_table():
            with self.subTest(table=table.name):
                out, _ = tool("savepoints_show.py", "--path", str(table))
                ref = ref_rows(h.reference(table.name, "show_savepoints"))
                self.assertEqual([r["instant"] for r in rows(out)],
                                 [r["savepoint_time"] for r in ref])
                self.assertEqual([r["comments"] for r in rows(out)],
                                 ["after restore", "before w11"])
                self.assertTrue(all(r["savepointed_by"] == "fixture" and r["files"] > 0
                                    for r in rows(out)))

    def test_archived(self):
        tools = {"clean": "clean_show.py", "rollback": "rollbacks_show.py",
                 "commit": "compaction_show.py", "replacecommit": "clustering_plan_show.py"}
        for table in self.each_table():
            with self.subTest(table=table.name):
                archived = h.reference(table.name, "java_archived")
                completed = {(i["time"], i["action"]) for i in archived
                             if i["state"] == "COMPLETED"}
                self.assertTrue({a for _, a in completed} & {"clean", "rollback", "commit"},
                                "the table has archived table services")
                for action, script in tools.items():
                    if action == "commit" and "_cow_" in table.name:
                        continue
                    out, _ = tool(script, "--path", str(table), "--include-archived")
                    mine = {r["instant"] for r in rows(out) if r["timeline"] == "archived"}
                    expected = {t for t, a in completed if a == action}
                    if action in ("commit", "replacecommit"):
                        # The fixtures write commits on MOR only by compaction and replace
                        # commits only by clustering, so the tool must list every one.
                        self.assertEqual(mine, expected, action)
                        if mine and version(table) >= 8:
                            self.assertIn(ARCHIVED_GAP, gaps(out))
                    else:
                        self.assertEqual(mine, expected, action)

    def test_pending_rollback_plan(self):
        """A rollback put back to requested lists the files its plan will delete, the same files
        the completed rollback deleted."""
        for table in self.each_table("cow"):
            with self.subTest(table=table.name):
                out, _ = tool("rollbacks_show.py", "--path", str(table))
                done = [r for r in rows(out) if r["files_deleted"] and r["state"] == "completed"
                        and r["timeline"] == "active"]
                self.assertTrue(done, "a completed rollback that deleted files")
                instant = done[0]["instant"]
                detail, _ = tool("rollbacks_show.py", "--path", str(table), "--instant", instant)
                expected = sorted((r["partition"], r["file"]) for r in rows(detail))
                with tempfile.TemporaryDirectory() as tmp:
                    copy = copy_table(table, tmp)
                    for f in timeline_files(copy, instant):
                        if not f.name.endswith(".rollback.requested"):
                            f.unlink()
                    pending, _ = tool("rollbacks_show.py", "--path", str(copy), "--instant",
                                      instant)
                    self.assertEqual(sorted((r["partition"], r["file"])
                                            for r in rows(pending)), expected)
                    self.assertEqual({r["succeeded"] for r in rows(pending)}, {None})
                    listed, _ = tool("rollbacks_show.py", "--path", str(copy), "--state",
                                     "pending")
                    self.assertEqual({r["instant"] for r in rows(listed)}, {instant})

    def test_empty_requested_replacecommit_is_not_a_clustering(self):
        """Older writers leave the requested file of an insert overwrite empty."""
        for table in [t for t in self.each_table("cow") if version(t) < 8]:
            with self.subTest(table=table.name):
                out, _ = tool("clustering_plan_show.py", "--path", str(table), "--state",
                              "pending")
                self.assertTrue(rows(out), "a pending clustering")
                instant = rows(out)[0]["instant"]
                with tempfile.TemporaryDirectory() as tmp:
                    copy = copy_table(table, tmp)
                    for f in timeline_files(copy, instant):
                        if f.name.endswith(".replacecommit.requested"):
                            f.write_bytes(b"")
                    listed, _ = tool("clustering_plan_show.py", "--path", str(copy))
                    self.assertNotIn(instant, {r["instant"] for r in rows(listed)})
                    self.assertNotIn("warnings", listed)
                    plan, _ = tool("clustering_plan_show.py", "--path", str(copy), "--instant",
                                   instant)
                    self.assertEqual(plan["error"]["code"], "INSTANT_NOT_FOUND")

    def test_times_in_seconds(self):
        """--start and --end given in seconds take in the whole second."""
        for table in self.each_table("mor"):
            with self.subTest(table=table.name):
                out, _ = tool("compaction_show.py", "--path", str(table), "--state", "pending")
                instant = rows(out)[0]["instant"]
                second = instant[:14]
                out, _ = tool("compaction_show.py", "--path", str(table), "--start", second,
                              "--end", second)
                self.assertIn(instant, {r["instant"] for r in rows(out)})

    def test_errors(self):
        table = self.each_table("mor")[0]
        for script, args, code in (
                ("compaction_show.py", ["--instant", "20000101000000000"], "INSTANT_NOT_FOUND"),
                ("clean_show.py", ["--instant", "20000101000000000"], "INSTANT_NOT_FOUND"),
                ("rollbacks_show.py", ["--instant", "2000"], "INVALID_ARGUMENT"),
                ("compaction_validate.py", ["--instant", "20000101000000000"],
                 "INSTANT_NOT_FOUND")):
            out, exit_code = tool(script, "--path", str(table), *args)
            self.assertEqual((exit_code, out["error"]["code"]), (1, code), script)
        out, _ = tool("compaction_show.py", "--path", str(table), "--instant",
                      "20000101000000000", "--state", "completed")
        self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT")
        out, _ = tool("savepoints_show.py", "--path", str(table.parent / "no_such_table"))
        self.assertEqual(out["error"]["code"], "TABLE_NOT_FOUND")


if __name__ == "__main__":
    unittest.main()
