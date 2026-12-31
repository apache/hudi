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

"""The timeline and commit tools against the Spark SQL procedures, on Spark-written tables.

Each table of build_timeline_fixtures.py (table versions 6, 8 and 9, copy-on-write and
merge-on-read, partitioned and not) is read by each tool, and the rows are compared with what
the matching procedure returned on the same table. Every tool output is checked against the
contract as it is read. Expected differences are stated where they are allowed.
"""

import tempfile
import unittest
from collections import Counter
from decimal import Decimal
from pathlib import Path

import timeline_harness as h

TOTAL_COLUMNS = ["total_bytes_written", "total_files_added", "total_files_updated",
                 "total_partitions_written", "total_records_written",
                 "total_update_records_written", "total_errors"]


def setUpModule():
    h.skip_unless_fixtures()


def version(table):
    return int(table.name.split("_")[1][1:])


class ReferenceTest(unittest.TestCase):

    def test_commits_show_matches_show_commits(self):
        for table in h.tables():
            with self.subTest(table.name):
                out = h.ok("commits_show.py", "--path", table)
                mine = {r["instant"]: r for r in h.records(out)}
                ref = {r["commit_time"]: r for r in h.procedure_records(table, "commits")}
                self.assertEqual(sorted(mine), sorted(ref))
                self.assertTrue(mine)
                for instant, row in ref.items():
                    self.assertEqual(mine[instant]["action"], row["action"], instant)
                    self.assertEqual([mine[instant][c] for c in TOTAL_COLUMNS],
                                     [row[c] for c in TOTAL_COLUMNS], instant)
                    if version(table) >= 8:
                        self.assertEqual(mine[instant]["completion_time"],
                                         row["state_transition_time"], instant)
                    else:
                        # Java takes it from the file's modification time; hudi-rs gives none
                        self.assertIsNone(mine[instant]["completion_time"])

    def test_archived_commits_match_show_archived_commits(self):
        for table in h.tables():
            with self.subTest(table.name):
                out = h.ok("commits_show.py", "--path", table, "--archived-only")
                mine = {r["instant"]: r for r in h.records(out)}
                ref = {r["commit_time"]: r for r in h.procedure_records(table, "archived_commits")}
                self.assertTrue(ref, "the fixture has no archived commit")
                self.assertEqual(sorted(mine), sorted(ref))
                for instant, row in ref.items():
                    self.assertEqual([mine[instant][c] for c in TOTAL_COLUMNS],
                                     [row[c] for c in TOTAL_COLUMNS], instant)
                    self.assertEqual(mine[instant]["timeline"], "archived")

    def test_timeline_list_matches_show_timeline(self):
        for table in h.tables():
            with self.subTest(table.name):
                mine = {tuple(r[:3]) for r in h.ok("timeline_inspect.py", "--path", table)["rows"]}
                ref = {(r["instant_time"], r["action"], r["state"].lower())
                       for r in h.procedure_records(table, "timeline")}
                self.assertEqual(mine, ref)
                self.assertTrue(any(state != "completed" for _, _, state in mine))

    def test_archived_timeline_matches_show_timeline(self):
        for table in h.tables():
            with self.subTest(table.name):
                out = h.ok("timeline_inspect.py", "--path", table, "--archived-only",
                           "--state", "completed")
                mine = {tuple(r[:2]) for r in out["rows"]}
                ref = {(r["instant_time"], r["action"])
                       for r in h.procedure_records(table, "timeline_archived")
                       if r["timeline_type"] == "ARCHIVED" and r["state"] == "COMPLETED"}
                self.assertTrue(ref)
                self.assertEqual(mine, ref)

    def test_metadata_table_timeline_matches_show_timeline(self):
        for table in h.tables():
            with self.subTest(table.name):
                out = h.ok("timeline_inspect.py", "--path", table, "--metadata-table")
                mine = {tuple(r[:3]) for r in out["rows"]}
                ref = {(r["instant_time"], r["action"], r["state"].lower())
                       for r in h.procedure_records(table, "metadata_timeline")}
                self.assertEqual(mine, ref)

    def test_pending_instants_match_show_inflight_commits(self):
        for table in h.tables():
            with self.subTest(table.name):
                out = h.ok("timeline_inspect.py", "--path", table, "--state", "pending")
                mine = {tuple(r[:3]) for r in out["rows"]}
                ref = {(r["instant_time"], r["action"], r["state"].lower())
                       for r in h.procedure_records(table, "inflight")}
                self.assertEqual(mine, ref)
                self.assertTrue(mine)

    def test_commit_showpartitions_matches_show_commit_partitions(self):
        columns = ["total_files_added", "total_files_updated", "total_records_inserted",
                   "total_records_updated", "total_bytes_written", "total_errors"]
        for table in h.tables():
            with self.subTest(table.name):
                for instant in h.active_commits(str(table)):
                    out = h.ok("commit_showpartitions.py", "--path", table, "--commit", instant)
                    mine = {r["partition"]: [r["action"]] + [r[c] for c in columns]
                            for r in h.records(out)}
                    ref = {r["partition_path"]: [r["action"]] + [r[c] for c in columns]
                           for r in h.procedure_records(table, "partitions:" + instant)}
                    self.assertEqual(mine, ref, instant)

    def test_commit_showfiles_matches_show_commit_files(self):
        pairs = [("partition", "partition_path"), ("file_id", "file_id"),
                 ("previous_commit", "previous_commit"),
                 ("total_records_updated", "total_records_updated"),
                 ("total_records_written", "total_records_written"),
                 ("total_bytes_written", "total_bytes_written"), ("total_errors", "total_errors"),
                 ("file_size", "file_size"), ("action", "action")]
        for table in h.tables():
            with self.subTest(table.name):
                for instant in h.active_commits(str(table)):
                    out = h.ok("commit_showfiles.py", "--path", table, "--commit", instant)
                    mine = Counter(tuple(r[m] for m, _ in pairs) for r in h.records(out))
                    ref = Counter(tuple(r[p] for _, p in pairs)
                                  for r in h.procedure_records(table, "files:" + instant))
                    self.assertEqual(mine, ref, instant)

    def test_commit_write_stats_matches_show_commit_write_stats(self):
        for table in h.tables():
            with self.subTest(table.name):
                for instant in h.active_commits(str(table)):
                    out = h.ok("commit_write_stats.py", "--path", table, "--commit", instant)
                    (row,) = h.records(out)
                    (ref,) = h.procedure_records(table, "write_stats:" + instant)
                    self.assertEqual((row["action"], row["total_bytes_written"],
                                      row["total_records_written"]),
                                     (ref["action"], ref["total_bytes_written"],
                                      ref["total_records_written"]), instant)
                    if row["total_records_written"]:
                        self.assertEqual(row["avg_record_size"], ref["avg_record_size"], instant)
                    else:
                        # the procedure divides by zero: 0 with no bytes, Long.MAX_VALUE with
                        # some; the tool gives null
                        self.assertIsNone(row["avg_record_size"], instant)
                        self.assertEqual(ref["avg_record_size"],
                                         2 ** 63 - 1 if row["total_bytes_written"] else 0, instant)

    def test_write_amplification_matches_stats_wa(self):
        for table in h.tables():
            with self.subTest(table.name):
                out = h.ok("write_amplification.py", "--path", table)
                mine = {r["instant"]: r for r in h.records(out)}
                ref = {r["commit_time"]: r for r in h.procedure_records(table, "stats_wa")}
                self.assertEqual(sorted(mine), sorted(ref))
                for instant, row in ref.items():
                    self.assertEqual((mine[instant]["total_upserted"],
                                      mine[instant]["total_written"]),
                                     (row["total_upserted"], row["total_written"]), instant)
                    factor = mine[instant]["write_amplification_factor"]
                    # the procedure formats the factor with DecimalFormat("#.00"), and "0" for none
                    expected = Decimal(row["write_amplification_factor"])
                    self.assertEqual(Decimal(str(factor or 0)).quantize(Decimal("0.01")),
                                     expected.quantize(Decimal("0.01")), instant)

    def test_trace_file_group_matches_show_commit_files(self):
        for table in h.tables():
            with self.subTest(table.name):
                commits = h.active_commits(str(table))
                files = h.procedure_records(table, "files:" + commits[0])
                file_id = files[0]["file_id"]
                out = h.ok("timeline_inspect.py", "--path", table, "--file-group", file_id)
                mine = Counter((r["instant"], r["partition"], r["num_writes"],
                                r["total_bytes_written"])
                               for r in h.records(out) if r["event"] == "written")
                ref = Counter((instant, r["partition_path"], r["total_records_written"],
                               r["total_bytes_written"])
                              for instant in commits
                              for r in h.procedure_records(table, "files:" + instant)
                              if r["file_id"] == file_id)
                self.assertEqual(mine, ref)

    def test_one_instant_and_archive_entries(self):
        for table in h.tables():
            with self.subTest(table.name):
                instant = h.active_commits(str(table))[0]
                out = h.ok("timeline_inspect.py", "--path", table, "--instant", instant)
                metadata = [r["metadata"] for r in h.records(out) if r["action"] != "savepoint"]
                self.assertTrue(metadata[0]["partitionToWriteStats"])
                out = h.ok("timeline_inspect.py", "--path", table, "--archive-entries")
                states = {r["state"] for r in h.records(out)}
                # the archive of table version 6 keeps every state; the LSM history of 8 and 9, as
                # hudi-rs reads it, the completed instants only
                expected = {"requested", "inflight", "completed"} if version(table) < 8 \
                    else {"completed"}
                self.assertEqual(states, expected)
                self.assertEqual(h.ok("timeline_inspect.py", "--path", table,
                                      "--empty-metadata")["rows"], [])

    def test_find_file_from_show_commit_files(self):
        for table in h.tables():
            with self.subTest(table.name):
                instant = h.active_commits(str(table))[0]
                ref = h.procedure_records(table, "files:" + instant)[0]
                out = h.ok("commit_showfiles.py", "--path", table, "--commit", instant)
                path = next(r["path"] for r in h.records(out) if r["file_id"] == ref["file_id"])
                found = h.records(h.ok("timeline_inspect.py", "--path", table, "--file", path))
                self.assertEqual([(r["file_id"], r["partition"]) for r in found],
                                 [(ref["file_id"], ref["partition_path"])])

    def test_timeline_copy_reads_the_same(self):
        for table in h.tables():
            with self.subTest(table.name):
                with tempfile.TemporaryDirectory() as tmp:
                    dest = Path(tmp) / "copy"
                    out = h.ok("timeline_copy.py", "--path", table, "--dest", dest,
                               "--include-metadata-table", "--export-json")
                    # nothing outside .hoodie, and none of the metadata table's index data
                    copied = [r[0] for r in out["rows"] if r[2] == "storage"]
                    self.assertTrue(all(p.startswith(".hoodie/") for p in copied))
                    self.assertFalse([p for p in copied if p.startswith(".hoodie/metadata/")
                                      and not p.startswith(".hoodie/metadata/.hoodie/")])
                    for args in (["commits_show.py", "--include-archived"],
                                 ["timeline_inspect.py"],
                                 ["timeline_inspect.py", "--metadata-table"]):
                        self.assertEqual(h.ok(args[0], "--path", dest, *args[1:])["rows"],
                                         h.ok(args[0], "--path", table, *args[1:])["rows"], args)

    def test_errors_on_real_tables(self):
        table = h.tables()[0]
        out, code = h.run_tool("commit_showfiles.py", "--path", table, "--commit",
                               "20000101000000000")
        self.assertEqual((out["error"]["code"], code), ("INSTANT_NOT_FOUND", 1))
        out, _ = h.run_tool("timeline_inspect.py", "--path", table.parent / "missing")
        self.assertEqual(out["error"]["code"], "TABLE_NOT_FOUND")
        out, _ = h.run_tool("timeline_inspect.py", "--path", table, "--file", "x.parquet")
        self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT")


if __name__ == "__main__":
    unittest.main()
