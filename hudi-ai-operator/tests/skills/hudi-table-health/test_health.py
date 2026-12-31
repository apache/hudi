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

"""Exercise the command entry points with the same schema used on Spark fixtures."""

import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from jsonschema import Draft202012Validator

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parents[2] / "skills/hudi-table-health/scripts"
sys.path.insert(0, str(SCRIPTS))

import compat_check  # noqa: E402
import health_check  # noqa: E402
import known_issues_match  # noqa: E402
from metadata_checks import size_groups  # noqa: E402

SCHEMA = Draft202012Validator(json.loads((HERE / "result.schema.json").read_text()))
NOW = 1_700_000_000


def invoke(test, module, *args, error=None):
    out = StringIO()
    with redirect_stdout(out):
        code = module.main(list(args))
    result = json.loads(out.getvalue())
    SCHEMA.validate(result)
    test.assertEqual(code, int(error is not None), result)
    if error:
        test.assertEqual(result["error"]["code"], error)
        return result["error"]
    rows = result["rows"]
    test.assertEqual(result["row_count"], len(rows))
    test.assertEqual(result["total_rows"], len(rows))
    return [dict(zip(result["columns"], row, strict=True)) for row in rows]


def instant(n, action="deltacommit", state="", age=0):
    return SimpleNamespace(timestamp=f"{n:017}", action=action, state=state,
                           epoch_mills=(NOW - age) * 1000, completion_time=f"{n:017}")


def group(base, log=0):
    return SimpleNamespace(base_file_name="file" if base else "", base_file_size=base,
                           log_file_sizes=[log], total_size_bytes=lambda: base + log)


class HealthTools(unittest.TestCase):
    def setUp(self):
        self.options = {"hoodie.table.name": "trips", "hoodie.table.version": "8",
                        "hoodie.table.type": "MERGE_ON_READ"}
        self.table = Mock(is_mor=True)
        self.table.hudi_options.return_value = self.options
        self.timeline = self.table.get_timeline.return_value
        self.timeline.get_completed_clustering_commits.return_value = []
        self.timeline.get_instant_metadata_in_json.return_value = '{"operationType":"UPSERT"}'
        self.source = self.start_patch("health_cli.open_table", return_value=self.table)
        self.start_patch("health_context.time", return_value=NOW)
        self.set_writes(1)

    def start_patch(self, *args, **kwargs):
        patcher = patch(*args, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def set_writes(self, count, *others):
        writes = [instant(n) for n in range(1, count + 1)]
        self.timeline.get_completed_deltacommits.return_value = writes
        self.timeline.get_completed_commits.return_value = [i for i in others if i.action == "commit"]
        self.timeline.get_completed_replacecommits.return_value = []
        instants = sorted(writes + list(others), key=lambda i: i.timestamp)
        self.timeline.get_instants.side_effect = lambda actions=None, **kw: [
            i for i in instants if not actions or i.action in actions]

    def checks(self, names, *args):
        rows = invoke(self, health_check, "--path", "trips", "--checks", names,
                      "--apply-all-defaults", *args)
        return {row["check"]: row for row in rows}

    def test_all_cheap_checks_avoid_listings(self):
        rows = self.checks("all")
        self.assertEqual(len(rows), 13)
        self.assertNotIn("ERROR", {r["status"] for r in rows.values()})
        self.assertEqual(rows["file-sizes"]["status"], "SKIPPED")
        self.table.get_file_slices.assert_not_called()

    def test_selected_checks_do_not_open_unrelated_sources(self):
        rows = self.checks("concurrency,index-coverage", "--writer-count", "2", "--index", "column_stats")
        self.assertEqual(rows["concurrency"]["status"], "UNHEALTHY")
        self.assertEqual(rows["index-coverage"]["evidence"]["missing"], ["column_stats"])
        self.table.get_timeline.assert_not_called()
        self.table.get_file_slices.assert_not_called()

    def test_writer_defaults_require_opt_in(self):
        rows = invoke(self, health_check, "--path", "t", "--checks", "compaction,cleaner,archival")
        self.assertEqual([r["status"] for r in rows], ["SKIPPED"] * 3)
        self.table.get_timeline.assert_not_called()

    def test_compaction_and_cleaner_boundaries(self):
        for count, compaction, cleaner in [(5, "HEALTHY", "HEALTHY"), (6, "HEALTHY", "UNHEALTHY"),
                                           (10, "HEALTHY", "UNHEALTHY"), (11, "UNHEALTHY", "UNHEALTHY")]:
            self.set_writes(count)
            rows = self.checks("compaction,cleaner")
            self.assertEqual(rows["compaction"]["status"], compaction)
            self.assertEqual(rows["cleaner"]["status"], cleaner)
        self.timeline.get_instant_metadata_in_json.return_value = '{"operationType":"BULK_INSERT"}'
        self.assertEqual(self.checks("cleaner")["cleaner"]["status"], "HEALTHY")

    def test_compaction_uses_completion_order_and_trigger_strategy(self):
        self.set_writes(12, instant(8, "commit"), instant(11, "compaction", "requested"))
        self.timeline.get_completed_deltacommits.return_value[0].completion_time = instant(10).timestamp
        for strategy, threshold in [("NUM_COMMITS_AFTER_LAST_REQUEST", 16), ("TIME_ELAPSED", 24),
                                    ("NUM_OR_TIME", 10), ("NUM_AND_TIME", 24)]:
            row = self.checks("compaction", "--hoodie-conf", "hoodie.compact.inline.trigger.strategy=" + strategy)
            self.assertEqual(row["compaction"]["evidence"]["threshold"], threshold)
            self.assertEqual(row["compaction"]["evidence"]["delta_commits"], 5)

    def test_archival_and_savepoint_boundaries(self):
        self.set_writes(33, instant(1, "savepoint", age=864001), instant(4, "savepoint"))
        rows = self.checks("archival,savepoint")
        self.assertEqual(rows["archival"]["status"], "UNHEALTHY")
        self.assertEqual(rows["savepoint"]["evidence"]["blocking"], [instant(1).timestamp])
        self.assertEqual(rows["savepoint"]["evidence"]["older_than_seven_days"], [instant(1).timestamp])
        row = self.checks("archival", "--hoodie-conf", "hoodie.clean.commits.retained=25")["archival"]
        self.assertEqual(row["evidence"]["threshold"], 40)
        self.assertEqual(row["status"], "HEALTHY")

    def test_pending_write_blocks_upgrade_and_holds_archival(self):
        self.set_writes(40, instant(5, "commit", "inflight"))
        rows = self.checks("upgrade-readiness,archival")
        self.assertEqual(rows["upgrade-readiness"]["status"], "UNHEALTHY")
        self.assertEqual(rows["archival"]["status"], "HEALTHY")

    def test_pending_clustering_holds_archival_but_compaction_does_not(self):
        for action, expected, threshold in [("clustering", "HEALTHY", 42), ("compaction", "UNHEALTHY", 33)]:
            with self.subTest(action=action):
                self.set_writes(40, instant(15, action, "requested"))
                row = self.checks("archival")["archival"]
                self.assertEqual(row["status"], expected)
                self.assertEqual(row["evidence"]["threshold"], threshold)

    def test_ingestion_and_clustering(self):
        self.set_writes(9)
        self.timeline.get_instant_metadata_in_json.return_value = (
            '{"partitionToWriteStats":{"p":[{"totalWriteErrors":1}]}}')
        rows = self.checks("ingestion,clustering", "--hoodie-conf", "hoodie.clustering.inline=true")
        self.assertEqual(rows["ingestion"]["status"], "UNHEALTHY")
        self.assertEqual(rows["clustering"]["status"], "UNHEALTHY")

    def test_unavailable_timeline_is_not_an_empty_timeline(self):
        del self.timeline.get_instants
        self.timeline.get_completed_deltacommits.return_value = [instant(i) for i in range(6)]
        rows = self.checks("savepoint,cleaner,upgrade-readiness,compaction")
        for name in ("savepoint", "cleaner", "upgrade-readiness"):
            self.assertEqual(rows[name]["status"], "SKIPPED")
        self.assertEqual(rows["compaction"]["status"], "HEALTHY")

    def test_metadata_lag_and_disabled_writer(self):
        self.options["hoodie.table.metadata.partitions"] = "files"
        self.set_writes(22)
        mdt = self.start_patch("health_context.open_table").return_value.get_timeline.return_value
        mdt.get_completed_deltacommits.return_value = [instant(i) for i in range(1, 22)]
        mdt.get_completed_commits.return_value = []
        rows = self.checks("mdt-sync,mdt-compaction")
        self.assertEqual(rows["mdt-sync"]["evidence"]["writes_behind"], 1)
        self.assertEqual(rows["mdt-compaction"]["status"], "UNHEALTHY")
        mdt.get_completed_deltacommits.return_value = [instant(22)]
        rows = self.checks("mdt-sync", "--hoodie-conf", "hoodie.metadata.enable=false")
        self.assertEqual(rows["mdt-sync"]["status"], "UNHEALTHY")

    def test_record_index_floor_count_and_size_slack(self):
        self.assertEqual(size_groups([group(48)], 10, 100, 480, 2)[0], "HEALTHY")
        self.assertEqual(size_groups([group(480)], 1, 100, 480, 3)[0], "UNHEALTHY")
        self.assertEqual(size_groups([group(480, 240)], 1, 1, 480, 3)[0], "HEALTHY")
        self.assertEqual(size_groups([group(0, 721)], 1, 1, 480, 3)[0], "UNHEALTHY")

    def test_file_sizes(self):
        self.table.get_file_slices.return_value = [group(20, 6), group(40)]
        row = self.checks("file-sizes", "--depth", "deep")["file-sizes"]
        self.assertEqual(row["evidence"]["small_share"], 1)
        self.assertEqual(row["evidence"]["log_to_base_ratio"], 0.1)

    def test_version_matches_are_exact_and_deduplicated(self):
        rows = invoke(self, known_issues_match, "--path", "t",
                      "--writer-version", "1.0.1", "--writer-version", "1.0.2", "--writer-version", "1.0.1")
        self.assertEqual([r["fixed_in"] for r in rows], ["1.0.2"])
        self.assertEqual(rows[0]["id"], "HUDI-KI-001")
        self.options["hoodie.table.version"] = "6"
        self.assertFalse(invoke(self, known_issues_match, "--path", "t", "--writer-version", "1.0.1"))

    def test_known_issue_without_a_fix_version(self):
        issue = {"id": "HUDI-KI-003", "table_versions": [8], "writer_versions": ["1.0.1"],
                 "symptom": "Example symptom", "source": "example"}
        with patch("known_issues_match.catalog", return_value={"entries": [issue]}):
            rows = invoke(self, known_issues_match, "--path", "t", "--writer-version", "1.0.1")
        self.assertEqual(rows[0]["id"], issue["id"])
        self.assertIsNone(rows[0]["fixed_in"])

    def test_engine_table_and_feature_compatibility(self):
        self.options["hoodie.table.version"] = "9"
        for bundle, feature, expected in [("1.0.2", "index-v2", "INCOMPATIBLE"),
                                          ("1.1.2", "index-v2", "COMPATIBLE"),
                                          ("1.1.2", "unlisted", "UNKNOWN"),
                                          ("1.9.0", "files", "UNKNOWN")]:
            rows = invoke(self, compat_check, "--path", "t", "--engine", "spark", "--engine-version", "3.5.7",
                          "--bundle-version", bundle, "--feature", feature)
            self.assertEqual([r["status"] for r in rows], [expected, expected])
        rows = invoke(self, compat_check, "--path", "t", "--engine", "flink", "--engine-version", "2.1.0",
                      "--bundle-version", "1.0.2")
        self.assertEqual(rows[0]["unsupported"], ["engine version", "table version"])

    def test_argument_errors(self):
        for module, args in [(health_check, ("--checks", "typo")), (health_check, ("--depth", "full")),
                             (health_check, ("--writer-count", "0")), (compat_check, ("--engine", "bogus")),
                             (known_issues_match, ("--writer-version", "1.0.2-rc1"))]:
            invoke(self, module, "--path", "t", *args, error="INVALID_ARGUMENT")
        self.source.assert_not_called()

    def test_instant_disappeared(self):
        self.timeline.get_instant_metadata_in_json.side_effect = FileNotFoundError("not found")
        invoke(self, health_check, "--path", "t", "--checks", "ingestion", error="INSTANT_NOT_FOUND")

    def test_ingestion_idle_and_partial_failure(self):
        self.set_writes(0, instant(1, age=61))
        row = self.checks("ingestion", "--max-idle-seconds", "60")["ingestion"]
        self.assertEqual(row["status"], "UNHEALTHY")
        self.timeline.get_instant_metadata_in_json.side_effect = OSError("private storage details")
        rows = self.checks("ingestion,compaction")
        self.assertEqual(rows["ingestion"]["status"], "ERROR")
        self.assertNotIn("private", str(rows))
        self.assertEqual(rows["compaction"]["status"], "HEALTHY")

    def record_index_table(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name).resolve()
        self.table.base_url = root.as_uri()
        self.options["hoodie.table.metadata.partitions"] = "files,record_index"
        return root, self.start_patch("health_context.open_table").return_value

    def test_record_index_requires_visible_groups(self):
        _, mdt = self.record_index_table()
        mdt.get_file_slices.return_value = []
        self.assertEqual(self.checks("record-index", "--depth", "deep")["record-index"]["status"], "SKIPPED")
        current = group(480, 241)
        current.partition_path = "record_index"
        current.file_id = "record-index-0000-0"
        mdt.get_file_slices.return_value = [current]
        row = self.checks("record-index", "--depth", "deep", "--hoodie-conf",
                          "hoodie.metadata.record.index.max.filegroup.size=480")["record-index"]
        self.assertEqual(row["status"], "UNHEALTHY")

    def test_record_index_layout_comes_from_definition(self):
        root, mdt = self.record_index_table()
        item = group(480)
        item.partition_path = "record_index"
        item.file_id = "record-index-p%3D0-0000-0"
        mdt.get_file_slices.return_value = [item]
        args = ("--depth", "deep", "--hoodie-conf", "hoodie.metadata.record.level.index.enable=true")

        # Legacy tables have no definition. Neither the writer nor the file ID selects the layout.
        self.assertEqual(self.checks("record-index", *args)["record-index"]["evidence"]["ideal"], 10)
        default = root / ".hoodie/.index_defs/index.json"
        default.parent.mkdir(parents=True)
        default.write_text('{"indexDefinitions":{"files":{}}}')
        self.assertEqual(self.checks("record-index", *args)["record-index"]["evidence"]["ideal"], 10)
        default.write_text('{"indexDefinitions":{"record_index":{"indexOptions":{"isPartitioned":"true"}}}}')
        self.assertEqual(self.checks("record-index", *args)["record-index"]["evidence"]["ideal"], 1)

        self.options["hoodie.table.index.defs.path"] = "custom.json"
        (root / "custom.json").write_text(
            '{"indexDefinitions":{"record_index":{"indexOptions":{"isPartitioned":"false"}}}}')
        self.assertEqual(self.checks("record-index", *args)["record-index"]["evidence"]["ideal"], 10)

    def test_record_index_reads_s3a_definition_through_pyarrow(self):
        from pyarrow.fs import LocalFileSystem

        root, mdt = self.record_index_table()
        self.table.base_url = "s3a://bucket/path/to/trips/"
        definition = root / ".hoodie/.index_defs/index.json"
        definition.parent.mkdir(parents=True)
        definition.write_text('{"indexDefinitions":{"record_index":{"indexOptions":{"isPartitioned":"true"}}}}')
        item = group(480)
        item.partition_path = "record_index"
        item.file_id = "record-index-p%3D0-0000-0"
        mdt.get_file_slices.return_value = [item]
        with patch("pyarrow.fs.FileSystem") as filesystem:
            filesystem.from_uri.return_value = LocalFileSystem(), str(root)
            row = self.checks("record-index", "--depth", "deep")["record-index"]
        filesystem.from_uri.assert_called_once_with("s3://bucket/path/to/trips/")
        self.assertEqual(row["evidence"]["data_partitions"], 1)

    def test_unusable_index_definition_skips_sizing_before_listing(self):
        root, mdt = self.record_index_table()
        (root / "broken.json").write_text("invalid")
        for path in ("../outside.json", "%2e%2e/outside.json", "missing.json", "broken.json"):
            with self.subTest(path=path):
                self.options["hoodie.table.index.defs.path"] = path
                row = self.checks("record-index", "--depth", "deep")["record-index"]
                self.assertEqual(row["status"], "SKIPPED")
        mdt.get_file_slices.assert_not_called()

    def test_record_index_uses_stored_layout_and_sizes_each_partition(self):
        root, mdt = self.record_index_table()
        self.options["hoodie.table.index.defs.path"] = "indexes.json"
        (root / "indexes.json").write_text(
            '{"indexDefinitions":{"record_index":{"indexOptions":{"isPartitioned":"true"}}}}')
        groups = [group(14 * 1024 ** 3 // 10) for _ in range(8)]
        for i, item in enumerate(groups):
            item.partition_path = "record_index"
            item.file_id = f"record-index-p%3D{i}-0000-0"
        mdt.get_file_slices.return_value = groups
        args = ("--depth", "deep")
        row = self.checks("record-index", *args)["record-index"]
        self.assertEqual(row["status"], "HEALTHY")
        self.assertEqual(row["evidence"]["data_partitions"], 8)
        self.assertEqual(row["evidence"]["ideal"], 2)
        row = invoke(self, health_check, "--path", "t", "--checks", "record-index", *args,
                     "--hoodie-conf", "hoodie.metadata.global.record.level.index.min.filegroup.count=10")[0]
        self.assertIn("hoodie.metadata.record.level.index.min.filegroup.count", row["evidence"]["reason"])

        groups[-1].file_id = "record-index-p%3D0-0001-0"
        row = self.checks("record-index", *args, "--hoodie-conf",
                          "hoodie.metadata.record.level.index.enable=false")["record-index"]
        self.assertEqual(row["status"], "UNHEALTHY")
        self.assertEqual(row["evidence"]["unhealthy_partitions"], 1)
        self.assertEqual(row["evidence"]["data_partition"], "p=0")
        self.assertEqual(row["evidence"]["file_groups"], 2)
        row = self.checks("record-index", *args, "--hoodie-conf",
                          "hoodie.metadata.partitioned.record.index.max.filegroup.count=2")["record-index"]
        self.assertEqual(row["status"], "HEALTHY")
        groups[0].file_id = "record-index-0000-0"
        self.assertEqual(self.checks("record-index", *args)["record-index"]["status"], "SKIPPED")

    def test_deep_listing_drift_and_shared_storage_listing(self):
        self.options["hoodie.table.metadata.partitions"] = "files"
        mdt = self.start_patch("health_context.open_table").return_value.get_timeline.return_value
        mdt.get_completed_deltacommits.return_value = [instant(1)]
        plan = self.start_patch("metadata_checks.open_table").return_value
        plan.get_timeline.return_value.get_latest_commit_timestamp.return_value = instant(1).timestamp
        plan.get_file_slices.return_value = []
        base = group(20)
        base.partition_path, base.log_file_names = "p", ["log"]
        self.table.get_file_slices.return_value = [base]
        rows = self.checks("mdt-sync,file-sizes", "--depth", "deep")
        self.assertEqual(rows["mdt-sync"]["evidence"]["differing_files"], 2)
        self.assertEqual(rows["mdt-sync"]["severity"], "error")
        self.table.get_file_slices.assert_called_once_with()

    def test_enabled_index_missing(self):
        row = self.checks("index-coverage", "--hoodie-conf",
                          "hoodie.metadata.index.column.stats.enable=true")["index-coverage"]
        self.assertEqual(row["evidence"]["missing"], ["column_stats"])


class TableErrors(unittest.TestCase):
    def test_missing_dependency(self):
        with patch.dict(sys.modules, {"hudi": None}):
            invoke(self, health_check, "--path", "t", error="CAPABILITY_NOT_AVAILABLE")

    def test_storage_errors_do_not_expose_paths(self):
        for message, code in [("not found", "TABLE_NOT_FOUND"),
                              ("Only support table version 6, 8, and 9. Found: 10", "UNSUPPORTED_TABLE_VERSION"),
                              ("access denied", "TABLE_NOT_READABLE")]:
            binding = SimpleNamespace(HudiCoreError=RuntimeError,
                                      HudiTable=Mock(side_effect=RuntimeError("secret " + message)))
            with patch.dict(sys.modules, {"hudi": binding}):
                error = invoke(self, health_check, "--path", "secret", error=code)
                self.assertNotIn("secret", str(error))
