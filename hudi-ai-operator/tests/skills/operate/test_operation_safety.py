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

"""Offline tests of the public tools and their common safety boundary."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[3] / "skills/operate/scripts"
FIRST = "20261201090000000"
LAST = "20261202090000000"
PRECHECK = "operation_precheck"
PREVIEW = "operation_preview"
RUNBOOK = "runbook_render"


def plan(action="create-savepoint", **overrides):
    evidence = {
        "table": "sales.orders", "action": action, "complete": True,
        "properties": {"hoodie.table.version": "9", "hoodie.table.type": "MERGE_ON_READ",
                       "hoodie.table.name": "orders", "hoodie.database.name": "sales"},
        "writer_version": 9, "writers_stopped": True, "lock_held": False,
        "pending": [], "heartbeats": [], "commits": [FIRST, LAST], "savepoints": [],
        "readers_safe": True,
    }
    if action in ("compaction", "clustering", "rollback", "clean", "restore"):
        evidence["files"] = ["region=cn/file1.parquet", "region=us/file2.parquet"]
    if action in ("compaction", "clustering"):
        evidence.update(instant=LAST, commits=[FIRST],
                        pending=[{"instant_time": LAST, "action": action, "state": "REQUESTED"}])
    if action in ("rollback", "create-savepoint", "delete-savepoint", "restore"):
        evidence["instant"] = FIRST if action == "restore" else LAST
    if action in ("restore", "delete-savepoint"):
        evidence["savepoints"] = [evidence["instant"]]
    if action == "rollback":
        evidence["cleans"] = []
    if action == "restore":
        evidence.update(archive_beyond_savepoint=False, restore_instants=[LAST], metadata_restore="retain",
                        rollbacks=[])
    if action == "create-savepoint":
        evidence["earliest_commit_to_retain"] = FIRST
    if action == "delete-savepoint":
        evidence["savepoint_released"] = True
    if action in ("archive", "clean"):
        evidence["retain_commits"] = 10
    if action == "archive":
        evidence.update(min_commits=20, max_commits=30, archive_instants=[FIRST], cleans=[], rollbacks=[],
                        commits=[FIRST, LAST] + [f"202612021000{i:02d}000" for i in range(30)])
    return {**evidence, **overrides}


class TestSafety(unittest.TestCase):
    def invoke(self, script, plan_data, *args, error=None):
        data = json.dumps(plan_data) if isinstance(plan_data, dict) else plan_data
        result = subprocess.run([sys.executable, "-B", str(SCRIPTS / f"{script}.py"), "--plan", "-", *args],
                                input=data, capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, int(error is not None), (result.stdout, result.stderr))
        payload = json.loads(result.stdout)
        self.assertEqual(payload["command"], script)
        if error:
            self.assertEqual(payload["error"]["code"], error)
            self.assertTrue(payload["error"]["message"] and payload["error"]["remedy"])
            self.assertNotIn("rows", payload)
        else:
            self.assertEqual(payload["engine"], "python")
            props = plan_data.get("properties", {})
            self.assertEqual(payload["table"], {"path": None, "name": plan_data["table"],
                                                "version": props.get("hoodie.table.version"),
                                                "type": props.get("hoodie.table.type")})
            self.assertEqual(payload["action"], plan_data["action"])
            self.assertFalse(payload["truncated"])
            self.assertEqual(payload["total_rows"], payload["row_count"])
            self.assertEqual(payload["row_count"], len(payload["rows"]))
            for row in payload["rows"]:
                self.assertEqual(len(row), len(payload["columns"]))
        return payload

    def assert_stops(self, evidence, status):
        book = self.invoke(RUNBOOK, evidence)
        self.assertEqual(book["status"], status, book)
        self.assertIn("stop", [r[1] for r in book["rows"]])
        for _, phase, sql, _ in book["rows"]:
            self.assertIn(phase, ("inspect", "warning", "stop"))
            if sql:
                self.assertEqual(phase, "inspect")
                self.assertTrue(sql.startswith("CALL show_"))

    def test_missing_is_distinct_from_empty(self):
        for key in ("properties", "pending", "heartbeats", "writers_stopped", "lock_held", "complete",
                    "commits", "savepoints", "readers_safe", "writer_version"):
            with self.subTest(key=key):
                evidence = plan()
                del evidence[key]
                self.assert_stops(evidence, "UNKNOWN")
        self.assert_stops(plan(complete=False), "UNKNOWN")
        self.assertEqual(self.invoke(PRECHECK, plan())["status"], "REVIEW")

    def test_version_type_and_concurrent_writers(self):
        self.assert_stops(plan(properties={"hoodie.table.version": "11"}, writer_version=11), "BLOCKED")
        self.assert_stops(plan(writer_version=10), "BLOCKED")
        for key in ("lock_held", "writers_stopped"):
            self.assert_stops(plan(**{key: key == "lock_held"}), "BLOCKED")
        for action in ("compaction", "schedule-compaction"):
            evidence = plan(action)
            evidence["properties"]["hoodie.table.type"] = "COPY_ON_WRITE"
            self.assert_stops(evidence, "BLOCKED")
            self.assertNotIn("show_compaction", json.dumps(self.invoke(RUNBOOK, evidence)))

    def test_heartbeat_expiry_boundary_and_skew(self):
        beat = {"instant": LAST, "last_updated_ms": 9000}
        evidence = plan(heartbeats=[beat], observed_at_ms=10000)
        self.assert_stops(evidence, "UNKNOWN")
        evidence["heartbeat_timeout_ms"] = 1000
        self.assert_stops(evidence, "BLOCKED")
        beat["last_updated_ms"] = 10001
        self.assert_stops(evidence, "UNKNOWN")
        beat["last_updated_ms"] = 8999
        self.assertEqual(self.invoke(PRECHECK, evidence)["status"], "REVIEW")
        del evidence["writers_stopped"]
        self.assert_stops(evidence, "UNKNOWN")

    def test_only_the_exact_requested_service_is_exempt(self):
        for action in ("clustering", "compaction"):
            evidence = plan(action)
            book = self.invoke(RUNBOOK, evidence)
            sql = next(r[2] for r in book["rows"] if r[1] == "action")
            self.assertEqual(sql, f"CALL run_{action}(table => 'sales.orders', op => 'execute', instants => '{LAST}')")
            self.assertIn(f"CALL show_commit_files(table => 'sales.orders', instant_time => '{LAST}', limit => 1000)",
                          [r[2] for r in book["rows"] if r[1] == "verify"])
            self.assert_stops({**evidence, "instant": FIRST}, "BLOCKED")
            self.assert_stops({**evidence, "pending": []}, "BLOCKED")
            self.assert_stops({**evidence, "commits": [FIRST, LAST]}, "BLOCKED")
            evidence["pending"][0]["state"] = "INFLIGHT"
            self.assert_stops(evidence, "BLOCKED")
        self.assert_stops(plan("clean", pending=[{"instant_time": LAST, "action": "rollback",
                                                  "state": "REQUESTED"}]), "BLOCKED")

    def test_rollback_checks_target_owner_and_savepoints(self):
        self.assert_stops(plan("rollback", readers_safe=False), "BLOCKED")
        missing = plan("rollback")
        del missing["readers_safe"]
        self.assert_stops(missing, "UNKNOWN")
        self.assert_stops(plan("rollback", target_abandoned=True), "BLOCKED")
        self.assert_stops(plan("rollback", instant=FIRST), "BLOCKED")
        self.assert_stops(plan("rollback", savepoints=[LAST]), "BLOCKED")
        pending = [{"action": "deltacommit", "state": "INFLIGHT", "instant_time": LAST}]
        evidence = plan("rollback", pending=pending, commits=[FIRST])
        del evidence["cleans"]  # An abandoned pending write never replaced the previous snapshot.
        self.assert_stops(evidence, "UNKNOWN")
        evidence["target_abandoned"] = True
        self.assertEqual(self.invoke(PRECHECK, evidence)["status"], "REVIEW")
        pending.append({"action": "clean", "state": "INFLIGHT", "instant_time": FIRST})
        self.assert_stops(evidence, "BLOCKED")

    def test_completed_rollback_needs_clean_history(self):
        evidence = plan("rollback")
        del evidence["cleans"]
        self.assert_stops(evidence, "UNKNOWN")
        self.assert_stops({**evidence, "prior_files_intact": True}, "UNKNOWN")
        for cleans in ([], [FIRST]):
            book = self.invoke(RUNBOOK, plan("rollback", cleans=cleans))
            self.assertEqual(book["status"], "REVIEW")
            self.assertIn("CALL show_cleans(table => 'sales.orders')",
                          [r[2] for r in book["rows"] if r[1] == "inspect"])

    def test_clean_after_overwrite_requires_evidence_of_previous_files(self):
        later = "20261203090000000"
        evidence = plan("rollback", cleans=[later, FIRST], readers_safe=True)
        evidence["properties"]["hoodie.table.type"] = "COPY_ON_WRITE"
        self.assert_stops(evidence, "UNKNOWN")
        self.assertIn("CALL show_cleans(table => 'sales.orders')",
                      [r[2] for r in self.invoke(RUNBOOK, evidence)["rows"] if r[1] == "inspect"])
        for script in (PRECHECK, PREVIEW, RUNBOOK):
            result = self.invoke(script, evidence)
            self.assertEqual(result["status"], "UNKNOWN")
            self.assertIn(later, json.dumps(result["rows"]))
        self.assert_stops({**evidence, "prior_files_intact": False}, "BLOCKED")
        verified = {**evidence, "prior_files_intact": True}
        self.assertEqual(self.invoke(RUNBOOK, verified)["status"], "REVIEW")
        self.assertIn(later, json.dumps(self.invoke(PREVIEW, verified)["rows"]))

    def test_legacy_replacecommit_requires_classification(self):
        row = {"action": "replacecommit", "state": "INFLIGHT", "instant_time": LAST}
        evidence = plan("rollback", writer_version=6, pending=[row], commits=[FIRST], target_abandoned=True)
        evidence["properties"]["hoodie.table.version"] = "6"
        self.assert_stops(evidence, "UNKNOWN")
        row["is_clustering"] = True
        self.assert_stops(evidence, "BLOCKED")
        row["is_clustering"] = False
        self.assertEqual(self.invoke(PRECHECK, evidence)["status"], "REVIEW")

    def test_restore_and_retention_guards(self):
        self.assert_stops(plan("restore", archive_beyond_savepoint=True), "BLOCKED")
        self.assert_stops(plan("restore", savepoints=[]), "BLOCKED")
        self.assert_stops(plan("restore", savepoints=[FIRST, LAST]), "BLOCKED")
        self.assert_stops(plan("clean", readers_safe=False), "BLOCKED")
        self.assert_stops(plan("create-savepoint", commits=[]), "BLOCKED")
        self.assert_stops(plan("delete-savepoint", savepoint_released=False), "BLOCKED")
        self.assert_stops(plan("archive", min_commits=10), "BLOCKED")
        self.assert_stops(plan("archive", savepoints=[FIRST]), "BLOCKED")

    def test_archive_beyond_savepoint(self):
        self.assert_stops(plan("archive", commits=[FIRST, LAST]), "BLOCKED")
        evidence = plan("archive", savepoints=[FIRST], archive_instants=[LAST])
        self.assert_stops(evidence, "UNKNOWN")
        self.assert_stops({**evidence, "archive_beyond_savepoint": False}, "BLOCKED")
        shown = self.invoke(PREVIEW, {**evidence, "archive_beyond_savepoint": True})
        self.assertEqual(shown["status"], "REVIEW")
        self.assertEqual(shown["rows"][0][:2], ["instant", LAST])
        book = self.invoke(RUNBOOK, {**evidence, "archive_beyond_savepoint": True})
        sql = next(r[2] for r in book["rows"] if r[1] == "action")
        self.assertIn("hoodie.archive.beyond.savepoint=true", sql)
        self.assertIn("hoodie.write.table.version=9", sql)

    def test_archive_requires_oldest_eligible_writes(self):
        for version in (6, 9):
            evidence = plan("archive", writer_version=version)
            evidence["properties"]["hoodie.table.version"] = str(version)
            self.assert_stops({**evidence, "archive_instants": evidence["commits"][-1:]}, "BLOCKED")
            self.assert_stops({**evidence, "archive_instants": [FIRST, evidence["commits"][2]]}, "BLOCKED")
            self.assert_stops({**evidence, "archive_instants": evidence["commits"][:13]}, "BLOCKED")
            del evidence["commits"]
            self.assert_stops(evidence, "UNKNOWN")

    def test_archive_service_records_depend_on_layout(self):
        earlier, later = "20261130090000000", "20261203090000000"
        evidence = plan("archive", cleans=[earlier, later])
        self.assert_stops(evidence, "BLOCKED")
        self.assert_stops({**evidence, "archive_instants": [earlier, FIRST, later]}, "BLOCKED")
        evidence["archive_instants"] = [earlier, FIRST]
        self.assertEqual(self.invoke(PRECHECK, evidence)["status"], "REVIEW")
        del evidence["rollbacks"]
        self.assert_stops(evidence, "UNKNOWN")
        legacy = plan("archive", writer_version=6, commits=[], rollbacks=plan("archive")["commits"])
        legacy["properties"]["hoodie.table.version"] = "6"
        self.assertEqual(self.invoke(PRECHECK, legacy)["status"], "REVIEW")
        self.assert_stops({**legacy, "archive_instants": [LAST]}, "BLOCKED")

    def test_runbook_rechecks_effective_writer_settings_before_confirmation(self):
        for action in ("rollback", "restore", "compaction", "clean"):
            rows = self.invoke(RUNBOOK, plan(action))["rows"]
            confirm = next(i for i, row in enumerate(rows) if row[1] == "confirm")
            checks = [row[3] for row in rows[:confirm] if row[1] == "inspect" and row[2] is None]
            self.assertIn("hoodie.write.table.version=9", " ".join(checks))
            if action == "restore":
                self.assertIn("hoodie.archive.beyond.savepoint=false", " ".join(checks))

    def test_preview_restore_scope(self):
        later = "20261203090000000"
        evidence = plan("restore", rollbacks=["20261130090000000", later])
        preview = self.invoke(PREVIEW, evidence)
        self.assertEqual([r[1] for r in preview["rows"] if r[0] == "instant"], [LAST])
        self.assertEqual([r[1:4] for r in preview["rows"] if r[0] == "rollback"], [[later, "active", "deleted"]])
        self.assertEqual([r[1] for r in preview["rows"] if r[0] == "file"], evidence["files"])
        self.assertEqual(preview["rows"][0][:2], ["savepoint", FIRST])

    def test_restore_flags_omitted_writes_without_inventing_rollback_targets(self):
        later = "20261203090000000"
        evidence = plan("restore", commits=[later, FIRST, LAST], restore_instants=[LAST])
        self.assert_stops(evidence, "UNKNOWN")
        for script in (PRECHECK, PREVIEW, RUNBOOK):
            result = self.invoke(script, evidence)
            self.assertEqual(result["status"], "UNKNOWN")
            self.assertIn(later, json.dumps(result["rows"]))
        preview = self.invoke(PREVIEW, evidence)
        self.assertEqual([r[1] for r in preview["rows"] if r[0] == "instant"], [LAST])
        self.assertEqual(self.invoke(RUNBOOK, {**evidence, "restore_instants": [later, LAST]})["status"], "REVIEW")

    def test_restore_cannot_bypass_a_later_savepoint_by_omitting_it(self):
        protected, later = "20261203090000000", "20261204090000000"
        for targets, expected in (([later, protected, LAST], "BLOCKED"), ([later, LAST], "UNKNOWN"), ([LAST], "UNKNOWN")):
            evidence = plan("restore", commits=[FIRST, LAST, protected, later],
                            savepoints=[FIRST, protected], restore_instants=targets)
            self.assert_stops(evidence, expected)
            for script in (PRECHECK, PREVIEW, RUNBOOK):
                result = self.invoke(script, evidence)
                self.assertEqual(result["status"], expected)
                message = json.dumps(result["rows"])
                self.assertIn(protected, message)
                self.assertIn("delete-savepoint", message)
                if later not in targets:
                    self.assertIn(later, message)

    def test_restore_needs_actual_rollback_set_and_metadata_impact(self):
        # An earlier request can have completed after the savepoint.
        evidence = plan("restore", instant=LAST, savepoints=[LAST], restore_instants=[FIRST],
                        metadata_restore="delete")
        evidence["properties"]["hoodie.table.type"] = "COPY_ON_WRITE"
        preview = self.invoke(PREVIEW, evidence)
        self.assertEqual([r[1] for r in preview["rows"] if r[0] == "instant"], [FIRST])
        self.assertEqual(preview["rows"][1][3], "delete")
        self.assertIn("warning", [r[1] for r in self.invoke(RUNBOOK, evidence)["rows"]])
        self.assert_stops({**evidence, "restore_instants": [LAST]}, "BLOCKED")
        for field in ("restore_instants", "metadata_restore", "rollbacks"):
            incomplete = evidence.copy()
            del incomplete[field]
            self.assert_stops(incomplete, "UNKNOWN")

    def test_savepoint_cleaner_boundary(self):
        self.assert_stops(plan(instant=FIRST, earliest_commit_to_retain=LAST), "BLOCKED")
        evidence = plan(instant=FIRST, earliest_commit_to_retain=FIRST)
        book = self.invoke(RUNBOOK, evidence)
        self.assertEqual(book["status"], "REVIEW")
        self.assertIn("CALL show_cleans(table => 'sales.orders')", [r[2] for r in book["rows"]])
        del evidence["earliest_commit_to_retain"]
        self.assert_stops(evidence, "UNKNOWN")

    def test_preview_before_uses_observed_state(self):
        evidence = plan("compaction")
        evidence["pending"][0]["state"] = "INFLIGHT"
        self.assertEqual(self.invoke(PREVIEW, evidence)["rows"][0][2], "INFLIGHT")
        del evidence["pending"]
        self.assertIsNone(self.invoke(PREVIEW, evidence)["rows"][0][2])
        row = self.invoke(PREVIEW, plan("delete-savepoint", savepoints=[]))["rows"][0]
        self.assertEqual(row[2], "unprotected")

    def test_incomplete_file_scope_is_never_rendered_as_an_empty_change(self):
        for action in ("compaction", "clustering", "restore", "clean", "rollback"):
            evidence = plan(action, files=[])
            self.assert_stops(evidence, "UNKNOWN")
            self.assertIn("unknown", [r[0] for r in self.invoke(PREVIEW, evidence)["rows"]])
        self.assert_stops(plan("archive", archive_instants=[]), "UNKNOWN")

    def test_properties_are_preview_only(self):
        evidence = plan("update-properties", changes={"hoodie.database.name": "archive",
                                                      "hoodie.custom.token": "new-secret"})
        evidence["properties"]["hoodie.custom.token"] = "old-secret"
        preview = self.invoke(PREVIEW, evidence)
        self.assertEqual(preview["rows"][0][1:4], ["hoodie.database.name", "sales", "archive"])
        self.assertIn("catalog", preview["rows"][0][4])
        self.assertNotIn("secret", json.dumps(preview))
        self.assertEqual(preview["status"], "PREVIEW_ONLY")
        self.assert_stops(evidence, "PREVIEW_ONLY")

    def test_ordered_runbook_and_procedure_arguments(self):
        actions = {
            "schedule-compaction": ("run_compaction", "op => 'schedule'"),
            "schedule-clustering": ("run_clustering", "op => 'schedule'"),
            "clean": ("run_clean", "retain_commits => 10"),
            "archive": ("archive_commits", "min_commits => 20, max_commits => 30, retain_commits => 10"),
            "rollback": ("rollback_to_instant", f"instant_time => '{LAST}'"),
            "restore": ("rollback_to_savepoint", f"instant_time => '{FIRST}'"),
            "create-savepoint": ("create_savepoint", f"commit_time => '{LAST}'"),
            "delete-savepoint": ("delete_savepoint", f"instant_time => '{LAST}'"),
            "repair-orphan-files": ("repair_orphan_files", "dry_run => true"),
        }
        for action, (procedure, args) in actions.items():
            with self.subTest(action=action):
                rows = self.invoke(RUNBOOK, plan(action))["rows"]
                self.assertEqual([r[0] for r in rows], list(range(1, len(rows) + 1)))
                phase = "dry_run" if action == "repair-orphan-files" else "action"
                self.assertEqual([r[1] for r in rows[-5:]], ["preview", "confirm", phase, "verify", "recovery"])
                self.assertTrue(rows[-3][2].startswith(f"CALL {procedure}(table => 'sales.orders', "))
                self.assertIn(args, rows[-3][2])
                self.assertTrue(rows[-2][2].startswith("CALL show_"))
                self.assertTrue(rows[-1][3])

    def test_reject_ambiguous_unsafe_or_malformed_evidence(self):
        for data in (plan(table="t'); DROP TABLE users; --"), plan(instant="001,002"), plan(action="sql"),
                     plan(table="other.orders"), plan(table="sales.other"), plan(table="orders"),
                     plan("update-properties", changes={}),
                     plan("schedule-compaction", files=["ignored"]), plan("clean", min_commits=123),
                     plan(lock_held=0), plan(heartbeats=[{"instant": LAST, "last_updated_ms": True}]),
                     plan(pending=[{"state": "COMPLETED"}]), plan("clean", files=["../secret"]),
                     plan("clean", instant=LAST), plan("clean", files=["region=us/*"]),
                     plan("rollback", prior_files_intact="true"), plan("rollback", cleans=["invalid"]),
                     plan("clean", cleans=[]), plan("restore", prior_files_intact=True),
                     '{"table":"first","table":"second"}'):
            self.invoke(RUNBOOK, data, error="INVALID_ARGUMENT")
        for script in (PRECHECK, PREVIEW, RUNBOOK):
            self.invoke(script, "{", error="INPUT_ERROR")
            self.invoke(script, plan(format="iceberg"), error="CAPABILITY_NOT_AVAILABLE")

    def test_live_mode_and_captured_evidence_do_not_mix(self):
        evidence = plan()
        self.invoke(PRECHECK, evidence, "--path", "/other", error="INVALID_ARGUMENT")
        del evidence["properties"]
        with tempfile.TemporaryDirectory() as root:
            self.invoke(PRECHECK, evidence, "--path", str(Path(root) / "missing"), error="TABLE_NOT_FOUND")
        secret = "s3://user:secret@bucket/orders"
        error = self.invoke(PRECHECK, evidence, "--path", secret, error="INVALID_ARGUMENT")
        self.assertNotIn("secret", json.dumps(error))

    def test_read_only_file_input(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "input.json"
            before = json.dumps(plan("rollback"))
            path.write_text(before, encoding="utf-8")
            for script in (PRECHECK, PREVIEW, RUNBOOK):
                cmd = [sys.executable, "-B", str(SCRIPTS / f"{script}.py"), "--plan", str(path)]
                result = subprocess.run(cmd, cwd=folder, capture_output=True, check=True)
                self.assertEqual(json.loads(result.stdout)["status"], "REVIEW")
            self.assertEqual(path.read_text(encoding="utf-8"), before)
            self.assertEqual(list(Path(folder).iterdir()), [path])


if __name__ == "__main__":
    unittest.main()
