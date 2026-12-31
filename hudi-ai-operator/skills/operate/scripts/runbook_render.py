# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0"]
# ///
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

# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
"""Print an ordered Spark SQL runbook for human review. Never connect to Spark or run SQL."""

from operation_cli import SERVICES, run
from operation_precheck import precheck

COLUMNS = ["step", "phase", "sql", "instruction"]


def procedure(plan):
    """Return fixed Spark procedure arguments, verification and recovery guidance."""
    action, instant = plan["action"], plan.get("instant")
    if action.startswith("schedule-"):
        service = action.removeprefix("schedule-")
        return (f"run_{service}", "op => 'schedule'", f"show_{service}",
                "Record the new REQUESTED instant if one was created. Inspect its scope before execution.",
                "Leave the plan pending. Review an explicit unschedule separately.")
    if action in SERVICES:
        return (f"run_{action}", f"op => 'execute', instants => '{instant}'", f"show_{action}",
                f"Verify {instant} completed. Compare the snapshot contents with the pre-operation snapshot.",
                "Inspect the target state before retrying. A completed rewrite has no direct inverse.")
    if action == "clean":
        return ("run_clean", f"clean_policy => 'KEEP_LATEST_COMMITS', retain_commits => {plan['retain_commits']}",
                "show_cleans", "Compare deletion counts and earliest retained commit with the reader window.",
                "Deleted files have no undo. Recover from an independent backup.")
    if action == "archive":
        args = ", ".join(f"{name} => {plan[name]}" for name in ("min_commits", "max_commits", "retain_commits"))
        # ArchiveExecutorUtils builds a fresh write config from the supplied options.
        beyond = str(plan.get("archive_beyond_savepoint", False)).lower()
        options = f"hoodie.write.table.version={plan['writer_version']},hoodie.archive.beyond.savepoint={beyond}"
        return ("archive_commits", f"{args}, options => '{options}'", "show_timeline",
                "Verify the remaining active history and test incremental reads from the oldest checkpoint.",
                "Stop archival and inspect archived history. Do not delete timeline files.")
    if action == "rollback":
        return ("rollback_to_instant", f"instant_time => '{instant}'", "show_rollbacks",
                f"Verify the rollback of {instant}, its absence from the active timeline and the surviving data.",
                "No undo. Recover removed data from backup or replay the original input.")
    if action == "restore":
        return ("rollback_to_savepoint", f"instant_time => '{instant}'", "show_timeline",
                f"Check restore to {instant}, row counts, metadata and removal of expected writes and rollback records.",
                "No undo. Recover later writes from an independent backup. Rebuild deleted metadata and indexes.")
    if action == "create-savepoint":
        return ("create_savepoint", f"commit_time => '{instant}'", "show_savepoints",
                f"Verify savepoint {instant} exists.",
                "If no longer needed, plan delete-savepoint separately with the owner's approval.")
    if action == "delete-savepoint":
        return ("delete_savepoint", f"instant_time => '{instant}'", "show_savepoints",
                f"Verify only savepoint {instant} was removed.",
                "Stop cleaning. Recreate the savepoint only if its files still exist.")
    if action == "repair-orphan-files":
        return ("repair_orphan_files", "dry_run => true", "show_timeline",
                "Match candidates against the timeline. Repairs require a separate human decision.",
                "Dry run only. No rollback needed.")
    raise ValueError("No procedure available.")


def render(plan):
    status, checks = precheck(plan)
    steps = []

    def step(phase, instruction, name=None, args=""):
        # The only interpolated strings are validated identifiers and requested times.
        sql = None
        if name:
            suffix = ", " + args if args else ""
            sql = f"CALL {name}(table => '{plan['table']}'{suffix})"
        steps.append([len(steps) + 1, phase, sql, instruction])

    step("inspect", "Verify the catalog location, type and version against the plan. Check for truncation.",
         "show_table_properties", "limit => 1000")
    step("inspect", "Compare all pending actions, ownership, locks and fresh heartbeats. Stop on any change.",
         "show_inflight_commits")
    if plan["action"] in ("rollback", "restore", "create-savepoint", "delete-savepoint", "archive"):
        step("inspect", "Compare the protected instants with the plan.", "show_savepoints")
        step("inspect", "Verify the target and later writes. Increase the limit if needed.", "show_timeline")
    if plan["action"] == "create-savepoint":
        step("inspect", "Check the latest cleaner retention boundary against the target write.", "show_cleans")
    if plan["action"] == "rollback":
        step("inspect", f"Check for cleans after {plan['instant']}. Check for truncation and verify that files "
             "needed for the previous snapshot still exist. Stop if uncertain.", "show_cleans")
    is_mor = plan.get("properties", {}).get("hoodie.table.type") == "MERGE_ON_READ"
    if plan["action"] == "clustering" or (plan["action"] == "compaction" and is_mor):
        step("inspect", f"Verify the time {plan['instant']}, count and state. Check file groups in the original plan.",
             "show_" + plan["action"])
    if plan.get("metadata_restore") == "delete":
        step("warning", "Restore can delete the whole metadata table before validating the savepoint. "
             "Confirm the rebuild plan and check indexes even if restore fails.")
    for name, state, detail in checks:
        if state != "PASS":
            step("stop", f"{state} ({name}): {detail}")
    if plan["action"] == "update-properties":
        step("stop", "Preview only. Review old and proposed values in operation_preview. "
             "This tool cannot write table properties.")
    elif status == "REVIEW":
        name, args, verify, expected, recovery = procedure(plan)
        settings = f"hoodie.write.table.version={plan['writer_version']}"
        if plan["action"] == "restore":
            settings += " and hoodie.archive.beyond.savepoint=false"
        step("inspect", f"Verify effective {settings} in the executing Spark session, including procedure overrides. "
             "Stop if unknown or different. Automatic upgrades can change the table before the action.")
        step("preview", "Run operation_preview.py on the same plan and check its full impact. "
             "File and archive lists are evidence, not SQL filters. Stop if the actual scope differs or is unknown.")
        step("confirm", "Review recovery first. Obtain explicit user confirmation for this exact table, "
             "action and scope. Stop on refusal, missing evidence or a change in state.")
        step("dry_run" if plan["action"] == "repair-orphan-files" else "action",
             "Run manually only after confirmation. Check the returned result before proceeding.", name, args)
        step("verify", expected + " Check for limited results.", verify)
        if plan["action"] in SERVICES:
            step("verify", "Compare output file groups with the plan and check total_errors. Check for truncation.",
                 "show_commit_files", f"instant_time => '{plan['instant']}', limit => 1000")
        step("recovery", recovery)
    return status, steps


if __name__ == "__main__":
    raise SystemExit(run("runbook_render", __doc__, COLUMNS, render))
