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
"""Preview the effects in a saved plan. No changes are applied or authorized."""

from operation_cli import FILE_ACTIONS, SERVICES, run
from operation_precheck import pending_kind, precheck

COLUMNS = ["kind", "target", "before", "after", "consequence"]

# Show values only for known table settings. Never echo arbitrary user properties.
PROPERTY_EFFECTS = {
    "hoodie.database.name": "Coordinate catalog and writer names. Stored rows keep their location.",
    "hoodie.table.name": "Use a supported rename and reconcile the catalog and writers.",
    "hoodie.table.version": "Use the upgrade or downgrade procedure. Check every reader and writer.",
    "hoodie.table.type": "Changing this setting cannot convert existing file slices.",
    "hoodie.table.recordkey.fields": "Existing records keep their keys. Plan a re-key and migration.",
    "hoodie.table.partition.fields": "Existing data keeps its partition paths. Plan a migration.",
    "hoodie.table.keygenerator.class": "Existing keys and paths will not be regenerated.",
    "hoodie.table.keygenerator.type": "Existing keys and paths will not be regenerated.",
    "hoodie.record.merge.mode": "Changing precedence does not replay previous merges.",
    "hoodie.record.merge.strategy.id": "Verify all readers and writers support the new merge strategy.",
    "hoodie.compaction.payload.class": "Check payload compatibility before merging existing log records.",
    "hoodie.table.ordering.fields": "Recheck merge ordering. Existing merges are not replayed.",
    "hoodie.table.precombine.field": "Recheck merge ordering. Existing merges are not replayed.",
    "hoodie.populate.meta.fields": "Existing files will not gain missing metadata.",
    "hoodie.table.base.file.format": "Existing base files keep their format.",
}


def property_changes(plan):
    properties = plan.get("properties", {})
    for key, value in plan["changes"].items():
        effect = PROPERTY_EFFECTS.get(key)
        old = properties.get(key)
        if old == value:
            note = "Unchanged."
        else:
            note = effect or "Check the change classification and reader/writer impact. Values withheld."
        if key not in properties:
            old = None
            note = "Current value not supplied or absent. " + note
        if not effect:
            old = "<redacted>" if old is not None else None
            value = "<redacted>"
        yield ["property", key, old, value, note]


def target_state(plan):
    instant = plan["instant"]
    pending = [r for r in plan.get("pending", []) if r["instant_time"] == instant]
    completed = instant in plan.get("commits", [])
    if plan["action"] in ("delete-savepoint", "create-savepoint", "restore"):
        if "savepoints" not in plan:
            return None
        if instant in plan["savepoints"]:
            return "protected"
        return "unprotected" if completed else None
    if pending:
        if len(pending) != 1 or completed:
            return None
        if plan["action"] in SERVICES and pending_kind(pending[0]) != plan["action"]:
            return None
        return pending[0]["state"]
    return "COMPLETED" if completed else None


def effects(plan):
    action, instant = plan["action"], plan.get("instant")
    if action == "update-properties":
        yield from property_changes(plan)
    elif action.startswith("schedule-"):
        yield ["plan", action.removeprefix("schedule-"), None, "REQUESTED",
               "Schedule only if eligible. Inspect the new plan before execution."]
    elif action in SERVICES:
        completed = "commit" if action == "compaction" else "replacecommit"
        yield ["instant", instant, target_state(plan), completed, "Execute only the named requested plan."]
    elif action == "create-savepoint":
        yield ["instant", instant, target_state(plan), "protected", "Pin the retained file versions for recovery."]
    elif action == "delete-savepoint":
        yield ["instant", instant, target_state(plan), "unprotected", "Cleaning can remove files after protection ends."]
    elif action == "rollback":
        yield ["instant", instant, target_state(plan), "rollback", "Discard the write. Check for rollback blocks on MOR."]
        for clean in plan.get("cleans", []):
            if clean > instant:
                yield ["clean", clean, "COMPLETED", None, "Check for deletion of files needed by the previous snapshot."]
    elif action == "restore":
        yield ["savepoint", instant, target_state(plan), "restore target", "Discard the writes in the restore plan."]
        yield ["metadata", ".hoodie/metadata", None, plan.get("metadata_restore"),
               "Deletion can precede savepoint validation. Plan to rebuild deleted indexes."]
        completed_writes = set(plan.get("commits", []))
        saved = set(plan.get("savepoints", []))
        for commit in plan.get("restore_instants", []):
            if commit in saved:
                continue
            yield ["instant", commit, "COMPLETED" if commit in completed_writes else None,
                   "rolled back", "Write will no longer be visible."]
        if "rollbacks" not in plan:
            yield ["unknown", None, None, None, "Inspect rollback records after the savepoint."]
        for rollback in plan.get("rollbacks", []):
            if rollback > instant:
                yield ["rollback", rollback, "active", "deleted", "Restore removes this rollback record."]
    elif action == "archive":
        if not plan.get("archive_instants"):
            yield ["unknown", None, None, None, "Supply the candidate instants from the archive plan."]
        for candidate in plan.get("archive_instants", []):
            yield ["instant", candidate, "active", "archive candidate", "Archival re-evaluates retention at run time."]
    elif action == "repair-orphan-files":
        yield ["plan", plan["table"], None, "dry run", "List candidates only. No files are moved."]

    if action in FILE_ACTIONS:
        if not plan.get("files"):
            yield ["unknown", None, None, None, "Affected files are unknown. Inspect the actual plan or write metadata."]
        if action in SERVICES:
            impact = "rewrite", "Old versions remain until cleaned."
        elif action == "clean":
            impact = "delete candidate", "Recheck the retention window. Deleted versions cannot be restored by Hudi."
        else:
            impact = "revert", "May delete files or append rollback blocks to logs."
        for path in plan.get("files", []):
            yield ["file", path, None, impact[0], impact[1]]


def preview(plan):
    status, checks = precheck(plan)
    rows = list(effects(plan))
    for name, state, detail in checks:
        if name in ("restore_scope", "rollback_clean") and state != "PASS":
            rows.append([state.lower(), name, None, None, detail])
    return status, rows


if __name__ == "__main__":
    raise SystemExit(run("operation_preview", __doc__, COLUMNS, preview))
