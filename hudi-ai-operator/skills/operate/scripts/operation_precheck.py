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
"""Check an operation against a saved Hudi snapshot. REVIEW still requires confirmation."""

from operation_cli import FILE_ACTIONS, SERVICES, run

COLUMNS = ["check", "status", "evidence"]
WRITE_ACTIONS = ("commit", "deltacommit", "replacecommit")


def heartbeat_check(plan):
    beats = plan.get("heartbeats")
    if beats is None:
        return "UNKNOWN", "Collect heartbeat timestamps."
    if not beats:
        return "PASS", "No heartbeat files reported. Verify job ownership separately."
    observed = plan.get("observed_at_ms")
    timeout = plan.get("heartbeat_timeout_ms")
    if observed is None or timeout is None:
        return "UNKNOWN", "Supply the observation time and writer heartbeat timeout."
    newest = max(beats, key=lambda row: row["last_updated_ms"])
    age = observed - newest["last_updated_ms"]
    if age < 0:
        return "UNKNOWN", "Heartbeat is newer than the observation. Check clock skew."
    if age <= timeout:
        return "BLOCKED", f"Recent heartbeat for {newest['instant']} ({age} ms old)."
    return "PASS", f"Newest heartbeat is {age} ms old. Expiry alone does not prove the writer stopped."


def pending_kind(row):
    # Timeline layout 1 also writes clustering plans as replacecommit.
    if row["action"] != "replacecommit":
        return row["action"]
    if "is_clustering" in row:
        return "clustering" if row["is_clustering"] else "replacecommit"
    return None


def pending_check(plan):
    """Allow only the exact requested service plan or an explicitly abandoned write."""
    action, target = plan["action"], plan.get("instant")
    pending = plan.get("pending")
    if pending is None:
        return "UNKNOWN", "Get all requested and inflight actions with show_inflight_commits."
    if not pending:
        if action == "rollback" and plan.get("target_abandoned"):
            return "BLOCKED", "Expected an abandoned pending write. Refresh the target state."
        if action in SERVICES:
            if not plan.get("complete"):
                return "UNKNOWN", "Confirm whether the requested plan is still pending."
            return "BLOCKED", "No pending plan at the requested instant."
        return "PASS", "No pending instants reported."
    if len(pending) == 1 and pending[0]["instant_time"] == target:
        row = pending[0]
        if target in plan.get("commits", []):
            return "BLOCKED", "The target is both pending and completed. Refresh the timeline."
        kind = pending_kind(row)
        if kind is None:
            return "UNKNOWN", "Check show_clustering to distinguish clustering from a replacement write."
        if action in SERVICES and kind == action and row["state"] == "REQUESTED":
            return "PASS", f"Only the requested {action} plan at {target} is pending."
        if action == "rollback" and kind in WRITE_ACTIONS:
            if plan.get("target_abandoned") is True:
                return "PASS", f"Owner confirmed the pending write at {target} was abandoned."
            return "UNKNOWN", "Confirm the owner abandoned the targeted write."
    row = pending[0]
    return "BLOCKED", (f"Inspect {len(pending)} pending action(s) before proceeding. "
                       f"First: {row['action']} {row['instant_time']} {row['state']}.")


def archive_prefix(plan, active, selected, protected=()):
    """Other retention constraints may shorten this prefix, but cannot create holes."""
    if not selected:
        return True
    if len(active) <= plan["max_commits"] or len(active) - len(selected) < plan["min_commits"]:
        return False
    last = max(selected)
    return all(t in selected or t in protected or t > last for t in active)


def archive_scope(plan):
    required = ("commits", "cleans", "rollbacks", "savepoints", "min_commits", "max_commits")
    if not plan.get("archive_instants") or any(k not in plan for k in required):
        return "UNKNOWN", "Supply candidates, active writes, cleans, rollbacks, savepoints and retention."
    targets, saved = set(plan["archive_instants"]), set(plan["savepoints"])
    writes = targets.intersection(plan["commits"])
    cleans = targets.intersection(plan["cleans"])
    rollbacks = targets.intersection(plan["rollbacks"])
    if targets != writes | cleans | rollbacks or len(targets) != len(writes) + len(cleans) + len(rollbacks):
        return "BLOCKED", "Match each archive candidate to exactly one completed active action."
    if writes & saved:
        return "BLOCKED", "Exclude savepointed commits from archival."
    if writes and saved and max(writes) > min(saved):
        if "archive_beyond_savepoint" not in plan:
            return "UNKNOWN", "Check hoodie.archive.beyond.savepoint."
        if not plan["archive_beyond_savepoint"]:
            return "BLOCKED", "Stop before the earliest savepoint."
    if not archive_prefix(plan, plan["commits"], writes, saved):
        return "BLOCKED", "Archive the oldest eligible writes within the retention window."
    if plan.get("properties", {}).get("hoodie.table.version") == "6":
        # TimelineArchiverV1 considers each service history separately.
        if not (archive_prefix(plan, plan["cleans"], cleans) and archive_prefix(plan, plan["rollbacks"], rollbacks)):
            return "BLOCKED", "Check retention separately for clean and rollback history."
    else:
        # TimelineArchiverV2 couples service history to the last archived write.
        if not writes:
            return "BLOCKED", "Archiving service records requires an eligible write."
        last = max(writes)
        for kind in ("cleans", "rollbacks"):
            if any((t < last) != (t in targets) for t in plan[kind]):
                return "BLOCKED", "Include exactly the cleans and rollbacks before the last archived write."
    return "PASS", f"{len(targets)} candidates. Recheck with the same retention before archival."


def restore_scope(plan):
    target = plan["instant"]
    scope = set(plan.get("restore_instants", []))
    commits = plan.get("commits", [])
    saved = plan.get("savepoints", [])
    if target in scope:
        return "BLOCKED", f"The restore target {target} cannot itself be rolled back."
    if "commits" in plan and not scope.issubset(commits):
        return "BLOCKED", "The restore scope contains a write outside the completed active timeline."

    # Hudi plans and executes in one call. A requested-time gap warrants investigation,
    # not adding that write to the rollback list (completion order and MOR compactions differ).
    missing = [t for t in commits if t > target and t not in scope]
    protected = [t for t in saved if t != target and (t in scope or t > target)]
    findings = []
    if missing:
        findings.append(f"Later requests missing from restore_instants: {', '.join(missing)}. "
                        "Check completion order and MOR compactions before restoring.")
    if protected:
        findings.append(f"Check savepoints {', '.join(protected)} against Hudi restore order. "
                        "If Hudi would roll one back, complete a separate owner-approved delete-savepoint first. "
                        "Omitting it from restore_instants cannot prevent a partial restore.")
    if findings:
        return ("BLOCKED" if scope.intersection(protected) else "UNKNOWN"), " ".join(findings)
    if not scope or "commits" not in plan or "savepoints" not in plan:
        return "UNKNOWN", "Supply the exact affected writes and savepoints from Hudi restore planning."
    return "PASS", "No unexplained later writes or protected targets."


def rollback_clean_check(plan):
    # KEEP_LATEST_FILE_VERSIONS can remove entire file groups replaced by an overwrite.
    if plan.get("prior_files_intact") is False:
        return "BLOCKED", "Files needed to recover the previous snapshot are missing."
    if "cleans" not in plan:
        return "UNKNOWN", "Supply completed clean history from show_cleans."
    later = [t for t in plan["cleans"] if t > plan["instant"]]
    if later:
        status = "PASS" if plan.get("prior_files_intact") else "UNKNOWN"
        return status, (f"Later cleans: {', '.join(later)}. Verify that the previous snapshot's files, "
                        "including replaced file groups, still exist before rolling back.")
    return "PASS", "No later cleans reported."


def precheck(plan):
    rows = []

    def check(name, condition, detail):
        state = "UNKNOWN" if condition is None else "PASS" if condition else "BLOCKED"
        rows.append([name, state, detail])

    def verify(field, expected, detail):
        value = plan.get(field)
        check(field, None if value is None else value == expected, detail)

    action, instant = plan["action"], plan.get("instant")
    props = plan.get("properties", {})
    version = props.get("hoodie.table.version")
    table_type = props.get("hoodie.table.type")
    writer_version = plan.get("writer_version")
    check("table_name", True if props.get("hoodie.table.name") else None,
          "Match the stored table name and verify the catalog location.")
    check("table_version", None if not version else version in ("6", "8", "9", "10"),
          f"Stored version {version or 'unknown'}. Supported versions are 6, 8, 9 and 10.")
    check("writer_version", None if not version or not writer_version else version == str(writer_version),
          f"Effective write version {writer_version or 'unknown'}. Resolve any upgrade separately.")
    allowed = ("MERGE_ON_READ",) if action in ("compaction", "schedule-compaction") else (
        "COPY_ON_WRITE", "MERGE_ON_READ")
    check("table_type", None if not table_type else table_type in allowed,
          f"Stored type {table_type or 'unknown'}. Expected {' or '.join(allowed)}.")
    check("snapshot", plan.get("complete") or None, "Verify all supplied evidence is complete and current.")
    verify("writers_stopped", True, "Confirm all writers and table services have stopped.")
    verify("lock_held", False, "Verify no lock is held. A clean audit alone is insufficient.")
    rows.append(["heartbeat", *heartbeat_check(plan)])
    rows.append(["pending", *pending_check(plan)])

    if action in FILE_ACTIONS:
        files = plan.get("files", [])
        check("files", True if files else None,
              f"{len(files)} affected files reported." if files else "Identify every affected file before proceeding.")
    saved = plan.get("savepoints")
    if action in ("rollback", "restore", "create-savepoint", "delete-savepoint"):
        needs_saved = action in ("restore", "delete-savepoint")
        check("savepoint", None if saved is None else (instant in saved) == needs_saved,
              f"{instant} must {'already' if needs_saved else 'not'} be a savepoint.")
    if action in ("rollback", "restore", "create-savepoint"):
        commits = plan.get("commits")
        if commits is None:
            check("target", None, "Supply the completed writes on the active timeline.")
        elif action == "rollback":
            pending_target = any(r["instant_time"] == instant for r in plan.get("pending", []))
            latest = max(commits, default="")
            valid = instant > latest if pending_target else instant == latest
            check("target", valid, f"Roll back only the latest write. Last completed write: {latest or 'none'}.")
            if not pending_target:
                rows.append(["rollback_clean", *rollback_clean_check(plan)])
        else:
            check("target", instant in commits, f"{instant} must be a completed write on the active timeline.")
    if action == "create-savepoint":
        earliest = plan.get("earliest_commit_to_retain")
        check("cleaner_window", instant >= earliest if earliest else None,
              f"Target {instant} must be within the retained window starting at {earliest or 'unknown'}.")
    if action == "restore":
        verify("archive_beyond_savepoint", False, "Verify hoodie.archive.beyond.savepoint is false.")
        check("rollback_history", True if "rollbacks" in plan else None,
              "Include active rollback records. Restore removes those requested after the savepoint.")
        rows.append(["restore_scope", *restore_scope(plan)])
        metadata = plan.get("metadata_restore")
        check("metadata_restore", True if metadata else None,
              f"Metadata impact: {metadata or 'unknown'}. Check for deletion before savepoint validation.")
    if action == "delete-savepoint":
        verify("savepoint_released", True, "Confirm the owner no longer needs this recovery point.")
    if action in ("clean", "archive", "rollback", "restore", "create-savepoint"):
        verify("readers_safe", True, "Verify reader, cleaner and recovery windows before proceeding.")
    retain = plan.get("retain_commits")
    if action in ("clean", "archive"):
        check("retention", bool(retain) or None, f"Cleaner retention: {retain or 'unknown'} commits.")
    if action == "archive":
        low, high = plan.get("min_commits"), plan.get("max_commits")
        check("archive_window", None if not all((retain, low, high)) else retain < low < high,
              "Require retain_commits < min_commits < max_commits.")
        rows.append(["archive_scope", *archive_scope(plan)])

    states = {state for _, state, _ in rows}
    if "BLOCKED" in states:
        return "BLOCKED", rows
    if "UNKNOWN" in states:
        return "UNKNOWN", rows
    return ("PREVIEW_ONLY" if action == "update-properties" else "REVIEW"), rows


if __name__ == "__main__":
    raise SystemExit(run("operation_precheck", __doc__, COLUMNS, precheck))
