#!/usr/bin/env python3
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

# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0"]
# ///
"""List rollbacks with the instant each rolled back, files deleted and time taken, or show the
files of one rollback.

Without --instant: one row per instant rolled back, newest rollback first. With --instant: one
row per file the rollback deleted (or, while it is pending, plans to delete). Replaces the
hudi-cli commands show rollbacks and show rollback.

Before table version 8 a rollback can take back blocks of a log file and keep the file; --instant
warns with the number of those files.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lakehouse_tool as lt  # noqa: E402
import service_instants as si  # noqa: E402

COMMAND = "rollbacks_show"
LIST_COLUMNS = ["instant", "state", "completion_time", "timeline", "rolled_back_instant",
                "files_deleted", "time_taken_ms", "partitions"]
FILE_COLUMNS = ["instant", "rolled_back_instant", "partition", "file", "succeeded"]
ACTIONS = ("rollback",)


def parser():
    p = lt.Parser(prog=COMMAND + ".py", description=__doc__.splitlines()[0])
    p.add_path()
    p.add_argument("--instant", type=lt.instant_time,
                   help="Show the files of the rollback requested at this time.")
    si.add_listing_args(p)
    return p


def _plan(timeline, entry):
    for candidate in (entry.instant, entry.in_state("requested")):
        if candidate is not None:
            plan = si.metadata(timeline, candidate)
            if plan is not None:
                return plan
    return None


def _planned_instant(plan):
    target = plan.get("instantToRollback") if plan else None
    return target.get("commitTime") if isinstance(target, dict) else None


def list_rows(timeline, args):
    found = si.select(si.entries(timeline, ACTIONS, args.include_archived), args)
    rows, gaps = [], {}
    for entry in found:
        if entry.pending:
            plan = _plan(timeline, entry)
            if plan is None:
                missing = si.gap(si.PLAN_OF_LATER_STATE)
                gaps[missing["capability"]] = missing
            rows.append([entry.time, entry.state, None, entry.timeline, _planned_instant(plan),
                         None, None, None])
            continue
        meta = si.metadata(timeline, entry.instant)
        partitions = si.count_in(meta, "partitionMetadata")
        meta = meta or {}
        for rolled_back in meta.get("commitsRollback") or [None]:
            rows.append([entry.time, entry.state, entry.completion_time, entry.timeline,
                         rolled_back, meta.get("totalFilesDeleted"),
                         meta.get("timeTakenInMillis"), partitions])
    return rows, list(gaps.values())


def file_rows(timeline, args):
    """(rows, warnings) of one rollback."""
    entry = si.find(timeline, ACTIONS, args.instant, what="rollback")
    if entry.pending:
        plan = _plan(timeline, entry)
        if plan is None:
            missing = si.gap(si.PLAN_OF_LATER_STATE)
            raise lt.ToolError("CAPABILITY_NOT_AVAILABLE",
                               "The plan of rollback %s (%s) is not readable through hudi-rs: %s."
                               % (entry.time, entry.state, missing["capability"].lower()),
                               "Tracked in %s." % missing["tracked_in"])
        target = _planned_instant(plan)
        rows, logs = [], set()
        for request in plan.get("RollbackRequests") or plan.get("rollbackRequests") or []:
            for path in request.get("filesToBeDeleted") or []:
                rows.append([entry.time, target, request.get("partitionPath") or "", path, None])
            logs.update(request.get("logBlocksToBeDeleted") or {})
        warnings = ["Rollback %s will also roll back blocks in %d log file(s), which it does not "
                    "delete, so they have no row." % (entry.time, len(logs))] if logs else None
        return sorted(rows, key=lambda r: (r[2], r[3])), warnings
    meta = si.completed_metadata(timeline, entry, "rollback")
    rolled_back = ",".join(meta.get("commitsRollback") or [])
    partitions = meta.get("partitionMetadata")
    kept = log_blocks_warning("Rollback " + entry.time, [partitions])
    return rollback_files(entry.time, rolled_back, partitions), [kept] if kept else None


def rollback_files(instant, rolled_back, partition_metadata):
    """Rows for the files of one rollback's partition metadata: per partition, sorted, the
    deleted files first and then the ones that failed, as show_rollback_detail lists them."""
    rows = []
    for partition, stats in sorted((partition_metadata or {}).items()):
        stats = stats or {}
        for path in sorted(stats.get("successDeleteFiles") or []):
            rows.append([instant, rolled_back, partition, path, True])
        for path in sorted(stats.get("failedDeleteFiles") or []):
            rows.append([instant, rolled_back, partition, path, False])
    return rows


def log_blocks_warning(what, partition_metadata):
    """A warning with the number of log files whose blocks were rolled back while the files were
    kept, from the partition metadata of one or more rollbacks; None when there are none."""
    failed, written, deleted = set(), set(), set()
    for partitions in partition_metadata:
        for partition, stats in (partitions or {}).items():
            stats = stats or {}
            for found, paths in (
                    (failed, stats.get("logFilesFromFailedCommit")),
                    (written, stats.get("rollbackLogFiles")),
                    (deleted, stats.get("successDeleteFiles")),
                    (deleted, stats.get("failedDeleteFiles"))):
                found.update((partition, os.path.basename(path)) for path in paths or [])
    # one rollback of a restore can delete the log files that another one wrote to
    failed -= deleted
    written -= deleted
    if not failed and not written:
        return None
    return ("%s also rolled back blocks in log files that it did not delete, so they have no row: "
            "%d log file(s) of what it rolled back, with rollback blocks written to %d log file(s)."
            % (what, len(failed), len(written)))


def execute(args):
    si.check_listing_args(args)
    table, timeline = si.open_table(args.path)
    identity = lt.table_identity(table)
    if args.instant:
        rows, warnings = file_rows(timeline, args)
        return lt.result(FILE_COLUMNS, rows, table=identity, warnings=warnings,
                         limit=args.limit)
    rows, gaps = list_rows(timeline, args)
    return lt.result(LIST_COLUMNS, rows, table=identity, gaps=gaps, limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
