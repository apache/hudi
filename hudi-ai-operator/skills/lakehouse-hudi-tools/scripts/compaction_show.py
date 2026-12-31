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
"""List the compactions of a merge-on-read table, pending and completed, or show one plan.

Without --instant: one row per compaction, newest first. With --instant: one row per file group
in that compaction's plan, with its base file, log files and the plan's metrics. Replaces the
hudi-cli commands compactions show all, compaction show, compactions showarchived and
compaction showarchived.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lakehouse_tool as lt  # noqa: E402
import service_instants as si  # noqa: E402

COMMAND = "compaction_show"
LIST_COLUMNS = ["instant", "state", "completion_time", "timeline", "file_groups",
                "extra_metadata"]
PLAN_COLUMNS = ["partition", "file_id", "base_instant", "base_file", "log_files",
                "log_file_count", "total_log_files_size", "metrics"]
# A completed compaction is a commit; hudi-rs lists it under that action.
ACTIONS = ("compaction", "commit")


def parser():
    p = lt.Parser(prog=COMMAND + ".py", description=__doc__.splitlines()[0])
    p.add_path()
    p.add_argument("--instant", type=lt.instant_time,
                   help="Show the plan of the compaction requested at this time.")
    p.add_argument("--partition", help="With --instant, only file groups of this partition.")
    si.add_listing_args(p)
    return p


def is_compaction(timeline, entry):
    """A pending compaction, or a completed commit whose metadata says it was a compaction."""
    if any(i.action == "compaction" for i in entry.instants):
        return True
    meta = si.metadata(timeline, entry.instant)
    return bool(meta) and meta.get("operationType") == "COMPACT"


def plan_of(timeline, entry):
    """``(plan, gap)``: the compaction plan, or None with the gap that explains why not."""
    for candidate in (entry.in_state("requested"), entry.instant if entry.pending else None):
        if candidate is not None and candidate.action == "compaction":
            plan = si.metadata(timeline, candidate)
            if plan is not None:
                return plan, None
    if entry.timeline == si.ARCHIVED and not entry.pending:
        return None, si.gap(si.ARCHIVED_PLAN)
    return None, si.gap(si.PLAN_OF_LATER_STATE)


def list_rows(table, timeline, args):
    found = si.select(si.entries(timeline, ACTIONS, args.include_archived), args)
    rows, gaps, unknown = [], {}, 0
    for entry in found:
        if not is_compaction(timeline, entry):
            if not entry.pending and si.metadata(timeline, entry.instant) is None:
                unknown += 1
            continue
        plan, missing = plan_of(timeline, entry)
        if missing:
            gaps[missing["capability"]] = missing
        rows.append([entry.time, entry.state, entry.completion_time, entry.timeline,
                     si.count(plan.get("operations")) if plan else None,
                     (plan.get("extraMetadata") or None) if plan else None])
    warnings = ["%d completed commit(s) without readable metadata were left out: they may be "
                "compactions." % unknown] if unknown else None
    return rows, list(gaps.values()), warnings


def plan_rows(timeline, args):
    def accept(entry):
        # a completed commit without metadata may be a compaction: unknown, not absent
        return is_compaction(timeline, entry) or (
            not entry.pending and si.metadata(timeline, entry.instant) is None)

    entry = si.find(timeline, ACTIONS, args.instant, accept, what="compaction")
    if not is_compaction(timeline, entry):
        si.completed_metadata(timeline, entry, entry.action)
    plan, missing = plan_of(timeline, entry)
    if plan is None:
        raise lt.ToolError(
            "CAPABILITY_NOT_AVAILABLE",
            "The plan of compaction %s (%s, %s timeline) is not readable through hudi-rs: %s"
            % (entry.time, entry.state, entry.timeline, missing["capability"].lower()),
            "Tracked in %s. Meanwhile run hudi-cli '%s --instant %s'; the procedure "
            "show_compaction does not show a plan." % (
                missing["tracked_in"], "compaction showarchived" if entry.timeline == si.ARCHIVED
                else "compaction show", entry.time))
    rows = []
    for op in plan.get("operations") or []:
        partition = op.get("partitionPath") or ""
        if args.partition is not None and partition != args.partition.strip("/"):
            continue
        logs = list(op.get("deltaFilePaths") or [])
        metrics = op.get("metrics") or {}
        size = metrics.get("TOTAL_LOG_FILES_SIZE")
        rows.append([partition, op.get("fileId"), op.get("baseInstantTime"),
                     op.get("dataFilePath") or None, logs, len(logs),
                     int(size) if isinstance(size, (int, float)) else None, metrics])
    return rows


def execute(args):
    si.check_listing_args(args)
    if args.partition is not None and not args.instant:
        raise lt.ToolError("INVALID_ARGUMENT", "--partition needs --instant.",
                           "Add --instant, or drop --partition to list compactions.")
    table, timeline = si.open_table(args.path)
    identity = lt.table_identity(table)
    if not si.is_mor(table):
        columns = PLAN_COLUMNS if args.instant else LIST_COLUMNS
        if args.instant:
            raise lt.ToolError("INSTANT_NOT_FOUND",
                               "%s is a copy-on-write table, which has no compactions."
                               % identity.get("name"),
                               "Compaction applies to merge-on-read tables only.")
        return lt.result(columns, [], table=identity,
                         warnings=["A copy-on-write table has no compactions."])
    if args.instant:
        return lt.result(PLAN_COLUMNS, plan_rows(timeline, args), table=identity,
                         limit=args.limit)
    rows, gaps, warnings = list_rows(table, timeline, args)
    return lt.result(LIST_COLUMNS, rows, table=identity, gaps=gaps, warnings=warnings,
                     limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
