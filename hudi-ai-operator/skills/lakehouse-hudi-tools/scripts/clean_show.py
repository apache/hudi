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
# dependencies = ["hudi>=0.8.0"]
# ///
"""List clean instants with the files deleted and the earliest commit retained, or show one
clean per partition.

Without --instant: one row per clean, newest first; a pending clean shows what its plan will
delete. With --instant: one row per partition of that clean. Replaces the hudi-cli commands
cleans show and clean showpartitions.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lakehouse_tool as lt  # noqa: E402
import service_instants as si  # noqa: E402

COMMAND = "clean_show"
LIST_COLUMNS = ["instant", "state", "completion_time", "timeline", "earliest_commit_to_retain",
                "last_completed_commit", "partitions", "files_deleted", "files_to_delete",
                "time_taken_ms"]
PARTITION_COLUMNS = ["partition", "policy", "files_deleted", "files_failed", "files_to_delete",
                     "partition_deleted"]
ACTIONS = ("clean",)


def parser():
    p = lt.Parser(prog=COMMAND + ".py", description=__doc__.splitlines()[0])
    p.add_path()
    p.add_argument("--instant", type=lt.instant_time,
                   help="Show this clean per partition.")
    si.add_listing_args(p)
    return p


def plan_files(plan):
    """{partition: files to delete} from a clean plan. A plan names the files in one of two
    maps, as the writer's plan version decides; the other is empty."""
    out = {}
    for key in ("filePathsToBeDeletedPerPartition", "filesToBeDeletedPerPartition"):
        for partition, files in (plan.get(key) or {}).items():
            out.setdefault(partition, 0)
            out[partition] += len(files or [])
    for partition in plan.get("partitionsToBeDeleted") or []:
        out.setdefault(partition, 0)
    return out


def earliest_of_plan(plan):
    earliest = plan.get("earliestInstantToRetain")
    return earliest.get("timestamp") if isinstance(earliest, dict) else None


def list_rows(timeline, args):
    found = si.select(si.entries(timeline, ACTIONS, args.include_archived), args)
    rows, gaps = [], {}
    for entry in found:
        meta = si.metadata(timeline, entry.instant)
        if entry.pending:
            plan = meta if meta is not None else _plan_from_requested(timeline, entry)
            if plan is None:
                missing = si.gap(si.PLAN_OF_LATER_STATE)
                gaps[missing["capability"]] = missing
                rows.append([entry.time, entry.state, None, entry.timeline] + [None] * 6)
                continue
            files = plan_files(plan)
            rows.append([entry.time, entry.state, None, entry.timeline, earliest_of_plan(plan),
                         plan.get("lastCompletedCommitTimestamp"), len(files), None,
                         sum(files.values()), None])
            continue
        partitions = si.count_in(meta, "partitionMetadata")
        meta = meta or {}
        rows.append([entry.time, entry.state, entry.completion_time, entry.timeline,
                     meta.get("earliestCommitToRetain") or None,
                     meta.get("lastCompletedCommitTimestamp") or None,
                     partitions, meta.get("totalFilesDeleted"),
                     None, meta.get("timeTakenInMillis")])
    return rows, list(gaps.values())


def _plan_from_requested(timeline, entry):
    requested = entry.in_state("requested")
    return si.metadata(timeline, requested) if requested is not None else None


def partition_rows(timeline, args):
    entry = si.find(timeline, ACTIONS, args.instant, what="clean")
    meta = si.metadata(timeline, entry.instant)
    if entry.pending:
        plan = meta if meta is not None else _plan_from_requested(timeline, entry)
        if plan is None:
            missing = si.gap(si.PLAN_OF_LATER_STATE)
            raise lt.ToolError("CAPABILITY_NOT_AVAILABLE",
                               "The plan of clean %s (%s) is not readable through hudi-rs: %s."
                               % (entry.time, entry.state, missing["capability"].lower()),
                               "Tracked in %s. Meanwhile run CALL show_clean_plans."
                               % missing["tracked_in"])
        deleted = set(plan.get("partitionsToBeDeleted") or [])
        return [[partition, plan.get("policy"), None, None, files, partition in deleted]
                for partition, files in sorted(plan_files(plan).items())]
    if meta is None:
        raise lt.ToolError("TABLE_NOT_READABLE",
                           "Completed clean %s has no metadata." % entry.time,
                           "Check the clean's timeline file; hudi-cli 'clean showpartitions' "
                           "reads the same file.")
    rows = []
    for partition, stats in sorted((meta.get("partitionMetadata") or {}).items()):
        stats = stats or {}
        rows.append([partition, stats.get("policy"), si.count(stats.get("successDeleteFiles")),
                     si.count(stats.get("failedDeleteFiles")), None,
                     bool(stats.get("isPartitionDeleted"))])
    return rows


def execute(args):
    si.check_listing_args(args)
    table, timeline = si.open_table(args.path)
    identity = lt.table_identity(table)
    if args.instant:
        return lt.result(PARTITION_COLUMNS, partition_rows(timeline, args), table=identity,
                         limit=args.limit)
    rows, gaps = list_rows(timeline, args)
    return lt.result(LIST_COLUMNS, rows, table=identity, gaps=gaps, limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
