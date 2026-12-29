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
"""List restores with the instant restored to and the instants each removed, or show the files
of one restore.

Without --instant: one row per instant a restore removed, newest restore first, which covers
the hudi-cli commands show restores and show restore (the instants one restore removed). With
--instant: one row per file a completed restore deleted, which hudi-cli does not show.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lakehouse_tool as lt  # noqa: E402
import rollbacks_show  # noqa: E402
import service_instants as si  # noqa: E402

COMMAND = "restores_show"
LIST_COLUMNS = ["instant", "state", "completion_time", "timeline", "restored_to",
                "instant_removed", "action_removed", "time_taken_ms"]
FILE_COLUMNS = ["instant", "instant_removed", "partition", "file", "succeeded"]
ACTIONS = ("restore",)


def parser():
    p = lt.Parser(prog=COMMAND + ".py", description=__doc__.splitlines()[0])
    p.add_path()
    p.add_argument("--instant", type=lt.instant_time,
                   help="Show the files of the restore requested at this time.")
    si.add_listing_args(p)
    return p


def _plan(timeline, entry):
    for candidate in (entry.in_state("requested"), entry.instant if entry.pending else None):
        if candidate is not None:
            plan = si.metadata(timeline, candidate)
            if plan is not None:
                return plan
    return None


def _removed(items):
    """[(instant, action)] from a list of instant infos ({action, commitTime}) or times."""
    out = []
    for item in items or []:
        if isinstance(item, dict):
            out.append((item.get("commitTime"), item.get("action")))
        else:
            out.append((item, None))
    return out


def list_rows(timeline, args):
    found = si.select(si.entries(timeline, ACTIONS, args.include_archived), args)
    rows, gaps = [], {}
    for entry in found:
        plan = _plan(timeline, entry)
        restored_to = plan.get("savepointToRestoreTimestamp") if plan else None
        if entry.pending:
            if plan is None:
                missing = si.gap(si.PLAN_OF_LATER_STATE)
                gaps[missing["capability"]] = missing
                rows.append([entry.time, entry.state, None, entry.timeline, None, None, None,
                             None])
                continue
            for instant, action in _removed(plan.get("instantsToRollback")) or [(None, None)]:
                rows.append([entry.time, entry.state, None, entry.timeline, restored_to,
                             instant, action, None])
            continue
        if plan is None and entry.timeline == si.ARCHIVED:
            missing = si.gap(si.ARCHIVED_PLAN)
            gaps[missing["capability"]] = missing
        elif plan is None:
            missing = si.gap(si.PLAN_OF_LATER_STATE, "A completed restore's metadata names the "
                             "instants it removed, not the instant it restored to, which only "
                             "its plan holds; hudi-rs does not return the plan once the restore "
                             "has completed.")
            gaps[missing["capability"]] = missing
        meta = si.metadata(timeline, entry.instant) or {}
        removed = _removed(meta.get("restoreInstantInfo")) or \
            _removed(meta.get("instantsToRollback"))
        for instant, action in removed or [(None, None)]:
            rows.append([entry.time, entry.state, entry.completion_time, entry.timeline,
                         restored_to, instant, action, meta.get("timeTakenInMillis")])
    return rows, list(gaps.values())


def file_rows(timeline, args):
    entry = si.find(timeline, ACTIONS, args.instant, what="restore")
    if entry.pending:
        return [], ["Restore %s is %s: it has deleted no files yet. List the instants it will "
                    "remove with restores_show.py without --instant." % (entry.time, entry.state)]
    meta = si.completed_metadata(timeline, entry, "restore")
    rows = []
    for removed, rollbacks in sorted((meta.get("hoodieRestoreMetadata") or {}).items()):
        for rollback in rollbacks or []:
            for row in rollbacks_show.rollback_files(entry.time, removed,
                                                     (rollback or {}).get("partitionMetadata")):
                rows.append(row)
    return rows, None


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
