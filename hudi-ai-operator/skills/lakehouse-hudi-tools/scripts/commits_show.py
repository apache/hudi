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
"""List the completed commits of a table, newest first, with what each one wrote.

One row per completed commit, delta commit or replace commit (a completed compaction is a
commit, a completed clustering a replace commit): when it was requested and completed, its
operation, and the bytes, records and files it wrote. Covers the active timeline, and the
archived one with --include-archived or --archived-only.

Replaces hudi-cli ``commits show`` and ``commits showarchived``; matches the Spark SQL
procedures ``show_commits`` and ``show_archived_commits``. ``show_archived_commits`` reads a
window, by default from 10 days ago to 1 day ago, and leaves its start time out; this tool
reads the whole archive unless --start or --end is given, and includes both.

With --compare-path, lists instead the completed commits that are on one of the two tables and
not on the other. It always reads the active and the archived timeline of both, since one table
may have archived commits that the other still has active. hudi-cli ``commits compare`` and the
procedure ``commits_compare`` give, as one line of text, only the commits after the latest one
of the table that is behind.
"""

import sys

import lakehouse_tool as lt
import timeline_support as ts

COMMAND = "commits_show"
COLUMNS = ["instant", "completion_time", "action", "timeline", "operation_type",
           "total_bytes_written", "total_files_added", "total_files_updated",
           "total_partitions_written", "total_records_written", "total_inserts",
           "total_update_records_written", "total_deletes", "total_errors"]
COMPARE_COLUMNS = ["instant", "action", "in_this_table", "in_other_table"]


def parser():
    p = lt.Parser(prog="commits_show.py", description=__doc__.split("\n\n")[0])
    p.add_path()
    ts.add_window(p)
    ts.add_include_archived(p)
    p.add_argument("--archived-only", action="store_true",
                   help="Read the archived timeline alone, as hudi-cli commits showarchived.")
    p.add_argument("--action", action="append", choices=ts.WRITE_ACTIONS,
                   help="Keep commits of this action; repeat for several.")
    p.add_argument("--compare-path", type=lt.table_path, default=None,
                   help="Another table: list the commits that only one of the two has, active or "
                        "archived.")
    p.add_limit()
    return p


def commit_row(timeline, entry, warnings):
    try:
        metadata = ts.read_metadata(timeline, entry)
    except lt.ToolError as exc:
        warnings.append("Commit %s: %s" % (entry.instant, exc.message))
        return [entry.instant, entry.completion_time, entry.action, entry.timeline] + \
            [None] * (len(COLUMNS) - 4)
    if metadata is None:
        warnings.append(ts.empty_warning(entry))
    totals = ts.commit_totals(metadata)
    return [entry.instant, entry.completion_time, entry.action, entry.timeline,
            (metadata or {}).get("operationType"), totals["bytes"], totals["files_added"],
            totals["files_updated"], totals["partitions"], totals["records"], totals["inserts"],
            totals["updates"], totals["deletes"], totals["errors"]]


def commits(timeline, args, include_archived):
    return ts.list_entries(timeline, actions=args.action or list(ts.WRITE_ACTIONS),
                           states=["completed"], include_archived=include_archived,
                           archived_only=args.archived_only, start=args.start, end=args.end)


def compare(args):
    """Commits on one table and not the other, matched by requested time and action, over the
    active and archived timelines of both."""
    if args.archived_only:
        raise lt.ToolError("INVALID_ARGUMENT", "--compare-path compares the active and archived "
                           "timelines together, so --archived-only does not apply.",
                           "Leave out --archived-only.")
    this = ts.open_table(args.path, archived=True)
    try:
        other = ts.open_table(args.compare_path, archived=True)
    except lt.ToolError as exc:
        raise lt.ToolError(exc.code, "--compare-path: " + exc.message, exc.remedy) from None
    mine = {(e.instant, e.action) for e in commits(ts.timeline_of(this), args, True)}
    theirs = {(e.instant, e.action) for e in commits(ts.timeline_of(other), args, True)}
    rows = [[instant, action, (instant, action) in mine, (instant, action) in theirs]
            for instant, action in sorted(mine ^ theirs, reverse=True)]
    warnings = ["The two tables have the same %d commits." % len(mine)] if not rows else None
    return lt.result(COMPARE_COLUMNS, rows, table=lt.table_identity(this), warnings=warnings,
                     limit=args.limit)


def execute(args):
    ts.check_window(args.start, args.end)
    if args.archived_only and args.include_archived:
        raise lt.ToolError("INVALID_ARGUMENT", "--archived-only and --include-archived exclude "
                           "each other.", "Pass one of them.")
    if args.compare_path:
        return compare(args)
    table = ts.open_table(args.path, archived=args.include_archived or args.archived_only)
    timeline = ts.timeline_of(table)
    entries = commits(timeline, args, args.include_archived)
    total = len(entries)
    if args.limit is not None:
        entries = entries[:args.limit]  # newest first: older metadata need not be read
    warnings = []
    rows = [commit_row(timeline, e, warnings) for e in entries]
    return lt.result(COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     gaps=ts.completion_time_gaps(table, entries), total_rows=total)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
