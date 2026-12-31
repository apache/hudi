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
"""Inspect a table's timeline: list its instants, show one, trace a file group or a partition
across commits, find a file, dump the archive, or find commits with empty metadata.

Modes (one at a time; the default lists instants):

- list: the instants of the active timeline, newest first, each in the latest state it
  reached, with its completion time. --include-archived adds the archived timeline and
  --archived-only reads it alone; --metadata-table reads the metadata table's timeline.
  Filters: --action, --state, --start/--end, --min-age-minutes.
  The archived timeline contributes its completed entries; --archive-entries shows every state.
  Replaces hudi-cli ``timeline show active|incomplete``, ``metadata timeline show
  active|incomplete``, ``commits show_inflights`` and ``show archived commits``; matches the
  instants, actions, states and completion times of the Spark SQL procedures ``show_timeline``
  and ``show_inflight_commits``, without their per-state file times and ``rollback_info``.
  ``commits show_inflights`` reads the write actions only; --state pending lists every action
  but indexing, which hudi-rs does not list and ``show_inflight_commits`` does, and --action
  narrows it. --min-age-minutes reads instant times in this machine's timezone unless the table
  keeps them in UTC.
- --instant T: every instant at that time, with its contents as JSON (commit metadata, the
  metadata of a clean, rollback, restore or savepoint, or the plan of a pending table service).
  The plan of one that has gone inflight stays in its requested file; it is null with a warning
  when the installed hudi-rs cannot read that file.
  Contents that are not JSON are shown as text, and one that hudi-rs cannot read is null with
  a warning.
- --file-group ID [--partition P], or --trace-partition P: every write statistic for that file
  group or partition in the completed commits, newest first, and each replace commit that
  replaced the file group. Replaces hudi-cli ``diff file`` and ``diff partition``, which read
  from 10 days ago to 1 day ago unless given a window; the tool reads the whole active
  timeline, and the archived one with --include-archived, unless --start or --end narrows it.
- --file NAME: the file group, partition and base instant of a base or log file, found among
  the file slices of the latest snapshot.
- --archive-entries: every entry of the archived timeline, in each state the archive records,
  with its contents. What hudi-cli ``export instants`` writes, without writing files.
- --empty-metadata: completed write commits (commit, deltacommit, replacecommit) whose metadata
  is empty or cannot be read. Replaces hudi-cli ``repair show empty commit metadata`` for those
  actions; that command also checks clean, rollback, savepoint and the other completed
  actions.
"""

import sys
import time

import lakehouse_tool as lt
import timeline_support as ts

COMMAND = "timeline_inspect"
LIST_COLUMNS = ["instant", "action", "state", "completion_time", "timeline"]
INSTANT_COLUMNS = LIST_COLUMNS + ["metadata"]
TRACE_COLUMNS = ["instant", "action", "completion_time", "timeline", "event", "partition",
                 "file_id", "path", "previous_commit", "num_writes", "num_inserts",
                 "num_update_writes", "num_deletes", "total_errors", "total_log_blocks",
                 "total_corrupt_log_blocks", "total_rollback_blocks", "total_log_records",
                 "total_updated_records_compacted", "total_bytes_written"]
TRACE_STAT_FIELDS = ["numWrites", "numInserts", "numUpdateWrites", "numDeletes",
                     "totalWriteErrors", "totalLogBlocks", "totalCorruptLogBlock",
                     "totalRollbackBlocks", "totalLogRecords", "totalUpdatedRecordsCompacted",
                     "totalWriteBytes"]
FILE_COLUMNS = ["file", "kind", "partition", "file_id", "base_instant", "size_bytes",
                "replaced_by", "pending_compaction", "pending_clustering"]
EMPTY_COLUMNS = LIST_COLUMNS + ["error"]
STATE_FILTERS = {"pending": ["requested", "inflight"], "completed": ["completed"], "all": []}


def parser():
    p = lt.Parser(prog="timeline_inspect.py", description=__doc__.split("\n\n")[0])
    p.add_path()
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--instant", type=lt.instant_time, default=None,
                      help="Show every instant at this time with its contents.")
    mode.add_argument("--file-group", default=None,
                      help="Trace this file group (file id) across the completed commits.")
    mode.add_argument("--trace-partition", default=None,
                      help="Trace the writes to this partition across the completed commits.")
    mode.add_argument("--file", default=None,
                      help="Find the file group of this base or log file name.")
    mode.add_argument("--archive-entries", action="store_true",
                      help="Dump every entry of the archived timeline with its contents.")
    mode.add_argument("--empty-metadata", action="store_true",
                      help="List completed commits whose metadata is empty or unreadable.")
    p.add_argument("--partition", default=None,
                   help="With --file-group or --file: the partition that holds it.")
    p.add_argument("--action", action="append", choices=ts.ACTIONS,
                   help="Keep instants of this action; repeat for several.")
    p.add_argument("--state", choices=sorted(STATE_FILTERS), default="all",
                   help="Keep pending (requested or inflight) or completed instants.")
    ts.add_window(p)
    ts.add_include_archived(p)
    p.add_argument("--archived-only", action="store_true",
                   help="Read the archived timeline alone.")
    p.add_argument("--metadata-table", action="store_true",
                   help="Read the timeline of the table's metadata table.")
    p.add_argument("--min-age-minutes", type=lt.positive_int, default=None,
                   help="Keep pending instants requested at least this many minutes ago.")
    p.add_limit()
    return p


def mode_of(args):
    for name in ("instant", "file_group", "trace_partition", "file"):
        if getattr(args, name) is not None:
            return name
    if args.archive_entries:
        return "archive_entries"
    if args.empty_metadata:
        return "empty_metadata"
    return "list"


# Which options each mode takes, besides --path, --limit and --metadata-table.
MODE_OPTIONS = {
    "list": {"action", "state", "start", "end", "include_archived", "archived_only",
             "min_age_minutes"},
    "instant": {"action", "include_archived"},
    "file_group": {"partition", "start", "end", "include_archived"},
    "trace_partition": {"start", "end", "include_archived"},
    "file": {"partition"},
    "archive_entries": {"action", "start", "end"},
    "empty_metadata": {"start", "end", "include_archived"},
}
DEFAULTS = {"action": None, "state": "all", "start": None, "end": None,
            "include_archived": False, "archived_only": False, "min_age_minutes": None,
            "partition": None}


def check_options(args, mode):
    unused = sorted(name for name, default in DEFAULTS.items()
                    if getattr(args, name) != default and name not in MODE_OPTIONS[mode])
    if unused:
        raise lt.ToolError("INVALID_ARGUMENT", "%s do(es) not apply to the %s mode."
                           % (", ".join("--" + u.replace("_", "-") for u in unused),
                              mode.replace("_", "-")),
                           "Run timeline_inspect.py --help for the options of each mode.")
    if args.archived_only and args.include_archived:
        raise lt.ToolError("INVALID_ARGUMENT", "--archived-only and --include-archived exclude "
                           "each other.", "Pass one of them.")
    if args.min_age_minutes is not None and args.state == "completed":
        raise lt.ToolError("INVALID_ARGUMENT", "--min-age-minutes keeps pending instants only.",
                           "Leave out --state completed.")
    if (args.archived_only or args.include_archived) and mode == "list" and (
            args.state == "pending" or args.min_age_minutes is not None):
        raise lt.ToolError("INVALID_ARGUMENT",
                           "The archived timeline contributes completed instants only, so it "
                           "adds nothing to pending ones.",
                           "Leave out --archived-only and --include-archived; to see the "
                           "requested and inflight entries the archive records, use "
                           "--archive-entries.")
    if args.metadata_table and mode == "file":
        raise lt.ToolError("INVALID_ARGUMENT", "--file looks in the data table only.",
                           "Leave out --metadata-table.")
    ts.check_window(args.start, args.end)


def version_gaps(table, entries, include_archived):
    gaps = ts.completion_time_gaps(table, entries)
    version = int(lt.table_options(table).get("hoodie.table.version") or 0)
    if include_archived and version >= 8:
        gaps.append(lt.gap(
            "Requested and inflight entries of the archived timeline on table version %d"
            % version, ts.TRACKED["archive"],
            "hudi-rs lists the completed instants of the LSM history only."))
    return gaps


def list_instants(table, args):
    timeline = ts.timeline_of(table)
    states = STATE_FILTERS["pending" if args.min_age_minutes else args.state]
    entries = ts.list_entries(timeline, actions=args.action, states=states,
                              include_archived=args.include_archived,
                              archived_only=args.archived_only, start=args.start, end=args.end)
    warnings = []
    if args.min_age_minutes is not None:
        timezone = lt.table_options(table).get("hoodie.table.timeline.timezone") or "LOCAL"
        if timezone.upper() != "UTC":
            warnings.append(
                "The table keeps instant times in its writer's local time and does not record "
                "which timezone that is. --min-age-minutes assumes that this machine is in the "
                "same one; if it is not, pending instants are missing here or listed too early.")
        cutoff = int(time.time() * 1000) - args.min_age_minutes * 60000
        entries = [e for e in entries if e.raw.epoch_millis <= cutoff]
    gaps = version_gaps(table, entries, args.include_archived or args.archived_only)
    gaps.append(lt.gap(
        "Time of each state transition", ts.TRACKED["completion_time"],
        "show_timeline reports when each state file was written (requested_time, "
        "inflight_time, completed_time from file modification times); hudi-rs exposes only "
        "the instant time and the completion time."))
    if not args.action and not args.metadata_table:
        gaps.append(lt.gap(
            "Indexing instants", ts.TRACKED["indexing"],
            "hudi-rs does not list them, so an index build is missing here, also a stuck one; "
            "the procedure show_inflight_commits lists the pending ones."))
    return lt.result(LIST_COLUMNS, [e.row() for e in entries], table=lt.table_identity(table),
                     warnings=warnings, gaps=gaps, limit=args.limit)


def show_instant(table, args):
    timeline = ts.timeline_of(table)
    entries = ts.list_entries(timeline, actions=args.action,
                              include_archived=args.include_archived,
                              start=args.instant, end=args.instant)
    if not entries:
        raise lt.ToolError(
            "INSTANT_NOT_FOUND",
            "No instant at %s on the %s timeline%s." % (
                args.instant, "active or archived" if args.include_archived else "active",
                " with action " + ", ".join(args.action) if args.action else ""),
            "List the instants with timeline_inspect.py%s." % (
                "" if args.include_archived else ", or pass --include-archived for an older one"))
    rows, warnings = shown(timeline, entries)
    for row, entry in zip(rows, entries):
        if row[-1] is None and entry.state == "inflight" and entry.action in ts.PLANNED_ACTIONS:
            row[-1], warning = ts.show_plan(timeline, entry)
            if warning:
                warnings.append(warning)
    return lt.result(INSTANT_COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     gaps=version_gaps(table, entries, False), limit=args.limit)


def shown(timeline, entries):
    """Rows of the entries with their contents, and a warning for each that cannot be shown."""
    rows, warnings = [], []
    for entry in entries:
        contents, warning = ts.show_metadata(timeline, entry)
        rows.append(entry.row() + [contents])
        if warning:
            warnings.append(warning)
    return rows, warnings


def trace(table, args):
    """Write statistics of one file group or one partition, newest commit first."""
    timeline = ts.timeline_of(table)
    file_id = args.file_group
    if file_id is not None and not file_id.strip():
        raise lt.ToolError("INVALID_ARGUMENT", "--file-group is empty.", "Give a file id.")
    if file_id is None and not (args.trace_partition or "").strip("/"):
        raise lt.ToolError("INVALID_ARGUMENT", "--trace-partition is empty.",
                           "Give a partition path; for a table without partitions, trace a file "
                           "group with --file-group.")
    wanted = args.trace_partition if file_id is None else args.partition
    wanted = None if wanted is None else wanted.strip("/")
    entries = ts.list_entries(timeline, actions=list(ts.WRITE_ACTIONS), states=["completed"],
                              include_archived=args.include_archived, start=args.start,
                              end=args.end)
    rows, warnings = [], []
    for entry in entries:
        try:
            metadata = ts.read_metadata(timeline, entry)
        except lt.ToolError as exc:
            warnings.append("Commit %s skipped: %s" % (entry.instant, exc.message))
            continue
        head = [entry.instant, entry.action, entry.completion_time, entry.timeline]
        for partition, stats in sorted(ts.write_stats(metadata).items()):
            if wanted is not None and partition.strip("/") != wanted:
                continue
            for stat in stats or []:
                if file_id is not None and stat.get("fileId") != file_id:
                    continue
                rows.append(head + ["written", partition, stat.get("fileId"), stat.get("path"),
                                    stat.get("prevCommit")]
                            + [ts.num(stat, f) for f in TRACE_STAT_FIELDS])
        replaced = (metadata or {}).get("partitionToReplaceFileIds") or {}
        for partition, file_ids in sorted(replaced.items()):
            if wanted is not None and partition.strip("/") != wanted:
                continue
            for replaced_id in sorted(file_ids or []):
                if file_id is None or replaced_id == file_id:
                    rows.append(head + ["replaced", partition, replaced_id, None, None]
                                + [None] * len(TRACE_STAT_FIELDS))
    if not rows:
        target = "file group %s" % file_id if file_id else "partition '%s'" % wanted
        warnings.append("No %scompleted commit on the %s timeline wrote %s." % (
            "readable " if warnings else "",
            "active or archived" if args.include_archived else "active", target))
    if not args.include_archived:
        warnings.append("Only the active timeline was read; pass --include-archived for the "
                        "commits that have been archived.")
    return lt.result(TRACE_COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     gaps=ts.completion_time_gaps(table, entries), limit=args.limit)


def find_file(table, args):
    """The retained file slice that holds the file named ``args.file``."""
    name = args.file.rstrip("/").rsplit("/", 1)[-1]
    get_file_groups = ts.require(table, "get_file_groups", "list file groups",
                                 "apache/hudi#21220")
    partition = None if args.partition is None else args.partition.strip("/")
    if not name:
        raise lt.ToolError("INVALID_ARGUMENT", "--file is empty.", "Give a file name.")
    if partition is not None and not ts.is_utf8(partition):
        raise lt.ToolError("INVALID_ARGUMENT", "--partition is not valid UTF-8.",
                           "Give the partition path as the table stores it.")
    groups = lt.hudi_call("listing the file groups", get_file_groups, *(
        [partition] if partition is not None else []))
    rows = []
    for group in groups:
        for file_slice in group.file_slices:
            candidates = [("base", file_slice.base_file_name, file_slice.base_file_size)]
            candidates += [("log", n, s) for n, s in zip(file_slice.log_file_names,
                                                         file_slice.log_file_sizes)]
            for kind, file_name, size in candidates:
                if file_name and file_name == name:
                    rows.append([file_name, kind, group.partition_path, group.file_id,
                                 file_slice.base_instant_time, size, group.replaced_instant,
                                 group.pending_compaction_instant,
                                 group.pending_clustering_instant])
    if not rows:
        raise lt.ToolError(
            "INVALID_ARGUMENT",
            "%s is not a file of any slice that the latest snapshot retains%s."
            % (name, " in partition '%s'" % partition if partition is not None else ""),
            "Check the name. For a file the cleaner removed, trace its file group with "
            "--file-group and --include-archived, using the file id from the name.")
    return lt.result(FILE_COLUMNS, rows, table=lt.table_identity(table), limit=args.limit,
                     warnings=["hudi-rs has no binding that parses a file name on its own, so "
                               "only files of retained slices are found."])


def archive_entries(table, args):
    timeline = ts.timeline_of(table)
    entries = [e for e in ts.archived_entries(timeline, completed_only=False)
               if ts.in_window(e.instant, args.start, args.end)
               and (not args.action or e.action in args.action)]
    entries.sort(key=lambda e: (e.instant, e.action, ts.state_order(e.state)), reverse=True)
    total = len(entries)
    if args.limit is not None:
        entries = entries[:args.limit]
    rows, warnings = shown(timeline, entries)
    return lt.result(INSTANT_COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     gaps=version_gaps(table, entries, True), total_rows=total)


def empty_metadata(table, args):
    timeline = ts.timeline_of(table)
    entries = ts.list_entries(timeline, actions=list(ts.WRITE_ACTIONS), states=["completed"],
                              include_archived=args.include_archived, start=args.start,
                              end=args.end)
    rows = []
    for entry in entries:
        try:
            if ts.read_metadata(timeline, entry) is None:
                rows.append(entry.row() + [None])
        except lt.ToolError as exc:
            rows.append(entry.row() + [exc.message])
    return lt.result(EMPTY_COLUMNS, rows, table=lt.table_identity(table), limit=args.limit)


HANDLERS = {"list": list_instants, "instant": show_instant, "file_group": trace,
            "trace_partition": trace, "file": find_file, "archive_entries": archive_entries,
            "empty_metadata": empty_metadata}


def execute(args):
    mode = mode_of(args)
    check_options(args, mode)
    archived = args.include_archived or args.archived_only or args.archive_entries
    if args.metadata_table:
        table = ts.open_metadata_table(args.path, archived=archived)
    else:
        table = ts.open_table(args.path, archived=archived)
    return HANDLERS[mode](table, args)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
