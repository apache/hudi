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
"""For one or more commits, the write statistics of each partition they wrote.

One row per (commit, partition), partitions in name order within a commit. --commit names the
commits; --latest N takes the N newest completed commits. --by-partition rolls the rows up to
one row per partition across the selected commits, most written first, which answers "which
partitions did recent commits touch" on a table with many partitions.

Replaces hudi-cli ``commit showpartitions``; matches the Spark SQL procedure
``show_commit_partitions``, whose counts it follows: a file is added when its write statistic
records ``null`` as the previous commit, and records updated are counted over the updated
files only. So a new file group that starts with a log file counts as an updated file: its write
statistic records a commit. A partition where a commit replaced files and wrote none, such as a
dropped one, has no row; a warning names it.
"""

import sys

import lakehouse_tool as lt
import timeline_support as ts

COMMAND = "commit_showpartitions"
COLUMNS = ["instant", "action", "partition", "total_files_added", "total_files_updated",
           "total_records_inserted", "total_records_updated", "total_records_deleted",
           "total_bytes_written", "total_errors"]
ROLLUP_COLUMNS = ["partition", "commit_count", "latest_instant", "total_files_added",
                  "total_files_updated", "total_records_inserted", "total_records_updated",
                  "total_records_deleted", "total_bytes_written", "total_errors"]


def parser():
    p = lt.Parser(prog="commit_showpartitions.py", description=__doc__.split("\n\n")[0])
    p.add_path()
    which = p.add_mutually_exclusive_group(required=True)
    which.add_argument("--commit", action="append", type=lt.instant_time,
                       help="A completed commit's instant time; repeat for several.")
    which.add_argument("--latest", type=lt.positive_int,
                       help="Use the N newest completed commits.")
    p.add_argument("--partition", default=None,
                   help="Keep this partition only ('' for a table with no partitions).")
    p.add_argument("--by-partition", action="store_true",
                   help="One row per partition across the selected commits.")
    ts.add_include_archived(p)
    p.add_limit()
    return p


def partition_rows(entry, metadata):
    """ShowCommitPartitionsProcedure#call for one commit."""
    rows = []
    for partition, stats in ts.write_stats(metadata).items():
        added = updated = inserted = records_updated = deleted = written = errors = 0
        for stat in stats or []:
            # the procedure compares with "null" as written, not ignoring case
            if stat.get("prevCommit") == ts.NULL_COMMIT:
                added += 1
            else:
                updated += 1
                records_updated += ts.num(stat, "numUpdateWrites")
            inserted += ts.num(stat, "numInserts")
            deleted += ts.num(stat, "numDeletes")
            written += ts.num(stat, "totalWriteBytes")
            errors += ts.num(stat, "totalWriteErrors")
        rows.append([entry.instant, entry.action, partition, added, updated, inserted,
                     records_updated, deleted, written, errors])
    rows.sort(key=lambda r: r[2])
    return rows


def roll_up(rows):
    """One row per partition: how many of the selected commits wrote it, and the totals."""
    by_partition = {}
    for row in rows:
        instant, partition, totals = row[0], row[2], row[3:]
        entry = by_partition.setdefault(partition, [partition, 0, instant] + [0] * len(totals))
        entry[1] += 1
        entry[2] = max(entry[2], instant)
        for i, value in enumerate(totals):
            entry[3 + i] += value
    return sorted(by_partition.values(), key=lambda r: (-r[1], r[0]))


def normalize_partition(value):
    return None if value is None else value.strip("/")


def execute(args):
    table = ts.open_table(args.path, archived=args.include_archived)
    timeline = ts.timeline_of(table)
    if args.latest is not None:
        selected = ts.list_entries(timeline, actions=list(ts.WRITE_ACTIONS), states=["completed"],
                                   include_archived=args.include_archived)[:args.latest]
        if not selected:
            raise lt.ToolError("INSTANT_NOT_FOUND", "The table has no completed commit.",
                               "Check the path, or pass --include-archived.")
    else:
        selected = []
        for instant in dict.fromkeys(args.commit):  # keep the order given, drop repeats
            selected.append(ts.find_commit(timeline, instant, args.include_archived))
    wanted = normalize_partition(args.partition)
    rows, warnings = [], []
    for entry in selected:
        metadata = ts.read_metadata(timeline, entry)
        if metadata is None:
            warnings.append(ts.empty_warning(entry))
        replaced = ts.replaced_only_warning(entry, metadata, wanted)
        if replaced:
            warnings.append(replaced)
        for row in partition_rows(entry, metadata):
            if wanted is None or normalize_partition(row[2]) == wanted:
                rows.append(row)
    columns = COLUMNS
    if args.by_partition:
        columns, rows = ROLLUP_COLUMNS, roll_up(rows)
        warnings.append("Rolled up over %d commit(s): %s"
                        % (len(selected), ", ".join(e.instant for e in selected)))
    if wanted is not None and not rows:
        warnings.append("No selected commit wrote partition '%s'." % args.partition)
    return lt.result(columns, rows, table=lt.table_identity(table), warnings=warnings,
                     limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
