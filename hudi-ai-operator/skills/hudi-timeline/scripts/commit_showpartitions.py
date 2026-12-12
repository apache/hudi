# /// script
# requires-python = ">=3.9"
# dependencies = ["hudi==0.6.0"]
# ///
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Port of the hudi-cli command ``commit showpartitions``.

One row per partition written by a commit. ``--commit`` names commits, as in hudi-cli.
``--latest N`` covers the N newest completed commits in one call.
``--by-partition`` rolls the rows up to one row per partition, most written first, which
answers "which partitions did recent commits touch" on tables with many partitions.
Engine: hudi-rs. Fallback: Spark SQL procedure ``show_commit_partitions``.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import hudi_skill_common as common  # noqa: E402

COMMAND = "commit showpartitions"
COLUMNS = ["commit_time", "action", "partition_path", "total_files_added", "total_files_updated",
           "total_records_inserted", "total_records_updated", "total_bytes_written",
           "total_errors"]
ROLLUP_COLUMNS = ["partition_path", "commit_count", "latest_commit_time", "total_files_added",
                  "total_files_updated", "total_records_inserted", "total_records_updated",
                  "total_bytes_written", "total_errors"]


def partition_rows(instant, partition_to_stats):
    """Mirrors CommitsCommand#showCommitPartitions."""
    rows = []
    for partition_path, stats in partition_to_stats.items():
        added = updated = records_updated = records_inserted = bytes_written = errors = 0
        for stat in stats:
            if stat.get("prevCommit") == common.NULL_COMMIT:
                added += 1
            else:
                updated += 1
                records_updated += common.num(stat, "numUpdateWrites")
            records_inserted += common.num(stat, "numInserts")
            bytes_written += common.num(stat, "totalWriteBytes")
            errors += common.num(stat, "totalWriteErrors")
        rows.append([instant.timestamp, instant.action, partition_path, added, updated,
                     records_inserted, records_updated, bytes_written, errors])
    rows.sort(key=lambda r: r[2])
    return rows


def rollup_by_partition(rows):
    """One row per partition: how many of the selected commits wrote it, and the totals."""
    by_partition = {}
    for row in rows:
        commit_time, partition_path, totals = row[0], row[2], row[3:]
        entry = by_partition.setdefault(partition_path, [partition_path, 0, commit_time] + [0] * 6)
        entry[1] += 1
        entry[2] = max(entry[2], commit_time)
        for i, value in enumerate(totals):
            entry[3 + i] += value
    return sorted(by_partition.values(), key=lambda r: (-r[1], r[0]))


def main():
    parser = argparse.ArgumentParser(
        description="Show the partitions written by one or more commits of a Hudi table.")
    parser.add_argument("--path", required=True, help="Table base path")
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--commit", action="append", help="Commit time; repeat for several")
    which.add_argument("--latest", type=int, help="Use the N newest completed commits")
    parser.add_argument("--by-partition", action="store_true",
                        help="One row per partition across the selected commits")
    parser.add_argument("--limit", type=int, default=200, help="Rows to return; -1 for all")
    parser.add_argument("--sort-by", default="", help="Column to sort by")
    parser.add_argument("--desc", action="store_true", help="Sort descending; used with --sort-by")
    args = parser.parse_args()
    if args.latest is not None and args.latest < 1:
        raise common.SkillError("BAD_ARGUMENT", "--latest must be 1 or more.", "Pass --latest 5.")

    def fallback(table_name):
        commit = args.commit[0] if args.commit else "<commit_time>"
        return common.procedure_call("show_commit_partitions", table_name, instant_time=commit)

    table, info = common.open_table(args.path, fallback)
    timeline, instants = common.completed_commits(table)
    if args.latest is not None:
        selected = instants[:args.latest]
    else:
        by_time = {i.timestamp: i for i in reversed(instants)}
        missing = [c for c in args.commit if c not in by_time]
        if missing:
            raise common.SkillError(
                "COMMIT_NOT_FOUND",
                "Not a completed commit on the active timeline: " + ", ".join(missing),
                "List commits with commits_show.py. An archived commit needs the procedure.",
                call=common.procedure_call("show_commit_partitions", info["name"],
                                           instant_time=missing[0]))
        selected = [by_time[c] for c in args.commit]

    rows = []
    for instant in selected:
        rows.extend(partition_rows(instant, common.write_stats(timeline, instant)))
    columns = COLUMNS
    if args.by_partition:
        columns, rows = ROLLUP_COLUMNS, rollup_by_partition(rows)
    rows = common.sort_rows(rows, columns, args.sort_by, args.desc)
    notes = ["Rolled up over %d commit(s): %s" % (len(selected),
                                                  ", ".join(i.timestamp for i in selected))]
    return common.emit_result(COMMAND, "hudi-rs", info, columns, rows, limit=args.limit,
                              notes=notes if args.by_partition else None)


if __name__ == "__main__":
    common.run(COMMAND, main)
