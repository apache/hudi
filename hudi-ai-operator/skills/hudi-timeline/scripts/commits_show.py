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
"""Port of the hudi-cli command ``commits show``.

One row per completed commit on the active timeline, newest first.
Engine: hudi-rs. Fallback: Spark SQL procedure ``show_commits``.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import hudi_skill_common as common  # noqa: E402

COMMAND = "commits show"
COLUMNS = ["commit_time", "action", "total_bytes_written", "total_files_added",
           "total_files_updated", "total_partitions_written", "total_records_written",
           "total_update_records_written", "total_errors"]


def commit_row(instant, partition_to_stats):
    """Mirrors the fetchTotal* methods of HoodieCommitMetadata."""
    stats = [s for group in partition_to_stats.values() for s in group]
    prev = [s.get("prevCommit") for s in stats]
    return [
        instant.timestamp,
        instant.action,
        sum(common.num(s, "totalWriteBytes") for s in stats),
        sum(1 for p in prev if p is not None and p.lower() == common.NULL_COMMIT),
        sum(1 for p in prev if p is not None and p.lower() != common.NULL_COMMIT),
        len(partition_to_stats),
        sum(common.num(s, "numWrites") for s in stats),
        sum(common.num(s, "numUpdateWrites") for s in stats),
        sum(common.num(s, "totalWriteErrors") for s in stats),
    ]


def main():
    parser = argparse.ArgumentParser(description="Show the completed commits of a Hudi table.")
    parser.add_argument("--path", required=True, help="Table base path")
    parser.add_argument("--limit", type=int, default=10, help="Commits to return; -1 for all")
    parser.add_argument("--sort-by", default="", help="Column to sort by (default: newest first)")
    parser.add_argument("--desc", action="store_true", help="Sort descending; used with --sort-by")
    args = parser.parse_args()

    def fallback(table_name):
        return common.procedure_call("show_commits", table_name,
                                     limit=args.limit if args.limit > 0 else None)

    table, info = common.open_table(args.path, fallback)
    timeline, instants = common.completed_commits(table)
    if not args.sort_by and args.limit > 0:
        instants = instants[:args.limit]  # newest first: no need to read older metadata
    rows = [commit_row(i, common.write_stats(timeline, i)) for i in instants]
    rows = common.sort_rows(rows, COLUMNS, args.sort_by, args.desc)
    return common.emit_result(COMMAND, "hudi-rs", info, COLUMNS, rows, limit=args.limit,
                              notes=["Active timeline only. For archived commits run: "
                                     + common.procedure_call("show_archived_commits", info["name"])])


if __name__ == "__main__":
    common.run(COMMAND, main)
