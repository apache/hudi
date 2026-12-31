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
"""For one commit, the files it wrote in each partition.

One row per write statistic of the commit, ordered by partition and then file id: the file
written, its size, the records written, inserted, updated and deleted, and ``previous_commit``
as the commit metadata stores it. For a base file that is the previous version of the file
group, or the string ``"null"``, not a JSON null, for a new file group. For a log file of a
delta commit it is not the file group's history: on table version 8 or later without CDC it is
the delta commit itself, otherwise the base instant of the file slice, and for a new file group
the delta commit, never ``"null"``.

Replaces hudi-cli ``commit showfiles``; matches the Spark SQL procedure ``show_commit_files``,
which lists the same rows in the order of a Java hash map.
"""

import sys

import lakehouse_tool as lt
import timeline_support as ts

COMMAND = "commit_showfiles"
COLUMNS = ["action", "partition", "file_id", "path", "previous_commit", "previous_base_file",
           "total_records_written", "total_records_inserted", "total_records_updated",
           "total_records_deleted", "total_bytes_written", "total_errors", "file_size"]


def parser():
    p = lt.Parser(prog="commit_showfiles.py", description=__doc__.split("\n\n")[0])
    p.add_path()
    p.add_argument("--commit", required=True, type=lt.instant_time,
                   help="The completed commit's instant time.")
    p.add_argument("--partition", default=None,
                   help="Keep this partition only ('' for a table with no partitions).")
    ts.add_include_archived(p)
    p.add_limit()
    return p


def file_rows(action, metadata):
    rows = []
    for partition, stats in ts.write_stats(metadata).items():
        for stat in stats or []:
            rows.append([action, partition, stat.get("fileId"), stat.get("path"),
                         stat.get("prevCommit"), stat.get("prevBaseFile"),
                         ts.num(stat, "numWrites"), ts.num(stat, "numInserts"),
                         ts.num(stat, "numUpdateWrites"), ts.num(stat, "numDeletes"),
                         ts.num(stat, "totalWriteBytes"), ts.num(stat, "totalWriteErrors"),
                         ts.num(stat, "fileSizeInBytes")])
    rows.sort(key=lambda r: (r[1], r[2] or "", r[3] or ""))
    return rows


def execute(args):
    table = ts.open_table(args.path, archived=args.include_archived)
    timeline = ts.timeline_of(table)
    entry = ts.find_commit(timeline, args.commit, args.include_archived)
    metadata = ts.read_metadata(timeline, entry)
    rows = file_rows(entry.action, metadata)
    warnings = [] if metadata is not None else [ts.empty_warning(entry)]
    replaced = ts.replaced_only_warning(entry, metadata, args.partition and
                                        args.partition.strip("/"))
    if replaced:
        warnings.append(replaced)
    if args.partition is not None:
        wanted = args.partition.strip("/")
        rows = [r for r in rows if r[1].strip("/") == wanted]
        if not rows:
            warnings.append("Commit %s wrote no file in partition '%s'."
                            % (args.commit, args.partition))
    return lt.result(COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
