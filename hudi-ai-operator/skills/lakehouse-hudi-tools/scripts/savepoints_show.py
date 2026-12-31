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
"""List savepoints with the commit each one pins and when it was made.

One row per completed savepoint, newest first: the commit it pins, who made it and when, its
comment, and how many partitions and files it keeps from the cleaner. Replaces the hudi-cli
command savepoints show.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lakehouse_tool as lt  # noqa: E402
import service_instants as si  # noqa: E402

COMMAND = "savepoints_show"
COLUMNS = ["instant", "completion_time", "savepointed_at", "savepointed_by", "comments",
           "partitions", "files"]


def parser():
    p = lt.Parser(prog=COMMAND + ".py", description=__doc__.splitlines()[0])
    p.add_path()
    p.add_limit()
    return p


def execute(args):
    table, timeline = si.open_table(args.path)
    found = si.entries(timeline, ("savepoint",), include_archived=False)
    rows, pending = [], 0
    for entry in found:
        if entry.pending:
            pending += 1
            continue
        meta = si.metadata(timeline, entry.instant)
        partitions = (meta or {}).get("partitionMetadata") or {}
        files = None if meta is None else sum(
            si.count((p or {}).get("savepointDataFile")) for p in partitions.values())
        partition_count = si.count_in(meta, "partitionMetadata")
        meta = meta or {}
        rows.append([entry.time, entry.completion_time, meta.get("savepointedAt"),
                     meta.get("savepointedBy") or None, meta.get("comments") or None,
                     partition_count, files])
    warnings = ["%d savepoint(s) still inflight were left out." % pending] if pending else None
    return lt.result(COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
