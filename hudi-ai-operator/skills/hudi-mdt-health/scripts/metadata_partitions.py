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
"""List metadata partitions and the file groups backing each one."""

import json
from collections import defaultdict

from metadata_cli import Parser, ToolError, run


def record_index_groups(timeline):
    # Delta commits only describe the shards touched by a write. Even the
    # newest compaction can predate initialization of the record index.
    for instant in timeline.get_completed_commits(desc=True):
        commit = json.loads(timeline.get_instant_metadata_in_json(instant))
        if commit.get("operationType") != "COMPACT":
            continue
        writes = commit["partitionToWriteStats"].get("record_index")
        count = len({stat["fileId"] for stat in writes}) if writes else None
        return count, instant.timestamp
    return None, None


def partitions(args, table):
    columns = ["partition", "file_group_count", "compaction_instant"]
    if not table.partitions:
        return columns, []
    timeline, slices = table.metadata_snapshot()
    groups = defaultdict(set)
    for group in slices:
        groups[group.partition_path].add(group.file_id)
    rows = []
    for name in sorted(table.partitions):
        count, instant = len(groups[name]), None
        if name == "record_index":
            count, instant = record_index_groups(timeline)
            if instant is None and args.require_compaction:
                raise ToolError(
                    "INSTANT_NOT_FOUND",
                    "No completed metadata compaction is available.",
                    "Omit --require-compaction to list partitions with an unknown record index count.",
                )
        rows.append({"partition": name, "file_group_count": count, "compaction_instant": instant})
    return columns, rows


def main(argv=None):
    parser = Parser(__doc__)
    parser.add_argument(
        "--require-compaction",
        action="store_true",
        help="Fail if a registered record index has no completed metadata compaction",
    )
    return run(__file__, parser, partitions, argv)


if __name__ == "__main__":
    raise SystemExit(main())
