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
"""Report the size of the latest file slices in each enabled metadata partition."""

from metadata_cli import Parser, run


def stats(args, table):
    columns = ["enabled", "total_size_bytes", "partition", "file_count", "size_bytes"]
    if "files" not in table.partitions:
        return columns, [
            {"enabled": False, "total_size_bytes": 0, "partition": None, "file_count": 0, "size_bytes": 0}
        ]

    rows = {
        p: {"enabled": True, "partition": p, "file_count": 0, "size_bytes": 0} for p in sorted(table.partitions)
    }
    _, slices = table.metadata_snapshot()
    for group in slices:
        if group.partition_path in rows:
            row = rows[group.partition_path]
            row["file_count"] += int(bool(group.base_file_name)) + len(group.log_file_names)
            row["size_bytes"] += group.total_size_bytes()
    total = sum(row["size_bytes"] for row in rows.values())
    for row in rows.values():
        row["total_size_bytes"] = total
    return columns, list(rows.values())


def main(argv=None):
    return run(__file__, Parser(__doc__), stats, argv)


if __name__ == "__main__":
    raise SystemExit(main())
