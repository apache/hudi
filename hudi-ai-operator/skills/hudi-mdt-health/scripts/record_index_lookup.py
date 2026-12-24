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
"""Look up record keys in the global or partitioned record index."""

import re
from pathlib import Path

from index_defs_read import definitions
from metadata_cli import Parser, ToolError, nonempty, relative, run

COLUMNS = ["record_key", "partition_path", "file_id", "instant_time"]


def cli_rows(path, keys, partition):
    """Accept only explicit hits and misses from MetadataCommand.getRecordIndexInfo."""
    results = {}
    missing = {
        f"[INFO] Record key {key}"
        + (f" in partition {partition}" if partition else "")
        + " not found in Record Index": key
        for key in keys
    }
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            line = line.strip()
            if line in missing:
                key = missing[line]
                row = {"record_key": key, "partition_path": partition, "file_id": None, "instant_time": None}
            elif line.startswith("║") and line.endswith("║"):
                cells = [cell.strip() for cell in line[1:-1].split("│")]
                if len(cells) != 4 or not cells[3].isdigit():
                    continue
                key = cells[0]
                row = dict(zip(COLUMNS, cells))
                if partition is not None and row["partition_path"] != partition:
                    continue
            else:
                continue
            if key in results and results[key] != row:
                raise ToolError(
                    "INVALID_RESULT",
                    "Conflicting record index results.",
                    "Repeat the lookup on one stable snapshot.",
                )
            results[key] = row
    if results.keys() != set(keys):
        raise ToolError(
            "INVALID_RESULT",
            "Record index output does not match requested keys.",
            "Save the complete UTF-8 CLI output, including explicit misses.",
        )
    return [results[key] for key in keys]


def lookup(args, table):
    table.require("record_index")
    options = definitions(table).get("record_index", {}).get("indexOptions", {})
    if options.get("isPartitioned", "false").lower() == "true" and not args.partition:
        raise ToolError(
            "INVALID_ARGUMENT", "This record index is partitioned.", "Supply the data partition with --partition."
        )
    if args.from_cli:
        return COLUMNS, cli_rows(args.from_cli, args.key, args.partition)
    # Record-key predicates can fall back to scanning every slice. A candidate
    # slice, even a single one, is not evidence that the index contains a key.
    remedy = "Run metadata lookup-record-index --record_key <key> for each key in hudi-cli"
    if args.partition:
        remedy += " with --partition_path <partition>"
    if all(re.fullmatch(r"[a-zA-Z0-9_./=:][a-zA-Z0-9_./=:-]*", s) for s in [*args.key, args.partition or "."]):
        suffix = f" --partition_path {args.partition}" if args.partition else ""
        remedy = "In hudi-cli run " + "\n".join(
            f"metadata lookup-record-index --record_key {key}{suffix}" for key in args.key
        )
    raise ToolError(
        "CAPABILITY_NOT_AVAILABLE",
        "hudi 0.7.0 has no direct record index lookup.",
        remedy + "\nPass the saved output with --from-cli.",
    )


def main(argv=None):
    parser = Parser(__doc__)
    parser.add_argument("--key", action="append", type=nonempty, required=True, help="Record key, repeatable")
    parser.add_argument("--partition", type=relative, help="Required for a partitioned record index")
    parser.add_argument("--from-cli", type=Path, help="Resume with saved hudi-cli lookup output")
    return run(__file__, parser, lookup, argv)


if __name__ == "__main__":
    raise SystemExit(main())
