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


# Tool: data | Formats: Hudi | Backends: python | Benefits from Spark: yes
# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0"]
# ///
"""Compare file presence and size on storage and in the metadata table."""

from pathlib import Path

from metadata_cli import Parser, ToolError, relative, run

LARGE_SCOPE_BYTES = 100_000_000_000
COLUMNS = ["partition", "file_name", "is_present_in_fs", "is_present_in_metadata", "fs_size", "metadata_size"]
HEADER = ["Partition", "File Name", "Is Present in FS", "Is Present in Metadata", "FS size", "Metadata size"]


def listings(path):
    """Stream one complete verbose table from MetadataCommand.validateFiles."""
    invalid = ToolError(
        "INVALID_RESULT",
        "Missing or invalid validation output.",
        "Save the complete UTF-8 table from metadata validate-files --verbose true.",
    )
    started = finished = False
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            line = line.strip()
            if started and line.startswith("╚"):
                finished = True
                continue
            if not line.startswith("║"):
                continue
            cells = [cell.strip() for cell in line[1:-1].split("│")]
            if not started and cells == HEADER:
                started = True
                continue
            if not started or finished or not line.endswith("║") or len(cells) != len(COLUMNS):
                raise invalid
            partition, name, fs, metadata, fs_size, metadata_size = cells
            if fs not in ("true", "false") or metadata not in ("true", "false"):
                raise invalid
            if not name or not fs_size.isdecimal() or not metadata_size.isdecimal():
                raise invalid
            yield partition, name, fs == "true", metadata == "true", int(fs_size), int(metadata_size)
    if not finished:
        raise invalid


def compare(args):
    for row in listings(args.from_cli):
        partition, _, in_fs, in_metadata, fs_size, metadata_size = row
        if args.partition is not None and partition != args.partition:
            continue
        if args.verbose or in_fs != in_metadata or fs_size != metadata_size:
            yield dict(zip(COLUMNS, row))


def validate(args, table):
    table.require("files")
    if args.from_cli:
        return COLUMNS, compare(args)
    # The CLI visits the whole table even when the output is filtered.
    if not args.allow_large:
        estimate = table.data.compute_table_stats()
        if estimate is None or estimate[1] > LARGE_SCOPE_BYTES:
            raise ToolError(
                "SCOPE_TOO_LARGE",
                "The table exceeds 100 GB or has no size estimate.",
                "Confirm a full listing before using --allow-large, or provide an existing result.",
            )
    # Only the CLI uses FileSystemBackedTableMetadata on the storage side.
    # A metadata-preferred hudi-rs plan may fall back to storage on both sides.
    raise ToolError(
        "CAPABILITY_NOT_AVAILABLE",
        "hudi 0.7.0 cannot guarantee independent file listings.",
        "Run metadata validate-files --verbose true in hudi-cli and pass the output with --from-cli.",
    )


def main(argv=None):
    parser = Parser(__doc__)
    parser.add_argument("--partition", type=relative, help="Filter returned differences by data partition")
    parser.add_argument("--verbose", action="store_true", help="Include matching files")
    parser.add_argument("--allow-large", action="store_true", help="Acknowledge large or unknown listing scope")
    parser.add_argument("--from-cli", type=Path, help="Resume with saved verbose validation output")
    return run(__file__, parser, validate, argv)


if __name__ == "__main__":
    raise SystemExit(main())
