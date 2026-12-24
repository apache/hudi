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
"""Show indexed bootstrap partitions or their file group to source file mappings."""

from metadata_cli import Parser, ToolError, nonempty, procedure, relative, run


def mappings(args, table):
    if not table.options.get("hoodie.bootstrap.base.path"):
        raise ToolError(
            "CAPABILITY_NOT_AVAILABLE", "The table has no bootstrap source.", "Use a table with a bootstrap index."
        )
    if args.file_id and (not args.partition or any("," in item for item in args.file_id)):
        raise ToolError(
            "INVALID_ARGUMENT",
            "File IDs require a partition and cannot contain commas.",
            "Specify --partition and repeat --file-id for each file group.",
        )
    if args.partitions_only:
        fields = {"indexed_partitions": str}
        return list(fields), procedure(args, "show_bootstrap_partitions", fields, path=args.path)
    fields = {
        "partition": str,
        "file_id": str,
        "source_base_path": str,
        "source_partition": str,
        "source_file": str,
    }
    rows = procedure(
        args,
        "show_bootstrap_mapping",
        fields,
        path=args.path,
        partition_path=args.partition,
        file_ids=",".join(args.file_id) if args.file_id else None,
        limit=2147483647,
    )
    return list(fields), (
        row
        for row in rows
        if (args.partition is None or row["partition"] == args.partition)
        and (not args.file_id or row["file_id"] in args.file_id)
    )


def main(argv=None):
    parser = Parser(__doc__, procedure=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--partitions-only", action="store_true")
    mode.add_argument("--partition", type=relative)
    parser.add_argument(
        "--file-id", type=nonempty, action="append", help="A file group in --partition, repeatable"
    )
    return run(__file__, parser, mappings, argv)


if __name__ == "__main__":
    raise SystemExit(main())
