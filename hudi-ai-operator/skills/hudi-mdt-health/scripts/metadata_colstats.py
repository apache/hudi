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
"""Inspect column statistics for a partition or file, or list columns with statistics."""

from index_defs_read import definitions
from metadata_cli import Parser, ToolError, nonempty, procedure, relative, run


def stats(args, table):
    table.check_partition(args.partition)
    table.require("column_stats")
    columns = args.column or definitions(table).get("column_stats", {}).get("sourceFields")
    if not columns:
        raise ToolError(
            "CAPABILITY_NOT_AVAILABLE",
            "No column list in the index definition.",
            "Select one or more columns with --column.",
        )
    if any("," in column for column in columns) or "," in args.partition:
        raise ToolError(
            "INVALID_ARGUMENT",
            "The procedure treats commas as separators.",
            "Specify a single partition and repeat --column for each column.",
        )
    fields = {
        "file_name": str,
        "column_name": str,
        "min_value": str | None,
        "max_value": str | None,
        "null_number": int | None,
    }
    # The procedure's file system view resolves a catalog table even when a path is supplied.
    rows = procedure(
        args,
        "show_metadata_table_column_stats",
        fields,
        table=args.table or table.info["name"],
        partition=args.partition,
        targetColumns=",".join(columns),
    )
    # A missing count marks a column with no stats. An all-null column has a real count.
    selected = (
        r
        for r in rows
        if r["null_number"] is not None
        and r["column_name"] in columns
        and (args.file is None or r["file_name"] == args.file)
    )
    if args.columns_only:
        names = sorted({row["column_name"] for row in selected})
        return ["column_name"], [{"column_name": name} for name in names]
    return list(fields), selected


def main(argv=None):
    parser = Parser(__doc__, procedure=True)
    parser.add_argument("--table", type=nonempty, help="Catalog name if different from the stored table name")
    parser.add_argument("--partition", type=relative, required=True, help="Data partition, '' for unpartitioned")
    parser.add_argument("--file", type=nonempty, help="Restrict to one base file name")
    parser.add_argument("--column", action="append", type=nonempty, help="Column to inspect, repeatable")
    parser.add_argument("--columns-only", action="store_true", help="List distinct columns with statistics")
    return run(__file__, parser, stats, argv)


if __name__ == "__main__":
    raise SystemExit(main())
