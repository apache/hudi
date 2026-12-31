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

"""Command contract for metadata tools until the shared helper in #21205 lands."""

import argparse
import json
from pathlib import Path
from urllib.parse import unquote, urlsplit


class ToolError(Exception):
    def __init__(self, code, message, remedy, call=None):
        super().__init__(message)
        self.error = {"code": code, "message": message, "remedy": remedy}
        if call:
            self.error["call"] = call


def nonempty(value):
    if not value.strip() or not value.isprintable():
        raise argparse.ArgumentTypeError("Expected nonempty printable text.")
    return value


def relative(value):
    decoded = unquote(value)
    if value and (any(p in ("", ".", "..") for p in decoded.split("/")) or "\\" in decoded or ":" in decoded):
        raise argparse.ArgumentTypeError("Use a relative partition path.")
    return nonempty(value) if value else value


class Parser(argparse.ArgumentParser):
    def __init__(self, description, *, procedure=False):
        super().__init__(description=description, allow_abbrev=False)
        self.add_argument("--path", required=True, type=nonempty, help="Hudi data table base path or URI")
        self.add_argument("--limit", type=int, default=200, help="Maximum output rows, -1 for all")
        if procedure:
            self.add_argument("--from-json", type=Path, help="Resume with the procedure's JSON lines")

    def error(self, message):
        raise ToolError("INVALID_ARGUMENT", message, f"Run {self.prog} --help for usage.")


def open_table(path, **options):
    try:
        from hudi import HudiCoreError, HudiTable
    except ImportError:
        raise ToolError(
            "CAPABILITY_NOT_AVAILABLE", "Missing hudi-rs bindings.", "Use uv run or install hudi==0.7.0."
        ) from None
    try:
        return HudiTable(path, options)
    except HudiCoreError as exc:
        # Storage errors can contain signed URLs and credentials.
        reason = str(exc).lower()
        if "only support table version" in reason or "unsupported table version" in reason:
            raise ToolError(
                "UNSUPPORTED_TABLE_VERSION",
                "Table version not supported yet.",
                "hudi 0.7.0 reads table versions 6, 8 and 9.",
            ) from None
        if "not found" in reason or "no such file" in reason:
            raise ToolError(
                "TABLE_NOT_FOUND", "Hudi table not found.", "Check the base path and storage access."
            ) from None
        raise ToolError(
            "TABLE_NOT_READABLE", "Could not open the Hudi table.", "Check storage access and table compatibility."
        ) from None


class Table:
    def __init__(self, path):
        self.data = open_table(path)
        self.options = self.data.hudi_options()
        self.info = {k: self.options.get("hoodie.table." + k) for k in ("name", "type", "version")}
        self.info["path"] = path
        self.partitions = set(filter(None, self.options.get("hoodie.table.metadata.partitions", "").split(",")))

    def require(self, partition):
        if partition not in self.partitions:
            raise ToolError(
                "CAPABILITY_NOT_AVAILABLE",
                f"Metadata partition {partition} is not enabled.",
                "Check the initialized partitions with metadata_partitions.py.",
            )

    def check_partition(self, partition):
        if not partition and self.options.get("hoodie.table.partition.fields"):
            raise ToolError(
                "INVALID_ARGUMENT",
                "This table is partitioned.",
                "Specify a nonempty data partition with --partition.",
            )

    def metadata_snapshot(self):
        # Match hudi-rs Table::new_metadata_table. The metadata table's virtual
        # partition field is not persisted in the data table's properties.
        metadata = open_table(
            self.data.base_url.rstrip("/") + "/.hoodie/metadata",
            **{"hoodie.table.partition.fields": "partition", "hoodie.metadata.enable": "false"},
        )
        slices = metadata.get_file_slices()
        timeline = metadata.get_timeline()
        if self.info["version"] == "6":
            check_latest_delta(timeline, slices)
        return timeline, slices


def check_latest_delta(timeline, slices):
    # hudi 0.7.0 can omit a version 6 bootstrap compaction with a long
    # instant. In that case the latest delta references files outside the
    # returned slices. Don't report stale counts or try to parse the files.
    deltas = timeline.get_completed_deltacommits(desc=True)
    commits = timeline.get_completed_commits(desc=True)
    if not deltas or (commits and commits[0].timestamp >= deltas[0].timestamp):
        return
    writes = json.loads(timeline.get_instant_metadata_in_json(deltas[0]))["partitionToWriteStats"]
    paths = {group.base_file_relative_path() for group in slices if group.base_file_name}
    for group in slices:
        paths.update(group.log_files_relative_paths())
    if any(stat["path"] not in paths for stats in writes.values() for stat in stats):
        raise ToolError(
            "CAPABILITY_NOT_AVAILABLE",
            "The latest metadata write is missing from the visible file slices.",
            "Check the metadata timeline with the matching Hudi CLI before relying on counts.",
        )


def run(script, parser, execute, argv):
    command = Path(script).stem
    output = {"command": command, "engine": "python"}
    try:
        args = parser.parse_args(argv)
        if args.limit != -1 and args.limit <= 0:
            parser.error("Use a positive --limit or -1.")
        uri = urlsplit(args.path)
        if uri.username is not None or uri.query or uri.fragment:
            parser.error("Use a base path without credentials, query or fragment.")
        if getattr(args, "from_json", None):
            output["engine"] = "spark"
        if getattr(args, "from_cli", None):
            output["engine"] = "hudi-cli"
        table = Table(args.path)
        columns, rows = execute(args, table)
        returned, total = [], 0
        for total, row in enumerate(rows, 1):
            if args.limit < 0 or total <= args.limit:
                returned.append(row)
        output.update(
            table=table.info,
            columns=columns,
            rows=returned,
            row_count=len(returned),
            total_rows=total,
            truncated=total > len(returned),
        )
        print(json.dumps(output, allow_nan=False))
        return 0
    except ToolError as exc:
        error = exc.error
    except Exception as exc:  # noqa: BLE001 - preserve the error contract at the CLI boundary
        error = {
            "code": "READ_ERROR",
            "message": f"Metadata read failed ({type(exc).__name__}).",
            "remedy": "Check the table, input files, bindings and storage access.",
        }
    print(json.dumps({"command": command, "engine": output["engine"], "error": error}))
    return 3 if "call" in error else 1


def procedure(args, name, fields, **params):
    """Offer a read-only reference call, or consume its JSON lines. Never launch Spark."""
    if not args.from_json:
        parts = []
        for key, value in params.items():
            if value is None:
                continue
            if isinstance(value, str):
                if not value.isprintable() or any(ch in value for ch in ("'", "\\", "$")):
                    raise ToolError(
                        "INVALID_ARGUMENT",
                        "Cannot safely quote the SQL argument.",
                        "Run the procedure with bound parameters and supply --from-json.",
                    )
                value = f"'{value}'"
            parts.append(f"{key} => {value}")
        call = f"CALL {name}({', '.join(parts)})"
        raise ToolError(
            "CAPABILITY_NOT_AVAILABLE",
            "hudi 0.7.0 cannot serve this metadata lookup directly.",
            "Check the catalog name if used. Run the call and pass its JSON lines with --from-json.",
            call,
        )

    with args.from_json.open(encoding="utf-8") as stream:
        for number, line in enumerate(stream, 1):
            try:
                row = json.loads(line)
                if not isinstance(row, dict) or row.keys() - fields.keys():
                    raise ValueError
                # Spark toJSON omits nulls by default. Only nullable fields can be absent.
                if any(
                    not isinstance(row.get(k), t) or (type(row.get(k)) is bool and t is not bool)
                    for k, t in fields.items()
                ):
                    raise ValueError
            except ValueError:
                raise ToolError(
                    "INVALID_RESULT",
                    f"Invalid {name} row at line {number}.",
                    "Supply one JSON object per row from the exact procedure call.",
                ) from None
            yield {k: row.get(k) for k in fields}
