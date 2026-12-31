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

"""JSON contract for the three health tools, pending the shared helper in #21205."""

import argparse
import json
import re
from pathlib import Path


class ToolError(Exception):
    def __init__(self, code, message, remedy):
        super().__init__(message)
        self.code = code
        self.remedy = remedy


class Parser(argparse.ArgumentParser):
    def __init__(self, **kwargs):
        super().__init__(allow_abbrev=False, **kwargs)
        self.add_argument("--path", required=True, help="Hudi table base path or URI")

    def error(self, message):
        raise ToolError("INVALID_ARGUMENT", message, f"Run {self.prog} --help for usage.")


def version(value):
    if not re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)", value):
        raise argparse.ArgumentTypeError("expected a release version such as 1.1.2")
    return value


def catalog(name):
    path = Path(__file__).resolve().parents[3] / "knowledge-base/lists" / name
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ToolError("CATALOG_MISSING", f"Missing knowledge-base/lists/{name}.",
                        "Install the knowledge-base directory alongside skills.") from None


def open_table(path, *, use_metadata=False, metadata_table=False):
    try:
        from hudi import HudiCoreError, HudiTable
    except ImportError:
        raise ToolError("CAPABILITY_NOT_AVAILABLE", "Missing hudi-rs Python bindings.",
                        "Install hudi==0.7.0 or run the script with uv run.") from None
    try:
        options = {"hoodie.metadata.enable": str(use_metadata).lower()}
        if metadata_table:
            options["hoodie.table.partition.fields"] = "partition"
        return HudiTable(path, options)
    except HudiCoreError as exc:
        # Storage errors can contain credentials or signed URLs. Never echo the URI.
        reason = str(exc).lower()
        if "only support table version" in reason or "unsupported table version" in reason:
            raise ToolError("UNSUPPORTED_TABLE_VERSION", "Unsupported Hudi table version.",
                            "Use bindings that support this version. hudi 0.7.0 reads 6, 8 and 9.") from None
        if "not found" in reason or "no such file" in reason:
            raise ToolError("TABLE_NOT_FOUND", "Hudi table not found.",
                            "Check the base path and storage access.") from None
        raise ToolError("TABLE_NOT_READABLE", "hudi-rs could not open this table.",
                        "Check read access, storage settings and table compatibility.") from None


def run(command, parser, execute, argv=None):
    result = {"command": command, "engine": "python"}
    try:
        args = parser.parse_args(argv)
        if not args.path.strip():
            parser.error("Empty table path.")
        table = open_table(args.path)
        options = table.hudi_options()
        info = {key: options.get("hoodie.table." + key) for key in ("name", "type", "version")}
        columns, rows = execute(args, table, options)
        result.update(table=info, columns=columns, rows=rows, row_count=len(rows),
                      total_rows=len(rows), truncated=False)
        print(json.dumps(result, allow_nan=False))
        return 0
    except ToolError as exc:
        error = {"code": exc.code, "message": str(exc), "remedy": exc.remedy}
    except Exception as exc:
        # Keep the CLI machine-readable even on binding or storage failures.
        error = {"code": "TOOL_ERROR", "message": f"Could not run {command} ({type(exc).__name__}).",
                 "remedy": "Check storage access, the installed bindings and the bundled catalogs."}
    print(json.dumps({"command": command, "engine": "python", "error": error}))
    return 1
