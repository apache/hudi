# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""JSON adapter for the RCA tools pending the shared helper in #21205."""

import argparse
import json
import re
from urllib.parse import urlsplit


class DiagnosticError(Exception):
    def __init__(self, code, message, remedy):
        super().__init__(message)
        self.code = code
        self.remedy = remedy


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise DiagnosticError("BAD_ARGUMENT", message, f"Run {self.prog} --help for usage.")


def instant(value):
    if not re.fullmatch(r"[0-9]+", value):
        raise argparse.ArgumentTypeError("Use a numeric requested instant.")
    return value


def table_path(path):
    uri = urlsplit(path)
    if not path or uri.username is not None or uri.query or uri.fragment:
        raise argparse.ArgumentTypeError("Use a table path without credentials or parameters.")
    return path


def row_limit(value):
    limit = int(value)
    if limit != -1 and limit <= 0:
        raise argparse.ArgumentTypeError("Use a positive row count or -1.")
    return limit


def table_parser(description):
    parser = Parser(description=description, allow_abbrev=False)
    parser.add_argument("--path", type=table_path, required=True, help="Hudi table base path")
    parser.add_argument("--limit", type=row_limit, default=100, help="Maximum rows to return, -1 for all")
    return parser


def result(columns, rows, table=None, limit=-1, notes=None, engine="python"):
    total = len(rows)
    if limit > 0:
        rows = rows[:limit]
    output = {
        "engine": engine,
        "table": table,
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "total_rows": total,
        "truncated": len(rows) < total,
    }
    if notes:
        output["notes"] = notes
    return output


def run(command, main):
    try:
        print(json.dumps(dict(command=command, **main()), allow_nan=False))
        return 0
    except DiagnosticError as exc:
        error = {"code": exc.code, "message": str(exc), "remedy": exc.remedy}
    except ImportError as exc:
        error = {
            "code": "DEPENDENCY_MISSING",
            "message": f"Cannot load {exc.name}.",
            "remedy": "Run with uv run to install the script dependencies.",
        }
    except (ValueError, OSError, RecursionError) as exc:
        error = {
            "code": "INPUT_ERROR",
            "message": f"Input could not be processed ({type(exc).__name__}).",
            "remedy": "Check the input format, paths and permissions.",
        }
    except Exception as exc:  # noqa: BLE001 - keep the error contract at the CLI boundary
        # Never echo exceptions containing user logs, credentials or schema values.
        error = {
            "code": "UNEXPECTED",
            "message": f"Unexpected {type(exc).__name__}.",
            "remedy": "Report the command and table version with sensitive values removed.",
        }
    print(json.dumps({"command": command, "error": error}))
    return 1
