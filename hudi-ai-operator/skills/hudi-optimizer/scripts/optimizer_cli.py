# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""JSON adapter for optimizer tools until the shared helper in #21205 lands."""

import argparse
import json
import math
import sys
from pathlib import Path


class ToolError(Exception):
    def __init__(self, code, message, remedy):
        super().__init__(message)
        self.code = code
        self.remedy = remedy


class Parser(argparse.ArgumentParser):
    def __init__(self, description):
        super().__init__(description=description, allow_abbrev=False)

    def error(self, message):
        # argparse includes rejected values and unknown arguments in its diagnostics.
        option = message.partition(":")[0].removeprefix("argument ")
        if option in self._option_string_actions:
            detail = f"Invalid value or combination for {option}."
        elif message.startswith("the following arguments are required:"):
            detail = message
        else:
            detail = "Missing, conflicting or unrecognized arguments."
        raise ToolError("INVALID_ARGUMENT", detail, f"Run {self.prog} --help for usage.")

    def add_limit(self):
        def limit(value):
            return -1 if value == "-1" else positive(value)
        self.add_argument("--limit", type=limit, default=100, help="Maximum rows to show, -1 for all")


def nonnegative(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("expected a nonnegative integer")
    return number


def positive(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def nonnegative_float(value):
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("expected a finite nonnegative number")
    return number


def positive_float(value):
    number = nonnegative_float(value)
    if number == 0:
        raise argparse.ArgumentTypeError("expected a finite positive number")
    return number


def read_text(path):
    return sys.stdin.read() if path == "-" else Path(path).read_text(encoding="utf-8-sig")


def run(parser, columns, analyze):
    """Count every yielded row. An analyzer may yield None beyond the requested limit."""
    command = Path(parser.prog).stem
    try:
        args = parser.parse_args()
        limit = getattr(args, "limit", -1)
        rows, notes = [], []
        count = 0
        for row in analyze(args, notes):
            count += 1
            if limit < 0 or count <= limit:
                rows.append(row)
        result = {
            "command": command, "engine": "python", "columns": columns, "rows": rows,
            "row_count": len(rows), "total_rows": count, "truncated": count > len(rows),
        }
        if notes:
            result["notes"] = notes
        print(json.dumps(result, allow_nan=False))
        return 0
    except ToolError as exc:
        error = {"code": exc.code, "message": str(exc), "remedy": exc.remedy}
    except (ValueError, OSError, EOFError, OverflowError, RecursionError, KeyError, TypeError, AttributeError) as exc:
        # Inputs can contain credentials in paths, Spark properties and SQL literals.
        error = {
            "code": "INPUT_ERROR", "message": f"Cannot process input ({type(exc).__name__}).",
            "remedy": "Check local read access, input format, units and value ranges.",
        }
    except Exception as exc:  # noqa: BLE001 - preserve the JSON contract at the process boundary
        error = {
            "code": "TOOL_ERROR", "message": f"Unexpected {type(exc).__name__}.",
            "remedy": "Report the failing command with a sanitized example.",
        }
    print(json.dumps({"command": command, "error": error}))
    return 1
