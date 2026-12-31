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

"""Local result adapter for the design and migration tools pending #21205."""

import argparse
import json
import sys
from pathlib import Path
from textwrap import fill

SKILL_DIR = Path(__file__).resolve().parents[1]
LISTS_DIR = SKILL_DIR.parents[1] / "knowledge-base" / "lists"


class ToolError(Exception):
    def __init__(self, code, message, remedy):
        super().__init__(message)
        self.code = code
        self.remedy = remedy


def require(condition, message):
    if not condition:
        raise ToolError("INVALID_ARGUMENT", message, "Run the tool with --help to check the expected inputs.")


class Parser(argparse.ArgumentParser):
    def __init__(self, description, columns):
        output = fill(f"Each JSON result row gives {', '.join(columns)} in that order. "
                      "Check notes for caveats or error.remedy on failure.")
        super().__init__(description=description, epilog=output, allow_abbrev=False,
                         formatter_class=argparse.RawDescriptionHelpFormatter)

    def error(self, message):
        # Paths, rejected values and pasted properties may contain credentials.
        raise ToolError("INVALID_ARGUMENT", "Missing or invalid arguments.", f"Run {self.prog} --help for usage.")


def _unique_object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "Duplicate JSON property.")
    return obj


def read_json(path):
    text = sys.stdin.read() if path == "-" else Path(path).read_text(encoding="utf-8-sig")
    return json.loads(text, object_pairs_hook=_unique_object, parse_constant=_invalid_number)


def _invalid_number(_):
    raise ValueError("Invalid JSON number")


def result(columns, rows, engine="python", notes=()):
    return {"engine": engine, "columns": columns, "rows": rows, "row_count": len(rows),
            "total_rows": len(rows), "truncated": False, "notes": list(dict.fromkeys(notes))}


def run(parser, analyze):
    command = Path(parser.prog).stem
    try:
        output = analyze(parser.parse_args())
        print(json.dumps({"command": command, **output}, allow_nan=False))
        return 0
    except ToolError as exc:
        error = {"code": exc.code, "message": str(exc), "remedy": exc.remedy}
    except ImportError:
        error = {"code": "CAPABILITY_NOT_AVAILABLE", "message": "Missing Python dependency.",
                 "remedy": "Install the dependencies for this mode or use the Spark SQL handoff."}
    except (ValueError, OSError, RecursionError, OverflowError):
        error = {"code": "INPUT_ERROR", "message": "Cannot read input.",
                 "remedy": "Check the path, permissions and input format."}
    except Exception as exc:  # noqa: BLE001 - keep dependency diagnostics and user data out of stdout
        error = {"code": "TOOL_ERROR", "message": f"Unexpected {type(exc).__name__}.",
                 "remedy": "Report the command with a sanitized example."}
    print(json.dumps({"command": command, "error": error}))
    return 1
