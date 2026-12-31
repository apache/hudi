# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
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
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
"""Classify one stack trace or log excerpt without echoing source text."""

import json
import re
import sys
from pathlib import Path

from diagnostic_cli import DiagnosticError, Parser, result, run

CATALOG = Path(__file__).resolve().parents[3] / "knowledge-base/lists/failure-patterns.json"


def classify(text):
    try:
        entries = json.loads(CATALOG.read_text(encoding="utf-8"))["entries"]
    except FileNotFoundError:
        raise DiagnosticError(
            "CATALOG_MISSING",
            "Missing knowledge-base/lists/failure-patterns.json.",
            "Install the knowledge-base directory alongside skills.",
        ) from None
    for depth, cause in enumerate(reversed(text.split("Caused by:"))):
        # A bare wrapper class adds no context to an unmatched cause.
        if depth and re.fullmatch(r"[\w.$]+", cause.strip()):
            continue
        first_frame = re.search(r"\bat (org\.apache\.hudi\.[^\s(]+)", cause)
        frame = first_frame.group(1) if first_frame else ""
        for entry in entries:
            if re.search(entry["signature"], cause) and re.search(entry.get("frame", ""), frame):
                return entry
    return None


def main():
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--log", default="-", help="Local log excerpt, or - for stdin")
    args = parser.parse_args()
    text = sys.stdin.read() if args.log == "-" else Path(args.log).read_text(encoding="utf-8")
    if not text.strip():
        parser.error("Supply one non-empty trace or log excerpt.")
    match = classify(text)
    columns = ["pattern", "phase", "debugger", "cause", "mitigations"]
    if not match:
        return result(columns, [], notes=["Unclassified. Check the innermost cause and first Hudi frame."])
    notes = ["Unverified pattern. Confirm it against the failure catalog."] if match.get("verified") is False else []
    row = [match["id"], *(match[key] for key in columns[1:])]
    return result(columns, [row], notes=notes)


if __name__ == "__main__":
    raise SystemExit(run("failure_classify", main))
