# /// script
# requires-python = ">=3.10"
# dependencies = ["javaproperties==0.8.2","pyarrow>=18.1.0"]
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
"""Show storage lock audit status and validate recorded acquisition windows."""

import json
from bisect import bisect_left
from pathlib import Path

from diagnostic_cli import DiagnosticError, result, run, table_parser
from table_files import TableFiles

PROVIDER = "hoodie.write.lock.provider"


def audit_enabled(table):
    try:
        with table.fs.open_input_stream(
            table.meta + "/.locks/audit_enabled.json", compression=None
        ) as stream:
            config = json.load(stream)
    except FileNotFoundError:
        return False
    if not isinstance(config, dict):
        raise DiagnosticError(
            "INVALID_AUDIT", "Invalid lock audit configuration.", "Check .hoodie/.locks/audit_enabled.json."
        )
    return str(config.get("STORAGE_LOCK_AUDIT_SERVICE_ENABLED", False)).lower() == "true"


def window(lines):
    """Match LockAuditingCommand.parseAuditFile, including the two timestamp fallbacks."""
    first = start = end = None
    for line in lines:
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(entry, dict) or not isinstance(entry.get("timestamp"), int):
            continue
        if first is None:
            first = entry
        if entry.get("state") == "START" and start is None:
            start = entry["timestamp"]
        if entry.get("state") == "END":
            end = entry["timestamp"]
        expiration = entry.get("lockExpiration")
    if first is None:
        return None
    acquired = start if start is not None else first.get("transactionStartTime")
    until = end if end is not None else expiration
    if not isinstance(acquired, int) or not isinstance(until, int):
        return None
    return acquired, until, end is None


def audit(table, limit=-1, writer_props=None):
    provider = table.properties.get(PROVIDER)
    if writer_props:
        import javaproperties

        provider = javaproperties.loads(writer_props.read_bytes()).get(PROVIDER, provider)

    windows, malformed = [], []
    for entry in table.files(".locks/audit"):
        if entry.base_name.endswith(".jsonl"):
            parsed = window(table.lines(entry.path))
            if parsed is None:
                malformed.append(entry.base_name)
            else:
                windows.append((*parsed, entry.base_name))

    # Count all later starts strictly before each end, including nested intervals.
    # Keep one witness per window to bound the output even if every pair overlaps.
    windows.sort()
    starts = [start for start, *_ in windows]
    overlaps = []
    unclosed = []
    count = 0
    for i, (_, end, missing_end, name) in enumerate(windows):
        if missing_end:
            unclosed.append(name)
        conflicts = bisect_left(starts, end, lo=i + 1) - i - 1
        if conflicts:
            count += conflicts
            overlaps.append([name, windows[i + 1][3]])

    status = "FAILED" if count or malformed else "WARNING" if unclosed else "PASSED"
    columns = [
        "provider",
        "audit_enabled",
        "validation",
        "transactions",
        "overlap_count",
        "overlap_examples",
        "unclosed",
        "unparseable",
    ]
    cap = None if limit == -1 else limit
    row = [
        provider,
        audit_enabled(table),
        status,
        len(windows),
        count,
        overlaps[:cap],
        unclosed[:cap],
        malformed[:cap],
    ]
    return result(
        columns,
        [row],
        table.info,
        limit,
        [
            (
                f"Missing END: {len(unclosed)}. Unparseable files: {len(malformed)}. "
                "The limit applies to each list of examples."
            )
        ],
    )


def main():
    parser = table_parser(__doc__)
    parser.add_argument(
        "--writer-props", type=Path, help="Local Java properties file with the writer's lock provider"
    )
    args = parser.parse_args()
    return audit(TableFiles(args.path), args.limit, args.writer_props)


if __name__ == "__main__":
    raise SystemExit(run("locks_audit", main))
