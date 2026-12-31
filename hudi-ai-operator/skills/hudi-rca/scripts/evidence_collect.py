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
"""List evidence for one symptom or gather selected artifacts into a new local directory."""

import json
import shutil
from pathlib import Path

from diagnostic_cli import DiagnosticError, Parser, instant, result, run, table_path
from heartbeats_list import heartbeats
from locks_audit import audit
from markers_list import markers
from table_files import TableFiles

LOCATIONS = {
    "driver": "Driver or Flink JobManager log for the failing attempt",
    "engine": "Spark event log or Flink task log for the same job",
    "writer": "Effective writer properties with credentials removed",
    "incoming": "Source Avro schema for the failing batch",
    "plan": "Query plan and filters from the failing reader",
    "health": "Read-only table health checker JSON",
    "catalog": "Catalog sync log and registered table location",
    "table": ".hoodie/hoodie.properties (table identity only)",
    "markers": ".hoodie/.temp/<instant>",
    "heartbeats": ".hoodie/.heartbeat",
    "locks": ".hoodie/.locks",
}
NEEDED = {
    "write": ["writer", "markers", "heartbeats"],
    "concurrency": ["writer", "heartbeats", "locks"],
    "schema": ["writer", "incoming"],
    "read": ["plan", "health"],
    "metadata": ["health", "writer"],
    "table-service": ["health", "writer", "heartbeats"],
    "catalog-sync": ["catalog", "writer"],
}
AUTOMATIC = {"table", "markers", "heartbeats", "locks"}


def collect_table(kind, table, requested):
    if kind == "table":
        return table.info
    if kind == "markers":
        return markers(table, requested)
    if kind == "heartbeats":
        return heartbeats(table)
    return audit(table)


def main():
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--symptom", choices=NEEDED, required=True)
    parser.add_argument("--path", type=table_path, help="Table to inspect")
    parser.add_argument("--instant", type=instant, help="Requested time for write markers")
    parser.add_argument("--output", type=Path, help="Create a private directory. Omit for a checklist only.")
    parser.add_argument(
        "--artifact",
        action="append",
        default=[],
        metavar="KIND=FILE",
        help="Copy a local, already sanitized artifact verbatim. Repeat for other kinds.",
    )
    args = parser.parse_args()
    kinds = ["driver", "engine", "table", *NEEDED[args.symptom]]
    supplied = {}
    for item in args.artifact:
        kind, _, path = item.partition("=")
        if kind not in kinds or kind in AUTOMATIC or kind in supplied or not path or not args.output:
            parser.error("Use --output and one KIND=FILE per requested local artifact.")
        supplied[kind] = Path(path)

    table = None
    table_status = "needed"
    if args.output:
        folder = args.output.resolve()
        if ".hoodie" in folder.parts or any((p / ".hoodie").exists() for p in folder.parents):
            parser.error("Choose an evidence directory outside all tables.")
        if args.output.is_symlink() or folder.exists():
            parser.error("The output directory must be new.")
        if args.path:
            try:
                table = TableFiles(args.path)
            except DiagnosticError as exc:
                table_status = exc.code
            except (OSError, ValueError):
                table_status = "unavailable"
        folder.mkdir(mode=0o700)

    rows = []
    for kind in kinds:
        status, filename = "needed", None
        if kind in supplied:
            source = supplied[kind]
            if source.is_symlink() or not source.is_file():
                status = "unavailable"
            else:
                try:
                    shutil.copyfile(source, folder / kind)
                    status, filename = "collected", kind
                except PermissionError:
                    status = "unavailable"
        elif kind in AUTOMATIC and not table:
            status = table_status
        elif table and kind in AUTOMATIC and (kind != "markers" or args.instant):
            try:
                data = collect_table(kind, table, args.instant)
            except DiagnosticError as exc:
                status = exc.code
            except (OSError, ValueError):
                status = "unavailable"
            else:
                filename = kind + ".json"
                (folder / filename).write_text(json.dumps(data) + "\n", encoding="utf-8")
                status = "collected"
        rows.append([kind, LOCATIONS[kind], status, filename])
    return result(["evidence", "usual_location", "status", "file"], rows, table.info if table else None)


if __name__ == "__main__":
    raise SystemExit(run("evidence_collect", main))
