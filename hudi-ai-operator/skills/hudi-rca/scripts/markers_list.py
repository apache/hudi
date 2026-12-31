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
"""List direct and timeline-server markers for one write instant."""

import re
from pathlib import PurePosixPath

from diagnostic_cli import DiagnosticError, instant, result, run, table_parser
from table_files import TableFiles


def markers(table, requested, limit=-1):
    from pyarrow.fs import FileType

    folder = f".temp/{requested}"
    prefix = f"{table.meta}/{folder}/"
    names = set()
    for entry in table.files(folder, recursive=True):
        relative = entry.path.removeprefix(prefix)
        if re.fullmatch(r"MARKERS[0-9]+", relative):
            names.update(table.lines(entry.path))
        elif ".marker." in entry.base_name and not entry.base_name.endswith(".crc"):
            names.add(relative)
    if not names and table.fs.get_file_info(prefix.rstrip("/")).type != FileType.Directory:
        raise DiagnosticError(
            "INSTANT_NOT_FOUND",
            "No marker directory for the requested instant.",
            "Check the requested time. Completed writes usually remove their markers.",
        )

    rows = []
    for name in sorted(names):
        target, _, operation = name.rpartition(".marker.")
        if (
            not target
            or operation not in {"CREATE", "MERGE", "APPEND"}
            or name.startswith("/")
            or ".." in PurePosixPath(name).parts
        ):
            raise DiagnosticError("INVALID_MARKER", "Malformed marker path.", "Check the marker files.")
        rows.append([requested, name, operation, target, None])

    # APPEND can name a base file rather than the log a writer appended to.
    selected = rows[:limit] if limit > 0 else rows
    visible = [row for row in selected if row[2] != "APPEND"]
    for offset in range(0, len(visible), 512):
        batch = visible[offset : offset + 512]
        paths = [f"{table.base}/{row[3]}" for row in batch]
        for row, info in zip(batch, table.fs.get_file_info(paths)):
            row[4] = info.is_file
    return result(
        ["instant", "marker", "operation", "target", "target_exists"],
        rows,
        table.info,
        limit,
        ["File presence does not establish commit success. APPEND targets are not probed."],
    )


def main():
    parser = table_parser(__doc__)
    parser.add_argument("--instant", type=instant, required=True)
    args = parser.parse_args()
    return markers(TableFiles(args.path), args.instant, args.limit)


if __name__ == "__main__":
    raise SystemExit(run("markers_list", main))
