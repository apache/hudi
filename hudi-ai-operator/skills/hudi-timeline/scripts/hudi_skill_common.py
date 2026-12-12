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
"""Shared plumbing for hudi-timeline scripts.

Every command script in this skill uses this module for three things, so that all
commands look the same to the agent:

1. The output form: one JSON object on stdout with ``columns``, ``rows``, ``row_count``,
   ``total_rows`` and ``truncated``.
2. The error form: one JSON object on stdout with ``error.code``, ``error.message`` and
   ``error.remedy``, and a non-zero exit code.
3. Opening the table through hudi-rs and reading the completed commits timeline.

Rule for this module and every script beside it: no Hudi format logic. Instants, commit
metadata and file slices come from hudi-rs (the ``hudi`` package). Nothing here reads a
timeline file, a log block, an HFile or an Avro instant directly.
"""

import json
import sys

# Table versions the pinned hudi-rs release reads. Other versions go to the procedure.
HUDI_RS_TABLE_VERSIONS = {"6", "8", "9"}
NULL_COMMIT = "null"

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_NEEDS_SPARK = 3


class SkillError(Exception):
    """A failure the agent should relay as-is. ``call`` is a Spark SQL statement to offer."""

    def __init__(self, code, message, remedy, call=None, exit_code=EXIT_ERROR):
        super().__init__(message)
        self.code, self.message, self.remedy = code, message, remedy
        self.call, self.exit_code = call, exit_code


def emit_result(command, engine, table_info, columns, rows, limit=-1, notes=None):
    """Print the fixed output form. ``limit`` caps the rows printed; -1 prints all."""
    total = len(rows)
    if limit > 0:
        rows = rows[:limit]
    out = {
        "command": command,
        "engine": engine,
        "table": table_info,
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "total_rows": total,
        "truncated": len(rows) < total,
    }
    if notes:
        out["notes"] = notes
    json.dump(out, sys.stdout)
    sys.stdout.write("\n")
    return EXIT_OK


def emit_error(command, err):
    body = {"code": err.code, "message": err.message, "remedy": err.remedy}
    if err.call:
        body["call"] = err.call
    json.dump({"command": command, "error": body}, sys.stdout)
    sys.stdout.write("\n")
    return err.exit_code


def run(command, main):
    """Entry point wrapper: turns every failure into the fixed error form."""
    try:
        code = main()
    except SkillError as e:
        code = emit_error(command, e)
    except Exception as e:  # noqa: BLE001 - the agent must always get JSON back
        code = emit_error(command, SkillError(
            "UNEXPECTED", "%s: %s" % (type(e).__name__, e),
            "Report this with the command and table version."))
    sys.exit(code)


def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def procedure_call(name, table_name, **args):
    """The Spark SQL statement for a procedure, to offer when hudi-rs cannot serve a command."""
    parts = ["table => " + sql_literal(table_name or "<catalog_table_name>")]
    for key, value in args.items():
        if value is None:
            continue
        parts.append("%s => %s" % (key, value if isinstance(value, int) else sql_literal(value)))
    return "CALL %s(%s)" % (name, ", ".join(parts))


def open_table(path, fallback_call):
    """Open a table with hudi-rs, or raise the error that sends the user to the procedure."""
    try:
        from hudi import HudiTable
    except ImportError:
        raise SkillError(
            "DEPENDENCY_MISSING", "The 'hudi' Python package (hudi-rs) is not installed.",
            "Run the script with 'uv run', or install it: pip install hudi==0.6.0")
    try:
        table = HudiTable(path)
        options = table.hudi_options()
    except Exception as e:  # noqa: BLE001
        raise SkillError(
            "TABLE_NOT_READABLE", "hudi-rs could not open the table at %s: %s" % (path, e),
            "Check the path and read access. If the table is newer than hudi-rs supports, "
            "run the procedure on Spark instead.",
            call=fallback_call(None))
    version = options.get("hoodie.table.version")
    info = {
        "path": path,
        "name": options.get("hoodie.table.name"),
        "type": options.get("hoodie.table.type"),
        "version": version,
    }
    if version not in HUDI_RS_TABLE_VERSIONS:
        raise SkillError(
            "TABLE_VERSION_NEEDS_SPARK",
            "Table version %s is not readable by hudi-rs (reads %s)."
            % (version, ", ".join(sorted(HUDI_RS_TABLE_VERSIONS))),
            "Run the procedure on Spark.", call=fallback_call(info["name"]),
            exit_code=EXIT_NEEDS_SPARK)
    return table, info


def completed_commits(table):
    """Completed commit, deltacommit, replacecommit and clustering instants, newest first.

    Same set as HoodieTimeline#getCommitsTimeline().filterCompletedInstants() in Java.
    """
    timeline = table.get_timeline()
    seen, instants = set(), []
    for getter in ("get_completed_commits", "get_completed_deltacommits",
                   "get_completed_replacecommits", "get_completed_clustering_commits"):
        for instant in getattr(timeline, getter)():
            key = (instant.timestamp, instant.action)
            if key not in seen:
                seen.add(key)
                instants.append(instant)
    instants.sort(key=lambda i: i.timestamp, reverse=True)
    return timeline, instants


def write_stats(timeline, instant):
    """partition path -> list of write stats (dicts) for one completed instant."""
    metadata = json.loads(timeline.get_instant_metadata_in_json(instant))
    return metadata.get("partitionToWriteStats") or {}


def num(stat, field):
    return int(stat.get(field) or 0)


def sort_rows(rows, columns, sort_by, descending):
    if not sort_by:
        return rows
    if sort_by not in columns:
        raise SkillError("BAD_ARGUMENT", "Unknown sort column '%s'." % sort_by,
                         "Use one of: " + ", ".join(columns))
    idx = columns.index(sort_by)
    return sorted(rows, key=lambda r: r[idx], reverse=descending)
