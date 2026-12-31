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

"""Read one operation and a snapshot of its evidence. Local adapter pending #21205."""

import argparse
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit

SERVICES = ("compaction", "clustering")
TARGETED = (*SERVICES, "rollback", "restore", "create-savepoint", "delete-savepoint")
FILE_ACTIONS = (*SERVICES, "rollback", "restore", "clean")
ACTIONS = (*TARGETED, "schedule-compaction", "schedule-clustering", "clean", "archive",
           "update-properties", "repair-orphan-files")

PLAN_HELP = """
Supply one JSON object for a Hudi table, e.g. {"table":"db.orders","action":"clean"}.
Omit unknown evidence. Empty arrays mean verified empty. Missing checks stop the runbook.

Common evidence
  properties          String map from show_table_properties including hoodie.table.name, hoodie.table.type,
                      hoodie.table.version, hoodie.database.name where set and the keys to preview.
                      Qualify table with its stored database. Check the catalog location.
  writer_version      Effective hoodie.write.table.version as an integer (6, 8, 9 or 10).
  pending             All show_inflight_commits rows (instant_time, action, state).
                      For replacecommit, verify is_clustering with show_clustering.
  heartbeats          All heartbeats_list rows (instant, last_updated_ms). If nonempty, include
                      observed_at_ms and heartbeat_timeout_ms (interval times tolerable misses).
  writers_stopped     Set true after verifying all writers and service jobs have stopped.
  lock_held           Set false only after verifying no lock is held at the provider.
  complete            Set true only for a current, consistent and untruncated snapshot.

Action evidence (use requested instant strings and table-relative file names)
  schedule-compaction, schedule-clustering   Schedule only. Inspect the resulting plan separately.
  compaction, clustering                    instant and files from the requested plan.
  clean                                     files, retain_commits and readers_safe.
  archive                                   archive_instants, commits, cleans, rollbacks, savepoints,
                                            retain_commits < min_commits < max_commits, readers_safe
                                            and archive_beyond_savepoint when crossing a savepoint.
  rollback                                  instant, commits, savepoints, files and readers_safe.
                                            For a completed write supply cleans from show_cleans.
                                            After a later clean, verify prior_files_intact against
                                            the previous snapshot's files. For a pending write
                                            confirm target_abandoned instead.
  create-savepoint                          instant, commits, savepoints, readers_safe and earliest_commit_to_retain
                                            from show_cleans (first completed write if no clean has run).
  delete-savepoint                          instant, savepoints and owner confirmation via savepoint_released.
  restore                                   instant, commits, savepoints, files, rollbacks, readers_safe,
                                            archive_beyond_savepoint=false, metadata_restore (absent, retain
                                            or delete) and restore_instants in Hudi restore order.
                                            Reconcile omitted later requests against completion order.
  repair-orphan-files                       Dry run only.
  update-properties                         changes maps hoodie.* keys to strings. Preview only.

Use completed active history for commits, cleans and rollbacks. Verify readers_safe against
reader and recovery windows. Never infer restore scope from requested times alone.
REVIEW requires fresh checks and explicit confirmation. Stop on BLOCKED or UNKNOWN.
PREVIEW_ONLY never provides a mutation. File lists are evidence, not SQL filters.
"""


class InvalidPlan(ValueError):
    pass


class TableError(Exception):
    def __init__(self, code, message, remedy):
        super().__init__(message)
        self.code = code
        self.remedy = remedy


def require(condition, message):
    if not condition:
        raise InvalidPlan(message)


def unique_keys(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "Duplicate JSON key.")
    return obj


def check_instant(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9]+", value),
            "Use a single requested instant as a string of digits.")


def table_properties(path):
    """Use the binding for storage access. Never parse hoodie.properties or timeline files."""
    uri = urlsplit(path)
    require(path.strip() and uri.username is None and not uri.query and not uri.fragment,
            "Supply a table location without embedded credentials.")
    if not uri.scheme:
        try:
            Path(path).stat()
        except FileNotFoundError as exc:
            raise TableError("TABLE_NOT_FOUND", "Local table path does not exist.",
                             "Check the registered table location.") from exc
    try:
        from hudi import HudiTable

        return HudiTable(path).hudi_options()
    except Exception as exc:
        # Storage errors can include credentials or contents of the supplied table.
        raise TableError("CAPABILITY_NOT_AVAILABLE", "Cannot read this table with hudi-rs.",
                         "Check hudi==0.7.0, the table location and access, or export properties from Spark.") from exc


def check_plan(plan, path):
    require(isinstance(plan, dict), "Expected one JSON object.")
    table = plan.get("table")
    require(isinstance(table, str) and re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?", table, re.ASCII),
            "Supply a registered table name such as db.orders.")
    action = plan.get("action")
    require(action in ACTIONS, "Choose an action from " + ", ".join(ACTIONS) + ".")
    if action in TARGETED:
        check_instant(plan.get("instant"))
    else:
        require("instant" not in plan, "This action cannot be scoped to an instant.")
    if plan.get("format", "hudi") != "hudi":
        raise TableError("CAPABILITY_NOT_AVAILABLE", "These procedures support Hudi tables only.",
                         "For Iceberg use the catalog and snapshot procedures.")
    if action not in FILE_ACTIONS:
        require("files" not in plan, "This action cannot target files.")
    if action != "archive":
        require(not plan.keys() & {"archive_instants", "min_commits", "max_commits"},
                "Only archive accepts an archive window and candidate instants.")
    if action not in ("archive", "rollback"):
        require("cleans" not in plan, "Only archive and rollback accept clean history.")
    if action != "rollback":
        require("prior_files_intact" not in plan, "Only rollback accepts prior_files_intact.")
    if action not in ("clean", "archive"):
        require("retain_commits" not in plan, "This action does not accept a retention override.")
    if action == "restore":
        if "metadata_restore" in plan:
            require(plan["metadata_restore"] in ("absent", "retain", "delete"),
                    "Use absent, retain or delete for metadata_restore.")
    else:
        require(not plan.keys() & {"restore_instants", "metadata_restore"}, "Unexpected restore evidence.")
    if "earliest_commit_to_retain" in plan:
        check_instant(plan["earliest_commit_to_retain"])
    if action == "update-properties":
        changes = plan.get("changes")
        require(isinstance(changes, dict) and changes, "Supply at least one proposed property.")
        for key, value in changes.items():
            require(re.fullmatch(r"hoodie\.[A-Za-z0-9_.-]+", key) and isinstance(value, str),
                    "Expected a hoodie.* property name and a string value.")
    else:
        require("changes" not in plan, "Only update-properties accepts changes.")

    check_evidence(plan)
    if path is not None:
        require("properties" not in plan, "Choose --path or properties.")
        plan["properties"] = table_properties(path)
    props = plan.get("properties", {})
    require(isinstance(props, dict) and all(isinstance(v, str) for v in props.values()),
            "Use string values from show_table_properties.")
    name = table.split(".")
    require(props.get("hoodie.table.name", name[-1]) == name[-1], "Stored table name does not match the plan.")
    if props.get("hoodie.database.name"):
        require(len(name) == 2 and props["hoodie.database.name"] == name[0],
                "Qualify the table with the stored database name.")


def check_evidence(plan):
    flags = ("complete", "writers_stopped", "lock_held", "readers_safe", "archive_beyond_savepoint",
             "target_abandoned", "savepoint_released", "prior_files_intact")
    numbers = ("writer_version", "observed_at_ms", "heartbeat_timeout_ms",
               "retain_commits", "min_commits", "max_commits")
    instant_lists = ("commits", "savepoints", "archive_instants", "restore_instants", "rollbacks", "cleans")
    lists = ("pending", "heartbeats", "files", *instant_lists)
    allowed = {"format", "action", "table", "instant", "changes", "properties",
               "metadata_restore", "earliest_commit_to_retain", *flags, *numbers, *lists}
    require(plan.keys() <= allowed, "Unexpected plan field. See the input reference.")
    for key in flags:
        require(key not in plan or isinstance(plan[key], bool), f"Expected a boolean for {key}.")
    for key in numbers:
        if key in plan:
            require(type(plan[key]) is int and plan[key] > 0, f"Expected a positive integer for {key}.")
            if key.endswith("_commits"):
                require(plan[key] <= 2147483647, "Commit counts must fit a Spark SQL INT.")
    for key in lists:
        require(isinstance(plan.get(key, []), list), f"Expected an array for {key}.")
    for row in plan.get("pending", []):
        require(isinstance(row, dict) and row.get("state") in ("REQUESTED", "INFLIGHT")
                and isinstance(row.get("action"), str) and re.fullmatch("[a-z_]+", row["action"]),
                "Use pending rows from show_inflight_commits.")
        check_instant(row.get("instant_time"))
        if "is_clustering" in row:
            require(row["action"] == "replacecommit" and isinstance(row["is_clustering"], bool),
                    "Only replacecommit accepts a boolean is_clustering.")
    for row in plan.get("heartbeats", []):
        require(isinstance(row, dict) and type(row.get("last_updated_ms")) is int
                and row["last_updated_ms"] > 0, "Expected a heartbeat modification time in milliseconds.")
        check_instant(row.get("instant"))
    for key in instant_lists:
        for instant in plan.get(key, []):
            check_instant(instant)
    for path in plan.get("files", []):
        require(isinstance(path, str) and path.strip() and path.isprintable()
                and not {"", ".", ".."}.intersection(path.split("/"))
                and not any(c in path for c in ":?#*[]{}\\"),
                "Supply concrete table-relative file names without globs or credentials.")
    for key in (*instant_lists, "files"):
        items = plan.get(key, [])
        require(len(set(items)) == len(items), f"Duplicate entries in {key}.")


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise InvalidPlan("Supply --plan FILE or --plan - for standard input.")


def run(command, description, columns, evaluate):
    parser = Parser(description=description, allow_abbrev=False, formatter_class=argparse.RawDescriptionHelpFormatter,
                    epilog=PLAN_HELP + "\nColumns: " + ", ".join(columns))
    parser.add_argument("--plan", required=True, help="Local JSON evidence or - for stdin")
    parser.add_argument("--path", help="Read properties with hudi==0.7.0 (versions 6, 8, 9). Export v10 from Spark.")
    try:
        args = parser.parse_args()
        data = sys.stdin.read() if args.plan == "-" else Path(args.plan).read_text(encoding="utf-8-sig")
        plan = json.loads(data, object_pairs_hook=unique_keys)
        check_plan(plan, args.path)
        status, rows = evaluate(plan)
        props = plan.get("properties", {})
        table = {"name": plan["table"], "path": args.path, "type": props.get("hoodie.table.type"),
                 "version": props.get("hoodie.table.version")}
        result = {"command": command, "engine": "python", "table": table, "action": plan["action"],
                  "status": status, "columns": columns, "rows": rows, "row_count": len(rows),
                  "total_rows": len(rows), "truncated": False}
        print(json.dumps(result, allow_nan=False))
        return 0
    except TableError as exc:
        code, message, remedy = exc.code, str(exc), exc.remedy
    except InvalidPlan as exc:
        code, message = "INVALID_ARGUMENT", str(exc)
        remedy = "Run with --help to check the operation plan fields."
    except (ValueError, OSError, RecursionError):
        code, message = "INPUT_ERROR", "Cannot read the JSON plan."
        remedy = "Check the file path, permissions and JSON syntax."
    print(json.dumps({"command": command, "error": {"code": code, "message": message, "remedy": remedy}}))
    return 1
