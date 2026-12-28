#!/usr/bin/env python3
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

# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi>=0.8.0"]
# ///
"""Check a pending compaction plan against the files on storage.

One row per file group in the plan, valid or not with the first problem found. For each file
group it checks, as hudi-cli compaction validate does: that the file group exists and is under
this compaction, that the planned base file is the base file of the file slice before the
compaction, that every planned log file is in that slice, and that the slice holds no log file
that the plan leaves out. A completed compaction is reported as already compacted.
"""

import os
import posixpath
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compaction_show  # noqa: E402
import lakehouse_tool as lt  # noqa: E402
import service_instants as si  # noqa: E402

COMMAND = "compaction_validate"
COLUMNS = ["partition", "file_id", "base_instant", "base_file", "log_file_count", "valid",
           "error"]
# List storage, as hudi-cli does, so that a file the metadata table still names but storage
# lost is caught.
LIST_STORAGE = {"hoodie.metadata.enable": "false"}


def parser():
    p = lt.Parser(prog=COMMAND + ".py", description=__doc__.splitlines()[0])
    p.add_path()
    p.add_argument("--instant", type=lt.instant_time, required=True,
                   help="The pending compaction to check.")
    p.add_argument("--partition", help="Only file groups of this partition.")
    p.add_limit()
    return p


def _names(paths):
    return [posixpath.basename(p) for p in paths or [] if p]


def check(table, instant, op):
    """None when the operation is valid, else the first problem found."""
    partition = op.get("partitionPath") or ""
    file_id = op.get("fileId")
    group = lt.hudi_call("reading file group %s" % file_id, table.get_file_group, partition,
                         file_id)
    if group is None:
        return "File group %s is not in partition '%s'." % (file_id, partition)
    if group.replaced_instant:
        return ("File group %s was replaced by instant %s, so the compaction has nothing to "
                "compact in it." % (file_id, group.replaced_instant))
    if group.pending_compaction_instant != instant:
        return ("File group %s is not under compaction %s (pending compaction: %s)."
                % (file_id, instant, group.pending_compaction_instant or "none"))
    slices = list(group.file_slices)
    at = [n for n, s in enumerate(slices) if s.base_instant_time == instant]
    if not at or at[0] == 0:
        return "File group %s has no file slice before compaction %s." % (file_id, instant)
    before = slices[at[0] - 1]
    planned_base = posixpath.basename(op.get("dataFilePath") or "")
    if planned_base and planned_base != before.base_file_name:
        return ("Planned base file %s is not the file slice's base file (%s): it is missing or "
                "was replaced." % (planned_base, before.base_file_name or "none"))
    planned_logs = set(_names(op.get("deltaFilePaths")))
    slice_logs = set(before.log_file_names)
    missing = sorted(planned_logs - slice_logs)
    if missing:
        return "Planned log files are missing: %s." % ", ".join(missing)
    extra = sorted(slice_logs - planned_logs)
    if extra:
        return ("Log files written before the compaction was requested are not in the plan: "
                "%s." % ", ".join(extra))
    return None


def execute(args):
    table, timeline = si.open_with(args.path, dict(LIST_STORAGE, **{si.ARCHIVED_OPTION: "true"}))
    si.require_api(table, "HudiTable", ("get_file_group",))
    identity = lt.table_identity(table)
    if not si.is_mor(table):
        raise lt.ToolError("INSTANT_NOT_FOUND",
                           "%s is a copy-on-write table, which has no compactions."
                           % identity.get("name"),
                           "Compaction applies to merge-on-read tables only.")
    pending = [e for e in si.active_entries(timeline, ["compaction"]) if e.time == args.instant]
    if not pending:
        completed = [e for e in si.active_entries(timeline, ["commit"])
                     + si.archived_entries(timeline, ["compaction", "commit"])
                     if e.time == args.instant and not e.pending
                     and compaction_show.is_compaction(timeline, e)]
        if completed:
            raise lt.ToolError("INSTANT_NOT_FOUND",
                               "No pending compaction at %s: that compaction is already "
                               "completed, so its file groups are compacted." % args.instant,
                               "Validate a pending compaction; list them with "
                               "compaction_show.py --state pending.")
        raise lt.ToolError("INSTANT_NOT_FOUND",
                           "No pending compaction at %s." % args.instant,
                           "List pending compactions with compaction_show.py --state pending.")
    entry = pending[0]
    plan = si.metadata(timeline, entry.instant)
    if plan is None:
        missing = si.gap(si.PLAN_OF_LATER_STATE)
        raise lt.ToolError("CAPABILITY_NOT_AVAILABLE",
                           "The plan of compaction %s (%s) is not readable through hudi-rs: %s."
                           % (entry.time, entry.state, missing["capability"].lower()),
                           "Tracked in %s. Meanwhile run hudi-cli 'compaction validate "
                           "--instant %s'." % (missing["tracked_in"], entry.time))
    rows = []
    for op in plan.get("operations") or []:
        partition = op.get("partitionPath") or ""
        if args.partition is not None and partition != args.partition.strip("/"):
            continue
        problem = check(table, args.instant, op)
        rows.append([partition, op.get("fileId"), op.get("baseInstantTime"),
                     posixpath.basename(op.get("dataFilePath") or "") or None,
                     len(op.get("deltaFilePaths") or []), problem is None, problem])
    return lt.result(COLUMNS, rows, table=identity, limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
