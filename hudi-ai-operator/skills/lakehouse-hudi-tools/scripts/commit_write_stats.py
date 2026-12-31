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
# dependencies = ["hudi==0.7.0"]
# ///
"""The totals of one commit: records and bytes written, inserts, updates, deletes, write errors
and the time its writers recorded.

One row. ``avg_record_size`` is bytes over records rounded up, as the Spark SQL procedure
``show_commit_write_stats`` computes it, and null when no record was written (the procedure
then gives 0 with no bytes, and Long.MAX_VALUE with some). The time columns add up the
``runtimeStats`` of the write statistics. hudi-rs does not decode ``runtimeStats`` from a
commit on the active timeline of table version 8 or later, so they are null there, with a
warning; the archived commits of the same table carry them.

Replaces hudi-cli ``commit show_write_stats``; matches ``show_commit_write_stats``.
"""

import sys

import lakehouse_tool as lt
import timeline_support as ts

COMMAND = "commit_write_stats"
COLUMNS = ["instant", "action", "completion_time", "timeline", "operation_type",
           "total_bytes_written", "total_records_written", "total_inserts", "total_updates",
           "total_deletes", "total_errors", "avg_record_size", "total_files_written",
           "total_partitions_written", "total_scan_time_ms", "total_create_time_ms",
           "total_upsert_time_ms"]
RUNTIME_FIELDS = ("totalScanTime", "totalCreateTime", "totalUpsertTime")


def parser():
    p = lt.Parser(prog="commit_write_stats.py", description=__doc__.split("\n\n")[0])
    p.add_path()
    p.add_argument("--commit", required=True, type=lt.instant_time,
                   help="The completed commit's instant time.")
    ts.add_include_archived(p)
    return p


def ceil_div(numerator, denominator):
    """Math.ceil(numerator / denominator) on whole numbers; None with nothing to divide by."""
    if denominator <= 0:
        return None
    return -(-numerator // denominator)


def runtime_totals(metadata):
    """(sum of each runtimeStats field over the write statistics that record it, else None;
    whether some write statistic has no runtimeStats)."""
    totals = dict.fromkeys(RUNTIME_FIELDS)
    missing = False
    for stat in ts.all_stats(ts.write_stats(metadata)):
        runtime = stat.get("runtimeStats")
        if not runtime:
            missing = True
            continue
        if not isinstance(runtime, dict):
            raise lt.ToolError("TABLE_NOT_READABLE", "A write statistic's runtimeStats is not "
                               "an object.", "The instant file may be corrupt; inspect it with "
                               "timeline_inspect.py --instant.")
        for field in RUNTIME_FIELDS:
            if runtime.get(field) is not None:
                totals[field] = (totals[field] or 0) + ts.num(runtime, field)
    return [totals[f] for f in RUNTIME_FIELDS], missing


def execute(args):
    table = ts.open_table(args.path, archived=args.include_archived)
    timeline = ts.timeline_of(table)
    entry = ts.find_commit(timeline, args.commit, args.include_archived)
    metadata = ts.read_metadata(timeline, entry)
    totals = ts.commit_totals(metadata)
    runtime, runtime_missing = runtime_totals(metadata)
    row = [entry.instant, entry.action, entry.completion_time, entry.timeline,
           (metadata or {}).get("operationType"), totals["bytes"], totals["records"],
           totals["inserts"], totals["updates"], totals["deletes"], totals["errors"],
           ceil_div(totals["bytes"], totals["records"]), totals["files"],
           totals["partitions"]] + runtime
    gaps = ts.completion_time_gaps(table, [entry])
    warnings = [] if metadata is not None else [ts.empty_warning(entry)]
    version = int(lt.table_options(table).get("hoodie.table.version") or 0)
    if runtime_missing and entry.timeline == ts.ACTIVE and version >= 8:
        warnings.append("hudi-rs does not return the runtimeStats of a write statistic from a "
                        "commit on the active timeline of table version 8 or later, so the time "
                        "columns are null or partial for this commit.")
    gaps.append(lt.gap(
        "Duration from request to completion", ts.TRACKED["completion_time"],
        "hudi-rs gives the completion time as a timeline string only, without the epoch value "
        "it gives for the requested time, so the tool does not compute how long the commit "
        "took."))
    return lt.result(COLUMNS, [row], table=lt.table_identity(table), gaps=gaps,
                     warnings=warnings)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
