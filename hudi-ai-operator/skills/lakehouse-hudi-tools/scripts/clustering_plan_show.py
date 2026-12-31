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
"""Show the clustering plan of one instant: input file groups, output groups, strategy and sort
columns. Without --instant, list the clustering instants to choose from.

With --instant: one row per input group of the plan; the plan-wide strategy, sort columns and
metadata setting are repeated on every row. hudi-cli has no command for this.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lakehouse_tool as lt  # noqa: E402
import service_instants as si  # noqa: E402

COMMAND = "clustering_plan_show"
LIST_COLUMNS = ["instant", "state", "completion_time", "timeline", "input_groups", "partitions"]
PLAN_COLUMNS = ["group", "partition", "file_ids", "file_count", "output_file_groups", "metrics",
                "strategy", "sort_columns", "preserve_hoodie_metadata"]
# Table version 8 and above name a pending clustering "clustering"; before, it is a pending
# replace commit. Completed, it is a replace commit on every version.
ACTIONS = ("clustering", "replacecommit")
SORT_COLUMNS = "hoodie.clustering.plan.strategy.sort.columns"


def parser():
    p = lt.Parser(prog=COMMAND + ".py", description=__doc__.splitlines()[0])
    p.add_path()
    p.add_argument("--instant", type=lt.instant_time,
                   help="Show the plan of the clustering requested at this time.")
    si.add_listing_args(p)
    return p


def _clustering_plan(meta):
    """The clustering plan in a requested replace or clustering file, or None."""
    if not meta:
        return None
    plan = meta.get("clusteringPlan")
    return plan if isinstance(plan, dict) else None


def plan_of(timeline, entry):
    """``(plan, is_clustering, gap)``. ``is_clustering`` is None when it cannot be told."""
    read_something = False
    for candidate in (entry.in_state("requested"), entry.instant if entry.pending else None):
        if candidate is not None:
            meta = si.metadata(timeline, candidate)
            plan = _clustering_plan(meta)
            if plan is not None:
                return plan, True, None
            read_something = read_something or meta is not None
    if entry.pending and entry.action == "replacecommit" and (
            read_something or entry.state == "requested"):
        # A clustering writes its plan in the requested file, so a requested replace commit
        # without one (empty, as older writers leave it, or plan-less) is an insert overwrite.
        return None, False, None
    if entry.pending:
        if entry.action == "clustering":
            return None, True, si.gap(si.PLAN_OF_LATER_STATE)
        # an inflight replace commit with no readable plan: clustering or insert overwrite
        return None, None, si.gap(si.PLAN_OF_LATER_STATE)
    meta = si.metadata(timeline, entry.instant)
    if meta is None:
        # a completed replace commit with an empty file: clustering or insert overwrite
        return None, None, None
    if meta.get("operationType") != "CLUSTER":
        return None, False, None
    if entry.timeline == si.ARCHIVED:
        return None, True, si.gap(si.ARCHIVED_PLAN)
    return None, True, si.gap(si.PLAN_OF_LATER_STATE)


def list_rows(timeline, args):
    found = si.select(si.entries(timeline, ACTIONS, args.include_archived), args)
    rows, gaps, unknown = [], {}, 0
    for entry in found:
        plan, is_clustering, missing = plan_of(timeline, entry)
        if is_clustering is False:
            continue
        if is_clustering is None:
            unknown += 1
            if missing:
                gaps[missing["capability"]] = missing
            continue
        if missing:
            gaps[missing["capability"]] = missing
        groups = (plan.get("inputGroups") or []) if plan else None
        partitions = sorted({s.get("partitionPath") or "" for g in groups or []
                             for s in g.get("slices") or []}) if plan else None
        rows.append([entry.time, entry.state, entry.completion_time, entry.timeline,
                     len(groups) if plan else None, partitions])
    warnings = ["%d replace commit(s) without a readable plan or metadata were left out: they "
                "may be clusterings or insert overwrites." % unknown] if unknown else None
    return rows, list(gaps.values()), warnings


def plan_rows(timeline, args):
    found = {}

    def accept(entry):
        found[entry.time] = plan_of(timeline, entry)
        return found[entry.time][1] is not False

    entry = si.find(timeline, ACTIONS, args.instant, accept, what="clustering")
    plan, _, missing = found[entry.time]
    if plan is None and missing is None:
        # a completed replace commit without metadata: clustering or insert overwrite
        si.completed_metadata(timeline, entry, entry.action)
    if plan is None:
        raise lt.ToolError(
            "CAPABILITY_NOT_AVAILABLE",
            "The plan of clustering %s (%s, %s timeline) is not readable through hudi-rs: %s."
            % (entry.time, entry.state, entry.timeline, missing["capability"].lower()),
            "Tracked in %s. %s" % (
                missing["tracked_in"], "The procedure show_clustering reads the active timeline "
                "only, so it does not list this one." if entry.timeline == si.ARCHIVED else
                "Meanwhile run CALL show_clustering(table => ..., show_involved_partition => true, "
                "limit => ...) for the partitions, with a limit above the default of 20 for an "
                "older one."))
    strategy = plan.get("strategy") or {}
    params = strategy.get("strategyParams") or {}
    rows = []
    for n, group in enumerate(plan.get("inputGroups") or []):
        slices = group.get("slices") or []
        partitions = sorted({s.get("partitionPath") or "" for s in slices})
        rows.append([n, partitions[0] if len(partitions) == 1 else ",".join(partitions),
                     [s.get("fileId") for s in slices], len(slices),
                     group.get("numOutputFileGroups"), group.get("metrics") or {},
                     strategy.get("strategyClassName"), params.get(SORT_COLUMNS) or None,
                     plan.get("preserveHoodieMetadata")])
    return rows


def execute(args):
    si.check_listing_args(args)
    table, timeline = si.open_table(args.path)
    identity = lt.table_identity(table)
    if args.instant:
        return lt.result(PLAN_COLUMNS, plan_rows(timeline, args), table=identity,
                         limit=args.limit)
    rows, gaps, warnings = list_rows(timeline, args)
    return lt.result(LIST_COLUMNS, rows, table=identity, gaps=gaps, warnings=warnings,
                     limit=args.limit)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
