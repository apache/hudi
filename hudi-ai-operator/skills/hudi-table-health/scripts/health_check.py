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
"""Run selected read-only Hudi checks. Only deep checks may request file listings."""

import math

from health_cli import Parser, ToolError, run
from health_context import COMMITS_TIMELINE, WRITE_TIMELINE, Context, Skip, completed, delta_lag, verdict
from metadata_checks import index_coverage, metadata_compaction, metadata_sync, record_index

COLUMNS = ["check", "status", "severity", "evidence", "next_command"]


def ingestion(ctx):
    writes = ctx.writes
    if ctx.table.is_mor:
        writes = [i for i in writes if i.action != "commit"]
    clusters = {i.timestamp for i in ctx.clusters}
    latest = next((i for i in reversed(writes) if i.timestamp not in clusters), None)
    if not latest:
        raise Skip("No completed ingestion on the active timeline.")
    stats = ctx.metadata(latest).get("partitionToWriteStats") or {}
    errors = sum(stat.get("totalWriteErrors") or 0 for group in stats.values() for stat in group)
    age = (ctx.now_ms - latest.epoch_mills) // 1000
    if ctx.args.max_idle_seconds is not None and age < 0:
        raise Skip("The latest write is in the future. Check the writer and reader clocks and timezones.")
    limit = ctx.args.max_idle_seconds
    return verdict(errors > 0 or (limit is not None and age > limit),
                   latest_write=latest.timestamp, completion_time=getattr(latest, "completion_time", None),
                   write_errors=errors, requested_age_seconds=age, max_idle_seconds=limit)


def compaction(ctx):
    if not ctx.table.is_mor:
        raise Skip("Copy-on-write tables do not compact.")
    strategy = ctx.prop("hoodie.compact.inline.trigger.strategy", "NUM_COMMITS")
    budget = ctx.prop("hoodie.compact.inline.max.delta.commits", 5)
    last, count = delta_lag(ctx.timeline)
    if strategy == "NUM_COMMITS_AFTER_LAST_REQUEST":
        if last:
            requested = max((i.timestamp for i in ctx.instants if i.action == "compaction"
                             and not completed(i)), default="")
            budget += sum(last < i.timestamp <= requested for i in ctx.timeline.get_completed_deltacommits())
    elif strategy in ("TIME_ELAPSED", "NUM_OR_TIME", "NUM_AND_TIME"):
        seconds = ctx.prop("hoodie.compact.inline.max.delta.seconds", 3600, required=False)
        recent = sum(i.epoch_mills > ctx.now_ms - seconds * 1000
                     for i in ctx.timeline.get_completed_deltacommits())
        budget = {"TIME_ELAPSED": recent, "NUM_OR_TIME": min(recent, budget),
                  "NUM_AND_TIME": max(recent, budget)}[strategy]
    elif strategy != "NUM_COMMITS":
        raise ToolError("INVALID_ARGUMENT", "Unknown compaction trigger strategy.",
                        "Check hoodie.compact.inline.trigger.strategy.")
    return verdict(count > 2 * budget, last_compaction=last, delta_commits=count,
                   strategy=strategy, threshold=2 * budget)


def clustering(ctx):
    if ctx.prop("hoodie.clustering.async.enabled", False, required=False):
        trigger = ctx.prop("hoodie.clustering.async.max.commits", 4)
    elif ctx.prop("hoodie.clustering.inline", False, required=False):
        trigger = ctx.prop("hoodie.clustering.inline.max.commits", 4)
    else:
        raise Skip("No enabled inline or asynchronous clustering supplied.")
    clusters = ctx.clusters
    last = clusters[-1].timestamp if clusters else ""
    count = sum(i.timestamp > last and i.action != "replacecommit" for i in ctx.writes)
    return verdict(count > 2 * trigger, last_clustering=last or None, commits_since=count,
                   threshold=2 * trigger)


def cleaner(ctx):
    threshold = max(5, 2 * ctx.prop("hoodie.clean.trigger.max.commits", 1))
    # The total is an upper bound even on bindings without clean instants.
    if len(ctx.writes) <= threshold:
        return verdict(False, completed_writes=len(ctx.writes), threshold=threshold)
    services = hasattr(ctx.timeline, "get_instants")
    last = max((i.timestamp for i in ctx.instants if i.action == "clean" and completed(i)), default="") if services else ""
    inserts = {"INSERT", "INSERT_PREPPED", "BULK_INSERT", "BULK_INSERT_PREPPED"}
    append_only = not last and all(str(ctx.metadata(i).get("operationType")).upper() in inserts
                                   for i in ctx.writes)
    if not services:
        if append_only:
            return verdict(False, append_only=True, completed_writes=len(ctx.writes), threshold=threshold)
        raise Skip("Requires the completed cleaner timeline from hudi-rs (#21216).")
    count = sum(i.timestamp > last for i in ctx.writes)
    return verdict(not append_only and count > threshold, last_clean=last or None,
                   commits_since=count, threshold=threshold, append_only=append_only)


def archival(ctx):
    maximum = ctx.prop("hoodie.keep.max.commits", 30)
    minimum = ctx.prop("hoodie.keep.min.commits", 20, required=False)
    policy = ctx.prop("hoodie.clean.policy", "KEEP_LATEST_COMMITS", required=False)
    writes = ctx.writes
    retained = 0
    has_services = hasattr(ctx.timeline, "get_instants")
    total = sum(completed(i) for i in ctx.instants) if has_services else len(writes)
    if policy not in ("KEEP_LATEST_COMMITS", "KEEP_LATEST_BY_HOURS", "KEEP_LATEST_FILE_VERSIONS"):
        raise ToolError("INVALID_ARGUMENT", "Unknown cleaning policy.", "Check hoodie.clean.policy.")
    if policy == "KEEP_LATEST_COMMITS":
        keep = ctx.prop("hoodie.clean.commits.retained", 10, required=False)
        if len(writes) > keep:
            retained = keep
            if has_services:
                pending = next((i for i in ctx.instants if i.action in COMMITS_TIMELINE and not completed(i)), None)
                if pending and pending.timestamp < writes[-keep].timestamp:
                    before = sum(i.timestamp < pending.timestamp for i in writes)
                    retained = len(writes) - before + 1 if before else 0
    elif policy == "KEEP_LATEST_BY_HOURS" and writes:
        hours = ctx.prop("hoodie.clean.hours.retained", 24, required=False)
        retained = sum(i.epoch_mills >= writes[-1].epoch_mills - hours * 3600000 for i in writes)
    effective = maximum + max(0, retained + 1 - minimum)
    threshold = math.ceil(1.1 * effective)
    if not has_services and len(writes) >= threshold and total < 5000 and policy == "KEEP_LATEST_COMMITS":
        raise Skip("Need pending commits to confirm the cleaner-adjusted archival bound (#21216).")
    return verdict(total >= 5000 or len(writes) >= threshold, completed_commits=len(writes),
                   completed_instants=total, scope="available actions" if has_services else "writes only",
                   threshold=threshold, absolute_ceiling=5000)


def savepoint(ctx):
    keep = ctx.prop("hoodie.keep.max.commits", 30)
    # An unfiltered timeline may silently omit savepoints. Request them explicitly.
    writes = [i.timestamp for i in ctx.instants if i.action in WRITE_TIMELINE]
    try:
        points = ctx.timeline.get_instants(actions=["savepoint"], states=["completed"])
    except Exception as exc:
        raise Skip("Savepoint enumeration unavailable in hudi-rs (#21216).") from exc
    old = set(writes[:-keep])
    blocking = [i.timestamp for i in points if i.timestamp in old]
    stale = [i.timestamp for i in points if ctx.now_ms - i.epoch_mills > 7 * 86400000]
    return verdict(bool(blocking), savepoints=len(points), blocking=blocking, older_than_seven_days=stale,
                   max_commits=keep)


def file_sizes(ctx):
    ctx.require_deep()
    small = ctx.prop("hoodie.parquet.small.file.limit", 104857600)
    maximum = ctx.prop("hoodie.parquet.max.file.size", 125829120)
    if ctx.options.get("hoodie.table.base.file.format", "PARQUET") != "PARQUET":
        raise Skip("Parquet size thresholds do not apply to this base format.")
    if small > maximum:
        raise ToolError("INVALID_ARGUMENT", "Small file limit exceeds maximum.", "Check the Parquet sizes.")
    sizes = [s.base_file_size for s in ctx.slices if s.base_file_name]
    if not sizes:
        raise Skip("No visible base files.")
    tiny = sum(size < small for size in sizes)
    large = sum(size > maximum for size in sizes)
    logs = sum(sum(s.log_file_sizes) for s in ctx.slices)
    base = sum(sizes)
    return verdict(tiny + large > 0, base_files=len(sizes), small_files=tiny, small_share=tiny / len(sizes),
                   oversized_files=large, small_limit=small, max_size=maximum,
                   log_to_base_ratio=logs / base if base else None)


def concurrency(ctx):
    mode = ctx.prop("hoodie.write.concurrency.mode", "single_writer").lower()
    lock = bool(ctx.props.get("hoodie.write.lock.provider", "").strip())
    multiple = ctx.args.writer_count > 1 if ctx.args.writer_count else None
    if mode not in ("single_writer", "optimistic_concurrency_control", "non_blocking_concurrency_control"):
        raise ToolError("INVALID_ARGUMENT", "Unknown concurrency mode.", "Check hoodie.write.concurrency.mode.")
    if mode == "single_writer" and multiple is None:
        raise Skip("Supply --writer-count to check single-writer mode.")
    unsafe = multiple if mode == "single_writer" else not lock
    return verdict(unsafe, mode=mode, writer_count=ctx.args.writer_count, explicit_lock_provider=lock)


def upgrade_readiness(ctx):
    inflight = ctx.options.get("hoodie.table.metadata.partitions.inflight", "")
    if inflight and not hasattr(ctx.timeline, "get_instants"):
        return verdict(True, indexes_building=inflight, pending=None)
    pending = [i for i in ctx.instants if not completed(i)]
    return verdict(bool(pending or inflight), table_version=ctx.options["hoodie.table.version"],
                   pending=len(pending), earliest_pending=pending[0].timestamp if pending else None,
                   indexes_building=inflight)


CHECKS = {
    "ingestion": (ingestion, "activity"),
    "compaction": (compaction, "inspect"),
    "clustering": (clustering, "inspect"),
    "cleaner": (cleaner, "activity"),
    "archival": (archival, "activity"),
    "savepoint": (savepoint, "inspect"),
    "mdt-sync": (metadata_sync, "troubleshoot"),
    "mdt-compaction": (metadata_compaction, "activity"),
    "record-index": (record_index, "optimize"),
    "index-coverage": (index_coverage, "describe"),
    "file-sizes": (file_sizes, "summarize"),
    "concurrency": (concurrency, "config-advisor"),
    "upgrade-readiness": (upgrade_readiness, "migrate"),
}


def check(args, table, options):
    ctx = Context(args, table, options)
    rows = []
    for name in args.checks:
        evaluate, command = CHECKS[name]
        try:
            status, evidence = evaluate(ctx)
        except Skip as exc:
            status, evidence = "SKIPPED", {"reason": str(exc)}
        except ToolError:
            raise
        except Exception as exc:
            status, evidence = "ERROR", {"reason": f"Could not evaluate {name} ({type(exc).__name__})."}
        severity = {"HEALTHY": "info", "SKIPPED": "unknown", "UNHEALTHY": "warning", "ERROR": "error"}[status]
        if status == "UNHEALTHY" and (name == "mdt-sync" or evidence.get("write_errors")):
            severity = "error"
        rows.append([name, status, severity, evidence, "/lakehouse:" + command])
    return COLUMNS, rows


def selected(value):
    names = [name.strip() for name in value.split(",")]
    if names == ["all"]:
        return list(CHECKS)
    if any(name not in CHECKS for name in names):
        raise ValueError
    return list(dict.fromkeys(names))


def setting(value):
    key, sep, raw = value.partition("=")
    if not sep or not key.startswith("hoodie.") or not raw.strip():
        raise ValueError
    return key, raw.strip()


def positive(value):
    if int(value) < 1:
        raise ValueError
    return int(value)


def main(argv=None):
    parser = Parser(description=__doc__)
    parser.add_argument("--checks", type=selected, default="all", help="all or comma-separated " + ", ".join(CHECKS))
    parser.add_argument("--depth", choices=("cheap", "deep"), default="cheap")
    parser.add_argument("--hoodie-conf", action="append", type=setting, default=[], metavar="KEY=VALUE")
    parser.add_argument("--apply-all-defaults", action="store_true", help="Allow stock writer defaults")
    parser.add_argument("--writer-count", type=positive)
    parser.add_argument("--max-idle-seconds", type=positive)
    parser.add_argument("--index", action="append", default=[], help="Expected metadata partition (repeatable)")
    return run("health_check", parser, check, argv)


if __name__ == "__main__":
    raise SystemExit(main())
