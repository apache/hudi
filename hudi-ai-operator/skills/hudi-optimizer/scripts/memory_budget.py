#!/usr/bin/env python3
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
# Tool: metadata | Formats: Hudi, Iceberg | Backends: python | Benefits from Spark: no
"""Compare executor memory settings with samples for each stage attempt."""

import re
import sys
from collections import defaultdict

from optimizer_cli import ToolError, run
from spark_events import FirstRows, events, log_parser, stage_attempt

COLUMNS = [
    "stageId", "attemptId", "executorId", "heapBudgetBytes", "heapPeakBytes",
    "heapHeadroomBytes", "overheadBudgetBytes", "jvmNonHeapPeakBytes", "overheadEvidence",
    "offHeapBudgetBytes", "offHeapPeakBytes", "offHeapHeadroomBytes",
]


def size(value, default_unit):
    """Spark uses MiB for bare heap and overhead sizes, bytes for managed off-heap."""
    match = re.fullmatch(r"(\d+)([kmgtp](?:i?b)?|b)?", str(value).strip().lower())
    if not match:
        return None
    unit = (match[2] or default_unit)[0]
    amount = int(match[1]) * 1024 ** "bkmgtp".index(unit)
    # ConfigBuilder.bytesConf(MiB) truncates fractional MiB for heap and overhead.
    return amount - amount % (1024**2) if default_unit == "m" else amount


def headroom(budget, peak):
    return None if budget is None or peak is None else budget - peak


def budgets(properties, profile, defaults=None):
    # An application may request different amounts for different executor profiles.
    # Spark records memory resource requests in MiB, including managed off-heap.
    settings = properties or {}
    defaults = defaults or {}
    heap = size(settings.get("spark.executor.memory"), "m")
    overhead = settings.get("spark.executor.memoryOverhead", settings.get("spark.yarn.executor.memoryOverhead"))

    def amount(resource, fallback):
        requested = profile.get(resource, defaults.get(resource, {})).get("Amount")
        return fallback if requested is None else size(requested, "m")

    # The switch defaults to false in a complete environment. A partial log
    # without Spark Properties cannot establish whether a profile request applies.
    default = False if properties is not None else None
    enabled = settings.get("spark.memory.offHeap.enabled", settings.get("spark.unsafe.offHeap", default))
    enabled = str(enabled).strip().lower()
    managed = 0 if enabled == "false" else None
    if enabled == "true":
        # The default resource request is rounded to MiB. The memory manager uses
        # the exact byte setting unless a custom profile explicitly replaces it.
        managed = size(settings.get("spark.memory.offHeap.size"), "b")
        if managed is None or "offHeap" in profile:
            managed = amount("offHeap", managed)
    return amount("memory", heap), amount("memoryOverhead", size(overhead, "m")), managed


def analyze(args, notes):
    settings = None
    profiles, executors, stage_profiles = {}, {}, {}
    seen = defaultdict(set)
    peaks = FirstRows(args.limit)
    saw_stage = custom_stage = False
    for kind, event in events(args.event_log, notes):
        if kind == "SparkListenerEnvironmentUpdate":
            settings = event.get("Spark Properties", settings)
            continue
        if kind == "SparkListenerResourceProfileAdded":
            profiles[event["Resource Profile Id"]] = event["Executor Resource Requests"]
            continue
        if kind == "SparkListenerExecutorAdded":
            profile_id = (event.get("Executor Info") or {}).get("Resource Profile Id")
            if profile_id is not None:
                executors[str(event["Executor ID"])] = profile_id
            continue
        profile_id = None
        if kind in ("SparkListenerStageSubmitted", "SparkListenerStageCompleted"):
            info = event["Stage Info"]
            attempt = stage_attempt(info)
            profile_id = info.get("Resource Profile Id")
            if profile_id:
                custom_stage = True
            executor = metrics = None
        elif kind == "SparkListenerStageExecutorMetrics":
            attempt = stage_attempt(event)
            executor = event.get("Executor ID")
            metrics = event.get("Executor Metrics")
        elif kind in ("SparkListenerTaskStart", "SparkListenerTaskEnd"):
            attempt = stage_attempt(event)
            executor = event["Task Info"].get("Executor ID")
            metrics = event.get("Task Executor Metrics")
        else:
            continue
        saw_stage = True
        if args.stage_id is not None and attempt[0] != args.stage_id:
            continue
        if profile_id is not None:
            stage_profiles[attempt] = profile_id
        ids = seen[attempt]
        if executor is None:
            continue
        # Reuse executor IDs across attempts. Even hidden rows need a key for total_rows.
        executor = sys.intern(str(executor))
        key = (attempt, executor)
        if executor not in ids:
            ids.add(executor)
            peaks.add(key, dict)
        peak = peaks.rows.get(key)
        # ExecutorMetrics.isSet uses JVMHeapMemory = -1 for an unset sample.
        # Some Spark versions also serialize all-zero placeholders.
        if peak is None or not metrics or metrics.get("JVMHeapMemory") == -1 or not any(metrics.values()):
            continue
        for name in ("JVMHeapMemory", "JVMOffHeapMemory", "OffHeapUnifiedMemory"):
            value = metrics.get(name)
            if type(value) is int and value >= 0:
                peak[name] = max(peak.get(name, 0), value)

    if not saw_stage:
        raise ToolError("NO_STAGE_DATA", "No stage evidence found.", "Supply an event log with stage or task events.")
    # Custom profiles inherit the default executor requests they don't override.
    defaults = profiles.get(0, {})
    by_profile = {pid: budgets(settings, profile, defaults) for pid, profile in {**profiles, 0: {}}.items()}
    # Only assume a single profile if the log contains no evidence of any other profile.
    fallback = None if any(profiles) or any(executors.values()) or custom_stage else 0
    notes.append("Uses executor resource requests and explicit settings. JVM non-heap covers only part of overhead. "
                 "Observed peaks may occur at different times.")
    # A stage with no executor evidence contributes a single row with a null executor.
    for attempt, ids in seen.items():
        if not ids:
            peaks.add((attempt, None), dict)
    del seen
    for (attempt, executor), peak in sorted(peaks.rows.items()):
        profile_id = executors.get(executor, stage_profiles.get(attempt, fallback))
        budget = by_profile.get(profile_id, (None, None, None))
        yield memory_row(attempt, executor, peak, budget)
    yield from peaks.truncated()


def memory_row(attempt, executor, peak, budget):
    # A local driver also runs tasks but does not have the executor's budget.
    heap, overhead, off_heap = (None, None, None) if executor == "driver" else budget
    used = peak.get("JVMHeapMemory") or None
    non_heap = peak.get("JVMOffHeapMemory") or None
    managed = peak.get("OffHeapUnifiedMemory")
    evidence = "unknown"
    if non_heap is not None and overhead is not None:
        evidence = "non_heap_alone_above_budget" if non_heap > overhead else "partial"
    return [*attempt, executor, heap, used, headroom(heap, used), overhead, non_heap,
            evidence, off_heap, managed, headroom(off_heap, managed)]


if __name__ == "__main__":
    raise SystemExit(run(log_parser(__doc__), COLUMNS, analyze))
