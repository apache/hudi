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
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
"""Attribute Spark stage attempts to Hudi operations and write phases."""

from __future__ import annotations

from array import array
from collections import defaultdict
from dataclasses import dataclass, field

from hudi_phases import job_labels, operations, refine, resolve_operation
from optimizer_cli import ToolError, run
from spark_events import (
    FirstRows,
    StageJobs,
    events,
    log_parser,
    stage_attempt,
    task_outcome,
)

COLUMNS = [
    "stageId", "attemptId", "status", "failureReason", "jobId", "operation", "operationSource",
    "phase", "subPhase", "durationMillis", "tasksSucceeded", "tasksFailed", "tasksKilled",
    "p50Millis", "p95Millis", "skewRatio", "executorRunTimeMillis", "jvmGcTimeMillis",
    "memoryBytesSpilled", "diskBytesSpilled",
]
COUNTERS = ("Executor Run Time", "JVM GC Time", "Memory Bytes Spilled", "Disk Bytes Spilled")


def elapsed(start, end):
    return end - start if start is not None and end is not None and 0 <= start <= end else None


def failure_label(reason):
    # Exception messages, unlike their category, can contain user SQL, paths or credentials.
    for label in ("FetchFailed", "OutOfMemoryError", "ExecutorLostFailure", "TaskKilled", "ExceptionFailure"):
        if label in reason:
            return label
    return "Other"


@dataclass
class Stage:
    job: int | None
    module: str
    labels: tuple


@dataclass
class StageStats:
    start: int | None = None
    end: int | None = None
    reason: str | None = None
    succeeded: int = 0
    failed: int = 0
    killed: int = 0
    # Store each task duration in eight bytes for the Java nearest-rank percentiles.
    durations: array = field(default_factory=lambda: array("Q"))
    totals: dict = field(default_factory=dict)

    def update(self, info, submitted):
        if self.start is None:
            self.start = info.get("Submission Time", submitted)
        self.end = info.get("Completion Time", self.end)
        if info.get("Failure Reason"):
            self.reason = failure_label(info["Failure Reason"])

    def task(self, event):
        outcome = task_outcome(event)
        if outcome is None:
            return
        info = event["Task Info"]
        duration = elapsed(info.get("Launch Time"), info.get("Finish Time"))
        if duration is not None:
            self.durations.append(duration)
        if outcome == "failed":
            self.failed += 1
        elif outcome == "killed":
            self.killed += 1
        else:
            self.succeeded += 1
        metrics = event.get("Task Metrics") or {}
        for key in COUNTERS:
            if metrics.get(key) is not None:
                self.totals[key] = self.totals.get(key, 0) + metrics[key]

    def row(self, key, stage, operation):
        status = "failed" if self.reason else "incomplete" if self.end is None else "succeeded"
        # Java uses nearest-rank percentiles. Sort only once for all three statistics.
        p50 = p95 = skew = None
        if self.durations:
            values = sorted(self.durations)
            p50 = values[(len(values) - 1) // 2]
            p95 = values[(95 * len(values) - 1) // 100]
            if p50:
                skew = int(values[-1] / p50 * 1000 + 0.5) / 1000
        return [*key, status, self.reason, stage.job, *operation, *stage.labels, elapsed(self.start, self.end),
                self.succeeded, self.failed, self.killed, p50, p95, skew,
                *(self.totals.get(counter) for counter in COUNTERS)]


def analyze(args, notes):
    jobs = StageJobs()
    stages = {}
    visible = FirstRows(args.limit)
    for kind, event in events(args.event_log, notes):
        if kind in ("SparkListenerJobStart", "SparkListenerJobEnd"):
            jobs.update(kind, event)
            continue
        if kind in ("SparkListenerStageSubmitted", "SparkListenerStageCompleted"):
            info = event["Stage Info"]
        elif kind in ("SparkListenerTaskStart", "SparkListenerTaskEnd"):
            info = event
        else:
            continue
        key = stage_attempt(info)
        if key not in stages:
            # Freeze the owner on submission (or first evidence in a truncated log).
            job, props = jobs.owner(key[0], event)
            stages[key] = Stage(job, *job_labels(props))
            if args.stage_id is None or key[0] == args.stage_id:
                visible.add(key, StageStats)
        if kind == "SparkListenerTaskStart":
            continue  # Evidence of an attempt, not a completed task.
        stage = stages[key]
        stats = visible.rows.get(key)
        if kind == "SparkListenerTaskEnd":
            if stats:
                stats.task(event)
        else:
            if info.get("Stage Name"):
                stage.labels = refine(stage.labels, info["Stage Name"])
            if stats:
                stats.update(info, event.get("Submission Time"))

    if not stages:
        raise ToolError("NO_STAGE_DATA", "No stage evidence found.", "Supply stage or task events.")
    # Do not filter out jobs before resolving operations across the whole application.
    ordered = sorted(stages.items())
    by_job = defaultdict(list)
    for _, stage in ordered:
        if stage.job is not None:
            by_job[stage.job].append(stage)
    resolved = operations(by_job)
    notes.append("Spark is lazy. Phases identify where work ran and can include earlier untagged work.")
    for key, stage in ordered:
        if key in visible.rows:
            operation = resolved.get(stage.job) or resolve_operation(stage.module, [stage.labels])
            yield visible.rows[key].row(key, stage, operation)
    yield from visible.truncated()


if __name__ == "__main__":
    raise SystemExit(run(log_parser(__doc__), COLUMNS, analyze))
