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
"""Read a single application's Spark event stream once, including rolling logs."""

import gzip
import json
import re
import sys
from collections import defaultdict
from heapq import heappush, heapreplace
from itertools import repeat
from pathlib import Path

from optimizer_cli import Parser, ToolError, nonnegative


class _LargestFirst:
    """The last visible key must be the root of the min-heap."""

    def __init__(self, key):
        self.key = key

    def __lt__(self, other):
        return self.key > other.key


class FirstRows:
    """Count distinct rows, keeping statistics only for keys that can still be displayed."""

    def __init__(self, limit):
        self.limit = limit
        self.heap = []
        self.rows = {}
        self.count = 0

    def add(self, key, factory):
        # The caller records each key once, even if events for it arrive out of order.
        self.count += 1
        if self.limit > 0:
            if len(self.heap) < self.limit:
                heappush(self.heap, _LargestFirst(key))
            elif key >= self.heap[0].key:
                return
            else:
                hidden = heapreplace(self.heap, _LargestFirst(key))
                del self.rows[hidden.key]
        self.rows[key] = factory()

    def truncated(self):
        return repeat(None, self.count - len(self.rows))


def log_parser(description):
    parser = Parser(description)
    parser.add_argument("--event-log", required=True, help="Local Spark event log, rolling directory or - for stdin")
    parser.add_argument("--stage-id", type=nonnegative, help="Include all attempts for this stage")
    parser.add_limit()
    return parser


def rolling_parts(source):
    parts = []
    applications = set()
    for part in source.iterdir():
        # Spark sanitizes periods in the application/attempt ID before adding codec suffixes.
        match = re.match(r"events_(\d+)_([^.]+)", part.name)
        if match and part.is_file() and not part.name.endswith(".compact.inprogress"):
            applications.add(match[2])
            parts.append((int(match[1]), part.suffix == ".compact", part))
    if len(applications) > 1:
        raise ToolError("INVALID_EVENT_LOG", "Mixed application or attempt IDs in rolling log.",
                        "Supply the rolling directory of one Spark application attempt.")
    # Spark's history server can leave the originals behind after compaction.
    # For equal indices the compacted file supersedes the ordinary part.
    parts.sort()
    start = max((i for i, (_, compact, _) in enumerate(parts) if compact), default=0)
    selected = parts[start:]
    if any(selected[i][0] != selected[i - 1][0] + 1 for i in range(1, len(selected))):
        raise ToolError("INVALID_EVENT_LOG", "Missing or duplicate rolling log part.",
                        "Supply consecutive parts of one application after the last compaction.")
    return [path for _, _, path in selected]


def _lines(path, notes):
    if path == "-":
        yield from getattr(sys.stdin, "buffer", sys.stdin)
        return
    source = Path(path)
    files = rolling_parts(source) if source.is_dir() else [source]
    if files:
        first = re.match(r"events_(\d+)_", files[0].name)
        if files[0].suffix == ".compact":
            notes.append("Spark compacted this history and may have discarded completed jobs, stages and tasks.")
        elif first and int(first[1]) > 1:
            notes.append("Rolling log starts after part 1. Results exclude events from earlier parts.")
    for file in files:
        suffixes = file.suffixes
        if any(s in {".lz4", ".snappy", ".lzf", ".zstd", ".zst"} for s in suffixes):
            raise ToolError("CAPABILITY_NOT_AVAILABLE", "Unsupported Spark log codec.",
                            "Export an uncompressed log or decompress each part with the matching Spark codec.")
        opener = gzip.open if ".gz" in suffixes else open
        # Decode each JSON line independently so a partial UTF-8 tail cannot
        # invalidate complete events earlier in the same read buffer.
        with opener(file, "rb") as stream:
            yield from stream


def events(path, notes):
    seen = started = False
    malformed = 0
    for line in _lines(path, notes):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except (json.JSONDecodeError, UnicodeDecodeError):
            # A killed application can leave a partial final record.
            malformed += 1
            continue
        if not isinstance(event, dict) or not isinstance(event.get("Event"), str):
            malformed += 1
            continue
        kind = event["Event"].rsplit(".", 1)[-1]
        if kind == "SparkListenerApplicationStart":
            if started:
                raise ToolError("INVALID_EVENT_LOG", "Multiple Spark applications in one log.",
                                "Supply one application at a time.")
            started = True
        seen = True
        yield kind, event
    if not seen:
        raise ToolError("INVALID_EVENT_LOG", "No Spark events found.",
                        "Supply a Spark JSON lines log or the directory of one rolling log.")
    if malformed:
        notes.append(f"Skipped {malformed} invalid event lines. Results may be incomplete.")


def stage_attempt(info):
    stage = info.get("Stage ID")
    attempt = info.get("Stage Attempt ID", 0)
    if any(type(number) is not int or number < 0 for number in (stage, attempt)):
        raise ToolError("INVALID_EVENT_LOG", "Invalid stage or attempt identifier.",
                        "Supply Spark events containing numeric stage IDs.")
    return stage, attempt


def task_outcome(event):
    # Spark can mark the attempt FINISHED yet report TaskResultLost, and reuses
    # TaskInfo for a Resubmitted notification after losing a shuffle output.
    reason = (event.get("Task End Reason") or {}).get("Reason")
    if reason == "Resubmitted":
        return None
    info = event["Task Info"]
    if info.get("Killed") or reason == "TaskKilled":
        return "killed"
    if info.get("Failed") or (reason and reason != "Success"):
        return "failed"
    return "succeeded"


def _properties(event):
    props = event.get("Properties") or {}
    return {key: props[key] for key in ("spark.job.description", "spark.jobGroup.id", "spark.sql.execution.id")
            if props.get(key) is not None}


class StageJobs:
    """A JobStart lists all dependencies, including stages submitted by other jobs."""

    def __init__(self):
        self.candidates = defaultdict(dict)
        self.stages_by_job = {}

    def update(self, kind, event):
        """Return the SQL execution property for either end of a job, when present."""
        job = event["Job ID"]
        if kind == "SparkListenerJobEnd":
            stages, execution = self.stages_by_job.pop(job, ((), None))
            for stage in stages:
                del self.candidates[stage][job]
                if not self.candidates[stage]:
                    del self.candidates[stage]
            return execution
        props = _properties(event)
        execution = props.get("spark.sql.execution.id")
        self.stages_by_job[job] = event["Stage IDs"], execution
        for stage in event["Stage IDs"]:
            self.candidates[stage][job] = props
        return execution

    def owner(self, stage, event):
        submitted = _properties(event)
        jobs = self.candidates.get(stage, {})
        if len(jobs) == 1:
            job, props = next(iter(jobs.items()))
            return job, {**props, **submitted}
        matches = [(job, props) for job, props in jobs.items() if submitted.items() <= props.items()]
        if len(matches) == 1:
            return matches[0]
        # A shared stage with no identifying properties has no unambiguous job.
        return None, submitted

    def sql_execution(self, stage, event, active):
        _, props = self.owner(stage, event)
        if "spark.sql.execution.id" in props:
            return int(props["spark.sql.execution.id"])
        # Only infer a missing JobStart. An ambiguous owner can be a non-SQL job.
        if stage not in self.candidates and not props and len(active) == 1:
            return next(iter(active))
        return None
