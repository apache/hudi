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
"""Estimate Spark task counts and executor heap from one batch and its file groups."""

from optimizer_cli import Parser, ToolError, nonnegative, positive, run

MIB = 1024**2
COLUMNS = [
    "records", "recordBytes", "batchBytes", "targetTaskBytes", "shuffleTasks", "writeGroups",
    "indexLookupTasks", "taskSlots", "largestTaskBytes", "executorHeapMiB", "activeIndexGroups",
]


def ceil_div(value, divisor):
    return (value + divisor - 1) // divisor


def analyze(args, notes):
    volume = args.records * args.record_bytes
    shuffle = min(args.records, ceil_div(volume, args.target_task_bytes))
    # Spark schedules all index shards, including those receiving no keys from this batch.
    index_limit = min(args.records, args.index_file_groups)
    index_groups = args.active_index_file_groups
    if index_groups is None:
        index_groups = index_limit
        if index_groups:
            notes.append("Assumes keys spread over as many index groups as possible. "
                         "Supply --active-index-file-groups for a concentrated batch.")
    elif index_groups > index_limit:
        raise ToolError("INVALID_ARGUMENT", "Too many active index groups.",
                        "Active groups cannot exceed the total groups or the record count.")
    # RLI lookup partitions keys only. Full records join with locations in a separate stage.
    busiest = min(shuffle, args.file_groups or shuffle)
    # Even in a perfectly balanced shuffle a record belongs to a single task.
    base, extra = divmod(args.records, busiest)
    per_task = (base + int(extra > 0)) * args.record_bytes
    active = min(args.task_slots, busiest)
    # Model one live batch per wave in the 40% user share after Spark's 300 MiB reserve.
    wave_bytes = (active * base + min(active, extra)) * args.record_bytes
    heap = 300 + ceil_div(wave_bytes * 10, 4 * MIB)
    notes.append("Uniform task sizes and one live copy per task. Index lookup memory, skew, merge state, caching and "
                 "native overhead need separate evidence. Validate with observed peaks.")
    yield [args.records, args.record_bytes, volume, args.target_task_bytes, shuffle, args.file_groups,
           args.index_file_groups, args.task_slots, per_task, max(1024, heap), index_groups]


if __name__ == "__main__":
    parser = Parser(__doc__)
    parser.add_argument("--records", required=True, type=positive, help="Input records per batch")
    parser.add_argument("--file-groups", required=True, type=nonnegative, help="File groups touched in that batch")
    parser.add_argument("--index-file-groups", required=True, type=nonnegative, help="All record index groups, 0 if unused")
    parser.add_argument("--active-index-file-groups", type=nonnegative, help="Index groups receiving keys in this batch")
    parser.add_argument("--record-bytes", type=positive, default=1024, help="Estimated bytes per live record")
    parser.add_argument("--task-slots", type=positive, default=1, help="Concurrent tasks per executor")
    parser.add_argument("--target-task-bytes", type=positive, default=120 * MIB)
    raise SystemExit(run(parser, COLUMNS, analyze))
