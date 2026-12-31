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
"""Classify one window of logical writes using fixed, documented thresholds."""

from optimizer_cli import Parser, ToolError, nonnegative, nonnegative_float, run

COLUMNS = [
    "tableType", "inserts", "updates", "deletes", "mutationShare", "writePattern",
    "tableShape", "partitions", "updatedPartitions", "recentUpdates", "updateLocality",
    "writeAmplification", "highAmplification",
]


def analyze(args, notes):
    changes = args.updates + args.deletes
    total = args.inserts + changes
    touched = args.updated_partitions
    if args.recent_updates is not None and (args.recent_updates > args.updates or not args.partitions):
        raise ToolError("INVALID_ARGUMENT", "Inconsistent count of updates to recent partitions.",
                        "Use a subset of updates in this window. Omit --recent-updates on unpartitioned tables.")
    if touched is not None and (touched > min(args.partitions, args.updates)
                                or (args.updates and args.partitions and not touched)):
        raise ToolError("INVALID_ARGUMENT", "Inconsistent count of updated partitions.",
                        "Count distinct partitions with updates. Omit --updated-partitions if unknown.")

    if not total:
        if args.write_amplification is not None:
            raise ToolError("INVALID_ARGUMENT", "Write amplification has no denominator in an empty window.",
                            "Omit --write-amplification or supply counts from the same non-empty window.")
        pattern, shape = "no_writes", "unknown"
    elif not changes:
        pattern, shape = "append_only", "event_like"
    elif changes * 2 >= total:
        pattern = "delete_heavy" if args.deletes * 2 >= total else "update_heavy"
        shape = "dimension_like" if not args.partitions else "fact_like"
    else:
        pattern = "insert_heavy" if changes * 10 < total else "mixed"
        shape = "fact_like"

    if not args.updates:
        locality = "no_updates"
    elif not args.partitions:
        locality = "unpartitioned"
    elif args.recent_updates is not None and args.recent_updates * 5 >= args.updates * 4:
        locality = "recent"
    elif touched is not None:
        locality = "spread" if touched * 2 >= args.partitions else "localized"
    else:
        locality = "unknown"

    amplification = args.write_amplification
    high = amplification >= 4 if amplification is not None else None
    if high and changes and args.table_type == "COPY_ON_WRITE":
        notes.append("Check base-file rewrites on updates against actual bytes changed.")
    notes.append("Table shape is a workload heuristic for this window. Confirm business semantics with the owner.")
    yield [args.table_type, args.inserts, args.updates, args.deletes, changes / total if total else None,
           pattern, shape, args.partitions, touched, args.recent_updates, locality, amplification, high]


if __name__ == "__main__":
    parser = Parser(__doc__)
    parser.add_argument("--table-type", type=lambda name: name.upper().replace("-", "_"),
                        choices=["COPY_ON_WRITE", "MERGE_ON_READ"], required=True)
    parser.add_argument("--inserts", type=nonnegative, required=True)
    parser.add_argument("--updates", type=nonnegative, required=True)
    parser.add_argument("--deletes", type=nonnegative, required=True)
    parser.add_argument("--partitions", type=nonnegative, required=True, help="Total partitions, 0 for unpartitioned")
    parser.add_argument("--updated-partitions", type=nonnegative)
    parser.add_argument("--recent-updates", type=nonnegative, help="Updates landing in recent partitions")
    parser.add_argument("--write-amplification", type=nonnegative_float, help="Bytes written / logical bytes changed")
    raise SystemExit(run(parser, COLUMNS, analyze))
