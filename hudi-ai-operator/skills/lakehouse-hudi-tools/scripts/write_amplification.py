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
"""Write amplification per commit: records and bytes written against records updated.

One row per completed commit, newest first, then a ``Total`` row over the rows listed. The
factor is records written over records updated (``numWrites`` over ``numUpdateWrites``), to two
decimals rounded as the procedure rounds them, and null when nothing was updated. A high factor
means each update rewrote many records, as copy-on-write does when updates are spread thin
over large files.

As the Spark SQL procedure ``stats_wa``, only commit and replace commit instants are counted
(``getCommitAndReplaceTimeline``): on a merge-on-read table those are compactions and
clusterings, and its delta commits are left out unless --include-deltacommits is passed. The
procedure formats the factor as a string and gives "0" with no updates.

With --include-deltacommits an update that went to a log file is counted by its delta commit and
again by the compaction, or log compaction, that merges it. The ``Total`` then leaves out the
updates of those two, and keeps their records and bytes, so that it gives what each update cost.

Replaces hudi-cli ``stats wa``; matches ``stats_wa``.
"""

import decimal
import struct
import sys

import lakehouse_tool as lt
import timeline_support as ts

COMMAND = "write_amplification"
COLUMNS = ["instant", "action", "total_upserted", "total_written", "total_bytes_written",
           "write_amplification_factor", "bytes_per_upserted_record"]
TOTAL_ROW = "Total"
# Operations that write again the updates of the delta commits they merge.
MERGING_OPERATIONS = ("COMPACT", "LOG_COMPACT")


def parser():
    p = lt.Parser(prog="write_amplification.py", description=__doc__.split("\n\n")[0])
    p.add_path()
    ts.add_window(p)
    ts.add_include_archived(p)
    p.add_argument("--include-deltacommits", action="store_true",
                   help="Also count delta commits (merge-on-read writes); stats_wa does not.")
    p.add_argument("--limit", type=lt.positive_int, default=None,
                   help="Return at most this many commits, newest first; the Total row over "
                        "them is extra.")
    return p


def _float32(value):
    return struct.unpack("f", struct.pack("f", value))[0]


def factor(written, upserted):
    """written / upserted as stats_wa computes it: a float division (32-bit), rounded half to
    even at two decimals on the exact binary value, as DecimalFormat("#.00") does."""
    if upserted <= 0:
        return None
    ratio = _float32(_float32(float(written)) / _float32(float(upserted)))
    return float(decimal.Decimal(ratio).quantize(decimal.Decimal("0.01"),
                                                 rounding=decimal.ROUND_HALF_EVEN))


def per_record(written_bytes, upserted):
    return -(-written_bytes // upserted) if upserted > 0 else None


def row(instant, action, upserted, written, written_bytes):
    return [instant, action, upserted, written, written_bytes, factor(written, upserted),
            per_record(written_bytes, upserted)]


def unlisted_updates_warning(entries, merging, narrowed):
    """A warning when a listed compaction may have merged delta commits that are not listed: the
    Total then has its records without those updates. ``narrowed``: older commits were left out, or
    can be on the archived timeline, which can end between the delta commits of one compaction."""
    writes = [e.instant for e in entries if e.action == "deltacommit" and e not in merging]
    if not merging or (not narrowed and writes
                       and min(writes) < min(e.instant for e in merging)):
        return None
    return ("The compactions listed may have merged delta commits that are not listed: the Total "
            "has the records of those compactions without the updates, so its factor can be too "
            "high. List the whole timeline, with --include-archived, for a complete Total.")


def execute(args):
    ts.check_window(args.start, args.end)
    table = ts.open_table(args.path, archived=args.include_archived)
    timeline = ts.timeline_of(table)
    actions = ["commit", "replacecommit"] + (["deltacommit"] if args.include_deltacommits else [])
    entries = ts.list_entries(timeline, actions=actions, states=["completed"],
                              include_archived=args.include_archived, start=args.start,
                              end=args.end)
    total = len(entries)
    if args.limit is not None:
        entries = entries[:args.limit]
    rows, sums, empty, merging = [], [0, 0, 0], [], []
    for entry in entries:
        metadata = ts.read_metadata(timeline, entry)
        if metadata is None:
            empty.append(ts.empty_warning(entry))
        totals = ts.commit_totals(metadata)
        values = [totals["updates"], totals["records"], totals["bytes"]]
        rows.append(row(entry.instant, entry.action, *values))
        if args.include_deltacommits and \
                (metadata or {}).get("operationType") in MERGING_OPERATIONS:
            merging.append(entry)
            values[0] = 0  # its delta commits have counted these updates
        sums = [a + b for a, b in zip(sums, values)]
    warnings = empty
    unlisted = unlisted_updates_warning(entries, merging,
                                        args.start is not None or total > len(entries) or
                                        not args.include_archived)
    if unlisted:
        warnings.append(unlisted)
    if not entries:
        warnings.append("No completed commit or replace commit to measure%s."
                        % ("" if args.include_deltacommits else
                           "; a merge-on-read table writes delta commits, counted with "
                           "--include-deltacommits"))
    rows.append(row(TOTAL_ROW, None, *sums))
    return lt.result(COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     total_rows=total + 1)


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
