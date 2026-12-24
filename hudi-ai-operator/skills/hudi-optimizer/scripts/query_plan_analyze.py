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
"""Report Spark file scans from EXPLAIN, a saved SQL page or an event log."""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from html import unescape

from optimizer_cli import Parser, ToolError, nonnegative, read_text, run
from spark_events import StageJobs, events, stage_attempt, task_outcome

COLUMNS = [
    "executionId", "scanId", "scan", "filesRead", "bytesRead", "bytesBasis", "partitionsRead",
    "partitionsPruned", "partitionFilters", "dataSkippingApplied", "scanTimeMillis", "nodeId", "table", "scanStatus",
]
# Only expose simple catalog identifiers. The full label can contain paths or predicates.
SCAN = re.compile(
    r"((?:FileScan|Scan)[ \t]+(?!ExistingRDD\b|OneRowRelation\b|In-memory\b|time\b)[\w.-]+|BatchScan\b)"
    r"(?:[ \t]+([a-z_]\w*(?:\.[a-z_]\w*)*)(?=[ \t]*(?:$|[\[(\r\n])))?", re.IGNORECASE)
CACHE = ("InMemoryTableScan", "Scan In-memory table ", "InMemoryRelation")
METRICS = {
    "number of files read": "files", "size of files read": "file_size", "bytes read": "bytes",
    "number of partitions read": "partitions", "number of partitions pruned": "pruned",
    "scan time": "time", "number of output rows": "rows", "data skipping applied": "skipping",
}
BYTES = {unit: 1024**i for i, unit in enumerate(("b", "kib", "mib", "gib", "tib", "pib"))}
MILLIS = {"ms": 1, "s": 1000, "m": 60000, "min": 60000, "h": 3600000}


def metric_value(name, raw):
    if raw is None:
        return None
    if name == "skipping":
        return {"true": True, "false": False, "1": True, "0": False}.get(str(raw).strip().lower())
    if isinstance(raw, int):
        return raw
    # Spark UI totals may be followed by (min, median, max).
    text = re.sub(r"^total .*?\n", "", raw.strip().lower()).partition("(")[0].strip()
    match = re.fullmatch(r"([\d,]+(?:\.\d+)?)\s*([a-z]*)", text)
    if match:
        number, unit = match[1].replace(",", ""), match[2]
        if not unit and number.isdecimal():
            return int(number)
        units = MILLIS if name == "time" else BYTES if name in ("bytes", "file_size") else {}
        if unit in units:
            return round(float(number) * units[unit])


@dataclass
class Scan:
    name: str
    table: str | None
    node_id: int | None = None
    cached: bool = False
    filters: bool | None = None
    index: str | None = None
    metrics: dict = field(default_factory=dict)
    nanos: bool = False
    replaced: bool = False

    def describe(self, text):
        if match := re.search(r"PartitionFilters:\s*\[([^\]]*)", text, re.IGNORECASE):
            self.filters = bool(match[1].strip())
        if re.search(r"\b(?:Format: Hoodie|Location: HoodieFileIndex)", text):
            self.index = "hudi"
        elif re.search(r"\bLocation: (?:InMemory|Catalog)FileIndex", text):
            self.index = "spark"


def final_nodes(tree):
    # Skip each adaptive plan's initial subtree. A cache reader's filter subqueries
    # are siblings of InMemoryRelation, not part of the cached input.
    skip = cache = reader = None
    for line in tree.splitlines():
        body = line.lstrip(" |:")
        depth = len(line) - len(body)
        if not body or (skip is not None and depth > skip):
            continue
        label = body.lstrip("+-*0123456789() ")
        if label.rstrip() == "== Initial Plan ==":
            skip = depth
            continue
        skip = None
        if cache is not None and depth <= cache:
            cache = None
        if cache is None:
            if label.startswith("InMemoryRelation"):
                cache, reader = depth, None
            elif reader is None or depth <= reader:
                reader = depth if label.startswith(CACHE) else None
        yield label, cache is not None or reader is not None


def from_text(plan):
    physical = plan.rsplit("== Physical Plan ==", 1)[-1]
    for section in re.split(r"(?m)^(?:Subquery:\d+ Hosting operator id = .*|Subplan:\d+\s*$)", physical):
        # FORMATTED repeats the tree as numbered detail blocks.
        tree, *details = re.split(r"(?m)^\((\d+)\) +", section)
        nodes = final_nodes(tree)
        if details:
            ids = {int(m[1]): cached for label, cached in nodes if (m := re.search(r"\((\d+)\)\s*$", label))}
            blocks = ((i, body, ids.get(i, False)) for i, body in zip(map(int, details[::2]), details[1::2])
                      if not ids or i in ids)
        else:
            blocks = ((None, label, cached) for label, cached in nodes)
        for node_id, block, cached in blocks:
            if match := SCAN.match(block):
                scan = Scan(*match.groups(), node_id, cached)
                scan.describe(block)
                yield scan


def ui_graph(text):
    """Normalize Spark's saved DOT labels and copied metrics to the REST node shape."""
    if text.lstrip().startswith("{"):
        return json.loads(text)
    page = unescape(text)
    labels = re.findall(r'(\d+)\s*\[[^\]\n]*?\blabel="([^"\n]+)"', page)
    descriptions = dict(re.findall(r'<div id="plan-meta-data-(\d+)">(.*?)</div>', text, re.DOTALL))
    edges = [{"fromId": int(a), "toId": int(b)} for a, b in re.findall(r"(\d+)\s*->\s*(\d+);", page)]
    nodes = []
    for node_id, label in labels or [(None, page)]:
        node = None
        # A heading starts a new operator. Metric totals can occupy the next line.
        lines = re.sub(r"</?b>", "", label.replace("<br>", "\n")).splitlines()
        for line in map(str.strip, lines):
            if not line:
                continue
            name, _, raw = line.partition(":")
            name = name.lower().partition(" total (")[0]
            if node and name in METRICS:
                metric = {"name": name, "value": raw if " total (" not in line.lower() else ""}
                node["metrics"].append(metric)
            elif node and name in ("location", "format", "partitionfilters"):
                node["description"] += "\n" + line
            elif node and re.match(r"(?i)\d|true$|false$", line):
                if node["metrics"] and not node["metrics"][-1]["value"]:
                    node["metrics"][-1]["value"] = line
            elif SCAN.match(line) or line.startswith(CACHE):
                node = {"nodeName": line, "nodeId": int(node_id) if node_id else None, "metrics": [],
                        "description": unescape(descriptions.get(node_id, line))}
                nodes.append(node)
            elif ":" not in line and " total (" not in line:
                node = None
    return {"nodes": nodes, "edges": edges}


def ui_scans(text):
    page = ui_graph(text)
    execution, nodes = page.get("id"), page.get("nodes") or []
    plans = list(from_text(page.get("planDescription") or ""))
    if not nodes:
        for scan in plans:
            yield execution, scan
        return
    # Spark graph edges run from child to parent.
    children = defaultdict(list)
    for edge in page.get("edges", []):
        children[edge["toId"]].append(edge["fromId"])
    pending = [n["nodeId"] for n in nodes if n.get("nodeId") is not None and n["nodeName"].startswith(CACHE)]
    cached = set()
    while pending:
        key = pending.pop()
        if key not in cached:
            cached.add(key)
            pending.extend(children[key])

    scans = []
    for node in nodes:
        if match := SCAN.match(node["nodeName"].strip()):
            key = node.get("nodeId")
            scan = Scan(*match.groups(), key, key in cached)
            scan.describe(node.get("description", ""))
            scan.metrics = {m["name"].lower(): m["value"] for m in node.get("metrics", [])}
            scans.append(scan)
    # REST graph and FORMATTED IDs differ. Only attach unambiguous metadata.
    count = Counter(s.table for s in scans + plans)
    by_table = {s.table: s for s in plans}
    for scan in scans:
        if count[scan.table] == 2 and scan.table in by_table:
            plan = by_table[scan.table]
            scan.index, scan.filters = plan.index, plan.filters
        yield execution, scan


@dataclass
class Execution:
    selected: bool
    ended: bool = False
    scans: list = field(default_factory=list)
    history: dict = field(default_factory=dict)
    bindings: dict = field(default_factory=dict)
    driver: dict = field(default_factory=dict)
    pending: dict = field(default_factory=lambda: defaultdict(set))
    totals: dict = field(default_factory=lambda: defaultdict(Counter))
    uncertain: set = field(default_factory=set)

    def visit(self, node, cached=False):
        name = node["nodeName"]
        metrics = [m for m in node.get("metrics", []) if m["name"].lower() in METRICS]
        match = SCAN.match(name)
        self.bindings.update((m["accumulatorId"], bool(match)) for m in metrics)
        if match:
            scan = Scan(*match.groups(), node.get("nodeId"), cached)
            meta = node.get("metadata") or {}
            scan.describe(f"Format: {meta.get('Format')} Location: {meta.get('Location')} {node.get('simpleString', '')}")
            if "PartitionFilters" in meta:
                scan.filters = meta["PartitionFilters"].strip() != "[]"
            scan.metrics = {m["name"].lower(): m["accumulatorId"] for m in metrics}
            scan.nanos = any(m.get("metricType") == "nsTiming" for m in metrics)
            yield scan
        for child in node.get("children", []):
            yield from self.visit(child, cached or name.startswith(CACHE))

    def plan(self, event):
        # AQE can remove a join after either side has already been scanned.
        for scan in self.scans:
            if scan.metrics:
                scan.replaced = True
                self.history[frozenset(scan.metrics.values())] = scan
        root = event.get("sparkPlanInfo")
        self.scans = list(self.visit(root) if root else from_text(event.get("physicalPlanDescription", "")))

    def stage(self, key, kind, event):
        stage, attempt = key
        if self.selected and (attempt or event.get("Failure Reason")):
            self.uncertain.add(stage)
        if kind == "SparkListenerStageCompleted":
            self.pending.pop(key, None)
            return
        seen = self.pending[key]
        if not self.selected or kind != "SparkListenerTaskEnd":
            return
        info, outcome = event["Task Info"], task_outcome(event)
        if outcome is None:  # Resubmitted invalidates an earlier shuffle result.
            self.uncertain.add(stage)
        # Index is local to this attempt, which is all we need for speculative duplicates.
        index = info.get("Index", info.get("Partition ID", -1))
        if outcome != "succeeded" or index < 0 or index in seen:
            return
        seen.add(index)
        for acc in info.get("Accumulables", []):
            # Only task-local updates are additive. AQE may expose their scan later.
            metric, delta = acc["ID"], acc.get("Update")
            if delta is None or not self.bindings.get(metric, (acc.get("Name") or "").lower() in METRICS):
                continue
            if (value := int(delta)) >= 0:
                self.totals[stage][metric] += value

    def results(self, notes):
        totals = Counter({k: int(v) for k, v in self.driver.items() if self.bindings.get(k) and int(v) >= 0})
        # A retried stage may only recompute some partitions. Do not publish partial sums.
        self.uncertain.update(stage for stage, _ in self.pending)
        unknown = {i for stage in self.uncertain for i in self.totals.get(stage, ()) if self.bindings.get(i)}
        for values in self.totals.values():
            totals.update(values)
        if unknown:
            notes.append("Retried or unfinished stages make affected task metrics unknown.")
            for metric in unknown:
                totals.pop(metric, None)
        seen = set()
        for scan in [*self.scans, *self.history.values()]:
            ids = frozenset(scan.metrics.values())
            if ids and ids in seen:
                continue
            seen.add(ids)
            scan.metrics = {name: totals.get(i) for name, i in scan.metrics.items()}
            yield scan


def log_scans(args, notes):
    jobs = StageJobs()
    active, owners = {}, {}
    running = defaultdict(set)
    for kind, event in events(args.event_log, notes):
        execution = event.get("executionId")
        if kind in ("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate"):
            if execution not in active:
                active[execution] = Execution(args.execution_id in (None, execution))
            if active[execution].selected:
                active[execution].plan(event)
        elif kind == "SparkListenerDriverAccumUpdates":
            state = active.get(execution)
            if state and state.selected:
                state.driver.update(event["accumUpdates"])
        elif active and kind in ("SparkListenerStageSubmitted", "SparkListenerTaskEnd", "SparkListenerStageCompleted"):
            info = event if kind == "SparkListenerTaskEnd" else event["Stage Info"]
            key = stage_attempt(info)
            # A stage can identify its owner before the first available AQE plan.
            if key not in owners:
                owners[key] = jobs.sql_execution(key[0], event, active)
            if state := active.get(owners[key]):
                state.stage(key, kind, info)
            if kind == "SparkListenerStageCompleted":
                del owners[key]
        elif kind in ("SparkListenerJobStart", "SparkListenerJobEnd", "SparkListenerSQLExecutionEnd"):
            # SQLExecutionEnd may precede the last job's TaskEnd events.
            if kind != "SparkListenerSQLExecutionEnd":
                sql_id = jobs.update(kind, event)
                if sql_id is None or args.execution_id not in (None, int(sql_id)):
                    continue
                execution = int(sql_id)
                if kind == "SparkListenerJobStart":
                    running[execution].add(event["Job ID"])
                    continue
                running[execution].discard(event["Job ID"])
                if not running[execution]:
                    del running[execution]
            state = active.get(execution)
            if not state:
                continue
            if kind == "SparkListenerSQLExecutionEnd":
                state.ended = True
            if state.ended and execution not in running:
                del active[execution]
                for key in state.pending:
                    del owners[key]
                if not active:
                    owners.clear()
                if state.selected:
                    for scan in state.results(notes):
                        yield execution, scan
    for execution, state in active.items():
        if state.selected:
            for scan in state.results(notes):
                yield execution, scan


def analyze(args, notes):
    if args.execution_id is not None and not args.event_log:
        raise ToolError("INVALID_ARGUMENT", "An execution ID needs an event log.", "Use --event-log.")
    if args.one_directory_per_partition and args.total_partitions is None:
        raise ToolError("INVALID_ARGUMENT", "Missing partition total.", "Supply --total-partitions.")
    if args.event_log:
        scans = log_scans(args, notes)
    elif args.sql_ui:
        scans = ui_scans(read_text(args.sql_ui))
    else:
        scans = ((None, scan) for scan in from_text(read_text(args.explain)))

    previous = None
    ordinal = count = skipped = 0
    for execution, scan in scans:
        facts = {key: metric_value(key, scan.metrics.get(name)) for name, key in METRICS.items()}
        # Driver-side file selection can include branches that LIMIT never executes.
        observed = any(facts[k] for k in ("rows", "time", "bytes"))
        selected = any(facts[k] is not None for k in ("files", "file_size", "partitions", "pruned"))
        status = "observed" if observed else "selected" if selected else "unknown"
        if status == "unknown" and (scan.cached or scan.replaced):
            skipped += int(scan.cached)
            continue
        count += 1
        ordinal = ordinal + 1 if previous == execution else 1
        previous = execution
        hudi = scan.index == "hudi" or scan.name.lower().endswith(("hudifilegroup", "hoodie-parquet"))
        read, pruned, total = facts["partitions"], facts["pruned"], args.total_partitions
        if total is not None:
            # A MOR or bootstrap partition can have several Spark directories.
            logical = read
            if read and (hudi or scan.index is None) and not args.one_directory_per_partition:
                logical = None
            if (count > 1 or (logical or 0) > total or (pruned or 0) > total
                    or (logical is not None and pruned is not None and logical + pruned != total)):
                raise ToolError("INVALID_ARGUMENT", "Partition total is ambiguous or inconsistent.",
                                "Supply a total only for one scan of the same snapshot.")
            if logical is not None and pruned is None:
                pruned = total - logical
                notes.append("Estimated partitionsPruned can include file-level skipping.")
            elif read and logical is None:
                notes.append("Verify one directory per logical partition before subtracting directory counts.")

        size, basis = facts["bytes"], None
        if size is not None:
            basis = "bytes_read"
        elif facts["file_size"] is not None:
            size = facts["file_size"]
            basis = "spark_delegate_size" if hudi else "selected_file_size"
        duration = facts["time"]
        if scan.nanos and duration is not None:
            duration //= 1_000_000
        yield [execution, ordinal, scan.name, facts["files"], size, basis, read, pruned, scan.filters,
               facts["skipping"], duration, scan.node_id, scan.table, status]

    if skipped:
        notes.append(f"Omitted {skipped} unconfirmed scan references below cache readers.")
    elif not count:
        raise ToolError("NO_SCAN", "No file scan found.", "Provide a physical plan with scan nodes.")
    notes.append("Selected files can exceed physical IO. Filters alone cannot prove skipping.")


if __name__ == "__main__":
    parser = Parser(__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--explain", help="Spark physical plan file or - for pasted text")
    source.add_argument("--event-log", help="Spark event log path")
    source.add_argument("--sql-ui", help="Saved SQL execution HTML, copied metrics or REST JSON")
    parser.add_argument("--execution-id", type=nonnegative, help="SQL execution ID within the event log")
    parser.add_argument("--total-partitions", type=nonnegative, help="Known partition count for a single scan")
    parser.add_argument("--one-directory-per-partition", action="store_true",
                        help="Confirm Spark reports exactly one directory per logical partition for this scan")
    parser.add_limit()
    raise SystemExit(run(parser, COLUMNS, analyze))
