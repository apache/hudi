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

"""Health signals for the metadata table and registered index partitions."""

import json
import math
from collections import defaultdict
from urllib.parse import unquote

from health_cli import ToolError, open_table
from health_context import Skip, delta_lag, verdict


def metadata_sync(ctx):
    enabled = ctx.prop("hoodie.metadata.enable", True)
    timeline = ctx.metadata_timeline
    if not enabled:
        return verdict(True, metadata_present=True, writer_enabled=False)
    deltas = timeline.get_completed_deltacommits()
    # Bootstrap instants have no real write time. They cannot establish lag.
    latest = deltas[-1] if deltas and deltas[-1].epoch_mills >= 1000 else None
    behind = sum(i.timestamp > latest.timestamp for i in ctx.writes) if latest else 0
    evidence = {"synced_instant": latest.timestamp if latest else None, "writes_behind": behind}
    if ctx.args.depth == "cheap" or behind:
        return verdict(behind > 0, **evidence)
    return compare_listings(ctx, evidence)


def compare_listings(ctx, evidence):
    # hudi-rs can fall back to storage when metadata is unavailable. A match
    # only establishes agreement between the two read plans, not MDT integrity.
    direct = ctx.slices
    preferred = open_table(ctx.args.path, use_metadata=True)
    if ctx.writes and preferred.get_timeline().get_latest_commit_timestamp() != ctx.writes[-1].timestamp:
        raise Skip("The timeline changed between listings. Retry on a stable snapshot.")
    indexed = preferred.get_file_slices()
    partitions = sorted({s.partition_path for s in direct} | {s.partition_path for s in indexed})
    sample = set(partitions[:2] + partitions[-18:])

    def files(slices):
        return {(s.partition_path, name) for s in slices if s.partition_path in sample
                for name in [s.base_file_name, *s.log_file_names] if name}

    differences = files(direct) ^ files(indexed)
    return verdict(bool(differences), **evidence, sampled_partitions=len(sample),
                   differing_files=len(differences), examples=sorted(differences)[:5],
                   listing_sources="storage vs metadata-preferred (storage fallback possible)")


def metadata_compaction(ctx):
    if not ctx.prop("hoodie.metadata.enable", True):
        raise Skip("Metadata disabled by the writer.")
    trigger = ctx.prop("hoodie.metadata.compact.max.delta.commits", 10)
    last, count = delta_lag(ctx.metadata_timeline)
    return verdict(count > 2 * trigger, last_compaction=last, delta_commits=count,
                   threshold=2 * trigger)


def index_coverage(ctx):
    enabled = {
        "hoodie.metadata.enable": "files",
        "hoodie.metadata.index.column.stats.enable": "column_stats",
        "hoodie.metadata.index.bloom.filter.enable": "bloom_filters",
        "hoodie.metadata.index.partition.stats.enable": "partition_stats",
        "hoodie.metadata.record.index.enable": "record_index",
        "hoodie.metadata.global.record.level.index.enable": "record_index",
        "hoodie.metadata.record.level.index.enable": "record_index",
    }
    expected = set(ctx.args.index)
    expected.update(name for key, name in enabled.items() if ctx.prop(key, False, required=False))
    building = set(filter(None, ctx.options.get("hoodie.table.metadata.partitions.inflight", "").split(",")))
    if not (expected or building or ctx.partitions):
        raise Skip("No registered or expected indexes.")
    missing = expected - ctx.partitions
    return verdict(bool(missing or building), registered=sorted(ctx.partitions),
                   missing=sorted(missing), building=sorted(building))


def is_partitioned_record_index(ctx):
    from pyarrow.fs import FileSystem, FileType

    # Follow HoodieTableMetaClient.getIndexDefinitionPath and the table-relative
    # path checks in hudi-mdt-health's index_defs_read.py.
    key = "hoodie.table.index.defs.path"
    relative = ctx.options.get(key, ".hoodie/.index_defs/index.json")
    if (any(part in ("", ".", "..") for part in relative.split("/"))
            or unquote(relative) != relative or "\\" in relative or ":" in relative):
        raise Skip("Unsafe relative path in hoodie.table.index.defs.path.")
    try:
        # hudi-rs preserves the Hadoop s3a scheme, but PyArrow expects s3.
        base_url = ctx.table.base_url
        if base_url.startswith("s3a://"):
            base_url = "s3://" + base_url.removeprefix("s3a://")
        fs, root = FileSystem.from_uri(base_url)
        path = root.rstrip("/") + "/" + relative
        if fs.get_file_info(path).type == FileType.NotFound:
            if key in ctx.options:
                raise Skip("The configured index definition file is missing.")
            return False  # Older global record indexes predate the definitions file.
        with fs.open_input_stream(path) as stream:
            definitions = json.load(stream)["indexDefinitions"]
        options = definitions.get("record_index", {}).get("indexOptions", {})
        return {"true": True, "false": False}[str(options.get("isPartitioned", False)).lower()]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        raise Skip("Cannot read the record index definition. Check its contents and storage access.") from None


def record_index(ctx):
    if "record_index" not in ctx.partitions:
        raise Skip("Record index is not initialized.")
    ctx.require_deep()
    partitioned = is_partitioned_record_index(ctx)
    prefix = "hoodie.metadata.record.level" if partitioned else "hoodie.metadata.global.record.level"
    minimum = ctx.prop(prefix + ".index.min.filegroup.count", 1 if partitioned else 10)
    maximum = ctx.prop(prefix + ".index.max.filegroup.count", 10 if partitioned else 10000)
    limit = ctx.prop("hoodie.metadata.record.index.max.filegroup.size", 1024 ** 3)
    growth = ctx.prop("hoodie.metadata.record.index.growth.factor", 2.0)
    if minimum > maximum:
        raise ToolError("INVALID_ARGUMENT", "Record index minimum exceeds maximum.",
                        "Check the configured file group counts.")
    if limit < 48:
        raise Skip("A file group cannot fit the 48-byte average index record.")
    groups = [s for s in ctx.mdt.get_file_slices() if s.partition_path == "record_index"]
    if not groups:
        raise Skip("No record index file groups exposed by hudi-rs (#21217).")
    if not partitioned:
        return size_groups(groups, minimum, maximum, limit, growth)

    by_partition = defaultdict(list)
    for group in groups:
        # record-index-<escaped data partition>-<group>-0
        parts = group.file_id.split("-")
        if len(parts) != 5 or not parts[-3]:
            raise Skip("Cannot identify the data partition of a record index file group.")
        partition = unquote(parts[-3])
        by_partition[partition].append(group)

    # Keep the evidence bounded and report a failing partition ahead of
    # healthy ones, even if the latter have more file groups.
    worst = None
    failures = 0
    for partition, slices in by_partition.items():
        status, evidence = size_groups(slices, minimum, maximum, limit, growth)
        failed = status == "UNHEALTHY"
        failures += failed
        rank = (failed, not evidence["floor_bound"], evidence["ideal"] / len(slices), evidence["largest_bytes"])
        if worst is None or rank > worst:
            worst = rank
            example = dict(evidence, data_partition=partition)
    return verdict(failures > 0, data_partitions=len(by_partition), unhealthy_partitions=failures, **example)


def size_groups(groups, minimum, maximum, limit, growth):
    # RecordIndexSizingCheck uses base bytes after the first compaction and
    # counts log bytes only for the largest group and for log-only indexes.
    bases = [s.base_file_size for s in groups if s.base_file_name]
    sizes = [s.total_size_bytes() for s in groups]
    records = sum(bases or sizes) // 48
    estimate = math.ceil(records * growth) // (limit // 48)
    ideal = max(minimum, min(maximum, estimate))
    floor = minimum == maximum or estimate <= minimum
    undersized = not floor and len(groups) < math.ceil(0.5 * ideal)
    oversized = max(sizes) > int(1.5 * limit)
    return verdict(undersized or oversized, file_groups=len(groups), estimated_records=records,
                   ideal=ideal, floor_bound=floor, min_healthy_groups=math.ceil(0.5 * ideal),
                   largest_bytes=max(sizes), max_healthy_bytes=int(1.5 * limit))
