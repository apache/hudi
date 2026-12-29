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

"""Read each selected source once. No raw timeline, HFile or data file readers."""

import json
import math
from functools import cached_property
from time import time

from health_cli import ToolError, open_table

WRITES = {"commit", "deltacommit", "replacecommit"}
COMMITS_TIMELINE = WRITES | {"clustering"}
WRITE_TIMELINE = COMMITS_TIMELINE | {"compaction", "logcompaction"}


class Skip(Exception):
    """A missing signal must not turn into a healthy verdict."""


def verdict(unhealthy, **evidence):
    return ("UNHEALTHY" if unhealthy else "HEALTHY"), evidence


def completed(instant):
    return instant.state in ("", "completed")


class Context:
    def __init__(self, args, table, options):
        self.args = args
        self.table = table
        self.options = options
        self.now_ms = int(time() * 1000)
        self.partitions = set(filter(None, options.get("hoodie.table.metadata.partitions", "").split(",")))
        self.props = dict(args.hoodie_conf)
        # Alternate property names from HoodieMetadataConfig.
        for bound in ("min", "max"):
            for old, new in (("record", "global.record.level"), ("partitioned.record", "record.level")):
                alias = f"hoodie.metadata.{old}.index.{bound}.filegroup.count"
                if alias in self.props:
                    self.props.setdefault(f"hoodie.metadata.{new}.index.{bound}.filegroup.count", self.props[alias])

    def prop(self, key, default, *, required=True):
        if key not in self.props and required and not self.args.apply_all_defaults:
            raise Skip(f"Supply --hoodie-conf {key}=VALUE or explicitly allow --apply-all-defaults.")
        value = self.props.get(key, default)
        try:
            if isinstance(default, bool):
                return {"true": True, "false": False}[str(value).lower()]
            if isinstance(default, (int, float)):
                number = type(default)(value)
                if number <= 0 or not math.isfinite(number):
                    raise ValueError
                return number
            return value
        except (ValueError, KeyError, OverflowError):
            raise ToolError("INVALID_ARGUMENT", f"Invalid writer setting for {key}.",
                            "Use a positive number or a true/false flag as appropriate.") from None

    @cached_property
    def timeline(self):
        return self.table.get_timeline()

    @cached_property
    def instants(self):
        # get_instants is being added in apache/hudi-rs#1412.
        if not hasattr(self.timeline, "get_instants"):
            raise Skip("Requires active service and pending instants from hudi-rs (#21216).")
        return self.timeline.get_instants()

    @cached_property
    def writes(self):
        if hasattr(self.timeline, "get_instants"):
            return [i for i in self.instants if completed(i) and i.action in WRITES]
        return sorted(self.timeline.get_completed_commits() + self.timeline.get_completed_deltacommits()
                      + self.timeline.get_completed_replacecommits(), key=lambda i: i.timestamp)

    @cached_property
    def clusters(self):
        return self.timeline.get_completed_clustering_commits()

    def metadata(self, instant):
        try:
            return json.loads(self.timeline.get_instant_metadata_in_json(instant))
        except Exception as exc:
            if "not found" in str(exc).lower() or "no such file" in str(exc).lower():
                raise ToolError("INSTANT_NOT_FOUND", "The selected instant is no longer available.",
                                "Reload the active timeline and retry.") from None
            raise

    @cached_property
    def mdt(self):
        if "files" not in self.partitions:
            raise Skip("No initialized metadata files partition.")
        # The metadata table uses a virtual partition field for slice listings.
        try:
            return open_table(self.args.path.rstrip("/") + "/.hoodie/metadata", metadata_table=True)
        except ToolError as exc:
            raise Skip(f"Metadata table unavailable ({exc.code}).") from None

    @cached_property
    def metadata_timeline(self):
        return self.mdt.get_timeline()

    @cached_property
    def slices(self):
        self.require_deep()
        return self.table.get_file_slices()

    def require_deep(self):
        if self.args.depth != "deep":
            raise Skip("File listings require --depth deep.")


def delta_lag(timeline):
    commits = timeline.get_completed_commits()
    deltas = timeline.get_completed_deltacommits()
    if not commits:
        return None, len(deltas)
    last = commits[-1].timestamp
    if any(getattr(i, "completion_time", None) is None and i.timestamp < last for i in deltas):
        raise Skip("Delta commits before compaction require completion times from hudi-rs (#21214).")
    return last, sum(i.timestamp != last and (getattr(i, "completion_time", None) or i.timestamp) > last
                     for i in deltas)
