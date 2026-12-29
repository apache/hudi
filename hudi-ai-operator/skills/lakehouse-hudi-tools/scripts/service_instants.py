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
# Tool helper: instant listing shared by the table-service and recovery tools.

"""Instant listing shared by the table-service and recovery tools (compaction, clean,
clustering, rollback, restore and savepoint).

Every Hudi fact comes from hudi-rs: the instants from ``HudiTimeline.get_instants`` and
``get_archived_instants``, and what an instant holds from ``get_instant_metadata_in_json``.
This module only selects among them and turns the JSON into Python values.
"""

import json

import lakehouse_tool as lt

ARCHIVED_OPTION = "hoodie.internal.timeline.archived.enabled"
# hudi-rs names a completed instant's state with an empty string
STATE_NAMES = {"requested": "requested", "inflight": "inflight", "": "completed"}
STATE_RANK = {"requested": 0, "inflight": 1, "completed": 2}
ACTIVE, ARCHIVED = "active", "archived"

# The capabilities hudi-rs lacks that these tools report as gaps.
PLAN_OF_LATER_STATE = (
    "Read the plan of a table service or restore that has moved past requested",
    "apache/hudi#21216",
    "hudi-rs returns what the instant's latest file holds: the commit metadata of a completed "
    "compaction or clustering, the restore metadata of a completed restore, and nothing for an "
    "inflight one. The plan in its requested file is not reachable.")
ARCHIVED_PLAN = (
    "Read the plan of an archived table service on table version 8 and above",
    "apache/hudi#21215",
    "The archived timeline of table version 8 and above returns the completed instant's metadata "
    "only, not the plan the archive keeps beside it.")


def gap(spec, detail=None):
    capability, tracked_in, text = spec
    return lt.gap(capability, tracked_in, detail or text)


class Entry:
    """One instant: its requested time, action, state and completion time, the timeline it came
    from, and the hudi-rs ``HudiInstant`` objects that represent it there (several for an
    archived instant that the archive records in more than one state)."""

    __slots__ = ("time", "action", "state", "completion_time", "timeline", "instants")

    def __init__(self, instant, timeline):
        self.time = instant.requested_time
        self.action = instant.action
        self.state = state_name(instant)
        self.completion_time = instant.completion_time
        self.timeline = timeline
        self.instants = [instant]

    @property
    def instant(self):
        """The hudi-rs instant in the latest state recorded."""
        return self.instants[-1]

    @property
    def pending(self):
        return self.state != "completed"

    def in_state(self, state):
        """The hudi-rs instant of this entry in ``state``, or None."""
        for instant in self.instants:
            if state_name(instant) == state:
                return instant
        return None


def state_name(instant):
    """The state of a hudi-rs instant as the output names it; an unknown one is kept as is."""
    return STATE_NAMES.get(instant.state, instant.state)


def _state_rank(instant):
    # an unknown state ranks below requested, so it is never taken as the latest
    return STATE_RANK.get(state_name(instant), -1)


LISTING_ONLY = ("state", "start", "end", "include_archived")


def add_listing_args(parser):
    parser.add_argument("--state", choices=("pending", "completed", "all"), default=None,
                        help="Pending (requested or inflight), completed, or all instants "
                             "(the default).")
    parser.add_argument("--start", type=lt.instant_time,
                        help="Only instants requested at or after this time.")
    parser.add_argument("--end", type=lt.instant_time,
                        help="Only instants requested at or before this time.")
    parser.add_argument("--include-archived", action="store_true",
                        help="Also list instants from the archived timeline.")
    parser.add_limit()


def _time_key(time):
    """An instant time of 14 digits (seconds) ordered with those of 17 (milliseconds) as the
    timeline orders it: as the last millisecond of its second."""
    return time.ljust(17, "9")


def _start_key(time):
    """--start given in seconds takes in the whole second."""
    return time.ljust(17, "0")


def check_range(args):
    if args.start and args.end and _start_key(args.start) > _time_key(args.end):
        raise lt.ToolError("INVALID_ARGUMENT", "--start %s is after --end %s."
                           % (args.start, args.end), "Give --start at or before --end.")


def check_listing_args(args):
    """--instant picks one instant, so the listing filters cannot apply to it."""
    check_range(args)
    if getattr(args, "instant", None):
        given = ["--" + name.replace("_", "-") for name in LISTING_ONLY
                 if getattr(args, name, None) not in (None, False)]
        if given:
            raise lt.ToolError("INVALID_ARGUMENT", "%s only filters the list and cannot be "
                               "given with --instant." % ", ".join(given),
                               "Drop %s, or drop --instant to list." % ", ".join(given))


# The hudi-rs these tools need: the first release with the timeline API below. It is newer than
# the helper's HUDI_RS_REQUIREMENT, which the other tools pin.
HUDI_RS_FOR_SERVICES = "hudi>=0.8.0"
# What these tools call on hudi-rs objects; an older hudi-rs lacks some of them.
REQUIRED_API = {
    "HudiTable": ("get_timeline", "is_mor"),
    "HudiTimeline": ("get_instants", "get_archived_instants", "get_instant_metadata_in_json"),
}


def require_api(obj, kind, names):
    missing = [name for name in names if not hasattr(obj, name)]
    if missing:
        raise lt.ToolError("CAPABILITY_NOT_AVAILABLE",
                           "The installed hudi-rs%s has no %s.%s."
                           % (" " + lt.hudi_rs_version() if lt.hudi_rs_version() else "",
                              kind, ", ".join(missing)),
                           "These tools need %s, which adds the timeline API: run them with "
                           "'uv run', or pip install '%s'." % (HUDI_RS_FOR_SERVICES,
                                                               HUDI_RS_FOR_SERVICES))


def open_table(path):
    """The table and its timeline, with the archived timeline readable on request."""
    return open_with(path, {ARCHIVED_OPTION: "true"})


def check_hudi_rs():
    """CAPABILITY_NOT_AVAILABLE, naming the release these tools need, when hudi-rs is missing
    or older than that release. Checked on the classes, before a table is opened, so that an
    older hudi-rs never sees options it does not know."""
    try:
        hudi = lt.hudi_module()
    except lt.ToolError as exc:
        raise lt.ToolError(exc.code, exc.message,
                           "Run the tool with 'uv run', which installs it, or: pip install '%s'"
                           % HUDI_RS_FOR_SERVICES) from None
    for kind, names in REQUIRED_API.items():
        require_api(getattr(hudi, kind, None), kind, names)


def open_with(path, options):
    check_hudi_rs()
    table = lt.open_hudi_table(path, options)
    require_api(table, "HudiTable", REQUIRED_API["HudiTable"])
    timeline = lt.hudi_call("reading the timeline", table.get_timeline)
    require_api(timeline, "HudiTimeline", REQUIRED_API["HudiTimeline"])
    return table, timeline


def active_entries(timeline, actions):
    instants = lt.hudi_call("listing the active timeline", timeline.get_instants,
                            actions=list(actions))
    return [Entry(i, ACTIVE) for i in instants]


def archived_entries(timeline, actions):
    """One entry per archived instant time, in its latest recorded state. Before table version 8
    the archive records each state of an instant as its own entry."""
    instants = lt.hudi_call("reading the archived timeline", timeline.get_archived_instants)
    by_time = {}
    for instant in instants:
        if instant.action not in actions:
            continue
        entry = by_time.get(instant.requested_time)
        if entry is None:
            by_time[instant.requested_time] = Entry(instant, ARCHIVED)
            continue
        entry.instants.append(instant)
        entry.instants.sort(key=_state_rank)
        latest = entry.instants[-1]
        entry.action = latest.action
        entry.state = state_name(latest)
        entry.completion_time = latest.completion_time or entry.completion_time
    return list(by_time.values())


def entries(timeline, actions, include_archived):
    """Instants of the given actions, newest first. An instant on both timelines is taken from
    the active one."""
    found = active_entries(timeline, actions)
    if include_archived:
        active_times = {e.time for e in found}
        found += [e for e in archived_entries(timeline, actions) if e.time not in active_times]
    found.sort(key=lambda e: _time_key(e.time), reverse=True)
    return found


def select(found, args):
    """Entries that pass --state, --start and --end."""
    out = []
    for entry in found:
        if args.state == "pending" and not entry.pending:
            continue
        if args.state == "completed" and entry.pending:
            continue
        if args.start and _time_key(entry.time) < _start_key(args.start):
            continue
        if args.end and _time_key(entry.time) > _time_key(args.end):
            continue
        out.append(entry)
    return out


def find(timeline, actions, time, accept=None, what="instant"):
    """The entry at ``time`` among ``actions``, from the active timeline or else the archive.
    ``accept(entry)`` can turn down an entry of the right action that is not the right kind (a
    commit that is not a compaction). An instant on the active timeline is decided there alone,
    as in ``entries()``: a copy left in the archive is not consulted. Raises INSTANT_NOT_FOUND."""
    for loader in (lambda: active_entries(timeline, actions),
                   lambda: archived_entries(timeline, actions)):
        matches = [entry for entry in loader() if entry.time == time]
        if matches:
            for entry in matches:
                if accept is None or accept(entry):
                    return entry
            break
    raise lt.ToolError("INSTANT_NOT_FOUND",
                       "No %s at %s on the active or the archived timeline." % (what, time),
                       "List them with the same tool without --instant, adding "
                       "--include-archived for older ones.")


def metadata(timeline, instant):
    """What the instant holds, as a dict, or None when its record is empty or not a JSON
    object."""
    text = lt.hudi_call("reading instant %s" % instant.requested_time,
                        timeline.get_instant_metadata_in_json, instant)
    if not text or not text.strip():
        return None
    try:
        value = json.loads(text)
    except ValueError:
        raise lt.ToolError("TABLE_NOT_READABLE", "The metadata of instant %s is not valid JSON."
                           % instant.requested_time,
                           "Check the instant's file on the timeline; it may be damaged.") from None
    return value if isinstance(value, dict) else None


def completed_metadata(timeline, entry, what):
    """The metadata of a completed instant, or TABLE_NOT_READABLE when ``metadata()`` finds
    none: the detail of an instant whose record is missing is unknown, not empty."""
    meta = metadata(timeline, entry.instant)
    if meta is None:
        raise lt.ToolError("TABLE_NOT_READABLE",
                           "Completed %s %s has no readable metadata on the %s timeline."
                           % (what, entry.time, entry.timeline),
                           "Its record is empty or not a JSON object, so its detail is unknown; "
                           "hudi-cli reads the same record.")
    return meta


def count(value):
    """Length of a list or map from the metadata; 0 when absent."""
    return len(value) if isinstance(value, (list, dict)) else 0


def count_in(meta, key):
    """count() of ``meta[key]``, or None when the instant's file was empty (``meta`` None): an
    unknown count is null, never zero."""
    return None if meta is None else count(meta.get(key))


def is_mor(table):
    return bool(table.is_mor)
