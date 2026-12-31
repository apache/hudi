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

# Tool helper: what the timeline and commit tools share
"""What the timeline and commit tools share: opening a table, listing its instants on the
active and archived timelines, and reading the write statistics of a commit.

Instants, their states, completion times and contents all come from hudi-rs. The write
statistics are the ``partitionToWriteStats`` of the commit metadata that hudi-rs returns as
JSON; the totals below add them up as ``HoodieCommitMetadata``'s ``fetchTotal*`` methods do, so
they equal what the Spark SQL procedures report.
"""

import json
import os
from urllib.parse import unquote, urlsplit

import lakehouse_tool as lt

# hudi-rs reads the archived timeline only when the table is opened with this option.
ARCHIVE_OPTION = "hoodie.internal.timeline.archived.enabled"
WRITE_ACTIONS = ("commit", "deltacommit", "replacecommit")
ACTIONS = ("commit", "deltacommit", "replacecommit", "clean", "rollback", "restore", "savepoint",
           "compaction", "logcompaction", "clustering")
STATES = ("requested", "inflight", "completed")
ACTIVE, ARCHIVED = "active", "archived"
# Partitions that one warning names.
MAX_NAMED_PARTITIONS = 20
# The previous commit that a write statistic records for a new file group.
NULL_COMMIT = "null"

TRACKED = {
    "instants": "apache/hudi-rs#1412",
    "completion_time": "apache/hudi#21214",
    "archive": "apache/hudi#21215",
    "plans": "apache/hudi-rs#1718",
    "indexing": "apache/hudi-rs#1412",
}
PENDING_SERVICES = ("compaction", "logcompaction", "clustering")


def require(obj, attribute, capability, tracked_in):
    """``obj.attribute``, or ``CAPABILITY_NOT_AVAILABLE`` when the installed hudi-rs lacks it."""
    found = getattr(obj, attribute, None)
    if found is None:
        raise lt.ToolError(
            "CAPABILITY_NOT_AVAILABLE",
            "The installed hudi-rs (%s) cannot %s: it has no %s()."
            % (lt.hudi_rs_version() or "unknown version", capability, attribute),
            "Install a hudi-rs release that includes %s." % tracked_in)
    return found


def check_properties_file(path):
    """Refuse a local table whose hoodie.properties is not a regular file: hudi-rs would wait
    forever on a pipe. A missing file is left for hudi-rs to report."""
    if path.lower().startswith("file://"):
        path = unquote(urlsplit(path).path)
    elif "://" in path:
        return
    properties = os.path.join(path, ".hoodie", "hoodie.properties")
    if os.path.exists(properties) and not os.path.isfile(properties):
        raise lt.ToolError("TABLE_NOT_READABLE",
                           "The table's hoodie.properties is not a regular file.",
                           "Check the table's .hoodie folder; restore hoodie.properties.")


def open_table(path, archived=False):
    """The ``HudiTable`` at ``path``, after checking that hudi-rs reads its table version.

    ``archived``: open it so that the archived timeline can be read.
    """
    if not is_utf8(path):
        raise lt.ToolError("INVALID_ARGUMENT", "The table path is not valid UTF-8.",
                           "Give the table's base path as UTF-8.")
    check_properties_file(lt.table_path(path))
    version, _ = lt.read_table_version(path)
    readable = lt.readable_table_versions()
    if version is not None and readable is not None and version not in readable:
        raise lt.ToolError(
            "UNSUPPORTED_TABLE_VERSION",
            "The table at %s is at table version %d; the installed hudi-rs (%s) reads versions %s."
            % (path, version, lt.hudi_rs_version() or "unknown version",
               ", ".join(str(v) for v in readable)),
            "Use a hudi-rs release that reads table version %d, or the Spark SQL procedure."
            % version)
    return lt.open_hudi_table(path, {ARCHIVE_OPTION: "true"} if archived else None)


def metadata_table_path(path):
    """Where a table keeps its metadata table: hudi-rs opens it as a table of its own at this
    base path (its is_metadata_table() tests for the same suffix)."""
    return path.rstrip("/") + "/.hoodie/metadata"


def open_metadata_table(path, archived=False):
    open_table(path)  # the data table must exist and be readable first
    mdt = metadata_table_path(path)
    try:
        return open_table(mdt, archived=archived)
    except lt.ToolError as exc:
        if exc.code != "TABLE_NOT_FOUND":
            raise
        raise lt.ToolError("TABLE_NOT_FOUND", "The table at %s has no metadata table." % path,
                           "Leave out the metadata table option, or enable the metadata table "
                           "on the writer (hoodie.metadata.enable).") from None


def state_order(state):
    """Position of a state in requested, inflight, completed; any other comes last."""
    return STATES.index(state) if state in STATES else len(STATES)


def state_name(instant):
    """``requested``, ``inflight`` or ``completed``; hudi-rs gives a completed state as ''."""
    return instant.state or "completed"


class Entry:
    """One instant as the tools report it, with the timeline it was read from."""

    __slots__ = ("instant", "action", "state", "completion_time", "timeline", "raw")

    def __init__(self, raw, timeline):
        self.raw, self.timeline = raw, timeline
        self.instant = raw.requested_time
        self.action = raw.action
        self.state = state_name(raw)
        self.completion_time = raw.completion_time

    def row(self):
        return [self.instant, self.action, self.state, self.completion_time, self.timeline]


def in_window(instant, start, end):
    """Both ends included. The procedures' findInstantsInRange leaves the start out."""
    return (start is None or instant >= start) and (end is None or instant <= end)


def active_entries(timeline, actions=None, states=None):
    """The active timeline, each instant once in the latest state it reached."""
    get_instants = require(timeline, "get_instants", "list instants by action and state",
                           TRACKED["instants"])
    hudi_states = [s for s in (states or [])]
    raw = lt.hudi_call("listing the active timeline", get_instants, list(actions or []),
                       hudi_states)
    return [Entry(i, ACTIVE) for i in raw]


def archived_entries(timeline, completed_only=True):
    """The archived timeline: its completed entries, or with ``completed_only=False`` every
    entry hudi-rs returns. The archive of table version 6 keeps each instant's requested and
    inflight entries beside its completed one; that of 8 and 9, as hudi-rs reads it, only the
    completed ones. Listing the completed entries treats both alike without the tool working
    out which entries belong to one instant."""
    get_archived = require(timeline, "get_archived_instants", "read the archived timeline",
                           TRACKED["archive"])
    raw = lt.hudi_call("reading the archived timeline", get_archived)
    entries = [Entry(i, ARCHIVED) for i in raw]
    return [e for e in entries if e.state == "completed"] if completed_only else entries


def list_entries(timeline, actions=None, states=None, include_archived=False,
                 archived_only=False, start=None, end=None):
    """Instants of the active timeline, and of the archived one when asked, newest first.

    An instant on both timelines is listed once, from the active timeline.
    """
    entries = [] if archived_only else active_entries(timeline, actions, states)
    if include_archived or archived_only:
        seen = {(e.instant, e.action) for e in entries}
        for entry in archived_entries(timeline):
            if (entry.instant, entry.action) in seen:
                continue
            if actions and entry.action not in actions:
                continue
            if states and entry.state not in states:
                continue
            entries.append(entry)
    entries = [e for e in entries if in_window(e.instant, start, end)]
    entries.sort(key=lambda e: (e.instant, e.action, e.state), reverse=True)
    return entries


# Timelines read from tables of version 8 or later, kept with the timeline so its id stays its own.
_LSM_TIMELINES = {}
# Deeper JSON than this is not shown: the output could not be written.
MAX_SHOWN_DEPTH = 64


def timeline_of(table):
    """The table's timeline, remembering whether the table is of version 8 or later."""
    timeline = lt.hudi_call("reading the timeline", table.get_timeline)
    version = int(lt.table_options(table).get("hoodie.table.version") or 0)
    if version >= 8:
        _LSM_TIMELINES[id(timeline)] = timeline
    return timeline


EMPTY_ON_V8 = ("hudi-rs also fails this way on an empty metadata file of table version 8 or 9, "
              "which the procedures count as a commit that wrote nothing.")


def _read_text(timeline, entry):
    try:
        return lt.hudi_call("reading instant %s (%s, %s)" % (entry.instant, entry.action,
                                                            entry.state),
                            timeline.get_instant_metadata_in_json, entry.raw)
    except lt.ToolError as exc:
        if exc.code != "TABLE_NOT_READABLE" or entry.state != "completed" \
                or id(timeline) not in _LSM_TIMELINES:
            raise
        raise lt.ToolError(exc.code, "%s %s" % (exc.message, EMPTY_ON_V8),
                           exc.remedy) from None


def read_metadata(timeline, entry):
    """The instant's commit metadata as a dict, ``None`` when its file is empty. Contents that
    are not well-formed commit metadata are ``TABLE_NOT_READABLE``."""
    text = _read_text(timeline, entry)
    if not text:
        return None
    try:
        metadata = json.loads(text)
    except (ValueError, RecursionError):
        metadata = None
    if not isinstance(metadata, dict) or _too_deep(metadata, MAX_SHOWN_DEPTH) \
            or not _well_formed(metadata):
        raise lt.ToolError("TABLE_NOT_READABLE",
                           "The contents of instant %s (%s) are not well-formed commit metadata."
                           % (entry.instant, entry.action),
                           "The instant file may be corrupt; see its contents with "
                           "timeline_inspect.py --instant %s." % entry.instant)
    return metadata


def show_metadata(timeline, entry):
    """(contents, warning) of an instant for showing it: the parsed JSON, the text as hudi-rs
    returned it when it is not JSON, or ``None`` for an empty file or one hudi-rs cannot read,
    in which case the warning says why."""
    try:
        text = _read_text(timeline, entry)
    except lt.ToolError as exc:
        return None, "Instant %s (%s, %s): %s" % (entry.instant, entry.action, entry.state,
                                                  exc.message)
    if not text:
        return None, None
    return _shown_text("Instant %s (%s, %s)" % (entry.instant, entry.action, entry.state), text)


def _shown_text(name, text):
    try:
        contents, too_deep = json.loads(text), False
    except RecursionError:
        contents, too_deep = None, True
    except ValueError:
        return text, "%s is not JSON; its text is shown as it is." % name
    if too_deep or _too_deep(contents, MAX_SHOWN_DEPTH):
        return None, ("%s is nested more than %d levels deep and is not shown."
                      % (name, MAX_SHOWN_DEPTH))
    return contents, None


# Actions whose plan stays in the requested file while the inflight one is empty. On table
# version 6 a pending clustering is a replacecommit.
PLANNED_ACTIONS = ("compaction", "logcompaction", "clustering", "clean", "rollback", "restore",
                   "replacecommit")


def show_plan(timeline, entry):
    """(plan, warning) of an instant that has gone inflight, whose own file is empty."""
    name = "Instant %s (%s, %s)" % (entry.instant, entry.action, entry.state)
    get_plan = getattr(timeline, "get_instant_plan_in_json", None)
    if get_plan is None:
        return None, ("%s: its plan was not read. It is in the requested file of the instant, "
                      "which the installed hudi-rs (%s) cannot read; that needs %s."
                      % (name, lt.hudi_rs_version() or "unknown version", TRACKED["plans"]))
    try:
        text = lt.hudi_call("reading the plan of instant %s" % entry.instant, get_plan, entry.raw)
    except lt.ToolError as exc:
        return None, "%s: its plan was not read: %s" % (name, exc.message)
    if not text:
        return None, "%s: its requested file is empty, so it has no plan to show." % name
    return _shown_text(name, text)


def _too_deep(value, limit):
    """Whether the parsed JSON nests more than ``limit`` levels, checked without recursion."""
    pending = [(value, 1)]
    while pending:
        current, depth = pending.pop()
        if isinstance(current, (dict, list)):
            if depth > limit:
                return True
            children = current.values() if isinstance(current, dict) else current
            pending.extend((child, depth + 1) for child in children)
    return False


# The range of a Java long, which the writers store counts in.
LONG_MIN, LONG_MAX = -(1 << 63), (1 << 63) - 1


def _is_count(value):
    if value is None or isinstance(value, bool):
        return value is None
    try:
        return LONG_MIN <= int(value) <= LONG_MAX
    except (TypeError, ValueError, OverflowError):
        return False


def is_utf8(text):
    """Whether a command-line string can be passed on as UTF-8."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _is_text(value):
    return value is None or isinstance(value, str)


def _well_formed(metadata):
    """Whether the write statistics and replaced file ids, where present, have the shape the
    tools read."""
    by_partition = metadata.get("partitionToWriteStats")
    if by_partition is not None:
        if not isinstance(by_partition, dict):
            return False
        for stats in by_partition.values():
            if stats is None:
                continue
            if not isinstance(stats, list):
                return False
            for stat in stats:
                if not isinstance(stat, dict) or not all(
                        _is_count(v) for k, v in stat.items() if k.startswith(("num", "total"))):
                    return False
                if not all(_is_text(stat.get(k)) for k in ("prevCommit", "fileId", "path",
                                                           "partitionPath")):
                    return False
    if not _is_text(metadata.get("operationType")):
        return False
    replaced = metadata.get("partitionToReplaceFileIds")
    if replaced is None:
        return True
    return isinstance(replaced, dict) and all(
        v is None or (isinstance(v, list) and all(isinstance(i, str) for i in v))
        for v in replaced.values())


def empty_warning(entry):
    """The warning for a completed commit whose metadata file is empty."""
    return ("Commit %s has an empty metadata file; it counts as writing nothing, as the "
            "procedures count it." % entry.instant)


def write_stats(metadata):
    """``partition path -> [write stat]`` of commit metadata (empty for an empty commit)."""
    return (metadata or {}).get("partitionToWriteStats") or {}


def replaced_only_warning(entry, metadata, wanted=None):
    """A warning that names the partitions where the commit replaced files and wrote none, or
    None. Dropping a partition, or overwriting a table with data for fewer partitions, leaves
    them without a write statistic. ``wanted``: a partition to look at alone."""
    written = write_stats(metadata)
    names = sorted(p for p, ids in ((metadata or {}).get("partitionToReplaceFileIds") or {}).items()
                   if ids and p not in written and wanted in (None, p.strip("/")))
    if not names:
        return None
    more = len(names) - MAX_NAMED_PARTITIONS
    return ("Commit %s (%s) replaced files and wrote none in %d partition(s), which have no row: "
            "%s%s." % (entry.instant, metadata.get("operationType") or entry.action, len(names),
                       ", ".join("'%s'" % n for n in names[:MAX_NAMED_PARTITIONS]),
                       " and %d more" % more if more > 0 else ""))


def all_stats(partition_to_stats):
    return [s for stats in partition_to_stats.values() for s in (stats or [])]


def num(stat, field):
    value = stat.get(field)
    if value is None:
        return 0
    if not _is_count(value):
        raise lt.ToolError("TABLE_NOT_READABLE", "A write statistic's %s is not a number." % field,
                           "The instant file may be corrupt; inspect it with timeline_inspect.py "
                           "--instant.")
    return int(value)


def is_new_file(stat):
    """HoodieCommitMetadata#fetchTotalFilesInsert: the previous commit is ``null``."""
    prev = stat.get("prevCommit")
    return prev is not None and prev.lower() == NULL_COMMIT


def is_updated_file(stat):
    """HoodieCommitMetadata#fetchTotalFilesUpdated: a previous commit that is not ``null``."""
    prev = stat.get("prevCommit")
    return prev is not None and prev.lower() != NULL_COMMIT


def commit_totals(metadata):
    """The totals of one commit, as ``HoodieCommitMetadata``'s ``fetchTotal*`` methods give
    them: a dict of bytes, files added and updated, partitions, records written, inserted,
    updated and deleted, and errors. Inserts count only write statistics that record a
    previous commit, as fetchTotalInsertRecordsWritten does."""
    by_partition = write_stats(metadata)
    stats = all_stats(by_partition)
    return {
        "bytes": sum(num(s, "totalWriteBytes") for s in stats),
        "files_added": sum(1 for s in stats if is_new_file(s)),
        "files_updated": sum(1 for s in stats if is_updated_file(s)),
        "files": len(stats),
        "partitions": len(by_partition),
        "records": sum(num(s, "numWrites") for s in stats),
        "inserts": sum(num(s, "numInserts") for s in stats if s.get("prevCommit") is not None),
        "updates": sum(num(s, "numUpdateWrites") for s in stats),
        "deletes": sum(num(s, "numDeletes") for s in stats),
        "errors": sum(num(s, "totalWriteErrors") for s in stats),
    }


# The order in which ShowCommitFilesProcedure and the other commit procedures look an instant
# time up when several completed write instants share it.
LOOKUP_ORDER = ("commit", "replacecommit", "deltacommit")


def find_commit(timeline, instant, include_archived):
    """The completed commit, delta commit or replace commit at ``instant``.

    Raises ``INSTANT_NOT_FOUND``, saying whether the instant is pending or may be archived.
    """
    entries = list_entries(timeline, actions=list(WRITE_ACTIONS + PENDING_SERVICES),
                           include_archived=include_archived, start=instant, end=instant)
    completed = {e.action: e for e in entries
                 if e.state == "completed" and e.action in WRITE_ACTIONS}
    for action in LOOKUP_ORDER:
        if action in completed:
            return completed[action]
    pending = [e for e in entries if e.state != "completed" or e.action in PENDING_SERVICES]
    if pending:
        raise lt.ToolError("INSTANT_NOT_FOUND",
                           "The %s at %s is %s, not completed: it has no write statistics yet."
                           % (pending[0].action, instant, pending[0].state),
                           "Pick a completed commit; list them with commits_show.py.")
    where = "active or archived timeline" if include_archived else "active timeline"
    raise lt.ToolError(
        "INSTANT_NOT_FOUND", "No completed commit at %s on the %s." % (instant, where),
        "List the commits with commits_show.py." if include_archived else
        "List the commits with commits_show.py, or pass --include-archived for an older one.")


def check_window(start, end):
    if start is not None and end is not None and start > end:
        raise lt.ToolError("INVALID_ARGUMENT", "--start %s is after --end %s." % (start, end),
                           "Give --start at or before --end.")


def add_window(parser):
    parser.add_argument("--start", type=lt.instant_time, default=None,
                        help="Keep instants requested at or after this time.")
    parser.add_argument("--end", type=lt.instant_time, default=None,
                        help="Keep instants requested at or before this time.")


def add_include_archived(parser):
    parser.add_argument("--include-archived", action="store_true",
                        help="Also read the archived timeline.")


def completion_time_gaps(table, entries):
    """A gap when completed instants carry no completion time (table version 6)."""
    version = lt.table_options(table).get("hoodie.table.version")
    if any(e.state == "completed" and e.completion_time is None for e in entries):
        return [lt.gap("Completion time on table version %s" % version, TRACKED["completion_time"],
                       "Timeline layout 1 records no completion time in the file name; Java "
                       "takes it from the completed file's modification time, which hudi-rs "
                       "does not read. completion_time is null for these instants.")]
    return []
