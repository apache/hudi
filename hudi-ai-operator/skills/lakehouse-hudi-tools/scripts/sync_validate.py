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
# dependencies = ["hudi==0.7.0", "hive-metastore-client==1.0.9", "boto3"]
# ///
"""Compare what a catalog has registered for a Hudi table with the table on storage.

For each registration (the table, and its _ro and _rt registrations): the location, the last
synced commit against the latest completed commit, the columns and their types, the partition
keys, and the registered partitions against the partitions that hold files. Each check is
MATCH, MISMATCH or UNCHECKED with both values. Storage facts come from hudi-rs. Nothing is
synced or repaired; a mismatch is evidence for catalog-sync-debugger, not a verdict.
"""

import sys

import catalog_client as cc
import lakehouse_tool as lt

COLUMNS = ["catalog", "database", "table", "check", "status", "catalog_value", "storage_value",
           "detail"]

# hudi-rs gives no completion times, which last_commit_completion_time_sync would be compared with.
LATE_COMMIT = ("compared by requested time: a commit requested before this one that completed "
               "after the sync is not detected")

# Arrow type names as the Hive metastore and Glue write the same types.
HIVE_TYPES = {"int8": "tinyint", "int16": "smallint", "int32": "int", "int64": "bigint",
              "float": "float", "double": "double", "bool": "boolean", "string": "string",
              "large_string": "string", "binary": "binary", "large_binary": "binary",
              "date32[day]": "date", "time32[ms]": "int", "time64[us]": "bigint"}


def hive_type(arrow_type, timestamp="timestamp"):
    """The type the sync registers for an Arrow type. ``timestamp`` is what it registers for a
    timestamp at any depth: timestamp, or bigint unless it was told to keep timestamps."""
    import pyarrow as pa

    if pa.types.is_struct(arrow_type):
        return "struct<%s>" % ",".join("%s:%s" % (f.name, hive_type(f.type, timestamp))
                                     for f in arrow_type)
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type):
        return "array<%s>" % hive_type(arrow_type.value_type, timestamp)
    if pa.types.is_map(arrow_type):
        return "map<%s,%s>" % (hive_type(arrow_type.key_type, timestamp),
                               hive_type(arrow_type.item_type, timestamp))
    if pa.types.is_decimal(arrow_type):
        return "decimal(%d,%d)" % (arrow_type.precision, arrow_type.scale)
    if pa.types.is_timestamp(arrow_type):
        return timestamp
    if pa.types.is_fixed_size_binary(arrow_type):
        return "binary"
    return HIVE_TYPES.get(str(arrow_type), str(arrow_type))


def norm_type(value):
    return "".join((value or "").lower().split())


def types_agree(catalog_type, arrow_type):
    return norm_type(catalog_type) in {norm_type(hive_type(arrow_type, timestamp))
                                       for timestamp in ("timestamp", "bigint")}


class Storage:
    """What the tools need from the table on storage, read through hudi-rs once."""

    def __init__(self, path):
        self.table = lt.open_hudi_table(path)
        timeline = lt.hudi_call("reading the timeline", self.table.get_timeline)
        commits = set()
        for getter in ("get_completed_commits", "get_completed_deltacommits",
                       "get_completed_replacecommits"):
            fn = getattr(timeline, getter, None)
            if fn is not None:
                commits.update(i.timestamp for i in lt.hudi_call("listing commits", fn))
        self.commits = sorted(commits)
        self.latest = lt.latest_commit(timeline)
        # Without a commit the schema is the one the table was created with, if it records one.
        self.has_schema = self.latest is not None or \
            "hoodie.table.create.schema" in lt.table_options(self.table)
        self.partition_fields = [f.name for f in lt.hudi_call(
            "reading the partition schema", self.table.get_partition_schema)] \
            if self.has_schema else None
        self._schema = None
        self._partitions = None

    def schema(self):
        if self._schema is None:
            self._schema = lt.hudi_call("reading the latest schema",
                                        self.table.get_schema_with_meta_fields)
        return self._schema

    def partitions(self):
        """Partition paths that hold a file in the latest snapshot."""
        if self._partitions is None:
            slices = lt.hudi_call("listing file slices", self.table.get_file_slices)
            self._partitions = sorted({s.partition_path for s in slices})
        return self._partitions


def check(rows, reg, name, matched, catalog_value, storage_value, detail=""):
    status = "UNCHECKED" if matched is None else ("MATCH" if matched else "MISMATCH")
    rows.append([reg.catalog, reg.database, reg.name, name, status, catalog_value, storage_value,
                 detail])


def relative_partition(location, base):
    """A registered partition location as a path below the base path, or None."""
    if not location:
        return None
    loc, root = location.rstrip("/"), base.rstrip("/")
    for prefix in (root, "file:" + root, "file://" + root):
        if loc.startswith(prefix + "/"):
            return loc[len(prefix) + 1:]
    try:
        a, b = cc.urlparse(loc), cc.urlparse(root)
    except ValueError:
        return None
    if a.netloc == b.netloc and a.path.startswith(b.path.rstrip("/") + "/") and \
            cc.same_location(loc[:len(loc) - len(a.path)] + b.path, root):
        return a.path[len(b.path.rstrip("/")) + 1:]
    return None


def validate(reg, storage, path, catalog, max_partitions, rows):
    check(rows, reg, "location", cc.same_location(reg.location, path), reg.location, path)
    check(rows, reg, "is_hudi", reg.is_hudi(), reg.input_format, "hudi")

    synced = reg.parameters.get("last_commit_time_sync")
    if synced is None:
        check(rows, reg, "last_synced_commit", None, None, storage.latest,
              "the registration has no last_commit_time_sync" if storage.latest else
              "the table has no completed commit to sync")
    else:
        behind = [c for c in storage.commits if c > synced]
        check(rows, reg, "last_synced_commit", synced == storage.latest, synced, storage.latest,
              "%d completed commit(s) after the last sync" % len(behind) if behind else
              LATE_COMMIT if synced == storage.latest else "")

    # The catalogs keep names in lower case, and Hudi's sync compares them ignoring case.
    partition_keys = [k for k, _ in reg.partition_keys]
    if storage.has_schema:
        validate_schema(reg, storage, partition_keys, rows)
    else:
        for name in ("partition_keys", "columns", "column_types"):
            check(rows, reg, name, None, None, None,
                  "the table has no completed commit and records no schema")

    if not partition_keys and storage.partition_fields == []:
        check(rows, reg, "partitions", True, [], [], "not partitioned")
        return
    validate_partitions(reg, storage, path, catalog, max_partitions, rows)


def validate_schema(reg, storage, partition_keys, rows):
    check(rows, reg, "partition_keys",
          [k.lower() for k in partition_keys] == [f.lower() for f in storage.partition_fields],
          partition_keys, storage.partition_fields)

    stored = {f.name.lower(): f.type for f in storage.schema()}
    registered = {c.lower(): t for c, t in reg.columns + reg.partition_keys}
    missing = [c for c in stored if c not in registered]
    extra = [c for c in registered if c not in stored]
    check(rows, reg, "columns", not missing and not extra, sorted(registered), sorted(stored),
          "; ".join(filter(None, ["not registered: " + ", ".join(missing) if missing else "",
                                  "not in the table schema: " + ", ".join(extra) if extra
                                  else ""])))
    differ = ["%s (%s vs %s)" % (c, registered[c], hive_type(stored[c])) for c in stored
              if c in registered and not types_agree(registered[c], stored[c])]
    check(rows, reg, "column_types", not differ, None, None, "; ".join(differ))


def validate_partitions(reg, storage, path, catalog, max_partitions, rows):
    try:
        parts, more = catalog.partitions(reg.database, reg.name, max_partitions)
    except lt.ToolError as exc:
        if exc.code != "CATALOG_NOT_REACHABLE":
            raise
        check(rows, reg, "partitions", None, None, None, lt.redact(exc.message))
        return
    if more:
        check(rows, reg, "partitions", None, None, None,
              "more than %d registered partitions; raise --max-partitions (the Hive metastore "
              "returns at most %d)" % (max_partitions, cc.HMS_MAX_PARTITIONS))
        return
    registered_paths = [relative_partition(loc, path) for _, loc in parts]
    outside = sum(1 for p in registered_paths if p is None)
    registered_set = {p for p in registered_paths if p is not None}
    on_storage = set(storage.partitions())
    unregistered = sorted(on_storage - registered_set)
    stale = sorted(registered_set - on_storage)
    detail = "; ".join(filter(None, [
        "not registered: " + ", ".join(unregistered[:50]) if unregistered else "",
        "registered without files: " + ", ".join(stale[:50]) if stale else "",
        "%d registered outside the base path" % outside if outside else ""]))
    check(rows, reg, "partitions", not unregistered and not stale and not outside,
          len(parts), len(on_storage), detail)


def execute(args):
    cc.check_partition_limit(args)
    wanted = cc.CATALOGS if args.catalog == "all" else (args.catalog,)
    storage = Storage(args.path)
    database, name = cc.split_name(args.table) if args.table else (None, None)
    rows, warnings, checked, answered = [], [], 0, 0
    for catalog_name, catalog, why in cc.configured(args, wanted):
        if catalog is None:
            if args.catalog != "all":
                raise lt.ToolError("CATALOG_NOT_REACHABLE", "The %s catalog is not configured: "
                                   "%s." % (catalog_name, why), "Pass the catalog's address.")
            if why.startswith(cc.CANNOT_READ):
                warnings.append("%s not checked: %s" % (catalog_name, why))
            continue
        try:
            catalog.ping()
            if args.table:
                regs = [t for t in (catalog.get_table(database, n) for n in
                                    cc.candidate_names(name)) if t is not None]
            else:
                import catalog_lookup
                regs = catalog_lookup.find_by_path(catalog, args.path, args.database,
                                                   args.max_tables, warnings)
            answered += 1
            if not regs:
                warnings.append("%s has no registration of this table." % catalog.where)
            for reg in regs:
                validate(reg, storage, args.path, catalog, args.max_partitions, rows)
                checked += 1
        except lt.ToolError as exc:
            if exc.code not in ("CATALOG_NOT_REACHABLE", "CAPABILITY_NOT_AVAILABLE") or \
                    args.catalog != "all":
                raise
            warnings.append("%s not checked: %s" % (catalog_name, exc.message))
        finally:
            catalog.close()
    if not answered:
        raise lt.ToolError("CATALOG_NOT_REACHABLE", " ".join(
            ["No catalog could be read, so no registration of this table was checked."] + warnings),
                           "Check the catalog addresses and credentials; catalog_lookup.py "
                           "shows the status of each catalog.")
    if not checked:
        raise lt.ToolError("TABLE_NOT_FOUND", " ".join(
            ["No catalog that could be read has a registration of this table."] + warnings),
                           "Check the catalog address and the table name; "
                           "catalog_lookup.py lists what each catalog holds.")
    return lt.result(COLUMNS, rows, table=lt.table_identity(storage.table), warnings=warnings)


def parser():
    p = lt.Parser(prog="sync_validate.py", description=__doc__)
    p.add_path()
    p.add_argument("--table", help="database.table as registered; without it the "
                                   "registrations are found by location.")
    p.add_argument("--catalog", choices=("all",) + cc.CATALOGS, default="all")
    p.add_argument("--database", action="append",
                   help="Without --table, scan only this database; repeat for more.")
    p.add_argument("--max-tables", type=lt.positive_int, default=2000)
    p.add_argument("--max-partitions", type=lt.positive_int, default=10000,
                   help="The most partitions to read per registration (default 10000; the Hive "
                        "metastore returns at most %d)." % cc.HMS_MAX_PARTITIONS)
    cc.add_arguments(p)
    return p


if __name__ == "__main__":
    sys.exit(lt.run("sync_validate", parser(), execute))
