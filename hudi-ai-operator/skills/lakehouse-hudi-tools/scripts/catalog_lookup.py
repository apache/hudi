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
"""Look a table up in the Hive metastore and in Glue: registered name, location, schema and
partitions. Also reports which catalogs this session can reach.

--table database.name looks the name up, and for a merge-on-read table also its _ro and _rt
registrations. --path finds the registrations whose location is that path, scanning the
databases given with --database (all of them by default, up to --max-tables tables).
--detail summary (default) gives one row per catalog and registration; columns gives the
registered columns; partitions the registered partitions. A catalog that is not configured or
cannot be reached is a row with that status: its registration is unknown, not absent.
Nothing is registered, altered or synced.
"""

import sys

import catalog_client as cc
import lakehouse_tool as lt

SUMMARY = ["catalog", "status", "database", "table", "query_type", "table_type", "location",
           "location_matches", "is_hudi", "column_count", "partition_keys", "partition_count",
           "last_commit_time_sync", "detail"]
COLUMNS = ["catalog", "database", "table", "position", "column", "type", "is_partition_key"]
PARTITIONS = ["catalog", "database", "table", "values", "location"]


candidate_names = cc.candidate_names


def find_by_name(catalog, database, name):
    found = []
    for candidate in candidate_names(name):
        table = catalog.get_table(database, candidate)
        if table is not None:
            found.append(table)
    return found


def find_by_path(catalog, path, databases, max_tables, warnings):
    found, scanned = [], 0
    for database in databases or catalog.databases():
        for name in catalog.tables(database):
            if scanned >= max_tables:
                warnings.append("%s: stopped after %d tables; pass --database or a larger "
                                "--max-tables to scan the rest." % (catalog.where, max_tables))
                return found
            scanned += 1
            table = catalog.get_table(database, name)
            if table is not None and cc.same_location(table.location, path):
                found.append(table)
    return found


def read_partitions(catalog, table, max_partitions, warnings, consequence):
    """The partitions and whether there are more, or ``(None, False)`` with a warning when the
    catalog could not list them, so that the other registrations are still read."""
    try:
        return catalog.partitions(table.database, table.name, max_partitions)
    except lt.ToolError as exc:
        if exc.code != "CATALOG_NOT_REACHABLE":
            raise
        warnings.append("%s; %s." % (exc.message, consequence % table.qualified_name))
        return None, False


def summary_row(catalog_name, table, path, max_partitions, catalog, warnings):
    count = None
    if table.partition_keys:
        parts, more = read_partitions(catalog, table, max_partitions, warnings,
                                      "partition_count of %s is left unknown")
        if more:
            warnings.append("%s has more than %d partitions; partition_count is left unknown."
                            % (table.qualified_name, max_partitions))
        elif parts is not None:
            count = len(parts)
    else:
        count = 0
    matches = cc.same_location(table.location, path) if path else None
    return [catalog_name, "registered", table.database, table.name, table.query_type(),
            table.table_type, table.location, matches, table.is_hudi(), len(table.columns),
            [k for k, _ in table.partition_keys], count,
            table.parameters.get("last_commit_time_sync"), ""]


def status_row(catalog_name, status, detail, database=None, name=None):
    return [catalog_name, status, database, name] + [None] * 9 + [lt.redact(detail)]


def lookup(args):
    if bool(args.path) == bool(args.table):
        raise lt.ToolError("INVALID_ARGUMENT", "Pass exactly one of --path and --table.",
                           "Run catalog_lookup.py --help for usage.")
    # A malformed location matches nothing, itself included.
    if args.path and not cc.same_location(args.path, args.path):
        raise lt.ToolError("INVALID_ARGUMENT", "The path is not a valid location.",
                           "Pass a local path or a URI such as s3://bucket/table.")
    database, name = cc.split_name(args.table) if args.table else (None, None)
    wanted = cc.CATALOGS if args.catalog == "all" else (args.catalog,)
    warnings, found, rows, statuses = [], [], [], []
    for catalog_name, catalog, why in cc.configured(args, wanted):
        if catalog is None:
            statuses.append(status_row(catalog_name, "not_configured", why, database, name))
            continue
        try:
            catalog.ping()
            tables = find_by_name(catalog, database, name) if args.table else find_by_path(
                catalog, args.path, args.database, args.max_tables, warnings)
            if not tables:
                statuses.append(status_row(catalog_name, "not_registered",
                                       "%s has no such registration" % catalog.where,
                                       database, name))
            for table in tables:
                found.append((catalog_name, catalog, table))
                if args.detail == "summary":
                    rows.append(summary_row(catalog_name, table, args.path, args.max_partitions,
                                            catalog, warnings))
                elif args.detail == "columns":
                    keys = table.columns + table.partition_keys
                    rows += [[catalog_name, table.database, table.name, i, col, kind,
                              i >= len(table.columns)] for i, (col, kind) in enumerate(keys)]
                else:
                    parts, more = read_partitions(catalog, table, args.max_partitions, warnings,
                                                  "the partitions of %s are not listed")
                    if more:
                        warnings.append("%s: only the first %d partitions are listed."
                                        % (table.qualified_name, args.max_partitions))
                    rows += [[catalog_name, table.database, table.name, values, location]
                             for values, location in parts or []]
        except lt.ToolError as exc:
            if exc.code == "CAPABILITY_NOT_AVAILABLE":
                statuses.append(status_row(catalog_name, "client_missing",
                                       "%s %s" % (exc.message, exc.remedy), database, name))
            elif exc.code == "CATALOG_NOT_REACHABLE":
                statuses.append(
                    status_row(catalog_name, "unreachable", exc.message, database, name))
            else:
                raise
        finally:
            catalog.close()
    if args.detail == "summary":
        rows = statuses + rows
    else:
        unknown = [r[0] for r in statuses if r[1] != "not_registered"]
        if unknown:
            warnings.append("Not checked, so registration there is unknown: %s."
                            % ", ".join(unknown))
    return rows, found, warnings


def execute(args):
    cc.check_partition_limit(args)
    rows, _, warnings = lookup(args)
    columns = {"summary": SUMMARY, "columns": COLUMNS, "partitions": PARTITIONS}[args.detail]
    return lt.result(columns, rows, warnings=warnings, limit=args.limit)


def parser():
    p = lt.Parser(prog="catalog_lookup.py", description=__doc__)
    p.add_path(required=False)
    p.add_argument("--table", help="database.table to look up.")
    p.add_argument("--catalog", choices=("all",) + cc.CATALOGS, default="all",
                   help="Which catalogs to ask (default: every configured one).")
    p.add_argument("--detail", choices=("summary", "columns", "partitions"), default="summary")
    p.add_argument("--database", action="append",
                   help="With --path, scan only this database; repeat for more.")
    p.add_argument("--max-tables", type=lt.positive_int, default=2000,
                   help="With --path, the most tables to scan per catalog (default 2000).")
    p.add_argument("--max-partitions", type=lt.positive_int, default=10000,
                   help="The most partitions to read per table (default 10000; the Hive "
                        "metastore returns at most %d)." % cc.HMS_MAX_PARTITIONS)
    cc.add_arguments(p)
    p.add_limit()
    return p


if __name__ == "__main__":
    sys.exit(lt.run("catalog_lookup", parser(), execute))
