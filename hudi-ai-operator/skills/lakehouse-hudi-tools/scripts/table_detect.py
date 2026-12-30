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

# Tool: metadata | Formats: Hudi, Iceberg | Backends: python | Benefits from Spark: no
# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0", "hive-metastore-client==1.0.9", "boto3"]
# ///
"""Report whether a location holds a Hudi table, an Iceberg table, or a Hudi table in Iceberg
format, with its table version and timeline layout, and whether the tools support it.

Give a path, or a catalog and a database.table, which is resolved to its location first.
One row. The Hudi facts come from hudi-rs. For Iceberg, only the presence of Iceberg metadata
is checked here; the Iceberg tools read the rest.
"""

import argparse
import re
import sys

import catalog_client as cc
import lakehouse_tool as lt

COLUMNS = ["format", "managed_by", "name", "table_type", "table_version",
           "timeline_layout_version", "table_format", "supported", "support_detail",
           "location", "resolved_from"]


def iceberg_metadata_present(path):
    """Whether ``<path>/metadata`` holds an Iceberg metadata file, by file name only; None when
    that could not be checked."""
    try:
        from pyarrow import fs as pafs
    except ImportError:
        return None
    try:
        if "://" in path:
            # Hadoop's names for S3, which pyarrow does not know
            filesystem, root = pafs.FileSystem.from_uri(re.sub(r"(?i)^s3[an]://", "s3://", path))
        else:
            filesystem, root = pafs.LocalFileSystem(), path
        infos = filesystem.get_file_info(pafs.FileSelector(root.rstrip("/") + "/metadata",
                                                           allow_not_found=True))
    except Exception:  # noqa: BLE001 - whatever failed, the answer is unknown
        return None
    return any(i.base_name.endswith(".metadata.json") or i.base_name == "version-hint.text"
               for i in infos)


def resolve(args):
    if args.path:
        if args.catalog or args.table:
            raise lt.ToolError("INVALID_ARGUMENT", "Pass --path, or --catalog with --table, not "
                               "both.", "Run table_detect.py --help for usage.")
        return args.path, "path"
    if not (args.catalog and args.table):
        raise lt.ToolError("INVALID_ARGUMENT", "Pass --path, or --catalog with --table.",
                           "Run table_detect.py --help for usage.")
    database, name = cc.split_name(args.table)
    _, catalog, why = cc.configured(args, [args.catalog])[0]
    if catalog is None:
        raise lt.ToolError("CATALOG_NOT_REACHABLE", "The %s catalog is not configured: %s."
                           % (args.catalog, why), "Pass the catalog's address, or a --path.")
    table = None
    try:
        # A merge-on-read table may be registered only as its _ro and _rt views.
        for candidate in cc.candidate_names(name):
            table = catalog.get_table(database, candidate)
            if table is not None:
                break
    finally:
        catalog.close()
    if table is None:
        raise lt.ToolError("TABLE_NOT_FOUND", "%s has no table %s.%s." % (catalog.where, database,
                                                                           name),
                           "Check the database and table name, or pass the --path.")
    if not table.location:
        raise lt.ToolError("TABLE_NOT_READABLE", "%s.%s has no location in the catalog."
                           % (database, name), "Pass the table's --path.")
    try:
        location = lt.table_path(table.location)
    except argparse.ArgumentTypeError as exc:
        raise lt.ToolError("TABLE_NOT_READABLE", "The location of %s.%s in the catalog cannot be "
                           "used: %s." % (database, name, exc),
                           "Correct the registration, or pass the table's --path.") from None
    return location, "%s:%s.%s" % (args.catalog, database, table.name)


def execute(args):
    path, resolved_from = resolve(args)
    warnings = []
    hudi_table, unsupported = None, None
    try:
        hudi_table, unsupported = lt.open_hudi_properties(path)
    except lt.ToolError as exc:
        if exc.code != "TABLE_NOT_FOUND":
            raise
    iceberg = iceberg_metadata_present(path)
    if iceberg is None:
        warnings.append("Could not check for Iceberg metadata at this location.")

    if hudi_table is None:
        if iceberg is None:
            raise lt.ToolError("TABLE_NOT_READABLE", "No Hudi table at this location, and it could "
                               "not be checked for Iceberg metadata.",
                               "Check read access and the storage settings for this path; the "
                               "check needs pyarrow and a storage scheme that it reads.")
        if not iceberg:
            raise lt.ToolError("TABLE_NOT_FOUND", "No Hudi or Iceberg table at this location.",
                               "Check the path: a Hudi base path holds .hoodie, an Iceberg table "
                               "holds metadata/.") from None
        row = ["iceberg", "iceberg", None, None, None, None, "iceberg", None,
               "Use the Iceberg tools, which read the format version and the rest.",
               path, resolved_from]
        return lt.result(COLUMNS, [row], table={"format": "iceberg"}, warnings=warnings)

    options = lt.table_options(hudi_table)
    table_format = options.get("hoodie.table.format") or "native"
    if table_format != "native" or iceberg:
        fmt = "hudi-managed-iceberg" if (table_format == "iceberg" or iceberg) else "hudi"
    else:
        fmt = "hudi"
    if iceberg and table_format == "native":
        warnings.append("Iceberg metadata sits beside the Hudi timeline, though the table "
                        "records hoodie.table.format=native: another tool may write it.")
    if unsupported is not None:
        supported, detail = False, unsupported.message
    else:
        supported = True
        detail = "hudi-rs %s reads this table" % (lt.hudi_rs_version() or "")
        readable = lt.readable_table_versions()
        if readable:
            detail += " (table versions %s)" % ", ".join(map(str, readable))
    layout = options.get("hoodie.timeline.layout.version")
    if layout is None:
        warnings.append("The table records no timeline layout version.")
    identity = lt.table_identity(hudi_table)
    row = [fmt, "hudi", identity["name"], identity["type"], identity["version"], layout,
           table_format, supported, detail, path, resolved_from]
    return lt.result(COLUMNS, [row], table=identity, warnings=warnings)


def parser():
    p = lt.Parser(prog="table_detect.py", description=__doc__)
    p.add_path(required=False)
    p.add_argument("--catalog", choices=cc.CATALOGS, help="Resolve --table through this catalog.")
    p.add_argument("--table", help="database.table, with --catalog.")
    cc.add_arguments(p)
    return p


if __name__ == "__main__":
    sys.exit(lt.run("table_detect", parser(), execute))
