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
"""Show the current schema of a Hudi table, as the latest commit records it or, before the first
commit, as the table was created with it.

One row per field, nested fields included: struct members as parent.child, list elements as
parent.element, map keys and values as parent.key and parent.value. Types are Arrow types, as
hudi-rs reads the schema. --with-meta-fields adds the _hoodie_ columns; --avro returns the
Avro schema text instead, in one row.
"""

import sys

import lakehouse_tool as lt

COLUMNS = ["column", "type", "nullable", "depth", "parent", "is_partition_field", "from_instant"]
CREATE_SCHEMA = "hoodie.table.create.schema"
AVRO_COLUMNS = ["from_instant", "avro_schema"]


def flatten(field, parent, depth, partition_fields, instant, rows):
    import pyarrow as pa

    path = field.name if parent is None else "%s.%s" % (parent, field.name)
    kind = field.type
    if pa.types.is_struct(kind):
        shown = "struct"
    elif pa.types.is_list(kind) or pa.types.is_large_list(kind) or \
            pa.types.is_fixed_size_list(kind):
        shown = "list"
    elif pa.types.is_map(kind):
        shown = "map"
    else:
        shown = str(kind)
    rows.append([path, shown, field.nullable, depth, parent,
                 depth == 0 and field.name in partition_fields, instant])
    if pa.types.is_struct(kind):
        for i in range(kind.num_fields):
            flatten(kind.field(i), path, depth + 1, partition_fields, instant, rows)
    elif shown == "list":
        flatten(kind.value_field, path, depth + 1, partition_fields, instant, rows)
    elif pa.types.is_map(kind):
        flatten(kind.key_field, path, depth + 1, partition_fields, instant, rows)
        flatten(kind.item_field, path, depth + 1, partition_fields, instant, rows)


def execute(args):
    table = lt.open_hudi_table(args.path)
    timeline = lt.hudi_call("reading the timeline", table.get_timeline)
    instant = lt.latest_commit(timeline)
    identity = lt.table_identity(table)
    rows, warnings = [], []
    if instant is None:
        if CREATE_SCHEMA not in lt.table_options(table):
            raise lt.ToolError("INSTANT_NOT_FOUND", "The table has no completed commit and "
                               "records no schema yet.",
                               "Write to the table first, or check the path.")
        warnings.append("The table has no completed commit; this is the schema it was created "
                        "with (%s)." % CREATE_SCHEMA)
    if args.avro:
        avro = lt.hudi_call("reading the latest schema", table.get_schema_in_avro_str)
        return lt.result(AVRO_COLUMNS, [[instant, avro]], table=identity, warnings=warnings)
    getter = table.get_schema_with_meta_fields if args.with_meta_fields else table.get_schema
    schema = lt.hudi_call("reading the latest schema", getter)
    partition_schema = lt.hudi_call("reading the partition schema", table.get_partition_schema)
    partition_fields = set(partition_schema.names)
    for field in schema:
        flatten(field, None, 0, partition_fields, instant, rows)
    if any(f.name.startswith("_hoodie_") and not f.nullable for f in schema):
        warnings.append("hudi-rs reports the _hoodie_ meta columns as not nullable; Spark and "
                        "the other query engines read them as nullable.")
    return lt.result(COLUMNS, rows, table=identity, warnings=warnings, limit=args.limit)


def parser():
    p = lt.Parser(prog="schema_show.py", description=__doc__)
    p.add_path()
    p.add_argument("--with-meta-fields", action="store_true",
                   help="Include the _hoodie_ meta columns.")
    p.add_argument("--avro", action="store_true",
                   help="Return the Avro schema text instead.")
    p.add_limit()
    return p


if __name__ == "__main__":
    sys.exit(lt.run("schema_show", parser(), execute))
