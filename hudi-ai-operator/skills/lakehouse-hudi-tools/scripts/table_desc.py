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
"""Describe a Hudi table from its table properties: table type, table version, record key,
partition fields, ordering fields, key generator and merge mode.

One row per field, with the property it was read from, and one merge_property row for each stored
hoodie.record.merge.property.* setting. A field the table does not record is
null, never a default. --all adds every stored property, as hudi-cli `desc` and the
show_table_properties procedure list them. Works on a table version hudi-rs does not read,
with a warning, since only the properties are read.
"""

import sys

import lakehouse_tool as lt

COLUMNS = ["field", "value", "property"]

# (field, the properties that hold it, first wins, whether the value is a list of fields).
# The later keys are the older names of the same property, which hudi-rs also accepts.
FIELDS = [
    ("table_name", ["hoodie.table.name"], False),
    ("table_type", ["hoodie.table.type"], False),
    ("table_version", ["hoodie.table.version"], False),
    ("initial_table_version", ["hoodie.table.initial.version"], False),
    ("timeline_layout_version", ["hoodie.timeline.layout.version"], False),
    ("record_key_fields", ["hoodie.table.recordkey.fields"], True),
    ("partition_fields", ["hoodie.table.partition.fields"], True),
    ("ordering_fields", ["hoodie.table.ordering.fields", "hoodie.table.precombine.field"], True),
    ("key_generator_type", ["hoodie.table.keygenerator.type"], False),
    ("key_generator_class", ["hoodie.table.keygenerator.class",
                             "hoodie.datasource.write.keygenerator.class"], False),
    ("merge_mode", ["hoodie.record.merge.mode"], False),
    ("merge_strategy_id", ["hoodie.record.merge.strategy.id"], False),
    ("payload_class", ["hoodie.compaction.payload.class"], False),
    ("legacy_payload_class", ["hoodie.table.legacy.payload.class"], False),
    ("partial_update_mode", ["hoodie.table.partial.update.mode"], False),
    ("base_file_format", ["hoodie.table.base.file.format"], False),
    ("table_format", ["hoodie.table.format"], False),
    ("meta_fields_mode", ["hoodie.meta.fields.mode"], False),
    ("populate_meta_fields", ["hoodie.populate.meta.fields"], False),
    ("hive_style_partitioning", ["hoodie.datasource.write.hive_style_partitioning"], False),
    ("partition_path_urlencoded", ["hoodie.datasource.write.partitionpath.urlencode"], False),
    ("metadata_partitions", ["hoodie.table.metadata.partitions"], True),
    ("timeline_timezone", ["hoodie.table.timeline.timezone"], False),
    ("cdc_enabled", ["hoodie.table.cdc.enabled"], False),
]
# Settings of the merge, such as the column and value that mark a delete.
MERGE_PROPERTY_PREFIX = "hoodie.record.merge.property."


def split_fields(value):
    return [] if value.strip() == "" else [part.strip() for part in value.split(",")]


def execute(args):
    table, unsupported = lt.open_hudi_properties(args.path)
    options = lt.table_options(table)
    warnings, gaps = [], []
    if unsupported is not None:
        warnings.append(unsupported.message + " Only the stored properties are shown.")
    rows = []
    for field, keys, is_list in FIELDS:
        key = next((k for k in keys if k in options), None)
        value = options.get(key) if key else None
        if value is not None and is_list:
            value = split_fields(value)
        if value and field == "partition_fields":
            # CustomKeyGenerator stores field:type, such as ts:timestamp.
            value = [name.split(":")[0] for name in value]
        rows.append([field, value, key])
    rows += [["merge_property", options[key], key] for key in sorted(options)
             if key.startswith(MERGE_PROPERTY_PREFIX)]
    if options.get("hoodie.record.merge.mode") is None:
        gaps.append(lt.gap(
            "Resolve the merge mode of a table that does not record it", "apache/hudi#21224",
            "This table version stores no hoodie.record.merge.mode; Java derives it from the "
            "payload class and ordering fields. Shown as null until hudi-rs exposes it."))
    if args.all:
        rows += [["property", options[key], key] for key in sorted(options)]
    return lt.result(COLUMNS, rows, table=lt.table_identity(table), warnings=warnings,
                     gaps=gaps, secret_pairs=("property", "value"))


def parser():
    p = lt.Parser(prog="table_desc.py", description=__doc__)
    p.add_path()
    p.add_argument("--all", action="store_true",
                   help="Add every stored table property, one row each.")
    return p


if __name__ == "__main__":
    sys.exit(lt.run("table_desc", parser(), execute))
