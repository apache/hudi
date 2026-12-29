# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Read recorded schemas through hudi-rs and compare Avro fields."""

import json

from diagnostic_cli import DiagnosticError

COLUMNS = ["from_instant", "to_instant", "column", "change", "before", "after", "compatible"]

# ALTER_SCHEMA can introduce these top-level columns into recorded schemas.
# Match HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION, as HoodieSchemaUtils.removeMetadataFields does.
HUDI_METADATA_FIELDS = {
    "_hoodie_commit_time",
    "_hoodie_commit_seqno",
    "_hoodie_record_key",
    "_hoodie_partition_path",
    "_hoodie_file_name",
    "_hoodie_operation",
}


def parse_schema(text):
    from avro.errors import AvroException
    from avro.schema import RecordSchema, parse

    try:
        schema = parse(text)
        if isinstance(schema, RecordSchema):
            return schema
    except (AvroException, TypeError, ValueError, KeyError):
        pass
    raise DiagnosticError(
        "INVALID_SCHEMA", "Expected an Avro record.", "Check the schema JSON and field types."
    )


class CommitSchemas:
    def __init__(self, path):
        from hudi import HudiCoreError, HudiTable

        try:
            table = HudiTable(path)
            options = table.hudi_options()
            self.timeline = table.get_timeline()
        except HudiCoreError as exc:
            # hudi 0.7.0 reports table opening failures through a single exception class.
            message = str(exc)
            if "Only support table version" in message:
                raise DiagnosticError(
                    "CAPABILITY_NOT_AVAILABLE",
                    "hudi 0.7.0 reads table versions 6, 8 and 9.",
                    "Use a binding supporting this version before inspecting schemas.",
                ) from exc
            if "hoodie.properties" in message and "not found" in message:
                raise DiagnosticError(
                    "TABLE_NOT_FOUND", "Table properties not found.", "Supply the table base path."
                ) from exc
            raise DiagnosticError(
                "TABLE_NOT_READABLE",
                "hudi-rs could not open the table.",
                "Check the storage credentials, path and table version.",
            ) from exc
        self.info = {
            "path": path,
            "name": options.get("hoodie.table.name"),
            "type": options.get("hoodie.table.type"),
            "version": options.get("hoodie.table.version"),
        }
        self.instants = {}
        for getter in (
            self.timeline.get_completed_commits,
            self.timeline.get_completed_deltacommits,
            self.timeline.get_completed_replacecommits,
            self.timeline.get_completed_clustering_commits,
        ):
            for entry in getter():
                self.instants[entry.timestamp] = entry
        self.times = sorted(self.instants)
        if not self.times:
            raise DiagnosticError(
                "INSTANT_NOT_FOUND",
                "No completed writes on the active timeline.",
                "Check that the table has a completed write.",
            )

    def require(self, timestamp):
        if timestamp not in self.instants:
            raise DiagnosticError(
                "INSTANT_NOT_FOUND",
                f"No completed write at {timestamp}.",
                "Use a requested time from the active timeline.",
            )
        return timestamp

    def schema(self, timestamp):
        from hudi import HudiCoreError

        try:
            metadata = json.loads(self.timeline.get_instant_metadata_in_json(self.instants[timestamp]))
        except (HudiCoreError, ValueError) as exc:
            raise DiagnosticError(
                "METADATA_NOT_READABLE",
                f"Cannot read commit {timestamp}.",
                "Check timeline accessibility and whether the instant was archived.",
            ) from exc
        schema = (metadata.get("extraMetadata") or {}).get("schema")
        if not schema:
            raise DiagnosticError(
                "CAPABILITY_NOT_AVAILABLE",
                f"No schema recorded at {timestamp}.",
                "Select a commit range with recorded schemas.",
            )
        return parse_schema(schema)


def logical_types(field_type):
    # Avro's reader/writer checker compares the underlying primitive. A decimal
    # scale change also changes the value represented by the very same bytes.
    branches = field_type if isinstance(field_type, list) else [field_type]
    return {
        (branch["logicalType"], branch.get("precision"), branch.get("scale", 0))
        for branch in branches
        if isinstance(branch, dict) and "logicalType" in branch
    }


def changes(start, end, before, after):
    """Compare columns by name. Require retained fields and new-reader/old-writer compatibility."""
    from avro.compatibility import (
        ReaderWriterCompatibilityChecker,
        SchemaCompatibilityType,
    )

    rows = []
    old, new = before.fields_dict, after.fields_dict
    for name in sorted((old.keys() | new.keys()) - HUDI_METADATA_FIELDS):
        left = old[name].type.to_json() if name in old else None
        right = new[name].type.to_json() if name in new else None
        if left == right:
            continue
        if name not in old:
            change, compatible = "added", new[name].has_default
        elif name not in new:
            change, compatible = "removed", False
        else:
            change = "type_changed"
            check = ReaderWriterCompatibilityChecker().get_compatibility(new[name].type, old[name].type)
            compatible = check.compatibility == SchemaCompatibilityType.compatible and logical_types(
                left
            ) == logical_types(right)
        rows.append([start, end, name, change, left, right, compatible])
    return rows
