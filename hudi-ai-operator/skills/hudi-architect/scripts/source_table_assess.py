# /// script
# requires-python = ">=3.10"
# dependencies = ["pyarrow==18.1.0"]
# ///
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Tool: data | Formats: Hudi, Iceberg | Backends: python, spark-sql | Benefits from Spark: yes
"""Inspect a Parquet or Hive source for migration blockers.

    python3 scripts/source_table_assess.py --table db.orders --target hudi
    python3 scripts/source_table_assess.py --parquet /data/orders --target iceberg

Return DESCRIBE TABLE EXTENDED rows in description and a files/bytes row in
files. Spark counts files contributing rows by default. For Hive SerDe, pass
--location with the data root matching the catalog Location. Use "files":[]
for unavailable statistics. Null counts mean unknown. Resolve blockers before
loading and pass the schema array to schema_map for field mapping.
"""

import re
from pathlib import Path
from urllib.parse import urlsplit

import migration_io as migration
from design_cli import Parser, require, result, run
from schema_map import fields, map_field

COLUMNS = ["format", "schema", "partitions", "sizeBytes", "fileCount", "blockers"]


def file_query(table, location):
    if location is not None:
        # Hive SerDe tables do not expose Spark's hidden _metadata column.
        require(re.fullmatch(r"(?:[a-z][a-z0-9+.-]*:)?/[A-Za-z0-9_./=:-]+", location),
                "Use a plain, absolute storage location without credentials or glob patterns.")
        return ("SELECT count(*) AS files, coalesce(sum(length), 0) AS bytes "
                f"FROM binaryFile.`{location}`")
    return ("SELECT count(*) AS files, coalesce(sum(bytes), 0) AS bytes "
            f"FROM (SELECT max(_metadata.file_size) AS bytes FROM {table} "
            "GROUP BY _metadata.file_path) AS file_sizes")


def location_key(uri):
    # Spark may report file:/path for file:///path. Keep the remote authority.
    if not uri:
        return None
    parts = urlsplit(uri)
    return parts.scheme or "file", parts.netloc, parts.path.rstrip("/")


def spark_source(data, location, blockers, notes):
    schema, partitions, details = migration.describe(data["description"])
    provider = details.get("Provider", "").lower() or None
    if re.search(r"\btransactional\s*=\s*true\b", details.get("Table Properties", ""), re.IGNORECASE):
        blockers.append("Transactional Hive data requires a consistent logical export.")
    if provider not in ("parquet", "hive"):
        blockers.append("Expected a Parquet or Hive provider. Verify the source format.")

    count = size = None
    if location and location_key(location) != location_key(details.get("Location")):
        blockers.append("The catalog Location is missing or differs from --location. Verify the data root.")
    elif not data["files"] or (not location and any(f["name"].lower() == "_metadata" for f in schema)):
        blockers.append("File metadata unavailable. Verify size and file count before migrating.")
    else:
        count, size = migration.counters(data["files"], "files", "bytes")
        require(count or size == 0, "Inconsistent file count and size.")
        notes.append("Verify the supplied data root covers exactly the catalog partitions." if location
                     else "File counts and bytes cover files contributing rows to the Spark scan.")
    return provider, schema, partitions, size, count


def analyze(args):
    blockers, notes = [], []
    if args.parquet:
        require(args.result is None and args.location is None, "Use --result or --location only with --table.")
        source, partitions, int96 = migration.parquet(args.parquet, args.partition_schema, notes, blockers)
        provider = "parquet"
        schema = migration.arrow_fields(source.schema, int96)
        files = source.files
        count = len(files)
        size = sum(Path(file).stat().st_size for file in files)
        engine = "python"
    else:
        name = migration.relation(args.table)
        plan, data = migration.exchange(args, {
            "description": f"DESCRIBE TABLE EXTENDED {name}",
            "files": file_query(name, args.location),
        })
        if plan:
            return plan
        provider, schema, partitions, size, count = spark_source(data, args.location, blockers, notes)
        engine = "spark"

    if count == 0:
        blockers.append("No source data files observed.")
    elif size == 0:
        blockers.append("Source files contain no bytes. Verify the data location.")
    for field, kind, _ in fields(schema):
        _, _, issues = map_field(field, kind, args.target)
        blockers.extend(issues)
    require(set(partitions) <= {field["name"] for field in schema}, "Invalid source partition columns.")
    notes.append("Profile the candidate key separately. Confirm a stable cutover boundary.")
    return result(COLUMNS, [[provider, schema, partitions, size, count, list(dict.fromkeys(blockers))]], engine, notes)


if __name__ == "__main__":
    parser = Parser(__doc__, COLUMNS)
    migration.data_options(parser)
    parser.add_argument("--location", help="Count visible files under this data root for Hive SerDe tables")
    parser.add_argument("--target", choices=("hudi", "iceberg"), required=True)
    raise SystemExit(run(parser, analyze))
