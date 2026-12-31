# /// script
# requires-python = ">=3.10"
# dependencies = ["pyarrow==18.1.0", "hudi==0.7.0"]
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
"""Compare counts, schema and a deterministic row sample at a common cutover.

    python3 scripts/migration_validate.py --source db.orders --target db.new_orders --format hudi --column id
    python3 scripts/migration_validate.py --local --source /old --target /new --format parquet --column id

Return sourceSchema, sourceCount (total), sourceSample (digest) and the matching
target arrays in the Spark reply. Keep the DESCRIBE TABLE EXTENDED columns,
detail header, Catalog/Database/Table or Name, Location and Provider. Omit
properties and credentials. Views without table metadata cannot be verified.
Locally compare Parquet with a Parquet export or a Hudi snapshot. Use Spark for
Iceberg and Hudi table version 10.

Both sides scan the selected columns and take the first K rows in ascending
order, nulls first. Check counts, schemaDifferences and unmatched sample rows.
outcome is differences, empty or sample_matches. A match covers the sample only.
"""

import heapq
import math
import re
from collections import Counter

import migration_io as migration
from design_cli import Parser, ToolError, require, result, run
from schema_map import HUDI_META, fields
from source_table_assess import location_key

COLUMNS = ["sourceCount", "targetCount", "schemaDifferences", "sampleColumns", "sourceSampleRows",
           "targetSampleRows", "sourceOnlySampleRows", "targetOnlySampleRows", "outcome"]
NS_PER_UNIT = {"s": 1_000_000_000, "ms": 1_000_000, "us": 1_000, "ns": 1}


def queries(args, selection):
    # Sample by typed values, not by backend-specific JSON representations.
    # Only hashes of the selected rows need to leave the Spark session.
    encoded = ("to_json(struct(*), map('ignoreNullFields', 'false', "
               "'timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', "
               "'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS', 'timeZone', 'UTC'))")
    sql = {}
    for side in ("source", "target"):
        table = migration.relation(getattr(args, side))
        sql[side + "Schema"] = f"DESCRIBE TABLE EXTENDED {table}"
        sql[side + "Count"] = f"SELECT count(*) AS total FROM {table}"
        sql[side + "Sample"] = (f"SELECT sha2({encoded}, 256) AS digest FROM "
                               f"(SELECT {selection} FROM {table} ORDER BY {selection} "
                               f"LIMIT {args.sample_size}) AS sample_rows")
    return sql


def table_name(details):
    # Spark V2 reports Name. The session catalog reports separate components.
    if details.get("Name"):
        return details["Name"]
    if details.get("Database") and details.get("Table"):
        return ".".join(details[k] for k in ("Catalog", "Database", "Table") if details.get(k))
    return None


def check_spark_tables(source, target, target_format):
    left, right = table_name(source), table_name(target)
    src_path, dst_path = location_key(source.get("Location")), location_key(target.get("Location"))
    require((left and right) or (src_path and dst_path),
            "Return resolved table names or locations from DESCRIBE TABLE EXTENDED for both tables.")
    require(not left or left != right, "Source and target resolve to the same Spark table.")
    require(not src_path or src_path != dst_path, "Source and target share the same storage location.")
    require(source.get("Provider") and target.get("Provider"),
            "Use registered tables and return both Provider rows from DESCRIBE TABLE EXTENDED.")
    provider = target["Provider"].lower()
    if provider == "org.apache.hudi":
        provider = "hudi"
    require(provider == target_format, "Target table provider does not match --format.")


def from_spark(data, side, limit):
    schema, _, details = migration.describe(data[side + "Schema"])
    total, = migration.counters(data[side + "Count"], "total")
    sample = data[side + "Sample"]
    require(len(sample) == min(total, limit), "Incomplete sample. Check the snapshot and result row limit.")
    require(all(row.keys() == {"digest"} and isinstance(row["digest"], str)
                and re.fullmatch("[a-f0-9]{64}", row["digest"]) for row in sample), "Invalid sample digest.")
    return (schema, total, Counter(row["digest"] for row in sample)), details


def local_sample(schema, batches, projection, limit, int96=()):
    from pyarrow import TimestampScalar

    migration.check_columns(schema, projection)
    total = 0

    def sort_value(scalar):
        # Spark ASC puts nulls first and NaNs after all other numbers.
        if not scalar.is_valid:
            return (0,)
        if isinstance(scalar, TimestampScalar):
            # Integer UTC nanoseconds preserve the full range and precision.
            return 1, scalar.value * NS_PER_UNIT[scalar.type.unit]
        value = scalar.as_py()
        if isinstance(value, float) and math.isnan(value):
            return (2,)
        return 1, value

    def rows():
        nonlocal total
        for batch in batches:
            total += batch.num_rows
            for row in zip(*(batch.column(name) for name in projection)):
                yield tuple(map(sort_value, row))

    sample = Counter(heapq.nsmallest(limit, rows()))
    return migration.arrow_fields(schema, int96), total, sample


def from_local(path, args, notes, hudi=False):
    if not hudi:
        source, _, int96 = migration.parquet(path, args.partition_schema, notes)
        batches = migration.parquet_batches(source, args.column, int96)
        return local_sample(source.schema, batches, args.column, args.sample_size, int96)

    from hudi import HudiCoreError, HudiReadOptions, HudiTable

    uri = path.as_uri()
    try:
        table = HudiTable(uri)
        batches = table.read_stream(HudiReadOptions(projection=args.column))
        return local_sample(table.get_schema(), batches, args.column, args.sample_size)
    except HudiCoreError as exc:
        raise ToolError("CAPABILITY_NOT_AVAILABLE", "Could not read the Hudi snapshot through hudi-rs.",
                        "Check the table and reader version or run the emitted Spark SQL.") from exc


def compare(source, target, projection, target_format):
    source_schema, before, source_rows = source
    target_schema, after, target_rows = target
    left = {name: kind for name, kind, _ in fields(source_schema)}
    right = {name: kind for name, kind, _ in fields(target_schema)}
    if target_format == "hudi":
        for name in HUDI_META - left.keys():
            right.pop(name, None)
    require(set(projection) <= left.keys() & right.keys(), "Sample columns must exist on both sides.")
    differences = [{"name": name, "source": left.get(name), "target": right.get(name)}
                   for name in sorted(left.keys() | right.keys()) if left.get(name) != right.get(name)]
    outcome = "sample_matches" if before else "empty"
    if before != after or differences or source_rows != target_rows:
        outcome = "differences"
    return [before, after, differences, projection, source_rows.total(), target_rows.total(),
            (source_rows - target_rows).total(), (target_rows - source_rows).total(), outcome]


def analyze(args):
    selection = migration.columns(args.column)
    notes = ["Schema compares names and types, ignoring order and nullability.",
             "Samples select the first rows in column order. Matching samples do not prove equality."]
    require(1 <= args.sample_size <= 10000, "Use a sample size from 1 to 10000.")
    require(args.source != args.target, "Select different source and target snapshots.")
    if args.local:
        require(args.format != "iceberg", "Use Spark for Iceberg or compare two plain Parquet exports.")
        left_path, right_path = map(migration.local_path, (args.source, args.target))
        require(not left_path.samefile(right_path), "The paths refer to the same data.")
        source = from_local(left_path, args, notes)
        target = from_local(right_path, args, notes, args.format == "hudi")
        engine = "python"
    else:
        plan, data = migration.exchange(args, queries(args, selection))
        if plan:
            return plan
        source, left = from_spark(data, "source", args.sample_size)
        target, right = from_spark(data, "target", args.sample_size)
        check_spark_tables(left, right, args.format)
        engine = "spark"

    return result(COLUMNS, [compare(source, target, args.column, args.format)], engine, notes)


if __name__ == "__main__":
    parser = Parser(__doc__, COLUMNS)
    parser.add_argument("--source", required=True, help="Registered source table, or local Parquet under --local")
    parser.add_argument("--target", required=True, help="Registered migrated table, or local path under --local")
    parser.add_argument("--format", choices=("hudi", "iceberg", "parquet"), required=True, help="Target format")
    parser.add_argument("--column", action="append", required=True, help="Repeat in sort order, stable key first")
    parser.add_argument("--sample-size", type=int, default=100, help="Ordered rows per snapshot (1-10000, default 100)")
    migration.data_options(parser, compare=True)
    raise SystemExit(run(parser, analyze))
