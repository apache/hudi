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

"""Read local snapshots or exchange a fixed set of read-only queries with Spark."""

import base64
import re
from pathlib import Path
from urllib.parse import unquote

from design_cli import ToolError, read_json, require, result


def data_options(parser, *, compare=False):
    parser.epilog += """

For registered tables, the first call returns (name, sql) rows. Run the SQL on
fixed snapshots. Repeat the command with --result reply.json, keeping request
unchanged and mapping each query name to its array of row objects in results.

Local Parquet inputs must be plain snapshots. INT96 values need Spark or Arrow
writer metadata to establish precision. Directory partitions default to strings.
Supply Arrow types in --partition-schema, e.g. {"year":"int32"}."""
    if compare:
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--local", action="store_true", help="Read local snapshots")
    else:
        source = parser.add_mutually_exclusive_group(required=True)
        source.add_argument("--table", help="Registered Spark relation")
        source.add_argument("--parquet", help="Local plain Parquet snapshot")
        mode = parser
    mode.add_argument("--result", help="Spark response JSON file, or - for stdin")
    parser.add_argument("--partition-schema", type=read_json, help="JSON file mapping directory fields to Arrow types")


def _identifier(name):
    # Never interpolate expressions, JDBC URLs, variables or quote characters.
    require(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", name), "Use simple SQL identifiers.")
    return f"`{name}`"


def relation(name):
    parts = name.split(".")
    require(len(parts) <= 3, "Use a table name with optional catalog and namespace.")
    return ".".join(map(_identifier, parts))


def columns(names):
    require(len({n.casefold() for n in names}) == len(names), "Duplicate column.")
    return ", ".join(map(_identifier, names))


def exchange(args, queries):
    """Bind the pasted JSON to the exact relations, projection and options requested."""
    require(args.partition_schema is None, "Use --partition-schema only with local Parquet.")
    request = {k: v for k, v in vars(args).items() if k != "result" and v is not None}
    if args.result is None:
        plan = result(["name", "sql"], [[name, sql] for name, sql in queries.items()],
                      notes=["Run on stable snapshots. Return the request and named result arrays with --result."])
        plan["request"] = request
        return plan, None
    reply = read_json(args.result)
    require(isinstance(reply, dict) and reply.get("request") == request, "Result does not match this request.")
    data = reply.get("results")
    require(isinstance(data, dict) and data.keys() == queries.keys(), "Expected one result per query.")
    for rows in data.values():
        require(isinstance(rows, list) and all(isinstance(row, dict) for row in rows),
                "Return each Spark result as an array of JSON objects.")
    return None, data


def counters(rows, *names):
    require(len(rows) == 1 and rows[0].keys() == set(names), "Expected one row with the requested counts.")
    values = [rows[0][name] for name in names]
    require(all(type(v) is int and v >= 0 for v in values), "Counts must be nonnegative integers.")
    return values


def describe(rows):
    """Split DESCRIBE TABLE [EXTENDED] without mistaking a typed column for a heading."""
    schema, partitions = [], []
    details = {}
    section = "columns"
    for row in rows:
        name, kind = row.get("col_name"), row.get("data_type")
        require(isinstance(name, str), "Expected DESCRIBE TABLE rows.")
        if name == "# Partition Information" and not kind:
            section = "partitions"
        elif not name or (not kind and name in (
                "# Detailed Table Information", "# Partitioning", "# Metadata Columns", "# Clustering Information")):
            section = "details"
        elif section == "partitions" and name == "# col_name" and kind == "data_type":
            continue
        elif section == "columns":
            require(isinstance(kind, str) and kind.strip(), "Missing column type.")
            schema.append({"name": name, "type": kind})
        elif section == "partitions":
            partitions.append(name)
        elif isinstance(kind, str) and name in (
                "Catalog", "Database", "Table", "Name", "Provider", "Location", "Table Properties"):
            details[name] = kind
    require(schema, "DESCRIBE TABLE returned no columns.")
    return schema, partitions, details


def local_path(path):
    local = Path(path).resolve()
    if not local.exists():
        raise ToolError("TABLE_NOT_FOUND", "The local table does not exist.", "Check the path or use Spark SQL.")
    return local


def check_columns(schema, names):
    import pyarrow as pa

    require(set(names) <= set(schema.names), "Missing projected column.")
    require(not any(pa.types.is_nested(schema.field(n).type) for n in names), "Use scalar columns.")


def parquet(path, types, notes, blockers=None):
    """Open plain Parquet. Inspect the physical schemas before adding directory fields."""
    import pyarrow as pa
    import pyarrow.dataset as ds

    checked = set()

    def check_directory(root):
        while root not in checked:
            if ((root / ".hoodie").exists() or (root / "_delta_log").exists()
                    or any((root / "metadata").glob("*.metadata.json*"))):
                raise ToolError("CAPABILITY_NOT_AVAILABLE", "Expected a plain Parquet snapshot.",
                                "Use a logical table read or export a snapshot first.")
            checked.add(root)
            root = root.parent

    local = local_path(path)
    base = local if local.is_dir() else local.parent
    check_directory(base)
    # Read Spark INT96 at microsecond precision so dates such as 9999-12-31 don't wrap.
    parquet_format = ds.ParquetFileFormat(read_options=ds.ParquetReadOptions(coerce_int96_timestamp_unit="us"))
    source = ds.dataset(str(local), format=parquet_format)
    # Arrow can discover old base files inside a nested table while skipping its hidden metadata.
    files = source.files
    directories = dict.fromkeys(Path(file).parent for file in files)
    for directory in directories:
        check_directory(directory.resolve())
    require(source.schema.names, "No Parquet schema found.")
    # Only the Parquet footer distinguishes INT96 from an unzoned INT64 timestamp.
    candidates = {f.name for f in source.schema if pa.types.is_timestamp(f.type) and not f.type.tz}

    def timestamp_unit(kind):
        if pa.types.is_dictionary(kind):
            kind = kind.value_type
        return kind.unit if pa.types.is_timestamp(kind) else None

    def int96_fields(fragment):
        if not candidates:
            return {}
        names = {col.path for col in fragment.metadata.schema if col.physical_type == "INT96"} & candidates
        meta = fragment.metadata.metadata or {}
        if names and b"ARROW:schema" in meta:
            original = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(meta[b"ARROW:schema"])))
            return {name: timestamp_unit(original.field(name).type) for name in names}
        return dict.fromkeys(names, "spark" if b"org.apache.spark.version" in meta else None)

    fragments = source.get_fragments()
    int96 = int96_fields(next(fragments))
    for fragment in fragments:
        units = int96_fields(fragment)
        if fragment.physical_schema != source.schema or units.keys() != int96.keys():
            require(blockers is not None, "Reconcile differing Parquet schemas first.")
            blockers.append("Parquet files have different schemas.")
            break
        # Precision affects only the projected column. Spark and coarser Arrow units fit in microseconds.
        for name, unit in units.items():
            if unit != int96[name]:
                int96[name] = "us" if {unit, int96[name]} <= {"s", "ms", "us", "spark"} else None
    if int96:
        notes.append("Treating Parquet INT96 as TIMESTAMP (UTC). Confirm the writer's time zone convention.")

    # Discover names only. Arrow's automatic Hive typing collapses '01' and '1'.
    names = list(dict.fromkeys(unquote(part.split("=", 1)[0]) for directory in directories
                               for part in directory.relative_to(base).parts if "=" in part))
    if types is None:
        types = {}
    require(isinstance(types, dict) and all(isinstance(t, str) for t in types.values())
            and types.keys() <= (set(names) | set(source.schema.names)),
            "Expected a mapping from partition names to Arrow types.")
    if not names:
        return source, [], int96
    require(set(names).isdisjoint(source.schema.names), "Ambiguous physical and directory partition fields.")
    if not set(names) <= types.keys():
        notes.append("Partition types not supplied in --partition-schema were preserved as strings.")
    hive = ds.HivePartitioning(pa.schema([(name, types.get(name, "string")) for name in names]))
    return ds.dataset(files, format=parquet_format, partitioning=hive, partition_base_dir=str(local)), names, int96


def parquet_batches(source, columns, int96, **options):
    """Preserve Arrow-written INT96 values while keeping Spark reads at microsecond precision."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    options.setdefault("batch_size", 8192)
    legacy = [name for name in columns if name in int96 and int96[name] != "spark"]
    if not legacy:
        yield from source.to_batches(columns=columns, **options)
        return
    if any(int96[name] is None for name in legacy):
        raise ToolError("CAPABILITY_NOT_AVAILABLE", "Unknown or incompatible INT96 precision in selected columns.",
                        "Export timestamps with an explicit Parquet timestamp unit before comparing values.")

    raw = ds.dataset(source.files, format="parquet").to_batches(columns=legacy, **options)
    if legacy == columns and all(int96[name] == "ns" for name in legacy):
        yield from raw
        return

    # Arrow 18 can divide a negative INT96 time of day as uint64, adding
    # floor(2**64 / 1000) microseconds. Verify against the raw nanoseconds.
    offset = pa.scalar(2**64 // 1000, pa.duration("us"))
    batches = source.to_batches(columns=columns, **options)
    for batch, nanos in zip(batches, raw, strict=True):
        for name in legacy:
            value = ns = nanos.column(name)
            if int96[name] != "ns":
                us = batch.column(name)
                # Compare low bits only, since year 9999 is outside the nanosecond range.
                different = pc.not_equal(us.cast(ns.type, safe=False), ns)
                value = pc.if_else(different, pc.subtract(us, offset), us)
                require(value.cast(ns.type, safe=False).equals(ns), "Inconsistent INT96 timestamp precision.")
            batch = batch.set_column(columns.index(name), name, value)
        yield batch


def arrow_fields(schema, int96=()):
    import pyarrow as pa

    types = {pa.int8(): "tinyint", pa.int16(): "smallint", pa.int32(): "int", pa.int64(): "bigint",
             pa.string(): "string", pa.large_string(): "string", pa.bool_(): "boolean", pa.date32(): "date",
             pa.float32(): "float", pa.float64(): "double", pa.binary(): "binary"}
    fields = []
    for field in schema:
        kind = field.type
        if pa.types.is_timestamp(kind):
            logical = "timestamp" if kind.tz or field.name in int96 else "timestamp_ntz"
        elif pa.types.is_decimal128(kind):
            logical = f"decimal({kind.precision},{kind.scale})"
        else:
            logical = types.get(kind, str(kind))
        fields.append({"name": field.name, "type": logical, "nullable": field.nullable})
    return fields
