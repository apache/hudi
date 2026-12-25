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

# Tool: metadata | Formats: Hudi, Iceberg | Backends: python | Benefits from Spark: no
"""Map Spark or Hive fields, candidate keys and partitions to a target schema.

    python3 scripts/schema_map.py --schema fields.json --target iceberg --key id --partition region

Use the schema array from source_table_assess or Spark StructType JSON. Each
field needs name and type, with optional nullable. Each row maps one field.
Positions start at one in flag order. Check attention for conversion risks and
resolve null targetType or missing requested roles before loading.
"""

import re

from design_cli import Parser, read_json, require, result, run

COLUMNS = ["column", "sourceType", "targetType", "keyRole", "keyPosition",
           "partitionRole", "partitionPosition", "attention"]
SCALARS = {"boolean", "int", "bigint", "float", "double", "string", "binary", "date", "timestamp", "timestamp_ntz"}
HUDI_META = {"_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key",
             "_hoodie_partition_path", "_hoodie_file_name", "_hoodie_operation"}


def fields(schema):
    """The assessment tool and Spark StructType JSON both use name/type fields."""
    if isinstance(schema, dict):
        schema = schema.get("fields")
    require(isinstance(schema, list) and schema, "Expected a nonempty array of fields.")
    names = set()
    for field in schema:
        require(isinstance(field, dict), "Each field must specify a name and type.")
        name, kind = field.get("name"), field.get("type")
        require(isinstance(name, str) and name.strip() and name.casefold() not in names,
                "Missing or ambiguous column name.")
        names.add(name.casefold())
        if isinstance(kind, dict):
            kind = kind.get("type")
        require(isinstance(kind, str) and kind.strip(), "Missing column type.")
        require(field.get("nullable") is None or isinstance(field["nullable"], bool), "Invalid nullability.")
        yield name, kind.strip(), field.get("nullable")


def _target_type(kind, target):
    token = kind.lower()
    token = {"integer": "int", "long": "bigint", "byte": "tinyint", "short": "smallint"}.get(token, token)
    if token in ("tinyint", "smallint"):
        return "int", "Widen to 32 bits."
    if re.fullmatch(r"(?:var)?char\([1-9]\d*\)", token):
        return "string", "Review length and padding semantics."
    decimal = re.fullmatch(r"decimal\((\d{1,2}),\s*(\d{1,2})\)", token)
    if decimal:
        precision, scale = map(int, decimal.groups())
        if 0 <= scale <= precision <= 38 and precision:
            return f"decimal({precision},{scale})", None
    if target == "iceberg":
        if token == "bigint":
            return "long", None
        if token in ("timestamp", "timestamp_ntz"):
            return ("timestamptz" if token == "timestamp" else "timestamp"), "Verify time zone and precision."
    if token in SCALARS:
        return token, None
    return None, "No automatic mapping. Resolve this type explicitly before loading."


def map_field(name, kind, target):
    """Share mapping decisions between the column plan and the source assessment."""
    mapped, note = _target_type(kind, target)
    attention = [note] if note else []
    blockers = []
    if target == "hudi" and name.lower() in HUDI_META:
        attention.append("Rename this reserved Hudi field.")
        blockers.append(f"Reserved Hudi field: {name}")
    elif target == "hudi" and name.lower() == "_hoodie_is_deleted":
        # This user-supplied field must still participate in snapshot comparison.
        warning = (f"Hudi can treat {name}=true as a delete during insert or upsert. "
                   "Confirm delete semantics or rename the field before loading.")
        attention.append(warning)
        blockers.append(warning)
    if mapped is None:
        blockers.append(f"Review type mapping for {name}.")
    return (None if blockers else mapped), attention, blockers


def analyze(args):
    schema = list(fields(read_json(args.schema)))
    names = {name for name, _, _ in schema}
    keys = {name: pos for pos, name in enumerate(args.key, 1)}
    partitions = {name: pos for pos, name in enumerate(args.partition, 1)}
    require(len(keys) == len(args.key) and len(partitions) == len(args.partition)
            and (keys.keys() | partitions.keys()) <= names,
            "Keys and partitions must name distinct existing columns in their respective lists.")
    hudi = args.target == "hudi"
    rows = []
    for name, kind, nullable in schema:
        mapped, attention, _ = map_field(name, kind, args.target)
        key_role = partition_role = None
        if mapped and name in keys:
            key_role = "record_key" if hudi else "identifier"
            if nullable is not False:
                attention.append("Verify non-null keys before loading.")
            if not hudi and (nullable is not False or mapped in ("float", "double")):
                key_role = None
                attention.append("Iceberg identifiers require non-optional, non-floating-point fields.")
        if mapped and name in partitions:
            partition_role = "partition_path" if hudi else "identity"
        rows.append([name, kind, mapped, key_role, keys.get(name), partition_role, partitions.get(name), attention])
    return result(COLUMNS, rows, notes=["Preserve the supplied key and partition order.",
                                       "Check uniqueness separately with key_profile."])


if __name__ == "__main__":
    parser = Parser(__doc__, COLUMNS)
    parser.add_argument("--schema", required=True, help="Field array or Spark StructType JSON file, or -")
    parser.add_argument("--target", choices=("hudi", "iceberg"), required=True)
    parser.add_argument("--key", action="append", default=[], help="Candidate key field, repeat in key order")
    parser.add_argument("--partition", action="append", default=[], help="Partition field, repeat in path order")
    raise SystemExit(run(parser, analyze))
