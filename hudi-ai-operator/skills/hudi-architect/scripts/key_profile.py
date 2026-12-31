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
"""Check a candidate record key for missing values and duplicates.

    python3 scripts/key_profile.py --table db.orders --key id
    python3 scripts/key_profile.py --parquet /data/orders --key region --key id

cardinality counts distinct complete tuples. Each incomplete tuple contributes
once to nullKeyRows. Each extra copy of a complete tuple adds to duplicateRows.
unique is null for empty input. Use Spark when the estimated local key size
exceeds 64 MiB. A Spark reply for the first command might look like this
    {"request": {"table": "db.orders", "key": ["id"]},
     "results": {"profile": [{"total": 9, "complete": 8, "cardinality": 7}]}}
"""

import migration_io as migration
from design_cli import Parser, ToolError, require, result, run

COLUMNS = ["keys", "rowCount", "cardinality", "nullKeyRows", "duplicateRows", "unique"]
LOCAL_KEY_BUDGET = 64 * 1024 * 1024


def local_counts(source, keys, int96):
    import pyarrow as pa
    import pyarrow.compute as pc

    migration.check_columns(source.schema, keys)
    batches = []
    total = estimated = 0
    for batch in migration.parquet_batches(source, keys, int96, batch_readahead=1, fragment_readahead=1):
        # Budget the projection plus hash-table space assuming every row is distinct.
        estimated += batch.nbytes + 32 * batch.num_rows
        if estimated > LOCAL_KEY_BUDGET:
            raise ToolError("CAPABILITY_NOT_AVAILABLE", "Keys exceed the local profiling budget.",
                            "Register the source in Spark and use --table with the same key columns.")
        batches.append(batch)
        total += batch.num_rows
    if not total:
        return 0, 0, 0
    table = pa.Table.from_batches(batches).drop_null()
    # Spark treats both signed zeros as equal and groups all NaNs together.
    for i, col in enumerate(table.columns):
        if pa.types.is_floating(col.type):
            col = pc.if_else(pc.equal(col, 0), pa.scalar(0, col.type), col)
            table = table.set_column(i, keys[i], pc.if_else(pc.is_nan(col), pa.scalar(float("nan"), col.type), col))
    cardinality = table.group_by(keys, use_threads=False).aggregate([]).num_rows
    return total, table.num_rows, cardinality


def analyze(args):
    keys = migration.columns(args.key)
    notes = ["Cardinality excludes tuples with any null. Empty input cannot establish uniqueness."]
    if args.parquet:
        require(args.result is None, "Use --result only with --table.")
        source, _, int96 = migration.parquet(args.parquet, args.partition_schema, notes)
        total, complete, cardinality = local_counts(source, args.key, int96)
        engine = "python"
    else:
        sql = (f"SELECT count(*) AS total, count({keys}) AS complete, "
               f"count(DISTINCT {keys}) AS cardinality FROM {migration.relation(args.table)}")
        plan, data = migration.exchange(args, {"profile": sql})
        if plan:
            return plan
        total, complete, cardinality = migration.counters(data["profile"], "total", "complete", "cardinality")
        require(cardinality <= complete <= total and bool(complete) == bool(cardinality),
                "Inconsistent key counts.")
        engine = "spark"
    row = [args.key, total, cardinality, total - complete, complete - cardinality,
           cardinality == total if total else None]
    return result(COLUMNS, [row], engine, notes)


if __name__ == "__main__":
    parser = Parser(__doc__, COLUMNS)
    migration.data_options(parser)
    parser.add_argument("--key", action="append", required=True, help="Repeat for a composite key")
    raise SystemExit(run(parser, analyze))
