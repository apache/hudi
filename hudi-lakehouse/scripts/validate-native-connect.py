#!/usr/bin/env python3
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

"""Compare two disposable Spark Connect servers using the same Hudi version."""
import argparse
import uuid

from pyspark.sql import SparkSession


COMET_OPERATORS = ("CometHudiNativeScan", "CometSortMergeJoin", "CometHashAggregate")


def probe(endpoint, root, run_id, require_comet):
    spark = SparkSession.builder.remote(endpoint).getOrCreate()
    result = {}
    try:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        for mode in ("COPY_ON_WRITE", "MERGE_ON_READ"):
            views = []
            for side in ("left", "right"):
                name = f"probe_{run_id}_{mode.lower()}_{side}"
                path = f"{root.rstrip('/')}/{name}"

                def rows(start, end, offset):
                    return spark.range(start, end).selectExpr(
                        "concat('id-', cast(id as string)) as uuid",
                        "cast(id % 3 as string) as partitionpath",
                        f"cast(id + {offset} as double) as fare", f"id + {offset} as ts")

                def write(df, save_mode):
                    # Use a supported table version for the native scan probe.
                    # The default version 10 falls back to the JVM reader.
                    (df.write.format("hudi").option("hoodie.table.name", name)
                     .option("hoodie.write.table.version", "8")
                     .option("hoodie.datasource.write.recordkey.field", "uuid")
                     .option("hoodie.datasource.write.partitionpath.field", "partitionpath")
                     .option("hoodie.datasource.write.precombine.field", "ts")
                     .option("hoodie.datasource.write.table.type", mode)
                     .mode(save_mode).save(path))

                write(rows(0, 30, 0), "append")
                if mode == "MERGE_ON_READ":
                    write(rows(0, 15, 1000), "append")
                frame = spark.read.format("hudi").load(path)
                frame.createOrReplaceTempView(name)
                actual = sorted(tuple(row) for row in frame.select("uuid", "partitionpath", "fare", "ts").collect())
                expected = sorted((f"id-{i}", str(i % 3), float(i + offset), i + offset)
                                  for i in range(30)
                                  for offset in (1000 if mode == "MERGE_ON_READ" and i < 15 else 0,))
                if actual != expected:
                    raise AssertionError(f"{endpoint}: unexpected {mode} {side} rows: {actual}")
                result[side, mode] = actual
                views.append(name)

            # Read a data column on both sides. A partition-only scan falls back to the JVM.
            query = ("select a.partitionpath, count(*) as c, sum(a.fare), sum(b.fare) "
                     f"from {views[0]} a join {views[1]} b on a.partitionpath=b.partitionpath "
                     "group by a.partitionpath order by a.partitionpath")
            result["aggregate", mode] = [tuple(row) for row in spark.sql(query).collect()]
            plan = "\n".join(row[0] for row in spark.sql("EXPLAIN FORMATTED " + query).collect())
            print(f"{endpoint}: {mode}\n{plan}", flush=True)
            if require_comet:
                missing = [op for op in COMET_OPERATORS if op not in plan]
                if missing:
                    raise AssertionError(f"native {mode}: missing {', '.join(missing)} in plan:\n{plan}")
                # EXPLAIN FORMATTED repeats each node in the details after the tree.
                if plan.split("\n\n", 1)[0].count("CometHudiNativeScan") != 2:
                    raise AssertionError(f"native {mode}: expected native scans on both join inputs:\n{plan}")
            else:
                unexpected = [op for op in COMET_OPERATORS if op in plan]
                if unexpected:
                    raise AssertionError(f"standard {mode}: unexpected {', '.join(unexpected)} in plan:\n{plan}")
            print(f"{endpoint}: {mode} rows and query checked", flush=True)
        return result
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--standard", required=True, help="Spark Connect URL for the standard server")
    parser.add_argument("--native", required=True, help="Spark Connect URL for the native server")
    parser.add_argument("--standard-root", required=True, help="Disposable server-side storage URI")
    parser.add_argument("--native-root", required=True, help="Disposable server-side storage URI")
    args = parser.parse_args()
    run_id = uuid.uuid4().hex
    print(f"Run ID: {run_id}; test data is retained under the supplied roots", flush=True)
    standard = probe(args.standard, args.standard_root, f"{run_id}_standard", False)
    native = probe(args.native, args.native_root, f"{run_id}_native", True)
    if standard != native:
        raise AssertionError(f"Standard and native results differ:\nstandard={standard}\nnative={native}")
    print("PASS: standard and native COW/MOR rows and aggregates match; only native plans use Comet Hudi scan, join and aggregate")


if __name__ == "__main__":
    main()
