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
"""Write two commits with an additive schema change for each supported table layout."""

import itertools
import json
import sys
from pathlib import Path


def layouts():
    for version, kind, partitioned in itertools.product(
        ("6", "8", "9", "10"), ("COPY_ON_WRITE", "MERGE_ON_READ"), (False, True)
    ):
        yield f"v{version}_{kind}_{int(partitioned)}", version, kind, partitioned


def add_side_files(base, partitioned, overlap):
    # Successful writes remove markers and heartbeats. Simulate a subsequent active writer.
    meta = base / ".hoodie"
    (meta / ".heartbeat").mkdir(exist_ok=True)
    (meta / ".heartbeat/123").touch()
    marker = meta / ".temp/123" / ("a" if partitioned else "") / "next.parquet.marker.CREATE"
    marker.parent.mkdir(parents=True)
    marker.touch()
    audit = meta / ".locks/audit"
    audit.mkdir(parents=True)
    (audit.parent / "audit_enabled.json").write_text('{"STORAGE_LOCK_AUDIT_SERVICE_ENABLED":true}')
    for start, end in [(1, 5), (3 if overlap else 5, None if partitioned else 8)]:
        events = [("START", start)]
        if end:
            events.append(("END", end))
        with (audit / f"{start}_writer.jsonl").open("w") as out:
            for state, timestamp in events:
                print(
                    json.dumps(
                        {
                            "state": state,
                            "timestamp": timestamp,
                            "transactionStartTime": start,
                            "ownerId": "writer",
                            "lockHeld": state == "START",
                            "lockExpiration": 10,
                        }
                    ),
                    file=out,
                )


def generate(bundle, root, cli_bundle=None):
    from pyspark.sql import SparkSession

    root.mkdir()
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", f"{bundle},{cli_bundle}" if cli_bundle else bundle)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for name, version, kind, partitioned in layouts():
            print(name, flush=True)
            for key, extra in [(1, ""), (2, ", 'new' AS note")]:
                frame = spark.sql(f"SELECT {key} AS id, 'a' AS part, {key} AS ts{extra}")
                writer = (
                    frame.write.format("hudi")
                    .mode("append")
                    .options(
                        **{
                            "hoodie.table.name": name,
                            "hoodie.write.table.version": version,
                            "hoodie.write.auto.upgrade": "false",
                            "hoodie.datasource.write.table.type": kind,
                            "hoodie.datasource.write.recordkey.field": "id",
                            "hoodie.datasource.write.precombine.field": "ts",
                            "hoodie.datasource.write.operation": "insert",
                            "hoodie.metadata.enable": "false",
                            "hoodie.insert.shuffle.parallelism": "1",
                        }
                    )
                )
                if partitioned:
                    writer = writer.partitionBy("part")
                writer.save(str(root / name))
            add_side_files(root / name, partitioned, kind == "MERGE_ON_READ")
            if cli_bundle:
                cli = spark._jvm.org.apache.hudi.cli
                cli.HoodieCLI.initConf()
                cli.HoodieCLI.connectTo(str(root / name))
                cli.HoodieCLI.initFS(True)
                command = cli.commands.LockAuditingCommand()
                report = command.showLockAuditStatus() + "\n" + command.validateAuditLocks()
                (root / f"{name}.txt").write_text(report)
    finally:
        spark.stop()


if __name__ == "__main__":
    generate(sys.argv[1], Path(sys.argv[2]).absolute(), *sys.argv[3:])
