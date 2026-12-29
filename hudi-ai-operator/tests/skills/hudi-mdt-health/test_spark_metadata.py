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

"""Run with HUDI_SPARK_BUNDLE pointing to a matching local Spark bundle."""

import json
import os
import tempfile
import unittest
from itertools import product
from pathlib import Path

from test_metadata import invoke


@unittest.skipUnless(os.getenv("HUDI_SPARK_BUNDLE"), "Set HUDI_SPARK_BUNDLE to run reference comparisons")
class TestSparkMetadata(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        jars = [os.environ["HUDI_SPARK_BUNDLE"]]
        if os.getenv("HUDI_CLI_BUNDLE"):
            jars.append(os.environ["HUDI_CLI_BUNDLE"])
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MetadataTools")
            .config("spark.jars", ",".join(jars))
            .config("spark.ui.enabled", "false")
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()

    def write(self, path, version, kind, partitioned, compact=False):
        options = {
            "hoodie.table.name": path.name,
            "hoodie.datasource.write.table.type": kind,
            "hoodie.write.table.version": str(version),
            "hoodie.write.auto.upgrade": "false",
            "hoodie.datasource.write.recordkey.field": "id",
            "hoodie.datasource.write.precombine.field": "ts",
            "hoodie.metadata.enable": "true",
            "hoodie.embed.timeline.server": "false",
            "hoodie.metadata.record.index.enable": "true",
            "hoodie.metadata.record.index.min.filegroup.count": "2",
            "hoodie.metadata.index.column.stats.enable": "true",
            "hoodie.metadata.index.column.stats.column.list": "ts,id",
            "hoodie.datasource.write.partitionpath.field": "p" if partitioned else "",
        }
        if not partitioned:
            options["hoodie.datasource.write.keygenerator.class"] = (
                "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
            )
        data = self.spark.range(8).selectExpr("cast(id as string) id", "id + 1 ts", "cast(id % 2 as string) p")
        if compact:
            options["hoodie.metadata.compact.max.delta.commits"] = "1"
        data.write.format("hudi").options(**options).mode("overwrite").save(str(path))
        if compact:
            data.write.format("hudi").options(**options).mode("append").save(str(path))

    def resume(self, command, path, *args):
        response = invoke(command, path, *args, error="CAPABILITY_NOT_AVAILABLE")
        reference = self.spark.sql(response["error"]["call"]).collect()
        output = self.root / "reference.jsonl"
        output.write_text("".join(json.dumps(r.asDict()) + "\n" for r in reference), encoding="utf-8")
        result = invoke(command, path, *args, "--from-json", output)
        self.assertEqual(result["engine"], "spark")
        return result["rows"]

    def compare(self, path, partition):
        stats = invoke("metadata_stats", path)["rows"]
        reference = dict(self.spark.sql(f"CALL show_metadata_table_stats(path => '{path}')").collect())
        for row in stats:
            name = row["partition"]
            count = sum(int(reference[f"{name}.{kind}FileCount"]) for kind in ("base", "log"))
            size = sum(int(reference[f"{name}.total{kind}FileSizeInBytes"]) for kind in ("Base", "Log"))
            self.assertEqual((row["file_count"], row["size_bytes"]), (count, size), name)
        groups = invoke("metadata_partitions", path)["rows"]
        self.assertEqual({r["partition"] for r in groups}, {r["partition"] for r in stats})
        counts = {r["partition"]: r["file_group_count"] for r in groups}
        self.assertEqual(counts["files"], 1)
        self.assertEqual(counts["record_index"], 2)
        indexes = invoke("index_defs_read", path)["rows"]
        self.assertIn("ts", next(r["source_columns"] for r in indexes if r["index_name"] == "column_stats"))
        self.spark.sql(f"CREATE TABLE {path.name} USING hudi LOCATION '{path}'")
        files = self.resume("metadata_list_files", path, "--partition", partition)
        self.assertEqual({f["file_path"] for f in files}, {f.name for f in (path / partition).glob("*.parquet")})
        columns = self.resume("metadata_colstats", path, "--partition", partition, "--column", "ts")
        self.assertEqual({r["file_name"] for r in columns}, {f["file_path"] for f in files})
        self.assertTrue(all(r["null_number"] == 0 for r in columns))
        self.assertEqual(min(int(r["min_value"]) for r in columns), 1)
        self.assertEqual(max(int(r["max_value"]) for r in columns), 7 if partition else 8)
        if os.getenv("HUDI_CLI_BUNDLE"):
            self.check_cli(path, partition, files[0]["file_path"])

    def check_cli(self, path, partition, filename):
        cli = self.spark.sparkContext._jvm.org.apache.hudi.cli
        cli.HoodieCLI.initConf()
        cli.HoodieCLI.connectTo(str(path))
        cli.HoodieCLI.initFS(True)
        command = cli.commands.MetadataCommand()
        output = self.root / "lookup.txt"
        output.write_text(
            command.getRecordIndexInfo("0", "") + "\n" + command.getRecordIndexInfo("absent", ""), encoding="utf-8"
        )
        rows = invoke("record_index_lookup", path, "--key", "0", "--key", "absent", "--from-cli", output)["rows"]
        self.assertEqual(rows[0]["partition_path"], partition)
        self.assertIsNotNone(rows[0]["file_id"])
        self.assertIsNone(rows[1]["file_id"])

        def validate():
            output.write_text(command.validateFiles(True), encoding="utf-8")
            return invoke("metadata_validate_files", path, "--from-cli", output)["rows"]

        self.assertEqual(validate(), [])
        # Lose one file after the commit, leaving the metadata entry in place.
        (path / partition / filename).unlink()
        diffs = validate()
        self.assertEqual([(r["file_name"], r["is_present_in_fs"]) for r in diffs], [(filename, False)])

    def test_tables(self):
        for version, kind, partitioned in product(
            (6, 8, 9, 10), ("COPY_ON_WRITE", "MERGE_ON_READ"), (True, False)
        ):
            with self.subTest(version=version, kind=kind, partitioned=partitioned):
                path = self.root / f"v{version}_{kind}_{int(partitioned)}"
                self.write(path, version, kind, partitioned)
                if version == 10:
                    invoke("metadata_stats", path, error="UNSUPPORTED_TABLE_VERSION")
                else:
                    self.compare(path, "0" if partitioned else "")
        invoke("metadata_stats", self.root / "missing", error="TABLE_NOT_FOUND")

    def test_completed_compaction(self):
        path = self.root / "compacted"
        self.write(path, 9, "COPY_ON_WRITE", True, compact=True)
        rows = invoke("metadata_partitions", path, "--require-compaction")["rows"]
        record = next(row for row in rows if row["partition"] == "record_index")
        self.assertTrue(record["compaction_instant"])
        self.assertEqual(record["file_group_count"], 2)

    def test_bootstrap(self):
        path, source = self.root / "boot", self.root / "source"
        self.spark.range(4).coalesce(1).write.parquet(str(source / "p=a"))
        self.spark.sql(f"""CALL run_bootstrap(table => 'boot', table_type => 'COPY_ON_WRITE',
            bootstrap_path => '{source}', base_path => '{path}', rowKey_field => 'id',
            partition_path_field => 'p', parallelism => 2, options => 'hoodie.write.table.version=9,hoodie.metadata.index.column.stats.enable=false')""").collect()
        partitions = self.resume("bootstrap_mapping_show", path, "--partitions-only")
        self.assertEqual(len(partitions), 1)
        rows = self.resume("bootstrap_mapping_show", path, "--partition", partitions[0]["indexed_partitions"])
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["source_file"].endswith(".parquet"))
