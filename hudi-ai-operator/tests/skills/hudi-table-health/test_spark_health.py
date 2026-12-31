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

"""Optional end-to-end comparison against HoodieTableHealthChecker on Spark writes."""

import json
import os
import subprocess
import tempfile
import unittest
from itertools import product
from pathlib import Path

from test_health import compat_check, health_check, invoke, known_issues_match


@unittest.skipUnless(os.getenv("HUDI_SPARK_BUNDLE") and os.getenv("HUDI_UTILITIES_BUNDLE"),
                     "Set HUDI_SPARK_BUNDLE and HUDI_UTILITIES_BUNDLE to run Spark comparisons")
class SparkHealth(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import pyspark
        from pyspark.sql import SparkSession

        spark_bundle = os.environ["HUDI_SPARK_BUNDLE"]
        cls.classpath = os.pathsep.join([spark_bundle, os.environ["HUDI_UTILITIES_BUNDLE"],
                                         str(Path(pyspark.__file__).parent / "jars" / "*")])
        cls.spark = (SparkSession.builder.master("local[2]").appName("HealthFixtures")
                     .config("spark.jars", spark_bundle)
                     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)

    def write_table(self, path, version, kind, partitioned, record_index=False):
        opts = {"hoodie.table.name": path.name, "hoodie.datasource.write.table.type": kind,
                "hoodie.write.table.version": str(version), "hoodie.write.auto.upgrade": "false",
                "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.precombine.field": "ts",
                "hoodie.metadata.enable": str(partitioned).lower(), "hoodie.embed.timeline.server": "false",
                "hoodie.datasource.write.partitionpath.field": "p" if partitioned else ""}
        if record_index:
            opts["hoodie.metadata.record.level.index.enable"] = "true"
        if not partitioned:
            opts["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
        data = self.spark.range(8).selectExpr("cast(id as string) id", "id + 1 ts", "cast(id % 2 as string) p")
        data.write.format("hudi").options(**opts).mode("overwrite").save(str(path))

    def reference(self, path):
        result = subprocess.run(["java", "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
                                 "-Dspark.ui.enabled=false", "-cp", self.classpath,
                                 "org.apache.hudi.utilities.HoodieTableHealthChecker",
                                 "--base-path", str(path), "--apply-all-defaults", "--output", "JSON",
                                 "--spark-master", "local[2]"], capture_output=True, text=True, timeout=120)
        self.assertIn(result.returncode, (0, 3), result.stderr[-2000:])
        # The JVM may print instrumentation warnings before the report.
        report = json.loads(result.stdout[result.stdout.index("{"):])
        self.assertEqual(report["errors"], [])
        return report["checks"]

    def compare(self, path, partitioned):
        args = ["--path", str(path)]
        rows = invoke(self, health_check, *args, "--depth", "deep", "--apply-all-defaults", "--writer-count", "1")
        by_name = {row["check"]: row for row in rows}
        self.assertNotIn("ERROR", {row["status"] for row in rows})
        self.assertEqual(by_name["file-sizes"]["evidence"]["base_files"], 2 if partitioned else 1)
        for expected in self.reference(path):
            name = expected["name"]
            if name == "savepoint":
                self.assertEqual(by_name[name]["status"], "SKIPPED")  # hudi 0.7.0 lacks savepoints
                continue
            self.assertEqual(by_name[name]["status"], expected["status"], name)
            for key, value in expected["effectiveConfigs"].items():
                if key.startswith("effective.unhealthy.threshold."):
                    self.assertEqual(by_name[name]["evidence"]["threshold"], int(value), name)
        matches = invoke(self, known_issues_match, *args, "--writer-version", "1.1.1")
        self.assertEqual(bool(matches), not path.name.startswith("v6_"))
        compatibility = invoke(self, compat_check, *args, "--engine", "spark", "--engine-version",
                               self.spark.version, "--bundle-version", "1.1.2")
        self.assertEqual([r["status"] for r in compatibility], ["COMPATIBLE", "COMPATIBLE"])

    def test_partitioned_record_index(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root).resolve() / "indexed"
            self.write_table(path, 9, "COPY_ON_WRITE", True, record_index=True)
            row = invoke(self, health_check, "--path", str(path), "--depth", "deep",
                         "--checks", "record-index", "--apply-all-defaults")[0]
            expected = next(c for c in self.reference(path) if c["name"] == "record-index")
            self.assertEqual(row["status"], expected["status"], row)
            self.assertEqual(row["evidence"]["data_partitions"], 2)

    def test_spark_tables(self):
        with tempfile.TemporaryDirectory() as root:
            for version, kind, part in product((6, 8, 9), ("COPY_ON_WRITE", "MERGE_ON_READ"), (True, False)):
                with self.subTest(version=version, kind=kind, partitioned=part):
                    path = Path(root).resolve() / f"v{version}_{kind}_{int(part)}"
                    self.write_table(path, version, kind, part)
                    self.compare(path, part)
            path = Path(root).resolve() / "v10"
            self.write_table(path, 10, "COPY_ON_WRITE", False)
            invoke(self, health_check, "--path", str(path), error="UNSUPPORTED_TABLE_VERSION")
            invoke(self, health_check, "--path", str(path.parent / "absent"), error="TABLE_NOT_FOUND")
