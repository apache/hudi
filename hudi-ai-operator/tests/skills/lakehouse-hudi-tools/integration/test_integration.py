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

"""The tools on Spark-written tables, compared with what Spark and the metastore answer.

Every table of build_fixtures.py: table versions 6, 8 and 9, COW and MOR, partitioned and not.
Every output is checked against the contract. References:
  catalog_lookup       the metastore's own view, read through Spark's external catalog
  sync_validate        the same, and the partitions Spark lists from storage
table_detect ports nothing; its facts are checked against the table's own properties and the
fixture's construction.
"""

import contextlib
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "contract"))

import harness as h  # noqa: E402
from output_contract import assert_contract  # noqa: E402

_STACK = contextlib.ExitStack()


def setUpModule():
    h.skip_unless_fixtures()
    _STACK.enter_context(h.metastore(h.FIXTURES))


def tearDownModule():
    _STACK.close()


def tool(script, *args):
    out, code = h.run_tool(script, *args)
    assert_contract(out, code)
    return out


def rows_by(out, key_column):
    index = out["columns"].index(key_column)
    return {row[index]: dict(zip(out["columns"], row)) for row in out["rows"]}


def parse_version(name):
    return name.split("_")[1][1:]


class FixtureTest(unittest.TestCase):

    def each_table(self):
        for table in h.tables():
            with self.subTest(table=table.name):
                yield table

    def test_table_detect(self):
        for table in self.each_table():
            out = tool("table_detect.py", "--path", str(table))
            row = out["rows"][0]
            got = dict(zip(out["columns"], row))
            version = parse_version(table.name)
            self.assertEqual((got["format"], got["managed_by"], got["table_version"],
                              got["supported"], got["name"]),
                             ("hudi", "hudi", version, True, table.name))
            self.assertEqual(got["timeline_layout_version"], "1" if version == "6" else "2")
            self.assertEqual(got["table_type"], "MERGE_ON_READ" if "_mor_" in table.name
                             else "COPY_ON_WRITE")

    def test_table_detect_through_the_catalog(self):
        table = h.tables()[0]
        out = tool("table_detect.py", "--catalog", "hms", "--table", "fx." + table.name,
                   "--metastore-uri", h.HMS_URI)
        got = dict(zip(out["columns"], out["rows"][0]))
        self.assertEqual(got["name"], table.name)
        self.assertEqual(got["resolved_from"], "hms:fx." + table.name)

    def test_catalog_lookup_matches_the_metastore(self):
        for table in self.each_table():
            out = tool("catalog_lookup.py", "--table", "fx." + table.name, "--catalog", "hms",
                       "--metastore-uri", h.HMS_URI)
            found = rows_by(out, "table")
            refs = {p.stem: json.loads(p.read_text()) for p in
                    (Path(h.FIXTURES) / "refs" / table.name / "hms").glob("*.json")}
            self.assertEqual(set(found), set(refs))
            for name, ref in refs.items():
                got = found[name]
                self.assertEqual(got["status"], "registered")
                self.assertEqual(got["last_commit_time_sync"], ref["last_commit_time_sync"])
                self.assertEqual(got["partition_keys"], ref["partition_keys"])
                self.assertEqual(got["partition_count"], len(ref["partitions"]))
                self.assertEqual(got["column_count"] + len(got["partition_keys"]),
                                 len(ref["columns"]))
                self.assertTrue(got["is_hudi"])
                if name.endswith("_ro"):
                    self.assertEqual(got["query_type"], "read_optimized")
            parts = tool("catalog_lookup.py", "--table", "fx." + table.name, "--catalog", "hms",
                         "--metastore-uri", h.HMS_URI, "--detail", "partitions")
            for name, ref in refs.items():
                self.assertEqual(sorted(r[4] for r in parts["rows"] if r[2] == name),
                                 sorted(ref["partitions"]))

    def test_catalog_lookup_by_path_and_unreachable_catalog(self):
        table = h.tables()[0]
        out = tool("catalog_lookup.py", "--path", str(table), "--catalog", "hms",
                   "--metastore-uri", h.HMS_URI, "--database", "fx")
        self.assertTrue(all(r[7] is True for r in out["rows"]), out)
        self.assertTrue(out["rows"])
        out = tool("catalog_lookup.py", "--table", "fx." + table.name, "--catalog", "hms",
                   "--metastore-uri", "thrift://localhost:1")
        self.assertEqual(out["rows"][0][1], "unreachable")

    def test_sync_validate_finds_the_write_made_without_sync(self):
        for table in self.each_table():
            out = tool("sync_validate.py", "--path", str(table), "--table", "fx." + table.name,
                       "--catalog", "hms", "--metastore-uri", h.HMS_URI)
            checks = {}
            for row in out["rows"]:
                checks.setdefault(row[3], []).append(row)
            for name in ("location", "is_hudi", "partition_keys", "columns", "column_types"):
                self.assertTrue(all(r[4] == "MATCH" for r in checks[name]), checks[name])
            for row in checks["last_synced_commit"]:
                self.assertEqual(row[4], "MISMATCH")
                self.assertIn("1 completed commit", row[7])
            partitioned = table.name.endswith("_p")
            storage = sorted(r["partition"] for r in
                             h.reference(table.name, "storage_partitions.json"))
            for row in checks["partitions"]:
                if partitioned:
                    self.assertEqual(row[4], "MISMATCH")
                    self.assertEqual(row[6], len(storage))
                    self.assertIn("not registered: region=apac", row[7])
                else:
                    self.assertEqual(row[4], "MATCH")


class UnsupportedVersionTest(unittest.TestCase):
    """A table whose version hudi-rs does not read: a copy of a fixture marked version 10."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp()
        cls.path = os.path.join(cls.tmp, "v10")
        source = next(t for t in h.tables() if t.name.startswith("fx_v9_cow"))
        shutil.copytree(source, cls.path)
        props = Path(cls.path, ".hoodie", "hoodie.properties")
        props.write_text(props.read_text().replace("hoodie.table.version=9",
                                                   "hoodie.table.version=10"))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_detect_reports_it_unsupported(self):
        got = dict(zip(*(lambda o: (o["columns"], o["rows"][0]))(
            tool("table_detect.py", "--path", self.path))))
        self.assertEqual((got["table_version"], got["supported"]), ("10", False))


if __name__ == "__main__":
    unittest.main()
