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
  table_desc --all     show_table_properties (the procedure that ports hudi-cli `desc`)
  schema_show          the schema Spark reads the table with
  catalog_lookup       the metastore's own view, read through Spark's external catalog
  sync_validate        the same, and the partitions Spark lists from storage
table_detect, environment_check and writer_props_read port nothing; their facts are checked
against the table's own properties and the fixture's construction.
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


# Arrow type names as Spark's JSON schema names the same types.
SPARK_TYPES = {"int32": "integer", "int64": "long", "string": "string", "double": "double",
               "float": "float", "bool": "boolean", "struct": "struct", "list": "array",
               "map": "map", "binary": "binary", "date32[day]": "date", "int16": "short",
               "int8": "byte"}


def spark_fields(fields, parent=None, depth=0):
    """[(path, type, nullable, depth)] of a Spark JSON schema, flattened as schema_show does."""
    out = []
    for field in fields:
        path = field["name"] if parent is None else "%s.%s" % (parent, field["name"])
        kind = field["type"]
        name = kind["type"] if isinstance(kind, dict) else kind
        out.append((path, name, field["nullable"], depth))
        if isinstance(kind, dict) and kind["type"] == "struct":
            out += spark_fields(kind["fields"], path, depth + 1)
    return out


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

    def test_table_desc_matches_show_table_properties(self):
        for table in self.each_table():
            out = tool("table_desc.py", "--path", str(table), "--all")
            props = {r[2]: r[1] for r in out["rows"] if r[0] == "property"}
            reference = {r["key"]: r["value"] for r in
                         h.reference(table.name, "show_table_properties.json")}
            self.assertEqual(props, reference)
            fields = rows_by(out, "field")
            self.assertEqual(fields["record_key_fields"]["value"], ["id"])
            self.assertEqual(fields["ordering_fields"]["value"], ["ts"])
            self.assertEqual(fields["partition_fields"]["value"],
                             ["region"] if table.name.endswith("_p") else [])
            version = parse_version(table.name)
            if version == "6":
                self.assertIsNone(fields["merge_mode"]["value"])
                self.assertEqual(out["gaps"][0]["tracked_in"], "apache/hudi#21224")
            else:
                self.assertEqual(fields["merge_mode"]["value"], "EVENT_TIME_ORDERING")
                self.assertNotIn("gaps", out)

    def test_schema_show_matches_the_spark_read_schema(self):
        for table in self.each_table():
            out = tool("schema_show.py", "--path", str(table), "--with-meta-fields")
            ours = [(r[0], r[1], r[2], r[3]) for r in out["rows"]]
            spark = spark_fields(h.reference(table.name, "read_schema.json")["fields"])
            self.assertEqual([c[0] for c in ours], [c[0] for c in spark])
            for mine, theirs in zip(ours, spark):
                self.assertEqual(SPARK_TYPES.get(mine[1], mine[1]), theirs[1], mine)
                self.assertEqual(mine[3], theirs[3], mine)
                if not mine[0].startswith("_hoodie_"):
                    self.assertEqual(mine[2], theirs[2], mine)
            self.assertIn("meta columns as not nullable", " ".join(out.get("warnings", [])))
            partition = [r[0] for r in out["rows"] if r[5]]
            self.assertEqual(partition, ["region"] if table.name.endswith("_p") else [])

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

    def test_environment_check(self):
        out = tool("environment_check.py", "--path", str(h.tables()[0]), "--no-cache",
                   "--metastore-uri", h.HMS_URI)
        rows = rows_by(out, "component")
        self.assertEqual(rows["hudi"]["status"], "available")
        self.assertEqual(rows["table_storage"]["status"], "available")
        self.assertEqual(rows["hive_metastore"]["status"], "available")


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

    def test_desc_still_shows_the_properties(self):
        out = tool("table_desc.py", "--path", self.path)
        self.assertIn("does not read table version 10", out["warnings"][0])

    def test_schema_is_refused(self):
        out, code = h.run_tool("schema_show.py", "--path", self.path)
        assert_contract(out, code)
        self.assertEqual(out["error"]["code"], "UNSUPPORTED_TABLE_VERSION")


if __name__ == "__main__":
    unittest.main()
