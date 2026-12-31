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

"""Exercise the public command lines and their result contract without Spark."""

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from jsonschema import Draft202012Validator

OPERATOR = Path(__file__).resolve().parents[3]
SCRIPTS = OPERATOR / "skills/hudi-architect/scripts"
DESCRIPTION = [{"col_name": "id", "data_type": "bigint"}, {"col_name": "region", "data_type": "string"}]
# Validate both CLI envelopes until #21205 publishes the shared schema.
CONTRACT = Draft202012Validator({
    "type": "object",
    "required": ["command"],
    "oneOf": [
        {"required": ["engine", "columns", "rows", "row_count", "total_rows", "truncated", "notes"]},
        {"required": ["error"]},
    ],
    "properties": {
        "engine": {"enum": ["python", "spark"]},
        "columns": {"type": "array", "items": {"type": "string"}, "uniqueItems": True, "minItems": 1},
        "rows": {"type": "array", "items": {"type": "array"}},
        "notes": {"type": "array", "items": {"type": "string"}},
        "row_count": {"type": "integer", "minimum": 0},
        "total_rows": {"type": "integer", "minimum": 0},
        "truncated": {"type": "boolean"},
        "error": {"type": "object", "required": ["code", "message", "remedy"],
                  "additionalProperties": {"type": "string", "minLength": 1}},
    },
})


def invoke(tool, *args, stdin=None, error=None):
    """Run the same CLI and check the same contract for offline and Spark fixtures."""
    proc = subprocess.run([sys.executable, "-B", str(SCRIPTS / f"{tool}.py"), *map(str, args)],
                          input=stdin if isinstance(stdin, str) else json.dumps(stdin),
                          text=True, capture_output=True, check=False)
    assert proc.returncode == (1 if error else 0), (proc.stdout, proc.stderr)
    assert "sensitive-marker" not in proc.stdout + proc.stderr
    output = json.loads(proc.stdout)
    CONTRACT.validate(output)
    assert output["command"] == tool
    if error:
        assert set(output) == {"command", "error"} and output["error"]["code"] == error, output
    else:
        assert output["row_count"] == output["total_rows"] == len(output["rows"])
        assert not output["truncated"]
        assert all(len(row) == len(output["columns"]) for row in output["rows"])
    return output


def tool_rows(*args, **kwargs):
    output = invoke(*args, **kwargs)
    return [dict(zip(output["columns"], row)) for row in output["rows"]]


def resume(args, data, error=None):
    plan = invoke(*args)
    assert plan["engine"] == "python"
    assert all(sql.startswith(("SELECT ", "DESCRIBE TABLE ")) for _, sql in plan["rows"])
    results = {name: data(query) for name, query in plan["rows"]} if callable(data) else data
    reply = {"request": plan["request"], "results": results}
    response = invoke(*args, "--result", "-", stdin=reply, error=error)
    if not error:
        assert response["engine"] == "spark"
        return dict(zip(response["columns"], response["rows"][0]))


class TempFiles(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)


class TestDesignRender(TempFiles):
    def setUp(self):
        super().setUp()
        self.requirements = {
            "schemaVersion": 1, "table": "orders", "format": "hudi", "volumeBytes": 1073741824,
            "updatePattern": "upserts", "freshnessSeconds": 120, "queryPatterns": ["lookup"],
            "engines": ["spark"], "retentionHours": 48,
        }
        self.design = {
            "decisions": ["Use COW for point reads."],
            "bundle": {"writer": {"hoodie.table.ordering.fields": "modified_at", "hoodie.index.type": "SIMPLE"}},
        }

    def render(self, design, requirements=None, error=None):
        req = self.root / "requirements.json"
        req.write_text(json.dumps(requirements or self.requirements), encoding="utf-8")
        return invoke("design_render", "--requirements", req, "--design", "-", stdin=design, error=error)

    def test_render_decision_record_and_bundle(self):
        design = {**self.design, "assumptions": ["One writer"], "acceptedDefaults": ["Daily backups"]}
        adr, bundle = self.render(design)["rows"][0]
        self.assertIn("## Assumptions\n\n- One writer", adr)
        self.assertIn("## Consented defaults\n\n- Daily backups", adr)
        self.assertIn("hoodie.table.ordering.fields=modified_at", adr)
        self.assertEqual(bundle, self.design["bundle"])

    def test_shared_cutover_schema(self):
        schema = json.loads((SCRIPTS.parent / "references/requirements.schema.json").read_text())
        Draft202012Validator.check_schema(schema)
        req = {**self.requirements, "format": "iceberg", "cutover": {"boundary": "offset 12", "rollback": "old reader"}}
        design = {"decisions": ["Existing catalog"], "bundle": {"table": {"write.format.default": "parquet"}}}
        self.assertIn("offset 12", self.render(design, req)["rows"][0][0])
        for bad in ({"cutover": {"boundary": "12"}}, {"volumeBytes": -1}, {"engines": []}, {"typo": True}):
            self.render(design, {**req, **bad}, error="INVALID_ARGUMENT")

    def test_reject_secrets_and_conflicts(self):
        for prop in ({"hoodie.index.type": "BUCKET"}, {"password": "sensitive-marker"},
                     {"url": "s3://user:sensitive-marker@bucket"}, {"x": "y\npassword=sensitive-marker"}):
            bundle = {**self.design["bundle"], "tuning": prop}
            self.render({**self.design, "bundle": bundle}, error="INVALID_ARGUMENT")
        self.render('{"decisions":[],"decisions":["sensitive-marker"]}', error="INVALID_ARGUMENT")


class TestDesign(unittest.TestCase):
    def test_schema_preserves_order_and_reports_unsupported_types(self):
        fields = [{"name": "id", "type": "smallint"}, {"name": "region", "type": "varchar(20)"},
                  {"name": "amount", "type": "decimal(38, 7)"}, {"name": "ts", "type": "timestamp_ntz"},
                  {"name": "too_big", "type": "decimal(40,1)"}, {"name": "nested", "type": {"type": "struct"}},
                  {"name": "_hoodie_file_name", "type": "string"}, {"name": "_hoodie_is_deleted", "type": "boolean"}]
        rows = tool_rows("schema_map", "--schema", "-", "--target", "hudi", "--key", "region", "--key", "id",
                         "--partition", "region", stdin={"fields": fields})
        self.assertEqual([r["targetType"] for r in rows],
                         ["int", "string", "decimal(38,7)", "timestamp_ntz", None, None, None, None])
        self.assertEqual([r["keyPosition"] for r in rows[:2]], [2, 1])
        self.assertEqual(rows[1]["partitionRole"], "partition_path")
        self.assertTrue(rows[-2]["attention"])
        self.assertIn("delete", rows[-1]["attention"][0])

    def test_iceberg_identifier_rules(self):
        schema = [{"name": "id", "type": "long", "nullable": False},
                  {"name": "amount", "type": "float", "nullable": False},
                  {"name": "maybe", "type": "integer", "nullable": True},
                  {"name": "undetermined", "type": "string"}]
        rows = tool_rows("schema_map", "--schema", "-", "--target", "iceberg", "--key", "id", "--key", "amount",
                         "--key", "maybe", "--key", "undetermined", "--partition", "id", stdin=schema)
        self.assertEqual([r["keyRole"] for r in rows], ["identifier", None, None, None])
        self.assertEqual(rows[0]["targetType"], "long")
        self.assertEqual(rows[0]["partitionRole"], "identity")

    def test_invalid_schema(self):
        args = ("schema_map", "--schema", "-", "--target", "hudi")
        field = {"name": "id", "type": "int"}
        for source in ([field, {**field, "name": "ID"}], [], [None], [{"type": "float"}]):
            invoke(*args, stdin=source, error="INVALID_ARGUMENT")
        invoke(*args, "--key", "absent", stdin=[field], error="INVALID_ARGUMENT")
        invoke(*args, stdin="{malformed", error="INPUT_ERROR")

    def change(self, key, old, new, fmt="hudi"):
        return tool_rows("table_change_classify", "--format", fmt, "--property", key,
                         "--current", old, "--proposed", new)[0]

    def test_bucket_transitions_in_both_directions(self):
        for old, new in [("BLOOM", "bucket"), ("BUCKET", "SIMPLE"), ("INMEMORY", "BUCKET"), ("BUCKET", "FLINK_STATE")]:
            self.assertEqual(self.change("hoodie.index.type", old, new)["classification"], "new_table")
        for old, new in [("SIMPLE", "BLOOM"), ("BLOOM", "RECORD_LEVEL_INDEX")]:
            self.assertEqual(self.change("hoodie.index.type", old, new)["classification"], "writer_config")
        self.assertEqual(self.change("hoodie.index.type", "simple", "SIMPLE")["classification"], "unchanged")
        self.assertEqual(self.change("hoodie.index.type", "BLOOM", "typo")["classification"], "unknown")

    def test_conservative_change_rules(self):
        self.assertFalse(self.change("hoodie.table.type", "COPY_ON_WRITE", "MERGE_ON_READ")["verified"])
        self.assertEqual(self.change("hoodie.table.recordkey.fields", "id", "key")["classification"], "new_table")
        self.assertEqual(self.change("hoodie.table.version", "8", "9")["route"], "version-change-execution")
        self.assertEqual(self.change("unknown", "a", "sensitive-marker")["classification"], "unknown")
        self.assertEqual(self.change("partition-spec", "day", "hour", "iceberg")["route"],
                         "partition-evolution-execution")
        self.assertEqual(self.change("hoodie.index.type", "BUCKET", "SIMPLE", "iceberg")["classification"], "unknown")
        rules = json.loads((OPERATOR / "knowledge-base/lists/table-change-rules.json").read_text())
        keys = [(rule["id"].split("-")[0], key) for rule in rules["entries"] for key in rule["keys"]]
        self.assertEqual(len(keys), len(set(keys)))


class TestSparkHandoff(unittest.TestCase):
    profile = ("key_profile", "--table", "db.order", "--key", "id", "--key", "region")
    assess = ("source_table_assess", "--table", "db.orders", "--target", "hudi")
    validate = ("migration_validate", "--source", "db.src", "--target", "db.dst",
                "--format", "hudi", "--column", "id", "--sample-size", "3")

    def test_profile_complete_keys_without_concatenation(self):
        sql = invoke(*self.profile)["rows"][0][1]
        self.assertIn("count(DISTINCT `id`, `region`)", sql)
        self.assertIn("FROM `db`.`order`", sql)
        row = resume(self.profile, {"profile": [{"total": 6, "complete": 4, "cardinality": 3}]})
        self.assertEqual((row["duplicateRows"], row["nullKeyRows"], row["unique"]), (1, 2, False))
        empty = resume(self.profile, {"profile": [{"total": 0, "complete": 0, "cardinality": 0}]})
        self.assertIsNone(empty["unique"])

    def test_mismatched_or_malformed_reply(self):
        data = {"profile": [{"total": 2, "complete": 2, "cardinality": 2}]}
        request = invoke(*self.profile)["request"]
        request["table"] = "another"
        invoke(*self.profile, "--result", "-", stdin={"request": request, "results": data}, error="INVALID_ARGUMENT")
        for bad in (3, -1, True, 0):
            data["profile"][0]["cardinality"] = bad
            resume(self.profile, data, error="INVALID_ARGUMENT")

    def test_sql_identifiers_and_locations(self):
        for flag, value in [("--table", "db..orders"), ("--table", "(select 1)"),
                            ("--key", "id,region"), ("--key", "id`;DROP TABLE t"), ("--key", "ID")]:
            invoke(*self.profile, flag, value, error="INVALID_ARGUMENT")
        invoke(*self.assess, "--location", "s3://user:sensitive-marker@host/t", error="INVALID_ARGUMENT")
        invoke(*self.validate, "--column", "abs(amt)", error="INVALID_ARGUMENT")
        invoke(*self.validate, "--sample-size", "0", error="INVALID_ARGUMENT")
        invoke(*self.validate, "--password", "sensitive-marker", error="INVALID_ARGUMENT")

    def test_hive_partitions_and_incomplete_inventory(self):
        data = {"description": [*DESCRIPTION,
            {"col_name": "# Partition Information", "data_type": ""},
            {"col_name": "# col_name", "data_type": "data_type"}, DESCRIPTION[1],
            {"col_name": "# Detailed Table Information", "data_type": ""},
            {"col_name": "Provider", "data_type": "hive"},
            {"col_name": "Location", "data_type": "s3a://bucket/root/"}],
            "files": [{"files": 2, "bytes": 100}]}
        row = resume([*self.assess, "--location", "s3a://bucket/root"], data)
        self.assertEqual(row["partitions"], ["region"])
        self.assertEqual(row["format"], "hive")
        self.assertEqual((row["fileCount"], row["sizeBytes"], row["blockers"]), (2, 100, []))
        self.assertEqual(len(row["schema"]), 2)
        row = resume([*self.assess, "--location", "s3a://other/root"], data)
        self.assertIsNone(row["fileCount"])
        self.assertTrue(row["blockers"])
        data["files"] = []
        data["description"].append({"col_name": "Table Properties", "data_type": "[transactional=true]"})
        row = resume(self.assess, data)
        self.assertIsNone(row["sizeBytes"])
        self.assertEqual(len(row["blockers"]), 2)

    def test_assess_unsupported_source(self):
        row = resume(self.assess, {
            "description": [{"col_name": "_hoodie_file_name", "data_type": "string"},
                            {"col_name": "_hoodie_is_deleted", "data_type": "boolean"},
                            {"col_name": "x", "data_type": "interval day to second"}],
            "files": [{"files": 0, "bytes": 0}]})
        self.assertEqual(len(row["blockers"]), 5)
        self.assertTrue(any("_hoodie_is_deleted" in reason for reason in row["blockers"]))

    @staticmethod
    def snapshots(left, right):
        data = {}
        for side, sample, name, provider in [
                ("source", left, "db.src", "parquet"), ("target", right, "db.dst", "org.apache.hudi")]:
            data[side + "Schema"] = [
                *DESCRIPTION,
                {"col_name": "# Detailed Table Information", "data_type": ""},
                {"col_name": "Name", "data_type": name}, {"col_name": "Provider", "data_type": provider},
            ]
            data[side + "Count"] = [{"total": len(sample)}]
            data[side + "Sample"] = [{"digest": c * 64} for c in sample]
        return data

    def test_verify_spark_tables_before_comparing(self):
        data = self.snapshots("a", "a")
        resume((*self.validate, "--format", "iceberg"), data, error="INVALID_ARGUMENT")
        for side, path in [("source", "file:/orders"), ("target", "file:///orders/")]:
            data[side + "Schema"].append({"col_name": "Location", "data_type": path})
        resume(self.validate, data, error="INVALID_ARGUMENT")
        data = self.snapshots("a", "a")
        data["sourceSchema"] = data["targetSchema"]
        resume((*self.validate, "--source", "dst"), data, error="INVALID_ARGUMENT")
        data["sourceSchema"] = DESCRIPTION
        resume(self.validate, data, error="INVALID_ARGUMENT")

    def test_compare_bags_and_ignore_only_target_metadata(self):
        data = self.snapshots("aab", "baa")
        data["targetSchema"].insert(0, {"col_name": "_hoodie_record_key", "data_type": "string"})
        row = resume(self.validate, data)
        self.assertEqual(row["outcome"], "sample_matches")
        data["targetSample"][-1]["digest"] = "b" * 64
        row = resume(self.validate, data)
        self.assertEqual([row[k] for k in ("sourceOnlySampleRows", "targetOnlySampleRows", "outcome")],
                         [1, 1, "differences"])
        data["targetSchema"][:0] = [{"col_name": "# note", "data_type": "string"},
                                    {"col_name": "_hoodie_is_deleted", "data_type": "boolean"}]
        self.assertEqual(resume(self.validate, data)["schemaDifferences"],
                         [{"name": "# note", "source": None, "target": "string"},
                          {"name": "_hoodie_is_deleted", "source": None, "target": "boolean"}])

    def test_empty_partial_and_truncated_inputs(self):
        self.assertEqual(resume(self.validate, self.snapshots("", ""))["outcome"], "empty")
        self.assertEqual(resume(self.validate, self.snapshots("a", "aa"))["outcome"], "differences")
        data = self.snapshots("aa", "aa")
        data["targetSample"].pop()
        resume(self.validate, data, error="INVALID_ARGUMENT")
        data.pop("targetCount")
        resume(self.validate, data, error="INVALID_ARGUMENT")


@unittest.skipUnless(importlib.util.find_spec("pyarrow"), "Install pyarrow to read local Parquet snapshots")
class TestLocal(TempFiles):
    def write(self, filename, *, int96=False, **columns):
        import pyarrow as pa
        import pyarrow.parquet as pq

        path = self.root / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(columns), path, use_deprecated_int96_timestamps=int96)
        return path

    def test_partition_discovery_and_composite_keys(self):
        self.write("region=01/a.parquet", id=[1, 1, 2, None])
        self.write("region=1/b.parquet", id=[1, 2])
        stats = tool_rows("source_table_assess", "--parquet", self.root, "--target", "hudi")[0]
        self.assertEqual((stats["partitions"], stats["fileCount"]), (["region"], 2))
        self.assertEqual(stats["sizeBytes"], sum(p.stat().st_size for p in self.root.rglob("*.parquet")))
        args = ("key_profile", "--parquet", self.root, "--key", "id", "--key", "region")
        row = tool_rows(*args)[0]
        self.assertEqual([row[k] for k in ("rowCount", "cardinality", "nullKeyRows", "duplicateRows", "unique")],
                         [6, 4, 1, 1, False])
        typed = tool_rows(*args, "--partition-schema", "-", stdin={"region": "int32"})[0]
        self.assertEqual(typed["cardinality"], 2)

    def test_empty_unpartitioned_file(self):
        empty = self.write("empty.parquet", id=[])
        self.assertEqual(tool_rows("source_table_assess", "--parquet", empty, "--target", "hudi")[0]["partitions"], [])
        self.assertIsNone(tool_rows("key_profile", "--parquet", empty, "--key", "id")[0]["unique"])
        invoke("migration_validate", "--source", empty, "--target", empty, "--local",
                 "--format", "parquet", "--column", "id", error="INVALID_ARGUMENT")

    def test_schema_drift_and_transactional_paths(self):
        first = self.write("raw/orders/day=1/a.parquet", id=[1])
        self.write("b.parquet", id=[2], extra=[3])
        summary = tool_rows("source_table_assess", "--parquet", self.root, "--target", "iceberg")[0]
        self.assertTrue(summary["blockers"])
        invoke("key_profile", "--parquet", self.root, "--key", "id", error="INVALID_ARGUMENT")
        (self.root / "raw/orders/.hoodie").mkdir()
        for path in (first, self.root / "raw"):
            invoke("key_profile", "--parquet", path, "--key", "id", error="CAPABILITY_NOT_AVAILABLE")
        invoke("key_profile", "--parquet", self.root / "missing", "--key", "id", error="TABLE_NOT_FOUND")

    def test_int96_timestamp_range(self):
        from datetime import datetime

        times = [datetime.fromisoformat(s + "+00:00") for s in
                 ("0001-01-01T00:00:00.000001", "1969-12-31T23:59:59.999999", "9999-12-31T00:00:00")]
        src = self.write("src/day=1/a.parquet", int96=True, ts=[t.replace(tzinfo=None) for t in times])
        dst = self.write("dst/day=1/a.parquet", ts=times)
        for left, right in [(src, dst), (self.root / "src", self.root / "dst")]:
            row = tool_rows("migration_validate", "--local", "--format", "parquet",
                            "--source", left, "--target", right, "--column", "ts")[0]
            self.assertEqual(row["outcome"], "sample_matches")

    def test_mixed_int96_units(self):
        import pyarrow as pa

        self.write("a.parquet", int96=True, id=[1], ts=pa.array([1], pa.timestamp("ms")).dictionary_encode())
        self.write("b.parquet", int96=True, id=[2], ts=pa.array([1000], pa.timestamp("us")))
        keys = ("key_profile", "--parquet", self.root, "--key")
        self.assertEqual(tool_rows(*keys, "ts")[0]["cardinality"], 1)
        self.write("c.parquet", int96=True, id=[3], ts=pa.array([1], pa.timestamp("ns")))
        self.assertTrue(tool_rows(*keys, "id")[0]["unique"])
        invoke(*keys, "ts", error="CAPABILITY_NOT_AVAILABLE")

    def test_int96_nanosecond_keys(self):
        import pyarrow as pa

        src = self.write("a.parquet", int96=True, ts=pa.array([1, 2], type=pa.timestamp("ns")))
        dst = self.write("b.parquet", int96=True, ts=pa.array([1, 1], type=pa.timestamp("ns")))
        self.assertEqual(tool_rows("key_profile", "--parquet", src, "--key", "ts")[0]["cardinality"], 2)
        row = tool_rows("migration_validate", "--local", "--format", "parquet",
                        "--source", src, "--target", dst, "--column", "ts")[0]
        self.assertEqual(row["outcome"], "differences")

    def test_decimal_sample_preserves_duplicates_and_nulls(self):
        from decimal import Decimal

        one, two = Decimal("1.00"), Decimal("2.00")
        src = self.write("a.parquet", price=[two, one, one, None])
        dst = self.write("b.parquet", price=[one, None, Decimal("3.00"), one])
        args = ("migration_validate", "--local", "--format", "parquet", "--source", src, "--target", dst,
                "--column", "price")
        self.assertEqual(tool_rows(*args, "--sample-size", "3")[0]["outcome"], "sample_matches")
        self.assertEqual(tool_rows(*args)[0]["outcome"], "differences")

    @unittest.skipUnless(importlib.util.find_spec("hudi"), "Install hudi to read Hudi snapshots")
    def test_hudi_snapshot_reads(self):
        import hudi
        import pyarrow.parquet as pq

        source = self.write("source.parquet", id=[1, 2], field=["value", None])
        for table_type in ["cow", "mor"]:
            target = self.root / table_type
            table = hudi.HudiTable.create(target.as_uri(), table_type=table_type,
                                          record_key="id", metadata_table_enabled=False)
            table.append(pq.read_table(source))
            args = ("migration_validate", "--local", "--format", "hudi", "--source", source, "--target", target,
                    "--column", "id", "--column", "field")
            self.assertEqual(tool_rows(*args)[0]["outcome"], "sample_matches")
