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

"""Replay the calls printed in the sub-skills. Agent judgements have separate scenarios."""

import json
import shlex
import subprocess
import sys
import tempfile
import unittest
from itertools import product
from pathlib import Path
from string import Template

SKILL = Path(__file__).resolve().parents[3] / "skills" / "hudi-config-consultant"
BUNDLED = SKILL / "config-catalog.json"


class TestConfigSubskills(unittest.TestCase):
    def setUp(self):
        caller = tempfile.TemporaryDirectory()
        self.addCleanup(caller.cleanup)
        self.caller = Path(caller.name)

    def write(self, name, data):
        (self.caller / name).write_text(json.dumps(data), encoding="utf-8")
        return name

    def catalog(self, entries, version="1.1.1", name="config-catalog.json"):
        # Use the bundled filename in the caller's directory to catch accidental fallback.
        return self.write(name, {"schemaVersion": 3, "hudiVersion": version,
                                 "generatedFrom": "fixture", "configs": entries})

    def invoke(self, skill, option, *, engine="spark", catalog=BUNDLED, stdin=None, error=None, **inputs):
        """Run a documented command from the caller's directory without a shell."""
        path = SKILL / "sub-skills" / (skill + ".md")
        command, = [line for line in path.read_text(encoding="utf-8").splitlines()
                    if line.startswith("python3 ") and option in line.split()]
        tool = {"--writer-props": "config_review", "--from": "config_catalog_diff"}.get(option, "config_lookup")
        if tool != "config_catalog_diff":
            inputs.update(catalog=catalog, engine=engine)
        # Normalize "$name" and "${name}" before shlex strips the quotes.
        placeholders = {name: f"${name}" for name in ("skill_dir", *inputs)}
        words = Template(command).substitute(placeholders).split()
        self.assertEqual(words[:2], ["python3", f'"$skill_dir/scripts/{tool}.py"'])
        for name in inputs:
            self.assertIn(f'"${name}"', words)
        args = [Template(arg).substitute(skill_dir=SKILL, **inputs) for arg in shlex.split(command)]
        if engine is None and "--engine" in args:
            pos = args.index("--engine")
            del args[pos:pos + 2]
        result = subprocess.run([sys.executable, "-B", *args[1:]], cwd=self.caller,
                                input=stdin, text=True, capture_output=True)
        self.assertEqual(result.returncode, int(error is not None), result.stderr or result.stdout[:500])
        data = json.loads(result.stdout)
        self.assertEqual(data["command"], tool)
        if error:
            self.assertEqual(data["error"]["code"], error)
            self.assertTrue(data["error"]["remedy"])
            return data
        if tool != "config_catalog_diff":
            self.assertEqual(data["writer_engine"], engine)
            if catalog != BUNDLED:
                self.assertEqual(data["catalog"]["generatedFrom"], "fixture")
        columns = data["columns"]
        for row in data["rows"]:
            self.assertEqual(len(row), len(columns))
        data["rows"] = [dict(zip(columns, row)) for row in data["rows"]]
        return data

    def review(self, writer, table, **kwargs):
        return self.invoke("config-review", "--writer-props", writer="-", stdin=json.dumps(writer),
                           table=self.write("stored settings.json", table), **kwargs)

    def test_exact_and_paired_lookup_templates(self):
        first, second = "hoodie.example.z", "hoodie.example.a"
        defaults = {"spark": "s", "flink": "f"}
        entries = [{"key": first, "engineDefaults": defaults}, {"key": second}]
        catalog = self.catalog(entries, name="custom catalog.json")
        skills = ("config-lookup", "config-effect-analysis", "config-recommendation", "config-version-diff")
        for skill, engine in product(skills, defaults):
            with self.subTest(skill=skill, engine=engine):
                single, = self.invoke(skill, "--key", engine=engine, catalog=catalog, key=first)["rows"]
                self.assertEqual(single["requestedKey"], first)
                self.assertEqual(single["effectiveDefault"]["value"], defaults[engine])
                self.assertLessEqual({"readSites", "validValues", "enumDocumentation", "parseWarnings"}, single.keys())
                if skill != "config-version-diff":
                    pair = self.invoke(skill, "--compare", engine=engine, catalog=catalog, first=first, second=second)
                    self.assertEqual([row["requestedKey"] for row in pair["rows"]], [first, second])
                    self.assertEqual(pair["rows"][0], single)

    def test_spark_datasource_base_file_format_recommendation(self):
        table, writer = self.invoke("config-recommendation", "--compare", engine="spark",
                                    first="hoodie.table.base.file.format", second="hoodie.base.file.format")["rows"]
        self.assertIn(table["effectiveDefault"]["value"], ("HoodieFileFormat.PARQUET", "PARQUET"))
        self.assertIn("HoodieSparkSqlWriter", [site["class"] for site in table["readSites"]])
        self.assertIn("ORC", writer["validValues"])
        self.assertIn("HOODIE_LOG", [item["value"] for item in writer["enumDocumentation"]["values"]])
        self.assertNotIn("HOODIE_LOG", writer["validValues"])

        gate, = self.invoke("config-recommendation", "--key", engine="spark",
                            key="hoodie.table.multiple.base.file.formats.enable")["rows"]
        self.assertEqual(gate["effectiveDefault"]["value"], "false")
        for row in (writer, gate):
            self.assertIn(("CommonClientUtils", "getBaseFileFormat"),
                          [(site["class"], site["method"]) for site in row["readSites"]])

        operation, row_writer = self.invoke("config-recommendation", "--compare", engine="spark",
                                            first="hoodie.datasource.write.operation",
                                            second="hoodie.datasource.write.row.writer.enable")["rows"]
        self.assertEqual(operation["effectiveDefault"]["value"], "upsert")
        self.assertIn("bulk_insert", operation["validValues"])
        self.assertEqual(row_writer["effectiveDefault"]["value"], "true")
        self.assertIs(row_writer["hasInferFunction"], True)

    def test_unresolved_allowed_values_keep_enum_evidence(self):
        key = "hoodie.example"
        catalog = self.catalog([{"key": key, "validValues": ["Example.values()"],
                                 "enumDocumentation": {"values": [{"value": "A"}]}}])
        row, = self.invoke("config-recommendation", "--key", key=key, catalog=catalog)["rows"]
        self.assertEqual(row["validValues"], [])
        self.assertEqual(row["enumDocumentation"]["values"], [{"value": "A"}])
        self.assertTrue(any("valid values" in warning for warning in row["parseWarnings"]))

    def test_search_templates_limit_and_refine_results(self):
        operations = ("bulkinsert", "delete", "errortable.insert", "errortable.upsert", "insert", "upsert")
        entries = [{"key": f"hoodie.{op}.shuffle.parallelism"} for op in operations]
        catalog = self.catalog(entries + [{"key": "hoodie.unrelated"}])
        main, error = "hoodie.upsert.shuffle.parallelism", "hoodie.errortable.upsert.shuffle.parallelism"
        for skill in ("config-lookup", "config-recommendation"):
            with self.subTest(skill=skill):
                page = self.invoke(skill, "--search", catalog=catalog, term="shuffle.parallelism")
                self.assertEqual((page["row_count"], page["total_rows"], page["truncated"]), (5, 6, True))
                self.assertNotIn("readSites", page["columns"])
                keys = [row["key"] for row in page["rows"]]
                self.assertIn(error, keys)
                self.assertNotIn(main, keys)
        matches = self.invoke("config-recommendation", "--search", catalog=catalog, term="upsert.shuffle")
        self.assertCountEqual([row["key"] for row in matches["rows"]], [error, main])

    def test_review_template_preserves_both_scopes(self):
        writer, stored = "hoodie.datasource.write.table.type", "hoodie.table.type"
        catalog = self.catalog([{"key": writer}, {"key": stored}])
        result = self.invoke("config-review", "--writer-props", catalog=catalog,
                             writer=self.write("writer settings.json", {writer: "COPY_ON_WRITE"}),
                             table=self.write("table settings.json", {stored: "MERGE_ON_READ"}))
        row, = result["rows"]
        self.assertTrue(row["reason"])
        self.assertEqual((row["code"], row["scope"], row["key"], row["relatedKey"]),
                         ("CONTRADICTION", "writer", writer, stored))

    def test_spark_review_preserves_writer_context_and_legacy_table_flag(self):
        name, keygen = "hoodie.table.name", "hoodie.datasource.write.keygenerator.class"
        mode, legacy = "hoodie.meta.fields.mode", "hoodie.populate.meta.fields"
        table = {name: "orders", "hoodie.table.keygenerator.type": "SIMPLE", legacy: False}
        writer = {name: "ORDERS", "spark.sql.caseSensitive": True, mode: "ALL",
                  keygen: "org.apache.spark.sql.hudi.command.SqlKeyGenerator"}
        rows = self.review(writer, table)["rows"]
        self.assertCountEqual([r["key"] for r in rows if r["code"] == "CONTRADICTION"], [name, mode])

        writer["hoodie.sql.origin.keygen.class"] = "org.apache.hudi.keygen.ComplexKeyGenerator"
        rows = self.review(writer, table)["rows"]
        self.assertCountEqual([(r["key"], r["relatedKey"]) for r in rows if r["code"] == "CONTRADICTION"],
                              [(name, name), (keygen, "hoodie.table.keygenerator.type"), (mode, legacy)])
        writer.update({"spark.sql.caseSensitive": False,
                       "hoodie.sql.origin.keygen.class": "org.apache.hudi.keygen.SimpleKeyGenerator"})
        rows = self.review(writer, {**table, mode: "ALL"})["rows"]
        self.assertNotIn("CONTRADICTION", [r["code"] for r in rows])

    def test_partial_comparison_can_recover_the_supported_key(self):
        key = "hoodie.clean.commits.retained"
        for other, code in (("clean.retain_commits", "OUT_OF_SCOPE"), ("hoodie.typo", "UNKNOWN_KEY"),
                            ("hoodie.table.ro.file.format", "AMBIGUOUS_ALIAS")):
            with self.subTest(code=code):
                self.invoke("config-lookup", "--compare", engine="flink", first=key, second=other, error=code)
        row, = self.invoke("config-lookup", "--key", engine="flink", key=key)["rows"]
        self.assertEqual(row["key"], key)
        self.assertTrue(row["declaredIn"])

    def test_bundled_compaction_evidence_and_review(self):
        count, trigger = "hoodie.compact.inline.max.delta.commits", "hoodie.compact.inline.trigger.strategy"
        rows = self.invoke("config-effect-analysis", "--compare", first=count, second=trigger)["rows"]
        self.assertIn("needCompact", [site["method"] for site in rows[0]["readSites"]])
        self.assertIn("NUM_COMMITS", rows[1]["validValues"])
        table = {"hoodie.table.type": "MERGE_ON_READ", "hoodie.table.version": 8}
        self.assertEqual(self.review({count: 20, trigger: "NUM_COMMITS"}, table)["rows"], [])
        writer = {count: 20, trigger: "TIME_ELAPSED"}
        finding, = self.review(writer, table)["rows"]
        self.assertEqual((finding["code"], finding["key"], finding["relatedKey"]), ("GATE_OFF", count, trigger))
        self.assertEqual(self.review(writer, table)["rows"], [finding])

    def test_flink_warning_survives_an_empty_review(self):
        result = self.review({"hoodie.clean.commits.retained": 45}, {"hoodie.table.version": 8}, engine="flink")
        self.assertEqual(result["rows"], [])
        warning, = result["warnings"]
        self.assertIn("hoodie.keep.min.commits", warning)
        self.assertIn("hoodie.keep.max.commits", warning)

    def test_diff_resolves_alias_and_preserves_partial_defaults(self):
        alias, old_key, new_key = "hoodie.legacy", "hoodie.old", "hoodie.new"
        old = self.catalog([{"key": old_key, "alternatives": [alias], "engineDefaults": {"spark": "old"}}])
        new = self.catalog([{"key": new_key, "alternatives": [old_key, alias], "engineDefaults": {"spark": "new"}}],
                           "1.2.0", "next release.json")
        diff = self.invoke("config-version-diff", "--from", before=old, after=new)
        self.assertEqual([diff[side]["hudiVersion"] for side in ("from", "to")], ["1.1.1", "1.2.0"])
        self.assertEqual(diff["unresolved_defaults"], [new_key])
        self.assertCountEqual([r["change"] for r in diff["rows"]], ["renamed", "default_changed"])
        for side, catalog, key in (("old", old, old_key), ("new", new, new_key)):
            row, = self.invoke("config-version-diff", "--key", catalog=catalog, key=alias, engine=None)["rows"]
            self.assertEqual(row["key"], key)
            self.assertEqual(row["effectiveDefault"]["spark"]["value"], side)
            self.assertEqual(row["effectiveDefault"]["flink"]["kind"], "unresolved")
            for change in diff["rows"]:
                self.assertEqual(change[side + "Key"], key)
                self.assertEqual(change[side + "Default"]["effective"], row["effectiveDefault"])

    def test_empty_diff_can_hide_a_dropped_alias(self):
        entry = {"key": "hoodie.example", "defaultValue": "Config.current()", "defaultValueIsLiteral": False}
        alias = "hoodie.legacy"
        old = self.catalog([{**entry, "alternatives": [alias]}])
        new = self.catalog([entry], "1.2.0", "after.json")
        before, = self.invoke("config-version-diff", "--key", key=alias, catalog=old)["rows"]
        self.invoke("config-version-diff", "--key", key=alias, catalog=new, error="UNKNOWN_KEY")
        after, = self.invoke("config-version-diff", "--key", key=before["key"], catalog=new)["rows"]
        self.assertEqual(before["key"], after["key"])
        diff = self.invoke("config-version-diff", "--from", before=old, after=new)
        self.assertEqual(diff["rows"], [])
        self.assertEqual(diff["unresolved_defaults"], [after["key"]])


if __name__ == "__main__":
    unittest.main()
