#!/usr/bin/env python3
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
"""Run CLI contracts from outside the skill. Exercise the rule matrices in process."""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

OPERATOR = Path(__file__).resolve().parents[3]
SKILL = OPERATOR / "skills" / "hudi-config-consultant"
SCRIPTS = SKILL / "scripts"
GENERATOR = OPERATOR.parent / "scripts" / "generate_config_catalog.py"

sys.path.insert(0, str(SCRIPTS))
try:
    from config_catalog import Catalog
    from config_review import review
finally:
    sys.path.pop(0)

BUNDLED = Catalog.load()
LOOKUP, REVIEW, DIFF = "config_lookup", "config_review", "config_catalog_diff"
VERSION = "hoodie.table.version"
TYPE = "hoodie.table.type"
RECORD = "hoodie.datasource.write.recordkey.field"
ORDERING = "hoodie.datasource.write.precombine.field"
PARTITION = "hoodie.datasource.write.partitionpath.field"
MERGE = "hoodie.write.record.merge.mode"
STRATEGY = "hoodie.write.record.merge.strategy.id"
KEYGEN = "hoodie.datasource.write.keygenerator.class"
KEYGEN_TYPE = "hoodie.table.keygenerator.type"
MIN, MAX = "hoodie.keep.min.commits", "hoodie.keep.max.commits"
RETAIN, HOURS = "hoodie.clean.commits.retained", "hoodie.clean.hours.retained"
POLICY = "hoodie.clean.policy"
MODE = "hoodie.write.concurrency.mode"
EARLY = "hoodie.write.concurrency.early.conflict.detection.enable"
INDEX, BUCKET = "hoodie.index.type", "hoodie.index.bucket.engine"
NBCC = {MODE: "NON_BLOCKING_CONCURRENCY_CONTROL", TYPE: "MERGE_ON_READ", INDEX: "BUCKET", RECORD: "id"}
SKIPPED = {"key": None, "parseWarnings": ["key could not be resolved to a string literal"]}


class TestConfigCLI(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)

    def write(self, name, data):
        (self.work / name).write_text(json.dumps(data), encoding="utf-8")
        return name

    def catalog(self, version, entries, schema=3):
        return self.write(version + ".json", {"schemaVersion": schema, "hudiVersion": version,
                                               "generatedFrom": "fixture", "configs": entries})

    def invoke(self, tool, *args, stdin=None, error=None, scripts=SCRIPTS):
        proc = subprocess.run([sys.executable, "-B", scripts / (tool + ".py"), *args],
                              cwd=self.work, input=stdin, text=True, capture_output=True)
        self.assertEqual(proc.stderr, "")
        self.assertEqual(proc.returncode, int(error is not None), proc.stdout[:500])
        result = json.loads(proc.stdout)
        self.assertEqual(result["command"], tool)
        if error:
            self.assertEqual(set(result), {"command", "error"})
            self.assertEqual(result["error"]["code"], error)
            for field in ("message", "remedy"):
                self.assertIsInstance(result["error"][field], str)
                self.assertTrue(result["error"][field])
            return
        self.assertEqual(result["engine"], "python")
        self.assertNotIn("error", result)
        self.assertEqual(result["row_count"], len(result["rows"]))
        self.assertGreaterEqual(result["total_rows"], result["row_count"])
        self.assertIs(result["truncated"], result["total_rows"] > result["row_count"])
        columns = result["columns"]
        self.assertTrue(columns)
        self.assertEqual(len(set(columns)), len(columns))
        for row in result["rows"]:
            self.assertEqual(len(row), len(columns))
        for name in (("from", "to") if tool == DIFF else ("catalog",)):
            self.assertEqual(set(result[name]), {"schemaVersion", "hudiVersion", "generatedFrom"})
        result["rows"] = [dict(zip(columns, row)) for row in result["rows"]]
        return result

    def lookup(self, *keys, catalog=None, engine=None):
        mode = "--key" if len(keys) == 1 else "--compare"
        args = ["--catalog", catalog] if catalog else []
        if engine:
            args.extend(["--engine", engine])
        return self.invoke(LOOKUP, mode, *keys, *args)["rows"]

    def diff(self, left, right, **kwargs):
        return self.invoke(DIFF, "--from", left, "--to", right, **kwargs)

    def test_engine_defaults_and_read_context(self):
        for engine, expected in (("spark", "true"), ("flink", "false"), ("java", "false")):
            row, = self.lookup("hoodie.metadata.index.column.stats.enable", engine=engine)
            self.assertEqual(row["effectiveDefault"], {"kind": "engine", "value": expected})
            self.assertEqual(row["defaultValue"], "false")
            self.assertTrue(row["engineDefaultsResolvedFrom"]["file"])
            self.assertEqual(row["sinceVersion"], "0.11.0")
        count, marker = self.lookup("hoodie.compact.inline.max.delta.commits", "hoodie.write.markers.type")
        self.assertIn("needCompact", [site["method"] for site in count["readSites"]])
        self.assertTrue(any("NUM_COMMITS" in gate["condition"] for gate in count["gatingConditions"]))
        self.assertIn("hoodie.compact.inline.trigger.strategy", [c["key"] for c in count["coConfigs"]])
        defaults = marker["effectiveDefault"]
        self.assertEqual(defaults["spark"]["kind"], "conditional")
        self.assertEqual(defaults["spark"]["value"]["whenTrue"], "TIMELINE_SERVER_BASED")
        self.assertEqual(defaults["spark"]["value"]["whenFalse"], "DIRECT")
        self.assertEqual(defaults["flink"]["value"], "DIRECT")

    def test_aliases_and_order(self):
        alias, primary = self.lookup("hoodie.cleaner.policy", POLICY)
        self.assertEqual([alias["requestedKey"], primary["requestedKey"]], ["hoodie.cleaner.policy", POLICY])
        self.assertEqual(alias["key"], primary["key"])
        self.assertIn("KEEP_LATEST_COMMITS", alias["validValues"])
        self.assertTrue(primary["hasInferFunction"])
        legacy = "hoodie.table.precombine.field"
        exact, = self.lookup(legacy)
        self.assertEqual(exact["key"], legacy)
        self.invoke(LOOKUP, "--key", "hoodie.table.ro.file.format", error="AMBIGUOUS_ALIAS")
        self.invoke(LOOKUP, "--compare", POLICY, "hoodie.typo", error="UNKNOWN_KEY")
        self.invoke(LOOKUP, "--engine", "flink", "--key", "write.tasks", error="OUT_OF_SCOPE")

    def test_valid_values_and_expressions(self):
        base, executor = self.lookup("hoodie.base.file.format", "hoodie.write.executor.type")
        self.assertNotIn("HOODIE_LOG", base["validValues"])
        self.assertIn("BOUNDED_IN_MEMORY", executor["validValues"])
        table, op = self.lookup("hoodie.datasource.write.table.type", "hoodie.datasource.write.operation")
        self.assertEqual(table["validValues"], ["COPY_ON_WRITE", "MERGE_ON_READ"])
        self.assertEqual(table["effectiveDefault"]["value"], "COPY_ON_WRITE")
        self.assertEqual(op["effectiveDefault"]["value"], "upsert")
        self.assertIn("bulk_insert", op["validValues"])
        self.assertTrue(all(v.islower() for v in op["validValues"]))
        version, seconds = self.lookup("hoodie.write.table.version", "hoodie.compact.inline.max.delta.seconds")
        self.assertEqual(version["validValues"], ["6", "8", "9", "10"])
        self.assertEqual(version["defaultValue"], "10")
        self.assertEqual(seconds["effectiveDefault"]["kind"], "expression")

    def test_older_catalog(self):
        path = self.catalog("1.0.0", [{"key": "hoodie.example", "hasDefaultValue": False, "hasInferFunction": True},
                                     {"key": "k", "validValues": ["COW_TABLE_TYPE_OPT_VAL"]}], schema=2)
        inferred, legacy = self.lookup("hoodie.example", "k", catalog=path)
        self.assertEqual(inferred["effectiveDefault"], {"kind": "inferred"})
        self.assertIsNone(inferred["noExternalConsumer"])
        self.assertEqual(legacy["validValues"], [])
        self.assertTrue(legacy["parseWarnings"])
        data = self.invoke(REVIEW, "--catalog", path, "--writer-props", "-", stdin='{"hoodie.example":1}')
        self.assertEqual(data["rows"], [])

    def test_search(self):
        path = self.catalog("1.1.0", [{"key": "a.b", "documentation": "A term in the documentation."},
                                      {"key": "b.term"}, {"key": "c", "alternatives": ["old.term"]}])
        data = self.invoke(LOOKUP, "--catalog", path, "--search", "TeRm", "--limit", "2")
        self.assertEqual([r["key"] for r in data["rows"]], ["b.term", "c"])
        self.assertEqual(data["total_rows"], 3)
        self.assertTrue(data["truncated"])
        exact = self.invoke(LOOKUP, "--catalog", path, "--search", "OLD.TERM", "--limit", "1")
        self.assertEqual(exact["rows"][0]["key"], "c")
        self.assertEqual(self.invoke(LOOKUP, "--catalog", path, "--search", "missing")["rows"], [])

    def test_rename_and_default_changes(self):
        left = self.catalog("1.0.0", [{"key": "old", "defaultValue": "1"}, {"key": "gone"},
                                      {"key": "x", "engineDefaults": {"spark": "a"}}, {"key": "same"}])
        right = self.catalog("1.1.0", [{"key": "new", "alternatives": ["old"], "defaultValue": "2"},
                                       {"key": "added"}, {"key": "x", "engineDefaults": {"spark": "b"}},
                                       {"key": "same", "documentation": "new docs"}])
        rows = self.diff(left, right)["rows"]
        self.assertEqual([(r["change"], r["oldKey"], r["newKey"]) for r in rows], [
            ("removed", "gone", None), ("added", None, "added"), ("renamed", "old", "new"),
            ("default_changed", "old", "new"), ("default_changed", "x", "x")])
        self.assertEqual(rows[-1]["newDefault"]["effective"]["spark"]["value"], "b")
        reverse = self.diff(right, left)["rows"]
        self.assertIn(("renamed", "new", "old"), [(r["change"], r["oldKey"], r["newKey"]) for r in reverse])
        self.assertEqual(self.diff(left, left)["rows"], [])

    def test_ambiguous_renames(self):
        left = self.catalog("1.0.0", [{"key": "a"}, {"key": "b"}])
        for entries, expected in [
                ([{"key": "c", "alternatives": ["a", "b"]}], ["removed", "removed", "added"]),
                ([{"key": k, "alternatives": ["a"]} for k in ("b", "c")], ["removed", "added"])]:
            rows = self.diff(left, self.catalog("1.1.0", entries))["rows"]
            self.assertCountEqual([r["change"] for r in rows], expected)

    def test_unresolved_defaults_do_not_hide_known_changes(self):
        expr = {"resolved": False, "expression": "runtime()"}
        partial = {"condition": "enabled()", "whenTrue": "x", "whenFalse": None}
        nested = dict(partial, whenFalse=expr)
        fixed = {"spark": "s", "flink": "f", "java": "j"}
        computed = {"defaultValue": "f()", "defaultValueIsLiteral": False}
        entries = {
            "computed": computed,
            "overridden": dict(computed, engineDefaults=fixed),
            "dynamic": {"conditionalEngineDefaults": {"spark": expr, "java": partial},
                        "engineDefaults": {"flink": "a"}},
            "missing": {"engineDefaults": {"spark": "s"}},
            "same": {"defaultValue": "a"},
            "fixed": {"engineDefaults": fixed},
        }

        def snapshot(version):
            return self.catalog(version, [dict(entry, key=key) for key, entry in entries.items()])

        left = snapshot("1.0.0")
        dynamic, missing = self.lookup("dynamic", "missing", catalog=left)
        for value in (dynamic["effectiveDefault"]["spark"], dynamic["effectiveDefault"]["java"],
                      missing["effectiveDefault"]["java"]):
            self.assertEqual(value["kind"], "unresolved")
        unchanged = self.diff(left, left)
        self.assertEqual(unchanged["unresolved_defaults"], ["computed", "dynamic", "missing", "overridden"])
        self.assertEqual(unchanged["rows"], [])
        entries["overridden"]["defaultValue"] = "g()"
        entries["dynamic"]["engineDefaults"]["flink"] = "b"
        entries["missing"]["engineDefaults"]["java"] = "now-known"
        entries["same"].update(engineDefaults={"spark": "a"}, conditionalEngineDefaults={"flink": nested})
        right = snapshot("1.1.0")
        entry, = self.lookup("same", catalog=right, engine="flink")
        self.assertEqual(entry["effectiveDefault"]["kind"], "unresolved")
        for start, end in ((left, right), (right, left)):
            result = self.diff(start, end)
            self.assertEqual(result["unresolved_defaults"], [*unchanged["unresolved_defaults"], "same"])
            self.assertEqual([(r["change"], r["newKey"]) for r in result["rows"]], [("default_changed", "dynamic")])

    def generate(self, pom, *args, error=False):
        (self.work / "pom.xml").write_text(pom, encoding="utf-8")
        proc = subprocess.run([sys.executable, GENERATOR, "--repo-root", ".", *args],
                              cwd=self.work, capture_output=True, text=True)
        self.assertEqual(proc.returncode, 2 if error else 0, proc.stderr)

    def test_generate_enum_values(self):
        src = self.work / "src/main"
        src.mkdir(parents=True)
        (src / "WriteOperationType.java").write_text(
            'enum WriteOperationType { INSERT("insert"), UPSERT("merge_rows"); }')
        (src / "HoodieTableType.java").write_text("enum HoodieTableType { COPY_ON_WRITE, MERGE_ON_READ }")
        (src / "Rules.java").write_text("""
enum Other { UNUSED }
@EnumDescription("Partition rules")
enum /* documented */ PartitionBucketIndexRule { REGEX("regex"); public final String name; }
class Rules {
  public static final ConfigProperty<String> RULE = ConfigProperty.key("hoodie.rule")
      .defaultValue(PartitionBucketIndexRule.REGEX.name).withDocumentation(PartitionBucketIndexRule.class);
}
""")
        (src / "Options.scala").write_text("""
object Options {
  val COW = HoodieTableType.COPY_ON_WRITE.name
  val MOR = HoodieTableType.MERGE_ON_READ.name
  val TYPE = ConfigProperty.key("hoodie.shape").defaultValue(COW).withValidValues(COW, MOR)
  val OP = ConfigProperty.key("hoodie.op").defaultValue(WriteOperationType.UPSERT.value)
    .withValidValues(WriteOperationType.INSERT.value, WriteOperationType.UPSERT.value())
}
""")
        self.generate("<version>1.2.3</version>", "--out-dir", ".")
        shape, op = self.lookup("hoodie.shape", "hoodie.op", catalog="config-catalog.json")
        self.assertEqual(shape["validValues"], ["COPY_ON_WRITE", "MERGE_ON_READ"])
        self.assertEqual(op["validValues"], ["insert", "merge_rows"])
        self.assertEqual(op["defaultValue"], "merge_rows")
        rule, = self.lookup("hoodie.rule", catalog="config-catalog.json")
        self.assertEqual(rule["documentation"], "Partition rules")
        self.assertEqual(rule["effectiveDefault"], {"kind": "declared", "value": "regex"})

    def test_generate_and_compare_archived_releases(self):
        skill = self.work / SKILL.relative_to(OPERATOR.parent)
        scripts = shutil.copytree(SCRIPTS, skill / "scripts")
        src = self.work / "module/src/main/java"
        src.mkdir(parents=True)
        (src / "ExampleConfig.java").write_text("""
class ExampleConfig {
  public static final ConfigProperty<Integer> VERSION = ConfigProperty.key("hoodie.write.table.version")
      .defaultValue(HoodieTableVersion.current().versionCode())
      .withValidValues(String.valueOf(HoodieTableVersion.SIX.versionCode()),
                       String.valueOf(HoodieTableVersion.NINE.versionCode()));
  public static final ConfigProperty<String> UNKNOWN = ConfigProperty.key(prefix() + ".test").noDefaultValue();
  public static final ConfigProperty<String> PARTIAL = ConfigProperty.key("hoodie.partial")
      .defaultValue("a").withValidValues("a", dynamicOption());
}
""")
        pom = "<project><artifactId>hudi</artifactId><version>{}</version></project>"
        for release, current in (("1.2.0", "NINE"), ("1.3.0", "TEN")):
            (src / "HoodieTableVersion.java").write_text(
                "enum HoodieTableVersion { SIX(6), NINE(9), TEN(10);\n"
                f"  public static HoodieTableVersion current() {{ return {current}; }}\n}}")
            self.generate(pom.format(release), "--archive-release")
        self.assertFalse((skill / "config-catalog.json").exists())
        result = self.invoke(LOOKUP, "--catalog", "1.2.0", "--compare", "hoodie.write.table.version",
                             "hoodie.partial", scripts=scripts)
        version, partial = result["rows"]
        self.assertTrue(result["warnings"])
        self.assertEqual(version["validValues"], ["6", "9"])
        self.assertEqual(partial["defaultValue"], "a")
        self.assertEqual(partial["validValues"], [])
        self.assertTrue(any("valid values" in warning for warning in partial["parseWarnings"]))
        comparison = self.diff("1.2.0", "1.3.0", scripts=scripts)
        self.assertTrue(comparison["warnings"])
        diff, = comparison["rows"]
        self.assertEqual(diff["change"], "default_changed")
        self.assertEqual(diff["oldDefault"]["effective"]["value"], "9")
        self.assertEqual(diff["newDefault"]["effective"]["value"], "10")
        self.generate(pom.format("1.3.0-SNAPSHOT"), "--archive-release", error=True)
        self.diff("1.2.0", "0.0.1", scripts=scripts, error="INPUT_ERROR")
        (skill / "catalogs/1.2.0").rename(skill / "catalogs/0.0.1")
        self.diff("0.0.1", "1.3.0", scripts=scripts, error="VERSION_MISMATCH")

    def test_review_evidence_and_redaction(self):
        props = {"hoodie.typo": "secret", "hoodie.archivelog.folder": "secret", "write.tasks": 8,
                 "hoodie.datasource.read.incr.skip_cluster": True, "hoodie.table.ro.file.format": "secret"}
        data = self.invoke(REVIEW, "--engine", "flink", "--writer-props", "-", stdin=json.dumps(props))
        self.assertNotIn("secret", json.dumps(data))
        self.assertEqual({r["code"] for r in data["rows"]},
                         {"UNKNOWN_KEY", "DEPRECATED", "NO_CONSUMER_FOUND", "OUT_OF_SCOPE", "AMBIGUOUS_ALIAS"})

    def test_review_without_engine(self):
        props = {INDEX: "GLOBAL_RECORD_LEVEL_INDEX", "hoodie.metadata.enable": False}
        result = self.invoke(REVIEW, "--writer-props", "-", stdin=json.dumps(props))
        self.assertEqual(result["rows"], [])
        warning, = result["warnings"]
        self.assertIn("--engine", warning)
        rows, warnings = review(BUNDLED, {"spark.sql.caseSensitive": "true"}, {}, None)
        self.assertEqual(rows[0][0], "OUT_OF_SCOPE")
        self.assertIn("--engine", warnings[0])

        name, fmt = "hoodie.table.name", "hoodie.table.base.file.format"
        writer = self.write("writer.json", {name: "ORDERS", fmt: "ORC", "hoodie.compact.inline": True,
                                            "hoodie.compact.schedule.inline": True})
        table = self.write("table.json", {name: "orders", fmt: "PARQUET", VERSION: 10})
        data = self.invoke(REVIEW, "--writer-props", writer, "--table-config", table)
        self.assertIsNone(data["writer_engine"])
        self.assertEqual([(r["code"], r["key"]) for r in data["rows"]], [("CONTRADICTION", "hoodie.compact.inline")])
        self.assertIn("--engine", data["warnings"][0])

    def test_warnings_preserve_independent_findings(self):
        table = self.write("table.json", {VERSION: 99})
        props = {RETAIN: 45, MAX: 40, "hoodie.compact.inline": True, "hoodie.compact.schedule.inline": True}
        result = self.invoke(REVIEW, "--engine", "flink", "--table-config", table,
                             "--writer-props", "-", stdin=json.dumps(props))
        self.assertEqual(len(result["warnings"]), 2)
        self.assertIn(VERSION, result["warnings"][0])
        self.assertIn("Flink SQL", result["warnings"][1])
        self.assertCountEqual([(r["code"], r["key"]) for r in result["rows"]],
                              [("CONTRADICTION", "hoodie.compact.inline"), ("CONTRADICTION", MIN)])

    def test_unsupported_table_version(self):
        streaming = "hoodie.metadata.streaming.write.enabled"
        table_type = "hoodie.datasource.write.table.type"
        payload = "hoodie.compaction.payload.class"
        props = {table_type: "COPY_ON_WRITE", "hoodie.unknown": True, "hoodie.metadata.enable": True,
                 streaming: True, RECORD: "id", MERGE: "COMMIT_TIME_ORDERING",
                 STRATEGY: "custom", payload: "incoming"}
        writer = self.write("writer.json", props)
        for value in (7, "99", "invalid-private-value"):
            table = {VERSION: value, TYPE: "MERGE_ON_READ", "hoodie.record.merge.mode": "EVENT_TIME_ORDERING",
                     payload: "existing"}
            result = self.invoke(REVIEW, "--engine", "spark", "--writer-props", writer,
                                 "--table-config", "-", stdin=json.dumps(table))
            warning, = result["warnings"]
            self.assertIn(VERSION, warning)
            self.assertIn("Skipped version-dependent checks", warning)
            self.assertNotIn("invalid-private-value", json.dumps(result))
            codes = {(r["code"], r["key"]) for r in result["rows"] if r["code"] != "NO_CONSUMER_FOUND"}
            self.assertEqual(codes, {("UNKNOWN_KEY", "hoodie.unknown"), ("CONTRADICTION", table_type),
                                     ("DEPRECATED", payload)})

    def test_table_version_warnings(self):
        for v in (6, "8", 9, "10"):
            self.assertEqual(review(BUNDLED, {}, {VERSION: v}, "spark")[1], [])
        self.assertEqual(review(BUNDLED, {"hoodie.write.table.version": "99"}, {}, "spark")[1], [])
        data = self.invoke(REVIEW, "--table-config", "-", stdin='{"hoodie.table.partition.fields":"id,ts"}')
        self.assertEqual((data["rows"], data["warnings"]), ([], []))
        target = {"key": "hoodie.write.table.version", "validValues": ["9"]}
        path = self.catalog("1.2.0", [SKIPPED, {"key": VERSION}, target])
        for version, count in ((6, 1), (99, 2)):
            result = self.invoke(REVIEW, "--catalog", path, "--table-config", "-", stdin=json.dumps({VERSION: version}))
            self.assertEqual(len(result["warnings"]), count)
            self.assertIn("skipped", result["warnings"][0])
            self.assertEqual(result["rows"], [])

    def test_flink_service_defaults_are_scoped_to_review_and_release(self):
        configs = [{"key": MIN, "defaultValue": "20"}, {"key": MAX, "defaultValue": "30"},
                   {"key": POLICY, "defaultValue": "KEEP_LATEST_COMMITS"}]
        for version, expected in (("1.2.0", ["CONTRADICTION"]), ("2.0.0", [])):
            path = self.catalog(version, configs)
            result = self.invoke(REVIEW, "--catalog", path, "--engine", "flink",
                                 "--writer-props", "-", stdin=json.dumps({MAX: 30}))
            self.assertEqual([r["code"] for r in result["rows"]], expected)
            row, = self.lookup(MIN, catalog=path, engine="flink")
            self.assertEqual(row["effectiveDefault"]["value"], "20")

    def test_argument_errors(self):
        for tool, args in ((LOOKUP, []), (LOOKUP, ["--key", " "]), (LOOKUP, ["--key", "a", "--search", "b"]),
                           (LOOKUP, ["--search", "x", "--limit", "0"]), (REVIEW, []),
                           (REVIEW, ["--writer-props", "-", "--table-config", "-"]), (DIFF, ["--from", "x"])):
            with self.subTest(args=args):
                self.invoke(tool, *args, error="INVALID_ARGUMENT")
        self.invoke(REVIEW, "--writer-props", "absent.json", error="INPUT_ERROR")

    def test_invalid_input(self):
        for data in ('{"a":1,"a":2}', '{"a":NaN}', '{"k":-1e309}'):
            self.invoke(REVIEW, "--writer-props", "-", stdin=data, error="INVALID_JSON")
        for data in ('{"x":[]}', '{"spark.sql.caseSensitive":"invalid"}'):
            self.invoke(REVIEW, "--engine", "spark", "--writer-props", "-", stdin=data, error="INVALID_PROPERTIES")
        for entries in ([{"key": "a"}, {"key": None}], [SKIPPED],
                        [{"key": "a"}, {"key": None, "parseWarnings": ["bad"]}]):
            self.invoke(LOOKUP, "--key", "a", "--catalog", self.catalog("bad", entries), error="INVALID_CATALOG")
        path = self.catalog("2.0.0", [{"key": "a"}, {"key": "a"}])
        self.diff(path, path, error="INVALID_CATALOG")
        self.invoke(LOOKUP, "--key", "x", "--catalog", self.write("bad.json", {}), error="INVALID_CATALOG")
        for field, value in [("builderSteps", 1), ("noExternalConsumer", "false"),
                             ("defaultValue", ["x"]), ("engineDefaults", {"spark": ["x"]}),
                             ("conditionalEngineDefaults", {"spark": "x"}),
                             ("enumDocumentation", {"values": [{"value": []}]})]:
            with self.subTest(field=field):
                path = self.catalog("1.0.0", [{"key": "k", field: value}])
                self.invoke(LOOKUP, "--catalog", path, "--key", "k", error="INVALID_CATALOG")
        path = self.work / "infinite.json"
        path.write_text('{"schemaVersion":3,"hudiVersion":"1.0.0","configs":[{"key":"k","defaultValue":1e309}]}')
        self.invoke(LOOKUP, "--catalog", path, "--key", "k", error="INVALID_JSON")

    def test_feature_catalog(self):
        path = OPERATOR / "knowledge-base/lists/feature-catalog.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(data["schemaVersion"], 1)
        self.assertEqual(data["format"], "hudi")
        self.assertEqual(data["appliesTo"]["hudiVersion"], BUNDLED.source["hudiVersion"])
        self.assertEqual(date.fromisoformat(data["lastVerified"]).isoformat(), data["lastVerified"])
        entries = data["entries"]
        self.assertTrue(entries)
        self.assertEqual(len(entries), len({item["id"] for item in entries}))
        for entry in entries:
            self.assertRegex(entry["id"], r"^[a-z0-9]+(-[a-z0-9]+)*$")
            self.assertTrue(entry.get("source") or entry.get("verified") is False)
            self.assertEqual(entry["sinceVersion"], BUNDLED.entries[entry["config"]]["sinceVersion"])
            for key in ("benefit", "prerequisites", "cost"):
                self.assertTrue(entry[key])


# The optional Spark runner reuses these inputs with Hudi's JVM validators.
def spark_cases(sensitive):
    fields = "hoodie.table.partition.fields"
    flag = "hoodie.datasource.write.hive_style_partitioning"
    simple = "org.apache.hudi.keygen.SimpleKeyGenerator"
    cases = [
        (ORDERING, "updated_at", {"hoodie.table.ordering.fields": "ts"}, True),
        (ORDERING, "ts", {"hoodie.table.ordering.fields": "ts"}, False),
        (MERGE, "EVENT_TIME_ORDERING", {"hoodie.record.merge.mode": "COMMIT_TIME_ORDERING"}, True),
        (RECORD, "other", {"hoodie.table.recordkey.fields": "id"}, True),
        (RECORD, "id", {}, True),
        ("hoodie.table.base.file.format", "ORC", {"hoodie.table.base.file.format": "PARQUET"}, False),
        ("hoodie.database.name", "prod", {"hoodie.database.name": ""}, False),
        (KEYGEN, simple, {KEYGEN_TYPE: "SIMPLE"}, False),
        (KEYGEN, "org.apache.hudi.keygen.ComplexKeyGenerator", {KEYGEN_TYPE: "SIMPLE"}, True),
        (KEYGEN, simple, {KEYGEN_TYPE: "NON_PARTITION"}, True),
        (PARTITION, "ds", {KEYGEN_TYPE: "NON_PARTITION", fields: ""}, False),
        (PARTITION, "ds:simple", {KEYGEN_TYPE: "SIMPLE", fields: "ds"}, True),
        (PARTITION, "ds", {KEYGEN_TYPE: "SIMPLE", fields: "ds"}, False),
        (PARTITION, "ds:simple", {KEYGEN_TYPE: "CUSTOM", fields: "ds:simple"}, False),
        ("hoodie.table.name", "ORDERS", {}, sensitive),
        (flag, "TRUE", {flag: "true"}, sensitive),
        (RECORD, "ID", {"hoodie.table.recordkey.fields": "id"}, True),
    ]
    for key, value, stored, conflict in cases:
        table = {VERSION: "9", "hoodie.table.name": "orders", TYPE: "COPY_ON_WRITE", **stored}
        writer = {key: value}
        if key == PARTITION:
            writer[RECORD] = table["hoodie.table.recordkey.fields"] = "id"
        yield key, writer, table, conflict


def concurrency_cases():
    occ = "OPTIMISTIC_CONCURRENCY_CONTROL"
    metadata = {**NBCC, INDEX: "SIMPLE", "hoodie.base.path": "/orders/.hoodie/metadata/"}
    return [
        ({MODE: "SINGLE_WRITER", EARLY: "true"}, EARLY),
        ({MODE: occ, EARLY: "true"}, None),
        ({MODE: occ, "hoodie.clean.failed.writes.policy": "EAGER"}, None),
        (NBCC, None), ({**NBCC, TYPE: "COPY_ON_WRITE"}, MODE),
        ({**NBCC, INDEX: "SIMPLE"}, MODE), ({**NBCC, BUCKET: "CONSISTENT_HASHING"}, MODE),
        (metadata, None), ({**metadata, "hoodie.base.path": "/orders/.hoodie/metadata//"}, MODE),
        ({k: v for k, v in NBCC.items() if k != INDEX}, MODE),
    ]


def findings(writer, table=None, engine="spark"):
    rows, _ = review(BUNDLED, writer, table or {}, engine)
    return {(row[0], row[2]) for row in rows}


class TestReview(unittest.TestCase):
    def test_spark_conflicts(self):
        for sensitive in (False, True):
            for key, writer, table, conflict in spark_cases(sensitive):
                with self.subTest(writer=writer, table=table, sensitive=sensitive):
                    props = {**writer, "spark.sql.caseSensitive": str(sensitive).lower()}
                    self.assertEqual(("CONTRADICTION", key) in findings(props, table), conflict)

    def test_concurrency(self):
        for props, key in concurrency_cases():
            with self.subTest(props=props):
                self.assertEqual(findings(props), {("CONTRADICTION", key)} if key else set())
        self.assertIn(("CONTRADICTION", EARLY), findings({EARLY: "true"}))
        metadata = {**NBCC, "hoodie.base.path": "/orders/.hoodie/metadata/", TYPE: "COPY_ON_WRITE"}
        self.assertIn(("CONTRADICTION", MODE), findings(metadata))

    def test_flink_nbcc(self):
        writer = {MODE: NBCC[MODE], TYPE: NBCC[TYPE], RECORD: "id", BUCKET: "SIMPLE"}
        props = {**writer, "index.type": "BUCKET"}
        gap = ("OUT_OF_SCOPE", "index.type")
        for extra in ({}, {INDEX: "BUCKET"}, {"index.type": "FLINK_STATE", INDEX: "BUCKET"}):
            self.assertEqual(findings({**props, **extra}, engine="flink"), {gap})
        for key, value in ((INDEX, "SIMPLE"), (BUCKET, "CONSISTENT_HASHING"), (TYPE, "COPY_ON_WRITE")):
            rows, _ = review(BUNDLED, {**props, key: value}, {}, "flink")
            self.assertEqual([(r[2], r[3]) for r in rows if r[0] == "CONTRADICTION"], [(MODE, key)])
        native = {"table.type": props[TYPE], **{k: v for k, v in props.items() if k != TYPE}}
        for options in (native, {**native, TYPE: "COPY_ON_WRITE"}):
            self.assertEqual(findings(options, engine="flink"), {gap, ("OUT_OF_SCOPE", "table.type")})
        self.assertIn(("CONTRADICTION", MODE), findings(props))
        self.assertIn(("CONTRADICTION", MODE), findings({**writer, "write.tasks": "2"}, engine="flink"))

    def test_nbcc_without_engine(self):
        writer = {MODE: NBCC[MODE], TYPE: NBCC[TYPE]}
        rows, _ = review(BUNDLED, writer, {}, None)
        self.assertEqual([(r[0], r[2], r[3]) for r in rows], [("CONTRADICTION", MODE, INDEX)])
        self.assertEqual(findings({**writer, "index.type": "BUCKET"}, engine=None), {("OUT_OF_SCOPE", "index.type")})
        for defaults in ({"spark": "SIMPLE"}, {"spark": "SIMPLE", "flink": "BUCKET", "java": "SIMPLE"}):
            catalog = Catalog({"schemaVersion": 3, "hudiVersion": "1.0.0", "configs": [
                {"key": MODE}, {"key": TYPE}, {"key": INDEX, "engineDefaults": defaults}]})
            self.assertEqual(review(catalog, writer, {}, None)[0], [])

    def test_spark_legacy_and_merge_keys(self):
        table = {VERSION: "9", "hoodie.record.merge.mode": "EVENT_TIME_ORDERING"}
        self.assertIn(("CONTRADICTION", STRATEGY), findings({STRATEGY: "custom"}, table))
        self.assertEqual(findings({MERGE: "COMMIT_TIME_ORDERING"}, table, "flink"), set())
        self.assertEqual(findings({MERGE: "COMMIT_TIME_ORDERING", STRATEGY: "id"}, {**table, VERSION: "8"}), set())
        self.assertEqual(findings({RECORD: "id"}), set())
        self.assertEqual(findings({RECORD: ""}, table), set())
        self.assertEqual(findings({ORDERING: "ts", MERGE: "EVENT_TIME_ORDERING"},
                                  {**table, "hoodie.table.ordering.fields": "ts"}), set())

    def test_spark_resolver_and_overrides(self):
        db = "hoodie.database.name"
        self.assertIn(("CONTRADICTION", db), findings({db: "prod"}, {db: "other"}))
        for stored in ("ts", "created", "TS"):
            rows = findings({ORDERING: "ts"}, {"hoodie.table.precombine.field": stored})
            self.assertEqual(("CONTRADICTION", ORDERING) in rows, stored != "ts")
        table = {VERSION: "9", "hoodie.record.merge.mode": "EVENT_TIME_ORDERING"}
        payload = "hoodie.datasource.write.payload.class"
        expression = "org.apache.spark.sql.hudi.command.payload.ExpressionPayload"
        self.assertNotIn(("CONTRADICTION", MERGE), findings({payload: expression, MERGE: "CUSTOM"}, table))
        table["hoodie.table.legacy.payload.class"] = "registered"
        self.assertNotIn(("CONTRADICTION", payload), findings({payload: "custom"}, table))
        table["hoodie.record.merge.mode"] = "CUSTOM"
        self.assertIn(("CONTRADICTION", payload), findings({payload: "custom"}, table))

    def test_table_conflicts_by_engine(self):
        name, fmt = "hoodie.table.name", "hoodie.table.base.file.format"
        table = {name: "orders", fmt: "PARQUET", "hoodie.table.recordkey.fields": "id", VERSION: "10"}
        writer = {name: "ORDERS", fmt: "ORC", RECORD: "other"}
        for engine in (None, "flink", "java"):
            self.assertEqual(findings(writer, table, engine), set())
        self.assertEqual(findings(writer, table), {("CONTRADICTION", RECORD)})
        self.assertEqual(findings({**writer, "spark.sql.caseSensitive": "true"}, table),
                         {("CONTRADICTION", name), ("CONTRADICTION", RECORD)})

    def test_meta_fields_mode(self):
        mode, populate = "hoodie.meta.fields.mode", "hoodie.populate.meta.fields"
        for stored, value, conflict in [
                ({}, "NONE", True), ({}, "ALL", False), ({populate: "true"}, " all ", False),
                ({populate: "false"}, "NONE", False), ({populate: "false"}, "COMMIT_TIME_ONLY", True),
                ({populate: "false", mode: "ALL"}, "ALL", False), ({populate: "true", mode: "NONE"}, "ALL", True),
                ({VERSION: "6", populate: "false"}, "FILE_NAME_ONLY", True)]:
            with self.subTest(stored=stored, value=value):
                rows = findings({mode: value}, {VERSION: "10", **stored})
                self.assertEqual(("CONTRADICTION", mode) in rows, conflict)
        for engine in (None, "flink", "java"):
            self.assertIn(("CONTRADICTION", mode), findings({mode: "ALL"}, {populate: "false"}, engine))
            self.assertEqual(findings({mode: " all "}, {mode: "ALL"}, engine), set())
            self.assertIn(("CONTRADICTION", mode), findings({mode: "ALL"}, {mode: "NONE"}, engine))
            self.assertIn(("CONTRADICTION", populate), findings({populate: "false"}, {populate: "true"}, engine))
        # Spark can inherit the stored mode before resolving a legacy writer flag.
        self.assertNotIn(("CONTRADICTION", populate), findings({populate: "false"}, {mode: "ALL"}, None))
        self.assertNotIn(("CONTRADICTION", mode), findings({mode: "NONE"}))

    def test_generator_class_takes_precedence(self):
        complex_class = "org.apache.hudi.keygen.ComplexKeyGenerator"
        table = {KEYGEN_TYPE: "SIMPLE", "hoodie.table.keygenerator.class": complex_class}
        wrapper = {KEYGEN: "org.apache.spark.sql.hudi.command.SqlKeyGenerator",
                   "hoodie.sql.origin.keygen.class": complex_class}
        for writer in ({KEYGEN: complex_class}, wrapper):
            self.assertFalse(any(code in {"UNKNOWN_KEY", "CONTRADICTION"} for code, _ in findings(writer, table)))
        self.assertNotIn(("CONTRADICTION", KEYGEN), findings({KEYGEN: "other"}, table, "flink"))

    def test_partition_paths(self):
        for kind, stored, requested, conflict in [
                ("COMPLEX", "ds,region", "ds,region:simple", True),
                ("CUSTOM", "ds", "ds:simple", False), ("CUSTOM_AVRO", "ds:simple", "ds:simple", False),
                ("GLOBAL_DELETE_AVRO", "", "ds", False), (None, "ds", "DS", True),
                (None, "id,ts", "id:simple,ts:timestamp", False),
                (None, "id:simple,ts:timestamp", "id:simple,ts:timestamp", False)]:
            table = {"hoodie.table.partition.fields": stored}
            if kind:
                table[KEYGEN_TYPE] = kind
            rows = findings({PARTITION: requested}, table)
            self.assertEqual(("CONTRADICTION", PARTITION) in rows, conflict, (table, requested))

    def test_cleaning_defaults(self):
        conflict, warning = ("CONTRADICTION", MIN), ("RETENTION_WARNING", MIN)
        for props, flink, core in [
                ({MIN: 34}, set(), {conflict}), ({MAX: 30}, {conflict}, set()),
                ({RETAIN: 25}, set(), {warning}), ({HOURS: 48}, {("GATE_OFF", HOURS)}, set())]:
            with self.subTest(props=props):
                self.assertEqual(findings(props, engine="flink"), flink)
                self.assertEqual(findings(props, engine=None), set())
                for engine in ("spark", "java"):
                    self.assertEqual(findings(props, engine=engine), core)
        self.assertEqual(findings({MAX: 15}, engine=None), {conflict})
        self.assertEqual(findings({HOURS: 5, "hoodie.cleaner.policy": "KEEP_LATEST_COMMITS"}), {("GATE_OFF", HOURS)})
        different = {POLICY: "KEEP_LATEST_COMMITS", "hoodie.cleaner.policy": "KEEP_LATEST_BY_HOURS"}
        self.assertTrue(any(code == "CONTRADICTION" for code, _ in findings(different)))
        writer = {"hoodie.datasource.write.table.type": "COPY_ON_WRITE", MIN: 10, MAX: 10, RETAIN: 10,
                  "hoodie.cleaner.commits.retained": 10}
        self.assertEqual(findings(writer, {TYPE: "MERGE_ON_READ"}),
                         {conflict, warning, ("CONTRADICTION", "hoodie.datasource.write.table.type")})

    def test_flink_archival(self):
        # Both writer paths must agree on a finding.
        for props, codes in [
                ({MIN: 50}, ["CONTRADICTION"]), ({MAX: 41}, []), ({MIN: 30}, ["RETENTION_WARNING"]),
                ({MIN: 34, MAX: 32}, ["CONTRADICTION"]), ({MIN: 12, RETAIN: 10}, []),
                ({"hoodie.cleaner.policy": "KEEP_LATEST_BY_HOURS", HOURS: 48}, ["GATE_OFF"]),
                ({"hoodie.cleaner.commits.retained": 25, MIN: 29}, ["RETENTION_WARNING"]),
                ({HOURS: 48, POLICY: "KEEP_LATEST_BY_HOURS"}, []),
                ({RETAIN: 39, MAX: 50}, []), ({RETAIN: 45, MIN: 52, MAX: 55}, []),
                ({RETAIN: 45, MIN: 52, MAX: 52}, ["CONTRADICTION"]), ({RETAIN: 45, MIN: 65}, ["CONTRADICTION"]),
                ({RETAIN: 45, MIN: 40}, ["RETENTION_WARNING"]),
                ({RETAIN: 45, POLICY: "KEEP_LATEST_BY_HOURS"}, ["GATE_OFF"]),
                ({"hoodie.cleaner.commits.retained": 45, MIN: 52}, ["CONTRADICTION"])]:
            with self.subTest(props=props):
                rows, warnings = review(BUNDLED, props, {}, "flink")
                self.assertEqual(([r[0] for r in rows], warnings), (codes, []))

    def test_flink_sql_window_adjustment(self):
        for props in ({RETAIN: 45, MAX: 50}, {RETAIN: 45, MIN: 52}, {RETAIN: 40, MAX: 50}, {RETAIN: 45}):
            for engine in ("flink", None):
                with self.subTest(props=props, engine=engine):
                    rows, warnings = review(BUNDLED, props, {}, engine)
                    self.assertEqual(rows, [])
                    self.assertEqual(len(warnings), 2 if engine is None else 1)
                    warning, = (w for w in warnings if "Flink SQL" in w)
                    for term in (MIN, MAX):
                        self.assertIn(term, warning)
        for engine in ("spark", "java"):
            rows, warnings = review(BUNDLED, {RETAIN: 45, MIN: 52}, {}, engine)
            self.assertEqual(([r[0] for r in rows], warnings), (["CONTRADICTION"], []))

    def test_native_flink_options(self):
        seconds = "hoodie.compact.inline.max.delta.seconds"
        for native, value, props, uncertain in [
                ("compaction.trigger.strategy", "time_elapsed", {seconds: 20}, False),
                ("archive.min_commits", 31, {MAX: 35}, False),
                ("archive.min_commits", 45, {RETAIN: 45}, True),
                ("archive.max_commits", 60, {MIN: 51}, False),
                ("archive.max_commits", 45, {RETAIN: 45, MIN: 52}, True),
                ("archive.max_commits", 55, {RETAIN: 45, MIN: 52}, False),
                ("clean.policy", "KEEP_LATEST_BY_HOURS", {HOURS: 48}, False),
                ("clean.retain_commits", 5, {MIN: 20}, False),
                ("clean.retain_commits", 45, {MIN: 52}, True),
                ("clean.retain_commits", 50, {MIN: 52, RETAIN: 30}, True)]:
            with self.subTest(native=native, value=value, props=props):
                rows, warnings = review(BUNDLED, {native: value, **props}, {}, "flink")
                self.assertEqual([(r[0], r[2]) for r in rows], [("OUT_OF_SCOPE", native)])
                self.assertEqual(bool(warnings), uncertain)
        rows, warnings = review(BUNDLED, {"archive.min_commits": 100, MIN: 52, RETAIN: 45}, {}, "flink")
        self.assertEqual(([r[0] for r in rows], warnings), (["OUT_OF_SCOPE", "CONTRADICTION"], []))

    def test_compaction_gates(self):
        trigger = "hoodie.compact.inline.trigger.strategy"
        commits, seconds = "hoodie.compact.inline.max.delta.commits", "hoodie.compact.inline.max.delta.seconds"
        self.assertEqual(findings({commits: 20, trigger: "TIME_ELAPSED"}), {("GATE_OFF", commits)})
        self.assertEqual(findings({commits: 20, trigger: "NUM_OR_TIME"}), set())
        for props in ({}, {"write.tasks": 2}, {"compaction.trigger.strategy": "time_elapsed", trigger: "NUM_COMMITS"}):
            self.assertIn(("GATE_OFF", seconds), findings({seconds: 20, **props}, engine="flink"))

    def test_spark_global_record_index_gate(self):
        writer = {INDEX: "GLOBAL_RECORD_LEVEL_INDEX"}
        enabled = "hoodie.metadata.global.record.level.index.enable"
        legacy = "hoodie.metadata.record.index.enable"
        metadata = "hoodie.metadata.enable"
        for extra, gate in [
                ({}, enabled), ({enabled: "false"}, enabled), ({INDEX: "RECORD_INDEX"}, enabled),
                ({enabled: "true", metadata: "false"}, metadata), ({legacy: "true", metadata: "false"}, metadata),
                ({enabled: "true"}, None), ({legacy: "true"}, None), ({enabled: "false", legacy: "true"}, None),
                ({"hoodie.index.class": "custom.Index"}, None),
                ({"_hoodie.spark.sql.merge.into.prepped": "true"}, None)]:
            with self.subTest(extra=extra):
                rows, _ = review(BUNDLED, {**writer, **extra}, {}, "spark")
                self.assertEqual([r[1:4] for r in rows if r[0] == "GATE_OFF"],
                                 [["writer", INDEX, gate]] if gate else [])
        for engine in (None, "flink", "java"):
            self.assertNotIn(("GATE_OFF", INDEX), findings(writer, engine=engine))
        old = Catalog({"schemaVersion": 3, "hudiVersion": "1.0.0", "configs": [
            {"key": INDEX}, {"key": legacy, "defaultValue": "false"}]})
        rows, _ = review(old, {INDEX: "RECORD_INDEX"}, {}, "spark")
        self.assertEqual([r[:4] for r in rows], [["GATE_OFF", "writer", INDEX, legacy]])

    def test_spark_partitioned_record_index_gate(self):
        writer = {INDEX: "RECORD_LEVEL_INDEX"}
        enabled = "hoodie.metadata.record.level.index.enable"
        metadata = "hoodie.metadata.enable"
        for extra in ({}, {enabled: "false"}, {"hoodie.metadata.global.record.level.index.enable": "true"}):
            rows, warnings = review(BUNDLED, {**writer, **extra}, {}, "spark")
            self.assertEqual(warnings, [])
            row, = rows
            self.assertEqual(row[:4], ["GATE_OFF", "writer", INDEX, enabled])
            self.assertIn("SIMPLE", row[4].split())
        self.assertEqual(findings({**writer, enabled: "true"}), set())
        rows, _ = review(BUNDLED, {**writer, enabled: "true", metadata: "false"}, {}, "spark")
        self.assertEqual([r[:4] for r in rows], [["GATE_OFF", "writer", INDEX, metadata]])
        for engine in (None, "flink", "java"):
            self.assertNotIn(("GATE_OFF", INDEX), findings(writer, engine=engine))

    def test_spark_existing_record_index(self):
        partitions = "hoodie.table.metadata.partitions"
        stored = {partitions: "files, record_index"}
        for kind in ("GLOBAL_RECORD_LEVEL_INDEX", "RECORD_LEVEL_INDEX"):
            writer = {INDEX: kind, "hoodie.metadata.auto.delete.partitions": "false"}
            self.assertNotIn(("GATE_OFF", INDEX), findings(writer, stored))
            self.assertIn(("GATE_OFF", INDEX), findings({**writer, "hoodie.metadata.enable": "false"}, stored))
            self.assertIn(("GATE_OFF", INDEX), findings({INDEX: kind}, stored))
            self.assertIn(("GATE_OFF", INDEX), findings(writer, {partitions + ".inflight": "record_index"}))

    def test_metadata_gates(self):
        streaming = "hoodie.metadata.streaming.write.enabled"
        column, partition = "hoodie.metadata.index.column.stats.enable", "hoodie.metadata.index.partition.stats.enable"
        mode, enabled = "hoodie.metadata.write.concurrency.mode", "hoodie.metadata.enable"
        self.assertIn(("GATE_OFF", partition), findings({partition: "true"}, engine="flink"))
        self.assertNotIn(("GATE_OFF", partition), findings({partition: "true", column: "true"}, engine="flink"))
        for key, writer, table in [
                (streaming, {enabled: "false"}, {VERSION: 9}), (streaming, {}, {VERSION: 6}),
                (streaming, {mode: "OPTIMISTIC_CONCURRENCY_CONTROL"}, {VERSION: 9}),
                (streaming, {mode: NBCC[MODE]}, {VERSION: 9}),
                (column, {}, {"hoodie.table.base.file.format": "LANCE"}),
                (partition, {}, {"hoodie.table.base.file.format": "LANCE"}),
                (partition, {}, {"hoodie.table.partition.fields": ""}), (partition, {}, {KEYGEN_TYPE: "NON_PARTITION"}),
                (partition, {}, {"hoodie.table.keygenerator.class":
                                 "org.apache.hudi.keygen.NonpartitionedKeyGenerator"}),
                (partition, {}, {VERSION: 6, "hoodie.table.partition.fields": "ds"})]:
            with self.subTest(key=key, writer=writer, table=table):
                self.assertIn(("GATE_OFF", key), findings({key: "true", **writer}, table))
        healthy = {VERSION: 9, "hoodie.table.partition.fields": "ds", "hoodie.table.base.file.format": "PARQUET"}
        for key in (column, partition, streaming):
            self.assertNotIn(("GATE_OFF", key), findings({key: "true"}, healthy))
        self.assertNotIn(("GATE_OFF", partition), findings({partition: "true"}))
        self.assertNotIn(("GATE_OFF", streaming), findings({streaming: "true"}, {VERSION: 8}))
        disabled = {streaming: "true", "hoodie.metadata.enable": "false"}
        self.assertIn(("GATE_OFF", streaming), findings(disabled, {VERSION: 99}))


if __name__ == "__main__":
    unittest.main()
