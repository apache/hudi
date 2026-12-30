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

"""Unit tests of the foundation tools: arguments, each error kind, and the logic that needs no
real table (parsing, catalog comparisons with fake catalogs). Every output is contract-checked.
The tools on real tables are tested in integration/."""

import contextlib
import importlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parents[2] / "skills" / "lakehouse-hudi-tools" / "scripts"
sys.path.insert(0, str(SCRIPTS))
sys.path.insert(0, str(HERE.parent / "contract"))

import catalog_client as cc  # noqa: E402
from output_contract import assert_contract, parse_output  # noqa: E402

TOOLS = ["table_detect", "environment_check", "table_desc", "writer_props_read", "schema_show",
         "catalog_lookup", "sync_validate"]


def call(tool, *argv, stdin=None):
    """(output, exit code) of one tool run in this process, contract-checked."""
    module = importlib.import_module(tool)
    out = io.StringIO()
    with contextlib.redirect_stdout(out), mock.patch.object(
            sys, "stdin", types.SimpleNamespace(buffer=io.BytesIO((stdin or "").encode()))):
        code = module.lt.run(tool, module.parser(), module.execute, list(argv))
    parsed = parse_output(out.getvalue())
    assert_contract(parsed, code)
    return parsed, code


def error_code(tool, *argv, **kwargs):
    out, _ = call(tool, *argv, **kwargs)
    return out.get("error", {}).get("code")


def has_hudi():
    try:
        import hudi  # noqa: F401
        return True
    except ImportError:
        return False


class EveryToolTest(unittest.TestCase):

    def test_help_and_bad_arguments(self):
        for tool in TOOLS:
            with self.subTest(tool=tool):
                out, code = call(tool, "--help")
                self.assertEqual((code, out["columns"]), (0, ["usage"]))
                self.assertEqual(error_code(tool, "--no-such-option"), "INVALID_ARGUMENT")

    def test_missing_hudi_rs_is_capability_not_available(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(sys.modules, {"hudi": None}):
            for tool in ("table_detect", "table_desc", "schema_show", "sync_validate"):
                with self.subTest(tool=tool):
                    self.assertEqual(error_code(tool, "--path", tmp),
                                     "CAPABILITY_NOT_AVAILABLE")


@unittest.skipUnless(has_hudi(), "needs hudi-rs (pip install hudi==0.7.0)")
class TableNotFoundTest(unittest.TestCase):

    def test_an_empty_directory_is_table_not_found(self):
        with tempfile.TemporaryDirectory() as tmp:
            for tool in ("table_detect", "table_desc", "schema_show", "sync_validate"):
                with self.subTest(tool=tool):
                    self.assertEqual(error_code(tool, "--path", tmp), "TABLE_NOT_FOUND")

    def test_iceberg_metadata_is_detected_as_iceberg(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "metadata").mkdir()
            Path(tmp, "metadata", "v1.metadata.json").write_text("{}")
            out, _ = call("table_detect", "--path", tmp)
            row = dict(zip(out["columns"], out["rows"][0]))
            self.assertEqual((row["format"], row["supported"]), ("iceberg", None))


class FakeTimeline:
    def __init__(self, latest):
        self.latest = latest

    def get_latest_commit_timestamp(self):
        return self.latest


class InstantNotFoundTest(unittest.TestCase):

    def test_a_table_without_commits_has_no_schema(self):
        table = mock.Mock()
        table.get_timeline.return_value = FakeTimeline(None)
        table.hudi_options.return_value = {"hoodie.table.name": "t"}
        fake = mock.Mock()
        fake.HudiTable.return_value = table
        with mock.patch.dict(sys.modules, {"hudi": fake}):
            self.assertEqual(error_code("schema_show", "--path", "/t"), "INSTANT_NOT_FOUND")


class WriterPropsTest(unittest.TestCase):

    def rows(self, text, *argv):
        out, code = call("writer_props_read", "--stdin", *argv, stdin=text)
        self.assertEqual(code, 0, out)
        return out, [dict(zip(out["columns"], r)) for r in out["rows"]]

    def test_properties_file(self):
        out, rows = self.rows("# c\nhoodie.table.name = t\nhoodie.cleaner.commits.retained 10\n"
                              "hoodie.write.lock.zookeeper.password=pw\n"
                              "hoodie.a=one\\\n  two\n")
        self.assertEqual([(r["key"], r["value"], r["line"]) for r in rows], [
            ("hoodie.table.name", "t", 2), ("hoodie.cleaner.commits.retained", "10", 3),
            ("hoodie.write.lock.zookeeper.password", "***", 4), ("hoodie.a", "onetwo", 5)])
        self.assertTrue(rows[2]["redacted"])
        self.assertEqual(rows[0]["source_format"], "properties")

    def test_spark_submit_and_duplicates(self):
        out, rows = self.rows(
            "spark-submit --class X \\\n --conf spark.hadoop.fs.s3a.secret.key=abc \\\n"
            "  --conf \"spark.executor.memory=4g\" --hoodie-conf hoodie.index.type=BUCKET \\\n"
            "  --hoodie-conf\n  hoodie.datasource.write.recordkey.field=id "
            "--hoodie-conf hoodie.index.type=SIMPLE\n")
        self.assertEqual([(r["key"], r["value"], r["scope"], r["line"], r["effective"])
                          for r in rows], [
            ("spark.hadoop.fs.s3a.secret.key", "***", "hadoop", 2, True),
            ("spark.executor.memory", "4g", "spark", 3, True),
            ("hoodie.index.type", "BUCKET", "hudi", 3, False),
            ("hoodie.datasource.write.recordkey.field", "id", "hudi", 4, True),
            ("hoodie.index.type", "SIMPLE", "hudi", 5, True)])
        self.assertIn("hoodie.index.type is set 2 times", out["warnings"][0])

    def test_flink_with_sql_set_and_json(self):
        _, rows = self.rows("CREATE TABLE t (id INT) WITH (\n 'connector' = 'hudi',\n"
                            " 'index.type' = 'BUCKET', 'path'='s3://b/t?sig=1'\n);\n")
        self.assertEqual([(r["key"], r["value"], r["scope"]) for r in rows], [
            ("connector", "hudi", "flink"), ("index.type", "BUCKET", "flink"),
            ("path", "s3://b/t?sig=***", "flink")])
        out, rows = self.rows("SET hoodie.a=1;\nset spark.sql.x = \"y\";\nselect 1;\n")
        self.assertEqual([(r["key"], r["value"]) for r in rows],
                         [("hoodie.a", "1"), ("spark.sql.x", "y")])
        self.assertIn("line(s) not understood", out["warnings"][0])
        _, rows = self.rows('{"hoodie": {"a": 1, "b": true}}')
        self.assertEqual([(r["key"], r["value"], r["line"]) for r in rows],
                         [("hoodie.a", "1", None), ("hoodie.b", "true", None)])

    def test_input_errors(self):
        self.assertEqual(error_code("writer_props_read", "--file", "/no/such/file"),
                         "INVALID_ARGUMENT")
        self.assertEqual(error_code("writer_props_read", "--stdin", "--format", "json",
                                    stdin="[1]"), "INVALID_ARGUMENT")
        self.assertEqual(error_code("writer_props_read", "--stdin", "--format", "spark-submit",
                                    stdin="--conf 'a=b"), "INVALID_ARGUMENT")
        self.assertEqual(error_code("writer_props_read"), "INVALID_ARGUMENT")
        out, _ = call("writer_props_read", "--stdin", stdin="")
        self.assertEqual(out["row_count"], 0)
        with tempfile.NamedTemporaryFile("wb", suffix=".properties") as handle:
            handle.write(b"\xff\xfe\x00bad")
            handle.flush()
            self.assertEqual(error_code("writer_props_read", "--file", handle.name),
                             "INVALID_ARGUMENT")

    def test_unparsed_lines_are_not_echoed(self):
        out, _ = self.rows("SET a=1;\nmy secret line\n", "--format", "sql-set")
        self.assertNotIn("secret line", json.dumps(out))


class WriterPropsFormatsTest(unittest.TestCase):

    rows = WriterPropsTest.rows

    def test_sql_statements_quoted_keys_and_credential_keys(self):
        _, rows = self.rows("SET hoodie.a=1; SET fs.s3a.secret.key=X;\n"
                            "SET `fs.s3a.access.key`=AbCdSecret;\n")
        self.assertEqual([(r["key"], r["value"]) for r in rows], [
            ("hoodie.a", "1"), ("fs.s3a.secret.key", "***"), ("fs.s3a.access.key", "***")])
        _, rows = self.rows("schema.registry.basic.auth.user.info=alice:S3cretPw\n")
        self.assertEqual(rows[0]["value"], "***")

    def test_quoted_values_across_lines_and_conf_inside_properties(self):
        _, rows = self.rows("spark-submit --conf 'spark.a=x\ny' --conf spark.b=2\n")
        self.assertEqual([(r["key"], r["value"]) for r in rows],
                         [("spark.a", "x\ny"), ("spark.b", "2")])
        _, rows = self.rows("hoodie.note=pass --conf or -c to spark\n")
        self.assertEqual([(r["key"], r["source_format"]) for r in rows],
                         [("hoodie.note", "properties")])
        self.assertEqual(error_code("writer_props_read", "--stdin", "--format", "spark-submit",
                                    stdin="spark-submit --conf 'a=1\n"), "INVALID_ARGUMENT")
        out, rows = self.rows("#!/bin/bash\n# Don't change the bucket\nspark-submit \\\n"
                              "  --conf fs.s3a.secret.key=X --conf hoodie.table.name=t app.jar\n")
        self.assertEqual([(r["key"], r["value"], r["line"]) for r in rows],
                         [("fs.s3a.secret.key", "***", 4), ("hoodie.table.name", "t", 4)])
        out, rows = self.rows("# don't touch\nspark.x=-Dx --conf y\nfs.s3a.secret.key=S\n")
        self.assertEqual([(r["key"], r["value"]) for r in rows],
                         [("spark.x", "-Dx --conf y"), ("fs.s3a.secret.key", "***")])
        _, rows = self.rows("spark-submit --conf \\\n  fs.s3a.secret.key=X \\\n"
                            "  --conf a=x#y --conf=b=1#c\n--conf=c=2\n")
        self.assertEqual([(r["key"], r["value"], r["line"]) for r in rows], [
            ("fs.s3a.secret.key", "***", 1), ("a", "x#y", 3), ("b", "1#c", 3), ("c", "2", 4)])
        wpr = importlib.import_module("writer_props_read")
        for text, words in (('""\\\n#x --conf a=1', ["#x", "--conf", "a=1"]),
                            ('--conf ""\\\n a=1', ["--conf", "", "a=1"]),
                            ("spark-submit \\\r\n  --conf \\\r\n  a.b=1",
                             ["spark-submit", "--conf", "a.b=1"]),
                            ("a \\", ["a"])):
            with self.subTest(text=text):
                self.assertEqual([w for _, w in wpr._command_tokens(text)], words)
        _, rows = self.rows("spark-submit --conf $'fs.s3a.secret.key=SEKRET' app.jar\n")
        self.assertNotIn("SEKRET", json.dumps(rows))
        started = time.monotonic()
        self.rows("spark-submit --conf a='open " + "--conf k=v \\\n" * 20000)
        self.rows("spark-submit --conf a=" + "x" * 1000000)
        self.assertLess(time.monotonic() - started, 5)


class WriterPropsSecretsTest(unittest.TestCase):

    rows = WriterPropsTest.rows

    def test_no_secret_is_shown_from_text_that_is_not_plain_properties(self):
        key = "fs.s3a.secret.key"
        texts = [
            'df.write.format("hudi") \\\n  .option("%s", "SEKRET") \\\n  .save(p)\n' % key,
            'x = df.write \\\n  .option("%s","SEKRET")\n' % key,
            '(df.write.format("hudi")\n  .option("%s","SEKRET")\n  .option("a", "b"))\n' % key,
            '  .option(\n    "%s",\n    "SEKRET"\n  )\n' % key,
            '  .options(Map(\n    "a" -> "b",\n    "%s" -> "SEKRET"))\n' % key,
            'opts = {\n  "%s": "SEKRET",\n  "password":\n    "SEKRET"\n}\n' % key,
            'spark.conf.set("%s", "SEKRET")\n' % key,
            "<property>\n<name>%s</name>\n<value>SEKRET</value>\n</property>\n" % key,
            "<configuration><property><name>%s</name><value>SEKRET</value>\n" % key,
            "a=1\n<property>\n<name>%s</name>\n<value>\nSEKRET SEKRET\n</value>\n" % key,
            "run_sync_tool.sh --user hive --pass SEKRET\n",
            "run_sync_tool.sh --user hive \\\n  --pass SEKRET \\\n  --database d\n",
            "run_sync_tool.sh --user hive\n  --pass SEKRET\n  --database d\n",
            "ssl.key=-----BEGIN PRIVATE KEY-----\nSEKRET\nSEKRET==\n-----END PRIVATE KEY-----\n",
            "%s=\\\n  SEKRET\n" % key,
            "a: b\npassword: |\n  SEKRET\n",
            "a: b\npassword: |\n  SEKRET=\n",
            "a: b\npassword: |\n  SEKRET==\n",
            'val m = Map.of("a", "b", "password", "SEKRET")\n',
            '{"a": {"b password": "SEKRET"}, "SEKRET x": 1}',
            'x = o.option("fs.azure.account.key." + a, "SEKRET")\n',
            'x = o.option("%s" , pw or "SEKRET")\n' % key,
            'x = ("%s" -> pw, "SEKRET")\n' % key,
            "- name: DB_PASSWORD\n  value: SEKRET\n",
            'x=["--password", "SEKRET"]\n',
            'x=[{"Name": "DB_PASSWORD", "Value": "SEKRET"}]\n',
            '{"key": "%s", "value": "SEKRET"}' % key,
            '{"a": [{"key": "%s", "value": "SEKRET"}]}' % key,
            '{"password": {"key": "k", "value": "SEKRET"}}',
            '{"dbSecret": {"name": "db", "value": "SEKRET"}}',
            '{"db": {"pwd": {"key": "k", "value": "SEKRET"}}}',
            '{"api": {"key": "SEKRET", "value": "x"}}',
            "hoodie.url=jdbc:postgresql://DOM\\\\u:SEKRET@h/x\n",
        ]
        for text in texts:
            for argv in ((), ("--format", "properties")):
                with self.subTest(text=text, argv=argv):
                    out, _ = self.rows(text, *argv)
                    self.assertNotIn("SEKRET", json.dumps(out))

    def test_lines_that_are_not_settings_are_listed_and_the_rest_is_read(self):
        out, rows = self.rows('hoodie.a=1\ndf.write.format("hudi")\n  .option("x","y")\n'
                              'bare\nhoodie.empty=\nhoodie.b 2\n"hoodie.c": 3\n')
        self.assertEqual([(r["key"], r["value"], r["line"]) for r in rows], [
            ("hoodie.a", "1", 1), ("hoodie.empty", "", 5), ("hoodie.b", "2", 6),
            ("hoodie.c", "3", 7)])
        self.assertEqual(out["warnings"], [
            "3 line(s) not understood as properties and skipped: 2, 3, 4"])
        out, rows = self.rows('{"hoodie.a": 1, "not a key": 2}')
        self.assertEqual([(r["key"], r["value"]) for r in rows], [("hoodie.a", "1")])
        self.assertEqual(out["warnings"], [
            "1 entries skipped: the key is not a configuration name."])

    def test_a_json_key_and_value_pair_is_one_setting(self):
        out, rows = self.rows('{"a": {"key": "fs.s3a.secret.key", "value": "SEKRET"}, '
                              '"b": {"Name": "hoodie.a", "Value": 1}, "c": {"value": 2}}')
        self.assertEqual([(r["key"], r["value"], r["redacted"]) for r in rows], [
            ("fs.s3a.secret.key", "***", True), ("hoodie.a", "1", False), ("c.value", "2", False)])
        self.assertNotIn("warnings", out)

    def test_many_flink_options_are_fast_and_keep_their_lines(self):
        text = "WITH (\n" + "".join("'k%d' = 'v',\n" % i for i in range(60000)) + ")"
        start = time.monotonic()
        entries, _ = importlib.import_module("writer_props_read").parse_flink_with(text)
        self.assertLess(time.monotonic() - start, 3)
        self.assertEqual((entries[0], entries[-1]), (("k0", "v", 2), ("k59999", "v", 60001)))

    def test_ordinary_values_are_shown_as_given(self):
        values = {
            "hoodie.datasource.write.recordkey.field": "id,token,user.token,ts",
            "hoodie.write.schema": '{"fields":[{"name":"token","type":"string"},'
                                   '{"name":"ts","type":"long"}]}',
            "hoodie.deltastreamer.schemaprovider.registry.url": "https://h:8081,https://h2:8081",
            "spark.driver.extraJavaOptions": "-Da=b -XX:+UseG1GC",
            "spark.y": '{"fields":["token","id"]}',
            "spark.z": "'token'",
            "spark.x": '{"url":"https://x.com","email":"a@b.com"}',
        }
        _, rows = self.rows("".join("%s=%s\n" % kv for kv in values.items()))
        self.assertEqual({r["key"]: r["value"] for r in rows}, values)
        self.assertFalse(any(r["redacted"] for r in rows))


class EnvironmentCheckTest(unittest.TestCase):

    def test_probe_and_cache(self):
        with tempfile.TemporaryDirectory() as cache, mock.patch.dict(os.environ, {
                "XDG_CACHE_HOME": cache, "SPARK_HOME": "", "SPARK_REMOTE": "sc://localhost:1",
                "HIVE_METASTORE_URIS": "thrift://localhost:1"}):
            os.environ.pop("SPARK_HOME")
            out, code = call("environment_check")
            rows = {r[0]: r for r in out["rows"]}
            self.assertEqual(rows["spark_home"][1], "not_configured")
            self.assertEqual(rows["spark_connect"][1], "unreachable")
            self.assertEqual(rows["hive_metastore"][1], "unreachable")
            self.assertNotIn("table_storage", rows)
            cached, _ = call("environment_check")
            self.assertIn("From the cache", cached["warnings"][0])
            self.assertEqual(cached["rows"], out["rows"])
            fresh, _ = call("environment_check", "--refresh")
            self.assertNotIn("warnings", fresh)
            self.assertEqual(oct(os.stat(Path(cache, "hudi-lakehouse-skills",
                                              "environment.json")).st_mode & 0o777), "0o600")


class FakeCatalog:
    """A catalog_client catalog over a dict of tables."""

    name = "hms"
    where = "the fake metastore"

    def __init__(self, tables, partitions=None, fail=None):
        self._tables, self._partitions, self.fail = tables, partitions or {}, fail

    def ping(self):
        if self.fail:
            raise cc.unreachable(self.where, ConnectionError("refused"))

    def get_table(self, database, name):
        return self._tables.get("%s.%s" % (database, name))

    def partitions(self, database, name, limit):
        parts = self._partitions.get("%s.%s" % (database, name), [])
        return parts[:limit], len(parts) > limit

    def databases(self):
        return sorted({k.split(".")[0] for k in self._tables})

    def tables(self, database):
        return [k.split(".")[1] for k in self._tables if k.startswith(database + ".")]

    def close(self):
        pass


class EnvironmentCheckSafetyTest(unittest.TestCase):

    def test_metastore_credentials_are_not_shown_and_bad_caches_are_ignored(self):
        env = importlib.import_module("environment_check")
        with tempfile.TemporaryDirectory() as cache, mock.patch.dict(os.environ, {
                "XDG_CACHE_HOME": cache,
                "HIVE_METASTORE_URIS": "thrift://admin:SEKRET@127.0.0.1:1"}):
            folder = Path(cache, "hudi-lakehouse-skills")
            folder.mkdir()
            for bad in ("[1, 2]", '{"key": "x", "checked_at": "soon"}', "{"):
                (folder / "environment.json").write_text(bad)
                out, code = call("environment_check")
                self.assertEqual(code, 0, out)
                self.assertNotIn("SEKRET", json.dumps(out))
            self.assertNotIn("SEKRET", (folder / "environment.json").read_text())
        self.assertIsNone(env.load_cache(Path("/nonexistent"), "k", 10))
        with tempfile.TemporaryDirectory() as folder:
            for stamp in ("NaN", "Infinity", "-Infinity", "1" + "0" * 400):
                path = Path(folder, "c.json")
                path.write_text('{"key": "k", "checked_at": %s, "rows": []}' % stamp)
                with self.subTest(stamp=stamp[:9]):
                    self.assertIsNone(env.load_cache(path, "k", 10))

    def test_a_malformed_address_is_unreachable_and_keeps_the_other_rows(self):
        for host in ("h:99999", "h:port", "[h:1", "a..b:1", "x" * 64 + ":1", "loc\udcff:1", ""):
            with self.subTest(host=host), mock.patch.dict(os.environ, {
                    "SPARK_REMOTE": "sc://" + host}):
                out, code = call("environment_check", "--no-cache", "--metastore-uri",
                                 "thrift://" + host)
                self.assertEqual(code, 0, out)
                status = {r[0]: r[1] for r in out["rows"]}
                self.assertEqual((status["spark_connect"], status["hive_metastore"]),
                                 ("unreachable", "unreachable"))
                self.assertIn("python", status)

    def test_aws_credentials_are_found_without_being_resolved(self):
        env = importlib.import_module("environment_check")
        session = mock.Mock(profile_name="p")
        session._session.full_config = {"profiles": {"p": {"credential_process": "run-me"}}}
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(env.aws_credential_source(session), "profile p")
            session._session.full_config = {"profiles": {}}
            self.assertIsNone(env.aws_credential_source(session))
        session.get_credentials.assert_not_called()


def registration(name, location, columns, keys=(), synced="002", input_format=None):
    return cc.CatalogTable("hms", "db", name, location, "EXTERNAL_TABLE",
                           input_format or "org.apache.hudi.hadoop.HoodieParquetInputFormat",
                           {"last_commit_time_sync": synced}, columns, list(keys))


class FakeStorage:
    def __init__(self, path):
        import pyarrow as pa
        self.partition_fields = ["region"]
        self.commits = ["001", "002", "003"]
        self.latest = "003"
        self.table = mock.Mock()
        self.table.hudi_options.return_value = {"hoodie.table.name": "t",
                                                "hoodie.table.type": "COPY_ON_WRITE",
                                                "hoodie.table.version": "8"}
        self._schema = pa.schema([("_hoodie_commit_time", pa.string()), ("id", pa.int32()),
                                  ("ts", pa.timestamp("us")), ("region", pa.string()),
                                  ("tags", pa.list_(pa.string()))])

    def schema(self):
        return self._schema

    def partitions(self):
        return ["region=eu", "region=us"]


class CatalogToolsTest(unittest.TestCase):

    def setUp(self):
        self.catalog = FakeCatalog(
            {"db.t": registration("t", "s3a://b/t/", [("_hoodie_commit_time", "string"),
                                                      ("id", "int"), ("ts", "bigint"),
                                                      ("tags", "array<string>")],
                                  [("region", "string")])},
            {"db.t": [(["eu"], "s3://b/t/region=eu"), (["old"], "s3://b/t/region=old")]})
        def configured(args, wanted):
            known = {"hms": ("hms", self.catalog, "configured"), "glue": ("glue", None, "none")}
            return [known[name] for name in wanted]
        patcher = mock.patch.object(cc, "configured", configured)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_lookup_by_name_and_by_path(self):
        out, _ = call("catalog_lookup", "--table", "db.t")
        rows = {r[0]: dict(zip(out["columns"], r)) for r in out["rows"]}
        self.assertEqual(rows["glue"]["status"], "not_configured")
        self.assertEqual((rows["hms"]["status"], rows["hms"]["partition_count"],
                          rows["hms"]["query_type"], rows["hms"]["is_hudi"]),
                         ("registered", 2, "snapshot", True))
        out, _ = call("catalog_lookup", "--path", "s3://b/t", "--catalog", "hms")
        self.assertEqual(out["rows"][0][7], True)
        out, _ = call("catalog_lookup", "--path", "s3://b/other", "--catalog", "hms")
        self.assertEqual(out["rows"][0][1], "not_registered")
        self.catalog._tables["db.a"] = registration("a", "s3://[b/t", [])
        out, _ = call("catalog_lookup", "--path", "s3://b/t", "--catalog", "hms")
        self.assertEqual([r[3] for r in out["rows"]], ["t"])
        self.assertEqual(error_code("catalog_lookup", "--path", "s3://[b/t", "--catalog", "hms"),
                         "INVALID_ARGUMENT")
        out, _ = call("catalog_lookup", "--table", "db.t", "--catalog", "hms", "--detail",
                      "columns")
        self.assertEqual([r[4] for r in out["rows"] if r[6]], ["region"])

    def test_lookup_limits_and_errors(self):
        out, _ = call("catalog_lookup", "--table", "db.t", "--catalog", "hms",
                      "--max-partitions", "1")
        self.assertIsNone(out["rows"][0][11])
        self.assertIn("partition_count is left unknown", out["warnings"][0])
        self.assertEqual(error_code("catalog_lookup", "--table", "nodot"), "INVALID_ARGUMENT")
        self.assertEqual(error_code("catalog_lookup", "--table", "db.t", "--path", "/x"),
                         "INVALID_ARGUMENT")
        self.catalog.fail = True
        out, _ = call("catalog_lookup", "--table", "db.t", "--catalog", "hms")
        self.assertEqual(out["rows"][0][1], "unreachable")
        self.catalog.ping = mock.Mock(side_effect=cc.unreachable("it", OSError("password=S3")))
        out, _ = call("catalog_lookup", "--table", "db.t", "--catalog", "hms")
        self.assertEqual(out["rows"][0][-1], "Could not read it: OSError: password=***")

    def test_sync_validate_compares_each_fact(self):
        import sync_validate
        with mock.patch.object(sync_validate, "Storage", FakeStorage):
            out, code = call("sync_validate", "--path", "s3://b/t", "--table", "db.t",
                             "--catalog", "hms")
        self.assertEqual(code, 0, out)
        got = {r[3]: (r[4], r[7]) for r in out["rows"]}
        self.assertEqual(got["location"][0], "MATCH")
        self.assertEqual(got["last_synced_commit"],
                         ("MISMATCH", "1 completed commit(s) after the last sync"))
        self.assertEqual(got["partition_keys"][0], "MATCH")
        self.assertEqual(got["columns"][0], "MATCH")
        self.assertEqual(got["column_types"][0], "MATCH")
        self.assertEqual(got["partitions"],
                         ("MISMATCH", "not registered: region=us; registered without files: "
                                      "region=old"))

    def test_sync_validate_type_and_column_mismatch(self):
        import sync_validate
        self.catalog._tables["db.t"].columns[1] = ("id", "string")
        self.catalog._tables["db.t"].columns.append(("gone", "int"))
        with mock.patch.object(sync_validate, "Storage", FakeStorage):
            out, _ = call("sync_validate", "--path", "s3://b/t", "--table", "db.t",
                          "--catalog", "hms")
        got = {r[3]: (r[4], r[7]) for r in out["rows"]}
        self.assertEqual(got["columns"], ("MISMATCH", "not in the table schema: gone"))
        self.assertEqual(got["column_types"], ("MISMATCH", "id (string vs int)"))

    def test_sync_validate_with_a_malformed_partition_location(self):
        import sync_validate
        self.assertIsNone(sync_validate.relative_partition("s3://[b/t/p=1", "s3://b/t"))
        self.assertEqual(sync_validate.relative_partition("s3a://b/t/p=1", "s3://b/t"), "p=1")

    def test_sync_validate_with_no_registration_or_unreachable(self):
        import sync_validate
        with mock.patch.object(sync_validate, "Storage", FakeStorage):
            self.assertEqual(error_code("sync_validate", "--path", "s3://b/t", "--table",
                                        "db.none", "--catalog", "hms"), "TABLE_NOT_FOUND")
            self.catalog.fail = True
            self.assertEqual(error_code("sync_validate", "--path", "s3://b/t", "--table",
                                        "db.t", "--catalog", "hms"), "CATALOG_NOT_REACHABLE")
            out, _ = call("sync_validate", "--path", "s3://b/t", "--table", "db.t")
            self.assertEqual(out["error"]["code"], "CATALOG_NOT_REACHABLE")

    def test_a_failed_partition_read_keeps_the_other_checks(self):
        import sync_validate
        self.catalog.partitions = mock.Mock(
            side_effect=cc.unreachable("the fake metastore (listing partitions)", OSError("slow")))
        for which in ("all", "hms"):
            with self.subTest(catalog=which), \
                    mock.patch.object(sync_validate, "Storage", FakeStorage):
                out, code = call("sync_validate", "--path", "s3://b/t", "--table", "db.t",
                                 "--catalog", which)
                self.assertEqual(code, 0, out)
                got = {r[3]: (r[4], r[5], r[6], r[7]) for r in out["rows"]}
                self.assertEqual(got["columns"][0], "MATCH")
                self.assertEqual(got["last_synced_commit"][:3], ("MISMATCH", "002", "003"))
                self.assertEqual(got["partitions"], (
                    "UNCHECKED", None, None,
                    "Could not read the fake metastore (listing partitions): OSError: slow"))
        out, _ = call("catalog_lookup", "--table", "db.t", "--catalog", "hms")
        self.assertEqual([(r[1], r[3], r[11]) for r in out["rows"]], [("registered", "t", None)])
        self.assertIn("listing partitions", out["warnings"][0])

    def test_a_catalog_that_refuses_the_lookup_has_not_answered(self):
        import sync_validate
        denied = FakeCatalog({})
        denied.get_table = mock.Mock(side_effect=cc.unreachable("Glue", OSError("denied")))
        argv = ("--path", "s3://b/t", "--table", "db.t")
        with mock.patch.object(sync_validate, "Storage", FakeStorage), \
                mock.patch.object(cc, "configured") as configured:
            configured.return_value = [("glue", denied, "configured")]
            out, _ = call("sync_validate", *argv)
            self.assertEqual(out["error"]["code"], "CATALOG_NOT_REACHABLE")
            self.assertIn("glue not checked: Could not read Glue: OSError: denied",
                          out["error"]["message"])
            configured.return_value.append(("hms", FakeCatalog({}), "configured"))
            out, _ = call("sync_validate", *argv)
            self.assertEqual(out["error"]["code"], "TABLE_NOT_FOUND")
            self.assertIn("the fake metastore has no registration of this table.",
                          out["error"]["message"])
            self.assertIn("glue not checked", out["error"]["message"])

    def test_table_detect_through_a_catalog(self):
        self.assertEqual(error_code("table_detect", "--catalog", "hms", "--table", "db.none"),
                         "TABLE_NOT_FOUND")
        self.assertEqual(error_code("table_detect", "--catalog", "glue", "--table", "db.t"),
                         "CATALOG_NOT_REACHABLE")
        self.assertEqual(error_code("table_detect", "--catalog", "hms"), "INVALID_ARGUMENT")
        self.assertEqual(error_code("table_detect", "--path", "/x", "--catalog", "hms",
                                    "--table", "db.t"), "INVALID_ARGUMENT")
        for location in (None, " ", "s3://b/t\udcff"):
            with self.subTest(location=location):
                self.catalog._tables["db.t"].location = location
                self.assertEqual(error_code("table_detect", "--catalog", "hms", "--table",
                                            "db.t"), "TABLE_NOT_READABLE")


class CatalogFactsTest(unittest.TestCase):

    setUp = CatalogToolsTest.setUp

    def test_names_are_compared_ignoring_case(self):
        sync_validate = importlib.import_module("sync_validate")
        self.catalog._tables["db.t"] = registration(
            "t", "s3://b/t", [("_hoodie_commit_time", "string"), ("id", "int"),
                              ("ts", "bigint"), ("tags", "array<string>")],
            [("region", "string")])
        storage = FakeStorage("s3://b/t")
        storage.partition_fields = ["Region"]
        import pyarrow as pa
        storage._schema = pa.schema([("_hoodie_commit_time", pa.string()), ("ID", pa.int32()),
                                     ("ts", pa.timestamp("us")), ("Region", pa.string()),
                                     ("tags", pa.list_(pa.string()))])
        with mock.patch.object(sync_validate, "Storage", lambda path: storage):
            out, _ = call("sync_validate", "--path", "s3://b/t", "--table", "db.t",
                          "--catalog", "hms")
        status = {r[3]: r[4] for r in out["rows"]}
        for check in ("partition_keys", "columns", "column_types"):
            self.assertEqual(status[check], "MATCH", out["rows"])

    def test_table_detect_finds_a_table_registered_only_as_ro_and_rt(self):
        table_detect = importlib.import_module("table_detect")
        self.catalog._tables = {"db.m_ro": registration("m_ro", "s3://b/m", [])}
        args = table_detect.parser().parse_args(["--catalog", "hms", "--table", "db.m"])
        self.assertEqual(table_detect.resolve(args), ("s3://b/m", "hms:db.m_ro"))


class IcebergCheckTest(unittest.TestCase):

    def test_a_check_that_could_not_run_is_not_an_absent_table(self):
        table_detect = importlib.import_module("table_detect")
        missing = cc.lt.ToolError("TABLE_NOT_FOUND", "m", "r")
        for present, code in ((None, "TABLE_NOT_READABLE"), (False, "TABLE_NOT_FOUND")):
            with self.subTest(present=present), \
                    mock.patch.object(cc.lt, "open_hudi_properties", side_effect=missing), \
                    mock.patch.object(table_detect, "iceberg_metadata_present",
                                      return_value=present):
                self.assertEqual(error_code("table_detect", "--path", "s3a://b/t"), code)

    @unittest.skipUnless(importlib.util.find_spec("pyarrow"), "needs pyarrow")
    def test_hadoop_s3_schemes_are_read_as_s3(self):
        from pyarrow import fs
        table_detect = importlib.import_module("table_detect")
        found = fs.FileInfo("b/t/metadata/v1.metadata.json", fs.FileType.File)
        for path in ("s3a://b/t", "s3n://b/t", "S3A://b/t", "s3://b/t"):
            with self.subTest(path=path), mock.patch.object(fs, "FileSystem") as filesystem:
                filesystem.from_uri.return_value = (mock.Mock(), "b/t")
                filesystem.from_uri.return_value[0].get_file_info.return_value = [found]
                self.assertIs(table_detect.iceberg_metadata_present(path), True)
                filesystem.from_uri.assert_called_once_with("s3://b/t")


class CatalogClientTest(unittest.TestCase):

    def test_same_location(self):
        self.assertTrue(cc.same_location("s3a://b/t/", "s3://b/t"))
        self.assertTrue(cc.same_location("file:/tmp/t", "/tmp/t"))
        self.assertFalse(cc.same_location("s3://b/t", "s3://b/t2"))
        self.assertFalse(cc.same_location(None, "/t"))
        self.assertFalse(cc.same_location("s3://[b/t", "s3://b/t"))

    def test_location_aliases_and_read_optimized_flag(self):
        self.assertTrue(cc.same_location("hdfs://nn:8020/t", "hdfs://nn/t/"))
        self.assertTrue(cc.same_location("abfss://c@a.dfs.core.windows.net/t",
                                         "abfs://c@a.dfs.core.windows.net/t"))
        self.assertFalse(cc.same_location("hdfs://nn:9000/t", "hdfs://nn/t"))
        table = registration("t", "s3://b/t", [])
        self.assertEqual(table.query_type(), "snapshot")
        table.serde_parameters = {"hoodie.query.as.ro.table": "true"}
        self.assertEqual(table.query_type(), "read_optimized")

    @unittest.skipUnless(importlib.util.find_spec("hive_metastore_client"),
                         "needs hive-metastore-client")
    def test_a_stalled_metastore_times_out(self):
        import socket
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        self.addCleanup(listener.close)
        hms = cc.Hms("thrift://127.0.0.1:%d" % listener.getsockname()[1])
        started = time.monotonic()
        with mock.patch.object(cc, "TIMEOUT_SECONDS", 1), \
                self.assertRaises(cc.lt.ToolError) as raised:
            hms.ping()
        self.assertEqual(raised.exception.code, "CATALOG_NOT_REACHABLE")
        self.assertLess(time.monotonic() - started, 10)

    def test_metastore_partition_limit_fits_its_integer(self):
        hms = cc.Hms("thrift://h:1")
        hms._client = mock.Mock()
        hms._client.get_partitions.return_value = []
        self.assertEqual(hms.partitions("db", "t", cc.HMS_MAX_PARTITIONS), ([], False))
        self.assertEqual(hms._client.get_partitions.call_args.args[2],
                         cc.HMS_MAX_PARTITIONS + 1)
        with self.assertRaises(cc.lt.ToolError) as raised:
            hms.partitions("db", "t", cc.HMS_MAX_PARTITIONS + 1)
        self.assertEqual(raised.exception.code, "INVALID_ARGUMENT")

    def test_glue_client_reads_tables_and_pages_partitions(self):
        client = mock.Mock()
        client.get_table.return_value = {"Table": {
            "Name": "t", "DatabaseName": "db", "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "hudi"},
            "StorageDescriptor": {"Location": "s3://b/t", "InputFormat": "x",
                                  "Columns": [{"Name": "id", "Type": "int"}]},
            "PartitionKeys": [{"Name": "p", "Type": "string"}]}}
        client.get_partitions.side_effect = [
            {"Partitions": [{"Values": ["a"], "StorageDescriptor": {"Location": "s3://b/t/p=a"}}],
             "NextToken": "n"},
            {"Partitions": [{"Values": ["b"], "StorageDescriptor": {"Location": "s3://b/t/p=b"}}]}]
        glue = cc.Glue("us-east-1", "123")
        glue._client = client
        table = glue.get_table("db", "t")
        self.assertEqual((table.location, table.is_hudi(), table.partition_keys),
                         ("s3://b/t", True, [("p", "string")]))
        self.assertEqual(client.get_table.call_args.kwargs["CatalogId"], "123")
        parts, more = glue.partitions("db", "t", 10)
        self.assertEqual((parts, more), ([(["a"], "s3://b/t/p=a"), (["b"], "s3://b/t/p=b")],
                                         False))

    def test_glue_not_found_and_denied(self):
        class ClientError(Exception):
            def __init__(self, code):
                super().__init__(code)
                self.response = {"Error": {"Code": code}}
        client = mock.Mock()
        glue = cc.Glue("us-east-1")
        glue._client = client
        client.get_table.side_effect = ClientError("EntityNotFoundException")
        self.assertIsNone(glue.get_table("db", "t"))
        client.get_table.side_effect = ClientError("AccessDeniedException")
        with self.assertRaises(cc.lt.ToolError) as raised:
            glue.get_table("db", "t")
        self.assertEqual(raised.exception.code, "CATALOG_NOT_REACHABLE")

    def test_metastore_uri_is_checked(self):
        with self.assertRaises(cc.lt.ToolError):
            cc.Hms("http://host:9083")
        for uri in ("thrift://h:99999", "thrift://h:port", "thrift://[h:1"):
            with self.subTest(uri=uri), self.assertRaises(cc.lt.ToolError) as raised:
                cc.Hms(uri)
            self.assertEqual(raised.exception.code, "INVALID_ARGUMENT")
        self.assertEqual(cc.Hms("thrift://h").where, "h:9083")


if __name__ == "__main__":
    unittest.main()
