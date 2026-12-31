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
import socket
import sys
import tempfile
import threading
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
            '[\n  {\n    "name": "DB_PASSWORD",\n    "value": "SEKRET"\n  }\n]\n',
            "[\n  {\n    'Name': 'DB_PASSWORD',\n    'Value' : 'SEKRET'\n  }\n]\n",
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
        self.assertEqual((entries[0], entries[-1]), (("k0", "v", 2, 1), ("k59999", "v", 60001, 1)))
        for text in ("'", "/*", "''a", "'a'=", "--", "' --", "WITH (", "'k'=''a", "#", "('", "/* ",
                     "-- ", " ", "\t\n", "WITH ('", "with ( /* ", "a.", "; SET a.",
                     "-- a ", "' /* ", "'a' /* ", "'a' -- ", "'a' /**/ "):
            for clause in ("", "WITH (", "don't ", "WITH ('a'='b', "):
                start = time.monotonic()
                importlib.import_module("writer_props_read").parse_flink_with(
                    clause + text * (200000 // len(text)))
                self.assertLess(time.monotonic() - start, 3, clause + text)

    def test_flink_options_in_prose_and_code(self):
        table = "CREATE TABLE a (id INT) WITH ('path'='p',%s'index.type'='BUCKET')"
        plain = table % ""
        both = [("path", "p", True), ("index.type", "BUCKET", True)]
        old = "'index.type'='FLINK_STATE'"
        for label, text, expected in (
                ("apostrophe on its line", "This one's right:\n" + plain, both),
                ("apostrophe before it", "Here's my table: " + plain, both),
                ("between two tables", plain + ";\nIt's fine\n" + plain, both + both),
                ("python comment", "# don't change\nt.execute_sql(\"%s\")" % plain, both),
                ("triple quotes", 't.execute_sql("""\n%s\n""")' % (
                    table % ("\n -- %s,\n" % old)), both),
                ("java strings", '"%s"' % (table % ('" +\n // "%s," +\n "' % old)), both),
                ("python strings", '"%s"' % (table % ('"\n # "%s,"\n "' % old)), both),
                ("commented table", "-- %s\n/* %s */\n%s" % (plain, plain, plain), both),
                ("column comment", plain.replace("INT", "INT COMMENT 'a -- b'"), both),
                ("clause never closed", plain[:-1] + "\n" + plain, both + both)):
            with self.subTest(label):
                out, rows = self.rows(text)
                self.assertEqual([(r["key"], r["value"], r["effective"]) for r in rows], expected)
                self.assertEqual("warnings" in out, len(expected) > 2 or "FLINK" in text or
                                 label == "commented table")

    def test_text_around_flink_sql_hides_no_option(self):
        table = "CREATE TABLE t (id INT) WITH (\n 'connector' = 'hudi',\n 'path' = 'p'\n);\n"
        line = table.replace("\n", " ")
        options = [("connector", "hudi"), ("path", "p")]
        hint = "INSERT INTO t /*+ OPTIONS('write.tasks'='4') */ SELECT 1;"
        for text, expected in (
                ("It reads s3://landing/events/* and writes:\n" + table, options),
                ("hdfs dfs -ls /data/t/*\n" + table + hint, options + [("write.tasks", "4")]),
                ("// input: s3://raw/2025/*/\nt.executeSql(\"\"\"\n" + table, options),
                ("This is our DDL -- please check: " + line, options),
                ("t.executeSql(\"%s\"); i--; t.executeSql(\"%s\");" % (line, line), options * 2),
                ("conf.set(\"pipeline.name\", \"Bob's job\")\nt.execute_sql(\n" + table, options),
                ("We run it with (I think it's fine) Flink:\n" + table, options),
                ("Options (see 'a b' = 'c') below:\n" + table, options),
                ("a comment that never ends /* here\n" + table, options),
                ("# 'index.type' = 'OLD'\n// 'write.tasks' = '9'\n" + table, options),
                ("Here's it, -- 'index.type' = 'X'\n" + table, options),
                ("SET 'a.b' = 'c'; -- SET 'a.b' = 'old'\n" + table, [("a.b", "c")] + options),
                ("-- CREATE TABLE u WITH (\n--  'path' = 'old'\n-- );\n" + table, options)):
            with self.subTest(text):
                _, rows = self.rows(text)
                self.assertEqual([(r["key"], r["value"]) for r in rows], expected)
                self.assertEqual({r["source_format"] for r in rows}, {"flink-with"})

    def test_flink_options_left_out_are_never_silent(self):
        table = "CREATE TABLE b (id INT) WITH ('connector' = 'hudi', 'path' = 'p')"
        both = [("connector", "hudi"), ("path", "p")]
        hint = "\nINSERT INTO t /*+ OPTIONS('write.tasks'='4') */ SELECT 1;"
        for text, expected, lines in (
                ("CREATE TABLE a (id INT) WITH (\n 'connector' = 'kafka',\n 'topic' = 'x,\n"
                 " 'format' = 'json'\n);\n" + table,
                 [("connector", "kafka"), ("topic", "x,\n ")] + both, "4"),
                ("CREATE TABLE a (id INT) WITH (\n 'connector' = 'kafka',\n topic' = 'x',\n"
                 " 'format' = 'json'\n);\n" + table,
                 [("connector", "kafka"), ("format", "json")] + both, None),
                ("flink run job.jar \\\n  --ddl \"%s\" \\\n  --x" % table, both, None),
                ("job.jar --ddl \"%s\" --set \"SET 'a.b' = 'c'\"" % table,
                 both + [("a.b", "c")], None),
                ("# ./sql-client.sh -e \"%s\"" % table, [], "1"),
                ("CREATE TABLE t (p STRING COMMENT 'under /*') WITH (\n'path'='p');" + hint,
                 [], "2, 3"),
                (table.replace("WITH (", "WITH (\\n").replace(", ", ", -- sink\\n "),
                 both[:1], "1"),
                (table.replace("'connector'", "'connector '"), both, None),
                (table.replace(", 'path'", "/*, 'path'='old'*/, 'path'"), both, "1"),
                ("ALTER TABLE t SET (\n 'write.tasks' = '4');\njava.lang.RuntimeException: x\n",
                 [("write.tasks", "4")], None)):
            with self.subTest(text):
                out, rows = self.rows(text)
                self.assertEqual([(r["key"], r["value"]) for r in rows], expected)
                warned = [w for w in out.get("warnings", []) if w.startswith("Options on")]
                self.assertEqual([w.rpartition("): ")[2] for w in warned], [lines] if lines else [])

    def test_a_flink_option_with_a_comment_inside(self):
        _, rows = self.rows("CREATE TABLE t (id INT) WITH (\n 'index.type' = -- it's a bucket\n"
                            " 'BUCKET', 'connector' /* c */ = 'hudi', 'path' = 'p')")
        self.assertEqual([(r["key"], r["value"], r["line"]) for r in rows], [
            ("index.type", "BUCKET", 2), ("connector", "hudi", 3), ("path", "p", 3)])

    def test_quoted_options_do_not_hide_other_settings(self):
        hint = "SELECT * FROM a /*+ OPTIONS('x' = 'y') */"
        out, rows = self.rows("SET hoodie.a.b=1;\nSET hoodie.c=2;\n"
                              "CREATE TABLE t (id INT) USING hudi OPTIONS ('type' = 'mor');\n")
        self.assertEqual([(r["key"], r["value"]) for r in rows],
                         [("hoodie.a.b", "1"), ("hoodie.c", "2")])
        self.assertIn("1 line(s) not understood", out["warnings"][0])
        _, rows = self.rows("SET `hoodie.a.b`=1;\nCREATE TABLE t (id INT) USING hudi "
                            "OPTIONS ('type'='mor');\n")
        self.assertEqual([r["key"] for r in rows], ["hoodie.a.b"])
        _, rows = self.rows("SET hoodie.a.b=1;\nALTER TABLE t SET ('x.y' = 'z');\n")
        self.assertEqual([r["key"] for r in rows], ["hoodie.a.b"])
        _, rows = self.rows("hoodie.table.name=t\nhoodie.sql=%s\nhoodie.b=1\n" % hint)
        self.assertEqual([(r["key"], r["value"]) for r in rows],
                         [("hoodie.table.name", "t"), ("hoodie.sql", hint), ("hoodie.b", "1")])

    def test_a_large_paste_is_detected_and_read_in_linear_time(self):
        for text in ("''a", "'k'=''a", "'", "'k' = ", "/* ", "--", "a.", "a.b "):
            with self.subTest(text):
                start = time.monotonic()
                self.rows("WITH (" + text * (400000 // len(text)))
                self.rows("\n" * 100000 + "don't " + text * (400000 // len(text)) +
                          "\nWITH ('a'='b')")
                self.assertLess(time.monotonic() - start, 10)

    def test_flink_session_settings_are_apart_from_table_options(self):
        out, rows = self.rows(
            "SET 'table.exec.x' = '1';\nCREATE TABLE a WITH ('index.type'='BUCKET');\n"
            "SET 'table.exec.x' = '2';\n")
        self.assertEqual([(r["key"], r["value"], r["effective"]) for r in rows], [
            ("table.exec.x", "1", False), ("index.type", "BUCKET", True),
            ("table.exec.x", "2", True)])
        self.assertEqual(out["warnings"], [
            "table.exec.x is set 2 times (line 1, line 3); the last one is effective."])
        out, rows = self.rows(
            "CREATE TABLE a WITH ('index.type'='BUCKET');\n"
            "CREATE TABLE b WITH ('index.type'='SIMPLE');\n"
            "ALTER TABLE a SET ('index.type'='FLINK_STATE');\n")
        self.assertEqual([r["effective"] for r in rows], [True, True, True])
        self.assertIn("on lines 1, 2, 3", out["warnings"][0])
        self.assertIn("ALTER TABLE ... SET changes the options", out["warnings"][0])

    def test_each_flink_table_has_its_own_options(self):
        out, rows = self.rows(
            "CREATE TABLE a (`x--y` INT) WITH (\n 'path' = 's3://b/a', -- 'path' = 'old'\n"
            " 'index.type' = 'BUCKET',\n -- 'index.type' = 'FLINK_STATE'\n"
            " /* 'only.comment' = '1',\n */ 'note' = 'a -- b /* c', 'note' = 'it''s'\n);\n"
            "CREATE TABLE b (id INT) with ('path' = 's3://b/b', 'index.type' = 'SIMPLE');\n"
            "INSERT INTO b SELECT * FROM a /*+ OPTIONS('path'='s3://b/c') */;\n")
        self.assertEqual([(r["key"], r["value"], r["line"], r["effective"]) for r in rows], [
            ("path", "s3://b/a", 2, True), ("index.type", "BUCKET", 3, True),
            ("note", "a -- b /* c", 6, False), ("note", "it's", 6, True),
            ("path", "s3://b/b", 8, True), ("index.type", "SIMPLE", 8, True),
            ("path", "s3://b/c", 9, True)])
        self.assertEqual(out["warnings"], [
            "Options on 3 line(s) were left out, as commented out or not understood (a quote may "
            "be missing): 2, 4, 5",
            "The input has the options of 3 clauses, whose first options are on lines 2, 8, 9. "
            "Each clause has its own effective rows; ALTER TABLE ... SET changes the options of "
            "the table it names.",
            "note is set 2 times (line 6, line 6); the last one is effective."])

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
            again, _ = call("environment_check")
            self.assertNotIn("warnings", again)

    def test_only_a_result_without_failures_is_cached(self):
        env = importlib.import_module("environment_check")
        good = [["python", "available", "3", ""], ["glue", "not_configured", None, ""]]
        with tempfile.TemporaryDirectory() as cache, \
                mock.patch.dict(os.environ, {"XDG_CACHE_HOME": cache}), \
                mock.patch.object(env, "probe", return_value=good) as probe:
            path = Path(cache, "hudi-lakehouse-skills", "environment.json")
            call("environment_check")
            self.assertEqual(oct(path.stat().st_mode & 0o777), "0o600")
            cached, _ = call("environment_check")
            self.assertIn("From the cache", cached["warnings"][0])
            self.assertEqual((cached["rows"], probe.call_count), (good, 1))
            for status in ("unreachable", "error"):
                with self.subTest(status=status):
                    env.save_cache(path, env.cache_key(env.parser().parse_args([])), good)
                    probe.return_value = good + [["hive_metastore", status, None, ""]]
                    failed, _ = call("environment_check", "--refresh")
                    self.assertNotIn("warnings", failed)
                    self.assertFalse(path.exists(), "the earlier success no longer holds")
                    probe.return_value = good
                    recovered, _ = call("environment_check")
                    self.assertEqual(recovered["rows"], good)
                    self.assertNotIn("warnings", recovered)

    @unittest.skipIf(os.geteuid() == 0, "root reads every file")
    def test_configuration_files_that_cannot_be_read_are_error_rows(self):
        with tempfile.TemporaryDirectory() as conf, mock.patch.dict(os.environ, {
                "HIVE_CONF_DIR": conf, "SPARK_CONF_DIR": conf, "SPARK_HOME": "", "MASTER": "",
                "HIVE_METASTORE_URIS": ""}):
            for name in ("hive-site.xml", "spark-defaults.conf"):
                Path(conf, name).write_text("spark.master yarn\n")
                Path(conf, name).chmod(0)
            out, code = call("environment_check", "--no-cache")
            self.assertEqual(code, 0, out)
            rows = {r[0]: (r[1], r[3]) for r in out["rows"]}
            self.assertEqual(rows["hive_metastore"], (
                "error", "cannot read %s/hive-site.xml: Permission denied" % conf))
            for component in ("spark_master", "hudi_spark_extension"):
                self.assertEqual(rows[component], (
                    "error", "cannot read %s/spark-defaults.conf: Permission denied" % conf))
            # nor files in a folder that cannot be opened
            Path(conf).chmod(0)
            folder, _ = call("environment_check", "--no-cache")
            Path(conf).chmod(0o700)
            self.assertEqual({r[0]: (r[1], r[3]) for r in folder["rows"]}, rows)
            os.environ["MASTER"] = "yarn"
            out, _ = call("environment_check", "--no-cache")
            self.assertIn(["spark_master", "available", None, "yarn"], out["rows"])

    def test_the_other_metastore_addresses_are_probed(self):
        with contextlib.closing(socket.create_server(("127.0.0.1", 0))) as listener:
            port = listener.getsockname()[1]
            out, _ = call("environment_check", "--no-cache", "--metastore-uri",
                          "thrift://127.0.0.1:1,thrift://127.0.0.1:%d" % port)
        self.assertIn(["hive_metastore", "available", None,
                       "127.0.0.1:%d from --metastore-uri" % port], out["rows"])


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
            with mock.patch.object(env, "tcp_reachable", return_value=True), \
                    mock.patch.object(env, "java_rows", return_value=[]), \
                    mock.patch.object(env, "spark_rows", return_value=[]):
                call("environment_check")
            self.assertIn("127.0.0.1:1", (folder / "environment.json").read_text())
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
        self.partition_fields, self.has_schema = ["region"], True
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

    def test_a_failed_partition_read_keeps_the_other_registrations(self):
        self.catalog._tables["db.t_ro"] = registration("t_ro", "s3://b/t", [("id", "int")],
                                                       [("region", "string")])
        read = self.catalog.partitions

        def partitions(database, name, limit):
            if name == "t":
                raise cc.unreachable("the fake metastore", OSError("password=S3 timed out"))
            return read(database, name, limit)
        self.catalog._partitions["db.t_ro"] = [(["eu"], "s3://b/t/region=eu")]
        self.catalog.partitions = partitions
        out, _ = call("catalog_lookup", "--table", "db.t", "--catalog", "hms", "--detail",
                      "partitions")
        self.assertEqual(out["rows"], [["hms", "db", "t_ro", ["eu"], "s3://b/t/region=eu"]])
        self.assertEqual(out["warnings"], [
            "Could not read the fake metastore: OSError: password=*** timed out; the partitions "
            "of db.t are not listed."])

    def test_a_synced_commit_that_matches_says_what_was_compared(self):
        import sync_validate
        self.catalog._tables["db.t"].parameters["last_commit_time_sync"] = "003"
        with mock.patch.object(sync_validate, "Storage", FakeStorage):
            out, _ = call("sync_validate", "--path", "s3://b/t", "--table", "db.t",
                          "--catalog", "hms")
        row = next(r for r in out["rows"] if r[3] == "last_synced_commit")
        self.assertEqual((row[4], row[7]), ("MATCH", sync_validate.LATE_COMMIT))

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


def write_empty_table(path, version=8, create_schema=None):
    """A Hudi table right after CREATE TABLE: its properties and no commit."""
    folder = Path(path, ".hoodie")
    (folder / "timeline").mkdir(parents=True)
    props = {"hoodie.table.name": "t", "hoodie.table.type": "COPY_ON_WRITE",
             "hoodie.table.version": version, "hoodie.table.recordkey.fields": "id",
             "hoodie.timeline.layout.version": 1 if version == 6 else 2}
    if create_schema:
        props["hoodie.table.create.schema"] = json.dumps(create_schema).replace(":", "\\:")
    (folder / "hoodie.properties").write_text("".join("%s=%s\n" % kv for kv in props.items()))


@unittest.skipUnless(has_hudi(), "needs hudi-rs (pip install hudi==0.7.0)")
class TableWithoutCommitsTest(unittest.TestCase):

    SCHEMA = {"type": "record", "name": "r", "fields": [
        {"name": "id", "type": ["null", "int"], "default": None},
        {"name": "at", "type": {"type": "int", "logicalType": "time-millis"}}]}

    def sync_validate(self, path, columns, synced):
        catalog = FakeCatalog({"db.t": registration("t", path, columns, synced=synced)})
        with mock.patch.object(cc, "configured", return_value=[("hms", catalog, "configured")]):
            out, code = call("sync_validate", "--path", path, "--table", "db.t")
        self.assertEqual(code, 0, out)
        return {r[3]: (r[4], r[6], r[7]) for r in out["rows"]}

    def test_sync_validate_checks_the_schema_it_was_created_with(self):
        meta = [("_hoodie_" + name, "string") for name in (
            "commit_time", "commit_seqno", "record_key", "partition_path", "file_name")]
        for version in (6, 8):
            with self.subTest(version=version), tempfile.TemporaryDirectory() as tmp:
                write_empty_table(tmp, version, self.SCHEMA)
                got = self.sync_validate(tmp, meta + [("id", "int"), ("at", "int")], None)
                self.assertEqual(got["last_synced_commit"], (
                    "UNCHECKED", None, "the table has no completed commit to sync"))
                for name in ("location", "partition_keys", "columns", "column_types",
                             "partitions"):
                    self.assertEqual(got[name][0], "MATCH", got)
                got = self.sync_validate(tmp, meta + [("id", "int"), ("at", "int")], "001")
                self.assertEqual(got["last_synced_commit"], ("MISMATCH", None, ""))

    def test_schema_show_gives_the_schema_it_was_created_with(self):
        for version in (6, 8):
            with self.subTest(version=version), tempfile.TemporaryDirectory() as tmp:
                write_empty_table(tmp, version, self.SCHEMA)
                out, code = call("schema_show", "--path", tmp)
                self.assertEqual(code, 0, out)
                self.assertEqual([(r[0], r[1], r[6]) for r in out["rows"]],
                                 [("id", "int32", None), ("at", "time32[ms]", None)])
                self.assertIn("no completed commit", out["warnings"][0])
                out, _ = call("schema_show", "--path", tmp, "--avro")
                self.assertIsNone(out["rows"][0][0])
                self.assertEqual(json.loads(out["rows"][0][1]), self.SCHEMA)
                self.assertIn("no completed commit", out["warnings"][0])

    def test_schema_show_without_any_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            write_empty_table(tmp)
            for argv in ((), ("--avro",)):
                self.assertEqual(error_code("schema_show", "--path", tmp, *argv),
                                 "INSTANT_NOT_FOUND")

    def test_sync_validate_without_any_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            write_empty_table(tmp)
            got = self.sync_validate(tmp, [("id", "int")], None)
            for name in ("partition_keys", "columns", "column_types"):
                self.assertEqual(got[name], (
                    "UNCHECKED", None, "the table has no completed commit and records no schema"))


@unittest.skipUnless(has_hudi(), "needs hudi-rs (pip install hudi==0.7.0)")
class TableDescTest(unittest.TestCase):

    def fields(self, properties):
        with tempfile.TemporaryDirectory() as tmp:
            write_empty_table(tmp, 9)
            with open(Path(tmp, ".hoodie", "hoodie.properties"), "a") as handle:
                handle.writelines("%s=%s\n" % kv for kv in properties.items())
            out, code = call("table_desc", "--path", tmp)
        self.assertEqual(code, 0, out)
        return out["rows"]

    def test_merge_behavior_and_meta_fields_have_their_own_rows(self):
        payload = "org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload"
        prefix = "hoodie.record.merge.property.hoodie.payload.delete."
        rows = self.fields({
            "hoodie.record.merge.mode": "EVENT_TIME_ORDERING",
            "hoodie.table.legacy.payload.class": payload,
            "hoodie.table.partial.update.mode": "FILL_UNAVAILABLE",
            prefix + "marker": "d", prefix + "field": "_change_operation_type",
            "hoodie.meta.fields.mode": "COMMIT_TIME_ONLY", "hoodie.populate.meta.fields": "false"})
        values = {r[0]: r[1] for r in rows if r[0] != "merge_property"}
        self.assertEqual((values["payload_class"], values["legacy_payload_class"],
                          values["partial_update_mode"], values["meta_fields_mode"],
                          values["populate_meta_fields"]),
                         (None, payload, "FILL_UNAVAILABLE", "COMMIT_TIME_ONLY", "false"))
        self.assertEqual([r for r in rows if r[0] == "merge_property"], [
            ["merge_property", "_change_operation_type", prefix + "field"],
            ["merge_property", "d", prefix + "marker"]])

    def test_partition_fields_are_column_names(self):
        for stored, expected in (("segment:simple,ts:timestamp", ["segment", "ts"]),
                                 ("region", ["region"]), ("", []), (None, None)):
            with self.subTest(stored=stored):
                rows = self.fields({} if stored is None else
                                   {"hoodie.table.partition.fields": stored})
                self.assertEqual(next(r[1] for r in rows if r[0] == "partition_fields"), expected)


class SyncTypesTest(unittest.TestCase):

    def test_types_as_the_sync_registers_them(self):
        import pyarrow as pa
        from sync_validate import types_agree
        nested = pa.list_(pa.struct([("At", pa.timestamp("us")), ("n", pa.int32())]))
        for registered, arrow, agree in (
                ("array<struct<at:bigint,n:int>>", nested, True),
                ("array<struct<at:timestamp,n:int>>", nested, True),
                ("array<struct<at:timestamp,n:bigint>>", nested, False),
                ("array<struct<at:string,n:int>>", nested, False),
                ("map<string,bigint>", pa.map_(pa.string(), pa.timestamp("ms")), True),
                ("timestamp", pa.timestamp("us", "UTC"), True),
                ("bigint", pa.timestamp("us"), True),
                ("timestamp", pa.int64(), False),
                ("int", pa.time32("ms"), True), ("bigint", pa.time64("us"), True),
                ("bigint", pa.time32("ms"), False), ("binary", pa.binary(16), True),
                ("DECIMAL(10 , 2)", pa.decimal128(10, 2), True)):
            with self.subTest(registered=registered, arrow=str(arrow)):
                self.assertEqual(types_agree(registered, arrow), agree)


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


@contextlib.contextmanager
def fake_metastore(delays=None):
    """The port of a Thrift metastore whose tables have one partition, named after the table.
    ``delays`` holds the seconds it waits before it answers for a table."""
    from thrift.protocol import TBinaryProtocol
    from thrift.transport import TSocket, TTransport
    from thrift_files.libraries.thrift_hive_metastore_client import ThriftHiveMetastore, ttypes

    class Handler:
        def get_all_databases(self):
            return ["db"]

        def get_partitions(self, db_name, tbl_name, max_parts):
            time.sleep((delays or {}).get(tbl_name, 0))
            return [ttypes.Partition(values=[tbl_name])]

    processor, listener = ThriftHiveMetastore.Processor(Handler()), socket.socket()

    def answer(connection):
        client = TSocket.TSocket()
        client.setHandle(connection)
        protocol = TBinaryProtocol.TBinaryProtocol(TTransport.TBufferedTransport(client))
        with contextlib.suppress(OSError, EOFError, TTransport.TTransportException):
            while True:
                processor.process(protocol, protocol)

    def serve():
        with contextlib.suppress(OSError):      # the listener was closed
            while True:
                threading.Thread(target=answer, args=listener.accept()[:1], daemon=True).start()

    listener.bind(("127.0.0.1", 0))
    listener.listen()
    threading.Thread(target=serve, daemon=True).start()
    try:
        yield listener.getsockname()[1]
    finally:
        listener.close()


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

    @unittest.skipUnless(importlib.util.find_spec("hive_metastore_client"),
                         "needs hive-metastore-client")
    def test_a_late_reply_is_not_read_as_the_next_answer(self):
        with fake_metastore(delays={"t": 2}) as port, mock.patch.object(cc, "TIMEOUT_SECONDS", 1):
            hms = cc.Hms("thrift://127.0.0.1:%d" % port)
            self.addCleanup(hms.close)
            with self.assertRaises(cc.lt.ToolError):
                hms.partitions("db", "t", 5)
            time.sleep(1.5)                     # the reply for t has arrived by now
            self.assertEqual(hms.partitions("db", "t_ro", 5), ([(["t_ro"], None)], False))

    @unittest.skipUnless(importlib.util.find_spec("hive_metastore_client"),
                         "needs hive-metastore-client")
    def test_the_other_metastore_addresses_are_tried(self):
        with fake_metastore() as port:
            hms = cc.Hms("thrift://127.0.0.1:1, thrift://127.0.0.1:%d," % port)
            self.addCleanup(hms.close)
            self.assertEqual(hms.where, "127.0.0.1:1, 127.0.0.1:%d" % port)
            hms.ping()
            self.assertEqual(hms.where, "127.0.0.1:%d" % port)
            hms.close()
            self.assertEqual(hms.addresses[0], ("127.0.0.1", port))
        with self.assertRaises(cc.lt.ToolError) as raised:
            cc.Hms("thrift://127.0.0.1:1,thrift://127.0.0.1:2").ping()
        self.assertIn("127.0.0.1:1, 127.0.0.1:2", raised.exception.message)

    @unittest.skipUnless(importlib.util.find_spec("hive_metastore_client"),
                         "needs hive-metastore-client")
    def test_an_address_that_connects_and_does_not_answer_is_passed_over(self):
        stalled = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(stalled.close)
        first = "thrift://127.0.0.1:%d" % stalled.getsockname()[1]
        with fake_metastore() as port, mock.patch.object(cc, "TIMEOUT_SECONDS", 1):
            hms = cc.Hms("%s,thrift://127.0.0.1:%d" % (first, port))
            self.addCleanup(hms.close)
            self.assertEqual(hms.partitions("db", "t", 5), ([(["t"], None)], False))
            self.assertEqual(hms.where, "127.0.0.1:%d" % port)
            with self.assertRaises(cc.lt.ToolError) as raised:
                cc.Hms(first + ",thrift://127.0.0.1:1").ping()
        self.assertIn(", 127.0.0.1:1", raised.exception.message)

    @unittest.skipIf(os.geteuid() == 0, "root reads every file")
    def test_an_unreadable_hive_site_is_the_reason_it_is_not_configured(self):
        with tempfile.TemporaryDirectory() as conf, mock.patch.dict(os.environ, {
                "HIVE_CONF_DIR": conf, "HIVE_METASTORE_URIS": "", "SPARK_HOME": ""}):
            site = Path(conf, "hive-site.xml")
            site.write_text("<name>hive.metastore.uris</name><value>thrift://h:1</value>")
            self.assertEqual(cc.hive_site_uri(), ("thrift://h:1", str(site), None))
            site.chmod(0)
            out, code = call("catalog_lookup", "--table", "db.t", "--catalog", "hms")
            self.assertEqual((code, out["rows"][0][1]), (0, "not_configured"))
            reason = "cannot read %s: Permission denied" % site
            self.assertEqual(out["rows"][0][-1], reason)
            # with another catalog that answers, the metastore is not passed over in silence
            glue = FakeCatalog({})
            with mock.patch.object(cc, "Glue", return_value=glue), \
                    mock.patch("sync_validate.Storage", FakeStorage):
                out, _ = call("sync_validate", "--path", "s3://b/t", "--table", "db.t",
                              "--glue-region", "r")
        self.assertEqual(out["error"]["code"], "TABLE_NOT_FOUND")
        self.assertIn("hms not checked: " + reason, out["error"]["message"])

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
        for uri in ("thrift://h:99999", "thrift://h:port", "thrift://[h:1", ",",
                    "thrift://h:1,http://h:2"):
            with self.subTest(uri=uri), self.assertRaises(cc.lt.ToolError) as raised:
                cc.Hms(uri)
            self.assertEqual(raised.exception.code, "INVALID_ARGUMENT")
        self.assertEqual(cc.Hms("thrift://h").where, "h:9083")


if __name__ == "__main__":
    unittest.main()
