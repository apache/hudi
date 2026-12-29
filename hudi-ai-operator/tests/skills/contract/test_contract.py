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

"""Tests of the shared output contract, the helper module and the tool header check."""

import contextlib
import datetime
import decimal
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[2] / "skills" / "lakehouse-hudi-tools" / "scripts"))

import check_tool_headers as headers  # noqa: E402
import lakehouse_tool as lt  # noqa: E402
# An access key id shape built at run time, so that secret scanners do not flag the test.
FAKE_KEY_ID = "AKIA" + "ABCDEFGHIJKLMNOP"

from output_contract import SCHEMA_PATH, assert_contract, contract_errors, parse_output  # noqa: E402


def run_tool(execute, argv=(), parser=None, engine="python"):
    parser = parser or lt.Parser(prog="sample_tool.py")
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = lt.run("sample_tool", parser, execute, list(argv), engine=engine)
    return parse_output(out.getvalue()), code


class SchemaTest(unittest.TestCase):

    def result(self, **extra):
        out = {"command": "t", "engine": "python", "columns": ["a", "b"], "rows": [[1, None]],
               "row_count": 1, "total_rows": 1, "truncated": False}
        out.update(extra)
        return out

    def test_schema_lists_every_error_code_of_the_helper(self):
        schema = json.loads(SCHEMA_PATH.read_text())
        codes = schema["oneOf"][1]["properties"]["error"]["properties"]["code"]["enum"]
        self.assertEqual(sorted(codes), sorted(lt.ERROR_CODES))
        self.assertEqual(sorted(schema["properties"]["engine"]["enum"]), sorted(lt.ENGINES))

    def test_valid_result_and_error(self):
        assert_contract(self.result(table={"format": "hudi", "name": "t", "type": "MERGE_ON_READ",
                                           "version": "8"},
                                    warnings=["w"], gaps=[lt.gap("x", "apache/hudi#1", "d")]), 0)
        assert_contract({"command": "t", "engine": "spark",
                         "error": {"code": "TABLE_NOT_FOUND", "message": "m", "remedy": "r"}}, 1)

    def test_rejected_outputs(self):
        bad = [
            self.result(engine="duckdb"),
            self.result(extra=1),
            self.result(columns=["a", "a"]),
            self.result(columns=[]),
            self.result(row_count=2),
            self.result(rows=[[1]]),
            self.result(total_rows=3),
            self.result(table={"path": "/x"}),
            self.result(gaps=[{"capability": "x", "tracked_in": "#12", "detail": ""}]),
            self.result(error={"code": "TOOL_ERROR", "message": "m", "remedy": "r"}),
            {"command": "t", "engine": "python",
             "error": {"code": "OOPS", "message": "m", "remedy": "r"}},
            {"command": "t", "engine": "python",
             "error": {"code": "NEEDS_SPARK", "message": "m", "remedy": "r"}},
            {"command": "t", "engine": "python", "error": {"code": "TOOL_ERROR", "message": "m"}},
            {"engine": "python", "error": {"code": "TOOL_ERROR", "message": "m", "remedy": "r"}},
        ]
        for out in bad:
            with self.subTest(out=out):
                self.assertTrue(contract_errors(out), out)

    def test_exit_code_must_match(self):
        self.assertTrue(contract_errors(self.result(), 1))
        self.assertTrue(contract_errors(
            {"command": "t", "engine": "python",
             "error": {"code": "TOOL_ERROR", "message": "m", "remedy": "r"}}, 0))


class HudiCoreError(Exception):
    """Stands in for the exception hudi-rs raises."""


class HelperTest(unittest.TestCase):

    def test_result_and_limit(self):
        def execute(args):
            return lt.result(["n"], [[i] for i in range(5)], limit=args.limit)
        parser = lt.Parser(prog="sample_tool.py")
        parser.add_limit()
        out, code = run_tool(execute, ["--limit", "2"], parser)
        assert_contract(out, code)
        self.assertEqual((out["row_count"], out["total_rows"], out["truncated"]), (2, 5, True))
        out, code = run_tool(execute, [], parser)
        self.assertEqual((out["row_count"], out["truncated"]), (5, False))
        with self.assertRaises(ValueError):
            lt.result(["n"], [[1]], limit=-1)

    def test_unknown_total(self):
        out, code = run_tool(lambda a: lt.result(["n"], [[1]], total_unknown=True))
        assert_contract(out, code)
        self.assertEqual((out["total_rows"], out["truncated"]), (None, True))
        self.assertTrue(contract_errors(dict(out, truncated=False)))

    def test_help_is_a_usage_result(self):
        parser = lt.Parser(prog="sample_tool.py", description="Sample.")
        parser.add_path()
        out, code = run_tool(lambda a: lt.result(["x"], []), ["--help"], parser)
        assert_contract(out, code)
        self.assertEqual(out["columns"], ["usage"])
        self.assertIn("--path", out["rows"][0][0])

    def test_engine_chosen_at_run_time(self):
        out, code = run_tool(lambda a: lt.result(["x"], [], engine="spark"))
        assert_contract(out, code)
        self.assertEqual(out["engine"], "spark")

        def fails(args):
            raise lt.ToolError("TABLE_NOT_FOUND", "m", "r", engine="spark")
        out, code = run_tool(fails)
        assert_contract(out, code)
        self.assertEqual(out["engine"], "spark")

    def test_every_error_code_keeps_the_contract(self):
        for code_name in lt.ERROR_CODES:
            def execute(args, code_name=code_name):
                call = "CALL x()" if code_name == "NEEDS_SPARK" else None
                raise lt.ToolError(code_name, "m", "r", call=call)
            out, code = run_tool(execute, engine="spark")
            assert_contract(out, code)
            self.assertEqual((out["error"]["code"], out["engine"]), (code_name, "spark"))

    def test_tool_error_refuses_what_the_schema_refuses(self):
        for args in (("NOPE", "m", "r"), ("NEEDS_SPARK", "m", "r"), ("NEEDS_SPARK", "m", "r", ""),
                     ("TOOL_ERROR", "", "r"), ("TOOL_ERROR", "m", " "),
                     ("TOOL_ERROR", "m", "r", "CALL x()")):
            with self.subTest(args=args), self.assertRaises(ValueError):
                lt.ToolError(*args)

    def test_bad_argument_is_invalid_argument(self):
        parser = lt.Parser(prog="sample_tool.py")
        parser.add_path()
        parser.add_limit()
        for argv in ([], ["--path", " "], ["--path", "/t", "--limit", "0"], ["--pat", "/t"],
                     ["--path", "/t", "--unknown"]):
            with self.subTest(argv=argv):
                out, code = run_tool(lambda a: lt.result(["x"], []), argv, parser)
                assert_contract(out, code)
                self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT")

    def test_anything_raised_is_tool_error_without_its_text(self):
        class Unprintable(Exception):
            def __str__(self):
                raise RuntimeError("no")

        def raiser(exc):
            def execute(args):
                raise exc
            return execute
        for exc in (KeyError("s3://user:pw@bucket/t private detail"), SystemExit(3),
                    KeyboardInterrupt(), Unprintable()):
            with self.subTest(exc=type(exc).__name__):
                out, code = run_tool(raiser(exc))
                assert_contract(out, code)
                self.assertEqual(out["error"]["code"], "TOOL_ERROR")
                self.assertNotIn("private", out["error"]["message"])
        with mock.patch.dict(os.environ, {lt.DEBUG_ENV: "1"}):
            out, _ = run_tool(raiser(KeyError("s3://user:pw@bucket/t detail")))
        self.assertIn("detail", out["error"]["message"])
        self.assertNotIn("pw", out["error"]["message"])

    def test_results_that_break_the_contract_are_tool_errors(self):
        good = lt.result(["x"], [[1]])
        bad = [
            {"columns": ["a"], "rows": [[1, 2]], "row_count": 1, "total_rows": 1,
             "truncated": False},
            dict(good, engine="duckdb"),
            dict(good, path="s3://b/t"),
            dict(good, command="other"),
            dict(good, error={"code": "TOOL_ERROR", "message": "m", "remedy": "r"}),
            dict(good, table={"version": 8}),
            dict(good, table={"type": "cow"}),
            dict(good, warnings=[""]),
            dict(good, gaps=[{"capability": "c", "tracked_in": "x", "detail": ""}]),
            dict(good, row_count=3),
        ]
        for out in bad:
            with self.subTest(out=out):
                printed, code = run_tool(lambda a, out=out: out)
                assert_contract(printed, code)
                self.assertEqual(printed["error"]["code"], "TOOL_ERROR")

    def test_json_values(self):
        row = [float("nan"), float("inf"), b"\x00\x01", datetime.time(1, 2),
               datetime.timedelta(seconds=90), uuid.UUID(int=1), decimal.Decimal("1.50"),
               {1, "a"}, "\ud800", {"k": datetime.date(2024, 1, 2)}]
        out, code = run_tool(lambda a: lt.result(["c%d" % i for i in range(len(row))], [row]))
        assert_contract(out, code)
        self.assertEqual(out["rows"][0][:7], ["NaN", "Infinity", "AAE=", "01:02:00", 90.0,
                                              "00000000-0000-0000-0000-000000000001", "1.50"])
        self.assertEqual(out["rows"][0][9], {"k": "2024-01-02"})

    def test_text_in_rows_gaps_and_warnings_is_redacted(self):
        out, code = run_tool(lambda a: lt.result(
            ["x"], [["s3://u:SEKRET@b/t"]], warnings=["password=SEKRET"],
            gaps=[lt.gap("c", "apache/hudi#1", "fs.s3a.secret.key=SEKRET")]))
        assert_contract(out, code)
        self.assertNotIn("SEKRET", json.dumps(out))

    def test_redact(self):
        cases = {
            "s3a://" + FAKE_KEY_ID + ":secret@bucket/x": "s3a://***@bucket/x",
            "s3://u:pa/ss@b/t": "s3://***@b/t",
            "hdfs://nn/data/x@archive": "hdfs://nn/data/x@archive",
            "s3://u:p@ss@b/t": "s3://***@b/t",
            "abfss://c@a.dfs.core.windows.net/t?sv=2020&sig=xyz":
                "abfss://c@a.dfs.core.windows.net/t?sv=2020&sig=***",
            "s3://b/t#sig=xyz": "s3://b/t#sig=***",
            "s3://b/t?versionId=3": "s3://b/t?versionId=3",
            "fs.s3a.secret.key=abc123 other": "fs.s3a.secret.key=*** other",
            "zookeeper.password: 'p w'": "zookeeper.password: ***",
            "{'aws_secret_access_key': 'S'}": "{'aws_secret_access_key': ***}",
            '{"aws_secret_access_key": "S"}': '{"aws_secret_access_key": ***}',
            "'fs.s3a.secret.key'='S'": "'fs.s3a.secret.key'=***",
            "password => 'S'": "password => ***",
            "AccountEndpoint=x;AccountKey=S;": "AccountEndpoint=x;AccountKey=***;",
            "sv=2020&sig=S": "sv=2020&sig=***",
            "Authorization: Bearer ya29.abcdefgh": "Authorization: *** ***",
            "header Bearer ya29.abcdefgh": "header Bearer ***",
            "api_key=S apikey=S": "api_key=*** apikey=***",
            "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----": "***",
            "key " + FAKE_KEY_ID + " used": "key *** used",
            "s3a://" + FAKE_KEY_ID + ":wJalrXUtn/FEMI@bucket/t": "s3a://***@bucket/t",
            "hdfs://nn:8020/data/x@archive": "hdfs://nn:8020/data/x@archive",
            "Authorization: Basic dXNlcjpwYXNz": "Authorization: *** ***",
            "header Basic dXNlcjpwYXNz": "header Basic ***",
            "fs.azure.sas.c.a=sig=abc&sv=1": "fs.azure.sas.c.a=***&sv=1",
            "sig=abc&sv=1": "sig=***&sv=1",
            "run --password hunter2 --path /t": "run --password *** --path /t",
            "x" * 200 + ".password=hunter2": "x" * 200 + ".password=***",
            "--pwd hunter2": "--pwd ***",
            "s3://bucket/table": "s3://bucket/table",
            "design.size=5": "design.size=5",
            "basic compaction": "basic compaction",
            "Bearer tokens are rotated": "Bearer tokens are rotated",
            "abfss://container@account.dfs.core.windows.net/t":
                "abfss://container@account.dfs.core.windows.net/t",
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual(lt.redact(text), expected)

    def test_table_path(self):
        self.assertEqual(lt.table_path("s3://b/t/"), "s3://b/t")
        self.assertEqual(lt.table_path("file:///"), "file:///")
        self.assertEqual(lt.table_path("file:/tmp/t"), "/tmp/t")
        self.assertTrue(lt.table_path("rel/dir").startswith("/"))

    def test_a_table_path_that_is_not_utf8_is_an_invalid_argument(self):
        parser = lt.Parser(prog="t")
        parser.add_path()
        for path in ("/t/p\udcff", "rel\udcff", "s3://b/t\udcff"):
            with self.subTest(path=path), self.assertRaises(lt.ToolError) as raised:
                parser.parse_args(["--path", path])
            self.assertEqual(raised.exception.code, "INVALID_ARGUMENT")
        with mock.patch.object(os, "getcwd", return_value="/cwd\udcff"), \
                self.assertRaises(lt.ToolError):
            parser.parse_args(["--path", "rel"])

    def test_instant_time(self):
        self.assertEqual(lt.instant_time("20240101123045678"), "20240101123045678")
        self.assertEqual(lt.instant_time("20240101123045"), "20240101123045")
        for bad in ("2024", "20240101123045x", "202401011230456789"):
            with self.assertRaises(lt.argparse.ArgumentTypeError):
                lt.instant_time(bad)

    def test_missing_hudi_rs_is_capability_not_available(self):
        with mock.patch.dict(sys.modules, {"hudi": None}):
            out, code = run_tool(lambda a: lt.open_hudi_table("/t") and lt.result(["x"], []))
        assert_contract(out, code)
        self.assertEqual(out["error"]["code"], "CAPABILITY_NOT_AVAILABLE")

    def test_hudi_rs_errors_map_to_fixed_codes(self):
        cases = {
            # texts as hudi-rs 0.7.0 raises them
            "Only support table version 6, 8, and 9. Found: 10": "UNSUPPORTED_TABLE_VERSION",
            "Storage error: Object at location /t/.hoodie/hoodie.properties not found: No such "
            "file or directory (os error 2)": "TABLE_NOT_FOUND",
            "Config error: Config 'hoodie.table.name' not found": "TABLE_NOT_READABLE",
            "Failed to load credentials: profile not found": "TABLE_NOT_READABLE",
            "Storage error: Access Denied (s3://k:v@b) private": "TABLE_NOT_READABLE",
        }
        for message, expected in cases.items():
            fake = mock.Mock()
            fake.HudiTable.side_effect = HudiCoreError(message)
            with self.subTest(message=message), mock.patch.dict(sys.modules, {"hudi": fake}):
                out, code = run_tool(lambda a: lt.open_hudi_table("/t") and lt.result(["x"], []))
                assert_contract(out, code)
                self.assertEqual(out["error"]["code"], expected)
                self.assertNotIn("k:v", out["error"]["message"])
                self.assertNotIn("private", out["error"]["message"])

    def test_non_hudi_exception_while_opening_is_a_tool_error(self):
        fake = mock.Mock()
        fake.HudiTable.side_effect = TypeError("'int' object is not an instance of 'str'")
        with mock.patch.dict(sys.modules, {"hudi": fake}):
            out, code = run_tool(lambda a: lt.open_hudi_table("/t") and lt.result(["x"], []))
        assert_contract(out, code)
        self.assertEqual(out["error"]["code"], "TOOL_ERROR")

    def test_hudi_call_maps_errors_after_opening(self):
        def fails():
            raise HudiCoreError("Storage error: Generic S3 error: timeout")
        out, code = run_tool(lambda a: lt.hudi_call("listing file slices", fails))
        assert_contract(out, code)
        self.assertEqual(out["error"]["code"], "TABLE_NOT_READABLE")
        self.assertIn("listing file slices", out["error"]["message"])

    def test_table_identity_and_options_drop_the_base_path(self):
        table = mock.Mock()
        table.hudi_options.return_value = {"hoodie.base.path": "s3://u:p@b/t",
                                           "hoodie.table.name": "t",
                                           "hoodie.table.type": "MERGE_ON_READ",
                                           "hoodie.table.version": "8"}
        self.assertNotIn("hoodie.base.path", lt.table_options(table))
        self.assertEqual(lt.table_identity(table), {"format": "hudi", "name": "t",
                                                    "type": "MERGE_ON_READ", "version": "8"})

    def test_native_panic_and_stray_output_keep_one_json_line(self):
        class PanicException(BaseException):
            pass

        def panics(args):
            print("noise from the tool")
            raise PanicException("thread panicked at s3://u:pw@b")
        out, code = run_tool(panics)
        assert_contract(out, code)
        self.assertEqual(out["error"]["code"], "TOOL_ERROR")
        self.assertNotIn("pw", json.dumps(out))

        def prints(args):
            print("more noise")
            return lt.result(["x"], [[1]])
        out, code = run_tool(prints)
        assert_contract(out, code)

    def test_version_option_is_a_usage_result(self):
        parser = lt.Parser(prog="sample_tool.py")
        parser.add_argument("--version", action="version", version="1.0")
        out, code = run_tool(lambda a: lt.result(["x"], []), ["--version"], parser)
        assert_contract(out, code)
        self.assertEqual(out["rows"], [["1.0"]])

    def test_secret_pairs_are_masked(self):
        rows = [["fs.s3a.secret.key", "SEKRET1"], ["hoodie.table.name", "t"],
                ["fs.s3a.encryption.key", "SEKRET2"], ["parquet.encryption.key.list", "SEKRET3"],
                ["fs.azure.sas.c.a.blob.core.windows.net", "SEKRET4"]]
        out, code = run_tool(lambda a: lt.result(["property", "value"], rows,
                                                 secret_pairs=("property", "value")))
        assert_contract(out, code)
        self.assertNotIn("SEKRET", json.dumps(out))
        self.assertEqual(out["rows"][1], ["hoodie.table.name", "t"])

    def test_struct_values_are_data(self):
        struct = {"input_tokens": 12, "token_count": 3, "secret_santa": "bob"}
        out, code = run_tool(lambda a: lt.result(["s"], [[struct]]))
        assert_contract(out, code)
        self.assertEqual(out["rows"][0][0], struct)

    def test_rows_must_be_sequences(self):
        for rows in ([{"id": 1}], ["ab"], [1], [b"ab"], [{1}]):
            with self.subTest(rows=rows):
                out, code = run_tool(lambda a, rows=rows: lt.result(["id"], rows))
                assert_contract(out, code)
                self.assertEqual(out["error"]["code"], "TOOL_ERROR")

    def test_blank_call_and_unicode_digits_are_refused(self):
        with self.assertRaises(ValueError):
            lt.ToolError("TOOL_ERROR", "m", "r", call=" ")
        with self.assertRaises(ValueError):
            lt.gap("c", "apache/hudi#\u0661\u0662", "d")
        with self.assertRaises(lt.argparse.ArgumentTypeError):
            lt.instant_time("\uff12" * 14)

    def test_secret_option_values_are_not_echoed_in_any_error(self):
        parser = lt.Parser(prog="sample_tool.py")
        parser.add_argument("--token", type=int)
        parser.add_argument("--password", choices=["a"])
        parser.add_argument("-k", "--api-key", type=int)
        parser.add_argument("--auth", dest="credential", type=int)
        parser.add_argument("--tokens", nargs=2, type=int)
        for argv in (["--token", "sk-live-SEKRET"], ["--password", "SEKRET"],
                     ["--token=sk SEKRET"], ["-k", "SEKRET"], ["-kSEKRET"],
                     ["--auth", "SEKRET"], ["--tokens", "1", "SEKRET"],
                     ["--token", "SEK\\tRET'\"x"]):
            with self.subTest(argv=argv):
                out, code = run_tool(lambda a: lt.result(["x"], []), argv, parser)
                assert_contract(out, code)
                self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT")
                self.assertNotIn("SEKRET", json.dumps(out))

    def test_rows_may_be_a_generator_and_long_cells_are_fast(self):
        out, code = run_tool(lambda a: lt.result(["a"], ([i] for i in range(2))))
        assert_contract(out, code)
        self.assertEqual(out["rows"], [[0], [1]])
        started = time.monotonic()
        lt.result(["a"], [["s://u:" * 30000], ["s://u:" + "@a" * 30000]])
        for text in ("a." * 4000, "a-" * 50000, "token." * 20000, "--token." * 20000):
            lt.redact(text)
            lt.redact_uri(text)
        self.assertLess(time.monotonic() - started, 3)

    def test_data_starting_like_a_secret_key_is_kept(self):
        values = ["token_count=5", "secret_santa=yes", "signature=John Smith"]
        out, code = run_tool(lambda a: lt.result(["x"], [[v] for v in values]))
        assert_contract(out, code)
        self.assertEqual([r[0] for r in out["rows"]], values)

    def test_secret_arguments_are_not_echoed(self):
        parser = lt.Parser(prog="sample_tool.py")
        out, code = run_tool(lambda a: lt.result(["x"], []),
                             ["--secret-key", "SEKRET1", "--password", "SEKRET2"], parser)
        assert_contract(out, code)
        self.assertEqual(out["error"]["code"], "INVALID_ARGUMENT")
        self.assertNotIn("SEKRET", json.dumps(out))

    def test_non_utf8_text_is_valid_json_text(self):
        out, code = run_tool(lambda a: lt.result(["x"], [], warnings=["bad \udcff byte"]))
        assert_contract(out, code)
        self.assertNotIn("\\udc", json.dumps(out, ensure_ascii=False))
        "".join(out["warnings"]).encode("utf-8")

    def test_the_real_stdout_holds_only_the_json(self):
        script = ("import os, sys\nsys.path.insert(0, %r)\nimport lakehouse_tool as lt\n"
                  "def execute(args):\n    os.write(1, b'native noise\\n')\n"
                  "    print('python noise')\n    return lt.result(['x'], [[1]])\n"
                  "code = lt.run('sample_tool', lt.Parser(prog='t'), execute, [])\n"
                  "print('after')\nsys.exit(code)\n" % str(Path(lt.__file__).parent))
        done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True,
                              check=False)
        lines = done.stdout.splitlines()
        self.assertEqual(len(lines), 2, done.stdout)
        assert_contract(json.loads(lines[0]), done.returncode)
        self.assertEqual(lines[1], "after")
        self.assertIn("native noise", done.stderr)
        self.assertIn("python noise", done.stderr)

    def test_hudi_defaults_conf_is_not_read_as_table_properties(self):
        seen = {}

        def open_table(path, options):
            seen["conf"] = os.environ.get("HUDI_CONF_DIR")
            return mock.Mock()
        fake = mock.Mock()
        fake.HudiTable.side_effect = open_table
        with mock.patch.dict(sys.modules, {"hudi": fake}), \
                mock.patch.dict(os.environ, {"HUDI_CONF_DIR": "/conf"}):
            lt.open_hudi_table("/t")
            self.assertEqual(os.environ["HUDI_CONF_DIR"], "/conf")
        self.assertIsNone(seen["conf"])

    def test_data_values_are_not_over_redacted(self):
        values = ["struct<password:string>", "basic compaction", "s3://b/t?versionId=3"]
        out, code = run_tool(lambda a: lt.result(["x"], [[v] for v in values]))
        assert_contract(out, code)
        self.assertEqual([r[0] for r in out["rows"]], values)

    def test_old_table_versions_are_unsupported(self):
        fake = mock.Mock()
        fake.HudiTable.side_effect = HudiCoreError("Unsupported table version: 5")
        with mock.patch.dict(sys.modules, {"hudi": fake}):
            out, code = run_tool(lambda a: lt.open_hudi_table("/t") and lt.result(["x"], []))
        assert_contract(out, code)
        self.assertEqual(out["error"]["code"], "UNSUPPORTED_TABLE_VERSION")
        self.assertIn("version 5", out["error"]["message"])

    def test_properties_of_an_unsupported_table_drop_the_options_passed(self):
        stored = {"hoodie.table.name": "t", "hoodie.table.type": "copy_on_write",
                  "hoodie.table.version": "10"}

        def open_table(path, options):
            if not options:
                raise HudiCoreError("Only support table version 6, 8, and 9. Found: 10")
            table = mock.Mock()
            table.hudi_options.return_value = dict(stored, **options,
                                                   **{"hoodie.base.path": path})
            return table
        fake = mock.Mock()
        fake.HudiTable.side_effect = open_table
        with mock.patch.dict(sys.modules, {"hudi": fake}):
            table, unsupported = lt.open_hudi_properties("/t")
        self.assertEqual(unsupported.code, "UNSUPPORTED_TABLE_VERSION")
        self.assertEqual(lt.table_options(table), stored)
        self.assertEqual(lt.table_identity(table)["type"], "COPY_ON_WRITE")

    def test_gap_is_validated(self):
        for args in (("", "apache/hudi#1", "d"), ("c", "#1", "d"), ("c", "apache/hudi#1\n", "d")):
            with self.subTest(args=args), self.assertRaises(ValueError):
                lt.gap(*args)

    def test_read_table_version_reports_the_gap_when_hudi_rs_lacks_it(self):
        fake = mock.Mock(spec=["HudiTable", "__version__"])
        with mock.patch.dict(sys.modules, {"hudi": fake}):
            version, missing = lt.read_table_version("/t")
        self.assertIsNone(version)
        self.assertEqual(missing["tracked_in"], "apache/hudi#21224")


class HeaderTest(unittest.TestCase):

    HEAD = "# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no\n"
    HELPER_HEAD = "# Tool helper: shared code\n"
    MAIN = "\nif __name__ == \"__main__\":\n    pass\n"

    @staticmethod
    def header(cls, formats, backends, spark):
        return "# Tool: %s | Formats: %s | Backends: %s | Benefits from Spark: %s\n" % (
            cls, formats, backends, spark)

    def test_header_rules(self):
        h = self.header
        cases = {
            self.HEAD: [],
            h("data", "Hudi, Iceberg", "python, spark", "yes"): [],
            h("data-action", "Iceberg", "spark", "yes"): [],
            "": [],
            self.MAIN: ["no '# Tool:' header"],
            "#!/usr/bin/env python3\n# Licensed\n\n" + self.HEAD: [],
            self.HELPER_HEAD: [],
            "# Tool helper:\n": ["malformed"],
            self.HEAD + self.HELPER_HEAD: ["2 header lines"],
            "x = 1\n" + self.HEAD + self.MAIN: ["no '# Tool:' header"],
            "x = 1\n": [],
            "#!/usr/bin/env python3\nx = 1\n": ["no '# Tool:' header"],
            "import sys\nsys.exit(main())\n": ["no '# Tool:' header"],
            h("data-action", "Hudi", "spark", "no"): ["benefits from Spark"],
            "# Tool: metadata | Formats: Hudi | Backends: python\n": ["malformed"],
            h("metadata", "Hudi", "python, spark", "no"): ["python only"],
            h("data", "Hudi", "python", "no"): ["benefits from Spark"],
            h("data-action", "Hudi", "python", "yes"): ["spark back end"],
            self.HEAD + self.HEAD: ["2 header lines"],
            '"""Doc."""\n' + self.HEAD + self.MAIN: ["no '# Tool:' header"],
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                found = headers.header_problems(text)
                self.assertEqual(len(found), len(expected), found)
                for fragment, problem in zip(expected, found):
                    self.assertIn(fragment, problem)

    def test_scan_finds_tools_without_header_and_differing_helpers(self):
        with tempfile.TemporaryDirectory() as root:
            for skill, body in (("a", self.HEAD + self.MAIN), ("b", self.MAIN), ("c", "x = 1\n")):
                scripts = Path(root, skill, "scripts")
                scripts.mkdir(parents=True)
                (scripts / "tool.py").write_text(body)
            Path(root, "a", "scripts", headers.HELPER).write_text(self.HELPER_HEAD + "one = 1\n")
            Path(root, "b", "scripts", headers.HELPER).write_text(self.HELPER_HEAD + "two = 2\n")
            Path(root, "a", "scripts", "run.sh").write_text("#!/bin/sh\n")
            Path(root, "a", "scripts", "notes.txt").write_text("text\n")
            Path(root, "a", "scripts", "bad.py").write_bytes(
                b"\xff\xfe x = 1\nif __name__ == '__main__':\n    pass\n")
            found = headers.problems(root)
        self.assertEqual(len(found), 4, found)
        self.assertIn("a/scripts/bad.py: no '# Tool:' header", found[0])
        self.assertIn("a/scripts/run.sh: a runnable file", found[1])
        self.assertIn("b/scripts/tool.py: no '# Tool:' header", found[2])
        self.assertIn("differ", found[3])

    def test_tools_are_found_however_they_start(self):
        bodies = ["if __name__=='__main__':\n    pass\n",
                  "if '__main__' == __name__:\n    pass\n",
                  "try:\n    if __name__ == \"__main__\":\n        pass\n"
                  "except Exception:\n    pass\n",
                  "sys.exit(lt.run(\"t\", parser(), execute))\n"]
        with tempfile.TemporaryDirectory() as root:
            scripts = Path(root, "s", "scripts", "sub")
            scripts.mkdir(parents=True)
            for i, body in enumerate(bodies):
                (scripts / ("tool%d.py" % i)).write_text(body)
            (scripts / "helper.py").write_text(self.HELPER_HEAD + "def run(x):\n    return x\n")
            found = headers.problems(root)
        self.assertEqual(len(found), len(bodies), found)
        self.assertNotIn("helper.py", " ".join(found))

    def test_a_tool_needs_the_helper_beside_it_and_a_bom_is_allowed(self):
        with tempfile.TemporaryDirectory() as root:
            scripts = Path(root, "s", "scripts")
            scripts.mkdir(parents=True)
            (scripts / "tool.py").write_text("\ufeff" + self.HEAD + "import lakehouse_tool\n",
                                             encoding="utf-8")
            found = headers.problems(root)
            self.assertEqual(len(found), 1, found)
            self.assertIn("no copy of it", found[0])
            (scripts / headers.HELPER).write_text(self.HELPER_HEAD)
            self.assertEqual(headers.problems(root), [])

    def test_runnable_scripts_are_found_however_they_run(self):
        for text in ("raise SystemExit(main())\n", "main()\n",
                     "from sys import exit\nexit(main())\n", "import sys\nsys.exit (0)\n",
                     "import os\nos._exit(0)\n", "#!/usr/bin/env python3\n",
                     "if __name__ in ('__main__',):\n    pass\n",
                     "try:\n    import x\nexcept ImportError:\n    run()\n"):
            with self.subTest(text=text):
                self.assertTrue(headers.runnable(text))
        for text in ('"""Doc."""\nimport sys\n\n\ndef die():\n    sys.exit(1)\n',
                     "try:\n    import x\nexcept ImportError:\n    x = None\n",
                     "X = 1\nclass A:\n    pass\n"):
            with self.subTest(text=text):
                self.assertFalse(headers.runnable(text))

    def test_helper_imports_in_any_form_are_found(self):
        for text in ("import os, lakehouse_tool\n", "from . import lakehouse_tool\n",
                     "import a.lakehouse_tool\n", "from a.lakehouse_tool import run\n",
                     "try:\n    import lakehouse_tool as lt\nexcept ImportError:\n    pass\n",
                     "importlib.import_module('lakehouse_tool')\n"):
            with self.subTest(text=text):
                self.assertTrue(headers.imports_helper(text))
        self.assertFalse(headers.imports_helper('"""Unlike from lakehouse_tool import x."""\n'
                                                "import os\n"))

    def test_nothing_to_check_fails(self):
        with tempfile.TemporaryDirectory() as root, contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(headers.main(["check", root]), 1)
            self.assertEqual(headers.main(["check", str(Path(root, "missing"))]), 1)

    def test_repository_tools_have_headers(self):
        self.assertEqual(headers.problems(HERE.parents[2] / "skills"), [])


if __name__ == "__main__":
    unittest.main()
