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

"""Contract and behavior checks for the metadata scripts."""

import contextlib
import io
import json
import sys
import tempfile
import unittest
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from jsonschema import Draft202012Validator

SCRIPTS = Path(__file__).resolve().parents[3] / "skills" / "hudi-mdt-health" / "scripts"
sys.path.insert(0, str(SCRIPTS))

CONTRACT = Draft202012Validator(
    {
        "type": "object",
        "required": ["command", "engine"],
        "properties": {
            "command": {"type": "string"},
            "engine": {"enum": ["python", "spark", "hudi-cli"]},
            "table": {"type": "object", "required": ["name", "type", "path", "version"]},
            "columns": {"type": "array", "uniqueItems": True, "items": {"type": "string"}},
            "rows": {"type": "array", "items": {"type": "object"}},
            "row_count": {"type": "integer", "minimum": 0},
            "total_rows": {"type": "integer", "minimum": 0},
            "truncated": {"type": "boolean"},
            "error": {
                "type": "object",
                "required": ["code", "message", "remedy"],
                "additionalProperties": {"type": "string", "minLength": 1},
            },
        },
        "oneOf": [
            {"required": ["table", "columns", "rows", "row_count", "total_rows", "truncated"]},
            {"required": ["error"]},
        ],
        "additionalProperties": False,
    }
)


def invoke(command, path, *args, error=None):
    with contextlib.redirect_stdout(io.StringIO()) as out:
        status = import_module(command).main(["--path", str(path), *map(str, args)])
    result = json.loads(out.getvalue())
    CONTRACT.validate(result)
    assert result["command"] == command
    if error:
        assert status == (3 if "call" in result["error"] else 1), result
        assert result["error"]["code"] == error, result
    else:
        assert status == 0, result
        assert result["row_count"] == len(result["rows"])
        assert result["truncated"] == (result["row_count"] < result["total_rows"])
        assert all(set(r) == set(result["columns"]) for r in result["rows"])
    return result


class TestMetadata(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name).resolve()
        self.result = self.path / "rows.json"
        self.data = Mock(base_url=self.path.as_uri())
        self.options = {
            "hoodie.table.metadata.partitions": "files,column_stats,record_index",
            "hoodie.table.name": "trips",
            "hoodie.table.version": "9",
        }
        self.data.hudi_options.return_value = self.options
        self.metadata = Mock()
        self.timeline = self.metadata.get_timeline.return_value
        self.timeline.get_completed_commits.return_value = []
        self.metadata.get_file_slices.return_value = []
        binding = patch(
            "metadata_cli.open_table", side_effect=lambda path, **opts: self.metadata if opts else self.data
        )
        self.addCleanup(binding.stop)
        binding.start()

    def save(self, *rows):
        self.result.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")

    def test_args_and_header(self):
        for script in SCRIPTS.glob("*.py"):
            if script.stem == "metadata_cli":
                continue
            with self.subTest(command=script.stem):
                header = script.read_text(encoding="utf-8")
                self.assertIn('dependencies = ["hudi==0.7.0"]', header)
                self.assertIn(
                    "Benefits from Spark: " + ("yes" if script.stem == "metadata_validate_files" else "no"), header
                )
                invoke(script.stem, self.path, "--limit", "0", error="INVALID_ARGUMENT")
        invoke("metadata_list_files", self.path, "--partition", "../foo", error="INVALID_ARGUMENT")
        invoke("metadata_stats", "s3://user:secret@bucket/a", error="INVALID_ARGUMENT")
        invoke("metadata_list_files", self.path, "--partition", "a'b", error="INVALID_ARGUMENT")

    def test_disabled(self):
        self.options.clear()
        self.assertFalse(invoke("metadata_stats", self.path)["rows"][0]["enabled"])
        self.assertFalse(invoke("metadata_partitions", self.path)["rows"])
        self.assertFalse(invoke("index_defs_read", self.path)["rows"])
        invoke("metadata_list_files", self.path, "--partition", "", error="CAPABILITY_NOT_AVAILABLE")
        invoke("record_index_lookup", self.path, "--key", "k", error="CAPABILITY_NOT_AVAILABLE")
        invoke("bootstrap_mapping_show", self.path, error="CAPABILITY_NOT_AVAILABLE")
        self.metadata.get_file_slices.assert_not_called()

    def test_latest_slices_and_compaction(self):
        self.metadata.get_file_slices.return_value = [
            Mock(
                partition_path=p,
                file_id="live",
                base_file_name="base",
                log_file_names=["log"],
                total_size_bytes=Mock(return_value=50),
            )
            for p in ("files", "record_index")
        ]
        self.timeline.get_completed_commits.return_value = [SimpleNamespace(timestamp=t) for t in ("4", "3", "1")]
        stats = [{"fileId": "live"}]
        self.timeline.get_instant_metadata_in_json.side_effect = [
            '{"operationType":"INSERT"}',
            json.dumps({"operationType": "COMPACT", "partitionToWriteStats": {"record_index": stats}}),
        ]
        result = invoke("metadata_partitions", self.path)["rows"]
        self.assertEqual(
            result[-1], {"partition": "record_index", "file_group_count": 1, "compaction_instant": "3"}
        )
        self.timeline.get_completed_commits.assert_called_once_with(desc=True)
        self.assertEqual(result[1]["file_group_count"], 1)
        output = invoke("metadata_stats", self.path, "--limit", "2")
        self.assertTrue(output["truncated"])
        self.assertEqual(output["rows"][1]["file_count"], 2)
        self.assertEqual(output["rows"][1]["total_size_bytes"], 100)

    def test_record_index_includes_shards_untouched_by_compaction(self):
        self.metadata.get_file_slices.return_value = [
            Mock(partition_path="record_index", file_id=key) for key in ("a", "b", "b", "c")
        ]
        record = invoke("metadata_partitions", self.path)["rows"][-1]
        self.assertEqual(record, {"partition": "record_index", "file_group_count": 3, "compaction_instant": None})
        self.timeline.get_completed_commits.return_value = [SimpleNamespace(timestamp="2")]
        for stats in ({"record_index": [{"fileId": "a"}]}, {}):
            with self.subTest(stats=stats):
                self.timeline.get_instant_metadata_in_json.return_value = json.dumps(
                    {"operationType": "COMPACT", "partitionToWriteStats": stats}
                )
                record = invoke("metadata_partitions", self.path, "--require-compaction")["rows"][-1]
                self.assertEqual(record["file_group_count"], 3)
                self.assertEqual(record["compaction_instant"], "2")

    def test_compaction_unavailable(self):
        self.assertIsNone(invoke("metadata_partitions", self.path)["rows"][-1]["file_group_count"])
        invoke("metadata_partitions", self.path, "--require-compaction", error="INSTANT_NOT_FOUND")
        self.timeline.get_completed_commits.return_value = [SimpleNamespace(timestamp="2")]
        self.timeline.get_instant_metadata_in_json.return_value = (
            '{"operationType":"COMPACT","partitionToWriteStats":{}}'
        )
        self.assertIsNone(invoke("metadata_partitions", self.path)["rows"][-1]["file_group_count"])

    def test_incomplete_version_six_slices(self):
        self.options["hoodie.table.version"] = "6"
        self.timeline.get_completed_deltacommits.return_value = [SimpleNamespace(timestamp="3")]
        self.timeline.get_instant_metadata_in_json.return_value = json.dumps(
            {"partitionToWriteStats": {"files": [{"path": "files/missing"}]}}
        )
        invoke("metadata_stats", self.path, error="CAPABILITY_NOT_AVAILABLE")
        invoke("metadata_partitions", self.path, error="CAPABILITY_NOT_AVAILABLE")

    def test_wide_listing(self):
        self.save(*({"file_path": str(i)} for i in range(501)))
        result = invoke("metadata_list_files", self.path, "--partition", "p", "--from-json", self.result)
        self.assertEqual((result["row_count"], result["total_rows"]), (200, 501))
        self.assertTrue(result["truncated"])

    def test_custom_index_definition(self):
        self.options["hoodie.table.index.defs.path"] = "../outside"
        invoke("index_defs_read", self.path, error="INVALID_INDEX_DEFINITION")
        self.options["hoodie.table.index.defs.path"] = self.result.name
        invoke("index_defs_read", self.path, error="INDEX_DEFINITION_NOT_FOUND")
        self.save(
            {
                "indexDefinitions": {
                    "record_index": {
                        "indexName": "record_index",
                        "indexType": "record_index",
                        "indexOptions": {"isPartitioned": "true"},
                        "sourceFields": ["key"],
                    }
                }
            }
        )
        self.assertEqual(invoke("index_defs_read", self.path)["rows"][0]["source_columns"], ["key"])
        invoke("record_index_lookup", self.path, "--key", "k", error="INVALID_ARGUMENT")

    def test_s3a_index_definition(self):
        from pyarrow.fs import LocalFileSystem

        self.data.base_url = "s3a://bucket/path/to/trips/"
        self.options["hoodie.table.index.defs.path"] = self.result.name
        index = {"indexName": "files", "indexType": "files", "sourceFields": []}
        self.save({"indexDefinitions": {"files": index}})
        with patch("pyarrow.fs.FileSystem") as filesystem:
            filesystem.from_uri.return_value = LocalFileSystem(), str(self.path)
            result = invoke("index_defs_read", self.data.base_url)
        filesystem.from_uri.assert_called_once_with("s3://bucket/path/to/trips/")
        self.assertEqual(result["rows"][0]["index_name"], "files")

    def test_validation_guard_and_differences(self):
        for size in (None, (1, 100_000_000_001)):
            self.data.compute_table_stats.return_value = size
            invoke("metadata_validate_files", self.path, "--limit", "1", error="SCOPE_TOO_LARGE")
        invoke("metadata_validate_files", self.path, "--allow-large", error="CAPABILITY_NOT_AVAILABLE")
        body = """║ Partition │ File Name │ Is Present in FS │ Is Present in Metadata │ FS size │ Metadata size ║
║ │ a │ true  │ true  │ 0 │ 0 ║
║ │ b │ true  │ false │ 0 │ 0 ║
║ │ c │ false │ true  │ 0 │ 0 ║
║ │ d │ true  │ true  │ 1 │ 0 ║
"""
        self.result.write_text(body, encoding="utf-8")
        invoke("metadata_validate_files", self.path, "--from-cli", self.result, error="INVALID_RESULT")
        self.result.write_text(body + "╚══╝", encoding="utf-8")
        rows = invoke("metadata_validate_files", self.path, "--from-cli", self.result)["rows"]
        self.assertEqual([r["file_name"] for r in rows], ["b", "c", "d"])

    def test_file_listing_and_bad_result(self):
        args = ["--partition", "p", "--from-json", self.result, "--limit", "1"]
        self.save({"file_path": "a"}, {"file_path": "b"})
        self.assertEqual(invoke("metadata_list_files", self.path, *args)["total_rows"], 2)
        self.save({"file_path": "a"}, {"file_path": 1})
        invoke("metadata_list_files", self.path, *args, error="INVALID_RESULT")

    def test_columns_with_statistics(self):
        args = ["--partition", "", "--from-json", self.result, "--column", "a", "--column", "b"]
        self.save(
            {"file_name": "x", "column_name": "a", "null_number": 2},
            {"file_name": "x", "column_name": "b"},
            {"file_name": "y", "column_name": "b", "null_number": 0, "min_value": "1", "max_value": "2"},
        )
        rows = invoke("metadata_colstats", self.path, *args, "--file", "x", "--columns-only")["rows"]
        self.assertEqual(rows, [{"column_name": "a"}])
        self.assertEqual(invoke("metadata_colstats", self.path, *args)["rows"][1]["max_value"], "2")

    def test_lookup_requires_explicit_misses(self):
        args = ["--key", "x", "--key", "y", "--from-cli", self.result]
        self.result.write_text("║ x │ p │ f │ 123 ║\n", encoding="utf-8")
        invoke("record_index_lookup", self.path, *args, error="INVALID_RESULT")
        with self.result.open("a", encoding="utf-8") as out:
            out.write("[INFO] Record key y not found in Record Index\n")
        rows = invoke("record_index_lookup", self.path, *args)["rows"]
        self.assertEqual([row["file_id"] for row in rows], ["f", None])

    def test_bootstrap_filters(self):
        self.options["hoodie.bootstrap.base.path"] = "source"
        invoke("bootstrap_mapping_show", self.path, "--file-id", "f", error="INVALID_ARGUMENT")
        self.save(
            {
                "partition": "p",
                "file_id": "f",
                "source_base_path": "/source",
                "source_partition": "s",
                "source_file": "a",
            }
        )
        rows = invoke(
            "bootstrap_mapping_show", self.path, "--partition", "p", "--file-id", "f", "--from-json", self.result
        )["rows"]
        self.assertEqual(rows[0]["source_file"], "a")
