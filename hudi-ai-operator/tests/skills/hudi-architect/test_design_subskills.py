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
"""Run the tool calls documented in the design sub-skills. See design-scenarios.md for agent judgements."""

import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from string import Template

SKILLS = Path(__file__).resolve().parents[3] / "skills"
INSTRUCTIONS = SKILLS / "hudi-architect" / "sub-skills"
TOOLS = Path(os.environ.get("HUDI_TEST_SKILLS", SKILLS)).resolve()
SCHEMA = TOOLS / "hudi-architect" / "references" / "requirements.schema.json"
# Sub-skills that end with an example of what they add to design.json.
FRAGMENTS = ("key-design.md", "concurrency-design.md", "catalog-design.md")
MIB = 1024**2
TIB = 1024**4


def requires(skill, *files):
    missing = [name for name in files if not (TOOLS / skill / name).is_file()]
    return unittest.skipIf(bool(missing), f"Install {', '.join(missing)} or set HUDI_TEST_SKILLS")


def json_blocks(name):
    text = (INSTRUCTIONS / name).read_text(encoding="utf-8")
    return [json.loads(block) for block in re.findall(r"```json\n(.*?)```", text, re.DOTALL)]


class TestDocuments(unittest.TestCase):
    def test_links_and_anchors_resolve(self):
        for path in sorted(INSTRUCTIONS.glob("*.md")):
            for target in re.findall(r"\]\(([^)]+)\)", path.read_text(encoding="utf-8")):
                file, _, anchor = target.partition("#")
                with self.subTest(source=path.name, target=target):
                    linked = (path.parent / file).resolve() if file else path
                    self.assertTrue(linked.is_file())
                    if anchor:
                        headings = re.findall(r"^#+ (.+)$", linked.read_text(encoding="utf-8"), re.MULTILINE)
                        slugs = {re.sub(r"[^\w\- ]", "", h.lower()).replace(" ", "-") for h in headings}
                        self.assertIn(anchor, slugs)

    def test_index_lists_every_subskill(self):
        listed = re.findall(r"\| \[([\w-]+)\]\(\1\.md\) \|", (INSTRUCTIONS / "README.md").read_text(encoding="utf-8"))
        self.assertCountEqual(listed, [p.stem for p in INSTRUCTIONS.glob("*.md") if p.name != "README.md"])

    def test_json_examples_parse(self):
        for name in ("README.md", "requirements-intake.md", *FRAGMENTS):
            with self.subTest(source=name):
                self.assertTrue(json_blocks(name))


class TestTools(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="design tests ")
        self.addCleanup(directory.cleanup)
        self.caller = Path(directory.name)

    def execute(self, args):
        # Keep the user's catalog and cloud configuration out of the lookups.
        env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "HIVE_", "HADOOP_"))}
        env.update(HOME=str(self.caller), AWS_EC2_METADATA_DISABLED="true")
        done = subprocess.run([sys.executable, "-B", *map(str, args)], cwd=self.caller, env=env,
                              capture_output=True, text=True, check=False)
        data = json.loads(done.stdout)
        self.assertEqual(done.returncode, 0, data)
        return data

    def invoke(self, skill, tool, options, **inputs):
        """Run the documented command that uses exactly these options, without a shell."""
        lines = (INSTRUCTIONS / f"{skill}.md").read_text(encoding="utf-8").splitlines()
        (line,) = [s for s in lines if s.startswith("python3 ") and f"/{tool}.py" in s
                   and set(re.findall(r"--[\w-]+", s)) == set(options)]
        for name in inputs:
            self.assertRegex(line, rf'"[^" ]*\${name}\b[^" ]*"')
        paths = {"architect_dir": TOOLS / "hudi-architect", "optimizer_dir": TOOLS / "hudi-optimizer",
                 "config_dir": TOOLS / "hudi-config-consultant", "hudi_tools_dir": TOOLS / "lakehouse-hudi-tools"}
        return self.execute([Template(word).substitute(paths, **inputs) for word in shlex.split(line)[1:]])

    @staticmethod
    def row(data):
        (row,) = data["rows"]
        return dict(zip(data["columns"], row, strict=True))

    @requires("hudi-architect", "scripts/design_render.py", "references/requirements.schema.json")
    def test_examples_render(self):
        """The example requirements must match the schema, and each design fragment must be accepted."""
        (facts,) = json_blocks("requirements-intake.md")
        (self.caller / "requirements.json").write_text(json.dumps(facts), encoding="utf-8")
        (skeleton,) = json_blocks("README.md")
        fragments = [json_blocks(name)[0] for name in FRAGMENTS]
        # A complete design merges the fragments, so they must not contradict each other.
        merged = {"writer": {k: v for part in fragments for k, v in part["bundle"]["writer"].items()}}
        self.assertEqual(len(merged["writer"]), sum(len(part["bundle"]["writer"]) for part in fragments))
        for design in (skeleton, {"decisions": ["Key by order_id."], "bundle": merged}):
            with self.subTest(design=design):
                (self.caller / "design.json").write_text(json.dumps(design), encoding="utf-8")
                row = self.row(self.invoke("design-review", "design_render", ["--requirements", "--design"],
                                           requirements="requirements.json", design="design.json"))
                self.assertIn("orders", row["decisionRecord"])
                self.assertEqual(row["bundle"], design["bundle"])

    @requires("hudi-architect", "references/requirements.schema.json")
    def test_intake_covers_the_schema(self):
        """A required field that the intake never asks for would only fail when the design is rendered."""
        text = (INSTRUCTIONS / "requirements-intake.md").read_text(encoding="utf-8")
        for field in json.loads(SCHEMA.read_text(encoding="utf-8"))["required"]:
            with self.subTest(field=field):
                self.assertIn(f"`{field}`", text)

    @requires("hudi-architect", "scripts/key_profile.py")
    def test_key_profile_local(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        sample = self.caller / "orders sample.parquet"
        pq.write_table(pa.table({"order_id": ["a", "a", "b", None], "event_id": ["1", "2", "3", "4"]}), sample)
        for key, nulls, duplicates, unique in [("order_id", 1, 1, False), ("event_id", 0, 0, True)]:
            with self.subTest(key=key):
                row = self.row(self.invoke("key-design", "key_profile", ["--parquet", "--key"], sample=sample, key=key))
                self.assertEqual((row["nullKeyRows"], row["duplicateRows"], row["unique"]), (nulls, duplicates, unique))

    @requires("hudi-architect", "scripts/key_profile.py")
    def test_key_profile_spark_reply(self):
        """The reply is written the way the instructions describe it."""
        inputs = {"source": "db.orders", "key": "order_id"}
        plan = self.invoke("key-design", "key_profile", ["--table", "--key"], **inputs)
        self.assertEqual([row[0] for row in plan["rows"]], ["profile"])
        reply = {"request": plan["request"], "results": {"profile": [{"total": 9, "complete": 8, "cardinality": 7}]}}
        (self.caller / "reply.json").write_text(json.dumps(reply), encoding="utf-8")
        row = self.row(self.invoke("key-design", "key_profile", ["--table", "--key", "--result"],
                                   reply="reply.json", **inputs))
        self.assertEqual((row["nullKeyRows"], row["duplicateRows"], row["unique"]), (1, 1, False))

    @requires("hudi-optimizer", "scripts/partition_estimate.py")
    def test_partition_estimate(self):
        options = ["--cardinality", "--time-buckets", "--data-bytes"]
        for cardinality, buckets, size, count, too_fine in [
            (1, 1095, 2 * TIB, 1095, False),
            (1, 1095, 50 * 1024 * MIB, 1095, True),
            (200, 1095, 2 * TIB, 219000, True),
        ]:
            with self.subTest(cardinality=cardinality, size=size):
                row = self.row(self.invoke("partition-design", "partition_estimate", options,
                                           cardinality=cardinality, buckets=buckets, bytes=size))
                self.assertEqual((row["partitionCount"], row["overPartitioned"]), (count, too_fine))

    @requires("hudi-config-consultant", "scripts/config_lookup.py", "config-catalog.json")
    def test_documented_settings_exist(self):
        """Look up every key the two sub-skills put in a bundle or tell the agent to set."""
        keys = set()
        for name in FRAGMENTS[1:]:
            keys.update(re.findall(r"\bhoodie(?:\.[a-z0-9_]+)+", (INSTRUCTIONS / name).read_text(encoding="utf-8")))
        for key in sorted(keys):
            with self.subTest(key=key):
                row = self.row(self.invoke("concurrency-design", "config_lookup", ["--engine", "--key"], key=key))
                self.assertEqual(row["key"], key)

    @requires("hudi-config-consultant", "scripts/config_review.py", "config-catalog.json")
    def test_settings_review(self):
        """The combined examples must be clean, and the documented codes must appear for a faulty design."""
        table_type = "hoodie.datasource.write.table.type"
        writer = {k: v for name in FRAGMENTS for k, v in json_blocks(name)[0]["bundle"]["writer"].items()}
        archival = {"hoodie.clean.commits.retained": "40", "hoodie.keep.min.commits": "20"}
        for change, table, codes in [
            ({}, {"hoodie.table.name": "orders"}, set()),
            ({"hoodie.index.typ": "BLOOM"}, {"hoodie.table.name": "orders"}, {"UNKNOWN_KEY"}),
            ({table_type: "COPY_ON_WRITE"}, {"hoodie.table.type": "MERGE_ON_READ"}, {"CONTRADICTION"}),
            (archival, {"hoodie.table.name": "orders"}, {"RETENTION_WARNING"}),
        ]:
            with self.subTest(change=change):
                (self.caller / "writer.json").write_text(json.dumps(writer | change), encoding="utf-8")
                (self.caller / "table.json").write_text(json.dumps(table), encoding="utf-8")
                data = self.invoke("design-review", "config_review", ["--engine", "--writer-props", "--table-config"],
                                   writer="writer.json", table="table.json")
                self.assertEqual({row[data["columns"].index("code")] for row in data["rows"]}, codes)

    @requires("lakehouse-hudi-tools", "scripts/catalog_lookup.py")
    def test_catalog_lookup_without_a_catalog(self):
        """With no catalog configured the name must stay unknown, not look free."""
        data = self.invoke("catalog-design", "catalog_lookup", ["--table"], database="sales", table="orders")
        found = {row[data["columns"].index("status")] for row in data["rows"]}
        self.assertTrue(found)
        self.assertLessEqual(found, {"not_configured", "client_missing", "unreachable"})


if __name__ == "__main__":
    unittest.main()
