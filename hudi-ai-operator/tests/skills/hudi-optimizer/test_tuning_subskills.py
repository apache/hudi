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
"""Run the tool calls documented in the tuning sub-skills. See tuning-scenarios.md for agent judgements."""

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
INSTRUCTIONS = SKILLS / "hudi-optimizer" / "sub-skills"
TOOLS = Path(os.environ.get("HUDI_TEST_SKILLS", SKILLS)).resolve()
SUBSKILLS = ("layout-tuning", "index-selection", "table-service-tuning")
# Defaults the instructions rely on.
DEFAULTS = {
    "hoodie.compact.inline.max.delta.commits": "5",
    "hoodie.clean.commits.retained": "10",
    "hoodie.record.index.update.partition.path": "false",
}


def requires(skill, *files):
    missing = [name for name in files if not (TOOLS / skill / name).is_file()]
    return unittest.skipIf(bool(missing), f"Install {', '.join(missing)} or set HUDI_TEST_SKILLS")


def read(name):
    return (INSTRUCTIONS / f"{name}.md").read_text(encoding="utf-8")


def example(name):
    (block,) = re.findall(r"```json\n(.*?)```", read(name), re.DOTALL)
    return json.loads(block)["bundle"]["writer"]


class TestDocuments(unittest.TestCase):
    def test_links_resolve(self):
        for path in sorted(INSTRUCTIONS.glob("*.md")):
            for target in re.findall(r"\]\(([^)#]+)[^)]*\)", path.read_text(encoding="utf-8")):
                with self.subTest(source=path.name, target=target):
                    self.assertTrue((path.parent / target).is_file())

    def test_index_lists_every_subskill(self):
        self.assertCountEqual(re.findall(r"\| \[([\w-]+)\]\(\1\.md\) \|", read("README")), SUBSKILLS)
        self.assertCountEqual([p.stem for p in INSTRUCTIONS.glob("*.md") if p.name != "README.md"], SUBSKILLS)

    def test_examples_combine(self):
        examples = [example(name) for name in SUBSKILLS]
        self.assertEqual(len({k for e in examples for k in e}), sum(map(len, examples)))
        for value in (v for e in examples for v in e.values()):
            self.assertIsInstance(value, str)


class TestTools(unittest.TestCase):
    def invoke(self, name, tool, partitioned=False, **inputs):
        """Run the documented command without a shell."""
        (line,) = [s for s in read(name).splitlines() if s.startswith("python3 ") and f"/{tool}.py" in s
                   and ("--partitioned" in s) == partitioned]
        for key in inputs:
            self.assertIn(f'"${key}"', line)
        paths = {"optimizer_dir": TOOLS / "hudi-optimizer", "config_dir": TOOLS / "hudi-config-consultant"}
        args = [Template(word).substitute(paths, **inputs) for word in shlex.split(line)[1:]]
        with tempfile.TemporaryDirectory(prefix="tuning tests ") as caller:
            done = subprocess.run([sys.executable, "-B", *args], cwd=caller, capture_output=True, text=True, check=False)
        data = json.loads(done.stdout)
        self.assertEqual(done.returncode, 0, data)
        (row,) = data["rows"]
        return dict(zip(data["columns"], row, strict=True))

    @requires("hudi-optimizer", "scripts/index_sizing.py")
    def test_index_sizing(self):
        row = self.invoke("index-selection", "index_sizing", records=10**9)
        self.assertIsNone(row["bound"])
        index = example("index-selection")
        for bound in ("min", "max"):
            key = f"hoodie.metadata.global.record.level.index.{bound}.filegroup.count"
            self.assertEqual(index[key], str(row["estimatedGroups"]))
        # A partition that needs more than Hudi's default maximum of 10 groups must not be capped.
        row = self.invoke("index-selection", "index_sizing", partitioned=True, records=2 * 10**8)
        self.assertEqual((row["scope"], row["estimatedGroups"], row["bound"]), ("partition", 17, None))
        row = self.invoke("index-selection", "index_sizing", partitioned=True, records=5 * 10**7)
        self.assertEqual((row["estimatedGroups"], row["bound"]), (4, None))
        row = self.invoke("index-selection", "index_sizing", records=10**12)
        self.assertEqual(row["bound"], "maximum")

    @requires("hudi-config-consultant", "scripts/config_lookup.py", "config-catalog.json")
    def test_documented_settings_and_defaults(self):
        keys = {key for name in SUBSKILLS for key in re.findall(r"\bhoodie(?:\.[a-z0-9_]+)+", read(name))}
        for key in sorted(keys | DEFAULTS.keys()):
            with self.subTest(key=key):
                row = self.invoke("README", "config_lookup", key=key)
                self.assertEqual(row["key"], key)
                if key in DEFAULTS:
                    self.assertEqual(str(row["effectiveDefault"]["value"]).lower(), DEFAULTS[key])


if __name__ == "__main__":
    unittest.main()
