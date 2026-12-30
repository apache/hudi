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
"""Check the structure of the design command. See workloads.md for the end-to-end runs."""

import json
import re
import unittest
from pathlib import Path

SKILLS = Path(__file__).resolve().parents[3] / "skills"
COMMAND = SKILLS / "design" / "SKILL.md"
STREAMER = SKILLS.parents[1] / "hudi-utilities/src/main/java/org/apache/hudi/utilities/streamer/HoodieStreamer.java"
TEXT = COMMAND.read_text(encoding="utf-8")
# Each sub-skill needs the choices of the ones listed for it.
NEEDS = {
    "key-design": ["requirements-intake"],
    "partition-design": ["key-design"],
    "layout-tuning": ["partition-design"],
    "index-selection": ["key-design", "partition-design", "layout-tuning"],
    "concurrency-design": ["layout-tuning", "index-selection"],
    "table-service-tuning": ["layout-tuning", "concurrency-design"],
    "catalog-design": ["partition-design", "layout-tuning"],
}


class TestDesignCommand(unittest.TestCase):
    def test_header(self):
        _, header, _ = TEXT.split("---\n", 2)
        fields = dict(line.split(": ", 1) for line in header.strip().splitlines())
        self.assertEqual(fields["name"], COMMAND.parent.name)
        # Limit of the Agent Skills format.
        self.assertLessEqual(len(fields["description"]), 1024)

    def test_links_and_anchors_resolve(self):
        for target in re.findall(r"\]\(([^)]+)\)", TEXT):
            file, _, anchor = target.partition("#")
            with self.subTest(target=target):
                linked = (COMMAND.parent / file).resolve() if file else COMMAND
                self.assertTrue(linked.is_file())
                if anchor:
                    headings = re.findall(r"^#+ (.+)$", linked.read_text(encoding="utf-8"), re.MULTILINE)
                    self.assertIn(anchor, [h.lower().replace(" ", "-") for h in headings])

    def test_steps_follow_what_each_subskill_needs(self):
        steps = re.findall(r"^\| \d+ \| \[([\w-]+)\]", TEXT, re.MULTILINE)
        self.assertCountEqual(steps, {"requirements-intake", "design-review", *NEEDS})
        self.assertEqual((steps[0], steps[-1]), ("requirements-intake", "design-review"))
        for step, needed in NEEDS.items():
            for earlier in needed:
                with self.subTest(step=step, needs=earlier):
                    self.assertLess(steps.index(earlier), steps.index(step))

    def test_streamer_flags_exist(self):
        table = TEXT.split("### Flags for Hudi Streamer")[1]
        flags = re.findall(r"`(--[\w-]+)`", table)
        self.assertTrue(flags)
        source = STREAMER.read_text(encoding="utf-8")
        for flag in flags:
            with self.subTest(flag=flag):
                self.assertIn(f'"{flag}"', source)

    def test_routing_questions_name_the_neighbours(self):
        cases = json.loads((Path(__file__).parent / "routing.json").read_text(encoding="utf-8"))
        for command, questions in cases.items():
            self.assertTrue(questions, command)
        for command in ("optimize", "troubleshoot", "migrate", "config-advisor"):
            with self.subTest(command=command):
                self.assertIn(command, cases)
                self.assertIn(f"Hand over to `{command}`", TEXT)


if __name__ == "__main__":
    unittest.main()
