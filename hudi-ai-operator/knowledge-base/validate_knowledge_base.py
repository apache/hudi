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
"""Validate the topic files of the knowledge base.

For every topic (each .md file except INDEX.md and TEMPLATE.md):

- the YAML header parses;
- `topic` matches the file's path;
- `topic`, `applies_to` and `last_verified` are strings;
- `answers`, `sources` and `used_by` are lists of strings;
- every backticked `<folder>/<name>` names a topic that exists. The only
  exceptions are the maintained lists under `lists/` and the paths in
  EXTERNAL_REFERENCES, which live outside this knowledge base.

Exits 1 and prints one line per problem when anything fails.

Usage: python validate_knowledge_base.py [knowledge base root]
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

SKIP = {"INDEX.md", "TEMPLATE.md"}
STRING_FIELDS = ("topic", "applies_to", "last_verified")
LIST_FIELDS = ("answers", "sources", "used_by")
EXTERNAL_FOLDERS = {"lists"}
EXTERNAL_REFERENCES = {"hudi-sync/hudi-adb-sync"}
REFERENCE = re.compile(r"`([a-z][a-z-]*)/([a-z0-9][a-z0-9-]*)`")


def topic_files(root: Path) -> list[Path]:
    return sorted(p for p in root.rglob("*.md") if p.name not in SKIP)


def check_header(name: str, text: str) -> list[str]:
    if not text.startswith("---\n") or "\n---\n" not in text[4:]:
        return [f"{name}: no YAML header"]
    try:
        header = yaml.safe_load(text[4:].split("\n---\n", 1)[0])
    except yaml.YAMLError as e:
        return [f"{name}: header does not parse: {str(e).splitlines()[0]}"]
    if not isinstance(header, dict):
        return [f"{name}: header is not a mapping"]
    problems = []
    for field in STRING_FIELDS:
        if not isinstance(header.get(field), str):
            problems.append(f"{name}: `{field}` is missing or not a string")
    for field in LIST_FIELDS:
        value = header.get(field)
        if not isinstance(value, list):
            problems.append(f"{name}: `{field}` is missing or not a list")
            continue
        for i, item in enumerate(value):
            if not isinstance(item, str):
                problems.append(f"{name}: `{field}` entry {i + 1} is not a string (quote it)")
    if isinstance(header.get("topic"), str) and header["topic"] != name:
        problems.append(f"{name}: `topic` is `{header['topic']}`, expected `{name}`")
    return problems


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent
    files = topic_files(root)
    topics = {p.relative_to(root).with_suffix("").as_posix() for p in files}
    problems: list[str] = []
    for path in files:
        name = path.relative_to(root).with_suffix("").as_posix()
        text = path.read_text(encoding="utf-8")
        problems.extend(check_header(name, text))
        for folder, topic in REFERENCE.findall(text):
            ref = f"{folder}/{topic}"
            if folder in EXTERNAL_FOLDERS or ref in EXTERNAL_REFERENCES:
                continue
            if ref not in topics:
                problems.append(f"{name}: reference to missing topic `{ref}`")
    for problem in problems:
        print(problem)
    print(f"{len(files)} topics checked, {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
