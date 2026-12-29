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

And for INDEX.md:

- every topic is listed exactly once, and every listed topic exists;
- each entry is up to date. An entry is one line,
  "- `<topic>` : <title>. <first answers>", where the title is the topic's
  "# " heading and the answers are the first INDEX_ANSWERS entries of its
  `answers` header. The introduction, the sections and the order of the
  entries are written by hand; the text after " : " is generated.

Exits 1 and prints one line per problem when anything fails.

Usage:
  python validate_knowledge_base.py [knowledge base root]
  python validate_knowledge_base.py --write-index [knowledge base root]

--write-index regenerates the text of every INDEX.md entry from the topic
headers and headings, then validates. Add a new topic's entry line,
"- `<topic>` : ", to the right section first; the text is filled in.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import Any

import yaml

SKIP = {"INDEX.md", "TEMPLATE.md"}
STRING_FIELDS = ("topic", "applies_to", "last_verified")
LIST_FIELDS = ("answers", "sources", "used_by")
EXTERNAL_FOLDERS = {"lists"}
EXTERNAL_REFERENCES = {"hudi-sync/hudi-adb-sync"}
REFERENCE = re.compile(r"`([a-z][a-z-]*)/([a-z0-9][a-z0-9-]*)`")
INDEX = "INDEX.md"
INDEX_ANSWERS = 3
INDEX_ENTRY = re.compile(r"^- `([a-z][a-z-]*/[a-z0-9][a-z0-9-]*)` :(?: (.*))?$")
TITLE = re.compile(r"^# (.+)$", re.MULTILINE)


def topic_files(root: Path) -> list[Path]:
    return sorted(p for p in root.rglob("*.md") if p.name not in SKIP)


def parse_header(name: str, text: str) -> tuple[dict[str, Any] | None, list[str]]:
    if not text.startswith("---\n") or "\n---\n" not in text[4:]:
        return None, [f"{name}: no YAML header"]
    try:
        header = yaml.safe_load(text[4:].split("\n---\n", 1)[0])
    except yaml.YAMLError as e:
        return None, [f"{name}: header does not parse: {str(e).splitlines()[0]}"]
    if not isinstance(header, dict):
        return None, [f"{name}: header is not a mapping"]
    return header, []


def check_header(name: str, header: dict[str, Any]) -> list[str]:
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


def index_entry(header: dict[str, Any], text: str) -> str | None:
    """The generated text of a topic's INDEX.md entry, or None when the topic
    lacks what it is built from (reported by the header and title checks)."""
    title = TITLE.search(text)
    answers = header.get("answers")
    if title is None or not isinstance(answers, list) or not answers:
        return None
    return f"{title.group(1).strip()}. " + " ".join(str(a) for a in answers[:INDEX_ANSWERS])


def check_index(root: Path, entries: dict[str, str | None], write: bool) -> list[str]:
    path = root / INDEX
    if not path.exists():
        return [f"{INDEX}: missing"]
    lines = path.read_text(encoding="utf-8").split("\n")
    problems = []
    listed: set[str] = set()
    for i, line in enumerate(lines):
        m = INDEX_ENTRY.match(line)
        if not m:
            continue
        topic, current = m.group(1), m.group(2) or ""
        if topic in listed:
            problems.append(f"{INDEX}:{i + 1}: `{topic}` is listed more than once")
        listed.add(topic)
        if topic not in entries:
            problems.append(f"{INDEX}:{i + 1}: `{topic}` is not a topic")
            continue
        expected = entries[topic]
        if expected is None or expected == current:
            continue
        if write:
            lines[i] = f"- `{topic}` : {expected}"
        else:
            problems.append(f"{INDEX}:{i + 1}: entry for `{topic}` is out of date "
                            "(run with --write-index)")
    for topic in sorted(set(entries) - listed):
        problems.append(f"{INDEX}: `{topic}` is not listed; add \"- `{topic}` : \" "
                        "to its section, then run with --write-index")
    if write:
        path.write_text("\n".join(lines), encoding="utf-8")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("root", nargs="?", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--write-index", action="store_true",
                        help="regenerate the INDEX.md entries before validating")
    args = parser.parse_args()
    root: Path = args.root
    files = topic_files(root)
    topics = {p.relative_to(root).with_suffix("").as_posix() for p in files}
    problems: list[str] = []
    entries: dict[str, str | None] = {}
    for path in files:
        name = path.relative_to(root).with_suffix("").as_posix()
        text = path.read_text(encoding="utf-8")
        header, parse_problems = parse_header(name, text)
        problems.extend(parse_problems)
        entries[name] = None
        if header is not None:
            problems.extend(check_header(name, header))
            entries[name] = index_entry(header, text)
        if TITLE.search(text) is None:
            problems.append(f"{name}: no \"# \" title")
        for folder, topic in REFERENCE.findall(text):
            ref = f"{folder}/{topic}"
            if folder in EXTERNAL_FOLDERS or ref in EXTERNAL_REFERENCES:
                continue
            if ref not in topics:
                problems.append(f"{name}: reference to missing topic `{ref}`")
    problems.extend(check_index(root, entries, args.write_index))
    for problem in problems:
        print(problem)
    print(f"{len(files)} topics checked, {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
