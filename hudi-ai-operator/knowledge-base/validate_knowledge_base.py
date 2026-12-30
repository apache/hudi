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

For every topic (each .md file except INDEX.md, TEMPLATE.md and those in lists/):

- the YAML header parses;
- `topic` matches the file's path;
- `topic`, `applies_to` and `last_verified` are strings;
- `answers`, `sources` and `used_by` are lists of strings;
- every backticked `<folder>/<name>` names a topic that exists, or a list in
  LISTS. The only exceptions are the paths in EXTERNAL_REFERENCES, which live
  outside this knowledge base;
- every HUDI-RCA-nnn ID has an entry in the hudi-rca failure catalog.

For every maintained list (each .json file in lists/), the format described in
lists/README.md:

- the file is named in LISTS;
- `schemaVersion`, `appliesTo` and `lastVerified` are present and well formed;
- every entry has a unique `id` of the form LISTS gives for the list, and has a
  `source` or is marked `"verified": false`;
- every failure pattern has an entry in the hudi-rca failure catalog.

A list in LISTS that has no file yet is printed as a note, not a problem.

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
import json
import re
import sys
from datetime import date
from pathlib import Path
from typing import Any

import yaml

SKIP = {"INDEX.md", "TEMPLATE.md"}
STRING_FIELDS = ("topic", "applies_to", "last_verified")
LIST_FIELDS = ("answers", "sources", "used_by")
LISTS_FOLDER = "lists"
# Each maintained list and the form of its entry IDs; None for a list without entries.
LISTS = {
    "compat-matrix": None,
    "failure-patterns": re.compile(r"HUDI-RCA-\d{3}"),
    "feature-catalog": re.compile(r"[a-z0-9]+(-[a-z0-9]+)*"),
    "known-issues": re.compile(r"HUDI-KI-\d{3}"),
    "table-change-rules": re.compile(r"(HUDI|ICEBERG)-TC-\d{3}"),
}
FAILURE_CATALOG = Path(__file__).resolve().parents[1] / "skills/hudi-rca/references/failure-catalog.md"
FAILURE_HEADING = re.compile(r"^## (HUDI-RCA-\d{3})\b", re.MULTILINE)
FAILURE_ID = re.compile(r"HUDI-RCA-\d+")
EXTERNAL_REFERENCES = {"hudi-sync/hudi-adb-sync"}
REFERENCE = re.compile(r"`([a-z][a-z-]*)/([a-z0-9][a-z0-9-]*)`")
INDEX = "INDEX.md"
INDEX_ANSWERS = 3
INDEX_ENTRY = re.compile(r"^- `([a-z][a-z-]*/[a-z0-9][a-z0-9-]*)` :(?: (.*))?$")
TITLE = re.compile(r"^# (.+)$", re.MULTILINE)


def topic_files(root: Path) -> list[Path]:
    return sorted(p for p in root.rglob("*.md")
                  if p.name not in SKIP and p.relative_to(root).parts[0] != LISTS_FOLDER)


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


def is_date(value: Any) -> bool:
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def has_source(value: Any) -> bool:
    values = value if isinstance(value, list) else [value]
    return bool(values) and all(isinstance(v, str) and v.strip() for v in values)


def check_entries(name: str, entries: Any, id_form: re.Pattern[str],
                  failure_ids: set[str]) -> list[str]:
    if not isinstance(entries, list) or not entries:
        return [f"{name}: `entries` is missing, empty or not a list"]
    problems = []
    seen: set[str] = set()
    for i, entry in enumerate(entries):
        where = f"{name}: entry {i + 1}"
        if not isinstance(entry, dict):
            problems.append(f"{where} is not an object")
            continue
        entry_id = entry.get("id")
        if not isinstance(entry_id, str) or not id_form.fullmatch(entry_id):
            problems.append(f"{where}: `id` is missing or not of the form {id_form.pattern}")
        else:
            where = f"{name}: `{entry_id}`"
            if entry_id in seen:
                problems.append(f"{where} is used more than once")
            seen.add(entry_id)
            if FAILURE_ID.fullmatch(entry_id) and entry_id not in failure_ids:
                problems.append(f"{where} is not in the hudi-rca failure catalog")
        if "source" in entry:
            if not has_source(entry["source"]):
                problems.append(f"{where}: `source` is empty or not text")
        elif entry.get("verified") is not False:
            problems.append(f"{where} has no `source`; add one or set \"verified\": false")
    return problems


def check_lists(root: Path, failure_ids: set[str]) -> tuple[int, list[str]]:
    problems = []
    paths = sorted((root / LISTS_FOLDER).glob("*.json"))
    for path in paths:
        name = f"{LISTS_FOLDER}/{path.stem}"
        if path.stem not in LISTS:
            problems.append(f"{name}: not a known list; add it to LISTS and lists/README.md")
            continue
        try:
            content = json.loads(path.read_text(encoding="utf-8"))
        except ValueError as e:
            problems.append(f"{name}: does not parse: {e}")
            continue
        if not isinstance(content, dict):
            problems.append(f"{name}: is not an object; see lists/README.md for the format")
            continue
        version = content.get("schemaVersion")
        if type(version) is not int or version < 1:
            problems.append(f"{name}: `schemaVersion` is missing or not a whole number from 1")
        if not isinstance(content.get("appliesTo"), dict) or not content["appliesTo"]:
            problems.append(f"{name}: `appliesTo` is missing, empty or not an object")
        if not is_date(content.get("lastVerified")):
            problems.append(f"{name}: `lastVerified` is missing or not a YYYY-MM-DD date")
        id_form = LISTS[path.stem]
        if id_form is not None:
            problems.extend(check_entries(name, content.get("entries"), id_form, failure_ids))
        elif not isinstance(content.get("sources"), list) or not has_source(content["sources"]):
            problems.append(f"{name}: `sources` is missing, empty or not a list of text")
    return len(paths), problems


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
    failure_ids = set(FAILURE_HEADING.findall(FAILURE_CATALOG.read_text(encoding="utf-8")))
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
            if ref in EXTERNAL_REFERENCES:
                continue
            if folder == LISTS_FOLDER:
                if topic not in LISTS:
                    problems.append(f"{name}: reference to unknown list `{ref}`")
            elif ref not in topics:
                problems.append(f"{name}: reference to missing topic `{ref}`")
        for failure_id in sorted(set(FAILURE_ID.findall(text)) - failure_ids):
            problems.append(f"{name}: {failure_id} is not in the hudi-rca failure catalog")
    problems.extend(check_index(root, entries, args.write_index))
    list_count, list_problems = check_lists(root, failure_ids)
    problems.extend(list_problems)
    for name in sorted(LISTS):
        if not (root / LISTS_FOLDER / f"{name}.json").exists():
            print(f"note: `{LISTS_FOLDER}/{name}` has no file yet")
    for problem in problems:
        print(problem)
    print(f"{len(files)} topics and {list_count} lists checked, {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
