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
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
"""Compare the configuration catalogs of two releases."""

from collections import defaultdict

from config_catalog import ENGINES, Catalog, effective_default
from config_cli import Parser, run


def renamed_keys(before, after, removed, added):
    """Only pair unique primary-to-alternative links. Both release orders work."""
    candidates = defaultdict(set)
    for old in removed:
        candidates[old].update(after.aliases.get(old, ()))
    for new in added:
        for old in before.aliases.get(new, ()):
            candidates[old].add(new)
    targets = defaultdict(set)
    for old, names in candidates.items():
        for new in names:
            targets[new].add(old)
    return {old: new for old, names in candidates.items() for new in names
            if old in removed and new in added and len(names) == 1 and len(targets[new]) == 1}


def defaults(entry):
    # Ignore changes to documentation and source coordinates. Include the
    # declared fallback even when an engine-specific override is present.
    return {"declared": entry.get("defaultValue"), "effective": effective_default(entry)}


def compare_defaults(old, new):
    """A known change on one engine can coexist with an unknown default on another."""
    left, right = effective_default(old), effective_default(new)
    if "kind" in left and "kind" in right:
        # Neither release has engine overrides. Compare the shared default once.
        if "expression" in (left["kind"], right["kind"]):
            return False, True
        return left != right, False

    # A declared fallback can be an expression even if all engines override it.
    uncertain = any(e.get("defaultValue") is not None and not e.get("defaultValueIsLiteral", True)
                    for e in (old, new))
    changed = not uncertain and old.get("defaultValue") != new.get("defaultValue")
    for engine in ENGINES:
        a, b = left.get(engine, left), right.get(engine, right)
        if any(value["kind"] in ("expression", "unresolved") for value in (a, b)):
            uncertain = True
        elif all(value["kind"] in ("declared", "engine") for value in (a, b)):
            # An override matching the old fallback changes provenance only.
            changed |= a["value"] != b["value"]
        elif a != b:
            changed = True
    return changed, uncertain


def changes(before, after):
    rows, unresolved = [], []
    old, new = before.entries, after.entries
    removed, added = old.keys() - new.keys(), new.keys() - old.keys()
    renames = renamed_keys(before, after, removed, added)
    for key in sorted(removed - renames.keys()):
        rows.append(["removed", key, None, defaults(old[key]), None])
    for key in sorted(added - set(renames.values())):
        rows.append(["added", None, key, None, defaults(new[key])])
    for key in sorted((old.keys() & new.keys()) | renames.keys()):
        target = renames.get(key, key)
        changed, uncertain = compare_defaults(old[key], new[target])
        if uncertain:
            unresolved.append(target)
        if not changed and target == key:
            continue
        left, right = defaults(old[key]), defaults(new[target])
        if target != key:
            rows.append(["renamed", key, target, left, right])
        if changed:
            rows.append(["default_changed", key, target, left, right])
    return rows, unresolved


def main(argv=None):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--from", dest="before", required=True, help="Earlier release or catalog path")
    parser.add_argument("--to", dest="after", required=True, help="Later release or catalog path")
    args = parser.parse_args(argv)
    before, after = Catalog.load(args.before), Catalog.load(args.after)
    rows, unresolved = changes(before, after)
    return {"from": before.source, "to": after.source,
            "columns": ["change", "oldKey", "newKey", "oldDefault", "newDefault"],
            "warnings": before.warnings + after.warnings, "unresolved_defaults": unresolved, "rows": rows}


if __name__ == "__main__":
    raise SystemExit(run("config_catalog_diff", main))
