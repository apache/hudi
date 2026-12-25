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
"""Look up a configuration, search the catalog or compare two keys in input order."""

import re
from difflib import get_close_matches

from config_catalog import Catalog, ConfigError, effective_default
from config_cli import catalog_parser, run

# Keep keyword results small. An exact query retrieves the evidence for a match.
SUMMARY = ["key", "type", "documentation", "effectiveDefault", "sinceVersion", "deprecatedAfter"]
DETAIL = SUMMARY + [
    "requestedKey", "alternatives", "defaultValue", "hasInferFunction", "engineDefaultsResolvedFrom",
    "configGroup", "advanced",
    "validValues", "enumDocumentation", "declaredIn", "readSites", "readContextResolved",
    "gatingConditions", "gatedBy", "shortCircuits", "coConfigs", "noExternalConsumer", "parseWarnings",
]
SOURCE_VALUE = re.compile(r"(?:[A-Z]\w*\.[\w.]+\(|enumNames\(|WriteOperationType\.\w+\.value$|[A-Z_]+_OPT_VAL$)")


def lookup(catalog, key, engine):
    name = catalog.resolve(key)
    if name is None:
        if engine == "flink" and not key.startswith(("hoodie.", "_hoodie.")):
            raise ConfigError("OUT_OF_SCOPE", "Native Flink options are outside this Hudi catalog.",
                              "Check FlinkOptions for the target release.")
        nearby = get_close_matches(key, catalog.entries, n=3)
        remedy = "Search with --search or select the matching release."
        if nearby:
            remedy += " Similar keys include " + ", ".join(nearby) + "."
        raise ConfigError("UNKNOWN_KEY", f"{key} is absent from this catalog.", remedy)
    return catalog.entries[name]


def search(catalog, keyword):
    term = keyword.casefold()
    hits = []
    for entry in catalog.entries.values():
        keys = [key.casefold() for key in (entry["key"], *entry.get("alternatives", []))]
        if term in keys:
            rank = 0
        elif any(term in key for key in keys):
            rank = 1
        elif term in (entry.get("documentation") or "").casefold():
            rank = 2
        else:
            continue
        hits.append((rank, entry["key"]))
    return [catalog.entries[key] for _, key in sorted(hits)]


def row(entry, requested, engine, columns):
    values = dict(entry, requestedKey=requested, effectiveDefault=effective_default(entry, engine))
    # Older generators left Java/Scala expressions in the literal allowlist.
    # Keep explicit subsets intact and never infer a full list from a partial one.
    allowed = entry.get("validValues", [])
    if any(SOURCE_VALUE.match(v) for v in allowed):
        values["validValues"] = []
        values["parseWarnings"] = [*entry.get("parseWarnings", []),
                                   "Unresolved valid values. Regenerate this release's catalog."]
    elif not allowed and "withValidValues" not in (entry.get("builderSteps") or []):
        enum = entry.get("enumDocumentation") or {}
        values["validValues"] = [item["value"] for item in enum.get("values", [])]
    return [values.get(field) for field in columns]


def main(argv=None):
    parser = catalog_parser(__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--key", help="Exact key or declared alternative")
    mode.add_argument("--compare", nargs=2, metavar=("KEY1", "KEY2"), help="Two exact keys")
    mode.add_argument("--search", help="Case-insensitive substring in keys, alternatives or documentation")
    parser.add_argument("--limit", type=int, help="Maximum keyword results (default 10)")
    args = parser.parse_args(argv)
    if args.limit is not None and (args.search is None or args.limit <= 0):
        parser.error("--limit requires --search and a positive integer")
    terms = args.compare or [args.search if args.search is not None else args.key]
    if not all(t.strip() for t in terms):
        parser.error("Keys and search terms must be nonempty")
    catalog = Catalog.load(args.catalog)
    if args.search:
        matches = search(catalog, args.search.strip())
        columns = SUMMARY
        rows = [row(entry, None, args.engine, columns) for entry in matches[:args.limit or 10]]
        total = len(matches)
    else:
        columns = DETAIL
        rows = [row(lookup(catalog, k, args.engine), k, args.engine, columns) for k in terms]
        total = len(rows)
    return {"catalog": catalog.source, "writer_engine": args.engine, "warnings": catalog.warnings,
            "columns": columns, "rows": rows, "total_rows": total}


if __name__ == "__main__":
    raise SystemExit(run("config_lookup", main))
