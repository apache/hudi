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

# Tool: metadata | Formats: Hudi, Iceberg | Backends: python | Benefits from Spark: no
"""Check the impact of a proposed property change without modifying the table.

    python3 scripts/table_change_classify.py --format hudi --property hoodie.index.type --current SIMPLE --proposed BUCKET

The classification distinguishes writer settings, table properties and changes
requiring a new table. Read route and consequence for the suggested next step.
Review unknown or unverified transitions against the target release. Rules live
in hudi-ai-operator/knowledge-base/lists/table-change-rules.json.
"""

from design_cli import LISTS_DIR, Parser, ToolError, read_json, require, result, run

COLUMNS = ["property", "classification", "route", "consequence", "verified"]
ROUTES = {"writer_config": "config-review", "table_property": "table-property-update",
          "new_table": "migration-strategy"}
UNKNOWN = ("unknown", "review", "No matching rule. Verify the format, release and transition.", False)


def classify(entries, fmt, key, old, new):
    prefix = f"{fmt.upper()}-TC-"
    for rule in entries:
        if not rule["id"].startswith(prefix) or key not in rule["keys"]:
            continue
        verified = bool(rule.get("source")) and rule.get("verified", True)
        if "swappable" in rule or key in ("hoodie.table.type", "hoodie.datasource.write.table.type"):
            old, new = old.strip().upper(), new.strip().upper()
        if old == new:
            return "unchanged", None, "No change requested.", verified
        if "swappable" in rule:
            pair = {old, new}
            if not pair.issubset(rule["swappable"] + rule["otherIndexes"]):
                return UNKNOWN
            if "BUCKET" in pair:
                return "new_table", ROUTES["new_table"], rule["bucketConsequence"], verified
            if not pair.issubset(rule["swappable"]):
                return UNKNOWN
        kind = rule["class"]
        return kind, rule.get("route", ROUTES[kind]), rule["consequence"], verified
    return UNKNOWN


def analyze(args):
    path = LISTS_DIR / "table-change-rules.json"
    if not path.is_file():
        raise ToolError("INPUT_ERROR", "Missing shared table change rules.",
                        "Install knowledge-base/lists/table-change-rules.json alongside the skills directory.")
    rules = read_json(path)
    require(rules["schemaVersion"] == 1, "Unsupported change rule version.")
    require(args.property.strip() and "=" not in args.property, "Supply the property name only.")
    if args.property == "hoodie.index.type":
        require(args.current.strip() and args.proposed.strip(), "Both index types are required.")
    change = classify(rules["entries"], args.format, args.property, args.current, args.proposed)
    return result(COLUMNS, [[args.property, *change]], notes=["Advisory only. Check the target release before acting."])


if __name__ == "__main__":
    parser = Parser(__doc__, COLUMNS)
    parser.add_argument("--format", choices=("hudi", "iceberg"), required=True)
    parser.add_argument("--property", required=True)
    parser.add_argument("--current", required=True)
    parser.add_argument("--proposed", required=True)
    raise SystemExit(run(parser, analyze))
