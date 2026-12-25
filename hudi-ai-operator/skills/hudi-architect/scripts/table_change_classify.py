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
in references/table-change-rules.json.
"""

from design_cli import Parser, maintained_list, require, result, run

COLUMNS = ["property", "classification", "route", "consequence", "verified"]
ROUTES = {"writer_config": "config-review", "table_property": "table-property-update",
          "new_table": "migration-strategy"}
UNKNOWN = ("unknown", "review", "No matching rule. Verify the format, release and transition.", False)


def classify(rules, key, old, new):
    for rule in rules:
        if key not in rule["keys"]:
            continue
        if "swappable" in rule or key in ("hoodie.table.type", "hoodie.datasource.write.table.type"):
            old, new = old.strip().upper(), new.strip().upper()
        if old == new:
            return "unchanged", None, "No change requested.", True
        if "swappable" in rule:
            pair = {old, new}
            if not pair.issubset(rule["swappable"] + rule["otherIndexes"]):
                return UNKNOWN
            if "BUCKET" in pair:
                return "new_table", ROUTES["new_table"], rule["bucketConsequence"], True
            if not pair.issubset(rule["swappable"]):
                return UNKNOWN
        kind = rule["class"]
        return kind, rule.get("route", ROUTES[kind]), rule["consequence"], rule.get("verified", True)
    return UNKNOWN


def analyze(args):
    rules = maintained_list("table-change-rules.json")
    require(rules["schemaVersion"] == 1, "Unsupported change rule version.")
    require(args.property.strip() and "=" not in args.property, "Supply the property name only.")
    if args.property == "hoodie.index.type":
        require(args.current.strip() and args.proposed.strip(), "Both index types are required.")
    change = classify(rules[args.format], args.property, args.current, args.proposed)
    return result(COLUMNS, [[args.property, *change]], notes=["Advisory only. Check the target release before acting."])


if __name__ == "__main__":
    parser = Parser(__doc__, COLUMNS)
    parser.add_argument("--format", choices=("hudi", "iceberg"), required=True)
    parser.add_argument("--property", required=True)
    parser.add_argument("--current", required=True)
    parser.add_argument("--proposed", required=True)
    raise SystemExit(run(parser, analyze))
