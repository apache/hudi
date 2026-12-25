# /// script
# requires-python = ">=3.9"
# dependencies = ["jsonschema==4.25.1"]
# ///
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
"""Render confirmed workload requirements and design choices for review.

    python3 scripts/design_render.py --requirements requirements.json --design design.json

Use references/requirements.schema.json for requirements.json. In design.json
list decisions and group string properties under table, writer, reader,
platform or tuning within bundle.
    {"decisions": ["Use COW for point reads."],
     "bundle": {"table": {"hoodie.table.type": "COPY_ON_WRITE"}}}

decisionRecord is a draft Markdown ADR. The returned bundle retains the supplied
groups for compatibility review. No settings are applied.
"""

import json
import sys
from pathlib import Path

from design_cli import (
    Parser,
    ToolError,
    maintained_list,
    read_json,
    require,
    result,
    run,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from redact_sensitive_values import SENSITIVE_KEY, redact_sensitive_text

COLUMNS = ["decisionRecord", "bundle"]
GROUPS = {
    "table": "Durable table properties",
    "writer": "Writer properties",
    "reader": "Reader properties",
    "platform": "Platform-managed properties",
    "tuning": "Workload-dependent tuning variables",
}
SECTIONS = {
    "assumptions": "Assumptions",
    "acceptedDefaults": "Consented defaults",
    "decisions": "Key design decisions",
    "durability": "Durable choices and rewrite costs",
    "alternatives": "Alternatives considered",
    "risks": "Consequences and trade-offs",
    "operations": "Operational playbook",
    "revisit": "Revisit conditions",
}


def check_text(value):
    require(isinstance(value, str) and not set("\r\n\x00").intersection(value),
            "Use a single line for each decision or property.")
    require(redact_sensitive_text(value) == value, "Remove secrets before rendering.")


def configuration(design):
    bundle = design.get("bundle", {})
    require(isinstance(bundle, dict) and set(bundle) <= GROUPS.keys(),
            "Group properties by table, writer, reader, platform or tuning.")
    settings = {}
    for scope, group in bundle.items():
        require(isinstance(group, dict), "Each configuration group must be an object.")
        for key, value in group.items():
            require(key.strip() and "=" not in key and not SENSITIVE_KEY.search(key),
                    "Omit credentials and use plain property names.")
            check_text(key)
            check_text(value)
            # Reader options may intentionally differ from the writer's settings.
            if scope != "reader":
                require(settings.setdefault(key, value) == value, "Conflicting configuration values.")
    require(any(bundle.values()), "A configuration bundle cannot be empty.")
    return bundle


def render(args):
    from jsonschema import Draft202012Validator

    require(args.requirements != "-" or args.design != "-", "Only one input may use stdin.")
    facts = read_json(args.requirements)
    schema = maintained_list("requirements.schema.json")
    error = next(Draft202012Validator(schema).iter_errors(facts), None)
    if error is not None:
        # Schema paths are trusted. Instance values and keys may contain secrets.
        field = next((part for part in error.schema_path if part in schema["properties"]), "requirements")
        raise ToolError("INVALID_ARGUMENT", f"Invalid {field} ({error.validator}).",
                        "Validate the workload against requirements.schema.json.")

    design = read_json(args.design)
    require(isinstance(design, dict) and set(design) <= SECTIONS.keys() | {"bundle"},
            "Supply design sections and a grouped bundle.")
    bundle = configuration(design)

    # Follow the architect ADR, keeping the user's facts separate from design judgements.
    lines = []
    for key, value in facts.items():
        rendered = json.dumps(value, ensure_ascii=False)
        check_text(rendered)
        if key != "schemaVersion":
            lines.append(f"- {key} = {rendered}")
    check_text(facts["table"])
    adr = [f"# Architecture recommendation for {facts['table']}", "## Confirmed workload facts", "\n".join(lines)]
    require(design.get("decisions"), "Explain the chosen design in decisions.")
    for key, heading in SECTIONS.items():
        items = design.get(key, [])
        require(isinstance(items, list), "Each ADR section must be an array of statements.")
        if items:
            adr.append(f"## {heading}")
            for item in items:
                check_text(item)
                require(item.strip(), "Empty ADR statement.")
                adr.append(f"- {item}")
    adr.append("## Configuration bundle")
    for name, label in GROUPS.items():
        if bundle.get(name):
            adr.append(f"### {label}")
            adr.append("\n".join(f"    {k}={v}" for k, v in sorted(bundle[name].items())))
    return result(COLUMNS, [["\n\n".join(adr), bundle]],
                  notes=["Review the bundle for runtime compatibility. No settings were applied."])


if __name__ == "__main__":
    parser = Parser(__doc__, COLUMNS)
    parser.add_argument("--requirements", required=True, help="Workload JSON matching requirements.schema.json")
    parser.add_argument("--design", required=True, help="Chosen decisions and grouped configuration JSON")
    raise SystemExit(run(parser, render))
