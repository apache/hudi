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
"""Read the generated configuration catalog without importing Hudi or Spark."""

import json
import math
import re
from collections import defaultdict
from pathlib import Path

SKILL_DIR = Path(__file__).resolve().parents[1]
ENGINES = ("spark", "flink", "java")


class ConfigError(Exception):
    def __init__(self, code, message, remedy):
        super().__init__(message)
        self.code = code
        self.remedy = remedy


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate field")
    return fields


def _finite_float(token):
    # parse_constant alone misses ordinary numbers that overflow, such as 1e309.
    value = float(token)
    if not math.isfinite(value):
        raise ValueError("Number outside the finite float range")
    return value


def read_object(stream):
    """Reject ambiguous input and keep the contents of properties out of errors."""
    try:
        obj = json.load(stream, object_pairs_hook=_unique_fields, parse_constant=_finite_float,
                        parse_float=_finite_float)
    except (ValueError, RecursionError):
        obj = None
    if not isinstance(obj, dict):
        raise ConfigError("INVALID_JSON", "Expected a JSON object with unique fields.",
                          "Check the JSON syntax, encoding and duplicate field names.")
    return obj


def _unresolved(value):
    if not isinstance(value, dict):
        return value is None
    return (value.get("resolved") is False or _unresolved(value.get("whenTrue"))
            or _unresolved(value.get("whenFalse")))


def effective_default(entry, engine=None):
    """Keep source expressions and conditional overrides distinct from literal values."""
    fixed = entry.get("engineDefaults")
    conditional = entry.get("conditionalEngineDefaults") or {}
    if fixed is not None or conditional:
        if not engine:
            return {name: effective_default(entry, name) for name in ENGINES}
        if engine in conditional:
            value = conditional[engine]
            return {"kind": "unresolved" if _unresolved(value) else "conditional", "value": value}
        if (fixed or {}).get(engine) is None:
            return {"kind": "unresolved"}
        return {"kind": "engine", "value": fixed[engine]}
    if not entry.get("hasDefaultValue", entry.get("defaultValue") is not None):
        return {"kind": "inferred" if entry.get("hasInferFunction") else "none"}
    kind = "declared" if entry.get("defaultValueIsLiteral", True) else "expression"
    return {"kind": kind, "value": entry["defaultValue"]}


def _scalar(value):
    return value is None or isinstance(value, (str, int, float))


def _valid_condition(value):
    if not isinstance(value, dict):
        return False
    if value.get("resolved") is False:
        return isinstance(value.get("expression"), str)
    return (isinstance(value.get("condition"), str)
            and all(k in value and (_scalar(value[k]) or _valid_condition(value[k]))
                    for k in ("whenTrue", "whenFalse")))


def _valid_entry(entry):
    """Validate the fields used for indexing, searching and comparing catalogs."""
    if not isinstance(entry, dict) or "key" not in entry:
        return False
    default = entry.get("defaultValue")
    if not _scalar(default) or (entry.get("hasDefaultValue") and default is None):
        return False
    if any(entry.get(k) is not None and not isinstance(entry[k], str)
           for k in ("documentation", "deprecatedAfter", "sinceVersion", "configGroup", "type")):
        return False
    if any(k in entry and not isinstance(entry[k], bool) for k in (
            "hasDefaultValue", "defaultValueIsLiteral", "hasInferFunction", "noExternalConsumer",
            "readContextResolved", "advanced")):
        return False
    for field in ("alternatives", "validValues", "parseWarnings", "builderSteps"):
        values = entry.get(field, [])
        if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
            return False
    for field in ("readSites", "coConfigs", "gatingConditions", "gatedBy", "shortCircuits"):
        values = entry.get(field, [])
        if not isinstance(values, list) or not all(isinstance(v, dict) for v in values):
            return False
    for field in ("engineDefaults", "conditionalEngineDefaults", "enumDocumentation",
                  "declaredIn", "engineDefaultsResolvedFrom"):
        if entry.get(field) is not None and not isinstance(entry[field], dict):
            return False
    if not all(_scalar(v) for v in (entry.get("engineDefaults") or {}).values()):
        return False
    if not all(_valid_condition(v) for v in (entry.get("conditionalEngineDefaults") or {}).values()):
        return False
    enum = (entry.get("enumDocumentation") or {}).get("values", [])
    return isinstance(enum, list) and all(isinstance(v, dict) and isinstance(v.get("value"), str) for v in enum)


class Catalog:
    def __init__(self, document):
        self.source = {k: document.get(k) for k in ("schemaVersion", "hudiVersion", "generatedFrom")}
        self.entries = {}
        self.aliases = defaultdict(set)
        configs = document.get("configs")
        invalid = ConfigError("INVALID_CATALOG", "Malformed or unsupported configuration catalog.",
                              "Generate a schema v2 or v3 catalog with scripts/generate_config_catalog.py.")
        if (not isinstance(self.source["schemaVersion"], int) or self.source["schemaVersion"] not in (2, 3)
                or (self.source["generatedFrom"] is not None and not isinstance(self.source["generatedFrom"], str))
                or not isinstance(self.source["hudiVersion"], str)
                or not self.source["hudiVersion"] or not isinstance(configs, list) or not configs):
            raise invalid
        # The generator retains declarations with a computed, unresolved
        # key so maintainers can inspect their source and parse warnings.
        skipped = 0
        for entry in configs:
            if not _valid_entry(entry):
                raise invalid
            key = entry["key"]
            if key is None and "key could not be resolved to a string literal" in entry.get("parseWarnings", []):
                skipped += 1
                continue
            if not isinstance(key, str) or not key.strip() or key in self.entries:
                raise invalid
            self.entries[key] = entry
            for alias in entry.get("alternatives", []):
                self.aliases[alias].add(key)
        if not self.entries:
            raise invalid
        self.warnings = []
        if skipped:
            self.warnings.append(f"{self.source['hudiVersion']} skipped {skipped} declarations with unresolved keys.")

    @classmethod
    def load(cls, selector=None):
        """Accept the bundled catalog, an explicit path or a release number."""
        if selector is not None and not selector.strip():
            raise ConfigError("INVALID_ARGUMENT", "Empty catalog selector.", "Specify a release or JSON path.")
        release = selector and re.fullmatch(r"\d+\.\d+\.\d+", selector)
        if release:
            path = SKILL_DIR / "catalogs" / selector / "config-catalog.json"
        else:
            path = Path(selector) if selector else SKILL_DIR / "config-catalog.json"
        with path.open(encoding="utf-8") as stream:
            catalog = cls(read_object(stream))
        if release and catalog.source["hudiVersion"] != selector:
            raise ConfigError("VERSION_MISMATCH", "Catalog version differs from the requested release.",
                              "Verify the hudiVersion of the archived catalog.")
        return catalog

    def resolve(self, key):
        # An old name can also be a primary key or belong to several declarations.
        if key in self.entries:
            return key
        matches = self.aliases.get(key, set())
        if len(matches) > 1:
            raise ConfigError("AMBIGUOUS_ALIAS", f"{key} has multiple catalog matches.",
                              "Choose one of " + ", ".join(sorted(matches)) + ".")
        return next(iter(matches), None)
