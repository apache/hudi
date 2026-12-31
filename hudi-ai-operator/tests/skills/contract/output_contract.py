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

"""The output contract check that every tool test runs on every output.

``contract_errors(out, exit_code)`` lists what is wrong: the JSON Schema in
``skills/lakehouse-hudi-tools/references/output.schema.json``, and what a schema cannot say
(one value per column in each row, the counts, and the exit code that goes with the output).
"""

import json
from pathlib import Path

OPERATOR = Path(__file__).resolve().parents[3]
SCHEMA_PATH = OPERATOR / "skills" / "lakehouse-hudi-tools" / "references" / "output.schema.json"
EXIT_OK, EXIT_ERROR = 0, 1


def _validator():
    try:
        import jsonschema
    except ImportError:
        raise RuntimeError("The contract check needs jsonschema>=4.18: "
                           "pip install 'jsonschema>=4.18,<5'") from None
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


_VALIDATOR = None


def contract_errors(out, exit_code=None):
    """The ways one parsed tool output breaks the contract; empty when it keeps it."""
    global _VALIDATOR
    if _VALIDATOR is None:
        _VALIDATOR = _validator()
    errors = ["%s: %s" % ("/".join(map(str, e.absolute_path)) or "$", e.message)
              for e in _VALIDATOR.iter_errors(out)]
    if errors or not isinstance(out, dict):
        return errors
    if "error" in out:
        if exit_code is not None and exit_code != EXIT_ERROR:
            errors.append("an error exits %d, not %d" % (EXIT_ERROR, exit_code))
        return errors
    if exit_code is not None and exit_code != EXIT_OK:
        errors.append("a result exits %d, not %d" % (EXIT_OK, exit_code))
    width = len(out["columns"])
    errors += ["row %d has %d values for %d columns" % (i, len(row), width)
               for i, row in enumerate(out["rows"]) if len(row) != width]
    if out["row_count"] != len(out["rows"]):
        errors.append("row_count %d, but %d rows" % (out["row_count"], len(out["rows"])))
    if out["total_rows"] is None:
        return errors  # an unknown total; the schema requires truncated
    if out["total_rows"] < out["row_count"]:
        errors.append("total_rows is below row_count")
    if out["truncated"] != (out["row_count"] < out["total_rows"]):
        errors.append("truncated does not match row_count < total_rows")
    return errors


def parse_output(stdout):
    """The one JSON object a tool prints. Anything else on stdout breaks the contract."""
    lines = [line for line in stdout.splitlines() if line.strip()]
    if len(lines) != 1:
        raise AssertionError("expected one JSON line on stdout, got %d: %r" % (len(lines), stdout))
    return json.loads(lines[0])


def assert_contract(out, exit_code=None):
    errors = contract_errors(out, exit_code)
    if errors:
        raise AssertionError("output breaks the contract: %s\n%s" % (errors, json.dumps(out)))
    return out
