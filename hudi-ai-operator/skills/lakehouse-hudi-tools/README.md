<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Hudi tools for hudi-lakehouse-skills

The tool tier of RFC-119: fixed Python scripts over `hudi-rs` that the sub-skills call. A
sub-skill names the script and its arguments; it never writes its own implementation. This
folder holds the Hudi tools and the shared pieces every tool uses, wherever it lives:

| File | What it is |
|---|---|
| `scripts/lakehouse_tool.py` | The shared helper: output and error form, argument parsing, opening a table through `hudi-rs`, redaction. |
| `references/output.schema.json` | The output contract as a JSON Schema. |
| `../../tests/skills/contract/output_contract.py` | The contract check every tool test runs on every output. |
| `../../tests/skills/contract/check_tool_headers.py` | The build check that every tool has a header. |
| `../../tests/skills/contract/test_contract.py` | Tests of the helper, the schema and the header check. |

## Output contract

A tool prints exactly one JSON object on stdout and exits `0` for a result or `1` for an error.

```json
{"command": "table_desc", "engine": "python",
 "table": {"format": "hudi", "name": "trips", "type": "MERGE_ON_READ", "version": "8"},
 "columns": ["property", "value"], "rows": [["hoodie.table.type", "MERGE_ON_READ"]],
 "row_count": 1, "total_rows": 1, "truncated": false,
 "warnings": ["..."],
 "gaps": [{"capability": "...", "tracked_in": "apache/hudi#21224", "detail": "..."}]}
```

```json
{"command": "table_desc", "engine": "python",
 "error": {"code": "TABLE_NOT_FOUND", "message": "...", "remedy": "..."}}
```

- `engine` is the back end that produced the output: `python` (over `hudi-rs`) or `spark`.
  Both back ends of a data tool return the same columns, so the caller does not depend on it.
- Each row has one value per column, in column order. `null` means unknown, never zero.
- `truncated` is true when `--limit` (or the tool) cut the rows; `total_rows` says how many
  there were, or is `null` when the tool stopped reading early and does not know.
- `table` is optional and never carries the path, which can hold credentials.
- `warnings` are facts the caller must pass on, such as a parse problem in pasted input.
- `gaps` lists capabilities `hudi-rs` lacks for a partial result, each with the issue that adds
  it. A tool never implements the missing capability itself.
- `error.code` is one of a fixed set:

| Code | Meaning |
|---|---|
| `INVALID_ARGUMENT` | An argument is missing, malformed or contradicts another. |
| `TABLE_NOT_FOUND` | No table exists at the location, or the catalog has no such table. |
| `INSTANT_NOT_FOUND` | The timeline has no instant at the requested time. |
| `UNSUPPORTED_TABLE_VERSION` | The table version is outside what the back end reads. |
| `CAPABILITY_NOT_AVAILABLE` | `hudi-rs` or an optional dependency lacks what is needed. |
| `TABLE_NOT_READABLE` | The table exists but cannot be read: access, storage or corruption. |
| `CATALOG_NOT_REACHABLE` | The catalog could not be reached or refused the request. |
| `NEEDS_SPARK` | Only Spark can answer; `call` holds the read-only statement to run there. |
| `TOOL_ERROR` | The tool failed unexpectedly: a bug to report. |

- `call`, present only with `NEEDS_SPARK`, is a read-only statement to show the user, never to
  run unasked. It stays runnable: only URI credentials are removed from it, so a tool never
  puts a credential in the statement.
- Credentials are kept out of the output. Data values (rows, struct fields included) lose the
  user and password of a URI and query or fragment parameters with a secret-looking name, such
  as `sig=`, and nothing else, so that a schema or a value reads as stored. Free text
  (warnings, gap details, error messages, echoed arguments) loses those plus secret-looking
  `key=value` pairs in any common notation (JSON, XML, `.option("key", "value")`,
  `--secret-option value`), authorization values, private keys
  and access key ids. A tool that returns configuration as key/value rows passes
  `secret_pairs=(key_column, value_column)` to `result()`, so that the value of a key that
  names a secret (a password, token, access, encryption or SAS key) is masked. Text of an
  exception raised by `hudi-rs` or by a bug is not shown, only its type, unless
  `LAKEHOUSE_TOOLS_DEBUG=1` is set.
- Table properties are what the table stores: `lt.table_options()` drops the base path, the
  options the tool opened the table with, and `hudi-defaults.conf` of `$HUDI_CONF_DIR` or
  `/etc/hudi/conf`, which the tools do not read when they open a table.
- `--help` and `--version` are results too, with one column, `usage`. Anything a tool or a
  library prints while working goes to stderr, so stdout holds the one JSON object only.
- A Spark `Row` in a result becomes a JSON object, as an Arrow struct does.

## Tool header

Every `.py` file under `skills/<skill>/scripts/` that can be run (a shebang, a main block, or
any top-level statement beyond imports, definitions and assignments) is a tool and declares one
header line in its leading comment block, the comment and blank lines before the first line of
code or docstring. A module the tools import may declare `# Tool helper: <what it is for>`
instead, and needs no line when it cannot be run. A tool without a header, a malformed header,
or a runnable file under `scripts/` that is not `.py` fails the build
(`check_tool_headers.py`, run in CI).

```python
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
```

| Field | Values |
|---|---|
| `Tool` | `metadata`, `data`, `metadata-action` or `data-action`, the classes of RFC-119 |
| `Formats` | `Hudi`, `Iceberg`, or `Hudi, Iceberg` |
| `Backends` | `python`, `spark`, or `python, spark` |
| `Benefits from Spark` | `yes` or `no` |

Metadata tools and metadata actions run on Python only and do not benefit from Spark. A data
tool has a Python back end and benefits from Spark. A data action has a Spark back end and
benefits from Spark.

## Writing a tool

```python
#!/usr/bin/env python3
# <license header>
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0"]
# ///
"""One line on what the tool returns."""

import sys

import lakehouse_tool as lt


def execute(args):
    table = lt.open_hudi_table(args.path)
    rows = [[key, value] for key, value in sorted(lt.table_options(table).items())]
    return lt.result(["property", "value"], rows, table=lt.table_identity(table),
                     limit=args.limit, secret_pairs=("property", "value"))


def parser():
    p = lt.Parser(prog="my_tool.py", description=__doc__)
    p.add_path()
    p.add_limit()
    return p


if __name__ == "__main__":
    sys.exit(lt.run("my_tool", parser(), execute))
```

- Keep Hudi format logic out of the script: anything that needs Hudi semantics goes through
  `hudi-rs`. Where `hudi-rs` lacks it, report a gap (`lt.gap(...)`, naming the issue that
  tracks it) or raise `CAPABILITY_NOT_AVAILABLE`. A tool never adds the missing capability
  itself.
- A tool in another skill's `scripts/` folder carries an identical copy of `lakehouse_tool.py`
  in its own folder; the header check fails when a tool imports it without a copy beside it,
  or when the copies differ.
- Call `hudi-rs` after opening through `lt.hudi_call(what, fn, ...)`, so that its failures
  become the fixed error codes.
- A tool that picks its back end at run time passes `engine=` to `result()` or `ToolError`.
- Test every output with `output_contract.assert_contract(out, exit_code)`.

## Timeline and commit tools

| Tool | Returns | Replaces |
|---|---|---|
| `commits_show.py` | Totals of each completed commit; `--compare-path` lists the commits only one of two tables has | `commits show`, `commits showarchived`, `commits compare`; `show_commits`, `show_archived_commits`, `commits_compare` |
| `timeline_inspect.py` | Instants of the active, archived or metadata-table timeline; one instant's contents (`--instant`); the history of a file group or partition (`--file-group`, `--trace-partition`); the slice holding a file (`--file`); every archived entry (`--archive-entries`); completed commits with empty metadata (`--empty-metadata`) | `timeline show`, `metadata timeline show`, `commits show_inflights`, `show archived commits`, `diff file`, `diff partition`, `repair show empty commit metadata`; `show_timeline`, `show_inflight_commits` |
| `commit_showpartitions.py` | Totals per partition of one or more commits | `commit showpartitions`; `show_commit_partitions` |
| `commit_showfiles.py` | One row per file a commit wrote | `commit showfiles`; `show_commit_files` |
| `commit_write_stats.py` | The totals of one commit, with average record size and writer time | `commit show_write_stats`; `show_commit_write_stats` |
| `write_amplification.py` | Records written over records updated, per commit and in total | `stats wa`; `stats_wa` |
| `timeline_copy.py` | Copies `.hoodie`, without data or write markers (`.hoodie/.temp`), to a local folder; `--export-json` writes each instant's contents | `export instants`; `export_instants` |

`timeline_support.py` is the module they share. The listings take `--start`/`--end` (both
included), `--include-archived` (its completed entries) and `--limit`, and list newest first. Tests:
`tests/skills/lakehouse-hudi-tools/test_timeline_tools.py` (hudi-rs replaced by a fake) and
`tests/skills/lakehouse-hudi-tools/integration/timeline/` (Spark-written tables of versions 6, 8
and 9, compared with the Spark SQL procedures; `build_timeline_fixtures.py` builds them).

The timeline tools use hudi-rs calls that no hudi-rs release has yet (apache/hudi-rs#1411,
apache/hudi-rs#1412, apache/hudi-rs#1413, apache/hudi-rs#1403). With hudi-rs 0.7.0 they return
`CAPABILITY_NOT_AVAILABLE` (`timeline_copy.py` only for `--export-json`), so CI runs their unit
tests only; the Spark comparison runs against a hudi-rs build that has those calls, and joins the
CI integration job once a release has them.
