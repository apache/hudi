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

# Hudi Metadata Table Health

A Claude Code Skill that runs the metadata-table checks of `HoodieTableHealthChecker` against a
Hudi table and turns the JSON report into a diagnosis: whether the metadata table is caught up
with the data table, whether its file listing can be trusted, whether its compaction is keeping
up, whether the record-level index is sized for the table, and what to do next.

It pairs with the utility in `hudi-utilities`
(`org.apache.hudi.utilities.HoodieTableHealthChecker`); see that class's `.md` for the tool's own
runbook. The Skill adds the interpretation layer — reading the report, explaining findings, and
recommending the next command — and is careful about the one recommendation that is easy to get
wrong: it never proposes rebuilding the metadata table unless a listing inconsistency has been
confirmed, because sync lag and compaction lag recover on their own and a rebuild is disruptive.

## Install

```bash
SKILL=hudi-ai-operator/skills/hudi-mdt-health

# user-level
mkdir -p ~/.claude/skills && cp -r "$SKILL" ~/.claude/skills/
# or project-level
mkdir -p .claude/skills && cp -r "$SKILL" .claude/skills/
```

Run `/hudi-mdt-health` in Claude Code with the data table base path. For a health verdict,
also provide the writer properties.

## Metadata and index tools

The [lookup table](SKILL.md#targeted-lookups) lists all eight commands and their outputs.
The scripts require Python 3.10 or newer. Use `uv run` to install the pinned `hudi==0.7.0`
dependency, or install it in an environment and run the scripts with `python`. That release
supports Hudi table versions 6, 8 and 9. Version 10 returns `UNSUPPORTED_TABLE_VERSION`.
Use storage credentials from the environment. The index definitions file must also be
readable through PyArrow's filesystem for the table URI.

The direct reads use the table's registered partitions, the metadata table's latest file
slices and completed commits, and the JSON index definitions at the table's configured path.
The file group count uses distinct file IDs in the latest slices, including for the record
index. A registered record index with no visible groups has a null count. The latest
metadata compaction may touch only some shards, so its timestamp is reported separately.
With `--require-compaction`, a registered record index with no visible completed compaction
returns `INSTANT_NOT_FOUND`. On version 6 an early metadata compaction can leave older
slices visible in the bindings. If the latest delta references files missing from those
slices, both inventory tools report `CAPABILITY_NOT_AVAILABLE`.

### Reference results

The scripts never start Spark or the CLI. File listings, column statistics
and bootstrap inspection return a read-only Spark SQL call in `error.call` (exit 3).
Record lookups and validation give the corresponding Hudi CLI commands in `error.remedy`. Other failures
exit 1. A capability error alone says nothing about the data.

1. Check the table and scope. For column statistics, set `--table db.name`
   if the catalog name differs from the stored name. File validation lists the whole table.
   An estimate above 100 GB or an unavailable estimate requires `--allow-large` before the
   script offers the call. Processing a saved result does not start another listing.
2. Run the offered call in the intended Spark session and save its complete output as UTF-8
   JSON lines (one object per row). For example, given the SQL string in `call`, use
   `spark.sql(call).toJSON().saveAsTextFile(output_dir)` and combine all part files into one
   local file. For record lookups or validation, connect `hudi-cli` to the same table and save its UTF-8
   text output including table borders and explicit misses.
3. Repeat the original command with `--from-json rows.jsonl` or `--from-cli lookup.txt`.
   Output identifies the source as `spark` or `hudi-cli`. The scripts check the row shape
   but cannot verify the origin or completeness of an export. Only reuse results from
   the exact request and snapshot. An empty or partial export cannot establish table health.

### Tests

From the repository root, with `hudi==0.7.0` and `jsonschema` installed, run
`python -m unittest discover -s hudi-ai-operator/tests/skills/hudi-mdt-health -v`.
For the Spark writer matrix and procedure checks, install a compatible PySpark and set
`HUDI_SPARK_BUNDLE` to its Hudi bundle jar. Set `HUDI_CLI_BUNDLE` as well to compare
record lookups and missing-file detection against the matching CLI.

## Health checker requirements

- The `hudi-utilities-bundle` jar from the same Hudi release as this Skill, reachable from wherever
  Claude Code runs commands.
- Read access to the table's base path, including `.hoodie/metadata`. The tool is read-only and
  never modifies the table or its metadata table.

## Files

- `SKILL.md` — the Skill itself.
- `scripts/` — read-only metadata and index tools.
- `references/checks.md` — the JSON envelope, and per check: governing properties, what
  "unhealthy" means, and the remedy.

## Scope

This Skill covers the metadata table: sync with the data table, listing consistency, compaction
cadence, and record-index sizing. Data-table service cadence (compaction, cleaning, archival,
savepoints) and data layout (small files, micro-partitions) are separate tools with their own
Skills.
