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

# Hudi Table Health

Check a Hudi table with the [Python health tools](references/health-tools.md) or run the
Java utility `org.apache.hudi.utilities.HoodieTableHealthChecker`. Both paths are read-only.
Supply the writer settings to evaluate service cadence against the actual triggers.

## Install

The version checks use shared lists in `knowledge-base/lists`.
Run from the root of a Hudi checkout. Set `DEST=.claude` for a project install.

```bash
DEST="$HOME/.claude"
SKILL=hudi-ai-operator/skills/hudi-table-health
mkdir -p "$DEST/skills"
cp -R "$SKILL" "$DEST/skills/"
cp -R hudi-ai-operator/knowledge-base "$DEST/"
```

Then `/hudi-table-health` in Claude Code. You will be asked for the table base path and the writer
properties file; have both ready.

## Requirements

- Read access to the table's base path.
- For Python, use Python 3.10+ and `python -m pip install hudi==0.7.0`, or run each script
  with `uv run` to use its declared dependency. This release reads table versions 6, 8 and 9.
  Deep record index sizing also needs PyArrow filesystem access to the table's index definitions.
- For Java, use the `hudi-utilities-bundle` jar from the corresponding Hudi release.

## Files

- `SKILL.md` — the Skill itself.
- `references/checks.md` — the JSON envelope, and per check: governing properties, what
  "unhealthy" means, and the remedy.

## Testing from the repository root

```bash
python -m pip install 'jsonschema>=4.18,<5' 'pyarrow>=18.1.0'
python -m unittest discover -s hudi-ai-operator/tests/skills/hudi-table-health -v
```

For the optional Spark comparison, install `hudi==0.7.0` and `pyspark==3.5.7`, use JDK 17
and set `HUDI_SPARK_BUNDLE` and `HUDI_UTILITIES_BUNDLE` to matching local Spark 3.5 and
utilities **slim** bundle jars built from this branch (Scala 2.12). Rerun the same command.
The test creates temporary tables for each supported version, table type and partitioning
choice. It also verifies the bindings reject a version 10 table.
