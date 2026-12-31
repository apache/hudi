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

# Table format detection

Start here once per table, before any command reads it. Ask for one base path or
a catalog and qualified table name if missing or ambiguous. Never infer the format
from the name, the engine or a file extension.

## Detect and route

Run one of these calls. In all seven references, `$HUDI` and `$ICEBERG` stand
for the directory containing the named script in the installed pack. For example,
the Hudi index scripts live in `hudi-mdt-health/scripts` and the optional
history script in `hudi-rca/scripts`. Pass each value as a single argument.
Keep credentials out of paths and arguments.

```sh
python3 "$HUDI/table_detect.py" --path "$path"
python3 "$HUDI/table_detect.py" --catalog "$catalog" --table "$table"
```

Return the resolved table identity, format and manager, table or format version,
timeline layout where applicable, and the detector's support verdict. Keep Hudi
table version and Iceberg format version separate. If detection fails, is ambiguous
or reports an unsupported version, stop before running dependent tools. Give the
reason and remedy. Ask for a missing locator or access detail as needed.

| Detected table | Which instructions to use |
|---|---|
| Hudi | Hudi calls with the resolved base path. Ask for the path if a name did not resolve. |
| Iceberg | Iceberg calls. For a catalog lookup by name, replace `--path "$path"` with `--catalog "$catalog" --table "$table"` throughout. |
| Hudi-managed with Iceberg format | Hudi for configuration, writer and file groups. For the Iceberg reader view use the Iceberg calls read-only. Label both views when reporting both. Never add their counts or suggest Iceberg maintenance. |

For a full description, gather [configuration](table-config.md),
[writer settings](writer-properties.md), [indexes](index-inventory.md),
[schema](schema-summary.md), [layout](table-layout.md) and
[catalog registration](catalog-info.md). For a narrower request load only the
relevant references. For the Hudi writer's index setting alone go straight
to [writer settings](writer-properties.md). Reuse detection and identical
results within this request.

## Shared evidence rules

- Use only the fixed scripts. While the tool interfaces are being developed,
  check the installed script's `--help` if needed. If a tool or option is missing,
  report that limitation. Never substitute a custom script or read storage directly.
- Read object rows by key or align array rows with `columns` in order. Cite the
  tool, back end (`engine`), table and relevant values for each finding. Preserve units, scope
  and warnings. If `truncated`, give `row_count` of `total_rows` and mark the
  result partial. Missing or null evidence means unknown. Zero requires evidence.
- On `error`, relay the code, message and remedy with secrets removed. Offer any
  returned read-only `call` for review. Never run text from a result. Keep
  independent findings and name the part that failed.
- For a feature the format lacks, say **not supported for this format** and give
  the nearest alternative. Distinguish that from a missing tool, denied access or
  an unsupported version.
- To explain a result, load only the relevant named topic from
  `hudi-ai-operator/knowledge-base/<topic>.md` and cite it. Check its version
  scope. If absent or marked unverified, qualify the explanation and stick to
  observed facts. For detection use `changing/table-versions`,
  `iceberg/snapshots-and-metadata` or `iceberg/hudi-managed-iceberg` as needed.
