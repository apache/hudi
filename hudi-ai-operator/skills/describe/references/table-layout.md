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

# Table layout

Use for whole-table file counts in `describe` and size distribution in
`summarize`. Start with [format detection](table-format-detection.md).
For the contents of one file group or partition, hand off to `inspect`.

Run the data tool for the selected view. Start with Python. Respect the
tool's size guard and the user's saved execution choice. If a large scan
needs a decision, use the shared Spark choice before continuing. Offer only
available options, including the tool's printed command for running elsewhere.
Never bypass a guard by listing files yourself.

## Hudi

```sh
python3 "$HUDI/table_layout.py" --path "$path"
```

Return partition count, file groups, base files and log files separately.
Keep the tool's scope (such as latest slices) and instant. File groups can
have multiple files. Do not derive their count from the file totals.

## Iceberg

```sh
python3 "$ICEBERG/files_summary.py" --path "$path"
```

Return the snapshot, partition count, data files and delete files, with
per-spec counts where present. File groups and Hudi logs are **not supported
for this format**. Use the data and delete file breakdown instead. A delete
file count does not measure the number of deleted rows.

## Answer

For `describe`, stop at totals. For `summarize`, include the full reported
size distribution with units, boundaries or percentiles and file kinds.
Preserve any reported small-file share, threshold, skew, hot partitions or
per-partition counts. Do not invent missing percentiles, combine overlapping
views, or extrapolate from truncated detail rows.

Load `concepts/file-layout`, `concepts/partitioning`, `iceberg/row-level-changes`
or `iceberg/partitioning-and-evolution` only when explaining those results.
