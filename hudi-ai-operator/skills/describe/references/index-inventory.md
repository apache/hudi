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

# Index inventory

Use to inventory record lookup and data skipping. Reuse
[format detection](table-format-detection.md). For a question only about the
configured Hudi writer index, use [writer properties](writer-properties.md)
and any table settings it calls for. A metadata partition cannot establish
which index the writer uses.

An inventory always has **Write side** and **Read side**. For each entry give
the name, state, covered columns or expression, what it can speed up and the
supporting result.

## Hudi

```sh
python3 "$HUDI/metadata_stats.py" --path "$path"
python3 "$HUDI/metadata_partitions.py" --path "$path"
python3 "$HUDI/index_defs_read.py" --path "$path"
```

- **Write side.** Use [writer properties](writer-properties.md) for the
  configured lookup index and [table configuration](table-config.md) for its
  record key. On Hudi-managed non-native formats, include the stored index
  type or class from `table_desc` and any supplied Spark settings. Report
  conflicts before inferring an index. Explain the conditional `GLOBAL_SIMPLE`
  default when applicable. Mark unverified runtime choices unknown.
- **Read side.** Read metadata enablement and partition sizes from the first
  call. Match partitions and file group counts from the second with definitions,
  types and source fields from the third by index name. Keep the reported state.
  Distinguish a definition, a partition being built and an available index.
  For `record_index` use the count from the latest slices. Report the metadata
  compaction instant separately if present. A compaction can touch only some
  groups. A null count stays unknown.
  File group counts prove neither column coverage nor query use.
- Explain column statistics as file pruning, partition statistics as partition
  pruning, bloom filters as candidate file filtering, and record indexes as
  key lookups. Give the predicate or expression served by secondary and
  expression indexes. Report unknown coverage where columns are missing.
  If metadata is disabled, skip dependent partition lookups and still report
  writer evidence and any definitions separately.

## Iceberg

```sh
python3 "$ICEBERG/statistics_files.py" --path "$path"
python3 "$ICEBERG/schema_show.py" --path "$path"
```

- **Write side.** Leave the list empty. A write index is **not supported for
  this format**. For how updates are written see per-operation modes in
  [table configuration](table-config.md).
- **Read side.** Report column metrics modes, Parquet bloom filter settings,
  statistics and partition statistics files from the first call. Add the sort
  order from the second. Distinguish configured metrics and sort order from
  observed file coverage. For Hudi-managed Iceberg retain the Hudi write side
  and label the Iceberg reader evidence separately.

Load only the topics needed to explain a benefit or prerequisite from
`indexes/write-side`, `indexes/read-side`, `indexes/metadata-table`,
`iceberg/write-properties` and `iceberg/snapshots-and-metadata`.
