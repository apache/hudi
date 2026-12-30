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

# layout-tuning

Use to choose the table type, the file size and whether to cluster. Follow the
[shared rules](README.md). Load `concepts/table-types` and `designing/by-workload`. For the
partition column and its granularity use `partition-design`.

## New table

Needs `updatePattern`, `writers`, `freshnessSeconds`, `volumeBytes` and `queryPatterns`.

### Table type

| Workload | Table type |
| --- | --- |
| Records never change | `COPY_ON_WRITE` |
| Updates hit **only** a few recent partitions, or arrive in batches hours apart | `COPY_ON_WRITE` |
| The table is small and updates are spread out | `COPY_ON_WRITE` |
| The table is large and frequent updates are spread across it | `MERGE_ON_READ` |
| Commits must finish within minutes and updates touch many files | `MERGE_ON_READ` |

If most updates are recent but some reach old partitions, look at the commit interval. Within minutes,
choose merge-on-read. Otherwise choose copy-on-write and record commit time as what to measure.

Merge-on-read makes writes cheaper and adds compaction, which must keep running or reads slow down
without limit. Ask whether the team can run and watch it. If not, recommend copy-on-write and say
when that would stop being enough.

Check the readers in `engines`. One that reads only base files sees merge-on-read data
as of the last compaction. BigQuery does, and Trino documents only read-optimized queries. If that is
too old for `freshnessSeconds`, this check **overrides the table above**. Choose copy-on-write if commits
still fit their interval, and name commit time as what to measure. Otherwise stay on merge-on-read and
compact more often.

The type is fixed at creation. Ask the user to confirm it.

### File size

Keep the defaults: files grow to 120 MB (`hoodie.parquet.max.file.size`) and files under 100 MB
(`hoodie.parquet.small.file.limit`) receive new records first. Change them only for a stated reason.

The write operation decides whether small files are filled:

| Workload | Operation | Small files |
| --- | --- | --- |
| Records change | `upsert` | Filled on write |
| Append-only | `insert` | Filled on write |
| Append-only, write speed matters most | `bulk_insert` | Not filled. Plan clustering |
| Large first load | `bulk_insert`, then the operation for the ongoing workload | Plan one clustering pass |

`insert` and `bulk_insert` do not check for existing keys, so loading the same data twice creates
duplicates.

### Clustering

Leave it off unless one of these holds:

- `bulk_insert` is used and leaves small files.
- Most queries filter on a column that is **not** the partition column. Sort by that column.

Clustering rejects updates to the files it is rewriting. For a table with frequent updates, say
this and prefer to add clustering later, from measurements. Sizes are given in bytes.

## Return

Add to the bundle only what differs from the default:

```json
{"bundle": {"writer": {
  "hoodie.datasource.write.table.type": "MERGE_ON_READ",
  "hoodie.datasource.write.operation": "upsert"}}}
```

Always state the table type and the operation, even when they are the default. Without a record key a
Spark DataFrame job otherwise uses `bulk_insert`. Hudi Streamer ignores both properties. It needs
`--table-type`, and `--op` for anything but `UPSERT`, so put those flags in `operations`. Add to `durability` that changing it
rewrites the table. Add to `revisit` what to measure, such as commit time against the commit
interval for copy-on-write.
