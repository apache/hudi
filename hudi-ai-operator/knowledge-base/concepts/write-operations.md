---
topic: concepts/write-operations
answers:
  - What is the difference between upsert, insert and bulk insert?
  - Which operation does my writer use by default?
  - What does each operation leave on the timeline?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/write_operations.md, writing_data.md @ asf-site ba7e6f79f7
  - WriteOperationType.java, CommitUtils.java, DataSourceOptions.scala, HoodieSparkSqlWriter.scala, ProvidesHoodieConfig.scala, FlinkOptions.java, HoodieStreamer.java, HoodieTimeline.java @ master
used_by: [write-activity, commit-detail, workload-classification, write-performance-analysis, data-correctness-debugger, key-design]
last_verified: 2026-12-18 (items marked "to verify" are not yet checked)
---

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

# Write operations

## Always true

- The operation is a writer setting. It is chosen per write, and is not stored as a table property.
- Only upsert and delete look up existing records through the index. Insert and bulk insert do not.
- A write to a copy-on-write table completes as a `commit`; to a merge-on-read table, as a `deltacommit`. Operations that replace file groups complete as a `replacecommit` on both.
- The operation of each commit is recorded in its commit metadata, so past writes can be classified from the timeline.

## The operations

| Operation | What it does | Index lookup | Typical use |
|---|---|---|---|
| `upsert` | Updates records whose key exists, inserts the rest | Yes | Change data, mutable tables |
| `insert` | Writes records as new, with small-file handling | No | Append-only data where latency matters more than layout |
| `bulk_insert` | Writes records as new, with no small-file handling; scales to large loads and can sort on write | No | Initial load, backfill |
| `delete` | Removes records by key | Yes | Deletes by key |
| `delete_partition` | Drops whole partitions | No | Retention by partition |
| `insert_overwrite` | Replaces the partitions present in the incoming data | No | Reprocessing a partition |
| `insert_overwrite_table` | Replaces the whole table's contents | No | Full refresh |

Variants ending in `_prepped` are for callers that have already located the
records, such as Spark SQL commands; users do not set them directly. SQL statements map onto these: `MERGE INTO` and `UPDATE` to upsert,
`DELETE` to delete, `INSERT OVERWRITE` to the overwrite operations.

## Default per writer

| Writer | Default | Setting |
|---|---|---|
| Spark DataFrame writer | `upsert`. When the operation is not set and no record key is configured, `bulk_insert`. When a drop-duplicates setting is on, `upsert` becomes `insert` | `hoodie.datasource.write.operation` |
| Spark SQL `INSERT INTO` | `insert`; `INSERT OVERWRITE` uses the overwrite operations | `hoodie.spark.sql.insert.into.operation` |
| Flink | `upsert` | `write.operation` |
| Hudi Streamer | `upsert` | `--op` |

## What each leaves behind

- `upsert`, `insert`, `bulk_insert`, `delete`: a `commit` or `deltacommit`.
- `insert_overwrite`, `insert_overwrite_table`, `delete_partition`: a `replacecommit`. The replaced file groups stay on storage until the cleaner removes them.
- Commit metadata carries the operation type and, per file, counts of records written, inserted, updated and deleted.

## Looks wrong but is fine

- Storage does not shrink right after an overwrite or a partition delete. The old file groups wait for cleaning.
- An `upsert` commit that reports only inserts. The incoming keys were all new.
- Many small files after `bulk_insert`. It does not size files against existing ones; clustering does that afterwards.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Duplicate record keys | `insert` or `bulk_insert` used on data that contains existing keys; these do not look up the index | `lists/failure-patterns` (wrong operation or index) |
| Upserts slow, most time in index lookup | Index choice or parallelism, not the operation | `indexes/write-side` |
| Spark SQL `INSERT INTO` did not update existing rows | Its default operation is `insert` | this topic |
| Updates expected, table is append-only by design | Workload and operation do not match | `designing/by-workload` |

## Choosing

- Keys can repeat and the latest must win: `upsert`.
- Data is append-only and keys never repeat: `insert`; it skips the index lookup.
- A large first load or backfill: `bulk_insert`, then normal writes.
- Reprocessing a partition: `insert_overwrite`.

## Related

`concepts/keys-and-merging`, `indexes/write-side`, `concepts/timeline`, `table-services/cleaning`.
