---
topic: concepts/table-types
answers:
  - What is the difference between a copy-on-write and a merge-on-read table?
  - Which query types and table services does each table type have?
  - How is the table type set, and can it be changed later?
  - Which table type should I choose for my workload?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/table_types.md @ asf-site ba7e6f79f7
  - HoodieTableConfig.java, HoodieTimeline.java, DataSourceOptions.scala, HoodieOptionConfig.scala, HoodieWriterUtils.scala, HoodieSparkSqlWriter.scala, HoodieCatalogTable.scala, FlinkOptions.java, HoodieTableFactory.java, HoodieStreamer.java, HoodieIndex.java, HiveSyncTool.java @ master
  - hudi-architect decision-tables (Table type), hudi-optimizer capability-catalog (CAP-006)
used_by: [table-config, workload-classification, design-review, write-performance-analysis, read-performance-analysis, table-service-check]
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

# Table types

## Always true

- There are two table types: `COPY_ON_WRITE` and `MERGE_ON_READ`. The type is the table property `hoodie.table.type` in `.hoodie/hoodie.properties`. Its default is `COPY_ON_WRITE`.
- The type is fixed when the table is created. Changing it means rewriting the table.
- A copy-on-write table keeps its records in base files only. A merge-on-read table keeps them in base files plus log files. With CDC enabled, either type can also have supplemental CDC log files, which snapshot reads do not use.
- A write to a copy-on-write table completes as a `commit`. A write to a merge-on-read table completes as a `deltacommit`.
- Only merge-on-read tables compact. Cleaning, clustering, archival and indexing apply to both.
- Indexes, atomic commits, incremental queries and time travel work the same way on both types.

## What it is for

The table type decides where the cost of an update is paid.

| | Copy-on-write | Merge-on-read |
|---|---|---|
| Update or delete on write | Rewrites the whole base file of every file group it touches | Appends the changed records to a log file in the file group |
| Insert on write | New base file, or rewrite of a small base file to grow it | Same as copy-on-write on Spark with the default index. Goes to a log file when the index can index log files (for example the Flink state index) |
| Snapshot read | Reads base files only | Reads base files and merges their log files at query time |
| Write amplification | High: one changed record rewrites a whole file | Low: bytes written are close to bytes changed |
| Read cost | Lowest: plain columnar files | Grows with the amount of uncompacted log data |
| Deferred work | None | Compaction, which later merges log files into a new base file |

The table type does not change what the table contains. It changes write latency,
read latency and which table services are required.

## Query types per table type

| Query type | Copy-on-write | Merge-on-read |
|---|---|---|
| Snapshot | Yes | Yes, with merge of log files |
| Read optimized | Same result as snapshot | Yes: base files only, so it shows data as of the last compaction of each file group |
| Incremental (latest state) | Yes | Yes |
| Incremental (CDC format) | Yes, when `hoodie.table.cdc.enabled` is `true` | Yes, same condition |
| Time travel | Yes | Yes |

On Spark the query type is `hoodie.datasource.query.type` (`snapshot` by default,
`read_optimized`, `incremental`). Hive sync registers a merge-on-read table with the
suffix `_ro` for read optimized and `_rt` for snapshot, and by default also under the
plain name as snapshot. See `concepts/query-types`.

## Table services per table type

| Service | Copy-on-write | Merge-on-read |
|---|---|---|
| Cleaning | Yes | Yes |
| Archival | Yes | Yes |
| Clustering | Yes | Yes |
| Compaction | No | Yes, and required for read cost to stay bounded |
| Log compaction | No | Yes, optional |
| Async indexing | Yes | Yes |

## How it is turned on

| Writer | Setting | Default |
|---|---|---|
| Spark DataFrame writer | `hoodie.datasource.write.table.type` = `COPY_ON_WRITE` or `MERGE_ON_READ` | `COPY_ON_WRITE` |
| Spark SQL `CREATE TABLE` | `type` = `cow` or `mor` in `TBLPROPERTIES` | `cow` |
| Flink | `table.type` = `COPY_ON_WRITE` or `MERGE_ON_READ` | `COPY_ON_WRITE` |
| Hudi Streamer | `--table-type` = `COPY_ON_WRITE` or `MERGE_ON_READ` | None; the argument is required |

The value is read only when the table is created. After that the stored property
wins. What a writer does when it passes a different type than the stored one:

- Spark DataFrame writer and Structured Streaming sink: `hoodie.datasource.write.table.type` is not compared with the stored `hoodie.table.type`, so there is no error. The write itself uses the stored type; the passed value still steers side settings (the inline compaction default, the table names for catalog sync). Only the key `hoodie.table.type` passed directly with a different value fails with `Config conflict`.
- Spark SQL: `CREATE TABLE` over an existing table path with a different `type` fails with `Config conflict` listing `hoodie.table.type`.
- Flink: logs the error `Table type conflict` and continues with the stored type.
- Hudi Streamer: to verify.

## What working looks like

- Copy-on-write: the timeline shows `commit` instants for writes. Partition folders hold only base files, plus CDC log files if `hoodie.table.cdc.enabled` is `true`.
- Merge-on-read: the timeline shows `deltacommit` instants for writes and a `commit` for each completed compaction. Partition folders hold base files and log files. Log file names contain `.log.`; up to table version 9 they start with a dot, and from version 10 they do not (`concepts/file-layout`).
- On both: `replacecommit` for clustering and for overwrite operations, and `clean` instants.

## Looks wrong but is fine

- A merge-on-read table with no log files. On Spark with the default index, inserts go to base files; log files appear only once there are updates or deletes.
- Log files with `.cdc` in the name on a copy-on-write table with CDC enabled. Updates write them for CDC queries. They do not make the table merge-on-read and do not need compaction.
- A `commit` instant on a merge-on-read table. That is a completed compaction, not a write.
- A read-optimized query that returns older data than a snapshot query on the same merge-on-read table. It does not read log files.
- A read-optimized query that mixes freshness across file groups. Each file group is as fresh as its own last compaction.
- A copy-on-write write that produces far more bytes than the input. Each touched file is rewritten in full.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Snapshot queries on a merge-on-read table slow down over time | Compaction is not running or is behind, so each slice carries many log files | `table-services/compaction` |
| Users see stale data on a merge-on-read table | They query the `_ro` table or use `read_optimized` | `concepts/query-types` |
| Copy-on-write writes are slow and write much more than the input | Updates are spread over many file groups; every one is rewritten | `designing/by-workload`, `writing/write-path` |
| Spark SQL `CREATE TABLE` fails with `Config conflict` on `hoodie.table.type` | The statement gives a `type` different from the existing table's | this topic |
| A merge-on-read table gets a `_ro` and `_rt` table in the catalog from a job believed to write copy-on-write, or the reverse | The job's table type option differs from the stored type and was not rejected | this topic |
| Merge-on-read chosen for an append-only table | No updates means no write amplification to save; the read merge and compaction are cost with no benefit | this topic |

## Choosing

- Append-only or immutable data: copy-on-write. There is nothing for log files to save.
- Batch pipelines that run every few hours, read-heavy tables, slowly changing tables: copy-on-write. It is the simpler one to operate.
- Frequent updates or deletes spread over many file groups, change data capture, streaming ingestion with a low write latency target: merge-on-read.
- Choose merge-on-read only if compaction will be run and watched. A merge-on-read table without working compaction gets slower without limit.
- Updates concentrated in a few file groups: copy-on-write is often enough, because few files are rewritten.
- Readers that can only read plain base files: copy-on-write, or merge-on-read with those readers on the read-optimized view and its staleness accepted.
- Moving an existing table from copy-on-write to merge-on-read is a redesign, not a tuning step. Measure the write amplification first.

## Related

`concepts/file-layout`, `concepts/timeline`, `concepts/query-types`,
`concepts/write-operations`, `table-services/compaction`, `table-services/overview`,
`designing/by-workload`.
