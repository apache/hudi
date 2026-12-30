---
topic: iceberg/row-level-changes
answers:
  - Does my Iceberg table rewrite files on update and delete, or write delete files?
  - What are position deletes, equality deletes and deletion vectors?
  - Why did reads get slower after many updates or deletes?
  - What removes delete files, and when?
applies_to: Apache Iceberg 1.12.0 (the release the docs at iceberg.apache.org/docs/latest describe on 2026-12-18). Row-level deletes need format version 2 or higher; deletion vectors need format version 3.
sources:
  - "format/spec.md @ apache-iceberg-1.12.0 (c234952a14bd): Row-level Deletes, Scan Planning, Delete Formats, Appendix E"
  - docs/docs/configuration.md, maintenance.md, spark-writes.md, spark-procedures.md, spark-queries.md, flink-writes.md @ apache-iceberg-1.12.0
  - "PyIceberg @ pyiceberg-0.12.0: mkdocs/docs/configuration.md, pyiceberg/table/__init__.py"
  - "Iceberg Java source @ apache-iceberg-1.12.0: core TableProperties.java, SnapshotSummary.java, PartitionsTable.java, deletes/BaseDVFileWriter.java, io/BaseTaskWriter.java, actions/BinPackRewriteFilePlanner.java, actions/RemoveDanglingDeleteFilesAction.java; api actions/RewriteDataFiles.java; spark/v4.0 SparkWriteConf.java, source/SparkRowLevelOperationBuilder.java, source/SparkTable.java; flink/v2.1 FlinkWriteConf.java, sink/BaseDeltaTaskWriter.java"
used_by: [table-config, metadata-check, table-service-check, table-service-debugger, table-service-tuning, layout-tuning]
last_verified: 2026-12-18 against the documentation and the Iceberg Java source at apache-iceberg-1.12.0 (items marked "to verify" are settled by neither)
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

# Iceberg row-level changes

## Always true

- Data files are never edited. A row is changed either by rewriting its data file (copy-on-write) or by adding a delete that hides the old row (merge-on-read).
- The mode is set per operation, by three table properties. All three default to `copy-on-write`.
- An update in merge-on-read mode is a delete of the old row plus an insert of the new row.
- Delete files are applied at read time, to data files in the same partition that are not newer than the delete.
- Nothing removes delete files on its own schedule. They go when a rewrite replaces the data files they apply to, and leave storage when the snapshots that reference them expire.
- Format version 1 has no row-level deletes at all.

## What it is for

Copy-on-write keeps reads simple and makes each change pay for rewriting whole files.
Merge-on-read makes a change cheap to write and moves the cost to readers and to later
compaction. The choice changes write cost, read cost and maintenance; it does not change
what a query returns.

## How it is configured

| Table property | Default | Applies to | Values |
|---|---|---|---|
| `write.delete.mode` | `copy-on-write` | `DELETE FROM` | `copy-on-write`, `merge-on-read` (version 2 and above) |
| `write.update.mode` | `copy-on-write` | `UPDATE` | same |
| `write.merge.mode` | `copy-on-write` | `MERGE INTO` | same |

Set them with `ALTER TABLE prod.db.tbl SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')`.
A change affects later writes only; existing files stay as they are.

Related properties:

| Table property | Default | Meaning |
|---|---|---|
| `write.delete.isolation-level`, `write.update.isolation-level`, `write.merge.isolation-level` | `serializable` | What a row-level command validates against concurrent commits: `serializable` or `snapshot` |
| `write.delete.granularity` | `partition` in the core library and the docs; Spark uses `file` when the property is not set | Granularity of generated delete files: `partition` or `file` |
| `write.delete.target-file-size-bytes` | `67108864` (64 MB) | Target size of delete files |
| `write.delete.format.default` | data file format | Delete file format |
| `write.upsert.enabled` | `false` (not listed on the table properties page) | Flink only: upsert mode on a version 2 table with a primary key or identifier fields |

By engine:

- Spark: `MERGE INTO`, `UPDATE` and row-level `DELETE FROM` need the Iceberg SQL extensions. Spark reads the three mode properties from the table only; there is no session or write option for them. Merge-on-read in Spark writes position delete files on version 2 and deletion vectors (Puffin) on version 3.
- Flink: upsert mode (`write.upsert.enabled`, or write option `upsert-enabled`) deletes by key and writes equality delete files. On version 3, the Flink sink can convert equality deletes to deletion vectors after commit (`convertEqualityDeletes()`).
- PyIceberg 0.12.0: reads only `write.delete.mode`, and does not write delete files. With `merge-on-read` it warns `Merge on read is not yet supported, falling back to copy-on-write`.
- A `DELETE FROM` whose filter matches whole files (for example whole partitions) is a metadata-only delete in either mode: files are dropped, nothing is rewritten.

## The three delete formats

| Format | Version | Identifies a deleted row by | Notes |
|---|---|---|---|
| Position delete file | 2 (deprecated in 3) | Data file path and row position | Rows sorted by file path then position. One file may cover many data files. |
| Equality delete file | 2 and 3 | Values of one or more columns, for example `id = 5` | Written without reading the data. Applies to every older data file in the partition, or to the whole table if written with an unpartitioned spec. |
| Deletion vector | 3 | A bitmap of positions for one data file | Stored as a blob in a Puffin file. At most one per data file per snapshot; a writer merges new deletes into the existing vector. |

On a version 3 table, writers must not add new position delete files. Position delete files
that existed before an upgrade from version 2 remain valid, and are merged into the deletion
vector when one is written for that data file.

## How delete files affect read cost

- Position deletes and deletion vectors: the reader loads the positions that apply to each data file and skips those rows. Cost grows with the number of delete files per data file. A deletion vector caps this at one per data file; when one is present, readers ignore matching position delete files.
- Equality deletes: the reader must compare rows of every older data file in the partition against the delete values. Cost grows with the number of equality delete files and the data they cover, and they cannot be narrowed to one data file.
- Delete files also carry column metrics, so a scan can skip a delete file that cannot match its filter.
- Sequence numbers decide what applies: a position delete or vector applies to data files with a sequence number less than or equal to its own; an equality delete applies only to data files with a strictly lower sequence number.

## When delete files are removed

| Action | What it does to deletes |
|---|---|
| `rewrite_data_files` (Spark procedure) | Rewrites data files with deletes applied. A data file is picked up for its deletes when it meets `delete-file-threshold` (default `2147483647`, effectively off) or `delete-ratio-threshold` (default `0.3`). With `remove-dangling-deletes` = `true` (default `false`) it also drops delete files that no longer apply to any live data file, in an extra commit. |
| `rewrite_position_delete_files` (Spark procedure) | Compacts small position delete files into larger ones, and drops records that point at data files that are no longer live. Does not touch equality deletes. |
| `removeDanglingDeleteFiles` (Java and Spark action, no SQL procedure) | Metadata-only removal of whole delete files that no longer apply to any live data file. The docs call it a no-op on unpartitioned tables, where every commit already drops such deletes table-wide; the action has no explicit check for it. |
| `expire_snapshots` | Physically deletes data and delete files once no retained snapshot references them. The steps above only stop the current snapshot from using them. |

`rewrite_data_files` uses the sequence number from when the compaction started by default
(`use-starting-sequence-number` = `true`), so that deletes committed while it ran still apply
to the rewritten files.

## What working looks like

- In `snapshots`, `summary` shows what a commit wrote: `added-delete-files`, `added-position-delete-files`, `added-equality-delete-files`, `added-dvs`, and running totals `total-delete-files`, `total-position-deletes`, `total-equality-deletes`.
- In `files` or `delete_files`, `content` is `1` for position deletes and `2` for equality deletes. A deletion vector appears with `content` `1` and `file_format` `PUFFIN`.
- In `partitions`, `position_delete_file_count` and `equality_delete_file_count` rise between compactions and fall after one.
- A copy-on-write table has `total-delete-files` at zero and rewrites data files on every change.

## Looks wrong but is fine

- A small update that rewrites large files. That is copy-on-write, the default.
- Delete files in a table whose three mode properties say `copy-on-write`. A different writer (for example Flink upsert) or an earlier setting wrote them.
- Delete files that remain after `rewrite_data_files`. Without `remove-dangling-deletes` they stay in metadata until a later rewrite or removal, and stay on storage until snapshots expire.
- Position delete files on a version 3 table. They predate the upgrade.
- `record_count` in `partitions` higher than `SELECT count(*)`. That view does not apply deletes.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Reads slow down steadily on a table with frequent updates | Merge-on-read with no data file rewrite; delete files pile up | this topic, `iceberg/maintenance` |
| Reads slow and `total-equality-deletes` is large | Equality deletes from a streaming upsert writer, never compacted | this topic |
| Row-level command fails with a validation or conflict error | A concurrent commit touched the same files or partitions under `serializable` isolation | `iceberg/snapshots-and-metadata` |
| `rewrite_data_files` commit conflicts with a running writer | Writer and compaction changed the same files | run with `partial-progress.enabled`, or narrow with `where` |
| Setting `merge-on-read` has no effect | Table is format version 1, or the writer does not read the property | `iceberg/snapshots-and-metadata` (format versions) |
| Storage does not shrink after compaction | Old data and delete files are still referenced by unexpired snapshots, branches or tags | `iceberg/branches-and-tags` |
| Writes are slow and every commit rewrites many files | Copy-on-write on a table with scattered updates | this topic |

## Choosing

- Mostly appends, occasional bulk deletes or backfills, read-heavy: leave copy-on-write.
- Frequent small updates or deletes spread over many files: merge-on-read, plus a scheduled `rewrite_data_files`. Without the schedule, read cost only grows.
- Modes can differ per operation. A common split is merge-on-read for `MERGE INTO` and `UPDATE`, copy-on-write for rare `DELETE FROM`.
- Prefer position deletes or deletion vectors over equality deletes when the writer can find the row position. Equality deletes are for writers that cannot read before they write.
- Version 3 with deletion vectors bounds the number of deletes per data file, if every engine on the table supports version 3.
- Lower `delete-ratio-threshold` or set `delete-file-threshold` when reads matter more than compaction cost.

## Related

`iceberg/snapshots-and-metadata`, `iceberg/partitioning-and-evolution`, `iceberg/branches-and-tags`,
`iceberg/maintenance`. The Hudi counterparts are `concepts/table-types` and
`table-services/compaction`. Note the difference: in Iceberg the mode is chosen per operation
through table properties, and a table can hold files written under both.
