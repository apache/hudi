---
topic: changing/migration
answers:
  - How do I bring an existing Parquet or Hive table into Hudi?
  - What is the difference between metadata-only and full-record bootstrap?
  - How do I move a Hudi table to new keys, partitioning or table type, and cut over safely?
applies_to: Hudi 1.x, table versions 8 and 9 (bootstrap dates from 0.6.0 and is used the same way)
sources:
  - website/docs/migration_guide.md @ asf-site ba7e6f79f7
  - HoodieBootstrapConfig.java, BootstrapMode.java, SparkBootstrapCommitActionExecutor.java, BootstrapExecutorUtils.java, RunBootstrapProcedure.scala, ShowBootstrapMappingProcedure.scala, CopyToTableProcedure.scala, BootstrapCommand.java (CLI), HoodieStreamer.java, HoodieTimeline.java, HoodieWriterUtils.scala, HoodieSparkSqlWriter.scala, IncrementalQueryAnalyzer.java, HoodieCDCExtractor.java, HoodieCDCFileIndex.scala @ master
used_by: [migration-strategy, table-change-classification, design-review, data-correctness-debugger, source-table-assessment, migration-validation, cutover-planning]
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

# Migration

## Always true

- There is no in-place conversion. Every path creates a Hudi table at a new base path; the source is read, and for metadata-only bootstrap it stays in use.
- A property that is fixed once a table exists (record key, partition fields, key generator, table type) is changed by loading a new table from the old one. See `changing/in-place-changes`.
- A rewrite produces new commit times. Time travel history and incremental checkpoints from the old table do not carry over.
- `bulk_insert` and bootstrap do not check for duplicate keys. Uniqueness of the chosen record key in the source is the migrator's job.
- Decide keys, partitioning and table type for the workload after the migration, not for the load. See `designing/by-workload`.

## What it is for

Two situations: bringing data that is not Hudi (plain Parquet, a Hive table) under
Hudi, and moving a Hudi table to a new table with a different design. Both end with
the same steps: load, validate, catch up, cut over.

## Ways to bring existing data in

| Path | What it does | What stays in place | Cost |
|---|---|---|---|
| Rewrite with `bulk_insert` | Reads the source with Spark and writes it as a Hudi table | Nothing is shared. The source can be deleted afterwards | Full read and write of the data |
| Bootstrap, `FULL_RECORD` | Copies full records into Hudi and adds the meta columns. The code describes it as functionally equivalent to a bulk insert | Nothing is shared. Hudi works even if the source is modified or deleted | Full read and write |
| Bootstrap, `METADATA_ONLY` | Writes "skeleton" files holding only the Hudi meta columns, plus a bootstrap index that maps each skeleton file to its source file | The original data files stay at the source path and are read from there | Reads keys only; avoids rewriting the data |
| Hudi for new partitions only | Start writing new partitions with Hudi and leave old partitions as they are | Old partitions are not Hudi managed: no upserts or incremental queries on them | None for history (described on the website; to verify on 1.x) |

Metadata-only bootstrap carries a hard dependency: Hudi relies on the files in the
original location and will lose or corrupt data if they are deleted or modified.
Nothing else may write to, compact or expire the source after bootstrap.

The website also describes translating Delta Lake or Iceberg metadata with Apache
XTable instead of rewriting. That is a separate project; nothing in the Hudi code
read here confirms its behaviour (to verify).

## How bootstrap is run

| Entry point | How |
|---|---|
| Spark SQL procedure | `run_bootstrap`. Required: `table`, `table_type`, `bootstrap_path` (source), `base_path` (new table), `rowKey_field`. Optional, with defaults: `partition_path_field` (empty), `selector_class` (metadata-only selector), `key_generator_class` (`SimpleKeyGenerator`), `parallelism` (`1500`), `bootstrap_overwrite` (`false`), `enable_hive_sync` (`false`), `options`. `bootstrap_path` and `base_path` must be different. |
| Hudi Streamer | `--run-bootstrap`, with `hoodie.bootstrap.base.path` and the key and partition field settings |
| CLI | `bootstrap run` with `--srcPath`, `--targetPath`, `--tableName`, `--tableType`, `--rowKeyField`, `--selectorClass` and others |

| Setting | Default | Meaning |
|---|---|---|
| `hoodie.bootstrap.base.path` | none (required) | Path of the source data. Stored in the table's properties |
| `hoodie.bootstrap.mode.selector` | `MetadataOnlyBootstrapModeSelector` | Chooses the mode per partition. Others: `FullRecordBootstrapModeSelector`, `BootstrapRegexModeSelector` |
| `hoodie.bootstrap.mode.selector.regex` | `.*` | With the regex selector: partitions that match get the mode below, the rest get the other mode |
| `hoodie.bootstrap.mode.selector.regex.mode` | `METADATA_ONLY` | Mode for matching partitions |
| `hoodie.bootstrap.parallelism` | `1500` | Upper limit of parallelism for metadata-only bootstrap |
| `hoodie.bootstrap.full.input.provider` | `SparkParquetBootstrapDataProvider` | Reader of the source for full-record mode |
| `hoodie.bootstrap.partitionpath.translator.class` | identity translator | Maps source partition paths to Hudi partition paths |
| `hoodie.bootstrap.index.class` | `HFileBootstrapIndex` | Stores the skeleton to source file mapping |
| `hoodie.bootstrap.data.queries.only` | `false` | Faster reads of bootstrapped files; queries then cannot use the meta columns |

With only the source path given, the mode is metadata-only. The regex selector lets
one table mix modes, for example full-record for recent partitions that will be
updated and metadata-only for cold history.

Limits found in code:

- The target's timeline must be empty. If a completed instant exists, bootstrap fails with "Active Timeline is expected to be empty for bootstrap to be performed". Re-running needs a rollback of the bootstrap or `bootstrap_overwrite`, which deletes the target path.
- If the target path exists and overwrite is off, it fails with "target base path already exists".
- A bootstrap write with `hoodie.schema.on.read.enable` set to `true` (default `false`) is rejected.
- Column stats are not built during the bootstrap operation.

## What working looks like

- Metadata-only bootstrap completes at the fixed instant time `00000000000001`; full-record bootstrap at `00000000000002`. A table bootstrapped with both modes has both.
- `show_bootstrap_partitions` lists the partitions in the bootstrap index. `show_bootstrap_mapping` shows, per file group, the source path and source file it points to. CLI: `bootstrap index showpartitions`, `bootstrap index showmapping`.
- After a `bulk_insert` rewrite: one or more `commit` instants (or `deltacommit` on merge-on-read) and no bootstrap index.

## Looks wrong but is fine

- A metadata-only table whose own storage is far smaller than the data. The data is still at the source path.
- Many files of uneven size after `bulk_insert`. It does no small-file handling; run clustering afterwards (`table-services/clustering`).
- A row count that matches while storage size differs from the source. Meta columns, compression and file sizing differ.

## Choosing

- Rewrite with `bulk_insert` when the data can be read and written in acceptable time. It gives the most control (sort order, file sizes, new partitioning) and leaves no tie to the source. It can be run partition by partition for very large tables.
- Full-record bootstrap for the same result through the bootstrap tooling, for example when driven from Hudi Streamer or the procedure.
- Metadata-only bootstrap when a rewrite is too costly or too slow and the source location can be kept untouched for as long as the table lives. It keeps the source's partitioning and file layout. (to verify: how a later update or clustering of a bootstrapped file group removes the dependency on the source file)
- New partitions only: append-only tables where old partitions never need updates.

## Migrating a Hudi table to a new design

Used for a new record key, partition scheme, key generator, table type, or a move
into or out of the bucket index.

1. Create the new table at a new path with the target design.
2. Read the old table as a snapshot and write it with `bulk_insert`. The Spark DataFrame writer drops the `_hoodie_*` meta columns from the input itself (batch writes that are not prepped); the new table writes its own. Do not use the Spark SQL procedure `copy_to_table` for this: it writes with `saveAsTable` and no format, so a new table is created in `spark.sql.sources.default` (Parquet unless changed), not as a Hudi table.
3. If the new record key is coarser than the old one, several old rows map to one new key. `bulk_insert` keeps all of them; deduplicate before writing, by the ordering field.
4. Rebuild what does not carry over: indexes in the metadata table, catalog registration, savepoints, clustering sort order.

## Validation after migration

- Counts: total rows, and rows per partition, source against target, read at a fixed point of the source. If the target has a new partition scheme or a coarser key, count the source after applying the target's partitioning and deduplication rules; raw source counts will not match.
- Keys: the target's row count equals its distinct keys. With a global index, count distinct record keys. With a partition-scoped index (`SIMPLE`, `BLOOM`, `BUCKET`, `RECORD_LEVEL_INDEX`), count distinct (partition path, record key) pairs: the same key in two partitions is valid there. Any difference is duplicates from the load. See `indexes/write-side`.
- Samples: pick keys across old and new partitions and compare every column. Add aggregate checks (sum, min, max) on a few numeric and timestamp columns.
- Partition values: compare the list of partition paths with what was intended (date format, hive-style or not).
- Behaviour: run one `upsert` of known keys and confirm rows are updated, not added. For metadata-only bootstrap, confirm reads return the data columns and check `show_bootstrap_mapping`.

## Cutover

- Backfill, then catch up. Record the point of the source the backfill read (an offset or snapshot; for a Hudi source, see the boundary table below). Apply changes after that point until the new table is close behind.
- Catching up with `upsert` alone is correct only when the source has no deletes and no update changes a row's identity on the target: its target record key and, with a partition-scoped index, its target partition path. If an update can change either, the upsert adds the row under the new identity and leaves the old copy behind (for example, a partition value that goes from `US` to `UK` on a `SIMPLE` target). Read the gap as CDC and use the before-image to remove the old identity, or reconcile against a final snapshot as below. From a Hudi source, an incremental query from the recorded completion time returns the latest value of each changed key, as long as the source's cleaner retention covers the gap (`table-services/cleaning`). It does not return keys that were hard deleted: a commit that only deletes returns zero rows. The target keeps those rows.
- When the source has deletes, replay them as well: read the gap as CDC (`concepts/query-types`; the source must have CDC enabled). Applying a CDC delete directly as a delete on the target is correct only when source and target keys map one to one. If the target key is coarser, a source delete may remove only one of several rows behind a target key. Example: the source key is `(device_id, timestamp)` and the target keeps the latest reading per `device_id`; deleting an old reading must not delete the device. In that case recompute each affected target key from the source rows that remain: upsert the winning row, and delete the key only when no source row is left.
- The winning row can be older than the row on the target, when the deleted source row was the latest one. With `EVENT_TIME_ORDERING` an upsert of ordering value 10 over a stored 20 keeps 20. Delete the stale target row in one commit, then write the winning row in the next. Use a delete without an ordering value, such as SQL `DELETE`: a delete that carries a higher ordering value can win over the older row in the same way. Checked on copy-on-write; merge-on-read to verify.
- Without CDC, or when a write may straddle the CDC boundary (below), reconcile against a final snapshot of the source after the old writer stops. Apply the target's key, partitioning and deduplication rules to that snapshot, delete target rows whose identity (record key, and partition path with a partition-scoped index) is not in it, upsert rows that are missing or differ, then validate. Where the snapshot's row has a lower ordering value than the target's, delete the target row in a commit of its own first, as above.
- Stop the old writer, apply the last changes, validate, then start the new writer. Two writers to two tables from the same input, run in parallel for a period, is a safer check when the pipeline can afford it.
- Switch readers after the writer. Readers by path need a config change; readers by catalog name can be moved by registering the new table (`changing/catalog-sync`). Merge-on-read registers `_ro` and `_rt` tables, and by default the plain table name as the snapshot table; a move from copy-on-write changes the names readers see.
- Incremental and streaming readers must restart from a new checkpoint on the new table. Old commit times mean nothing there.
- Keep a way back: leave the old table untouched and read-only until the new one has run through a full cycle of writes, table services and reader checks. Do not let retention jobs delete it early. With metadata-only bootstrap the source can never be removed while the table exists.

Boundary of the catch-up read, for a Hudi source on table version 8 and later. The
readers do not compare the start with the same time:

| Catch-up reader | Selects commits by | Record at backfill |
|---|---|---|
| Spark latest-state incremental; Flink incremental and CDC from an explicit start | Completion time | Completion time of the last commit the backfill read |
| Spark CDC | Requested time, start exclusive | A time before the requested time of every write still pending when the backfill read the source |

Passing a completion time to Spark CDC can skip changes without an error. Example: the
backfill reads a commit that ran 09:00 to 09:05, while a delete runs 09:03 to 09:07.
CDC from 09:05 skips the delete, because it was requested at 09:03; CDC from 09:00
returns it. An earlier start replays changes the backfill already holds, so apply
changes in commit order and let the last change per key win. If the pending writes at
backfill time are not known, use the final snapshot reconciliation above.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Duplicate keys right after the load | Source had duplicates on the chosen key, or the load was re-run or overlapped | `concepts/write-operations` |
| Reads fail with missing files on a bootstrapped table | Source files were moved, deleted or rewritten | this topic |
| Bootstrap refuses to run | Target path exists, or its timeline already has a completed instant | this topic |
| First upsert after the load is very slow | Index lookup over a table of many small files from the load | `indexes/write-side`, `table-services/clustering` |
| `Config conflict` when the regular writer starts | The writer's key, partition or key generator options differ from what the load stored | `changing/in-place-changes` |

## Related

`changing/in-place-changes`, `changing/table-versions`, `changing/catalog-sync`, `designing/by-workload`,
`concepts/write-operations`, `table-services/clustering`, `table-services/indexing`.
