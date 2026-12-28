---
topic: iceberg/maintenance
answers:
  - What maintenance does an Iceberg table need, and what is each job for?
  - Which Spark procedure runs it, with which options and defaults?
  - Why does storage keep growing, or planning keep slowing, on an Iceberg table?
  - Can I run this maintenance from PyIceberg without Spark?
applies_to: Apache Iceberg 1.12.0 (the release that iceberg.apache.org/docs/latest describes on 2026-12-18); PyIceberg 0.12.0. Table format versions 2 and 3.
sources:
  - iceberg docs/docs/maintenance.md, spark-procedures.md, configuration.md, flink-maintenance.md @ tag apache-iceberg-1.12.0
  - iceberg format/spec.md @ tag apache-iceberg-1.12.0 (snapshot operations)
  - iceberg-python mkdocs/docs/api.md, pyiceberg/table/maintenance.py, pyiceberg/table/update/snapshot.py @ tag pyiceberg-0.12.0
  - "iceberg Java source @ tag apache-iceberg-1.12.0: spark/v4.0 procedures/*.java, actions/DeleteOrphanFilesSparkAction.java, ExpireSnapshotsSparkAction.java, RewriteManifestsSparkAction.java, ComputeTableStatsSparkAction.java, ComputePartitionStatsSparkAction.java; core RemoveSnapshots.java, actions/SizeBasedFileRewritePlanner.java, BinPackRewriteFilePlanner.java, RewritePositionDeletesCommitManager.java, RemoveDanglingDeleteFilesAction.java; api actions/RewriteDataFiles.java, RewritePositionDeleteFiles.java"
used_by: [table-service-activity, table-service-check, storage-footprint, table-service-execution]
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

# Iceberg table maintenance

## Always true

- Every write, delete and compaction adds a snapshot. Snapshots accumulate until `expire_snapshots` removes them.
- A data file is deleted only when no remaining snapshot references it. Compaction alone does not free storage; expiring snapshots does.
- Files that no table metadata references (orphans) are never removed by snapshot expiry. Only `remove_orphan_files` removes them.
- Open-source Iceberg runs none of the procedures below by itself. Someone must schedule them. The two exceptions are small and happen inside a commit: manifest merging (`commit.manifest-merge.enabled`, default `true`) and deletion of old tracked metadata files when `write.metadata.delete-after-commit.enabled` is `true` (default `false`).
- Procedures are called as `CALL <catalog>.system.<procedure>(...)`. Spark 3.x needs the Iceberg SQL extensions for this; Spark 4.0 does not, and procedure names are case-sensitive there.

## What it is for

Maintenance keeps three things bounded: storage (old snapshots, orphans), the size of
table metadata (snapshots, metadata files, manifests), and the per-query cost of opening
many small data or delete files. It does not change what the table contains. For a
table that Hudi writes in Iceberg format none of this applies; read
`iceberg/hudi-managed-iceberg` first.

## Where it applies

All Iceberg tables. The docs group expire snapshots, old metadata file removal and
orphan removal as recommended, and the rest as optional. Position delete rewriting
matters only for tables with `merge-on-read` row-level operations (see
`iceberg/write-properties`). Flink has its own maintenance API (`TableMaintenance`,
and a batch `rewriteDataFiles` action); it also runs only when the user adds it to a job.

## The operations

| Operation | Spark procedure | Key options and defaults | Leaves behind | PyIceberg without Spark |
|---|---|---|---|---|
| Expire snapshots | `expire_snapshots` | `older_than` (5 days ago), `retain_last` (1). When both are omitted the table properties `history.expire.max-snapshot-age-ms` and `history.expire.min-snapshots-to-keep` are used. Also `snapshot_ids`, `stream_results`, `max_concurrent_deletes`, `clean_expired_metadata` | A new metadata file with fewer snapshots; no new snapshot. Deletes the data, delete, manifest and statistics files only the expired snapshots needed | Partly: `table.maintenance.expire_snapshots()` with `older_than(...)`, `by_id(...)` or `by_ids(...)`. In 0.12.0 it only removes the snapshots from metadata and deletes no files, and it protects only the snapshots that branches and tags point at (no `retain_last`, no retention properties) |
| Remove orphan files | `remove_orphan_files` | `older_than` (3 days ago), `location` (table location), `dry_run` (`false`), `prefix_mismatch_mode` (`ERROR`), `equal_schemes`, `equal_authorities`, `stream_results`, `max_concurrent_deletes`, `file_list_view`, `prefix_listing` (`false`) | Nothing in table metadata; returns the deleted paths (`orphan_file_location`) | No (not in 0.12.0) |
| Rewrite data files (compaction) | `rewrite_data_files` | `strategy` (`binpack`; or `sort`), `sort_order`, `where`, `branch`, and `options`: `target-file-size-bytes` (table's `write.target-file-size-bytes`, 512 MB), `min-file-size-bytes` (75% of target), `max-file-size-bytes` (180% of target), `min-input-files` (5), `delete-ratio-threshold` (0.3), `max-file-group-size-bytes` (100 GB), `max-concurrent-file-group-rewrites` (5), `partial-progress.enabled` (`false`), `rewrite-all` (`false`), `remove-dangling-deletes` (`false`) | A new snapshot (operation `replace` per the spec). With partial progress, up to `partial-progress.max-commits` (10) snapshots. Replaced files stay until snapshots expire | No (not in 0.12.0) |
| Rewrite position delete files | `rewrite_position_delete_files` | `where`, and `options`: `target-file-size-bytes` (table's `write.delete.target-file-size-bytes`, 64 MB), `min-input-files` (5), `rewrite-all` (`false`), `partial-progress.enabled` (`false`) | A new snapshot (operation `replace`) | No (not in 0.12.0) |
| Rewrite manifests | `rewrite_manifests` | `use_caching` (`false`), `spec_id` (current spec), `sort_by` (all partition transforms in spec order) | A new snapshot (operation `replace`) | No (not in 0.12.0) |
| Compute table statistics | `compute_table_stats` | `snapshot_id` (current), `columns` (all top-level primitive columns) | A Puffin statistics file (distinct value counts) registered in table metadata; no new snapshot | No compute documented. `table.update_statistics()` only registers or removes an existing statistics file |
| Compute partition statistics | `compute_partition_stats` | `snapshot_id` (current). Incremental from the last snapshot that has a partition statistics file; full on first run | A partition statistics file registered in table metadata; no new snapshot | No (not in 0.12.0) |

Strategies for `rewrite_data_files`, named only:
- `binpack` (default): combines small files and splits large ones; no reordering.
- `sort`: rewrites in the table's sort order or the given `sort_order`.
- `zorder(c1,c2)` and `hilbert(c1,c2)`: given as the `sort_order` of the `sort` strategy.

Related action with no SQL procedure: `removeDanglingDeleteFiles` (Java and Spark
action only) drops delete files that no longer apply to any live data file.

## Orphan files and failed writes

A failed task or job leaves files on storage that no metadata references. Iceberg has
no rollback step that removes them; `remove_orphan_files` is how leftovers of failed
writes are cleaned. It lists the table location and deletes files that are older than
`older_than` and not referenced by any metadata file.

- The default threshold is 3 days. The docs call a shorter interval than the longest
  write dangerous: files of a write that is still in progress look like orphans, and
  deleting them corrupts the table when that write commits.
- It compares paths as strings. If the scheme or authority of the table location
  changed (for example `s3a` to `s3`, or an HDFS authority change), live files can look
  like orphans. `prefix_mismatch_mode` defaults to `ERROR` for this reason; `equal_schemes`
  defaults to treating `s3a` and `s3n` as `s3`.
- Use `dry_run => true` first on a table you do not know.
- It also removes metadata files that are no longer tracked in the metadata log.

## What working looks like

- The `snapshots` metadata table holds about as many snapshots as the retention implies, not every commit since creation.
- The `files` metadata table shows data file sizes near the target, and few delete files per data file on merge-on-read tables.
- The `manifests` metadata table shows a manifest count that does not grow with every commit.
- Storage under the table location is close to what the retained snapshots reference.

## Looks wrong but is fine

- Storage does not drop right after `rewrite_data_files`. The replaced files are still referenced by older snapshots.
- `expire_snapshots` keeps snapshots older than `older_than`: `retain_last` protects the most recent ancestors, and snapshots referenced by a branch or tag are kept. Branches and tags never expire by default (`history.expire.max-ref-age-ms`).
- `remove_orphan_files` finds nothing on a table with no failed writes.
- A procedure that returns zero rewritten files. Nothing met the size, count or delete thresholds.

## What goes wrong when it is never run

| Never run | Symptom | See |
|---|---|---|
| Expire snapshots | Storage grows without bound and table metadata keeps growing, because every snapshot stays listed in the metadata file | `iceberg/write-properties` (retention properties) |
| Old metadata file removal | Many `*.metadata.json` files, worst on streaming tables. Enabling the property late does not remove files already dropped from the metadata log; only orphan removal does | `iceberg/write-properties` |
| Remove orphan files | Storage larger than the table's metadata accounts for. Queries are not affected | this topic |
| Rewrite data files | Many small files: slow planning and slow scans, most often after streaming writes | `iceberg/write-properties` (target file size) |
| Rewrite position delete files | Reads slow down as delete files pile up on merge-on-read tables | this topic |
| Rewrite manifests | Planning slow when the write pattern does not match query filters | this topic |
| Compute statistics | Engines plan without distinct value counts or partition statistics; nothing breaks | this topic |

Other failures:

| Symptom | Usual cause | See |
|---|---|---|
| Time travel or a long query fails on a missing file | Snapshot retention shorter than the reader needs | `iceberg/write-properties` |
| Table corrupt after orphan removal | `older_than` shorter than a running write, or a path prefix mismatch set to `DELETE` | this topic |
| Compaction fails to commit | A concurrent write removed a file the rewrite was based on | `iceberg/catalogs` (commits and retries) |
| Expiry or orphan removal refuses to run | `gc.enabled` is `false` on the table (default `true`). Errors: `Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)`, `Cannot delete orphan files: GC is disabled ...` | `iceberg/write-properties` |

## Choosing

- Schedule `expire_snapshots` on every table. Set retention from the slowest reader and the time travel need, as for Hudi cleaning (`table-services/cleaning`).
- Schedule `remove_orphan_files` rarely (it lists the whole location) and keep `older_than` longer than any write can run.
- Run `rewrite_data_files` with `binpack` where writes are small and frequent; use `sort` or `zorder` only when queries filter on those columns.
- Suggested order in one maintenance run (guidance, not from the docs): rewrite, then expire snapshots, then orphan removal.
- PyIceberg 0.12.0 has only snapshot expiry, and that leaves the files on storage. Plan on Spark or Flink for maintenance.

## Related

`iceberg/write-properties`, `iceberg/catalogs`, `iceberg/hudi-managed-iceberg`,
`table-services/overview` (Hudi runs the equivalent services from the writer by default),
`table-services/cleaning`, `table-services/clustering`.
