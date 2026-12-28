---
topic: iceberg/snapshots-and-metadata
answers:
  - What files make up an Iceberg table, and which one is the source of truth?
  - How does a commit work, and what happens when two writers commit at once?
  - Which metadata table do I query to see snapshots, files, manifests or partitions?
  - Why does the metadata folder keep growing, and what removes old metadata files?
  - What is the difference between format versions 1, 2 and 3?
applies_to: Apache Iceberg 1.12.0 (the release the docs at iceberg.apache.org/docs/latest describe on 2026-12-18); table format versions 1, 2 and 3. Spark procedures need the Iceberg SQL extensions on Spark 3.x and are native (and case-sensitive) on Spark 4.0.
sources:
  - "format/spec.md @ apache-iceberg-1.12.0 (c234952a14bd): Overview, Snapshots, Manifests, Table Metadata, Commit Conflict Resolution and Retry, Appendix E and F"
  - docs/docs/configuration.md, maintenance.md, reliability.md, spark-queries.md, spark-procedures.md @ apache-iceberg-1.12.0
  - "PyIceberg docs and source @ pyiceberg-0.12.0: mkdocs/docs/configuration.md, api.md; pyiceberg/table/inspect.py"
  - "Iceberg Java source @ apache-iceberg-1.12.0: core TableProperties.java, TableMetadata.java, BaseMetastoreTableOperations.java, RemoveSnapshots.java, BaseRowDelta.java, BaseOverwriteFiles.java, BaseReplacePartitions.java, BaseRewriteFiles.java, BaseRewriteManifests.java, StreamingDelete.java, MetadataTableType.java"
used_by: [table-config, metadata-check, storage-footprint, table-service-check, table-service-debugger]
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

# Iceberg snapshots and metadata

## Always true

- The table is whatever the current table metadata file says it is. Files on storage that no metadata file references are not part of the table.
- Data files, manifests, manifest lists and metadata files are immutable once written. A change writes new files; it never edits old ones.
- Every change to table state writes a new table metadata file, and the commit is one atomic swap of the pointer from the old file to the new one.
- Each successful write, delete, overwrite or compaction adds a snapshot. Snapshots accumulate until `expire_snapshots` removes them.
- A file is deleted from storage only after no retained snapshot references it.

## What it is for

Iceberg tracks individual files in a tree of metadata instead of listing directories.
The tree lets a reader plan a scan with a fixed number of metadata reads, and lets a
writer add and remove files in one atomic step.

| Layer | Format | Holds |
|---|---|---|
| Catalog pointer | Catalog specific | The location of the current table metadata file |
| Table metadata file | JSON, `<V>-<uuid>.metadata.json` | Schemas, partition specs, sort orders, properties, the list of valid snapshots, `refs`, `snapshot-log`, `metadata-log` |
| Snapshot | Entry inside the metadata file | Snapshot id, parent id, sequence number, timestamp, `summary` with an `operation`, location of its manifest list |
| Manifest list | Avro, one per snapshot | One row per manifest, with partition value ranges and file counts used to skip manifests |
| Manifest | Avro | One row per data file or delete file: partition tuple, column metrics, status. Data and delete files are in separate manifests. Reused across snapshots. |
| Data and delete files | Parquet, Avro, ORC; Puffin for deletion vectors | Rows, or row-level deletes (see `iceberg/row-level-changes`) |

## How a commit works

1. The writer writes data files, then manifests and a manifest list for a new snapshot.
2. It writes a new table metadata file based on the current one.
3. It asks the catalog to swap the pointer from the base metadata file to the new one (a check-and-put).
4. If another writer committed first, the swap fails. The writer rebuilds its metadata on the new current state, checks that its assumptions still hold, and retries.

What is checked on retry depends on the operation. An append can always be re-applied.
A replace or a file-level delete must find the files it removes still in the table,
otherwise it fails. Schema and partition spec changes require that the schema did not
change in between. Retries reuse the data files and usually the manifests already written.

| Table property | Default | Meaning |
|---|---|---|
| `commit.retry.num-retries` | `4` | Retries before the commit fails |
| `commit.retry.min-wait-ms`, `commit.retry.max-wait-ms` | `100`, `60000` | Wait between retries |
| `commit.retry.total-timeout-ms` | `1800000` | Total time allowed for retries |

The file-system scheme that commits by renaming `v<V>.metadata.json` (Hadoop tables) is
deprecated in the spec and described there as unsafe on object stores and local file systems.

## Snapshot operations

The `operation` field of the snapshot summary is one of:

| Operation | Meaning | Typical source |
|---|---|---|
| `append` | Data files added, none removed | `INSERT INTO`, DataFrame append |
| `overwrite` | Files added and removed in a logical overwrite | `INSERT OVERWRITE`; copy-on-write `DELETE`, `UPDATE`, `MERGE INTO` that rewrite files; merge-on-read `UPDATE` and `MERGE INTO` (data files plus delete files) |
| `delete` | Data files removed, or delete files added | `DELETE FROM` that drops whole files or partitions; merge-on-read `DELETE` (only delete files added) |
| `replace` | Files added and removed without changing table data | `rewrite_data_files`, `rewrite_position_delete_files`, `rewrite_manifests` |

The label follows what the commit contains, not the SQL verb: a row-level command that only adds data files is recorded as `append`.

## Metadata tables an operator queries

In Spark, append the name to the table: `SELECT * FROM prod.db.tbl.snapshots`; time travel
works too (`prod.db.tbl.manifests VERSION AS OF <snapshot_id>`). PyIceberg: `table.inspect.<name>()`
(0.12.0 has no `position_deletes` or `all_entries`).

| Table | Shows |
|---|---|
| `snapshots` | Valid snapshots: `committed_at`, `snapshot_id`, `parent_id`, `operation`, `manifest_list`, `summary` |
| `history` | When each snapshot became current, and `is_current_ancestor` |
| `metadata_log_entries` | Tracked metadata files with the latest snapshot, schema and sequence number at each |
| `files` | Data and delete files of the current snapshot. `content`: 0 data, 1 position deletes, 2 equality deletes. Also `data_files` and `delete_files` |
| `manifests` | Manifests of the current snapshot with added, existing and deleted file counts and partition summaries |
| `partitions` | Per partition: record count, file count, data size, delete file and delete record counts, last update |
| `entries` | Manifest entries of the current snapshot, with `status`, sequence numbers and the `data_file` struct |
| `refs` | Branches and tags with their snapshot id and retention settings (see `iceberg/branches-and-tags`) |
| `position_deletes` | Rows of position delete files in the current snapshot |
| `all_data_files`, `all_delete_files`, `all_files`, `all_entries`, `all_manifests` | The same across all tracked snapshots. May return more than one row per file. |

## Retention of metadata files

| Table property | Default | Meaning |
|---|---|---|
| `write.metadata.delete-after-commit.enabled` | `false` | Delete the oldest tracked metadata file after each commit |
| `write.metadata.previous-versions-max` | `100` | How many previous metadata files are tracked in `metadata-log` |

- With the defaults, no metadata file is ever deleted by a commit. A table with frequent commits accumulates one JSON file per commit.
- Only tracked files are deleted. A file that already dropped out of `metadata-log` while deletion was off is an orphan and is removed only by `remove_orphan_files`.
- This setting does not remove manifests, manifest lists or data files. Those go when `expire_snapshots` expires the snapshots that reference them: `history.expire.max-snapshot-age-ms` (`432000000`, 5 days), `history.expire.min-snapshots-to-keep` (`1`). Expiry runs only when called; with `gc.enabled` (`true`) set to `false` it refuses to run (`Cannot expire snapshots: GC is disabled`).

## Format versions

| Version | Adds |
|---|---|
| 1 | Analytic tables on immutable files. No row-level deletes, no sequence numbers. |
| 2 | Row-level deletes through position and equality delete files; sequence numbers; stricter writer requirements. The default for new tables (`format-version` = `2`, since Iceberg 1.4.0). |
| 3 | Deletion vectors (new position delete files are not allowed), row lineage, default column values, new types (`variant`, `geometry`, `geography`, `unknown`, nanosecond timestamps), multi-argument transforms, table encryption keys. |

Version 4 is under development. A reader must fail on a table whose version is higher than
it supports. The version is raised by setting the table property `format-version`. It cannot
be lowered again: the library rejects it with `Cannot downgrade v<N> table to v<M>`.

## What working looks like

- `snapshots` grows by one row per commit and shrinks when expiry runs.
- `history` has `is_current_ancestor = true` for every row, unless a rollback happened.
- `metadata_log_entries` holds at most `write.metadata.previous-versions-max` rows plus the current file.
- `manifests` stays at a count that does not grow with every commit. Manifests are merged on write once `commit.manifest.min-count-to-merge` (`100`) accumulate, toward `commit.manifest.target-size-bytes` (`8388608`), while `commit.manifest-merge.enabled` is `true`.

## Looks wrong but is fine

- Storage larger than the current table. The difference is files still referenced by older snapshots.
- A `history` row with `is_current_ancestor = false`. That snapshot was rolled back or was never on the main line; it is not corruption.
- `partitions` listing a partition whose rows are all deleted. Delete files are not applied in that view.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Metadata folder with very many `.metadata.json` files | `write.metadata.delete-after-commit.enabled` left at `false` on a frequently committing table | this topic |
| Metadata JSON files remain after turning deletion on | They were already untracked; only orphan file removal deletes them | `iceberg/maintenance` |
| Storage never shrinks after deletes or compaction | `expire_snapshots` not run, or a branch or tag still references the old snapshots | `iceberg/branches-and-tags` |
| Commit fails after retries with a commit conflict | More concurrent writers than the retry settings absorb, or a rewrite or delete whose input files were removed by another commit | this topic, `iceberg/row-level-changes` |
| Time travel fails for an old snapshot or timestamp | The snapshot was expired | `iceberg/branches-and-tags` for keeping one alive |

## Choosing

- Frequent commits (streaming): set `write.metadata.delete-after-commit.enabled = true` and pick `write.metadata.previous-versions-max` for how much metadata history is wanted. Do it when the table is created, so no files become untracked first.
- Stay on version 2 unless a version 3 feature is needed and every engine that reads or writes the table supports version 3.
- Several writers on one table: use a catalog with an atomic swap, keep writes to disjoint partitions where possible, and raise `commit.retry.num-retries` before anything else.

## Related

`iceberg/row-level-changes`, `iceberg/partitioning-and-evolution`, `iceberg/branches-and-tags`,
`iceberg/maintenance`. For the Hudi counterparts see `concepts/timeline`,
`concepts/file-layout` and `table-services/cleaning`. Which of these properties a Hudi
writer honors when it writes a table in Iceberg format is not covered by the Iceberg docs
(to verify).
