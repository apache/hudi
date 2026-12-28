---
topic: iceberg/hudi-managed-iceberg
answers:
  - What is a table that Hudi writes in Iceberg format, and how do I recognize one?
  - Which side decides whether a commit happened, the Hudi timeline or the Iceberg metadata?
  - May I run Iceberg maintenance procedures (rewrite_data_files, expire_snapshots, remove_orphan_files) on it?
  - What should a health check compare on such a table?
applies_to: "Hudi 1.x with pluggable table formats (RFC-93). The Iceberg implementation is not in the Hudi repository; it is in Apache XTable (Incubating). Which Hudi and XTable releases ship it together: to verify."
sources:
  - rfc/rfc-93/rfc-93.md @ apache/hudi master f9845c98616a
  - HoodieTableFormat.java, NativeTableFormat.java, HoodieTableConfig.java (TABLE_FORMAT, getTableFormat), HoodieTableMetaClient.java, ActiveTimelineV2.java, BaseRollbackActionExecutor.java, TimelineArchiverV2.java @ apache/hudi master f9845c98616a
  - apache/incubator-xtable main, module xtable-hudi-support/xtable-iceberg-pluggable-tf (IcebergTableFormat.java, timeline/IcebergActiveTimeline.java; last change e8ffe17730), xtable-core IcebergTableManager.java
used_by: [table-config, metadata-check, table-service-check, table-service-execution, pending-actions, table-format-detection]
last_verified: 2026-12-18 (items marked "to verify" are stated neither in RFC-93 nor in the code read)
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

# Hudi-managed Iceberg tables

Statements below are tagged where the source matters: [RFC] RFC-93, [Hudi] Hudi code,
[XTable] the Iceberg implementation in Apache XTable. RFC-93 is a design; where it (to verify)
and the code differ, the code is followed and the difference is listed at the end.
Statements that rest on XTable were read from its main branch, not from a release,
and are marked "(to verify)" until confirmed against the release a user runs.

## Always true

- It is a Hudi table. It has `.hoodie`, the Hudi timeline, file groups and file slices, and Hudi's write-side index. It also carries Iceberg metadata, so that Iceberg readers can query the same data files. [RFC]
- All writes and all table changes go through Hudi. RFC-93 gives no guarantee for writes made through the external format. [RFC]
- The Iceberg metadata decides whether an action is complete. An instant that is complete in `.hoodie` but has no Iceberg snapshot is treated as not complete. [RFC] [XTable] (to verify)
- Hudi owns the files. Hudi's cleaner, rollback and archival create and delete them, and each tells the Iceberg side afterwards. [Hudi]
- Nothing on the Iceberg side may delete or rewrite files or expire snapshots on its own.

## What it is for

It lets a table keep Hudi's writers and automatic table services while being
readable as an Iceberg table. RFC-93 describes the Iceberg metadata as an overlay on
the Hudi timeline: the two together let the table be read as if it had been written
in Iceberg format.

## How it is recognized

- `.hoodie` is present under the base path, and
- `hoodie.table.format` in `.hoodie/hoodie.properties` is not `native`. [Hudi]

`hoodie.table.format` is a table property with default `native`; a table without the
key is a native Hudi table. The value is matched against the name of a
`HoodieTableFormat` implementation found on the classpath through the Java service
loader. On master (after release 1.2.1) the match ignores case; in 1.2.1 and earlier it
is exact. The XTable implementation's name is `ICEBERG`. [Hudi] [XTable] (to verify)

Settings under `hoodie.table.format.*` are kept in the table properties and passed
to the implementation. [Hudi]

A base path that has Iceberg metadata but no `.hoodie` is an ordinary Iceberg table;
use `iceberg/maintenance` and `iceberg/catalogs` for it.

## Where it applies

| Aspect | Supported | Source |
|---|---|---|
| Table type | Copy-on-write only. A merge-on-read table is refused when the table is loaded | [RFC] [XTable] (to verify) |
| Engine | Spark in the initial scope. Flink: to verify | [RFC] |
| Partitioning | Identity partitioning only. Timestamp-based key generators and non-simple custom key generator fields are refused | [XTable] (to verify) |
| Hudi metadata table | Must be off: `hoodie.metadata.enable=false` on every writer. A commit is refused when the table has a metadata table | [XTable] (to verify) |
| Restore | Not supported; refused before the restore plan is written | [XTable] (to verify) |
| Savepoint, rollback, clean, clustering, archival | Supported; each is recorded on the Iceberg side | [Hudi] [XTable] (to verify) |

## Where the Iceberg metadata lives

- RFC-93 says: under `.hoodie/` by default, with the location stored in `hoodie.properties`. [RFC]
- The XTable implementation opens the Iceberg table at the Hudi base path with no catalog configuration (path-based Hadoop tables). That places the metadata in `<base path>/metadata/`, next to `.hoodie` (folder name to verify on a real table). [XTable]
- Registering the table in an Iceberg catalog is marked as not done yet in the implementation. How Iceberg readers are pointed at the table (path, or `register_table` into a catalog): to verify.

## How a commit works, and which side is the truth

1. Hudi writes data files and marks the instant complete in the `.hoodie` timeline. [Hudi]
2. Directly after, Hudi calls the table format (`commit`, `clean`, `completedRollback`, `savepoint`, `archive`). The implementation adds an Iceberg snapshot that records the instant. [Hudi] [XTable] (to verify)
3. The action counts as complete only when both steps are done. [RFC]

The timeline that Hudi itself uses on such a table is rebuilt from Iceberg: an
instant is completed only if a snapshot in the current snapshot's ancestry records
it. [XTable] So: (to verify)

- If step 2 fails, the Hudi operation fails and the user sees the error. [XTable] (to verify)
- The instant is then complete in `.hoodie` and missing in Iceberg. Hudi treats it as inflight, and the next writer rolls it back like any failed write. Nothing it wrote reaches Iceberg readers. [Hudi] [XTable] (to verify)
- A rollback is recorded as a new Iceberg snapshot that removes the rolled-back files. Iceberg history is not rewound. [XTable] (to verify)

## What Hudi still does, and what Iceberg readers see

| Hudi does | Iceberg readers see |
|---|---|
| Upsert, insert, delete, with Hudi's index and file sizing | One snapshot per completed Hudi write |
| Clustering and other table services | A snapshot that swaps the files |
| Cleaning (deletes old file versions) | A snapshot recorded for the clean. Older snapshots that still list the deleted files can no longer be read (to verify) |
| Rollback of failed writes | A forward snapshot, or nothing if the failed write never reached Iceberg |
| Archival of the timeline | Iceberg snapshots are expired only as Hudi archives the instants they record |
| Savepoint | A snapshot recorded for the savepoint |

Iceberg readers see base files only. Time travel on the Iceberg side reaches back
only as far as Hudi's cleaning and archival retention allow
(`table-services/cleaning`, `table-services/archival`).

Locking and conflict resolution: RFC-93 says the external format supplies them. The
`HoodieTableFormat` interface in the code has no such methods, so Hudi's own
configuration applies (`writing/concurrency-control`); details to verify.

## Operating rules

- Write, alter, and run table services only through Hudi.
- Do not run `rewrite_data_files`, `rewrite_manifests` or `rewrite_position_delete_files`. Hudi manages the files; files written by Iceberg are outside Hudi's file groups and index.
- Do not run `expire_snapshots`, and do not rely on `history.expire.*`. A completed instant whose snapshot is gone becomes inflight for Hudi, and the next writer would roll back committed data. The implementation turns off time-based expiry for this reason. [XTable] (to verify)
- Do not run `remove_orphan_files`. Hudi keeps files that Iceberg metadata does not reference (for example files of a write in progress), and rollback is how Hudi removes leftovers of failed writes (`table-services/rollback-and-savepoints`). Whether Iceberg's listing would also touch `.hoodie`: to verify.
- Every writer and table service job must have the table format jar on the classpath. On master (after release 1.2.1) Hudi fails with "matches none of the table formats found" when it is missing. In 1.2.1 and earlier there is no error: Hudi falls back to the native format and the writer commits natively, so the Iceberg metadata silently stops following the table. [Hudi]
- Keep the Hudi metadata table disabled on every writer, including jobs that only run procedures. [XTable] (to verify)
- Do not use restore. Use rollback of single instants. [XTable] (to verify)

## What working looks like

- The latest completed instant in `.hoodie/timeline` and the instant recorded by the current Iceberg snapshot are the same.
- Each completed Hudi commit, clean, rollback and savepoint in the active timeline has an Iceberg snapshot.
- Iceberg snapshot count tracks the length of Hudi's active timeline, not an Iceberg retention setting.

## Health check: do the two sides agree?

1. Read the latest completed instant from the `.hoodie` timeline files.
2. Read the instant recorded in the current Iceberg snapshot (the snapshot summary field that holds it: to verify).
3. Compare.

| Result | Meaning | Action |
|---|---|---|
| Equal | Healthy | None |
| `.hoodie` is one instant ahead, a writer is running | The window between step 1 and step 2 of a commit | Check again |
| `.hoodie` is ahead, no writer running | The writer died or the Iceberg update failed. The instant is not committed | The next Hudi write rolls it back. Do not copy it into Iceberg by hand |
| `.hoodie` is ahead by several instants | A writer ran without the table format, or with a different one | Stop writers and investigate; those commits never reached Iceberg |
| Iceberg has snapshots that match no Hudi instant | Something wrote through Iceberg | Stop; this is outside what RFC-93 supports |

## Looks wrong but is fine

- Iceberg snapshots much older than `history.expire.max-snapshot-age-ms`. Expiry follows Hudi archival.
- `clean` and `rollback` entries appearing as Iceberg snapshots.
- No Hudi metadata table under `.hoodie/metadata`.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| `Table format '...' matches none of the table formats found` (after 1.2.1; earlier releases fall back to native with no error) | Implementation jar missing on the classpath | this topic |
| `The Iceberg table format only supports COPY_ON_WRITE tables` | Merge-on-read table | `concepts/table-types` |
| `The Iceberg table format does not support the Hudi metadata table` | A writer or procedure built the metadata table | `indexes/metadata-table` |
| `The Iceberg table format does not support restore yet` | Restore attempted, or left pending by a writer without the format | `table-services/rollback-and-savepoints` |
| `Failed to record the instant in Iceberg` | The Iceberg update failed after the Hudi commit; the write is not committed | this topic |
| Committed data rolled back by the next write | Iceberg snapshots were expired or history was rewound outside Hudi | this topic |

## RFC-93 and code differences

| RFC-93 says | Code |
|---|---|
| Property `hudi.table.format` | `hoodie.table.format` (HoodieTableConfig) |
| Interface methods `completeWrite`, `completeClustering`, `completeClean`, `completeRollback`, `archiveInstants`, `getLockProvider`, `getConflictResolutionStrategyClassName` | `commit`, `clean`, `rollback`, `completedRollback`, `savepoint`, `restore`, `archive`, `getFormatMetaColumns`, `getTimelineFactory`, `getMetadataFactory`. No lock provider or conflict strategy method |
| Iceberg metadata under `.hoodie/`, location in `hoodie.properties` | XTable implementation uses the table base path; no location property (to verify) |
| Hudi metadata operations are replaced by the format's metadata | Same idea (`getMetadataFactory`); the XTable implementation also requires the Hudi metadata table to be off (to verify) |

## Related

`iceberg/maintenance`, `iceberg/catalogs`, `iceberg/write-properties`,
`table-services/overview`, `table-services/cleaning`, `table-services/archival`,
`table-services/rollback-and-savepoints`, `writing/concurrency-control`.
