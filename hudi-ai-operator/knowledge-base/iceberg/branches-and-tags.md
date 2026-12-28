---
topic: iceberg/branches-and-tags
answers:
  - What is the difference between a branch and a tag?
  - How do I keep a snapshot from being expired?
  - How does write-audit-publish work, and how do I publish staged data?
  - How do I roll a table back, and what happens to the snapshots I rolled past?
  - Why does expire_snapshots not free storage on this table?
applies_to: Apache Iceberg 1.12.0 (the release the docs at iceberg.apache.org/docs/latest describe on 2026-12-18). Snapshot references are stored in `refs` for format version 2 and 3 tables. Branch and tag DDL needs the Iceberg SQL extensions in Spark; procedures need them on Spark 3.x and are native (and case-sensitive) on Spark 4.0.
sources:
  - "format/spec.md @ apache-iceberg-1.12.0 (c234952a14bd): Snapshot References, Snapshot Retention Policy, Table Metadata, Optional Snapshot Summary Fields"
  - docs/docs/branching.md, spark-ddl.md, spark-procedures.md, spark-queries.md, spark-writes.md, spark-configuration.md, configuration.md @ apache-iceberg-1.12.0
  - "PyIceberg @ pyiceberg-0.12.0: mkdocs/docs/api.md, pyiceberg/table/update/snapshot.py (ManageSnapshots)"
  - "Iceberg Java source @ apache-iceberg-1.12.0: core RemoveSnapshots.java, SetSnapshotOperation.java, CherryPickOperation.java, UpdateSnapshotReferencesOperation.java, SnapshotProducer.java, TableMetadata.java, RefsTable.java, util/WapUtil.java, util/SnapshotUtil.java; spark/v4.0 SparkWriteConf.java, source/SparkTable.java, source/SparkWrite.java, procedures/*.java, spark-extensions IcebergSqlExtensions.g4"
used_by: [table-config, metadata-check, storage-footprint, table-service-check, table-service-execution, savepoint-restore, rollback-execution]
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

# Iceberg branches and tags

## Always true

- A branch or tag is a named reference to a snapshot, stored in the `refs` map of the table metadata. Creating one copies no data.
- Every table has a branch named `main`. The table's current snapshot is the head of `main`. `main` never expires.
- A tag points at one snapshot and does not move with writes. A branch moves forward with each commit made to it.
- A snapshot that a branch or tag references is not removed by `expire_snapshots`. A snapshot that no reference reaches is removed by the first expiry that runs after it is older than the expiry age.
- By default references never expire (`history.expire.max-ref-age-ms` is forever).
- The table schema is one schema, shared by all branches.

## What it is for

Tags keep chosen snapshots for audit or reproducibility while the rest of the history is
expired. Branches give a separate line of snapshots to write to, so that data can be
checked before readers of `main` see it. Rollback moves `main` back to an earlier snapshot.
None of these copy data files; they only change which snapshots are referenced.

## How it is configured

Spark DDL (back-quote names that contain `-`):

| Statement | Effect |
|---|---|
| `ALTER TABLE t CREATE BRANCH [IF NOT EXISTS] b [AS OF VERSION id] [RETAIN n DAYS] [WITH SNAPSHOT RETENTION n SNAPSHOTS m DAYS]` | Creates a branch at the current or given snapshot |
| `ALTER TABLE t CREATE TAG [IF NOT EXISTS] g [AS OF VERSION id] [RETAIN n DAYS]` | Creates a tag |
| `ALTER TABLE t CREATE OR REPLACE BRANCH b ...`, `CREATE OR REPLACE TAG g ...` | Creates, or moves an existing reference |
| `ALTER TABLE t REPLACE BRANCH b AS OF VERSION id [RETAIN n DAYS]`, `REPLACE TAG g ...` | Points the reference at another snapshot; can update retention |
| `ALTER TABLE t DROP BRANCH [IF EXISTS] b`, `DROP TAG [IF EXISTS] g` | Removes the reference, not the snapshots. `main` cannot be dropped. |

`DAYS` can also be `HOURS` or `MINUTES`.

Reading and writing a reference in Spark:

| Action | Syntax |
|---|---|
| Read | `SELECT * FROM t VERSION AS OF 'name'`, or the identifiers `` t.`branch_<name>` `` and `` t.`tag_<name>` ``. The two forms cannot be combined. |
| Write to a branch | `INSERT INTO t.branch_<name> ...`; also `MERGE INTO`, `UPDATE`, `DELETE FROM`; DataFrame `writeTo("t.branch_<name>")`. The branch must exist; a write does not create it (`Cannot use branch (does not exist): <name>`). |
| List | `SELECT * FROM t.refs` |

PyIceberg 0.12.0: `table.manage_snapshots()` with `create_tag`, `remove_tag`, `create_branch`,
`remove_branch`, `set_current_snapshot`, `rollback_to_snapshot`, `rollback_to_timestamp`, and
`table.scan().use_ref("name")`. It has no replace or fast-forward of a branch.

## Retention on references

| Reference field (`refs` column) | Applies to | Falls back to table property | Default |
|---|---|---|---|
| `max-ref-age-ms` (`max_reference_age_in_ms`); DDL `RETAIN n DAYS` | Branches and tags, except `main` | `history.expire.max-ref-age-ms` | forever |
| `min-snapshots-to-keep` (`min_snapshots_to_keep`); DDL `WITH SNAPSHOT RETENTION n SNAPSHOTS` | Branches | `history.expire.min-snapshots-to-keep` | `1` |
| `max-snapshot-age-ms` (`max_snapshot_age_in_ms`); DDL `WITH SNAPSHOT RETENTION ... m DAYS` | Branches | `history.expire.max-snapshot-age-ms` | `432000000` (5 days) |

How `expire_snapshots` decides, from the spec:

1. Drop every reference other than `main` whose snapshot is older than its `max-ref-age-ms`.
2. Keep the snapshot each remaining branch and tag points at.
3. For each branch, keep its ancestors until a snapshot is both older than `max-snapshot-age-ms` and beyond the first `min-snapshots-to-keep`.
4. Keep snapshots that no reference reaches while they are newer than the expiry age (`older_than`, else `history.expire.max-snapshot-age-ms`).
5. Expire every other snapshot, and delete the files only those snapshots used.

So a tag keeps exactly one snapshot alive (and every file that snapshot needs). A branch
keeps a window of its own history. `older_than` and `retain_last` replace only the two table
property defaults; a value set on a branch (`main` included) still wins for that branch. A
snapshot id passed in `snapshot_ids` that a reference points at is rejected (`Cannot expire
<id>. Still referenced by refs`). Nothing expires unless `expire_snapshots` is run.

## Write-audit-publish

Turn it on with the table property `write.wap.enabled` (default `false`). Two ways to stage:

| Way | Stage | Publish |
|---|---|---|
| Branch | Create a branch, set the Spark session config `spark.wap.branch` to its name, then write to the table as usual; the write goes to the branch. In this mode the branch need not exist: the first write creates it. | `CALL cat.system.fast_forward('db.t', 'main', 'audit-branch')` |
| WAP id | Set the Spark session config `spark.wap.id`; the write creates a staged snapshot carrying `wap.id` in its summary, which is added to table metadata but is not made current and has no reference. | `CALL cat.system.publish_changes('db.t', '<wap_id>')`, or `cherrypick_snapshot` with the snapshot id |

Audit the staged data by reading the branch (`VERSION AS OF 'audit-branch'`) or the staged
snapshot id (`VERSION AS OF <id>`). `spark.wap.branch` and an explicit `branch_` identifier
cannot be used in the same write.

| Procedure | Arguments | Notes |
|---|---|---|
| `fast_forward` | `table`, `branch`, `to` | Moves `branch` to the head of `to`. Returns `branch_updated`, `previous_ref`, `updated_ref`. The head of `branch` must be an ancestor of the head of `to`, else `Cannot fast-forward: <branch> is not an ancestor of <to>`. If `branch` does not exist it is created at `to`. |
| `publish_changes` | `table`, `wap_id` | Cherry-picks the staged snapshot with that `wap_id`. Fails if no snapshot, or more than one, carries it, or if it was already published. Same limits as `cherrypick_snapshot`. Returns `source_snapshot_id`, `current_snapshot_id`. |
| `cherrypick_snapshot` | `table`, `snapshot_id` | Creates a new snapshot on the current state from an append or dynamic overwrite snapshot, without changing the original. If the picked snapshot's parent is the current snapshot, it is made current as it is (any operation, no new snapshot). Anything else fails. |

## Rollback

| Procedure | Arguments | Notes |
|---|---|---|
| `rollback_to_snapshot` | `table`, `snapshot_id` | The target must be an ancestor of the current state |
| `rollback_to_timestamp` | `table`, `timestamp` | Rolls back to the latest ancestor of the current snapshot committed before that time |
| `set_current_snapshot` | `table`, and one of `snapshot_id` or `ref` | The target does not have to be an ancestor |

All three return `previous_snapshot_id` and `current_snapshot_id`, and invalidate cached
Spark plans for the table. They move `main`; they do not delete anything. The snapshots
rolled past stay in metadata, and show in `history` with `is_current_ancestor = false`,
until `expire_snapshots` removes them. Until then `set_current_snapshot` can return to them.
A rollback changes only the `main` reference; it does not undo schema or partition spec changes.

## What working looks like

- `refs` lists `main` plus the references you created, each with the snapshot id you expect.
- After a publish by fast-forward, `main` and the audit branch show the same snapshot id.
- After `publish_changes` or `cherrypick_snapshot` created a new snapshot, its summary carries `source-snapshot-id`, and `published-wap-id` for a WAP snapshot. A fast-forward publish adds neither.
- After a rollback, `history` has rows with `is_current_ancestor = false` and readers of `main` see the older data.

## Looks wrong but is fine

- Two `history` rows with the same parent. One line was rolled back, or lives on a branch.
- A branch that returns null for a column added after it was created. A branch read uses the current table schema.
- The same reference returning a dropped column when read by snapshot id. A read by snapshot id or tag uses the schema the snapshot was written with.
- Snapshots older than `history.expire.max-snapshot-age-ms` that survive expiry. A branch or tag holds them.
- A staged WAP snapshot that is in `snapshots` but not in the table's data. It is not current until published.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| `expire_snapshots` runs and storage does not shrink | Tags or branches with no `RETAIN` hold old snapshots and all their files | this topic; check `refs` |
| A branch or tag disappeared | Its `max-ref-age-ms` passed and `expire_snapshots` ran | this topic |
| Staged WAP data is gone before publishing | A snapshot staged by `spark.wap.id` has no reference, so expiry removed it once it was older than the expiry age | stage to a branch, or publish before expiry |
| Rolled-back data cannot be restored | Expiry ran after the rollback | tag the snapshot before rolling back |
| `publish_changes` or `cherrypick_snapshot` fails | Staged snapshot is not an append or dynamic overwrite and `main` moved since it was staged; or two snapshots share the `wap_id`; or it was already published | this topic |
| `fast_forward` fails | `main` moved after the audit branch was created, so it is no longer an ancestor | write to `main` only through the branch during the audit |
| Write to `t.branch_x` fails | Branch does not exist | `CREATE BRANCH` first |
| `VERSION AS OF '123'` reads the wrong snapshot | A reference name that is also a snapshot id resolves to the snapshot id | name references with a prefix |
| Writes land on `main` during an audit | `spark.wap.branch` not set in that session, or `write.wap.enabled` is `false` (Spark then ignores `spark.wap.branch` and `spark.wap.id`) | this topic |

## Choosing

- Keep one snapshot for audit: a tag with `RETAIN`. A tag without `RETAIN` holds its files forever.
- Validate before readers see data: an audit branch, published by `fast_forward`. It works for any kind of write, where `publish_changes` and `cherrypick_snapshot` accept only appends and dynamic overwrites once `main` has moved.
- Give every test or audit branch a `RETAIN` period so it cleans itself up.
- Bad commit on `main`: `rollback_to_snapshot` to the last good snapshot. Use `set_current_snapshot` only to reach a snapshot off the current line.
- Set table-level `history.expire.*` for the general case and override per branch only where a branch needs a different window.

## Related

`iceberg/snapshots-and-metadata`, `iceberg/row-level-changes`, `iceberg/partitioning-and-evolution`,
`iceberg/maintenance`. The closest Hudi topics are
`table-services/rollback-and-savepoints` (a savepoint protects files from cleaning much as a
tag protects a snapshot from expiry) and `table-services/cleaning`.
