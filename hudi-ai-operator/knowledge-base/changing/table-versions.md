---
topic: changing/table-versions
answers:
  - What is the table version, and how does it relate to the Hudi release I run?
  - What happens to my table when I upgrade the writer, and how do I stop it from upgrading?
  - How do I downgrade a table, and what does the downgrade do to it?
applies_to: Hudi 1.x writers; table versions 6, 8, 9 and 10
sources:
  - website/docs/deployment.md (Upgrading, Downgrading), procedures.md, website/releases/release-1.0.md, release-1.1.md, release-1.2.md @ asf-site ba7e6f79f7 (migration_guide.md covers bootstrapping only)
  - HoodieTableVersion.java, UpgradeDowngrade.java, UpgradeDowngradeUtils.java, the upgrade and downgrade handler classes in table/upgrade, HoodieWriteConfig.java, CommonClientUtils.java, BaseHoodieWriteClient.java, UpgradeOrDowngradeProcedure.scala, UpgradeOrDowngradeCommand.java @ master
used_by: [table-config, version-upgrade-planning, write-failure-debugger, read-failure-debugger, config-lookup, upgrade-readiness-check, version-change-execution]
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

# Table versions

## Always true

- The table version is a property of the table: `hoodie.table.version` in `.hoodie/hoodie.properties`. The release version is a property of the software that reads or writes it.
- A release can read and write more than one table version. It cannot read a table version newer than the newest it knows.
- A writer upgrades the table by itself when its write version is higher than the table's version. Downgrade is never automatic.
- An upgrade or downgrade also upgrades or downgrades the metadata table.
- Hudi 1.x works only with table version 6 and above. A table below 6 must first be upgraded with a 0.x release.

## What it is for

The table version identifies the on-storage format: timeline layout, table properties, log format, metadata table layout. It lets a reader or writer decide whether it understands the table. Changing the table version changes metadata and, for some steps, compacts data; it does not change what the table contains.

## The versions

| Table version | Written by default by | Main change |
|---|---|---|
| 6 | 0.14.x, 0.15.x | Last 0.x format. Timeline layout 1 |
| 7 | 0.16.0 (bridge release) | No format change from 6. Not a valid write version in 1.x |
| 8 | 1.0.0 to 1.0.2 | Timeline layout 2: new instant file names with completion time, LSM archived timeline. Merge modes recorded in table properties |
| 9 | 1.1.x, 1.2.x | Index versioning in the metadata table; known payload classes replaced by merge modes in table properties |
| 10 | 1.3.0 (on master, not released when this was written) | Native log format for new writes; `hoodie.meta.fields.mode` |

The release notes name 1.1.1 as the release that introduces table version 9; the code lists 1.1.0.

`hoodie.write.table.version` accepts `6`, `8`, `9` and `10` on master. Its default is the newest version the release knows.

## How upgrade happens

| Setting | Default | Meaning |
|---|---|---|
| `hoodie.write.table.version` | Newest version of the release | The table version this writer writes |
| `hoodie.write.auto.upgrade` | `true` | Whether the writer may upgrade the table to its write version |

Both are writer settings and apply to every writer (Spark, Hudi Streamer, Flink). In Flink the first is also available as the `hoodie.write.table.version` option.

When a write starts:

1. Table version equals write version: nothing happens.
2. Table version is lower and auto upgrade is on: the writer upgrades the table, one version step at a time, then writes.
3. Table version is lower and auto upgrade is off: the writer logs a warning, sets its write version to the table's version, and writes in the table's format.
4. Table version is higher than the write version: the writer does not downgrade the table, and the version check accepts the pair when the table is above 6 and the write version is 6 or above. What format it then writes is not confirmed here (to verify). Do not run this way; downgrade first, or raise the write version.

To keep writing an older table version with a newer release, set `hoodie.write.table.version` to that version, or set `hoodie.write.auto.upgrade=false`. The second follows whatever the table is at. Some features are refused on a table below version 8: partial updates and non-blocking concurrency control.

## What an upgrade does

- Runs under the table lock, before the write.
- Rolls back failed and incomplete writes first.
- For the steps to version 8 and to version 9 it also runs a full compaction on a merge-on-read table. The step from 9 to 10 does not: version 10 readers read version 9 log files.
- Rewrites metadata. The step to 8 rewrites every instant in the active timeline to the new layout and converts the archived timeline. The step to 9 changes table properties only.
- The step from 9 to 10 changes table properties and drops the `column_stats` and `partition_stats` metadata table partitions (version 9 writers could store wrong statistics for some column types). Data skipping on those indexes is off until a writer or the indexer rebuilds them (`table-services/indexing`).
- On the step to 8, if the metadata table is enabled and behind the data table, it is deleted; it is rebuilt by a later write.
- Writes the new `hoodie.table.version` last. An upgrade that fails part way is retried by the next write; the steps are meant to be idempotent.

## What is checked before an upgrade

- The table is at version 6 or above. Otherwise the write fails with a message to upgrade using a release before 1.0.0.
- `hoodie.write.auto.upgrade` is on. Otherwise the upgrade is skipped.
- The write version is a valid value.

There is no check that readers can read the new version. That is the operator's check, and the reason for the order below.

## Order to upgrade readers and writers

Old code cannot read a newer table version. So:

1. Upgrade every reader (query engine bundles, incremental consumers) to the new release. New readers read the old table version.
2. Upgrade writers and table service jobs to the new release while keeping the table version: `hoodie.write.auto.upgrade=false`, or `hoodie.write.table.version` set to the current table version.
3. When every reader and writer runs the new release, remove that setting from the writer. Its next write upgrades the table.

For 0.x to 1.x, stop async table services in 0.x first. The website also says to keep `hoodie.metadata.enable=false` while the table stays at version 6 under a 1.x writer; do not follow that. A 1.x writer does keep the metadata table of a version 6 table up to date (it uses a version 6 metadata writer), and a writer with `hoodie.metadata.enable=false` deletes the existing metadata table (`hoodie.metadata.auto.delete.partitions` defaults to `true`), so the indexes in it, the record index included, would need a rebuild.

With more than one writer, stop the others before the one that upgrades the table, and give all of them the same write version (to verify what a second writer with a lower write version does).

## Downgrade

Downgrade is a manual step, run with a release that knows the table's current version.

- Spark SQL: `CALL downgrade_table(table => '<table>', to_version => 'EIGHT')`. The version is the enum name: `SIX`, `EIGHT`, `NINE`, `TEN`. `upgrade_table` takes the same parameters. Both return `result = false` on failure instead of raising an error, so check the result and the driver log.
- Hudi CLI: `downgrade table --toVersion <version>`.

What it may do:

- Roll back failed and incomplete writes.
- Run a full compaction on a merge-on-read table. This applies to the steps 10 to 9, 9 to 8, and 8 to 7 (which a downgrade to 6 passes through). It can take as long as compacting the whole table.
- Rewrite the timeline to the older layout (8 to 6).
- Delete metadata table partitions the older version does not support. Going below 8 keeps only files, column stats, bloom filters and record index; secondary, expression and partition stats indexes are deleted.
- From 10 to 9, drop the `column_stats` and `partition_stats` partitions (version 10 statistics are not valid for version 9 readers). Data skipping is off until they are rebuilt.
- Rewrite table properties, for example restoring the payload class when going from 9 to 8.

A downgrade is refused when the older version cannot express the table: for example, going below 8 with a custom merge mode and no payload class, or going below 10 with a selective meta fields mode or timestamp partition paths that keep fractional seconds. A 1.x release cannot downgrade below 6.

Stop all writers and table service jobs before a downgrade.

## Looks wrong but is fine

- A long first write after a release upgrade on a merge-on-read table. It is the upgrade's compaction.
- Rollback instants on the timeline at the time of an upgrade or downgrade.
- No table version 7 on a 1.x table. Upgrade passes through it.
- A new release that keeps the table version. Not every release changes the format.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Readers fail after a writer deploy, for example `Unsupported table version code` | The new writer upgraded the table; readers are on an older release | this topic (order) |
| `Hudi 1.x release only supports table version greater than version 6 or above` | Table is below version 6 | this topic |
| `Table version (X) and Writer version (Y) do not match` | Write version and table version cannot be reconciled | this topic |
| `Upgrade/downgrade for the Hudi metadata table failed` | Metadata table step failed. The message suggests retrying, then disabling the metadata table to proceed | `indexes/metadata-table` |
| Partial updates or non-blocking concurrency control rejected | Table is below version 8 | `writing/concurrency-control` |
| Procedure returned `false` | Upgrade or downgrade failed; the cause is in the driver log | this topic |
| Indexes missing after a downgrade | Deleted because the older version does not support them | `table-services/indexing` |

## Choosing

- Upgrade readers before writers, always.
- Pin the table version during a rolling upgrade; unpin when everything runs the new release.
- Read the release notes for the target release before upgrading. They override the general guidance.
- Try the upgrade on a copy of a representative table first, including the time the compaction takes.
- Downgrade only to recover. Prefer keeping the old table version pinned until the new release is trusted.

## Related

`changing/in-place-changes`, `changing/migration`, `lists/compat-matrix`, `concepts/timeline`, `table-services/compaction`, `table-services/rollback-and-savepoints`.
