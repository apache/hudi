---
topic: operating/before-each-action
answers:
  - What must be true before I run compaction, clustering, clean, archival, rollback, savepoint, restore or a repair on this table?
  - Can this action be undone, and how do I confirm it worked?
  - Which Spark SQL procedure performs it?
applies_to: Hudi 1.x on Spark, table versions 8 and 9. Hudi 1.x reads and writes table version 6 and above only. Procedure names are from the code; some are not on the website procedures page.
sources:
  - website/docs/procedures.md, website/docs/disaster_recovery.md @ asf-site ba7e6f79f7
  - hudi-spark procedures folder (Run*, Archive*, Rollback*, *Savepoint*, RestoreToInstant, Repair*, *MetadataTable*, UpgradeOrDowngrade, HiveSync, CleanupStaleInflightCommits) @ master
  - BaseHoodieWriteClient.java, BaseRollbackActionExecutor.java, SavepointActionExecutor.java, SavepointHelpers.java, UpgradeDowngrade.java, HoodieWriteConfig.java, HoodieIndexer.java, MetadataCommand.java @ master
  - "skill references: hudi-table-health checks, hudi-mdt-health checks, workflow-catalog sections 8 and 10"
used_by: [table-service-execution, table-service-debugger, operation-precheck, operation-preview, operation-verification]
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

# Before each action that changes a table

## Always true

- A procedure run from a separate Spark session is a second writer. If the ingestion job is running, both must use a lock provider that works across processes and a multi-writer concurrency mode, or the ingestion job must be stopped. An in-process lock provider, including the one Hudi Streamer and the Structured Streaming sink set by themselves (`hoodie.auto.adjust.lock.configs`), does not protect across processes.
- Look at the pending instants first (`show_timeline`, `show_inflight_commits`). Most actions either conflict with a pending instant or are blocked by one.
- Before rolling back or deleting a pending instant, confirm that no running job owns it. Rolling back a live writer's instant destroys its work.
- Actions that delete files cannot be undone: clean, restore, rollback, deleting a savepoint (indirectly), repair with `dry_run => false`, deleting the metadata table. Run the dry run or the plan-only step first where one exists.
- Compaction, clustering and archival do not change what the table contains.

## What it is for

A checklist per action: what to confirm first, what the action changes, whether it
can be undone, and how to confirm the result. For how each service works, read the
linked topic.

## Preconditions that apply to every action

| Check | How | Why |
|---|---|---|
| Table version and engine release match | `show_table_properties` (`hoodie.table.version`); writers use `hoodie.write.table.version` (default: the release's current version; `10` on master when this was written, `8` for 1.0.x, `9` for 1.1.x) and `hoodie.write.auto.upgrade` (default `true`) | A newer release upgrades the table on its first write unless auto upgrade is off. Older readers may then be unable to read it (`changing/table-versions`) |
| Who else is writing | Find every job that writes or runs services on the table | Decides whether a shared lock provider is required (`writing/concurrency-control`) |
| Pending instants and their owners | `show_timeline`, `show_compaction`, `show_clustering`, `show_inflight_commits` | Conflicts, and stale instants that block services |
| Savepoints | `show_savepoints` | The files they name are never cleaned, while cleaning goes on past them; archival stops at the oldest one by default. They are the dependable restore targets: `restore_to_instant` can also target an active instant without a savepoint, but only if the files it needs still exist (`table-services/rollback-and-savepoints`) |

## Table services

| Action | Procedure | Must be true first | What it changes | Undo | Confirm |
|---|---|---|---|---|---|
| Schedule or run compaction | `run_compaction(op => 'schedule' \| 'execute' \| 'scheduleandexecute')`; `'run'` means schedule and execute | Merge-on-read table. Nothing else executing the same plan. File groups already in a pending compaction or clustering plan are not planned again. On a table below version 8 with a single writer (Spark), scheduling is skipped while an earlier write is still inflight | Schedule: a `compaction` instant in requested state. Execute: new base files; completes as a `commit` | A pending plan can be removed; how depends on its state, `REQUESTED` or `INFLIGHT` (rows under "Rollback, savepoint, restore"). A completed compaction is not undone; no data is lost by it | `show_compaction`; a completed `commit` at the plan's instant time; fewer log files per slice |
| Schedule or run clustering | `run_clustering(op => ...)` with the same three values; default is schedule and execute | No overlap with pending compaction or clustering on the same file groups. Writers that update file groups being clustered will conflict (with the default `hoodie.clustering.updates.strategy`, `SparkRejectUpdateStrategy`, the update write fails with "Not allowed to update the clustering file group"; `SparkAllowUpdateStrategy` lets it proceed and leaves the outcome to conflict resolution) | New file groups; the old ones are marked replaced and remain until cleaned. Completes as `replacecommit` | A pending plan: depends on its state, `REQUESTED` or `INFLIGHT` (rows under "Rollback, savepoint, restore"). Completed clustering is not undone | `show_clustering`; a completed `replacecommit`; file count and sizes via `stats_file_sizes` |
| Run clean | `run_clean` (retention can be overridden per call: `clean_policy`, `retain_commits`, `hours_retained`, `file_versions_retained`) | Retention is what readers need: longer than the longest query and the slowest incremental reader. No savepoint is expected to be released by this (it will not be). Retention passed to the call applies to this run | Deletes file versions older than the retention, and replaced file groups. Writes a `clean` instant | No. Deleted versions are gone | `show_cleans`, `show_clean_plans`; earliest retained commit advanced; storage drops |
| Archive | `archive_commits` (`min_commits`, `max_commits`, `retain_commits`) | Archival must keep more instants than the cleaner retains. Know what blocks it: earliest savepoint, pending instants, pending compaction or clustering, a metadata table that has never compacted | Moves completed instants from the active timeline to the archived timeline | Not needed: archived instants stay readable (`show_archived_commits`). Incremental readers whose start instant was archived must be checked (`concepts/query-types`) | `show_timeline`; active instant count near the configured minimum |

## Rollback, savepoint, restore

| Action | Procedure | Must be true first | What it changes | Undo | Confirm |
|---|---|---|---|---|---|
| Roll back one instant | `rollback_to_instant(table, instant_time)` | The instant is on the active timeline. It is the latest: under the `EAGER` failed-writes policy the rollback is refused with "please rollback greater commits first" when completed commits exist after it (unless a heartbeat exists for the instant) or other inflight writes follow it. No live job owns it. Writers stopped or sharing a lock | Deletes the files that instant wrote (for merge-on-read, appends rollback blocks to log files), removes the instant, writes a `rollback` instant | No | `show_rollbacks`, `show_rollback_detail`; the instant is gone from `show_timeline` |
| Roll back a compaction or clustering that has started | `run_rollback_inflight_tableservice(pending_instant, delete_request_instant_file)` | The instant is `INFLIGHT` (execution started) and its executor is not running. On an instant that is only `REQUESTED` the procedure fails with `there is no pending instant` | Removes partial output and returns the plan to `REQUESTED`; with `delete_request_instant_file => true` it then also removes the plan | No, but the plan can be scheduled again | `show_compaction` or `show_clustering` |
| Unschedule a compaction that has not started | Hudi CLI `compaction unschedule --instant <time>` (not a Spark SQL procedure). For a `REQUESTED` clustering plan: to verify | The instant is `REQUESTED` only; no executor will pick it up meanwhile | Removes the plan from the timeline; nothing was written yet | The plan can be scheduled again | `show_compaction`; the instant is gone from `show_timeline` |
| Clear stale pending instants | `cleanup_stale_inflight_commits(allowed_inflight_interval_minutes => 180, include_ingestion_commits => false, dry_run => false)` | Run with `dry_run => true` first. Be sure no job runs longer than the interval. Leave `include_ingestion_commits` at `false` unless an ingestion job is known to be dead: `true` can discard in-progress ingestion. `false` leaves out only `commit` and `deltacommit`: a pending `replacecommit` is still rolled back, and insert overwrite, `delete_partition` and bucket rescale write one. Check the owner of every `replacecommit` in the dry run | Rolls back pending instants older than the interval: table services and `replacecommit` writes, plus `commit` and `deltacommit` when asked | No | `show_inflight_commits` |
| Create a savepoint | `create_savepoint(table, commit_time)` | The commit is completed and not older than the earliest commit the cleaner still retains | Writes a `savepoint` instant. From now on its files are not cleaned and archival stops at it | Yes: `delete_savepoint` | `show_savepoints` |
| Delete a savepoint | `delete_savepoint(table, instant_time)` | The owner confirms it is no longer needed. It is not the target of a planned restore | Removes the savepoint instant only. Its files become eligible for cleaning; archival can pass it | No: once cleaned, that point cannot be restored | `show_savepoints`; a one-time slower clean may follow |
| Restore to a savepoint | `rollback_to_savepoint(table, instant_time)`; `restore_to_instant` also exists in code | All writers and table service jobs stopped; readers may fail during the restore. The savepoint exists. `hoodie.archive.beyond.savepoint` is `false` (restore is refused when it is on). Expect it to be slow on tables with many partitions: completed instants are rolled back by listing | Deletes every data file and instant after the savepoint; writes a `restore` instant. The metadata table is deleted and must be rebuilt when the target is at or before its oldest compaction or before its timeline start | No | `show_timeline` ends at the savepoint plus the `restore`; row counts; `validate_metadata_table_files` |

## Repair, metadata table, indexes

| Action | Procedure or tool | Must be true first | What it changes | Undo | Confirm |
|---|---|---|---|---|---|
| Repair procedures | `repair_orphan_files`, `repair_add_partition_meta`, `repair_migrate_partition_meta`, `repair_clustering_plan` (all default `dry_run => true`); `repair_corrupted_clean_files` (no dry run) | Writers stopped (to verify per procedure; none was seen taking the table lock). Read the dry run output. Use `backup_path` or `backup` where offered | Depends on the procedure: moves orphan data files to `backup_path` (required when `dry_run => false`), writes partition metadata files, fixes a clustering plan, removes corrupt clean instant files | Only from the backup | Run the dry run again: it should report nothing |
| Remove duplicates from one partition | `repair_deduplicate(table, duplicated_partition_path, repaired_output_path, dry_run => true, dedupe_type)` | Writers stopped. `repaired_output_path` is a separate, empty directory outside the table. The original partition files are backed up: the procedure keeps no copy | With `dry_run => true` it still writes: the partition's latest base files, without the duplicates, go to `repaired_output_path`. With `dry_run => false` it also overwrites the original files in the partition | Only from your own backup | Query the partition for keys that appear more than once. Do not use another dry run as the check: it writes output either way |
| Delete the metadata table | `delete_metadata_table(table)`; hudi-cli `metadata delete` | Writers stopped. Know that every index in it (column stats, record index, secondary indexes) goes with it | Removes `.hoodie/metadata`. Listings fall back to storage | Rebuild only | `show_metadata_table_partitions` is empty |
| Rebuild the metadata table | `create_metadata_table(table)` (refuses when the directory is not empty); a writer with `hoodie.metadata.enable=true` also builds it on its next write | Writers stopped, or let the single writer do it. Pending instants resolved. Budget time: it lists the table and rebuilds enabled indexes | Creates the metadata table from the current file listing | Delete again | `show_metadata_table_partitions`; `validate_metadata_table_files`; the metadata table validator utility |
| Drop one index | SQL `DROP INDEX <name> ON <table>`; `HoodieIndexer --mode dropindex --index-types ...`; hudi-cli `metadata delete-record-index` | The drop takes the table lock, so a shared lock provider or stopped writers. If the writer configuration still enables the index, the writer builds it again (to verify for each index type). Lookups fall back to a slower path meanwhile | Removes that metadata partition and its index definition | Rebuild with `HoodieIndexer --mode scheduleAndExecute` or by enabling it on the writer. Correct the sizing settings first, or the same index comes back | `show_metadata_table_partitions`; `hoodie.table.metadata.partitions` in `show_table_properties` |

## Version, properties, catalog

| Action | Procedure | Must be true first | What it changes | Undo | Confirm |
|---|---|---|---|---|---|
| Downgrade (or upgrade) the table version | `downgrade_table(table, to_version)`, `upgrade_table(...)`. `to_version` is the version name, for example `'EIGHT'` or `'SIX'` | All writers stopped. Target is 6 or higher; 1.x refuses anything lower. Time and resources for what it runs first: on the 10 to 9, 9 to 8 and 8 to 7 steps it rolls back failed writes and, on merge-on-read, compacts. A downgrade from 10 is checked first and refused if the table cannot take it. Features of the higher version in use may block or be dropped (`changing/table-versions`). After a downgrade, every writer must set `hoodie.write.table.version` to the new version or `hoodie.write.auto.upgrade=false`, otherwise its next write upgrades the table again | Rewrites `hoodie.properties`, the timeline layout where versions differ, and the metadata table version | Upgrade again; not an exact inverse | The procedure returns `false` on failure instead of raising an error: check the result, then `hoodie.table.version` in `show_table_properties` |
| Change table properties | `repair_overwrite_hoodie_props(table, new_props_file_path)` replaces `hoodie.properties` with the file's content (the initial version is kept) | Writers stopped. A copy of the current `.hoodie/hoodie.properties` saved. The property is one that can change in place; key fields, table type, partition fields and key generator are not (`changing/in-place-changes`). `ALTER TABLE ... SET TBLPROPERTIES` behaviour is not confirmed here (to verify) | The table's stored configuration, for every later reader and writer | Overwrite again from the saved copy | The procedure prints old and new value per key; `show_table_properties`; one test write |
| Catalog sync | `hive_sync(table, ...)`; or on the writer `hoodie.datasource.meta.sync.enable` (default `false`) | The catalog is reachable with the right credentials. Sync settings (database, table, partition fields and extractor) match the table | Creates or updates the catalog table, its schema and partitions. It does not change the Hudi table | Run again with corrected settings, or drop the catalog entry (drop it as an external table so data is not deleted; to verify per catalog) | Query through the catalog; partition count; the `last_commit_time_sync` property of the catalog table. (`sync_validate` compares record counts of a source and a target table through HiveServer; it does not check the catalog entry) |

## Looks wrong but is fine

- `run_clean` returning no rows: nothing was old enough to clean.
- `archive_commits` archiving nothing while the instant count is at or below the maximum.
- `run_compaction` with `'schedule'` returning no plan: the trigger was not met or no file group has log files.
- Storage unchanged after compaction or clustering: the cleaner frees it later.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Action fails with a write conflict, or two jobs undo each other | Separate session with no shared lock provider | `writing/concurrency-control` |
| Rollback takes far longer than the write it undoes | Listing-based rollback over every partition | `table-services/rollback-and-savepoints` |
| Table "upgrades itself" after a downgrade | A writer with auto upgrade on and a newer write version | `changing/table-versions` |
| Record index is the same size after a rebuild | Sizing settings were not changed before rebuilding | `operating/health-signals` |
| Queries through the catalog miss new partitions | Sync not enabled or failing after the commit | `changing/catalog-sync` |

## Related

`operating/health-signals`, `table-services/overview`, `table-services/rollback-and-savepoints`,
`writing/concurrency-control`, `indexes/metadata-table`, `changing/table-versions`,
`changing/in-place-changes`, `changing/catalog-sync`.
