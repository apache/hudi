---
topic: operating/storage-retention
answers:
  - Why is the table on storage much larger than its live data?
  - Which of retained versions, replaced files, savepoints, log files, small files, the metadata table or failed writes is taking the space?
  - What reduces each of them, and what does that cost?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/cleaning.md, website/docs/file_sizing.md @ asf-site ba7e6f79f7
  - HoodieCleanConfig.java, HoodieCompactionConfig.java, HoodieStorageConfig.java, HoodieClusteringConfig.java, HoodieArchivalConfig.java, HoodieWriteConfig.java, CleanPlanner.java, RepairOrphanFilesProcedure.scala, FlinkOptions.java @ master
  - Spark SQL procedures folder @ master
  - "skill references: observation-catalog OBS-001, 002, 012, 016, 019, 020; hudi-table-layout detectors; failure-catalog HUDI-RCA-025"
used_by: [storage-footprint, storage-cost-analysis, table-service-check, table-service-tuning, layout-tuning]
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

# Why a table is larger than its live data

## Always true

- Hudi never changes a file in place. Every update, compaction, clustering and overwrite writes new files and leaves the old ones on storage.
- Only the cleaner deletes old data files. Nothing else reclaims space, and the cleaner deletes only what the retention policy allows.
- A savepoint protects its files from the cleaner for as long as it exists.
- File sizing settings affect new writes only. They do not shrink or merge files already written.
- Storage above the live data is expected. The question is whether the amount matches the retention that was chosen.

## What it is for

A list of the reasons a table occupies more storage than one copy of its current
rows, how to tell which reason applies, and what reduces each. It does not cover the
cost of the data itself (compression, column types).

## Where it applies

Both table types. Log file growth applies to merge-on-read only. The metadata table
applies when `hoodie.metadata.enable` is `true` (the default).

## The causes

| Cause | What is on storage | How to tell | What reduces it | Cost of reducing |
|---|---|---|---|---|
| Retained file versions | Older base files (and their log files) of file groups that were updated, kept for readers and time travel | Several base files per file group; size above live data roughly tracks update rate times retention. `show_fsview_all` against `show_fsview_latest` | Lower the cleaner retention: `hoodie.clean.policy` (default `KEEP_LATEST_COMMITS`) with `hoodie.clean.commits.retained` (`10`), or `hoodie.clean.hours.retained` (`24`), or `hoodie.clean.fileversions.retained` (`3`) | Shorter time travel and incremental window; long queries can fail |
| Replaced file groups waiting for cleaning | Whole file groups replaced by clustering, insert overwrite or delete partition. They are invisible to queries but still on storage | Recent `replacecommit` instants; storage jumped after clustering and has not come back | Nothing to change; the cleaner removes them once the replacing commit is older than the retention. Check that cleaning runs | None, if the cleaner is healthy |
| Cleaner not running or blocked | All of the above, growing | No recent `clean` instant; commits since last clean above max(2x `hoodie.clean.trigger.max.commits`, 5); or a clean stuck pending | Get the cleaner running: `hoodie.clean.automatic` (`true`), or `run_clean` | None |
| Savepoints | Every file the savepointed commit references, forever | `show_savepoints`; any savepoint older than 7 days is probably forgotten | Delete the savepoint once its purpose is over (`delete_savepoint`) | Not reversible. Those files become eligible for cleaning; confirm with the owner first |
| Log files before compaction (merge-on-read) | Log files holding updates and deletes not yet merged into base files | Many log files per file slice; delta commits since last compaction above the trigger | Get compaction running and keeping up | Compaction compute. Note the old slice stays until the cleaner removes it |
| Small files | Many base files far below the target size. Mostly a file count problem; the storage effect is more per-file overhead and a larger metadata table | Median base file size under a third of `hoodie.parquet.max.file.size`; `stats_file_sizes`; layout small-file check | Sizing settings for new writes, clustering for existing files (see below) | Clustering rewrites data; the replaced files then wait for the cleaner |
| The metadata table | Its own base files, log files and file versions under `.hoodie/metadata`; grows with file count and with each enabled index (column stats, record index, secondary indexes) | Size of `.hoodie/metadata` by partition; `show_metadata_table_stats` | Fewer data files; drop indexes that nothing uses; keep metadata table compaction healthy. Its own cleaning and archival are managed by the writer | Dropping an index removes what it speeds up |
| Failed-write leftovers | Data files written by a write that never committed | Files whose instant time has no completed instant; pending instants with no running job | Rollback of the failed instant, which happens automatically (next row of text). For data files referenced by no commit, active or archived: `repair_orphan_files`. It defaults to `dry_run => true` (list only); with `dry_run => false` it needs `backup_path` and moves the files there | Low, but confirm the instant is really dead first |
| The timeline itself | Instant files under `.hoodie` | Thousands of active instants | Usually small in bytes. It matters for speed, not storage | See `table-services/archival` |

Failed writes are rolled back according to `hoodie.clean.failed.writes.policy`:
`EAGER` (default, single writer) rolls back leftovers when the next write starts;
`LAZY` (required with more than one writer) leaves them until the cleaner finds that
the writer's heartbeat has expired. Under `LAZY`, a failed write's files stay until a
clean runs.

## File sizing settings

| Setting | Default | Meaning |
|---|---|---|
| `hoodie.parquet.max.file.size` | 120 MB (`125829120`) | Target size of a base file |
| `hoodie.parquet.small.file.limit` | 100 MB (`104857600`) | A base file below this is a candidate to receive new inserts. `0` or less turns small-file handling off |
| `hoodie.copyonwrite.record.size.estimate` | `1024` | Record size assumed when there is no commit history to average from |
| `hoodie.copyonwrite.insert.split.size` | `500000` | Records per new insert file when auto split is off or there is no history |
| `hoodie.merge.small.file.group.candidates.limit` | `1` | Merge-on-read: small file groups per partition considered for inserts |
| `hoodie.logfile.max.size` | 1 GB | A log file rolls over to a new one above this |
| `hoodie.clustering.plan.strategy.small.file.limit` | 300 MB | Clustering: files below this are candidates |
| `hoodie.clustering.plan.strategy.target.file.max.bytes` | 1 GB | Clustering: target output file size |

Flink uses its own option names for sizing (for example `write.parquet.max.file.size`,
in MB); see `writing/writers`. Small-file handling applies to insert and upsert, not
to bulk insert, where file count follows the sort mode and parallelism
(`concepts/write-operations`).

## What working looks like

- Storage levels off on a table with a steady update rate.
- File versions per file group close to what the retention implies.
- After clustering or an overwrite, storage rises, then falls once the cleaner passes
  the replacing commit.
- Median base file size climbing toward the target over several commits.

## Looks wrong but is fine

- Storage two or more times the live data on a heavily updated copy-on-write table
  with the default retention of 10 commits.
- Storage that does not drop right after compaction or clustering. The cleaner frees
  it later.
- A cleaner that deletes nothing on an append-only table. Compare `numWrites` and
  `numInserts` in recent commit metadata: equal means new file groups only, so there
  is no older version to remove.
- The newest partition of a time-partitioned table holding small files. It is still
  filling.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Storage grows without bound | Cleaner off, failing or blocked; a forgotten savepoint; retention far larger than intended | `table-services/cleaning`, `operating/health-signals` |
| Small-file limit is set, files stay small | Each commit brings only a few MB per partition, or existing files are already above the limit, so there is nothing to append to. The setting is live; the condition never holds | `table-services/clustering` |
| File count rises while average size stays flat or falls | New file groups on every commit and nothing consolidating them | `table-services/clustering`, `concepts/partitioning` |
| File sizes unstable on a table with very wide values | The record size estimate is off; pin `hoodie.copyonwrite.record.size.estimate` | `operating/sizing-and-memory` |
| Old versions remain in partitions that no longer receive writes | With `hoodie.clean.incremental.enabled` (default `true`) and the `KEEP_LATEST_COMMITS` or `KEEP_LATEST_BY_HOURS` policy, a clean plans only the partitions written since the previous clean's earliest retained commit. `KEEP_LATEST_FILE_VERSIONS` and the first clean after a savepoint is deleted list every partition. Whether versions can be left behind this way is not settled from the code (to verify) | `table-services/cleaning` |
| Data files that belong to no completed instant after a rollback failed part-way | Incomplete rollback | `lists/failure-patterns` (dangling data files), `table-services/rollback-and-savepoints` |

## Choosing

- Find the cause before changing retention. Lowering retention to fix a storage
  problem caused by a savepoint or a stopped cleaner breaks readers and frees nothing.
- Set cleaner retention from the slowest reader, then accept the storage that follows.
- For small files: first make new writes size correctly (raise the small-file limit
  toward, but below, the maximum file size; fewer, larger commits), then cluster the
  files that already exist.
- Never delete data files by hand. Use the cleaner, a rollback, or a repair procedure
  with a dry run first.

## Related

`table-services/cleaning`, `table-services/clustering`, `table-services/compaction`,
`table-services/rollback-and-savepoints`, `operating/health-signals`,
`operating/before-each-action`, `indexes/metadata-table`.
