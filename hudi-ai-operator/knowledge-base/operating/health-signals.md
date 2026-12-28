---
topic: operating/health-signals
answers:
  - Is this table healthy, and which signal says so?
  - How far behind can compaction, cleaning or archival be before it is a problem?
  - Is the metadata table in sync, and is the record index sized correctly?
applies_to: Hudi 1.x, table versions 8 and 9. The thresholds are the ones used by the health, metadata table and layout utilities in hudi-utilities; they are checker rules, not Hudi configuration.
sources:
  - website/docs/metrics.md @ asf-site ba7e6f79f7
  - hudi-utilities health/*.java (CompactionCadenceCheck, CleanerCadenceCheck, ArchivalCadenceCheck, SavepointArchivalBlockCheck, MetadataTableSyncCheck, MetadataCompactionLagCheck, RecordIndexSizingCheck), HoodieTableLayoutAnalyzer.java @ master
  - HoodieWriteConfig.java, HoodieCleanConfig.java, HoodieArchivalConfig.java, HoodieMetadataConfig.java, HoodieMetrics.java, TimelineArchiverV2.java, CleanupStaleInflightCommitsProcedure.scala @ master
  - "skill references: hudi-table-health checks, hudi-mdt-health checks, hudi-table-layout detectors, observation-catalog OBS-001, 003, 015 to 020"
used_by: [table-service-check, table-service-activity, table-service-debugger, storage-footprint, ingestion-check, history-check, metadata-check, file-size-check]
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

# Health signals

## Always true

- Every threshold here is relative to what the writer is configured to do. A count of delta commits or instants means nothing without the trigger or retention it is compared with.
- The checkers allow slack on purpose (2x a trigger, 1.1x a retention). They flag a service that has stopped. A service running at half its configured rate reads healthy; read the numbers as well as the verdict.
- Most signals are chained. A pending instant or an old savepoint blocks archival and metadata table compaction; a cleaner that is behind holds archival back. Find the first blocked link before changing any setting.
- A check that reports `SKIPPED` was not judged. It is not a pass.

## What it is for

A fixed list of what to look at to decide whether a table is healthy, the rule for
each, and where to go next. It does not explain how each service works; the linked
topics do.

## Where it applies

Both table types, any writer. Compaction signals apply to merge-on-read only.
Metadata table signals apply only when the metadata table exists and
`hoodie.metadata.enable` is `true` (the default).

## Signals

| Signal | How to read it | Healthy | Warning | Why it matters | Read next |
|---|---|---|---|---|---|
| Ingestion cadence | Time of the last completed `commit` or `deltacommit` against the interval the writer is expected to commit at. Metrics: `commitTime`, `duration`, `commitFreshnessInMs` | Commits arrive at the expected interval; duration is stable | A gap of several intervals, or duration rising run over run. No fixed threshold exists in the checkers; compare with the job's own schedule | Every other signal assumes the writer is running. A stopped writer also stops inline services | `writing/writers`, `operating/stage-to-phase-map` |
| Compaction backlog (merge-on-read) | Delta commits since the last completed compaction, against `hoodie.compact.inline.max.delta.commits` (default `5`); pending compaction plans | Count stays near the trigger; few pending plans, each recent | More than 2x the trigger (for the `NUM_COMMITS` strategy; the checker converts the time-based strategies to a delta commit count first). Between 1x and 2x it is behind but still running. "Never scheduled" and "scheduled, never completed" are different faults | Snapshot reads merge every uncompacted log file; a pending plan also holds archival | `table-services/compaction` |
| Clustering | Whether any clustering `replacecommit` exists, and the size of a pending clustering plan | Runs if the table needs it; pending plans are small | Small-file check is moderate or severe and neither `hoodie.clustering.inline` nor `hoodie.clustering.async.enabled` is on (both default `false`); or a pending plan file of more than a few MB | Small files are never consolidated; an oversized plan is re-read on every timeline load and blocks archival | `table-services/clustering` |
| Cleaner lag | Write commits since the last completed clean, against `hoodie.clean.trigger.max.commits` (default `1`) | Cleans at about the write cadence once the table is older than the retention | More than max(2x trigger, 5) commits without a completed clean; or a clean stuck in requested or inflight state | Storage is not reclaimed, and archival cannot pass the cleaner's earliest retained commit | `table-services/cleaning`, `operating/storage-retention` |
| Archival and timeline length | Completed commits on the active timeline against `hoodie.keep.max.commits` (default `30`; `hoodie.keep.min.commits` default `20`). The checker raises the maximum when the cleaner retains more commits than the archival minimum | At or below the maximum | Completed commits at or above 1.1x the effective maximum, or 5000 or more completed instants of any kind whatever the setting | Every write, service and reader loads the active timeline. This is the most widely felt slow degradation | `table-services/archival` |
| Old savepoints | Each savepoint's instant time against the archival window and against today | None, or recent and with a known owner | A savepoint further back than the archival retention (blocking now); any savepoint older than 7 days (probably forgotten; the checker reports it as a finding and leaves the verdict healthy) | Archival stops at the earliest savepoint, and its files are never cleaned | `table-services/rollback-and-savepoints` |
| Pending instants and their age | Requested or inflight instants on the active timeline, and how old the earliest one is | Only instants that belong to a job running now | A pending instant whose writer is gone. The checkers have no age threshold; the `cleanup_stale_inflight_commits` procedure uses 180 minutes as its default | One stuck instant pins archival and pins metadata table compaction | `table-services/rollback-and-savepoints`, `operating/before-each-action` |
| Metadata table sync | Latest completed data table write against the metadata table's synced instant; file names per partition in the metadata table against storage | No completed write newer than the synced instant; listings match in the sampled partitions | Any completed write missing from the metadata table, or any listing difference in a sampled partition (all partitions when 20 or fewer; otherwise the last 20 plus the first 2 in sorted order, which on a date-partitioned table is the newest and the oldest) | Readers and writers that list through the metadata table see the wrong files | `indexes/metadata-table` |
| Metadata table compaction | Metadata table delta commits since its last compaction, against `hoodie.metadata.compact.max.delta.commits` (default `10`) | Near the trigger | More than 2x the trigger | Metadata reads slow down. If the metadata table has never compacted, the data table archives nothing | `indexes/metadata-table` |
| Record index sizing | File group count and largest file group of the `record_index` partition, against the ideal derived from the min and max file group count, `hoodie.metadata.record.index.max.filegroup.size` (default 1 GB) and `hoodie.metadata.record.index.growth.factor` (default `2.0`) | Count at least half the ideal; largest file group within 1.5x the maximum size | Count below ceil(0.5 x ideal), or largest file group above 1.5x the maximum size | The file group count is fixed when the index is built. Too few file groups means each lookup task and each file group carries too much | `indexes/write-side` |
| File sizes | Median base file size against `hoodie.parquet.max.file.size` (default 120 MB); share of partitions whose average base file is under 50 MB | Median near the target; under 10% of qualifying partitions flagged | Median under a third of the target; 10% or more of qualifying partitions flagged (moderate), 30% or more (severe) | More files means more opens, more footer reads and a larger metadata table | `operating/storage-retention`, `table-services/clustering` |
| Partition shape | Partition count; share of partitions whose base files total under 50 MB | Under 10000 partitions; under half of them tiny | More than 10000 partitions; or at least half are tiny on a table older than 30 days | A partition with too little data can never fill a file. Clustering does not fix it | `concepts/partitioning` |
| Concurrency setup | `hoodie.write.concurrency.mode` (default `SINGLE_WRITER`), `hoodie.write.lock.provider`, and how many processes write or run services | One process: defaults. More than one: a multi-writer mode, a lock provider that works across processes, and `hoodie.clean.failed.writes.policy=LAZY` | A second writer or a separate table service job with no shared lock provider; conflicts or rollbacks of another job's work | Without a shared lock, two processes can commit over each other or roll back each other's inflight work | `writing/concurrency-control` |

Notes on the rows:

- The record index ideal is computed from an estimated record count (index bytes
  divided by 48 bytes per entry). Treat it as an order of magnitude.
- The file size and partition checks have their own qualifying rules: a partition
  needs at least 5 base files to be judged for small files, and the small-file check
  is skipped on a table with fewer than 10 ingest commits or when no partition qualifies.
- Hudi adjusts the lock provider only when `hoodie.auto.adjust.lock.configs` is
  `true`. The code default is `false`; Hudi Streamer and the Structured Streaming
  sink set it to `true`. With it on, a single writer with async services in the same
  process and the metadata table on gets the in-process lock provider when none is
  configured, and a single writer with all services inline has a configured lock
  provider replaced by the in-process one (with a warning). Neither helps a second
  process.
- With a multi-writer mode, the write config builder sets
  `hoodie.clean.failed.writes.policy` to `LAZY`, overriding an explicit `EAGER`. A
  configuration that still reaches validation with `EAGER` is rejected ("To enable
  ..., set hoodie.clean.failed.writes.policy=LAZY").

## What working looks like

- Completed write instants at the expected interval, each followed (Spark) by a clean
  once the table is older than its retention.
- An active timeline that grows to the maximum, drops to the minimum, and repeats.
- No requested or inflight instant older than the longest job.
- Metadata table synced instant equal to the latest completed data table instant
  when no write is in progress.

## Looks wrong but is fine

- No clean instants on a young or append-only table. There is nothing to delete.
- An active timeline above `hoodie.keep.min.commits`. Archival only starts above the
  maximum, and it keeps more when the cleaner's retention needs it.
- Metadata table behind by one instant while a write is finalizing. Run the check
  again after the write completes.
- One hot partition on a time-partitioned table. The newest partition is supposed to
  take most writes. Partition size skew is a description, not a fault.
- A compaction check that is skipped on a copy-on-write table.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Timeline far above the maximum, archival enabled | Earliest savepoint, a stuck pending instant, a pending compaction or clustering plan, a metadata table that never compacted, or cleaner retention needing more commits than the archival minimum | `table-services/archival` |
| Metadata table compaction lagging | A pending data table instant pins it. Complete or roll back that instant; do not rebuild the metadata table for compaction lag | `indexes/metadata-table` |
| Metadata table lag that does not match a running write | A missed write. A later write does not replay it, so the lag signal clears while files stay missing. Confirm with the metadata table validator | `indexes/metadata-table`, `lists/failure-patterns` |
| Cleaner looks behind, storage steady | Nothing to clean (new file groups only) | `table-services/cleaning` |
| Record index undersized | Built with too small a file group count. Fix means drop, correct the sizing settings, rebuild | `operating/before-each-action` |

## Choosing

- Check in chain order: pending instants, then savepoints, then cleaner, then
  archival; metadata table sync before metadata table compaction.
- Use the measured numbers for trend questions and the verdict for "has it stopped".
- When one signal fails, do not change the setting of the service downstream of it
  until the upstream cause is cleared.

## Related

`table-services/overview`, `operating/storage-retention`, `operating/before-each-action`,
`indexes/metadata-table`, `lists/failure-patterns`.
