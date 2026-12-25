---
topic: concepts/timeline
answers:
  - What is the Hudi timeline and what is an instant?
  - What do the action names and the states requested, inflight and completed mean?
  - Where are timeline files stored, and how does table version 6 differ?
  - What does a pending instant mean, and how do I read a timeline to tell what happened?
applies_to: Hudi 1.x, table versions 8 and 9; version 6 differences are called out
sources:
  - website/docs/timeline.md @ asf-site ba7e6f79f7
  - HoodieTimeline.java, HoodieInstant.java, InstantFileNameGeneratorV1/V2.java, InstantComparatorV2.java, TimelinePathProviderV1/V2.java, LSMTimeline.java, ArchivedTimelineV1.java, HoodieInstantTimeGenerator.java, HoodieTableVersion.java, HoodieTableConfig.java, ShowTimelineProcedure.scala, BaseHoodieWriteClient.java, HoodieIndexer.java @ master
used_by: [history-check, write-activity, commit-detail, table-service-activity, table-service-check, write-failure-debugger, data-correctness-debugger, pending-actions]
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

# Timeline

## Always true

- Every change to a table (write, table service, rollback, savepoint, restore) is one instant on the timeline. Data files on storage count only if a completed instant refers to them.
- An instant has an action, a state, a requested time and, once completed, a completion time.
- The states are `REQUESTED`, `INFLIGHT` and `COMPLETED`. Each state is one file. The current state is the highest state that has a file.
- The requested time identifies the instant and never changes. It is a timestamp in the form `yyyyMMddHHmmssSSS`.
- Readers see only completed instants. A pending instant (requested or inflight) is invisible to queries.
- The timeline is the source of truth. The metadata table and the file listing are read against it.

## What it is for

The timeline is the table's transaction log. It gives atomic commits (a write becomes
visible when its completed file appears), lets readers pick a consistent set of
files, lets writers and table services detect each other, and records enough history
for incremental queries, time travel and rollback.

## Actions as they appear in code

These are the strings in file names and in tool output (`HoodieTimeline.java`).

| Action | Written by |
|---|---|
| `commit` | A write to a copy-on-write table. Also the completed form of a compaction |
| `deltacommit` | A write to a merge-on-read table. Also the completed form of a log compaction |
| `replacecommit` | Overwrite operations and partition deletes. Also the completed form of clustering |
| `compaction` | A compaction while pending. Completes as `commit` |
| `logcompaction` | A log compaction while pending. Completes as `deltacommit` |
| `clustering` | A clustering while pending (table version 8 and later). Completes as `replacecommit` |
| `clean` | The cleaner |
| `rollback` | Rollback of one failed or pending instant |
| `savepoint` | A savepoint |
| `restore` | Restore of the table to an earlier point |
| `indexing` | Async build of a metadata table index |

`schemacommit` also exists in the code and is not in the list of valid timeline
actions; it belongs to schema history. The website lists the cleaner action as
"CLEANS"; the string in code is `clean`.

## States and file names

| State | Meaning | File name, table versions 8 and 9 |
|---|---|---|
| Requested | Scheduled. A plan may be stored in the file. No process has to be working on it | `<requested time>.<action>.requested` |
| Inflight | A process started the work. It may still be running, or it may have died | `<requested time>.<action>.inflight` (for `commit` the file is `<requested time>.inflight`) |
| Completed | Done and visible | `<requested time>_<completion time>.<action>`, with the completed action from the table above |

A savepoint has no requested file. Example of one merge-on-read write:
`20261218093000123.deltacommit.requested`, `20261218093000123.deltacommit.inflight`,
`20261218093000123_20261218093041870.deltacommit`.

Two instants can overlap: one can be requested earlier and complete later than
another. Order by completion time to know what became visible first.

## Where it lives

| | Table versions 8 and 9 | Table version 6 |
|---|---|---|
| Active timeline | `.hoodie/timeline/` | Directly under `.hoodie/` |
| Archived timeline | `.hoodie/timeline/history/`: Parquet files named `<min time>_<max time>_<level>.parquet`, plus `manifest_<N>` files and a `_version_` file (an LSM tree) | `.hoodie/archived/`: log files with the prefix `.commits_.archive` |
| Completed file name | `<requested time>_<completion time>.<action>` | `<requested time>.<action>`; no completion time in the name |
| Pending clustering | `<time>.clustering.requested` and `.clustering.inflight` | `<time>.replacecommit.requested` and `.replacecommit.inflight`; there is no `clustering` action |

The folder names are the table properties `hoodie.timeline.path` (`timeline`),
`hoodie.timeline.history.path` (`history`) and, for version 6,
`hoodie.archivelog.folder` (`archived`).

## Active against archived

The active timeline holds the recent instants and every pending one. It is read on
every write and query, so it is kept short. Archival moves old completed instants to
the archived timeline. Archived instants are still readable, at a higher cost. How
far back time travel and incremental queries can read is set by the cleaner's
retention, because the files must still exist. See `table-services/archival` for
the settings and `table-services/cleaning` for retention.

## What a pending instant means

- **Write (`commit`, `deltacommit`, `replacecommit`) pending:** a writer is running now, or it failed and left the instant behind. Its files are not visible. A failed one is rolled back later: by the next write with the default `hoodie.clean.failed.writes.policy` = `EAGER`, or by the cleaner once the writer's heartbeat has expired with `LAZY` (required with more than one writer).
- **`compaction`, `logcompaction` or `clustering` requested:** a plan is scheduled and waits for an executor. This is normal when scheduling and execution are split. The file groups in the plan are held for it.
- **Table service inflight:** an executor started. If none is running, it failed and the plan must be executed again or rolled back.
- **`clean` or `rollback` pending:** the action started and did not finish. A later run retries it.
- **`restore` pending:** the restore did not finish. New writes refuse to start (`Found pending restore in active timeline`). Running the restore again to the same savepoint picks up the pending instant.
- **`indexing` pending:** the index build did not finish. The indexer in execute mode with no instant time given runs the earliest pending one.

Whether an inflight instant is running or dead cannot be told from the timeline
alone. Check for a live job, and for a heartbeat file under `.hoodie/.heartbeat/`
when lazy cleaning is used.

## How to read a timeline

1. List it: Spark SQL procedure `show_timeline` (parameters `table` or `path`, `limit`, `showArchived`, `filter`, `startTime`, `endTime`), or `show_commits`, `show_inflight_commits`, `show_archived_commits`. Listing the folder gives the same facts.
2. Table type from the write action: `commit` writes mean copy-on-write, `deltacommit` writes mean merge-on-read.
3. Write cadence: the spacing of completed write instants. Write duration: completion time minus requested time.
4. Table services: `clean` instants, `commit` on a merge-on-read table (compaction), `replacecommit` (clustering or an overwrite; the commit metadata's operation type tells which).
5. Trouble: `rollback` instants (each one names the instant it removed), old pending instants, and gaps in cadence.
6. For what a write did, read the completed instant's commit metadata: operation, partitions and files touched, record counts. See `concepts/write-operations`.

## Looks wrong but is fine

- One pending write instant at the head of the timeline while a job is running.
- A requested compaction or clustering plan that is a few commits old, when a separate job executes plans.
- A `rollback` after a job restart. The new run removed the failed attempt.
- Completed instants that are not in requested-time order when sorted by completion time. Writers and table services overlap.
- A short active timeline on an old table. The rest is archived.
- A `commit` on a merge-on-read table, or a `replacecommit` with no clustering configured (an overwrite or a partition delete).

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| A pending write instant that stays for hours with no job running | Writer died; nothing has rolled it back yet (no later write, or lazy policy and the cleaner not running) | `table-services/rollback-and-savepoints` |
| Requested compaction or clustering plans pile up | Scheduled in the writer, no executor, or the executor fails | `table-services/compaction`, `table-services/clustering` |
| Active timeline grows to thousands of instants | Archival off or blocked, often by the oldest pending instant or a lagging table service | `table-services/archival` |
| A rollback on almost every run | Writers fail repeatedly, or two writers without lock provider and lazy policy roll each other back | `writing/concurrency-control` |
| Incremental query fails for an old start time | The instants are archived or their files are cleaned | `concepts/query-types`, `table-services/cleaning` |
| Tool cannot find the timeline | Table version mismatch: version 6 keeps it under `.hoodie/`, versions 8 and 9 under `.hoodie/timeline/` | `changing/table-versions` |

## Related

`concepts/file-layout`, `concepts/table-types`, `concepts/write-operations`,
`table-services/overview`, `table-services/archival`,
`table-services/rollback-and-savepoints`, `writing/concurrency-control`.
