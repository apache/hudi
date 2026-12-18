---
topic: writing/write-path
answers:
  - What steps does a Spark upsert go through, and which step is my job stuck or failing in?
  - What are markers and heartbeats for?
  - What does a crashed write leave behind, and is the table still consistent?
applies_to: Hudi 1.x, table versions 8 and 9, Spark writers (Flink differs; see the note under "Where it applies")
sources:
  - website/docs/writing_data.md, markers.md, rollbacks.md @ asf-site ba7e6f79f7
  - BaseHoodieWriteClient.java, HoodieWriteConfig.java, HoodieHeartbeatClient.java, MarkerType.java, HoodieTableMetaClient.java, HoodieMetadataConfig.java @ master
  - hudi-rca workflow-catalog sections 1, 2, 3 and 9
used_by: [write-activity, commit-detail, write-performance-analysis, failure-classification, data-correctness-debugger]
last_verified: 2026-12-18, fact-checked against master (1.3.0-SNAPSHOT); items marked "to verify" are still open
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

# Write path

## Always true

- A write is visible to readers only when its completed instant file is on the timeline. That one file creation is the commit point.
- Every write moves through three states on the timeline: `requested`, `inflight`, completed.
- A marker is recorded before each data file is created. Markers are how a failed write's files are found later.
- The metadata table is updated before the data table's instant completes. A failure there fails the write.
- Cleaning, archival and inline compaction or clustering run after the commit. A failure in them does not undo the commit.

## What it is for

This topic gives the order of work inside one write, so that a slow stage, a
failure, or leftover files can be placed in a phase. It covers `upsert`; other
operations skip phases (see "Other operations").

## Where it applies

Spark DataFrame writes, Spark SQL DML, Structured Streaming and Hudi Streamer all
use this path. Flink uses a different pipeline (bucket assignment in a streaming
operator, commit on checkpoint) but the same timeline states, markers and
metadata table update; details for Flink are not covered here (to verify).

## Phases of an upsert

| # | Phase | Where | What happens | Main settings |
|---|---|---|---|---|
| 1 | Start | Driver | Failed earlier writes are rolled back (eager policy), then a `requested` instant is created | `hoodie.clean.failed.writes.policy` |
| 2 | Deduplicate | Executors, one shuffle | Records with the same key in the batch are merged into one | `hoodie.combine.before.upsert` (`true`) |
| 3 | Index lookup (tagging) | Executors | Each record is tagged with the file group that holds its key, or left untagged as an insert. Cost and shape depend on the index type | `hoodie.index.type` |
| 4 | Workload profile | Executors count, driver collects | Counts inserts and updates per partition and file group | |
| 5 | Partitioning | Driver | Assigns updates to their file groups and packs inserts into small existing files or new file groups | `hoodie.parquet.small.file.limit`, `hoodie.parquet.max.file.size` |
| 6 | Inflight | Driver | The instant moves to `inflight` with the workload profile | |
| 7 | Write files | Executors, one shuffle | One task per bucket of work. A marker is recorded, then the file is written | |
| 8 | Collect results | Driver | One write status per file comes back to the driver | `hoodie.write.status.storage.level` (`MEMORY_AND_DISK_SER`) |
| 9 | Commit, under the lock when one is configured | Driver | Conflict check against concurrent writers; marker reconciliation deletes files from retried or speculative tasks; metadata table update; completed instant file written | `hoodie.write.concurrency.mode`, `hoodie.finalize.write.parallelism` (`200`), `hoodie.metadata.enable` |
| 10 | Post-commit | Driver | Markers deleted, heartbeat stopped, then clean and archive, then inline compaction or clustering if configured | `hoodie.clean.automatic`, `hoodie.archive.automatic`, `hoodie.compact.inline`, `hoodie.clustering.inline` |

Phase 7 differs by table type:

| | Copy-on-write | Merge-on-read |
|---|---|---|
| Update | Reads the current base file, merges, writes a new base file for the file group | Appends a log block to the file group. No base file is read or rewritten |
| Insert | Written into a small base file (which is rewritten) or a new base file | Same as copy-on-write for most indexes. With an index that can locate records in log files (on Spark, the consistent-hashing bucket index; not the simple bucket index), inserts also go to log files |
| Completes as | `commit` | `deltacommit` |
| Exception | | An update to a small base file can take the copy-on-write merge path, when the index cannot index log files |

On Spark the metadata table write can be streamed alongside the data write instead of
running as a separate step before the commit (`hoodie.metadata.streaming.write.enabled`,
since 1.1.0; declared default `false`, effective default `true` on Spark and `false`
on Flink and Java; used only on table version 8 and later). Either way the metadata
table's own `deltacommit` lands before the data table's instant completes. See
`indexes/metadata-table`.

## Other operations

- `insert`: no index lookup; deduplication only if `hoodie.combine.before.insert` (`false`) is set; small-file packing still applies.
- `bulk_insert`: no index lookup, no workload profile, no small-file packing. Optional sort or repartition, then write. It cannot detect that a key already exists.
- `delete`: same path as upsert.
- See `concepts/write-operations`.

## Markers

- Purpose 1: at commit, files that have a marker but are not in the write results came from failed or duplicate task attempts and are deleted.
- Purpose 2: a later rollback of a failed write reads the markers to find the files to delete, without listing the table.
- Purpose 3: early conflict detection between concurrent writers, when enabled. See `writing/concurrency-control`.
- Kept under `.hoodie/.temp/<instant>`. Deleted after a successful commit.
- `hoodie.write.markers.type`: `TIMELINE_SERVER_BASED` (default on Spark; Flink and Java default to `DIRECT`) batches marker requests through the embedded timeline server on the driver into a few files; `DIRECT` creates one empty marker file per data file. On HDFS, or when the embedded timeline server is off, direct markers are used even if the other type is configured.

## Heartbeats

A writer under the `LAZY` failed-writes policy (the multi-writer setup) refreshes a
file under `.hoodie/.heartbeat/<instant>` every `hoodie.client.heartbeat.interval_in_ms`
(`60000`). Other processes treat a pending write as dead only after
`hoodie.client.heartbeat.tolerable.misses` (`10`) intervals without a refresh. A
single writer with the default `EAGER` policy does not write heartbeats. See
`table-services/rollback-and-savepoints`.

## What a crash leaves behind

| Crash point | On the timeline | On storage | Effect |
|---|---|---|---|
| After `requested`, before `inflight` | A `requested` instant | Nothing, or nothing useful | Rolled back by the next write (eager) or by a later clean (lazy) |
| While writing files | An `inflight` instant | Partial and complete data files, markers | Readers ignore the files. Rollback deletes them using the markers |
| During commit, after the metadata table update, before the completed file | An `inflight` instant on the data table; a completed `deltacommit` on the metadata table | All data files, markers | Not committed. Readers ignore it; the metadata table entry is ignored because the data instant is not complete. Rolled back like the case above |
| After the completed file, before post-commit | A completed instant | Markers and possibly a heartbeat file left over | Committed and durable. Leftover markers are harmless. Table services simply run on a later write |

In every case the table stays consistent for readers. What a crash costs is storage
until the rollback runs, and the rollback's time at the start of the next write.

## What working looks like

- For each write, three files on the timeline for one instant time: requested, inflight, and completed. On table version 8 and later the completed file name also carries the completion time.
- No folders under `.hoodie/.temp` other than for writes in progress.
- No pending `commit` or `deltacommit` instants other than for writes in progress.

## Looks wrong but is fine

- A stage whose task count matches no setting. Index lookup with the record-level index uses one task per index file group; the write stage uses one task per bucket of work.
- A merge-on-read upsert that rewrites base files. That is small-file handling.
- An upsert whose commit reports only inserts. All keys were new.
- A `rollback` instant at the start of a job that follows a failed one.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Most time or an out-of-memory error in index lookup | Index type against key shape; the bloom index with random keys compares every record to every file | `indexes/write-side` |
| Driver out of memory at the end of tagging or when collecting results | Very many file groups touched in one write | `lists/failure-patterns` |
| Executor out of memory in the write stage; `HoodieUpsertException: Error upserting bucketType ...` | Merge of a large file group; the message carries the bucket | `lists/failure-patterns` |
| Write fails with no data error near the end | Metadata table update failed, which fails the data commit | `indexes/metadata-table` |
| `HoodieWriteConflictException` at commit | Another writer changed the same file group | `writing/concurrency-control` |
| Commit succeeded but job failed | A post-commit table service failed | `table-services/overview` |
| Marker creation errors or timeouts | Timeline server unreachable from executors, or overloaded | `lists/failure-patterns` (marker creation failure) |
| Old folders under `.hoodie/.temp`, pending instants that never clear | Failed writes not being rolled back | `table-services/rollback-and-savepoints` |

## Related

`concepts/write-operations`, `concepts/timeline`, `indexes/write-side`, `writing/concurrency-control`, `table-services/rollback-and-savepoints`, `indexes/metadata-table`.
