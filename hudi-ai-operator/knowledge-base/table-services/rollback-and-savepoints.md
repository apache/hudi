---
topic: table-services/rollback-and-savepoints
answers:
  - What happens to a write that failed part way, and who cleans it up?
  - What does a savepoint protect, and what does it cost?
  - How do I take the table back to an earlier commit, and what does that destroy?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/rollbacks.md, disaster_recovery.md, markers.md, procedures.md @ asf-site ba7e6f79f7
  - HoodieWriteConfig.java, HoodieCleanConfig.java, BaseHoodieWriteClient.java, BaseHoodieTableServiceClient.java, CleanerUtils.java, HoodieHeartbeatClient.java, BaseRollbackActionExecutor.java, BaseRollbackPlanActionExecutor.java, SavepointActionExecutor.java, the procedures folder @ master
  - hudi-rca workflow-catalog section 10; failure-catalog 020, 021, 025, 027
used_by: [table-service-activity, table-service-check, table-service-debugger, table-service-execution, data-correctness-debugger, storage-footprint, recovery-activity, rollback-execution, savepoint-restore]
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

# Rollback, savepoint and restore

## Always true

- Readers only see completed instants. Files written by a failed write are never read, whether or not they have been rolled back yet.
- A rollback removes the files of one instant and then removes that instant from the timeline. It leaves a `rollback` instant behind as the record.
- A savepoint copies no data. It is a `savepoint` instant that names the files of one completed commit so that the cleaner keeps them.
- A restore rolls back every instant later than the target, newest first, and records a `restore` instant. It cannot be undone.
- A savepointed commit cannot be rolled back until the savepoint is deleted.

## What each is for

| Operation | Purpose | Timeline action | Started by |
|---|---|---|---|
| Rollback of a failed write | Delete the partial files and the pending instant of a write that did not complete | `rollback` | Hudi, automatically |
| Savepoint | Pin one commit so it can be restored to later | `savepoint` | The user |
| Restore | Take the table back to a savepoint or an earlier instant | `restore` (made of rollbacks) | The user |

## When a failed write is rolled back

The setting is `hoodie.clean.failed.writes.policy`.

| Policy | When the rollback happens | Used with |
|---|---|---|
| `EAGER` (default) | At the start of the next write. Every pending write on the timeline (compaction and clustering excluded) is treated as failed and rolled back | Single writer |
| `LAZY` | When the cleaner runs. Only pending writes whose heartbeat has expired are rolled back | Multiple writers. Set automatically when `hoodie.write.concurrency.mode` is a multi-writer mode |
| `NEVER` | Never | Special cases only |

- With `LAZY`, each write keeps a heartbeat file under `.hoodie/.heartbeat/<instant>` fresh. Heartbeats are only started under `LAZY`.
- A heartbeat is expired when it is older than `hoodie.client.heartbeat.interval_in_ms` (`60000`) times `hoodie.client.heartbeat.tolerable.misses` (`10`), so 10 minutes by default. A missing heartbeat file counts as expired.
- A writer whose own heartbeat has expired aborts at commit time instead of committing on top of files that another process may already be rolling back.
- With `LAZY`, failed writes stay on storage until a clean runs. `hoodie.prewrite.cleaner.policy` (`NONE` by default, since 1.2.0; `CLEAN`, `ROLLBACK_FAILED_WRITES`) forces that step before each write, for a writer that keeps failing before it reaches a clean.
- A failed compaction or clustering is not rolled back by these policies in the default setup. A pending compaction is re-executed from its plan. See `table-services/compaction` and `table-services/clustering`.

## How a rollback finds the files

| Strategy | Used when | Cost |
|---|---|---|
| Marker based | `hoodie.rollback.using.markers` is `true` (default) and the instant is not completed | Proportional to the files the failed write created |
| Listing based | The instant is completed (restore, rollback of a commit), or markers are turned off. The `rollback_to_instant` and `restore_to_instant` procedures turn markers off themselves | Lists every partition of the table, capped at `hoodie.rollback.parallelism` (`100`) |

Markers are written under `.hoodie/.temp/<instant>` before each data file is created
and are deleted after the commit completes. See `writing/write-path`.

## Savepoint

- Can only be taken on a completed commit whose files the cleaner has not yet removed. Otherwise it fails with "Could not savepoint commit ... as this is beyond the lookup window".
- Effect on cleaning: the files named by the savepoint are never cleaned. Storage for those file versions is held for as long as the savepoint exists.
- Effect on archival: by default archival stops at the oldest savepoint, so the active timeline grows until the savepoint is deleted. `hoodie.archive.beyond.savepoint` (`false`) lifts this, but restore to a savepoint is then refused. See `table-services/archival`.
- Savepoints are created and deleted only by hand. Nothing expires them.

## Restore

- Deletes all data files and timeline instants later than the target. Data written after the target is lost.
- Needs every writer and table service job stopped first. A new write refuses to start while a restore is pending ("Found pending restore in active timeline"). Queries that are running can fail because the files they read are deleted.
- Restore to a savepoint requires that savepoint to exist. Restore to an arbitrary instant needs no savepoint, but only instants on the active timeline are rolled back, so the target should still be on it. Without a savepoint nothing stops the cleaner from having removed file versions that instant needs, and the restore plan does not check for this, so a savepoint is the dependable recovery point.
- The metadata table is deleted before the restore when the target is at or before the metadata table's oldest compaction, or older than its timeline. The restore itself does not rebuild it; the next write with the metadata table enabled does (to verify), which is slow on a large table.
- A restore that failed part way leaves a pending `restore` instant. Run the restore again with the same target; it reuses the pending instant. Writes stay blocked until it completes.

## Spark SQL procedures

| Procedure | Does | Destructive |
|---|---|---|
| `show_rollbacks`, `show_rollback_detail` | List rollbacks and the files each removed | No |
| `show_savepoints` | List savepoints | No |
| `create_savepoint(table, commit_time)` | Take a savepoint | No (holds storage and blocks archival) |
| `delete_savepoint(table, instant_time)` | Remove a savepoint. The data stays until the cleaner reaches it | No, but the recovery point is gone |
| `rollback_to_instant(table, instant_time)` | Roll back one instant. For a completed commit it must be the latest; otherwise it fails with "Found commits after time :..., please rollback greater commits first" | Yes |
| `rollback_to_savepoint(table, instant_time)` | Restore the table to a savepoint | Yes |
| `restore_to_instant(table, instant_time)` | Restore the table to any instant on the active timeline, with an optional audit of the deleted files | Yes |
| `run_rollback_inflight_tableservice(table, pending_instant)` | Roll back an inflight compaction or clustering. The plan stays as a requested instant unless `delete_request_instant_file => true`. A plan that is only requested fails with "there is no pending instant" | Yes, for that plan's work |

The Hudi CLI has matching commands: `savepoints show`, `savepoint create`, `savepoint delete`, `savepoint rollback`, `commit rollback`, `show rollbacks`, `show rollback`, `show restores`, `show restore`.

## What working looks like

- Occasional `rollback` instants, each soon after a failed job. None on a table whose writes do not fail.
- No pending `rollback` or `restore` instants.
- Savepoints that someone can explain, and few of them.

## Looks wrong but is fine

- A `rollback` instant at the start of a job. The previous run died and the eager policy cleaned up.
- With multiple writers, a pending instant that sits for several minutes after its writer died. The lazy policy waits for the heartbeat to expire and for a clean to run.
- Pending instants from another live writer. Under `LAZY` they are left alone.
- Storage not dropping after `delete_savepoint`. The cleaner removes the files on a later run.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Rollback runs far longer than the write it undoes; a stage of exactly 100 tasks named "Creating Listing Rollback Plan" | Listing-based rollback on a table with many partitions | `lists/failure-patterns` (rollback wedge) |
| Every write fails in rollback at startup | A rollback that cannot complete blocks all later writes; look at the frame below `rollbackFailedWrites` | `lists/failure-patterns` (rollback failure wedging the writer) |
| A live writer's files are rolled back by another writer | Two writers with the `EAGER` policy, or no multi-writer mode set | `writing/concurrency-control` |
| Failed writes pile up on storage | `LAZY` policy and cleaning not running, or policy `NEVER` | `table-services/cleaning` |
| Active timeline and storage keep growing | A forgotten savepoint | `table-services/archival` |
| `FileID ... does not exist` after a rollback | Files left behind or referenced by an incomplete rollback | `lists/failure-patterns` (dangling files) |
| Savepoint fails with "beyond the lookup window" | The commit's files were already cleaned | `table-services/cleaning` |

## Choosing

- Leave rollback of failed writes automatic. Do not delete pending instant files or marker folders by hand.
- Take a savepoint before a risky change (upgrade, backfill, schema change) and delete it once the change is accepted.
- To undo the latest bad commit only: `rollback_to_instant`. To undo several: restore. Both are destructive; stop all writers first and confirm with the user.
- If a consumer only needs to read old data, use time travel instead of restore. See `concepts/query-types`.

## Related

`writing/write-path`, `writing/concurrency-control`, `table-services/cleaning`, `table-services/archival`, `concepts/timeline`, `lists/failure-patterns`.
