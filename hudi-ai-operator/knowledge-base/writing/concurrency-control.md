---
topic: writing/concurrency-control
answers:
  - Do I need a lock provider, and which one?
  - Which settings do I need when two jobs write to the same table?
  - What does a write conflict look like, and is it a problem?
applies_to: Hudi 1.x, table versions 8 and 9. Defaults are from master (1.3.0-SNAPSHOT)
sources:
  - website/docs/concurrency_control.md, rollbacks.md @ asf-site ba7e6f79f7
  - HoodieWriteConfig.java, HoodieLockConfig.java, LockConfiguration.java, HoodieCleanConfig.java, StorageBasedLockConfig.java, WriteConcurrencyMode.java, the lock provider classes, SimpleConcurrentFileWritesConflictResolutionStrategy.java, HoodieStreamingSink.scala, HoodieStreamer.java @ master
  - hudi-architect decision-tables (Concurrency); hudi-rca failure-catalog HUDI-RCA-006
used_by: [config-review, failure-classification, table-service-execution, table-service-debugger, design-review, data-correctness-debugger, concurrency-check, concurrency-debugger, concurrency-design]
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

# Concurrency control

## Always true

- A writer is any process that commits to the table. A table service running as its own job (compaction, clustering, cleaning, indexing) is a writer.
- Two processes writing one table need a multi-writer mode and the same lock provider configuration in both. Hudi does not detect "two writers, no lock"; the result is silent damage, not an error.
- The concurrency mode is a writer setting, not a table property. It can be changed between runs, and every writer must be changed together.
- The lock is for the whole table and is held only for short critical sections (starting an instant, the commit, scheduling a table service), not for the duration of the job.
- Readers never take the lock. They read a consistent snapshot of completed instants.

## The models

| Model | `hoodie.write.concurrency.mode` | Lock provider | Failed-writes policy |
|---|---|---|---|
| Single writer, table services inline | `SINGLE_WRITER` (default) | None needed | `EAGER` (default) |
| Single writer, async table services in the same process | `SINGLE_WRITER` | In-process lock. Set automatically by the Structured Streaming sink and Hudi Streamer when the metadata table is on; set `InProcessLockProvider` yourself in other jobs | `EAGER` |
| Multiple writers, optimistic concurrency control (OCC) | `OPTIMISTIC_CONCURRENCY_CONTROL` | Required, a distributed one | `LAZY` |
| Multiple writers, non-blocking concurrency control (NBCC) | `NON_BLOCKING_CONCURRENCY_CONTROL` | Required, a distributed one | `LAZY` |

- `hoodie.write.lock.provider` has no default. With a multi-writer mode and no provider the write config builds without complaint (no check was found), and the write fails only when the lock manager tries to load the missing class (exact error: to verify).
- `hoodie.clean.failed.writes.policy` is set to `LAZY` by the write config builder whenever a multi-writer mode is set. Setting it explicitly as well is harmless and makes the dependency visible. Older name: `hoodie.cleaner.policy.failed.writes`.
- Under `EAGER` a starting writer rolls back every pending write it sees. That is why `EAGER` with two writers destroys the other writer's work in progress. See `table-services/rollback-and-savepoints`.
- The Structured Streaming sink and Hudi Streamer set `hoodie.auto.adjust.lock.configs` to `true` (code default `false`). With it, in `SINGLE_WRITER` mode with all services inline, a configured distributed lock provider is replaced by the in-process one with only a warning in the log. So a provider set without the mode does not protect against a second job.

## OCC

- Each writer writes its files without coordination. At commit, under the lock, it checks the instants that completed since it started. If one of them changed a file group this writer also changed, this writer fails.
- Conflict detection is per file group, not per partition and not per record. Two writers that touch different file groups both succeed, though they still take turns on the lock.
- Works on both table types and with any index.
- Guarantee, for keys that already exist in the table: two `upsert` writers that update the same key both write to the file group that holds it, so the second to commit fails on the conflict check and no duplicate is created.
- No guarantee for new keys. Two `upsert` writers can both look up a key that is not yet in the table, find nothing, and each place it in a different new file group of the same partition (with `SIMPLE`, `BLOOM` and the record-level index alike). The default conflict strategy (`SimpleConcurrentFileWritesConflictResolutionStrategy`) only intersects the partitions and file ids of the two writes, so both commits succeed and the key is duplicated. Avoid this by sending each key to one writer only, or by using the bucket index, where the key decides the file group.
- `insert` and `bulk_insert` from two writers can produce duplicate keys for the same reason and also for existing keys, because neither looks up the index.
- An ingestion writer can conflict with a table service running in another process, for example an update to a file group that a pending clustering plan is rewriting. See `table-services/clustering`.

## NBCC

- Present in 1.x. Writers append to the same file group without conflict; the reader and the compactor resolve the order from completion time. The lock is still needed for the timeline.
- Requires a merge-on-read table with the simple bucket index. The write config rejects anything else ("Non-blocking concurrency control requires the MOR table with simple bucket index or it has to be Metadata table").
- Clustering alongside NBCC writers is not supported; use OCC for that (from the website).
- The bucket count is fixed at table creation, so NBCC is in practice a decision made when the table is designed. Do not change table type or index only to get NBCC.

## Lock providers

Class names are under `org.apache.hudi.client.transaction.lock` unless shown.

| Provider | What it uses | Note |
|---|---|---|
| `InProcessLockProvider` | A lock inside one JVM | Only for one process. Gives no protection across jobs |
| `ZookeeperBasedLockProvider` | ZooKeeper | Needs `hoodie.write.lock.zookeeper.url`, `.port`, `.base_path`; `.lock_key` defaults to the table name |
| `ZookeeperBasedImplicitBasePathLockProvider` | ZooKeeper | Derives the lock path from the table base path and name |
| `org.apache.hudi.aws.transaction.lock.DynamoDBBasedLockProvider` | A DynamoDB table | Settings under `hoodie.write.lock.dynamodb.*`; partition key given explicitly |
| `org.apache.hudi.aws.transaction.lock.DynamoDBBasedImplicitPartitionKeyLockProvider` | A DynamoDB table | Derives the partition key from the table base path and name |
| `org.apache.hudi.hive.transaction.lock.HiveMetastoreBasedLockProvider` | Hive metastore locks (which use ZooKeeper) | Known for stale locks and `ALREADY_ACQUIRED` errors. Not a first choice |
| `StorageBasedLockProvider` | Conditional writes on a lock file under `.hoodie` | No extra service, but newer than the other providers. S3, GCS and Azure, with the matching cloud bundle. Settings `hoodie.write.lock.storage.validity.timeout.secs` (`300`), `.renew.interval.secs` (`30`), marked since 1.0.2 in code; confirm the user's release has it before recommending |
| `FileSystemBasedLockProvider` | A lock file created atomically | Only for storage with atomic create and delete. Lock file can need manual removal after a crash; `hoodie.write.lock.filesystem.expire` (`0`, never) |
| `NoopLockProvider` | Nothing | Takes no lock. Never for a production table |

On master (1.3.0) `InProcessLockProvider` and `NoopLockProvider` moved to
`org.apache.hudi.core.transaction.lock`; the old names still resolve.

Lock wait settings: `hoodie.write.lock.wait_time_ms` (`60000`),
`hoodie.write.lock.num_retries` (`15`), `hoodie.write.lock.wait_time_ms_between_retry`
(`1000`), `hoodie.write.lock.client.num_retries` (`50`),
`hoodie.write.lock.client.wait_time_ms_between_retry` (`5000`).

## What a conflict looks like

- `HoodieWriteConflictException` caused by `java.util.ConcurrentModificationException: Cannot resolve conflicts for overlapping writes`, raised at commit. On master the message names the two operations and says when a table service is the other party. The losing write is not committed; its files are rolled back later.
- This is the designed outcome when two writers touch the same file group. The fix is to retry the write: at the job level, or with `hoodie.write.num.retries.on.conflict.failures` (`0` by default).
- `HoodieLockException` ("Unable to acquire the lock" on master, "Unable to acquire lock, lock object ..." on earlier releases) means the lock itself could not be taken in time: a long holder, a stale lock, or the lock service unreachable.
- The same conflict exception with no lock provider configured, while a second writer exists, is not routine. It means the table is being written without protection. Always check the writer configuration before calling a conflict healthy.

## Early conflict detection

- `hoodie.write.concurrency.early.conflict.detection.enable` (`false`). OCC only; the write config rejects it in other modes.
- Uses markers to notice, while files are being written, that another live writer is writing the same file group, and fails then instead of at commit. Saves the compute of a write that would lose anyway.
- Marked experimental on the website.

## Looks wrong but is fine

- Occasional conflict exceptions on a table with intended concurrent writers and a lock provider, followed by a successful retry.
- Pending instants from another writer on the timeline. With `LAZY` they are left alone while their heartbeat is fresh.
- Incremental readers not seeing a completed commit while an earlier write is still pending (from the website; exact behaviour on table version 8, which orders by completion time: to verify).
- A warning that the lock provider was overridden to in-process, in a job that really is the only writer.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Conflicts on most commits | Writers overlap on the same file groups; or a table service job competes with ingestion | `lists/failure-patterns` (HUDI-RCA-006), `designing/by-workload` |
| Lock acquisition timeouts | Long commit sections, stale lock, lock service unreachable, or a long wait hiding a stuck holder | `lists/failure-patterns` (HUDI-RCA-006) |
| Lost or missing data, `FileAlreadyExistsException` on an instant file, no conflict errors | Two writers with no lock provider or with `SINGLE_WRITER` | same |
| One writer's in-progress files disappear | `EAGER` failed-writes policy with a second writer | `table-services/rollback-and-savepoints` |
| A separate compaction or clustering job corrupts or fails | It was not given the multi-writer mode and lock provider the ingestion job has | `table-services/compaction` |
| "To use early conflict detection, set ..." or "Non-blocking concurrency control requires ..." at startup | Mode and feature do not match | this topic |

## Choosing

- One job, services inline: change nothing.
- One job with async services inside it: `SINGLE_WRITER`; make sure the in-process lock is in effect.
- Any second process, including a standalone table service job: OCC, one distributed lock provider, identical lock settings in every process, and retries on conflict.
- Provider, if the platform already has a lock service that works for this storage: use that one.
- Provider on AWS otherwise: DynamoDB, with `DynamoDBBasedImplicitPartitionKeyLockProvider`. It has years of production use. If the user does not want a managed service, suggest `StorageBasedLockProvider` and say that it is new.
- Provider on GCS or Azure with no lock service: `StorageBasedLockProvider`, with the same note, or set up ZooKeeper if the user wants a provider with a longer record.
- NBCC only when the table is already merge-on-read with a simple bucket index and lock contention between ingestion writers is the measured problem.
- Prefer shorter lock waits to longer ones. A long wait turns a quick, retryable failure into what looks like a hang.

## Related

`writing/write-path`, `table-services/rollback-and-savepoints`, `table-services/overview`, `table-services/clustering`, `concepts/timeline`, `lists/failure-patterns`.
