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

# concurrency-design

Use to choose the concurrency mode, the lock provider and where table services run. Follow the
[shared rules](README.md). Needs `writers`. The table type and the index must be settled first if
there is more than one writer. Load `writing/concurrency-control`.

## Count the writers

A writer is any **process** that commits to the table. Count each of these from `writers`:

- every ingestion job, including backfills and delete jobs that run rarely
- every table service that runs as its own job, such as a separate compaction job

Services that run inside an ingestion job do not count. If the user is unsure, design for more
than one writer and record that as an assumption. A missing lock causes silent damage, not an error.

## Decide where table services run

| Writer | Default | Suggest |
| --- | --- | --- |
| Hudi Streamer with `--continuous`, Structured Streaming | Compaction runs in the same job, in the background | Keep it |
| Spark batch job | Services run inside the job after a commit | Keep it, unless commit time is too tight |

A separate job adds a second writer and needs a lock. Suggest one only when the ingestion job
cannot absorb the work, and say what it costs.

If a rare job only sends corrections, ask whether it could send them through the same source as the
main job. That leaves one writer and needs no lock.

## Choose the mode

| Writers | Mode |
| --- | --- |
| One process | `SINGLE_WRITER`. This is the default, so leave it out of the bundle |
| More than one process | `OPTIMISTIC_CONCURRENCY_CONTROL` |
| More than one ingestion job, on a merge-on-read table that already has a simple bucket index | `NON_BLOCKING_CONCURRENCY_CONTROL` is an option. It rules out clustering |

Never change the table type or index just to allow non-blocking mode. The mode can be changed
later. The bucket count cannot.

A single process that runs table services in the background still needs an in-process lock. Hudi
Streamer and Structured Streaming set it themselves. For a custom application that does this, set
`hoodie.write.lock.provider` to
`org.apache.hudi.client.transaction.lock.InProcessLockProvider`.

## Choose the lock provider

Skip this for one process. First ask **what the platform already uses for locks**, and use that if
it works for this storage. On AWS with no lock service yet, ask **whether a managed service
(DynamoDB) is acceptable**. Then choose:

| Situation | Provider | Settings to ask for |
| --- | --- | --- |
| AWS, and a managed service is acceptable | `org.apache.hudi.aws.transaction.lock.DynamoDBBasedImplicitPartitionKeyLockProvider` | `hoodie.write.lock.dynamodb.table`, `hoodie.write.lock.dynamodb.region`. Needs `hudi-aws-bundle` in every job |
| ZooKeeper is available | `org.apache.hudi.client.transaction.lock.ZookeeperBasedImplicitBasePathLockProvider` | `hoodie.write.lock.zookeeper.url`, `hoodie.write.lock.zookeeper.port` |
| AWS without a managed service, or GCS or Azure with no lock service | `org.apache.hudi.client.transaction.lock.StorageBasedLockProvider`, from 1.0.2 | None. Needs the cloud bundle |

- Say how mature each one is. DynamoDB has years of production use, so recommend it to a team that
  wants a proven provider. The storage-based provider needs no extra service, but it is new.
- Never use `FileSystemBasedLockProvider` on cloud storage or `InProcessLockProvider` across jobs.
- The first two derive the lock from the table path, so every job must use the same path.

Check the default and the first release of each setting you add:

```sh
python3 "$config_dir/scripts/config_lookup.py" --engine spark --key "$key"
```

Compare `hudiVersion` in the result with the user's release. `UNKNOWN_KEY` means that the setting
is not in that catalog, so do not add it without other evidence.

## Warn about duplicates

Optimistic mode detects two writers that change the same file group. It does **not** stop two
writers from both inserting the same new key. Ask whether two jobs can receive the same new record.
If they can, send each key to one job only, or consider a bucket index, where the key decides the
file group. `insert` and `bulk_insert` never check for existing keys.

## Keep streaming positions apart

Hudi stores how far a streaming job has read in the commits of the table.

- **Several Structured Streaming jobs:** give each its own
  `hoodie.datasource.write.streaming.checkpoint.identifier`. With the shared default, one job skips
  batches that it takes for its own and their data is lost without an error. A job that restarts with a
  new checkpoint location needs a new identifier too.
- **Several Hudi Streamer jobs:** do not suggest this. A job resumes from the latest position in the
  table, which may belong to the other job. Prefer one job, or leave the design open for review.
- **One Hudi Streamer job and a Spark job:** this is safe. When the Streamer resumes, it passes over
  commits that carry no position.

## Return

For more than one process add these to the writer group in `design.json`:

```json
{"bundle": {"writer": {
  "hoodie.write.concurrency.mode": "OPTIMISTIC_CONCURRENCY_CONTROL",
  "hoodie.clean.failed.writes.policy": "LAZY",
  "hoodie.write.lock.provider": "org.apache.hudi.aws.transaction.lock.DynamoDBBasedImplicitPartitionKeyLockProvider",
  "hoodie.write.lock.dynamodb.table": "hudi_locks",
  "hoodie.write.lock.dynamodb.region": "us-east-1"}}}
```

- List every writer, and state in `operations` that **each one needs these same settings**, and
  that they must change together. Only the streaming identifier must differ.
- With a record-level index on Hudi 1.2.0 or later, also set `hoodie.metadata.auto.delete.partitions`
  to `false`. Otherwise a job that lacks the index settings can delete the index.
- Add to `risks` that a losing writer fails with a write conflict and the job must retry.
  `hoodie.write.num.retries.on.conflict.failures` does this for Spark DataFrame writes only. Hudi
  Streamer ignores it, so something must restart that job.
- Leave `hoodie.write.lock.conflict.resolution.strategy` out. Hudi chooses it from the index type.
- For one process, say that no lock service is needed and that adding a second job later means
  changing the settings of the first job too.
