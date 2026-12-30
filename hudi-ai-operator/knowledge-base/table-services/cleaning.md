---
topic: table-services/cleaning
answers:
  - What does cleaning do and why does storage not shrink without it?
  - How is cleaning turned on, and how much history does it keep by default?
  - How does cleaning limit time travel and incremental queries?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/cleaning.md @ asf-site ba7e6f79f7
  - HoodieCleanConfig.java, FlinkOptions.java, FlinkWriteClients.java, HoodieWriteConfig.java, ArchivalUtils.java @ master
used_by: [table-service-activity, table-service-check, storage-footprint, storage-cost-analysis, table-service-debugger, table-service-tuning, table-service-execution]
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

# Cleaning

## Always true

- Every update writes a new file version. Old versions stay on storage until the cleaner deletes them.
- Cleaning is the only service that reclaims storage. Compaction, clustering and overwrites leave the replaced files for the cleaner.
- What the cleaner keeps is exactly how far back time travel and incremental queries can read.
- Files protected by a savepoint are never cleaned.

## What it is for

Hudi keeps older versions of files so that running queries, incremental readers and
time travel keep working. The cleaner removes versions older than the retention the
user chose. It applies to both table types.

## How it is turned on

| Writer | Default | Settings |
|---|---|---|
| Spark (batch, Structured Streaming, Hudi Streamer) | On. Runs inline after each commit | `hoodie.clean.automatic` (`true`), `hoodie.clean.async.enabled` (`false`), `hoodie.clean.trigger.max.commits` (`1`) |
| Flink | On. Runs async in the pipeline | `clean.async.enabled` (`true`), `clean.policy` (`KEEP_LATEST_COMMITS`) |
| Separate job | Runs only when run | Spark SQL procedure `run_clean`; the `HoodieCleaner` utility |

## How much it keeps

| Policy (`hoodie.clean.policy`) | Keeps | Setting and default |
|---|---|---|
| `KEEP_LATEST_COMMITS` (default) | File versions needed by the last N commits | `hoodie.clean.commits.retained` = `10` (Flink: `clean.retain_commits` = `30`) |
| `KEEP_LATEST_BY_HOURS` | File versions needed by the last N hours | `hoodie.clean.hours.retained` = `24` (Flink: `clean.retain_hours` = `24`) |
| `KEEP_LATEST_FILE_VERSIONS` | The last N versions of each file | `hoodie.clean.fileversions.retained` = `3` (Flink: `clean.retain_file_versions` = `5`) |

When `hoodie.clean.policy` is not set and exactly one of the three retention
settings is, the policy is inferred from that setting.

Retention counted in commits means very different amounts of time for a job that
commits every minute and one that commits daily. Retention by hours is easier to
reason about when readers have a time requirement.

Related setting: `hoodie.clean.failed.writes.policy` (`EAGER` by default) decides
when the leftovers of failed writes are rolled back. With more than one writer it
must be `LAZY`, so that one writer does not roll back another's in-flight write.
It is set to `LAZY` automatically when `hoodie.write.concurrency.mode` is a
multi-writer mode; an explicit `EAGER` with such a mode fails the config check.

## What working looks like

- `clean` instants on the timeline at about the write cadence, once the table is older than the retention.
- Storage that levels off for a table with steady updates.
- File versions per file group close to the retention.

## Looks wrong but is fine

- No clean instants on a young table. Nothing is old enough yet.
- A clean that deletes nothing, on an append-only table or between updates.
- Storage larger than the live data. The difference is the retained versions.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Storage grows without bound | Cleaning off or failing; or a savepoint holding files; or retention far larger than intended | `operating/storage-retention` |
| Incremental query or time travel fails with missing files | The reader fell further behind than the retention | `concepts/query-types` |
| Long-running query fails mid-way on a missing file | Retention shorter than the longest query | this topic |
| Warning "Increase hoodie.keep.min.commits=... to be greater than hoodie.clean.commits.retained=..." | Archival is set to keep fewer commits than the cleaner retains. The write does not fail; the archiver raises its limits by itself | `table-services/archival` |

## Choosing

- Set retention from the slowest reader: longer than the longest query and the largest lag of any incremental consumer.
- Raise it for time travel needs; lower it when storage cost matters and readers are fast.
- If cleaning slows writes, run it async or in a separate job before reducing how often it runs.

## Related

`table-services/overview`, `table-services/archival`, `table-services/rollback-and-savepoints`, `operating/storage-retention`.
