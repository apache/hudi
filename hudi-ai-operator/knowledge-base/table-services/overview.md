---
topic: table-services/overview
answers:
  - Which table services does Hudi have and what is each for?
  - Which ones run by default with my writer?
  - "How can a table service be run: in the writer, or separately?"
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/compaction.md, clustering.md, cleaning.md, timeline.md, metadata_indexing.md @ asf-site ba7e6f79f7
  - HoodieCompactionConfig.java, HoodieClusteringConfig.java, HoodieCleanConfig.java, HoodieArchivalConfig.java, HoodieWriteConfig.java, HoodieSparkSqlWriter.scala, DataSourceUtils.java, HoodieStreamer.java, StreamSync.java, FlinkOptions.java, FlinkWriteClients.java, TimelineArchiverV2.java @ master
used_by: [table-service-activity, table-service-check, table-service-debugger, table-service-tuning, table-service-execution, pending-actions]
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

# Table services: overview

## Always true

- Table services do not change what the table contains. They change how it is stored, how long history is kept, or how fast it is read.
- Each service is an action on the timeline with its own instants, so its history can be read like the history of writes.
- A service that runs in a separate process from the writer is a second writer. It needs a lock provider.
- The metadata table has its own compaction, cleaning and archival. They are managed automatically and are not configured like the data table's.

## The services

| Service | Purpose | Applies to | Timeline action | Topic |
|---|---|---|---|---|
| Compaction | Merge log files into base files so reads stay fast | Merge-on-read | `compaction`, completes as `commit` | `table-services/compaction` |
| Clustering | Rewrite files into better sizes and sort order so queries skip more | Both table types | `clustering`, completes as `replacecommit` | `table-services/clustering` |
| Cleaning | Delete file versions that no reader needs, to reclaim storage | Both | `clean` | `table-services/cleaning` |
| Archival | Move old instants out of the active timeline so it stays short | Both | none of its own; writes to the archived timeline | `table-services/archival` |
| Indexing | Build an index on an existing table without stopping writes | Both | `indexing` | `table-services/indexing` |
| Log compaction | Merge log files into fewer log files without writing a base file | Merge-on-read, optional | `logcompaction`, completes as `deltacommit` | `table-services/compaction` |

Rolling back a failed write is not a scheduled service, but it is part of the same
housekeeping. See `table-services/rollback-and-savepoints`.

## How a service can be run

| Mode | Meaning | Trade-off |
|---|---|---|
| Inline | The write job runs the service after its commit | Simplest; the write takes longer when the service runs |
| Async, same process | The write job schedules it and a background thread executes it | Writes are not delayed; the service shares the job's resources |
| Separate job | Another job schedules and executes, or only executes what the writer scheduled | Isolated resources; needs a lock provider and something to run it |

Most services have two steps, schedule (write a plan) and execute (carry it out).
The steps can be in different processes.

## What runs by default

| Service | Spark batch | Spark Structured Streaming | Flink |
|---|---|---|---|
| Compaction (merge-on-read) | Inline, every 5 delta commits | Async in the same job, every 5 delta commits | Async in the pipeline, every 5 delta commits |
| Clustering | Off | Off | Off |
| Cleaning | Inline after each commit, keeps the last 10 commits | Same | Async, keeps the last 30 commits |
| Archival | Inline, keeps 20 to 30 commits active | Same | Keeps 40 to 50 commits active |
| Indexing | Only when asked | Only when asked | Not supported |

Hudi Streamer compacts a merge-on-read table inline in run-once mode and on a
background thread in continuous mode (`--disable-compaction` turns both off). Its
clustering, cleaning and archival defaults are the Spark batch column: it sets none
of them itself.

## How they depend on each other

- Cleaning removes the old file groups that clustering and overwrites replaced, and the old base files that compaction superseded. Storage is reclaimed only after cleaning.
- Archival should keep more commits than the cleaner retains: `hoodie.keep.min.commits` greater than `hoodie.clean.commits.retained`. This is not enforced. The writer logs a warning and the archiver raises its own limits to stay behind the cleaner.
- A savepoint stops cleaning of the files it protects, and by default stops archival from passing it.
- A file group in a pending compaction or clustering plan is held for that plan.

## Looks wrong but is fine

- No compaction on a copy-on-write table, and no clustering anywhere unless it was turned on.
- A clean or an archival run that removes nothing.
- A service taking longer than a write. Compaction and clustering rewrite files; a write may only append.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| A service never runs | The writer mode does not schedule it and no separate job exists | the service's topic |
| Plans pile up as pending | Scheduled in the writer, nothing executes them | `lists/failure-patterns` (table service backlog) |
| Storage keeps growing | Cleaning behind, or a savepoint holding files | `table-services/cleaning` |
| Timeline operations slow, many instants | Archival behind or blocked | `table-services/archival` |
| Failures only when a service overlaps a write | No lock provider with more than one process | `writing/concurrency-control` |

## Related

`concepts/timeline`, `concepts/table-types`, `writing/concurrency-control`, `operating/health-signals`.
