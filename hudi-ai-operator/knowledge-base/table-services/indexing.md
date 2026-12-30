---
topic: table-services/indexing
answers:
  - How do I add an index to an existing table without stopping writes?
  - What does an indexing instant on the timeline mean?
  - What does the indexer need in order to run?
  - Why did index creation fail or abort?
applies_to: Hudi 1.x, table versions 8 and 9. The indexing action exists since 0.11.0; secondary and expression indexes since 1.0.0.
sources:
  - website/docs/metadata_indexing.md, sql_ddl.md @ asf-site ba7e6f79f7
  - HoodieIndexer.java, ScheduleIndexActionExecutor.java, RunIndexActionExecutor.java, AbstractIndexingCatchupTask.java, HoodieSparkIndexClient.java, IndexCommands.scala, HoodieFlinkCopyOnWriteTable.java, HoodieBackedTableMetadataWriter.java, HoodieMetadataConfig.java, HoodieTimeline.java, HoodieTableConfig.java, HoodieProcedures.scala @ master
  - hudi-mdt-health checks; hudi-architect decision-tables (Index)
used_by: [table-service-activity, table-service-check, table-service-debugger, table-service-execution, index-check]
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

# Indexing (building an index on an existing table)

## Always true

- Indexing builds one partition of the metadata table (`indexes/metadata-table`)
  from the data already in the table. It does not rewrite or change data files.
- It is a timeline action named `indexing` on the data table's timeline.
- It needs a multi-writer concurrency mode and a lock provider, even if only one
  ingestion writer exists, because the indexer is a second writer.
- An index is usable only after its `indexing` instant completes and the partition
  is listed in `hoodie.table.metadata.partitions`.
- The `files` partition must exist first. Indexing does not create the metadata
  table itself.

## What it is for

Turning an index on in a writer's configuration makes that writer build the index
inline, before its next write, over the whole table. On a large table that blocks
ingestion for as long as the build takes. Indexing as a separate action builds the
index in another process while writers keep committing, then catches up on the
commits that landed during the build.

It applies to every optional metadata partition: `column_stats`, `partition_stats`,
`bloom_filters`, `record_index`, secondary indexes and expression indexes.

## Two steps

1. **Schedule:** takes the lock, picks the last instant of the contiguous completed
   write timeline as the base instant, and writes an index plan. On the timeline
   this is an `indexing` instant in `requested` state.
2. **Execute:** the instant goes `inflight` and the partition is added to
   `hoodie.table.metadata.partitions.inflight`. The indexer builds the partition up to
   the base instant, then runs a catch-up task that waits for the writers that
   committed after the base instant to have their changes in the new partition.
   When caught up, under the lock, it moves the partition to
   `hoodie.table.metadata.partitions` and completes the `indexing` instant.

The two steps can run in one process or separately. A requested plan that is never
executed stays pending.

## How it is run

| Way | What it does | Notes |
|---|---|---|
| `HoodieIndexer` utility (`org.apache.hudi.utilities.HoodieIndexer`, hudi-utilities bundle, Spark) | `--mode schedule`, `execute`, `scheduleAndExecute` or `dropindex`; `--index-types` such as `COLUMN_STATS`, `BLOOM_FILTERS`, `RECORD_INDEX` | Required arguments: `--base-path`, `--table-name`, `--index-types`, `--parallelism`, `--spark-memory`. Settings go in `--props` or `--hoodie-conf`. One index type per schedule. `execute` without `--instant-time` runs the earliest pending indexing instant |
| Spark SQL `CREATE INDEX` | Schedules and executes an `indexing` instant in the SQL session, and returns when the index is built | Record index (`CREATE INDEX record_index ON t (key)`), secondary index (`CREATE INDEX idx ON t (col)`), expression index (`... USING column_stats(col) OPTIONS(expr='...')` or `USING bloom_filters(...)`). On failure the index is dropped |
| Spark SQL procedures | None schedules or runs indexing | Procedures only inspect, create or delete the metadata table: `show_metadata_table_partitions`, `create_metadata_table`, `init_metadata_table`, `delete_metadata_table` |
| Writer, inline | Not this service: with `hoodie.metadata.index.async=false` (default) the writer builds a newly enabled partition itself | See `indexes/metadata-table` |
| Flink | Not supported | Scheduling or running indexing on a Flink table throws "Metadata indexing is not supported for a Flink table yet." Use the Spark utility |

Sample indexer properties (from the class documentation):

```
hoodie.metadata.index.async=true
hoodie.metadata.index.column.stats.enable=true
hoodie.write.concurrency.mode=optimistic_concurrency_control
hoodie.write.lock.provider=<lock provider class>
```

## Requirements

| Requirement | Detail |
|---|---|
| Concurrency mode | `hoodie.write.concurrency.mode` must be `OPTIMISTIC_CONCURRENCY_CONTROL` or `NON_BLOCKING_CONCURRENCY_CONTROL`. Otherwise schedule and execute fail with "Need to set hoodie.write.concurrency.mode as ... and configure lock provider class" |
| Lock provider | `hoodie.write.lock.provider` set to the same provider on the indexer and on every writer. See `writing/concurrency-control` |
| Metadata table | Enabled and initialized. `hoodie.metadata.enable=true` must be stated in the indexer's own properties (it is read without a default). Otherwise: "Metadata table is not yet initialized. Initialize FILES partition before any other partition" |
| Index enabled in the indexer's settings | The enable flag for the index being built, for example `hoodie.metadata.index.column.stats.enable=true` |
| `hoodie.metadata.index.async=true` on the ingestion writers | So that a writer does not start its own inline build of the same partition |
| Same index enabled on every ingestion writer | A writer with the index disabled treats the partition as unwanted and deletes it (`hoodie.metadata.auto.delete.partitions`, default `true`, since 1.2.0; before that always) |
| `CREATE INDEX` session | The command sets optimistic concurrency control itself when the metadata table exists, so the session must have `hoodie.write.lock.provider` set. The error text suggests `InProcessLockProvider` when there is no other writer |
| Catch-up timeout | `hoodie.metadata.index.check.timeout.seconds` (default `900`). If writers that started before the build do not finish within it, the indexer aborts |

## What working looks like

- On the data timeline: `<instant>.indexing.requested`, then
  `<instant>.indexing.inflight`, then a completed `indexing` instant. Ingestion
  commits continue in between.
- Indexer log lines: `Starting Index Building with base instant: ...`,
  `Total remaining instants to index: N`, `Starting index catchup task`, and from
  the utility `Indexing complete for partitions: [...]`.
- After completion: the partition folder exists under `.hoodie/metadata`, the
  partition is in `hoodie.table.metadata.partitions` and no longer in
  `hoodie.table.metadata.partitions.inflight`.
- Later commits by the writers update the new partition.

## Looks wrong but is fine

- `HoodieIndexer --mode schedule` returns without writing an instant and logs
  `Following indexes already built`. The index exists.
- An `indexing` instant that stays inflight while a long ingestion commit that
  started before it is still running. The indexer is waiting to catch up.
- An index partition on storage that queries do not use yet. It is still listed as
  inflight.
- No `indexing` instants on a table whose indexes were all built inline by the
  writer. Inline builds do not use this action.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| "Need to set hoodie.write.concurrency.mode ... and configure lock provider class" | Indexer run with single-writer settings | Requirements; `writing/concurrency-control` |
| `CREATE INDEX` fails: "Failed to create write client while performing index operation", caused by "To create index asynchronously, multi-writer configurations need to be enabled ..." | No lock provider set in the SQL session | Requirements |
| "Index catchup failed. Current indexed instant = ... Aborting!" | A writer in flight did not complete within the catch-up timeout. It surfaces as the cause of "Failed to index partition [...]". No clean-up runs on this path (only an I/O error triggers the abort that removes the partition and the inflight instant), so the partition stays marked inflight: drop it with `--mode dropindex`, then schedule and run again with a longer timeout | this topic |
| "There is no scheduled indexing in the table." | `execute` mode with nothing scheduled | Run `schedule` first or use `scheduleAndExecute` |
| "Currently, only one index type can be scheduled at a time." | Several types in `--index-types` | Run once per type |
| "Following partitions already exist or inflight" | A previous attempt left the partition marked inflight, or the index exists | Drop it (`--mode dropindex`) and run again |
| Index built, then gone after the next ingestion commit | The writer does not have the index enabled and deleted the partition | `indexes/metadata-table` |
| Ingestion stalls right after the index is enabled on the writer | `hoodie.metadata.index.async` left `false`, so the writer builds inline | `indexes/metadata-table` |
| Writers or the indexer fail with write conflicts | Two writers without a shared lock provider, or overlapping work | `writing/concurrency-control` |
| Requested `indexing` instant never completes | Scheduled and never executed, or the executor fails each time | `table-services/overview` |

A pending `indexing` instant left behind by a dead indexer: no automatic clean-up
was found. `dropindex` clears the partition and its table-config state; whether
anything removes the instant file itself is to verify.

## Choosing

- Small table, or a pause in ingestion is acceptable: enable the index on the
  writer and let the next write build it inline. No lock provider is needed for a
  single writer.
- Large table with continuous ingestion: set `hoodie.metadata.index.async=true` and
  the index flag on the writers first, then run `HoodieIndexer`.
- Secondary or expression index: use `CREATE INDEX`. Writer settings `hoodie.metadata.index.secondary.column` and `hoodie.metadata.index.expression.column` exist since 1.0.1 (how a writer or the indexer uses them: to verify).
- A record-level index: decide the file group counts before building, because they
  cannot be changed afterwards (`indexes/metadata-table`).
- Build one index at a time.

## Related

`indexes/metadata-table`, `indexes/read-side`, `indexes/write-side`,
`table-services/overview`, `writing/concurrency-control`, `concepts/timeline`.
