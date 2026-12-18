---
topic: table-services/compaction
answers:
  - What is compaction and which tables need it?
  - How is compaction turned on for my writer, and what is the default?
  - How do I tell whether compaction is running and keeping up?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/compaction.md @ asf-site ba7e6f79f7
  - HoodieCompactionConfig.java, HoodieWriteConfig.java, HoodieSparkSqlWriter.scala, DataSourceUtils.java, DataSourceOptions.scala, HoodieStreamingSink.scala, FlinkOptions.java, OptionsResolver.java, HoodieStreamer.java, StreamSync.java, RunCompactionProcedure.scala, ScheduleCompactionActionExecutor.java @ master
used_by: [table-service-activity, table-service-check, table-service-debugger, table-service-tuning, table-service-execution, layout-tuning]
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

# Compaction

## Always true

- Compaction applies to merge-on-read tables only. A copy-on-write table has no log files and never compacts.
- It has two steps, schedule and execute. A scheduled plan that never executes stays pending and blocks archival.
- A Spark batch write to a merge-on-read table compacts inline by default, although `hoodie.compact.inline` reads `false`.
- A compaction job that runs outside the writing job needs a lock provider on both.

## What it is for

A merge-on-read table writes updates and deletes to log files next to each base
file, which keeps writes fast. Compaction merges a file group's log files into a new
base file. It bounds how many log files a snapshot query must merge at read time.

- Applies to merge-on-read tables only. A copy-on-write table has no log files and
  never compacts.
- It does not change what the table contains. It changes how much work a read does.
- It is not clustering. Clustering reorganizes base files across file groups to
  improve file sizes and sort order; compaction works inside one file group.

## Two steps

1. **Schedule:** writes a plan listing the file slices to compact. On the timeline
   this is a `compaction` instant in `requested` state.
2. **Execute:** runs the plan and writes new base files. The instant goes `inflight`
   and completes as a `commit`.

The two steps can run in different processes. A plan that was scheduled and never
executed stays pending, and the file groups in it are held for that plan.

## How it is turned on

The effective default depends on the writer. This is the most common source of
confusion, so check the writer first.

| Writer | Default behaviour on a merge-on-read table | Settings |
|---|---|---|
| Spark batch write (DataFrame or SQL) | Inline: the write job compacts after the commit when the trigger is met. The writer turns this on by itself unless the user set either switch in the next column. | `hoodie.compact.inline` (code default `false`, set to `true` by the batch writer), `hoodie.datasource.compaction.async.enable` (default `true`) |
| Spark Structured Streaming sink | Async: scheduled after a commit, executed by a background thread in the same job | `hoodie.datasource.compaction.async.enable` (default `true`; `false` makes the sink compact inline). `hoodie.datasource.write.streaming.disable.compaction` (default `false`) turns the async compactor off |
| Hudi Streamer, continuous mode | Async, on a separate thread in the same job | `--disable-compaction` turns it off. `hoodie.compact.inline` must not be `true`: the Streamer fails with "hoodie.compact.inline should be set to false" |
| Hudi Streamer, run-once mode | Inline, on a merge-on-read table. The Streamer sets `hoodie.compact.inline=true` itself | `--disable-compaction` turns it off. A props value of `hoodie.compact.inline` that contradicts the mode fails the same check |
| Flink | Async: scheduled and executed inside the write pipeline. Plans are not scheduled in append mode | `compaction.schedule.enabled` (default `true`), `compaction.async.enabled` (default `true`) |
| Separate job | Nothing runs unless you run it | Spark SQL procedure `run_compaction` with `op => 'schedule'`, `'execute'` (pending plans only) or `'scheduleandexecute'` (`'run'` is the old name for this one); the `HoodieCompactor` utility; the Flink offline compactor `HoodieFlinkCompactor` |

A common split is to schedule in the writer and execute in a separate job:
`hoodie.compact.schedule.inline = true` with inline and async execution off. In a
Spark batch job also set `hoodie.compact.inline=false` explicitly. Otherwise the
writer turns inline on, and the config check rejects both being `true`.

## When it triggers

| Setting | Default | Meaning |
|---|---|---|
| `hoodie.compact.inline.trigger.strategy` | `NUM_COMMITS` | What is counted: commits, elapsed time, or a combination |
| `hoodie.compact.inline.max.delta.commits` | `5` | Delta commits since the last compaction before one is scheduled |
| `hoodie.compact.inline.max.delta.seconds` | `3600` | Used by the time-based triggers |
| `hoodie.compaction.strategy` | Log file size based | Which file slices go into a plan when not all can |

Flink uses its own names for the same ideas: `compaction.trigger.strategy`
(`num_commits`) and `compaction.delta_commits` (`5`).

Other strategies exist (bounded I/O, day-based, unbounded, and more). Each limits or
orders what a plan picks up. The defaults suit most tables; changing the strategy is
a tuning step for when plans are too large or too slow, not a starting point.

## What working looks like

- Completed compactions appear on the timeline at roughly the trigger interval.
- At most a small number of pending compaction plans, each recent.
- Log files per file slice stay near the trigger count and do not grow.

## Looks wrong but is fine

- No compaction on a copy-on-write table.
- No compaction on a merge-on-read table that only receives inserts into new base
  files: no file slice has log files, the plan is empty and no instant is written.
  Flink writers, and Spark writers with an index that can index log files (for
  example the consistent-hashing bucket index), send inserts to log files, so
  those tables do compact.
- A compaction that runs for longer than a write. It rewrites base files; a write
  only appends.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| No compaction ever scheduled | Writer mode does not schedule (for example a separate job was intended and never set up), or the trigger has not been met | `lists/failure-patterns` (table service backlog) |
| Plans scheduled, never completed | Schedule-only in the writer and no executor; or the executor fails each time | same |
| Snapshot queries slow down over time | Compaction behind: many log files per slice | `operating/health-signals` |
| Compaction fails on schema | Log and base file schemas cannot be reconciled | `writing/schema-evolution` |
| Multiple writers, compaction in a separate job, no lock provider | Table services need the lock like any other writer | `writing/concurrency-control` |

- **No compaction at all in a Spark batch job.** The writer turns inline compaction on only when the user set neither `hoodie.compact.inline` nor `hoodie.datasource.compaction.async.enable`. Setting `hoodie.datasource.compaction.async.enable=true` in a batch job therefore leaves the job with no compaction, because a batch job has no background thread. So does `hoodie.compact.inline=false` on its own. Setting the async switch to `false` (and not setting `hoodie.compact.inline=false`) gives inline compaction. Set `hoodie.compact.inline=true`, or run compaction as a separate job.

## Choosing

- One batch job, simplicity matters: leave it inline.
- Write latency matters, streaming writer: async in the same job (the default for
  Structured Streaming, Streamer continuous mode and Flink).
- Compaction competes with ingestion for resources: schedule in the writer, execute
  in a separate job, and configure a lock provider.
- Compaction cost dominates and updates are rare per file group: reconsider the
  trigger interval before the strategy.

## Related

`table-services/overview`, `table-services/clustering`, `concepts/table-types`,
`concepts/file-layout`. Log compaction (merging log files into fewer log files
without writing a base file) is a separate, optional service.
