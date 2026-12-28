---
topic: operating/stage-to-phase-map
answers:
  - Which Hudi write phase does this Spark stage belong to?
  - A stage is slow, skewed or out of memory. What does that usually mean for a Hudi write?
  - What evidence do I need from the Spark UI or event log to tell?
applies_to: Hudi 1.x on Spark, table versions 8 and 9. Covers the record-based write path (upsert, insert, delete). Bulk insert, the SQL row-writer path and Flink have different shapes.
sources:
  - no website page covers this (tuning-guide.md @ asf-site ba7e6f79f7 has a short, older description of the upsert job sequence)
  - BaseWriteHelper.java, BaseSparkCommitActionExecutor.java, UpsertPartitioner.java, HoodieBloomIndex.java, SparkHoodieBloomIndexHelper.java, BucketizedBloomCheckPartitioner.java, HoodieSimpleIndex.java, SparkMetadataTableGlobalRecordLevelIndex.java, HoodieSparkEngineContext.java, StreamSync.java, HoodieTable.java, HoodieCompactor.java, ListingBasedRollbackStrategy.java, HoodieBackedTableMetadataWriter.java, HoodieWriteConfig.java, HoodieIndexConfig.java @ master
  - "skill references: workflow-catalog (how to read this; upsert phase table; Spark stage symptom to likely Hudi phase), observation-catalog OBS-006 to OBS-011"
used_by: [table-service-debugger, table-service-tuning, stage-breakdown, write-performance-analysis]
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

# Spark stages to Hudi write phases

## Always true

- Hudi sets a Spark job description before most phases, in the form `<ClassName>:<text> <table name>` (the bloom index uses the full class name with its package). It is the strongest signal for which phase a job belongs to.
- The phases run in a fixed order. If the write stage is running, index lookup and workload profiling already succeeded.
- The task count of the file-writing stage is the number of write buckets (file groups receiving updates plus new insert buckets). No shuffle parallelism setting changes it.
- `hoodie.upsert.shuffle.parallelism`, `hoodie.insert.shuffle.parallelism`, `hoodie.bulkinsert.shuffle.parallelism` and `hoodie.delete.shuffle.parallelism` default to `0`, which means "use the partition count of the input". They do not default to 200.
- The metadata table is updated before the data table commit completes. A failure there fails the commit even when every data file was written.

## What it is for

Turning what a user sees in Spark (a slow stage, a skewed stage, an out-of-memory
error in stage N) into the Hudi phase responsible and the likely cause. It does not
give sizing rules; see `operating/sizing-and-memory`.

## Phases of an upsert, in order

| # | Phase | Where it runs | Job description or shape | Task count follows |
|---|---|---|---|---|
| 1 | Deduplicate incoming records (when `hoodie.combine.before.upsert` is `true`, the default) | Executors, one shuffle | No description of its own; it is grouped with tagging | `hoodie.upsert.shuffle.parallelism`, or the input when `0` |
| 2 | Index lookup (tagging) | Mixed | `Tagging: <table>` | Depends on the index (next table) |
| 3 | Workload profile | Executors count, driver collects | `Building workload profile:<table>`. Tagging is lazy, so deduplication and the index lookup execute inside this job too (with the record-level index, the lookups run here). A slow workload profile job is usually the index lookup, not the profile | The tagged input |
| 4 | Small-file lookup for the partitioner | Driver plus one small job | `Getting small files from partitions: <table>` | Number of partitions being written |
| 5 | Partition and write files | Executors, one shuffle | `Doing partition and writing data: <table>` | Number of write buckets |
| 6 | Collect write statuses | Driver | `Commit write status collect: <table>` | Same stage results, collected |
| 7 | Finalize (remove files from retried or speculative tasks) | Both | `Obtaining marker files for all created, merged paths`, then, only when extra files exist, `Delete invalid files generated during the write operation: <table>` (`Delete all partially written files: <table>` is set just before it and replaced) | `hoodie.finalize.write.parallelism` (default `200`) |
| 8 | Metadata table update | Both | `Upserting at <instant> into metadata table <name>` | Metadata table file groups touched |
| 9 | Commit (conflict check under the lock, then the completed instant) | Driver | No Spark stage | n/a |
| 10 | Inline table services, if enabled | Varies | `Compacting file slices:`, `Clustering records for`, `Perform cleaning of table:` | Per service |

Merge-on-read upserts follow the same order; phase 5 appends to log files for updates
instead of rewriting base files. Hudi Streamer adds `Fetching next batch: <table>`
before phase 1.

## Index lookup shape by index type

`hoodie.index.type` has no declared default; on Spark the effective default is
`SIMPLE`. Confirm the index type before reading the tagging stages.

| Index | What the stages look like | Task count |
|---|---|---|
| `SIMPLE`, `GLOBAL_SIMPLE` | Reads the key column of every base file in the touched partitions (global: all partitions), then joins | Number of base files when `hoodie.simple.index.parallelism` is `0` (default). Stages may carry the tagging or the workload profile description |
| `BLOOM`, `GLOBAL_BLOOM` | Loads key ranges (`Obtain key ranges for file slices`), expands each record into one row per candidate file, shuffles, probes files | With `hoodie.bloom.index.bucketized.checking` on (default): the smaller of `hoodie.bloom.index.parallelism` (or, when it is `0`, the default, the input partition count) and the number of key buckets. With it off: `hoodie.bloom.index.parallelism`, or when `0` the larger of the input partition count and 10 |
| `RECORD_INDEX` (also `GLOBAL_RECORD_LEVEL_INDEX`; `RECORD_LEVEL_INDEX` is the partitioned form) | Keys hashed to index file groups, one lookup task each | Number of record index file groups. Not a parallelism setting |
| `BUCKET` | A map over the input, no shuffle | Input partitions |

## Symptom to phase

| What Spark shows | Likely phase | Usual cause |
|---|---|---|
| Stage input records 10 to 1000 times the batch size, during tagging | Bloom index candidate expansion | Random keys defeat range pruning, so every record is compared with every file group in its partition |
| Executor out of memory during tagging, shuffle and serializer frames only | Index lookup | Too few partitions for the key volume, or key skew. Tell them apart first (see below) |
| Stage reads thousands of base files for a small batch; task count equals base file count | Simple index | Cost follows table size, not batch size. A different index is the real fix (`indexes/write-side`) |
| Round task count matching no setting (for example 64) | Record index lookup | If tasks are long, the index has too few file groups |
| Record index table suddenly scanning base files | Fallback to `GLOBAL_SIMPLE` (global record index) or `SIMPLE` (partitioned), logged as `Record index not initialized. Falling back to ...` | `record_index` partition missing or not built |
| Tagging has no shuffle | Bucket index | Expected. Look elsewhere for the slowness |
| Driver out of memory right after tagging | Workload profile | One entry per file group touched is collected to the driver; very many file groups receive updates |
| Task count equals the number of partitions the batch writes to, before the write stage | Small-file lookup | The batch touches many partitions. A single very long task is usually one partition with very many files |
| Write stage with a long tail of tasks | Partition and write | One file group or partition receiving most records |
| Executor out of memory in the write stage, `Error upserting bucketType UPDATE for partition :N` | Merge of one file group | Too many records into one file group, or memory per task too small |
| Driver out of memory at `Commit write status collect` | Write status collection | Very many files written in one commit |
| Stage with exactly 200 tasks deleting files | Finalize | Task retries or speculation produced extra files |
| Stage of up to 100 tasks, `Creating Listing Rollback Plan` | Rollback by listing | Rolling back a completed instant, or markers unavailable. Task count is the smaller of the table's partition count and `hoodie.rollback.parallelism` (default `100`); cost follows the partition count |
| Commit fails with no data-write error | Metadata table update | Metadata table write or its compaction failed |
| `HoodieWriteConflictException` at the end | Commit | Another writer changed the same file groups. Expected with optimistic concurrency |
| One compaction task runs for hours, the rest finish quickly | Compaction (one task per file group) | One file group with a very large amount of log data |
| Many small concurrent jobs during a `replacecommit` | Clustering groups | Expected; `hoodie.clustering.max.parallelism` (default `15`) bounds how many run at once |
| Stage with no description | Not labelled by Hudi | Use task count and shuffle shape instead |

## Slow or skewed: what the task numbers mean

| Reading | Meaning | First move |
|---|---|---|
| Few tasks, all long, max close to median | Too few partitions for the work | Raise the partition count of the input first (the phase inherits it), then set the matching `hoodie.*.shuffle.parallelism` |
| Max task time more than about 10 times the median (100 times is pathological) | Skew | Find what is skewed: a table partition, a key, or one file group |
| Max far above the 95th percentile | A single straggler | Look at that one task's input |
| 95th percentile near max | A broad tail | Partition or key distribution |
| Memory or disk spill above zero | Each task holds more than fits | In tagging: more partitions. In the write stage on merge-on-read: merge memory (`operating/sizing-and-memory`) |
| Many tasks of tens of milliseconds | Too many partitions for the work | Lower the parallelism that was set too high |
| Tagging more than about 30% of stage time | Index cost | Check the index type and whether task count follows file count |
| Wall clock far above the sum of the longest stage per job | Time is in scheduling and many small jobs | Fewer, larger batches. Async services overlap and make this ratio read low |

Tagging and deduplication are labelled together, so a large tagging share can be
deduplication.

## Evidence to ask for

- The Spark event log for the run. It gives stage task counts, task time
  distribution, shuffle read and write sizes, and spill.
- Spark UI Jobs tab: the description of each job, to place it in a phase.
- Spark UI Stages tab: task count, summary metrics (median, 75th percentile, max for
  duration, shuffle read size and spill), and the failure reason of failed tasks.
- Spark UI SQL tab: needed for SQL writes (`INSERT INTO`, `MERGE INTO`) and the
  row-writer bulk insert path, where the source read, join and write appear as query
  plan nodes with their own metrics.
- Executors tab or executor logs: lost executors, their exit reason, and garbage
  collection time.
- The writer configuration: index type, operation, the parallelism settings, table
  type. A task count cannot be read without knowing what was set and what was inherited.
- For an error: the innermost cause and its stack frames, plus the stage it came from.

## Looks wrong but is fine

- A write stage whose task count matches no setting.
- Task counts that change between runs when parallelism is left at `0`.
- A bucket index table with no tagging shuffle.
- A one-time slow clean that lists every partition after a savepoint was deleted.
- Two sort jobs shown where one is a sampling job for the other.

## Related

`operating/sizing-and-memory`, `writing/write-path`, `indexes/write-side`,
`indexes/metadata-table`, `table-services/compaction`, `table-services/clustering`,
`table-services/rollback-and-savepoints`, `lists/failure-patterns`.
