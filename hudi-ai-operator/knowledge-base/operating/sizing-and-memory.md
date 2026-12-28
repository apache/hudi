---
topic: operating/sizing-and-memory
answers:
  - What are the parallelism settings for a Hudi write on Spark and what are their defaults?
  - How is executor memory divided, and how much of it does Hudi's merge use?
  - A Hudi job ran out of memory. Which kind is it and what is the usual fix?
applies_to: Hudi 1.x on Spark, table versions 8 and 9. Flink sizes its operators differently and is not covered here.
sources:
  - website/docs/tuning-guide.md, website/docs/performance.md @ asf-site ba7e6f79f7
  - HoodieWriteConfig.java, HoodieIndexConfig.java, HoodieMemoryConfig.java, HoodieCommonConfig.java, MergeUtils.java, SparkTaskContextSupplier.java, SparkHoodieBloomIndexHelper.java, HoodieCleanConfig.java, HoodieArchivalConfig.java, HoodieCompactionConfig.java @ master
  - Apache Spark documentation, configuration.html and tuning.html (Memory Management Overview), read 2026-12-18 at the Spark 4.3.0 pages
  - "skill references: observation-catalog OBS-006 to 009, 027; failure-catalog HUDI-RCA-014, 015, 017; workflow-catalog"
used_by: [table-service-tuning, table-service-debugger, capacity-sizing, memory-budget-check]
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

# Sizing parallelism and memory

## Always true

- The four write shuffle parallelism settings default to `0`: Hudi uses the partition count of the input. A stage with 12 tasks on default settings reports the source's partitioning, not a Hudi value.
- Set only the parallelism for the operation that runs. `hoodie.bulkinsert.shuffle.parallelism` does nothing on an upsert.
- No parallelism setting changes the task count of the file-writing stage. It follows the number of file groups and insert buckets being written.
- Classify an out-of-memory failure before changing anything: heap, memory outside the heap, or not memory at all. The fixes do not overlap.
- Hudi's merge and write buffers live in the part of the heap that Spark does not manage. Giving Spark's managed memory a smaller share leaves more for them.

## What it is for

Choosing parallelism and memory for Spark write jobs, comparing what was configured
with what was observed, and matching the common out-of-memory situations to their
usual fix. To find which phase a stage belongs to first, read
`operating/stage-to-phase-map`.

## Parallelism settings

| Setting | Default | Governs |
|---|---|---|
| `hoodie.upsert.shuffle.parallelism` | `0` (use input) | Deduplication and the shuffles of an upsert before the write stage |
| `hoodie.insert.shuffle.parallelism` | `0` (use input) | The same for insert |
| `hoodie.bulkinsert.shuffle.parallelism` | `0` (use input; for the row writer, from the logical plan) | Sort or repartition before a bulk insert; also sets how many files it writes |
| `hoodie.delete.shuffle.parallelism` | `0` (use input) | The same for delete |
| `hoodie.bloom.index.parallelism` | `0` (input partitions, capped by the number of key buckets while `hoodie.bloom.index.bucketized.checking` is on, the default; with it off, the larger of input partitions and 10) | Bloom index lookup shuffle. Read only when the index is `BLOOM` or `GLOBAL_BLOOM` |
| `hoodie.simple.index.parallelism` | `0` (number of base files read) | Reading keys from base files for `SIMPLE` |
| `hoodie.global.simple.index.parallelism` | `0` | The same for `GLOBAL_SIMPLE` |
| `hoodie.finalize.write.parallelism` | `200` | Removing files left by retried tasks |
| `hoodie.rollback.parallelism` | `100` | Rollback planning and execution |
| `hoodie.clean.parallelism` | `200` | Clean planning and deletion |
| `hoodie.markers.delete.parallelism` | `100` | Deleting marker files |
| `hoodie.clustering.max.parallelism` | `15` | Clustering groups run at the same time |

Before release 0.13.0 the four shuffle settings defaulted to 200. Advice that assumes
200 is wrong on every 1.x release.

The record level index has no lookup parallelism setting: its lookup runs one task
per index file group, which is fixed when the index is built. The effective default
index on Spark is `SIMPLE` (`hoodie.index.type` has no declared default).

## How to size parallelism

- Fix the input first. Index lookup and profiling inherit the input's partition
  count, so raise it at the source (for the Hudi Streamer Kafka source,
  `hoodie.streamer.source.kafka.minPartitions`). Then set the Hudi setting explicitly.
- A starting point when tasks are few and uniformly long: two to three times the
  total executor cores. The setting's own documentation suggests input size divided
  by 120 MB when small files come out of the write.
- Too high is also a cost: thousands of tasks of a few milliseconds, more scheduling
  work, and larger shuffle bookkeeping on the driver. Lower it toward the same range.
- For bulk insert, parallelism also decides file count. High parallelism with a small
  input gives many small files whatever `hoodie.parquet.max.file.size` says.
- Leaving the settings at `0` is valid. Setting them makes task counts stable between
  runs, which makes every other measurement easier to compare.

## How Spark executor memory is divided

| Region | Size | Used for |
|---|---|---|
| Heap | `spark.executor.memory` | Everything on the JVM heap |
| Spark managed memory (execution and storage) | (heap minus 300 MiB) x `spark.memory.fraction` (Spark default `0.6`) | Shuffles, sorts, joins, cached data. Spills to disk when full |
| Storage share of the managed memory | `spark.memory.storageFraction` (Spark default `0.5`) of the managed memory | Cached blocks protected from eviction by execution. Execution and storage each borrow what the other leaves free |
| User memory | The rest of the heap | Objects Spark does not track: Hudi records being merged, the spillable map, write buffers, Parquet and log block buffers |
| Overhead | `spark.executor.memoryOverhead` (Spark default: executor memory x `spark.executor.memoryOverheadFactor`, default `0.10`, and at least `spark.executor.minMemoryOverhead`, default 384 MiB; on YARN and Kubernetes) | Memory outside the heap: native buffers, compression, network, thread stacks |

The container limit is heap plus overhead, plus `spark.memory.offHeap.size` and
`spark.executor.pyspark.memory` when those are set. To compare with observed peaks: a peak
heap near `spark.executor.memory` with long garbage collection is heap pressure; a
container killed while the heap peak is well below its limit is overhead; spill
metrics above zero show managed memory filling, which slows a job but does not kill it.

## Hudi memory settings

| Setting | Default | Meaning |
|---|---|---|
| `hoodie.memory.merge.max.size` | 1 GB (`1073741824`) | In-memory size of the map holding incoming records for one file being merged, before it spills to local disk |
| `hoodie.memory.merge.fraction` | `0.6` | Used only when `hoodie.memory.merge.max.size` is absent from the configuration |
| `hoodie.memory.compaction.max.size` | none | Same limit for the log record scan in compaction. When unset, the fraction below is used |
| `hoodie.memory.compaction.fraction` | `0.6` | Share of per-task user memory for compaction |
| `hoodie.memory.spillable.map.path` | none (a default local temp path) | Where the map spills |
| `hoodie.common.spillable.diskmap.type` | `BITCASK` | Format of the on-disk part of the map |
| `hoodie.memory.dfs.buffer.max.size` | 16 MB | Read buffer per log file stream |
| `hoodie.memory.writestatus.failure.fraction` | `0.1` | Share of failed records and errors reported back to the driver |
| `hoodie.write.status.storage.level` | `MEMORY_AND_DISK_SER` | How write results are cached before commit |

When a fraction applies, the limit per task is:
`spark.executor.memory` x (1 - `spark.memory.fraction`) / (tasks per executor) x the
fraction, with a floor of 100 MB (Hudi does not subtract Spark's 300 MiB reserve). Tasks per executor is `spark.executor.cores`
divided by `spark.task.cpus`. Example: 8 GB executor, 4 cores, defaults: 8 x 0.4 / 4
x 0.6 = about 480 MB per task.

In the code read for this topic, a writer configuration always carries the 1 GB
default of `hoodie.memory.merge.max.size`, so the merge limit is 1 GB per file being
merged and the merge fraction does not take effect on that path. Each concurrent task
can hold that much: with 4 cores and 1 GB each, merges alone can ask for 4 GB of user
memory. Check this against the heap before raising it.

## Common out-of-memory situations

| What is seen | Where | Usual fix, in order |
|---|---|---|
| `OutOfMemoryError: Java heap space` in a shuffle read during tagging; frames are serializer and sorter classes, no Hudi class | Index lookup: too few partitions, or key skew | Confirm the index type. Uniformly large tasks: more input partitions, then the index parallelism. Wide gap between 75th percentile and max: skew. Bloom: lower `hoodie.bloom.index.keys.per.bucket` (default `10000000`); for random keys set `hoodie.bloom.index.fileid.key.sorting.enable=true` and `hoodie.bloom.index.bucketized.checking=false` together. Simple: move input caching to disk (`hoodie.simple.index.input.storage.level`), then plan a different index. Add memory last |
| Heap or garbage collection failure with merge, spillable map or log scanner frames; appears as the table grows, whatever the batch size | Merge or compaction: state has outgrown the task's memory. One merge task handles one file group, so the task count does not change this | Set merge memory to fit the heap so the spillable map spills to disk earlier (`hoodie.memory.merge.max.size`, `hoodie.memory.compaction.max.size`); give each task more heap (more executor memory, or fewer cores per executor); if it is garbage collection pressure, lower `spark.memory.fraction` and `spark.memory.storageFraction`. If one file group is far larger or hotter than the rest, it is skew: smaller files (`hoodie.parquet.max.file.size`), or a different partitioning or index. Raising `hoodie.upsert.shuffle.parallelism` does not split a merge; it helps only when the shuffle itself fails |
| Executor lost, container killed, exit code 137, heap looked fine | Memory outside the heap | Raise `spark.executor.memoryOverhead`. Wide schemas need more of it for Parquet writing |
| Out-of-memory with timeline archiver frames, far from the write | Archival loading very large commit metadata files | More executor memory does not help. Lower `hoodie.commits.archival.batch` (default `10`), then fix what made commit metadata large, often a very small `hoodie.clean.commits.retained` |
| Driver out of memory right after tagging | Workload profile collected to the driver | Fewer file groups touched per commit; driver memory |
| Driver out of memory collecting write statuses | Very many files written in one commit | Fewer, larger files; driver memory |
| `You cannot call toBytes() more than once without calling reset()` from the Parquet writer | Record size estimate broken by very wide values. Not a memory setting | Halve the batch; then pin `hoodie.copyonwrite.record.size.estimate` well below `1024` (for example `200`) |
| `FetchFailedException` | Local shuffle disk or a lost executor. Not heap | Check local disk and executor loss before touching memory |

## Looks wrong but is fine

- Spill on a job that completes. It is a cost to measure, not a failure.
- Large files in the executor's local temp directory during an upsert. That is the
  merge map spilling as designed.
- A write stage that ignores the upsert parallelism.

## Choosing

- Slow but not failing: read task count and task time first, memory second.
- Failing: classify the failure, then change one thing.
- Prefer more, smaller tasks over more memory per task for index lookup and shuffles.
- Prefer letting the merge spill over running the heap to its limit: reliably slower
  is better than failing now and then.
- If the index lookup cost follows table size, sizing only buys time. See
  `indexes/write-side`.

## Related

`operating/stage-to-phase-map`, `writing/write-path`, `indexes/write-side`,
`operating/storage-retention`, `table-services/compaction`, `lists/failure-patterns`.
