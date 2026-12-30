---
topic: designing/by-workload
answers:
  - Which table type, index and write operation fit my workload?
  - How should I partition a table for this kind of data?
  - What is the usual mistake for a workload like mine?
applies_to: Hudi 1.x, table versions 8 and 9. Written for Spark writers; Flink differences are noted where known
sources:
  - website/docs/use_cases.md, table_types.md, indexes.md @ asf-site ba7e6f79f7
  - hudi-architect references (decision-tables, warnings, question-flow); hudi-optimizer capability-catalog (CAP-001, 002, 003, 006)
  - HoodieIndexConfig.java, HoodieMetadataConfig.java, HoodieWriteConfig.java, HoodieCompactionConfig.java, DataSourceOptions.scala @ master
used_by: [workload-classification, design-review, key-design, index-selection, layout-tuning]
last_verified: 2026-12-18 (config keys and defaults checked in code; size thresholds are rules of thumb, not code facts)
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

# Design by workload shape

## Always true

- Two questions decide most of the design: do records change after they are written, and if so, where in the table do the changes land.
- Table type, partition fields, record key fields and bucket count are fixed once the table exists. Most other choices can be changed later. See `changing/in-place-changes`.
- A table with no updates gains nothing from merge-on-read or from a record-level index. Both exist to make updates cheaper.
- Partition for the filters readers use, not for file size. File size is handled by small-file handling and clustering.
- The size thresholds below (rows, GB, TB, partition counts) are rules of thumb from operating experience. They are not enforced by code.

## The shapes

| Shape | Definition |
|---|---|
| Append-only events | Records are written once and never updated. Logs, clicks, sensor readings, raw landing tables. |
| Change data capture, updates spread over history | Any record can change at any time. Replicated database tables such as customers or products. |
| Updates concentrated in recent partitions | New records arrive constantly; updates mostly hit records from the last hours or days, with a tail of late ones. Orders, trips, sessions. |
| Slowly changing dimension | A small or medium reference table, updated in batches, a small share of rows each time. |
| Large one-time load, then trickle | A big existing dataset is loaded once, then the table receives small ongoing writes of one of the shapes above. |

To classify an existing table, read the commit metadata over many commits: the share of
updates against inserts per commit, and whether updated file groups sit in the newest
partitions or across all of them. See `concepts/write-operations`.

## Comparison

| | Append-only events | CDC, spread updates | Recent-partition updates | Slowly changing dimension | Large load, then trickle |
|---|---|---|---|---|---|
| Table type | Copy-on-write | Merge-on-read at scale; copy-on-write while small | Copy-on-write, or merge-on-read when write latency matters | Copy-on-write | Decided by the trickle's shape |
| Write operation | `insert`, or `bulk_insert` plus clustering | `upsert` | `upsert` | `upsert` | `bulk_insert` for the load, then the trickle's operation |
| Index | Leave the default; it is not used | Record-level index (global form if the partition value can change); bucket if the key space is bounded | Bloom when keys are time-ordered; otherwise partitioned record-level index | Simple while small; global record-level index if it grows | Chosen for the trickle; enable or size it after the load |
| Partitioning | Date, daily, by ingestion time for raw data | A low-cardinality field readers filter on, or none | Date, daily | None, or a low-cardinality field | Decide before the load; it cannot change after |
| Table services | Cleaning has little to do; clustering if files are small | Compaction must keep up; cleaning by hours for continuous ingest | Cleaning sized to the update tail and the slowest reader | Defaults | Clustering after the load if files came out badly sized |
| Main trap | Paying for update machinery that is never used | Merge-on-read with compaction that falls behind | Retention shorter than the update tail | Partitioning by a high-cardinality identifier | Record-level index or bucket count sized for the wrong record count |

Index defaults: `hoodie.index.type` is `SIMPLE` for Spark and Java writers and
`INMEMORY` for Flink (set per engine in `HoodieIndexConfig`). Flink index choices
differ from the table above; see `indexes/write-side`.

## Append-only events

- Copy-on-write. With no updates there are no log files to merge and no compaction to run.
- `insert` keeps files sized on write at some cost per batch. `bulk_insert` is fastest and does no small-file handling (`hoodie.bulkinsert.sort.mode` defaults to `NONE`); pair it with clustering (`table-services/clustering`). With many partitions touched per batch, prefer `insert`.
- Neither operation looks up the index, so the index type does not matter. A record-level index here is write cost with no benefit.
- Record keys can be auto-generated when nothing downstream needs a stable identity. Auto-generated keys need the meta fields kept.
- Raw layers usually partition by ingestion time, because readers ask for what arrived recently. Use event time only when readers filter on it.
- Traps: `upsert` on data that never repeats keys pays an index lookup for nothing. Turning off `hoodie.populate.meta.fields` (default `true`) makes incremental queries unusable. Two writers using `insert` or `bulk_insert` on overlapping keys produce duplicates; conflict detection does not catch it.

## Change data capture, updates spread over history

- Copy-on-write rewrites a whole base file for each file group an update touches. When updates are spread across a large table this is high write amplification, and merge-on-read is the usual answer. While the table is small, copy-on-write is simpler and adequate.
- Merge-on-read makes compaction an obligation. Confirm how the writer runs it (`table-services/compaction`). `hoodie.compaction.target.io` defaults to `512000` MB (500 GB) per plan; on tables of about 1 TB and more that cap can hold compaction below the rate log files accumulate.
- Simple and bloom index lookups scale with the number of files in the table, not with the batch. The record-level index scales with the batch. Use the global form (`hoodie.index.type=GLOBAL_RECORD_LEVEL_INDEX` on 1.1.0 and later; on 1.0.x `hoodie.index.type=RECORD_INDEX` with `hoodie.metadata.record.index.enable=true`) when the table is unpartitioned or a record's partition value can change; the partitioned form when the key is unique only within a stable partition. On Spark the index type alone does not build the index: also set the matching enable flag, `hoodie.metadata.global.record.level.index.enable=true` for the global form on 1.1.0 and later, or writes fall back to `GLOBAL_SIMPLE`, which reads keys across the table (`indexes/write-side`).
- Bucket index needs no lookup at all, but the bucket count (`hoodie.bucket.index.num.buckets`, default `256`) is chosen up front per partition. It fits a bounded key space with evenly sized partitions, and fails gradually when the key space keeps growing.
- Partition by a field readers filter on. If there is none, unpartitioned is viable up to roughly 500 GB, and further for key lookups with a global record-level index. An unpartitioned merge-on-read table is a poor combination for rollback and file listing.
- Trap: choosing merge-on-read without the capacity to run and watch compaction. Snapshot reads slow down without bound.

## Updates concentrated in recent partitions

- Copy-on-write rewrite cost stays confined to the few recent file groups, so it is often enough. Move to merge-on-read when commit latency is the constraint.
- With time-ordered keys, bloom index range pruning already skips most files; a record-level index adds metadata table work for little gain. This is the main reason not to adopt it. Guidance is for tables up to about 1 to 2 TB; beyond that, or with random keys, use the partitioned record-level index.
- Partition by date, daily. Monthly if daily would produce too many partitions; hourly only for very high volume with readers that prune by hour.
- Ask how far back late updates reach. Updates always land correctly, but an incremental reader whose checkpoint is older than the cleaner retention cannot see intermediate states. Size retention from the tail and the slowest reader (`table-services/cleaning`).
- Trap: a record whose partition value changes on update. A partition-scoped index then leaves two copies. Use a global index, and check the update-partition-path setting of that index (`hoodie.bloom.index.update.partition.path` and `hoodie.simple.index.update.partition.path` default `true`; `hoodie.record.index.update.partition.path` defaults `false`).

## Slowly changing dimension

- Copy-on-write. Reads dominate, batches are infrequent, and there is nothing extra to operate.
- Simple index is fine for small tables (up to roughly 100 million rows). If the key set keeps growing, a global record-level index keeps lookups bounded and also serves key lookups on read.
- Usually unpartitioned. At a daily or slower cadence, leave cleaning and archival at their defaults.
- Trap: partitioning by a business identifier. Tens of thousands of partitions make listing and the metadata table expensive; beyond about 50 thousand is a known failure mode. Aim for partitions of 100 MB and more.
- Trap: full refresh by overwrite when only a few rows changed. `upsert` writes less; `insert_overwrite_table` is right only when the whole table is truly replaced.

## Large one-time load, then trickle

- Pick table type, keys and partitioning for the ongoing trickle, not for the load. The load is one event; the trickle is the table's life.
- Load with `bulk_insert`. It does not look up existing keys, so a load that is re-run or overlaps itself creates duplicates. Then switch the writer to `upsert` or `insert`. Bootstrap is the alternative when rewriting the data is too costly; see `changing/migration`.
- Record-level index: the number of index file groups is fixed when the index is first built, from the record count at that moment times `hoodie.metadata.record.index.growth.factor` (default `2.0`), within the min and max file group counts. Built on a near-empty first commit it is undersized for good. Either build the index after the load (`table-services/indexing`), or set the min and max file group counts to the same value sized for the projected record count.
- Bucket index: choose the bucket count from the projected size per partition, not the size at load.
- `bulk_insert` output is sized by the load's parallelism, not by target file size. Plan a clustering pass afterwards if files are small or unsorted.
- Trap: tuning the table for the load (huge parallelism, no index, no services) and leaving those settings on the trickle writer.

## Looks wrong but is fine

- A merge-on-read table that shows only inserts for a long time. It is correct but gets no benefit; it could have been copy-on-write.
- A copy-on-write table with updates. Copy-on-write is a valid choice for mutable data when updates are concentrated or the table is small.
- A design that starts with the simple index and no record-level index. The index can be added later without a rewrite; the bucket index cannot.

## Related

`concepts/table-types`, `concepts/write-operations`, `concepts/partitioning`, `concepts/keys-and-merging`,
`indexes/write-side`, `table-services/overview`, `writing/concurrency-control`, `changing/in-place-changes`, `changing/migration`.
