---
topic: indexes/write-side
answers:
  - Which index does my writer use to find existing records, and what is the default?
  - Which index type fits my table, and what does each one cost?
  - Can I change the index type on an existing table?
  - Why is the index lookup stage of my upsert slow or running out of memory?
applies_to: Hudi 1.x, table versions 8 and 9. The partitioned record-level index needs 1.1.0 or later; the global one exists since 0.14.0 (also on table version 6).
sources:
  - website/docs/indexes.md @ asf-site ba7e6f79f7
  - HoodieIndexConfig.java, HoodieIndex.java, SparkHoodieIndexFactory.java, FlinkHoodieIndexFactory.java, SparkMetadataTableGlobalRecordLevelIndex.java, HoodieMetadataConfig.java, FlinkOptions.java, HoodieTableFactory.java (Flink) @ master
  - hudi-architect decision-tables (Index); hudi-optimizer CAP-001, CAP-002; hudi-rca 013, 014
used_by: [table-config, design-review, write-performance-analysis, failure-classification, index-check, index-inventory, index-selection]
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

# Write-side indexes

## Always true

- The write-side index answers one question during an upsert or delete: which file
  group already holds this record key. Inserts into a table with no updates do not
  need it.
- The index type is a writer setting (`hoodie.index.type`; `index.type` on Flink). It
  is not stored in `hoodie.properties`, so every writer of a table must set the same
  one.
- `hoodie.index.type` has no declared default. The effective default is set per
  engine (see "How it is turned on").
- A non-global index enforces key uniqueness inside a partition. A global index
  enforces it across the table.
- The record-level index is off by default and is stored in the metadata table
  (partition `record_index`). See `indexes/metadata-table`.

## What it is for

Before writing an update, the writer tags each incoming record with the location of
the existing record, or marks it as an insert. The index decides the cost of that
tagging stage, and whether a record whose partition value changes is found (global)
or written a second time in the new partition (non-global). It does not speed up
queries by itself; that is `indexes/read-side`.

## The index types

| Type (`hoodie.index.type`) | What it is | Cost profile | Fits |
|---|---|---|---|
| `SIMPLE` | Joins incoming keys against keys read from the base files of the affected partitions | Scales with the number of base files in those partitions, not with the batch size. No extra storage | Small tables; updates spread randomly over the table |
| `GLOBAL_SIMPLE` | Same join, against every partition | Scales with all base files in the table | Small tables that need table-wide uniqueness |
| `BLOOM` | Prunes candidate files by key range, then checks the bloom filter in each base file footer | Cheap when key ranges prune well (keys ordered in time); degrades to near full checks for random keys | Late-arriving updates to recent partitions; keys with a time prefix |
| `GLOBAL_BLOOM` | Same, across all partitions | Compares against every file in the table | Moderate tables that need table-wide uniqueness |
| `BUCKET` | Hashes the key to a bucket; the bucket is the file group. No lookup at all | Constant per record. No index storage. Layout is fixed by the hash | Upsert-heavy tables with a predictable key volume per partition |
| `GLOBAL_RECORD_LEVEL_INDEX` (1.1.0 and later; `RECORD_INDEX` is the deprecated name. On 1.0.x use `hoodie.index.type=RECORD_INDEX` with `hoodie.metadata.record.index.enable=true`; `GLOBAL_RECORD_LEVEL_INDEX` there fails with `IllegalArgumentException`) | Key to location mapping kept in the metadata table, table-wide uniqueness | Lookup scales with the batch, not the table. Adds a metadata table write to every commit | Large tables with updates; keys that may move partitions; unpartitioned tables |
| `RECORD_LEVEL_INDEX` | Same mapping, unique per partition path and key (the partitioned form, 1.1.0 and later) | As above, with index file groups per data partition | Large partitioned tables where a key never changes partition |
| `FLINK_STATE` | Flink only: key to location kept in Flink keyed state | No storage in the table; state grows with the number of keys | Flink default; moderate key counts |

Bucket index engines (`hoodie.index.bucket.engine`, default `SIMPLE`):

- `SIMPLE`: a fixed number of buckets per partition (`hoodie.bucket.index.num.buckets`,
  code default `256`; Flink option default `4`). The count cannot grow or shrink in
  place. Copy-on-write and merge-on-read. A partition-level variant sets different
  counts per partition with `hoodie.bucket.index.partition.expressions`; the Spark
  procedure `partition_bucket_index_manager` moves a table to it.
- `CONSISTENT_HASHING`: buckets split and merge through clustering, within
  `hoodie.bucket.index.min.num.buckets` and `hoodie.bucket.index.max.num.buckets`.
  Merge-on-read only.

## How it is turned on

| Writer | Effective default | Set with |
|---|---|---|
| Spark batch (DataFrame, SQL), Structured Streaming, Hudi Streamer | `SIMPLE` | `hoodie.index.type` |
| Java client | `SIMPLE` | `hoodie.index.type` |
| Flink | `FLINK_STATE` (the `index.type` option default). The write-client fallback for Flink is `INMEMORY`, which maps to the same state-backed implementation | `index.type` |

Flink streaming writes support `FLINK_STATE` and `BUCKET`, and from 1.2.0 also
`GLOBAL_RECORD_LEVEL_INDEX` and `RECORD_LEVEL_INDEX`. In 1.1.x only Spark supports the
two record-level types; Flink fails with `Unsupported index type`. `INMEMORY` on Spark and Java is for tests. On master
(1.3.0) the Spark writers default to `GLOBAL_SIMPLE` for a partitioned table with a
record key whose table format is not the native one.

Record-level index:

- Spark: set `hoodie.metadata.global.record.level.index.enable=true` (global;
  alternative key `hoodie.metadata.record.index.enable`) or
  `hoodie.metadata.record.level.index.enable=true` (partitioned) so the metadata
  table partition is built and maintained, and set `hoodie.index.type` to the
  matching type so the writer uses it. Both flags default to `false`. No logic was
  found that turns the flag on from the index type on Spark, so set both.
- Flink (1.2.0 and later): setting `index.type` to either record-level type turns the matching enable
  flag on. The global form requires `metadata.enabled=true` and a single writer; the
  partitioned form supports only streaming upsert and insert overwrite, a single
  writer, and not non-blocking concurrency control.
- If the index type is the global record-level index and the `record_index` partition
  is not built yet, the Spark writer logs `Record index not initialized. Falling back
  to GLOBAL_SIMPLE for tagging records` and tags with that index, so writes stay
  correct but slow. The partitioned form falls back to `SIMPLE` in the same way.

Partition changes on update, global types only:
`hoodie.bloom.index.update.partition.path` (default `true`),
`hoodie.simple.index.update.partition.path` (default `true`),
`hoodie.record.index.update.partition.path` (default `false`). Flink:
`index.global.enabled` (default `true`).

## Changing the index on an existing table

- `SIMPLE`, `BLOOM`, their global forms and the record-level index can be swapped in
  either direction by changing the writer setting. They all read locations from data
  the table already has (base file keys, footers) or from an index that can be built
  later (`table-services/indexing`).
- A table cannot move into or out of `BUCKET`. The bucket number is part of the file
  group identity, so existing file groups of another index are not valid buckets and
  bucketed file groups are not found correctly by key lookups elsewhere. The remedy
  is to rewrite the table. (No explicit guard for this was found in the writer code:
  to verify what error, if any, is raised.)
- The file group count of a record-level index is fixed when it is first built.
  Changing it means dropping and rebuilding the index; see `indexes/metadata-table`.
- Moving from a non-global to a global type does not remove duplicates that already
  exist across partitions.
- Flink: starting `FLINK_STATE` on a table that already has data needs the state
  loaded from the table once (`index.bootstrap.enabled`, default `false`).

## What working looks like

- The tagging stage takes a small, steady share of write time as the table grows.
- `SELECT COUNT(1), COUNT(DISTINCT <record key>)` on the snapshot view returns equal
  numbers (per partition for a non-global index).
- With a record-level index: `record_index` is listed in
  `hoodie.table.metadata.partitions` in `hoodie.properties`.

## Looks wrong but is fine

- The same key in two partitions with a non-global index. That is the configured
  behaviour.
- Bloom settings that change nothing on a default Spark table. It is on `SIMPLE`.
- Inserts going to log files on merge-on-read with Flink (any index), or on Spark
  with the consistent-hashing bucket index. On Spark the simple bucket index sends
  inserts to base files.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Upsert time grows with table size while batch size is flat | `SIMPLE` or `GLOBAL_SIMPLE` reading keys from every base file in scope | CAP-001; `indexes/metadata-table` for the record-level index |
| Heap OOM in a shuffle read during tagging, no Hudi class in the trace | Tagging stage has too few partitions or skewed keys | failure pattern 014 (confirm the index type first) |
| Bloom index slow on random keys (UUIDs) | Key ranges overlap in every file, so nothing is pruned | Choosing, below |
| A key appears more than once | Insert or bulk insert operation; non-global index with a key that changed partition; writers using different index types | failure pattern 013 |
| Bucket file groups very large or very uneven | Bucket count set for an earlier table size; skewed partitions | CAP-002; `operating/health-signals` |
| Slow writes right after choosing the record-level index | Index not built yet, writer fell back to `GLOBAL_SIMPLE` | `table-services/indexing` |
| Flink job state keeps growing | `FLINK_STATE` holds every key; `index.state.ttl` default `0` keeps them forever | Choosing, below |

## Choosing

- Insert-only table: the index does not matter. Leave the default.
- Small table with updates on Spark: `SIMPLE`. A record-level index can be added later.
- Large table with updates: a record-level index. Global if the table is
  unpartitioned or a key can change partition; partitioned otherwise.
- Keys ordered in time and updates mostly to recent data: `BLOOM` works.
- Predictable key volume, balanced partitions, write latency matters most: `BUCKET`.
  Decide this at table creation, because it cannot be changed later.
- Flink: `FLINK_STATE` for moderate key counts, `BUCKET` for large stable tables, a
  record-level index when keys are unbounded or the table is shared with Spark.

## Related

`indexes/read-side`, `indexes/metadata-table`, `table-services/indexing`,
`concepts/write-operations`, `writing/concurrency-control`, `lists/failure-patterns`.
