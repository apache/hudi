---
topic: reading/read-path-and-skipping
answers:
  - How does a query on a Hudi table find the files it reads?
  - What has to be enabled for data skipping to take effect, on the write side and on the read side?
  - Why does a query with a selective filter still scan every file?
  - How do I tell from a Spark plan or log whether pruning and skipping worked?
applies_to: Hudi 1.x, table versions 8 and 9. Spark is described first; Flink differences are called out
sources:
  - website/docs/performance.md, sql_queries.md, sql_ddl.md, metadata.md, indexes.md @ asf-site ba7e6f79f7
  - HoodieFileIndex.scala, BaseHoodieTableFileIndex.java, ColumnStatsIndexSupport.scala, PartitionStatsIndexSupport.scala, RecordLevelIndexSupport.scala, DataSourceOptions.scala, HoodieMetadataConfig.java, NativeTableMetadataFactory.java, HoodieReaderConfig.java, FlinkOptions.java, Flink FileIndex.java and PartitionPruners.java @ master
  - hudi-ai-operator/skills/hudi-rca/references/workflow-catalog.md (Read paths); hudi-optimizer/references/observation-catalog.md (OBS-022, OBS-024)
used_by: [layout-tuning, data-correctness-debugger, write-performance-analysis, query-plan-analysis, read-performance-analysis]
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

# Read path and data skipping

## Always true

- A query never reads every file under the table path. It reads one file slice per file group: the latest one completed at or before the query instant.
- Planning narrows in this order: partitions by partition pruning, then file slices by data skipping. Each step can only remove files, never add them.
- Skipping is conservative. A file with no statistics for the filtered column is kept, so a missing or partial index gives a slower query, not a wrong one.
- Skipping needs an index that was built at write time. Turning it on in the reader does nothing if the index is not in the metadata table.
- Statistics-based skipping only helps when values are clustered in files. On data written in arrival order the min and max of most files span the whole range and nothing is skipped.

## What it is for

The read path turns a query and its filters into the smallest set of file slices
that can contain matching rows, then reads them. Listing through the metadata table
replaces storage list calls. Pruning and skipping reduce the files opened. Neither
changes the result of the query.

## The steps

1. **Listing.** The file index asks for the partitions and the files in them. With the metadata table enabled and initialized, this is a lookup in its `files` partition. Otherwise it is a recursive listing of storage.
2. **File slicing.** Files are grouped into file groups and the latest file slice of each group as of the query instant is chosen. Files of pending or failed writes, and file groups replaced by clustering or overwrite, are left out (`concepts/file-layout`).
3. **Partition pruning.** Filters on partition columns select the partitions before their files are listed. If the query has no partition filter, a partition statistics index can drop partitions using filters on other columns.
4. **Data skipping.** Filters on data columns are checked against the indexes in the metadata table. Spark tries them in this order and uses the first that returns a candidate list: record index, bucket index, secondary index, expression index, bloom filters, column statistics.
5. **Reading.** Copy-on-write and read-optimized: the base file is read with the engine's Parquet reader, which also applies its own row-group filtering. Snapshot on merge-on-read: the base file and its log files are merged per file group by the file group reader. A file slice is kept if any of its files, base or log, is a candidate.

## How it is turned on

Listing through the metadata table:

| Side | Setting | Effective default |
|---|---|---|
| Writer, Spark and Flink | `hoodie.metadata.enable` (Flink: `metadata.enabled`) | `true` |
| Writer, Java client | `hoodie.metadata.enable` | `false` |
| Reader, Spark | `hoodie.metadata.enable`, as a read option or session setting | `true` |
| Reader, Flink | `metadata.enabled` | `true` |

A reader with the setting on, against a table whose metadata table is not initialized,
falls back to storage listing and logs `Falling back to FileSystemBackedTableMetadata
as metadata table is not initialized`.

Building the statistics (write side):

| Index | Setting | Spark writers | Flink and Java writers |
|---|---|---|---|
| Column statistics | `hoodie.metadata.index.column.stats.enable` | `true` | `false` |
| Partition statistics | `hoodie.metadata.index.partition.stats.enable` | `true`, effective only with column statistics on | `true` declared, so off in effect unless column statistics is enabled |
| Columns covered | `hoodie.metadata.index.column.stats.column.list` | Not set: the first 32 columns of the schema (`hoodie.metadata.index.column.stats.max.columns.to.index` = `32`) | same |

An existing table gets these indexes by enabling the setting on the writer or by
running the indexer (`table-services/indexing`).

Using them (read side):

| Reader | Setting | Default |
|---|---|---|
| Spark | `hoodie.enable.data.skipping` | `true` |
| Spark | `hoodie.metadata.enable` | `true` |
| Flink | `read.data.skipping.enabled` | `false` |
| Flink | `metadata.enabled` | `true` |

On Spark the reader decides whether an index can be used from the table itself: the
index must be listed in `hoodie.table.metadata.partitions` in `hoodie.properties`.
The reader does not need `hoodie.metadata.index.column.stats.enable` (the website
says it does; see the code in `ColumnStatsIndexSupport.isIndexAvailable`). So on a
table written by Spark with defaults, skipping is on with no reader settings. On a
table written by Flink with defaults there are no column statistics to skip with.

Spark: `hoodie.fileIndex.dataSkippingFailureMode` (session setting, `fallback` by
default) decides what happens when an index lookup throws: `fallback` reads all
files, `strict` fails the query.

## What limits skipping

- **Sort order.** Column statistics store min, max and null count per file. They prune only if a file holds a narrow range. Cluster with `hoodie.clustering.plan.strategy.sort.columns` set to the filtered columns; `hoodie.layout.optimize.strategy` is `LINEAR` by default, with `ZORDER` and `HILBERT` for several columns (`table-services/clustering`).
- **File size.** Many small files mean more index entries to evaluate, more files to open and more tasks, even when skipping works. Files much larger than the target make each kept file more expensive. The target is `hoodie.parquet.max.file.size` (120 MB by default).
- **Column coverage.** A filter on a column outside the first 32, or outside the configured list, cannot use column statistics.
- **Filter shape.** A filter that does not reference a column directly (a function of a column, a subquery) cannot use column statistics. A field inside a struct can, when that field is indexed under its dotted name; an array or map element cannot. A function of a column needs an expression index on that function.
- **Equality on a high-cardinality column.** Min and max rarely exclude a file. Use the record index (equality or IN on the record key), a secondary index, or Parquet bloom filters (`indexes/read-side`).
- **Query type.** The record index is used for snapshot queries only, and with time travel only when the timestamp is at or after the latest commit. Partition statistics follow the same time travel rule.
- **Merge-on-read backlog.** Skipping removes file slices, but each kept slice still merges all its log files. Long log chains are fixed by compaction, not by skipping.

## What working looks like

In a Spark physical plan (`EXPLAIN`), on the scan node:

- `Location: HoodieFileIndex(...)`. Anything else, for example `InMemoryFileIndex`, means Spark is not reading the table through Hudi.
- `PartitionFilters: [...]` lists the partition predicates. Empty brackets with a filter on the partition column means pruning did not apply.
- `DataFilters: [...]` lists the predicates offered to data skipping. `PushedFilters` are what the Parquet reader gets; they do not show Hudi skipping.

In the Spark driver log at INFO level, from `HoodieFileIndex`:

- `Total file slices: N; candidate file slices after data skipping: M; skipping percentage P`. M well below N means skipping worked. M equal to N means the index was consulted and excluded nothing. The line is absent when the query has no data filters.
- `HoodieFileIndex.listPartitionPathFiles took ... ms (K partitions, ...)`. K is the number of partitions whose files were listed in that call (those not already cached), so after pruning it is the pruned count, not the table's partition count.

In the Spark SQL tab, the scan's "number of files read" and "size of files read"
against the table's totals (standard Spark scan metrics; to verify that they are
reported the same way for merge-on-read snapshot scans).

Flink logs a block with `total file slices`, `left file slices` and `skipping rate`.

## Looks wrong but is fine

- No skipping on a query without a `WHERE` clause, or with filters only on partition columns.
- A skipping percentage of `-1` in the log line: the file slices were not all cached, so the ratio was not computed (lazy listing).
- A skipping percentage of 0 on a small or freshly loaded table with a handful of files.
- Read-optimized reads fewer bytes than snapshot on merge-on-read. It does not read log files (`concepts/query-types`).

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Log warns `Data skipping requires Metadata Table and at least one of the indices to be enabled!` | Reader has skipping on but the table has no usable index, or the reader turned the metadata table off | `indexes/metadata-table` |
| Selective filter, skipping percentage near 0 | Data not sorted on the filtered column, so file ranges overlap | `table-services/clustering` |
| Filter on one column skips, on another does not | Second column not covered by column statistics | `indexes/read-side` |
| Planning is slow before any task starts, many storage list calls | Metadata table off or not initialized, with many partitions | `indexes/metadata-table`, `operating/health-signals` |
| Planning slow with the metadata table on | Too many partitions or file groups; metadata table itself needs compaction | `concepts/partitioning`, `indexes/metadata-table` |
| Snapshot scan on merge-on-read is slow or runs out of memory in a few tasks | File slices with large log sets; compaction behind | `table-services/compaction` |
| Flink batch query scans everything | `read.data.skipping.enabled` is `false` by default, or the writer built no column statistics | this topic |
| Query fails inside an index lookup | `hoodie.fileIndex.dataSkippingFailureMode` = `strict`, or a damaged metadata table | `lists/failure-patterns` |
| Plan shows `InMemoryFileIndex` or duplicate rows across file versions | Table read as plain Parquet, not through Hudi | `concepts/query-types` |

## Choosing

- Leave the metadata table on for any table with more than a few partitions. Its benefit grows with partition count.
- Range and inequality filters on a few known columns: column statistics on those columns plus clustering sorted on them.
- Point lookups on the record key: record index. On another column: secondary index.
- Filters on a function of a column: expression index.
- Before tuning skipping, confirm which filters the queries really use. An index nobody filters on costs every commit and returns nothing.

## Related

`concepts/partitioning`, `concepts/query-types`, `concepts/file-layout`,
`indexes/read-side`, `indexes/metadata-table`, `table-services/clustering`,
`table-services/compaction`, `table-services/indexing`, `operating/health-signals`.
