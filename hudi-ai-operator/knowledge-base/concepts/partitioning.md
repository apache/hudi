---
topic: concepts/partitioning
answers:
  - What is partitioning for in Hudi, and should my table be partitioned?
  - What do hive-style partitioning and URL encoding change?
  - How many partitions is too many?
  - Can I change the partition columns or granularity of an existing table?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/sql_ddl.md @ asf-site ba7e6f79f7
  - HoodieTableConfig.java, KeyGeneratorOptions.java, HoodiePartitionMetadata.java, FileSystemBackedTableMetadata.java, HoodieWriterUtils.scala, HoodieCatalogTable.scala, HoodieFileIndex.scala, FlinkOptions.java, HoodieTableFactory.java, StreamSync.java, HoodieAppendHandle.java @ master
  - hudi-ai-operator/skills/hudi-architect/references/decision-tables.md (Partitioning), warnings.md (Partitioning warnings)
used_by: [layout-tuning, workload-classification, key-design, partitioning, partition-design, partition-detail]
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

# Partitioning

## Always true

- A partition is a folder under the table base path. Every file group belongs to exactly one partition.
- The partition fields are recorded in `hoodie.properties` as `hoodie.table.partition.fields`. A table with no partition fields is non-partitioned and keeps all files directly under the base path.
- The partition path of a record is computed by the key generator at write time from the partition fields. Hudi does not derive it from the folder a file happens to sit in.
- Partition columns are also stored inside the data files by default (`hoodie.datasource.write.drop.partition.columns` = `false`).
- Each partition folder holds a `.hoodie_partition_metadata` file. Storage listing uses it to tell a partition from an ordinary folder.
- The partition scheme of an existing table cannot be changed in place. There is no ALTER path.

## What it is for

Partitioning groups records that are read together so a query with a filter on the partition column lists and reads only the matching folders (partition pruning). It also bounds the work of partition-scoped operations: non-global indexes look up a key only inside its partition, and compaction, clustering and cleaning plan per
partition. It does not sort data inside a partition and does not help a filter on any other column; that is the job of column statistics and the read-side indexes (`reading/read-path-and-skipping`, `indexes/read-side`).

## Where it applies

Both table types, all engines. The partition scheme is a table property, so every writer and reader of the table sees the same one.

## Partitioned against non-partitioned

| | Partitioned | Non-partitioned |
|---|---|---|
| Declared by | `PARTITIONED BY (...)` in SQL; `hoodie.datasource.write.partitionpath.field` on a DataFrame or Flink write | No partition clause or field |
| Layout | `<base>/<partition path>/<files>` | `<base>/<files>` |
| Record uniqueness | Per partition with a non-global index, table-wide with a global index (`indexes/write-side`) | Table-wide |
| Pruning | By partition filter, then by statistics | By statistics and indexes only |

Non-partitioned suits a table that stays small (rule of thumb: under about 500 GB over two to three years) and is read by point lookup, join or full scan. Above that, partition; by date at daily granularity if there is no natural filter.

## Path format settings

| Setting | Declared default | Effect |
|---|---|---|
| `hoodie.datasource.write.hive_style_partitioning` | `false` | `true` writes folders as `column=value`; `false` writes the value only |
| `hoodie.datasource.write.partitionpath.urlencode` | `false` | `true` escapes characters in the value that are unsafe in a path (for example `/` and `:`) |
| `hoodie.datasource.write.slash.separated.date.partitioning` | `false` | One date field written as `yyyy/MM/dd` (1.2.0 and later). Requires a single partition field and cannot be combined with hive-style |

Effective default per writer:

| Writer | Hive-style | URL encoding |
|---|---|---|
| Table created with Spark SQL `CREATE TABLE` | `true` (set by the create command) | `false` |
| Spark DataFrame write that creates the table | `false` | `false` |
| Flink | `false`; on an existing table the stored value when the option is not set | `false` |
| Hudi Streamer | `false` | `false` |

The settings are saved in `hoodie.properties` at creation. Spark SQL writes read them back from there, and a `CREATE TABLE` over an existing path fails on a different value. A Spark DataFrame write that passes a different value than the stored one fails with `Config conflict` (not with `SaveMode.Overwrite`). Whether Flink rejects a different value is
to verify; treat them as fixed at creation. A null or empty partition value goes to the folder `__HIVE_DEFAULT_PARTITION__`.

## Granularity

Choose the partition column from what readers filter on, not from data volume.

1. Readers filter on a low-cardinality dimension: partition by it.
2. Readers filter on time (recent days, incremental pulls): partition by date.
3. Readers scan or do point lookups with no aligned filter: consider non-partitioned.

Time granularity: daily by default; monthly when daily gives too many partitions; hourly only above about 10 GB per hour with readers that need hourly pruning.

Project the partition count over the life of the table, not the retention window: `distinct values of the business dimension x time buckets since the first commit`. Cleaning removes old file versions, never old partitions.

| Projected partitions | Guidance (design rule of thumb, not a code limit) |
|---|---|
| Under 10,000 | Fine |
| 10,000 to 50,000 | The `files` partition of the metadata table grows and listing gets expensive. Coarsen or drop a dimension |
| Over 50,000 | Known failure mode. Do not proceed |

Cost of too many small partitions: every partition has at least one file group, so data spreads over many small files; listing, planning and the in-memory file system view grow with partition count for writers and readers; each write fans out wider. Well under 100 MB per partition at steady state means the scheme is too fine.

Do not partition by a business identifier (`*_id`, UUID). Partition by date and serve the identifier filter with data skipping, a secondary index or a bucket index.

## Changing the scheme of an existing table

A Spark write whose partition field differs from `hoodie.table.partition.fields` fails with `Config conflict(key current value existing value): PartitionPath: ...`. The check is skipped for `SaveMode.Overwrite`, which replaces the table.

Alternatives:

- **Expression index.** A `column_stats` index on a function of a column, for example the date of a timestamp. Queries filtering on that expression skip files as if the table were partitioned by it; the layout does not change. Created and used from Spark (Flink to verify). See `indexes/read-side`.
- **New table.** Create a table with the new scheme and rewrite the data into it (`changing/migration`). The only way to change the physical layout.
- Do not plan to start fine and coarsen later: mixed granularity gives mixed file sizes and uneven tasks for queries that span the boundary.

## Partition pruning

Spark passes partition filters to Hudi's file index, which lists only the matching partitions (`hoodie.datasource.read.file.index.listing.mode` = `lazy` by default). They show as `PartitionFilters: [...]` on the scan in a Spark plan. With no partition
filter, a partition statistics index can still drop partitions using filters on other columns. Detail in `reading/read-path-and-skipping`.

## The partition metadata file

`.hoodie_partition_metadata` is written by the first write handle that opens a file in the partition, before the data file, if it is not there yet. It records the commit that created the partition (`commitTime`) and the folder depth below the base path (`partitionDepth`). It is a properties file by default; `hoodie.partition.metafile.use.base.format` = `true`
writes it in the base file format instead.

## Looks wrong but is fine

- Folders named `2026/08/25` on a table with one date partition column: slash-separated date partitioning or a timestamp-based key generator.
- Folder names with `%3A` or `%2F`: URL encoding is on.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Filter on a column does not reduce the scan | Table is partitioned by a different column than readers filter on | `reading/read-path-and-skipping` |
| Catalog shows three partition columns for one date | `yyyy/MM/dd` style paths synced with the default partition extractor, which reads each path segment as a column | `changing/catalog-sync` |
| Write fails with `Config conflict ... PartitionPath` | Write states a partition field different from the table's | this topic |
| Many small files, slow planning, driver memory pressure | Too many partitions for the data volume | `operating/sizing-and-memory`, `table-services/clustering` |
| Same key appears in two partitions | Partition value of a record changed and the index is not global | `indexes/write-side` |

## Choosing

- Start from the dominant read filter. If there is none and the table is small, do not partition.
- Pick the coarsest granularity that meets the pruning need.
- Check the projected partition count and the data per partition before creating the table. This choice is fixed.
- A second pruning dimension later: an expression index or column statistics, not a new partition column.

## Related

`concepts/file-layout`, `concepts/keys-and-merging`, `reading/read-path-and-skipping`, `indexes/read-side`, `indexes/metadata-table`, `designing/by-workload`, `changing/in-place-changes`, `changing/migration`, `changing/catalog-sync`.
