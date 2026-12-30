---
topic: indexes/metadata-table
answers:
  - What is the metadata table and what does it hold?
  - Which metadata table partitions are on by default for my writer?
  - How do I tell that the metadata table is out of step with the data table?
  - How is the metadata table, or one index in it, dropped and rebuilt?
applies_to: Hudi 1.x, table versions 8 and 9. On table version 6 the partitions are files, column_stats, bloom_filters and record_index only.
sources:
  - website/docs/metadata.md, metadata_indexing.md @ asf-site ba7e6f79f7
  - HoodieMetadataConfig.java, MetadataPartitionType.java, HoodieTableMetadataUtil.java, HoodieMetadataWriteUtils.java, HoodieBackedTableMetadataWriter.java, HoodieBackedTableMetadataWriterTableVersionSix.java, HoodieTable.java, HoodieTableConfig.java, FlinkOptions.java, HoodieIndexer.java, HoodieMetadataTableValidator.java, MetadataCommand.java (hudi-cli), Spark SQL procedures @ master
  - hudi-optimizer CAP-007; hudi-mdt-health checks; hudi-rca 026
used_by: [table-config, metadata-check, index-check, failure-classification, table-service-check, metadata-table-activity, metadata-debugger, metadata-table-maintenance]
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

# Metadata table

## Always true

- The metadata table is a Hudi merge-on-read table stored inside the data table at
  `<base path>/.hoodie/metadata`. It has its own `.hoodie` folder and timeline.
- Its base files are HFiles, and each kind of metadata is one partition of it.
- The `files` partition always exists when the metadata table exists. Every other
  partition is an optional index.
- The list of partitions that are built and usable is the data table's
  `hoodie.table.metadata.partitions` property in `hoodie.properties`. Partitions
  still being built are in `hoodie.table.metadata.partitions.inflight`.
- Users do not write to it. The data table writer updates it as part of every commit
  and runs its compaction, cleaning and archival.

## What it is for

It replaces file listing on storage with a lookup (`files` partition), and it holds
the indexes that queries and writers use (`indexes/read-side`, `indexes/write-side`).
It does not hold user data, and dropping it loses no data: everything in it can be
rebuilt from the data table.

## Partitions

| Partition | Holds | Writer setting | Default |
|---|---|---|---|
| `files` | Partition list, and the files in each partition | `hoodie.metadata.enable` (Flink: `metadata.enabled`) | `true` on Spark and Flink, `false` on the Java client |
| `column_stats` | Per file, per column: min, max, null and value counts | `hoodie.metadata.index.column.stats.enable` | `true` on Spark; `false` on Flink and Java |
| `partition_stats` | Column statistics per partition | `hoodie.metadata.index.partition.stats.enable` | `true`, effective only with column stats on and a partitioned table |
| `record_index` | Record key to file group (global or partitioned form) | `hoodie.metadata.global.record.level.index.enable` or `hoodie.metadata.record.level.index.enable` | `false` |
| `bloom_filters` | Bloom filter of each base file | `hoodie.metadata.index.bloom.filter.enable` | `false` |
| `secondary_index_<name>` | Non-key column value to record key | Created with SQL `CREATE INDEX`, or by a writer with `hoodie.metadata.index.secondary.enable`, a secondary column and the global record-level index all set. Once built, every writer with the metadata table on updates it | Switch `true` on Spark and Java, `false` on Flink; no index until created |
| `expr_index_<name>` | Statistics or bloom filters over an expression | Created with SQL `CREATE INDEX ... USING column_stats / bloom_filters`; `hoodie.metadata.index.expression.enable` | Switch `false`; `CREATE INDEX` builds one regardless, and later writers update it with the switch left `false`, because a built partition is listed in table config |

Column and partition statistics are not built when the base file format is Lance.

## How it stays in step with the data table

- Each data table action (commit, delta commit, clean, rollback, restore, replace)
  is applied to the metadata table as a delta commit with the same instant time,
  before the action is marked complete on the data timeline.
- A metadata delta commit whose data table instant never completed is ignored by
  readers and removed when that instant is rolled back.
- With `hoodie.metadata.index.async=false` (the default), a writer that finds an
  enabled partition missing builds it inline before its next write. On a large table
  that first write can take a long time. With `true`, the writer leaves the build to
  the indexer (`table-services/indexing`).
- With `hoodie.metadata.auto.delete.partitions=true` (the default, since 1.2.0), a
  writer whose configuration has a partition disabled deletes that partition, and a
  writer with `hoodie.metadata.enable=false` deletes the whole metadata table. All
  writers of a table must therefore agree on these settings. Secondary and
  expression index partitions are exempt: only `DROP INDEX` removes them.

## Its own table services

| Service | Behaviour | Setting |
|---|---|---|
| Compaction | Run by the data table writer after its commit, once enough delta commits exist | `hoodie.metadata.compact.max.delta.commits` (default `10`; Flink `metadata.compaction.delta_commits`, default `10`) |
| Cleaning | Run by the data table writer. Retention is derived from the data table's cleaning policy | `hoodie.metadata.derive.from.datatable.clean.policy` (default `true`, since 1.2.0) |
| Archival | Triggered by the data table writer, not on a separate schedule | none to set |
| Log compaction | Optional | `hoodie.metadata.log.compaction.enable` (default `false`) |

On table versions 8 and 9, compaction of the metadata table covers only what is
older than the earliest data table instant that is still pending but already written
to the metadata table. Delta commits after that instant stay uncompacted until it
completes or is rolled back. The cap `hoodie.metadata.max.deltacommits.when_pending`
(default `1000`) is enforced only by the table version 6 writer.

Record-level index file group counts are fixed when the partition is first built:
global `hoodie.metadata.global.record.level.index.min.filegroup.count` (`10`) and
`.max.filegroup.count` (`10000`; Flink uses a minimum of `8` when unset); partitioned
`hoodie.metadata.record.level.index.min.filegroup.count` (`1`) and
`.max.filegroup.count` (`10`); `hoodie.metadata.record.index.max.filegroup.size` (1 GB).

## What working looks like

- `.hoodie/metadata` exists, with one folder per partition named as above.
- The latest completed instant on the metadata timeline matches the latest completed
  instant on the data timeline, or trails only by a write in progress.
- A `commit` (compaction) appears on the metadata timeline about every 10 delta
  commits.
- Spark SQL: `CALL show_metadata_table_partitions(table => 't')` and
  `CALL show_metadata_table_stats(table => 't')` return rows.
  hudi-cli: `metadata list-partitions`, `metadata stats`.

## Looks wrong but is fine

- No metadata table on a table written only by the Java client. It is off there.
- No `column_stats` on a Flink-written table, no `partition_stats` on an
  unpartitioned table.
- More instants on the metadata timeline than commits on the data timeline. Cleans,
  rollbacks and table services each add one.
- The metadata table one instant behind while a write is running.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| A completed data table write is newer than the latest metadata instant, with no writer running | A write did not reach the metadata table. A later write does not replay it; confirm with the validator | hudi-mdt-health `mdt-sync`; failure pattern 026 |
| Queries miss files, or list files that are gone | Metadata listing differs from storage | failure pattern 026 (classify the direction before rebuilding) |
| Validator reports `Validation of latest file slices for partition ... failed` or `Validation of record index content failed` | Same | failure pattern 026 |
| `HoodieMetadataException: Failed to retrieve files in partition` | Metadata table unreadable or inconsistent | failure pattern 026 |
| Metadata table has far more than 10 delta commits since its last compaction | A pending data table instant from a dead writer, already written to the metadata table, is holding compaction back | hudi-mdt-health `mdt-compaction`; `table-services/rollback-and-savepoints`. Do not rebuild for this |
| An index partition disappeared | A writer without that index enabled ran with auto delete on | this topic |
| Record-level index lookups slow, file groups far above 1 GB | Index built with too few file groups | hudi-mdt-health `record-index`; drop, fix sizing, rebuild |
| First write after enabling an index takes hours | Inline build of the new partition | `table-services/indexing` |

To check consistency, run `HoodieMetadataTableValidator` (hudi-utilities) with flags
such as `--validate-latest-file-slices`, `--validate-latest-base-files`,
`--validate-all-column-stats`, `--validate-record-index-content`. Pass the base path
with its scheme (`s3://`, `hdfs://`, `file:///`). The Spark SQL procedure
`validate_metadata_table_files` and hudi-cli `metadata validate-files` compare file
listings only.

## Dropping and rebuilding

| Scope | How |
|---|---|
| Whole metadata table, drop | Spark SQL `CALL delete_metadata_table(table => 't')`; hudi-cli `metadata delete` |
| Whole metadata table, build | Spark SQL `CALL create_metadata_table(table => 't')` when none exists, `CALL init_metadata_table(table => 't')`; hudi-cli `metadata create`, `metadata init`. A writer with `hoodie.metadata.enable=true` also builds it on its next write |
| One index, drop | `HoodieIndexer --mode dropindex --index-types <TYPE>`; SQL `DROP INDEX name ON t`; writer setting `hoodie.metadata.index.drop=<partition name>`; hudi-cli `metadata delete-record-index` for the record-level index |
| One index, build | `HoodieIndexer --mode scheduleAndExecute --index-types <TYPE>`; SQL `CREATE INDEX`; or enable it on the writer and let the next write build it inline |

Stop all writers before dropping or rebuilding the whole metadata table. A rebuild
drops every index partition; each must be enabled again to come back. A rebuild does
not fix the case where the metadata table lists files that storage no longer has
(failure pattern 026).

## Choosing

- Leave it on for Spark and Flink tables. On a very small, unpartitioned table its
  write overhead can exceed the listing it saves (CAP-007).
- Turn on only the index partitions a writer or query will use. Each adds work to
  every commit.
- With several writers, set `hoodie.metadata.auto.delete.partitions=false` so that
  one misconfigured writer cannot delete an index.
- Adding an index to a large live table: build it with the indexer, not inline.

## Related

`indexes/read-side`, `indexes/write-side`, `table-services/indexing`,
`table-services/compaction`, `table-services/cleaning`, `table-services/archival`,
`concepts/timeline`, `writing/concurrency-control`, `lists/failure-patterns`.
