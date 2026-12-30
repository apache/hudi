---
topic: concepts/file-layout
answers:
  - What are file groups, file slices, base files and log files?
  - How do I read a Hudi data file name?
  - Where does an update land on storage for each table type?
  - What is the latest file slice, and what is in the .hoodie folder?
applies_to: Hudi 1.x, table versions 8, 9 and 10; version 6 and version 10 differences are called out
sources:
  - website/docs/table_format.md, hudi_stack.md @ asf-site ba7e6f79f7
  - FSUtils.java, HoodieLogFile.java, FileSlice.java, HoodieFileGroup.java, HoodieTableMetaClient.java, HoodieTableConfig.java, HoodiePartitionMetadata.java, HoodieStorageConfig.java, HoodieCompactionConfig.java, HoodieBackedTableMetadataWriter.java, HoodieFileFormat.java, BucketIdentifier.java, HoodieAppendHandle.java @ master
used_by: [table-config, table-layout, layout-tuning, storage-footprint, commit-detail, data-correctness-debugger, read-performance-analysis]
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

# File layout

## Always true

- A table is a base path. Data sits in partition folders under it; all table metadata sits in `.hoodie/` under it.
- Inside a partition, records are grouped into file groups. A file group is identified by a file id, and a record key stays in the same file group until clustering or an overwrite moves it.
- A file group is a sequence of file slices. A file slice is one base file plus the log files written after it.
- Data files are never changed in place. A write adds a new base file or new log blocks; old versions stay until the cleaner deletes them.
- A file on storage is part of the table only if a completed instant on the timeline refers to it. Files of failed or running writes are ignored by readers.
- A query reads the latest file slice of each file group, as of the instant it reads at.

## The hierarchy

| Level | What it is | On storage |
|---|---|---|
| Table | Base path | `<base path>/` |
| Partition | One value of the partition path. A table without partition fields has a single empty partition | A folder path under the base path, holding a `.hoodie_partition_metadata` file. Data files of a non-partitioned table sit directly in the base path |
| File group | All versions of one set of records | No folder. Files that share a file id |
| File slice | One version of a file group | One base file and zero or more log files |
| Base file | Full records, columnar. Parquet by default (`hoodie.table.base.file.format` = `PARQUET`; ORC and HFile also exist, Lance since 1.2.0, Vortex since 1.3.0 on Spark only) | `<file id>_<write token>_<instant time>.parquet` |
| Log file | Changes against the base file: data blocks (inserts and updates), delete blocks, command blocks. Merge-on-read only | Versions 6 to 9: `.<file id>_<instant time>.log.<version>_<write token>`. Version 10 (the default for new tables on master) writes native log files: `<file id>_<write token>_<instant time>_<version>.log.<format>`, for example `.log.parquet`, with no leading dot |

## Reading a file name

- **File id:** a UUID followed by `-<number>`, for example `3f6c1a9e-2b47-4d0a-9c61-7a1e5d2b8f10-0`. Bucket indexes put the bucket number, zero-padded to 8 digits, in place of the first 8 characters, for example `00000012-2b47-4d0a-9c61-7a1e5d2b8f10-0`.
- **Write token:** `<task partition id>-<stage id>-<task attempt id>` of the task that wrote the file, for example `12-45-3301`. Two base files with the same file id and instant time but different tokens come from task retries; only the one the commit refers to counts.
- **Instant time:** the requested time of the instant that wrote the file. It ties the file to the timeline.
- **Base file example:** `3f6c1a9e-2b47-4d0a-9c61-7a1e5d2b8f10-0_12-45-3301_20261218093000123.parquet`
- **Log file example, versions 6 to 9:** `.3f6c1a9e-2b47-4d0a-9c61-7a1e5d2b8f10-0_20261218093500456.log.1_3-51-3410`. The name starts with a dot, so many listing tools hide it.
- **Log file example, version 10:** `3f6c1a9e-2b47-4d0a-9c61-7a1e5d2b8f10-0_3-51-3410_20261218093500456_1.log.parquet`. No leading dot. A table upgraded from version 9 can hold both kinds until compaction; version 10 readers read both.
- In table versions 8 and 9 the instant time in a log file name is the delta commit that wrote the log file. In version 6 it is the instant time of the base file of the slice the log file belongs to.

## How updates land

| | Copy-on-write | Merge-on-read |
|---|---|---|
| Update or delete | New base file in the same file group: same file id, new instant time. The whole file is rewritten | New log file, or new blocks, in the same file group |
| Insert | New file group, or added to a small file group (which rewrites its base file) | Same as copy-on-write on Spark with the default index. Into a log file when the index can index log files (for example the Flink state index) |
| File slices per file group | One per write that touched it | One per compaction, plus the first |
| Compaction | Does not apply | Merges a slice's base and log files into a new base file, which starts the next slice |
| Clustering, overwrite | Writes new file groups with new file ids and marks the old ones replaced | Same |

Small-file handling on write uses `hoodie.parquet.small.file.limit` (default 104857600,
100 MB) and `hoodie.parquet.max.file.size` (default 125829120, 120 MB): base files
below the limit receive new inserts until they reach the maximum. `bulk_insert`
does not do this. See `concepts/write-operations`.

## Latest file slice

The latest file slice of a file group is its newest completed base file together
with all completed log files written after that base file. When the file group has
no base file yet, it is the log files alone.

- A snapshot query merges base and log files of the latest slice. A read-optimized query reads only its base file.
- A time travel or incremental query picks slices as of an earlier instant, which works only while the cleaner has kept them.
- In table versions 8 and 9 a log file belongs to a slice by completion time: log files whose delta commit completed before the next base file's instant was requested stay with the older slice. This is what lets writes continue while a compaction is pending.
- File groups replaced by clustering or an overwrite have no latest slice for current queries, even though their files are still on storage.

## The `.hoodie` folder

| Path | Contents |
|---|---|
| `.hoodie/hoodie.properties` | Table properties: name, type, table version, record key, partition and ordering fields, key generator, merge mode, base file format, enabled metadata table partitions. Written at creation; a few keys change later (table version on upgrade, metadata partitions) |
| `.hoodie/timeline/` | Active timeline, one file per instant state. `history/` below it is the archived timeline. Version 6: instant files directly under `.hoodie/`, archive under `.hoodie/archived/`. See `concepts/timeline` |
| `.hoodie/metadata/` | The metadata table: file listings and indexes. It is itself a merge-on-read Hudi table with its own `.hoodie/` folder. See `indexes/metadata-table` |
| `.hoodie/.temp/<instant time>/` | Markers of a running write: one entry per data file the write creates or appends to. Used to find and delete partial files on rollback and at commit. Removed when the write completes |
| `.hoodie/.heartbeat/` | One file per running writer instant, refreshed while the writer is alive. Written only when failed writes are cleaned lazily (`hoodie.clean.failed.writes.policy` = `LAZY`), to tell a dead writer from a live one |
| `.hoodie/.aux/` | Auxiliary files, for example the bootstrap index |
| `.hoodie/.schema/`, `.hoodie/.index_defs/`, `.hoodie/.locks/`, `.hoodie/.bucket_index/` | Schema history, index definitions, storage-based lock files, bucket index metadata. Present only when the feature is used |

## What working looks like

- File groups with base files near the target size (120 MB by default) and few very small ones.
- Copy-on-write: per file group, a handful of base files with different instant times; the count follows the cleaner's retention.
- Merge-on-read: per file group, a base file and a number of log files that stays near the compaction trigger.
- `.hoodie/.temp/` holds folders only for writes that are running.

## Looks wrong but is fine

- Several base files with the same file id in one partition. They are versions; queries read the newest committed one.
- Storage use well above the live data size. The difference is older slices and replaced file groups waiting for the cleaner.
- A file group with log files and no base file. Inserts went to log files and compaction has not run yet.
- Data files that no completed instant refers to, shortly after a failed write. Rollback removes them.
- Partition folders without `key=value` names. Hive-style naming is off by default (`hoodie.datasource.write.hive_style_partitioning` = `false`), except for tables created with Spark SQL `CREATE TABLE`, which turns it on.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Very many small base files | `bulk_insert` or high insert parallelism with no clustering; or too many partitions for the data volume | `table-services/clustering`, `concepts/partitioning` |
| Many log files per file slice | Compaction behind or not running | `table-services/compaction` |
| Old base file versions never go away | Cleaning off, failing, or held by a savepoint | `table-services/cleaning`, `operating/storage-retention` |
| Folders pile up under `.hoodie/.temp/` | Writers die before cleanup and nothing rolls the instants back | `table-services/rollback-and-savepoints` |
| A reader that lists folders directly returns duplicates or uncommitted rows | It ignores the timeline and reads every base file version | `reading/read-path-and-skipping` |
| Table not recognized as Hudi | `.hoodie/hoodie.properties` missing or unreadable (a `hoodie.properties.backup` may be present after an interrupted update) | `changing/table-versions` |

## Related

`concepts/timeline`, `concepts/table-types`, `concepts/partitioning`,
`concepts/keys-and-merging`, `table-services/compaction`, `table-services/cleaning`,
`table-services/clustering`, `indexes/metadata-table`.
