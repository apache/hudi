---
topic: iceberg/write-properties
answers:
  - Which Iceberg table properties control file size, compression and write behaviour, and what are the defaults?
  - How are commit retries, isolation level and snapshot retention configured?
  - Where is write behaviour stored for an Iceberg table, compared with Hudi?
applies_to: Apache Iceberg 1.12.0 (the release that iceberg.apache.org/docs/latest describes on 2026-12-18); PyIceberg 0.12.0 where noted. Table format versions 2 and 3.
sources:
  - iceberg docs/docs/configuration.md, spark-configuration.md, spark-writes.md, maintenance.md @ tag apache-iceberg-1.12.0
  - iceberg-python mkdocs/docs/configuration.md, pyiceberg/table/__init__.py @ tag pyiceberg-0.12.0
  - "iceberg Java source @ tag apache-iceberg-1.12.0: core TableProperties.java, TableMetadata.java, CatalogProperties.java; parquet Parquet.java; spark/v4.0 SparkWriteConf.java, SparkTableProperties.java, SparkWriteOptions.java, SparkSQLProperties.java, SparkWriteUtil.java, source/SparkWrite.java"
used_by: [config-review, file-size-check, write-performance-analysis, table-service-tuning]
last_verified: 2026-12-18 against the documentation and the Iceberg Java source at apache-iceberg-1.12.0 (items marked "to verify" are settled by neither)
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

# Iceberg write properties

## Always true

- Most write behaviour is stored as table properties in the table metadata file. Every engine that writes the table reads the same values. In Hudi much of the same behaviour is writer configuration passed by each job (see `concepts/write-operations`).
- A property that is not set has the default of the library that writes. Defaults below are for the Java library (Spark, Flink); PyIceberg differs in places.
- In Spark the order of precedence is: DataFrame write option, then Spark session configuration, then table property.
- Changing a property affects files written afterwards. Existing files are not rewritten.
- `format-version` is reserved: it is used when creating or upgrading a table and is not kept as an ordinary property. Default `2`.

## What it is for

One place to read how a table will be written: how large files are, how they are
compressed, whether row-level changes rewrite files or add delete files, how commit
conflicts are retried, and how much history the table keeps by default.

## How it is set

| Where | How |
|---|---|
| Spark SQL | `ALTER TABLE t SET TBLPROPERTIES ('key'='value')`, or `TBLPROPERTIES` at `CREATE TABLE` |
| Catalog defaults | Catalog property `table-default.<key>` sets a default for new tables; `table-override.<key>` enforces a value |
| One write | DataFrame write option (for example `target-file-size-bytes`, `compression-codec`, `distribution-mode`, `isolation-level`) |
| Spark session | `spark.sql.iceberg.*` (for example `spark.sql.iceberg.distribution-mode`, `spark.sql.iceberg.compression-codec`) |

## File size, layout and compression

| Property | Default | What it controls |
|---|---|---|
| `write.format.default` | `parquet` | Data file format: parquet, avro or orc |
| `write.target-file-size-bytes` | 536870912 (512 MB) | Target data file size. Also the default target of `rewrite_data_files` |
| `write.delete.target-file-size-bytes` | 67108864 (64 MB) | Target delete file size |
| `write.parquet.row-group-size-bytes` | 134217728 (128 MB) | Parquet row group size |
| `write.parquet.page-size-bytes` | 1048576 (1 MB) | Parquet page size |
| `write.parquet.dict-size-bytes` | 2097152 (2 MB) | Parquet dictionary page size |
| `write.parquet.compression-codec` | `zstd`, written into the properties of every table created since 1.4.0. A table that lacks the property is written with `gzip` | zstd, brotli, lz4, gzip, snappy or uncompressed |
| `write.parquet.compression-level` | null | Codec level |
| `write.distribution-mode` | not set; the engine decides. Spark uses `range` when the table has a sort order, else `hash` when it is partitioned, else `none` | How rows are shuffled before writing: `none`, `hash` (by partition), `range` (by partition or sort key) |
| `write.delete.distribution-mode`, `write.update.distribution-mode`, `write.merge.distribution-mode` | not set | The same, per row-level command |
| `write.spark.fanout.enabled` | `false` in the docs. When it is not set, Spark uses the fanout writer for a table without a sort order and the clustered writer for a table with one | Spark fanout writer: no clustering of input needed, more memory |
| `write.object-storage.enabled` | `false` | Adds a hash component to file paths |

A file cannot be larger than the Spark task that writes it and cannot span a
partition, so files are often smaller than the target. The docs point to the
distribution mode and Spark adaptive execution settings for this, not to the target size.

## Row-level operations

| Property | Default | What it controls |
|---|---|---|
| `write.delete.mode` | `copy-on-write` | DELETE: rewrite data files, or `merge-on-read` (write delete files; format v2 and above) |
| `write.update.mode` | `copy-on-write` | The same for UPDATE |
| `write.merge.mode` | `copy-on-write` | The same for MERGE INTO |
| `write.delete.isolation-level` | `serializable` | `serializable` or `snapshot` for DELETE |
| `write.update.isolation-level` | `serializable` | The same for UPDATE |
| `write.merge.isolation-level` | `serializable` | The same for MERGE INTO |
| `write.delete.granularity` | `partition` in the core library and the docs; Spark uses `file` when it is not set | Scope of each generated delete file: `partition` or `file` |

The mode is per operation, not per table: one table can delete with merge-on-read and
merge with copy-on-write. This differs from Hudi, where copy-on-write or merge-on-read
is the table type (`concepts/table-types`). Under `serializable` a concurrent append
to the affected partitions fails the commit; under `snapshot` only conflicting deletes
do (wording from the PyIceberg docs; the Spark writer validates the same way). For
`DELETE`, `UPDATE` and `MERGE INTO`, Spark reads the mode and isolation properties from the table only.

## Commit behaviour

| Property | Default | What it controls |
|---|---|---|
| `commit.retry.num-retries` | 4 | Retries of a commit that lost the race, before failing |
| `commit.retry.min-wait-ms` | 100 | Minimum wait before a retry |
| `commit.retry.max-wait-ms` | 60000 (1 min) | Maximum wait before a retry |
| `commit.retry.total-timeout-ms` | 1800000 (30 min) | Total time allowed for retries |
| `commit.status-check.num-retries` | 3 | Checks whether a commit succeeded after the connection was lost, before failing with an unknown commit state |
| `commit.status-check.min-wait-ms` | 1000 (1 s) | Minimum wait between status checks |
| `commit.status-check.max-wait-ms` | 60000 (1 min) | Maximum wait between status checks |
| `commit.status-check.total-timeout-ms` | 1800000 (30 min) | Total time allowed for status checks |
| `commit.manifest-merge.enabled` | `true` (PyIceberg: `false`) | Merge manifests automatically on write |
| `commit.manifest.min-count-to-merge` | 100 | Manifests to accumulate before merging |
| `commit.manifest.target-size-bytes` | 8388608 (8 MB) | Target manifest size when merging |

## Retention

| Property | Default | What it controls |
|---|---|---|
| `history.expire.max-snapshot-age-ms` | 432000000 (5 days) | Default maximum snapshot age used when snapshots are expired |
| `history.expire.min-snapshots-to-keep` | 1 | Default minimum number of snapshots kept when snapshots are expired |
| `history.expire.max-ref-age-ms` | forever | Maximum age of branches and tags other than `main`. `main` never expires |
| `write.metadata.delete-after-commit.enabled` | `false` | Delete the oldest tracked metadata file after each commit |
| `write.metadata.previous-versions-max` | 100 | Number of previous metadata files tracked in the metadata log |
| `gc.enabled` | `true` | Allows expiring snapshots and removing orphan files |

The `history.expire.*` properties do not expire anything. They are the defaults that
`expire_snapshots` uses when it is called without arguments (`iceberg/maintenance`).

## Column statistics and bloom filters

| Property | Default | What it controls |
|---|---|---|
| `write.metadata.metrics.default` | `truncate(16)` | Metrics kept per column in manifests: `none`, `counts`, `truncate(length)` or `full` |
| `write.metadata.metrics.column.<col>` | not set | The same for one column |
| `write.metadata.metrics.max-inferred-column-defaults` | 100 | Maximum number of columns with metrics, counted in schema order |
| `write.parquet.bloom-filter-enabled.column.<col>` | not set | Write a Parquet bloom filter for the column |
| `write.parquet.bloom-filter-fpp.column.<col>` | 0.01 | False positive probability for that column |
| `write.parquet.bloom-filter-ndv.column.<col>` | not set | Expected distinct values for that column |
| `write.parquet.bloom-filter-max-bytes` | 1048576 (1 MB) | Maximum size of a bloom filter bitset |
| `write.parquet.bloom-filter-adaptive-enabled` | `false` | Size the filter from the actual distinct count, up to the maximum |

`truncate(16)` keeps counts plus lower and upper bounds, truncated to 16 for string
and binary columns only. `counts` keeps no bounds, so files cannot be skipped on
that column.

## Looks wrong but is fine

- `write.distribution-mode` absent from `SHOW TBLPROPERTIES`. The engine default applies.
- Files well under 512 MB on a partitioned table with small partitions or small tasks.
- Snapshots older than 5 days on a table where nobody runs `expire_snapshots`. The property is only a default for that procedure.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Commit fails after retries under concurrent writers | More contention than `commit.retry.num-retries` (4) absorbs, or a real conflict under `serializable` | `iceberg/catalogs` |
| No file skipping on a column | The column is past the first 100 (`max-inferred-column-defaults`), or its metrics mode is `none` or `counts` | this topic |
| Many `*.metadata.json` files | `write.metadata.delete-after-commit.enabled` left at `false` on a table with frequent commits | `iceberg/maintenance` |
| Reads slow after many updates | Merge-on-read modes with no delete file or data file rewriting | `iceberg/maintenance` |
| Same table, different file sizes or manifest counts per writer | A session or write option overrides the property, or a PyIceberg writer uses its own defaults | this topic |

## Choosing

- Leave file size and compression defaults unless files are measurably wrong; fix small files with distribution mode and compaction first.
- Use `merge-on-read` for frequent small updates or deletes and schedule the matching rewrites; keep `copy-on-write` for read-heavy tables with rare changes.
- Use `snapshot` isolation when concurrent appends to the same partitions are expected and acceptable.
- Raise `commit.retry.num-retries` for many concurrent writers before changing isolation.
- Turn on `write.metadata.delete-after-commit.enabled` for streaming tables.
- Set per-column metrics to `full` or a longer truncation for long string keys used in filters; set `none` for wide columns never filtered on.

## Related

`iceberg/maintenance`, `iceberg/catalogs`, `iceberg/hudi-managed-iceberg`,
`concepts/write-operations`, `concepts/table-types`, `writing/concurrency-control`.
