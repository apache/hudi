---
topic: indexes/read-side
answers:
  - What lets a query skip files or partitions in a Hudi table?
  - Which read-side indexes are on by default, and how do I turn the others on?
  - What must be set on the reader for an index to be used?
  - Why is my query not pruning even though the index exists?
applies_to: Hudi 1.x, table versions 8 and 9. Partition stats, secondary and expression indexes need 1.0.0 or later and are not available on table version 6.
sources:
  - website/docs/indexes.md, metadata.md, metadata_indexing.md, sql_ddl.md @ asf-site ba7e6f79f7
  - HoodieMetadataConfig.java, MetadataPartitionType.java, DataSourceOptions.scala, HoodieFileIndex.scala and the *IndexSupport.scala classes, HoodieSparkIndexClient.java, HoodieIndexUtils.java, FlinkOptions.java @ master
  - hudi-optimizer CAP-004, CAP-005
used_by: [table-config, read-performance-analysis, index-check, design-review, index-inventory]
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

# Read-side indexes

## Always true

- Every read-side index is a partition of the metadata table. With the metadata
  table off on the reader, none of them is used. See `indexes/metadata-table`.
- An index is used only if it is listed in `hoodie.table.metadata.partitions` in
  `hoodie.properties`. A partition still being built is not used.
- Indexes only remove files or partitions from the scan. They never change the
  result of a query.
- An index helps only when the query filters on the indexed column or expression.
- These are separate from the index the writer uses to locate records
  (`indexes/write-side`). Only the record-level index serves both.

## What it is for

Without an index a query lists the partitions that match partition filters and reads
every file in them. The indexes below let the planner drop files (and, for partition
stats, whole partitions) whose contents cannot match the filter, before any data file
is opened. This is called data skipping.

## The indexes

| Index (metadata partition) | Purpose | Enabled by (writer) | Default |
|---|---|---|---|
| Column statistics (`column_stats`) | Min, max, null count and value count per column per file. Prunes files on range and equality filters | `hoodie.metadata.index.column.stats.enable` | Spark: `true`. Flink and Java: `false` (the declared default) |
| Partition statistics (`partition_stats`) | The same statistics rolled up per partition. Prunes partitions on filters over non-partition columns | `hoodie.metadata.index.partition.stats.enable` | `true`, but effective only when column stats is on and the table is partitioned. So on with Spark, off with Flink |
| Bloom filters (`bloom_filters`) | The bloom filter of each base file's record keys, stored centrally. Prunes files on record key equality; also usable by the bloom write index (`hoodie.bloom.index.use.metadata`, default `false`) | `hoodie.metadata.index.bloom.filter.enable` | `false` |
| Record-level index (`record_index`) | Record key to file group. Point lookups (`=` and `IN` on the record key) read only the files that hold the keys | `hoodie.metadata.global.record.level.index.enable` (global) or `hoodie.metadata.record.level.index.enable` (partitioned); or SQL `CREATE INDEX record_index ON t (key_col)` | `false` |
| Secondary index (`secondary_index_<name>`) | Value of a non-key column to record keys, resolved to files through the record-level index | SQL `CREATE INDEX idx ON t (col)`; or `hoodie.metadata.index.secondary.column` on the writer | No index exists until one is created. The switch `hoodie.metadata.index.secondary.enable` defaults to `true` on Spark and Java, `false` on Flink |
| Expression index (`expr_index_<name>`) | Column statistics or bloom filters over a function of a column, for example `from_unixtime(ts, 'yyyy-MM-dd')` | SQL `CREATE INDEX idx ON t USING column_stats(col) OPTIONS(expr='...')` or `USING bloom_filters(col) OPTIONS(expr='...')` | None until created. Spark SQL only |

Notes that hold for each:

- Column statistics cover the columns in
  `hoodie.metadata.index.column.stats.column.list`. If that is not set, the first `32`
  columns of the schema are covered
  (`hoodie.metadata.index.column.stats.max.columns.to.index`).
- Column and partition statistics are not built for tables whose base files are in
  the Lance format.
- A secondary index needs the record-level index. `CREATE INDEX` fails with "Record
  index is required for secondary indexes but is not enabled" otherwise. A writer
  builds a new one only with the global record-level index enabled in its
  configuration; once built, every writer with the metadata table on updates it.
  The code allows only string, integer, float, double, timestamp and date columns.
  The website also requires a primary key and `COMMIT_TIME_ORDERING` merge mode;
  the index creation code does not check the merge mode.
- A record index created through SQL must be named `record_index`.
- `SHOW INDEXES FROM t` lists indexes; `DROP INDEX idx ON t` removes one.
- Secondary and expression indexes are not maintained by Flink writers (code comment
  in the Flink metadata writer: not supported yet).

## What the reader must set

| Reader | Settings | Default |
|---|---|---|
| Spark (DataFrame, SQL) | `hoodie.metadata.enable` and `hoodie.enable.data.skipping` | Both `true`. Nothing to set for a default reader |
| Flink | `metadata.enabled` and `read.data.skipping.enabled` | `metadata.enabled` is `true`; `read.data.skipping.enabled` is `false`, so data skipping must be turned on per table or query |
| Other engines (Trino, Presto, Hive, and so on) | Depends on the connector | To verify per engine; do not assume the Spark behaviour |

Further reader facts, Spark:

- There is no per-index switch on the reader. With data skipping on, the planner
  uses whichever of these indexes are available for the filters in the query.
- Partition statistics are skipped for a time travel query older than the latest
  commit, because they describe the latest snapshot.
- The bucket index also prunes files on record key equality at read time with no
  metadata partition (`hoodie.bucket.index.query.pruning`, default `true`, simple
  engine only, and the reader must be given `hoodie.index.type=BUCKET`).
- Flink record-level index lookups are used for up to
  `read.data.skipping.rli.keys.max.num` keys (default `8`).

## What working looks like

- `hoodie.table.metadata.partitions` lists the index, and
  `hoodie.table.metadata.partitions.inflight` does not.
- `SHOW INDEXES` returns the secondary and expression indexes that were created.
- A filtered query reads fewer files than the partition holds. In Spark this shows as
  a lower "number of files read" on the scan node than the file count of the pruned
  partitions.

## Looks wrong but is fine

- Column statistics exist but a query reads every file. The data has no locality on
  the filter column, so every file's min to max range contains the value. This is a
  layout matter (`table-services/clustering`), not an index fault.
- No `partition_stats` partition on an unpartitioned table.
- No `column_stats` on a table written only by Flink. It is off by default there.
- `hoodie.metadata.index.secondary.enable=true` with no secondary index. The switch
  permits secondary indexes; it does not create one.
- An expression index that does not prune a filter on the raw column. It is used only
  when the query uses the same expression.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| No pruning at all from Flink | `read.data.skipping.enabled` left at `false` | this topic |
| No pruning from Spark, index partition exists | Reader set `hoodie.metadata.enable=false` or `hoodie.enable.data.skipping=false`; filter column outside the first 32 columns or the column list; filter wraps the column in a function | this topic |
| Pruning stopped after a writer change | A writer without the index enabled dropped the partition (`hoodie.metadata.auto.delete.partitions`, default `true`, since 1.2.0; before that always). Secondary and expression index partitions are exempt | `indexes/metadata-table` |
| Point lookup on the record key scans the table | No `record_index` partition, or the filter is not `=` or `IN` on the full record key | `indexes/write-side` |
| `CREATE INDEX` fails asking for a lock provider | When the metadata table exists the command runs with optimistic concurrency control, so `hoodie.write.lock.provider` must be set in the session (`InProcessLockProvider` is enough with no other writer) | `table-services/indexing` |
| Secondary index lookups stop working after a writer change | A writer without the record-level index enabled deleted `record_index` (auto delete), which secondary lookups need. The secondary partition itself is removed only by `DROP INDEX` | `indexes/metadata-table` |
| Commits slower after adding indexes | Each index adds a metadata table write to every commit; wide tables with all columns in column stats are the common case | CAP-004 |
| Query results differ with data skipping on and off | Index out of step with the data table | `indexes/metadata-table`, failure pattern 026 |

## Choosing

- Spark tables already have column and partition statistics. Check that they prune
  before adding anything: sort or cluster on the filter columns first.
- Wide table, few filter columns: set the column list to those columns.
- Lookups by record key: the record-level index. It also serves the writer.
- Repeated lookups on one high-cardinality non-key column: a secondary index. A
  low-cardinality column gains nothing.
- Filters on a function of a column (date of a timestamp, lower-cased string): an
  expression index on that function.
- Equality on record key without a record-level index: the bloom filters index is a
  cheaper, coarser option.
- Flink-only table: turn on column stats on the writer and data skipping on the
  reader explicitly, or nothing is pruned.

## Related

`indexes/metadata-table`, `indexes/write-side`, `table-services/indexing`,
`table-services/clustering`, `concepts/query-types`, `concepts/file-layout`.
