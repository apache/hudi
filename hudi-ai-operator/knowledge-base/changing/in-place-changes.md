---
topic: changing/in-place-changes
answers:
  - Can I change the record key, partitioning, table type or index of an existing table?
  - Why does my write fail with "Config conflict" after a config edit?
  - Which settings can I change between writes without touching the table?
applies_to: Hudi 1.x, table versions 8 and 9. The code read also has table version 10 (release 1.3.0); differences noted where seen
sources:
  - website/docs/sql_ddl.md, table_types.md, indexes.md @ asf-site ba7e6f79f7
  - HoodieWriterUtils.scala (validateTableConfig, validateKeyGeneratorConfig), HoodieSparkSqlWriter.scala, HoodieTableConfig.java, HoodieStreamer.java, HoodieTableFactory.java (Flink), TableCommand.java, RepairsCommand.java, RepairOverwriteHoodiePropsProcedure.scala, UpgradeOrDowngradeProcedure.scala @ master
  - hudi-rca failure-catalog HUDI-RCA-008; hudi-optimizer capability-catalog CAP-001, CAP-002, CAP-006
used_by: [table-change-classification, data-correctness-debugger, design-review, index-selection, table-property-update]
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

# Changing an existing table in place

## Always true

- Table configs live in `.hoodie/hoodie.properties`. They are written when the table is created and describe the data already on storage.
- Writer configs are passed on each write. They are not stored with the table and can differ from one write to the next.
- Changing a table config never rewrites existing data. If the new value describes the data differently from how it was written, old records are read or matched wrongly.
- The writer's check against the table is partial. A mismatch it does not check produces no error.
- When a change is truly needed for a fixed property, the supported path is a new table loaded from the old one. See `changing/migration`.

## Table configs: fixed once the table exists

| Property (`hoodie.properties` key) | Change in place? | How, and what happens to existing data |
|---|---|---|
| Table type (`hoodie.table.type`) | Treat as no | Changing it on an existing table is not verified as safe across pending compactions, clusterings and rollbacks. Treat it as a new table. |
| Record key fields (`hoodie.table.recordkey.fields`) | No | Existing records keep the old key in `_hoodie_record_key`. A new key definition no longer matches them: updates become inserts (duplicates) and deletes match nothing. |
| Partition fields (`hoodie.table.partition.fields`) | No | The partition scheme cannot be changed in place. Existing files stay under the old paths. Requires a new table. |
| Key generator (`hoodie.table.keygenerator.type`, `hoodie.table.keygenerator.class`) | No | It defines how key and partition path strings are built. A different generator produces different strings for the same row. |
| Partition path style (`hoodie.datasource.write.hive_style_partitioning`, `hoodie.datasource.write.partitionpath.urlencode`) | No | Stored as table configs. A change sends new writes to different directories for the same partition value. |
| Table version (`hoodie.table.version`) | Yes, through upgrade or downgrade only | A writer upgrades the table on write when `hoodie.write.auto.upgrade` is `true` (default) and `hoodie.write.table.version` is higher. Explicitly: Spark SQL procedures `upgrade_table` and `downgrade_table`, CLI `upgrade table` and `downgrade table`. Never edit the number by hand. See `changing/table-versions`. |
| Merge mode (`hoodie.record.merge.mode`), merge strategy id, payload class | Treat as no | They decide which record wins. A change applies to future merges, including compaction of log records written under the old rule. (to verify: whether any switch between modes is supported) |
| Ordering fields (`hoodie.table.ordering.fields`; older name `hoodie.table.precombine.field`) | Treat as no | Existing records were merged by the old field. A change is rejected by the Spark writer when both sides are set. |
| Base file format (`hoodie.table.base.file.format`) | Not validated | The Spark writer skips this key on purpose ("can change between writes"). Mixed formats in one table are governed by `hoodie.table.multiple.base.file.formats.enable` (default `false`). (to verify: reader behaviour on a table with mixed formats) |
| Table name (`hoodie.table.name`) | Yes | Spark SQL `ALTER TABLE ... RENAME TO` rewrites the name in `hoodie.properties` and in the catalog. Every writer must then pass the new name, or it is rejected. |
| Meta fields (`hoodie.populate.meta.fields`) | No | Decided at creation. Files written without meta fields cannot serve incremental queries. |
| Change data capture (`hoodie.table.cdc.enabled`) | Rejected on mismatch | (to verify: whether it can be turned on later with the tooling and what earlier commits then return) |

## What the writer checks

The Spark DataFrame writer, the Structured Streaming sink and Hudi Streamer call
`HoodieWriterUtils.validateTableConfig` before writing to an existing table. On a
mismatch the write fails with `HoodieException: Config conflict(key	current value	existing value):`
followed by one line per key.

Rejected on mismatch:

- Any option whose key is also present in `hoodie.properties` with a different value. This covers `hoodie.table.name`, `hoodie.database.name` (only when the table has one), `hoodie.datasource.write.hive_style_partitioning`, `hoodie.datasource.write.partitionpath.urlencode`, `hoodie.populate.meta.fields`, `hoodie.table.cdc.enabled`, `hoodie.datasource.write.drop.partition.columns`, and the timestamp key generator settings stored with the table.
- Record key fields (`RecordKey` line).
- Ordering fields (`OrderingFields` line), when both the writer and the table set them.
- Key generator class (`KeyGenerator` line). Also: a table created with the non-partitioned key generator rejects a writer that passes the simple key generator.
- Partition fields (`PartitionPath` line).
- Partition value extractor class, when both are set.
- On table version 9 and later: payload class, merge mode and merge strategy id are compared with the table's values; a merge strategy id passed for a table that has none is rejected. Skipped for `MERGE INTO`. When the merge mode is not `CUSTOM`, a different payload class is ignored with a warning.
- `hoodie.meta.fields.mode` (in the code read, since 1.3.0) when it resolves to a different mode than the table's.

Not checked:

- Everything, when the Spark save mode is `Overwrite`. The table is being replaced.
- `hoodie.table.base.file.format`.
- Table type passed as `hoodie.datasource.write.table.type` on the Spark DataFrame writer. The comparison is by key name, and the table stores `hoodie.table.type`, so a mismatch raises no error. The write uses the stored type; the passed option only changes the inline compaction default and the catalog sync table names (see `concepts/table-types`).
- Index type, bucket count and every other writer config. They are not table configs.

Other writers: Hudi Streamer additionally fails when `--table-type` differs from the
table ("Hoodie table is of type ... but passed in CLI argument is ..."). Flink does
not fail on a table type mismatch: it logs "Table type conflict" and uses the type in
`hoodie.properties`. Flink also fills record key, ordering fields, hive-style
partitioning and payload class from the table when the job does not set them.
(to verify: whether Flink rejects a record key that differs from the table)

A writer that omits a table config is safe: the Spark writer fills record key,
partition fields, key generator, payload, merge mode and table type from
`hoodie.properties`.

## Writer configs: can change between writes

| Choice | Change in place? | How, and what happens to existing data |
|---|---|---|
| Index: bloom, simple, record-level | Yes, in both directions | Change `hoodie.index.type` on the writer. Bloom and simple read the data files, so nothing needs building. Moving to the record-level index on Spark needs two settings: the index type and the matching metadata enable flag (see "Record-level index" in `indexes/write-side`). With both, it is built in the metadata table over the whole table on first use (`table-services/indexing`), and its file group count is fixed at that build. With the index type alone, nothing is built and every upsert falls back to `GLOBAL_SIMPLE` (global form) or `SIMPLE` (partitioned form). After the build, check that `record_index` is listed in `hoodie.table.metadata.partitions`. |
| Index: bucket | No | A table cannot move into or out of the bucket index. Bucket layout ties each record to a file group by hash; files written under another index do not follow it, and the reverse. |
| Bucket count | Fixed for the simple bucket engine | Chosen at creation. The partition-level bucket index has a procedure, `partition_bucket_index_manager`, for per-partition rules. (to verify: what it rewrites) |
| Index scope: partition-scoped to global, or back | Possible, with care | Going global makes keys unique across the table from then on; duplicates already written across partitions stay until deduplicated. (to verify) |
| Write operation | Yes | Per write. `insert` or `bulk_insert` on keys that exist creates duplicates. See `concepts/write-operations`. |
| Table services: inline, async, separate job, triggers, strategies | Yes | Applies from the next run. Pending plans already scheduled still execute as planned. |
| Cleaner and archival retention | Yes | Lowering retention deletes history at the next clean; it cannot be recovered. |
| Concurrency mode and lock provider | Yes | All writers must change together. See `writing/concurrency-control`. |
| Metadata table indexes (column stats, secondary, expression) | Yes | Built on enable, deleted on disable. See `indexes/read-side`. |
| File sizing, parallelism, memory | Yes | Affects files written from now on. Existing files change only when rewritten by a write or clustering. |
| Schema | Limited | See `writing/schema-evolution`. |
| Catalog sync | Yes | Can be added to a live table. Hive-style partitioning, which some catalogs need, cannot. See `changing/catalog-sync`. |

## Rewriting a table property with the tooling

When a writer and the table disagree and the table's stored value is the wrong one
(for example it was created by a job with a mistaken setting that never affected the
data), the property can be rewritten:

- CLI `table update-configs --props-file <file>`: updates the listed keys. `table delete-configs` removes keys. `table recover-configs` repairs a properties update that failed midway.
- CLI `repair overwrite-hoodie-props --new-props-file <file>`, or Spark SQL procedure `repair_overwrite_hoodie_props(table, new_props_file_path)`: replaces the whole file, keeping only the initial table version. The CLI describes it as risky.

Consequence: only the properties file changes. Existing data is not rewritten, and
nothing checks that the new value matches the data. This is a repair for a wrong
label, not a way to change the design. Do not edit `hoodie.properties` by hand; the
file carries a checksum (`hoodie.table.checksum`). Take a copy first, and stop all
writers.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| `Config conflict(key	current value	existing value)` on a job that used to work | A writer option was edited, or a new job was pointed at the table with different keys, partitioning or name | `lists/failure-patterns` (HUDI-RCA-008) |
| No error, then duplicate keys or deletes that do nothing | A change the check does not cover, or a key encoding change across an upgrade | HUDI-RCA-008, HUDI-RCA-013 |
| New data lands in differently named partition directories | Partition path style or key generator changed where the check does not apply, for example after a properties rewrite | `concepts/partitioning` |
| Duplicates or misplaced records after an index switch (exact symptom to verify) | Table moved into or out of the bucket index | `indexes/write-side` |

First step in each case: read `.hoodie/hoodie.properties` and compare it with the
writer's options. Revert the writer to match the table. If the new value is truly
required, build a new table (`changing/migration`).

## Related

`changing/migration`, `changing/table-versions`, `changing/catalog-sync`, `concepts/keys-and-merging`,
`concepts/partitioning`, `indexes/write-side`, `designing/by-workload`, `lists/table-change-rules`.
