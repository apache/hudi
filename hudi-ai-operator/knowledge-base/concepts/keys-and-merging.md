---
topic: concepts/keys-and-merging
answers:
  - What are the record key, the partition path and the ordering (precombine) field?
  - Which key generator does my table use and which ones exist?
  - Which record wins when two writes carry the same key, and what are the merge modes?
  - What happens to duplicate keys inside one batch?
  - Which of these settings are fixed when the table is created?
applies_to: Hudi 1.x, table versions 8 and 9; version 6 differences are called out
sources:
  - website/docs/key_generation.md, record_merger.md @ asf-site ba7e6f79f7
  - HoodieTableConfig.java, HoodieWriteConfig.java, RecordMergeMode.java, HoodieRecordMerger.java, KeyGeneratorType.java, KeyGenUtils.java, KeyGeneratorOptions.java, BufferedRecordMergerFactory.java, HoodieWriterUtils.scala, HoodieOptionConfig.scala, DataSourceOptions.scala, AutoRecordKeyGenerationUtils.scala, HoodieSparkSqlWriter.scala, FlinkOptions.java, HoodieTableFactory.java, HoodieStreamer.java @ master
  - hudi-architect decision-tables (Key generator), hudi-rca failure-catalog (HUDI-RCA-002)
used_by: [table-config, key-design, design-review, data-correctness-debugger, workload-classification, write-failure-debugger]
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

# Keys and merging

## Always true

- Every record has a record key and a partition path. Together they identify the record. The key is unique within a partition; it is unique across the table only with a global index.
- The key generator turns columns of the incoming row into the record key and the partition path. Both are strings.
- The record key is stored in each row in the `_hoodie_record_key` meta column (when meta fields are populated, the default).
- When two versions of a key meet, the table's merge mode decides which one survives. The same rule is applied by writers, by compaction and by snapshot readers of merge-on-read tables.
- Record key fields, partition fields, key generator, ordering fields and merge mode are table properties in `.hoodie/hoodie.properties`. They are set by the write that creates the table and are not meant to change.
- Uniqueness is enforced only by operations that look up the index (`upsert`, `delete`). `insert` and `bulk_insert` do not check for existing keys.

## The pieces and where they are set

| Piece | Table property | Spark writer option | Spark SQL | Flink option |
|---|---|---|---|---|
| Record key | `hoodie.table.recordkey.fields` | `hoodie.datasource.write.recordkey.field` | `primaryKey` | `hoodie.datasource.write.recordkey.field` |
| Partition path | `hoodie.table.partition.fields` | `hoodie.datasource.write.partitionpath.field` | `PARTITIONED BY` | `hoodie.datasource.write.partitionpath.field` |
| Key generator | `hoodie.table.keygenerator.type` or `hoodie.table.keygenerator.class` | `hoodie.datasource.write.keygenerator.class` | Derived | `hoodie.datasource.write.keygenerator.class` or `.type` |
| Ordering field | `hoodie.table.ordering.fields` (older name `hoodie.table.precombine.field`) | `hoodie.datasource.write.precombine.field` | `orderingFields` (older name `preCombineField`) | `ordering.fields` (older name `precombine.field`) |
| Merge mode | `hoodie.record.merge.mode` | `hoodie.write.record.merge.mode` | `recordMergeMode` | `hoodie.write.record.merge.mode` |

The key, partition, ordering and merge mode options have no default value on Spark. Hudi Streamer uses the same
`hoodie.*` properties plus `--source-ordering-fields` and `--merge-mode`.

No record key configured: Hudi generates keys itself. This is meant for append-only
data written with `insert` or `bulk_insert`; such rows cannot be addressed by a
business key later, and de-duplication settings are rejected for these tables.

## Key generators

`hoodie.datasource.write.keygenerator.type` has the declared default `SIMPLE`. On
Spark, when the class is not set, it is inferred from the
fields: no partition field gives `NON_PARTITION`; one key field and one partition
field give `SIMPLE`; more than one of either gives `COMPLEX`; a partition field
written as `field:type` gives `CUSTOM`. Flink SQL sets the class from the table definition unless one is given: no partition field gives the non-partitioned generator; one date or timestamp partition field with at most one key field gives the timestamp-based one; more than one key or partition field gives the complex one.

On Spark, set the class and not the type. DataFrame and Structured Streaming writes fill in the inferred
class first, so `hoodie.datasource.write.keygenerator.type` is ignored without an error. With `TIMESTAMP`
the table then gets one partition per raw timestamp value. Hudi Streamer honors the type.

| Type | Class | Use |
|---|---|---|
| `SIMPLE` | `SimpleKeyGenerator` | One key field, one partition field, values used as strings |
| `COMPLEX` | `ComplexKeyGenerator` | Several key fields or several partition fields. A multi-field key is stored as `field1:value1,field2:value2` |
| `NON_PARTITION` | `NonpartitionedKeyGenerator` | Table without partitions; the partition path is empty |
| `TIMESTAMP` | `TimestampBasedKeyGenerator` | Partition path formatted from a timestamp field (`hoodie.keygen.timebased.*` settings) |
| `CUSTOM` | `CustomKeyGenerator` | Mix of plain and timestamp partition fields, written as `field:simple,field:timestamp` |
| `GLOBAL_DELETE` | `GlobalDeleteKeyGenerator` | Deletes by key alone with a global index |

Each has an `_AVRO` variant (for example `SIMPLE_AVRO`), and a user class can be
supplied through `hoodie.datasource.write.keygenerator.class`. Field names are case
sensitive. A null or empty record key fails the write with `HoodieKeyException`. A
null partition value is written to the partition `__HIVE_DEFAULT_PARTITION__`.

## Ordering field and merge modes

The ordering field (called the precombine field before 1.x) is a column whose larger
value marks the newer version of a record, for example an update timestamp or a
source sequence number. Several fields can be listed; they are compared in order.

| Merge mode (`RecordMergeMode`) | Which version wins | Needs |
|---|---|---|
| `COMMIT_TIME_ORDERING` | The one written last. A later commit always overwrites an earlier one | Nothing. Input must arrive in the right order |
| `EVENT_TIME_ORDERING` | The one with the larger ordering value, whatever the write order. On equal values the later write wins | An ordering field |
| `CUSTOM` | Decided by a `HoodieRecordMerger` implementation | `hoodie.write.record.merge.strategy.id` and `hoodie.write.record.merge.custom.implementation.classes`; stored as `hoodie.record.merge.strategy.id` |

The mode has no fixed default. When it is not set it is inferred at table creation:
`EVENT_TIME_ORDERING` if an ordering field is configured, otherwise
`COMMIT_TIME_ORDERING`.

Payload classes (`hoodie.datasource.write.payload.class`, stored as
`hoodie.compaction.payload.class`) are the older way to express this and are
deprecated in 1.x. A payload still maps onto a mode: `DefaultHoodieRecordPayload` and
`EventTimeAvroPayload` to event-time ordering, `OverwriteWithLatestAvroPayload` to
commit-time ordering, any other payload to `CUSTOM`. Table version 6 has no merge
mode property and uses the payload class. In table version 9 a deprecated built-in
payload is recorded as `hoodie.table.legacy.payload.class` next to the mode it maps to.

## Duplicate keys in one batch

| Operation | Default | Result |
|---|---|---|
| `upsert` | `hoodie.combine.before.upsert` = `true` | The batch is reduced to one record per key using the merge mode, then merged with the stored record |
| `delete` | `hoodie.combine.before.delete` = `true` | Reduced to one per key |
| `insert`, `bulk_insert` | `hoodie.combine.before.insert` = `false` | Every copy is written. The table then holds duplicate keys |
| Flink | `write.precombine` = `false`; Flink SQL sets it to `true` on a copy-on-write table when `write.operation` is not set | Where it is `false` the batch is not reduced. For `upsert` on a merge-on-read table the copies are merged on read and at compaction |

With commit-time ordering, which copy inside one batch survives is not something to
rely on (to verify); use an ordering field when a batch can hold several versions
of a key. Other switches: `hoodie.datasource.write.insert.drop.duplicates` (`false`)
drops incoming rows whose key already exists; `hoodie.datasource.insert.dup.policy`
(`none`; also `drop`, and `fail`, which fails the write) covers Spark SQL and
DataFrame inserts; Hudi Streamer has `--filter-dupes`. With either set, a Spark
DataFrame `upsert` is changed to `insert`.

## Fixed at creation

On the Spark DataFrame writer and the Structured Streaming sink, a write whose
options differ from the stored table properties fails with a `Config conflict`
error. This is checked for record key, ordering fields, key generator and
partition fields, on table version 9 also for merge mode and merge strategy id,
and for any option whose key is itself stored in `hoodie.properties` (hive-style
and URL-encoded partitioning among them). `SaveMode.Overwrite` skips the check.
Table type is not part of it on the DataFrame writer:
`hoodie.datasource.write.table.type` is not compared with the stored
`hoodie.table.type`, and the write uses the stored type (`concepts/table-types`).
Spark SQL runs the same check for `CREATE TABLE` over an existing table path.
Flink SQL takes record key and ordering fields from the stored properties when
the options are not set; whether a different value is rejected, and what Hudi
Streamer does, is to verify. Changing any of these on a table with data needs
a rewrite; changing the merge mode in place makes compaction and readers disagree
with what earlier writes assumed.

## Looks wrong but is fine

- The same record key in two partitions, without a global index. Uniqueness is per partition.
- An update that did not change the row under event-time ordering. Its ordering value was smaller than the stored one.
- `hoodie.table.precombine.field` in an older table's properties instead of `hoodie.table.ordering.fields`. Both names are read.
- Record keys such as `id:42,region:eu`. That is the complex key generator's format.
- No record key in the properties of an append-only table. Keys are generated.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| `HoodieKeyException: recordKey value: "null" for field ...` | Null or missing key column, or the field name differs in case | `lists/failure-patterns` (record key or ordering field missing) |
| Duplicate keys in the table | `insert` or `bulk_insert` on data with repeated or existing keys; or a non-global index and a key that changed partition | `concepts/write-operations`, `indexes/write-side` |
| Late or out-of-order records overwrite newer data | Commit-time ordering, or no ordering field | this topic |
| Updates silently ignored | Event-time ordering and an ordering value that does not increase (null, constant, or a coarse timestamp) | this topic |
| `Config conflict` on write | A writer passes a key, partition, ordering or merge setting that differs from the table's | this topic |
| Wrong partition folders for dates | Key generator does not format the timestamp; `TIMESTAMP` or `CUSTOM` is needed | `concepts/partitioning` |

## Choosing

- Key: the smallest set of columns that identifies a row for the table's whole life. Never a column that can change or be null.
- One key column and one partition column: `SIMPLE`. Several: `COMPLEX`. No partitions: `NON_PARTITION`. Timestamp-derived partitions: `TIMESTAMP`, or `CUSTOM` when mixed with plain columns or when the key has several columns. On Spark, set these two through the class.
- Append-only data with no natural key: leave the record key unset.
- Data can arrive late or out of order (streams, change data capture from several sources): set an ordering field and use event-time ordering.
- The source guarantees order and the last write should win: commit-time ordering, with no ordering field.
- `CUSTOM` only when the two built-in modes cannot express the rule, for example merging different columns from different sources.

## Related

`concepts/partitioning`, `concepts/write-operations`, `concepts/file-layout`,
`indexes/write-side`, `writing/write-path`, `designing/by-workload`,
`lists/failure-patterns`.
