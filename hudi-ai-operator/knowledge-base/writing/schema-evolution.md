---
topic: writing/schema-evolution
answers:
  - Which schema changes does a write accept without any setting?
  - How do I add, rename, drop or retype a column?
  - Why did my write fail with a schema error after the source changed?
applies_to: Hudi 1.x, table versions 8 and 9, Spark writers. Checks and messages are from master; where 0.14 and earlier differ it is noted
sources:
  - website/docs/schema_evolution.md @ asf-site ba7e6f79f7
  - HoodieWriteConfig.java, HoodieCommonConfig.java, HoodieSchemaUtils.scala, HoodieSchemaCompatibility.java, HoodieSchemaTypePromotion.java, SchemaChangeUtils.java, AlterTableCommand.scala, AlterHoodieTableAddColumnsCommand.scala, AlterHoodieTableChangeColumnCommand.scala, BaseResolveHudiAlterTableCommand.scala, HoodieCommitMetadata.java @ master
  - hudi-rca failure-catalog HUDI-RCA-001, 003, 004
used_by: [failure-classification, config-review, data-correctness-debugger, design-review, table-change-classification, schema-summary, schema-evolution-debugger, schema-evolution-execution]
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

# Schema evolution

## Always true

- The table's current schema is the one recorded in the latest completed commit. Each commit's metadata carries the schema it wrote with, under the key `schema`.
- `hoodie.table.create.schema` in `hoodie.properties` is the schema at creation, not the current one.
- On every Spark write the incoming schema is checked against the table schema on the driver, before any file is written.
- By default a write may add to the schema but may not take away from it: every column the table has must be in the incoming batch.
- Column names are compared exactly. A column whose name differs only in case is a different column.

## What it is for

Sources change. Schema evolution decides which changes a table accepts, whether
that happens by itself when a batch arrives with a new schema or by an explicit
`ALTER TABLE`, and what old files look like to a reader afterwards. Old files are
not rewritten; they are read with the new schema.

## Two modes

| | Schema on write (default) | Schema on read |
|---|---|---|
| Setting | None | `hoodie.schema.on.read.enable` = `true` (default `false`) |
| Add a nullable column | Yes | Yes, at any position |
| Widen a type | Yes, the promotions below | Yes, a larger set |
| Rename a column | No | Yes |
| Drop a column | No (unless explicitly allowed, see below) | Yes |
| Reorder columns | No | Yes |
| How columns are matched in old files | By name | By column id, from a schema history kept under `.hoodie/.schema` and in commit metadata (`latest_schema`) |
| Status | Stable | Marked experimental on the website. Cannot be turned off once such changes have been made |

Use schema on write wherever the change can be expressed as "add a nullable column"
or "widen a type". Readers in every engine handle it with no extra work.

## What a write accepts by default

- **A new nullable column**, at the top level or inside a struct. It evolves automatically: the writer sends the batch with the new column, the commit records the new schema, and older files return null for it. No `ALTER TABLE` is needed.
- **A new non-nullable column**: on the Spark writer it is accepted and added as nullable, because existing files have no value for it (`hoodie.internal.write.schema.canonicalize`, default `true`, relaxes it; since #19665, after release 1.2.1). Readers see it as nullable. Earlier releases reject it. (Other writers: to verify.)
- **Type promotions**, table type to incoming type: `int` to `long`, `float`, `double`; `long` to `float`, `double`; `float` to `double`; any of these numeric types to `string`; `string` to and from `bytes`; a decimal to a wider decimal (integer digits and scale both equal or larger).
- **A narrower incoming type** (for example the table has `long`, the batch has `int`): the batch is written with the table's type.
- **A missing column: no.** The write fails with `MissingSchemaFieldException`, which names the columns.
- **Nullability:** a batch column declared non-null where the table's is nullable is treated as nullable.
- Adding a column in the middle or reordering: the website lists this as unsafe under schema on write (a read can fail when only some files were rewritten). Add new columns at the end.

## Settings that change the check

| Setting | Default | Effect |
|---|---|---|
| `hoodie.write.set.null.for.missing.columns` | `false` | A column missing from the batch is filled with null instead of failing the write. The table schema keeps the column |
| `hoodie.datasource.write.schema.allow.auto.evolution.column.drop` | `false` | A column missing from the batch is dropped from the table schema. It also turns the default check off altogether (unless `hoodie.avro.schema.validate` is on). Durable; treat as a decision |
| `hoodie.datasource.write.reconcile.schema` | `false` | Older way to keep the table's wider schema when the batch has fewer columns. Deprecated after 0.14.1; prefer the first row |
| `hoodie.avro.schema.validate` | `false` | Adds a compatibility check on a non-default path. On 1.x the default check already runs without it, so turning it on does not help a failing write |
| `hoodie.schema.on.read.enable` | `false` | Schema on read, above |

`MERGE INTO` writes skip this check, because the source only needs to supply the
columns the statement uses.

## SQL statements (Spark)

| Statement | Without schema on read | With `hoodie.schema.on.read.enable=true` in the Spark session |
|---|---|---|
| `ALTER TABLE t ADD COLUMNS (c type)` | Yes, appended at the end | Yes, also `FIRST` and `AFTER col`, and nested fields (`a.b.c`) |
| `ALTER TABLE t ALTER COLUMN c TYPE newtype` | No | Yes, for allowed type changes |
| `ALTER TABLE t ALTER COLUMN c COMMENT '...'`, `FIRST`, `AFTER x`, `DROP NOT NULL` | Comment only (`CHANGE COLUMN`); a name or type change is rejected | Yes |
| `ALTER TABLE t RENAME COLUMN a TO b` | No | Yes |
| `ALTER TABLE t DROP COLUMN c` / `DROP COLUMNS a, b` | No | Yes |
| `ALTER TABLE t RENAME TO t2` | Yes (renames the table) | Yes |

- An `ALTER` writes a commit with operation `ALTER_SCHEMA` and no data files. That commit carries the new schema.
- Record key, ordering and partition columns cannot be changed by `ALTER`.
- Type changes allowed by `ALTER COLUMN ... TYPE` with schema on read: `int` to `long`, `float`, `double`, `string`, `decimal`; `long` to `float`, `double`, `string`, `decimal`; `float` to `double`, `string`, `decimal`; `double` to `string`, `decimal`; `decimal` to a wider `decimal` or `string`; `date` or `binary` to `string`; `string` to `date`, `decimal`, `binary`.
- The website says schema on read is enabled by the writer config or a table property. The code that routes `ALTER` statements reads `hoodie.schema.on.read.enable` from the Spark session config (or the global Hudi properties file). A table property alone does not route `ALTER` statements to the schema-on-read commands, so set it in the session.
- With a Hive metastore, a type or position change can be refused by the metastore itself ("columns have types incompatible with the existing columns in their respective positions"); the metastore setting `hive.metastore.disallow.incompatible.col.type.changes=false` lifts that.
- `MERGE INTO` partial updates are not supported on a table with schema on read enabled.

## What working looks like

- After a batch with a new nullable column: the write succeeds, the new commit's schema has the column, queries return null for older rows.
- The catalog table shows the new column after the next catalog sync. See `changing/catalog-sync`.
- No change in file count or size from the schema change itself.

## Looks wrong but is fine

- Old base files that do not contain a new column. They are not rewritten until an update or a table service touches them.
- Null in a new column for all existing rows.
- `hoodie.table.create.schema` not matching the current schema.
- A catalog that still shows the old schema between the write and the next sync.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| `MissingSchemaFieldException: Schema validation failed due to missing field` (1.x). On 0.14: `SchemaCompatibilityException: Incoming batch schema is not compatible with the table's one`, with no column named | The source dropped a column the table has. Re-add it as a typed null, or set `hoodie.write.set.null.for.missing.columns` | `lists/failure-patterns` (HUDI-RCA-003) |
| `SchemaBackwardsCompatibilityException` or `SchemaCompatibilityException` on the driver | A column was retyped in a way that is not a promotion (on releases before #19665, also a non-nullable column was added) | `lists/failure-patterns` (HUDI-RCA-001) |
| `AvroTypeException: Cannot encode decimal with precision ...` | Decimal precision or scale changed between table and batch. Get both schemas before deciding which way | `lists/failure-patterns` (HUDI-RCA-001) |
| `InvalidRecordException: Parquet/Avro schema mismatch: Avro field '...' not found` during merge | Releases before 0.14 had no driver check, so a dropped column fails while reading the table's files | `lists/failure-patterns` (HUDI-RCA-003) |
| Merge-on-read: writes succeed, compaction fails later with a schema error | An incompatible write was committed earlier by another job. Look at the writes from that window, not at the compaction job | `table-services/compaction`, `lists/failure-patterns` |
| `BadRecordException`, "Failed to parse a value for data type struct" | The source schema was inferred and a record does not fit it. Use an explicit schema | `lists/failure-patterns` (HUDI-RCA-004) |
| Rename or drop "worked" by sending a batch without the column | It did not. Either the write failed, or the column was nulled, or it was dropped by the auto-drop setting. A rename this way is a drop plus an add and loses the old values | this topic |
| Query engine fails or shows wrong columns after a rename or reorder | The engine does not apply the schema-on-read history (support per engine: to verify) | `reading/read-path-and-skipping` |

To find what changed: take the table schema from the latest commit (or
`spark.read.format("hudi").load(path).printSchema()`), take the batch schema right
before the write, and compare by name and then by type, leaving out the `_hoodie_`
columns. Classify each difference as added, dropped, retyped, or differing only in case.

## Choosing

- New optional data: add a nullable column at the end and let the write evolve the table.
- A column disappears upstream by accident: keep the default so the write fails loudly, then re-add it in the job.
- A column disappears upstream on purpose and readers still need it: `hoodie.write.set.null.for.missing.columns`.
- Rename, drop, reorder, or a type change outside the promotions: either schema on read with `ALTER TABLE`, after checking that every query engine in use supports it, or write a new column and migrate. Schema on read is a one-way choice.
- Flink and Hudi Streamer specifics (Streamer takes its schema from a schema provider; Flink from the table DDL) are not covered here (to verify).

## Related

`concepts/keys-and-merging`, `writing/write-path`, `changing/in-place-changes`, `changing/catalog-sync`, `table-services/compaction`, `lists/failure-patterns`.
