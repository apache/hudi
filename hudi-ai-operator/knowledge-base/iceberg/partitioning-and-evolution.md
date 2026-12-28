---
topic: iceberg/partitioning-and-evolution
answers:
  - How is an Iceberg table partitioned, and why is there no partition column in the schema?
  - Can I change the partitioning of an existing table, and what happens to the old files?
  - Which schema changes are safe, and do any of them rewrite data?
  - What does a table sort order do, and how do I set it?
  - Which ALTER TABLE statements does Spark support for these?
applies_to: Apache Iceberg 1.12.0 (the release the docs at iceberg.apache.org/docs/latest describe on 2026-12-18); format versions 1, 2 and 3, with differences noted. Partition field and write order statements need the Iceberg SQL extensions in Spark.
sources:
  - "format/spec.md @ apache-iceberg-1.12.0 (c234952a14bd): Schema Evolution, Column Projection, Partitioning, Partition Transforms, Partition Evolution, Sorting, Scan Planning"
  - docs/docs/partitioning.md, evolution.md, spark-ddl.md, spark-writes.md, configuration.md @ apache-iceberg-1.12.0
  - "PyIceberg @ pyiceberg-0.12.0: mkdocs/docs/api.md, pyiceberg/table/__init__.py (update_schema, update_spec)"
  - "Iceberg Java source @ apache-iceberg-1.12.0: spark/v4.0 spark-extensions IcebergSqlExtensions.g4, IcebergSqlExtensionsAstBuilder.scala, SetWriteDistributionAndOrderingExec.scala; spark/v4.0 Spark3Util.java, SparkWriteConf.java; api Schema.java"
used_by: [table-config, design-review, layout-tuning, metadata-check, schema-evolution-execution, partition-evolution-execution, partition-design]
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

# Iceberg partitioning and evolution

## Always true

- Partition values are computed by Iceberg from table columns through a transform. Writers do not supply them and queries do not reference them.
- A query filters on the source column (for example `ts`). Iceberg derives the partition filter from it, per partition spec.
- Changing the partition spec, the schema or the sort order is a metadata change. No data file is rewritten.
- Files written before a partition spec change keep the old spec. A table can hold files of several specs at once.
- Columns are tracked by a numeric field id, not by name or position. A rename keeps the id; an added column gets a new id.
- A manifest holds files of exactly one partition spec.

## What it is for

Hidden partitioning removes two failure modes of directory-style partitioning: a writer
producing a wrong partition value, and a reader forgetting the partition filter. Because
queries never name partition columns, the layout can change later without breaking queries.
Schema evolution by field id makes add, drop, rename and reorder safe without touching data:
a dropped name can be reused without old values reappearing.

## How it is configured

Partition transforms:

| Transform | Result | Source types | Spark DDL |
|---|---|---|---|
| `identity` | The value itself | Any primitive except `geometry`, `geography` | `col` |
| `bucket[N]` | 32-bit Murmur3 hash of the value, mod N | `int`, `long`, `decimal`, `date`, `time`, timestamps, `string`, `uuid`, `fixed`, `binary` | `bucket(N, col)` |
| `truncate[W]` | Integers and decimals rounded down to a multiple of W; strings and binary cut to length W | `int`, `long`, `decimal`, `string`, `binary` | `truncate(W, col)` |
| `year` | Years from 1970 | `date`, timestamps | `year(ts)` |
| `month` | Months from 1970-01 | `date`, timestamps | `month(ts)` |
| `day` | Days from 1970-01-01 | `date`, timestamps | `day(ts)` or `date(ts)` |
| `hour` | Hours from 1970-01-01 00:00 | timestamps only | `hour(ts)` or `date_hour(ts)` |
| `void` | Always null | Any | Used to drop a field on version 1 tables |

Every transform returns null for a null input. Spark also accepts the older spellings
`years`, `months`, `days`, `hours`.

```sql
CREATE TABLE prod.db.sample (id bigint, data string, category string, ts timestamp)
USING iceberg
PARTITIONED BY (bucket(16, id), day(ts), category);
```

Spark `ALTER TABLE` statements:

| Statement | Effect | Needs SQL extensions |
|---|---|---|
| `ADD COLUMN name type [FIRST \| AFTER col]`, `ADD COLUMNS (...)` | Adds a column or a nested field (`point.z`, `points.element.z`, `points.value.b`) | no |
| `DROP COLUMN name` | Removes a column or nested field | no |
| `RENAME COLUMN a TO b` | Renames; a nested rename changes only the leaf name | no |
| `ALTER COLUMN name TYPE type` | Widens a type | no |
| `ALTER COLUMN name FIRST \| AFTER col` | Reorders | no |
| `ALTER COLUMN name DROP NOT NULL` | Makes a required column optional. `SET NOT NULL` is not possible. | no |
| `ALTER COLUMN name COMMENT '...'` | Changes the comment | no |
| `ADD PARTITION FIELD transform [AS name]` | Adds a field to the partition spec | yes |
| `DROP PARTITION FIELD transform_or_name` | Removes a field from the spec; the column stays in the schema | yes |
| `REPLACE PARTITION FIELD name WITH transform [AS name]` | Swaps one field for another in a single metadata update | yes |
| `WRITE ORDERED BY col [ASC\|DESC] [NULLS FIRST\|LAST], ...` | Sets the table sort order and `write.distribution-mode` = `range`. Defaults: `ASC`; nulls first for `ASC`, nulls last for `DESC`. | yes |
| `WRITE LOCALLY ORDERED BY ...` | Sets the sort order, applied within each write task only; leaves `write.distribution-mode` as it is | yes |
| `WRITE UNORDERED` | Clears the sort order and sets `write.distribution-mode` = `none` | yes |
| `WRITE DISTRIBUTED BY PARTITION [LOCALLY ORDERED BY ...]` | Sets `write.distribution-mode` = `hash`: each partition handled by one writer | yes |
| `SET IDENTIFIER FIELDS a, b` / `DROP IDENTIFIER FIELDS a` | Declares the columns that identify a row. They must be `NOT NULL` primitives, not `float` or `double`. Uniqueness is not enforced. | yes |

Outside Spark: the Java API uses `updateSchema`, `updateSpec` and `replaceSortOrder`;
PyIceberg uses `table.update_schema()` and `table.update_spec()`.

## Schema evolution rules

- Supported: add, drop, rename, reorder, and type promotion, at the top level and inside structs.
- Type promotions allowed by the spec: `int` to `long`, `float` to `double`, `decimal(P,S)` to `decimal(P2,S)` with P2 greater than P. Version 3 adds `date` to `timestamp` or `timestamp_ns` and `unknown` to any type. The Spark DDL page lists only the first three as supported in `ALTER COLUMN`.
- A promotion is not allowed on a partition source column if the transform would then produce a different value (the spec names `date` to `timestamp`).
- Not supported: moving fields into or out of a nested struct, changing a primitive to a struct, adding or dropping fields of a struct used as a map key, making an optional column required.
- A new required column must have a default value (version 3). A new optional column reads as null, or as its `initial-default`, in old files.
- A dropped column cannot be brought back with its data unless it was nullable or the current snapshot has not changed since (spec wording).
- Hive catalog: the metastore checks column types by position (`hive.metastore.disallow.incompatible.col.type.changes`, default `true`), so `ADD COLUMN ... FIRST|AFTER`, reordering, and dropping a column that is not the last one can fail.

## Partition evolution rules

- A change creates a new spec with a new spec id and makes it the default for new writes. Old specs stay in metadata.
- Planning runs per spec: each manifest is filtered with the partition filter derived for the spec it was written with.
- Old data moves to the new layout only when it is rewritten. `rewrite_data_files` writes with the current spec by default (`output-spec-id`).
- Version 1 tables: do not reorder or drop partition fields, and add new fields only at the end; a dropped field is replaced by a `void` transform.
- Changing the bucket count is a spec change like any other.

## Sort orders

A sort order is a list of fields, each with a transform, a direction and a null order. The
table has a default sort order id; order id `0` means unsorted. Writers should sort by it
but may skip it when sorting is too expensive, as in streaming writes. It affects how files
are written, not the order of query results. Changing it leaves existing files as they are.
When `write.distribution-mode` is not set, Spark uses `range` for a table with a sort order,
`hash` for a partitioned table without one, and `none` for an unpartitioned, unsorted table.

## What working looks like

- `files` shows `spec_id` values for every spec that still has live files, and `sort_order_id` per file.
- `partitions` has one row per partition tuple per `spec_id`.
- A query filtering only on `ts` prunes files of a `day(ts)` table, with no partition predicate written by the user.
- After `ADD COLUMN`, old files return null for the new column and are not rewritten.

## Looks wrong but is fine

- No partition column in `SELECT *` or in the schema. Partition values live in metadata.
- Two directory layouts under one table after a spec change.
- Null values for a new partition field on old files in metadata tables.
- A filter on `ts` that reads some rows outside the range. Partition pruning is inclusive; the engine applies the row filter afterwards.
- `day(ts)` partition values shown as a date in one tool and as an integer in another. Readers must accept both.
- Column order in data files differing from the table schema. Projection is by field id.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Query scans the whole table | Filter is on a column that is not a partition source and has no useful file-level bounds; or on an expression of the source column that the engine cannot push down (to verify per engine) | this topic |
| `INSERT OVERWRITE` replaced more or less than expected after a spec change | Dynamic overwrite replaces partitions of the new spec (hourly instead of daily, for example) | prefer `MERGE INTO` or an explicit overwrite filter |
| Static `INSERT OVERWRITE ... PARTITION` cannot target a hidden partition | The `PARTITION` clause can only name table columns | use dynamic overwrite mode |
| Metadata table query fails or changes shape after `DROP PARTITION FIELD` | Dropping a field changes the schema of `files` and `partitions` | keep the old field when moving from daily to hourly |
| `ADD COLUMN ... AFTER`, reorder or drop fails on a Hive catalog | Positional type check in the metastore | this topic, schema evolution rules |
| Old data not faster after repartitioning | Old files keep the old spec until rewritten | `iceberg/maintenance` |
| Too many small files | Bucket count or time granularity too fine for the data volume | `iceberg/maintenance` |
| Type change rejected | Not one of the allowed promotions, or the column feeds a partition transform | this topic |
| `ADD PARTITION FIELD` or `WRITE ORDERED BY` is a syntax error | Iceberg SQL extensions not configured | `spark.sql.extensions` |

## Choosing

- Partition on what queries filter by. Time columns: start coarse (`month` or `day`) and move finer when volume justifies it; the change is cheap.
- High-cardinality keys used in equality filters or joins: `bucket(N, col)`. Do not use `identity` on them.
- When moving from daily to hourly, add the hourly field and keep the daily one.
- Use a sort order for columns that are filtered often but are not good partition columns; file-level min and max values then prune well.
- Rename and reorder freely. Prefer adding a new column to changing a type beyond the allowed promotions.
- After a spec change on a large table, rewrite old partitions only if queries on old data matter.

## Related

`iceberg/snapshots-and-metadata`, `iceberg/row-level-changes`, `iceberg/branches-and-tags`
(the table schema is shared by all branches), `iceberg/maintenance`. Hudi
counterparts: `concepts/partitioning`, `writing/schema-evolution`, `table-services/clustering`.
