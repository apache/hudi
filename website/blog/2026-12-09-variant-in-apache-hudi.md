---
title: "Variant in Apache Hudi: semi-structured data on a mutable lakehouse"
excerpt: "Hudi 2.0.0 shreds hot fields of the open Variant type into typed Parquet columns automatically on Spark 4.1, and keeps them shredded through upserts, compaction and clustering."
description: "Hudi 2.0.0 shreds hot fields of the open Variant type into typed Parquet columns automatically on Spark 4.1, and keeps them shredded through upserts, compaction and clustering."
author: voonhous and Naga Surya Prathik Vunnava
category: deep-dive
image: /assets/images/blog/2026-12-09-variant-in-apache-hudi/1-cover.png
tags:
- variant
- apache spark
- apache parquet
- schema
- mor
---

<!--
DRAFT. Describes Hudi 2.0.0, the next release.
Publish after "Variant in hudi-rs" (apache/hudi#21131). Before publishing:
- check the /blog/2026/12/15/variant-in-hudi-rs links against that post's final date;
- run the "Try it" SQL on the release candidate;
- re-check the engine table against /docs/sql_ddl#engine-support-for-variant for the release;
- re-check the issue states in "What's next", and set the post date.
-->

Event payloads, API responses, IoT readings, feature vectors with a long tail of
optional attributes: a lot of the data that lands in a lakehouse is semi-structured.
Until now, Hudi users had two ways to store it, and neither is great.

<!--truncate-->

The first is to keep the JSON as a string. Writes are easy and nothing breaks when
a producer adds a field. But every query that needs one field has to read and parse
the whole document for every row, and the engine cannot push a filter on that field
down to the file.

The second is to model the data as a struct. Reads are fast and columnar, but every
new field is a schema change, every type change is a migration, and a struct with
hundreds of sparse optional fields is painful to maintain.

The **Variant** type removes that trade-off. A Variant column stores
self-describing values, so rows can carry different fields and types without a
schema change. It still keeps enough structure for the engine to read one field
quickly. With **shredding**, the fields that show up often are stored as ordinary
typed Parquet columns, so a query on one of them reads that column and nothing else.

Hudi 1.2 added Variant as a column type and stores it unshredded. Hudi 2.0.0 adds
shredding on write: on Spark 4.1 and later, Hudi picks the fields to shred on its
own, and keeps them shredded through every write path and table service.

This post covers what Variant is, how Hudi 2.0.0 stores and shreds it, how it
behaves on a table that takes upserts and runs compaction and clustering, and how
to try it. If you want to read and write Variant without a JVM, see
[Variant in hudi-rs](/blog/2026/12/15/variant-in-hudi-rs), which also walks through
the encoding byte by byte and shows how shredded columns speed up scans.

## What Variant is

Variant is an open encoding for semi-structured values. It started in Apache Spark
(SPARK-45891) and is now part of the Apache Parquet specification, so any engine
that implements the spec reads and writes the same bytes. Hudi did not invent a
format here. It adopts the open one, so a Variant column in a Hudi table is the
same thing as a Variant column anywhere else in the lakehouse.

Each Variant value is stored as two binary parts: a **metadata** dictionary of
field names, and a **value** holding the typed data. For a byte-by-byte walkthrough
of the encoding, see
[How Variant Stores Data](/blog/2026/12/15/variant-in-hudi-rs#how-variant-stores-data)
in the hudi-rs post.

In Spark SQL you work with it through a handful of functions: `parse_json` turns
JSON text into a Variant, `variant_get(v, '$.path', 'type')` extracts a field as a
typed value, and `cast(v as string)` turns it back into JSON.

## Shredding: typed columns inside a Variant

Stored as-is, a Variant column is two blobs per row. That is cheap to write, but a
query on one field still has to read and decode every blob.

Shredding fixes the read side. The writer looks at the data, picks the fields that
appear consistently, and stores each of them in its own typed Parquet column under
a `typed_value` group. Fields that were not shredded, and values that do not match
the shredded type, stay in a residual `value` column, so nothing is lost and every
row can still be rebuilt exactly.

![Unshredded and shredded Parquet layouts of the same Variant column](/assets/images/blog/2026-12-09-variant-in-apache-hudi/shredding-layout.svg)

On a shredded file, Spark 4.1 pushes `variant_get(v, '$.user_id', 'bigint')` into
the scan and reads only the `user_id` int64 column. The query reads the same bytes
as if `user_id` had been a plain column from the start.

### Shredding is automatic on Spark 4.1

You do not declare which fields to shred. In Hudi 2.0.0 on Spark 4.1 and later, Hudi infers a
shredding schema for each Parquet file it writes, from a sample of the records
going into that file (up to 4,096 records or 64 MB). It does not have its own
inference logic: it calls Spark's, so a Hudi file and a file written by Spark
itself get the same `typed_value` layout for the same data.

Inference and shredding are on by default. If you need the plain two-blob layout,
for example because another engine reads the table (see the engine table below),
turn shredding off for the writer:

```sql
set hoodie.parquet.variant.write.shredding.enabled=false;
```

Inference applies to top-level Variant columns. A Variant nested inside a struct,
array or map is written unshredded.

<!-- Do not promise Hudi data skipping on shredded fields: metadata table column
stats do not cover them yet (apache/hudi#17988). Mentioned in "What's next". -->

## Variant on a table that changes

Most of the Variant story so far, across engines and formats, is about
append-only files. Hudi tables take upserts, deletes and MERGE INTO, and they run
compaction and clustering in the background. That is where most of the work in
Hudi's Variant support went.

### Every write path shreds

Variant columns take part in INSERT, UPDATE, DELETE and MERGE INTO, on both
copy-on-write (COW) and merge-on-read (MOR) tables. Each Parquet file the writer
produces infers its own shredding schema, whether it is a base file or, on table
version 10 (new in Hudi 2.0.0 and the default for its writers), a native Parquet log
file of a MOR table.

On table version 9, MOR updates land in Avro log blocks, where the Variant stays
unshredded. Compaction merges those logs into the next base file and shreds it
then, so the table ends up in the same layout either way.

![How Hudi writes shredded Variant files](/assets/images/blog/2026-12-09-variant-in-apache-hudi/write-path.svg)

### Files with different layouts read the same

Because each file infers its own layout, a table collects files that differ: an
old unshredded file written before shredding was on, a shredded file from a batch
with fields `user_id` and `event`, and a later one where the producer added
`country`. A Spark 4.1 query rebuilds the same Variant values from all of them.

That has two practical effects:

- A table written by Hudi 1.2.x does not need a rewrite. After the upgrade to
  2.0.0, new files are shredded and the old unshredded files keep working.
- Schema drift in the data does not need any action. A new field is shredded in
  the files written after it appears.

Compaction and clustering read every layout and write a new file whose layout is
inferred again from the merged records. Clustering with shredding turned off goes
the other way and rewrites shredded files as unshredded ones, which is how you
back out of shredding on a table.

![Shredded and unshredded files in one table](/assets/images/blog/2026-12-09-variant-in-apache-hudi/table-lifecycle.svg)

## Engine support

In Hudi 2.0.0, Spark 4.1 and later is the supported path for Variant. Spark 4.0
support is **experimental**.

<!-- Keep this table in line with /docs/sql_ddl#engine-support-for-variant for the
release. hudi-rs row: hudi-rs validates table versions 6, 8 and 9 only
(crates/core/src/table/validation.rs). -->

| Engine | Unshredded Variant | Shredded Variant |
|---|---|---|
| Spark 4.1+ | Read and write | Read and write; inference on by default |
| Spark 4.0 (experimental) | Read and write | Not written. Reading shredded files fails with an error |
| Spark 3.5 | Readable as `struct<metadata: binary, value: binary>`, following the backward-compatibility guide in the Hudi docs; values are not decoded | Read fails with an error |
| Hive | Table sync maps VARIANT to a struct of the two binaries | Read fails with an error naming the column |
| Flink 2.1+ | Read as a native `VARIANT`; write in progress | Read fails with an error |
| Flink before 2.1 | Not supported; fails with an error | Not supported |
| Trino | Returns the raw bytes | **Coming**; see the note below |
| [hudi-rs](/blog/2026/12/15/variant-in-hudi-rs) 0.7.0+ | Read and write, on table version 9 | Read and write on table version 9; the writer names the fields to shred |

On Spark 4.0, Hudi writes Variant unshredded even with shredding enabled, because
Spark 4.0 has no shredding of its own. Use Spark 4.1 for anything beyond
evaluation.

Spark is where Variant landed first, and it will not be the only engine. We are
adding Variant support to the other engines Hudi works with step by step: Flink
write is in progress, and Trino is next in line for reading shredded files. Since
Variant and shredding are defined by the Parquet specification rather than by
Hudi, each engine that implements the spec can read the same files, with no
rewrite of the table. The [What's next](#whats-next) section links the issues to
follow.

<!-- Trino: apache/hudi#18349. On shredded files it returns null for every
shredded value, with no error. Keep this note unless a Trino fix lands first. -->

> **Until then, for tables read by other engines.** Today, shredded files are read
> back by Spark 4.1 and later and by hudi-rs. If Spark 4.0, Spark 3.5, Hive, Flink
> or Trino also reads the table, write it with
> `hoodie.parquet.variant.write.shredding.enabled=false` for now. Trino in
> particular does not fail on a shredded file: it returns null for the shredded
> values.
>
> **Sharing a table with hudi-rs.** Hudi 2.0.0 writers create table version 10 and
> upgrade older tables to it on write, while hudi-rs 0.7.0 reads and writes table
> versions up to 9. For a table that hudi-rs also uses, set
> `hoodie.write.table.version=9` on every Hudi writer.

## Performance

<!-- PLACEHOLDER. Fill in from the Variant shredding write benchmark. Keep the
read side qualitative unless read numbers are added. -->

Shredding moves work from read time to write time: the writer buffers a sample,
infers a schema and writes more, narrower columns. We measured what that costs on
write, comparing the same data written with shredding on and off.

**Setup.** TODO: one paragraph.
- Spark 4.1.1, Hudi 2.0.0 release candidate TODO, data generated and written with
  lake-loader.
- EKS, a driver plus 10 m8g.4xlarge executors.
- Base case: COW, 1M records, then 4 upsert rounds of 200K records (50% updates),
  2 Variant columns with about 1 KB and 8 keys per object.
- Each configuration runs 3 times with shredding on and 3 times off, on the same
  input; we report the median ratio, shredded over unshredded.

**Results.** TODO: base case and the COW / MOR v9 / MOR v10 table types across
three data shapes.

| Table type | Data shape | bulk_insert time | Upsert time | Table size | Compaction time |
|---|---|---|---|---|---|
| COW | Stable | TODO | TODO | TODO | n/a |
| MOR v9 | Stable | TODO | TODO | TODO | TODO |
| MOR v10 | Stable | TODO | TODO | TODO | TODO |

**How cost grows with the number of fields.** TODO: the keys-per-object sweep.

![PLACEHOLDER: write time, shredded / unshredded, by keys per object](/assets/images/blog/2026-12-09-variant-in-apache-hudi/benchmark-keys-placeholder.svg)

TODO: one line each only where the sweep shows something: payload size, nesting
depth, number of Variant columns, schema drift across rounds, partition count,
data volume.

**Caveats.**
- The input is synthetic: Variant payloads are random, unique strings. Real JSON
  with repeated values compresses better once shredded, so table size and write
  I/O here likely understate what shredding saves.
- This measures write cost only. The read side is where shredding pays off; it
  was not part of this run. For read numbers on shredded and unshredded tables,
  see the benchmark in [Variant in hudi-rs](/blog/2026/12/15/variant-in-hudi-rs).

The harness and the raw reports are at TODO, so you can rerun any of it.

## What's next

Variant support is tracked in the umbrella issue
[apache/hudi#17744](https://github.com/apache/hudi/issues/17744). Items in
progress or planned:

- **Flink write** of Variant columns
  ([#18513](https://github.com/apache/hudi/issues/18513),
  [#18870](https://github.com/apache/hudi/issues/18870)).
- **Variant in more engines**, starting with shredded reads in Trino
  ([#18349](https://github.com/apache/hudi/issues/18349)), with Hive and the
  other engines Hudi supports to follow.
- **Data skipping on shredded fields** through the metadata table's column stats
  ([#17988](https://github.com/apache/hudi/issues/17988)).
- **More shredded types** ([#18070](https://github.com/apache/hudi/issues/18070))
  and **schema evolution** for Variant columns
  ([#18285](https://github.com/apache/hudi/issues/18285)).
- **Lance** file format support
  ([#18596](https://github.com/apache/hudi/issues/18596),
  [#18600](https://github.com/apache/hudi/issues/18600)).
- **Faster reads** through a vectorized file group reader
  ([#17736](https://github.com/apache/hudi/issues/17736)).

## Try it

You need Hudi 2.0.0 on Spark 4.1 or later. The same SQL runs on Spark 4.0 as an experimental,
unshredded setup.

```sql
create table events (
  id int,
  name string,
  v variant,
  ts long
) using hudi
tblproperties (primaryKey = 'id', type = 'mor', preCombineField = 'ts');

insert into events values
  (1, 'row1', parse_json('{"key": "value1", "num": 1}'), 1000),
  (2, 'row2', parse_json('{"key": "value2", "list": [1, 2, 3]}'), 1000);

-- Pull one field out as a typed value
select id, variant_get(v, '$.key', 'string') as key from events;

-- Update a Variant value in place
update events set v = parse_json('{"updated": true, "new_field": 123}') where id = 1;

-- Upsert with MERGE INTO
merge into events t
using (
  select 1 as id, 'row1' as name, parse_json('{"key":"v1-merged"}') as v, 2000L as ts
  union all
  select 3 as id, 'row3' as name, parse_json('{"key":"v3"}') as v, 2000L as ts
) s
on t.id = s.id
when matched then update set t.v = s.v, t.ts = s.ts
when not matched then insert (id, name, v, ts) values (s.id, s.name, s.v, s.ts);

select id, name, cast(v as string), ts from events order by id;
```

```
1  row1  {"key":"v1-merged"}               2000
2  row2  {"key":"value2","list":[1,2,3]}   1000
3  row3  {"key":"v3"}                      2000
```

<!-- TODO: after running on a master build, add a footer peek (parquet-tools or
similar) of a base file that shows the typed_value columns, to make shredding
visible. -->

To learn more:

- [RFC-99](https://github.com/apache/hudi/blob/master/rfc/rfc-99/rfc-99.md) and
  its [Variant appendix](https://github.com/apache/hudi/blob/master/rfc/rfc-99/variant-appendix.md)
- The Variant epic, [apache/hudi#17744](https://github.com/apache/hudi/issues/17744)
- The Apache Parquet
  [Variant encoding](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md) and
  [shredding](https://github.com/apache/parquet-format/blob/master/VariantShredding.md) specs

Questions and feedback are welcome on the
[Hudi dev mailing list](https://hudi.apache.org/community/get-involved) and in
the Hudi Slack.
