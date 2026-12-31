<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
# Zero-Copy Bootstrap Runbook

How to register partitions of an existing parquet (Hive-style) table into a Hudi table in place, check the result, and
take partitions out again. Design: [rfc-120.md](rfc-120.md).

## 1. Before you start

- The table is copy-on-write, partitioned, with parquet base files, at table version 6 or later; the source partitions
  hold parquet files directly in the partition directory (no subdirectories) and use the same partition path layout
  (for example `datestr=2022-01-01`).
- The partition columns, one or more, are strings that the partition path holds as is: a simple or complex key generator,
  and no partition column that is also an ordering field. The table schema must list them, although the files of a Hive
  table do not hold them.
- All partitions to register live under one source root. It becomes the table's `hoodie.bootstrap.base.path`. It must not
  be the table path, under it, or contain it.
- Turn off metadata indexes other than `files` for every writer of the table, including Spark writers, which enable
  column stats by default:
  `hoodie.metadata.index.column.stats.enable=false`, `hoodie.metadata.index.partition.stats.enable=false`
  (and the record-level, bloom filter, secondary and expression indexes if enabled).
- Registering never reads the files, so the table schema must come from somewhere else: an earlier commit, the table's
  create schema, or `hoodie.avro.schema` in the write config.
- The table must not use schema-on-read evolution. Do not set both `hoodie.schema.on.read.enable` and
  `hoodie.datasource.write.reconcile.schema` for any writer of the table.
- Empty (zero-byte) files in the source partitions, and files still being copied (`*._COPYING_`), are skipped. Register a
  partition only once it is completely written: with the metadata table, files that arrive later are never read.
- Do not add, delete or modify files under the source root while they are registered. A Hive `INSERT OVERWRITE` of a
  registered partition, for example, makes queries fail with the metadata table, which keeps the files as of the
  registration, and changes their results without it, as every read then lists the source again.

## 2. Register partitions

**At bootstrap (new table):**

```properties
hoodie.bootstrap.base.path=s3://bucket/source_table
hoodie.bootstrap.mode.selector=org.apache.hudi.client.bootstrap.selector.RegisterOnlyBootstrapModeSelector
hoodie.avro.schema=<table schema>
```

Run the bootstrap as usual (datasource `operation=bootstrap`, `call run_bootstrap(...)`, or HoodieStreamer
`--run-bootstrap`). A custom selector can rewrite some partitions and register the rest in the same run.

With `run_bootstrap`, pass the selector as `selector_class`:

```sql
call run_bootstrap(
  table => 'db.t',
  table_type => 'COPY_ON_WRITE',
  bootstrap_path => 's3://bucket/source_table',
  base_path => 's3://bucket/hudi_table',
  rowKey_field => 'id',
  partition_path_field => 'datestr',
  selector_class => 'org.apache.hudi.client.bootstrap.selector.RegisterOnlyBootstrapModeSelector',
  props_file_path => 's3://bucket/bootstrap.properties',   -- holds hoodie.avro.schema
  options => 'hoodie.datasource.write.hive_style_partitioning=true,hoodie.metadata.index.column.stats.enable=false,hoodie.metadata.index.partition.stats.enable=false');
```

`selector_class` overrides `hoodie.bootstrap.mode.selector` in the `props_file_path` file, also when it is left out: its
default, metadata-only bootstrap, then applies, and that reads every source file.

**Bootstrapping again (table with data):** a second bootstrap with the selector above registers the source partitions
that are not in the table yet. It fails as a whole ("was unregistered at") if one of them was unregistered by an instant
still in the active timeline: wait until that instant is archived, or register the other partitions with the procedure
below. It works only through the datasource in append mode or the write client.
`run_bootstrap` and HoodieStreamer `--run-bootstrap` refuse an existing table, and their overwrite option
(`bootstrap_overwrite`, `--bootstrap-overwrite`) **deletes it first**. With those, register more partitions with the
procedure below.

**Later (table with data):**

```sql
call register_zero_copy_bootstrap_partitions(
  table => 'db.t',
  partitions => 'datestr=2022-01-01,datestr=2022-01-02',
  source_base_path => 's3://bucket/source_table',   -- only if the table has no bootstrap base path yet
  options => 'hoodie.metadata.index.column.stats.enable=false,hoodie.metadata.index.partition.stats.enable=false');
```

Partitions are given by name. Registering by a filter on partition values (`partition_filter`), with a `dry_run`, is a
follow-up and not available yet.

Use `path => '<table path>'` instead of `table =>` for a table not in the catalog. Registration is rejected for a
partition that is already registered, already exists under the table, or was unregistered recently (while the
unregistering instant is still in the active timeline).

Concurrent registrations need the usual multi-writer setup (a lock provider and optimistic concurrency control).

## 3. Check the result

- `.hoodie/.aux/.register_only_bootstrap/` holds one snapshot per registering instant; the latest completed lists every
  registered partition.
- `hoodie.properties` has `hoodie.bootstrap.register.only.enable=true` and `hoodie.bootstrap.base.path`.
- Nothing appears under `<table>/<partition>` for a registered partition.
- `select count(*) from db.t where datestr = '2022-01-01'` reads the source files. Hudi meta columns are null for
  these rows.
- Meta sync: the first sync adds all partitions; set `hoodie.meta.sync.incremental=false` to always sync the full list.

## 4. Writing

Registered partitions are read-only. Inserts, upserts, deletes, insert overwrite and drop partition that touch one fail
with "registered by zero copy bootstrap and are read-only". Native partitions take writes as usual.

Known behavior: incremental queries and Spark streaming reads skip registrations. A stream continues, but never delivers
the rows of registered partitions; backfill them downstream if they are needed there.

## 5. Take a partition out

```sql
call unregister_zero_copy_bootstrap_partitions(
  table => 'db.t',
  partitions => 'datestr=2022-01-01',
  options => 'hoodie.metadata.index.column.stats.enable=false,hoodie.metadata.index.partition.stats.enable=false');
```

The partition leaves the table; its files stay under the source root. With the metadata table, a later clean removes its
entries: once the unregistration is past the cleaner's retention with the default policy (`KEEP_LATEST_COMMITS`), or
the next one with `KEEP_LATEST_FILE_VERSIONS`. Nothing under the source root is ever deleted.

Unregistering the last partition ends the restrictions of the table: `hoodie.bootstrap.register.only.enable`,
`hoodie.bootstrap.base.path` and `.hoodie/.aux/.register_only_bootstrap/` are removed, metadata indexes can be turned on,
and Flink, Hive and Trino can read the table. If they are still there, the process stopped in between: the next write
removes them. To register partitions again after that, pass `source_base_path`.

Restoring to a savepoint from before the unregistration brings the partitions back, and the restrictions with them: run
the restore with the metadata indexes off (section 1).

A Spark streaming read of the table stops at an unregistration, since rows leave the table.

Time travel to an instant before the unregistration fails, whichever partitions the query matches.

## 6. Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| "supports only the files partition of the metadata table. Disable these metadata indexes" | The writer enables a metadata index other than `files` | Turn the index off for every writer (section 1) |
| "supports only the files partition of the metadata table, but the table has" | The table already has another metadata index | Write to the table once with the index off, which removes it. If a bootstrap mixing modes never completed, there is nothing to write to yet: run `call delete_metadata_table(table => 'db.t')` and bootstrap again with the index off |
| "supports only partition values that are the column values as is" / "supports only string partition columns" / "is also an ordering field" | The table's partitioning is not supported | Rewrite the partitions instead of registering them |
| "The schema has no partition column" | The schema was taken from the files, which do not hold the partition columns | Add them to `hoodie.avro.schema` as strings |
| "filters on its value ... would not find it" | The partition directory is escaped unlike the table writes it, e.g. `p=a%23b` without URL encoding | For a new table, set `hoodie.datasource.write.partitionpath.urlencode=true`; otherwise rewrite the partition |
| "does not support the bucket index" | A writer uses `hoodie.index.type=BUCKET` | Use another index while the table has registered partitions |
| "Failed insert schema compatibility check" | Registering with a schema older than the table's | Pass the table's current schema |
| "the schema must be provided in the write config" | Register-only bootstrap with no schema | Set `hoodie.avro.schema` |
| "already registered" / "already exist under the table" | The partition is in the table already | Leave it out |
| "was unregistered at" | The partition was unregistered by an instant still in the active timeline | Register it again once that instant is archived. In a second bootstrap, it blocks the other partitions too: register those with the procedure |
| "does not match the table's partitioning" | The partition name does not have one level per partition field, or is hive-style (`field=value`) and the table is not, or the reverse | Fix the name. If the source is laid out differently from the table, rewrite the partitions instead |
| "has no bootstrap base path to register partitions from" | The first registration, or the first after everything was unregistered, without a source root | Pass `source_base_path` |
| "are not registered by zero copy bootstrap" | Unregistering a partition that is not registered, or is a native one | Fix the name; section 3 shows where registered partitions are listed |
| "overlaps the table base path" | The source root is the table path, under it, or contains it | Move the source out of the table path, or create the table elsewhere |
| "can only be registered from the table's bootstrap base path" | Another source root | Move or register from the configured root |
| "set hoodie.allow.empty.commit=true" | Empty commits disabled | Enable them for the registering writer |
| "does not exist at" | A mistyped partition or source root, or the partition directory is gone | Fix the name, or restore the directory |
| "has a subdirectory" | Files nested below the partition directory | Move them into the partition directory |
| "registered or unregistered concurrently" | Another registration that started later completed first | Retry |
| "was unregistered concurrently" / "were unregistered concurrently" | The last registered partition was unregistered while registering, or while a query ran | Retry |
| "cannot read yet; read it with Spark" | Flink, Hive or Trino reading a table with registered partitions | Read it with Spark |
| "schema-on-read" | The table has a saved evolution schema, or the writer would save one | A table with a saved evolution schema cannot register partitions. Otherwise turn off `hoodie.schema.on.read.enable` or `hoodie.datasource.write.reconcile.schema` |
| "Time travel to ... is not supported" | The instant is before the latest unregistration, whichever partitions the query matches | Query a later instant |

## Limits

Copy-on-write, parquet tables partitioned by plain string columns, Spark reads only; read-only registered partitions;
metadata table `files` partition only; one source root per table; no schema-on-read evolution; no time travel before an
unregistration; registered rows are not in incremental or streaming reads; readers from earlier Hudi releases do not see
registered partitions, and other engines fail on the table.
