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
# RFC-TBD: Zero-Copy Bootstrap of Partitions

## Proposers

- @nsivabalan

## Approvers

- TBD

## Status

Issue: [apache/hudi#18135](https://github.com/apache/hudi/issues/18135)

Draft, phase 1 implemented in the accompanying pull request. Operating steps are in [runbook.md](runbook.md).

## Abstract

Onboarding a large Hive table to Hudi usually splits its partitions by age. Recent partitions are rewritten
(`FULL_RECORD` bootstrap), older ones are bootstrapped with `METADATA_ONLY` (skeleton files built by reading record
keys). Both modes read the source files. For partitions in cold or archive storage (for example S3 Glacier) that read
triggers a retrieval, which is expensive, slow, or not allowed. Today such partitions are left out of the table, and
queries over it are silently incomplete.

This RFC adds a third bootstrap mode, `REGISTER_ONLY` (zero-copy bootstrap). A registered partition is added to the
table in place: its files are **listed, never read**, nothing is copied and nothing is written under the table for it.
It is read through Hudi like any other partition, and read only when a query touches it. Registered partitions are
read-only.

## Background

- `METADATA_ONLY` bootstrap writes a skeleton file per source file and links the two in the bootstrap index. Readers
  stitch skeleton and source columns together. Building skeletons reads every record key.
- `FULL_RECORD` bootstrap rewrites the data.
- Neither suits partitions that are rarely or never queried, cannot be read cheaply, and never change.

## Design

### Turning it on

The existing bootstrap configs and entry points are reused; there is no separate feature to learn.

```properties
hoodie.bootstrap.base.path=s3://bucket/source_table
hoodie.bootstrap.mode.selector=org.apache.hudi.client.bootstrap.selector.RegisterOnlyBootstrapModeSelector
```

- The new selector registers every partition of the bootstrap base path.
- A custom selector may mix modes: some partitions rewritten (`FULL_RECORD` / `METADATA_ONLY`), others registered.
  The regex selector does not support `REGISTER_ONLY`, because it gives non-matching partitions "the other mode",
  which is undefined with three modes.
- Partitions can be registered later, at any time, through a Spark procedure (below).
- The mode selector is a bootstrap-time setting only. It is not stored, and nothing after the bootstrap consults it:
  each partition's own persisted record decides how it is read.

### Table properties

| Property | Meaning |
|---|---|
| `hoodie.bootstrap.base.path` | Source root (existing property). Every registered partition lives under it. Set on the first registration if absent; registering from another root is rejected. |
| `hoodie.bootstrap.zero.copy.enable` | Written by the system: the table may have registered partitions, so readers load the registry. Tables without it pay nothing. |

### Registry

Registered partitions are recorded under `.hoodie/.aux/.zero_copy_bootstrap/<instant>.json`. Each registering or
unregistering instant writes a full snapshot:

```json
{"version": 1, "partitions": {"datestr=2022-01-01": {"instantTime": "20261218101500000"}}}
```

- A snapshot is written before its instant completes. Readers use the snapshot of the instant that **completed last**,
  so a failed registration is never seen. Rolling an instant back deletes its snapshot.
- The `version` field allows the format to evolve (for example, per-partition source roots).

### Recording files

A registered file is recorded the way Hudi already records externally created files:
`<original file name>_<registering instant>_hudiext`. The original name becomes the file id and the registering
instant the commit time, so no skeleton or mapping is needed.

Where a recorded file lives is decided **per file**: a file carrying the external marker in a registered partition
lives under the bootstrap base path; any other file lives under the table. Phase 1 never writes into a registered
partition, but this keeps the layout open for writes in a later phase.

### Registering

Registration is a replace commit, marked in its extra metadata.

1. **Checks, before anything changes.** A partition is rejected when it is already registered, already exists under
   the table, is bootstrapped with skeleton files, or was unregistered by an instant still in the active timeline. The
   table must have no metadata table partition other than `files`, and the writer must not be configured to build one.
2. **With the metadata table:** the partitions' files are listed and committed as write stats, so the `files`
   partition records them.
3. **Without it:** nothing is listed. The commit names the partitions with no files, so incremental meta sync still
   sees them; readers list the files where they live.
4. **Registry snapshot:** written in the pre-commit step, on top of the latest completed snapshot. With a multi-writer
   setup this runs under the commit lock, so concurrent registrations do not lose each other's partitions.

During bootstrap, the selector runs before any schema is read. The schema comes only from partitions being rewritten,
or else from the write config: files of registered partitions are never opened. Bootstrapping a table that already has
data only registers partitions not yet registered and not under the table; other modes still need an empty table.

### Unregistering

A Spark procedure takes partitions out of the registry. Its replace commit replaces the partitions' file groups and
writes a snapshot without them. Files are never deleted: the cleaner later drops the replaced entries from the
metadata table by their recorded names under the table, which never exist.

### Reading

- **With the metadata table:** registered partitions are in the `files` partition; their recorded files resolve to the
  bootstrap base path.
- **Without it:** partition listing adds registry partitions (filtered by prefix and partition predicate); a
  registered partition's files are listed live under the bootstrap base path.
- **Spark file index:** registered partitions are never dropped by partition pruning shortcuts that check for a
  folder under the table.
- Rows of registered partitions have null Hudi meta columns; the partition column comes from the partition path.

### Writing

- Inserts, upserts, deletes, insert overwrite and delete partition touching a registered partition are rejected, early
  in the write and again before commit.
- Clustering plans leave registered partitions out.
- Native partitions are unaffected. Every new code path is gated on `hoodie.bootstrap.zero.copy.enable`.

### Metadata table

Only the `files` partition is supported on a table with registered partitions. Building column stats, partition stats,
bloom filters, the record-level index, secondary or expression indexes would read the registered files, so it is
refused with an error naming the configs to turn off. This applies to the whole table, native partitions included.

### Meta sync

The first sync of a table lists all partitions, registered ones included. `hoodie.meta.sync.incremental=false` forces a
full listing on every sync. The metastore partition location is `<table>/<partition>`, which does not exist for a
registered partition, so only Hudi-aware readers that resolve it through the registry see its data.

## Interfaces

- Bootstrap mode `REGISTER_ONLY`; selector `RegisterOnlyBootstrapModeSelector`.
- `call register_zero_copy_bootstrap_partitions(table => 'db.t', partitions => 'p1,p2' [, source_base_path => '...'])`
- `call unregister_zero_copy_bootstrap_partitions(table => 'db.t', partitions => 'p1')`
- Both procedures also accept `path =>` instead of `table =>`, and `options =>`.

## Rollout / compatibility

- Tables without registered partitions behave exactly as before.
- **Readers from earlier releases** ignore `hoodie.bootstrap.zero.copy.enable`. With the metadata table they fail on
  missing files; without it they silently miss registered partitions. A version gate (table version or required-feature
  check) is needed before such tables are read by mixed reader versions. Not part of phase 1.

## Limitations (phase 1)

- Copy-on-write, partitioned tables, Spark.
- Registered partitions are read-only; no promotion to native partitions.
- Metadata table: `files` partition only.
- One source root per table.
- Other engines (Flink, Hive input format, Presto/Trino) do not resolve registered partitions yet.
- No version gate yet.

## Phases

1. **Register and read** (this RFC's pull request): bootstrap mode, procedures, read paths, write rejection.
2. **Version gate** for older readers; other engines' read paths.
3. **Promotion and writes:** turning registered partitions into native ones, and writes into registered partitions
   (being worked on).
4. Registry snapshot cleanup, metadata table validator support, merge-on-read tables, rule-based mode selector.

## Test plan

- Reads with and without the metadata table: registered only, native only, both.
- A registration that never completes is invisible; rollback deletes its snapshot.
- Metadata table built later from a listing includes registered partitions.
- Writes, insert overwrite and delete partition into registered partitions are rejected.
- Repeated registration; rejection of duplicates, partitions under the table, another source root, re-registration
  after unregistration, and metadata indexes other than `files` (without changing the table config).
- Unregister, then clean: entries removed, no file deleted.
- Without the metadata table the registration commit names partitions only.
- Register-only bootstrap; a second bootstrap registers only new partitions; mixed full-record and register-only
  bootstrap never reads the registered partition's files.
- Spark procedures by table name and by path.
