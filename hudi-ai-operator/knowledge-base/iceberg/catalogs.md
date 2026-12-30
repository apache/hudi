---
topic: iceberg/catalogs
answers:
  - What does a catalog do for an Iceberg table, and why does a commit need one?
  - Which catalog types exist and how do they differ?
  - How do I register an existing Iceberg table in a catalog?
  - The catalog and the files on storage disagree. Which one is right?
  - A commit timed out. Did it succeed, and may I clean up its files?
applies_to: Apache Iceberg 1.12.0 (the release that iceberg.apache.org/docs/latest describes on 2026-12-18); PyIceberg 0.12.0 where noted.
sources:
  - iceberg site/docs/terms.md; docs/docs/reliability.md, spark-configuration.md, spark-procedures.md, spark-queries.md, catalog-properties.md, configuration.md, aws.md, jdbc.md, nessie.md @ tag apache-iceberg-1.12.0
  - iceberg format/spec.md (Optimistic Concurrency, File System Tables, Metastore Tables) and open-api/rest-catalog-open-api.yaml @ tag apache-iceberg-1.12.0
  - "iceberg Java source @ tag apache-iceberg-1.12.0: api exceptions/CommitStateUnknownException.java, CleanableFailure.java; core CatalogUtil.java, CatalogProperties.java, BaseMetastoreTableOperations.java, SnapshotProducer.java; hive-metastore HiveTableOperations.java; aws glue/GlueTableOperations.java; spark/v4.0 source/SparkWrite.java, procedures/RegisterTableProcedure.java"
  - iceberg-python mkdocs/docs/api.md @ tag pyiceberg-0.12.0 (Register a table, Static table)
used_by: [table-config, commit-detail, catalog-info, data-correctness-debugger]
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

# Iceberg catalogs

## Always true

- The state of an Iceberg table is one metadata file (`*.metadata.json`). The catalog holds the pointer to the current one.
- A commit writes a new metadata file and asks the catalog to swap the pointer from the old file to the new one. The swap is atomic; it is the commit.
- If the swap fails because another writer committed first, the writer rebuilds its metadata on the new state and retries.
- The catalog pointer is the truth. A metadata file on storage that the catalog does not point to, and that the current metadata file does not list in its log, is not part of the table.
- Readers load the metadata file that was current when they started and are not affected by later commits until they refresh.

## What it is for

A catalog maps a table name to the location of its current metadata file, and does
the create, drop and rename of tables and namespaces. Its most important job is
tracking the current metadata. Data files, manifests and metadata files live on
storage; the catalog stores only the pointer (and, for some types, a copy of some
properties).

## Catalog types

| Type (`type=` in Spark) | One line |
|---|---|
| REST (`rest`) | A server behind the Iceberg REST API. Commit logic lives on the server, so one client works with any backend |
| Hive metastore (`hive`) | Namespaces and tables are tracked in a Hive metastore. Through `SparkCatalog` it loads only Iceberg tables |
| AWS Glue (`glue`) | A namespace is a Glue database and a table is a Glue table. Commits use Glue optimistic locking on the table version by default |
| JDBC (`jdbc`) | The pointer is a row in a relational database. The database must support atomic transactions |
| Hadoop (`hadoop`) | Directory-based, no service. Commits by atomic rename of `v<N>.metadata.json`. The spec marks this scheme deprecated and unsafe on object stores and local file systems; on S3 it needs a lock manager |
| Nessie (`nessie`) | A Nessie server. Adds git-like branches and tags across tables and multi-table transactions |

`type` also accepts `bigquery`. A custom implementation can be named with `catalog-impl` when `type` is not set.

## How it is configured

In Spark a catalog is a set of properties under `spark.sql.catalog.<name>`:
the class (`org.apache.iceberg.spark.SparkCatalog`, or `SparkSessionCatalog` to add
Iceberg to the built-in catalog), `type`, and `uri` or `warehouse`. Tables are then
addressed as `<name>.<namespace>.<table>`.

Catalog entries are cached on the client: `cache-enabled` defaults to `true` with
`cache.expiration-interval-ms` of 30000 (30 seconds). A session can therefore show a
state up to that old.

## Why a commit needs the catalog and a read does not

| Operation | Needs | Why |
|---|---|---|
| Commit | The catalog | Only the catalog can do the atomic check-and-swap of the pointer. Without it two writers can both believe they committed |
| Read through the catalog | The catalog once, to get the metadata location | Then everything is read from storage |
| Read from a metadata file path | Storage only | A metadata file lists its snapshots, and each snapshot lists its manifests and data files. PyIceberg: `StaticTable.from_metadata("<path>/metadata/<file>.metadata.json")`, read-only |

A read that starts from a path sees the table as of that file, not the current table.
It is useful for inspection when the catalog is unreachable or suspected wrong. In
Spark, `spark.read.format("iceberg").load("<path>")` loads a path as a Hadoop table
(table root, not a metadata file).

## Registering an existing table

`register_table` creates a catalog entry for a metadata file that already exists. No
files are written or moved.

- Spark: `CALL <catalog>.system.register_table(table => 'db.tbl', metadata_file => '<path>.metadata.json')`. It returns the current snapshot id, the record count and the data file count.
- PyIceberg: `catalog.register_table(identifier=..., metadata_location=...)`; `overwrite=True` replaces an existing entry.

The docs warn: the same metadata file registered in more than one catalog can lead to
missing updates, data loss and table corruption. Each catalog would move its own
pointer and neither would know of the other's commits. Use it only when the table is no
longer registered elsewhere, or when moving a table between catalogs.

## What working looks like

- The catalog's metadata location equals the newest entry in the table's `metadata_log_entries` metadata table.
- The `snapshots` and `history` metadata tables read through the catalog show the commits the writers reported.
- Occasional commit retries under concurrent writers, within `commit.retry.num-retries` (default 4).

## Looks wrong but is fine

- A metadata file on storage that is newer than the catalog pointer. A writer writes its metadata file before asking for the swap; one that stopped in between leaves the file behind. It is an orphan (`iceberg/maintenance`).
- Many old `*.metadata.json` files. They are kept by default (`iceberg/write-properties`, metadata retention).
- A reader that does not see a commit made seconds ago: client-side catalog cache.
- A `version-hint.text` file in the metadata folder. It belongs to the file-system scheme; PyIceberg can use it to resolve the latest metadata file from a table root path.

## When the catalog pointer and storage disagree

| What is seen | Usual cause | What it means |
|---|---|---|
| Catalog points at a metadata file that does not exist | The file was deleted outside Iceberg, for example orphan removal with a bad path match, or a storage lifecycle rule | The table cannot be loaded: a metastore-backed catalog (Hive, Glue, JDBC) fails the load with `NotFoundException` from the file read, without retrying. Guidance: do not re-register the newest metadata file found on storage. It may belong to a write that was abandoned before the pointer swap (see "Looks wrong but is fine"). Re-register a location known to have been committed: from the catalog's own history (for example `previous_metadata_location`, or Glue table versions) or a backup of the catalog entry. If no such history exists, stop and investigate before re-pointing. Later commits are lost either way (procedure to verify per catalog) |
| Storage has newer metadata files than the pointer | Abandoned commit attempts; or a commit whose state is unknown (below); or commits made through another catalog that has the same table registered | Readers through this catalog see the older state. Do not re-point by hand before finding out which case it is |
| Two catalogs show different snapshots for the same location | The table is registered twice | The histories have forked. Pick one catalog as the owner |
| Catalog entry exists, data files missing | Files removed outside Iceberg | Scans fail on the missing files; metadata is intact |

Where the pointer is visible outside Iceberg: the DynamoDB catalog stores
`metadata_location` and `previous_metadata_location` as documented properties. The Hive
metastore and Glue catalogs keep the same two names as table parameters.

## A commit that times out: unknown commit state

A commit request can fail in a way that does not say whether the catalog applied it:
a lost connection, a timeout, or a gateway error. The REST catalog specification
names responses 500, 502 and 504 on a commit as "the commit state is unknown".

What the client does:
- It checks whether the commit landed, `commit.status-check.num-retries` times (default 3) with waits between `commit.status-check.min-wait-ms` (1000) and `commit.status-check.max-wait-ms` (60000), within `commit.status-check.total-timeout-ms` (30 minutes).
- If it still cannot tell, it raises `CommitStateUnknownException` and deletes nothing, not even manifest lists that may be unused.

Rules for an operator or agent:
- Do not clean up the files of that write. If the catalog did apply the commit, those files are the table's data, and deleting them corrupts the table.
- Do not blindly retry the write. Retrying a commit that succeeded produces duplicate records or unintended changes.
- First find out: once the catalog is reachable, look for the snapshot in the table's `snapshots` metadata table. If it is there, the commit succeeded and nothing else is needed.
- If it is not there, the write failed. Its files are orphans, and `remove_orphan_files` removes them later with its normal age threshold. Then the write can be run again.

This is different from an ordinary commit failure, where the client knows the swap
was rejected, and retries or gives up. On such a known failure (`CommitFailedException`,
`ValidationException`) the library deletes the manifests and manifest lists it wrote and Spark
deletes the data files of the job. On any other error Spark logs `Skipping cleanup of written
files` and leaves them.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| `CommitFailedException` after retries | More concurrent commits than the retry settings absorb | `iceberg/write-properties` |
| Validation failure on commit | A real conflict: a concurrent commit removed or changed what this one depends on | `iceberg/write-properties` (isolation level) |
| `CommitStateUnknownException` | Catalog timeout or lost connection during the swap | this topic |
| Lost updates with a Hadoop catalog on object storage | No atomic rename and no lock manager | this topic |
| Table shows stale data in one engine only | That engine points at another catalog, or a cached entry | this topic |

## Choosing

- Prefer a catalog with a real atomic swap (REST, Hive metastore, Glue, JDBC, Nessie). Use the Hadoop catalog only on HDFS or for local tests.
- REST when several engines and languages share tables: clients need no backend-specific code.
- One catalog owns a table. To move a table, register it in the new catalog and remove it from the old one.

## Related

`iceberg/maintenance`, `iceberg/write-properties`, `iceberg/hudi-managed-iceberg`,
`changing/catalog-sync` (how Hudi tables are registered in catalogs),
`writing/concurrency-control`.
