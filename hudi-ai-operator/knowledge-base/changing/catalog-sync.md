---
topic: changing/catalog-sync
answers:
  - What does catalog (metastore) sync do, and do I need it?
  - Which tables does a merge-on-read table register, and which one should a query use?
  - The write succeeded but the query engine cannot see the table or the new data. Why?
applies_to: Hudi 1.x, table versions 6, 8 and 9 (no difference by table version)
sources:
  - website/docs/syncing_metastore.md, syncing_aws_glue_data_catalog.md, gcp_bigquery.md, syncing_datahub.md @ asf-site ba7e6f79f7
  - HoodieSyncConfig.java, HiveSyncConfigHolder.java, HiveSyncTool.java, HoodieHiveSyncClient.java, HiveSyncMode.java, HoodieSparkSqlWriter.scala, StreamSync.java, FlinkOptions.java, BigQuerySyncConfig.java, HiveSyncProcedure.scala @ master
  - hudi-architect decision-tables (Catalog / metastore sync); hudi-rca failure-catalog HUDI-RCA-007
used_by: [table-config, write-failure-debugger, read-failure-debugger, config-lookup, design-review, catalog-info, catalog-sync-debugger, catalog-design, catalog-sync-execution]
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

# Catalog sync

## Always true

- Sync is off by default in every writer.
- Sync runs after the commit. The data is committed whether or not the sync succeeds.
- Sync writes only to the catalog: table definition, schema, partitions, table properties. It never changes the Hudi table.
- It can be turned on later for an existing table. Nothing is rewritten.
- Spark and Flink can read a Hudi table by path with no catalog entry at all.

## What it is for

A Hudi table on storage is invisible to an engine that finds tables through a catalog (Trino, Presto, Athena, Hive, BigQuery, Spark SQL by table name) until it is registered there. Catalog sync registers the table and then keeps the catalog entry current: new columns after schema evolution, and new or dropped partitions. Without it, a catalog-based engine either does not see the table, or sees an old schema and misses new partitions.

## What gets registered

| Table type | Catalog tables | Reads |
|---|---|---|
| Copy-on-write | `<table>` | The latest snapshot |
| Merge-on-read | `<table>_ro` | Read-optimized: base files only. Cheaper, and stale until compaction |
| Merge-on-read | `<table>_rt` | Real-time (snapshot): base files merged with log files. Current, and slower |
| Merge-on-read | `<table>` | Also the snapshot, registered because `hoodie.meta.sync.sync_snapshot_with_table_name` defaults to `true` |

Settings that change the names on a merge-on-read table:

- `hoodie.datasource.hive_sync.skip_ro_suffix=true` (default `false`) registers the read-optimized table as `<table>`. The snapshot is then only `<table>_rt`.
- `hoodie.datasource.hive_sync.table.strategy` (default `ALL`): `RO` or `RT` registers only that one, under the plain table name.

A consumer pointed at the wrong name sees stale data or slow queries, with no error.

## Targets

| Target | Sync tool class | Notes |
|---|---|---|
| Hive metastore | `org.apache.hudi.hive.HiveSyncTool` | The default tool class. Serves Hive, Trino, Presto and Spark SQL |
| AWS Glue Data Catalog | `org.apache.hudi.aws.sync.AwsGlueCatalogSyncTool` | Uses the AWS SDK. Reuses the Hive sync configs |
| BigQuery | `org.apache.hudi.gcp.bigquery.BigQuerySyncTool` | Own configs under `hoodie.gcp.bigquery.sync.*`. Lists base files only, so a merge-on-read table is read as read-optimized |
| DataHub | `org.apache.hudi.sync.datahub.DataHubSyncTool` | Discovery and governance metadata. Not a query path |
| Alibaba Cloud AnalyticDB | `org.apache.hudi.sync.adb.AdbSyncTool` | Present in `hudi-sync/hudi-adb-sync` |

Several tools can run on each commit: list them comma-separated in `hoodie.meta.sync.client.tool.class`.

## Hive sync modes

`hoodie.datasource.hive_sync.mode` selects how the Hive sync tool talks to Hive.

| Mode | How | Needs |
|---|---|---|
| `hms` | Thrift calls to the metastore | `hoodie.datasource.hive_sync.metastore.uris` (default `thrift://localhost:9083`) |
| `jdbc` | Statements through HiveServer2 | `hoodie.datasource.hive_sync.jdbcurl` (default `jdbc:hive2://localhost:10000`), username, password |
| `hiveql` | Runs Hive query language through the Hive driver in the writer process | Hive libraries and configuration on the writer |

The effective default differs per writer. For Spark and Hudi Streamer the mode has no default; when it is unset the tool follows the deprecated `hoodie.datasource.hive_sync.use_jdbc`, which defaults to `true`, so the result is `jdbc`. For Flink, `hive_sync.mode` defaults to `hms`. Set the mode explicitly. `hms` is the usual choice.

## How it is turned on

| Writer | Switch | Tool class |
|---|---|---|
| Spark DataFrame writer, Spark SQL, Structured Streaming | `hoodie.datasource.meta.sync.enable=true` (the older `hoodie.datasource.hive_sync.enable=true` also turns it on) | `hoodie.meta.sync.client.tool.class` |
| Hudi Streamer | `--enable-sync` (`--enable-hive-sync` is the older flag) | `--sync-tool-classes` |
| Flink | `hive_sync.enabled=true` | Hive sync; `hive_sync.mode` picks `hms`, `jdbc`, `hiveql` or `glue` |
| Kafka Connect | `hoodie.meta.sync.enable=true` | `hoodie.meta.sync.classes` |

Common settings: `hoodie.datasource.hive_sync.database` (default `default`), `hoodie.datasource.hive_sync.table` (taken from the table name when unset), `hoodie.datasource.hive_sync.partition_fields` and `hoodie.datasource.hive_sync.partition_extractor_class` (both inferred from the table's partitioning in most cases; the fallback extractor is `org.apache.hudi.hive.MultiPartKeysValueExtractor`).

`hoodie.datasource.meta_sync.condition.sync` (default `false`): when `true`, sync runs only on a schema or partition change. With the default, every commit updates the catalog.

Glue table versions: `hoodie.datasource.meta.sync.glue.skip_table_archive` (default `true` since 0.14.0) tells Glue not to keep the previous table version on each update. With the default, commits do not pile up Glue table versions. Set to `false`, every table update stores a version.

## Running it on demand

- Spark SQL procedure: `CALL hive_sync(table => '<table>', mode => 'hms', metastore_uri => '<uri>')`. Other optional parameters: `username`, `password`, `use_jdbc`, `partition_fields`, `partition_extractor_class`, `strategy`, `sync_incremental`.
- The standalone sync tool: `hudi-sync/hudi-hive-sync/run_sync_tool.sh`, which runs `org.apache.hudi.hive.HiveSyncTool`. Main arguments: `--base-path` (required), `--database`, `--table`, `--partitioned-by`, `--sync-mode`, `--metastore-uris` or `--jdbc-url`.
- To add sync to an existing table: run the tool once to register it, then add the switch to the writer so later commits keep it current.

## What working looks like

- The catalog shows the tables in "What gets registered", with the current schema.
- Partitions in the catalog match the partitions on storage.
- The catalog table has a `last_commit_time_sync` property holding the last synced commit. A value well behind the latest commit on the timeline means sync has stopped.

## Looks wrong but is fine

- Three catalog tables for one merge-on-read table.
- `<table>_ro` behind `<table>_rt`. It catches up when compaction runs.
- No catalog entry for a table that only Spark or Flink reads by path.
- A BigQuery table over a merge-on-read table that lacks recent updates. It reads base files only.

## What goes wrong

"Written but invisible" has two shapes. In the first, the write job reports a failure in the sync step after the commit: the commit is on the timeline, the data is on storage, and the catalog was not updated. In the second, nothing fails: sync was never turned on, or it targets a different catalog, database or table name than the query engine reads.

| Symptom | Usual cause | See |
|---|---|---|
| Job fails after commit with `HoodieHiveSyncException: Got runtime exception when hive syncing`, or `Could not sync using the meta sync class` | Sync mode and catalog wiring do not match; metastore not reachable; Hive metastore version not compatible | `lists/failure-patterns` (HUDI-RCA-007) |
| Log shows `thrift://localhost:9083` when another metastore or Glue was intended | The intended catalog config never took effect, so the default URI was used | same |
| `Unable to instantiate ... SessionHiveMetaStoreClient` | Metastore client cannot be created: wrong URI, missing Hive configuration or libraries | same |
| Sync fails on a rename, or `NoSuchObjectException: table not found` | Uppercase in the table or database name. Use lowercase everywhere | same |
| Sync succeeds, queries return no rows or wrong partition values | Partition extractor does not match the partition path layout | same |
| Engine does not see the table, no error anywhere | Sync is off; or the engine reads a different catalog or database | this topic |
| New columns or partitions missing in the engine | Sync stopped running or is failing; or exceptions are ignored through `hoodie.datasource.hive_sync.ignore_exceptions=true` | this topic |
| Glue sync starts failing after many commits | Too many table versions in Glue: `hoodie.datasource.meta.sync.glue.skip_table_archive` was set to `false`, or the table was synced by a release before 0.14.0. Set it back to `true` (and delete old versions in Glue); `condition.sync=true` only reduces how often the table is updated | this topic |
| BigQuery partition pruning does not work | Table is not hive-style partitioned (`hoodie.datasource.write.hive_style_partitioning=true`), which is fixed at table creation | `changing/in-place-changes` |

In the Spark writers and Hudi Streamer a failed sync throws after the commit, so the job fails while the data is committed. Rerunning the write to "fix" it writes the data again; run the sync on demand instead.

## Choosing

- Decide from what reads the table. Only Spark or Flink by path: no sync needed.
- Hive, Trino, Presto or Spark SQL by name: Hive metastore, mode `hms`.
- On AWS with Athena or a Glue-backed engine: the Glue sync tool. Set the tool class explicitly, and set conditional sync.
- BigQuery: the BigQuery tool, hive-style partitioning, and the manifest option (`hoodie.gcp.bigquery.sync.use_bq_manifest_file=true`; default `false`).
- DataHub is additive. Run it next to a query catalog, not in place of one.
- Merge-on-read: tell consumers which name to query. `_ro` for cheap and slightly stale, `_rt` or the plain name for current.

## Related

`writing/writers`, `concepts/table-types`, `concepts/query-types`, `concepts/partitioning`, `changing/in-place-changes`, `lists/failure-patterns`.
