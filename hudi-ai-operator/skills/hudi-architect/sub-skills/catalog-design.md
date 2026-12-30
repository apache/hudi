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

# catalog-design

Use to decide whether the table is registered in a catalog, in which one, and how it stays current.
Follow the [shared rules](README.md). Needs `engines`, the storage location, the table type and
the partitioning. Load `changing/catalog-sync`.

## Decide whether a catalog is needed

Ask whether anything must find the table **by name**.

- **Spark or Flink reading by path only** — no catalog. Say so and stop here. It can be added
  later without rewriting data.
- **Trino, Presto, Athena, Hive, BigQuery or Spark SQL by name** — yes.
- **BigQuery possible later** — keep this open by setting
  `hoodie.datasource.write.hive_style_partitioning` to `true` now. It is fixed at creation.

Check that the engine can read the storage. Athena needs S3 and BigQuery needs GCS. If they do not
match, ask which one is wrong.

## Choose the catalog

Ask what the platform already runs and use it. Otherwise:

| Readers | Tool class for `hoodie.meta.sync.client.tool.class` | Extra bundle |
| --- | --- | --- |
| Hive, Trino, Presto, Spark SQL | `org.apache.hudi.hive.HiveSyncTool`. This is the default | None |
| Athena, or Trino on AWS | `org.apache.hudi.aws.sync.AwsGlueCatalogSyncTool` | `hudi-aws-bundle` |
| BigQuery | `org.apache.hudi.gcp.bigquery.BigQuerySyncTool` | `hudi-gcp-bundle` |
| DataHub, for discovery | `org.apache.hudi.sync.datahub.DataHubSyncTool`, next to one of the above | `hudi-datahub-sync-bundle` |

DataHub does not make a table queryable. A missing bundle fails at the first sync, not at submit.

## Check the name

Ask for the database and table name. Use lowercase, because uppercase names can break the sync.
Then check whether the name is free:

```sh
python3 "$hudi_tools_dir/scripts/catalog_lookup.py" --table "$database.$table"
```

For a Hive metastore that this machine is not configured for, add `--metastore-uri "$uri"`. For Glue
in another region, add `--glue-region "$region"`.

| `status` | Meaning |
| --- | --- |
| `not_registered` | The name is free in that catalog |
| `registered` | The name is taken. Show `location` and ask for another name |
| `unreachable`, `not_configured`, `client_missing` | Not known. Record it as something to check before the first write |

A merge-on-read table also uses the `_ro` and `_rt` names. The lookup checks those too.

## Choose the settings

- **Hive metastore:** set `hoodie.datasource.hive_sync.mode` to `hms` and
  `hoodie.datasource.hive_sync.metastore.uris`. Without a mode, Spark falls back to JDBC.
- **Glue:** set `hoodie.datasource.hive_sync.database` and `hoodie.datasource.hive_sync.table`. It uses
  the same names as Hive but needs no mode or metastore address.
- **Glue, or frequent commits:** set `hoodie.datasource.meta_sync.condition.sync` to `true`, so the
  catalog changes only when the schema or the partitions do.
- **BigQuery:** set `hoodie.gcp.bigquery.sync.use_bq_manifest_file` to `true` and hive-style
  partitioning. Ask for the values of `hoodie.gcp.bigquery.sync.project_id`,
  `hoodie.gcp.bigquery.sync.dataset_name` and `hoodie.gcp.bigquery.sync.dataset_location`. The dataset
  must exist. A partitioned table also needs `hoodie.gcp.bigquery.sync.source_uri_prefix`, or it is
  registered without partition columns. It reads base files only, so a merge-on-read table looks stale until compaction.
- **Partition values:** Hudi chooses the extractor from the partitioning. Leave
  `hoodie.datasource.hive_sync.partition_extractor_class` out. With several partition columns,
  make sure no single value contains a `/`, or it is split into extra columns. Use `yyyy-MM-dd`.

A Spark job turns sync on with `hoodie.datasource.meta.sync.enable`. Hudi Streamer uses the flags
`--enable-sync` and `--sync-tool-classes`. If only the Streamer syncs, leave that property out of the
bundle and put the flags in `operations`. Check any other setting with
[`config_lookup.py`](concurrency-design.md#choose-the-lock-provider).

## Say what gets registered

| Table type | Names | What readers get |
| --- | --- | --- |
| Copy-on-write | `orders` | Current data |
| Merge-on-read | `orders`, `orders_rt` | Current data, slower |
| Merge-on-read | `orders_ro` | Faster, stale until compaction |

**Check that the engine merges log files.** Spark, Athena and Presto do. Trino documents only
read-optimized queries for merge-on-read, so there treat every name like `_ro` unless the user's
version is shown to do more. For any other engine, check its documentation.

For merge-on-read, name the one each reader in `engines` should use. If a reader sees only base files,
compare the time between compactions with `freshnessSeconds`. If it is too long, go back to the table
type or the compaction interval. The wrong name gives stale data with no error.

## Return

Add the choice to `design.json`. For a Hive metastore the bundle needs:

```json
{"bundle": {"writer": {
  "hoodie.datasource.meta.sync.enable": "true",
  "hoodie.datasource.hive_sync.mode": "hms",
  "hoodie.datasource.hive_sync.metastore.uris": "thrift://metastore:9083",
  "hoodie.datasource.hive_sync.database": "sales",
  "hoodie.datasource.hive_sync.table": "orders"}}}
```

- Add to `operations` that sync runs after the commit. If it fails, the job fails but the data is
  already written, so run the sync again and not the write.
- With several writers, say which ones sync.
- If no catalog is needed, record that as a decision with its reason.
