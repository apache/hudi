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

# Foundation tools

How a sub-skill calls each tool and reads what it returns. `$HUDI` is this skill's `scripts`
directory. Run a tool with `uv run "$HUDI/<tool>.py" ...` (which installs its pinned
dependencies) or `python3` where they are installed. Pass each value as one argument and keep
credentials out of arguments: storage and catalog credentials come from the session's own
configuration.

Every tool prints one JSON object (see the [README](../README.md)). In all of them:

- Align each row with `columns`. `null` is unknown, never zero or false.
- Relay every `warnings` entry. A `gaps` entry is a capability `hudi-rs` lacks: say the value is
  unknown and name the issue in `tracked_in`; do not work around it.
- On `error`, relay `code`, `message` and `remedy`. Stop the dependent steps; keep findings
  that did not depend on the failed call.
- `engine` is the back end that answered; cite it with the facts.

| Tool | Called by | Answers |
|---|---|---|
| `table_detect.py` | `table-format-detection`, `source-table-assessment` | Which format, which version, is it supported |
| `catalog_lookup.py` | `catalog-info`, `catalog-sync-debugger`, `catalog-design`, `source-table-assessment`, `migration-validation` | What each catalog has registered |
| `sync_validate.py` | `catalog-sync-debugger` | Where the catalog and storage disagree |

## table_detect.py

**When.** Once per table, before any other tool reads it.

```sh
uv run "$HUDI/table_detect.py" --path "$path"
uv run "$HUDI/table_detect.py" --catalog hms --table "$database.$table" [--metastore-uri thrift://host:9083]
uv run "$HUDI/table_detect.py" --catalog glue --table "$database.$table" [--glue-region us-east-1]
```

**Returns** one row: `format` (`hudi`, `iceberg` or `hudi-managed-iceberg`), `managed_by`,
`name`, `table_type`, `table_version`, `timeline_layout_version`, `table_format` (the
`hoodie.table.format` property), `supported`, `support_detail`, `location` (the resolved base
path; use it for every later call) and `resolved_from` (the path, or the catalog registration
it was resolved from; a merge-on-read table registered only as its `_ro` and `_rt` views is
found through them).

**Reading it.** `supported: false` means `hudi-rs` does not read this table version: stop
before tools that read the timeline or data, say so with `support_detail`, and offer the Spark
SQL procedure. For `iceberg`, `supported` is null: switch to the
Iceberg tools, which read the format version. `TABLE_NOT_FOUND` means neither format is at the
path; `TABLE_NOT_READABLE` can mean that only the Iceberg check could not run, so the format is
unknown. Never infer the format from a name.

## catalog_lookup.py

**When.** For registrations in the Hive metastore or Glue, and which catalogs answer.

```sh
uv run "$HUDI/catalog_lookup.py" --table "$database.$table" [--catalog all|hms|glue]
uv run "$HUDI/catalog_lookup.py" --path "$path" [--database "$database"]
uv run "$HUDI/catalog_lookup.py" --table "$database.$table" --detail columns|partitions
```

Catalog addresses: `--metastore-uri`, one or several separated by commas and tried in turn (else `HIVE_METASTORE_URIS` or `hive-site.xml`),
`--glue-region` and `--glue-catalog-id` (else the session's AWS configuration).

**Returns**, for `--detail summary`: `catalog`, `status` (`registered`, `not_registered`,
`unreachable`, `not_configured`, `client_missing`), `database`, `table`, `query_type`
(`snapshot` or `read_optimized`), `table_type`, `location`, `location_matches` (with
`--path`), `is_hudi`, `column_count`, `partition_keys`, `partition_count`,
`last_commit_time_sync`, `detail`. A table name also finds its `_ro` and `_rt` registrations.
`columns` returns `catalog`, `database`, `table`, `position`, `column`, `type`,
`is_partition_key`; `partitions` returns `catalog`, `database`, `table`, `values`, `location`.

**Reading it.** Only `not_registered` means the catalog does not have it. `unreachable`,
`not_configured` and `client_missing` leave registration unknown. A null `partition_count`
means there were more than `--max-partitions` (at most 32766 for the Hive metastore) or, as a
warning then says, that the partitions could not be read. `--detail partitions` leaves out a
registration whose partitions could not be read and names it in a warning. With `--path`, a warning says when the scan
stopped at `--max-tables`. Never register or sync from this lookup.

## sync_validate.py

**When.** To check a registration against the table on storage, for `catalog-sync-debugger`.
Port of hudi-cli `sync validate`, which compared two registrations; this one compares a
registration with storage.

```sh
uv run "$HUDI/sync_validate.py" --path "$path" --table "$database.$table" [--catalog hms]
uv run "$HUDI/sync_validate.py" --path "$path" [--database "$database"]
```

**Returns** `catalog`, `database`, `table`, `check`, `status` (`MATCH`, `MISMATCH`,
`UNCHECKED`), `catalog_value`, `storage_value`, `detail`, for each registration and each
check: `location`, `is_hudi`, `last_synced_commit`, `partition_keys`, `columns`,
`column_types`, `partitions`.

**Reading it.** `last_synced_commit` MISMATCH with "N completed commit(s) after the last
sync" means that `last_commit_time_sync` is N commits old. Either the writer did not sync after
them, or it syncs with `hoodie.datasource.meta_sync.condition.sync=true`, which leaves the value
alone while no schema, property or partition changes, until it is older than half of the active
timeline. Ask which one applies before calling the sync broken; with that setting and the other
checks MATCH, nothing is wrong. A MATCH compares requested times: with several writers, a commit
that was requested earlier but completed after the sync is not detected. `partitions`
names partitions with files that are not registered and registered partitions without files.
A timestamp registered as `bigint`, also inside a struct, list or map, is a MATCH: that is how
the sync registers timestamps unless it is told to keep them. Names are compared ignoring case, as the catalogs store them in lower case.
`CATALOG_NOT_REACHABLE` means no catalog could be read, so nothing was checked;
`TABLE_NOT_FOUND` means the catalogs that answered have no registration of the table; its
message names any that did not answer. `partitions` is UNCHECKED, with the reason, when the
catalog's partitions could not be read. On a table without a completed commit
`last_synced_commit` has no `storage_value`, and the schema checks use the schema the table was
created with, or are UNCHECKED when it records none. Storage partitions are read from the latest file slices, which lists the table:
expect it to take longer on a table with many partitions. Hand the mismatches to
`catalog-sync-debugger`; never sync or repair from this tool.
