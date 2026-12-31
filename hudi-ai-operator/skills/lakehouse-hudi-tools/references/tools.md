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

# Foundation, table information and timeline tools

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
| `environment_check.py` | `environment-check` | What this session can reach |
| `table_desc.py` | `table-config`, `engine-compatibility-analysis`, `feature-recommendation`, `design-review` | The table's stored configuration |
| `writer_props_read.py` | `writer-properties`, `concurrency-check`, `concurrency-debugger`, `storage-cost-analysis`, `config-review` | What a writer was configured with |
| `schema_show.py` | `schema-summary`, `schema-evolution-debugger` | The current schema |
| `catalog_lookup.py` | `catalog-info`, `catalog-sync-debugger`, `catalog-design`, `source-table-assessment`, `migration-validation` | What each catalog has registered |
| `sync_validate.py` | `catalog-sync-debugger` | Where the catalog and storage disagree |
| `commits_show.py` | `write-activity` | What each completed commit wrote |
| `commit_showfiles.py` | `commit-detail` | Which files one commit wrote |
| `commit_showpartitions.py` | `commit-detail` | Which partitions some commits wrote, and how much |
| `commit_write_stats.py` | `commit-detail` | The totals of one commit |
| `write_amplification.py` | `write-activity`, `write-performance-analysis`, `layout-tuning` | How much is rewritten per updated record |
| `timeline_inspect.py` | `write-activity`, `table-service-activity`, `pending-actions`, `metadata-table-activity` and others | What is on the timeline, and what one instant holds |
| `timeline_copy.py` | `evidence-collection` | A local copy of the timeline |

The tools from `commits_show.py` on read the timeline through `hudi-rs` calls that no release has
yet. With `hudi-rs` 0.7.0, which they pin like the other tools, they return
`CAPABILITY_NOT_AVAILABLE` (`timeline_copy.py` only with `--export-json`): offer the Spark SQL
procedure that each entry names. The pins of all tools are raised together once a release has the
calls.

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
SQL procedure. `table_desc.py` still works. For `iceberg`, `supported` is null: switch to the
Iceberg tools, which read the format version. `TABLE_NOT_FOUND` means neither format is at the
path; `TABLE_NOT_READABLE` can mean that only the Iceberg check could not run, so the format is
unknown. Never infer the format from a name.

## environment_check.py

**When.** Once per session, and before an operation that may need Spark or a catalog.

```sh
uv run "$HUDI/environment_check.py" [--path "$path"] [--metastore-uri thrift://host:9083] [--refresh]
```

**Returns** one row per component: `component`, `status` (`available`, `missing`,
`unreachable`, `not_configured`, `error`), `version`, `detail`. Components: `python`, `hudi`,
`pyarrow`, `pyiceberg`, `hive-metastore-client`, `boto3`, `java`, `jcmd`, `jstack`, `jmap`,
`spark_home`, `spark_launchers`, `spark_connect`, `spark_master`, `hudi_spark_extension`,
`hive_metastore`, `glue`, and with `--path`, `table_storage`.

**Reading it.** The result is cached for 12 hours per user and configuration; a warning says
when it came from the cache. A result with an `unreachable` or `error` row is not cached, so the
next run probes again. An `error` row for `hive_metastore`, `spark_master` or
`hudi_spark_extension` can mean that `hive-site.xml` or `spark-defaults.conf` cannot be read by
this user; its `detail` names the file. Pass `--refresh` after the user changes the environment. A
detected Spark is one of the options of the Spark choice; this tool does not choose. `glue`
`available` means a credential source and a region are configured. The credentials are not
resolved (no credential process runs) and an instance or container role is not probed, so
`not_configured` on such a host leaves Glue unknown: `catalog_lookup.py` is what checks that
Glue answers.
The cache is refreshed by itself when the Spark, Hive or AWS configuration files change.

## table_desc.py

**When.** For persisted table identity, keys and write semantics. Port of hudi-cli `desc`.

```sh
uv run "$HUDI/table_desc.py" --path "$path" [--all]
```

**Returns** `field`, `value`, `property`: one row per field (`table_name`, `table_type`,
`table_version`, `initial_table_version`, `timeline_layout_version`, `record_key_fields`,
`partition_fields`, `ordering_fields`, `key_generator_type`, `key_generator_class`,
`merge_mode`, `merge_strategy_id`, `payload_class`, `legacy_payload_class`,
`partial_update_mode`, `base_file_format`, `table_format`, `meta_fields_mode`,
`populate_meta_fields`, `hive_style_partitioning`, `partition_path_urlencoded`,
`metadata_partitions`, `timeline_timezone`, `cdc_enabled`), with the property it came from, and
a `merge_property` row for each stored `hoodie.record.merge.property.*` setting.
`--all` adds a `property` row for every stored property, as the `show_table_properties`
procedure lists them.

**Reading it.** List fields are arrays in their stored order; `[]` means none (an
unpartitioned table). A null `value` means the table does not record it: never fill in a
default. The exception is `partition_fields`: null with a non-partitioned key generator
(`key_generator_type` `NON_PARTITION` or `NON_PARTITION_AVRO`, or a `key_generator_class` that
names one) also means unpartitioned, as Spark SQL `CREATE TABLE` leaves it.
`partition_fields` are column names; `--all` shows the `field:type` form that
`CustomKeyGenerator` stores.

Read the merge behavior from all of its fields. On table version 9 and later, `legacy_payload_class` is
the payload class the table was created with and no longer uses, `partial_update_mode` says
that columns are merged rather than whole records, and the `merge_property` rows carry
settings such as delete markers; `merge_mode` alone does not show them. `meta_fields_mode`,
when set, takes precedence over `populate_meta_fields`, which can then say `false` although
`_hoodie_commit_time` is populated (`COMMIT_TIME_ONLY`). On table version 6 `merge_mode` is null with a gap: Java derives it from the payload
class and ordering fields, and the tools do not. A warning says when the table version is not
read by `hudi-rs`; the properties are still right.

## writer_props_read.py

**When.** The user pastes or points to a writer's settings. Never ask for credentials or for
the table's stored configuration (use `table_desc.py`).

```sh
uv run "$HUDI/writer_props_read.py" --file "$file"
uv run "$HUDI/writer_props_read.py" --stdin < pasted.txt
```

Pasted text goes on standard input, never as an argument. `--format` (`properties`,
`spark-submit`, `sql-set`, `flink-with`, `json`) overrides the detection.

**Returns** `key`, `value`, `scope` (`hudi`, `spark`, `hadoop`, `flink`, `other`),
`source_format`, `line`, `effective`, `redacted`: one row per entry, in input order.

**Reading it.** Use rows with `effective: true`; when a key is set twice, a warning names the
lines and the last one wins, as in Spark and in Java properties. In Flink SQL the last one wins
within its own clause, the `WITH` of a table, the `SET` of an `ALTER TABLE` or an `OPTIONS` hint:
when the text has several, a warning gives the line where the options of each start, so match the
rows to their table by `line`, and let an `ALTER TABLE` change the table it names. Session settings
(`SET 'key' = 'value'`) are apart from table options. Commented-out options are left out, and a
warning gives their lines with those of options that a missing quote hides: look at these lines,
and ask if one should count. `redacted: true` means
the value was changed before it was shown: all of it is `***` when the key names a secret or a
credential (such as `basic.auth.user.info`), or a credential inside it was replaced by `***`
(as in `https://***@host`). A warning lists lines that were not understood,
such as DataFrame writer code or XML, without their text: ask for those settings as
`key=value` lines, without the secrets. These are what the writer was given, not what it ran with.

## schema_show.py

**When.** For the current columns and nested structure. Port of hudi-cli
`fetch table schema`.

```sh
uv run "$HUDI/schema_show.py" --path "$path" [--with-meta-fields] [--avro] [--limit N]
```

**Returns** `column`, `type`, `nullable`, `depth`, `parent`, `is_partition_field`,
`from_instant`: one row per field, nested fields as `parent.child`, list elements as
`parent.element`, map entries as `parent.key` and `parent.value`. Types are Arrow types
(`int32`, `int64`, `string`, `struct`, `list`, `map`, `timestamp[us]`, ...). `--avro` returns
`from_instant` and `avro_schema` (the schema text) in one row instead.

**Reading it.** Count top-level columns as rows with `depth` 0. `from_instant` is the commit
the schema comes from; it is null, with a warning, when the table has no completed commit yet
and the schema is the one it was created with. One schema says nothing about past changes.
`INSTANT_NOT_FOUND` means the table has neither. With `--with-meta-fields`, a warning says that `hudi-rs`
reports the `_hoodie_` columns as not nullable, while query engines read them as nullable.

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

## commits_show.py

**When.** For recent write activity, or for the commits that two copies of a table do not share.
Port of hudi-cli `commits show`, `commits showarchived` and `commits compare`; the procedures are
`show_commits` and `show_archived_commits`, and `commits_compare` (`table`, `path`) in place of
`--compare-path`.

```sh
uv run "$HUDI/commits_show.py" --path "$path" [--limit N] [--start T] [--end T] [--action deltacommit]
uv run "$HUDI/commits_show.py" --path "$path" --include-archived|--archived-only
uv run "$HUDI/commits_show.py" --path "$path" --compare-path "$other"
```

**Returns** one row per completed commit, delta commit or replace commit, newest first:
`instant`, `completion_time`, `action`, `timeline` (`active` or `archived`), `operation_type`,
`total_bytes_written`, `total_files_added`, `total_files_updated`, `total_partitions_written`,
`total_records_written`, `total_inserts`, `total_update_records_written`, `total_deletes`,
`total_errors`. `--compare-path` returns `instant`, `action`, `in_this_table`, `in_other_table`
for the commits that only one of the two tables has. It always reads the active and archived
timelines of both; `--archived-only` with it is `INVALID_ARGUMENT`.

**Reading it.** A completed compaction is a `commit` and a completed clustering a
`replacecommit`. Instant times are in the table's timeline timezone; `--start` and `--end` are
both included. Null totals mean that the commit's metadata could not be read, with a warning; an
empty metadata file counts as zero, also with a warning. On table version 6 `completion_time` is
null with a gap. No row in a comparison means the two tables have the same commits.
`commits_compare` answers less: only the commits after the latest one of the table that is
behind, as one text column, so a commit missing in the middle is not shown.

## commit_showfiles.py

**When.** For the files of one commit. Port of hudi-cli `commit showfiles`; the procedure is
`show_commit_files`.

```sh
uv run "$HUDI/commit_showfiles.py" --path "$path" --commit "$instant" [--partition "$partition"] [--include-archived] [--limit N]
```

**Returns** one row per file written, by partition and file id: `action`, `partition`, `file_id`,
`path`, `previous_commit`, `previous_base_file`, `total_records_written`,
`total_records_inserted`, `total_records_updated`, `total_records_deleted`,
`total_bytes_written`, `total_errors`, `file_size`.

**Reading it.** For a base file, `previous_commit` is the previous version of the file group, or
`"null"`, the string, for a new one. For a log file of a delta commit do not read it as history:
on table version 8 or later without CDC it is the delta commit itself, and it is never `"null"`,
even for a new file group. A commit that replaced files and wrote none in a partition, such as a
dropped partition, has no row for it; a warning names it.
`INSTANT_NOT_FOUND` says whether the instant is still pending or is not there; an older commit
needs `--include-archived`. `TABLE_NOT_READABLE` means that the commit's metadata cannot be read.
A warning says when the commit wrote nothing in `--partition`.

## commit_showpartitions.py

**When.** For the partitions that one or more commits wrote. Port of hudi-cli
`commit showpartitions`; the procedure is `show_commit_partitions`.

```sh
uv run "$HUDI/commit_showpartitions.py" --path "$path" --commit "$instant" [--commit "$other"] [--partition "$partition"]
uv run "$HUDI/commit_showpartitions.py" --path "$path" --latest N [--by-partition] [--include-archived] [--limit N]
```

**Returns** one row per commit and partition: `instant`, `action`, `partition`,
`total_files_added`, `total_files_updated`, `total_records_inserted`, `total_records_updated`,
`total_records_deleted`, `total_bytes_written`, `total_errors`. `--by-partition` returns one row
per partition instead, those written by most commits first: `partition`, `commit_count`,
`latest_instant` and the same totals.

**Reading it.** Use `--latest N --by-partition` for "which partitions do recent commits touch"; a
warning names the commits it covers. `total_records_updated` counts updates in existing file
groups only, as the procedure does. A new file group that starts with a log file counts under
`total_files_updated`, also as in the procedure. A partition where a commit replaced files and
wrote none has no row: `DELETE_PARTITION` drops one, `INSERT OVERWRITE` of a table can empty one.
A warning names them, so read it before saying which partitions were touched. One commit that cannot be read fails the call with
`TABLE_NOT_READABLE`: leave it out and call again. `INSTANT_NOT_FOUND` is as in
`commit_showfiles.py`.

## commit_write_stats.py

**When.** For the size, record counts and writer time of one commit. Port of hudi-cli
`commit show_write_stats`; the procedure is `show_commit_write_stats`.

```sh
uv run "$HUDI/commit_write_stats.py" --path "$path" --commit "$instant" [--include-archived]
```

**Returns** one row: `instant`, `action`, `completion_time`, `timeline`, `operation_type`,
`total_bytes_written`, `total_records_written`, `total_inserts`, `total_updates`,
`total_deletes`, `total_errors`, `avg_record_size` (bytes, rounded up), `total_files_written`,
`total_partitions_written`, `total_scan_time_ms`, `total_create_time_ms`,
`total_upsert_time_ms`.

**Reading it.** The times add up what every writer task recorded, so they are not the commit's
duration; a gap says that the duration is unknown. On the active timeline of table version 8 or
later they are null or partial, with a warning. `avg_record_size` is null when no record was
written. On table version 6 `completion_time` is null with a gap. The errors are those of
`commit_showfiles.py`.

## write_amplification.py

**When.** To see how much a table rewrites per updated record. Port of hudi-cli `stats wa`; the
procedure is `stats_wa`.

```sh
uv run "$HUDI/write_amplification.py" --path "$path" [--include-deltacommits] [--start T] [--end T] [--include-archived] [--limit N]
```

**Returns** one row per completed commit, newest first, then a `Total` row over the rows listed:
`instant`, `action`, `total_upserted`, `total_written`, `total_bytes_written`,
`write_amplification_factor` (records written over records updated), `bytes_per_upserted_record`.

**Reading it.** The factor is null, not zero, when a commit updated nothing; such a commit's
records still count in `Total`. Delta commits are left out unless `--include-deltacommits` is
passed, so on a merge-on-read table the default shows compactions and clusterings only. With it,
an update is counted by its delta commit and again by the compaction that merges it, so `Total`
leaves out the updates of compactions and log compactions and keeps their records and bytes: it
is then not the sum of the `total_upserted` column. A warning says when delta commits that a
listed compaction merged may be missing, as with `--start` or `--limit`, or without
`--include-archived`. `--limit`
counts commits: the `Total` row is extra and covers only the commits listed. One commit that
cannot be read fails the call with `TABLE_NOT_READABLE`; narrow it with `--start` and `--end`.

## timeline_inspect.py

**When.** For the timeline itself: pending or old instants, the contents of one, the history of a
file group or partition, the metadata table's timeline. Port of hudi-cli `timeline show`,
`metadata timeline show`, `commits show_inflights`, `show archived commits`, `diff file`,
`diff partition` and `repair show empty commit metadata`; the procedures are `show_timeline` and
`show_inflight_commits`.

```sh
uv run "$HUDI/timeline_inspect.py" --path "$path" [--action clean] [--state pending|completed] [--min-age-minutes N] [--start T] [--end T] [--include-archived|--archived-only] [--limit N]
uv run "$HUDI/timeline_inspect.py" --path "$path" --instant "$instant" [--action clean] [--include-archived]
uv run "$HUDI/timeline_inspect.py" --path "$path" --file-group "$file_id" [--partition "$partition"] [--include-archived]
uv run "$HUDI/timeline_inspect.py" --path "$path" --trace-partition "$partition" [--include-archived]
uv run "$HUDI/timeline_inspect.py" --path "$path" --file "$file_name" [--partition "$partition"]
uv run "$HUDI/timeline_inspect.py" --path "$path" --archive-entries [--action commit] [--limit N]
uv run "$HUDI/timeline_inspect.py" --path "$path" --empty-metadata [--include-archived]
```

`--metadata-table` reads the metadata table's timeline in every mode but `--file`.

**Returns**, for the list: `instant`, `action`, `state` (`requested`, `inflight`, `completed`),
`completion_time`, `timeline`, newest first. `--instant` and `--archive-entries` add `metadata`,
the contents as JSON; `--empty-metadata` adds `error`. `--file-group` and `--trace-partition`
return `instant`, `action`, `completion_time`, `timeline`, `event` (`written` or `replaced`),
`partition`, `file_id`, `path`, `previous_commit`, `num_writes`, `num_inserts`,
`num_update_writes`, `num_deletes`, `total_errors`, `total_log_blocks`,
`total_corrupt_log_blocks`, `total_rollback_blocks`, `total_log_records`,
`total_updated_records_compacted`, `total_bytes_written`. `--file` returns `file`, `kind` (`base`
or `log`), `partition`, `file_id`, `base_instant`, `size_bytes`, `replaced_by`,
`pending_compaction`, `pending_clustering`.

**Reading it.** Each instant is listed once, in the latest state it reached. The list always
carries a gap: when each state was reached is unknown, only the completion time is, and on table
version 6 not even that. Another gap says that indexing instants are not listed: use
`show_inflight_commits` for a stuck index build. `--min-age-minutes` warns when the table keeps
instant times in its writer's local time: say so before calling a write stuck, unless this machine
is in the writer's timezone. The archive adds completed instants only; `--archive-entries` shows the
requested and inflight ones too on version 6, and on version 8 or later a gap says that `hudi-rs`
lists only the completed ones. A null `metadata` with a warning is one that could not be read;
for a table service that has gone inflight, `--instant` gives its plan or warns that it was not
read. A trace covers the active timeline only, with a warning, unless `--include-archived` is
passed, and skips a commit it cannot read, with a warning, so its history may be incomplete. In `--empty-metadata` a null `error` is an
empty file and any other says why the metadata could not be read. `--file` finds only files of
the slices the latest snapshot retains: `INVALID_ARGUMENT` for one the cleaner removed, whose
history `--file-group` with `--include-archived` still shows. `INSTANT_NOT_FOUND` means the timeline read has no such
instant; `TABLE_NOT_FOUND` with `--metadata-table`, that the table has no metadata table.

## timeline_copy.py

**When.** To examine a timeline offline or attach it to a report. Port of hudi-cli
`export instants`; the procedure is `export_instants`.

```sh
uv run "$HUDI/timeline_copy.py" --path "$path" --dest "$folder" [--include-metadata-table] [--max-bytes N]
uv run "$HUDI/timeline_copy.py" --path "$path" --dest "$folder" --export-json [--action commit]
```

`--dest` is a local folder outside any table, new or empty. Remote storage is read through
PyArrow, with the credentials it finds.

**Returns** one row per file written: `relative_path`, `size_bytes`, `source` (`storage` for a file
copied as it is, `hudi-rs` for the JSON of an instant). `--export-json` writes
`instants/<instant>.<action>.<state>.json` for the active and archived timelines, read from the
files copied.

**Reading it.** The copy holds `.hoodie` without the metadata table and without `.hoodie/.temp`,
the markers of writes in progress; `--include-metadata-table` adds the metadata table's timeline.
Point the other tools at `--dest` to read it. Warnings give the number of files and bytes, the
links and special files left out, and a table that `hudi-rs` cannot open, which is copied as it
is. `TABLE_NOT_READABLE` saying that the table or its archived timeline changed means a writer
removed a file, or archived instants, during the copy: run it again. A warning that the archived
timeline is damaged means that the table itself lacks a file that its `_version_` file or its
manifest names. When it says that a file cannot be copied, follow the remedy it gives. Instants
added after the copy began can be missing from it. `TABLE_NOT_READABLE` also refuses a `.hoodie`
that is a link, and `--export-json` when `.hoodie` holds links. `INVALID_ARGUMENT` covers a `--dest` in use and a timeline larger than
`--max-bytes` (1 GiB by default). A failed copy keeps nothing. Without `--export-json` the copy
works with `hudi-rs` 0.7.0 too. The files can hold paths, schemas and user names: say so before
the user shares them.
