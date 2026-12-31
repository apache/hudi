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

# Read-only health tools

Run from the installed `hudi-table-health` directory. Set `TABLE` to one base path or URI.
Pass only relevant non-secret writer settings via repeated `--hoodie-conf KEY=VALUE`.
The scripts read table properties through hudi-rs. When governing writer settings are
missing the corresponding checks skip. Use `--apply-all-defaults` only if the operator
explicitly chooses stock Hudi defaults.

## Reading a result

All three commands print one JSON object. On success, zip `columns` with each array in
`rows`. The result includes `command`, `engine` (python), `table` (name, type, version),
`row_count`, `total_rows` and `truncated`. Exit 0 means the report ran, even if a check
found a problem. Exit 1 returns `command`, `engine` and an `error` with `code`, `message`
and `remedy`. Relay the remedy before retrying.

Start with `python scripts/health_check.py --path "$TABLE"`. The default runs all 13 checks
at `--depth cheap` using configuration and the active timeline, including commit metadata.
Use `--checks` for a comma-separated subset. Every row gives `check`, `status`, `severity`,
`evidence` and `next_command`. Quote the measurements behind `UNHEALTHY`. A `HEALTHY`
verdict covers only the signal measured. Report `SKIPPED` and `ERROR` with their reasons.
The next command names the RFC-119 follow-up, never a mutation to run automatically.

## Calls by sub-skill

Use the operator's values in place of the examples below.

| Sub-skill | Call | What to inspect |
|---|---|---|
| ingestion-check | `python scripts/health_check.py --path "$TABLE" --checks ingestion --max-idle-seconds 3600` | Check the latest completed ingestion for write errors and requested-time age. Omit the idle limit if no cadence is known. |
| table-service-check | `python scripts/health_check.py --path "$TABLE" --checks compaction,clustering,cleaner --hoodie-conf hoodie.compact.inline.trigger.strategy=NUM_COMMITS --hoodie-conf hoodie.compact.inline.max.delta.commits=5 --hoodie-conf hoodie.clustering.inline=true --hoodie-conf hoodie.clustering.inline.max.commits=4 --hoodie-conf hoodie.clean.trigger.max.commits=1` | Compare the count with the reported threshold. Clustering flags more than twice the configured interval. For async clustering supply `hoodie.clustering.async.enabled` and `hoodie.clustering.async.max.commits`. |
| history-check | `python scripts/health_check.py --path "$TABLE" --checks archival,savepoint --hoodie-conf hoodie.keep.max.commits=30` | Check the scope of the instant count, cleaner-adjusted bound and blocking savepoints. Age alone does not prove blocking. |
| metadata-check | `python scripts/health_check.py --path "$TABLE" --checks mdt-sync,mdt-compaction --hoodie-conf hoodie.metadata.enable=true --hoodie-conf hoodie.metadata.compact.max.delta.commits=10` | Inspect writes behind and delta commits since compaction. Investigate persistent lag after writes finish. |
| index-check | `python scripts/health_check.py --path "$TABLE" --checks index-coverage,record-index --index column_stats --index record_index` | Compare required metadata partitions with registered and building partitions. Registration alone cannot verify column coverage. Use deep mode for sizing. |
| file-size-check | `python scripts/health_check.py --path "$TABLE" --checks file-sizes --depth deep --hoodie-conf hoodie.parquet.small.file.limit=104857600 --hoodie-conf hoodie.parquet.max.file.size=125829120` | Read small-file share, oversized count and log-to-base ratio. A file outside the limits is a tuning signal. |
| concurrency-check | `python scripts/health_check.py --path "$TABLE" --checks concurrency --writer-count 2 --hoodie-conf hoodie.write.concurrency.mode=single_writer` | Multiple writers in single-writer mode or no explicit lock provider in multi-writer mode warrant review. Verify any inferred provider with the writer. |
| upgrade-readiness-check | `python scripts/health_check.py --path "$TABLE" --checks upgrade-readiness` | Review pending actions and indexes still building. Check versions separately before planning an upgrade. |
| known-issues-check and upgrade-readiness-check | `python scripts/known_issues_match.py --path "$TABLE" --writer-version 1.0.1 --writer-version 1.1.1` | Match the stored table version and each supplied Hudi release. Verify the symptom against the source before suggesting the listed fix release. Zero matches only rules out entries in this list. |
| engine-compatibility-analysis and version-upgrade-planning | `python scripts/compat_check.py --path "$TABLE" --engine spark --engine-version 3.5.7 --bundle-version 1.1.2 --feature index-v2` | Check the read and write rows separately. Use `spark` or `flink`. Include extra features only if confirmed. An unlisted feature or bundle yields `UNKNOWN` unless another requirement already fails. |

## Limits of the evidence

- The [Java thresholds](checks.md) govern the service checks. With hudi 0.7.0, savepoints,
  pending actions and cleaner history need [#21216](https://github.com/apache/hudi/issues/21216).
  The completed write count alone can establish that the cleaner is within its threshold.
  The archival count on these bindings includes only completed writes. A compaction with
  potentially overlapping earlier deltas needs [completion times](https://github.com/apache/hudi/issues/21214).
- `--depth deep` can list all file slices. Metadata sync compares storage with a
  metadata-preferred plan on up to 20 partitions, including the first two and last 18.
  hudi-rs may fall back to storage. Use the Java validator for a definitive listing comparison.
- Global record index sizing uses the configured minimum and maximum
  (`hoodie.metadata.global.record.level.index.min.filegroup.count` and
  `hoodie.metadata.global.record.level.index.max.filegroup.count`),
  `hoodie.metadata.record.index.max.filegroup.size` and `hoodie.metadata.record.index.growth.factor`.
  The check reads `record_index.indexOptions.isPartitioned` from the index definitions
  at `hoodie.table.index.defs.path` (default `.hoodie/.index_defs/index.json`).
  Older tables without a record index definition use global sizing regardless of
  writer settings. If a configured file is missing or unreadable, sizing is skipped.
  For a partitioned index the check groups file IDs by data partition and uses
  `hoodie.metadata.record.level.index.min.filegroup.count` and
  `hoodie.metadata.record.level.index.max.filegroup.count` per data partition.
  It reports the number of failing partitions and sizing evidence for one example.
  Inspect the 50% count floor and 1.5× size ceiling. Without visible file groups
  the check skips sizing ([#21217](https://github.com/apache/hudi/issues/21217)).

## Updating the lists

At each Hudi release, check [compat-matrix.json](../../../knowledge-base/lists/compat-matrix.json) against the linked
Spark and Flink support tables, the release's `HoodieTableVersion`, `HoodieWriteConfig` and
feature release notes. Entries describe engine and bundle major/minor lines with matching
artifacts, for the current table version without migration. Verify each feature before adding it.
For [known-issues.json](../../../knowledge-base/lists/known-issues.json), keep the
`HUDI-KI-nnn` IDs stable and cite the matching ID. Confirm the affected table and
writer versions against the linked fix and the release tags that carry it, including
backports. Omit an unknown `fixed_in` and report a null result as unknown. Treat
entries without a source as unverified. Update `appliesTo` and `lastVerified` after
checking each list. Test both an affected and a fixed release and rerun
the [health tests](../README.md#testing-from-the-repository-root) before merging a list change.
