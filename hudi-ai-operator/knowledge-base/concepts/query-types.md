---
topic: concepts/query-types
answers:
  - What do snapshot, read-optimized, incremental, time travel and CDC queries each return?
  - How do I request each query type in Spark and Flink?
  - How far back can an incremental or time travel query read?
  - Why does my query return stale, missing or fewer rows than I wrote?
applies_to: Hudi 1.x, table versions 8 and 9. Version 6 differs where noted (incremental ranges, fallback default)
sources:
  - website/docs/sql_queries.md, querying_data.md, table_types.md @ asf-site ba7e6f79f7
  - DataSourceOptions.scala (DataSourceReadOptions), DefaultSource.scala, MergeOnReadIncrementalRelationV2.scala, HoodieCDCFileIndex.scala, HoodieQuery.scala, HoodieTableChanges.scala, IncrementalRelationV1/V2.scala, MergeOnReadIncrementalRelationV1.scala, HoodieSqlCommonUtils.scala, TimelineUtils.java, HoodieTableConfig.java, HoodieReaderConfig.java, FlinkOptions.java, IncrementalInputSplits.java, HiveSyncTool.java, HoodieCDCExtractor.java, HoodieStreamSourceV2.scala, HoodieStreamingSourceSafety.scala @ master
  - hudi-ai-operator/skills/hudi-rca/references/failure-catalog.md (HUDI-RCA-009), workflow-catalog.md (Read paths); hudi-architect/references/decision-tables.md (Read behavior)
used_by: [data-correctness-debugger, workload-classification, read-failure-debugger]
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

# Query types

## Always true

- The query type is chosen by the reader, per query. It is not a property of the table. The default is snapshot on Spark and Flink.
- A query only sees completed instants. Data from an inflight or failed write is never returned.
- On a copy-on-write table, snapshot and read-optimized return the same rows. They differ only on merge-on-read.
- Incremental and time travel can read only as far back as the cleaner has kept file versions.
- CDC needs `hoodie.table.cdc.enabled` = `true` on the table (default `false`). It cannot be requested on a table written without it.

## What it is for

One table on storage can be read in several ways: its current state, its state as of
compaction, only what changed since a point, its state at a past instant, or the
row-level changes with before and after images. The query type selects which files
are read and how they are combined. It does not change the table.

## What each returns

| Query type | Returns | Copy-on-write | Merge-on-read |
|---|---|---|---|
| Snapshot | Latest committed state of every record | Latest base file of each file group | Latest base file merged with its log files at read time |
| Read-optimized | State as of the last base file of each file group | Same as snapshot | Base files only; log files are ignored, so updates and deletes since the last compaction are not seen |
| Incremental | Latest value of each record that changed in a time range. One row per changed key, not one row per change | Yes | Yes. Not supported with partial updates (website) |
| Time travel | Snapshot as of a past instant | Yes | Yes |
| CDC | Every change in a time range: `op`, `ts_ms`, `before`, `after` | Yes | Yes |

Latest-state incremental ranges on table version 8 and later are in completion time, and
the end defaults to the latest completed commit. On version 6 the range is in requested
instant time. Spark CDC compares the start and end with each commit's requested time on
every table version, so a write requested before the start and completed after it
is skipped without an error. Flink CDC from an explicit start selects commits by
completion time. See the cutover boundary in `changing/migration`. (to verify: a Spark
CDC stream passes completion-time offsets to the same requested-time check, so by the
code it can skip such writes too)

Whether the start is included depends on the reader:

- Spark (DataFrame, SQL, Structured Streaming): the start is exclusive and the end inclusive, `(start, end]`.
- Flink batch, and the first scan of a Flink streaming read: an explicitly set `read.start-commit` is included, `[start, end]`. Once a streaming read has issued an offset, later scans start after it, `(offset, end]`.

So for latest-state reads the last consumed completion time can be passed as the start to
Spark as is. Passed
to Flink as `read.start-commit`, it replays that commit; for a Flink streaming job,
resume from the Flink checkpoint instead of resetting the start.

## How it is requested

| Query type | Spark DataFrame option | Spark SQL | Flink SQL option |
|---|---|---|---|
| Snapshot | `hoodie.datasource.query.type` = `snapshot` (default) | plain `SELECT`, or `hudi_query('<table or path>', 'snapshot')` | `hoodie.datasource.query.type` = `snapshot` (default) |
| Read-optimized | `hoodie.datasource.query.type` = `read_optimized` | `hudi_query('<table or path>', 'read_optimized')`, or the `_ro` table created by catalog sync | `hoodie.datasource.query.type` = `read_optimized` |
| Incremental | `hoodie.datasource.query.type` = `incremental` with `hoodie.datasource.read.begin.instanttime` (required) and `hoodie.datasource.read.end.instanttime` (optional) | `hudi_table_changes('<table or path>', 'latest_state', '<start or earliest>' [, '<end>'])` | Batch: `read.start-commit` and `read.end-commit`. Streaming: `read.streaming.enabled` = `true` with `read.start-commit` (`earliest` reads from the first commit; default is the latest) |
| Time travel | `as.of.instant` = `<timestamp>` | `SELECT ... FROM t TIMESTAMP AS OF '<timestamp>'` | `read.end-commit` alone (website) |
| CDC | incremental options plus `hoodie.datasource.query.incremental.format` = `cdc` | `hudi_table_changes('<table or path>', 'cdc', '<start or earliest>' [, '<end>'])` | `cdc.enabled` = `true` together with a streaming or incremental read (`read.start-commit`); the read then emits change rows |

Notes:

- Time travel timestamps accept `yyyy-MM-dd HH:mm:ss.SSS`, `yyyy-MM-dd` and the instant format `yyyyMMddHHmmssSSS`.
- A Spark session can set any read option for all queries as `spark.hoodie.<rest of key>` (1.2.0 and later); an explicit `hoodie.*` option on the query wins.
- Spark Structured Streaming reads a table as a stream with `readStream`; `hoodie.datasource.streaming.startOffset` defaults to `earliest`.
- CDC supplemental logging (`hoodie.table.cdc.supplemental.logging.mode`, default `DATA_BEFORE_AFTER`) decides how much is stored at write time against computed at read time. Other values: `OP_KEY_ONLY`, `DATA_BEFORE`.
- On merge-on-read snapshot reads, `hoodie.datasource.merge.type` = `payload_combine` (default) merges; `skip_merge` returns base and log records unmerged, so it can return duplicates by design.
- Catalog sync of a merge-on-read table registers `<table>_ro` (read-optimized) and `<table>_rt` (snapshot), and by default also `<table>` as snapshot (`hoodie.meta.sync.sync_snapshot_with_table_name` = `true`). With `hoodie.datasource.hive_sync.skip_ro_suffix` = `true` the bare name is the read-optimized table instead. A copy-on-write table gets one table. See `changing/catalog-sync`.

## How retention bounds incremental and time travel

| Query | Bound | What happens past the bound |
|---|---|---|
| Time travel | The timestamp must be at or after the earliest commit the last clean retained, and before the first incomplete commit | Fails: `Cleaner cleaned up the timestamp of interest...` or `Time travel's timestamp ... must be earlier than the first incomplete commit timestamp` |
| Incremental, Spark batch, table version 8 and later | File versions written in the range must still exist | By default falls back to a full table scan filtered by commit time (`hoodie.datasource.read.incr.fallback.fulltablescan.enable` = `true`). Also when the range starts in the archived timeline. As slow as a full scan. Correct for latest state when the range has no end time. With an end time it can miss rows: the scan reads the latest file slices, so a key updated again after the end carries the later commit time and is filtered out. To replay a bounded range, the file versions of that range must be retained until the read finishes. With the fallback off it fails with `Path not found during incremental query` |
| Incremental, Spark batch, table version 6 | Same | Fallback is off unless set, so it fails |
| Incremental, Spark Structured Streaming, latest state, master (1.3.0) | The saved offset must still be on the active timeline and its unread history not cleaned | No full scan fallback after the initial offset, whatever the option says. The query stops with `Streaming source rebuild required`. An overwrite or `delete_partition` on the source after the offset also stops it. `hoodie.datasource.read.streaming.recovery.strategy` decides: `FAIL` (default), `READ_UPTO_LATEST_COMMIT` (replays a full snapshot; rows deleted meanwhile stay downstream) or `READ_LATEST` (skips the gap, losing its changes). Before 1.3.0 this option does not exist and a stream follows the batch rows above |
| Incremental, Flink | Same | Batch read: falls back to a full table scan when the range starts in the archived timeline or files named in the commits are gone (log line `Found deleted files in metadata, falling back to full table scan.`). Streaming read: to verify |
| CDC, Spark | The start must not be older than the last archived instant, and the files must still exist | Fails when newer instants than the start are already archived: `Start instant time ... for CDC query has to be in the active timeline`. This includes the start `earliest` once anything is archived. No full scan fallback. When only the files were cleaned: to verify |
| CDC, Flink | Same as incremental, plus the CDC log files | To verify |

Consequences:

- Cleaner retention must exceed the largest lag of any incremental consumer and the oldest point anyone time travels to (`table-services/cleaning`).
- Archival moves old instants out of the active timeline. On version 8 and later an incremental range can still be resolved from the archived timeline, but the files it names are usually cleaned by then (`table-services/archival`).
- A savepoint keeps the files of one instant from being cleaned, so the table can be restored to it (`table-services/rollback-and-savepoints`). It does not keep a Spark time travel query to that instant working: the query checks the timestamp against the earliest commit the last clean retained, with no exception for savepoints, and fails with the cleaner message once retention moves past it. Size cleaner retention for the time travel window that is needed.
- Compaction and clustering commits rewrite data without changing it. Spark incremental reads include compaction instants by default (`hoodie.datasource.read.incr.skip_compact` = `false`). Flink streaming reads skip compaction and clustering instants by default (`read.streaming.skip_compaction` = `true`, `read.streaming.skip_clustering` = `true`).

## What working looks like

- On merge-on-read, snapshot and read-optimized return the same rows right after a compaction of every file group with no writes since. Between compactions they differ by what is in the log files.
- A Spark incremental read from the last consumed completion time returns only rows from commits completed after it. To check a row, look up its `_hoodie_commit_time` among the requested times of the commits whose completion time is in the range (table version 8 and later). Do not compare it with the range itself: a write requested at 09:03 and completed at 09:07 belongs to (09:05, 09:07], and its rows carry 09:03. A Flink read with that time as `read.start-commit` also returns the commit at that time.
- A time travel read to an instant returns the count that a snapshot returned at that instant.

## Looks wrong but is fine

- Read-optimized on merge-on-read returns older values, misses new updates, or still shows deleted rows. It reads base files only. The gap closes after compaction.
- Only a `_ro` and a `_rt` table where one table was expected, or one table for copy-on-write where two were expected.
- Incremental returns fewer rows than the number of writes in the range. It returns the latest value per key; use CDC to see each change.
- `_hoodie_commit_time` earlier than the start of a Spark latest-state incremental range. It holds the requested time; the range is in completion time.
- Incremental over a long range is as slow as a full scan. The fallback in the table above took effect.
- An empty result from a Spark incremental query whose start is the latest completion time. The start is exclusive for Spark. (A Flink read with the same start returns that commit.)

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Upserts or deletes "did not show up" on merge-on-read | Query is read-optimized: the `_ro` table, or an engine or sync target that reads base files only | `lists/failure-patterns` (HUDI-RCA-009), `table-services/compaction` |
| Spark SQL returns stale data or duplicate versions from a catalog table | Spark read it as plain Parquet and bypassed Hudi file selection; `spark.sql.hive.convertMetastoreParquet=false` is the documented fix (confirm it took effect; version dependence to verify) | `lists/failure-patterns` (HUDI-RCA-009) |
| Timestamps show as far-future dates in a query engine | Catalog type differs from the written type; `hoodie.datasource.hive_sync.support_timestamp` | `changing/catalog-sync` |
| Time travel fails with a cleaner message | Timestamp older than the cleaner retention | `table-services/cleaning` |
| Incremental fails with `Path not found during incremental query` | Consumer lag exceeds retention and the fallback is off | `table-services/cleaning` |
| `It isn't a CDC hudi table` | CDC requested on a table without `hoodie.table.cdc.enabled` | this topic |
| Incremental fails: `Specify the start completion time` (table version 6: `Specify the begin instant time`) | `hoodie.datasource.read.begin.instanttime` missing | this topic |
| Incremental fails: `not supported when _hoodie_commit_time is not populated` | Table written without the commit time meta field | `concepts/keys-and-merging` |
| New partitions or columns missing in a catalog-based engine | Catalog sync failed or is behind; the data is on storage | `changing/catalog-sync` |

To separate a query-side problem from a write-side one: read the table by path with
Spark in snapshot mode and compare with what the user's engine returns. If the
snapshot is right, the write is fine and the wiring of the query is the problem.

## Choosing

- Analytical reads that need current data: snapshot.
- Merge-on-read, read latency matters more than freshness, staleness up to the compaction interval is acceptable: read-optimized.
- Downstream pipeline that processes only new or changed records: incremental. Store the last consumed completion time as the checkpoint.
- Need every change with before and after images, or deletes as events: CDC, and enable it at table creation.
- Audit, reproducing a past result, comparing before and after a change: time travel, with cleaner retention that covers the oldest point needed. A savepoint does not extend the time travel window; it keeps the point restorable.

## Related

`concepts/table-types`, `concepts/timeline`, `concepts/file-layout`,
`reading/read-path-and-skipping`, `table-services/cleaning`, `table-services/archival`,
`table-services/compaction`, `table-services/rollback-and-savepoints`,
`changing/catalog-sync`, `lists/failure-patterns`.
