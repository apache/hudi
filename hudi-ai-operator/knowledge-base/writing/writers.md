---
topic: writing/writers
answers:
  - Which writers can write a Hudi table, and how do their defaults differ?
  - What is the default write operation and table service behaviour for my writer?
  - How do I pass a Hudi config to this writer, and where does it keep its checkpoint?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 behaves the same unless noted)
sources:
  - website/docs/hoodie_streaming_ingestion.md, ingestion_flink.md, sql_dml.md, writing_data.md @ asf-site ba7e6f79f7
  - HoodieSparkSqlWriter.scala, HoodieStreamingSink.scala, DataSourceUtils.java, DataSourceOptions.scala, ProvidesHoodieConfig.scala, HoodieStreamer.java, StreamSync.java, StreamerCheckpointUtils.java, FlinkOptions.java, OptionsResolver.java, HoodieTableSink.java, KafkaConnectConfigs.java, KafkaConnectWriterProvider.java, KafkaConnectTransactionServices.java @ master
used_by: [table-config, table-service-check, table-service-debugger, table-service-tuning, write-failure-debugger, config-lookup]
last_verified: 2026-12-18, fact-checked against master (1.3.0-SNAPSHOT); items marked "to verify" are still open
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

# Writers

## Always true

- Every writer goes through the same write client and produces the same table format. What differs is the defaults each writer applies before it calls the client.
- The same config key can have a different effective value per writer. Check which writer wrote the table before reasoning about a default.
- Clustering is off by default in every writer.
- Catalog sync is off by default in every writer.
- No writer needs a long-running Hudi server. Table services run inside the writer or in a job the user starts.

## What it is for

This topic lists the ways data gets into a Hudi table and the behaviour that changes
with the choice: the default write operation, how compaction and cleaning run, how
configs are supplied, and where progress is checkpointed. It does not explain the
operations themselves (`concepts/write-operations`) or the services
(`table-services/overview`).

## Comparison

| Writer | Default operation | Compaction on merge-on-read | Cleaning | How configs are supplied | Checkpoint |
|---|---|---|---|---|---|
| Spark DataFrame writer (batch) | `upsert` | Inline. The writer sets `hoodie.compact.inline=true` itself unless the user set that key or `hoodie.datasource.compaction.async.enable` | Inline after each commit | `.option(key, value)` on the write | None. The job decides what to write |
| Spark SQL `INSERT INTO` | `insert` | Same as batch | Same as batch | `SET key=value`, table properties, Spark conf | None |
| Spark SQL `MERGE INTO`, `UPDATE` | `upsert` | Same as batch | Same as batch | Same as `INSERT INTO` | None |
| Spark SQL `DELETE` | `delete` | Same as batch | Same as batch | Same as `INSERT INTO` | None |
| Spark Structured Streaming sink | `upsert` | Async: scheduled after each micro-batch, executed by a background thread in the same job | Inline after each commit | `.option(key, value)` on `writeStream` | Spark checkpoint location, plus the batch id in Hudi commit metadata |
| Hudi Streamer, run-once | `upsert` | Inline | Inline after each commit | `--props` file, `--hoodie-conf key=value`, command-line flags | Source checkpoint in Hudi commit metadata |
| Hudi Streamer, `--continuous` | `upsert` | Async on a background thread in the same job | Inline after each commit | Same as run-once | Same as run-once |
| Flink streaming | `upsert` | Async inside the pipeline: scheduled and executed | Async inside the pipeline | `WITH (...)` options on the table, or the DataStream options | Flink checkpoint. Hudi commits when a checkpoint completes |
| Flink batch (bounded input) | `upsert` | Runs synchronously in the pipeline | In the pipeline | Same as Flink streaming | None. Commits at end of input |
| Kafka Connect sink | Copy-on-write: `bulk_insert`. Merge-on-read: prepped `upsert` routed by Kafka partition, no index lookup | Scheduled by the sink, never executed by it | Inline in the coordinator after each commit; off in the workers | Connector properties | Kafka offsets in Hudi commit metadata |

Clustering is not in the table because it is off everywhere. Each writer runs it
only when its clustering switch is set. See `table-services/clustering`.

## Notes per writer

### Spark DataFrame writer (batch)

- Operation: `hoodie.datasource.write.operation`, default `upsert`.
- The inline compaction default applies only when the user set neither `hoodie.compact.inline` nor `hoodie.datasource.compaction.async.enable`. A batch job has no background thread, so a batch job that sets `hoodie.datasource.compaction.async.enable=true` and leaves `hoodie.compact.inline` unset does not compact at all. Setting it to `false` still compacts inline, because the write config derives inline compaction from it.
- Save mode matters: `Append` adds to the table, `Overwrite` replaces it.

### Spark SQL

- `INSERT INTO` uses `hoodie.spark.sql.insert.into.operation`, default `insert`. Valid values are `insert`, `bulk_insert` and `upsert`. With the default, rows whose key already exists are not updated.
- `INSERT OVERWRITE` maps to `insert_overwrite` (partitions) or `insert_overwrite_table` (whole table).
- `MERGE INTO` and `UPDATE` run as `upsert`; `DELETE` runs as `delete`. A `MERGE INTO` that has no updating clause, on a table with no ordering field, runs as `insert`.
- Config precedence, highest first: options on the statement, Spark SQL session configs (`hoodie.*`, then `spark.hoodie.*`), the table's stored Hudi properties, the table properties in the Spark catalog, global properties file, defaults.
- Table services follow the batch writer, because SQL writes go through the same code path as a batch write.

### Spark Structured Streaming sink

- Async compaction is on through `hoodie.datasource.compaction.async.enable` (default `true`). `hoodie.datasource.write.streaming.disable.compaction=true` turns it off so a separate job can compact.
- Async clustering runs in the same way when `hoodie.clustering.async.enabled=true`.
- Output mode `Append` appends. Any other output mode overwrites the table on each micro-batch.
- Each commit stores the micro-batch id under `_hudi_streaming_sink_checkpoint` in its commit metadata. On restart the sink skips a batch that is already committed. With more than one streaming writer on a table, give each its own `hoodie.datasource.write.streaming.checkpoint.identifier` (default `default_single_writer`).
- A failed micro-batch is retried `hoodie.datasource.write.streaming.retry.count` times (default `3`), then the query fails unless `hoodie.datasource.write.streaming.ignore.failed.batch` is `true` (default `false`).

### Hudi Streamer

- A Spark application (`org.apache.hudi.utilities.streamer.HoodieStreamer`) that pulls from a source (Kafka, files, another Hudi table, JDBC and others), optionally transforms, and writes. `--op` defaults to `UPSERT`.
- Run-once: one round of ingestion, then exit. Something external schedules it. Compaction is inline, and `hoodie.compact.inline` must not contradict that: the Streamer checks it and fails otherwise.
- `--continuous`: loops, waiting at least `--min-sync-interval-seconds` (default `0`) between rounds. Compaction is async in the same job. Async clustering also runs in the same job when `hoodie.clustering.async.enabled=true`.
- `--disable-compaction` turns compaction off in both modes.
- Checkpoint: the source position is written into each commit's metadata under `deltastreamer.checkpoint.key`. On table version 8 and above, `HoodieIncrSource` uses `streamer.checkpoint.key.v2`; the S3 and GCS events incremental sources and every other source stay on the first key. The next round reads the latest commit to resume. `--checkpoint` forces a start position; `--ignore-checkpoint` makes the next round ignore the stored one.
- `--props` names a properties file; `--hoodie-conf` overrides entries in it and can be repeated.

### Flink

- Options use Flink names, for example `write.operation`, `compaction.async.enabled` (default `true`), `compaction.schedule.enabled` (default `true`), `clean.async.enabled` (default `true`), `clustering.async.enabled` (default `false`). Many accept the `hoodie.*` key as a fallback.
- Data is committed when a Flink checkpoint completes. No checkpointing means no commits in streaming mode. The commit interval is the checkpoint interval.
- `write.operation=insert` on a merge-on-read table, or on a copy-on-write table without `write.insert.cluster`, uses an append pipeline: no index lookup, and compaction scheduling is switched off for that pipeline.
- `bulk_insert` is accepted only in batch execution mode.
- Flink defaults that differ from Spark: table type `COPY_ON_WRITE` unless `table.type` is set, index `FLINK_STATE`, cleaner retention `clean.retain_commits` of `30`. See `indexes/write-side` and `table-services/cleaning`.

### Kafka Connect sink

- Runs on the Java engine inside Kafka Connect workers. One coordinator commits on an interval, `hoodie.kafka.commit.interval.secs` (default `60`).
- The operation depends on the table type. Copy-on-write: each flush is a `bulk_insert` of the buffered records. Merge-on-read: each flush is an `upsert` of prepped records. There is no index lookup; each record is sent to a file id derived from its Kafka partition and its Hudi partition path. What happens to a key that arrives again depends on when:
  - In the same flush of one writer (one Kafka partition), both table types: the buffer is keyed by record key alone, so the later record replaces the earlier one, even if its Hudi partition path differs.
  - In a later flush, copy-on-write: written again, a duplicate.
  - In a later flush, merge-on-read: merged only if both the Kafka partition and the Hudi partition path are the same as before. If either changed, the record goes to a different file group and the old row stays. So keep both stable for a record key.
- The workers run no table services. The coordinator schedules compaction for a merge-on-read table (`hoodie.kafka.compaction.async.enable`, default `true`) and schedules clustering when `hoodie.clustering.async.enabled=true`. Nothing in the sink executes those plans. A separate Spark job or the CLI must.
- Consumed Kafka offsets are stored in commit metadata under `kafka.commit.offsets`.

## Looks wrong but is fine

- A batch job on a merge-on-read table that takes much longer every fifth run. That run is compacting inline.
- A Kafka Connect table with pending compaction plans and no completed compaction, when a separate job is expected to run them and has not yet.
- A Flink insert pipeline on a merge-on-read table with no compaction scheduled. Append mode turns scheduling off.
- A Structured Streaming restart that logs a skipped batch. The batch was already committed.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Spark SQL `INSERT INTO` produced duplicate keys | Its default operation is `insert` | `concepts/write-operations` |
| Batch job on merge-on-read never compacts | The user set `hoodie.datasource.compaction.async.enable=true` or `hoodie.compact.inline=false`, and no separate job runs compaction | `table-services/compaction` |
| Flink job runs, table has no commits | Checkpointing is off or checkpoints are failing | this topic |
| Compaction plans pile up on a Kafka Connect table | Nothing executes the scheduled plans | `table-services/compaction` |
| Streamer re-reads or skips source data after a change of topic or source | The stored checkpoint no longer matches the source | this topic (`--checkpoint`, `--ignore-checkpoint`) |
| Two writers on one table fail or lose work | No lock provider, or two streaming sinks sharing one checkpoint identifier | `writing/concurrency-control` |

## Choosing

- Scheduled batch transformations: Spark DataFrame writer or Spark SQL.
- Ingestion from Kafka, files or a database changelog without writing code: Hudi Streamer. Run-once under a scheduler for periodic loads, `--continuous` for low latency.
- An existing Spark streaming job: the Structured Streaming sink.
- Low-latency streaming with Flink already in use: Flink.
- Append-only data from Kafka with no Spark or Flink cluster: Kafka Connect, plus a separate job for compaction and clustering.
- If a writer's default service mode does not fit, change the mode before changing the writer. See `table-services/overview`.

## Related

`concepts/write-operations`, `table-services/overview`, `table-services/compaction`,
`writing/write-path`, `writing/concurrency-control`, `changing/catalog-sync`.
