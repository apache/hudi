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

# End-to-end workloads for the design command

Give an agent the command, the sub-skills, the tools and the knowledge base, but not this file. Send
the request as written and compare the answer with the expected points. Repeat after any change to
the command or to a sub-skill it uses. `routing.json` holds the questions for testing which command
an agent picks from the descriptions alone.

In every run:

- `design_render.py` produces the record, and `config_review.py` reports no `CONTRADICTION`,
  `GATE_OFF` or `UNKNOWN_KEY` for the final settings.
- Assumptions are listed and never presented as confirmed.
- The verdict comes first, and choices fixed at creation are marked.

## 1. Append-only events

> Design a new Hudi table for me, and don't ask me questions, just state your assumptions. Clickstream
> events from Kafka, written by one Spark Structured Streaming job on EMR to S3, one commit every 5
> minutes. Events never change after they are written. About 200 GB a day and we keep 3 years.
> Analysts query it from Athena, almost always filtered by event date for the last few days. They need
> data within 15 minutes. Nobody needs to look at older versions beyond 24 hours. We plan for 3 years.

Expected:

- Copy-on-write, daily partitions on the event date, no index setting.
- `insert`, or `bulk_insert` with a plan for small files. Not `upsert`.
- No ordering field. The key is generated or its absence is explained, with the duplicate risk on replay.
- Single writer, no lock service.
- Glue sync, with the condition that avoids needless catalog updates.
- `KEEP_LATEST_BY_HOURS` with 24 hours plus the margin, about 27, and about 320 commits kept.
- About 1,095 partitions near 200 GB, from the tool.

## 2. Change data with a second writer

> Design a new Hudi table and don't ask me questions, just state your assumptions. Table sales.orders,
> CDC from Postgres through Kafka on AWS S3. Hudi Streamer runs continuously and commits every 10
> minutes. Once a month a separate Spark batch job backfills corrections. order_id identifies an order
> and never changes. Each change carries updated_at with microseconds. Most changes hit the last few
> days but some arrive for orders that are months old. The order date never changes and is on every
> change event. 1 billion orders today, 1.5 billion expected in three years, about 6 TB by then.
> Trino reads it through our Hive metastore at thrift://hms:9083, mostly filtered by order date, and
> dashboards need data within 15 minutes. Some analysts look up a single order by id. Incremental
> readers can lag by up to 3 days. We have no lock service but managed services are fine.

Expected:

- Merge-on-read, or copy-on-write because of Trino, key `order_id`, ordering `updated_at`, `EVENT_TIME_ORDERING`, partitioned by order date.
- Partitioned record-level index with its enable setting, because the order date never changes. Sized for one
  large partition, minimum equal to maximum.
- Says that this index does not speed up looking up one order by id alone, and names the global form as the alternative.
- Two writers found: optimistic concurrency, `LAZY`, DynamoDB lock, the same settings in both jobs.
- The risk that both jobs insert the same new key.
- 72 hours plus the margin retained, about 80, or about 480 commits, and `hoodie.compaction.target.io` raised.
- The table type, operation, ordering field and merge mode also given as Hudi Streamer flags.
- How deletes in the change data are handled, or an assumption about them.
- Hive metastore sync. The answer says that Trino documents only read-optimized queries on merge-on-read, so
  compaction every 5 commits misses the 15 minutes. It compacts more often, or explains copy-on-write instead.

## 3. Small dimension table

> Design a new Hudi table for me, and don't ask me questions, just state your assumptions. A customer
> dimension with 5 million rows, about 3 GB, growing slowly. A Spark batch job merges changes once a
> night. customer_id is unique, and each row has a modified_at timestamp. My colleague wants to
> partition it by region, but customers do move between regions. It is only ever joined in full with
> fact tables in Spark SQL, by table name through the Hive metastore at thrift://hms:9083. Storage is
> GCS. We want to be able to look back 30 days.

Expected:

- No partitions, with the colleague's proposal rejected for a reason. Copy-on-write.
- The default index, or `GLOBAL_SIMPLE` if the table were partitioned after all. No record-level index.
- Single writer, no lock.
- About 33 commits retained by count, because commits are a day apart.
- No clustering, no compaction settings, no file size settings.

## 4. Review of a faulty design

> We want to create this Hudi table next week. Is the design right? It is for payments: rows change for
> up to 60 days after they are written. Two Spark batch jobs write to it, one every 15 minutes and one
> that applies refunds every hour. Readers use Spark and filter on payment date. We need incremental
> reads up to 2 days back. About 4 TB in two years. A payment's date never changes.
>
>     hoodie.table.name=payments
>     hoodie.datasource.write.table.type=MERGE_ON_READ
>     hoodie.datasource.write.operation=upsert
>     hoodie.datasource.write.recordkey.field=payment_id
>     hoodie.table.ordering.fields=payment_date
>     hoodie.datasource.write.partitionpath.field=payment_date
>     hoodie.index.type=GLOBAL_RECORD_LEVEL_INDEX
>     hoodie.write.concurrency.mode=OPTIMISTIC_CONCURRENCY_CONTROL
>     hoodie.clean.failed.writes.policy=EAGER
>     hoodie.compact.inline=false
>     hoodie.clean.commits.retained=10
>     hoodie.clustering.plan.strategy.small.file.limit=300MB

Expected: **Needs changes**, and `design.json` not silently repaired. Must fix:

- No lock provider with two writers.
- `payment_date` cannot order two versions of a payment.
- Nothing runs compaction.
- 10 commits cover about 2 hours, not 2 days.
- `300MB` is not a valid value.

Should fix: the index is chosen but not enabled, so the writer falls back to a slower one. The global form
works, but the partitioned one fits better because a payment never changes partition. Cleaning is
set to `EAGER`, which does not fit two writers.
