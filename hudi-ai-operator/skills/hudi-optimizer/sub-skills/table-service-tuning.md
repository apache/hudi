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

# table-service-tuning

Use to choose how compaction, cleaning, archival and clustering run. Follow the
[shared rules](README.md). Load `table-services/overview` and the topic for each service.

## New table

Needs the table type, `writers`, `freshnessSeconds`, `volumeBytes`, `retentionHours` and
`updatePattern`. Whether a service runs in its own job is decided by `concurrency-design`.

### Compaction

Skip this for copy-on-write. For merge-on-read the default depends on the writer:

| Writer | Default | Set |
| --- | --- | --- |
| Hudi Streamer, Structured Streaming | On, in the same job | Nothing |
| Spark batch job | On, after a commit | Nothing |
| Spark batch job with a separate compaction job | Off until it is set up | `hoodie.compact.inline` to `false` and `hoodie.compact.schedule.inline` to `true` in the ingestion job. Both jobs need a lock |
| Structured Streaming with a separate compaction job | Compacts in the ingestion job | `hoodie.datasource.write.streaming.disable.compaction` to `true`. The separate job also schedules compaction. Both need a lock |
| Hudi Streamer with a separate compaction job | Compacts in the ingestion job | The flag `--disable-compaction`, not a property. The separate job also schedules compaction. Both need a lock |

- Never set `hoodie.datasource.compaction.async.enable` to `true` for a batch job. It has no
  background thread, so nothing would compact.
- It runs after every 5 commits. Multiply by the commit interval. That is roughly how stale a
  base-files-only reader can be. If this exceeds `freshnessSeconds` for such a reader, lower
  `hoodie.compact.inline.max.delta.commits` or move the reader to the snapshot table.
- **From about 1 TB**, raise `hoodie.compaction.target.io`. It limits one run to 500 GB, and log
  files can then grow faster than they are compacted. Use 2 to 5 TB. The value is in **megabytes**, so
  2 TB is `2097152`.

### Cleaning

Cleaning is on by default. What it keeps is how far back readers can go. The default keeps 10 commits.

Start from the longest of `retentionHours`, the longest query and the largest delay of an incremental
reader. Add about 10 percent, so that a reader at the limit still finds its files. Call this
`$keep_hours`.

| Commit interval | Set |
| --- | --- |
| Shorter than a day | `hoodie.clean.policy` to `KEEP_LATEST_BY_HOURS` and `hoodie.clean.hours.retained` to `$keep_hours` |
| A day or longer | `hoodie.clean.commits.retained` to the commits in `$keep_hours`, if that is more than 10 |

**Check the commits kept:** `$keep_hours` times the commits per hour of all writers together. Above about 500, a
long timeline slows every operation. Show the number and offer a shorter lookback or a longer commit
interval. If you set a number of commits, say that reruns and extra jobs shorten the lookback. Late
updates still land correctly after the retention period.

Do not use `KEEP_LATEST_FILE_VERSIONS`. It gives no time guarantee to readers.

### Archival

Leave it out of the bundle. It is on by default and keeps at least what the cleaner needs.

### Clustering

Set it only if `layout-tuning` chose it.

| Writer | Set |
| --- | --- |
| Hudi Streamer with `--continuous`, Structured Streaming | `hoodie.clustering.async.enabled` to `true` |
| Spark batch job | `hoodie.clustering.inline` to `true`. It makes some commits slower |

Set `hoodie.clustering.plan.strategy.sort.columns` if the goal is to speed up a filter.

## Return

Add only what differs from the default. For a job that commits every 10 minutes with a 3-day
lookback on a 2 TB merge-on-read table:

```json
{"bundle": {"writer": {
  "hoodie.clean.policy": "KEEP_LATEST_BY_HOURS",
  "hoodie.clean.hours.retained": "80",
  "hoodie.compaction.target.io": "2097152"}}}
```

Say which services run, in which job and how often. Add to `operations` what to watch, such as
pending compactions and commit time, and to `risks` any reader the retention cannot serve.
