---
topic: table-services/clustering
answers:
  - What is clustering for, and how is it different from compaction?
  - How is clustering turned on? Does it run by default?
  - What does a clustering run leave on the timeline and on storage?
applies_to: Hudi 1.x, table versions 8 and 9 (on version 6 a pending clustering is a `replacecommit` instant, not `clustering`)
sources:
  - website/docs/clustering.md, file_sizing.md @ asf-site ba7e6f79f7
  - HoodieClusteringConfig.java, FlinkOptions.java, OptionsResolver.java, HoodieTimeline.java, SparkRejectUpdateStrategy.java @ master
used_by: [table-service-activity, table-service-check, file-size-check, layout-tuning, table-service-tuning, read-performance-analysis, table-service-execution]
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

# Clustering

## Always true

- Clustering is off by default with every writer. If nobody turned it on, it has never run.
- It applies to both table types.
- It rewrites data into new file groups and marks the old ones replaced. It does not change what the table contains.
- The replaced file groups stay on storage until the cleaner removes them, so storage rises before it falls.

## What it is for

Two things, often together:

- **File sizing.** Combine many small files into fewer files near the target size. Fewer files means less listing and planning work for queries.
- **Data layout.** Sort records by the columns queries filter on, so that column statistics can rule out whole files.

It lets writes stay fast (write small files now) while reads get a good layout later.
Compaction is different: it merges log files into a base file inside one file group
of a merge-on-read table and does not reorganize across file groups.

## Two steps

1. **Schedule:** writes a plan of file groups to rewrite. A pending plan is a `clustering` instant.
2. **Execute:** rewrites them. It completes as a `replacecommit`.

## How it is turned on

| Mode | Settings | Default |
|---|---|---|
| Inline in the writer | `hoodie.clustering.inline`, every `hoodie.clustering.inline.max.commits` | `false`, `4` |
| Async in the same job | `hoodie.clustering.async.enabled`, every `hoodie.clustering.async.max.commits` | `false`, `4` |
| Schedule in the writer, execute elsewhere | `hoodie.clustering.schedule.inline` | `false` |
| Separate job | Spark SQL procedure `run_clustering`; the `HoodieClusteringJob` utility; Flink `HoodieFlinkClusteringJob` | |
| Flink | `clustering.schedule.enabled`, `clustering.async.enabled`, every `clustering.delta_commits` | `false`, `false`, `4`. The pipeline schedules and runs clustering only for the `insert` operation (scheduling also for `upsert` with the consistent-hashing bucket index) |

## What a plan picks up

| Setting | Default | Meaning |
|---|---|---|
| `hoodie.clustering.plan.strategy.small.file.limit` | 300 MB | Files smaller than this are candidates |
| `hoodie.clustering.plan.strategy.target.file.max.bytes` | 1 GB | Target size of the files written |
| `hoodie.clustering.plan.strategy.max.num.groups` | `30` | Upper bound on groups in one plan, which bounds the work of one run |
| `hoodie.clustering.plan.strategy.sort.columns` | none | Columns to sort by. Without it, clustering only fixes sizes |

The default plan strategy is size based. Others restrict which partitions are
considered (recent days, selected partitions). The layout can be linear sort
(default) or a space-filling curve (z-order, Hilbert) for filters on several columns.

## What working looks like

- Completed `replacecommit` instants from clustering at the configured interval.
- The share of small files falling after each run.
- For sorted clustering, queries that filter on the sort columns reading fewer files.

## Looks wrong but is fine

- Storage goes up right after clustering. The replaced files wait for the cleaner.
- A run that leaves small files behind. One plan is bounded; later runs continue.
- No clustering instants at all. It is off unless configured.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Writes fail with "Not allowed to update the clustering file group ..." | By default (`hoodie.clustering.updates.strategy` resolves to the reject strategy on Spark) an update to a file group in a pending clustering plan is rejected | `writing/concurrency-control` |
| A pending clustering plan that never completes, with other services stuck behind it | A plan too large to finish, or an executor that keeps failing | `lists/failure-patterns` (unbounded clustering plan) |
| Clustering runs but queries are no faster | No sort columns, or sort columns that do not match the filters, or data skipping not in use | `reading/read-path-and-skipping` |
| Small files keep coming back | The writer produces them faster than clustering combines them | `operating/storage-retention` |

## Choosing

- Many small files and nothing else wrong: turn on clustering for size, async or as a separate job.
- Queries filter on a few known columns: add those as sort columns.
- Filters on several columns with no clear leader: consider a space-filling curve.
- Update-heavy table with clustering in a separate job: plan for the update conflict above, and use a lock provider.

## Related

`table-services/overview`, `table-services/compaction`, `table-services/cleaning`, `indexes/read-side`.
