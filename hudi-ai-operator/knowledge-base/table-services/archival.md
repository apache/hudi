---
topic: table-services/archival
answers:
  - What is archival and why does the active timeline need to stay short?
  - How many instants stay active by default?
  - What blocks archival?
applies_to: Hudi 1.x, table versions 8 and 9 (version 6 stores the archived timeline in a different layout)
sources:
  - website/docs/timeline.md @ asf-site ba7e6f79f7
  - HoodieArchivalConfig.java, HoodieWriteConfig.java, TimelineArchiverV2.java, ArchivalUtils.java, FlinkOptions.java, HoodieTableFactory.java @ master
used_by: [history-check, table-service-activity, table-service-check, table-service-debugger, table-service-tuning]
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

# Archival

## Always true

- Archival moves completed instants from the active timeline to the archived timeline. It deletes no data files.
- Archived instants can still be read. Reading them is slower than reading the active timeline.
- Almost every operation reads the active timeline, so its length affects writes, table services and query planning.
- Archival never passes what the cleaner still retains. If the limits are set lower, the archiver raises them itself.

## What it is for

Each write and each table service adds instants to the timeline. Left alone, the
active timeline grows without limit and every operation that loads it slows down.
Archival keeps it bounded while preserving the history.

## How it is turned on

| Writer | Default | Settings |
|---|---|---|
| Spark (batch, Structured Streaming, Hudi Streamer) | On, inline after a commit | `hoodie.archive.automatic` (`true`), `hoodie.archive.async` (`false`) |
| Flink | On | `archive.min_commits` (`40`), `archive.max_commits` (`50`). If `clean.retain_commits` is not below `archive.min_commits`, the Flink table factory resets them to retain + 10 and retain + 20 |
| On demand | | Spark SQL procedure `archive_commits` |

## How much stays active

| Setting | Default | Meaning |
|---|---|---|
| `hoodie.keep.max.commits` | `30` | When the active timeline has more completed commits than this, archival runs |
| `hoodie.keep.min.commits` | `20` | It archives down to this many |
| `hoodie.archive.beyond.savepoint` | `false` | Whether archival may pass a savepoint |

The limits count completed commits (writes, compactions, replace commits). Clean
and rollback instants older than the last archived commit are archived with it.

`hoodie.keep.max.commits` must be greater than `hoodie.keep.min.commits`; the
writer fails otherwise ("Increase hoodie.keep.max.commits=... to be greater than
hoodie.keep.min.commits=..."). `hoodie.keep.min.commits` should be greater than
`hoodie.clean.commits.retained` (default `10`). That is not enforced: the writer
logs a warning, and the archiver raises both limits so that it keeps every commit
after the cleaner's earliest commit to retain.

## What blocks it

- **A savepoint.** By default archival stops at the oldest savepoint, so one forgotten savepoint lets the timeline grow indefinitely.
- **The oldest pending instant.** Archival does not pass the earliest requested or inflight instant on the write timeline: a write, compaction, log compaction, clustering or replace commit. One compaction or clustering plan that was never executed holds everything after it.
- **Cleaning.** Commits after the cleaner's earliest commit to retain stay active, and a clustering commit is not archived until the cleaner has removed the file groups it replaced.
- **Compaction not yet run.** On a merge-on-read table with a commit-count trigger, the delta commits since the last compaction stay active.
- **The metadata table.** Nothing is archived until the metadata table has compacted once, and then only up to its latest compaction.

## What working looks like

- The number of completed commits on the active timeline stays between the two limits.
- The archived timeline grows instead.

## Looks wrong but is fine

- An archival run that moves nothing. The count is under the limit.
- More active instants than `hoodie.keep.max.commits`. The limit counts completed commits only, and archival runs after a commit, down to the minimum.
- Older commits missing from a plain timeline listing. They are in the archived timeline; ask for it explicitly.

## What goes wrong

| Symptom | Usual cause | See |
|---|---|---|
| Active timeline has hundreds or thousands of instants | A savepoint or an old pending instant blocks archival; or archival is off | `lists/failure-patterns` (timeline bloat from a savepoint) |
| Writes and table services slow down gradually with no change in data volume | Timeline length | `operating/health-signals` |
| Write fails with "Increase hoodie.keep.max.commits=... to be greater than hoodie.keep.min.commits=..." | The maximum is not above the minimum. This check applies with the `KEEP_LATEST_COMMITS` clean policy | this topic |
| Log line "Adjusted the archival configs" | The limits were below what the cleaner retains; the archiver raised them | `table-services/cleaning` |

## Choosing

- The defaults suit most tables. Raise both limits together when tools or readers need more recent history on the active timeline.
- Raise them when you raise cleaner retention, keeping the minimum above it.
- Delete savepoints that are no longer needed.

## Related

`concepts/timeline`, `table-services/cleaning`, `table-services/rollback-and-savepoints`.
