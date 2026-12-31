---
name: design
description: Design a new Apache Hudi table written with Spark or Hudi Streamer, or review a design before the table is created. Works from stated requirements and covers the record key, partitioning, table type, index, concurrency and locks, table services and catalog registration. Ends with settings and a decision record. Use when a user asks how to set up, model or lay out a new table, or whether a planned design is right. Not for a table that exists and is slow or costly (optimize), has failed (troubleshoot) or is being moved between formats (migrate), nor for what one setting does (config-advisor). Flink and Iceberg designs are not covered yet.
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

# /lakehouse:design

Turn a workload into a Hudi table design, or judge a design someone already has. This command only
advises. It never creates or changes a table.

## Check that this is the right command

| Request | Do |
| --- | --- |
| A new Hudi table written with Spark or Hudi Streamer | [Design a new table](#design-a-new-table) |
| A design, DDL or set of properties for a table that does not exist yet | [Review a design](#review-a-design) |
| One question, such as which column to partition by | Run only the sub-skill that owns it and give a short answer. No files, no decision record |
| The table exists and is slow or costly | Hand over to `optimize` |
| Something failed or is stuck | Hand over to `troubleshoot` |
| Data must move into Hudi, or change format or table version | Hand over to `migrate` |
| What a setting does | Hand over to `config-advisor` |
| The table is written with Flink | Say that it is not covered here yet. Use the Flink route in `hudi-architect` |
| An Iceberg table | Say that it is not covered yet and stop. Never adapt the Hudi rules |

To hand over, name the command and pass on the facts collected so far. If it is not installed, use
the skill that does this work today: `hudi-optimizer` for `optimize`, `hudi-rca` for `troubleshoot` and
`hudi-config-consultant` for `config-advisor`. There is none for `migrate`, so say that. Do not answer
in its place.

If the user gives the path or name of a table that exists, its keys, partitioning and type are
already fixed. Say so before anything else, and ask whether they want a new table or a change to
that one. Handle one table at a time.

## Before you start

- Follow the shared rules in the [design](../hudi-architect/sub-skills/README.md) and
  [tuning](../hudi-optimizer/sub-skills/README.md) sub-skills. They set the tool paths, the two
  files that carry the design and how to report what is assumed.
- Read `designing/by-workload` in the knowledge base first. Each sub-skill names its own topics.
- Load a sub-skill only when its step is reached.
- Ask where to keep `requirements.json` and `design.json` if the user wants them. Otherwise use a
  temporary directory.

## Design a new table

Each step uses the choices made before it, so keep this order:

| Step | Sub-skill | Settles | Skip when |
| --- | --- | --- | --- |
| 1 | [requirements-intake](../hudi-architect/sub-skills/requirements-intake.md) | The confirmed facts | Never |
| 2 | [key-design](../hudi-architect/sub-skills/key-design.md) | Record key, ordering, merge mode | Never |
| 3 | [partition-design](../hudi-architect/sub-skills/partition-design.md) | Partitioning, then the key generator from step 2 | Never |
| 4 | [layout-tuning](../hudi-optimizer/sub-skills/layout-tuning.md) | Table type, write operation, clustering | Never |
| 5 | [index-selection](../hudi-optimizer/sub-skills/index-selection.md) | Index and its size | Records never change |
| 6 | [concurrency-design](../hudi-architect/sub-skills/concurrency-design.md) | Writers, lock, where services run | Never. A single writer needs only one line |
| 7 | [table-service-tuning](../hudi-optimizer/sub-skills/table-service-tuning.md) | Compaction, cleaning | Never |
| 8 | [catalog-design](../hudi-architect/sub-skills/catalog-design.md) | Catalog and table names | Nothing finds the table by name |
| 9 | [design-review](../hudi-architect/sub-skills/design-review.md) | Verdict and decision record | Never |

If a later step changes an earlier choice, go back to that step and run the ones after it again.
For example, a lock that the platform cannot offer may mean a single writer.

### Keep it short for the user

- Collect every missing fact in step 1, including those the later steps need: the key columns, the
  ordering column, whether a partition value can change, the lock service in use, and the catalog.
  Ask at most three questions at a time.
- Do not stop after each step. Work through steps 2 to 8, then show the choices together.
- Ask for one confirmation of everything that is **fixed at creation**: key, merge mode,
  partitioning, table type and a bucket index.
- If the user wants an answer without questions, continue with assumptions. List each one, and say
  which choice changes if it is wrong. Never present an assumption as confirmed.

## Review a design

1. Collect the requirements with
   [requirements-intake](../hudi-architect/sub-skills/requirements-intake.md). Do not read them from
   the design.
2. Run [design-review](../hudi-architect/sub-skills/design-review.md).
3. For each finding, propose the fix from the sub-skill that owns the choice. Change the design only
   after the user agrees, then review it again.
4. In the answer, put the findings right after the verdict. Show the corrected settings as a **proposal** and keep them apart from the user's
   own. Mark each value that the user must supply.

## Not covered yet

Say so when the user asks for one of these, and do not estimate it:

- cluster size, executors and memory
- the exact versions of Spark, query engines and Hudi that work together. Name the versions to test
- a proof that the design meets its freshness target. Recommend a trial with real data

## Answer

Give the answer in this order. Leave out a part that has nothing to say.

1. **Verdict** from the review, in one sentence, with anything that blocks creation.
2. **The design**, one row for each choice:

   | Choice | Value | Why | Can it change later? |
   | --- | --- | --- | --- |

3. **Settings**, as one block of properties that the writer can use. If several jobs write, say
   which settings every job needs. Always include `hoodie.table.name`. Put comments on their own
   line, because text after a value becomes part of it. Say that a Spark DataFrame job must use save
   mode `Append`, since `Overwrite` replaces the table. A Structured Streaming job needs output mode
   `append` and its own checkpoint location, and its own identifier if several of them write. For Hudi Streamer, also give the flags below.
4. **Assumptions**, each with the choice that depends on it.
5. **Before the first write**: what to create, check or test, such as the lock table, a free catalog
   name or key uniqueness. Always include that each reader's version supports the Hudi table version
   the writer creates. See `changing/table-versions`. If a stream continues existing data, give the
   order: note the position in the source, load the snapshot once, then start the stream from that
   position. Hudi Streamer takes it from `--checkpoint`, on the first start only.
6. **What to watch**, and the measurement that would show a choice was wrong.
7. **Decision record** from `design_render.py`. Save it next to `design.json` and give the path. If the tool
   is missing, or something must still be fixed, say that there is no record yet.

### Flags for Hudi Streamer

Hudi Streamer takes these choices from flags and creates the table from them. The same choices in
the properties have no effect there, but a Spark job that writes to the table still needs them.

| Choice | Flag |
| --- | --- |
| Table name and path | `--target-table` and `--target-base-path` |
| Table type | `--table-type` |
| Write operation | `--op`. Without it every job runs `UPSERT` |
| Ordering field | `--source-ordering-fields` |
| Merge mode | `--merge-mode` |
| Catalog sync | `--enable-sync` and `--sync-tool-classes` |
| Continuous run and its commit interval | `--continuous` and `--min-sync-interval-seconds` |
| No compaction in this job | `--disable-compaction` |

Steps that a missing tool or fact left open go under the verdict. A design with an open must-fix
check is never ready.
