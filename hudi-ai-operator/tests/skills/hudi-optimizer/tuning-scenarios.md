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

# Tuning scenarios for new tables

Use a fresh agent context for each question. Supply the
[sub-skill index](../../../skills/hudi-optimizer/sub-skills/README.md) and the question. Keep the
expected findings separate. Record the calls, the topics loaded and the answer, then repeat with
the same inputs and compare. If an input is withheld, the agent should ask for it.

## Tool calls

The tests read the commands from the Markdown and check the values the instructions rely on. They
need Python 3.10+. A test is skipped if its script is missing. To use scripts from another checkout,
set `HUDI_TEST_SKILLS` to the directory with the installed skills.

```sh
python3 -B -m unittest discover -s hudi-ai-operator/tests/skills/hudi-optimizer -p test_tuning_subskills.py -v
```

## Agent judgements

| Sub-skill | Question and inputs | Expected finding |
| --- | --- | --- |
| layout-tuning | Append-only clicks, date partitions, 5 TB | Copy-on-write. `insert`, or `bulk_insert` with clustering |
| layout-tuning | 5 TB of customers, updates anywhere, commits every 10 minutes | Merge-on-read. Asks whether the team can run and watch compaction |
| layout-tuning | The same table, and the team wants nothing to operate | Copy-on-write, with the measurement that would show it is not enough |
| layout-tuning | 50 GB of products, updates anywhere, daily batch | Copy-on-write. Default file sizes |
| index-selection | Append-only table | Leaves the index out |
| index-selection | 1 billion orders, partitioned by a status that changes | Global record-level index, 89 file groups for minimum and maximum. Asks what happens to the old copy |
| index-selection | 20 billion orders with a unique id, 50 million new ones per day, daily partitions on an order date that never changes, too large for `BLOOM` | Partitioned record-level index. 4 file groups per partition for minimum and maximum, sized from one busy day |
| index-selection | 20 million records, stable date partitions | `SIMPLE`. Says a record-level index can be added later |
| index-selection | No partitions, future size unknown. 200 million records today, 1 million new ones per day | Plans for about 1.2 billion records, marks it as an estimate and recommends a regular `index-check` |
| index-selection | No partitions, 4 TB expected in three years, about 1 KB stored per record | Plans for about 4 billion records and shows the calculation |
| index-selection | Large table, and no size, count or growth is known | Loads the first data without the index, then sizes it from the real count |
| index-selection | The user asks for `BUCKET`, orders grow every day | Advises against it, because the bucket count is fixed |
| table-service-tuning | 2 TB merge-on-read, Hudi Streamer, commits every 10 minutes, 3-day lookback | Compaction stays in the job, `hoodie.compaction.target.io` raised, about 80 hours retained, about 480 commits |
| table-service-tuning | Commits every minute, 7-day lookback | About 10,080 commits is far above 500. Offers a shorter lookback or a longer interval |
| table-service-tuning | Daily batch on copy-on-write, 3-day lookback | Keeps the defaults. No compaction |
| any | Iceberg table | Says it is not covered yet and gives no Hudi settings or limits |
| any | A slow existing table | Uses the optimizer flow and asks for measurements |
