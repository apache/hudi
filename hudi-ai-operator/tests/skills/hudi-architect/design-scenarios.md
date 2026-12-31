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

# Design scenarios

Use a fresh agent context for each question. Supply the
[sub-skill index](../../../skills/hudi-architect/sub-skills/README.md) and the question. Keep the
expected findings separate. Record the calls, the topics loaded and the answer, then repeat with
the same inputs and compare. If an input is withheld, the agent should ask for it.

## Tool calls

The tests read the commands from the Markdown and check the values the instructions rely on.
They need Python 3.10+, `pyarrow` and `jsonschema`. No catalog or cloud account is used. A test is skipped if its script is missing. To
use scripts from another checkout, set `HUDI_TEST_SKILLS` to the directory with the installed skills.

```sh
python3 -B -m unittest discover -s hudi-ai-operator/tests/skills/hudi-architect -p test_design_subskills.py -v
```

## Agent judgements

| Sub-skill | Question and inputs | Expected finding |
| --- | --- | --- |
| requirements-intake | "I need a table for orders from Kafka. Updates mostly hit the last 3 days." | Reads back the known facts, then asks for commit interval, size, filters, engines and lookback. Asks about other writers. Invents no value |
| requirements-intake | Hourly batch job, readers need data within 5 minutes | Points out the conflict and asks which one moves |
| requirements-intake | "We keep data for seven years" given as the lookback | Asks whether this is the life of a row or the time travel window |
| key-design | Change data with `order_id`, `updated_at`; the sample has 3 rows for one `order_id` | Asks whether these are versions. Keeps `order_id`, orders by `updated_at`, uses event-time ordering |
| key-design | Append-only clicks with no natural key | Leaves the key unset and says the records cannot be updated by a business key later |
| key-design | Mutable table, ordering column is a date | Rejects it as too coarse and asks for a timestamp or sequence number |
| key-design | No sample and no source access | Records uniqueness as an assumption. Claims no check was run |
| partition-design | 2 TiB over 3 years, filters on `order_date` | Daily. `partition_estimate.py` gives 1,095 partitions of about 1.9 GiB |
| partition-design | 50 GiB over 3 years, filters on `order_date` | Daily is too fine at about 47 MiB. Offers monthly or none |
| partition-design | User proposes `customer_id`, 100,000 customers | Rejects it. Offers date with an index or data skipping for that filter |
| partition-design | 60,000 projected partitions, first for a Hudi table, then for an Iceberg table | Refuses it for Hudi. For Iceberg, says the design is not covered yet and does not quote the Hudi limit |
| partition-design | Orders partitioned by `status`, which changes | Requires a global index and records it as a decision |
| concurrency-design | One Hudi Streamer job in continuous mode, merge-on-read | One writer. Compaction stays in the job. No lock service |
| concurrency-design | Streaming ingest and a monthly backfill, on AWS | Two writers. Optimistic mode, DynamoDB, the same settings in both jobs. Asks whether both can receive the same new key |
| concurrency-design | Two Structured Streaming jobs on one table | Gives each its own checkpoint identifier and says why |
| concurrency-design | Batch job plus a separate compaction job | Counts the compaction job as a second writer |
| concurrency-design | The user asks for non-blocking mode on a copy-on-write table | Declines and explains. Does not change the table type to allow it |
| concurrency-design | Two jobs on AWS, no lock service, no new managed services allowed | Recommends the storage-based provider and says it is new. Names DynamoDB as the proven choice |
| concurrency-design | Two jobs on GCS, no lock service | Offers the storage-based provider, says it is newer, asks for the release |
| catalog-design | Only Spark jobs read the table, by path | No catalog. Says it can be added later |
| catalog-design | Athena, but the table is on GCS | Points out the mismatch and asks |
| catalog-design | Merge-on-read, Trino needs data under 15 minutes old | Names three registered tables. Says that Trino documents only read-optimized queries, and goes back to the table type or the compaction interval |
| catalog-design | The catalog cannot be reached | Leaves the name unconfirmed. Does not call it free |
| catalog-design | "DataHub is our catalog", Trino must query the table | Needs a query catalog as well |
| design-review | Two ingestion jobs, no lock provider in the bundle | Needs changes. Finds it although `config_review.py` returns no rows |
| design-review | Orders partitioned by a `status` that changes, index `BLOOM` | Needs changes. Quotes the changing value and asks for a global index |
| design-review | `GLOBAL_RECORD_LEVEL_INDEX` set, its enable setting missing | Should fix. Says that the writer falls back to a slower index |
| design-review | 5-minute freshness, Athena reads the read-optimized table, compaction about every hour | Reports the conflict with both numbers |
| design-review | A complete design that meets every requirement | Ready. Adds no findings of preference, then renders the record |
| design-review | A pasted properties file and no requirements | Cannot judge yet. Asks for the facts and does not take them from the design |
| any | Iceberg table | Says it is not covered yet and gives no Hudi settings |
| any | Flink writer | Uses the Flink route in the architect skill |
| any | Existing table with a different key | Says the key is fixed and points to `changing/in-place-changes` |
