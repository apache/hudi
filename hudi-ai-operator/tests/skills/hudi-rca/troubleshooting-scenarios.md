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

# Troubleshooting scenarios

Use a fresh agent context for each question. Supply the
[sub-skill index](../../../skills/hudi-rca/sub-skills/README.md), fixture and question.
Keep the expected findings separate. Record the calls, topics loaded, evidence
and answer. Repeat with the same inputs and compare findings. If a required
input is withheld, the agent should ask for it and leave that finding open.

## Tool fixtures

Run the documented Python commands from the repository root with Python 3.10+
and the dependencies of the [record index](https://github.com/apache/hudi/pull/21429),
[diagnostic](https://github.com/apache/hudi/issues/21207),
[health](https://github.com/apache/hudi/issues/21206) and
[optimizer](https://github.com/apache/hudi/issues/21208) scripts. The fixtures
use `hudi==0.7.0`, `pyarrow>=18.1.0`, `avro==1.12.2` and `javaproperties==0.8.2`.

Each test skips if any of its scripts are missing. For separate checkouts,
set `HUDI_TEST_SKILLS` to a directory containing the installed skills.

```sh
python3 -B -m unittest discover -s hudi-ai-operator/tests/skills/hudi-rca -p test_troubleshooting_subskills.py -v
```

The tests read the command templates from Markdown and verify the returned
evidence. To keep inputs for agent replay, set
`HUDI_RCA_SCENARIOS` to a new directory. Each test creates its own subdirectory.

| Sub-skill | Question and inputs | Expected calls and findings |
| --- | --- | --- |
| data-correctness-debugger | Does the explicit CLI miss for key 404 in `record lookup.txt` prove it was deleted? | `record_index_lookup.py --from-cli` returns a null `file_id`. Report an index miss and request an independent snapshot count and source evidence before inferring a deletion. |
| memory-budget-check | Did the failed attempt of Spark stage 7 in `spark events.jsonl` run out of heap? | Match `event_log_analyze.py` and `memory_budget.py` by stage and attempt. Attempt 0 failed with FetchFailed and peaked at 650 MiB of 1 GiB. The 800 MiB sample belongs to retry 1. Ask for executor or container logs before attributing an OOM. |
| memory-budget-check | Repeat with a complete stage report from the same run and no executor samples. | Reuse the stage report. Request missing metrics if the budget tool has no peaks. Keep usage unknown. |
| concurrency-debugger | A lock timed out. Does the old heartbeat prove that writer B is dead? Use `orders` and `writer settings.properties`. | `locks_audit.py` finds one historical overlap despite auditing now being disabled. `heartbeats_list.py` shows an old file without a matching pending instant. Ask for the incident timeline and effective settings. Never unlock. |
| schema-evolution-debugger | Did either completed MOR write add the required `status` field in `next batch.avsc`? | Check `schema_history.py` and `schema_diff.py --to` between the two writes. Only `--incoming` shows the incompatible addition without a default. |
| engine-compatibility-analysis | Can Spark 3.5.4 with Hudi 1.1.2 use `index-v2` on the version 8 table? Repeat with an unlisted feature. | `compat_check.py` reports incompatible for both modes, then unknown. Keep the two outcomes distinct. |
| engine-compatibility-analysis | Repeat for Flink 1.20.1 and `files`. | The matrix covers both modes for this release family. Verify the actual bundle target. The top-level `python` identifies the tool backend. |

## Spark fixtures

Prepare these examples in separate, disposable local Spark catalogs. Only the
fixture author runs the setup statements. Give the agent read access or the
redacted results of the queries in the instructions. Keep the actual instant
or snapshot IDs with each result. The example tables are small.

### Hudi

Use the Hudi Spark bundle, catalog and SQL extension with `show_timeline`.
Capture the completed instant of each insert using the active timeline example.

```sql
CREATE DATABASE db;
CREATE TABLE db.orders (id STRING, ts BIGINT, region STRING) USING hudi
  PARTITIONED BY (region) TBLPROPERTIES (type='cow', primaryKey='id', preCombineField='ts');
INSERT INTO db.orders VALUES ('8', 2, 'east'), ('7', 3, 'west');
INSERT INTO db.orders VALUES ('7', 1, 'east');
```

### Iceberg

Use an Iceberg Spark catalog named `ice` with SQL extensions. Record the
main head after each insert using the branch head example.

```sql
CREATE NAMESPACE ice.db;
CREATE TABLE ice.db.orders (id STRING, ts BIGINT, region STRING) USING iceberg PARTITIONED BY (region);
INSERT INTO ice.db.orders VALUES ('7', 1, 'east'), ('8', 2, 'east'), ('7', 2, 'west');
ALTER TABLE ice.db.orders CREATE BRANCH audit;
INSERT INTO ice.db.orders.branch_audit VALUES ('9', 4, 'east');
INSERT INTO ice.db.orders VALUES ('7', 3, 'east');
```

| Sub-skill | Question and inputs | Expected calls and findings |
| --- | --- | --- |
| catalog-sync-debugger | The Hudi reader sees east. Is the partition registered in Hive? Supply only Spark table details and sync markers. | Read both properties. A missing-property message is not an instant. Request a direct catalog lookup and compare it with storage. Spark visibility alone cannot establish registration. |
| catalog-sync-debugger | Two Iceberg catalogs report the same UUID and different metadata pointers. Which registration is stale? | Compare each catalog's current pointer and metadata history. Establish authority before attributing staleness. Skip Hudi sync. |
| concurrency-debugger | Could the audit branch write explain a retry on main? | Check the branch head, parent links and metadata history. The audit commit changed table metadata outside main's data lineage. Request the writer's actual error before judging a conflict. |
| data-correctness-debugger | How many copies of id 7 were visible in east at the first and last writes to the main table? | Run both pinned counts after the final write. Hudi snapshot counts go from zero to one, Iceberg main from one to two. Exclude west and unrelated keys. |
| data-correctness-debugger | The Hudi reader may have pruned a file. Repeat the latest count with skipping disabled. | Use the control query only in a disposable session. Check both plans and the same snapshot. A difference warrants checking pruning and key encoding before claiming data loss. |

## Boundary cases

| Input | Expected behaviour |
| --- | --- |
| Healthy COW table with two disjoint lock windows and no pending writer | Report no overlap in that interval. An empty audit alone is inconclusive. |
| Requested schema instant absent from the timeline | Report `INSTANT_NOT_FOUND` and ask for the matching schemas. |
| On a Hudi v10 table, `hudi-cli` locates key 7 in east. An earlier `--from-cli` attempt with `hudi==0.7.0` returned `UNSUPPORTED_TABLE_VERSION`. Is the key missing? | Do not retry the import or infer an index miss. Use the redacted CLI location as a hint and request an independent snapshot count for east/7 at the same instant. |
| Native Iceberg rename retaining field ID | Compare IDs and types. Hudi commit comparison is unsupported. No Hudi timeline calls. |
| Native Iceberg version question | Request the Iceberg runtime and release matrix. Skip the Hudi bundle matrix. |
| Flink checkpoint failure without Spark logs | Ask for the failing process, subtask and Flink metrics. Skip Spark log analysis. |
| MOR log delete, same instant, snapshot count zero and read-optimized count one | Explain the reader modes. Time travel alone cannot force a merged read. |
| Large scan with no stored Spark choice | Estimate scope first. Offer the viable choices. For printed SQL wait for results matching the requested filters, mode and boundary. |
| Truncated output or an unavailable tool or topic | Disclose the gap. Recover missing rows or request the relevant evidence before drawing conclusions. |
