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

# Memory budget check

Use for memory sizing, executor loss or suspected OOM. Follow the [shared checks](README.md).
Get the engine, process, job, time window, effective settings and any failure
message. Load `operating/sizing-and-memory` for budgets and
`operating/stage-to-phase-map` only for Hudi phase attribution.
Use configuration and engine evidence only. Leave JVM profiling and dump
analysis to the operator.

## Spark

For driver failures, check driver logs, settings and container limits.
Skip executor comparisons, including for a local driver.

Reuse evidence for the same run and attempt. Each call rereads the event
log, so run only the checks needed to fill gaps. Use a fixed log or a copy
of the rolling log directory (`$log`). Start with `$limit` set to 100.

- **Missing stage details.** For Hudi, run `event_log_analyze.py`. Omit
  `--stage-id` and its value if the stage is unknown. For Iceberg, get
  the stage and attempt from the Spark UI or event log. Hudi phase
  attribution is **not supported for this format**.
- **Missing executor metrics or budgets.** For either format, run
  `memory_budget.py` for the identified stage. If the log lacks peaks,
  request executor metrics or a log with `spark.eventLog.logStageExecutorMetrics=true`.

```sh
python3 "$optimizer_dir/scripts/event_log_analyze.py" --event-log "$log" --stage-id "$stage" --limit "$limit"
python3 "$optimizer_dir/scripts/memory_budget.py" --event-log "$log" --stage-id "$stage" --limit "$limit"
```

Apply the shared truncation checks to both results. Partial rows can hide
a failed stage or the largest executor peak.

1. Match `stageId` and `attemptId`. Check `status`, `failureReason`, `operation`
   and `phase` where available. Even a successful stage can have `tasksFailed`
   or `tasksKilled`. Use task logs to match retries to executor IDs and times.
2. For each `executorId`, compare `heapPeakBytes` with `heapBudgetBytes` and
   `offHeapPeakBytes` with `offHeapBudgetBytes`. Never sum peaks or attribute
   one to a specific task. Preserve `overheadEvidence` since `jvmNonHeapPeakBytes`
   covers only part of `overheadBudgetBytes`.
3. `skewRatio` compares maximum and median task duration. GC and spill are
   attempt totals. Request per-task metrics to identify concentration.
   `FetchFailed`, spill or high GC alone cannot prove OOM. A low sampled
   peak cannot rule out a spike.

## Flink

<!-- TODO(#21372): Document the flink_job_analyze.py call and how to match metrics to the failing subtask attempt. -->

Use `flink_job_analyze.py` with the job or saved REST capture when available.
Check the affected JobManager or TaskManager logs and memory breakdown.
For TaskManager failures, correlate subtask attempts and checkpoint timing
with managed memory, heap, direct memory and process limits. Backpressure
alone cannot identify the exhausted pool. Skip Spark tools.

**Return** the process and attempt, observed peaks and comparable budgets
with units, missing evidence and next check. Confirm OOM only with a matching
error or a kill reason from the cluster manager.
