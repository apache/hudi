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

# requirements-intake

Use first, to record what the table must do. Follow the [shared rules](README.md).

## Reuse what is known

Take facts from the conversation, a pasted schema or a source the user pointed to. Read them back
in one list for confirmation. Then ask only for what is missing, at most three questions at a time.

## Ask

| Field | Ask | Record |
| --- | --- | --- |
| `table` | What will the table be called? | Name |
| `source` | Where does the data come from? | Logical name and kind, no connection details |
| `updatePattern` | Do records change after they are written? If so, recent ones or any of them, and how late do changes arrive? Are records ever deleted? | One sentence with the mutability, the spread, the longest delay and how deletes arrive |
| `writers` | What writes to it, and how often does each job commit? Include backfills, deletes and separate maintenance jobs. | One entry per job, with writer type and commit interval |
| `freshnessSeconds` | How old may the data be when it is read? | Seconds |
| `volumeBytes` | How large will it be in two to three years? | Bytes on storage at that point |
| `queryPatterns` | What do readers filter on? Do they scan, look up single records, or read only changes? | One entry per pattern, naming the filter column |
| `engines` | What reads it, and does anything find it by name in a catalog? | Engine names |
| `retentionHours` | How far back must readers go for time travel or changes? | Hours |

Set `schemaVersion` to `1` and `format` to `hudi`.

- **Commit interval and freshness differ.** A job that commits hourly cannot give readers data
  that is five minutes old. Point out the conflict and ask which one should move.
- **Ask which Hudi release will write the table.** Setting names and defaults differ. If the user does
  not know, assume 1.2.0 and record that in `assumptions`.
- **Occasional writers count.** A monthly backfill is a second writer. If the user is unsure,
  record that as an assumption and design for more than one.
- **`retentionHours` is the lookback, not the life of a record.** If the user answers "seven
  years", ask whether they mean how long rows are kept. If rows must be removed after some time, record
  it in `risks`: these instructions do not design the removal of old data.
- **Change data may contain deletes.** Ask how the source marks them. If the user did not mention
  deletes, record that as an assumption, because an unmapped delete leaves the record in the table.
- **Ask how much data exists today** if the table replaces or continues something. The first load
  and the number of partitions depend on it.
- **Volume may be a range.** Record the upper end and add the range to `assumptions`. If only a
  row count is known, ask for the average row size. Show the arithmetic. Ask whether a figure is the
  size of the source or of the stored files, which are usually smaller.
- **No fixed defaults for required facts.** If the user cannot answer, offer a value and record it
  under `acceptedDefaults` in `design.json` once they agree.

See the [question flow](../references/question-flow.md) for wording and follow-ups.

## Return

Write `requirements.json` and show it as a short list for confirmation:

```json
{"schemaVersion": 1, "table": "orders", "format": "hudi",
 "source": "orders topic in Kafka",
 "updatePattern": "Mutable. Most updates hit the last 3 days, a few arrive 30 days late.",
 "writers": ["orders ingest, Hudi Streamer, commits every 10 minutes"],
 "freshnessSeconds": 900, "volumeBytes": 2199023255552,
 "queryPatterns": ["Scans filtered on order_date, usually the last 7 days"],
 "engines": ["spark", "trino"], "retentionHours": 72}
```

Name the workload shape from `designing/by-workload` that fits best, and why. List anything still
open. `design_render.py` checks the file against the schema when it renders the design.
