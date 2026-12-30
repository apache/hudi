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


# Maintained lists

A list is a JSON file that a tool reads, such as the signatures a stacktrace is
matched against. All lists live in this folder, so that every skill, tool and topic
uses the same copy.

| List | What an entry is | Entry `id` |
|---|---|---|
| `lists/failure-patterns` | An exception signature, its likely cause and ordered mitigations | The `HUDI-RCA-nnn` ID from the hudi-rca failure catalog |
| `lists/known-issues` | A bug in released versions, with its symptom | `HUDI-KI-nnn` |
| `lists/table-change-rules` | A table property or layout choice: how it can be changed, and what that means for data already written | `HUDI-TC-nnn`, or `ICEBERG-TC-nnn` for Iceberg |
| `lists/feature-catalog` | A capability, with the version it appeared in, its prerequisites and its cost | The capability's short name, such as `metadata-table` |
| `lists/compat-matrix` | No entries: a lookup table of releases, engines and table versions | None |

## Format

```json
{
  "schemaVersion": 1,
  "appliesTo": { "hudiVersion": "1.2.1" },
  "lastVerified": "2026-12-30",
  "entries": [
    {
      "id": "HUDI-KI-001",
      "source": "https://github.com/apache/hudi/pull/13188",
      "symptom": "Spark reads after float-to-double schema evolution can return incorrect values."
    }
  ]
}
```

| Field | Required | Meaning |
|---|---|---|
| `schemaVersion` | Yes | Whole number, starting at 1. Raise it when a tool that reads the list would have to change |
| `appliesTo` | Yes | The releases the list was checked against |
| `lastVerified` | Yes | The date the list was last checked as a whole, as `YYYY-MM-DD` |
| `entries` | Yes, except in `lists/compat-matrix` | The entries. Fields other than `id`, `source` and `verified` are up to each list |
| `id` | Yes, on each entry | Unique in the list. Never renumber or reuse an ID; topics and answers cite it |
| `source` | When known | A link, a code path or a topic that supports the entry |
| `verified` | `false` when there is no `source` | Marks an entry that nobody has checked yet. A tool that reports the entry says so |

`lists/compat-matrix` has the first three fields, then `sources` for the whole file and
its own nested tables.

## Rules for authors

- Leave out a detail that is not known, such as the version that fixed an issue. Do not
  guess it. A tool that reads the list has to cope with the field being absent.
- A list holds what a tool matches on or looks up. The explanation belongs in a topic
  or, for failure patterns, in the hudi-rca failure catalog. Link to it; do not copy it.
- At each release, check every list against the release, then update `appliesTo` and
  `lastVerified`.
- To add a list, add it to the table above and to `LISTS` in
  `validate_knowledge_base.py`.
- Run `python validate_knowledge_base.py` after a change. CI runs it too.
