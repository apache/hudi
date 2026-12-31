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
# Write and failure diagnostics

Run these commands from the installed `hudi-rca` directory with Python 3.10 or newer.
`uv run` installs each script's declared dependencies. With those packages already
installed, use `python` instead. Set `TABLE` to the table base path and `INSTANT`,
`FIRST` and `LAST` to requested times. Use a local path or a URI supported by the
tool's filesystem. Keep credentials out of paths and provide them through the environment.

Each command writes one JSON object. Read each array in `rows` in the order of `columns`.
Check `engine`, `table`, `notes`, `row_count`, `total_rows` and `truncated` before drawing conclusions.
Listings accept `--limit N` (default 100, `-1` for all). A nonzero exit returns
`error.code`, `error.message` and `error.remedy`. Relay the missing input or capability
and leave the finding open. Never infer an empty result from an error.

## Failure classification

For a single trace or log excerpt, run the classifier before opening the full catalog.

```sh
uv run scripts/failure_classify.py --log driver-excerpt.log
```

Omit `--log` to read standard input. The first matching rule in
[failure-patterns.json](../../../knowledge-base/lists/failure-patterns.json)
supplies its `id` as the `pattern` column, plus `phase`, `debugger`, `cause` and
ordered `mitigations`. Relay any unverified match warning in `notes`.
Matching starts at the innermost cause and works outward,
using each exception's own first Hudi frame. A marker or catalog sync message
can identify the operation behind a generic I/O error. A match on that message
identifies the failed operation only. Check the named entry in [the catalog](failure-catalog.md)
and the evidence it requires before attributing the cause. For zero rows, say that
the classifier found no match. Use the broader catalog and workflow narration.

## Evidence collection

Start with a checklist. Use `write`, `concurrency`, `schema`, `read`, `metadata`,
`table-service` or `catalog-sync` for the symptom. Request engine evidence for a failed job.

```sh
uv run scripts/evidence_collect.py --symptom write
```

Read `evidence` and `usual_location`. When the user asks to gather files, choose a new
local directory outside all tables. Supply only files the user has selected and
sanitized. Each repeated `--artifact KIND=FILE` copies the file verbatim. Never upload the folder.

```sh
uv run scripts/evidence_collect.py --symptom write --path "$TABLE" --instant "$INSTANT" \
  --output ./incident --artifact driver=driver-redacted.log --artifact engine=event-redacted.log
```

`--path` enables automatic collection of table identity and relevant diagnostic
summaries. `--instant` selects markers. Report each `status` and relative `file`.
Ask for anything still needed or unavailable. The output folder may contain paths
and identifiers even when the supplied logs are redacted.

## Write failure debugger

For a stuck write, get the inflight requested time from the writer or timeline.
Use the marker and heartbeat tools on table versions 6, 8, 9 and 10.

```sh
uv run scripts/markers_list.py --path "$TABLE" --instant "$INSTANT"
uv run scripts/heartbeats_list.py --path "$TABLE"
```

Markers list `instant`, `marker`, `operation`, `target` and `target_exists`.
The tool combines direct and timeline-server markers. A missing CREATE or MERGE
target warrants checking the task log. APPEND can refer to another file, so its
existence is unknown. Only the timeline can confirm a commit. Completed writes may
already have removed the marker directory.

Heartbeats list `instant` and `last_updated_ms` (Unix milliseconds), newest first.
Compare repeated samples with the writer's configured interval and tolerated misses.
A single sample or an empty directory cannot establish that a writer is dead.

## Concurrency debugger and operation precheck

For a conflict or lock timeout, check heartbeats as above, then inspect the storage lock audit.

```sh
uv run scripts/locks_audit.py --path "$TABLE" --writer-props writer.properties
```

`provider` comes from `hoodie.write.lock.provider` in the optional writer properties
or the table properties. Null means unknown. Check `audit_enabled` separately from
`validation` because disabled audits can retain old files. Review `transactions`,
`overlap_count`, `overlap_examples`, `unclosed` and `unparseable`. The limit caps each
example list. An absent END uses the last expiration. A second acquisition exactly
at release time is allowed. Zero recorded transactions gives no evidence of exclusivity.
Check both writers' effective settings and the timeline before proposing any action.

## Schema evolution debugger and schema mapping

Find the first changed column around a failing write. Compare two completed commits
or compare the latest recorded schema with an incoming Avro record.

```sh
uv run scripts/schema_history.py --path "$TABLE" --start "$FIRST" --end "$LAST"
uv run scripts/schema_diff.py --path "$TABLE" --from "$FIRST" --to "$LAST"
uv run scripts/schema_diff.py --path "$TABLE" --incoming batch.avsc
```

History uses inclusive bounds on the active timeline. Omit either bound to extend
to that end of the timeline. The preceding commit provides the baseline when available.
Use `--from` with `--incoming` to choose a different baseline.

Read `from_instant`, `to_instant`, `column`, `change`, `before`, `after` and `compatible`.
Rows describe top-level column additions, removals and type changes, with nested
definitions in the types. Both tools ignore the six top-level Hudi metadata fields,
including `_hoodie_operation`, which can appear in recorded schemas after an
`ALTER TABLE`. Other fields with a `_hoodie_` prefix are still compared.
The compatibility check flags dropped columns, additions
without defaults, changed logical types and types the new Avro reader cannot read
from the old writer. Verify engine and writer policies separately before migration.

`hudi` 0.7.0 exposes recorded schemas for versions 6, 8 and 9. Version 10 or a
commit without a recorded schema returns `CAPABILITY_NOT_AVAILABLE`. Ask for the
schemas from a compatible engine. Do not substitute the latest schema for an older one.
