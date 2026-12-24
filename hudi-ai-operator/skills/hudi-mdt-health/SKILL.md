---
name: hudi-mdt-health
description: Checks whether an Apache Hudi table's metadata table is healthy -- caught up with the data table, consistent with the files on storage, compacting on schedule, and with a record-level index sized for the table -- by running the HoodieTableHealthChecker utility's metadata-table checks and interpreting its JSON report. Invoke when a user asks whether the metadata table is in sync or lagging, whether file listings from the metadata table can be trusted, why metadata-table compaction is not running, whether the record index has too few file groups, whether the metadata table needs to be rebuilt, or for a metadata partition, index definition, record location, column statistic or bootstrap mapping.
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

# Hudi Metadata Table Health

For a specific metadata or index question, use the read-only Python tools below. For a health
verdict, run the metadata checks of `HoodieTableHealthChecker` in `hudi-utilities` and cite the
evidence from its report.

## Targeted lookups

Run one command from this skill's directory. Set `$T` to the data table base path. For a
non-partitioned table use `--partition ''`. These lookups do not need writer properties.

| Question | Command | How to read the result |
|---|---|---|
| Is metadata enabled and how big is it? | `uv run scripts/metadata_stats.py --path "$T"` | `enabled` means the files index is initialized. Read `total_size_bytes` once. Each partition's `file_count` and `size_bytes` include base and log files in the latest slices. |
| How many file groups back each metadata partition? | `uv run scripts/metadata_partitions.py --path "$T"` | For `record_index`, cite `compaction_instant`. A null count means the latest completed compaction did not supply a count. Never substitute the number of recently written shards. |
| Which columns define an index? | `uv run scripts/index_defs_read.py --path "$T"` | Read `index_name`, `index_type` and ordered `source_columns`. A definition alone does not establish readiness. |
| What files does metadata list? | `uv run scripts/metadata_list_files.py --path "$T" --partition "$P"` | `file_path` is a name relative to the data partition. |
| Which columns have statistics? | `uv run scripts/metadata_colstats.py --path "$T" --partition "$P" --columns-only` | Only columns with a recorded null count appear. For per-file bounds and null counts replace `--columns-only` with `--column "$C"` and optionally `--file "$F"`. |
| Where is a key indexed? | `uv run scripts/record_index_lookup.py --path "$T" --key "$K"` | Repeat `--key` for more keys. Add `--partition "$P"` for a partitioned index. A null `file_id` means an explicit miss. |
| Does the listing agree with storage? | `uv run scripts/metadata_validate_files.py --path "$T"` | Check presence on each side and compare byte lengths. `--verbose` includes matches. Both `--partition` and `--limit` filter output only. |
| Which bootstrap partitions and source files back the table? | `uv run scripts/bootstrap_mapping_show.py --path "$T" --partitions-only` | Replace `--partitions-only` with `--partition "$P"` and optionally `--file-id "$ID"` to map file groups to source files. |

Use `engine` to identify the source. Report `row_count` out of `total_rows` when `truncated` is
true. The default limit is 200 rows. Use `--limit N` to change it and `--limit -1` only for a
known small result.

The first three lookups run directly. For the others, the pinned Python bindings lack a
direct reader. On `CAPABILITY_NOT_AVAILABLE`, offer the exact `error.call` or CLI instructions
in `error.remedy` and follow [the reference workflow](README.md#reference-results). Never
substitute a storage listing, a data scan or a candidate file group for an index result.
For `SCOPE_TOO_LARGE`, explain the cost of whole-table validation and get confirmation before
adding `--allow-large`. Stop on any other error and report its remedy.

## Health verdicts

### What the checker answers

| Check | Question |
|---|---|
| `mdt-sync` | Has every completed data-table write reached the metadata table, and does its file listing match storage? |
| `mdt-compaction` | Are delta commits piling up on the metadata table past its configured compaction trigger, and for how long? |
| `record-index` | Does the record-level index have fewer file groups than the writer's sizing configuration implies, or a file group grown past its configured size? |

Each check reports `HEALTHY`, `UNHEALTHY`, or `SKIPPED`. `SKIPPED` means the check could not
judge — the table has no metadata table, the writer runs without one, the index the check looks
at is not present in `hoodie.table.metadata.partitions`, or a writer property the check needs was
not supplied. It is silence, not a pass.

## Step 1 — collect what the tool needs

Two things, and the second is the one users forget:

1. **The table base path.**
2. **The writer properties the table is written with.** The metadata-table checks need
   `hoodie.metadata.enable` at minimum; `mdt-compaction` also needs
   `hoodie.metadata.compact.max.delta.commits`, and `record-index` needs the record-index
   file-group count keys (global or partitioned, matching how the index was built), the
   file-group size limit and the growth factor. The properties that matter per check are listed
   in `references/checks.md`. Ask for a properties file or the individual `hoodie.*` values.

If the user has no properties to hand, say plainly what will happen: checks whose property is
missing will report `SKIPPED`. Offer `--apply-all-defaults` as an explicit choice, and explain the
trade — Hudi's defaults may not match how this table is actually written, and a verdict under
defaults can call a healthy table unhealthy. **Never pass `--apply-all-defaults` without the user
choosing it.**

## Step 2 — run it

The tool needs the `hudi-utilities-bundle` jar on the classpath. These checks read the metadata
table and list a bounded sample of partitions from storage; none needs a Spark session, so a plain
Java process is enough. `spark-submit` also works.

```bash
java -cp "$HUDI_UTILITIES_BUNDLE" org.apache.hudi.utilities.HoodieTableHealthChecker \
  --base-path <table base path> \
  --props <writer.properties> \
  --checks mdt-sync,mdt-compaction,record-index \
  --output JSON
```

Always request `--output JSON`. Capture the exit code as well as stdout: `0` healthy, `1`
unhealthy, `2` the tool could not run (bad arguments, unreadable table, or a check that threw). On
`2`, read the `errors` array and stderr before saying anything about the table.

Narrow `--checks` when the user is investigating one thing — `--checks mdt-sync` for "can I trust
the listing", `--checks mdt-compaction` for "why is the metadata table slow".

## Step 3 — read the report

The JSON envelope is documented in `references/checks.md`. Dispatch on each check's `status`:

- **`UNHEALTHY`** — quote the `summary`, then the `findings` verbatim. Findings are written as
  actionable sentences and, for these checks, carry the distinction that matters most: whether
  the condition recovers on its own or needs an operator. Do not paraphrase them into something
  vaguer. Then add the remedy from `references/checks.md` for that check.
- **`SKIPPED`** — the `summary` says why. If it names a missing property, tell the user which to
  supply. If it says the table has no metadata table, say so and stop; nothing here applies.
- **`HEALTHY`** — say so in one line. Do not pad.

When reporting, lead with `overallStatus`, then unhealthy checks, then skipped, then healthy.
Include the `observed.*` values from `effectiveConfigs` when they make a finding concrete ("synced
to 20260901120000000, latest write 20260901123000000, 3 writes behind"; "37 delta commits since
the last compaction, over 410 minutes").

## Step 4 — recommend, don't act

This skill diagnoses. It does not run compaction, drop or rebuild an index, or change
configuration. For every unhealthy check, give the operator the specific next command or thing to
inspect (`references/checks.md` has these), and say whether the action is reversible. Dropping
and rebuilding the record index is not undoable in place and leaves the index unavailable while
it rebuilds; when `record-index` is unhealthy, say that plainly, and point out that the sizing
configuration must be corrected before the rebuild or the result will be undersized again.

The one recommendation to be most careful with is rebuilding the metadata table. It is
disruptive — a full listing and re-indexing of the table — and it is only the right answer when
`mdt-sync` reports a **listing inconsistency** that `HoodieMetadataTableValidator` has confirmed.
Compaction lag does recover on its own once the next compaction runs, so recommending a rebuild for
it trades a transient condition for an outage.

**Sync lag is different, and the distinction matters.** A later write does not replay an instant the
metadata table missed — the writer re-initializes only when the metadata timeline is empty
(`HoodieBackedTableMetadataWriter.isBootstrapNeeded`), so the next write writes its own delta commit
and moves the synced instant past the gap. The check then reads healthy while the missed write's
files stay absent from listings. So sync lag that does not correspond to an in-flight write is a
possible inconsistency, not a delay: confirm it with `HoodieMetadataTableValidator`, which compares
listings rather than instant times. Telling the user to wait is the one answer that can leave the
table silently wrong.

## Guardrails

- Every claim about the metadata table must come from the report. If you have not run the tool,
  say you have not, and do not speculate.
- Never suggest deleting or rebuilding the metadata table unless `mdt-sync` reported a listing
  inconsistency and the full validator confirmed it. Lag on its own is not a reason -- but do not
  tell the user to wait for sync lag to clear either; run the validator and act on what it finds.
- Never pass `--apply-all-defaults` without the user's explicit choice.
- Never suggest turning the metadata table off as a way to make a verdict go away.
- If the user asks about compaction, cleaning, or archival of the data table itself, or about
  small files and partition layout, that is a different tool — point them to the table-health
  skill or the layout analyzer rather than stretching this report to cover it.
