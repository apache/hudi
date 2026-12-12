---
name: hudi-timeline
description: Shows the commits on an Apache Hudi table's timeline and what each commit wrote, by running fixed scripts that return JSON. Invoke when a user asks to list or show recent commits of a Hudi table, asks what a commit wrote, or asks which partitions recent commits touched. Not for diagnosing failures or tuning performance.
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

# Hudi timeline

Read-only commands over a Hudi table's active timeline. Each command is one script in
`scripts/` next to this file. The scripts replace the matching `hudi-cli` commands.

## Rules

1. Run the script for the command. Do not read files under `.hoodie` yourself and do not
   compute these numbers any other way.
2. Pick the command from the table below. One request maps to one command.
3. You need the table base path. If the user gave a table name but no path, ask for the path.
4. Report numbers exactly as the script returns them. `total_bytes_written` is in bytes; you
   may add a readable size next to it.
5. If the output has `"truncated": true`, say how many rows exist (`total_rows`) and how many
   you are showing. Do not present a truncated list as complete.

## Commands

| User asks for | Script | Arguments |
|---|---|---|
| Recent commits, commit history, latest commit | `commits_show.py` | `--path <base path>`, `--limit N` (default 10, `-1` for all), `--sort-by <column>`, `--desc` |
| Partitions written by one commit | `commit_showpartitions.py` | `--path <base path>`, `--commit <commit time>` (repeat for several) |
| Partitions touched by recent commits | `commit_showpartitions.py` | `--path <base path>`, `--latest N` (default to 5 when the user gives no number), `--by-partition` |
| What each recent commit wrote, partition by partition | `commit_showpartitions.py` | `--path <base path>`, `--latest N` |

`--by-partition` returns one row per partition, with `commit_count` (how many of the selected
commits wrote it), `latest_commit_time` and totals. Partitions written by the most commits
come first, so a truncated result still holds the most active partitions. The `notes` field
lists the commits that were covered.

`commit_showpartitions.py` also takes `--limit N` (rows, default 200, `-1` for all),
`--sort-by <column>` and `--desc`.

## How to run

If `uv` is installed, the script installs its one dependency (`hudi`, the hudi-rs Python
package) by itself:

```
uv run --quiet <skill dir>/scripts/commits_show.py --path /data/lake/orders --limit 5
```

Without `uv`, use `python3` (3.9 or later) after `pip install hudi==0.6.0`.

Run the script as one plain command with its full path. Do not add `cd`, `&&`, `||`, pipes or
redirects, and do not post-process the output with another program.

## Output

Success is one JSON object on stdout, exit code 0:

```json
{"command": "commits show", "engine": "hudi-rs",
 "table": {"path": "...", "name": "orders", "type": "COPY_ON_WRITE", "version": "8"},
 "columns": ["commit_time", "action", "..."], "rows": [["20260902203146512", "commit", 0]],
 "row_count": 1, "total_rows": 1, "truncated": false}
```

Show `rows` as a table with `columns` as the header. For "which partitions did recent commits
touch", say how many commits were covered and how many partitions they wrote (`total_rows`),
then show the partitions with their `commit_count`.

## Errors

A failure is one JSON object with an `error` and a non-zero exit code:

```json
{"command": "commits show",
 "error": {"code": "TABLE_VERSION_NEEDS_SPARK", "message": "...", "remedy": "...",
           "call": "CALL show_commits(table => 'orders', limit => 10)"}}
```

Tell the user the `message` and the `remedy`. If `call` is present, offer it as the Spark SQL
statement they can run in `spark-sql` or a Spark shell with the Hudi bundle. The `table`
argument of the statement is a catalog table name, not a path. Do not retry with a different
script and do not work around the error by reading table files.

| Code | Meaning |
|---|---|
| `DEPENDENCY_MISSING` | The `hudi` package is not installed. |
| `TABLE_NOT_READABLE` | Wrong path, no read access, or a table hudi-rs cannot open. |
| `TABLE_VERSION_NEEDS_SPARK` | The table version is outside what hudi-rs reads (exit code 3). |
| `COMMIT_NOT_FOUND` | The commit is not a completed commit on the active timeline. |
| `BAD_ARGUMENT` | An argument value is not valid. |

## Limits

- Active timeline only. Archived commits need the `show_archived_commits` procedure.
- Only completed commits are listed. Pending and failed writes are not.
