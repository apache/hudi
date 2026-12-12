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

# hudi-timeline

Part of `hudi-lakehouse-skills`. Ports the timeline and commit commands of `hudi-cli`
([#21156](https://github.com/apache/hudi/issues/21156)). It is also the reference
implementation for porting any other `hudi-cli` command: copy the pattern below.

## Commands ported

| `hudi-cli` command | Script | Engine | Fallback procedure |
|---|---|---|---|
| `commits show` | `scripts/commits_show.py` | hudi-rs | `show_commits` |
| `commit showpartitions` | `scripts/commit_showpartitions.py` | hudi-rs | `show_commit_partitions` |

`commit_showpartitions.py` has two additions over `hudi-cli`. `--latest N` covers the N newest
commits in one call, where `hudi-cli` needs one call per commit. `--by-partition` rolls the
result up to one row per partition, so the agent does not have to aggregate a long result
itself.

## Layout

```
hudi-timeline/
  SKILL.md                       what the agent reads: when to use, command table, output, errors
  scripts/
    hudi_skill_common.py         output form, error form, table open, commits timeline
    commits_show.py              one script per command
    commit_showpartitions.py
hudi-ai-operator/tests/skills/hudi-timeline/
  test_timeline_scripts.py       tests; kept outside the skill so they are not installed
```

The installer copies one skill folder at a time, so a script can import only from its own
`scripts/` folder. Each skill carries its own copy of `hudi_skill_common.py`.

## How to port a command

1. **Read the Java command** in `hudi-cli/src/main/java/org/apache/hudi/cli/commands` and the
   Spark SQL procedure with the same job. Write down the columns and how each is computed.
2. **Pick the engine**, in this order:
   1. Plain metadata: file names under `.hoodie`, `hoodie.properties`.
   2. hudi-rs (the `hudi` Python package): timeline, commit metadata, file slices.
   3. The Spark SQL procedure, for everything else.

   Never parse a Hudi format in Python: no log blocks, HFiles, Avro instants or archived
   timeline. If hudi-rs does not expose what the command needs, use the procedure.
3. **Write `scripts/<command>.py`**:
   - Start with the `# /// script` block that pins `hudi`, so `uv run` works with no setup.
   - Name columns in snake case. Where a procedure exists, use its column names.
   - Keep the row computation in one function that takes plain values, so a test can call it.
   - Call `common.open_table(path, fallback)`. `fallback` returns the `CALL` statement to
     offer when hudi-rs cannot serve the table.
   - Finish with `common.emit_result(...)`. Raise `common.SkillError` for every failure the
     user can act on. Wrap `main` in `common.run(COMMAND, main)`.
   - Cap rows by default when a result can be large, and pass the cap as `limit` so the output
     carries `total_rows` and `truncated`.
4. **Add the command to `SKILL.md`**: one row in the command table (what the user asks,
   script, arguments) and any new error code.
5. **Add tests** (next section).

## Output and error forms

Every script prints one JSON object on stdout.

Success, exit code 0: `command`, `engine`, `table` (`path`, `name`, `type`, `version`),
`columns`, `rows`, `row_count`, `total_rows`, `truncated`, and optional `notes`.

Failure, non-zero exit code: `command` and `error` with `code`, `message`, `remedy` and an
optional `call` (a Spark SQL statement). Exit code 3 means the command needs Spark.

## How to test

1. **Unit tests.** They run the script's `main()` against a fake `hudi` module, so they need
   no table and no hudi-rs:

   ```
   pytest hudi-ai-operator/tests/skills/hudi-timeline
   ```

   Cover the row arithmetic, ordering, limit, each error code and the `CALL` statement text.
2. **Real table.** The same file runs the scripts through hudi-rs when a table is given:

   ```
   HUDI_SKILLS_TEST_TABLE=/path/to/table pytest hudi-ai-operator/tests/skills/hudi-timeline
   ```

3. **Compare with `hudi-cli`.** Start `hudi-cli`
   (`packaging/hudi-cli-bundle/hudi-cli-with-bundle.sh`), run `connect --path <table>`, run
   the same command, and compare row by row. The values must be equal; only column names
   differ. `hudi-cli` prints a text table and shows byte counts in a readable form
   (`880.1 KB`), so compare the other columns exactly and the byte column by magnitude.
4. **Install.** From an empty folder:

   ```
   npx skills add <path to this repository> --skill hudi-timeline -a claude-code -y
   ```

   Check that `.claude/skills/hudi-timeline` holds `SKILL.md` and `scripts/`. Then install
   every skill (`--skill '*'`) for the next step, because the other skills' descriptions
   compete for the same question.
5. **Ask an agent.** In that folder, ask in plain words, for example "which partitions did the
   recent commits touch on the table at /path/to/table". Check that the agent loads
   `hudi-timeline`, runs the expected script once with the expected arguments, and reports the
   script's numbers unchanged. To see the tool calls and not only the answer:

   ```
   claude -p "<question>" --allowedTools Skill "Bash(uv run:*)" Read \
     --output-format stream-json --verbose
   ```

   Repeat this after every change to `SKILL.md`. A wording change can change which script
   the agent picks.

## Checklist before you open a PR

Each item is something that went wrong, or nearly did, while these two commands were ported.

- [ ] **The procedure was read in the code, not matched by name.** Check its parameters and
      output columns. `show_commits` and `show_commit_partitions`, for example, take a catalog
      table name and do not accept a path.
- [ ] **The arithmetic mirrors the Java command, including null handling.** `commits show`
      and `commit showpartitions` treat a missing `prevCommit` differently.
- [ ] **Columns use the procedure's names.** Any column the engine cannot supply is listed in
      the PR. hudi-rs has no completion time, so `commits_show.py` has no
      `state_transition_time`.
- [ ] **The command was run on a wide table** (hundreds of partitions or files), not only a
      small one. If the result is long, the script caps it and offers a rollup. Otherwise the
      agent aggregates the rows itself, and the numbers are no longer the script's.
- [ ] **A failure returns the fixed error form.** The script never falls back to reading
      table files. If hudi-rs cannot serve the command, it returns the `CALL` statement.
- [ ] **The `CALL` statement was run once on Spark** to confirm it is valid. Its table name
      comes from `hoodie.table.name`, which can differ from the catalog name; `SKILL.md` tells
      the agent to say so.
- [ ] **`SKILL.md` maps each kind of request to one script and one set of arguments**, and
      keeps the rule to run the script as one plain command.
- [ ] **The agent check passed with every skill installed**: one script call, the expected
      arguments, the script's numbers unchanged.
- [ ] **`hudi_skill_common.py` is identical in every skill that has it.** The installer copies
      one skill folder at a time, so each skill carries a copy. Change all copies together.
- [ ] **Every script pins the same `hudi` version** in its `# /// script` block.
- [ ] **Tests are outside the skill folder** and no `__pycache__` folder is committed.
- [ ] **The PR says which table versions and table types were run on real data**, and which
      were covered by fake-timeline tests only.
