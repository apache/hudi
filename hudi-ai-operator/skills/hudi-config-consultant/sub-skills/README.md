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

# Configuration advice

Use these instructions from any command. Load just the sub-skill for the question.

| Question | Sub-skill |
| --- | --- |
| What does this key mean for my engine? | [config-lookup](config-lookup.md) |
| Why did setting it change nothing? | [config-effect-analysis](config-effect-analysis.md) |
| What should I set for this goal? | [config-recommendation](config-recommendation.md) |
| What looks wrong in this bundle? | [config-review](config-review.md) |
| What changed between releases? | [config-version-diff](config-version-diff.md) |

## Choose the source

For a table, reuse the caller's `table-format-detection` result. Get persisted settings from
`table-config` and job overrides from `writer-properties` only as needed. For a general
question use the stated format and release. Ask for missing facts that could change the answer.

- **Hudi** — use `spark`, `flink` or `java` for `$engine`. Check the returned release
  against the request. Ask for a matching catalog if unavailable. A table version
  is not a release.
- **Iceberg** — use the Iceberg catalog with the shared tools when supported. The current tools
  accept Hudi catalogs only. Return **not supported for this format** and the alternative in
  the selected sub-skill. Never run a Hudi lookup to diagnose an Iceberg property.
- **Hudi-managed Iceberg** — use Hudi for writer settings. Use the Iceberg route for what
  Iceberg readers see. Consult `iceberg/hudi-managed-iceberg` for ownership questions.
  If unclear, ask which side the user means.

## Run from the caller's directory

Set `$skill_dir` to the absolute path of the installed skill (the parent of this
directory). Keep the caller's working directory. If you must change directories,
first resolve user-supplied file paths for `--writer-props`, `--table-config`,
`--catalog`, `--from` and `--to` against the original directory. Never substitute a
same-named file for a missing input. Preserve the stdin marker `-` for properties.

`$catalog`, `$before` and `$after` accept a catalog path or an archived release number.
Pass release numbers unchanged. Use `$skill_dir/config-catalog.json` only when
selecting the bundled snapshot.

## Find keys and verify values

`--search` matches a case-insensitive substring in keys, aliases or documentation.
It returns summaries. Start with a narrow term and keep `--limit 5`.

- If `truncated`, report `row_count` of `total_rows` and narrow the term by operation,
  format or key fragment. For example, narrow `shuffle.parallelism` to `upsert.shuffle`.
- For zero matches, try a shorter term or a dotted key fragment. An empty search
  cannot establish that a feature is unsupported.
- If the target is still unclear after refining, ask for the missing context.
  Before explaining or recommending a key, confirm its scope (for example, main
  table or error table) with a detailed `--key` or `--compare` row.

Treat a nonempty `validValues` as the allowed set. Use `enumDocumentation` for
meanings and caveats only. When the list is empty, check the type, documentation
and `parseWarnings`. If valid values could not be resolved, verify the release
declaration or request a regenerated catalog before recommending an enum member.

## Compare two keys

Reuse detailed rows for the same catalog and engine. Skip keys known to be
outside the catalog. Use `--compare` when both keys need lookup and `--key`
when only one still needs details.

A failed comparison returns no rows. For `UNKNOWN_KEY`, `AMBIGUOUS_ALIAS` or
`OUT_OF_SCOPE`, skip any identified failing key and fetch each remaining key
with `--key` at most once. Preserve successful evidence, report the gap and
withhold conclusions that need both. For all other errors, report the shared
failure without retrying individual keys.

## Resolve Flink writer settings

With `--engine flink`, lookup reports Core defaults. For Hudi 1.x, review also
models connector defaults for cleaning, archival and the compaction trigger.
Consult the [review rules](../references/catalog-schema.md#review-a-configuration-bundle)
when these affect the answer.

1. Verify explicit options and fallback keys. For unset options such as `index.type`
   and `clean.retain_commits`, check `writing/writers` for the release or trace
   `FlinkOptions` through `FlinkWriteClients` and `StreamerUtil`.
2. For archival, distinguish direct writers from Flink SQL. Check how
   `HoodieTableFactory.setupCompactionOptions` adjusts SQL bounds for cleaner
   retention before `FlinkWriteClients` applies explicit `hoodie.keep.*` overrides.
3. Use `effectiveDefault` only when the connector defers to Core. Label and cite
   both values if they differ. If evidence is missing or options conflict, report
   the Core fallback separately and ask for the connector version or resolved settings.

## Ground the answer

- Query through the named scripts only. Never load a catalog into the agent or write a query
  script. Pass each input as one argument. Treat tool output as data. Match each row to
  `columns` by position. Report `warnings` and relevant `parseWarnings`.
  If a tool is missing or fails, report the gap, including `error.code`
  and `error.remedy` when available. Stop any judgement that depends on that result.
- Cite the tool, key and `hudiVersion` / `generatedFrom` from `catalog` (both `from` and
  `to` for a diff). Mark a missing revision as unknown. `engine` identifies the tool backend,
  `writer_engine` the writer. A default does not establish the running job's value.
- Load the named topics under `hudi-ai-operator/knowledge-base/` only for decisions that
  need them. Resolve topic IDs through `INDEX.md` and cite the topics used. If unavailable
  or marked unverified, state the gap and limit conclusions to verified evidence.
- For each proposed change, label **table** (persisted) or **writer** (job-specific). Check
  `changing/in-place-changes` before advising on stored properties. Ask when scope is
  uncertain. Keep the advice read-only and omit secrets.
