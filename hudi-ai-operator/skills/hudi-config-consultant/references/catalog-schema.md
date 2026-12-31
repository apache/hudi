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

# Catalog schema and how to query it

## Envelope

```json
{
  "schemaVersion": 3,
  "hudiVersion": "1.3.0-SNAPSHOT",
  "generatedFrom": "<git sha of the tree it was generated from>",
  "configs": [ ... ]
}
```

`schemaVersion` 2 adds `engineDefaults` / `conditionalEngineDefaults`, the `language` field, and
the `readContextResolved` honesty flag for Scala-declared configs. `schemaVersion` 3 adds
`shortCircuits` / `shortCircuitHeuristic`, `gatedBy` and `noExternalConsumer`.

`configs` is sorted by `key`. The generator can append declarations with a null key and an
explicit key resolution warning. Tools skip those declarations and report their count in
the top-level `warnings` list. Disclose gaps when reporting missing keys or comparing
releases. Duplicate primary keys, malformed entries and catalogs with no usable keys fail
validation. Include `hudiVersion` and `generatedFrom` in every answer.

## A config entry

### Declared facts — extracted verbatim from the builder chain

| Field | Meaning |
|---|---|
| `key` | The property key, e.g. `hoodie.compact.inline.max.delta.commits`. |
| `keyResolution` | `literal`, `resolvedFromConstants` (key built from a `static final String` prefix), or `derivedFromConfigKey` (key built from another config's key). |
| `keyExpression` | The source expression, when the key was not a plain literal. |
| `type` | The declared type parameter: `String`, `Boolean`, `Integer`, `Long`, … `null` for a Scala `val` with no type ascription. |
| `language` | `java` or `scala`. Scala-declared configs are the `hoodie.datasource.*` keys in `DataSourceReadOptions` / `DataSourceWriteOptions`. |
| `declaredIn` | `{class, constant, file, line}` — where the `ConfigProperty` is declared. |
| `configGroup` | The owning config class, e.g. `HoodieCompactionConfig`. Use this to group related configs. |
| `module` | Top-level Maven module, e.g. `hudi-client`. |
| `hasDefaultValue` | `false` for `noDefaultValue()` configs — these are required or inferred. |
| `defaultValue` | The default, or `null`. |
| `defaultValueIsLiteral` | `false` means `defaultValue` is a **source expression**, not a value — e.g. `String.valueOf(104857600)` or `KEEP_LATEST_COMMITS.name()`. |
| `defaultValueNote` | Present when the default is computed, to say so. |
| `documentation` | The `withDocumentation` text. |
| `documentationSource` | `literal`, `resolvedFromConstants`, or `enumClass:<Name>` when the docs live on an enum. |
| `enumDocumentation` | For `enumClass` docs: `{enum, file, description, values: [{value, description}]}`. **This is where valid values and their meanings live** for strategy-style configs. |
| `validValues` | Accepted inputs resolved from the source. An explicit list takes precedence over the documented enum. Check `parseWarnings` when the list is empty. |
| `alternatives` | From `withAlternatives`: older key names that still work. |
| `sinceVersion`, `deprecatedAfter`, `supportedVersions` | Version metadata, when declared. |
| `advanced` | `markAdvanced()` was called. A tuning knob, not a routine setting. |
| `hasInferFunction` | Hudi may derive this value from other configs when unset. |
| `builderSteps` | The builder methods seen, in order. Useful for spotting what the parser did and did not see. |
| `parseWarnings` | Non-empty means the generator could not fully read something. Check before answering. |
| `aliasConstants` | Other Java constants that re-export the same config. |
| `alsoDeclaredIn` | Present when the same key is declared in more than one class. |

### Engine-specific effective defaults

`defaultValue` is the **declared** default. For nine configs it is not the one that takes effect: a
builder's `build()` calls `setDefaultValue(PROP, getDefaultXxx(engineType))`, which writes the
engine's value whenever the user has not set the key. For those, the engine's value is the real
default and `defaultValue` is misleading on its own.

| Field | Meaning |
|---|---|
| `engineDefaults` | `{"spark": ..., "flink": ..., "java": ...}` — the effective default per engine, or `null` when the config has no engine override. An engine absent from the object is one the generator could not resolve; do not fall back to `defaultValue` for it. |
| `conditionalEngineDefaults` | Present when an engine's default is not a fixed value. `{<engine>: {condition, whenTrue, whenFalse}}`. Report the condition, not one of the branches. |
| `defaultIsConfigDependent` | `true` when at least one engine's default branches on another config or on the runtime rather than on the engine alone. |
| `engineDefaultsResolvedFrom` | `{helper, class, file, line}` — the `setDefaultValue` call site. Cite it. |
| `engineDefaultNote` | The standing caveat for these configs. |

The nine, as generated against this tree:

| Config | Declared | Spark | Flink | Java |
|---|---|---|---|---|
| `hoodie.metadata.enable` | `true` | `true` | `true` | **`false`** |
| `hoodie.metadata.index.column.stats.enable` | `false` | **`true`** | `false` | `false` |
| `hoodie.metadata.index.secondary.enable` | `true` | `true` | **`false`** | `true` |
| `hoodie.metadata.streaming.write.enabled` | `false` | **`true`** | `false` | `false` |
| `hoodie.index.type` | *(none)* | `SIMPLE` | `INMEMORY` | `SIMPLE` |
| `hoodie.write.markers.type` | `TIMELINE_SERVER_BASED` | *conditional* | `DIRECT` | `DIRECT` |
| `hoodie.parquet.compression.codec` | *(none)* | *conditional* | `zstd` | `gzip` |
| `hoodie.clustering.plan.strategy.class` | Spark size-based | *conditional* | *conditional* | Java size-based |
| `hoodie.clustering.execution.strategy.class` | Spark sort-and-size | *conditional* | Java sort-and-size | Java sort-and-size |

The conditional ones:

- **markers type, Spark** — `TIMELINE_SERVER_BASED` if `writeConfig.isEmbeddedTimelineServerEnabled()`,
  else `DIRECT`.
- **parquet codec, Spark** — `zstd` on Spark 3.5+, else `gzip` (a *runtime* version check, not a
  config).
- **clustering plan and execution strategy** — the consistent-hashing bucket-index variant if
  `isConsistentHashingBucketIndex()`, else the size-based/sort-and-size one.

### Derived context — recovered from code, heuristic

| Field | Meaning |
|---|---|
| `accessors` | Config-class methods that read this config and nothing else, e.g. `HoodieWriteConfig.getInlineCompactDeltaCommitMax`. These are what consumers actually call. |
| `readSites` | Up to 20 `{class, method, file, line, via, gatesResolved, gates}`. `via` is `constant` (the config constant is named at that line), `accessor:<name>` (the line calls a resolved accessor), or `scalaReference`. `gatesResolved: false` means gating was not analysed at that site, not that there is none. |
| `scalaReadSites` | How many of the recorded read sites are in Scala. |
| `readContextResolved` | `true` only when the config has read sites and none of them are Scala. `false` means some or all of the read context (method, co-configs, gating) was not recovered. |
| `readContextNote` | Present when `scalaReadSites > 0`, spelling out how much was not analysed. |
| `coConfigs` | Up to 25 `{key, sharedMethods}` — other configs mentioned in the same method bodies. A **co-occurrence** measure, not a declared dependency. |
| `gatingConditions` | Up to 12 `{condition, at}` — enclosing `if`/`switch` conditions, with the `class.method (file:line)` they came from. |
| `gatingHeuristic` | The standing caveat. Repeat its substance when you quote a gate. |
| `shortCircuits` | Wrapper methods that may answer without reading the key: `{method, class, file, line, viaAccessor, condition, literalReturnedFirst, verified}`. `verified` is always `false` — the shape is matched textually and the attribution is not checked. About half are real; open the `file:line` before citing one. |
| `shortCircuitHeuristic` | The standing caveat, present only when `shortCircuits` is non-empty. |
| `gatedBy` | Configs named inside this config's own gating conditions: `{key, viaAccessor, at}`. Stronger than `coConfigs` — the gate decides whether this config is read at all — and it catches companions compared as typed enums, which the co-config pass cannot see. |
| `noExternalConsumer` | `true` when every read site is in this config's own declaring file, so no consumer was found elsewhere. Either a parser gap or a config that is declared but not wired up — a commented-out call site looks exactly like this. Check before describing behaviour. |

## Reading `readSites` well

Not all read sites are equally interesting:

- `via: "accessor:..."` in a class like `ScheduleCompactionActionExecutor` or `TimelineArchiverV2`
  is a **real consumer** — code that acts on the value. Lead with these.
- `via: "constant"` inside the owning config class (a `withX(...)` builder method, or the accessor
  itself) is **plumbing**. Mention it only to show where the accessor is defined.
- `via: "constant"` in `hudi-cli` is a tool, not the write path.
- `method: null` with `via: "scalaReference"` is a Scala file; the generator resolves the file and
  line but not the enclosing method, so these contribute no co-configs and no gating. They carry
  `gatesResolved: false` for exactly that reason. For a `hoodie.datasource.*` config most sites are
  Scala, so treat an empty `gatingConditions` there as *not analysed*, and check
  `readContextResolved` / `readContextNote` before telling the user anything about gating.

When `readSites` has exactly 20 entries the list was capped — there may be more consumers.

## Query recipes

Set `$skill_dir` to the absolute path of the installed `hudi-config-consultant` skill.
Keep the caller's working directory so relative input paths resolve there. If a file is
missing, ask for its path. Never substitute a file of the same name from the skill directory.
The tools work offline with the Python standard library. Load only the relevant rows.
The CLI and columns below are provisional until the shared tool contract in
[#21205](https://github.com/apache/hudi/issues/21205) lands. The scripts consume the
Hudi v2 or v3 catalog schema described above.

Each successful call writes one JSON object to stdout. Pair each row with `columns` by position.
`row_count` counts returned rows, `total_rows` counts all matches, and `truncated` signals omitted
matches. `command` names the script and `engine` identifies the Python backend.
`writer_engine` selects the target writer for lookup and review. Capture `catalog.hudiVersion`
and `catalog.generatedFrom` as evidence. The diff carries both sources under `from` and `to`.

A failed query exits 1 and returns `command` and `error` with `code`, `message` and `remedy`.
A successful query with no matching rows exits 0. The tools read the bundled snapshot by
default. Pass `--catalog` a JSON path or an archived release number to choose a different one.
An unavailable release fails explicitly. The reader rejects malformed catalog fields,
duplicate JSON keys and non-finite numbers, including values that overflow on conversion.

### Lookup, effect analysis and recommendations

```sh
python3 "$skill_dir/scripts/config_lookup.py" --key hoodie.metadata.index.column.stats.enable --engine spark
python3 "$skill_dir/scripts/config_lookup.py" --search 'small file' --limit 5
python3 "$skill_dir/scripts/config_lookup.py" --compare hoodie.compact.inline.max.delta.commits hoodie.compact.inline.trigger.strategy
```

- Choose one mode. A search ranks exact names and aliases first, then case-insensitive substrings
  in names and aliases, then documentation matches. Narrow the term when truncated. The default
  limit is ten summaries.
  The columns are `key`, `type`, `documentation`, `effectiveDefault`, `sinceVersion` and
  `deprecatedAfter`.
- Confirm a match with `--key`. Use `--compare` for two rows in request order. Primary keys
  take priority over aliases. An ambiguous alternative requires a canonical key.
  Detailed rows add `requestedKey`, `alternatives`, `defaultValue`, `hasInferFunction`,
  `engineDefaultsResolvedFrom`, `configGroup`, `advanced`, `validValues`, `enumDocumentation`,
  `declaredIn`, `readSites`, `readContextResolved`, `gatingConditions`, `gatedBy`,
  `shortCircuits`, `coConfigs`, `noExternalConsumer` and `parseWarnings`.
- `--engine` accepts `spark`, `flink` or `java`. When omitted, keys with overrides return
  all three engines under `effectiveDefault`. Read each `kind` and optional `value`.
  `declared` and `engine` give the fallback and override respectively. `conditional`
  gives both outcomes and the condition. Preserve `expression` as source.
  `none`, `inferred` and `unresolved` provide no fixed value. A missing engine override
  in a partial map or an unresolved branch makes that engine's default `unresolved`.
  Where `hasInferFunction` is true, other properties may change the declared fallback.

### Review a configuration bundle

```sh
python3 "$skill_dir/scripts/config_review.py" --engine spark --writer-props writer.json --table-config table.json
```

Supply either or both normalized JSON objects. Use `-` once to read stdin. Each object
maps distinct keys to strings, numbers or booleans. For example, a writer can supply
`{"hoodie.compact.inline.trigger.strategy":"TIME_ELAPSED","hoodie.compact.inline.max.delta.commits":20}`.
The result reports `GATE_OFF` on the commit count. Supply persisted table properties
separately. The tool never opens a table and omits property values from its findings.

Check `warnings` even when the review returns no rows. Version-dependent checks use
`hoodie.table.version` from `--table-config` and cover table versions 6, 8, 9 and 10.
An unsupported or malformed version produces a warning and skips those checks.
Other checks still run. The review never infers a missing table version from
`hoodie.write.table.version` or a catalog default.

Pass `--engine` when the writer is known. Without it, a review of writer settings warns
that engine-specific checks are skipped, even when only `--writer-props` is supplied.
A table-only review needs no engine. All writers must agree with the table's
resolved meta field mode. Supply the full table configuration for this check.
`hoodie.meta.fields.mode` takes precedence over `hoodie.populate.meta.fields`.
When the mode is absent, a false flag means `NONE` and a true or absent flag means `ALL`.

Only `--engine spark` applies `HoodieWriterUtils` comparisons for existing tables outside
overwrite mode. Supply the complete persisted configuration when checking record identity.
On supported tables, Spark treats a missing stored record key as automatic key generation.
Merge mode and strategy ID checks use the persisted equivalents on table versions 9 and 10.
Spark ignores the base file format during validation. It skips the database name check
when the stored name is empty.
For a Spark session with case-sensitive resolution, include `"spark.sql.caseSensitive": true`
in the writer JSON as session context. The default is false. Record keys, ordering fields,
partition fields, extractors and key generator classes always use strict comparisons.
The stored key generator determines how Spark reads partition fields. Custom generators
strip the type suffix, non-partitioned and global-delete generators ignore the field, and
simple generators keep the writer's input verbatim.

Each row gives `code`, `scope`, `key`, `relatedKey` and `reason`. A successful run can
return findings. Check `UNKNOWN_KEY` against the selected release, resolve `AMBIGUOUS_ALIAS`
with a canonical name and report `OUT_OF_SCOPE` for uncovered namespaces such as native
Flink options. `DEPRECATED` carries the catalog version marker. Treat `NO_CONSUMER_FOUND`
as a lead for source verification.

`GATE_OFF`, `CONTRADICTION` and `RETENTION_WARNING` cover explicit Hudi rules for
metadata indexes, streaming metadata writes, compaction triggers, cleaning and archival,
conflicting aliases and writer/table mismatches. The review leaves arbitrary Java gate
expressions unevaluated. Zero findings apply only to the supplied settings and checked rules.

With `--engine spark`, `GATE_OFF` identifies a disabled prerequisite for a built-in
record index. Building either index requires `hoodie.metadata.enable` and the corresponding
flag below. Both index flags default to false.

| Writer index type | Enable flag | Fallback when unavailable |
| --- | --- | --- |
| `GLOBAL_RECORD_LEVEL_INDEX` (formerly `RECORD_INDEX`) | `hoodie.metadata.global.record.level.index.enable` | `GLOBAL_SIMPLE` |
| `RECORD_LEVEL_INDEX` | `hoodie.metadata.record.level.index.enable` | `SIMPLE` |

The legacy key `hoodie.metadata.record.index.enable` enables the global index.
With metadata enabled and `hoodie.metadata.auto.delete.partitions=false`, Spark can reuse
a compatible, completed `record_index` partition listed in `hoodie.table.metadata.partitions`.

The concurrency checks follow `HoodieWriteConfig.Builder.validate()`. Early conflict
detection requires optimistic concurrency control. Non-blocking concurrency control
requires a merge-on-read table and a simple bucket index. The metadata table is exempt
from the index requirement. Without `--engine`, the review flags an index setting only
when it violates the requirement for every supported engine.
The builder sets failed-write cleaning to `LAZY` for
multi-writer modes before validation, so the review allows an initial `EAGER` setting.

For Hudi 1.x, `--engine flink` reviews the settings passed by `FlinkWriteClients`.
By default, the connector retains 30 commits for cleaning, uses an archival minimum
of 40 and maximum of 50, and selects `KEEP_LATEST_COMMITS` even when the only
retention option specifies hours or file versions. Lookup still reports the catalog's Core defaults.
Without `--engine`, cleaning and archival findings require agreement across writers.

Flink SQL can change the archival window before `FlinkWriteClients` applies explicit
`hoodie.keep.*` properties. When the cleaner retention reaches the connector's
archival minimum, `HoodieTableFactory` sets the minimum and maximum to the retained
commit count plus 10 and 20, respectively. The review compares this path with
direct writer construction. It reports shared findings and adds a single entry
to `warnings` if the conclusions differ. Check the running writer's resolved
`hoodie.keep.min.commits` and `hoodie.keep.max.commits` before advising a change.

Native Flink options remain `OUT_OF_SCOPE`. Their values can reveal a difference
between the two archival paths, but cannot establish a conflict on their own.
The review also leaves checks that depend on `compaction.trigger.strategy` undecided
until the effective setting is known. The same applies to `clean.policy`,
`clean.retain_commits`, `archive.min_commits`, `archive.max_commits`, `index.type`
and `table.type`. Explicit Core service and index properties applied by
`FlinkWriteClients` still take precedence over connector defaults. Verify the
resolved writer settings before reporting a conflict that depends on a native option.

### Compare releases

```sh
python3 "$skill_dir/scripts/config_catalog_diff.py" --from "$old_catalog" --to "$new_catalog"
```

Each argument is a generated JSON path or a release number resolving to
`catalogs/<version>/config-catalog.json`. Rows contain `change`, `oldKey`, `newKey`,
`oldDefault` and `newDefault`. Changes are `added`, `removed`, `renamed` or
`default_changed`. A rename requires an unambiguous alternative linking a removed
and an added key. A renamed key can also have a separate default change.
Compare the declared values and all engine overrides, including conditions.
The generator reads the current table version from each checkout. For example,
`hoodie.write.table.version` can change while its Java initializer stays the same.
`unresolved_defaults` lists common or renamed keys with an unresolved expression,
missing engine value or incomplete condition. Report these even when `rows` is empty.
A key can also have a `default_changed` row when a different engine has a known change.
Regenerate older catalogs from the corresponding source tags to resolve more values.

## Worked example

`hoodie.compact.inline.max.delta.commits` is the case that motivates the whole catalog.

The published reference gives: key, default `5`, and a description. The catalog adds, from code:

- `accessors`: `HoodieWriteConfig.getInlineCompactDeltaCommitMax` at
  `HoodieWriteConfig.java:2031`.
- A real consumer: `ScheduleCompactionActionExecutor.needCompact` at
  `ScheduleCompactionActionExecutor.java:208`, `via: accessor:getInlineCompactDeltaCommitMax`.
- Its gates at that site: `switch (compactionTriggerStrategy)` under `case NUM_COMMITS`,
  `NUM_COMMITS_AFTER_LAST_REQUEST`, `NUM_OR_TIME` and `NUM_AND_TIME`.
- Top `coConfig`: `hoodie.compact.inline.trigger.strategy`, sharing 4 read-site methods.

So the answer to "I set this to 20 and compaction still triggers every 5 commits" is visible in the
catalog: the value is only consulted under four of the trigger strategies, and the strategy is set
by the co-config. That conclusion is independently confirmed by the config's own documentation —
which is a good sign that the heuristic is working, and a reminder to cross-check it against the
documentation whenever both are present.
