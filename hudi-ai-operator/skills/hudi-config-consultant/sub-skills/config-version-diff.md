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

# config-version-diff

Use the [shared inputs and evidence rules](README.md) for an upgrade, downgrade or
comparison between releases. Ask for both releases or generated catalog paths and the
direction. A table version alone cannot select a catalog. For Iceberg offer to compare
the two releases' property references with `iceberg/write-properties`.

## Resolve a requested key

Skip this step for a whole-release comparison. Resolve the user's spelling in
each catalog (`$before`, then `$after`). For a specific writer, pass its engine to
both lookups. Use `--engine flink` for native Flink options. For a cross-engine
or engine-neutral lookup omit `--engine "$engine"` to get all available defaults
in one call per catalog.

```sh
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --key "$key"
```

For two keys use [the paired lookup](config-lookup.md#query) in each catalog.
Keep each side's `requestedKey`, canonical `key`, `alternatives` and `effectiveDefault`.

- For `OUT_OF_SCOPE`, report the coverage gap. For native Flink options, compare the
  two releases' `FlinkOptions` definitions when available. Otherwise ask for those
  definitions. Skip the catalog comparison for that key. Do not infer a rename
  or removal from missing catalog coverage.
- For `AMBIGUOUS_ALIAS`, ask which key the user means. If only one side returns
  `UNKNOWN_KEY`, try the other side's canonical name there once if it differs from
  the requested spelling. If both return `UNKNOWN_KEY`, ask for the intended key.

## Compare in the requested direction

```sh
python3 "$skill_dir/scripts/config_catalog_diff.py" --from "$before" --to "$after"
```

Run the diff once per release pair. It covers all engines and accepts no `--engine`
flag. Check `from` and `to` for the requested versions and source revisions. Ask
for any missing catalog. Load `changing/table-versions` to distinguish table layout
changes from release changes, and `writing/writers` for engine-specific behavior.

- For a named setting, match `oldKey` to the resolved source key or `newKey` to the
  resolved target key. Skip sides without a resolved name. Keep each matching row
  once. Report whether the spelling resolves on each side, even for an unchanged key.
- Group rows by `change`. Use `oldKey` and `newKey` for `added`, `removed` and
  `renamed`. Only report a rename when the tool linked the names. A rename can
  also have a `default_changed` row. Preserve both facts.

## Interpret defaults per engine

Compare `oldDefault.declared` and `newDefault.declared` separately from their
`effective` values. Use an `effective` object with a `kind` for all engines.
Otherwise select the same engine on each side. Preserve conditions. If a declared
default becomes an identical engine override, only the source has changed.

Check `unresolved_defaults` by target key even when `rows` is empty. A key can
also have a confirmed `default_changed` row. Report each known change and mark
only the uncertain fallback or engine as unresolved. A `kind` of `expression` or
`unresolved` cannot establish a value. For a named key without a diff row, use
the two `effectiveDefault` results to check the requested engine. If the scope of
uncertainty is unclear, say so without assuming a change or equality.

## Return

Give both catalog identities, direction, warnings and relevant changes. Separate
the requested engine's results from changes elsewhere. Ask for the writer and
overrides before claiming an effect on a job. A catalog diff alone cannot
establish upgrade compatibility.
