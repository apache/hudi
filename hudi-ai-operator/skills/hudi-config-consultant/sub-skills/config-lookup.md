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

# config-lookup

Use the [shared inputs and evidence rules](README.md) for an exact key, a keyword search
or a comparison of two keys. Ask which setting the user means if none is given. For a
writer-specific default get the engine. For Iceberg consult `iceberg/write-properties`
and offer the matching release's property reference if the catalog is unavailable.

## Query

Choose the matching call. For two keys follow [the comparison rules](README.md#compare-two-keys).
For an engine-neutral question omit `--engine "$engine"` and preserve any per-engine results.

```sh
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --key "$key"
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --compare "$first" "$second"
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --search "$term" --limit 5
```

Follow the [search and allowed value rules](README.md#find-keys-and-verify-values).
For an ambiguous alias ask which canonical key is intended.
`UNKNOWN_KEY` means absent from this catalog. `OUT_OF_SCOPE` for a
native Flink option such as `write.tasks` means the catalog lacks coverage. Consult the
matching version's `FlinkOptions` reference. Never infer a `hoodie.*` equivalent.

## Interpret and return

1. Give `requestedKey` and the canonical `key` if different, purpose, type, `validValues`,
   `sinceVersion` and any `deprecatedAfter`. Mark absent metadata as unrecorded.
2. Read `effectiveDefault` as the Core default. Even when its `kind` is `engine`, check
   the [Flink writer setting](README.md#resolve-flink-writer-settings) for Flink connector
   jobs. For `conditional`, give the condition and both outcomes. Ask for the deciding fact
   if needed. Preserve source expressions and distinguish inferred, absent and unresolved defaults.
   Check `hasInferFunction` for inference and `enumDocumentation` for runtime exceptions
   before describing the behavior of a particular job.
3. Cite `declaredIn` and the override site when available. Load `writing/writers` for
   engine differences or `indexes/metadata-table` for metadata index prerequisites.
   For comparisons give the same fields for each key in request order.
