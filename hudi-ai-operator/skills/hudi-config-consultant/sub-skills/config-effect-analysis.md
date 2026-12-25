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

# config-effect-analysis

Use the [shared inputs and evidence rules](README.md) when a setting appears to have no
effect. Get the exact key, supplied value, writer engine, expected effect and observation.
Ask for the relevant writer overrides and table state if missing. For Iceberg offer to
compare the stored property with session overrides using `iceberg/write-properties`.

## Trace one setting

Look up the setting and its controlling key in that order using the
[comparison rules](README.md#compare-two-keys). If the first lookup reveals
the controlling key, fetch only that key next.

```sh
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --compare "$first" "$second"
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --key "$key"
```

1. Match `requestedKey` to `key`. Check whether the job used this option, an alias or an
   engine-specific setting. Compare the supplied value with the writer's default.
2. Find the consumer on this path in `readSites`. Inspect `gatingConditions`, `gatedBy`
   and `shortCircuits` as leads. Confirm the condition in `documentation`, a matching
   source site or a verified topic. Missing sites, `noExternalConsumer` and unresolved
   read context cannot prove a setting is unused.
3. For a controlling key, check both declarations and ask for the actual controlling
   value if unknown. A default alone cannot explain a particular run.

Load `table-services/compaction` for trigger rules, `indexes/metadata-table` for index
dependencies or `writing/writers` for an engine override, only as applicable.

## Return

Give the setting and scope, its read site, the controlling condition and observed value,
then the conclusion and one check that could disprove it. Separate a confirmed inactive
setting from a possible explanation. For example, a time-only trigger excludes a commit
count threshold. A time **or** count trigger can fire early while the count still matters.
