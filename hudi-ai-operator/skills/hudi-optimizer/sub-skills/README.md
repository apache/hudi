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

# Tuning sub-skills

Use these from any command. Load only the one the question needs.

| Question | Sub-skill |
| --- | --- |
| Which table type, file size and clustering? | [layout-tuning](layout-tuning.md) |
| Which index should the writer use? | [index-selection](index-selection.md) |
| How should compaction, cleaning and clustering run? | [table-service-tuning](table-service-tuning.md) |

## Scope

These cover **new Hudi tables written with Spark**, where the choice rests on stated requirements.
`design` runs them in the order above, after the key and the partitioning are chosen.

- **Existing table** — a change needs measured evidence. Follow the [optimizer flow](../SKILL.md).
- **Flink** — use the Flink route in the `hudi-architect` skill.
- **Iceberg** — not covered yet. Say so. Never apply the Hudi rules or limits to an Iceberg table.

## Inputs

Reuse the confirmed facts from `requirements.json` and the choices in `design.json` when a design is
under way. Otherwise ask for the facts a sub-skill names. Do not ask for one that cannot change the
answer.

## Run the tools

Set `$optimizer_dir` and `$config_dir` to the absolute paths of the installed `hudi-optimizer` and
`hudi-config-consultant` skills. Keep the caller's working directory and pass each input as one
argument. Match each value in a row to `columns` by position and report `notes` and `warnings`.

If a tool is missing or returns an `error`, give its `code` and `remedy` and leave the decision that
depends on it open. Do not estimate a result the tool did not return.

Check any setting you are unsure of. Compare `hudiVersion` in the result with the user's release:

```sh
python3 "$config_dir/scripts/config_lookup.py" --engine spark --key "$key"
```

## Decide

- Leave a setting out when the default already fits. Every added setting needs a reason.
- Say whether each statement is confirmed, assumed or an accepted default.
- Sizes and counts marked "about" are rules of thumb. Say so when the design is close to one.
- If the architect decision tables or a knowledge base topic differ from a sub-skill, follow the sub-skill.
- Load the named knowledge base topics under `hudi-ai-operator/knowledge-base/` when needed, and
  cite them. If a topic is unavailable, say so.
- These instructions only advise. They never change a table or run a table service.

## Return

Add the choice with its reason to `decisions` in `design.json`, the rejected option to `alternatives`
and any settings to the `writer` group. Without a design under way, give the same content as a short answer.
