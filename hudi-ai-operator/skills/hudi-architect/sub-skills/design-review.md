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

# design-review

Use to judge a finished design against the stated requirements, before a table is created. Follow
the [shared rules](README.md). Load `designing/by-workload`, and the topic for each finding.

## Get the inputs

Needs `requirements.json` and `design.json`. If the user brings a design in another form, put its
settings in `bundle`, and collect the missing facts with
[requirements-intake](requirements-intake.md). Never take a requirement from the design itself. A
design with daily partitions does not prove that readers filter by day.

List what is missing first. A check without its input is **not checked**, never passed.

## Check the settings

Save the `writer` and `tuning` groups as one flat JSON object in a file, and the `table` group in a
second file. `$writer` and `$table` are the paths of these files. Leave out `--table-config` if that group is empty.

```sh
python3 "$config_dir/scripts/config_review.py" --engine spark --writer-props "$writer" --table-config "$table"
```

| Code | Meaning for a design |
| --- | --- |
| `UNKNOWN_KEY` | Misspelled, or not in the catalog's release. Must fix or explain |
| `CONTRADICTION` | Two settings disagree. Must fix |
| `GATE_OFF` | The setting does nothing without another one. Must fix, except for a record-level index, where the writer falls back to a slower one. Should fix |
| `RETENTION_WARNING` | No change needed. Archival keeps more commits by itself. Mention it |
| `DEPRECATED` | Should fix |
| Any other code | Report it with its reason |

**No rows does not mean that the settings are right.** The tool does not check that values are
valid, that a lock provider is present or that something runs compaction. Do the checks below too.

## Check the design against the requirements

### Must fix

These lose or duplicate data, or stop the job:

| Check | What must hold |
| --- | --- |
| More than one process writes | Needs `hoodie.write.concurrency.mode` other than `SINGLE_WRITER` and a lock provider that works across jobs, in **every** job |
| Records are updated | Needs a record key, `upsert` as the operation, and an ordering field that can tell two versions apart. `COMMIT_TIME_ORDERING` needs no field if the source guarantees order |
| Partitions come from a timestamp | The key generator class is set. Setting only `hoodie.datasource.write.keygenerator.type` has no effect in Spark |
| Several streaming jobs write | Each Structured Streaming job has its own checkpoint identifier. See [concurrency-design](concurrency-design.md#keep-streaming-positions-apart) |
| The partition value of a record can change | Needs a global index. Any other leaves two copies |
| Merge-on-read is chosen | Something must run compaction |
| Hudi Streamer writes | The table type, operation, ordering field and merge mode are given as flags. It ignores these properties, so an append-only design would run as `upsert` |
| Records are deleted | The design says how a delete reaches Hudi. Otherwise deleted records stay |
| Retention | Covers `retentionHours`, the longest query and the slowest incremental reader. To turn commits into hours, add up the commits of **all** writers |
| Every value | Is valid for its setting. Sizes are plain numbers. Look up any you are unsure of |

### Should fix

These work but miss a requirement or cost more than needed:

| Check | What must hold |
| --- | --- |
| Freshness | The commit interval fits `freshnessSeconds`. For a reader of base files only, such as Trino or BigQuery on merge-on-read, add the time between compactions |
| Failed writes | With several writers `hoodie.clean.failed.writes.policy` is `LAZY`. Hudi 1.2.0 changes `EAGER` to `LAZY` itself, so the design should say what really happens |
| Partitions | The column matches a filter in `queryPatterns`, and the count and size pass the limits in [partition-design](partition-design.md) |
| Table type | Fits the update pattern. Append-only data does not need merge-on-read |
| Readers | Each engine in `engines` can read the table type and find the table in its catalog |
| Record-level index | Its type **and** the matching enable setting are both present. Otherwise the writer falls back to a slower index. The global form is sized for the records expected in two to three years, the partitioned form for one large partition. There is a regular `index-check` |
| Complete rows | Every job, also one for corrections, writes whole rows. The merge modes keep one version of a row and do not combine columns |
| Duplicates | If two jobs can insert the same new key, the design says how that is prevented |
| Each setting | Has a reason, or is left out because the default fits |
| Choices fixed at creation | Are listed in `durability` and confirmed by the user, or marked as assumed if the user wanted no questions |

Each finding quotes the requirement and the choice that conflict. Do not report a preference as a
finding. If two designs would both work, say so and leave the choice alone.

## Render the record

When nothing is left to fix, or the user accepts what remains:

```sh
python3 "$architect_dir/scripts/design_render.py" --requirements "$requirements" --design "$design"
```

Give the user `decisionRecord`. The tool checks the form of the two files, not the design. If it
returns an `error`, fix the named file and do not write the record by hand.

## Return

Start with one verdict:

| Verdict | When |
| --- | --- |
| **Ready** | Every check was made and nothing must be fixed |
| **Ready if the assumptions hold** | Nothing must be fixed, but a must-fix check rests on an assumption. Name it |
| **Needs changes** | At least one finding must be fixed |
| **Cannot judge yet** | Nothing must be fixed so far, but a must-fix check lacks its input |

Then list the findings, must-fix first. Give the requirement, the conflicting choice, the fix and
the sub-skill that owns it. End with the checks that were not made and why.

Do not change `design.json` during the review. Propose each fix, and after the user agrees, rerun
the sub-skill that owns the choice and review again. Add a finding the user accepts to `risks`.
