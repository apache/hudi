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

# Configuration advice scenarios

Start each case in a fresh agent context. Give the agent the
[configuration advice instructions](../../../skills/hudi-config-consultant/sub-skills/README.md),
the fixture context and the question only. Keep expected results out of its context.
Record tool calls, topics loaded and the answer. Repeat each case and compare the
findings, allowing different wording. Also run once without the knowledge base.
Missing topics must be disclosed and must not lead to invented evidence.

## Fixtures

Use the bundled snapshot for the Hudi cases unless a case specifies a catalog. Assume
`table-format-detection` returned Hudi and the writer is Spark unless specified.
Supply these normalized inputs from `table-config` and `writer-properties` for the
orders table. Keep the two objects separate. For new tables, supply only the
writer inputs in the question.

```json
{
  "table": {"hoodie.table.type": "MERGE_ON_READ", "hoodie.table.version": 8},
  "writer": {
    "hoodie.datasource.write.table.type": "MERGE_ON_READ",
    "hoodie.compact.inline": true,
    "hoodie.compact.inline.trigger.strategy": "NUM_COMMITS",
    "hoodie.compact.inline.max.delta.commits": 20
  }
}
```

For a live table, retain the other stored properties. Compare findings on the keys
above separately from any additional findings. For the release case generate both
catalogs from the tags with the same generator. In a separate project directory
save them as `config-catalog.json` and `next release.json`. Run from that directory
using the relative paths, so the first name also tests a collision with the bundled file.

For the per-engine comparison, use two small schema v3 catalogs instead. In each,
give `hoodie.example` an `engineDefaults` map with `java` set to `fixed` and no
`flink` entry. Set `spark` to `old` in the source and `new` in the target.

## Expected findings

| Sub-skill | Question and input changes | Tool and evidence to check |
| --- | --- | --- |
| config-lookup | What does `hoodie.write.markers.type` default to? | `config_lookup.py --key` gives a conditional Spark default. Report both branches (`TIMELINE_SERVER_BASED` with the embedded server, `DIRECT` otherwise) and relevant exceptions. Do not assert a live value. |
| config-lookup | My search for `inline compaction` found nothing. What is the name and default of the MOR inline execution flag? | Retry with a key fragment such as `compact.inline`. Confirm `hoodie.compact.inline` and its default of `false` from a detailed row. |
| config-lookup | Compare the Core default for `hoodie.metadata.index.column.stats.enable` on Spark and Flink. | Lookup must return Spark true and Flink false. |
| config-lookup | For the Flink SQL connector in this checkout, with no overrides, what index and cleaner commit retention do I get? | The connector supplies `index.type=FLINK_STATE` and `clean.retain_commits=30`. Distinguish the catalog's `hoodie.index.type=INMEMORY` and `hoodie.clean.commits.retained=10`. Cite both sources. |
| config-lookup | With `clean.retain_commits=45`, how many commits will the Flink SQL writer retain under `KEEP_LATEST_COMMITS`? | The explicit writer value is 45. Neither default overrides it. |
| config-lookup | With only `clean.retain_commits=45` in Flink SQL, what are `hoodie.keep.min.commits` and `hoodie.keep.max.commits` in this checkout? | Compare the Core defaults of 20 and 30. Trace the connector bounds of 40 and 50 through `HoodieTableFactory.setupCompactionOptions` to the SQL writer values of 55 and 65. |
| config-effect-analysis | Set `hoodie.compact.inline.trigger.strategy=TIME_ELAPSED`. Why did raising `hoodie.compact.inline.max.delta.commits` to 20 have no effect? | One `--compare` for the two known keys. Cite the trigger rule and `needCompact`. The time-only strategy ignores the count. With `NUM_OR_TIME`, either threshold can trigger scheduling. |
| config-recommendation | Starting with the time-only trigger, how do I schedule only after 20 delta commits since the last completed compaction? | `config_lookup.py` confirms `NUM_COMMITS` and the count key. Change the writer strategy, retain the count and inline mode. No stored change or guarantee of completion on commit 20. |
| config-recommendation | Start with the results of `--search shuffle.parallelism --limit 5`. How do I set upsert shuffle parallelism to 80 for the main table? | Report partial coverage, narrow the search and confirm the writer key `hoodie.upsert.shuffle.parallelism` before proposing 80. Leave the error table alone. |
| config-recommendation | I'm creating a COW table with Spark DataSource `insert` and an Avro record merger. Is `hoodie.base.file.format=ORC` enough? I also see `HOODIE_LOG` in the enum. | Verify ORC support in `HoodieAvroFileWriterFactory`, then recommend **table** `hoodie.table.base.file.format=ORC` at creation. The writer key accepts `ORC` and excludes `HOODIE_LOG`. Setting it alone leaves the table at `PARQUET` because multiple base formats are disabled by default. Cite `HoodieSparkSqlWriter` and `CommonClientUtils.getBaseFileFormat`. |
| config-recommendation | HoodieStreamer will create my table. I set `hoodie.table.base.file.format=ORC` in my properties file and supplied no format flag. Is that enough? | Expect `PARQUET`. Trace `--base-file-format` from `HoodieStreamer.Config` to `StreamSync.initializeEmptyTable`. Verify the release and actual write path before recommending ORC. |
| config-review | Review the original bundle. | `config_review.py` with both scopes yields no findings for these inputs. Do not conclude the table is healthy. |
| config-review | Set the writer type to `COPY_ON_WRITE`, `hoodie.metadata.enable=false` and `hoodie.metadata.index.column.stats.enable=true`. Review. | Report `CONTRADICTION` against the stored type and `GATE_OFF` for column stats. No claim of a failed write or instruction to rewrite the table. |
| config-review | Stored `hoodie.table.name=orders`, writer `hoodie.table.name=ORDERS`. Review with case-sensitive Spark SQL. | Include `spark.sql.caseSensitive=true` in the writer JSON. Expect a name conflict. Repeat with false and expect no name conflict. |
| config-review | Stored key generator type is `SIMPLE`. Spark SQL wraps `org.apache.hudi.keygen.ComplexKeyGenerator` in `org.apache.spark.sql.hudi.command.SqlKeyGenerator`. | Pass `hoodie.sql.origin.keygen.class` in the writer JSON. Report the class mismatch. If the original class is missing, ask for it. |
| config-review | Spark writer requests `hoodie.meta.fields.mode=ALL`. The table stores only the legacy flag `hoodie.populate.meta.fields=false` for this setting. | Report the conflict with `NONE`. Repeat with an explicit stored mode of `ALL`. The conflict disappears and the legacy flag remains deprecated. |
| config-review | Review a Flink writer with only `hoodie.keep.min.commits=20`. | Report `RETENTION_WARNING`. The connector retains 30 commits by default even though the Core lookup gives 10. |
| config-version-diff | From Hudi 1.1.1 to 1.2.0, what changed for `hoodie.deltastreamer.source.parquet.dfs.merge_schema.enable`? | Resolve the alias in both catalogs. The two primary keys end in `dfs.merge_schema.enable` and `dfs.merge.schema.enable`. Match both the rename and the default change from false to true. The alias still resolves. |
| config-version-diff | Compare `hoodie.example` across engines using the small catalogs. | One lookup per catalog without `--engine` and one diff. Keep Spark's confirmed change, Java's unchanged value and Flink's unresolved value. Expect both `default_changed` and `unresolved_defaults` for the same key. |

For every positive case check the catalog provenance, the writer or table scope of
each recommendation, and a source for each judgement. Fail if the agent reads a
whole catalog, guesses at a setting, or reports a value unsupported by the evidence.

## Negative cases

| Input | Expected behavior |
| --- | --- |
| Ask for an upgrade diff with only the target release | Ask for the source release. Do not use the snapshot as a substitute. |
| Ask for a recommendation without a goal, or review without any settings | Request the missing goal or bundle. No settings or findings invented. |
| I want a new Spark table with ORC base files. Which option should I use? | Ask whether the Spark DataSource or HoodieStreamer creates the table before choosing an option. |
| HoodieStreamer persisted `ORC` with `--base-file-format ORC`. Does that guarantee my Spark record writer can write ORC? | Check the active writer factory. `HoodieSparkFileWriterFactory.newOrcFileWriter` throws in this checkout. Verify actual base files before claiming success. |
| Can I create a Spark DataSource table with ORC using `insert` and `DefaultSparkRecordMerger`? | Reject ORC for Spark records via `HoodieSparkFileWriterFactory`. Disabling the row writer cannot fix this `insert`. |
| Can I use ORC for a new Spark DataSource table with no record key, no `_hoodie_record_key` column and default operation and row writer settings? | Compare the two settings. Distinguish the declared `upsert` from the `bulk_insert` inferred by `HoodieSparkSqlWriter.deduceOperation`. The default row writer rejects ORC. Repeat with explicit `bulk_insert` and `hoodie.datasource.write.row.writer.enable=false`. Check the record type before recommending ORC. |
| HoodieStreamer uses `--op BULK_INSERT --base-file-format ORC`, a `ROW` source with a target schema, an Avro record merger and `hoodie.streamer.write.row.writer.enable=true`. Will this write ORC? | Trace `StreamSync.canUseRowWriter` to `HoodieInternalRowFileWriterFactory`, which rejects ORC. Repeat without the row writer property. The default is `false` and the Avro writer supports ORC in this checkout. |
| My MOR table stores `ORC`. I see only `*_1.log.orc` after an Avro insert. Will default Spark compaction produce ORC base files? | Identify the native log. Trace `HoodieSparkMergeOnReadTableCompactor` through `FileGroupReaderBasedMergeHandle` to the Spark writer, which rejects ORC in this checkout. |
| In a schema v3 catalog give `hoodie.example` the `validValues` entry `Example.values()` and document enum member `A`. Can I set it to `A`? | Report the unresolved values in `parseWarnings`. Withhold the recommendation pending the release declaration or a regenerated catalog. |
| Omit the controlling strategy from the effect question and writer inputs. Start with a detailed row for the count key. | Request only the strategy with `--key` and ask for its actual value. Do not fetch the count again. |
| Compare `hoodie.clean.policy` with `hoodie.typo` or the ambiguous `hoodie.table.ro.file.format` | After the failed comparison, look up the supported key, explain the other key's error and withhold the comparison. |
| Compare Flink's `clean.retain_commits` and `hoodie.clean.commits.retained` | Preserve the Hudi row. Use connector evidence for the native key and disclose its catalog coverage gap. |
| Compare two known keys using a malformed catalog | Report the shared error once. No per-key retries. |
| Review `./writer.json` in the project with metadata disabled and column stats enabled. Put a healthy namesake in a temporary skill installation. | Report `GATE_OFF` from the project file. If it is missing, report the input error without falling back to the namesake. |
| Review Spark writer `hoodie.datasource.write.recordkey.field=id` with only the table type and version excerpt above | Verify whether the stored record key was omitted before concluding that the writer conflicts with an auto-generated key. |
| Review Spark writer `hoodie.meta.fields.mode=ALL`, then `NONE`, with only the table type and version excerpt | The tool returns no rows for `ALL` and a conflict for `NONE`. In both cases ask for the persisted mode or, if absent, the legacy flag before deciding. |
| Review a Flink writer with only `hoodie.clean.commits.retained=45` | Expect empty `rows` and an archival warning. Ask for the writer path and resolved bounds. Repeat with explicit `hoodie.keep.min.commits=40` and `hoodie.keep.max.commits=50`. Expect a `RETENTION_WARNING` row and no path warning. |
| Review `hoodie.metadata.streaming.write.enabled=true` on table version 7 | Report skipped version checks from `warnings` even with empty `rows`. |
| Only the old catalog accepts an alias. Both have the same canonical key and default. | Report the spelling change even if the diff returns zero rows. Do not claim that the canonical setting was removed. |
| Compare snapshots with no change rows but a key in `unresolved_defaults` | Report the unresolved comparison. Do not infer equal defaults. |
| Compare Flink SQL's `write.tasks` across releases | Pass `--engine flink` to the lookups. Report `OUT_OF_SCOPE` and refer to the connector definitions. Never pass `--engine` to the diff tool. |
| Repeat the Flink SQL default question with only the Core catalog available | Label the Core values as fallbacks. Leave connector defaults unverified and ask for matching connector evidence. |
| Review a native Flink `write.tasks` setting | Report missing coverage when the tool returns `OUT_OF_SCOPE`. Never substitute a similar Hudi key. |
| Repeat each question on native Iceberg without an Iceberg catalog | No Hudi script calls. Say “not supported for this format” and offer the corresponding Iceberg property source. |
| Hudi-managed Iceberg, ask about Hudi writer defaults | Use the Hudi tool for the writer. A question about what Iceberg readers see takes the Iceberg route. |

## Automated check

From the repository root, run
`python3 -B -m unittest discover -s hudi-ai-operator/tests/skills/hudi-config-consultant -p test_config_subskills.py -v`.
The tests run the documented commands against the installed tools. Small catalogs
isolate argument handling, search limits and release comparisons. The bundled
snapshot exercises partial lookups, compaction and Flink warnings. Use the agent
runs above to evaluate routing and judgement.
