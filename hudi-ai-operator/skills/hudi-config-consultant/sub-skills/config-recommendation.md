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

# config-recommendation

Use the [shared inputs and evidence rules](README.md) for a desired outcome. Get the
goal, constraints, engine and relevant current settings. Ask if the table exists and for
its type when the choice depends on them. For Iceberg offer to check table properties
and writer overrides against `iceberg/write-properties`.

## Select the smallest change

Search only for unknown keys. Follow the [search and value rules](README.md#find-keys-and-verify-values)
and the [comparison rules](README.md#compare-two-keys) for a setting and its companion.

```sh
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --search "$term" --limit 5
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --key "$key"
python3 "$skill_dir/scripts/config_lookup.py" --catalog "$catalog" --engine "$engine" --compare "$first" "$second"
```

- Load `designing/by-workload` for a workload trade-off, `writing/writers` for how the
  target writer applies settings, or the relevant feature topic such as
  `table-services/compaction` or `table-services/cleaning`.
- Verify which setting controls the operation. Check each proposed value against
  any listed `validValues`. Verify units and behavior using `documentation`,
  `effectiveDefault` and release information. Resolve differences in meaning,
  such as counting commits since a request versus a completed compaction.
  Verify prerequisites against declarations or a cited topic. `coConfigs` only indicates
  co-occurrence. Check for mutually exclusive modes before proposing a pair.
  For table services, clarify who schedules the plan and who executes it if either
  choice affects the settings.
- Keep settings already satisfying the goal. If evidence is insufficient to choose a
  value, ask for the deciding constraint. Never turn a stored table invariant into a
  writer override.

## Base file format for a new Spark table

Ask which writer creates the table if the user only specifies Spark.

- **Spark DataSource** — Compare `hoodie.table.base.file.format` with `hoodie.base.file.format`.
  `HoodieSparkSqlWriter` persists the table setting. `CommonClientUtils.getBaseFileFormat`
  uses the writer override only when `hoodie.table.multiple.base.file.formats.enable=true`.
- **HoodieStreamer** — `StreamSync.initializeEmptyTable` reads `cfg.baseFileFormat`.
  Check the `--base-file-format` launch argument. Without it, the default is `PARQUET`
  even if `--props` contains `hoodie.table.base.file.format=ORC`.
  `HoodieStreamer.Config` documents only `PARQUET` and `HFILE`.

Before recommending ORC for either writer, verify the release and the actual write path.
Ask for missing settings if the path is unclear.

1. Check whether `BULK_INSERT` uses the row writer. In this checkout,
   `HoodieInternalRowFileWriterFactory` rejects ORC regardless of the record merger.
   - **DataSource** — Compare `hoodie.datasource.write.operation` and
     `hoodie.datasource.write.row.writer.enable` (default `true`, subject to inference).
     Despite the declared `upsert` default, `HoodieSparkSqlWriter.deduceOperation` can
     select `bulk_insert` when the operation, record key and input column
     `_hoodie_record_key` are all absent.
   - **HoodieStreamer** — `StreamSync.isRowWriterEnabled` checks for `--op BULK_INSERT`,
     a `ROW` source and `hoodie.streamer.write.row.writer.enable=true` (default `false`).
     `canUseRowWriter` also requires a target schema.
2. For record writes, including bulk inserts without the row writer, check the merger's
   record type. `HoodieAvroFileWriterFactory` implements `newOrcFileWriter` while
   `HoodieSparkFileWriterFactory` rejects ORC even for `INSERT`.
3. For MOR, check compaction separately. In this checkout,
   `HoodieSparkMergeOnReadTableCompactor` uses Spark records with the default merge
   handle for ORC data tables. Avoid ORC on this path even if an Avro insert succeeds.

Suggest checking `hoodie.table.base.file.format` in `.hoodie/hoodie.properties`
and the base files produced by a write or compaction. Exclude MOR logs such as
`*.log.orc` when checking base files.

## Return

State the goal and assumptions. For each necessary key give scope (table or writer),
current or default value, proposed value, prerequisites and evidence. Close with the
trade-off and an observable verification step. Say explicitly when no change is needed.
