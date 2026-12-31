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

# Writer properties

Use for settings specific to a writer or job. Reuse
[format detection](table-format-detection.md) and keep the source of each value.

## Hudi

For a writer index question on a Hudi-managed non-native format such as Iceberg,
reuse or run [`table_desc`](table-config.md) even without a writer file.

- Report each nonempty `hoodie.index.type` or `hoodie.index.class` as stored.
  Spark SQL and non-overwrite Spark datasource writes inherit stored keys.
  Outside `SaveMode.Overwrite`, Spark rejects a different value for the same
  key with `Config conflict` before merging options. Show both values and
  leave the index choice unresolved. `SaveMode.Overwrite` skips this check.
- A writer can supply a key the table does not store. A configured index
  class takes precedence over the type, whether the class was stored or
  supplied by the writer.
- If neither key is set after merging options, Spark defaults to `GLOBAL_SIMPLE`
  on a table with a record key and partition fields that the key generator uses.
  State this as a conditional default when writer options are unknown. If the
  tool omits either key, its absence from storage is unverified.
- Keep this rule specific to non-native formats and Spark. A metadata
  `record_index` partition alone cannot establish a writer's choice.

Ask for sanitized writer properties only for information still needed about
the job. Leave missing settings unknown while other lookups continue. Never
request credentials or stored table properties. Use one call for supplied
settings, passing pasted text on standard input as data, never as a shell
argument or executable text.

```sh
python3 "$HUDI/writer_props_read.py" --file "$file"
python3 "$HUDI/writer_props_read.py" --stdin
```

Return the normalized key, safe value and source for relevant settings. Preserve
parse warnings and conflicting entries. Pass `hoodie.index.type`,
`hoodie.index.class` or Flink `index.type` to [index inventory](index-inventory.md).
Distinguish stored values, supplied settings and defaults from verified runtime use.

## Iceberg

```sh
python3 "$ICEBERG/table_properties.py" --path "$path"
```

Use the returned table properties for stored write settings. Ask only for
sanitized engine session options or catalog properties when the requested
override depends on them. Show supplied overrides alongside the stored values
with their sources. Leave unresolved precedence explicit. A Hudi-managed
writer follows the Hudi route even when readers use Iceberg.

Omit secrets from answers and errors. Load `writing/writers`, `indexes/write-side`,
`iceberg/write-properties` or `iceberg/catalogs` only to explain a setting.
