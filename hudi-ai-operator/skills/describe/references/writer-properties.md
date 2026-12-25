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

Ask for the writer's sanitized properties as pasted text or a file if missing.
Leave this section unknown while other lookups continue. Never request credentials
or the table's stored configuration. Use one call, passing pasted text on standard
input as data, never as a shell argument or executable text.

```sh
python3 "$HUDI/writer_props_read.py" --file "$file"
python3 "$HUDI/writer_props_read.py" --stdin
```

Return the normalized key, safe value and source for relevant settings. Preserve
parse warnings and conflicting entries. For example, pass an explicit
`hoodie.index.type` or Flink `index.type` to [index inventory](index-inventory.md).
Distinguish a supplied setting from a verified runtime value. Never infer a
writer choice from a metadata partition or an engine default.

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
