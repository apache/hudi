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

# Table configuration

Use for persisted table identity, keys and write semantics. Start with
[format detection](table-format-detection.md). Read settings from the table.
Never ask the user to reconstruct table properties.

## Hudi

```sh
python3 "$HUDI/table_desc.py" --path "$path"
```

Report table type, table version, record key fields, partition fields, ordering
fields, key generator and merge mode in a field/value table. Preserve composite
field order. An explicit empty partition list means unpartitioned. A missing
ordering field alone establishes neither merge mode nor record order. Flag
conflicts with detection before relying on either value.

For a Hudi-managed table with a non-native format such as Iceberg, also report
any stored `hoodie.index.type` and `hoodie.index.class` from `table_desc`.
Distinguish explicitly unset keys from keys the tool does not expose. Use
[writer properties](writer-properties.md) to explain Spark inheritance and
check for conflicting writer settings.

## Iceberg

```sh
python3 "$ICEBERG/table_properties.py" --path "$path"
python3 "$ICEBERG/refs_show.py" --path "$path"
```

Report format version, location, current snapshot and the write modes separately
for update, delete and merge. Use the second call for branches and tags when
requested, listing name, kind, referenced snapshot and retention if returned.
Use [schema summary](schema-summary.md) for the partition spec or identifier
fields. Hudi record keys, key generation and merge ordering are **not supported
for this format**. Identifier fields can describe row identity but do not prove
uniqueness. For a Hudi branch request, explain the limitation and point to
savepoints for retaining a commit.

For explanations, load `concepts/table-types`, `concepts/keys-and-merging`,
`concepts/partitioning`, `changing/table-versions`, `iceberg/row-level-changes`
or `iceberg/branches-and-tags` only as needed.
