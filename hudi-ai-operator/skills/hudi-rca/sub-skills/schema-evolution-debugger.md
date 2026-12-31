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

# Schema evolution debugger

Use for a read or write that fails to resolve a field, type, nullability
or logical type. Follow the [shared checks](README.md). Ask for the failing
operation, engine and release, exact error and field path. Identify the
schema that wrote the bytes and the schema trying to read them. For a write,
get the incoming batch schema and last successful write.

## Hudi

<!-- TODO(#21205): Document the Hudi schema_show.py call and how to identify the current schema. -->

Load `writing/schema-evolution`. Use `schema_show.py` for the current schema
or ask for a schema from a fresh table read. To find the first change over
completed writes, set `$first` and `$last` to the inclusive requested times
on the active timeline. A diff between endpoints can hide a reverted change.

```sh
python3 "$rca_dir/scripts/schema_history.py" --path "$table" --start "$first" --end "$last"
```

For a known pair use the first comparison below. For an uncommitted batch
use the second with a local Avro record schema in `$incoming`. In either case
`$base` is the baseline requested time. `$target` is a completed write.

```sh
python3 "$rca_dir/scripts/schema_diff.py" --path "$table" --from "$base" --to "$target"
python3 "$rca_dir/scripts/schema_diff.py" --path "$table" --from "$base" --incoming "$incoming"
```

- Match `from_instant`, `to_instant`, `column` and `change` to the failing
  read. The tool checks new-reader/old-writer compatibility and flags
  removals and additions without defaults. Verify the actual projection
  and writer policy. An empty type diff can miss changes to defaults or
  aliases. A passing row cannot certify the reverse direction, field order
  or every file.
- For a nested path compare the leaf in `before` and `after`, following
  record fields, union branches, array items and map values as applicable.
  A top-level `compatible=true` can miss nested logical type changes.
  For Avro decimal, require matching precision and scale (omitted scale
  means zero). If either differs, report the full path and both definitions
  as an Avro mismatch even when the underlying bytes match. If the leaf
  cannot be resolved, request both full schemas and leave the finding open.
- On MOR, a read or compaction can expose a mismatch from an earlier delta
  write. Check the base and log schema window for that file group before
  attributing the failure to the current job. Load `concepts/file-layout`
  when tracing these records.
- If a schema is absent, archived or unreadable, request the historical
  schema pair from a compatible engine. Never substitute today's schema.

## Iceberg

<!-- TODO(#21298): Document the Iceberg schema_show.py call and how to trace field IDs across schemas. -->

Load `iceberg/snapshots-and-metadata` and `iceberg/partitioning-and-evolution`.
Use the Iceberg `schema_show.py` history for the affected snapshot and reader,
or ask for both schemas with field IDs. Compare by ID, including nested
fields. A rename can keep its ID and a re-added name can have a new one.
Hudi commit comparison is **not supported for this format**.

**Return** the first observed boundary, field path, old and new definitions,
reader direction, evidence linking it to the error and any unresolved interval.
