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

# Schema summary

Use for current columns, nested structure, schema changes or partition history.
Reuse [format detection](table-format-detection.md).

## Hudi

```sh
python3 "$HUDI/schema_show.py" --path "$path"
```

Use the schema of the latest reported commit. For a current schema question
alone, stop after this call. For a full description or a partitioning question,
get partition fields from [table configuration](table-config.md). Partition
spec evolution is **not supported for this format**. Show the current fields
and point to migration for a change in partitioning.

If the result contains only the current schema, the change count is unknown.
For a full description or an explicit history request, use the fixed history
tool when installed.

```sh
python3 "$HUDI/schema_history.py" --path "$path"
```

Count distinct change instants (`to_instant`) in complete results. Several
changed fields at one instant are one transition. State the covered interval
and active timeline limitation. Never present an incomplete history as a
lifetime count.

## Iceberg

```sh
python3 "$ICEBERG/schema_show.py" --path "$path"
```

Separate the current schema and default partition spec from prior IDs.
Show source columns, transforms, spec IDs and sort order. Preserve field IDs
across renames. Report schema transitions and spec changes independently.
A schema ID or snapshot count is not a count of schema changes.

## Answer

Give the commit or snapshot if available, top-level column count, names and
types and nested paths with their types. Include change count with scope,
current partitioning and its available history for a full description or when
asked. Do not count nested children twice or infer zero changes from a single
current schema.

For explanations load `writing/schema-evolution`, `concepts/partitioning`
or `iceberg/partitioning-and-evolution` on demand.
