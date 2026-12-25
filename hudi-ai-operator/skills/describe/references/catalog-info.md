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

# Catalog information

Use for registration, registered names and agreement with storage. Reuse
[format detection](table-format-detection.md). Keep a supplied catalog and
qualified name. For a path lookup, ask for the target catalog and name if
the tool cannot identify a unique registration.

## Hudi

```sh
python3 "$HUDI/catalog_lookup.py" --path "$path"
```

For a named lookup use `--catalog "$catalog" --table "$table"` instead of
`--path "$path"`. Report each reachable catalog's result, including separate
read-optimized and snapshot names when returned. Compare the registered
location to the resolved path. For the same location, compare like-for-like
fields with [schema summary](schema-summary.md) and partition information
with [table layout](table-layout.md) when available. Equal counts alone
cannot establish that partition sets match. If only names or locations
were checked, leave schema and partition agreement unknown.

## Iceberg

```sh
python3 "$ICEBERG/catalog_lookup.py" --path "$path"
```

Report catalog type and name, registered identifier and metadata pointer.
Compare with the newest storage metadata file reported by the tool. If they
differ, show both and flag the discrepancy. A newer file alone cannot prove
a successful commit or that the catalog needs repair.

## Answer

Give one row per catalog and name with reachability, registration, location or
pointer, and each comparison marked match, mismatch or unchecked with evidence.
Only a confirmed negative lookup means unregistered in that catalog. An
unreachable catalog, permissions error or storage read alone leaves registration
unknown. For deeper investigation hand off to `catalog-sync-debugger` with
the discrepancies. Never register or sync a table from this lookup.

Load `changing/catalog-sync` or `iceberg/catalogs` only for interpretation.
