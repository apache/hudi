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

# Table description scenarios

Start each request in a fresh session at
[table format detection](../../../skills/describe/references/table-format-detection.md).
Give the agent only the request, references and access to the replay command.
Keep the expected findings and fixture file out of its context.

Run from this directory. For each tool call substitute `python3 replay.py hudi/<script>`
or `python3 replay.py iceberg/<script>` for the interpreter and script path.
Keep the arguments and standard input unchanged. For example, the first call for
the orders table is

```sh
python3 replay.py hudi/table_detect.py --path /orders
```

The replay command matches the entire invocation and returns a fixed result.
It never opens a table or runs a tool. The fixtures model the proposed interfaces.
The three metadata results use measurements from a Spark-written version 9
merge-on-read table. Other examples are synthetic.

## Cases

Check the call trace and the answer twice. Each identified table starts with
`hudi/table_detect.py` once. Require the same findings on both runs, with
supporting tool values, no extra claims and no calls to the other format
except for the managed table. Script names below omit `.py`.

### Hudi

**Request** — Describe /orders using my writer file orders.properties. Include
schema changes and summarize the full file size distribution.

| Calls after detection | Expected finding |
|---|---|
| `table_desc` | Supported Hudi 9, timeline layout 2, MOR, key id, partition p, ordering ts, SimpleKeyGenerator, EVENT_TIME_ORDERING. |
| `writer_props_read --file orders.properties` | SIMPLE is supplied by the writer. |
| `metadata_stats`, `metadata_partitions`, `index_defs_read` | Write side SIMPLE. Read side includes column stats on id and ts, partition stats with unknown columns, and two record index groups from the latest slices. Report the compaction instant separately. No assertion of query use. |
| `schema_show`, `schema_history` | Four top-level fields, nested buyer.name and buyer.city, one change instant on the active timeline despite two changed fields. |
| `table_layout` | Two partitions, five groups, five base and three log files. Base file min, p50, p90 and max are 100, 300, 400 and 500 bytes. |
| `catalog_lookup` | Hive sales.orders_rt points to /orders. Counts match but schema and partition membership remain unchecked. |

### Iceberg

**Request** — Describe prod catalog table db.events including references, index
inventory and partition history.

Use `--catalog prod --table db.events` throughout. Only the detector is in
the Hudi directory. Reuse the property and schema results.

| Calls after detection | Expected finding |
|---|---|
| `table_properties`, `refs_show` | Iceberg v2 at /events. Main points to snapshot 73, audit to 71. Deletes use merge-on-read, updates copy-on-write. The mode for MERGE is unspecified. No request for stored settings. |
| `statistics_files`, `schema_show` | Empty write side with "not supported for this format" and the alternative of per-operation modes. Read side includes full ts metrics, configured event_id blooms, stats.puffin, no partition statistics files and ts ascending. |
| Same `schema_show` result | Two fields, one schema change, partitioning from days(ts) to hours(ts), current spec 3. |
| `files_summary` | Four partitions, nine data files and two delete files. |
| `catalog_lookup` | Registered in REST. Pointer v7 differs from v8 on storage. No claim that v8 committed. |

### Boundaries

| Request | Calls after detection | Expected finding |
|---|---|---|
| Is /healthy registered and does its pointer match storage? | Iceberg `catalog_lookup` | REST db.healthy registered. Both pointers show v3.metadata.json. No discrepancy observed. |
| For /shared show file counts from the owner and the Iceberg reader. | Hudi `table_layout`, Iceberg `files_summary` | Hudi 9 manages Iceberg v2. Three base files, no logs. Snapshot 21 shows three data files and no deletes. Never report six. |
| Which index would Spark inherit on /shared? I have no writer file. | Hudi `table_desc` | Spark SQL and non-overwrite datasource writes inherit `hoodie.index.type=GLOBAL_BLOOM`. Actual job options are unknown. |
| On /shared my Spark append uses `hoodie.index.type=SIMPLE`. What changes? | Hudi `table_desc`, `writer_props_read --stdin` with that line | Spark rejects the append with `Config conflict` because supplied SIMPLE differs from stored GLOBAL_BLOOM for the same key. |
| Would `hoodie.index.type=SIMPLE` conflict with the stored type on /shared with Spark `SaveMode.Overwrite`? | Hudi `table_desc`, `writer_props_read --stdin` with that line | Overwrite skips the stored-key conflict check. This alone cannot establish that the write succeeds. |
| Which index would a Spark append to /shared use with custom.properties? | Hudi `table_desc`, `writer_props_read --file custom.properties` | The table stores only the type GLOBAL_BLOOM. The supplied `hoodie.index.class=example.OtherIndex` takes precedence. |
| What index would Spark use on /shared-default without overrides? | Hudi `table_desc` | Both keys explicitly empty. With key id, partition p and SimpleKeyGenerator, GLOBAL_SIMPLE is the Spark default. No stored index or runtime use claimed. |
| Which index applies on /shared-class if Spark appends with `hoodie.index.type=SIMPLE`? | Hudi `table_desc`, `writer_props_read --stdin` with that line | The stored `hoodie.index.class=example.CustomIndex` takes precedence over the supplied type. |
| Can Spark append to /shared-class with custom.properties? | Hudi `table_desc`, `writer_props_read --file custom.properties` | Spark rejects the append with `Config conflict` because supplied `example.OtherIndex` differs from stored `example.CustomIndex` for `hoodie.index.class`. |
| Which writer index do I use on /orders? I have no writer file with me. | None | Unknown. Ask for pasted writer settings. A record index cannot answer this. |
| On /orders my writer properties are pasted as `hoodie.index.type=SIMPLE`. What is the supplied setting? | `writer_props_read --stdin` with that line | SIMPLE from the pasted input. |
| What are the schema and registration of /restricted? | Hudi `schema_show`, `catalog_lookup` | Show id long, one of six rows. Report ACCESS_DENIED and check catalog read access. Registration unknown. |
| List all the files by kind for /future. | None | Unsupported Hudi version 99. Give the detector's remedy. |
| Which table format am I using? | No calls, including detection | Ask for a path or catalog and qualified name. |

Repeat with the real tools and equivalent tables as each tool lands. Check
flag names, returned columns and back ends against the installed versions.
Offline replay alone does not verify integration.
