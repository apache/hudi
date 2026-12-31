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

# Data correctness debugger

Use for a duplicate, missing, stale or wrong result. Follow the
[shared checks](README.md). Ask for one reproducible key, expected and
observed rows or counts, partition scope, source evidence, exact reader,
filters, query mode and comparison boundary. Compare the same point in
time. Confirm whether uniqueness is global or per partition.

## Fix the comparison boundary

Identify the snapshot the original reader saw and when it opened that
snapshot. For a current-state check resolve the latest completed write or
the chosen branch head once. Keep the boundary fixed across retries and
hand-offs. If it is unknown, expired or unsupported, request the original
read evidence. Never silently compare against a newer state.

Before scanning, estimate the files and bytes touched from partition and
file statistics. Narrow unknown scope or request statistics first. A result
limit cannot bound bytes read. Follow the [Spark choice](https://github.com/apache/hudi/issues/21275)
only for a large operation that benefits from Spark. Skip the prompt for
tables of about 100 GB or less and for small reads such as one 10 GB
partition of a multi-TB table.

Reuse a working saved choice. If unset or unreachable, use `environment-check`
or ask which options are available. Offer only viable routes within tool
limits. Use detected Spark, a supplied Spark home or connection, local
execution with a time estimate (`hudi-rs` or PyIceberg), or print commands
to run elsewhere. Record the engine used. Never silently switch engines.

## Hudi

<!-- TODO(#21228): Document the partition filter and scan estimates for record_scan.py. -->
<!-- TODO(#21228): Add the duplicates_find.py, fsview_show.py and logfile_records.py calls and correlate their locations. -->

Load `concepts/query-types` and `concepts/keys-and-merging`. Check reader
filters and confirm the logical key. For duplicates or missed updates,
compare table properties with the actual writers' settings and versions.
Check `insert` or `bulk_insert` versus `upsert`, deduplication policy,
index scope and partition moves. Compare stored key encodings across
upgrades, even if the key generator name is unchanged. For stale or
misrendered data verify the reader actually uses Hudi and compare the
catalog types and timestamp units with storage.

**Check for out-of-order completion before replaying a snapshot.** Load
`concepts/timeline` and compare requested and completion times with the
reader's original timeline or write set. Match the time zone and precision.
Second-level displays cannot order writes within one second. A write
requested before the target instant can finish after the reader opened
its snapshot. A later replay can include that write. If such a write
exists, an earlier write is pending, or the timeline cannot establish
visibility, request the original inputs or results. Do not use a replay
to claim what was visible then.

Pick the smallest check for the symptom. Stop when the evidence explains
it. Skip tools that cannot target the requested boundary, including a
current-only index for a historical question.

| Symptom | Check |
| --- | --- |
| Duplicate | Count visible rows for the key. Reuse the locations in that result. Run `duplicates_find.py` only if copies remain unlocated. |
| Missing | Check deletes and incremental bounds. If indexed, [check the record index](#check-the-record-index). Verify with an independent snapshot count or a partition-limited `record_scan.py` that bypasses the suspect index. |
| Stale or wrong value | Compare the actual fields, ordering and merge mode. A MOR read-optimized query may omit log updates. Check that explanation before inspecting files. |
| Unexplained merge result | Load `concepts/file-layout`. Use `fsview_show.py` for the affected file group. For MOR inspect only that slice's logs with `logfile_records.py` and compare with the merged snapshot. Log versions can resolve to one row. |

### Check the record index

Have the user connect a compatible `hudi-cli` to the same table and run
`metadata lookup-record-index --record_key <key>` with the stored key
(`$key`). For a partitioned index, add `--partition_path <partition>`.

Check the table version before importing. Even with `--from-cli`, the script
opens the table. `hudi==0.7.0` supports only versions 6, 8 and 9. For v10
or an `UNSUPPORTED_TABLE_VERSION` error, skip the import. Use the redacted
CLI output as a hint and verify visibility with an independent snapshot
read at the same boundary. A version error cannot establish an index miss.

On supported versions, direct lookup returns `CAPABILITY_NOT_AVAILABLE`.
Save the complete UTF-8 CLI output, including borders and explicit misses,
in `$lookup`. For a partitioned index, add `--partition "$partition"`.

```sh
python3 "$mdt_dir/scripts/record_index_lookup.py" --path "$table" --key "$key" --from-cli "$lookup"
```

Confirm the export matches the requested table, key and read boundary.
For each `record_key`, treat `partition_path`, `file_id` and `instant_time`
as location hints. A null `file_id` means an explicit index miss. An error
or incomplete export leaves the lookup unresolved. Verify visibility separately.

### Verify visible rows independently

For missing or duplicate rows, a latest-snapshot Spark query can reuse the
record index under investigation. Load `indexes/metadata-table` and
`reading/read-path-and-skipping` when checking pruning.

1. Check the original plan, effective options and file-index logs for a
   cache hit and whether data skipping was active. Reuse a verified uncached
   baseline, or repeat it with the original settings if the scope allows.
2. Compare the identical query at the same instant, with the same catalog,
   filters, reader options and permissions. Estimate the cost without pruning.
   In a disposable session only, before planning the control read, run:

```sql
-- Hudi control session
SET hoodie.enable.data.skipping=false;
```

3. Leave the caller's settings and caches untouched. A new Spark session can
   share cached data. Verify both queries used uncached Hudi file planning
   and no read option overrode the control. Skipping may prune every candidate
   file in the baseline. If skipping was already disabled, a result was cached
   or the comparison cannot isolate skipping, report only the observed results
   and request comparable evidence.
4. If only skipping changed, a count difference warrants checking pruning
   and key encoding. It cannot establish data loss or identify a broken
   index on its own. Disabling data skipping does not bypass file listing.

**Verify the effective query mode before executing or accepting a count.**
`TIMESTAMP AS OF` pins the instant. It does not force a snapshot read.
Check the plan and resolved `hoodie.datasource.query.type`, including
options on the registration that may override the session. Use only a
verified `snapshot` result for a snapshot count. If needed, request a
separate snapshot session or its results. A MOR `read_optimized` view can
still return a row deleted in a log. Keep its count separate.

Replace `{instant}` with the completed write's numeric requested time.
Filter on the business key columns and group by stored key so both
`7` and `id:7` can surface.
Use `_hoodie_record_key = '7'` in place of `id = '7'` only when checking
that single physical encoding. For virtual keys omit unavailable metadata
from both SELECT and GROUP BY. Use the original reader and bounds for an
incremental question.

```sql
-- Hudi visible copies
SELECT _hoodie_record_key, _hoodie_partition_path, _hoodie_file_name, _hoodie_commit_time, count(*) AS copies
FROM db.orders TIMESTAMP AS OF '{instant}'
WHERE region = 'east' AND id = '7'
GROUP BY _hoodie_record_key, _hoodie_partition_path, _hoodie_file_name, _hoodie_commit_time;
```

On MOR, `_hoodie_file_name` can hold a file ID for a log update. Use
that value to identify the file group. If a physical name is needed,
resolve the visible file slice at the same instant with `fsview_show.py`
or request its base and log file listing. Never construct a path from
the returned value.

## Iceberg

<!-- TODO(#21298): Document the Iceberg schema_show.py call for reader and snapshot field IDs. -->
<!-- TODO(#21299): Document the snapshot_diff.py call and distinguish file changes from row changes. -->
<!-- TODO(#21300): Add the delete_files_show.py call and explain which deletes apply to each file. -->

Load `iceberg/snapshots-and-metadata` and
`iceberg/row-level-changes`. Hudi record index and log inspection are
**not supported for this format**. For changes between two versions use
`snapshot_diff.py` with both IDs. Distinguish file rewrites from row changes.
For an unexplained deletion check applicable delete files with `delete_files_show.py`.

**Match the reader schema before replay.** A branch read can use the current
table schema while `VERSION AS OF` uses the snapshot schema. A column dropped
and re-added under the same name has a new field ID even if the snapshot ID
never changed. Compare the original and replay schema IDs and the IDs and
types of the key, filter and projected fields with Iceberg `schema_show.py`
or the supplied schemas. If they cannot be aligned, follow the
[schema check](schema-evolution-debugger.md#iceberg) and request the original
read result. Only use the query below for matching fields at the verified
numeric `{snapshot_id}`.

```sql
-- Iceberg visible copies
SELECT _file, count(*) AS copies
FROM ice.db.orders VERSION AS OF {snapshot_id}
WHERE region = 'east' AND id = '7' GROUP BY _file;
```

## Interpret the result

For a hand-off request redacted results, executed filters, reader mode and
actual instant or snapshot ID. Recheck scope before resuming. Sum `copies`
across groups only within the intended uniqueness scope. For wrong values
compare the affected fields against the source at that boundary. An empty
partition query says nothing about other partitions.

**Return** the key scope, view and boundary, expected versus visible
multiplicity or values, evidence from each location and the smallest next
check. Withhold a data-loss or corruption claim when visibility is unresolved.
