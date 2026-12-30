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

# key-design

Use to choose the record key, the ordering field, the merge mode and the key generator. Follow the
[shared rules](README.md). Needs `updatePattern`, `writers` and the source schema. Load
`concepts/keys-and-merging`.

## Choose the record key

Ask which column or columns identify a record for as long as the table exists.

- Use the smallest set that is unique. Reject a column that can change or be null.
- Ask whether it is unique across the table or only within a partition. The index depends on this.
- **Append-only with no need to find a record again:** leave the key unset and Hudi generates one.
  Such records cannot be updated by a business key later, so confirm that first.
- **Records that change:** a key is required. There is no default.

## Check it against the data

Run this when a sample or source table exists. For a composite key repeat `--key`. Use the first
call for a table registered in Spark, the second for a local Parquet snapshot.

```sh
python3 "$architect_dir/scripts/key_profile.py" --table "$source" --key "$key"
python3 "$architect_dir/scripts/key_profile.py" --parquet "$sample" --key "$key"
```

With `--table`, the first run returns read-only SQL in `rows` and a `request`. Run the SQL in
Spark, or ask the user to. Save the reply as `{"request": <unchanged>, "results": {"profile": [<row>]}}`
and repeat the call with `--result`:

```sh
python3 "$architect_dir/scripts/key_profile.py" --table "$source" --key "$key" --result "$reply"
```

Tell the user that this scans the key columns of the whole source.

| Result | Meaning |
| --- | --- |
| `unique` is true | No conflict in this data. A sample cannot prove it for the full source |
| `nullKeyRows` above 0 | These writes would fail. Fix the source or choose another key |
| `duplicateRows` above 0 | Either several versions of a record, which is normal for change data, or the key is too small. Ask which |
| `unique` is null | The input was empty. Nothing was checked |

If there is no data to check, record uniqueness as an assumption.

## Choose which version wins

Skip this for append-only tables.

| Situation | Ordering field | Merge mode |
| --- | --- | --- |
| Changes can arrive late or out of order, or one batch can hold several versions | A column that grows with each change, such as `updated_at` or a log sequence number | `EVENT_TIME_ORDERING` |
| The source guarantees order and the last write should win | None | `COMMIT_TIME_ORDERING` |
| Neither rule fits, such as columns merged from different sources | Depends on the merger | `CUSTOM`. Needs a merger class, so leave it open for review |

Check that the ordering column is never null and is fine enough to separate two changes. A date
is not. With equal values the later write wins.

With `EVENT_TIME_ORDERING` a change that carries an **older** value than the stored record is ignored
without an error. If a backfill or a correction job writes to the table, its rows need a newer value.

## Say how deletes arrive

Skip this if records are never deleted. Hudi removes a record when the incoming row has a boolean
column `_hoodie_is_deleted` set to `true`. Source markers, such as `op = 'd'` in change data, must be
turned into that column before the write. Say in `operations` which job does it.

- The row still needs the record key, the partition value and the ordering value.
- If deletes are possible and no marker is known, add it to `risks`. Deleted records stay in the table.

## Choose the key generator

It depends on the partitioning too, so finish this after [partition-design](partition-design.md).

| Partitioning | Key generator |
| --- | --- |
| None, or plain columns only | Leave it out. Hudi infers it from the key and partition columns |
| One column formatted from a timestamp, one key column | `org.apache.hudi.keygen.TimestampBasedKeyGenerator` |
| Timestamp and plain columns together, or a timestamp with several key columns | `org.apache.hudi.keygen.CustomKeyGenerator` |

Set the class in `hoodie.datasource.write.keygenerator.class`. Do not use
`hoodie.datasource.write.keygenerator.type`: a Spark DataFrame or Structured Streaming job ignores it
without an error, and the table gets one partition for each timestamp value.

For the custom one, give every partition column its kind, as in `region:simple,created_at:timestamp`.
Both also need
`hoodie.keygen.timebased.timestamp.type` for the input and
`hoodie.keygen.timebased.output.dateformat` for the partition value. A string input also needs
`hoodie.keygen.timebased.input.dateformat`.

## Return

Add the choices to `design.json`. For a mutable table the bundle needs:

```json
{"bundle": {"writer": {
  "hoodie.datasource.write.recordkey.field": "order_id",
  "hoodie.table.ordering.fields": "updated_at",
  "hoodie.write.record.merge.mode": "EVENT_TIME_ORDERING"}}}
```

Leave out the ordering field for `COMMIT_TIME_ORDERING`, and all three for generated keys.
Hudi Streamer does not take the ordering field and merge mode from the properties. For a Streamer
job, also put `--source-ordering-fields updated_at --merge-mode EVENT_TIME_ORDERING` in `operations`.
Add to `durability` that these are fixed at creation and that changing them rewrites the table.
Give the key check result, or say that none was run.
