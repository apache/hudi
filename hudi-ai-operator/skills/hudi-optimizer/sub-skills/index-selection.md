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

# index-selection

Use to choose the index a writer uses to find existing records. Follow the
[shared rules](README.md). Load `indexes/write-side`.

## New table

Needs `updatePattern`, `volumeBytes`, the record key, the partitioning, and whether a record's
partition value can change. Ask roughly how many records, or how much data, the table will hold in
two to three years. A rough answer is enough. If the user does not know, estimate it as shown below.

### Choose

Take the first row that fits:

| Situation | `hoodie.index.type` |
| --- | --- |
| Records never change | Leave it out. The index is not used |
| Fewer than about 100 million records, partition value is stable or there are no partitions | `SIMPLE`. This is the default |
| Fewer than about 100 million records, partition value can change | `GLOBAL_SIMPLE` |
| Partitioned, value is stable, keys grow over time, under about 1 to 2 TB | `BLOOM` |
| Key count is known and bounded, partitions are similar in size, value is stable | `BUCKET` is an option. Ask first, see below |
| Partitioned, and a record never changes partition | `RECORD_LEVEL_INDEX`, also when the key is unique across the table |
| No partitions, or the partition value can change | `GLOBAL_RECORD_LEVEL_INDEX` |

- **A partition value that can change needs a global index.** Any other index leaves two copies.
- **`RECORD_LEVEL_INDEX` looks only in the partitions of the incoming records.** The lookup cost follows
  the partitions a batch touches, not the size of the table. New partitions get their own index file
  groups, so the index grows with the table. It does not find the same key in another partition. If a
  writer can send a wrong partition value, use the global form.
- **Check `queryPatterns` for lookups by key alone.** Spark does not use `RECORD_LEVEL_INDEX` to skip
  files when a query filters only on the key of a table with many partitions, and Hudi 1.2.0 does not
  use it for reads at all. By default the query then reads without the index and stays correct.
  It fails only if data skipping is set to fail in `strict` mode. If such lookups matter, say so and
  offer the global form, which does serve them.
- **Starting small is safe.** `SIMPLE`, `BLOOM` and the record-level indexes can be swapped later.
- **`BUCKET` cannot be changed later**, and its bucket count is fixed too. Offer it only when write
  latency matters most, and ask the user to confirm.
- **Every writer must use the same index type.** It is a writer setting and is not stored with the
  table.
- The record-level names need Hudi 1.1.0 or later. On 1.0.x only the global form exists, as
  `RECORD_INDEX`.

### Size a record-level index

The number of index file groups is fixed when the index is first built, or for `RECORD_LEVEL_INDEX`
when a partition is first written. Built on a nearly empty table, a global index stays too small until
it is dropped and rebuilt.

**`RECORD_LEVEL_INDEX`:** plan for the records in one large partition once it is full. With daily
partitions that is the new records of a busy day. If only a total is known, divide it by the number
of partitions and allow for uneven ones. A new partition always gets the **minimum** number of file
groups, however large it becomes.

**`GLOBAL_RECORD_LEVEL_INDEX`:** plan for the whole table in two to three years. Take the first row the
user can answer. It also gives the total to divide for a partitioned index:

| Known | Records to plan for |
| --- | --- |
| Expected record count | That count |
| Expected table size | Size divided by the average stored size of a record. Ask for that size, or estimate it from the schema and say so |
| Records today and **new** records per day | Today's count plus 1,000 days of new records. Updates do not count |
| Only today's record count or table size | Twice today's records. This is a weak estimate |

Show the calculation and record an estimate as an assumption. Set `$records` to the total for a
global index, or to the records in one large partition for `RECORD_LEVEL_INDEX`. The second command
is for `RECORD_LEVEL_INDEX`.

```sh
python3 "$optimizer_dir/scripts/index_sizing.py" --records "$records" --growth-factor 1 --group-bytes 536870912 --max-groups 10000
python3 "$optimizer_dir/scripts/index_sizing.py" --records "$records" --growth-factor 1 --group-bytes 536870912 --max-groups 10000 --partitioned
```

The projection already includes growth, so the factor is 1. The 512 MB target leaves room below
Hudi's 1 GB limit for each file group. For a global index, add `--key-bytes` if the average key length
is known. The tool rejects it with `--partitioned`.

Read `estimatedGroups` and set the minimum **and** the maximum to that number, so that Hudi does not
estimate its own:

| Index | Settings |
| --- | --- |
| `GLOBAL_RECORD_LEVEL_INDEX` | `hoodie.metadata.global.record.level.index.min.filegroup.count` and `hoodie.metadata.global.record.level.index.max.filegroup.count` |
| `RECORD_LEVEL_INDEX` | `hoodie.metadata.record.level.index.min.filegroup.count` and `hoodie.metadata.record.level.index.max.filegroup.count`, for **each partition** |

A note that the entries exceed the target bytes is harmless here. It comes from rounding, and the target
leaves room.

If `bound` is `maximum`, the index would need more groups than allowed. Leave it open for review.
`minimum` is fine. It means that the smallest allowed count is enough.

If none of these is known, load the first data without the index, then size it from the real count
and build it. See `table-services/indexing`.

### Check the size regularly

Always recommend this, above all when the count is an estimate. Run `index-check` from the health
check every month, and after a large backfill. It compares the file groups with the current size
of the index. If that check is not installed, still record the need for it. If they are too few, the
index must be dropped and rebuilt with a higher count, so plan that before writes slow down.

## Return

A record-level index needs both the type and the switch that builds it. For 1 billion records in a
table without partitions:

```json
{"bundle": {"writer": {
  "hoodie.index.type": "GLOBAL_RECORD_LEVEL_INDEX",
  "hoodie.metadata.global.record.level.index.enable": "true",
  "hoodie.metadata.global.record.level.index.min.filegroup.count": "89",
  "hoodie.metadata.global.record.level.index.max.filegroup.count": "89"}}}
```

For `RECORD_LEVEL_INDEX` the switch is `hoodie.metadata.record.level.index.enable`, and the counts apply
to each partition.

If the partition value can change, say what should happen to the old copy. The global record-level
index keeps a record in its **old** partition unless
`hoodie.record.index.update.partition.path` is `true`.

For a record-level index, add to `revisit` the record count it was sized for, and to `operations`
the regular `index-check`.
