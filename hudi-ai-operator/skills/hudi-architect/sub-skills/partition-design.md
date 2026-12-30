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

# partition-design

Use to choose the partition column and its granularity, or to leave the table unpartitioned.
Follow the [shared rules](README.md). Needs `queryPatterns`, `volumeBytes` and `updatePattern`.
Load `concepts/partitioning`.

## Start from the reads

1. **Readers filter on a column with few values** — partition by it.
2. **Readers filter on time, or read recent changes** — partition by date, daily. For a raw
   append-only layer use the ingestion date unless readers filter on event time.
3. **Readers look up records, join or scan everything** — consider no partitions if the table stays
   under about 500 GB. A lookup table can grow further with a global record index.
4. **Larger, with no common filter** — partition by date, daily.

If the user proposes a column no reader filters on, say that it will not speed up those queries.
Never partition by an identifier such as `customer_id`. Partition by date and serve that filter
with an index or data skipping.

## Check the size

Ask for the number of distinct values in the business column and the number of years to plan for.

- `$cardinality` is the distinct values of the business column, or `1` for date only.
- `$buckets` is the number of days, months or hours **from the first commit to the end of the
  planning period**. Cleaning removes old file versions, not partitions, so do not use the
  retention period.
- `$bytes` is `volumeBytes`.

```sh
python3 "$optimizer_dir/scripts/partition_estimate.py" --cardinality "$cardinality" --time-buckets "$buckets" --data-bytes "$bytes"
```

| Result | Action |
| --- | --- |
| `bytesPerPartition` under 100 MB | Too fine. Use monthly, drop a column, or leave small tables unpartitioned |
| `partitionCount` from 10,000 to 50,000 | Warn. Listing gets slower. Prefer a coarser scheme |
| `partitionCount` above 50,000 | Do not proceed. Choose a coarser scheme |
| `overPartitioned` is false | The averages fit. Check skew before accepting |

These limits are for Hudi tables only. Do not apply them to Iceberg, where the partition count is
not a reason to refuse a design. `overPartitioned` uses the same Hudi limits.

The tool assumes that data is spread evenly. Ask whether a few values hold most of it. If so,
estimate the largest and the smallest partition separately.

Compare daily and monthly when daily is close to a limit. Use hourly only above about 10 GB an hour
with readers that filter by hour. Do not plan to start fine and coarsen later.

## Check that the value is stable

Ask whether a record's partition value can change, and whether every update carries the correct one.

If it can change, or an update may lack it, a partition-scoped index would leave two copies of the
record. Add to `decisions` that the index must be **global**, for index selection to use.

## Choose the path format

- Use a column that already holds the date when there is one. Otherwise the timestamp needs a
  timestamp-based or custom [key generator](key-design.md#choose-the-key-generator).
- Set `hoodie.datasource.write.hive_style_partitioning` to `true` if BigQuery may read the table.
  Otherwise state the writer's default from `concepts/partitioning`. It is fixed at creation.

## Return

Add the choice to `design.json`, with `hoodie.datasource.write.partitionpath.field` in the writer
group. Leave the key out for an unpartitioned table.

Report the projected partition count and average size, the filter it serves and the alternative you
rejected. Add to `durability` that partitioning cannot be changed without rewriting the table, and
to `revisit` the measurement that would show the choice was wrong. Ask the user to confirm.
