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

# Concurrency debugger

Use for a write conflict, lock timeout or suspected heartbeat expiry. Follow
the [shared checks](README.md). Get the operation and job ID for each
writer or table service, retry outcome, innermost exception and observation
times.

## Hudi

Ask for the requested instants. Load `writing/concurrency-control` for conflict
rules and `concepts/timeline` to resolve instant states.

<!-- TODO(#21205): Document the writer_props_read.py call and the effective lock and heartbeat settings. -->
<!-- TODO(#21225): Document the timeline_inspect.py call and how to match instant states to writer retries. -->

1. Use `writer_props_read.py` on each writer's sanitized settings. If unavailable,
   request the effective concurrency mode, lock provider and lock identity,
   heartbeat interval and tolerated misses. Check that both writers target
   the same physical table and lock resource. Check startup logs for
   derived or overridden settings. For example, Flink can supply a filesystem
   lock when one is required and the provider is omitted. A configured
   class or the `provider` shown by the audit cannot establish lock identity.
2. Run `timeline_inspect.py` for the relevant instants and states. If unavailable
   request the writer's timeline excerpt or, on a supporting Spark session,
   use the active timeline below. Match `instant_time`, `action` and `state`
   to the job logs. If these 20 rows miss the interval, ask for that
   range. For a retry, check whether a later attempt completed the same batch.

```sql
-- Hudi active timeline
CALL show_timeline(table => 'db.orders', limit => 20);
```

3. For suspected heartbeat expiry, load `writing/write-path`. Check whether
   the operation should emit heartbeats. For ordinary writes through
   `BaseHoodieWriteClient`, check the effective `hoodie.clean.failed.writes.policy`.
   Only `LAZY` starts a heartbeat on this path. With `EAGER`, an inflight
   write can have no heartbeat. Skip sampling in that case. Check table
   services separately, including the expiration setting for clustering.
   Only for a live, pending instant with heartbeats expected, sample across
   the configured interval. Repeat just the heartbeat call. For a past
   incident request observations from that window.

```sh
python3 "$rca_dir/scripts/heartbeats_list.py" --path "$table"
```

4. For storage-based locks, reuse an audit covering the incident or run
   one if the history is small. The tool reads all audit files and sorts
   the windows even with `--limit 1`. For large or unknown histories,
   request the acquisition and release records for the affected interval.
   Supply `$writer` as a local Java properties file for the affected
   writer. If unavailable, omit `--writer-props` and flag the missing input.

```sh
python3 "$rca_dir/scripts/locks_audit.py" --path "$table" --writer-props "$writer"
```

- Match `instant` to the requested time. Use `last_updated_ms` (Unix ms)
  to check the writer's refresh cadence. Identify the client testing
  expiry, the check time and its effective settings. For example, lazy
  cleanup uses the checking client's `HoodieHeartbeatClient`. A conflict
  strategy can use a different threshold. Check its release and code path.
  Account for clock skew and confirm the timestamp the client used from
  memory or storage. Without that evidence leave expiry open. Recheck
  the timeline since a completed instant can lose its heartbeat. An old
  timestamp alone cannot prove a writer is dead.
- Check `provider`, `audit_enabled`, `transactions`, `overlap_count` and
  `overlap_examples`. Account for `unclosed` and `unparseable` records.
  Disabled audits can retain old entries. A missing END uses expiration.
  A single summary row can have `truncated=false` while its example lists
  are capped. Use the count for the total. Absence from the examples cannot
  clear a writer. Check the specific acquisition and release records.
  Even `PASSED` with zero transactions says nothing about exclusivity.
  For another provider ask for its acquisition and release log.
- Separate a lock acquisition timeout from a conflict detected at commit.
  Require conflicting write sets or an explicit conflict trace before
  blaming overlapping writers. A successful optimistic retry can be normal.

## Iceberg

<!-- TODO(#21298): Add the table_properties.py and refs_show.py calls for retry settings and branch heads. -->
<!-- TODO(#21299): Document metadata_log_show.py, snapshots_show.py and history_show.py for commit evidence. -->

Hudi lock audit and heartbeat checks are **not supported for this format**.
Load `iceberg/snapshots-and-metadata` and `iceberg/branches-and-tags`.
Ask for the target branch, writer's base snapshot and branch head at the
retry. Check retry and isolation settings with `table_properties.py` and
`iceberg/write-properties` or request the effective settings.

Distinguish two kinds of competition using the writer's actual error.

- **Table metadata commit retry.** Compare the writer's base metadata
  version or pointer with the catalog change at the failed attempt. Use
  `metadata_log_show.py` or the [metadata history query](catalog-sync-debugger.md#iceberg)
  with catalog and retry logs. Another branch's write or a property-only
  update can invalidate the base even if the target snapshot never moved.
  A pointer change alone cannot identify the writer that caused a retry.
- **Data validation conflict.** Identify the conflicting files or predicates.
  Use `refs_show.py` and verify the incident head against writer or catalog
  logs. Use `snapshots_show.py` and `history_show.py` when they cover the
  target branch and expose parent IDs. For Spark substitute the confirmed
  branch for `main` and start at offset 0.

```sql
-- Iceberg branch head
SELECT snapshot_id FROM ice.db.orders.refs WHERE name = 'main' AND upper(type) = 'BRANCH';
-- Iceberg snapshot links
SELECT snapshot_id, parent_id, committed_at, operation FROM ice.db.orders.snapshots
ORDER BY committed_at DESC, snapshot_id DESC LIMIT 100 OFFSET {offset};
```

For data validation trace `snapshot_id` to `parent_id` locally from the
incident head back to the writer's base, excluding the base. Only consider
data changes on that path. Sorting serves pagination, never ancestry.
Each page can rescan all snapshots. If the first page is full and a link
is missing, fetch at most one more page at offset 100. For longer chains,
unstable history, unsupported paging or an unreachable base, request one
consistent export of the links. Never query once per parent. Match candidate
changes to the validation error before attributing a conflict.

**Return** the writers, interval and operations, observed lock or commit
conflict, retry outcome and the one missing observation that would settle it.
Never infer a safe unlock or rollback from this check.
