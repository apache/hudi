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

# Catalog sync debugger

Use when a table is missing from a catalog or a query sees a stale schema
or partition after a write. Follow the [shared checks](README.md). Get the
engine session's catalog, namespace, table, expected location, first bad
read and corresponding successful write. Ask for the sync exception if any.

## Hudi

Load `changing/catalog-sync`. For MOR also load `concepts/query-types` to
distinguish a read-optimized registration from a snapshot registration.

<!-- TODO(#21205): Add the catalog_lookup.py and sync_validate.py calls and map their fields to the storage comparison. -->

1. Run `catalog_lookup.py` for the fully qualified Hive or Glue identifier.
   Check catalog reachability, permissions, registered location and table
   type. A failed connection or denied lookup cannot show a table is absent.
2. Run `sync_validate.py` for that registration and the expected base path.
   Compare the stored schema and affected partition with their registered
   counterparts, then match the last synced instant to the write timeline.
   If unavailable, request the storage-side facts and sync log. For
   catalog-managed partitions, verify the exact partition values directly
   in Hive Metastore or Glue. Distinguish an absent entry from an access
   error. Without that independent lookup leave registration unverified.
3. Use Spark only to check what this session sees. The Hudi extension can
   resolve `SHOW PARTITIONS` from storage or the metadata table, even when
   the catalog has no partition entry.

```sql
-- Spark table details
DESCRIBE TABLE EXTENDED db.orders;
-- Hudi sync marker
SHOW TBLPROPERTIES db.orders ('last_commit_time_sync');
-- Hudi completion marker
SHOW TBLPROPERTIES db.orders ('last_commit_completion_time_sync');
```

Read the property value. Spark can return the requested key with a
`does not have property` message for a missing marker. Only compare valid
instant values. Compare the requested-time marker to the latest completed
write's requested time and the completion marker separately to the latest
completion. Out-of-order writes can advance only the latter. A missing or
lagging marker alone cannot prove stale metadata. Look for a schema or
partition change that required sync. If an independent catalog lookup
agrees with storage but a long-lived reader disagrees, investigate its
cached metadata. Check the job's sync settings and sync logs separately
from data commit success. Never rerun sync as a diagnostic.

## Iceberg

<!-- TODO(#21298): Add the Iceberg catalog_lookup.py call to compare registration pointers. -->
<!-- TODO(#21299): Show how to call metadata_log_show.py and interpret the visible metadata history. -->

A separate Hudi sync is **not supported for this format**. Load
`iceberg/catalogs` and `iceberg/snapshots-and-metadata`. Use Iceberg
`catalog_lookup.py` for each registration and `metadata_log_show.py` for
metadata history. If unavailable, request the catalog's current metadata
pointer and table UUID for each name. A Spark Iceberg reader can show the
history visible through one registration:

```sql
-- Iceberg metadata history
SELECT timestamp, file, latest_snapshot_id
FROM ice.db.orders.metadata_log_entries ORDER BY timestamp DESC LIMIT 5;
```

Check connectivity first. Compare UUIDs, reference, current pointer and
snapshot lineage across readers and catalogs. Two names can point to
different metadata for one UUID. A newer file on storage may be uncommitted.
Never pick a pointer by modification time or propose re-registration on that basis.

**Return** the registration queried, first observed divergence, the two
values and their sources, and the missing comparison if the cause is open.
