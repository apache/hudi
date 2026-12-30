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

<!--
The introduction, the sections and the order of the entries are written by hand.
The text after " : " on each entry is generated from the topic: its "# " title and
the first three questions of its `answers` header. Edit the topic, not this file,
then run `python validate_knowledge_base.py --write-index`. To add a topic, add
"- `<folder>/<name>` : " to its section and run the same command. CI fails when an
entry is out of date or a topic is missing from this file.
-->

# Knowledge base index

How to use this: before answering a question about how Hudi or Iceberg behaves, find
the topic below and read it. Reason from it, and say which topic the answer came
from. Use general knowledge only when no topic covers the question, and say so.

Status: draft. Statements marked "(to verify)" inside a topic are not yet confirmed.

## Concepts

- `concepts/table-types` : Table types. What is the difference between a copy-on-write and a merge-on-read table? Which query types and table services does each table type have? How is the table type set, and can it be changed later?
- `concepts/timeline` : Timeline. What is the Hudi timeline and what is an instant? What do the action names and the states requested, inflight and completed mean? Where are timeline files stored, and how does table version 6 differ?
- `concepts/file-layout` : File layout. What are file groups, file slices, base files and log files? How do I read a Hudi data file name? Where does an update land on storage for each table type?
- `concepts/keys-and-merging` : Keys and merging. What are the record key, the partition path and the ordering (precombine) field? Which key generator does my table use and which ones exist? Which record wins when two writes carry the same key, and what are the merge modes?
- `concepts/partitioning` : Partitioning. What is partitioning for in Hudi, and should my table be partitioned? What do hive-style partitioning and URL encoding change? How many partitions is too many?
- `concepts/write-operations` : Write operations. What is the difference between upsert, insert and bulk insert? Which operation does my writer use by default? What does each operation leave on the timeline?
- `concepts/query-types` : Query types. What do snapshot, read-optimized, incremental, time travel and CDC queries each return? How do I request each query type in Spark and Flink? How far back can an incremental or time travel query read?

## Table services

- `table-services/overview` : Table services: overview. Which table services does Hudi have and what is each for? Which ones run by default with my writer? How can a table service be run: in the writer, or separately?
- `table-services/compaction` : Compaction. What is compaction and which tables need it? How is compaction turned on for my writer, and what is the default? How do I tell whether compaction is running and keeping up?
- `table-services/clustering` : Clustering. What is clustering for, and how is it different from compaction? How is clustering turned on? Does it run by default? What does a clustering run leave on the timeline and on storage?
- `table-services/cleaning` : Cleaning. What does cleaning do and why does storage not shrink without it? How is cleaning turned on, and how much history does it keep by default? How does cleaning limit time travel and incremental queries?
- `table-services/archival` : Archival. What is archival and why does the active timeline need to stay short? How many instants stay active by default? What blocks archival?
- `table-services/indexing` : Indexing (building an index on an existing table). How do I add an index to an existing table without stopping writes? What does an indexing instant on the timeline mean? What does the indexer need in order to run?
- `table-services/rollback-and-savepoints` : Rollback, savepoint and restore. What happens to a write that failed part way, and who cleans it up? What does a savepoint protect, and what does it cost? How do I take the table back to an earlier commit, and what does that destroy?

## Indexes and the metadata table

- `indexes/metadata-table` : Metadata table. What is the metadata table and what does it hold? Which metadata table partitions are on by default for my writer? How do I tell that the metadata table is out of step with the data table?
- `indexes/read-side` : Read-side indexes. What lets a query skip files or partitions in a Hudi table? Which read-side indexes are on by default, and how do I turn the others on? What must be set on the reader for an index to be used?
- `indexes/write-side` : Write-side indexes. Which index does my writer use to find existing records, and what is the default? Which index type fits my table, and what does each one cost? Can I change the index type on an existing table?

## Writing

- `writing/concurrency-control` : Concurrency control. Do I need a lock provider, and which one? Which settings do I need when two jobs write to the same table? What does a write conflict look like, and is it a problem?
- `writing/schema-evolution` : Schema evolution. Which schema changes does a write accept without any setting? How do I add, rename, drop or retype a column? Why did my write fail with a schema error after the source changed?
- `writing/write-path` : Write path. What steps does a Spark upsert go through, and which step is my job stuck or failing in? What are markers and heartbeats for? What does a crashed write leave behind, and is the table still consistent?
- `writing/writers` : Writers. Which writers can write a Hudi table, and how do their defaults differ? What is the default write operation and table service behaviour for my writer? How do I pass a Hudi config to this writer, and where does it keep its checkpoint?

## Reading

- `reading/read-path-and-skipping` : Read path and data skipping. How does a query on a Hudi table find the files it reads? What has to be enabled for data skipping to take effect, on the write side and on the read side? Why does a query with a selective filter still scan every file?

## Operating

- `operating/before-each-action` : Before each action that changes a table. What must be true before I run compaction, clustering, clean, archival, rollback, savepoint, restore or a repair on this table? Can this action be undone, and how do I confirm it worked? Which Spark SQL procedure performs it?
- `operating/health-signals` : Health signals. Is this table healthy, and which signal says so? How far behind can compaction, cleaning or archival be before it is a problem? Is the metadata table in sync, and is the record index sized correctly?
- `operating/sizing-and-memory` : Sizing parallelism and memory. What are the parallelism settings for a Hudi write on Spark and what are their defaults? How is executor memory divided, and how much of it does Hudi's merge use? A Hudi job ran out of memory. Which kind is it and what is the usual fix?
- `operating/stage-to-phase-map` : Spark stages to Hudi write phases. Which Hudi write phase does this Spark stage belong to? A stage is slow, skewed or out of memory. What does that usually mean for a Hudi write? What evidence do I need from the Spark UI or event log to tell?
- `operating/storage-retention` : Why a table is larger than its live data. Why is the table on storage much larger than its live data? Which of retained versions, replaced files, savepoints, log files, small files, the metadata table or failed writes is taking the space? What reduces each of them, and what does that cost?

## Changing a table

- `changing/catalog-sync` : Catalog sync. What does catalog (metastore) sync do, and do I need it? Which tables does a merge-on-read table register, and which one should a query use? The write succeeded but the query engine cannot see the table or the new data. Why?
- `changing/in-place-changes` : Changing an existing table in place. Can I change the record key, partitioning, table type or index of an existing table? Why does my write fail with "Config conflict" after a config edit? Which settings can I change between writes without touching the table?
- `changing/migration` : Migration. How do I bring an existing Parquet or Hive table into Hudi? What is the difference between metadata-only and full-record bootstrap? How do I move a Hudi table to new keys, partitioning or table type, and cut over safely?
- `changing/table-versions` : Table versions. What is the table version, and how does it relate to the Hudi release I run? What happens to my table when I upgrade the writer, and how do I stop it from upgrading? How do I downgrade a table, and what does the downgrade do to it?

## Designing

- `designing/by-workload` : Design by workload shape. Which table type, index and write operation fit my workload? How should I partition a table for this kind of data? What is the usual mistake for a workload like mine?

## Iceberg

- `iceberg/branches-and-tags` : Iceberg branches and tags. What is the difference between a branch and a tag? How do I keep a snapshot from being expired? How does write-audit-publish work, and how do I publish staged data?
- `iceberg/catalogs` : Iceberg catalogs. What does a catalog do for an Iceberg table, and why does a commit need one? Which catalog types exist and how do they differ? How do I register an existing Iceberg table in a catalog?
- `iceberg/hudi-managed-iceberg` : Hudi-managed Iceberg tables. What is a table that Hudi writes in Iceberg format, and how do I recognize one? Which side decides whether a commit happened, the Hudi timeline or the Iceberg metadata? May I run Iceberg maintenance procedures (rewrite_data_files, expire_snapshots, remove_orphan_files) on it?
- `iceberg/maintenance` : Iceberg table maintenance. What maintenance does an Iceberg table need, and what is each job for? Which Spark procedure runs it, with which options and defaults? Why does storage keep growing, or planning keep slowing, on an Iceberg table?
- `iceberg/partitioning-and-evolution` : Iceberg partitioning and evolution. How is an Iceberg table partitioned, and why is there no partition column in the schema? Can I change the partitioning of an existing table, and what happens to the old files? Which schema changes are safe, and do any of them rewrite data?
- `iceberg/row-level-changes` : Iceberg row-level changes. Does my Iceberg table rewrite files on update and delete, or write delete files? What are position deletes, equality deletes and deletion vectors? Why did reads get slower after many updates or deletes?
- `iceberg/snapshots-and-metadata` : Iceberg snapshots and metadata. What files make up an Iceberg table, and which one is the source of truth? How does a commit work, and what happens when two writers commit at once? Which metadata table do I query to see snapshots, files, manifests or partitions?
- `iceberg/write-properties` : Iceberg write properties. Which Iceberg table properties control file size, compression and write behaviour, and what are the defaults? How are commit retries, isolation level and snapshot retention configured? Where is write behaviour stored for an Iceberg table, compared with Hudi?

## Lists

Topics refer to maintained lists (`lists/failure-patterns`, `lists/compat-matrix`, `lists/table-change-rules` and others). These are built with the tools that read them and are not part of this draft.
