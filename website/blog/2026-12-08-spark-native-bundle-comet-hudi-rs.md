---
title: "Accelerating Hudi on Spark with Native Execution"
excerpt: "Apache Hudi introduces the Hudi Spark native bundle, which accelerates Spark jobs with native execution on Hudi tables through Apache DataFusion Comet and hudi-rs, with no business logic changes. On TPC-DS at 1TB and 10TB, queries run about 2x faster than with the non-native bundle, across Copy-on-Write and Merge-on-Read tables, with the same results."
description: "Apache Hudi introduces the Hudi Spark native bundle, which accelerates Spark jobs with native execution on Hudi tables through Apache DataFusion Comet and hudi-rs, with no business logic changes. On TPC-DS at 1TB and 10TB, queries run about 2x faster than with the non-native bundle, across Copy-on-Write and Merge-on-Read tables, with the same results."
authors: [ethan-guo]
category: deep-dive
image: /assets/images/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/1-cover.png
tags:
- apache spark
- performance
- apache datafusion
- comet
- hudi-rs
- rust
- querying
---

<div style={{ textAlign: 'center' }}>
  <img src="/assets/images/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/1-cover.png" alt="Apache Hudi and Apache DataFusion Comet logos. Accelerating Hudi on Spark with native execution." width="720"/>
</div>

[Apache Hudi](/) introduces the Hudi Spark native bundle, which accelerates [Apache Spark](https://spark.apache.org/)
jobs with native execution on Hudi tables. It brings together
[Apache DataFusion Comet](https://datafusion.apache.org/comet/), which runs most Spark operators natively, and a native
Hudi scan built on [hudi-rs](https://github.com/apache/hudi-rs).

You keep the same Spark and the same application code. The bundle is a drop-in replacement for the non-native bundle (`hudi-spark-bundle`),
and your Spark SQL, DataFrame and PySpark jobs run without business logic changes. Queries and ETL jobs both benefit: joins,
aggregations, sorts and shuffles run in Comet, reads of Hudi tables run in the native scan, and Spark still plans and
schedules every job.

On TPC-DS with Spark 4.1 and tables on Amazon S3, queries run about 2x faster than with the non-native bundle, across
[Copy-on-Write](/docs/table_types#copy-on-write-table) and [Merge-on-Read](/docs/table_types#merge-on-read-table)
tables at 1TB
and 10TB, and return the same results.

<!--truncate-->

## Why Hudi on DataFusion Comet

[Apache Hudi](/docs/overview) is an open data lakehouse platform built for data that changes. Hudi applies
record-level upserts and deletes quickly through [indexes](/docs/indexes), and keeps tables optimized for fast reads with built-in
[table services](/docs/hudi_stack#table-services), including [compaction](/docs/compaction),
[clustering](/docs/clustering) and [cleaning](/docs/cleaning). A [Merge-on-Read](/docs/table_types#merge-on-read-table) table writes updates and deletes to
log files next to the base Parquet files, so ingestion stays fast with low write amplification, and readers merge the log files into
the base files at query time.

[Apache DataFusion Comet](https://datafusion.apache.org/comet/) makes Spark jobs faster without business logic
changes: the same SQL, DataFrame and PySpark code runs on the same cluster, and Comet executes parts of each
query plan in native code. Comet takes the physical plan Spark builds and replaces the operators Comet supports, such as filters, joins, aggregates and shuffles, with vectorized operators over
[Apache Arrow](https://arrow.apache.org/) batches. Most Comet operators run natively in
[Apache DataFusion](https://datafusion.apache.org/), a query engine written in Rust.
Comet automatically detects unsupported features and falls back to the Spark engine.

The Hudi Spark native bundle brings the two together, with one more piece: [hudi-rs](https://github.com/apache/hudi-rs), the
native Rust implementation of Hudi, merges Merge-on-Read log files inside Comet, while Comet's own Parquet reader
reads the base files.

## Quick start

Put the Hudi Spark native bundle jar (`hudi-spark-native-bundle`, one per Spark version) in place of
`hudi-spark-bundle`, and turn on Comet and the native Hudi scan:

```bash
export HUDI_JAR="/path/to/hudi-spark4.1-native-bundle_2.13-VERSION.jar"

spark-shell --jars $HUDI_JAR \
  --conf spark.driver.extraClassPath=$HUDI_JAR \
  --conf spark.executor.extraClassPath=$HUDI_JAR \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog \
  --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
  --conf spark.plugins=org.apache.spark.CometPlugin \
  --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager \
  --conf spark.memory.offHeap.enabled=true \
  --conf spark.memory.offHeap.size=16g \
  --conf spark.comet.nativeLoadRequired=true \
  --conf spark.comet.convert.parquet.enabled=true \
  --conf spark.comet.scan.hudi.enabled=true
```

The first four `--conf` lines after the class path are the usual Hudi settings. Comet loads the Comet plugin and shuffle manager from the class path, so the
bundle jar goes on `extraClassPath` as well as `--jars`. The Comet plugin registers Comet's SQL extension. `spark.comet.scan.hudi.enabled=true` turns on the native Hudi scan.

The Hudi Spark native bundle is available starting with Hudi 2.0, for Spark 3.4, 3.5, 4.0 and 4.1. It needs Java 17
or later and Linux with glibc on `amd64` or `aarch64`.

<details>
<summary>Build the native bundle from source</summary>

With JDK 17 and a Rust toolchain, on the Linux platform you run on. For Spark 4.1:

```bash
git clone https://github.com/apache/hudi.git && cd hudi
export JAVA_HOME=/path/to/jdk-17

# 1. Comet with the native Hudi scan, installed into the local Maven repository
COMET_SPARK_PROFILE=spark-4.1 packaging/hudi-spark-native-bundle/comet/build_comet.sh

# 2. The native bundle, against that Comet build
COMET_VERSION=$(grep '^COMET_VERSION=' packaging/hudi-spark-native-bundle/comet/COMET_PIN | cut -d= -f2)
mvn clean package -DskipTests -Dspark4.1 -Dscala-2.13 \
  -Dcomet.hudi.build -Ddatafusion.comet.version="$COMET_VERSION" \
  -pl packaging/hudi-spark-native-bundle -am
```

The jar is `packaging/hudi-spark-native-bundle/target/hudi-spark4.1-native-bundle_2.13-<version>.jar`.

</details>

Queries and jobs need no business logic changes. To check that a query reads natively, run the query and look for
`CometHudiNativeScan` in `df.queryExecution.executedPlan` (for example, TPC-DS q96 over a Merge-on-Read table on
Amazon S3):

```text
CometColumnarToRow
+- CometHashAggregate [count#39693L], [Final], [count(1)]
   +- CometExchange SinglePartition, ENSURE_REQUIREMENTS, CometNativeShuffle
      +- CometHashAggregate [Partial], [partial_count(1)]
         +- CometProject
            +- CometBroadcastHashJoin [ss_store_sk#2005], [s_store_sk#1812], Inner, BuildRight
               :- CometProject [ss_store_sk#2005]
               :  +- CometBroadcastHashJoin [ss_sold_time_sk#1999], [t_time_sk#2088], Inner, BuildRight
               :     :- ...
               :     :  +- CometFilter [ss_sold_time_sk#1999, ss_hdemo_sk#2003, ss_store_sk#2005, ss_sold_date_sk#2022], ...
               :     :     +- CometHudiNativeScan [ss_sold_time_sk#1999, ss_hdemo_sk#2003, ss_store_sk#2005, ss_sold_date_sk#2022], s3a://<bucket>/tpcds/store_sales
               :     +- CometBroadcastExchange [t_time_sk#2088]
               :        +- ...
               +- CometBroadcastExchange [s_store_sk#1812]
                  +- ...
```

Every operator in the q96 plan runs in Comet. The scans, filters, joins, the shuffle and both aggregation stages run in
native code, the broadcasts move Arrow batches, and only the final row returns to Spark.

The native Hudi scan reads:

- **Tables:** Copy-on-Write tables at table version 6, 8 or 9 (written by Hudi 0.14, 0.15 and 1.0 to 1.2), and
  Merge-on-Read tables at table version 8 or 9 (Hudi 1.0 to 1.2). Tables at version 10, which Hudi 2.0 writes by
  default, are read by Hudi's JVM reader.
- **Queries:** [snapshot, read-optimized](/docs/table_types#query-types) and
  [time-travel](/docs/sql_queries#time-travel-query) queries, with partition pruning,
  [data skipping](/docs/performance#data-skipping) and dynamic partition pruning.
- **Storage:** Amazon S3, Azure Data Lake Storage and local disk.

The [Hudi Spark native bundle docs](/docs/next/quick-start-guide#spark-native-bundle) cover memory sizing, the native
scan settings, the current list of what the native scan reads or leaves to the JVM, and how to see why a scan stayed
on the JVM.

## How it works

Spark still runs the query: the Spark driver plans the query, and the Spark executors run the query's tasks. On the driver, Comet rewrites Spark's physical plan, and inside
each task, most of the work runs in Comet's native library:

<div style={{ textAlign: 'center' }}>
  <img src="/assets/images/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/3-how-it-works.png" alt="How the Hudi Spark native bundle runs a query. On the Spark driver, Spark plans the query; 1, Hudi plans the read from the timeline, prunes partitions and files and picks the file slices; 2, Comet takes over the plan, and the Hudi scan becomes a native scan. Spark sends tasks, each with its file slices, to the executors. On the executor, the Spark task runs the native plan, and anything unsupported falls back to Hudi's JVM reader. In native code, 3, Comet's Parquet reader reads file slices with only a base file, and hudi-rs reads file slices with log files and merges the updates and deletes into the base file; 4, their Arrow batches flow into Comet operators for filters, joins, aggregations, shuffles and sorts. The Hudi table holds the timeline, Parquet base files and log files." width="560"/>
</div>

1. **Hudi plans the read.** On the driver, nothing changes: Hudi reads the timeline, prunes
   partitions and files, and picks the file slices of the snapshot.
2. **The Hudi scan joins Comet's native plan.** Hudi plugs into Comet's contrib API, so when Comet rewrites the plan,
   the Hudi scan becomes a native scan. Spark packs the file slices into tasks with Spark's own
   split sizing.
3. **Each file slice is read natively.** A file slice with only a base file goes to Comet's Parquet reader. A file
   slice with log files goes to hudi-rs, which merges the updates and deletes into the base file by record position,
   or by record key for log records written without positions.
4. **Comet's operators run on the Arrow batches.** The batches from both readers flow straight into Comet's
   operators. Where batches cross back to the JVM, the Arrow C Data Interface hands over the memory instead of
   copying the batches.

Step 3 is where the native bundle differs from Comet alone. Comet reads plain Parquet tables natively, but not Hudi
tables: with Comet alone, Hudi's JVM reader decodes every batch on the JVM, and Comet copies each batch from JVM memory
into native memory before Comet's operators run. The native Hudi scan removes the JVM decode and the copy, so the read
path runs natively too, and the query gets a second, large speedup on top of what Comet's operators give.

<div style={{ textAlign: 'center' }}>
  <img src="/assets/images/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/2-scan-path.png" alt="Two paths from the base and log files of a Hudi table to the same Comet operators in Rust. Spark with Comet: the Hudi reader on the JVM decodes Parquet and merges log files, then every batch is copied from JVM memory into native Arrow memory. Native bundle: the native Hudi scan in Rust reads base files with Comet's Parquet reader and merges log files with hudi-rs, and Arrow batches flow straight into the Comet operators." width="1000"/>
</div>

For a Merge-on-Read file slice, hudi-rs merges the log records into the base file rows by position:

<div style={{ textAlign: 'center' }}>
  <img src="/assets/images/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/4-mor-merge.png" alt="A base file with orders 101 to 108 at positions 0 to 7, plus log files with an update at position 2, a delete at position 5 and an update at position 6. hudi-rs merges them by position into an Arrow batch where rows 2 and 6 carry the new values and row 5 is removed. Only rows with a log record change. Writers since Hudi 1.0 record each log record's position in the base file; older logs merge by record key. A file slice without log files skips hudi-rs and goes to Comet's Parquet reader." width="1000"/>
</div>

Each executor also keeps opened tables, keyed by the table's timeline snapshot, so the tasks after the first skip loading
the table again.

## Performance on TPC-DS

We ran the 103 TPC-DS queries on Spark 4.1 in three modes, on the same cluster, tables and bundle jar:

- **Spark**: the same as the non-native bundle (`hudi-spark-bundle`): Hudi's JVM reader, no Comet.
- **Spark + Comet**: Comet runs the operators; the Hudi scan stays on the JVM.
- **Native bundle**: Comet runs the operators, and the Hudi scan runs natively.

The tables are on Amazon S3, at 1TB and 10TB: Copy-on-Write, and Merge-on-Read with 2% or 20% of the
records updated and 2% deleted after the initial load, and no compaction.

<div style={{ textAlign: 'center' }}>
  <img src="/assets/images/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/5-tpcds-totals.svg" alt="Total time of the 103 TPC-DS queries on Spark 4.1, in seconds, lower is faster. Spark, Spark with Comet, native bundle. 1TB Copy-on-Write: 1,243, 898, 599, 52% less time, 2.07x faster. 1TB Merge-on-Read, 2% updates: 1,309, 981, 614, 53% less, 2.13x. 1TB Merge-on-Read, 20% updates: 2,300, 3,666, 1,132, 51% less, 2.03x. 10TB Copy-on-Write: 9,398, 6,630, 4,773, 49% less, 1.97x. 10TB Merge-on-Read, 2% updates: 9,447, 6,767, 5,126, 46% less, 1.84x. 10TB Merge-on-Read, 20% updates: 21,788, 36,714, 9,699, 55% less, 2.25x." width="918"/>
</div>

What the numbers show:

- **Scale.** The speedup holds from 1TB to 10TB: 1.8x to 2.2x at 10TB across the three tables, against 2.0x to
  2.1x at 1TB.
- **The native scan adds a second gain on top of Comet.** On Copy-on-Write and on Merge-on-Read with 2% updated,
  Comet alone is
  1.3x to 1.4x faster than Spark, and reading the Hudi scan natively as well makes the queries 1.8x to 2.1x
  faster.
- **Merge-on-Read reads almost as fast as Copy-on-Write when updates are few.** With 2% updated,
  the native bundle reads the 1TB Merge-on-Read tables in 614 s, 3% more than the 599 s for Copy-on-Write, and in 7%
  more time at 10TB.
- **Heavier updates.** With 20% of the records updated, the native bundle is still 2.0x faster than
  Spark at 1TB and 2.2x faster at 10TB. More of each scan is merging: decoding the log blocks, which store records row by row in Avro, and
  merging the log records into the base file rows take about half of the scan's CPU, against 20% to 30% at 2% updated.
   Comet alone is slower than
Spark on the 20% updated tables (3,666 s against 2,300 s at 1TB, and 36,714 s against 21,788 s at 10TB): the JVM merge
  path is not what Comet accelerates, and the JVM reader's output is copied into Arrow, which the native bundle avoids.

The next chart shows how the time saved is spread across the 103 queries for each table and scale:

<div style={{ textAlign: 'center' }}>
  <img src="/assets/images/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/6-tpcds-per-query.svg" alt="Distribution of the query time saved, absolute in seconds and relative to the Spark query time: cumulative distributions of the time each of the 103 TPC-DS queries saves with the native bundle against Spark, on Spark 4.1, for Copy-on-Write and Merge-on-Read with 2% and 20% updates, at 1TB and 10TB. Median relative query time saved: 48%, 51% and 50% at 1TB; 49%, 41% and 54% at 10TB." width="918"/>
</div>

<!-- per-query-table:start -->

Per-query times for all three modes are in [tpcds-per-query.csv](/assets/blog/2026-12-08-spark-native-bundle-comet-hudi-rs/tpcds-per-query.csv).

<!-- per-query-table:end -->

- **Almost every query is faster.** At 1TB, 98 of the 103 queries are faster on Copy-on-Write, 102 on Merge-on-Read
  with 2% updated and 101 with 20% updated; at 10TB, 98, 94 and 102. The median per-query saving is 48% to 51% of the query time at 1TB (1.9x to 2.0x)
  and 41% to 54% at 10TB (1.7x to 2.2x). The longest queries save the most seconds: q23b goes from 87 s to 30 s at 1TB (2.9x), and
  from 932 s to 291 s at 10TB on Copy-on-Write (3.2x).
- **The slower queries.** At 1TB, the few slower queries are short ones that lose a second or two, such as q44 on
  Copy-on-Write (4.1 s to 4.5 s) and q12 on Merge-on-Read with 20% updated (1.6 s to 3.6 s), where fixed per-query
  costs outweigh the gain. At 10TB, q72 takes about twice as long as on Spark (72.9 s to 149.2 s on Copy-on-Write),
  and q72 is as slow
  with Comet alone (160.0 s): Comet's join is slower than Spark's on q72 at this scale, and the native scan does not
  change that. q14a and q14b at 10TB are bound by a very large sort in a semi join, where Comet's operators are
  not yet faster than Spark's; the native scan still saves time against Comet alone.
- **Most of the plan runs natively.** Across the 103 queries at 1TB, 99.7% of the operators run in Comet with the
  native bundle and 90% run in native code, all 683 table scans included. With Comet alone, 77% run in native code,
  because every Hudi scan runs on the JVM and the scan output is copied into native memory. The rest are Comet's broadcast
  exchanges, which move Arrow batches on the JVM, and 15 Spark operators.

<details>
<summary>How we measured</summary>

- **Cluster:** Amazon EKS, 10 executors on m8gd.4xlarge instances (16 vCPUs, 64 GiB memory), one executor per node,
  16 cores each, 1000 shuffle partitions.
- **Memory:** the same total per executor in every mode. Spark: 50,000 MiB heap. Spark + Comet and the native bundle:
  8,000 MiB heap and 42,000 MiB off-heap, where native operators run. 9,400 MiB memory overhead in every mode.
- **Software:** Spark 4.1.4 on Java 17, Hudi built from master at
  [`8942ef1`](https://github.com/apache/hudi/commit/8942ef14335ac7217fb803b4a4e10ddf1ce0df60) with Comet 1.2.0 and the native Hudi scan,
  plus Comet and DataFusion fixes that are not yet in a Comet release.
  The same `hudi-spark4.1-native-bundle_2.13` jar in all three modes; the modes differ only in Spark settings.
- **Tables:** TPC-DS written by Hudi on Amazon S3 at table version 9. Merge-on-Read tables:
  [commit-time ordering](/docs/record_merger#merge-modes); a
  bulk insert, then two upsert commits (1% of the records each for 2% updated, 10% each for 20%) and two delete
  commits (1% each), with no compaction. At 10TB with 20% updated, 72% of the 39,946 file groups carry log files.
- **Settings:** Comet's tuned settings for TPC-DS in both Comet modes (`spark.comet.exec.forceShuffledHashJoin=true`,
  `spark.comet.exec.memoryPool=greedy_unified`, `spark.comet.shuffle.compression.codec=zstd`, Comet shuffle on).
  Dynamic partition pruning on and ANSI mode off in every mode. Hudi's column-stats data skipping off in every mode;
  column stats prune nothing on the TPC-DS queries.
- **Runs:** 1TB is warm: a warm-up round, then 2 timed rounds, averaged per query. 10TB is cold: 1 round.
- **Validation:** every query's result compared with the TPC-DS reference answers (Copy-on-Write) or with Spark's
  result (Merge-on-Read), in every mode, and the native bundle returns the same results as Spark.
- **Native coverage:** operators counted in each query's executed plan at 1TB (final adaptive plan, subqueries
  included), not counting the conversion that returns each query's result to Spark.

</details>

## Built in the open

The native scan plugs into Comet's contrib API and reads through hudi-rs. The reader improvements the native scan needed landed
in hudi-rs, where the improvements speed up every engine hudi-rs serves. We are working with the Apache DataFusion Comet community to upstream the changes, so that Hudi
support ships with Comet itself and the native bundle pairs a stock Comet release with Hudi.

Try the native bundle on your tables and tell us what you find, in the Apache Hudi community on [Slack](/slack/),
[GitHub](https://github.com/apache/hudi/issues), [LinkedIn](https://www.linkedin.com/company/apache-hudi),
[X](https://x.com/apachehudi) and the [dev@hudi.apache.org mailing list](mailto:dev@hudi.apache.org).
