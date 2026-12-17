---
title: Spark Declarative Pipelines
description: Build Hudi streaming tables and materialized views with Spark Declarative Pipelines.
keywords: [hudi, spark, declarative pipelines, streaming tables, materialized views]
---

Use a **streaming table** to apply new input to a Hudi table on each pipeline run. Use a **materialized view** to replace a Hudi table with the current result of a batch query. Spark Declarative Pipelines (SDP) runs the flows in dependency order and manages their checkpoints. Hudi commits the writes and merges records by key.

This example reads order events from JSON files, keeps the latest status of each order in a Hudi streaming table, and counts orders by status in a materialized view.

## Start Spark Connect

Use Spark 4.1.1 and Java 17. The Hudi 1.3.0 Spark 4.1 bundle for Scala 2.13 includes the pipelines integration. Install the matching PySpark client, point `SPARK_HOME` at the Spark 4.1.1 installation, and start the server in its own terminal.

```bash
python -m pip install 'pyspark[pipelines,connect]==4.1.1'
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' \
  --packages org.apache.hudi:hudi-spark4.1-bundle_2.13:1.3.0 \
  --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar \
  --conf spark.sql.warehouse.dir=file:///tmp/hudi-orders/warehouse \
  --conf spark.connect.grpc.binding.address=127.0.0.1 \
  --class org.apache.spark.sql.connect.service.SparkConnectServer
```

The bundle, catalog, session extension, and storage credentials belong on the server. The local example uses one machine and a fresh `/tmp/hudi-orders` directory. On a cluster, use persistent storage accessible to the server and executors for the input, warehouse, and pipeline checkpoints.

For development from the Hudi 1.3.0-SNAPSHOT source tree, build the bundle from the repository root. In the server command above, replace `--packages` and its coordinate with `--jars "$HUDI_BUNDLE"`.

```bash
mvn package -Pjava17 -Dspark4.1 -Dscala-2.13 -DskipTests -Dgpg.skip \
  -am -pl packaging/hudi-spark-bundle
export HUDI_BUNDLE="$PWD/packaging/hudi-spark-bundle/target/hudi-spark4.1-bundle_2.13-1.3.0-SNAPSHOT.jar"
```

## Define the pipeline

In a project directory, create `spark-pipeline.yml`, `source.py`, and `orders.sql`. The YAML file tells Spark where to find the definitions, register the tables, and store checkpoints:

```yaml
name: orders_pipeline
catalog: spark_catalog
database: default
storage: file:///tmp/hudi-orders/checkpoints
libraries:
  - glob:
      include: source.py
  - glob:
      include: orders.sql
```

In `source.py`, declare a streaming input with an explicit schema. The temporary view makes it available to the SQL flows in the same pipeline:

```python
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.active()

@dp.temporary_view
def order_events():
    return (spark.readStream
            .schema("id INT, revision BIGINT, status STRING")
            .json("file:///tmp/hudi-orders/input"))
```

In `orders.sql`, declare one writer per Hudi target. The first flow keys orders by `id`. A larger `revision` wins over an older update, even if the older event arrives later. A cancellation sets the boolean input column `_hoodie_is_deleted` to true, which deletes that key when the event wins the ordering comparison. The second flow reads the resulting snapshot and recomputes the counts:

```sql
SET spark.hoodie.datasource.write.operation=upsert;

CREATE STREAMING TABLE orders USING hudi
TBLPROPERTIES (
  'type' = 'cow',
  'primaryKey' = 'id',
  'orderingFields' = 'revision',
  'hoodie.record.merge.mode' = 'EVENT_TIME_ORDERING'
)
AS SELECT id, revision, status, status = 'cancelled' AS _hoodie_is_deleted
FROM STREAM order_events;

CREATE MATERIALIZED VIEW orders_by_status USING hudi
TBLPROPERTIES ('type' = 'cow')
AS SELECT status, count(*) AS order_count
FROM orders
GROUP BY status;
```

The `upsert` setting is still in scope for `orders_by_status`. Each materialized-view refresh replaces the table contents with the full query result regardless of the streaming write operation.

### Run and inspect the result

In the project directory, create the first input file and run the pipeline:

```bash
mkdir -p /tmp/hudi-orders/input
cat > /tmp/hudi-orders/input/first.json <<'JSON'
{"id":1,"revision":1,"status":"placed"}
{"id":2,"revision":1,"status":"placed"}
JSON
spark-pipelines run --spec spark-pipeline.yml --remote sc://127.0.0.1:15002
```

The first run produces two orders with status `placed`. Add a file to ship order 1 and cancel order 2, then run the same pipeline again:

```bash
cat > /tmp/hudi-orders/input/second.json <<'JSON'
{"id":1,"revision":2,"status":"shipped"}
{"id":2,"revision":2,"status":"cancelled"}
JSON
spark-pipelines run --spec spark-pipeline.yml --remote sc://127.0.0.1:15002
```

Query the tables from a Python client connected to the same server. Refresh the catalog entries if the client also queried a previous run:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
spark.catalog.refreshTable("default.orders")
spark.catalog.refreshTable("default.orders_by_status")
spark.sql("SELECT id, revision, status FROM default.orders").show()
spark.sql("SELECT status, order_count FROM default.orders_by_status").show()
```

The streaming table now contains only order 1 at revision 2. The view contains one row, `(shipped, 1)`. The old `placed` group disappears when Spark refreshes the view.

### Append or chain a streaming table

For append-only ingestion, use `insert` to retain the order versions the flow observes, including multiple rows with the same key. Append this block after the two definitions above in `orders.sql`. Each flow captures the write operation in effect at its definition, so `orders` keeps `upsert` and `observed_orders` uses `insert`.

```sql
SET spark.hoodie.datasource.write.operation=insert;

CREATE STREAMING TABLE observed_orders USING hudi
TBLPROPERTIES ('type' = 'cow', 'primaryKey' = 'id', 'orderingFields' = 'revision')
AS SELECT id, revision, status FROM STREAM orders;
```

`FROM STREAM orders` reads the latest state of each changed key in the incremental range. Several updates to a key can yield one row, and an upstream hard delete produces no downstream delete event.

Setting `hoodie.datasource.query.incremental.format=cdc` in pipeline or flow SQLConf does not enable change data capture (CDC) on this internal read in Spark 4.1.1. Hudi selects CDC from explicit reader options, which Spark can discard between pipeline datasets. To process every cancellation, read `STREAM order_events` directly and derive the `_hoodie_is_deleted` marker from `status` as in the `orders` flow.

## Configuration

Use SQL `TBLPROPERTIES` (Python `table_properties`) for persistent table settings. Choose `type='cow'` for Copy On Write or `type='mor'` for Merge On Read. For a keyed upsert, set `primaryKey` to a non-null key column and `orderingFields` to the ordering column. The example selects `EVENT_TIME_ORDERING` so that a late update or delete with a lower revision cannot replace a newer row. A keyless aggregate materialized view can omit both fields. See [Table Types](table_types.md) and [Record Merger](record_merger.md).

For write options, add the `spark.` prefix to the Hudi option name. Set it before the SQL flow with `SET`, or pass it in `spark_conf` on a Python `@dp.table` decorator. The sink captures these settings when the flow is constructed. Explicit writer or storage options take precedence, followed by the flow setting, then the Hudi default. The streaming write operation defaults to `upsert`. The same option precedence applies to direct [Structured Streaming writes](writing_tables_streaming_writes.md).

Two Hudi streaming **source** options control how a downstream flow consumes an upstream Hudi table. Set them under `configuration` in the pipeline YAML or in the reading flow's Spark configuration. Spark 4.1.1 can discard explicit reader options on reads between datasets in the same pipeline.

| Pipeline or flow setting | Default | When to use it |
| --- | --- | --- |
| `spark.hoodie.datasource.read.streaming.max.commits.per.trigger` | Unset (unbounded) | Set a positive integer to drain a backlog over several micro-batches. The limit counts completed writes. Commits sharing a completion timestamp stay together. A triggered run drains up to its initial end offset. Snapshot recovery still reads a full snapshot in one batch. |
| `spark.hoodie.datasource.read.streaming.recovery.strategy` | `FAIL` | Choose what to do if a saved offset becomes unreadable or the upstream table is overwritten or recreated. See [Restart, recovery, and full refresh](#restart-recovery-and-full-refresh) for the three policies. |

For example, add this block to `spark-pipeline.yml` to read up to five commits per micro-batch under normal conditions. Restart the flow to pick up a changed setting.

```yaml
configuration:
  spark.hoodie.datasource.read.streaming.max.commits.per.trigger: "5"
```

## Restart, recovery, and full refresh

- **Ordinary restart.** Run the same pipeline with the same storage root and sink checkpoint identifier. Spark resumes the streaming table from its checkpoint, and Hudi can recognize an already committed batch. Deleting only the checkpoint can restart batch numbering at zero and cause Hudi to skip new input.
- **Unusable source checkpoint.** The default `FAIL` stops the flow. Leave `spark.hoodie.datasource.write.streaming.ignore.failed.batch` at its default of `false` so the sink reports the failure to Spark. Keep the upstream cleaner and timeline retention windows long enough for the slowest consumer. If the required history has expired, rebuild affected targets and checkpoints together. See [Cleaning](cleaning.md).
- **Explicit recovery.** `READ_UPTO_LATEST_COMMIT` replays the full snapshot at Spark's recorded batch end if that snapshot is still readable. An append target can receive duplicates, and an upsert target can retain keys deleted upstream. `READ_LATEST` skips the unread range and resumes with future changes. Choose it only if losing that range is acceptable. Return to `FAIL` after recovery.
- **Full refresh.** Stop affected consumers and ensure the original input can be replayed. To rebuild the whole pipeline, run `spark-pipelines run --spec spark-pipeline.yml --remote sc://127.0.0.1:15002 --full-refresh-all`. Rebuild external downstream targets and checkpoints in dependency order. Refreshing a Hudi materialized view or fully refreshing a streaming table physically purges the target and its Hudi history, including savepoints. Readers may see an empty or partially rebuilt table. If refresh fails after the purge, fix the cause and rerun from the source.

For other dataset and flow declarations, see the [Spark Declarative Pipelines programming guide](https://spark.apache.org/docs/4.1.1/declarative-pipelines-programming-guide.html).
