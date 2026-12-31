# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Run SQL round trips on temporary tables with Spark 3.5 and Hive support.

    spark-submit --master 'local[2]' --jars "$HUDI_BUNDLE" spark_fixtures.py

For Iceberg coverage, add its runtime jar to --jars and pass --iceberg to the script.
"""

import itertools
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from test_design_migration import invoke, resume, tool_rows


def round_trip(spark, tool, args):
    return resume((tool, *args), lambda sql: [row.asDict() for row in spark.sql(sql).collect()])


def check_source(spark, root):
    spark.sql("CREATE TABLE orders (id BIGINT, ts TIMESTAMP, region STRING) USING parquet PARTITIONED BY (region)")
    spark.sql("INSERT INTO orders SELECT id, timestamp_micros(1700000000123456L + id), "
              "concat('region', cast(id % 2 AS STRING)) FROM range(8)")
    source = root / "orders"
    files = list(source.rglob("*.parquet"))
    local_summary = tool_rows("source_table_assess", "--parquet", source, "--target", "hudi")[0]
    mapped = tool_rows("schema_map", "--schema", "-", "--target", "iceberg", stdin=local_summary["schema"])
    assert next(row["targetType"] for row in mapped if row["column"] == "ts") == "timestamptz"
    local_keys = tool_rows("key_profile", "--parquet", source, "--key", "id", "--key", "region")[0]
    for table, provider in [("orders", "parquet"), ("hive_orders", "hive")]:
        if provider == "hive":
            spark.sql(f"CREATE TABLE hive_orders (id BIGINT, ts TIMESTAMP) PARTITIONED BY (region STRING) "
                      f"STORED AS PARQUET LOCATION '{source.as_uri()}'")
            spark.sql("MSCK REPAIR TABLE hive_orders")
        location = ["--location", source.as_uri()] if provider == "hive" else []
        summary = round_trip(spark, "source_table_assess", ["--table", table, "--target", "hudi", *location])
        assert summary["format"] == provider and summary["partitions"] == ["region"], summary
        assert summary["fileCount"] == len(files) and summary["sizeBytes"] == sum(f.stat().st_size for f in files)
        assert not summary["blockers"], summary
        for field in ("partitions", "sizeBytes", "fileCount", "blockers"):
            assert summary[field] == local_summary[field], (summary, local_summary)
        assert [(f["name"], f["type"]) for f in summary["schema"]] == [
            (f["name"], f["type"]) for f in local_summary["schema"]]
        profile = round_trip(spark, "key_profile", ["--table", table, "--key", "id", "--key", "region"])
        assert profile["unique"] and profile["rowCount"] == profile["cardinality"] == 8
        assert profile == local_keys
    spark.sql("CREATE TEMP VIEW duplicates AS SELECT * FROM VALUES "
              "(1, 'a'), (1, 'a'), (1, 'b'), (1, NULL) t(id, region)")
    profile = round_trip(spark, "key_profile", ["--table", "duplicates", "--key", "id", "--key", "region"])
    assert [profile[k] for k in ("rowCount", "cardinality", "nullKeyRows", "duplicateRows", "unique")] == [
        4, 2, 1, 1, False]
    print("PASS Parquet and Hive source assessment, composite keys and nulls", flush=True)


def check_hudi(spark, root, version, kind, partitioned):
    name = f"orders_{version}_{kind}_{int(partitioned)}"
    path = str(root / name)
    opts = {
        "hoodie.table.name": name,
        "hoodie.write.table.version": str(version),
        "hoodie.datasource.write.table.type": kind,
        "hoodie.datasource.write.operation": "insert",
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.partitionpath.field": "region" if partitioned else "",
        "hoodie.metadata.enable": "false",
        "hoodie.insert.shuffle.parallelism": "1",
    }
    if not partitioned:
        opts["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    spark.table("orders").write.format("hudi").options(**opts).mode("overwrite").save(path)
    hudi = spark._jvm.org.apache.hudi
    conf = hudi.storage.hadoop.HadoopStorageConfiguration(spark.sparkContext._jsc.hadoopConfiguration())
    meta = hudi.common.table.HoodieTableMetaClient.builder().setConf(conf).setBasePath(path).build()
    props = dict(meta.getTableConfig().getProps())
    assert int(props["hoodie.table.version"]) == version and props["hoodie.table.type"] == kind
    assert bool(props.get("hoodie.table.partition.fields")) == partitioned
    spark.sql(f"CREATE TABLE {name} USING hudi LOCATION '{(root / name).as_uri()}'")
    result = validate(spark, name, "hudi")
    assert result["outcome"] == "sample_matches", result
    args = ("migration_validate", "--local", "--format", "hudi", "--source", root / "orders", "--target", path,
            "--column", "id", "--column", "region", "--column", "ts")
    if version == 10:  # hudi 0.7.0 reads versions 6, 8 and 9.
        invoke(*args, error="CAPABILITY_NOT_AVAILABLE")
    else:
        assert tool_rows(*args) == [result]
    print(f"PASS {name}", flush=True)


def validate(spark, target, fmt):
    result = round_trip(spark, "migration_validate", [
        "--source", "orders", "--target", target, "--format", fmt,
        "--column", "id", "--column", "region", "--column", "ts",
    ])
    assert result["sourceCount"] == 8 and result["sourceSampleRows"] == 8, result
    return result


def exercise(spark, root, iceberg):
    check_source(spark, root)
    spark.sql("CREATE TABLE incorrect USING parquet AS SELECT id, region, ts + INTERVAL 1 MICROSECOND AS ts FROM orders")
    result = validate(spark, "incorrect", "parquet")
    assert result["sourceOnlySampleRows"] == result["targetOnlySampleRows"] == 8, result
    if iceberg:
        spark.sql("CREATE TABLE local.db.migrated USING iceberg AS SELECT * FROM orders")
        assert validate(spark, "local.db.migrated", "iceberg")["outcome"] == "sample_matches"
        print("PASS Iceberg migration", flush=True)
    for case in itertools.product((6, 8, 9, 10), ("COPY_ON_WRITE", "MERGE_ON_READ"), (False, True)):
        check_hudi(spark, root, *case)


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        warehouse = root / "warehouse"
        session = (SparkSession.builder.appName("design-migration-tests")
                   .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                   .config("spark.sql.parquet.outputTimestampType", "INT96")
                   .config("spark.sql.warehouse.dir", warehouse.as_uri())
                   .config("spark.hadoop.fs.defaultFS", "file:///")
                   .config("spark.hadoop.hive.metastore.uris", "")
                   .config("spark.hadoop.javax.jdo.option.ConnectionDriverName", "org.apache.derby.jdbc.EmbeddedDriver")
                   .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                           f"jdbc:derby:{root}/metastore_db;create=true")
                   .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
                   .config("spark.sql.catalog.local.type", "hadoop")
                   .config("spark.sql.catalog.local.warehouse", (root / "iceberg").as_uri())
                   .enableHiveSupport().getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            exercise(session, warehouse, "--iceberg" in sys.argv)
        finally:
            session.stop()
