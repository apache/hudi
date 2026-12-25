#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Compare the offline review cases with Hudi and exercise real Spark tables."""

import itertools
import tempfile
from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession
from pyspark.sql.utils import IllegalArgumentException

from test_config_tools import KEYGEN, PARTITION, RECORD, TYPE, VERSION, concurrency_cases, findings, spark_cases


def properties(spark, values):
    props = spark._jvm.java.util.Properties()
    for key, value in values.items():
        props.setProperty(key, value)
    return props


def check_spark_validation(spark):
    hudi = spark._jvm.org.apache.hudi
    session = spark.newSession()
    checks = 0
    for sensitive in (False, True):
        session.conf.set("spark.sql.caseSensitive", sensitive)
        for key, writer, table, conflict in spark_cases(sensitive):
            stored = hudi.common.table.HoodieTableConfig()
            stored.getProps().putAll(properties(spark, table))
            params = hudi.util.JavaScalaConverters.convertJavaPropertiesToScalaMap(properties(spark, writer))
            try:
                hudi.HoodieWriterUtils.validateTableConfig(session._jsparkSession, params, stored)
                rejected = False
            except Py4JJavaError as error:
                if "Config conflict" not in str(error.java_exception):
                    raise
                rejected = True
            props = {**writer, "spark.sql.caseSensitive": str(sensitive).lower()}
            actual = ("CONTRADICTION", key) in findings(props, table)
            assert actual == rejected == conflict, (props, table, actual, rejected, conflict)
            checks += 1
    print(f"PASS {checks} Spark validation cases", flush=True)


def check_concurrency(spark):
    """Use the builder so automatic adjustments run before validation."""
    cases = concurrency_cases()
    with tempfile.TemporaryDirectory() as directory:
        for writer, conflict_key in cases:
            builder = spark._jvm.org.apache.hudi.config.HoodieWriteConfig.newBuilder()
            try:
                builder.withPath(directory).forTable("orders").withProps(properties(spark, writer)).build()
                rejected = False
            except (IllegalArgumentException, Py4JJavaError) as error:
                if not any(m in str(error) for m in ("early conflict detection", "Non-blocking concurrency")):
                    raise
                rejected = True
            actual = any(code == "CONTRADICTION" for code, _ in findings(writer))
            assert actual == rejected == bool(conflict_key), (writer, actual, rejected, conflict_key)
    print(f"PASS {len(cases)} concurrency cases", flush=True)


def check_table(spark, version, table_type, partitioned):
    name = f"orders_{version}_{table_type}_{int(partitioned)}"
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory) / name)
        writer = {
            "hoodie.table.name": name,
            "hoodie.write.table.version": str(version),
            "hoodie.datasource.write.table.type": table_type,
            RECORD: "id",
            PARTITION: "region" if partitioned else "",
            "hoodie.datasource.write.operation": "insert",
            "hoodie.metadata.enable": "false",
            "hoodie.insert.shuffle.parallelism": "1",
        }
        if not partitioned:
            writer[KEYGEN] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
        data = spark.range(2).selectExpr("id", "cast(id as string) as region", "id as ts")
        data.write.format("hudi").options(**writer).mode("overwrite").save(path)

        # Read the persisted configuration independently of the tool.
        hudi = spark._jvm.org.apache.hudi
        conf = hudi.storage.hadoop.HadoopStorageConfiguration(spark.sparkContext._jsc.hadoopConfiguration())
        meta = hudi.common.table.HoodieTableMetaClient.builder().setConf(conf).setBasePath(path).build()
        table = dict(meta.getTableConfig().getProps())
        assert int(table[VERSION]) == version, table
        assert table[TYPE] == table_type, table
        assert bool(table.get("hoodie.table.partition.fields")) == partitioned, table
        rows = findings(writer, table)
        assert not any(code == "CONTRADICTION" for code, _ in rows), rows
        stats = "hoodie.metadata.index.partition.stats.enable"
        gated = ("GATE_OFF", stats) in findings({stats: "true", "hoodie.metadata.enable": "true"}, table)
        assert gated == (version < 8 or not partitioned), (name, table, gated)
        assert ("CONTRADICTION", RECORD) in findings({**writer, RECORD: "wrong"}, table)
        print(f"PASS {name}", flush=True)


if __name__ == "__main__":
    session = (SparkSession.builder.appName("config-review")
               .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
               .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        check_spark_validation(session)
        check_concurrency(session)
        for case in itertools.product((6, 8, 9, 10), ("COPY_ON_WRITE", "MERGE_ON_READ"), (False, True)):
            check_table(session, *case)
    finally:
        session.stop()
