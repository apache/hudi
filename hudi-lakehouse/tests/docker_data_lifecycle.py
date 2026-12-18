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

"""Live acceptance helper: run only against a disposable Docker installation."""
import argparse
import signal


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['version', 'modify', 'verify'])
    args = parser.parse_args()
    signal.alarm(180)
    spark = SparkSession.builder.remote('sc://spark-connect:15002').getOrCreate()

    def sql(query):
        return spark.sql(query).collect()

    try:
        assert spark.table('default.trips').schema['ts'].dataType.simpleString() == 'bigint'
        for table in ('trips', 'drivers'):
            properties = dict(sql(f"CALL show_table_properties(table => 'default.{table}', limit => 1000)"))
            assert properties['hoodie.table.version'] == '10', properties['hoodie.table.version']
        if args.action == 'version':
            print('PASS: both sample tables use version 10', flush=True)
            return
        if args.action == 'modify':
            # This phase runs on the native server against the original v10 data.
            assert spark.conf.get('spark.comet.scan.hudi.enabled') == 'true'
            plan = sql('EXPLAIN FORMATTED SELECT trip_id, fare_amount FROM default.trips')[0][0]
            assert 'HoodieFileIndex' in plan and 'CometHudiNativeScan' not in plan, plan
            sql("UPDATE default.trips SET fare_amount = 123.45 WHERE trip_id = 'trip_0'")
            sql("DELETE FROM default.trips WHERE trip_id = 'trip_1'")
            sql('DELETE FROM default.drivers')

        assert sql('SELECT count(*) FROM default.trips')[0][0] == 8
        assert str(sql("SELECT fare_amount FROM default.trips WHERE trip_id = 'trip_0'")[0][0]) == '123.45'
        assert not sql("SELECT trip_id FROM default.trips WHERE trip_id = 'trip_1'")
        assert sql('SELECT count(*) FROM default.drivers')[0][0] == 0
        print(f'PASS: user data lifecycle ({args.action})', flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
