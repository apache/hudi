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

"""Builds the integration fixtures under LAKEHOUSE_TOOLS_FIXTURES with a Spark writer.

tables/   fx_v<version>_<cow|mor>_<p|np>: table versions 6, 8 and 9 (FIXTURE_VERSIONS),
          written by the bundle in HUDI_SPARK_BUNDLE and synced to a local Hive metastore.
refs/     what Spark answers on each table: show_table_properties and the read schema; and,
          read through Spark's external catalog, what the metastore holds for each
          registration (location, columns, partition keys and partitions, last synced commit).
metastore_db/  the metastore's Derby database, which the tests open again.

Needs SPARK_HOME and HUDI_SPARK_BUNDLE. Takes several minutes.
"""

import os
import shutil
import sys
from pathlib import Path

import harness as h


def main():
    if not (h.FIXTURES and h.SPARK_HOME and h.BUNDLE):
        sys.exit("set LAKEHOUSE_TOOLS_FIXTURES, SPARK_HOME and HUDI_SPARK_BUNDLE")
    root = Path(h.FIXTURES)
    shutil.rmtree(root, ignore_errors=True)
    (root / "tables").mkdir(parents=True)
    with h.metastore(root):
        h.spark_shell(h.HERE / "spark" / "make_fixtures.scala",
                      {"FIXTURE_ROOT": str(root / "tables"), "REF_ROOT": str(root / "refs"),
                       "HMS_URI": h.HMS_URI,
                       "FIXTURE_VERSIONS": os.environ.get("FIXTURE_VERSIONS", "6,8,9")},
                      root / "make_fixtures.log")
        h.spark_shell(h.HERE / "spark" / "catalog_refs.scala", {"REF_ROOT": str(root / "refs")},
                      root / "catalog_refs.log")
    print("built:", ", ".join(p.name for p in h.tables()))


if __name__ == "__main__":
    main()
