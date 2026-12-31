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

"""Builds the timeline fixtures with a Spark writer, then runs the Spark SQL procedures on them.

Needs SPARK_HOME, HUDI_SPARK_BUNDLE and LAKEHOUSE_TOOLS_FIXTURES (see timeline_harness.py), and
the hudi-rs Python package in this interpreter, which lists the commits the per-commit
procedures run on. Takes about ten minutes.

    python build_timeline_fixtures.py               # tables, then references
    python build_timeline_fixtures.py --refs-only   # references for the tables already built
"""

import sys

import timeline_harness as h


def main(argv):
    if "--refs-only" not in argv:
        h.build_fixtures()
    h.build_references()
    print("built:", ", ".join(p.name for p in h.tables()))


if __name__ == "__main__":
    main(sys.argv[1:])
