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
"""Environment of the table-service and recovery integration tests.

Variables:
  SPARK_HOME                  a Spark 3.5 install
  HUDI_SPARK_BUNDLE           the hudi-spark3.5-bundle jar that writes the fixtures
  LAKEHOUSE_TOOLS_SERVICE_FIXTURES   where the fixtures and the references live
  LAKEHOUSE_TOOLS_REQUIRE_INTEGRATION=1   fail, instead of skip, when they are missing

Layout under LAKEHOUSE_TOOLS_SERVICE_FIXTURES:
  tables/  svc_v<version>_<cow|mor>_<p|np>
  broken/  a copy of one MOR table whose pending compaction lost a planned log file
  refs/    <table>/<name>.json, what Hudi's Java implementation answers (spark/service_refs.scala)

Build them once with ``python build_service_fixtures.py`` (a few minutes), then run
``python -m pytest`` on this folder with the hudi-rs ``hudi`` package installed. Copy the
fixtures with their file times kept (``cp -Rp``): on table version 6 Hudi's Java timeline takes
completion times from them, and the references no longer match a copy that lost them.
"""

import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parents[3] / "skills" / "lakehouse-hudi-tools" / "scripts"
FIXTURES = os.environ.get("LAKEHOUSE_TOOLS_SERVICE_FIXTURES")
SPARK_HOME = os.environ.get("SPARK_HOME")
BUNDLE = os.environ.get("HUDI_SPARK_BUNDLE")
REQUIRED = os.environ.get("LAKEHOUSE_TOOLS_REQUIRE_INTEGRATION") == "1"


def skip_unless_fixtures():
    if FIXTURES and (Path(FIXTURES) / "refs").is_dir():
        return
    message = ("LAKEHOUSE_TOOLS_SERVICE_FIXTURES is not set or has no references; run "
               "build_service_fixtures.py")
    if REQUIRED:
        raise RuntimeError(message)
    raise unittest.SkipTest(message)


def tables(group="tables"):
    root = Path(FIXTURES) / group
    return sorted(p for p in root.iterdir() if (p / ".hoodie").is_dir()) if root.is_dir() else []


def reference(table, name):
    """The reference, or None when it was not written (e.g. no such rollback)."""
    path = Path(FIXTURES) / "refs" / table / (name + ".json")
    return json.loads(path.read_text()) if path.is_file() else None


def spark_shell(script, env, log_path):
    """Run a Scala script in spark-shell with the Hudi bundle; no catalog beyond the session."""
    cmd = [os.path.join(SPARK_HOME, "bin", "spark-shell"), "--master", "local[2]",
           "--driver-memory", "3g", "--jars", BUNDLE,
           "--conf", "spark.serializer=org.apache.spark.serializer.KryoSerializer",
           "--conf", "spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
           "--conf",
           "spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog",
           "--conf", "spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar",
           "--conf", "spark.ui.enabled=false",
           "-i", str(script)]
    with open(log_path, "w") as log:
        code = subprocess.call(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                               cwd=str(Path(log_path).parent),
                               env=dict(os.environ, SPARK_LOCAL_IP="127.0.0.1", **env))
    text = Path(log_path).read_text(errors="replace")
    if code != 0 or "FIXTURES DONE" not in text:
        raise RuntimeError("spark-shell failed (exit %d); see %s" % (code, log_path))
    return text


def run_tool(script, *args):
    """(parsed output, exit code) of one tool run as the sub-skills run it."""
    proc = subprocess.run([sys.executable, "-I", str(SCRIPTS / script), *args],
                          capture_output=True, text=True, timeout=300)
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    if len(lines) != 1:
        raise AssertionError("%s printed %d lines; stderr: %s" % (script, len(lines), proc.stderr))
    return json.loads(lines[0]), proc.returncode
