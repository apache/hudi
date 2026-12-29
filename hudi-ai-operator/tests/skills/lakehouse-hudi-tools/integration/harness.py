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

"""Environment of the integration tests: Spark, the Hudi bundle, a local Hive metastore.

Variables:
  SPARK_HOME                  a Spark 3.5 install
  HUDI_SPARK_BUNDLE           the hudi-spark3.5-bundle jar that writes the fixtures
  LAKEHOUSE_TOOLS_FIXTURES    where the fixtures, the references and the metastore live
  LAKEHOUSE_TOOLS_HMS_PORT    port of the local metastore (default 19083)
  LAKEHOUSE_TOOLS_REQUIRE_INTEGRATION=1   fail, instead of skip, when something is missing
"""

import contextlib
import json
import os
import socket
import subprocess
import sys
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parents[3] / "skills" / "lakehouse-hudi-tools" / "scripts"
FIXTURES = os.environ.get("LAKEHOUSE_TOOLS_FIXTURES")
SPARK_HOME = os.environ.get("SPARK_HOME")
BUNDLE = os.environ.get("HUDI_SPARK_BUNDLE")
HMS_PORT = int(os.environ.get("LAKEHOUSE_TOOLS_HMS_PORT", "19083"))
HMS_URI = "thrift://localhost:%d" % HMS_PORT
REQUIRED = os.environ.get("LAKEHOUSE_TOOLS_REQUIRE_INTEGRATION") == "1"


def skip_unless_fixtures():
    """Skip (or fail, when required) the integration tests when the fixtures are not built."""
    if FIXTURES and (Path(FIXTURES) / "tables").is_dir():
        return
    message = "LAKEHOUSE_TOOLS_FIXTURES is not set or has no tables; run build_fixtures.py"
    if REQUIRED:
        raise RuntimeError(message)
    raise unittest.SkipTest(message)


def tables():
    return sorted(p for p in (Path(FIXTURES) / "tables").iterdir() if p.is_dir())


def reference(table, name):
    return json.loads((Path(FIXTURES) / "refs" / table / name).read_text())


def _port_open(port):
    with contextlib.closing(socket.socket()) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("localhost", port)) == 0


def _metastore_conf(root):
    conf = root / "hms-conf"
    conf.mkdir(parents=True, exist_ok=True)
    props = {
        "javax.jdo.option.ConnectionURL":
            "jdbc:derby:;databaseName=%s;create=true" % (root / "metastore_db"),
        "javax.jdo.option.ConnectionDriverName": "org.apache.derby.jdbc.EmbeddedDriver",
        "datanucleus.schema.autoCreateAll": "true",
        "hive.metastore.schema.verification": "false",
        "hive.metastore.warehouse.dir": str(root / "warehouse"),
    }
    body = "".join("<property><name>%s</name><value>%s</value></property>\n" % kv
                   for kv in props.items())
    (conf / "hive-site.xml").write_text("<configuration>\n%s</configuration>\n" % body)
    (conf / "log4j2.properties").write_text(
        "rootLogger.level = warn\nrootLogger.appenderRef.stdout.ref = console\n"
        "appender.console.type = Console\nappender.console.name = console\n"
        "appender.console.layout.type = PatternLayout\n"
        "appender.console.layout.pattern = %d %p %c: %m%n\n")
    return conf


@contextlib.contextmanager
def metastore(root):
    """A Hive metastore on HMS_PORT, run from Spark's own Hive jars, over a Derby database
    under ``root``. Reuses one that is already listening."""
    if _port_open(HMS_PORT):
        yield HMS_URI
        return
    root = Path(root)
    conf = _metastore_conf(root)
    classpath = "%s:%s/jars/*" % (conf, SPARK_HOME)
    log = open(root / "metastore.log", "w")
    proc = subprocess.Popen(
        ["java", "-cp", classpath,
         # Hive's own log4j2 setup asks for an async logger that Spark does not ship.
         "-Dlog4j2.contextSelector=org.apache.logging.log4j.core.selector.ClassLoaderContextSelector",
         "-Dlog4j2.configurationFile=" + str(conf / "log4j2.properties"),
         "org.apache.hadoop.hive.metastore.HiveMetaStore",
         "-p", str(HMS_PORT)], stdout=log, stderr=subprocess.STDOUT, cwd=root)
    try:
        for _ in range(120):
            if _port_open(HMS_PORT):
                break
            if proc.poll() is not None:
                raise RuntimeError("the metastore exited; see %s" % (root / "metastore.log"))
            time.sleep(1)
        else:
            raise RuntimeError("the metastore did not start; see %s" % (root / "metastore.log"))
        yield HMS_URI
    finally:
        proc.terminate()
        proc.wait(timeout=30)
        log.close()


def spark_shell(script, env, log_path):
    """Run a Scala script in spark-shell with the Hudi bundle and the local metastore."""
    cmd = [os.path.join(SPARK_HOME, "bin", "spark-shell"), "--master", "local[2]",
           "--driver-memory", "2g", "--jars", BUNDLE,
           "--conf", "spark.serializer=org.apache.spark.serializer.KryoSerializer",
           "--conf", "spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
           "--conf", "spark.sql.catalog.spark_catalog="
                     "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
           "--conf", "spark.sql.catalogImplementation=hive",
           "--conf", "spark.hadoop.hive.metastore.uris=" + HMS_URI,
           "--conf", "spark.ui.enabled=false",
           "--conf", "spark.sql.warehouse.dir=" + str(Path(log_path).parent / "warehouse"),
           "-i", str(script)]
    # Run where the log goes, so that nothing Spark writes lands in the caller's directory.
    with open(log_path, "w") as log:
        code = subprocess.call(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                               env=dict(os.environ, **env), cwd=Path(log_path).parent)
    text = Path(log_path).read_text()
    if code != 0 or "FIXTURES DONE" not in text:
        raise RuntimeError("spark-shell failed (exit %d); see %s" % (code, log_path))


def run_tool(script, *args, env=None):
    """(parsed output, exit code) of one tool run as the sub-skills run it."""
    proc = subprocess.run([sys.executable, str(SCRIPTS / script), *args], capture_output=True,
                          text=True, env=dict(os.environ, **(env or {})), timeout=300)
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    if len(lines) != 1:
        raise AssertionError("%s printed %d lines; stderr: %s" % (script, len(lines), proc.stderr))
    return json.loads(lines[0]), proc.returncode
