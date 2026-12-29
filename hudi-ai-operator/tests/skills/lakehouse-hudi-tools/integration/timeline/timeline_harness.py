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

"""Fixtures and Spark references of the timeline and commit tools' integration tests.

Variables (the same as the other lakehouse-hudi-tools integration tests):
  SPARK_HOME                  a Spark 3.5 install
  HUDI_SPARK_BUNDLE           the hudi-spark3.5-bundle jar that writes the fixtures and runs the
                              procedures
  LAKEHOUSE_TOOLS_FIXTURES    root of the fixtures; these live under timeline/
  LAKEHOUSE_TOOLS_REQUIRE_INTEGRATION=1   fail, instead of skip, when something is missing

Layout under $LAKEHOUSE_TOOLS_FIXTURES/timeline:
  tables/fx_v<6|8|9>_<cow|mor>_<p|np>   the tables, written by make_timeline_fixtures.scala
  refs/jobs.json                        the procedure CALLs to run on them
  refs/procedures.json                  what each CALL returned, from run_procedures.scala
"""

import json
import os
import shutil
import subprocess
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parents[4] / "skills" / "lakehouse-hudi-tools" / "scripts"
CONTRACT = HERE.parents[2] / "contract"
SPARK_HOME = os.environ.get("SPARK_HOME")
BUNDLE = os.environ.get("HUDI_SPARK_BUNDLE")
FIXTURES = os.environ.get("LAKEHOUSE_TOOLS_FIXTURES")
REQUIRED = os.environ.get("LAKEHOUSE_TOOLS_REQUIRE_INTEGRATION") == "1"
ROOT = Path(FIXTURES) / "timeline" if FIXTURES else None
TABLES = ROOT / "tables" if ROOT else None
REFS = ROOT / "refs" if ROOT else None
# A row limit no fixture reaches, so that a procedure returns every row.
ALL_ROWS = 1000000

sys.path.insert(0, str(CONTRACT))
from output_contract import assert_contract  # noqa: E402


def skip_unless_fixtures():
    if TABLES is not None and TABLES.is_dir() and (REFS / "procedures.json").is_file():
        return
    message = ("LAKEHOUSE_TOOLS_FIXTURES has no timeline fixtures; run "
               "build_timeline_fixtures.py with SPARK_HOME and HUDI_SPARK_BUNDLE set")
    if REQUIRED:
        raise RuntimeError(message)
    raise unittest.SkipTest(message)


def tables():
    return sorted(p for p in TABLES.iterdir() if p.is_dir() and p.name.startswith("fx_"))


def spark_shell(script, env, log_path):
    """Run a Scala script in spark-shell with the Hudi bundle, without a metastore."""
    work = Path(log_path).parent
    cmd = [os.path.join(SPARK_HOME, "bin", "spark-shell"), "--master", "local[2]",
           "--driver-memory", "3g", "--jars", BUNDLE,
           "--conf", "spark.serializer=org.apache.spark.serializer.KryoSerializer",
           "--conf", "spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
           "--conf",
           "spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog",
           "--conf", "spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar",
           "--conf", "spark.sql.warehouse.dir=%s" % (work / "warehouse"),
           "--conf", "spark.driver.extraJavaOptions=-Dderby.system.home=%s" % (work / "derby"),
           "--conf", "spark.ui.enabled=false",
           "-i", str(script)]
    with open(log_path, "w") as log:
        code = subprocess.call(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                               env=dict(os.environ, **env), cwd=work)
    if code != 0 or "FIXTURES DONE" not in Path(log_path).read_text():
        raise RuntimeError("spark-shell failed (exit %d); see %s" % (code, log_path))


def run_tool(script, *args):
    """(parsed output, exit code) of one tool, run as the sub-skills run it; the output is
    checked against the contract."""
    proc = subprocess.run([sys.executable, str(SCRIPTS / script), *map(str, args)],
                          capture_output=True, text=True, timeout=600)
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    if len(lines) != 1:
        raise AssertionError("%s printed %d lines; stderr: %s" % (script, len(lines), proc.stderr))
    out = json.loads(lines[0])
    assert_contract(out, proc.returncode)
    return out, proc.returncode


def ok(script, *args):
    out, _ = run_tool(script, *args)
    if "error" in out:
        raise AssertionError("%s %s failed: %s" % (script, " ".join(map(str, args)),
                                                     out["error"]))
    return out


def records(out):
    return [dict(zip(out["columns"], row)) for row in out["rows"]]


def sql(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def active_commits(table):
    return [r["instant"] for r in records(ok("commits_show.py", "--path", table))]


def jobs_for(table):
    """The procedure CALLs whose answers the tests compare with the tools on ``table``."""
    name, path = table.name, str(table)
    jobs = {
        "commits": "call show_commits(table => %s, limit => %d)" % (sql(name), ALL_ROWS),
        "archived_commits": "call show_archived_commits(table => %s, limit => %d, start_ts => "
                            "'00000000000000000', end_ts => '99999999999999999')"
                            % (sql(name), ALL_ROWS),
        "timeline": "call show_timeline(path => %s, limit => %d)" % (sql(path), ALL_ROWS),
        "timeline_archived": "call show_timeline(path => %s, limit => %d, showArchived => true)"
                             % (sql(path), ALL_ROWS),
        "metadata_timeline": "call show_timeline(path => %s, limit => %d)"
                             % (sql(path + "/.hoodie/metadata"), ALL_ROWS),
        "inflight": "call show_inflight_commits(table => %s)" % sql(name),
        "stats_wa": "call stats_wa(table => %s, limit => %d)" % (sql(name), ALL_ROWS),
    }
    for instant in active_commits(path):
        for key, procedure in (("partitions", "show_commit_partitions"),
                               ("files", "show_commit_files"),
                               ("write_stats", "show_commit_write_stats")):
            jobs["%s:%s" % (key, instant)] = "call %s(table => %s, limit => %d, instant_time => " \
                                             "%s)" % (procedure, sql(name), ALL_ROWS, sql(instant))
    return [{"id": "%s/%s" % (name, key), "call": call} for key, call in jobs.items()]


def build_fixtures():
    if not (FIXTURES and SPARK_HOME and BUNDLE):
        sys.exit("set LAKEHOUSE_TOOLS_FIXTURES, SPARK_HOME and HUDI_SPARK_BUNDLE")
    shutil.rmtree(ROOT, ignore_errors=True)
    TABLES.mkdir(parents=True)
    spark_shell(HERE / "spark" / "make_timeline_fixtures.scala",
                {"FIXTURE_ROOT": str(TABLES),
                 "MDT_COMPACT_DELTA_COMMITS": os.environ.get("MDT_COMPACT_DELTA_COMMITS", "4")},
                ROOT / "make_timeline_fixtures.log")


def build_references():
    REFS.mkdir(parents=True, exist_ok=True)
    fixtures = tables()
    jobs = [job for table in fixtures for job in jobs_for(table)]
    (REFS / "jobs.json").write_text(json.dumps(
        {"fixtures": [str(t) for t in fixtures], "jobs": jobs}, indent=1))
    spark_shell(HERE / "spark" / "run_procedures.scala", {"REF_ROOT": str(REFS)},
                REFS / "run_procedures.log")


_PROCEDURES = None


def procedure(table, key):
    """What the procedure CALL ``key`` returned on ``table``: {columns, rows} or {error}."""
    global _PROCEDURES
    if _PROCEDURES is None:
        _PROCEDURES = {r["id"]: r for r in json.loads((REFS / "procedures.json").read_text())}
    return _PROCEDURES["%s/%s" % (Path(table).name, key)]


def procedure_records(table, key):
    ref = procedure(table, key)
    if "error" in ref:
        raise AssertionError("the procedure %s failed on %s: %s" % (key, table, ref["error"]))
    return [dict(zip(ref["columns"], row)) for row in ref["rows"]]
