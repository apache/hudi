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
"""Builds the table-service and recovery fixtures and their references with a Spark writer.

tables/  svc_v<version>_<cow|mor>_<p|np> at table versions 6, 8 and 9 (FIXTURE_VERSIONS), each
         with compactions (MOR), clusterings, cleans, rollbacks, a restore and two savepoints,
         pending and completed, active and archived (spark/make_service_fixtures.scala).
broken/  a copy of svc_v8_mor_p whose pending compaction then loses a planned log file.
refs/    what Hudi's Java implementation answers on each (spark/service_refs.scala).

Needs SPARK_HOME, HUDI_SPARK_BUNDLE and LAKEHOUSE_TOOLS_SERVICE_FIXTURES. Takes about 15
minutes. Fails when a table lacks an instant kind that it is built to have.
"""

import os
import shutil
import sys
from pathlib import Path

import service_harness as h

# what every table must have on its active timeline: completed actions, and pending ones by
# table type (a pending clustering is a pending replace commit before table version 8)
COMPLETED = {"clean", "rollback", "restore", "savepoint", "replacecommit"}
PENDING = {"cow": [{"clean"}, {"replacecommit", "clustering"}], "mor": [{"compaction"}]}


def timeline_names(table):
    hoodie = table / ".hoodie"
    folder = hoodie / "timeline" if (hoodie / "timeline").is_dir() else hoodie
    return [p.name for p in folder.iterdir() if p.is_file() and p.name[:1].isdigit()]


def actions(table):
    """(completed actions, pending actions) from the instant file names: <time>.<action> or
    <time>_<completion>.<action> when completed, <time>.<action>.requested|inflight before."""
    names = timeline_names(table)
    done = {}
    for n in names:
        if not n.endswith((".requested", ".inflight")):
            stem, _, action = n.partition(".")
            done.setdefault(stem.split("_")[0], set()).add(action)
    pending = set()
    for n in names:
        if n.endswith(".requested"):
            stem, _, rest = n.partition(".")
            if stem not in done:
                pending.add(rest[:-len(".requested")])
    completed = set().union(*done.values()) if done else set()
    return completed, pending


MARKER = ".service-fixtures"

def missing_kinds(table):
    completed, pending = actions(table)
    problems = ["completed " + a for a in sorted(COMPLETED - completed)]
    kind = "mor" if "_mor_" in table.name else "cow"
    problems += ["pending " + "/".join(sorted(group)) for group in PENDING[kind]
                 if not group & pending]
    return problems


def main():
    if not (h.FIXTURES and h.SPARK_HOME and h.BUNDLE):
        sys.exit("set LAKEHOUSE_TOOLS_SERVICE_FIXTURES, SPARK_HOME and HUDI_SPARK_BUNDLE")
    root = Path(h.FIXTURES).resolve()
    if root.exists():
        # only a directory this script built before, or an empty one, is replaced
        if any(root.iterdir()) and not (root / MARKER).is_file():
            sys.exit("%s is not empty and was not built by this script; give an empty or new "
                     "directory" % root)
        shutil.rmtree(root)
    (root / "tables").mkdir(parents=True)
    (root / MARKER).write_text("built by build_service_fixtures.py\n")
    (root / "broken").mkdir()
    versions = os.environ.get("FIXTURE_VERSIONS", "6,8,9")
    h.spark_shell(h.HERE / "spark" / "make_service_fixtures.scala",
                  {"FIXTURE_ROOT": str(root / "tables"), "FIXTURE_VERSIONS": versions},
                  root / "make_service_fixtures.log")
    problems = {t.name: missing_kinds(t) for t in h.tables()}
    problems = {k: v for k, v in problems.items() if v}
    expected = {"svc_v%s_%s_%s" % (v, t, p) for v in versions.split(",")
                for t in ("cow", "mor") for p in ("p", "np")}
    for name in sorted(expected - {t.name for t in h.tables()}):
        problems[name] = ["not built"]
    if problems:
        sys.exit("fixtures incomplete: %s" % problems)
    source = root / "tables" / "svc_v8_mor_p"
    if source.is_dir():
        shutil.copytree(source, root / "broken" / "svc_v8_mor_p_broken")
    h.spark_shell(h.HERE / "spark" / "service_refs.scala",
                  {"FIXTURE_ROOT": str(root / "tables"), "BROKEN_ROOT": str(root / "broken"),
                   "REF_ROOT": str(root / "refs")}, root / "service_refs.log")
    print("built:", ", ".join(t.name for t in h.tables() + h.tables("broken")))


if __name__ == "__main__":
    main()
