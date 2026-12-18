# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Tests for the hudi-timeline scripts.

The scripts are run as a user would run them (``main()`` with argv), against a fake ``hudi``
module, so the tests need neither hudi-rs nor a table. Set ``HUDI_SKILLS_TEST_TABLE`` to a
table base path to also run the scripts against a real table through hudi-rs.

Run: pytest hudi-ai-operator/tests/skills/hudi-timeline
"""

import json
import os
import subprocess
import sys
import types

import pytest

SCRIPTS = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                       "..", "..", "..", "skills", "hudi-timeline", "scripts")
sys.path.insert(0, SCRIPTS)

import commit_showpartitions  # noqa: E402
import commits_show  # noqa: E402
import hudi_skill_common as common  # noqa: E402


def stat(prev, writes=0, updates=0, inserts=0, size=0, errors=0):
    return {"prevCommit": prev, "numWrites": writes, "numUpdateWrites": updates,
            "numInserts": inserts, "totalWriteBytes": size, "totalWriteErrors": errors}


class Instant:
    def __init__(self, timestamp, action):
        self.timestamp, self.action, self.state = timestamp, action, ""


# commit time -> (action, partitionToWriteStats)
COMMITS = {
    "001": ("commit", {"p=1": [stat("null", writes=10, inserts=10, size=100)],
                       "p=2": [stat("null", writes=5, inserts=5, size=50)]}),
    "002": ("deltacommit", {"p=1": [stat("001", writes=10, updates=4, size=120, errors=1)]}),
    "003": ("replacecommit", {"p=2": [stat("null", writes=5, inserts=5, size=40),
                                      stat("001", writes=3, updates=3, size=30)]}),
}


class Timeline:
    def _of(self, action):
        return [Instant(t, a) for t, (a, _) in COMMITS.items() if a == action]

    def get_completed_commits(self, desc=False):
        return self._of("commit")

    def get_completed_deltacommits(self, desc=False):
        return self._of("deltacommit")

    def get_completed_replacecommits(self, desc=False):
        return self._of("replacecommit")

    def get_completed_clustering_commits(self, desc=False):
        return self._of("replacecommit")  # overlaps on purpose: must not double count

    def get_instant_metadata_in_json(self, instant):
        return json.dumps({"partitionToWriteStats": COMMITS[instant.timestamp][1]})


@pytest.fixture
def fake_hudi(monkeypatch):
    state = {"version": "8"}

    class HudiTable:
        def __init__(self, path):
            if path == "/missing":
                raise RuntimeError("hoodie.properties not found")

        def hudi_options(self):
            return {"hoodie.table.name": "orders", "hoodie.table.type": "MERGE_ON_READ",
                    "hoodie.table.version": state["version"]}

        def get_timeline(self):
            return Timeline()

    monkeypatch.setitem(sys.modules, "hudi", types.SimpleNamespace(HudiTable=HudiTable))
    return state


def run(module, argv, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["script"] + argv)
    with pytest.raises(SystemExit) as exit_info:
        common.run(module.COMMAND, module.main)
    return exit_info.value.code, json.loads(capsys.readouterr().out)


def test_commits_show_totals_and_order(fake_hudi, monkeypatch, capsys):
    code, out = run(commits_show, ["--path", "/t"], monkeypatch, capsys)
    assert code == 0
    assert out["engine"] == "hudi-rs"
    assert out["table"] == {"path": "/t", "name": "orders", "type": "MERGE_ON_READ",
                            "version": "8"}
    assert out["columns"] == commits_show.COLUMNS
    assert out["rows"] == [
        ["003", "replacecommit", 70, 1, 1, 1, 8, 3, 0],
        ["002", "deltacommit", 120, 0, 1, 1, 10, 4, 1],
        ["001", "commit", 150, 2, 0, 2, 15, 0, 0],
    ]
    assert (out["row_count"], out["total_rows"], out["truncated"]) == (3, 3, False)


def test_commits_show_limit_and_sort(fake_hudi, monkeypatch, capsys):
    _, out = run(commits_show, ["--path", "/t", "--limit", "1"], monkeypatch, capsys)
    assert [r[0] for r in out["rows"]] == ["003"]
    _, out = run(commits_show, ["--path", "/t", "--sort-by", "total_bytes_written", "--desc",
                                "--limit", "2"], monkeypatch, capsys)
    assert [r[0] for r in out["rows"]] == ["001", "002"]
    assert out["truncated"] is True and out["total_rows"] == 3


def test_showpartitions_latest(fake_hudi, monkeypatch, capsys):
    code, out = run(commit_showpartitions, ["--path", "/t", "--latest", "2"], monkeypatch, capsys)
    assert code == 0
    assert out["rows"] == [
        ["003", "replacecommit", "p=2", 1, 1, 5, 3, 70, 0],
        ["002", "deltacommit", "p=1", 0, 1, 0, 4, 120, 1],
    ]


def test_showpartitions_named_commit(fake_hudi, monkeypatch, capsys):
    _, out = run(commit_showpartitions, ["--path", "/t", "--commit", "001"], monkeypatch, capsys)
    assert out["rows"] == [
        ["001", "commit", "p=1", 1, 0, 10, 0, 100, 0],
        ["001", "commit", "p=2", 1, 0, 5, 0, 50, 0],
    ]


def test_showpartitions_by_partition(fake_hudi, monkeypatch, capsys):
    code, out = run(commit_showpartitions, ["--path", "/t", "--latest", "3", "--by-partition"],
                    monkeypatch, capsys)
    assert code == 0
    assert out["columns"] == commit_showpartitions.ROLLUP_COLUMNS
    assert out["rows"] == [
        ["p=1", 2, "002", 1, 1, 10, 4, 220, 1],
        ["p=2", 2, "003", 2, 1, 10, 3, 120, 0],
    ]
    assert out["notes"] == ["Rolled up over 3 commit(s): 003, 002, 001"]


def test_showpartitions_row_cap(fake_hudi, monkeypatch, capsys):
    _, out = run(commit_showpartitions, ["--path", "/t", "--latest", "3", "--limit", "1"],
                 monkeypatch, capsys)
    assert (out["row_count"], out["total_rows"], out["truncated"]) == (1, 4, True)


def test_unknown_commit_offers_procedure(fake_hudi, monkeypatch, capsys):
    code, out = run(commit_showpartitions, ["--path", "/t", "--commit", "999"],
                    monkeypatch, capsys)
    assert code == common.EXIT_ERROR
    assert out["error"]["code"] == "COMMIT_NOT_FOUND"
    assert out["error"]["call"] == \
        "CALL show_commit_partitions(table => 'orders', instant_time => '999')"


def test_unsupported_table_version_goes_to_spark(fake_hudi, monkeypatch, capsys):
    fake_hudi["version"] = "10"
    code, out = run(commits_show, ["--path", "/t", "--limit", "5"], monkeypatch, capsys)
    assert code == common.EXIT_NEEDS_SPARK
    assert out["error"]["code"] == "TABLE_VERSION_NEEDS_SPARK"
    assert out["error"]["call"] == "CALL show_commits(table => 'orders', limit => 5)"


def test_unreadable_table(fake_hudi, monkeypatch, capsys):
    code, out = run(commits_show, ["--path", "/missing"], monkeypatch, capsys)
    assert code == common.EXIT_ERROR
    assert out["error"]["code"] == "TABLE_NOT_READABLE"


def test_bad_sort_column(fake_hudi, monkeypatch, capsys):
    code, out = run(commits_show, ["--path", "/t", "--sort-by", "nope"], monkeypatch, capsys)
    assert code == common.EXIT_ERROR and out["error"]["code"] == "BAD_ARGUMENT"


def test_missing_dependency(monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "hudi", None)  # makes "from hudi import" fail
    code, out = run(commits_show, ["--path", "/t"], monkeypatch, capsys)
    assert code == common.EXIT_ERROR and out["error"]["code"] == "DEPENDENCY_MISSING"


def test_procedure_call_quotes_values():
    assert common.procedure_call("show_commits", "o'rders", limit=3) == \
        "CALL show_commits(table => 'o''rders', limit => 3)"


@pytest.mark.skipif("HUDI_SKILLS_TEST_TABLE" not in os.environ,
                    reason="set HUDI_SKILLS_TEST_TABLE to a table base path")
@pytest.mark.parametrize("script,args", [
    ("commits_show.py", ["--limit", "5"]),
    ("commit_showpartitions.py", ["--latest", "2"]),
    ("commit_showpartitions.py", ["--latest", "2", "--by-partition"]),
])
def test_real_table_through_hudi_rs(script, args):
    result = subprocess.run(
        [sys.executable, os.path.join(SCRIPTS, script),
         "--path", os.environ["HUDI_SKILLS_TEST_TABLE"]] + args,
        capture_output=True, text=True, check=False)
    out = json.loads(result.stdout)
    assert result.returncode == 0, out
    assert out["engine"] == "hudi-rs" and out["row_count"] == len(out["rows"]) > 0
    assert all(len(row) == len(out["columns"]) for row in out["rows"])
