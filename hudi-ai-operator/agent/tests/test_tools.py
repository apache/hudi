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

"""The tools: command mapping, validation, defaults and result shaping."""

from __future__ import annotations

import json

from hudi_agent_gateway.tools.registry import ToolRegistry

from hudi_ai_operator import tools
from hudi_ai_operator.config import OperatorSettings

from .conftest import FakeRunner


async def call(registry: ToolRegistry, name: str, **kwargs):
    return json.loads(await registry.get(name).handler(**kwargs))


async def test_show_commits_maps_to_the_cli_command(registry, runner: FakeRunner) -> None:
    result = await call(registry, "show_commits", table_path="/data/orders", limit=5)
    assert runner.calls == [("/data/orders", ["commits", "show", "--limit", "5"])]
    assert result["command"] == "commits show --limit 5"
    assert result["table_path"] == "/data/orders"
    assert result["row_count"] == 2 and result["truncated"] is False
    # Values keep their types, so the model can compare and sum them.
    assert result["rows"][0]["Total Bytes Written"] == 922842


async def test_include_archived_adds_the_flag(registry, runner: FakeRunner) -> None:
    await call(registry, "show_commits", table_path="/t", include_archived=True)
    assert runner.calls[0][1][-2:] == ["--includeArchivedTimeline", "true"]


async def test_commit_tools_map_to_their_commands(registry, runner: FakeRunner) -> None:
    await call(registry, "show_commit_write_stats", commit="20260902203146512", table_path="/t")
    await call(registry, "show_commit_partitions", commit="20260902203146512", table_path="/t")
    assert runner.calls[0][1] == ["commit", "show_write_stats", "--commit", "20260902203146512"]
    assert runner.calls[1][1] == [
        "commit", "showpartitions", "--commit", "20260902203146512", "--limit", "100",
    ]


async def test_a_malformed_commit_never_reaches_the_cli(registry, runner: FakeRunner) -> None:
    result = await call(
        registry, "show_commit_write_stats", commit="123 --createView x", table_path="/t"
    )
    assert "invalid commit instant" in result["error"]
    assert runner.calls == []


async def test_missing_table_asks_for_one(registry, runner: FakeRunner) -> None:
    result = await call(registry, "show_commits")
    assert "no table path" in result["error"]
    assert runner.calls == []


async def test_default_table_is_used_when_none_is_given(runner: FakeRunner) -> None:
    settings = OperatorSettings(
        llm_provider="ollama", cli_command="x", default_table_path="/data/default"
    )
    registry = ToolRegistry()
    tools.register(registry, runner, settings)  # type: ignore[arg-type]
    await call(registry, "show_commits")
    assert runner.calls[0][0] == "/data/default"


async def test_cli_failure_is_returned_as_an_error_payload(registry, runner: FakeRunner) -> None:
    runner.error = "Hoodie table not found in path /nope/.hoodie"
    result = await call(registry, "show_commits", table_path="/nope")
    assert result["error"] == "hudi-cli failed: Hoodie table not found in path /nope/.hoodie"


def test_large_results_are_cut_to_the_size_limit() -> None:
    rows = [{"CommitTime": str(i), "pad": "x" * 100} for i in range(200)]
    text = tools.shape_result(
        {"columns": ["CommitTime", "pad"], "rows": rows},
        table_path="/t", command="commits show", max_bytes=3000,
    )
    payload = json.loads(text)
    assert len(text.encode()) <= 3000
    assert payload["truncated"] is True and 0 < len(payload["rows"]) < 200
    assert payload["row_count"] == 200
