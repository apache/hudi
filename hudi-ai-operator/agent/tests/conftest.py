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

"""Shared fixtures: settings, a fake hudi-cli runner, and a scripted chat model.

Nothing here starts a JVM or talks to a network.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

import pytest
from hudi_agent_gateway.tools.registry import ToolRegistry
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessageChunk
from langchain_core.outputs import ChatGenerationChunk

from hudi_ai_operator import tools
from hudi_ai_operator.cli_runner import HudiCliError
from hudi_ai_operator.config import OperatorSettings

COMMITS = {
    "columns": ["CommitTime", "Total Bytes Written", "Total Records Written"],
    "rows": [
        {"CommitTime": "20260902203146512", "Total Bytes Written": 922842,
         "Total Records Written": 2400},
        {"CommitTime": "20260902202923452", "Total Bytes Written": 461001311,
         "Total Records Written": 1200000},
    ],
    "row_count": 2,
}


@pytest.fixture()
def settings(monkeypatch: pytest.MonkeyPatch) -> OperatorSettings:
    for var in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    return OperatorSettings(llm_provider="ollama", cli_command="fake-hudi-cli")


class FakeRunner:
    """Records the commands it is asked to run; replays a canned result or error."""

    configured = True

    def __init__(self) -> None:
        self.calls: list[tuple[str, list[str]]] = []
        self.result: dict[str, Any] = COMMITS
        self.error: str | None = None

    async def run(self, table_path: str, args: list[str]) -> dict[str, Any]:
        self.calls.append((table_path, args))
        if self.error is not None:
            raise HudiCliError(self.error)
        return self.result


@pytest.fixture()
def runner() -> FakeRunner:
    return FakeRunner()


@pytest.fixture()
def registry(settings: OperatorSettings, runner: FakeRunner) -> ToolRegistry:
    reg = ToolRegistry()
    tools.register(reg, runner, settings)  # type: ignore[arg-type]
    return reg


class ScriptedChatModel(GenericFakeChatModel):
    """Replays a fixed sequence of AIMessages, including their tool calls."""

    def bind_tools(self, tools: Sequence[Any], **kwargs: Any) -> ScriptedChatModel:
        return self

    def _stream(self, messages: Any, stop: Any = None, run_manager: Any = None, **kwargs: Any):
        try:
            message = next(self.messages)
        except StopIteration:
            return
        tool_call_chunks = [
            {
                "name": tc["name"],
                "args": json.dumps(tc.get("args") or {}),
                "id": tc.get("id"),
                "index": i,
                "type": "tool_call_chunk",
            }
            for i, tc in enumerate(getattr(message, "tool_calls", None) or [])
        ]
        yield ChatGenerationChunk(
            message=AIMessageChunk(content=message.content, tool_call_chunks=tool_call_chunks)
        )
