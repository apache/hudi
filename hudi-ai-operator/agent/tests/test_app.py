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

"""The assembled app: operator page, tool listing, and a chat turn through the agent."""

from __future__ import annotations

import json

from fastapi.testclient import TestClient
from langchain_core.messages import AIMessage

from hudi_ai_operator.agent import build_agent, build_system_prompt
from hudi_ai_operator.app import create_app
from hudi_ai_operator.config import OperatorSettings

from .conftest import FakeRunner, ScriptedChatModel


class FixedAgents:
    def __init__(self, agent) -> None:
        self.agent = agent

    def get(self, model=None):
        return self.agent


def test_serves_the_operator_page_and_the_gateway_assets(settings: OperatorSettings) -> None:
    with TestClient(create_app(settings)) as client:
        page = client.get("/ui/")
        assert page.status_code == 200 and "AI Operator" in page.text
        assert "Talk to your lakehouse" not in page.text
        assert client.get("/ui/operator.js").status_code == 200
        assert client.get("/ui/app.js").status_code == 200  # the gateway's chat script
        assert client.get("/", follow_redirects=False).headers["location"] == "/ui/"


def test_lists_the_three_tools(settings: OperatorSettings) -> None:
    with TestClient(create_app(settings)) as client:
        names = [t["name"] for t in client.get("/v1/tools").json()["tools"]]
        assert names == ["show_commits", "show_commit_write_stats", "show_commit_partitions"]
        info = client.get("/v1/info").json()
        assert info["name"] == "hudi-ai-operator" and info["mcp_enabled"] is False


def test_prompt_states_the_table_rule() -> None:
    without = build_system_prompt(OperatorSettings(llm_provider="ollama"))
    assert "ask for it before calling a tool" in without
    with_default = build_system_prompt(
        OperatorSettings(llm_provider="ollama", default_table_path="/data/orders")
    )
    assert "The default table is `/data/orders`" in with_default


def test_chat_turn_runs_a_tool_and_streams_the_answer(
    settings: OperatorSettings, registry, runner: FakeRunner
) -> None:
    model = ScriptedChatModel(
        messages=iter(
            [
                AIMessage(
                    content="",
                    tool_calls=[
                        {"name": "show_commits", "id": "call-1",
                         "args": {"table_path": "/data/orders", "limit": 2}}
                    ],
                ),
                AIMessage(content="The table has 2 commits."),
            ]
        )
    )
    with TestClient(create_app(settings)) as client:
        app = client.app
        app.state.agents = FixedAgents(
            build_agent(model, registry, app.state.sessions.checkpointer, settings)
        )
        with client.stream(
            "POST", "/v1/chat",
            json={"message": "show commits of /data/orders", "session_id": "s1", "stream": True},
        ) as response:
            body = "".join(response.iter_text())

    events = [line.split(": ", 1)[1] for line in body.splitlines() if line.startswith("event: ")]
    assert "tool_call" in events and "tool_result" in events and events[-1] == "done"
    assert runner.calls == [("/data/orders", ["commits", "show", "--limit", "2"])]
    done = json.loads(body.split("event: done")[1].split("data: ", 1)[1].splitlines()[0])
    assert done["message"] == "The table has 2 commits."
