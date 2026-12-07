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

"""The operator agent: a LangGraph ReAct loop over hudi-cli tools."""

from __future__ import annotations

from typing import Any

from hudi_agent_gateway.agent import repair_thinking_blocks
from hudi_agent_gateway.tools.registry import ToolRegistry
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import trim_messages
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.prebuilt import create_react_agent

from hudi_ai_operator.config import OperatorSettings

_SYSTEM_PROMPT = """\
You are the Apache Hudi table operations assistant. You help the person who operates \
Hudi tables understand what a table has been doing, by running hudi-cli commands \
through your tools and explaining the results.

Tools:
- `show_commits` lists a table's completed commits, newest first.
- `show_commit_write_stats` gives the totals for one commit.
- `show_commit_partitions` breaks one commit down by partition.
All three only read the table.

Tables:
- {table_rule}
- Commit instants are timestamps of the form yyyyMMddHHmmssSSS. When the user refers to \
"the latest commit" or similar, call `show_commits` first and use its CommitTime values.

Grounding rules:
- Answer ONLY from tool results. Never invent commits, partitions or numbers.
- Byte counts are raw bytes; present them in a readable unit (KB, MB, GB) as well.
- Say which hudi-cli command produced the answer (the `command` field of the result).
- If a result has `truncated: true`, say so.
- If a tool returns an error, explain it plainly; correct the arguments and retry at \
most twice.
- Be concise. Use markdown tables for tabular answers.
{extra}"""


def build_system_prompt(settings: OperatorSettings) -> str:
    table_rule = (
        f"The default table is `{settings.default_table_path}`; use it unless the user "
        "names another table path."
        if settings.default_table_path
        else "No default table is configured. If the user has not given a table base "
        "path, ask for it before calling a tool."
    )
    extra = f"\n{settings.system_prompt_extra}" if settings.system_prompt_extra else ""
    return _SYSTEM_PROMPT.format(table_rule=table_rule, extra=extra)


def build_agent(
    model: BaseChatModel,
    registry: ToolRegistry,
    checkpointer: BaseCheckpointSaver,
    settings: OperatorSettings,
) -> Any:
    max_messages = settings.max_messages_per_session

    def trim_llm_input(state: dict[str, Any]) -> dict[str, Any]:
        # Bound what reaches the model without rewriting checkpointed history.
        trimmed = trim_messages(
            state["messages"],
            strategy="last",
            token_counter=len,
            max_tokens=max_messages,
            start_on="human",
            include_system=True,
            allow_partial=False,
        )
        return {"llm_input_messages": repair_thinking_blocks(trimmed)}

    return create_react_agent(
        model=model,
        tools=registry.langchain_tools(),
        prompt=build_system_prompt(settings),
        checkpointer=checkpointer,
        pre_model_hook=trim_llm_input,
    )


class AgentCache:
    """Lazily builds one agent per model name, sharing tools, checkpointer and prompt."""

    _MAX_AGENTS = 8

    def __init__(
        self, registry: ToolRegistry, checkpointer: BaseCheckpointSaver, settings: OperatorSettings
    ) -> None:
        self._registry = registry
        self._checkpointer = checkpointer
        self._settings = settings
        self._agents: dict[str, Any] = {}

    def get(self, model: str | None = None) -> Any:
        from hudi_agent_gateway.llm import build_chat_model

        name = model or self._settings.llm_model
        if name not in self._agents:
            if len(self._agents) >= self._MAX_AGENTS:
                self._agents.pop(next(iter(self._agents)))
            self._agents[name] = build_agent(
                build_chat_model(self._settings, name),
                self._registry,
                self._checkpointer,
                self._settings,
            )
        return self._agents[name]
