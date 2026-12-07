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

"""Table-inspection tools backed by hudi-cli.

Each tool maps to one hudi-cli command. Handlers return JSON strings; expected
failures come back as ``{"error": ..., "hint": ...}`` so the agent can read the
message and correct itself. Every result names the exact command that produced it.
"""

from __future__ import annotations

import json
import re
from typing import Annotated, Any

from hudi_agent_gateway.tools.registry import ToolRegistry
from pydantic import Field

from hudi_ai_operator.cli_runner import HudiCliError, HudiCliRunner
from hudi_ai_operator.config import OperatorSettings

_TABLE_PATH_FIELD = Field(
    description="Base path of the Hudi table, e.g. s3://bucket/warehouse/orders or "
    "/data/orders. Leave empty to use the configured default table."
)
_COMMIT_FIELD = Field(description="Commit instant time, e.g. 20260902203146512.")

_SHOW_COMMITS_DESC = (
    "List the completed commits of a Hudi table, newest first, with bytes written, files "
    "added and updated, partitions written, records written, records updated and write "
    "errors for each. Runs the hudi-cli command `commits show`."
)
_WRITE_STATS_DESC = (
    "Show the totals for one commit of a Hudi table: action, bytes written, records written "
    "and average record size in bytes. Runs the hudi-cli command `commit show_write_stats`."
)
_PARTITIONS_DESC = (
    "Show what one commit wrote to each partition of a Hudi table: files added, files "
    "updated, records inserted, records updated, bytes written and write errors. Runs the "
    "hudi-cli command `commit showpartitions`."
)

_INSTANT_RE = re.compile(r"^\d{8,20}$")


def _error(message: str, hint: str = "") -> str:
    payload = {"error": message}
    if hint:
        payload["hint"] = hint
    return json.dumps(payload)


def shape_result(result: dict[str, Any], *, table_path: str, command: str, max_bytes: int) -> str:
    """Attach provenance and keep the payload within the tool-result size limit."""
    rows = list(result.get("rows", []))
    payload: dict[str, Any] = {
        "table_path": table_path,
        "command": command,
        "columns": result.get("columns", []),
        "rows": rows,
        "row_count": len(rows),
        "truncated": False,
    }
    text = json.dumps(payload, default=str)
    while len(text.encode()) > max_bytes and payload["rows"]:
        payload["rows"] = payload["rows"][: len(payload["rows"]) // 2]
        payload["truncated"] = True
        payload["notice"] = (
            f"Showing {len(payload['rows'])} of {len(rows)} rows to fit the size limit. "
            "Ask for fewer rows or a narrower command."
        )
        text = json.dumps(payload, default=str)
    return text


def register(registry: ToolRegistry, runner: HudiCliRunner, settings: OperatorSettings) -> None:
    def resolve_table(table_path: str) -> str | None:
        return table_path.strip() or settings.default_table_path or None

    async def run(table_path: str, args: list[str]) -> str:
        table = resolve_table(table_path)
        if table is None:
            return _error(
                "no table path was given and no default table is configured",
                "Ask the user for the base path of the table.",
            )
        try:
            result = await runner.run(table, args)
        except HudiCliError as e:
            return _error(f"hudi-cli failed: {e}", "Check the table path and the arguments.")
        return shape_result(
            result,
            table_path=table,
            command=" ".join(args),
            max_bytes=settings.tool_result_max_bytes,
        )

    @registry.register("show_commits", _SHOW_COMMITS_DESC)
    async def show_commits(
        table_path: Annotated[str, _TABLE_PATH_FIELD] = "",
        limit: Annotated[
            int, Field(description="Maximum number of commits to return.", ge=1, le=500)
        ] = 20,
        include_archived: Annotated[
            bool, Field(description="Also include commits from the archived timeline.")
        ] = False,
    ) -> str:
        args = ["commits", "show", "--limit", str(limit)]
        if include_archived:
            args += ["--includeArchivedTimeline", "true"]
        return await run(table_path, args)

    @registry.register("show_commit_write_stats", _WRITE_STATS_DESC)
    async def show_commit_write_stats(
        commit: Annotated[str, _COMMIT_FIELD],
        table_path: Annotated[str, _TABLE_PATH_FIELD] = "",
    ) -> str:
        if not _INSTANT_RE.match(commit):
            return _error(
                f"invalid commit instant {commit!r}",
                "Use the CommitTime value returned by show_commits.",
            )
        return await run(table_path, ["commit", "show_write_stats", "--commit", commit])

    @registry.register("show_commit_partitions", _PARTITIONS_DESC)
    async def show_commit_partitions(
        commit: Annotated[str, _COMMIT_FIELD],
        table_path: Annotated[str, _TABLE_PATH_FIELD] = "",
        limit: Annotated[
            int, Field(description="Maximum number of partitions to return.", ge=1, le=1000)
        ] = 100,
    ) -> str:
        if not _INSTANT_RE.match(commit):
            return _error(
                f"invalid commit instant {commit!r}",
                "Use the CommitTime value returned by show_commits.",
            )
        return await run(
            table_path, ["commit", "showpartitions", "--commit", commit, "--limit", str(limit)]
        )
