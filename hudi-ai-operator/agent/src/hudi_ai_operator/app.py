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

"""Application factory: the operator chat API and chat UI in one process.

The chat endpoint, session store, model providers and the UI's scripts and styles
come from the agent gateway. This module supplies the hudi-cli tools, the operator
agent, and the page that fronts them.
"""

from __future__ import annotations

import asyncio
import logging
import shutil
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from fastapi import APIRouter, FastAPI, Request, Response
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from hudi_agent_gateway.api import chat
from hudi_agent_gateway.llm import LLMReadiness, list_models
from hudi_agent_gateway.log import log_event, setup_logging
from hudi_agent_gateway.sessions import SessionStore
from hudi_agent_gateway.tools.registry import ToolRegistry

from hudi_ai_operator import __version__, tools
from hudi_ai_operator.agent import AgentCache
from hudi_ai_operator.cli_runner import HudiCliRunner
from hudi_ai_operator.config import OperatorSettings

logger = logging.getLogger("hudi_ai_operator.app")

meta = APIRouter()


@meta.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "version": __version__}


@meta.get("/ready")
async def ready(request: Request, response: Response) -> dict[str, Any]:
    state = request.app.state
    command = state.settings.cli_command.split()
    cli_ok = bool(command) and shutil.which(command[0]) is not None
    llm_ok, llm_detail = await state.llm_readiness.check()
    checks = {
        "hudi-cli": {
            "ok": cli_ok,
            "detail": "launcher found" if cli_ok else "set HUDI_OPERATOR_CLI_COMMAND",
        },
        "llm": {"ok": llm_ok, "detail": llm_detail},
    }
    all_ok = cli_ok and llm_ok
    if not all_ok:
        response.status_code = 503
    return {"ready": all_ok, "checks": checks}


@meta.get("/v1/tools")
async def list_tools(request: Request) -> dict[str, list[dict[str, object]]]:
    return {"tools": request.app.state.registry.listing()}


@meta.get("/v1/models")
async def models(request: Request) -> dict[str, Any]:
    state = request.app.state
    cache = getattr(state, "models_cache", None)
    if cache is None or time.monotonic() - cache[0] > 60.0:
        cache = (time.monotonic(), await list_models(state.settings))
        state.models_cache = cache
    return {
        "provider": state.settings.llm_provider,
        "default": state.settings.llm_model,
        "models": cache[1],
    }


@meta.get("/v1/info")
async def info(request: Request) -> dict[str, Any]:
    s = request.app.state.settings
    # Field names follow the gateway's /v1/info so its chat script can be reused as is.
    return {
        "name": "hudi-ai-operator",
        "version": __version__,
        "provider": s.llm_provider,
        "model": s.llm_model,
        "catalog": "",
        "schema": "",
        "sql_backend": "hudi-cli",
        "lakehouse_url": "",
        "trino_url": "",
        "trino_ui_url": "",
        "mcp_enabled": False,
        "default_table_path": s.default_table_path,
    }


def create_app(settings: OperatorSettings | None = None) -> FastAPI:
    s = settings or OperatorSettings()
    setup_logging(s.log_level)

    runner = HudiCliRunner(s)
    registry = ToolRegistry()
    tools.register(registry, runner, s)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = s
        app.state.registry = registry
        app.state.llm_readiness = LLMReadiness(s)
        app.state.sessions = SessionStore(s)
        app.state.agents = AgentCache(registry, app.state.sessions.checkpointer, s)
        sweeper = asyncio.create_task(app.state.sessions.sweep_loop())
        log_event(
            logger,
            "operator_started",
            version=__version__,
            provider=s.llm_provider,
            model=s.llm_model,
            tools=len(registry),
            cli_configured=runner.configured,
        )
        try:
            yield
        finally:
            sweeper.cancel()

    app = FastAPI(title="hudi-ai-operator", version=__version__, lifespan=lifespan)
    app.include_router(meta)
    app.include_router(chat.router)  # POST /v1/chat, from the gateway

    operator_ui = resources.files("hudi_ai_operator") / "ui"
    gateway_ui = resources.files("hudi_agent_gateway") / "ui"

    # The operator's own page and script; everything else under /ui is the gateway's.
    @app.get("/ui/", include_in_schema=False)
    @app.get("/ui/index.html", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(str(operator_ui / "index.html"), media_type="text/html")

    @app.get("/ui/operator.js", include_in_schema=False)
    async def operator_js() -> FileResponse:
        return FileResponse(str(operator_ui / "operator.js"), media_type="text/javascript")

    app.mount("/ui", StaticFiles(directory=str(gateway_ui)), name="ui")

    @app.get("/", include_in_schema=False)
    async def root() -> RedirectResponse:
        return RedirectResponse(url="/ui/")

    return app
