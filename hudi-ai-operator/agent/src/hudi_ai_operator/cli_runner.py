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

"""Runs one hudi-cli command as a subprocess and returns its JSON result.

hudi-cli is asked for JSON through ``HUDI_CLI_OUTPUT_FORMAT`` and told which table
to use through ``HUDI_CLI_TABLE_PATH``. The JSON result is one line on stdout; the
JVM and Spring also write start-up lines there, so the result is located rather
than assumed to be the whole output.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
from typing import Any

from hudi_ai_operator.config import OperatorSettings

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
# Lines that are never part of a command's own message.
_NOISE_RE = re.compile(
    r"^(Main called|Table command getting loaded"
    r"|\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}"  # log lines
    r"|\s+at \S+\(.*\)"  # stack frames
    r"|\s+\.\.\. \d+ more"
    r"|Caused by: "
    r"|WARNING: )"
)
_MAX_ERROR_CHARS = 1500


class HudiCliError(Exception):
    """The command ran but did not produce a result."""


class HudiCliRunner:
    def __init__(self, settings: OperatorSettings) -> None:
        self._command = shlex.split(settings.cli_command)
        self._timeout = settings.cli_timeout_seconds

    @property
    def configured(self) -> bool:
        return bool(self._command)

    async def run(self, table_path: str, args: list[str]) -> dict[str, Any]:
        """Run ``<cli_command> <args...>`` against ``table_path``.

        Arguments are passed as an argument vector, never through a shell.
        """
        if not self._command:
            raise HudiCliError(
                "hudi-cli is not configured; set HUDI_OPERATOR_CLI_COMMAND to its launcher"
            )
        env = dict(os.environ)
        env["HUDI_CLI_OUTPUT_FORMAT"] = "json"
        env["HUDI_CLI_TABLE_PATH"] = table_path
        try:
            proc = await asyncio.create_subprocess_exec(
                *self._command,
                *args,
                env=env,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except OSError as e:
            raise HudiCliError(f"could not start hudi-cli ({self._command[0]}): {e}") from e
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), self._timeout)
        except (TimeoutError, asyncio.CancelledError) as e:
            proc.kill()
            await proc.wait()
            if isinstance(e, asyncio.CancelledError):
                raise
            raise HudiCliError(f"hudi-cli exceeded the {self._timeout:g}s time limit") from e
        return parse_output(stdout.decode(errors="replace"), stderr.decode(errors="replace"))


def parse_output(stdout: str, stderr: str = "") -> dict[str, Any]:
    """Return the JSON result found in ``stdout``, or raise with the command's message."""
    lines = [_ANSI_RE.sub("", line) for line in stdout.splitlines()]
    for line in reversed(lines):
        text = line.strip()
        if text.startswith("{"):
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict) and "columns" in parsed and "rows" in parsed:
                return parsed
    # No result: the command answered with a plain message, or failed.
    message = "\n".join(line for line in lines if line.strip() and not _NOISE_RE.match(line))
    if not message:
        message = "\n".join(
            line for line in stderr.splitlines() if line.strip() and not _NOISE_RE.match(line)
        )
    raise HudiCliError(message.strip()[:_MAX_ERROR_CHARS] or "hudi-cli produced no output")
