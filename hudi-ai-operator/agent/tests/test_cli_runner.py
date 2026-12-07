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

"""Locating the JSON result in hudi-cli output, and running the launcher."""

from __future__ import annotations

import stat
from pathlib import Path

import pytest

from hudi_ai_operator.cli_runner import HudiCliError, HudiCliRunner, parse_output
from hudi_ai_operator.config import OperatorSettings

RESULT = '{"columns":["CommitTime"],"rows":[{"CommitTime":"20260902203146512"}],"row_count":1}'


def test_finds_result_after_startup_lines() -> None:
    stdout = "Main called\nTable command getting loaded\n" + RESULT + "\n"
    assert parse_output(stdout)["rows"] == [{"CommitTime": "20260902203146512"}]


def test_plain_message_becomes_the_error() -> None:
    stdout = "Main called\nTable command getting loaded\nCommit 123 not found in Commits [...]\n"
    with pytest.raises(HudiCliError, match="Commit 123 not found"):
        parse_output(stdout)


def test_exception_output_is_reduced_to_its_message() -> None:
    stdout = (
        "Main called\n"
        "\x1b[31mHoodie table not found in path /tmp/nope/.hoodie\x1b[0m\n"
        "\x1b[31morg.apache.hudi.exception.TableNotFoundException: Hoodie table not found\n"
        "\tat org.apache.hudi.common.util.ConfigUtils.fetchConfigs(ConfigUtils.java:740)\n"
        "2026-12-07 12:32:09.733 ERROR 7612 --- [main] o.s.b.SpringApplication : run failed\n"
    )
    with pytest.raises(HudiCliError) as e:
        parse_output(stdout)
    message = str(e.value)
    assert message.startswith("Hoodie table not found in path /tmp/nope/.hoodie")
    assert "\x1b" not in message and "ConfigUtils.java" not in message
    assert "SpringApplication" not in message


def test_a_json_line_that_is_not_a_result_is_ignored() -> None:
    with pytest.raises(HudiCliError):
        parse_output('{"unrelated": true}\n')


def _launcher(tmp_path: Path, body: str) -> str:
    script = tmp_path / "fake-cli.sh"
    script.write_text("#!/bin/sh\n" + body)
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return str(script)


async def test_runner_passes_table_format_and_arguments(tmp_path: Path) -> None:
    launcher = _launcher(
        tmp_path,
        'echo "Main called"\n'
        'echo "{\\"columns\\":[\\"a\\"],\\"rows\\":[{\\"a\\":\\"$HUDI_CLI_TABLE_PATH '
        '$HUDI_CLI_OUTPUT_FORMAT $*\\"}]}"\n',
    )
    runner = HudiCliRunner(OperatorSettings(llm_provider="ollama", cli_command=launcher))
    result = await runner.run("/data/orders", ["commits", "show", "--limit", "5"])
    assert result["rows"] == [{"a": "/data/orders json commits show --limit 5"}]


async def test_runner_does_not_use_a_shell(tmp_path: Path) -> None:
    launcher = _launcher(tmp_path, 'echo "{\\"columns\\":[],\\"rows\\":[{\\"n\\":\\"$#\\"}]}"\n')
    runner = HudiCliRunner(OperatorSettings(llm_provider="ollama", cli_command=launcher))
    result = await runner.run("/t", ["commits", "show; touch " + str(tmp_path / "pwned")])
    assert result["rows"] == [{"n": "2"}]
    assert not (tmp_path / "pwned").exists()


async def test_runner_times_out(tmp_path: Path) -> None:
    launcher = _launcher(tmp_path, "sleep 5\n")
    settings = OperatorSettings(
        llm_provider="ollama", cli_command=launcher, cli_timeout_seconds=0.2
    )
    with pytest.raises(HudiCliError, match="time limit"):
        await HudiCliRunner(settings).run("/t", ["commits", "show"])


async def test_unconfigured_runner_says_how_to_configure() -> None:
    runner = HudiCliRunner(OperatorSettings(llm_provider="ollama"))
    with pytest.raises(HudiCliError, match="HUDI_OPERATOR_CLI_COMMAND"):
        await runner.run("/t", ["commits", "show"])
