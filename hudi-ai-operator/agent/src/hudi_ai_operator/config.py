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

"""Operator configuration.

Every knob is an environment variable prefixed ``HUDI_OPERATOR_`` (the provider
API keys keep their standard unprefixed names). The model settings are inherited
from the agent gateway so both services are configured the same way.
"""

from __future__ import annotations

from hudi_agent_gateway.config import GatewaySettings
from pydantic import Field
from pydantic_settings import SettingsConfigDict


class OperatorSettings(GatewaySettings):
    model_config = SettingsConfigDict(
        env_prefix="HUDI_OPERATOR_", extra="ignore", populate_by_name=True
    )

    # An operator tool runs next to the person using it; do not listen on all interfaces.
    host: str = "127.0.0.1"
    port: int = 8100

    # The command that launches hudi-cli non-interactively. The operation and its
    # arguments are appended, e.g. "<cli_command> commits show --limit 5".
    cli_command: str = ""
    cli_timeout_seconds: float = Field(default=120.0, gt=0)
    # Table used when a question does not name one. Empty means the agent must ask.
    default_table_path: str = ""
