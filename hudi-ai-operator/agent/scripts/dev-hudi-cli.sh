#!/usr/bin/env bash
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

# Runs one hudi-cli command from a source checkout, non-interactively.
#
#   dev-hudi-cli.sh commits show --limit 5
#
# The table and output format come from the environment:
#   HUDI_CLI_TABLE_PATH=/path/to/table  HUDI_CLI_OUTPUT_FORMAT=json
#
# Build once before first use, from the repository root:
#   mvn -Pspark3 -pl hudi-cli compile -DskipTests
#   mvn -Pspark3 -pl hudi-cli dependency:build-classpath \
#       -Dmdep.outputFile=hudi-cli/target/cli.classpath -Dmdep.includeScope=compile

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
CLASSES="${REPO_ROOT}/hudi-cli/target/classes"
CLASSPATH_FILE="${REPO_ROOT}/hudi-cli/target/cli.classpath"

if [ ! -d "${CLASSES}" ] || [ ! -f "${CLASSPATH_FILE}" ]; then
  echo "hudi-cli is not built. See the build commands at the top of $0." >&2
  exit 2
fi

JAVA_BIN="${JAVA_HOME:+${JAVA_HOME}/bin/}java"
exec "${JAVA_BIN}" \
  -Dspring.main.banner-mode=off \
  -Dspring.shell.history.enabled=false \
  -Dlogging.level.root=ERROR \
  -cp "${CLASSES}:$(cat "${CLASSPATH_FILE}")" \
  org.apache.hudi.cli.Main "$@"
