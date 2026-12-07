<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Hudi AI Operator: chat over hudi-cli (prototype)

A chat page where you ask about a Hudi table in plain language and an agent answers by
running `hudi-cli` commands. This is an end-to-end sample covering three read-only
commands, built to learn what the full AI CLI in RFC-117 will take.

| You ask | Tool | hudi-cli command |
|---|---|---|
| "show the last 5 commits" | `show_commits` | `commits show` |
| "what did commit X write in total?" | `show_commit_write_stats` | `commit show_write_stats` |
| "what did commit X write, by partition?" | `show_commit_partitions` | `commit showpartitions` |

## How it fits together

```
browser ─▶ /ui  ─▶ POST /v1/chat ─▶ agent loop ─▶ tool ─▶ hudi-cli (subprocess) ─▶ table
                                        │                     JSON on stdout
                                        └─▶ model provider (Anthropic, OpenAI, Ollama, ...)
```

- **`hudi-cli`** does the work. Two additions make it usable by a program:
  `HUDI_CLI_OUTPUT_FORMAT=json` renders any tabular result as one line of JSON with raw
  values, and `HUDI_CLI_TABLE_PATH` names the table so a single non-interactive
  invocation needs no `connect`.
- **This package** holds the tools, the operator agent and the page. The chat endpoint,
  session store, model providers and the page's scripts and styles are reused from
  `hudi-agent-gateway`.

## Run it

Build `hudi-cli` once, from the repository root:

```bash
mvn -Pspark3 -pl hudi-cli compile -DskipTests
mvn -Pspark3 -pl hudi-cli dependency:build-classpath \
    -Dmdep.outputFile=hudi-cli/target/cli.classpath -Dmdep.includeScope=compile
```

Install, from this directory:

```bash
uv venv && uv pip install -e ../../hudi-agent-gateway -e ".[dev]"
```

Start the server with a model provider of your choice:

```bash
export HUDI_OPERATOR_CLI_COMMAND="$PWD/scripts/dev-hudi-cli.sh"
export HUDI_OPERATOR_DEFAULT_TABLE_PATH=/path/to/table      # optional

# Claude
export HUDI_OPERATOR_LLM_PROVIDER=anthropic ANTHROPIC_API_KEY=...
export HUDI_OPERATOR_LLM_MODEL=<model id>
# or OpenAI:  HUDI_OPERATOR_LLM_PROVIDER=openai OPENAI_API_KEY=...
# or local:   HUDI_OPERATOR_LLM_PROVIDER=ollama HUDI_OPERATOR_LLM_MODEL=qwen3:8b

.venv/bin/hudi-ai-operator serve
```

Open <http://127.0.0.1:8100/ui/>. With a hosted provider, the tool results (commit
times, partition paths, counts) are sent to that provider; use a local model if they
must stay on the machine.

## Test

```bash
.venv/bin/python -m pytest
```

The tests use a fake `hudi-cli` and a scripted model, so they need neither a JVM nor a
network.

## Known limits of the prototype

- Each tool call starts a JVM, about five seconds on a laptop.
- Only results that `hudi-cli` renders as a table become JSON. Plain messages and
  failures are passed to the model as error text.
- Read-only. No command that changes a table is exposed.
- No MCP endpoint yet; the tool registry is the gateway's, so adding one is small.
