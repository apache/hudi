# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Replay one exact, read-only describe tool invocation for an offline agent run."""

import json
import shlex
import sys
from pathlib import Path


def main(args):
    fixtures = json.loads(Path(__file__).with_name("fixtures.json").read_text())
    result = fixtures.get(shlex.join(args))
    if result is None:
        sys.exit("Unexpected tool or arguments for this fixture")
    if "stdin" in result and sys.stdin.read().strip() != result.pop("stdin"):
        sys.exit("Unexpected writer input")

    result["command"] = Path(args[0]).stem
    if "error" in result:
        print(json.dumps(result))
        return 1

    # Expand the common envelope omitted from each fixture.
    result.setdefault("engine", "python")
    count = len(result["rows"])
    total = result.setdefault("total_rows", count)
    result.update(row_count=count, truncated=count < total)
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
