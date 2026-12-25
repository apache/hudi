# /// script
# requires-python = ">=3.10"
# dependencies = ["javaproperties==0.8.2","pyarrow>=18.1.0"]
# ///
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
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
"""List writer heartbeat files and their last modification times."""

import re

from diagnostic_cli import result, run, table_parser
from table_files import TableFiles


def heartbeats(table, limit=-1):
    rows = [
        [f.base_name, f.mtime_ns // 1_000_000]
        for f in table.files(".heartbeat")
        if re.fullmatch(r"[0-9]+", f.base_name)
    ]
    rows.sort(key=lambda r: r[1], reverse=True)
    return result(["instant", "last_updated_ms"], rows, table.info, limit)


def main():
    args = table_parser(__doc__).parse_args()
    return heartbeats(TableFiles(args.path), args.limit)


if __name__ == "__main__":
    raise SystemExit(run("heartbeats_list", main))
