# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0","avro==1.12.2"]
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
"""Compare two completed writes or a recorded schema and an incoming Avro record."""

from pathlib import Path

from commit_schemas import COLUMNS, CommitSchemas, changes, parse_schema
from diagnostic_cli import instant, result, run, table_parser


def main():
    parser = table_parser(__doc__)
    parser.add_argument("--from", dest="base", type=instant, help="Baseline commit (latest for --incoming)")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--to", type=instant, help="Commit to compare against the baseline")
    target.add_argument("--incoming", type=Path, help="Local Avro schema JSON file")
    args = parser.parse_args()
    if args.to and not args.base:
        parser.error("--to requires --from")

    commits = CommitSchemas(args.path)
    start = commits.require(args.base) if args.base else commits.times[-1]
    before = commits.schema(start)
    if args.incoming:
        after = parse_schema(args.incoming.read_text(encoding="utf-8"))
    else:
        after = commits.schema(commits.require(args.to))
    rows = changes(start, args.to or "incoming", before, after)
    return result(COLUMNS, rows, commits.info, args.limit, engine="hudi-rs")


if __name__ == "__main__":
    raise SystemExit(run("schema_diff", main))
