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
"""Show changes between successive recorded schemas on the active timeline."""

from commit_schemas import COLUMNS, CommitSchemas, changes
from diagnostic_cli import instant, result, run, table_parser


def main():
    parser = table_parser(__doc__)
    parser.add_argument("--start", type=instant, help="First change instant to include")
    parser.add_argument("--end", type=instant, help="Last change instant to include")
    args = parser.parse_args()
    if args.start and args.end and args.start > args.end:
        parser.error("--start must not be later than --end")
    commits = CommitSchemas(args.path)
    times = commits.times
    start = times.index(commits.require(args.start)) if args.start else 0
    end = times.index(commits.require(args.end)) if args.end else len(times) - 1

    # Include the preceding commit as a baseline for a change exactly at --start.
    previous = times[max(start - 1, 0)]
    before = commits.schema(previous)
    rows = []
    for timestamp in times[max(start, 1) : end + 1]:
        after = commits.schema(timestamp)
        rows.extend(changes(previous, timestamp, before, after))
        previous, before = timestamp, after
    return result(COLUMNS, rows, commits.info, args.limit, engine="hudi-rs")


if __name__ == "__main__":
    raise SystemExit(run("schema_history", main))
