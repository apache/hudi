#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0"]
# ///
"""Find candidate issues for the table and the Hudi releases writing it."""

from health_cli import Parser, catalog, run, version


def match(args, table, options):
    columns = ["table_version", "writer_version", "symptom", "fixed_in", "source", "id"]
    current = int(options["hoodie.table.version"])
    issues = catalog("known-issues.json")["entries"]
    rows = [[current, writer, issue["symptom"], issue.get("fixed_in"), issue.get("source"), issue["id"]]
            for writer in dict.fromkeys(args.writer_version)
            for issue in issues
            if current in issue["table_versions"] and writer in issue["writer_versions"]]
    return columns, rows


def main(argv=None):
    parser = Parser(description=__doc__)
    parser.add_argument("--writer-version", action="append", type=version, required=True,
                        help="Hudi release, once per writer (repeatable)")
    return run("known_issues_match", parser, match, argv)


if __name__ == "__main__":
    raise SystemExit(main())
