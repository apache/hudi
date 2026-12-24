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
"""List files recorded in the metadata table for a single data partition."""

from metadata_cli import Parser, procedure, relative, run


def files(args, table):
    table.check_partition(args.partition)
    table.require("files")
    fields = {"file_path": str}
    # The procedure defaults to just 100 files. Limit only after counting the complete response.
    return list(fields), procedure(
        args, "show_metadata_table_files", fields, path=args.path, partition=args.partition, limit=2147483647
    )


def main(argv=None):
    parser = Parser(__doc__, procedure=True)
    parser.add_argument(
        "--partition", required=True, type=relative, help="Relative data partition, '' for unpartitioned"
    )
    return run(__file__, parser, files, argv)


if __name__ == "__main__":
    raise SystemExit(main())
