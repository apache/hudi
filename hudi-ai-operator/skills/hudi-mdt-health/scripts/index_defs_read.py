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
"""List configured index definitions and their source fields."""

import json
from urllib.parse import unquote

from metadata_cli import Parser, ToolError, run


def definitions(table):
    from pyarrow.fs import FileSystem, FileType

    # HoodieTableMetaClient.getIndexDefinitionPath allows a table-relative override.
    relative = table.options.get("hoodie.table.index.defs.path", ".hoodie/.index_defs/index.json")
    if (
        any(part in ("", ".", "..") for part in relative.split("/"))
        or unquote(relative) != relative
        or "\\" in relative
        or ":" in relative
    ):
        raise ToolError(
            "INVALID_INDEX_DEFINITION",
            "Unsafe relative index definition path.",
            "Check hoodie.table.index.defs.path.",
        )
    # hudi-rs preserves the Hadoop s3a scheme, but PyArrow expects s3.
    base_url = table.data.base_url
    if base_url.startswith("s3a://"):
        base_url = "s3://" + base_url.removeprefix("s3a://")
    fs, root = FileSystem.from_uri(base_url)
    path = root.rstrip("/") + "/" + relative
    if fs.get_file_info(path).type == FileType.NotFound:
        if "hoodie.table.index.defs.path" in table.options:
            raise ToolError(
                "INDEX_DEFINITION_NOT_FOUND",
                "The configured index definition file is missing.",
                "Check hoodie.table.index.defs.path and storage access.",
            )
        return {}
    with fs.open_input_stream(path) as stream:
        entries = json.load(stream)["indexDefinitions"]
    for name, definition in entries.items():
        sources = definition.get("sourceFields")
        if (
            definition.get("indexName") != name
            or not isinstance(definition.get("indexType"), str)
            or not isinstance(sources, list)
            or not all(isinstance(col, str) for col in sources)
        ):
            raise ToolError(
                "INVALID_INDEX_DEFINITION",
                "An index has an invalid name, type or source list.",
                "Check the index definitions file.",
            )
    return entries


def indexes(args, table):
    rows = [
        {"index_name": d["indexName"], "index_type": d["indexType"], "source_columns": d["sourceFields"]}
        for d in definitions(table).values()
    ]
    return ["index_name", "index_type", "source_columns"], sorted(rows, key=lambda row: row["index_name"])


def main(argv=None):
    return run(__file__, Parser(__doc__), indexes, argv)


if __name__ == "__main__":
    raise SystemExit(main())
