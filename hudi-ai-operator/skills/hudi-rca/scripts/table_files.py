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
"""Access plain side files only. Timeline and commit metadata are read through hudi-rs."""

import posixpath
from io import TextIOWrapper
from pathlib import Path
from urllib.parse import urlsplit

from diagnostic_cli import DiagnosticError


class TableFiles:
    def __init__(self, path):
        import javaproperties
        from pyarrow.fs import FileSystem

        uri = urlsplit(path)
        try:
            self.fs, self.base = FileSystem.from_uri(path if uri.scheme else str(Path(path).absolute()))
        except ValueError as exc:
            raise DiagnosticError(
                "CAPABILITY_NOT_AVAILABLE",
                "Unsupported filesystem.",
                "Use a mounted table or a URI supported by PyArrow.",
            ) from exc
        self.meta = posixpath.join(self.base, ".hoodie")
        try:
            with self.fs.open_input_stream(self.meta + "/hoodie.properties", compression=None) as stream:
                self.properties = javaproperties.loads(stream.read())
        except FileNotFoundError as exc:
            raise DiagnosticError(
                "TABLE_NOT_FOUND", "No .hoodie/hoodie.properties at this path.", "Supply the table base path."
            ) from exc
        version = self.properties.get("hoodie.table.version")
        if version not in {"6", "8", "9", "10"}:
            raise DiagnosticError(
                "CAPABILITY_NOT_AVAILABLE",
                f"Unsupported table version {version}.",
                "Use a version 6, 8, 9 or 10 table.",
            )
        self.info = {
            "path": path,
            "version": version,
            "name": self.properties.get("hoodie.table.name"),
            "type": self.properties.get("hoodie.table.type"),
        }

    def files(self, subdir, recursive=False):
        from pyarrow.fs import FileSelector

        selector = FileSelector(self.meta + "/" + subdir, recursive=recursive, allow_not_found=True)
        return sorted((f for f in self.fs.get_file_info(selector) if f.is_file), key=lambda f: f.path)

    def lines(self, path):
        with self.fs.open_input_stream(path, compression=None) as stream:
            for line in TextIOWrapper(stream, encoding="utf-8"):
                if line.strip():
                    yield line.strip()
