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
"""Local CLI adapter for the configuration tools pending the shared helper in #21205."""

import argparse
import json
import sys

from config_catalog import ENGINES, ConfigError


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ConfigError("INVALID_ARGUMENT", message, f"Run {self.prog} --help for usage.")


def catalog_parser(description):
    parser = Parser(description=description, allow_abbrev=False)
    parser.add_argument("--catalog", help="Catalog path or release (defaults to the bundled catalog)")
    parser.add_argument("--engine", choices=ENGINES, help="Writer engine")
    return parser


def run(command, main):
    try:
        result = main()
        result.update(command=command, engine="python", row_count=len(result["rows"]))
        result.setdefault("total_rows", result["row_count"])
        result["truncated"] = result["total_rows"] > result["row_count"]
        print(json.dumps(result, allow_nan=False))
        return 0
    except ConfigError as exc:
        error = {"code": exc.code, "message": str(exc), "remedy": exc.remedy}
    except OSError as exc:
        error = {"code": "INPUT_ERROR", "message": f"Cannot read {exc.filename}.",
                 "remedy": "Check the input path and permissions, or supply a catalog file."}
    except RecursionError:
        error = {"code": "INVALID_CATALOG", "message": "Catalog is too deeply nested.",
                 "remedy": "Regenerate the catalog from the release source."}
    print(json.dumps({"command": command, "error": error}))
    return 1
