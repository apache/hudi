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
"""Check engine, Hudi bundle, table version and feature compatibility."""

from health_cli import Parser, catalog, run, version


def check(args, table, options):
    matrix = catalog("compat-matrix.json")
    family = args.bundle_version.rsplit(".", 1)[0]
    bundle = matrix["bundles"].get(family)
    current = int(options["hoodie.table.version"])
    features = {options["hoodie.table.type"], *args.feature}
    features.update(filter(None, options.get("hoodie.table.metadata.partitions", "").split(",")))
    if options.get("hoodie.table.cdc.enabled", "false").lower() == "true":
        features.add("cdc")

    rows = []
    for mode in ("read", "write"):
        unsupported, unknown = [], []
        if not bundle:
            unknown.append("bundle family")
        else:
            if args.engine_version.rsplit(".", 1)[0] not in bundle[args.engine]:
                unsupported.append("engine version")
            if current not in bundle[mode]:
                unsupported.append("table version")
            for feature in sorted(features):
                families = matrix["features"].get(feature)
                if families is None:
                    unknown.append(feature)
                elif family not in families or current < matrix["minimum_table_version"].get(feature, 0):
                    unsupported.append(feature)
        status = "INCOMPATIBLE" if unsupported else "UNKNOWN" if unknown else "COMPATIBLE"
        rows.append([mode, args.engine, args.engine_version, args.bundle_version, current,
                     sorted(features), status, unsupported, unknown])
    return ["mode", "engine", "engine_version", "bundle_version", "table_version",
            "features", "status", "unsupported", "unknown"], rows


def main(argv=None):
    parser = Parser(description=__doc__)
    parser.add_argument("--engine", choices=("spark", "flink"), required=True)
    parser.add_argument("--engine-version", type=version, required=True)
    parser.add_argument("--bundle-version", type=version, required=True)
    parser.add_argument("--feature", action="append", default=[],
                        help="Additional feature in use, e.g. index-v2 (repeatable)")
    return run("compat_check", parser, check, argv)


if __name__ == "__main__":
    raise SystemExit(main())
