<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Engine compatibility analysis

Use before a migration or to investigate a linkage error or read/write
mismatch. Follow the [shared checks](README.md). Ask for the planned or
failing operation, engine and runtime version, connector artifact and
release, table version and features. Check the artifact's engine target
and Scala binary version where applicable against the runtime. For a
linkage error request the first failing symbol and check for duplicate
jars in the classpaths actually used by the failing processes.

## Hudi

<!-- TODO(#21205): Add the table_desc.py call and identify the persisted table version and type fields. -->

Load `changing/table-versions` and, for writer defaults, `writing/writers`.
Use `table_desc.py` on the base path to establish the persisted table
version and type, or get them from the tool's table header. Keep the Hudi
bundle release separate from the integer table version.

Pass `spark` or `flink` as `$engine` and full numeric releases such as
`3.5.4` and `1.1.2` as `$runtime` and `$bundle`. Repeat `--feature` for
confirmed capabilities. Omit it for a baseline check. For a vendor build
or snapshot ask for the matching release evidence before comparing.

```sh
python3 "$health_dir/scripts/compat_check.py" --path "$table" --engine "$engine" --engine-version "$runtime" --bundle-version "$bundle" --feature "$feature"
```

1. This tool queries `compat-matrix.json`. The top-level `engine` identifies
   the tool backend. Compare each row's `engine`, `engine_version`,
   `bundle_version`, `table_version` and `features` with the target
   environment. Read each `mode` independently.
2. Report `unsupported` for `INCOMPATIBLE`. Preserve `unknown` entries
   even when another requirement fails. `UNKNOWN` calls for release-specific
   evidence. A binding unable to open the table gives no compatibility verdict.
3. `COMPATIBLE` covers the engine and Hudi **major.minor** families and
   the table version and features checked. The tool echoes full versions
   without checking patch releases or the artifact itself. Report target
   mismatches separately. Request release-specific evidence for patch
   compatibility or an unknown build target.

## Iceberg

<!-- TODO(#21298): Add the table_properties.py call for the Iceberg format version and enabled features. -->

The Hudi bundle matrix is **not supported for this format**. Use Iceberg
`table_properties.py` or request the format version and enabled features.
Load `iceberg/write-properties` for write mode and `iceberg/row-level-changes`
for delete handling. Check the reader or writer against its own Iceberg
runtime and catalog support for those features. If support is undocumented,
request the connector's release matrix and leave it unknown.

**Return** one finding per affected mode, versions compared, failing or
unverified requirements, source and the next check. Avoid proposing a table
upgrade based on a classpath error alone.
