<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Hudi-built Apache DataFusion Comet

This directory builds Comet from a pinned upstream commit with a small set of
Hudi-maintained source changes, producing the artifact
`hudi-spark-native-bundle` consumes when the native Hudi scan is enabled. The
changes add a native Hudi table scan to Comet: the Spark side hands each task
its file slices, and the native side reads them (Parquet decode plus
merge-on-read log merging) through [hudi-rs](https://github.com/apache/hudi-rs),
statically linked into `libcomet`. A file slice with no log files is its base
file, which Comet's own native Parquet scan reads with the scan's data filters;
`spark.comet.scan.hudi.base.files.as.parquet.enabled=false` keeps those slices on
hudi-rs.

The integration uses Comet's contrib extension points: the Spark side
(`hudi-spark-comet`) registers a `CometScanContrib` and a `PlanDataInjector`
through `META-INF/services`, the plan carries the Hudi scan in Comet's
`ContribScan` envelope, and the native side handles it under the `contrib-hudi`
Cargo feature, which `build_comet.sh` enables.

## Layout

- `COMET_PIN` - the Comet repository and commit, and the version the modified
  build installs as (upstream version plus a `-hudi-<yymmdd>` suffix, the date of
  the last change to the build, with `.<n>` for a later change the same day, so
  the unmodified Central artifact can never satisfy the dependency by accident).
  Until the Comet fixes the bundle relies on are merged upstream, the pin is a
  commit on a fork that adds them to Comet 1.2.0, and that commit patches
  DataFusion to a fork revision with the sort-spill fix (apache/datafusion#26953);
  `COMET_PIN` names both. The hudi-rs revision is pinned
  by the patches to `native/Cargo.toml` and locked by the patch to `native/Cargo.lock`.
- `patches/` - one patch per Comet file the integration changes, at the file's
  path in Comet's tree plus `.patch`, applied with `git apply` to a clean
  checkout of the pinned commit.
- `overlay/` - full copies of the Comet files the integration adds, mirroring
  Comet's tree.
- `OVERLAY_MANIFEST` - for each patched file, the upstream blob SHA its patch
  was written against (or `new` for added files). `build_comet.sh` verifies the
  manifest before applying anything, so bumping `COMET_COMMIT` fails loudly on
  any file where upstream moved instead of silently discarding the upstream
  change, and fails on a patch or added file the manifest does not list.
- `build_comet.sh` - clone at the pin, verify, patch and overlay, build (cargo
  release plus Maven), and install to the local Maven repository.

## Building

```bash
export JAVA_HOME=<jdk-17>
./build_comet.sh
```

Requires git, JDK 17, and a Rust toolchain (rustup picks the version from
Comet's `rust-toolchain.toml`). The checkout and build happen under
`target/comet-build` by default (`COMET_BUILD_DIR` overrides; point it at a
cached location in CI). Linux release builds also use Python 3.11+ for the
[native licenses](#native-licenses). `COMET_SPARK_PROFILE` selects the Comet Spark profile
(default `spark-3.5`); the default `release` make target compiles for the build
machine's CPU, so portable artifacts should use Comet's per-platform release
targets via `COMET_MAKE_TARGET`.

The bundle then builds against the result with:

```bash
mvn clean package -DskipTests -Dspark3.5 \
  -Dcomet.hudi.build -Ddatafusion.comet.version=1.2.0-hudi-261210 \
  -pl packaging/hudi-spark-native-bundle -am
```

`-Dcomet.hudi.build` adds the `hudi-spark-comet` glue module (the Comet scan
provider that extracts Hudi file slices at plan time) to the reactor and to the
bundle. At runtime the native scan is off until
`spark.comet.scan.hudi.enabled=true` is set; without it the bundle behaves
exactly like one built against the published Comet.

## Native licenses

For a Linux release, `build_comet.sh` caches cargo-about 0.9.0, locked Cargo
dependencies and [supplemental license sources](licenses/supplements.json).
Downloads of the tool and supplements are checked against pinned SHA-256 digests.
During packaging, cargo-about runs offline with [about.toml](licenses/about.toml)
and the `contrib-hudi` feature. The build records the final `libcomet.so` link
command reported by rustc, preserving Cargo's configured linker. The collector
matches the Rust archives in that command to their licenses and fails if a
linked crate is missing or the library digest has changed.

In the shaded JAR, `META-INF/LICENSE` points to the license texts and vendored
attributions in `META-INF/LICENSE-binary`. Upstream notices are appended to
`META-INF/NOTICE`. The linked package inventory and Rust standard library
attributions are under `META-INF/hudi-native/<library-sha256>/`. When changing
dependencies, review the supplemental sources and verify the bundle on each release architecture.

From `packaging/hudi-spark-native-bundle`, run the tests with Python 3.11+ and
JDK 17 on `PATH`, or pass a finished JAR to the standalone verifier.
On Linux with a Rust toolchain, the tests also build an offline Cargo project
to check custom linker selection.

```bash
python3 tests/test_native_licenses.py -v
python3 tests/verify_native_licenses.py target/hudi-spark4.1-native-bundle_2.13-1.3.0-SNAPSHOT.jar
```

## Changing the integration

Edit a checkout of Comet at the pinned commit (or let `build_comet.sh` create
one), then write each changed file's patch and copy each added file back, and
refresh `OVERLAY_MANIFEST`. A patch keeps the license header above its first
`diff --git` line, which `git apply` skips:

```bash
git -C <checkout> diff <commit> -- <path>     # body of patches/<path>.patch
git -C <checkout> rev-parse <commit>:<path>   # blob SHA for a changed file
```

Bumping `COMET_COMMIT` or the hudi-rs version requires re-running the native
bundle validation with `NATIVE_HUDI_SCAN=1` (see
`packaging/bundle-validation/spark_native/`).
