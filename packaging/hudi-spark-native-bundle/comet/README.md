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
cached location in CI). Linux release builds also use Python 3.10+ and curl for the
[native licenses](#native-licenses). `COMET_SPARK_PROFILE` selects the Comet Spark profile
(default `spark-3.5`); the default `release` make target compiles for the build
machine's CPU, so portable artifacts should use Comet's per-platform release
targets via `COMET_MAKE_TARGET`. For `release-nogit`, the script runs `release`
with Git metadata disabled so the native build still enables `contrib-hudi`.

The bundle then builds against the result with:

```bash
mvn clean package -DskipTests -Dspark3.5 \
  -Dcomet.hudi.build -Ddatafusion.comet.version=1.2.0-hudi-261216 \
  -pl packaging/hudi-spark-native-bundle -am
```

`-Dcomet.hudi.build` adds the `hudi-spark-comet` glue module (the Comet scan
provider that extracts Hudi file slices at plan time) to the reactor and to the
bundle. At runtime the native scan is off until
`spark.comet.scan.hudi.enabled=true` is set; without it the bundle behaves
exactly like one built against the published Comet.

## Native licenses

In the Linux bundle, `META-INF/LICENSE` points to the Rust license texts in
`META-INF/LICENSE-binary`. `META-INF/NOTICE` includes upstream notices.
`META-INF/hudi-native/<library-sha256>/` holds the Cargo package inventory
and Rust standard library attributions. The inventory covers the Linux target,
so the bundle excludes the macOS libraries that Comet's `release-linux` target
also builds.

In `licenses/supplements.json`, mark a reviewed license source with `replaces`
when cargo-about returns only a non-Apache-2.0 SPDX template. The value names
the template being replaced. Each package version and template needs a match.
Keep supplemental notices, copyright lines and vendored code declarations
separate from these replacements.

Run the offline tests and verifier from `packaging/hudi-spark-native-bundle`
with Python 3.10+. The tests also require Git and JDK 17.
If the sources JAR is present alongside the bundle, the verifier also checks
that it contains no native libraries.

```bash
python3 -m unittest discover -s tests -v
python3 tests/verify_native_licenses.py target/hudi-spark3.5-native-bundle_2.12-1.3.0-SNAPSHOT.jar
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
