#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Builds Apache DataFusion Comet from the commit pinned in COMET_PIN, with the
# Hudi changes applied, and installs the artifact into the local Maven
# repository as COMET_VERSION. patches/ holds a patch for each changed Comet
# file and overlay/ a full copy of each added one; OVERLAY_MANIFEST lists every
# file with the upstream blob SHA its patch was written against (or `new`), so
# a pin bump that touches a patched file fails loudly here instead of
# silently discarding the upstream change.
#
# Requirements: git, a Rust toolchain (rustup honors Comet's
# rust-toolchain.toml), and JAVA_HOME pointing at JDK 17.
#
#   COMET_BUILD_DIR   checkout/build location
#                     (default: <this dir>/target/comet-build; cached in CI)
#   COMET_SPARK_PROFILE  Comet Maven profile (default: spark-3.5)
#   COMET_MAKE_TARGET    Comet make target (default: release, which compiles
#                     for the build machine's CPU; use Comet's per-platform
#                     release targets for portable artifacts)
#
# The native library is built with the contrib-hudi Cargo feature, which links
# hudi-rs and the native Hudi scan into libcomet.

set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
eval "$(grep -E '^(COMET_REPO|COMET_COMMIT|COMET_VERSION)=' "$DIR/COMET_PIN")"

BUILD_DIR="${COMET_BUILD_DIR:-$DIR/target/comet-build}"
SPARK_PROFILE="${COMET_SPARK_PROFILE:-spark-3.5}"
MAKE_TARGET="${COMET_MAKE_TARGET:-release}"

echo "Building Comet $COMET_COMMIT as $COMET_VERSION in $BUILD_DIR"

if [ ! -d "$BUILD_DIR/.git" ]; then
  mkdir -p "$(dirname "$BUILD_DIR")"
  git clone --filter=blob:none "$COMET_REPO" "$BUILD_DIR"
fi
git -C "$BUILD_DIR" fetch --quiet origin "$COMET_COMMIT" 2>/dev/null || git -C "$BUILD_DIR" fetch --quiet origin
git -C "$BUILD_DIR" checkout --quiet --force "$COMET_COMMIT"
git -C "$BUILD_DIR" clean -qfd

failed=0
listed=()
while read -r sha file; do
  case "$sha" in ''|'#'*) continue ;; esac
  if [ "$sha" = "new" ]; then
    listed+=("overlay/$file")
    if git -C "$BUILD_DIR" rev-parse -q --verify "$COMET_COMMIT:$file" > /dev/null 2>&1; then
      echo "ERROR: $file is marked new in OVERLAY_MANIFEST but exists upstream at $COMET_COMMIT" >&2
      failed=1
    fi
  else
    listed+=("patches/$file.patch")
    actual="$(git -C "$BUILD_DIR" rev-parse -q --verify "$COMET_COMMIT:$file" 2>/dev/null || true)"
    if [ "$actual" != "$sha" ]; then
      echo "ERROR: upstream $file changed (expected blob $sha, found ${actual:-missing})." >&2
      echo "       Rebase its patch onto the new upstream content and update OVERLAY_MANIFEST." >&2
      failed=1
    fi
  fi
done < "$DIR/OVERLAY_MANIFEST"
# Every patch and added file must be listed, so none is skipped.
while read -r f; do
  if ! printf '%s\n' "${listed[@]}" | grep -qxF "$f"; then
    echo "ERROR: $f is not listed in OVERLAY_MANIFEST" >&2
    failed=1
  fi
done < <(cd "$DIR" && find overlay patches -type f)
if [ "$failed" -ne 0 ]; then
  exit 1
fi

while read -r sha file; do
  case "$sha" in ''|'#'*) continue ;; esac
  if [ "$sha" = "new" ]; then
    mkdir -p "$BUILD_DIR/$(dirname "$file")"
    cp "$DIR/overlay/$file" "$BUILD_DIR/$file"
  else
    git -C "$BUILD_DIR" apply "$DIR/patches/$file.patch"
  fi
done < "$DIR/OVERLAY_MANIFEST"

cd "$BUILD_DIR"
if [[ $(uname -s) == Linux ]]; then
  # The Comet Maven build collects these inputs before it packages the Linux library.
  python3 "$DIR/licenses/prepare.py" "$PWD/dev/target"
  (cd native && cargo fetch --locked)
  ln -sfn "$DIR/licenses" dev/hudi-native-licenses
  # Observe Cargo's release build without replacing any of its configured linkers.
  COMET_REAL_CARGO="$(command -v cargo)"
  export COMET_REAL_CARGO
  mkdir -p dev/target/hudi-license-tools/bin
  ln -sfn "$DIR/licenses/capture-link" dev/target/hudi-license-tools/bin/cargo
  export PATH="$PWD/dev/target/hudi-license-tools/bin:$PATH"
  export COMET_LINK_RECEIPT="$PWD/native/target/release/libcomet.link.json"
  if [[ -d native/target/release && ! -f "$COMET_LINK_RECEIPT" ]]; then
    find native/target/release -name libcomet.so -delete
  fi
fi
./mvnw -q -B versions:set -DnewVersion="$COMET_VERSION" -DgenerateBackupPoms=false -P"$SPARK_PROFILE"
make "$MAKE_TARGET" PROFILES="-P$SPARK_PROFILE" COMET_FEATURES=contrib-hudi

echo "Installed Comet $COMET_VERSION for $SPARK_PROFILE"
