#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# The video and audio test clips are stored as one archive, src/test/fixtures/video-fixtures.zip, which the hudi-utilities
# build unpacks into the test classpath under /video. The generate-*.sh scripts read and write clips in this directory tree.
#
#   ./pack-video-fixtures.sh unpack   puts the archived clips into this tree, keeping any clip already here
#   ./pack-video-fixtures.sh pack     rebuilds the archive and video-fixtures-manifest.txt from the clips in this tree,
#                                     then removes the clips from it
#
# The archive is reproducible: entries are stored uncompressed in name order with a fixed timestamp.
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
ZIP="$DIR/../../fixtures/video-fixtures.zip"
MANIFEST="$DIR/video-fixtures-manifest.txt"

clips() {
  (cd "$DIR" && find . -type f \( -name '*.mp4' -o -name '*.mkv' -o -name '*.webm' -o -name '*.mov' -o -name '*.avi' -o -name '*.ts' \) \
    | sed 's|^\./||' | LC_ALL=C sort)
}

case "${1:-}" in
  unpack)
    unzip -n -q "$ZIP" -d "$DIR"
    ;;
  pack)
    [ -n "$(clips)" ] || { echo "no clips under $DIR: run '$0 unpack' first" >&2; exit 1; }
    mkdir -p "$(dirname "$ZIP")"
    rm -f "$ZIP"
    (cd "$DIR" && clips | while read -r clip; do TZ=UTC touch -t 198001010000 "$clip"; done)
    (cd "$DIR" && clips | TZ=UTC zip -X -0 -q "$ZIP" -@)
    {
      echo "# Clips in src/test/fixtures/video-fixtures.zip: SHA-256 and path. Written by pack-video-fixtures.sh."
      (cd "$DIR" && clips | while read -r clip; do shasum -a 256 "$clip"; done)
    } > "$MANIFEST"
    (cd "$DIR" && clips | while read -r clip; do rm -f "$clip"; done)
    ;;
  *)
    echo "usage: $0 unpack|pack" >&2
    exit 2
    ;;
esac
