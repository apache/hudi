#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Prepare the pinned cargo-about tool and supplemental license sources for an offline build."""
import argparse
import hashlib
import json
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory

CARGO_ABOUT_VERSION = "0.9.0"
CARGO_ABOUT_SHA256 = {
    "aarch64": "46b202700ea136066cdaca38180da9ab4e7d7534b3418546de858ae0aee4a1cb",
    "x86_64": "7a1a1bfb3ae3b6feabe9e1d6147a6b34b85bd0339bfd8b0ec11b312dee10d99a",
}


def checked(path, sha256):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != sha256:
        raise ValueError(f"SHA-256 mismatch for {path} (expected {sha256})")
    return data


def download(url, dest, sha256):
    if dest.is_file():
        checked(dest, sha256)
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest.parent) as tmp:
        path = Path(tmp) / dest.name
        subprocess.run(["curl", "--fail", "--silent", "--show-error", "--location", "--retry", "3",
                        "--max-time", "120", "--output", path, url], check=True)
        checked(path, sha256)
        path.replace(dest)


def install_cargo_about(tools, arch):
    if arch not in CARGO_ABOUT_SHA256:
        raise ValueError(f"Unsupported cargo-about host: {arch}")
    name = f"cargo-about-{CARGO_ABOUT_VERSION}-{arch}-unknown-linux-musl"
    archive = tools / f"{name}.tar.gz"
    url = f"https://github.com/EmbarkStudios/cargo-about/releases/download/{CARGO_ABOUT_VERSION}/{archive.name}"
    download(url, archive, CARGO_ABOUT_SHA256[arch])
    with tarfile.open(archive, "r:gz") as release, TemporaryDirectory(dir=tools) as tmp:
        binary = Path(tmp) / "cargo-about"
        with release.extractfile(f"{name}/cargo-about") as src, binary.open("wb") as dest:
            shutil.copyfileobj(src, dest)
        binary.chmod(0o755)
        binary.replace(tools / "cargo-about")


def prefetch(cache, sources):
    for spec in sources:
        if "crate_path" in spec:
            continue
        url = spec["url"]
        match = re.fullmatch(r"https://github[.]com/([^/]+/[^/]+)/blob/([a-f0-9]{40})/(.+)", url)
        if not match:
            raise ValueError(f"Expected an immutable GitHub source: {url}")
        raw = "https://raw.githubusercontent.com/" + "/".join(match.groups())
        download(raw, cache / spec["sha256"], spec["sha256"])


def read_source(spec, root, cache):
    path = root / spec["crate_path"] if "crate_path" in spec else cache / spec["sha256"]
    data = checked(path, spec["sha256"])
    if "lines" in spec:
        lines = data.splitlines(keepends=True)
        ranges = spec["lines"]
        if not ranges or any(not 1 <= start <= end <= len(lines) for start, end in ranges):
            raise ValueError(f"Invalid license line range for {spec['url']}")
        return b"\n".join(b"".join(lines[start - 1:end]) for start, end in ranges)
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path, help="Comet's dev/target directory")
    args = parser.parse_args()
    rules = json.loads(Path(__file__).with_name("supplements.json").read_text())
    install_cargo_about(args.target / "hudi-license-tools", platform.machine())
    prefetch(args.target / "hudi-license-sources", rules["upstream"])
