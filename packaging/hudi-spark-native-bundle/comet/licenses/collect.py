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

"""Collect the Rust license resources shipped in the Hudi-built Comet JAR."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tomllib

from prepare import read_source

HERE = Path(__file__).parent


def package_root(archive, workspace):
    """Cargo writes rustc's source inputs next to each release archive."""
    deps = archive.with_name(archive.stem.removeprefix("lib") + ".d")
    with deps.open() as f:
        source = shlex.split(f.readline().split(": ", 1)[1])[0]
    for parent in (workspace / source).resolve().parents:
        if (parent / "Cargo.toml").is_file() and "package" in tomllib.loads((parent / "Cargo.toml").read_text()):
            return parent
    raise ValueError(f"No crate manifest for {archive} ({source})")


def about_report(workspace, target):
    tool = workspace.parent / "dev/target/hudi-license-tools/cargo-about"
    return json.loads(subprocess.check_output([
        tool, "generate", "--fail", "--frozen", "--format", "json", "--target", target,
        "--manifest-path", "core/Cargo.toml", "--features", "contrib-hudi", "--config", HERE / "about.toml",
    ], cwd=workspace))


def attributions(root, repository=False):
    """Collect standalone notices and attributions alongside cargo-about's license texts."""
    for path in sorted(root.iterdir()):
        if path.is_file() and re.match(r"^(?:notice|copyright|patents|license-third-party)(?:$|[._-])", path.name, re.I):
            yield path
        elif repository and path.is_file() and re.match(r"^licen[cs]e(?:$|[._-])", path.name, re.I):
            # Git workspaces can append project-specific attributions to their root license.
            yield path
        elif path.is_dir() and path.name.lower() in {"licenses", "notices"}:
            yield from sorted(f for f in path.rglob("*") if f.is_file())


def check_supplement_versions(linked, rules):
    reviewed = set(rules["bundled"])
    reviewed.update(key for spec in rules["upstream"] for key in spec["packages"])
    reviewed_names = {key.partition("@")[0] for key in reviewed}
    unreviewed = [key for key in linked if key not in reviewed and key.partition("@")[0] in reviewed_names]
    if unreviewed:
        raise ValueError(f"Review linked package versions missing from supplements.json: {', '.join(unreviewed)}")


def supplements(root, key, source, rules, cache):
    paths = list(attributions(root))
    if not (source or "").startswith("registry+"):
        # Git workspaces can keep their license and NOTICE above the crate directory.
        repo = subprocess.check_output(["git", "-C", root, "rev-parse", "--show-toplevel"], text=True).strip()
        paths.extend(attributions(Path(repo), repository=True))
    paths.extend(root / path for path in rules["bundled"].get(key, []))
    for path in paths:
        yield path.name, path.read_bytes()
    for spec in rules["upstream"]:
        if key in spec["packages"]:
            yield Path(spec["url"]).name, read_source(spec, root, cache)


def section(title, sha, groups):
    chunks = [f"\n\n{title} for libcomet.so {sha}\n".encode()]
    for data, owners in sorted(groups.items(), key=lambda item: (sorted(item[1]), item[0])):
        chunks.extend([("\nUsed by: " + ", ".join(sorted(owners)) + "\n\n").encode(), data, b"\n"])
    return b"".join(chunks)


def collect(workspace, receipt, library, output):
    workspace = workspace.resolve()
    link = json.loads(receipt.read_text())
    sha = hashlib.sha256(library.read_bytes()).hexdigest()
    if link["sha256"] != sha:
        raise ValueError("Stale libcomet.so link receipt")
    if not link["archives"]:
        raise ValueError("Empty libcomet link receipt")
    sysroot = Path(subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()).resolve()
    archives = (Path(a).resolve(strict=True) for a in link["archives"])
    roots = {package_root(a, workspace) for a in archives if not a.is_relative_to(sysroot)}
    roots.add(workspace / "core")  # rustc links the cdylib's own object files directly
    rustc = subprocess.check_output(["rustc", "-vV"], text=True)
    target = next(line.removeprefix("host: ") for line in rustc.splitlines() if line.startswith("host: "))
    licenses, notices = defaultdict(set), defaultdict(set)
    packages = {}
    for entry in about_report(workspace, target)["licenses"]:
        for usage in entry["used_by"]:
            crate = usage["crate"]
            root = Path(crate["manifest_path"]).resolve().parent
            if root not in roots:
                continue
            key = f"{crate['name']}@{crate['version']}"
            if not entry["text"].strip():
                raise ValueError(f"Missing cargo-about license text for {key}")
            licenses[entry["text"].encode()].add(key)
            packages[root] = key, crate["source"]
    if missing := roots - packages.keys():
        raise ValueError(f"Linked crates missing from cargo-about: {sorted(missing)}")
    linked = sorted(key for key, _ in packages.values())
    if len(set(linked)) != len(linked):
        raise ValueError("Ambiguous name and version among linked Cargo packages")

    rules = json.loads((HERE / "supplements.json").read_text())
    check_supplement_versions(linked, rules)
    cache = workspace.parent / "dev/target/hudi-license-sources"
    for root, (key, source) in packages.items():
        for name, data in supplements(root, key, source, rules, cache):
            (notices if name.upper().startswith("NOTICE") else licenses)[data].add(key)

    output.mkdir(parents=True, exist_ok=True)
    for previous in output.iterdir():
        if re.fullmatch(r"[0-9a-f]{64}", previous.name) and previous.is_dir():
            shutil.rmtree(previous)
    out = output / sha
    out.mkdir()
    info = dict(sha256=sha, target=target, rustc=rustc, packages=linked)
    for name, title, groups in [("LICENSE-binary", "Rust licenses", licenses), ("NOTICE", "Rust notices", notices)]:
        data = section(title, sha, groups)
        (out / (name + ".fragment")).write_bytes(data)
        info[name] = dict(sha256=hashlib.sha256(data).hexdigest(), size=len(data), texts=len(groups))
    std = out / "COPYRIGHT-library.html"
    shutil.copyfile(sysroot / "share/doc/rust" / std.name, std)
    info["rust_std_copyright_sha256"] = hashlib.sha256(std.read_bytes()).hexdigest()
    (out / "inventory.json").write_text(json.dumps(info, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("workspace", "receipt", "library", "output"):
        parser.add_argument(arg, type=Path)
    collect(**vars(parser.parse_args()))
