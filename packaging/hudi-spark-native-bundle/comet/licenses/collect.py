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
import os
from pathlib import Path
import re
import shutil
import subprocess

from prepare import read_source

HERE = Path(__file__).parent


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def about_report(workspace, target):
    tool = workspace.parent / "dev/target/hudi-license-tools/cargo-about"
    return json.loads(subprocess.check_output([
        tool, "generate", "--fail", "--frozen", "--format", "json", "--target", target,
        "--manifest-path", "core/Cargo.toml", "--features", os.environ["COMET_FEATURES"],
        "--config", HERE / "about.toml",
    ], cwd=workspace))


def cargo_licenses(report, rules):
    crates = {}
    key_by_id = {}
    for item in report["crates"]:
        crate = item["package"]
        key = f"{crate['name']}@{crate['version']}"
        if key in crates:
            raise ValueError(f"Ambiguous Cargo package: {key}")
        crates[key] = crate
        key_by_id[crate["id"]] = key
    if not crates:
        raise ValueError("Empty cargo-about dependency graph")

    reviewed = set(rules["bundled"])
    replacements = defaultdict(set)
    for spec in rules["upstream"]:
        reviewed.update(spec["packages"])
        if "replaces" in spec:
            replacements[spec["replaces"]].update(spec["packages"])
    check_supplement_versions(crates, reviewed)
    licenses = defaultdict(set)
    missing = set(crates)
    for entry in report["licenses"]:
        if not entry["used_by"]:
            continue
        owners = {key_by_id[usage["crate"]["id"]] for usage in entry["used_by"]}
        if not entry["text"].strip():
            raise ValueError(f"Missing cargo-about license text for {sorted(owners)}")
        missing.difference_update(owners)
        # A notice or a vendored attribution cannot replace a crate's SPDX template.
        if entry["source_path"] is None and entry["id"] != "Apache-2.0":
            if unreviewed := owners - replacements[entry["id"]]:
                raise ValueError(f"Missing replacement for {entry['id']} SPDX template for {sorted(unreviewed)} "
                                 "in supplements.json")
            continue
        licenses[entry["text"].encode()].update(owners)
    if missing:
        raise ValueError(f"Cargo packages without license text: {sorted(missing)}")
    return crates, licenses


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


def check_supplement_versions(packages, reviewed):
    reviewed_names = {key.partition("@")[0] for key in reviewed}
    unreviewed = [key for key in packages if key not in reviewed and key.partition("@")[0] in reviewed_names]
    if unreviewed:
        raise ValueError(f"Review package versions missing from supplements.json: {', '.join(unreviewed)}")


def supplements(crates, rules, cache):
    repositories = defaultdict(set)
    for key, crate in crates.items():
        root = Path(crate["manifest_path"]).parent
        if not (crate["source"] or "").startswith("registry+"):
            repo = subprocess.check_output(["git", "-C", root, "rev-parse", "--show-toplevel"], text=True).strip()
            repositories[Path(repo)].add(key)
        paths = list(attributions(root))
        paths.extend(root / path for path in rules["bundled"].get(key, []))
        for path in paths:
            yield path.name, path.read_bytes(), {key}
        for spec in rules["upstream"]:
            if key in spec["packages"]:
                yield Path(spec["url"]).name, read_source(spec, root, cache), {key}

    # Read the shared LICENSE and NOTICE once for all crates in each Git workspace.
    for repo, owners in repositories.items():
        for path in attributions(repo, repository=True):
            yield path.name, path.read_bytes(), owners


def section(title, sha, groups):
    chunks = [f"\n\n{title} for libcomet.so {sha}\n".encode()]
    for data, owners in sorted(groups.items(), key=lambda item: (sorted(item[1]), item[0])):
        chunks.extend([("\nUsed by: " + ", ".join(sorted(owners)) + "\n\n").encode(), data, b"\n"])
    return b"".join(chunks)


def write_inventory(output, info, licenses, notices):
    sha = info["sha256"]
    output.mkdir(parents=True, exist_ok=True)
    for previous in output.iterdir():
        if re.fullmatch(r"[0-9a-f]{64}", previous.name) and previous.is_dir():
            shutil.rmtree(previous)
    out = output / sha
    out.mkdir()
    for name, title, groups in [("LICENSE-binary", "Rust licenses", licenses), ("NOTICE", "Rust notices", notices)]:
        data = section(title, sha, groups)
        (out / (name + ".fragment")).write_bytes(data)
        info[name] = dict(sha256=hashlib.sha256(data).hexdigest(), size=len(data), texts=len(groups))
    sysroot = Path(subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip())
    std = out / "COPYRIGHT-library.html"
    shutil.copyfile(sysroot / "share/doc/rust" / std.name, std)
    info["rust_std_copyright_sha256"] = sha256_file(std)
    (out / "inventory.json").write_text(json.dumps(info, indent=2, sort_keys=True) + "\n")


def collect(workspace, library, output):
    workspace = workspace.resolve()
    rustc = subprocess.check_output(["rustc", "-vV"], text=True)
    target = next(line.removeprefix("host: ") for line in rustc.splitlines() if line.startswith("host: "))
    rules = json.loads((HERE / "supplements.json").read_text())
    crates, licenses = cargo_licenses(about_report(workspace, target), rules)

    notices = defaultdict(set)
    cache = workspace.parent / "dev/target/hudi-license-sources"
    for name, data, owners in supplements(crates, rules, cache):
        if not data.strip():
            raise ValueError(f"Empty {name} for {sorted(owners)}")
        groups = notices if name.upper().startswith("NOTICE") else licenses
        groups[data].update(owners)

    if missing := set(crates).difference(*licenses.values()):
        raise ValueError(f"Missing supplemental license text for {sorted(missing)}")
    info = dict(sha256=sha256_file(library), target=target, rustc=rustc, packages=sorted(crates))
    write_inventory(output, info, licenses, notices)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("workspace", "library", "output"):
        parser.add_argument(arg, type=Path)
    collect(**vars(parser.parse_args()))
