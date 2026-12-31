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

"""Verify the native bundle's license inventory against the shipped JAR."""
import hashlib
import json
from pathlib import Path
import sys
import zipfile


def verify_license_packages(section, packages):
    owners = set()
    for block in section.split(b"\nUsed by: ")[1:]:
        owners.update(block.partition(b"\n")[0].decode().split(", "))
    if owners != set(packages):
        raise ValueError("LICENSE-binary packages differ from inventory")
    missing = {"datafusion-comet", "hudi"} - {key.partition("@")[0] for key in owners}
    if missing:
        raise ValueError(f"Missing contrib-hudi packages: {sorted(missing)}")


def verify(jar):
    jar = Path(jar)
    sources = jar.with_name(jar.stem + "-sources.jar")
    if sources.is_file():
        with zipfile.ZipFile(sources) as bundle:
            for name in bundle.namelist():
                if name.endswith((".so", ".dylib", ".jnilib", ".dll")):
                    raise ValueError(f"Native binary in {sources.name}: {name}")

    with zipfile.ZipFile(jar) as bundle:
        names = bundle.namelist()
        libraries = [n for n in names if n.startswith("org/apache/comet/")
                     and n.endswith(("/libcomet.so", "/libcomet.dylib"))]
        if len(libraries) != 1 or not libraries[0].endswith("/libcomet.so"):
            raise ValueError("Expected one libcomet.so and no libcomet.dylib in the Linux bundle")
        for name in ("META-INF/LICENSE", "META-INF/LICENSE-binary", "META-INF/NOTICE"):
            if names.count(name) != 1:
                raise ValueError(f"Expected one {name}")
        if any(n.startswith("META-INF/hudi-native/") and ("/texts/" in n or n.endswith(".fragment")) for n in names):
            raise ValueError("Unexpected unmerged native license resources")

        sha = hashlib.sha256()
        with bundle.open(libraries[0]) as lib:
            while chunk := lib.read(1024 * 1024):
                sha.update(chunk)
        digest = sha.hexdigest()
        prefix = f"META-INF/hudi-native/{digest}/"
        info = json.loads(bundle.read(prefix + "inventory.json"))
        if info["sha256"] != digest:
            raise ValueError("License inventory does not match libcomet.so")
        std = prefix + "COPYRIGHT-library.html"
        license_text = bundle.read("META-INF/LICENSE").decode()
        if "META-INF/LICENSE-binary" not in license_text or std not in license_text:
            raise ValueError("Missing native license references")
        if hashlib.sha256(bundle.read(std)).hexdigest() != info["rust_std_copyright_sha256"]:
            raise ValueError("Incorrect Rust standard library notices")

        for name, title in [("LICENSE-binary", "Rust licenses"), ("NOTICE", "Rust notices")]:
            document = bundle.read("META-INF/" + name)
            record = info[name]
            section = document if name == "LICENSE-binary" else document[-record["size"]:]
            header = f"\n\n{title} for libcomet.so {digest}\n".encode()
            if (len(section) != record["size"] or not section.startswith(header)
                    or hashlib.sha256(section).hexdigest() != record["sha256"]):
                raise ValueError(f"Incorrect native {name} section")
            if name == "LICENSE-binary":
                verify_license_packages(section, info["packages"])
        print(f"Verified {len(info['packages'])} Cargo packages, {info['LICENSE-binary']['texts']} license texts "
              f"and {info['NOTICE']['texts']} upstream notices for {libraries[0]}")


if __name__ == "__main__":
    verify(sys.argv[1])
