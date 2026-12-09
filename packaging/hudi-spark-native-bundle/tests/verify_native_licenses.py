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
import sys
import zipfile


def verify_license_packages(section, packages):
    texts = {}
    for block in section.split(b"\nUsed by: ")[1:]:
        owners, data = block.split(b"\n\n", 1)
        digest = hashlib.sha256(data.removesuffix(b"\n")).hexdigest()
        for owner in owners.decode().split(", "):
            texts.setdefault(owner, set()).add(digest)
    if texts.keys() != set(packages):
        raise ValueError("LICENSE-binary packages differ from inventory")
    # Complete BSD header in futures-channel 0.3.34 src/mpsc/queue.rs, lines 1-26.
    queue_license = "9e752188d388918985f0d152d553c7d237d858a9dc2e51b97cb1b20e6c15ec7a"
    if "futures-channel@0.3.34" in texts and queue_license not in texts["futures-channel@0.3.34"]:
        raise ValueError("Missing futures-channel@0.3.34 MPSC queue BSD license")


def verify(jar):
    """Independently check the license materials from the finished binary JAR."""
    with zipfile.ZipFile(jar) as bundle:
        names = bundle.namelist()
        entries = [name for name in names if name.endswith("/libcomet.so")]
        if not entries:
            raise ValueError("Missing libcomet.so")
        for name in ("META-INF/LICENSE", "META-INF/LICENSE-binary", "META-INF/NOTICE"):
            if names.count(name) != 1:
                raise ValueError(f"Expected one {name}")
        license_text = bundle.read("META-INF/LICENSE").decode()
        if "META-INF/LICENSE-binary" not in license_text:
            raise ValueError("Missing reference to LICENSE-binary")
        if any(n.startswith("META-INF/hudi-native/") and ("/texts/" in n or n.endswith(".fragment")) for n in names):
            raise ValueError("Unexpected unmerged native license resources")
        for entry in entries:
            sha = hashlib.sha256()
            with bundle.open(entry) as lib:
                for chunk in iter(lambda: lib.read(1024 * 1024), b""):
                    sha.update(chunk)
            digest = sha.hexdigest()
            prefix = f"META-INF/hudi-native/{digest}/"
            info = json.loads(bundle.read(prefix + "inventory.json"))
            if info["sha256"] != digest or not info["packages"]:
                raise ValueError(f"License inventory does not match {entry}")
            for name, title in [("LICENSE-binary", "Rust licenses"), ("NOTICE", "Rust notices")]:
                document = bundle.read("META-INF/" + name)
                header = f"\n\n{title} for libcomet.so {digest}\n".encode()
                offset = document.find(header)
                record = info[name]
                if offset < 0:
                    raise ValueError(f"Missing native {name} section")
                section = document[offset:offset + record["size"]]
                if hashlib.sha256(section).hexdigest() != record["sha256"]:
                    raise ValueError(f"Incorrect native {name} section")
                if name == "LICENSE-binary":
                    verify_license_packages(section, info["packages"])
            std = bundle.read(prefix + "COPYRIGHT-library.html")
            if hashlib.sha256(std).hexdigest() != info["rust_std_copyright_sha256"]:
                raise ValueError("Incorrect Rust standard library notices")
            print(f"Verified {len(info['packages'])} linked packages, {info['LICENSE-binary']['texts']} license texts "
                  f"and {info['NOTICE']['texts']} upstream notices for {entry}")


if __name__ == "__main__":
    verify(sys.argv[1])
