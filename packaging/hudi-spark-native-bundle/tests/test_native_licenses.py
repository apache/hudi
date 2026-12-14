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

"""Exercise the native license collector and JAR assembly offline with Python 3.11+ and JDK 17."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

MODULE = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(MODULE / "comet/licenses"), str(MODULE / "tests"), *sys.path]):
    import collect
    from verify_native_licenses import verify


class TestNativeLicenses(unittest.TestCase):
    def test_inventory_and_final_jar(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            workspace = root / "native"
            crates = []
            for name in ("datafusion-comet", "hudi", "hudi-core"):
                crate = workspace / ("core" if name == "datafusion-comet" else name)
                crate.mkdir(parents=True)
                (crate / "NOTICE").write_text("upstream notice\n")
                crates.append({"id": name, "name": name, "version": "1.0.0", "source": "registry+test",
                               "manifest_path": str(crate / "Cargo.toml")})
            report = {
                "crates": [{"package": c} for c in crates],
                "licenses": [{"text": "shared license", "used_by": [{"crate": c} for c in crates]}],
            }
            (workspace / "core/native-LICENSE").write_text("vendored copyright")
            source = b"header attribution\nimplementation code\n"
            (workspace / "hudi-core/header.h").write_bytes(source)
            (root / "supplements.json").write_text(json.dumps({
                "bundled": {"datafusion-comet@1.0.0": ["native-LICENSE"]},
                "upstream": [{"packages": ["hudi-core@1.0.0"], "crate_path": "header.h", "lines": [[1, 1]],
                              "url": "https://example.org/header.h", "sha256": hashlib.sha256(source).hexdigest()}],
            }))
            std = root / "share/doc/rust/COPYRIGHT-library.html"
            std.parent.mkdir(parents=True)
            std.write_text("Rust library notices")
            lib = root / "libcomet.so"
            lib.write_bytes(b"ELF")
            output = root / "META-INF/hudi-native"

            def command(args, **kwargs):
                if args[0] == "rustc":
                    return str(root) if "--print" in args else "host: aarch64-unknown-linux-gnu"
                self.assertEqual(args[0].name, "cargo-about")
                self.assertEqual(kwargs["cwd"], workspace)
                self.assertIn("--frozen", args)
                self.assertEqual(args[args.index("--manifest-path") + 1], "core/Cargo.toml")
                self.assertEqual(args[args.index("--features") + 1], "contrib-hudi")
                self.assertEqual(args[args.index("--target") + 1], "aarch64-unknown-linux-gnu")
                return json.dumps(report)

            with (patch.object(collect, "HERE", root),
                  patch.object(collect.subprocess, "check_output", side_effect=command)):
                collect.collect(workspace, lib, output)

            jar = root / "bundle.jar"
            with zipfile.ZipFile(jar, "w") as bundle:
                bundle.write(lib, "org/apache/comet/linux/aarch64/libcomet.so")
                bundle.writestr("META-INF/LICENSE", "project license\n")
                bundle.writestr("META-INF/NOTICE", "project notice\n")
                for path in output.rglob("*"):
                    if path.is_file():
                        bundle.write(path, path.relative_to(root))

            subprocess.run(["java", MODULE / "src/build/java/BundleNativeLicenses.java", jar], check=True)
            verify(jar)
            with zipfile.ZipFile(jar) as bundle:
                prefix = f"META-INF/hudi-native/{hashlib.sha256(b'ELF').hexdigest()}/"
                info = json.loads(bundle.read(prefix + "inventory.json"))
                self.assertEqual(set(info["packages"]), {"datafusion-comet@1.0.0", "hudi@1.0.0", "hudi-core@1.0.0"})
                self.assertEqual(bundle.read(prefix + std.name), b"Rust library notices")
                self.assertTrue(bundle.read("META-INF/LICENSE").startswith(b"project license\n"))
                licenses = bundle.read("META-INF/LICENSE-binary")
                self.assertEqual(licenses.count(b"shared license"), 1)
                self.assertIn(b"Used by: datafusion-comet@1.0.0\n\nvendored copyright", licenses)
                self.assertIn(b"Used by: hudi-core@1.0.0\n\nheader attribution", licenses)
                self.assertNotIn(b"implementation code", licenses)
                notice = bundle.read("META-INF/NOTICE")
                self.assertTrue(notice.startswith(b"project notice\n"))
                self.assertEqual(notice.count(b"upstream notice"), 1)


if __name__ == "__main__":
    unittest.main()
