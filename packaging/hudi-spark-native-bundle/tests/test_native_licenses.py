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

"""Exercise the native license collector and JAR assembly offline with Python 3.10+ and JDK 17."""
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
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.workspace = self.root / "native"
        self.lib = self.root / "libcomet.so"
        self.lib.write_bytes(b"ELF")
        self.output = self.root / "META-INF/hudi-native"
        self.jar = self.root / "bundle.jar"
        self.sources = self.root / "bundle-sources.jar"
        self.assemble = ["java", MODULE / "src/build/java/BundleNativeLicenses.java", self.jar, self.sources]

        crates = []
        for name in ("datafusion-comet", "hudi", "hudi-core"):
            crate = self.workspace / ("core" if name == "datafusion-comet" else name)
            crate.mkdir(parents=True)
            (crate / "NOTICE").write_text("upstream notice\n")
            crates.append({"id": name, "name": name, "version": "1.0.0",
                           "source": "registry+test" if name == "hudi-core" else None,
                           "manifest_path": str(crate / "Cargo.toml")})
        self.report = {
            "crates": [{"package": c} for c in crates],
            "licenses": [
                {"id": "Apache-2.0", "source_path": None, "text": "shared license",
                 "used_by": [{"crate": c} for c in crates[:2]]},
                {"id": "MIT", "source_path": None, "text": "Copyright (c) <year> <copyright holders>",
                 "used_by": [{"crate": crates[2]}]},
            ],
        }
        header = b"header attribution\nimplementation code\n"
        license_text = b"MIT license with copyright"
        (self.workspace / "hudi-core/header.h").write_bytes(header)
        (self.workspace / "hudi-core/LICENSE").write_bytes(license_text)
        (self.workspace / "hudi-core/native-LICENSE").write_text("vendored copyright")
        self.rules = {
            "bundled": {"hudi-core@1.0.0": ["native-LICENSE"]},
            "upstream": [
                {"packages": ["hudi-core@1.0.0"], "crate_path": "header.h", "lines": [[1, 1]],
                 "url": "https://example.org/header.h", "sha256": hashlib.sha256(header).hexdigest()},
                {"packages": ["hudi-core@1.0.0"], "crate_path": "LICENSE", "replaces": "MIT",
                 "url": "https://example.org/LICENSE", "sha256": hashlib.sha256(license_text).hexdigest()},
            ],
        }

    def test_missing_cargo_license(self):
        self.report["licenses"].pop()
        with self.assertRaisesRegex(ValueError, "without license text.*hudi-core@"):
            collect.cargo_licenses(self.report, self.rules)

    def test_attributions_cannot_replace_a_template(self):
        self.rules["upstream"].pop()
        with self.assertRaisesRegex(ValueError, "MIT SPDX template.*hudi-core@"):
            collect.cargo_licenses(self.report, self.rules)

    def test_each_template_needs_its_own_replacement(self):
        self.report["licenses"].append(dict(self.report["licenses"][-1], id="ISC"))
        with self.assertRaisesRegex(ValueError, "ISC SPDX template.*hudi-core@"):
            collect.cargo_licenses(self.report, self.rules)

    def collect_inventory(self):
        subprocess.run(["git", "init", "-q", self.root], check=True)
        (self.root / "NOTICE").write_text("workspace notice\n")
        (self.root / "LICENSE").write_text("workspace license\n")
        (self.root / "supplements.json").write_text(json.dumps(self.rules))
        std = self.root / "share/doc/rust/COPYRIGHT-library.html"
        std.parent.mkdir(parents=True)
        std.write_text("Rust library notices")
        check_output = subprocess.check_output
        features = "contrib-hudi,jemalloc"

        def command(args, **kwargs):
            if args[0] == "git":
                return check_output(args, **kwargs)
            if args[0] == "rustc":
                return str(self.root) if "--print" in args else "host: aarch64-unknown-linux-gnu"
            self.assertEqual(args[0].name, "cargo-about")
            self.assertEqual(kwargs["cwd"], self.workspace)
            self.assertIn("--frozen", args)
            self.assertEqual(args[args.index("--manifest-path") + 1], "core/Cargo.toml")
            self.assertEqual(args[args.index("--features") + 1], features)
            self.assertEqual(args[args.index("--target") + 1], "aarch64-unknown-linux-gnu")
            return json.dumps(self.report)

        with (patch.dict("os.environ", COMET_FEATURES=features),
              patch.object(collect, "HERE", self.root),
              patch.object(collect.subprocess, "check_output", side_effect=command)):
            collect.collect(self.workspace, self.lib, self.output)
        return self.output / hashlib.sha256(b"ELF").hexdigest()

    def test_collected_resources(self):
        resources = self.collect_inventory()
        info = json.loads((resources / "inventory.json").read_text())
        self.assertEqual(set(info["packages"]), {"datafusion-comet@1.0.0", "hudi@1.0.0", "hudi-core@1.0.0"})
        licenses = (resources / "LICENSE-binary.fragment").read_bytes()
        self.assertEqual(licenses.count(b"shared license"), 1)
        self.assertNotIn(b"<copyright holders>", licenses)
        self.assertIn(b"Used by: datafusion-comet@1.0.0, hudi@1.0.0\n\nworkspace license", licenses)
        self.assertIn(b"Used by: hudi-core@1.0.0\n\nMIT license with copyright", licenses)
        self.assertIn(b"Used by: hudi-core@1.0.0\n\nvendored copyright", licenses)
        self.assertIn(b"Used by: hudi-core@1.0.0\n\nheader attribution", licenses)
        self.assertNotIn(b"implementation code", licenses)
        notice = (resources / "NOTICE.fragment").read_bytes()
        self.assertIn(b"Used by: datafusion-comet@1.0.0, hudi@1.0.0\n\nworkspace notice", notice)
        self.assertEqual(notice.count(b"upstream notice"), 1)

    def write_jars(self, resources, missing=None):
        with zipfile.ZipFile(self.jar, "w") as bundle:
            bundle.write(self.lib, "org/apache/comet/linux/aarch64/libcomet.so")
            for arch in ("aarch64", "x86_64"):
                bundle.writestr(f"org/apache/comet/darwin/{arch}/libcomet.dylib", b"Mach-O")
            bundle.writestr("arrow_cdata_jni/aarch_64/libarrow_cdata_jni.dylib", b"Arrow")
            bundle.writestr("META-INF/LICENSE", "project license\n")
            bundle.writestr("META-INF/NOTICE", "project notice\n")
            for path in resources.iterdir():
                if path.name != missing:
                    bundle.write(path, path.relative_to(self.root))
        with zipfile.ZipFile(self.sources, "w") as bundle:
            bundle.writestr("Example.java", "class Example {}")
            bundle.write(self.lib, "org/apache/comet/linux/aarch64/libcomet.so")
            bundle.writestr("arrow_cdata_jni/x86_64/arrow_cdata_jni.dll", b"PE")
            bundle.writestr("arrow_cdata_jni/aarch_64/libarrow_cdata_jni.dylib", b"Mach-O")
            bundle.writestr("librocksdbjni-osx-arm64.jnilib", b"Mach-O")

    def test_incomplete_resources_leave_both_jars_unchanged(self):
        resources = self.collect_inventory()
        for missing in ("inventory.json", "COPYRIGHT-library.html", "LICENSE-binary.fragment", "NOTICE.fragment"):
            with self.subTest(missing=missing):
                self.write_jars(resources, missing)
                before = self.jar.read_bytes(), self.sources.read_bytes()
                result = subprocess.run(self.assemble, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(missing, result.stderr)
                self.assertEqual(before, (self.jar.read_bytes(), self.sources.read_bytes()))

    def test_macos_only_bundle_is_unchanged(self):
        with zipfile.ZipFile(self.jar, "w") as bundle:
            bundle.writestr("org/apache/comet/darwin/aarch64/libcomet.dylib", b"Mach-O")
        before = self.jar.read_bytes()
        subprocess.run(self.assemble, check=True)
        self.assertEqual(self.jar.read_bytes(), before)

    def test_final_jar(self):
        resources = self.collect_inventory()
        self.write_jars(resources)
        with self.assertRaisesRegex(ValueError, "Native binary.*libcomet.so"):
            verify(self.jar)
        subprocess.run(self.assemble, check=True)
        verify(self.jar)
        with zipfile.ZipFile(self.sources) as bundle:
            self.assertEqual(bundle.namelist(), ["Example.java"])
        with zipfile.ZipFile(self.jar) as bundle:
            self.assertFalse(any(name.endswith("/libcomet.dylib") for name in bundle.namelist()))
            self.assertEqual(bundle.read("arrow_cdata_jni/aarch_64/libarrow_cdata_jni.dylib"), b"Arrow")
            std = resources.relative_to(self.root) / "COPYRIGHT-library.html"
            self.assertEqual(bundle.read(str(std)), b"Rust library notices")
            self.assertTrue(bundle.read("META-INF/LICENSE").startswith(b"project license\n"))
            self.assertTrue(bundle.read("META-INF/NOTICE").startswith(b"project notice\n"))

        with zipfile.ZipFile(self.jar, "a") as bundle:
            bundle.writestr("org/apache/comet/darwin/aarch64/libcomet.dylib", b"Mach-O")
        with self.assertRaisesRegex(ValueError, "libcomet.dylib"):
            verify(self.jar)


if __name__ == "__main__":
    unittest.main()
