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

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

MODULE = Path(__file__).resolve().parents[1]
TOOLS = MODULE / "comet/licenses"
with patch.object(sys, "path", [str(TOOLS), str(MODULE / "tests"), *sys.path]):
    import collect as collector
    import prepare
    from verify_native_licenses import verify, verify_license_packages


class TestNativeLicenses(unittest.TestCase):
    def test_capture_only_successful_release_link(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            release = root / "target/release"
            release.mkdir(parents=True)
            receipt = release / "libcomet.link.json"
            # Simulate cargo's stdout from rustc --print=link-args. The configured linker and its args stay intact.
            cargo = root / "cargo"
            cargo.write_text('#!/bin/sh\n'
                             'printf "%s\\n" "$RUSTFLAGS" > flags\n'
                             'printf "%s\\n" "$CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER" > linker\n'
                             'cat commands\nexit "${STATUS:-0}"\n')
            cargo.chmod(0o755)
            env = dict(os.environ, COMET_REAL_CARGO=str(cargo), COMET_LINK_RECEIPT=str(receipt),
                       CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER="my-linker", RUSTFLAGS="-Ctarget-cpu=native")
            env.pop("CARGO_ENCODED_RUSTFLAGS", None)
            capture = [str(TOOLS / "capture-link"), "build", "--release"]
            other = '"my-linker" "other.rlib" "-o" "target/debug/libcomet.so"\n'
            final = '"my-linker" "--sysroot=/sdk" "my crate.rlib" "-o" "target/release/libcomet.so"\n'
            (root / "commands").write_text(other)
            subprocess.run(capture, cwd=root, env=env, check=True, capture_output=True)
            self.assertFalse(receipt.exists())
            (release / "libcomet.so").write_bytes(b"ELF")
            (root / "commands").write_text(other + final)
            failed = subprocess.run(capture, cwd=root, env=dict(env, STATUS="3"), capture_output=True)
            self.assertEqual(failed.returncode, 3)
            self.assertFalse(receipt.exists())
            (root / "link.args").write_text(final.split(" ", 1)[1])
            (root / "commands").write_text('"my-linker" "@link.args"\n')
            subprocess.run(capture, cwd=root, env=env, check=True, capture_output=True)
            self.assertEqual((root / "flags").read_text().split(), ["-Ctarget-cpu=native", "--print=link-args"])
            self.assertEqual((root / "linker").read_text().strip(), "my-linker")
            self.assertEqual(json.loads(receipt.read_text()),
                             {"archives": [str(root / "my crate.rlib")], "sha256": hashlib.sha256(b"ELF").hexdigest()})

    @unittest.skipUnless(sys.platform == "linux" and shutil.which("cargo") and shutil.which("rustc"),
                         "requires a Linux Rust toolchain")
    def test_cargo_keeps_the_configured_linker(self):
        host = next(line.split()[1] for line in subprocess.check_output(["rustc", "-vV"], text=True).splitlines()
                    if line.startswith("host:"))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / "src").mkdir()
            (root / "src/main.rs").write_text("fn main() {}")
            (root / "src/lib.rs").write_text('pub extern "C" fn probe() {}')
            (root / "Cargo.toml").write_text('[package]\nname="comet"\nversion="0.1.0"\nedition="2021"\n'
                                            '[lib]\ncrate-type=["cdylib"]\n')
            (root / ".cargo").mkdir()
            (root / ".cargo/config.toml").write_text(f'[target.{host}]\nlinker="config-linker"\n')
            target_linker = "CARGO_TARGET_" + host.upper().replace("-", "_") + "_LINKER"
            for linker in ("config-linker", "env-linker"):
                driver = root / linker
                driver.write_text('#!/bin/sh\nprintf "%s\\n" "$@" >> "$0.log"\nexec cc "$@"\n')
                driver.chmod(0o755)
                receipt = root / "target/release/libcomet.link.json"
                env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", COMET_REAL_CARGO=shutil.which("cargo"),
                           COMET_LINK_RECEIPT=str(receipt), CARGO_HOME=str(root / "cargo-home"),
                           CARGO_TARGET_DIR=str(root / "target"), RUSTFLAGS="-Copt-level=1")
                env.pop(target_linker, None)
                env.pop("CARGO_ENCODED_RUSTFLAGS", None)
                if linker == "env-linker":
                    env[target_linker] = linker  # Takes precedence over .cargo/config.toml.
                    env["CARGO_ENCODED_RUSTFLAGS"] = "-C\x1flink-arg=--sysroot=/"
                subprocess.run([TOOLS / "capture-link", "build", "--release", "--offline"], cwd=root, env=env,
                               check=True, capture_output=True)
                args = Path(str(driver) + ".log").read_text().splitlines()
                outputs = [Path(arg).name for opt, arg in zip(args, args[1:]) if opt == "-o"]
                self.assertIn("libcomet.so", outputs)
                self.assertTrue(any(name == "comet" or name.startswith("comet-") for name in outputs))
                if linker == "env-linker":
                    self.assertIn("--sysroot=/", args)
                self.assertEqual(json.loads(receipt.read_text())["sha256"],
                                 hashlib.sha256((receipt.parent / "libcomet.so").read_bytes()).hexdigest())

    def test_pinned_sources_and_offline_packaging(self):
        data = b"preamble\nnotice one\ncode\nnotice two\n"
        sha = hashlib.sha256(data).hexdigest()
        spec = {"url": "https://github.com/example/lib/blob/" + "1" * 40 + "/NOTICE", "sha256": sha}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache = root / "cache"

            def download(args, **_):
                self.assertNotIn("--retry-all-errors", args)  # Ubuntu 20.04 ships curl 7.68.
                Path(args[args.index("--output") + 1]).write_bytes(data)

            with patch.object(prepare.subprocess, "run", side_effect=download) as fetch:
                with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                    prepare.prefetch(cache, [dict(spec, sha256="0" * 64)])
                self.assertFalse((cache / ("0" * 64)).exists())
                prepare.prefetch(cache, [spec, spec])
                self.assertEqual(fetch.call_count, 2)
            with patch.object(prepare.subprocess, "run", side_effect=AssertionError("network used")):
                prepare.prefetch(cache, [spec])
                self.assertEqual(prepare.read_source(spec, root, cache), data)
                (root / "header.h").write_bytes(data)
                local = dict(spec, crate_path="header.h", lines=[[2, 2], [4, 4]])
                self.assertEqual(prepare.read_source(local, root, cache), b"notice one\n\nnotice two\n")
                with self.assertRaisesRegex(ValueError, "Invalid license line range"):
                    prepare.read_source(dict(local, lines=[[5, 6]]), root, cache)
                (cache / sha).write_bytes(b"corrupt")
                with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                    prepare.read_source(spec, root, cache)
                (cache / sha).unlink()
                with self.assertRaises(FileNotFoundError):
                    prepare.read_source(spec, root, cache)
            with self.assertRaisesRegex(ValueError, "immutable"):
                prepare.prefetch(cache, [dict(spec, url=spec["url"].replace("1" * 40, "main"))])

    def test_install_cached_cargo_about(self):
        with tempfile.TemporaryDirectory() as tmp:
            tools = Path(tmp)
            src = tools / "fixture"
            src.write_bytes(b"cargo-about")
            src.chmod(0o755)
            arch = "aarch64"
            name = f"cargo-about-{prepare.CARGO_ABOUT_VERSION}-{arch}-unknown-linux-musl"
            archive = tools / f"{name}.tar.gz"
            with tarfile.open(archive, "w:gz") as tar:
                tar.add(src, f"{name}/cargo-about")
            sha = hashlib.sha256(archive.read_bytes()).hexdigest()
            with (patch.dict(prepare.CARGO_ABOUT_SHA256, {arch: sha}),
                  patch.object(prepare.subprocess, "run", side_effect=AssertionError("network used"))):
                prepare.install_cargo_about(tools, arch)
                self.assertEqual((tools / "cargo-about").read_bytes(), src.read_bytes())
                self.assertTrue(os.access(tools / "cargo-about", os.X_OK))
                archive.write_bytes(b"corrupt")
                with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                    prepare.install_cargo_about(tools, arch)

    def test_libm_includes_its_complete_license_file(self):
        rules = json.loads((TOOLS / "supplements.json").read_text())
        with tempfile.TemporaryDirectory() as tmp:
            crate = Path(tmp)
            text = b"MIT license\n\nAdditional copyright notices\n"
            (crate / "LICENSE.txt").write_bytes(text)
            files = dict(collector.supplements(crate, "libm@0.2.16", "registry+test", rules, crate))
            self.assertEqual(files.get("LICENSE.txt"), text)

    def test_futures_channel_includes_only_the_complete_queue_license(self):
        rules = json.loads((TOOLS / "supplements.json").read_text())
        key = "futures-channel@0.3.34"
        header = b"/* Copyright (c) 2010-2011 Dmitry Vyukov.\n" + b" * license line\n" * 24 + b" */\n"
        source = header + b"\n//! A mostly lock-free queue.\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.object(prepare, "checked", return_value=source) as read:
                files = dict(collector.supplements(root, key, "registry+test", rules, root))
            self.assertEqual(files.get("queue.rs"), header)
            read.assert_called_once_with(root / "src/mpsc/queue.rs",
                                         "22034085dc22050b708a37854e215fc7cbb16d65edc60370cb5d8f4b7faca18e")
            incomplete = collector.section("Rust licenses", "sha", {header.splitlines()[0]: {key}})
            with self.assertRaisesRegex(ValueError, "MPSC queue BSD license"):
                verify_license_packages(incomplete, [key])

    def test_inventory_and_final_jar(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            src = root / "native"
            deps = root / "deps"
            deps.mkdir()
            archives = []
            usages = []
            for name in ("datafusion-comet", "hudi-core", "hudi", "build-only"):
                crate = src / ("core" if name == "datafusion-comet" else name)
                (crate / "src").mkdir(parents=True)
                (crate / "Cargo.toml").write_text(f'[package]\nname="{name}"\nversion="1.0.0"\nlicense="MIT"\n')
                (crate / "LICENSE").write_text("license text\n")
                (crate / "NOTICE").write_text("tool notice" if name == "build-only" else "upstream notice\n")
                usages.append({"crate": {"name": name, "version": "1.0.0", "source": "registry+test",
                                         "manifest_path": str(crate / "Cargo.toml")}})
                if name in {"hudi", "hudi-core"}:
                    archive = deps / f"lib{name}-123.rlib"
                    archive.touch()
                    archives.append(str(archive))
                    (deps / f"{name}-123.d").write_text(f"{archive}: {crate}/src/lib.rs\n")
            (src / "core/native-LICENSE").write_text("extra native copyright")
            config = root / "config"
            config.mkdir()
            bundled = {"datafusion-comet@1.0.0": ["native-LICENSE"]}
            # The link receipt omits build-only@1.0.0, so its old rule is harmless.
            upstream = {"packages": ["build-only@0.9.0", "hudi-core@1.0.0"], "crate_path": "NOTICE",
                        "url": "https://example.org/NOTICE", "sha256": hashlib.sha256(b"upstream notice\n").hexdigest()}
            rules = config / "supplements.json"
            rules.write_text(json.dumps({"bundled": bundled, "upstream": [upstream]}))
            other_source = dict(usages[1]["crate"], manifest_path=str(root / "other/Cargo.toml"))
            report = {"licenses": [{"text": "license text with actual copyright", "used_by": usages},
                                   {"text": "build-only license", "used_by": [usages[-1]]},
                                   {"text": "unlinked fork", "used_by": [{"crate": other_source}]}]}
            sysroot = root / "toolchain"
            std = sysroot / "share/doc/rust"
            std.mkdir(parents=True)
            (std / "COPYRIGHT-library.html").write_text("Rust library notices")
            lib = root / "libcomet.so"
            lib.write_bytes(b"ELF")
            receipt = root / "link.json"
            receipt.write_text(json.dumps(dict(archives=archives, sha256=hashlib.sha256(b"ELF").hexdigest())))
            output = root / "output"

            def command(args, **_):
                if args[0] == "git":
                    return str(src / "core")
                return str(sysroot) if "--print" in args else "host: aarch64-unknown-linux-gnu"

            with (patch.object(collector, "HERE", config),
                  patch.object(collector, "about_report", return_value=report),
                  patch.object(collector.subprocess, "check_output", side_effect=command)):
                collector.collect(src, receipt, lib, output)
                collector.collect(src, receipt, lib, output)  # a warm Maven build
                # Both types of supplements must be reviewed when a linked crate changes version.
                bundled["datafusion-comet@0.9.0"] = bundled.pop("datafusion-comet@1.0.0")
                upstream["packages"] = ["hudi-core@0.9.0"]
                rules.write_text(json.dumps({"bundled": bundled, "upstream": [upstream]}))
                with self.assertRaisesRegex(ValueError, r"supplements\.json") as error:
                    collector.collect(src, receipt, lib, output)
                self.assertIn("datafusion-comet@1.0.0", str(error.exception))
                self.assertIn("hudi-core@1.0.0", str(error.exception))
            evidence = output / hashlib.sha256(b"ELF").hexdigest()
            info = json.loads((evidence / "inventory.json").read_text())
            self.assertEqual(set(info["packages"]), {"datafusion-comet@1.0.0", "hudi@1.0.0", "hudi-core@1.0.0"})
            with (patch.object(collector, "about_report", return_value={"licenses": []}),
                  patch.object(collector.subprocess, "check_output", side_effect=command),
                  self.assertRaisesRegex(ValueError, "Linked crates missing")):
                collector.collect(src, receipt, lib, output)
            java = MODULE / "src/build/java/BundleNativeLicenses.java"
            jar = root / "bundle.jar"

            def package(data, include_evidence=True):
                with zipfile.ZipFile(jar, "w") as z:
                    z.writestr("org/apache/comet/linux/aarch64/libcomet.so", data)
                    z.writestr("META-INF/LICENSE", "project license\n")
                    z.writestr("META-INF/NOTICE", "project notice\n")
                    if include_evidence:
                        for f in evidence.rglob("*"):
                            if f.is_file():
                                z.write(f, "META-INF/hudi-native/" + str(f.relative_to(output)))
                return subprocess.run(["java", str(java), str(jar)], capture_output=True, text=True)

            success = package(b"ELF")
            self.assertEqual(success.returncode, 0, success.stderr)
            verify(jar)
            with zipfile.ZipFile(jar) as z:
                self.assertTrue(z.read("META-INF/LICENSE").startswith(b"project license"))
                license_binary = z.read("META-INF/LICENSE-binary")
                self.assertEqual(license_binary.count(b"license text with actual copyright"), 1)
                self.assertNotIn(b"build-only", license_binary)
                self.assertNotIn(b"unlinked fork", license_binary)
                self.assertIn(b"extra native copyright", license_binary)
                notice = z.read("META-INF/NOTICE")
                self.assertTrue(notice.startswith(b"project notice"))
                self.assertEqual(notice.count(b"upstream notice"), 1)
                self.assertNotIn(b"tool notice", notice)
                self.assertFalse(any(n.endswith(".fragment") for n in z.namelist()))
            for failed in (package(b"other library"), package(b"ELF", False)):
                self.assertNotEqual(failed.returncode, 0)
                self.assertIn("Missing Rust license inventory", failed.stderr)
            fragment = evidence / "LICENSE-binary.fragment"
            original = fragment.read_bytes()
            fragment.write_bytes(original.replace(b"actual copyright", b"absent copyright"))
            self.assertEqual(package(b"ELF").returncode, 0)
            with self.assertRaisesRegex(ValueError, "Incorrect native LICENSE-binary"):
                verify(jar)
            fragment.write_bytes(original)
            (evidence / "NOTICE.fragment").write_text("")
            self.assertEqual(package(b"ELF").returncode, 0)
            with self.assertRaisesRegex(ValueError, "Missing native NOTICE"):
                verify(jar)
            lib.write_bytes(b"changed after link")
            with patch.object(collector.subprocess, "check_output", side_effect=command):
                with self.assertRaisesRegex(ValueError, "Stale"):
                    collector.collect(src, receipt, lib, output)


if __name__ == "__main__":
    unittest.main()
