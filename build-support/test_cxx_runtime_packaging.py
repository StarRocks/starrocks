#!/usr/bin/env python3
# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


REPO = Path(__file__).resolve().parents[1]


@unittest.skipUnless(sys.platform == "linux" and shutil.which("cc") and shutil.which("nm"),
                     "requires Linux, a C compiler and nm")
class CxxRuntimePackagingTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="cxx-runtime-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.os_release = self.root / "os-release"
        self.os_release.write_text('ID="rocky"\nVERSION_ID="9.8"\n')
        self.old = self.root / "system"
        self.new = self.root / "toolchain libs"
        for directory, value in [(self.old, 4), (self.new, 14)]:
            directory.mkdir()
            source = directory / "runtime.c"
            source.write_text(f"int sr_runtime_version(void) {{ return {value}; }}\n"
                              "int sr_anchor(void) { return 7; }\n" +
                              ("int sr_optional(void) { return 3; }\n" if value == 14 else ""))
            versions = directory / "runtime.map"
            versions.write_text("CXXABI_1.3.7 { global: sr_runtime_version; };\n"
                                "CXXABI_1.3.15 { global: sr_anchor; };\n" if value == 4 else
                                "CXXABI_1.3.15 { global: sr_runtime_version; sr_anchor; sr_optional; };\n")
            self.compile("-shared", "-fPIC", source, f"-Wl,--version-script={versions}",
                         "-Wl,-soname,libstdc++.so.6", "-o", directory / "libstdc++.so.6")
        gcc_source = self.root / "gcc.c"
        gcc_source.write_text("void sr_unwind(void) {}\n")
        gcc_versions_new = self.root / "gcc-new.map"
        gcc_versions_new.write_text("GCC_7.0.0 { global: sr_unwind; };\n")
        self.compile("-shared", "-fPIC", gcc_source, f"-Wl,--version-script={gcc_versions_new}",
                     "-Wl,-soname,libgcc_s.so.1", "-o", self.new / "libgcc_s.so.1")
        shutil.copyfile(self.new / "libgcc_s.so.1", self.old / "libgcc_s.so.1")
        # A real versioned dependency reproduces the loader's failure on an old runtime.
        plugin = self.root / "plugin.c"
        plugin.write_text("#include <stdio.h>\nextern int sr_runtime_version(void);\n"
                          "int sr_plugin_version(void) { return sr_runtime_version(); }\n"
                          "int sr_glibc_probe(void) { return puts(\"runtime-check\"); }\n")
        self.plugin = self.root / "plugin.so"
        self.compile("-shared", "-fPIC", plugin, "-L", self.new,
                     "-l:libstdc++.so.6", "-o", self.plugin)

    def compile(self, *args):
        subprocess.run(["cc", *map(str, args)], check=True, capture_output=True, timeout=30)

    def run_command(self, *args, **env):
        return subprocess.run(list(map(str, args)), env={**os.environ, **env},
                              text=True, capture_output=True, timeout=15)

    def make_backend(self, shim_plugin=None):
        backend = self.root / "be"
        if backend.exists():
            shutil.rmtree(backend)
        for name in ("bin", "conf", "lib", "lib/cxx-runtime", "lib/paimon-cpp-lib"):
            (backend / name).mkdir(parents=True, exist_ok=True)
        for name in ("start_backend.sh", "common.sh"):
            shutil.copyfile(REPO / "bin" / name, backend / "bin" / name)
        launcher = backend / "bin/start_backend.sh"
        launcher.write_text(launcher.read_text().replace("/etc/os-release", str(self.os_release)))
        for name in ("be.conf", "cn.conf"):
            (backend / "conf" / name).write_text("")
        for name in ("libstdc++.so.6", "libgcc_s.so.1"):
            shutil.copyfile(self.new / name, backend / "lib/cxx-runtime" / name)
        shutil.copyfile(shim_plugin or self.plugin, backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so")
        probe = self.root / "probe.c"
        probe.write_text('''#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
int main(void) {
    void* library = dlopen(getenv("SR_TEST_PLUGIN"), RTLD_NOW);
    if (!library) { fprintf(stderr, "%s\\n", dlerror()); return 1; }
    int (*version)(void) = dlsym(library, "sr_plugin_version");
    printf("runtime=%d\\n", version());
    printf("path=%s\\n", getenv("LD_LIBRARY_PATH"));
    return 0;
}
''')
        self.compile(probe, "-ldl", "-o", backend / "lib/starrocks_be")
        return backend

    def test_launcher_loads_packaged_runtime_when_host_runtime_is_too_old(self):
        backend = self.make_backend()
        java_home = self.root / "jdk"
        (java_home / "bin").mkdir(parents=True)
        java = java_home / "bin/java"
        java.write_text('#!/bin/sh\necho \'openjdk version "17.0.13"\' >&2\n')
        java.chmod(0o755)
        # Cover both missing version nodes (e.g. CentOS 7 / Rocky 9 / Ubuntu 22.04)
        # and a host that defines the version node but lacks a required symbol in it.
        missing_ver_dir = self.root / "missing-version-node"
        missing_ver_dir.mkdir()
        shutil.copyfile(self.old / "libgcc_s.so.1", missing_ver_dir / "libgcc_s.so.1")
        old_ver_map = self.root / "old-ver-only.map"
        old_ver_map.write_text("CXXABI_1.3.7 { global: sr_runtime_version; sr_anchor; };\n")
        self.compile("-shared", "-fPIC", self.old / "runtime.c", f"-Wl,--version-script={old_ver_map}",
                     "-Wl,-soname,libstdc++.so.6", "-o", missing_ver_dir / "libstdc++.so.6")
        for host_dir in (self.old, missing_ver_dir):
            for mode in ("--be", "--cn"):
                for java_path in ("", str(java_home)):
                    with self.subTest(host_dir=host_dir.name, mode=mode, java_home=java_path):
                        result = self.run_command(
                            "bash", backend / "bin/start_backend.sh", mode, "--logconsole",
                            JAVA_HOME=java_path, LD_LIBRARY_PATH=str(host_dir),
                            SR_TEST_PLUGIN=str(backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so"))
                        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                        self.assertIn("runtime=14", result.stdout)
                        paths = next(line[5:] for line in result.stdout.splitlines()
                                     if line.startswith("path=")).split(":")
                        self.assertEqual(str(backend / "lib/jemalloc"), paths[0])
                        self.assertLess(paths.index(str(backend / "lib/cxx-runtime")),
                                        paths.index(str(host_dir)))
                        self.assertIn(str(backend / "lib/hadoop/native"), paths)
                        if java_path:
                            self.assertIn(str(java_home / "lib/server"), paths)

    def test_launcher_loads_packaged_runtime_when_host_libgcc_is_too_old(self):
        old_gcc_dir = self.root / "old-gcc-host"
        old_gcc_dir.mkdir()
        shutil.copyfile(self.new / "libstdc++.so.6", old_gcc_dir / "libstdc++.so.6")
        gcc_source = self.root / "gcc-old.c"
        gcc_source.write_text("void sr_unwind(void) {}\n")
        gcc_versions_old = self.root / "gcc-old.map"
        gcc_versions_old.write_text("GCC_4.8.0 { global: sr_unwind; };\n")
        self.compile("-shared", "-fPIC", gcc_source, f"-Wl,--version-script={gcc_versions_old}",
                     "-Wl,-soname,libgcc_s.so.1", "-o", old_gcc_dir / "libgcc_s.so.1")
        gcc_plugin_src = self.root / "gcc-plugin.c"
        gcc_plugin_src.write_text("extern void sr_unwind(void);\n"
                                  "int sr_plugin_version(void) { sr_unwind(); return 14; }\n")
        gcc_plugin = self.root / "gcc-plugin.so"
        self.compile("-shared", "-fPIC", gcc_plugin_src, "-L", self.new,
                     "-l:libgcc_s.so.1", "-o", gcc_plugin)
        backend = self.make_backend(shim_plugin=gcc_plugin)
        result = self.run_command(
            "bash", backend / "bin/start_backend.sh", "--be", "--logconsole",
            JAVA_HOME="", LD_LIBRARY_PATH=str(old_gcc_dir),
            SR_TEST_PLUGIN=str(backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so"))
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("runtime=14", result.stdout)
        self.assertIn(str(backend / "lib/cxx-runtime"), result.stdout)

    def test_launcher_still_works_without_bundled_runtime_or_paimon_shim(self):
        backend = self.make_backend()
        (backend / "lib/cxx-runtime").rename(backend / "lib/unused-runtime")
        result = self.run_command(
            "bash", backend / "bin/start_backend.sh", "--be", "--logconsole",
            JAVA_HOME="", LD_LIBRARY_PATH=str(self.new), SR_TEST_PLUGIN=str(self.plugin))
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("runtime=14", result.stdout)
        self.assertNotIn(str(backend / "lib/cxx-runtime"), result.stdout)

        (backend / "lib/unused-runtime").rename(backend / "lib/cxx-runtime")
        (backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so").unlink()
        result = self.run_command(
            "bash", backend / "bin/start_backend.sh", "--be", "--logconsole",
            JAVA_HOME="", LD_LIBRARY_PATH=str(self.new), SR_TEST_PLUGIN=str(self.plugin))
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("runtime=14", result.stdout)
        self.assertNotIn(str(backend / "lib/cxx-runtime"), result.stdout)

    def test_launcher_ignores_stale_bundled_runtime_when_host_satisfies_shim(self):
        backend = self.make_backend()
        # A stale bundled runtime must not override a working host runtime.
        shutil.copyfile(self.old / "libstdc++.so.6", backend / "lib/cxx-runtime/libstdc++.so.6")
        result = self.run_command(
            "bash", backend / "bin/start_backend.sh", "--be", "--logconsole",
            JAVA_HOME="", LD_LIBRARY_PATH=str(self.new),
            SR_TEST_PLUGIN=str(backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so"))
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("runtime=14", result.stdout)
        self.assertNotIn(str(backend / "lib/cxx-runtime"), result.stdout)

    def test_launcher_falls_back_to_os_release_when_ldd_is_unavailable(self):
        backend = self.make_backend()
        bin_without_ldd = self.root / "bin-no-ldd"
        bin_without_ldd.mkdir()
        for tool in ("awk", "bash", "cat", "cut", "date", "dirname", "env", "getopt", "grep",
                     "head", "mkdir", "pwd", "readlink", "sed", "tr", "uname"):
            tool_path = shutil.which(tool)
            if tool_path:
                (bin_without_ldd / tool).symlink_to(tool_path)
        for distro, should_bundle in (
            ('ID="centos"\nVERSION_ID="7"\n', True),
            ('ID="rocky"\nVERSION_ID="9.8"\n', True),
            ('ID="rhel"\nVERSION_ID="9.4"\n', True),
            ('ID="almalinux"\nVERSION_ID="9.4"\n', True),
            ('ID=ubuntu\nVERSION_ID="22.04"\n', True),
            ('ID=ubuntu\nVERSION_ID="24.04"\n', False),
            ('ID="rocky"\nVERSION_ID="10"\n', False),
            ('', False),
            (None, False),
        ):
            with self.subTest(distro=distro):
                if distro is None:
                    if self.os_release.exists():
                        self.os_release.unlink()
                else:
                    self.os_release.write_text(distro)
                host_runtime = self.old if should_bundle else self.new
                result = self.run_command(
                    "bash", backend / "bin/start_backend.sh", "--be", "--logconsole",
                    PATH=str(bin_without_ldd), JAVA_HOME="", LD_LIBRARY_PATH=str(host_runtime),
                    SR_TEST_PLUGIN=str(backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so"))
                self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                self.assertIn("runtime=14", result.stdout)
                if should_bundle:
                    self.assertIn(str(backend / "lib/cxx-runtime"), result.stdout)
                else:
                    self.assertNotIn(str(backend / "lib/cxx-runtime"), result.stdout)

    def packaging_script(self, is_darwin=False):
        # Exercise the real packaging block without compiling the Backend.
        build = (REPO / "build.sh").read_text()
        start = build.index("        # The dlopen-loaded reader needs a dynamic C++ runtime")
        block = build[start:build.index("\n    fi", start)]
        stub = f"starrocks_is_darwin() {{ return {0 if is_darwin else 1}; }}\n"
        return stub + block

    def test_packaging_skips_runtime_on_darwin(self):
        output = self.root / "package-darwin"
        result = self.run_command(
            "bash", "-ec", self.packaging_script(is_darwin=True),
            STARROCKS_OUTPUT=str(output),
            STARROCKS_GCC_HOME=str(self.root / "absent-compiler"))
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertFalse((output / "be/lib/cxx-runtime").exists())

    def test_packaging_copies_runtime_targets_without_external_symlinks(self):
        compiler_home = self.root / "compiler"
        (compiler_home / "bin").mkdir(parents=True)
        for name in ("libstdc++.so.6", "libgcc_s.so.1"):
            (compiler_home / name).symlink_to(self.new / name)
        compiler = compiler_home / "bin/g++"
        compiler.write_text('#!/bin/bash\nprintf "%s/%s\\n" "$STARROCKS_GCC_HOME" '
                            '"${1#-print-file-name=}"\n')
        compiler.chmod(0o755)
        output = self.root / "package"
        script = self.packaging_script(is_darwin=False)
        env = {"STARROCKS_GCC_HOME": str(compiler_home), "STARROCKS_OUTPUT": str(output)}
        result = self.run_command("bash", "-ec", script, **env)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        for name in ("libstdc++.so.6", "libgcc_s.so.1"):
            packaged = output / "be/lib/cxx-runtime" / name
            self.assertFalse(packaged.is_symlink())
            self.assertEqual((self.new / name).read_bytes(), packaged.read_bytes())
        (compiler_home / "libgcc_s.so.1").unlink()
        result = self.run_command("bash", "-ec", script, **env)
        self.assertNotEqual(0, result.returncode)
        self.assertIn("cannot locate libgcc_s.so.1", result.stderr)

    def test_abi_gate_rejects_missing_required_symbols_but_accepts_missing_weak_symbols(self):
        backend = self.make_backend()
        for runtime, expected in ((self.old, 1), (self.new, 0)):
            with self.subTest(runtime=runtime):
                shutil.copyfile(runtime / "libstdc++.so.6", backend / "lib/cxx-runtime/libstdc++.so.6")
                shutil.copyfile(self.plugin, backend / "lib/plugin.so")
                result = self.run_command("bash", REPO / "build-support/check_glibc_abi.sh", backend)
                self.assertEqual(expected, result.returncode, result.stdout + result.stderr)
                if expected:
                    self.assertIn("sr_runtime_version@CXXABI_1.3.15", result.stderr)
        weak_source = self.root / "weak.c"
        weak_source.write_text("extern int sr_anchor(void);\n"
                               "extern int sr_optional(void) __attribute__((weak));\n"
                               "int sr_plugin_version(void) { return sr_anchor() + "
                               "(sr_optional ? sr_optional() : 0); }\n")
        weak_plugin = backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so"
        self.compile("-shared", "-fPIC", weak_source, "-L", self.new,
                     "-l:libstdc++.so.6", "-o", weak_plugin)
        shutil.copyfile(weak_plugin, backend / "lib/plugin.so")
        shutil.copyfile(self.old / "libstdc++.so.6", backend / "lib/cxx-runtime/libstdc++.so.6")
        result = self.run_command(
            "bash", backend / "bin/start_backend.sh", "--be", "--logconsole",
            JAVA_HOME="", LD_LIBRARY_PATH=str(self.old), SR_TEST_PLUGIN=str(weak_plugin))
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("runtime=7", result.stdout)
        result = self.run_command("bash", REPO / "build-support/check_glibc_abi.sh", backend)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_glibc_gate_accepts_packaged_cxx_symbols_without_relaxing_glibc(self):
        package = self.root / "package"
        runtime = package / "lib/cxx-runtime"
        runtime.mkdir(parents=True)
        for name in ("libstdc++.so.6", "libgcc_s.so.1"):
            shutil.copyfile(self.new / name, runtime / name)
        shutil.copyfile(self.plugin, package / "lib/plugin.so")
        command = ["bash", REPO / "build-support/check_glibc_abi.sh", package]
        env = {"GLIBC_ABI_MAX": "2.35", "CXXABI_ABI_MAX": "1.3.7"}
        result = self.run_command(*command, **env)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        result = self.run_command(*command, **{**env, "GLIBC_ABI_MAX": "2.0"})
        self.assertNotEqual(0, result.returncode)
        self.assertIn("@GLIBC_", result.stderr)

    def test_abi_gate_rejects_missing_required_version_for_weak_import(self):
        backend = self.make_backend()
        versions = self.new / "runtime.map"
        versions.write_text("CXXABI_1.3.7 { global: sr_anchor; };\n"
                            "CXXABI_1.3.15 { global: sr_optional; };\n")
        self.compile("-shared", "-fPIC", self.new / "runtime.c", f"-Wl,--version-script={versions}",
                     "-Wl,-soname,libstdc++.so.6", "-o", self.new / "libstdc++.so.6")
        source = self.root / "weak-version.c"
        source.write_text("extern int sr_anchor(void);\n"
                          "extern int sr_optional(void) __attribute__((weak));\n"
                          "int sr_plugin_version(void) { return sr_anchor() + "
                          "(sr_optional ? sr_optional() : 0); }\n")
        plugin = backend / "lib/paimon-cpp-lib/libstarrocks_paimon.so"
        self.compile("-shared", "-fPIC", source, "-L", self.new, "-l:libstdc++.so.6", "-o", plugin)
        versions.write_text("CXXABI_1.3.7 { global: sr_anchor; };\n")
        self.compile("-shared", "-fPIC", self.old / "runtime.c", f"-Wl,--version-script={versions}",
                     "-Wl,-soname,libstdc++.so.6", "-o", backend / "lib/cxx-runtime/libstdc++.so.6")
        shutil.copyfile(backend / "lib/cxx-runtime/libstdc++.so.6", self.old / "libstdc++.so.6")
        result = self.run_command(
            "bash", backend / "bin/start_backend.sh", "--be", "--logconsole",
            JAVA_HOME="", LD_LIBRARY_PATH=str(self.old), SR_TEST_PLUGIN=str(plugin))
        self.assertNotEqual(0, result.returncode)
        self.assertIn("CXXABI_1.3.15", result.stderr)
        result = self.run_command("bash", REPO / "build-support/check_glibc_abi.sh", backend)
        self.assertNotEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("CXXABI_1.3.15", result.stderr)

    def test_glibc_gate_preserves_host_cxx_floor_without_packaged_runtime(self):
        backend = self.make_backend()
        for paths in ((self.plugin,), (backend, self.plugin)):
            with self.subTest(paths=paths):
                result = self.run_command("bash", REPO / "build-support/check_glibc_abi.sh", *paths,
                                          GLIBC_ABI_MAX="2.35", CXXABI_ABI_MAX="1.3.7")
                self.assertNotEqual(0, result.returncode)
                self.assertIn("sr_runtime_version@CXXABI_1.3.15", result.stderr)


if __name__ == "__main__":
    unittest.main()
