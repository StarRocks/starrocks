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
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class TestBeTestSelection(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.log = self.root / "calls"

    def binary(self, name, mode=0o755, status=0):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'#!/bin/sh\necho "$0 $*" >> "$LOG"\nexit {status}\n')
        path.chmod(mode)
        return path

    def dispatch(self, module="base_test", target="base_test", **extra):
        # Run the actual post-build dispatch without configuring or compiling BE.
        script = (ROOT / "run-be-ut.sh").read_text()
        _, marker, tail = script.partition("# prepare util test_data")
        self.assertTrue(marker)
        (self.root / "be/test/util/test_data").mkdir(parents=True, exist_ok=True)
        (self.root / "util").mkdir(exist_ok=True)
        env = dict(
            PATH=os.environ["PATH"], LOG=str(self.log), STARROCKS_HOME=str(self.root),
            STARROCKS_TEST_BINARY_DIR=str(self.root), DRY_RUN="0", TEST_NAME="Test.*-Test.Skip",
            TEST_MODULE=module, BUILD_TARGET=target,
        )
        env.update(extra)
        return subprocess.run(
            ["bash", "-eo", "pipefail", "-c", "source build-support/build_helpers.sh\n" + tail],
            cwd=ROOT, env=env, capture_output=True, text=True, timeout=10,
        )

    def test_exact_target_only(self):
        self.binary("storage_base/storage_base_test")
        binary = self.binary("base/base_test")
        result = self.dispatch()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.log.read_text().splitlines(), [f"{binary} --gtest_filter=Test.*-Test.Skip"])

    def test_owner_executable_and_exit_status(self):
        self.binary("private dir/base_test", mode=0o700, status=17)
        self.assertEqual(self.dispatch().returncode, 17)

    def test_no_fallback(self):
        self.binary("storage_base/storage_base_test")
        self.assertNotEqual(self.dispatch().returncode, 0)
        self.binary("base/base_test", mode=0o600)
        self.assertNotEqual(self.dispatch().returncode, 0)
        self.assertNotEqual(self.dispatch("missing", "missing").returncode, 0)
        self.assertFalse(self.log.exists())

    def test_ambiguous_target(self):
        self.binary("one/base_test")
        self.binary("two/base_test")
        self.assertNotEqual(self.dispatch().returncode, 0)
        self.assertFalse(self.log.exists())

    def test_dry_run_and_pattern(self):
        self.assertEqual(self.dispatch(DRY_RUN="1").returncode, 0)
        self.binary("base/base_test")
        self.binary("storage_base/storage_base_test")
        self.assertIn("storage_base_test", self.dispatch(DRY_RUN="1").stdout)
        self.assertFalse(self.log.exists())
        self.assertEqual(self.dispatch(module="base_test$").returncode, 0)
        self.assertEqual(len(self.log.read_text().splitlines()), 2)
        self.log.unlink()
        self.assertEqual(self.dispatch(target="").returncode, 0)
        self.assertEqual(len(self.log.read_text().splitlines()), 2)

    def test_exclusions_and_file_filter(self):
        self.binary("base/base_test")
        self.assertNotEqual(self.dispatch(RUN_FILE="io_test").returncode, 0)
        excluded = "builtin_functions_fuzzy_test"
        self.binary(f"fuzzy/{excluded}")
        self.assertNotEqual(self.dispatch(excluded, excluded).returncode, 0)
        self.assertFalse(self.log.exists())

    def test_parallel_runner(self):
        binary = self.binary("starrocks_test")
        runner = self.binary("parallel")
        result = self.dispatch("starrocks_test", "starrocks_test", GTEST_PARALLEL=str(runner))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"{runner} {binary} ", self.log.read_text())
