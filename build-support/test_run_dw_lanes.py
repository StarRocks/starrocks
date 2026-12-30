#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import sys

import run_dw_lanes as runner


class DispatchTests(unittest.TestCase):
    def dispatch(self, target="starrocks_dw_test", module=".*", **env):
        script = (Path(__file__).resolve().parents[1] / "run-be-ut.sh").read_text()
        start = script.index("run_test_module() {")
        function = script[start:script.index("\n}", start) + 2]
        # Both the Python runner and the standalone binary report their exact arguments.
        command = function + """
python3() { printf '%s\\n' "$@"; }
run_test_module "$1"
"""
        with tempfile.TemporaryDirectory(prefix="test bin ") as directory:
            binary = Path(directory) / target
            binary.write_text("#!/bin/sh\nprintf '%s\\n' \"$0\" \"$@\"\n")
            binary.chmod(0o755)
            # A stale executable setting must never intercept direct or grouped runs.
            legacy = Path(directory) / "legacy"
            legacy.write_text("#!/bin/sh\nexit 1\n")
            legacy.chmod(0o755)
            result = subprocess.run(["bash", "-ec", command, "test", target], check=True,
                                    text=True, capture_output=True,
                                    env=dict(PATH=os.environ["PATH"], TEST_MODULE=module, DRY_RUN="0",
                                             STARROCKS_HOME="/src", STARROCKS_TEST_BINARY_DIR=directory,
                                             TEST_NAME="A.*", GTEST_PARALLEL=str(legacy), **env))
            return result.stdout.replace(directory, "/bin").splitlines()[1:]

    targets = {"starrocks_test": "STARROCKS_TEST_LANES",
               "starrocks_dw_test": "STARROCKS_DW_TEST_LANES"}

    def test_worker_options(self):
        for target in self.targets:
            for marker, workers in [({}, "4"), ({"OSS_UT_REPORT_PATH": "reports"}, "18"),
                                    ({"CI": "true"}, "3"), ({"CI": "1"}, "2")]:
                options = ["-w", workers, "-d", "/tmp/log", "--timeout_per_test", "300"]
                self.assertEqual(self.dispatch(target, **marker, GTEST_PARALLEL_OPTIONS=" ".join(options)),
                                 ["/src/build-support/run_dw_lanes.py", "/bin/" + target,
                                  "--gtest_filter=A.*", "--lanes", "auto", *options])

    def test_ci_defaults_without_options(self):
        for target in self.targets:
            for marker in ({"CI": "true"}, {"CI": "1"}, {"OSS_UT_REPORT_PATH": "reports"}):
                self.assertEqual(self.dispatch(target, **marker)[-2:], ["--lanes", "auto"])

    def test_direct_execution(self):
        for target, setting in self.targets.items():
            for env in ({}, {"CI": "true", setting: "off", "GTEST_PARALLEL_OPTIONS": "-w 18"}):
                self.assertEqual(self.dispatch(target, GTEST_OPTIONS="--gtest_repeat=2", **env),
                                 ["/bin/" + target, "--gtest_repeat=2", "--gtest_filter=A.*"])
        self.assertEqual(self.dispatch("other_test", CI="true"), ["/bin/other_test", "--gtest_filter=A.*"])

    def test_independent_overrides(self):
        for target, setting in self.targets.items():
            other = next(key for key in self.targets.values() if key != setting)
            for env in ({other: "7"}, {"CI": "true", setting: "off", other: "7"}):
                self.assertEqual(self.dispatch(target, **env), ["/bin/" + target, "--gtest_filter=A.*"])
            for env in ({setting: "7"}, {"CI": "true", setting: "7", other: "off"}):
                self.assertEqual(self.dispatch(target, **env)[-2:], ["--lanes", "7"])
            self.assertEqual(self.dispatch(target, CI="1", **{other: "off"})[-2:], ["--lanes", "auto"])

    def test_replay_requires_one_module(self):
        for target in self.targets:
            env = dict(CI="true", GTEST_PARALLEL_OPTIONS="-w 1 --lane 2")
            with self.assertRaises(subprocess.CalledProcessError):
                self.dispatch(target, **env)
            self.assertEqual(self.dispatch(target, module=target, **env)[-2:], ["--lane", "2"])

    def test_no_fallback_on_invalid_options(self):
        for target in self.targets:
            for env in ({"GTEST_OPTIONS": "--gtest_shuffle"}, {"GTEST_PARALLEL_OPTIONS": "--lanes 2"},
                        {"GTEST_PARALLEL_OPTIONS": "--gtest_filter=B.*"}):
                with self.assertRaises(subprocess.CalledProcessError):
                    self.dispatch(target, CI="true", **env)

    def test_failure_identifies_binary(self):
        for target, setting in self.targets.items():
            with tempfile.TemporaryDirectory() as out, patch.dict(os.environ, {}, clear=True), \
                    patch("sys.argv", ["runner", target, "-d", out, "-w", "3"]), \
                    patch.object(runner, "list_tests", return_value="A.\n  X\n"), \
                    patch.object(runner, "run_lane", return_value=False) as run, \
                    patch("sys.stderr", new_callable=io.StringIO) as err:
                self.assertEqual(runner.main(), 1)
                run.assert_called_once()
                self.assertIn("--module " + target, err.getvalue())
                self.assertIn(setting + "=3", err.getvalue())
                prefix = "dw-" if target == "starrocks_dw_test" else "main-"
                self.assertEqual(len(list(Path(out).glob(prefix + "*"))), 1)


class GroupTests(unittest.TestCase):
    def test_listing(self):
        listing = """Running main() from gtest_main.cc
Type/Fixture/0.  # TypeParam = int
  Value/0  # GetParam() = 0
  DISABLED_Slow/1
  Value/2
DISABLED_Foo.
  Hidden
B.
  Fast
"""
        self.assertEqual(runner.suites(listing),
                         {"Type/Fixture/0": ["Type/Fixture/0.Value/0", "Type/Fixture/0.Value/2"],
                          "B": ["B.Fast"]})
        for invalid in ("X.\n  A\n  A", "X.\n  A:B", "  A", "Bad Suite.\n  A",
                        "unknown output", "X.\n  A\nnoise\n  B", "X.\n  A\n# noise\n  B",
                        "X.\n  A\nY.", "X.\n  A\nX.\n  B"):
            with self.subTest(listing=invalid), self.assertRaises(ValueError):
                runner.suites(invalid)

    def test_filtered_empty_listing(self):
        for text in ("", "Running main() from gtest_main.cc\n", "X.\n  DISABLED_A\n"):
            with tempfile.TemporaryDirectory() as out, patch.dict(os.environ, {}, clear=True), \
                    patch("sys.argv", ["runner", "fake", "-d", out, "--gtest_filter=X.*"]), \
                    patch.object(runner, "list_tests", return_value=text), \
                    patch.object(runner, "run_lane") as run:
                with self.assertRaises(SystemExit) as error:
                    runner.main()
                self.assertEqual(error.exception.code, 2)
                run.assert_not_called()

    def test_compact_filter(self):
        names = ["X.Case" + str(i) for i in range(20000)]
        self.assertEqual(runner.lane_filter(names, "*:Y.*-X.Bad*:*Slow*"),
                         "--gtest_filter=X.*-X.Bad*:*Slow*")
        self.assertEqual(runner.lane_filter(["X.Case0"], "X.Case0"), "--gtest_filter=X.Case0")
        with self.assertRaises(ValueError):
            runner.lane_filter(names, "X.Case*")

    def test_empty_full_selection_fails(self):
        with tempfile.TemporaryDirectory() as out, patch.dict(os.environ, {}, clear=True), \
                patch("sys.argv", ["runner", "fake", "-d", out, "--gtest_filter=*.*"]), \
                patch.object(runner, "list_tests", return_value=""), self.assertRaises(SystemExit):
            runner.main()

    def test_lanes(self):
        registry = {"A": ["A.1", "A.2"], "B": ["B.1", "B.2", "B.3"],
                    "C": ["C.1"], "D": ["D.1"]}
        self.assertEqual(runner.lanes(registry, 2),
                         [["B.1", "B.2", "B.3", "D.1"], ["A.1", "A.2", "C.1"]])
        self.assertEqual(len(runner.lanes(registry, 20)), 4)
        self.assertEqual(runner.lanes(registry, 1), [sum(registry.values(), [])])
        self.assertEqual(runner.lanes({}, 1), [])
        with self.assertRaises(ValueError):
            runner.lanes(registry, 0)

    def test_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            xml = Path(directory) / "result.xml"
            xml.write_text('<testsuite><testcase status="run" classname="X" name="A"><skipped/>'
                           '</testcase></testsuite>')
            self.assertEqual(runner.verify(["X.A"], "[ RUN      ] X.A", xml), ["X.A"])
            for names, log in [(["X.B"], "[ RUN      ] X.B"), (["X.A"], ""),
                               (["X.A", "X.B"], "[ RUN      ] X.B\n[ RUN      ] X.A"),
                               (["X.A", "X.B"], "[ RUN      ] X.A\n[ RUN      ] X.B")]:
                with self.assertRaises(ValueError):
                    runner.verify(names, log, xml)

    def test_skipped_attribute(self):
        with tempfile.TemporaryDirectory() as directory:
            xml = Path(directory) / "result.xml"
            xml.write_text('<testsuite><testcase status="run" result="skipped" classname="X" name="A"/>'
                           '<testcase status="run" result="completed" classname="X" name="B"/></testsuite>')
            log = "[ RUN      ] X.A\n[ RUN      ] X.B"
            self.assertEqual(runner.verify(["X.A", "X.B"], log, xml), ["X.A"])

    def test_invalid_listing_stops_execution(self):
        with tempfile.TemporaryDirectory() as out, patch.dict(os.environ, {}, clear=True), \
                patch("sys.argv", ["runner", "fake", "-d", out, "--gtest_filter=X.*"]), \
                patch.object(runner, "list_tests", return_value="X.\n  A\nnoise\n  B\n"), \
                patch.object(runner, "run_lane") as run:
            with self.assertRaises(ValueError):
                runner.main()
            run.assert_not_called()

    def test_replay_and_no_retry(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            args = ["runner", "fake", "-d", directory, "--gtest_filter=A.*:B.*:C.*"]
            for options, indexes in [
                    (["-w", "2"], [1, 2]),
                    (["--lanes", "2", "-w", "1", "--lane", "2"], [2])]:
                with patch("sys.argv", args + options), patch.object(runner, "list_tests") as listing, \
                        patch.object(runner, "run_lane", return_value=False) as execute:
                    listing.return_value = "A.\n  X\n  Y\nB.\n  Z\nC.\n  W\n"
                    self.assertEqual(runner.main(), 1)
                    self.assertIn("--gtest_filter=A.*:B.*:C.*", listing.call_args[0][0])
                    self.assertCountEqual([c[0][1] for c in execute.call_args_list], indexes)
                    self.assertIn(["B.Z", "C.W"], [c[0][2] for c in execute.call_args_list])

    def test_repeated_log_lines_do_not_extend_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            command = [sys.executable, "-u", "-c",
                       "import time\nfor _ in range(50):\n print('[ RUN      ] A.X')\n time.sleep(0.04)"]
            with self.assertRaises(TimeoutError):
                runner.execute(command, Path(directory) / "noise", 0.4, ["A.X"])

    def test_repeated_wildcards(self):
        for pattern in ["**", "***-A.*", "X.*:**:B.*"]:
            self.assertTrue(runner.selects_all(pattern))
        self.assertFalse(runner.selects_all("X.**"))

    def test_parameter_comment_keeps_progress(self):
        command = [sys.executable, "-u", "-c",
                   "import time\nfor i in range(4):\n print('[ RUN      ] X.A/'+str(i))\n"
                   " time.sleep(0.2)\n print('[  FAILED  ] X.A/'+str(i)+', where GetParam() = 1 (200 ms)')"]
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(runner.execute(command, Path(directory) / "log", 0.6,
                                            ["X.A/" + str(i) for i in range(4)]), 0)

    def test_prefixed_run(self):
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "result.xml"
            result.write_text('<testsuite><testcase status="run" classname="A" name="X" time="0"/></testsuite>')
            self.assertEqual(runner.verify(["A.X"], "setup[ RUN      ] A.X\n", result, 1), [])

    def test_help_option_cannot_skip_the_run(self):
        for flag in ["-h", "--help"]:
            with patch("sys.argv", ["runner", "fake", flag]), self.assertRaises(SystemExit) as error:
                runner.main()
            self.assertNotEqual(error.exception.code, 0)

    def test_xml_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "result.xml"
            result.write_text('<testsuite><testcase status="run" classname="A" name="X" time="2"/></testsuite>')
            with self.assertRaises(ValueError):
                runner.verify(["A.X"], "[ RUN      ] A.X", result, 1)

    def test_exit_and_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rc = runner.execute([sys.executable, "-c", "print('error'); exit(7)"], root / "exit", 5)
            self.assertEqual(rc, 7)
            self.assertIn("error", (root / "exit").read_text())
            with self.assertRaises(TimeoutError):
                runner.execute([sys.executable, "-c", "import time; time.sleep(10)"], root / "slow", 0.2)


if __name__ == "__main__":
    unittest.main()
