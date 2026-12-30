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

import contextlib
import importlib.util
import io
from pathlib import Path
import sys
import tempfile
import time
import unittest
import xml.etree.ElementTree as ET


SPEC = importlib.util.spec_from_file_location(
    "paimon_runtime_gate", Path(__file__).with_name("run_paimon_ann_runtime_tests.py"))
GATE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GATE)


class PaimonRuntimeGateTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "results.xml"

    def report(self, names=None):
        root = ET.Element("testsuites")
        suite = ET.SubElement(root, "testsuite", name=GATE.SUITE)
        for name in GATE.REQUIRED_TESTS if names is None else names:
            ET.SubElement(suite, "testcase", name=name, classname=GATE.SUITE,
                          status="run", result="completed")
        return root

    def validate(self, root):
        ET.ElementTree(root).write(self.path)
        return GATE.validate_report(self.path)

    def test_complete_report_passes(self):
        self.assertEqual([], self.validate(self.report()))

    def test_zero_tests_is_not_success(self):
        self.assertEqual(len(GATE.REQUIRED_TESTS), len(self.validate(self.report([]))))

    def test_optional_plugin_skip_fails(self):
        root = self.report()
        case = next(root.iter("testcase"))
        case.set("result", "skipped")
        ET.SubElement(case, "skipped", message="libpaimon_lumina_index.so missing")
        self.assertTrue(self.validate(root))

    def test_failure_error_disabled_and_incomplete_fail(self):
        for reason in ("failure", "error", "disabled", "incomplete"):
            with self.subTest(reason=reason):
                root = self.report()
                case = next(root.iter("testcase"))
                if reason in ("failure", "error"):
                    ET.SubElement(case, reason)
                elif reason == "disabled":
                    case.set("status", "notrun")
                else:
                    case.set("result", "suppressed")
                self.assertTrue(self.validate(root))

    def test_duplicate_and_wrong_suite_fail(self):
        self.assertTrue(self.validate(self.report(list(GATE.REQUIRED_TESTS) + [GATE.REQUIRED_TESTS[0]])))
        root = self.report()
        next(root.iter("testcase")).set("classname", "UnrelatedTest")
        self.assertTrue(self.validate(root))

    def test_missing_and_malformed_xml_fail(self):
        self.assertTrue(GATE.validate_report(self.path))
        self.path.write_text("<testsuites>")
        self.assertTrue(GATE.validate_report(self.path))

    def fake_binary(self, body):
        binary = Path(self.directory.name) / "fake-test-binary"
        binary.write_text(f"#!{sys.executable}\n" + body)
        binary.chmod(0o700)
        return binary

    def test_process_uses_required_plugin_and_separate_reports(self):
        xml = ET.tostring(self.report(), encoding="unicode")
        binary = self.fake_binary(
            "import os, pathlib, sys\n"
            "assert os.environ['STARROCKS_REQUIRE_PAIMON_LUMINA'] == '1'\n"
            "output = next(a.split('xml:', 1)[1] for a in sys.argv if a.startswith('--gtest_output='))\n"
            f"pathlib.Path(output).write_text({xml!r})\n")
        output = Path(self.directory.name) / "evidence"
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(0, GATE.run_gate(binary, output, 5, 2))
        self.assertTrue((output / "runtime-1.xml").is_file())
        self.assertTrue((output / "runtime-2.xml").is_file())
        with self.assertRaises(FileExistsError):
            GATE.run_gate(binary, output, 5, 1)

    def test_nonzero_exit_cannot_pass_with_complete_xml(self):
        xml = ET.tostring(self.report(), encoding="unicode")
        binary = self.fake_binary(
            "import pathlib, sys\n"
            "output = next(a.split('xml:', 1)[1] for a in sys.argv if a.startswith('--gtest_output='))\n"
            f"pathlib.Path(output).write_text({xml!r})\n"
            "sys.exit(3)\n")
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(1, GATE.run_gate(binary, Path(self.directory.name) / "evidence", 5, 1))

    def test_timeout_kills_descendants_without_a_report(self):
        marker = Path(self.directory.name) / "orphan-finished"
        child = f"import time, pathlib; time.sleep(2); pathlib.Path({str(marker)!r}).touch()"
        binary = self.fake_binary(
            "import subprocess, sys, time\n"
            f"subprocess.Popen([sys.executable, '-c', {child!r}])\n"
            "time.sleep(60)\n")
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(1, GATE.run_gate(binary, Path(self.directory.name) / "evidence", 1, 1))
        time.sleep(1.5)
        self.assertFalse(marker.exists(), "a descendant outlived the runtime gate deadline")


if __name__ == "__main__":
    unittest.main()
