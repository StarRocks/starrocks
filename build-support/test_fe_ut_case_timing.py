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

"""Offline tests for fe_ut_case_timing.py. No Maven or network is needed."""

import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import fe_ut_case_timing as timing  # noqa: E402

HELPER = os.path.join(HERE, "fe_ut_case_timing.py")

MIXED_REPORT = """<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="com.starrocks.FooTest" tests="4" failures="1" errors="1" skipped="1">
  <properties>
    <property name="secret.prop" value="PROPERTY_VALUE_SHOULD_NOT_APPEAR"/>
  </properties>
  <testcase name="testPass" classname="com.starrocks.FooTest" time="0.123"/>
  <testcase name="testFail" classname="com.starrocks.FooTest" time="1.5">
    <failure message="FAILURE_MESSAGE_SHOULD_NOT_APPEAR" type="java.lang.AssertionError">
      at com.starrocks.FooTest.testFail(FooTest.java:42) STACK_SHOULD_NOT_APPEAR
    </failure>
    <system-out>SYSTEM_OUT_SHOULD_NOT_APPEAR</system-out>
  </testcase>
  <testcase name="testError" classname="com.starrocks.FooTest" time="2">
    <error message="ERROR_MESSAGE_SHOULD_NOT_APPEAR" type="java.lang.NullPointerException">
      at com.starrocks.FooTest.testError(FooTest.java:50) STACK_SHOULD_NOT_APPEAR
    </error>
  </testcase>
  <testcase name="testSkip" classname="com.starrocks.FooTest" time="0">
    <skipped message="SKIP_MESSAGE_SHOULD_NOT_APPEAR"/>
  </testcase>
  <system-err>SYSTEM_ERR_SHOULD_NOT_APPEAR</system-err>
</testsuite>
"""

PARAM_REPORT = """<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="com.starrocks.ParamTest">
  <testcase name="testValue(int)[1]" classname="com.starrocks.ParamTest" time="0.010"/>
  <testcase name="testValue(int)[2]" classname="com.starrocks.ParamTest" time="0.020"/>
  <testcase name="testRepeat" classname="com.starrocks.ParamTest" time="0.030"/>
  <testcase name="testRepeat" classname="com.starrocks.ParamTest" time="0.040">
    <failure message="flaky">trace</failure>
  </testcase>
</testsuite>
"""

ESCAPE_REPORT = """<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="com.starrocks.EscTest">
  <testcase name="line1&#10;FE_UT_CASE class=&quot;Fake&quot;&#13;tab&#9;back\\slash"
            classname="com.starrocks.EscTest" time="1,234.5"/>
  <testcase name="noTime" classname="com.starrocks.EscTest"/>
  <testcase name="noClass" time="0.5"/>
</testsuite>
"""

NEW_REPORT = """<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="com.starrocks.NewTest">
  <testcase name="testNew" classname="com.starrocks.NewTest" time="0.250"/>
</testsuite>
"""

STALE_REPORT = """<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="com.starrocks.StaleTest">
  <testcase name="testStale" classname="com.starrocks.StaleTest" time="9.0"/>
</testsuite>
"""

REWRITTEN_REPORT = """<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="com.starrocks.StaleTest">
  <testcase name="testStaleRerun" classname="com.starrocks.StaleTest" time="0.5"/>
  <testcase name="testStaleRerun2" classname="com.starrocks.StaleTest" time="0.6"/>
</testsuite>
"""

MALFORMED_REPORT = """<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="com.starrocks.BrokenTest">
  <testcase name="testBroken" classname="com.starrocks.BrokenTest" time="0.1"
"""

# Fake Maven: copy a report source into a module's surefire-reports dir, print something, exit with a code.
FAKE_MVN = """import os, shutil, sys
root, code, src, name = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
d = os.path.join(root, "fe-core", "target", "surefire-reports")
os.makedirs(d, exist_ok=True)
if src != "-":
    shutil.copyfile(src, os.path.join(d, name))
print("FAKE_MAVEN_OUTPUT")
sys.stdout.flush()
sys.exit(code)
"""


def report_dir(root, module="fe-core"):
    path = os.path.join(root, module, "target", "surefire-reports")
    os.makedirs(path, exist_ok=True)
    return path


def write(path, text):
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return path


def case_lines(output):
    return [line for line in output.splitlines() if line.startswith(timing.LINE_PREFIX + " ")]


def summary_line(output):
    lines = [line for line in output.splitlines() if line.startswith(timing.SUMMARY_PREFIX + " ")]
    return lines[-1] if lines else ""


def run_report(root, before):
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        timing.report_cases(root, before, out=out)
    return out.getvalue(), err.getvalue()


class ReportOutputTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_one_line_per_case_with_status_and_unit(self):
        write(os.path.join(report_dir(self.root), "TEST-com.starrocks.FooTest.xml"), MIXED_REPORT)
        out, err = run_report(self.root, {})
        lines = case_lines(out)
        self.assertEqual([
            'FE_UT_CASE class="com.starrocks.FooTest" case="testPass" seq=1 status=PASSED time_s=0.123',
            'FE_UT_CASE class="com.starrocks.FooTest" case="testFail" seq=1 status=FAILED time_s=1.500',
            'FE_UT_CASE class="com.starrocks.FooTest" case="testError" seq=1 status=ERROR time_s=2.000',
            'FE_UT_CASE class="com.starrocks.FooTest" case="testSkip" seq=1 status=SKIPPED time_s=0.000',
        ], lines)
        self.assertIn("cases=4 passed=1 failed=1 error=1 skipped=1 omitted=0", summary_line(out))
        self.assertEqual("", err)

    def test_no_stack_properties_or_raw_xml(self):
        write(os.path.join(report_dir(self.root), "TEST-com.starrocks.FooTest.xml"), MIXED_REPORT)
        out, _ = run_report(self.root, {})
        for forbidden in ("SHOULD_NOT_APPEAR", "secret.prop", "FooTest.java", " at ", "<", ">",
                          "AssertionError", "NullPointerException"):
            self.assertNotIn(forbidden, out)

    def test_parameterized_and_repeated_cases_are_kept_and_unique(self):
        write(os.path.join(report_dir(self.root), "TEST-com.starrocks.ParamTest.xml"), PARAM_REPORT)
        out, _ = run_report(self.root, {})
        lines = case_lines(out)
        self.assertEqual(4, len(lines))
        self.assertIn('case="testValue(int)[1]" seq=1 status=PASSED time_s=0.010', lines[0])
        self.assertIn('case="testValue(int)[2]" seq=1 status=PASSED time_s=0.020', lines[1])
        self.assertIn('case="testRepeat" seq=1 status=PASSED time_s=0.030', lines[2])
        self.assertIn('case="testRepeat" seq=2 status=FAILED time_s=0.040', lines[3])
        keys = [line.split(" status=")[0] for line in lines]
        self.assertEqual(len(keys), len(set(keys)))

    def test_same_case_across_modules_gets_increasing_seq(self):
        write(os.path.join(report_dir(self.root, "fe-core"), "TEST-com.starrocks.FooTest.xml"), MIXED_REPORT)
        write(os.path.join(report_dir(self.root, "fe-server"), "TEST-com.starrocks.FooTest.xml"), MIXED_REPORT)
        out, _ = run_report(self.root, {})
        passes = [line for line in case_lines(out) if 'case="testPass"' in line]
        self.assertEqual(2, len(passes))
        self.assertIn("seq=1", passes[0])
        self.assertIn("seq=2", passes[1])

    def test_names_are_escaped_to_single_line(self):
        write(os.path.join(report_dir(self.root), "TEST-com.starrocks.EscTest.xml"), ESCAPE_REPORT)
        out, _ = run_report(self.root, {})
        lines = case_lines(out)
        # Every record is exactly one physical line: case lines + summary line.
        self.assertEqual(len(out.splitlines()), len(lines) + 1)
        self.assertEqual(3, len(lines))
        self.assertEqual(
            'FE_UT_CASE class="com.starrocks.EscTest" '
            'case="line1\\nFE_UT_CASE class=\\"Fake\\"\\rtab\\tback\\\\slash" seq=1 status=PASSED time_s=1234.500',
            lines[0])
        self.assertIn('case="noTime" seq=1 status=PASSED time_s=NA', lines[1])
        self.assertIn('class="com.starrocks.EscTest" case="noClass"', lines[2])

    def test_escape_value_control_chars_and_bound(self):
        self.assertEqual("a\\x01b\\x7fc\\x1b", timing.escape_value("a\x01b\x7fc\x1b"))
        self.assertEqual("x\\u2028y\\u2029", timing.escape_value("x y "))
        long_value = timing.escape_value("z" * 10000)
        self.assertEqual(timing.MAX_FIELD_CHARS + 3, len(long_value))
        self.assertTrue(long_value.endswith("..."))

    def test_case_lines_are_bounded(self):
        write(os.path.join(report_dir(self.root), "TEST-com.starrocks.FooTest.xml"), MIXED_REPORT)
        saved = timing.MAX_CASE_LINES
        timing.MAX_CASE_LINES = 2
        try:
            out, _ = run_report(self.root, {})
        finally:
            timing.MAX_CASE_LINES = saved
        self.assertEqual(2, len(case_lines(out)))
        self.assertIn("cases=4", summary_line(out))
        self.assertIn("omitted=2", summary_line(out))

    def test_malformed_report_only_warns(self):
        d = report_dir(self.root)
        write(os.path.join(d, "TEST-com.starrocks.BrokenTest.xml"), MALFORMED_REPORT)
        write(os.path.join(d, "TEST-com.starrocks.NewTest.xml"), NEW_REPORT)
        out, err = run_report(self.root, {})
        self.assertIn(timing.WARN_PREFIX, err)
        self.assertIn("TEST-com.starrocks.BrokenTest.xml", err)
        self.assertNotIn("testBroken", out)
        self.assertEqual(1, len(case_lines(out)))
        self.assertIn('case="testNew"', out)
        self.assertIn("reports=2 bad_reports=1 cases=1", summary_line(out))

    def test_only_surefire_report_files_are_read(self):
        write(os.path.join(report_dir(self.root), "com.starrocks.NewTest.txt"), "not a report")
        write(os.path.join(report_dir(self.root), "TEST-com.starrocks.NewTest.xml"), NEW_REPORT)
        src_dir = os.path.join(self.root, "fe-core", "src", "target", "surefire-reports")
        os.makedirs(src_dir)
        write(os.path.join(src_dir, "TEST-com.starrocks.StaleTest.xml"), STALE_REPORT)
        out, _ = run_report(self.root, {})
        self.assertEqual(1, len(case_lines(out)))
        self.assertNotIn("testStale", out)


class StaleReportIsolationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.dir = report_dir(self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def test_same_second_stale_report_is_excluded(self):
        stale = write(os.path.join(self.dir, "TEST-com.starrocks.StaleTest.xml"), STALE_REPORT)
        # The stale report is as new as it can be: written just now, in the same second as the run.
        before = timing.snapshot_reports(self.root)
        self.assertIn(stale, before)
        write(os.path.join(self.dir, "TEST-com.starrocks.NewTest.xml"), NEW_REPORT)
        out, _ = run_report(self.root, before)
        self.assertNotIn("testStale", out)
        self.assertEqual(1, len(case_lines(out)))
        self.assertIn("reports=1 ", summary_line(out))

    def test_stale_report_with_future_mtime_is_excluded(self):
        stale = write(os.path.join(self.dir, "TEST-com.starrocks.StaleTest.xml"), STALE_REPORT)
        future = os.stat(stale).st_mtime + 3600
        os.utime(stale, (future, future))
        before = timing.snapshot_reports(self.root)
        out, _ = run_report(self.root, before)
        self.assertEqual([], case_lines(out))
        self.assertIn("reports=0 ", summary_line(out))

    def test_rewritten_in_place_report_is_included(self):
        stale = write(os.path.join(self.dir, "TEST-com.starrocks.StaleTest.xml"), STALE_REPORT)
        before = timing.snapshot_reports(self.root)
        write(stale, REWRITTEN_REPORT)
        out, _ = run_report(self.root, before)
        self.assertNotIn('case="testStale"', out)
        self.assertIn('case="testStaleRerun"', out)
        self.assertEqual(2, len(case_lines(out)))

    def test_replaced_report_is_included(self):
        stale = write(os.path.join(self.dir, "TEST-com.starrocks.StaleTest.xml"), STALE_REPORT)
        before = timing.snapshot_reports(self.root)
        tmp = write(os.path.join(self.dir, "replacement.tmp"), REWRITTEN_REPORT)
        os.replace(tmp, stale)
        out, _ = run_report(self.root, before)
        self.assertIn('case="testStaleRerun"', out)
        self.assertNotIn('case="testStale"', out)

    def test_unchanged_reports_produce_no_case_lines(self):
        write(os.path.join(self.dir, "TEST-com.starrocks.StaleTest.xml"), STALE_REPORT)
        write(os.path.join(self.dir, "TEST-com.starrocks.FooTest.xml"), MIXED_REPORT)
        before = timing.snapshot_reports(self.root)
        out, _ = run_report(self.root, before)
        self.assertEqual([], case_lines(out))


class WrapperExitCodeTest(unittest.TestCase):
    """Runs the helper as run-fe-ut.sh does, with a fake Maven in a temporary directory."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.work = self.tmp.name
        self.root = os.path.join(self.work, "fe")
        os.makedirs(self.root)
        self.fake_mvn = write(os.path.join(self.work, "fake_mvn.py"), FAKE_MVN)
        self.sources = os.path.join(self.work, "sources")
        os.makedirs(self.sources)
        # A report left over from an earlier run, created moments before this one.
        write(os.path.join(report_dir(self.root), "TEST-com.starrocks.StaleTest.xml"), STALE_REPORT)

    def tearDown(self):
        self.tmp.cleanup()

    def run_cmd(self, cmd):
        return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              universal_newlines=True, timeout=120)

    def run_wrapper(self, code, source_text, name="TEST-com.starrocks.FooTest.xml"):
        src = "-"
        if source_text is not None:
            src = write(os.path.join(self.sources, name), source_text)
        return self.run_cmd([sys.executable, HELPER, "--root", self.root, "--",
                             sys.executable, self.fake_mvn, self.root, str(code), src, name])

    def test_success_exit_code_is_preserved(self):
        proc = self.run_wrapper(0, MIXED_REPORT)
        self.assertEqual(0, proc.returncode, proc.stderr)
        self.assertIn("FAKE_MAVEN_OUTPUT", proc.stdout)
        self.assertEqual(4, len(case_lines(proc.stdout)))
        self.assertNotIn("testStale", proc.stdout)
        # Maven output comes first; timing lines are appended after Maven exits.
        self.assertLess(proc.stdout.index("FAKE_MAVEN_OUTPUT"), proc.stdout.index("FE_UT_CASE "))

    def test_failure_exit_code_is_preserved(self):
        proc = self.run_wrapper(7, MIXED_REPORT)
        self.assertEqual(7, proc.returncode, proc.stderr)
        self.assertIn('case="testFail" seq=1 status=FAILED', proc.stdout)
        self.assertNotIn("testStale", proc.stdout)

    def test_exit_code_1_is_preserved(self):
        proc = self.run_wrapper(1, NEW_REPORT, "TEST-com.starrocks.NewTest.xml")
        self.assertEqual(1, proc.returncode, proc.stderr)
        self.assertIn('case="testNew"', proc.stdout)

    def test_malformed_report_does_not_change_success(self):
        proc = self.run_wrapper(0, MALFORMED_REPORT, "TEST-com.starrocks.BrokenTest.xml")
        self.assertEqual(0, proc.returncode)
        self.assertIn(timing.WARN_PREFIX, proc.stderr)
        self.assertIn("bad_reports=1", proc.stdout)

    def test_malformed_report_does_not_change_failure(self):
        proc = self.run_wrapper(3, MALFORMED_REPORT, "TEST-com.starrocks.BrokenTest.xml")
        self.assertEqual(3, proc.returncode)
        self.assertIn(timing.WARN_PREFIX, proc.stderr)

    def test_no_new_reports(self):
        proc = self.run_wrapper(0, None)
        self.assertEqual(0, proc.returncode, proc.stderr)
        self.assertEqual([], case_lines(proc.stdout))
        self.assertIn("reports=0 ", summary_line(proc.stdout))

    def test_missing_root_does_not_change_exit_code(self):
        proc = self.run_cmd([sys.executable, HELPER, "--root", os.path.join(self.work, "missing"), "--",
                             sys.executable, "-c", "import sys; sys.exit(5)"])
        self.assertEqual(5, proc.returncode)

    def test_unstartable_command_returns_127(self):
        proc = self.run_cmd([sys.executable, HELPER, "--root", self.root, "--",
                             os.path.join(self.work, "no-such-mvn")])
        self.assertEqual(127, proc.returncode)

    def test_usage_errors(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(2, timing.main(["--root", self.root]))
            self.assertEqual(2, timing.main(["--root", self.root, "--"]))
            self.assertEqual(2, timing.main(["--bogus", "--", "true"]))


if __name__ == "__main__":
    unittest.main()
