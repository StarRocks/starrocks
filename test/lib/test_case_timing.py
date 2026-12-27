# !/usr/bin/env python
# -*- coding: utf-8 -*-
###########################################################################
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
###########################################################################
"""
Offline tests for case_timing.

Imported by path rather than as lib.case_timing, because importing the package would pull
in lib/__init__.py and with it the SQL-tester dependencies. Nothing here needs a driver or
a cluster. The decorator is exercised on stand-in bodies with an injected clock and an
injected emitter; test_sql_cases.test_sql_basic itself needs a cluster and is not run here.
"""

import functools
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import case_timing


class FakeClock:
    """Returns the given readings in order, one per call."""

    def __init__(self, *readings):
        self.readings = list(readings)

    def __call__(self):
        return self.readings.pop(0)


class FakeCase:
    def __init__(self, file, name):
        self.file = file
        self.name = name


class ConnectionLost(RuntimeError):
    pass


def parse(line):
    tag, rest = line.split(" ", 1)
    fields = dict(part.split("=", 1) for part in rest.split(" "))
    return tag, fields


class TestCaseTiming(unittest.TestCase):
    def setUp(self):
        case_timing.reset_attempts()
        self.lines = []

    def decorate(self, body, clock, emit=None):
        @case_timing.timed_attempt(clock=clock, emit=emit or self.lines.append)
        def run(owner, case_info):
            return body(owner, case_info)

        return run

    def only_record(self):
        self.assertEqual(1, len(self.lines), self.lines)
        line = self.lines[0]
        self.assertNotIn("\n", line)
        self.assertNotIn("\r", line)
        tag, fields = parse(line)
        self.assertEqual(case_timing.TAG, tag)
        self.assertEqual({"file", "name", "attempt", "status", "elapsed_ms", "boundary"}, set(fields))
        return fields

    def test_success_emits_one_pass_line_with_injected_clock(self):
        run = self.decorate(lambda owner, case: "result", FakeClock(10.0, 10.25))
        self.assertEqual("result", run(object(), FakeCase("sql/x/R/t", "test_a")))
        fields = self.only_record()
        self.assertEqual("sql/x/R/t", fields["file"])
        self.assertEqual("test_a", fields["name"])
        self.assertEqual("1", fields["attempt"])
        self.assertEqual("pass", fields["status"])
        self.assertEqual("250.000", fields["elapsed_ms"])
        self.assertEqual(case_timing.BOUNDARY, fields["boundary"])

    def test_assertion_failure_is_fail_and_reraised_unchanged(self):
        error = AssertionError("expect 1 but got 2")

        def body(owner, case):
            raise error

        run = self.decorate(body, FakeClock(0.0, 1.0))
        with self.assertRaises(AssertionError) as ctx:
            run(object(), FakeCase("f", "test_fail"))
        self.assertIs(error, ctx.exception)
        self.assertEqual("expect 1 but got 2", str(ctx.exception))
        fields = self.only_record()
        self.assertEqual("fail", fields["status"])
        self.assertEqual("1000.000", fields["elapsed_ms"])

    def test_other_exception_is_error_and_reraised_unchanged(self):
        error = ConnectionLost("lost connection to server")

        def body(owner, case):
            raise error

        run = self.decorate(body, FakeClock(5.0, 5.5))
        with self.assertRaises(ConnectionLost) as ctx:
            run(object(), FakeCase("f", "test_error"))
        self.assertIs(error, ctx.exception)
        self.assertIs(ConnectionLost, type(ctx.exception))
        self.assertEqual("lost connection to server", str(ctx.exception))
        fields = self.only_record()
        self.assertEqual("error", fields["status"])
        self.assertEqual("500.000", fields["elapsed_ms"])

        # An emitter that breaks must not replace the case's own exception.
        def broken_emit(line):
            raise OSError("stdout closed")

        run = self.decorate(body, FakeClock(0.0, 1.0), emit=broken_emit)
        with self.assertRaises(ConnectionLost) as ctx:
            run(object(), FakeCase("f", "test_error"))
        self.assertIs(error, ctx.exception)

    def test_skip_is_skip_and_reraised_unchanged(self):
        error = unittest.SkipTest("native only")

        def body(owner, case):
            raise error

        run = self.decorate(body, FakeClock(0.0, 0.002))
        with self.assertRaises(unittest.SkipTest) as ctx:
            run(object(), FakeCase("f", "test_skip"))
        self.assertIs(error, ctx.exception)
        fields = self.only_record()
        self.assertEqual("skip", fields["status"])
        self.assertEqual("2.000", fields["elapsed_ms"])

    def test_repeated_attempts_are_numbered_and_recorded_separately(self):
        outcomes = [AssertionError("flaky 1"), ConnectionLost("flaky 2"), None]

        def body(owner, case):
            outcome = outcomes.pop(0)
            if outcome is not None:
                raise outcome
            return "ok"

        run = self.decorate(body, FakeClock(0.0, 1.0, 10.0, 12.0, 20.0, 23.0, 30.0, 30.5))
        case = FakeCase("f", "test_rerun")
        with self.assertRaises(AssertionError):
            run(object(), case)
        with self.assertRaises(ConnectionLost):
            run(object(), case)
        self.assertEqual("ok", run(object(), case))
        outcomes.append(None)
        run(object(), FakeCase("f", "test_other"))

        records = [parse(line)[1] for line in self.lines]
        self.assertEqual(4, len(records))
        self.assertEqual(["1", "2", "3", "1"], [r["attempt"] for r in records])
        self.assertEqual(["fail", "error", "pass", "pass"], [r["status"] for r in records])
        self.assertEqual(["1000.000", "2000.000", "3000.000", "500.000"], [r["elapsed_ms"] for r in records])
        self.assertEqual(["test_rerun"] * 3 + ["test_other"], [r["name"] for r in records])

    def test_concurrent_threads_keep_their_own_timing(self):
        threads_n = 8
        local = threading.local()
        barrier = threading.Barrier(threads_n)
        lock = threading.Lock()
        errors = []

        def clock():
            return local.readings.pop(0)

        def emit(line):
            with lock:
                self.lines.append(line)

        def body(owner, case):
            # every thread is inside its attempt at the same time
            barrier.wait(timeout=10)
            return case.name

        run = self.decorate(body, clock, emit=emit)

        def worker(i):
            try:
                local.readings = [i * 100.0, i * 100.0 + (i + 1) / 1000.0]
                case = FakeCase("f%d" % i, "test_%d" % i) if i < 4 else FakeCase("shared", "test_shared")
                run(object(), case)
            except BaseException as e:  # reported below
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(threads_n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        self.assertEqual([], errors)
        self.assertEqual(threads_n, len(self.lines))

        records = [parse(line)[1] for line in self.lines]
        own = {r["name"]: r for r in records if r["name"] != "test_shared"}
        for i in range(4):
            self.assertEqual("1", own["test_%d" % i]["attempt"])
            self.assertEqual("%.3f" % (i + 1), own["test_%d" % i]["elapsed_ms"])
        shared = [r for r in records if r["name"] == "test_shared"]
        self.assertEqual(["1", "2", "3", "4"], sorted(r["attempt"] for r in shared))
        self.assertEqual({"5.000", "6.000", "7.000", "8.000"}, {r["elapsed_ms"] for r in shared})

    def test_newline_and_control_characters_are_escaped_onto_one_line(self):
        name = "evil\nname\r\tx y\x1b[31m\\" + chr(0x2028) + "end"
        run = self.decorate(lambda owner, case: None, FakeClock(0.0, 0.0))
        run(object(), FakeCase("dir/\nfile", name))
        fields = self.only_record()
        self.assertNotIn(chr(0x2028), self.lines[0])
        self.assertNotIn("\x1b", self.lines[0])
        self.assertEqual("dir/\\x0afile", fields["file"])
        self.assertEqual("evil\\x0aname\\x0d\\x09x\\x20y\\x1b[31m\\\\\\u2028end", fields["name"])

    def test_long_names_are_truncated_without_splitting_an_escape(self):
        run = self.decorate(lambda owner, case: None, FakeClock(0.0, 0.0, 0.0, 0.0))
        run(object(), FakeCase("f", "a" * 1000))
        run(object(), FakeCase("f", "\n" * 100))
        records = [parse(line)[1] for line in self.lines]
        limit = case_timing.MAX_FIELD_LEN
        suffix = case_timing.TRUNCATED_SUFFIX
        self.assertEqual("a" * limit + suffix, records[0]["name"])
        self.assertEqual("\\x0a" * (limit // 4) + suffix, records[1]["name"])

    def test_single_use_entry_hook(self):
        def wrapped_body(owner, case_info):
            return 1

        timed = case_timing.timed_attempt(clock=FakeClock(0.0, 0.0), emit=self.lines.append)(wrapped_body)
        self.assertEqual("wrapped_body", timed.__name__)
        self.assertIs(wrapped_body, timed.__wrapped__)
        with self.assertRaises(TypeError):
            case_timing.timed_attempt()(timed)

        # still caught through an outer functools.wraps decorator, like sql_annotation.timeout
        @functools.wraps(timed)
        def outer(*args, **kwargs):
            return timed(*args, **kwargs)

        with self.assertRaises(TypeError):
            case_timing.timed_attempt()(outer)

        self.assertEqual(1, outer(object(), FakeCase("f", "test_once")))
        self.assertEqual("1", self.only_record()["attempt"])

        # enabled() false (record mode in test_sql_cases): body runs, nothing recorded or counted
        record_mode = [True]
        calls = []

        def recorded_body(owner, case_info):
            calls.append(case_info.name)
            return "recorded"

        hooked = case_timing.timed_attempt(
            clock=FakeClock(0.0, 0.5), emit=self.lines.append, enabled=lambda: not record_mode[0]
        )(recorded_body)
        self.assertEqual("recorded", hooked(object(), FakeCase("f", "test_once")))
        self.assertEqual(["test_once"], calls)
        self.assertEqual(1, len(self.lines))
        record_mode[0] = False
        self.assertEqual("recorded", hooked(object(), FakeCase("f", "test_once")))
        self.assertEqual(2, len(self.lines))
        self.assertEqual("2", parse(self.lines[1])[1]["attempt"])

        # a TimeoutError (the timeout decorator's SIGALRM) raised while writing the line after
        # a body that returned is the case's outcome and must not be swallowed
        timeout = TimeoutError("Timed out after 600s")

        def timeout_emit(line):
            raise timeout

        late = case_timing.timed_attempt(clock=FakeClock(0.0, 1.0), emit=timeout_emit)(recorded_body)
        with self.assertRaises(TimeoutError) as ctx:
            late(object(), FakeCase("f", "test_late"))
        self.assertIs(timeout, ctx.exception)


if __name__ == "__main__":
    unittest.main()
