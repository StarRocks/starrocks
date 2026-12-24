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
case_timing

Per-attempt elapsed time of a SQL-tester case, measured with a monotonic clock and
written to stdout as a single line, in the spirit of the BE UT per-test timing.

Timing boundary (see test_sql_cases.TestSQLCases.test_sql_basic): the decorator sits
directly under sql_annotation.timeout, so the measured span is the whole test body:
the case banner, _set_up (connection), _init_data and every statement and check.
It does NOT include setUp, tearDown (which runs the CLEANUP block), the timeout
decorator's own signal setup, or nose/flaky bookkeeping between attempts.

Attempt numbering: a lock-guarded counter per (file, name), local to the current
process. Reruns are performed by nose's flaky plugin, not here; with multiprocess
workers a rerun may land in another process, where it is numbered from 1 again.

Status: pass when the body returns, skip for unittest.SkipTest (nose's SkipTest is the
same class), fail for AssertionError, error for anything else. The original exception
object is always re-raised unchanged; recording never alters a test's outcome.

Only file, name, attempt, status, elapsed_ms and the boundary label are printed: no SQL,
no connection data. File and name are escaped onto one line and truncated.

Only the standard library is imported, so the offline unit test can load this module
without the SQL-tester dependencies or a cluster.
"""
import sys
import threading
import time
import unittest
from functools import wraps

TAG = "[CASE-TIME]"
BOUNDARY = "test_body"
MAX_FIELD_LEN = 200
TRUNCATED_SUFFIX = "...(truncated)"

_WRAPPED_ATTR = "_case_timing_wrapped"

_attempt_lock = threading.Lock()
_attempts = {}


def _escape_char(ch):
    code = ord(ch)
    if ch == "\\":
        return "\\\\"
    if ch == " ":
        # keep the key=value fields unambiguous
        return "\\x20"
    if code < 0x20 or code == 0x7F or 0x80 <= code < 0xA0 or code in (0x2028, 0x2029):
        return "\\x%02x" % code if code < 0x100 else "\\u%04x" % code
    return ch


def sanitize(value, limit=MAX_FIELD_LEN):
    """Escape control characters, backslash and space; cut the result to `limit` chars."""
    text = "" if value is None else str(value)
    out = []
    length = 0
    for ch in text:
        piece = _escape_char(ch)
        if length + len(piece) > limit:
            out.append(TRUNCATED_SUFFIX)
            break
        out.append(piece)
        length += len(piece)
    return "".join(out)


def next_attempt(file, name):
    """Return the 1-based attempt number of (file, name) in this process."""
    key = (str(file), str(name))
    with _attempt_lock:
        n = _attempts.get(key, 0) + 1
        _attempts[key] = n
    return n


def reset_attempts():
    """Forget all attempt counters (used by the offline unit test)."""
    with _attempt_lock:
        _attempts.clear()


def classify(exc):
    if exc is None:
        return "pass"
    if isinstance(exc, unittest.SkipTest):
        return "skip"
    if isinstance(exc, AssertionError):
        return "fail"
    return "error"


def format_record(file, name, attempt, status, elapsed_seconds):
    return "%s file=%s name=%s attempt=%d status=%s elapsed_ms=%.3f boundary=%s" % (
        TAG,
        sanitize(file),
        sanitize(name),
        attempt,
        status,
        elapsed_seconds * 1000.0,
        BOUNDARY,
    )


def _stdout_emit(line):
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


def _report(emit, file, name, attempt, status, elapsed_seconds, keep_timeout):
    # Recording must never change the outcome of the case, so a failure to format or
    # write the line is dropped instead of replacing the case's own result.
    # Exception: sql_annotation.timeout raises the builtin TimeoutError from its SIGALRM
    # handler, which may fire while this line is written. After a body that returned,
    # that timeout is the case's real outcome and is re-raised (keep_timeout=True), so a
    # timed-out case is never reported as passed. After a body that raised, the case's
    # own exception wins and is re-raised by the caller.
    try:
        (emit or _stdout_emit)(format_record(file, name, attempt, status, elapsed_seconds))
    except TimeoutError:
        if keep_timeout:
            raise
    except Exception:
        pass


def timed_attempt(clock=None, emit=None, enabled=None):
    """
    Decorator for a test method taking (self, case_info, ...). Each call is one attempt
    and emits exactly one line. `clock` (default time.monotonic, looked up per call) and
    `emit` (default: one line to stdout) are injectable for tests. `enabled`, if given, is
    called at the start of each attempt; when it returns false the body runs untouched and
    nothing is recorded (test_sql_cases passes `not record_mode`, so generating R files
    prints no timing). Applying it twice to the same function raises TypeError, so an
    attempt cannot be printed twice.
    """

    def receive(func):
        if getattr(func, _WRAPPED_ATTR, False):
            raise TypeError("timed_attempt is already applied; an attempt must be recorded once")

        @wraps(func)
        def wrapper(self, case_info, *args, **kwargs):
            if enabled is not None and not enabled():
                return func(self, case_info, *args, **kwargs)
            now = clock or time.monotonic
            file = getattr(case_info, "file", "")
            name = getattr(case_info, "name", "")
            attempt = next_attempt(file, name)
            # start/elapsed live in this call's frame: nothing is shared between threads
            start = now()
            try:
                result = func(self, case_info, *args, **kwargs)
            except BaseException as exc:
                _report(emit, file, name, attempt, classify(exc), now() - start, False)
                raise
            _report(emit, file, name, attempt, "pass", now() - start, True)
            return result

        setattr(wrapper, _WRAPPED_ATTR, True)
        return wrapper

    return receive
