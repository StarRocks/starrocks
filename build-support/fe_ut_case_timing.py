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

"""Run a command (the FE Maven verify) and print one timing line per test case.

Usage:
    fe_ut_case_timing.py --root <fe dir> -- <command> [args...]

The command runs with inherited stdin/stdout/stderr. After it exits, Surefire
reports (``<module>/target/surefire-reports/TEST-*.xml``) under ``--root`` that
were created or rewritten during this run are parsed and one line per
<testcase> is printed to stdout. Reports that existed before the run are
recognised by a pre-run snapshot of their path, mtime_ns, size, inode, device
and ctime_ns, so stale reports are never mixed in, even within the same second:

    FE_UT_CASE class="<class>" case="<name>" seq=<n> status=<PASSED|FAILED|ERROR|SKIPPED> time_s=<seconds>

followed by one ``FE_UT_CASE_SUMMARY`` line. ``seq`` numbers repeated
(class, case) pairs so that reruns and repeated/parameterized cases with equal
names stay distinguishable. Values are escaped so each record is one line;
stack traces, properties, system-out/err and raw XML are never printed.

The exit code is always the command's own exit code (128+N if it was killed by
signal N). Report problems only produce warnings on stderr.
"""

import os
import signal
import subprocess
import sys
import xml.etree.ElementTree as ET

LINE_PREFIX = "FE_UT_CASE"
SUMMARY_PREFIX = "FE_UT_CASE_SUMMARY"
WARN_PREFIX = "FE_UT_CASE_WARN"

# Bounds that keep the log size predictable.
MAX_FIELD_CHARS = 256
MAX_CASE_LINES = 200000

REPORT_DIR_NAME = "surefire-reports"
SKIP_DIR_NAMES = {".git", "node_modules", "src", "mocked", "ut_ports"}

STATUS_PASSED = "PASSED"
STATUS_FAILED = "FAILED"
STATUS_ERROR = "ERROR"
STATUS_SKIPPED = "SKIPPED"


def warn(message):
    try:
        sys.stderr.write("%s %s\n" % (WARN_PREFIX, escape_value(str(message), 1024)))
        sys.stderr.flush()
    except Exception:  # pragma: no cover - never let warnings fail the run
        pass


def escape_value(value, limit=MAX_FIELD_CHARS):
    """Return a single-line, quote-safe representation of value."""
    if value is None:
        value = ""
    truncated = False
    if len(value) > limit:
        value = value[:limit]
        truncated = True
    out = []
    for ch in value:
        code = ord(ch)
        if ch == "\\":
            out.append("\\\\")
        elif ch == '"':
            out.append('\\"')
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif code < 0x20 or code == 0x7F or 0x80 <= code <= 0x9F:
            out.append("\\x%02x" % code)
        elif code in (0x2028, 0x2029, 0x85):
            out.append("\\u%04x" % code)
        else:
            out.append(ch)
    if truncated:
        out.append("...")
    return "".join(out)


def parse_time(raw):
    if raw is None:
        return None
    try:
        seconds = float(raw.replace(",", "").strip())
    except ValueError:
        return None
    if seconds != seconds or seconds < 0:  # NaN or negative
        return None
    return seconds


def _local(tag):
    if isinstance(tag, str) and "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def case_status(testcase):
    children = {_local(child.tag) for child in testcase}
    if "error" in children:
        return STATUS_ERROR
    if "failure" in children:
        return STATUS_FAILED
    if "skipped" in children:
        return STATUS_SKIPPED
    return STATUS_PASSED


def parse_report(path):
    """Yield (class, case, status, seconds) for every <testcase> in a report.

    Only names, status and duration are extracted; everything else (messages,
    stack traces, properties, captured output) is discarded.
    """
    suite_names = []
    depth = 0
    for event, elem in ET.iterparse(path, events=("start", "end")):
        tag = _local(elem.tag)
        if event == "start":
            if tag == "testsuite":
                suite_names.append(elem.get("name") or "")
            if tag == "testcase":
                depth += 1
            continue
        if tag == "testcase":
            depth -= 1
            class_name = elem.get("classname") or (suite_names[-1] if suite_names else "")
            yield (class_name, elem.get("name") or "", case_status(elem), parse_time(elem.get("time")))
            elem.clear()
        elif tag == "testsuite":
            if suite_names:
                suite_names.pop()
            elem.clear()
        elif depth == 0:
            # Drop properties / system-out / system-err as soon as they are read.
            elem.clear()


def report_identity(st):
    """Metadata that changes when a report file is created, replaced or rewritten."""
    return (st.st_mtime_ns, st.st_size, st.st_ino, st.st_dev, st.st_ctime_ns)


def snapshot_reports(root):
    """Return {path: identity} for every Surefire report currently under root."""
    snapshot = {}
    for dirpath, dirnames, filenames in os.walk(root):
        base = os.path.basename(dirpath)
        if base == "target":
            dirnames[:] = [d for d in dirnames if d == REPORT_DIR_NAME]
        else:
            dirnames[:] = [d for d in dirnames if d not in SKIP_DIR_NAMES]
        if base != REPORT_DIR_NAME or os.path.basename(os.path.dirname(dirpath)) != "target":
            continue
        for name in filenames:
            if not (name.startswith("TEST-") and name.endswith(".xml")):
                continue
            path = os.path.join(dirpath, name)
            try:
                snapshot[path] = report_identity(os.stat(path))
            except OSError as e:
                warn("cannot stat report %s: %s" % (path, e))
    return snapshot


def find_reports(root, before):
    """Return sorted report paths under root that are new or changed since snapshot before."""
    after = snapshot_reports(root)
    return sorted(path for path, ident in after.items() if before.get(path) != ident)


def format_case(class_name, case_name, seq, status, seconds):
    time_text = "NA" if seconds is None else "%.3f" % seconds
    return '%s class="%s" case="%s" seq=%d status=%s time_s=%s' % (
        LINE_PREFIX, escape_value(class_name), escape_value(case_name), seq, status, time_text)


def report_cases(root, before, out=None):
    """Print one line per test case of reports new or changed since snapshot before. Never raises."""
    out = out or sys.stdout
    counts = {STATUS_PASSED: 0, STATUS_FAILED: 0, STATUS_ERROR: 0, STATUS_SKIPPED: 0}
    seen = {}
    printed = 0
    omitted = 0
    bad_reports = 0
    reports = []
    try:
        reports = find_reports(root, before)
    except Exception as e:
        warn("cannot scan %s: %s" % (root, e))
    for path in reports:
        try:
            cases = list(parse_report(path))
        except Exception as e:
            bad_reports += 1
            warn("skip unparsable report %s: %s" % (path, type(e).__name__))
            continue
        for class_name, case_name, status, seconds in cases:
            key = (class_name, case_name)
            seq = seen.get(key, 0) + 1
            seen[key] = seq
            counts[status] += 1
            if printed >= MAX_CASE_LINES:
                omitted += 1
                continue
            try:
                out.write(format_case(class_name, case_name, seq, status, seconds) + "\n")
                printed += 1
            except Exception as e:
                warn("cannot write case line: %s" % type(e).__name__)
                return
    try:
        out.write("%s reports=%d bad_reports=%d cases=%d passed=%d failed=%d error=%d skipped=%d omitted=%d\n" % (
            SUMMARY_PREFIX, len(reports), bad_reports, sum(counts.values()), counts[STATUS_PASSED],
            counts[STATUS_FAILED], counts[STATUS_ERROR], counts[STATUS_SKIPPED], omitted))
        out.flush()
    except Exception as e:
        warn("cannot write summary: %s" % type(e).__name__)


def run_command(command):
    """Run command with inherited stdio and return a shell-style exit code."""
    try:
        proc = subprocess.Popen(command)
    except OSError as e:
        warn("cannot start %s: %s" % (command[0], e))
        return 127

    def forward(signum, _frame):
        try:
            proc.send_signal(signum)
        except Exception:
            pass

    previous = {}
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            previous[signum] = signal.signal(signum, forward)
        except (ValueError, OSError):
            pass
    try:
        while True:
            try:
                code = proc.wait()
                break
            except InterruptedError:  # pragma: no cover
                continue
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
    if code < 0:
        return 128 + (-code)
    return code


def main(argv):
    args = list(argv)
    root = "."
    if "--" not in args:
        sys.stderr.write("usage: fe_ut_case_timing.py [--root DIR] -- command [args...]\n")
        return 2
    sep = args.index("--")
    options, command = args[:sep], args[sep + 1:]
    i = 0
    while i < len(options):
        if options[i] == "--root" and i + 1 < len(options):
            root = options[i + 1]
            i += 2
        else:
            sys.stderr.write("unknown option: %s\n" % options[i])
            return 2
    if not command:
        sys.stderr.write("missing command after --\n")
        return 2

    # Snapshot existing reports so that only reports created or rewritten by this run are read,
    # independent of filesystem mtime granularity.
    try:
        before = snapshot_reports(root)
    except Exception as e:
        warn("cannot snapshot %s: %s" % (root, type(e).__name__))
        before = None
    code = run_command(command)
    if before is None:
        warn("no pre-run report snapshot; per-case timing skipped")
        return code
    try:
        sys.stdout.flush()
        report_cases(root, before)
    except Exception as e:  # pragma: no cover - defensive, result must not change
        warn("case timing failed: %s" % type(e).__name__)
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
