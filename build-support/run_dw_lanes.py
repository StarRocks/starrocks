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

"""Run BE GoogleTest suites in deterministic processes without timing history."""

import argparse
import concurrent.futures
import contextlib
import os
from pathlib import Path
import re
import selectors
import signal
import subprocess
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET


cancelled = threading.Event()


def suites(listing):
    """Parse --gtest_list_tests after GTest itself applied the user's filter."""
    registry = {}
    suite = None
    for raw in listing.splitlines():
        if not raw.strip():
            continue
        if suite is None and re.fullmatch(r"Running main\(\) from \S.*", raw):
            continue
        line = raw.partition("#")[0].rstrip()
        if re.fullmatch(r"[\w/]+\.", line):
            suite = line[:-1]
            if suite in registry:
                raise ValueError("Duplicate GTest suite: " + suite)
            registry[suite] = []
        elif suite is not None and re.fullmatch(r"  [\w/]+", line):
            registry[suite].append(suite + "." + line.strip())
        else:
            raise ValueError("Unexpected GTest listing line: " + raw)
    result = {}
    for suite, names in registry.items():
        if not names:
            raise ValueError("GTest suite has no tests: " + suite)
        if len(names) != len(set(names)):
            raise ValueError("Duplicate GTest registration in " + names[0])
        enabled = [name for name in names if not re.search(r"(^|[./])DISABLED_", name)]
        if enabled:
            result[suite] = enabled
    return result


def lanes(suites, width):
    """Place whole suites by test count, preserving registration order within each process."""
    if width < 1:
        raise ValueError("Parallelism must be positive")
    loads = [0] * min(width, len(suites))
    owner = {}
    for suite in sorted(suites, key=lambda key: len(suites[key]), reverse=True):
        lane = min(range(len(loads)), key=loads.__getitem__)
        owner[suite] = lane
        loads[lane] += len(suites[suite])
    plan = [[] for _ in loads]
    for suite, names in suites.items():
        plan[owner[suite]].extend(names)
    return plan


def verify(names, log, xml, timeout=None):
    started = re.findall(r"\[ RUN      \] ([\w./]+)[ \t]*\r?$", log, re.MULTILINE)
    cases = [case for case in ET.parse(xml).iter("testcase") if case.get("status") == "run"]
    reported = [case.get("classname", "") + "." + case.get("name", "") for case in cases]
    if names != started or names != reported:
        raise ValueError(f"Expected {names}, started {started}, reported {reported}")
    if any(case.find("failure") is not None for case in cases):
        raise ValueError("GTest XML contains failures")
    if timeout is not None:
        for name, case in zip(names, cases):
            if not 0 <= float(case.get("time", "nan")) <= timeout:
                raise ValueError(f"Invalid or excessive runtime for {name}")
    return [name for name, case in zip(names, cases)
            if case.get("result") == "skipped" or case.find("skipped") is not None]


def execute(command, log, timeout, names=(), stderr=subprocess.STDOUT):
    """Give setup, each test, and teardown separate deadlines. Never retry a lane."""
    if cancelled.is_set():
        raise InterruptedError("Test run cancelled")
    with log.open("xb") as stream, selectors.DefaultSelector() as selector:
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=stderr,
                              start_new_session=True) as child:
            selector.register(child.stdout, selectors.EVENT_READ)
            deadline = time.monotonic() + timeout
            tail = b""
            expected = iter(name.encode() for name in names)
            current = next(expected, None)
            running = False
            try:
                eof = False
                while True:
                    if cancelled.is_set():
                        raise InterruptedError("Test run cancelled")
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("No test boundary before timeout")
                    if eof:
                        # Reap the leader only after cleaning up its process group on Linux.
                        if sys.platform.startswith("linux") and hasattr(os, "waitid") and hasattr(os, "WNOWAIT"):
                            if os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
                                with contextlib.suppress(ProcessLookupError):
                                    os.killpg(child.pid, signal.SIGKILL)
                                return child.wait()
                        elif child.poll() is not None:
                            return child.returncode
                        cancelled.wait(min(0.1, remaining))
                        continue
                    if not selector.select(min(0.2, remaining)):
                        continue
                    block = os.read(child.stdout.fileno(), 65536)
                    if not block:
                        eof = True
                        continue
                    stream.write(block)
                    stream.flush()
                    lines = (tail + block).split(b"\n")
                    tail = lines.pop()[-4096:]
                    for line in lines:
                        if current is None:
                            break
                        if not running and line.rstrip().endswith(b"[ RUN      ] " + current):
                            running = True
                        elif running and re.search(rb"\[\s*(OK|FAILED|SKIPPED)\s*\] " +
                                                      re.escape(current) + rb"(?:,.*)?(?: \(\d+ ms\))?$", line):
                            running = False
                            current = next(expected, None)
                        else:
                            continue
                        deadline = time.monotonic() + timeout
            except BaseException:
                # A descendant can keep stdout open even after the test binary exits.
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
                raise


def selects_all(pattern):
    positive = pattern.partition("-")[0]
    return not positive or any(re.fullmatch(r"\*+", part) for part in positive.split(":"))


def lane_filter(names, original):
    # Whole suites are indivisible. For an unrestricted positive filter, listing the
    # suite patterns and retaining the exclusions avoids oversized argv entries.
    if selects_all(original):
        patterns = dict.fromkeys(name.split(".", 1)[0] + ".*" for name in names)
        _, separator, excluded = original.partition("-")
        selection = ":".join(patterns) + separator + excluded
    else:
        selection = ":".join(names)
    argument = "--gtest_filter=" + selection
    if len(os.fsencode(argument)) >= 128 * 1024:
        raise ValueError("Test filter too long; increase the number of lanes or narrow the filter")
    return argument


def run_lane(binary, number, names, out, timeout, selection):
    xml = out / f"lane-{number}.xml"
    log = out / f"lane-{number}.log"
    command = [binary, selection, "--gtest_color=no", "--gtest_output=xml:" + str(xml)]
    start = time.monotonic()
    try:
        rc = execute(command, log, timeout, names)
        if rc:
            raise ValueError(f"exit status {rc}")
        skipped = verify(names, log.read_text(errors="replace"), xml, timeout)
        for name in skipped:
            print("[ SKIPPED  ]", name, flush=True)
        return True
    except (subprocess.SubprocessError, OSError, ET.ParseError, ValueError) as error:
        print(f"Lane {number} failed: {error}. See {log}", file=sys.stderr, flush=True)
        return False
    finally:
        print(f"Lane {number}: {len(names)} selected, {time.monotonic()-start:.3f}s", flush=True)


def list_tests(command, out, timeout):
    path = out / "listing.txt"
    if execute(command, path, timeout, stderr=None):
        raise ValueError("Failed to enumerate tests")
    return path.read_text()


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False, add_help=False)
    parser.add_argument("binary")
    parser.add_argument("--gtest_filter", default="*")
    parser.add_argument("--lanes", default="auto", help="Use worker count or specify a fixed plan size")
    parser.add_argument("--lane", type=int, help="Only run this 1-based lane from the full plan")
    parser.add_argument("-w", "--workers", type=int, default=os.cpu_count() or 1)
    parser.add_argument("-d", "--output_dir", type=Path)
    parser.add_argument("--timeout_per_test", type=int, default=300)
    args = parser.parse_args()
    target = Path(args.binary).name
    is_dw = target == "starrocks_dw_test"
    setting = "STARROCKS_DW_TEST_LANES" if is_dw else "STARROCKS_TEST_LANES"
    if args.lanes != "auto" and not re.fullmatch(r"[1-9]\d*", args.lanes):
        parser.error("Expected a positive lane count or auto")
    width = args.workers if args.lanes == "auto" else int(args.lanes)
    if args.workers < 1 or args.timeout_per_test < 1:
        parser.error("Workers and timeout must be positive")
    for key in ("GTEST_REPEAT", "GTEST_SHUFFLE", "GTEST_TOTAL_SHARDS", "GTEST_SHARD_INDEX",
                "GTEST_ALSO_RUN_DISABLED_TESTS", "GTEST_OUTPUT", "GTEST_BRIEF", "GTEST_FAIL_FAST"):
        if key in os.environ:
            parser.error(f"{target} lanes do not support {key}")
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix="dw-" if is_dw else "main-", dir=args.output_dir)).resolve()
    print(target, "test logs:", out, flush=True)
    listing = list_tests([args.binary, "--gtest_list_tests", "--gtest_color=no",
                          "--gtest_filter=" + args.gtest_filter], out, args.timeout_per_test)
    plan = lanes(suites(listing), width)
    if not plan:
        parser.error(f"No matching {target} tests. Check the filter or set {setting}=off.")
    selected = list(enumerate(plan, 1))
    if args.lane is not None:
        if not 1 <= args.lane <= len(plan):
            parser.error(f"Expected --lane between 1 and {len(plan)}")
        selected = [selected[args.lane - 1]]
    print(f"Plan: {len(plan)} lanes, {sum(map(len, plan))} tests", flush=True)

    filters = {index: lane_filter(names, args.gtest_filter) for index, names in selected}

    def run(item):
        index, names = item
        (out / f"lane-{index}.txt").write_text("\n".join(names) + "\n")
        return run_lane(args.binary, index, names, out, args.timeout_per_test, filters[index])

    with concurrent.futures.ThreadPoolExecutor(min(len(selected), args.workers)) as pool:
        results = list(pool.map(run, selected))
    for (index, _), passed in zip(selected, results):
        if not passed:
            print(f"Replay with --module {target}, the original filter, {setting}={width} "
                  f"and GTEST_PARALLEL_OPTIONS='-w 1 --lane {index} --timeout_per_test {args.timeout_per_test}'",
                  file=sys.stderr)
    return int(not all(results))


if __name__ == "__main__":
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: cancelled.set())
    sys.exit(main() or int(cancelled.is_set()))
