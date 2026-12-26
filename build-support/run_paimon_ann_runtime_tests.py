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

"""Run a bounded Paimon ANN runtime gate against an already-built BE test binary.

Unlike a normal optional-plugin UT run, missing Lumina, skipped tests, missing
tests, failures and timeouts fail this gate. This does not build the binary,
download plugins, run SQL, or prove mixed-FE/BE rolling-upgrade compatibility.
Use the exact binary and shared libraries from the artifact being qualified.
"""

import argparse
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET


SUITE = "PaimonGlobalIndexScannerTest"
REQUIRED_TESTS = (
    "BruteforceLuminaReturnsExactFilteredRows",
    "FilteredDiskAnnExcludesNearestVectors",
    "RejectsUnsupportedVersionsWithoutOpeningAnnFiles",
    "RejectsV5ScanRangeWithoutNodeRequestBeforeOpeningFiles",
    "ConcurrentAnnBudgetRejectionsReleaseResources",
    "CancellingOneAnnRangeDoesNotCancelAnotherRange",
    "ObservesCancellationAfterAnnReaderReturns",
    "WaitsForInflightOpenBeforeFinishingOperation",
    "RetainedCallbackDoesNotAccessDestroyedRangeContext",
)


def validate_report(report, required=REQUIRED_TESTS):
    """Return errors, including absent/duplicated/skipped cases (exit 0 is insufficient)."""
    try:
        root = ET.parse(report).getroot()
    except (OSError, ET.ParseError) as exc:
        return [f"missing or invalid GTest XML: {exc}"]
    required_names = {f"{SUITE}.{name}" for name in required}
    seen = set()
    errors = []
    for case in root.iter("testcase"):
        name = f"{case.get('classname', '')}.{case.get('name', '')}"
        if name not in required_names:
            errors.append(f"unexpected testcase: {name}")
            continue
        if name in seen:
            errors.append(f"duplicate testcase: {name}")
        seen.add(name)
        if case.get("status") != "run" or case.get("result") != "completed":
            errors.append(f"test did not complete: {name}")
        if any(case.find(tag) is not None for tag in ("skipped", "failure", "error")):
            errors.append(f"test skipped or failed: {name}")
    errors.extend(f"missing testcase: {name}" for name in sorted(required_names - seen))
    return errors


def run_gate(binary, output_dir, timeout, repetitions):
    output_dir.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, STARROCKS_REQUIRE_PAIMON_LUMINA="1")
    test_filter = ":".join(f"{SUITE}.{name}" for name in REQUIRED_TESTS)
    for iteration in range(1, repetitions + 1):
        report = output_dir / f"runtime-{iteration}.xml"
        log = output_dir / f"runtime-{iteration}.log"
        command = [str(binary), f"--gtest_filter={test_filter}", f"--gtest_output=xml:{report}"]
        print(f"iteration {iteration}: {command}", flush=True)
        # A new process group makes the deadline cover SDK worker descendants too.
        with log.open("wb") as output:
            process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT,
                                       env=env, start_new_session=True)
            try:
                code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
                print(f"FAIL: timed out after {timeout}s; see {log}", file=sys.stderr)
                return 1
        errors = validate_report(report)
        if code != 0:
            errors.insert(0, f"test binary exited {code}")
        if errors:
            for error in errors:
                print(f"FAIL: {error}", file=sys.stderr)
            print(f"evidence: {log}, {report}", file=sys.stderr)
            return 1
    print(f"PASS: {len(REQUIRED_TESTS)} required cases x {repetitions}; evidence: {output_dir}")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-binary", required=True, type=Path)
    parser.add_argument("--output-dir", type=Path,
                        help="New directory for per-iteration logs/XML (must not exist)")
    parser.add_argument("--timeout", type=int, default=600, help="Seconds per iteration")
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if args.timeout <= 0 or args.repetitions <= 0:
        parser.error("timeout and repetitions must be positive")
    binary = args.test_binary.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        parser.error("--test-binary must be an executable file")
    output = args.output_dir
    if output is None:
        output = Path(tempfile.mkdtemp(prefix="paimon-ann-runtime-")) / "results"
    try:
        return run_gate(binary, output.resolve(), args.timeout, args.repetitions)
    except (OSError, ValueError) as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
